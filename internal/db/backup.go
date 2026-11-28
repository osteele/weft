package db

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/db/migrations"
)

const (
	// BackupDirName is the subdirectory under the DB's parent where automatic
	// snapshots are written. Manual `.bak*` files alongside jobs.db are left
	// alone.
	BackupDirName = "backups"

	migrationBackupPrefix = "jobs.db.pre-migration-"
	manualSnapshotPrefix  = "jobs.db.snapshot-"

	// migrationStagingPrefix begins the name of an automatic recovery copy
	// while SQLite is writing it. The full name is
	// <prefix>v<version>-<YYYYMMDD>-<HHMMSS>-<pid>.db; only a migration owner
	// creates such names, and no snapshot listing or gc selects them.
	migrationStagingPrefix = ".jobs.db.pre-migration-staging-"

	// recoveryNameTimestampLayout is the UTC time in automatic copy names.
	recoveryNameTimestampLayout = "20060102-150405"

	// maxRecoveryCopyNameSuffix bounds the search for a free published name
	// when another copy already uses the second-granularity name.
	maxRecoveryCopyNameSuffix = 100
)

// sqliteCompanionSuffixes are the files SQLite keeps beside a database while
// a writer is active or after one was interrupted.
var sqliteCompanionSuffixes = [...]string{"-journal", "-wal", "-shm"}

// sqliteHeaderMagic opens every SQLite database file.
var sqliteHeaderMagic = []byte("SQLite format 3\x00")

// SnapshotDir returns the directory where automatic snapshots are stored.
func SnapshotDir() string {
	return filepath.Join(filepath.Dir(dbPath), BackupDirName)
}

// snapshotHeadroomReserve is the minimum extra room retained beyond the
// logical database size to cover SQLite page-layout changes during VACUUM.
const snapshotHeadroomReserve uint64 = 16 << 20

// snapshotHeadroomFraction is 10% of the logical size, an additional reserve
// for database growth and filesystem allocation overhead.
const snapshotHeadroomFraction uint64 = 10

var snapshotFilesystemAvailableBytes = filesystemAvailableBytes

// Snapshot writes a consistent copy of the database at dbPath to dest using
// SQLite's `VACUUM INTO`. The destination must not already exist; SQLite
// refuses to overwrite. The source DB is checkpointed first so the snapshot
// reflects the latest committed state and is independent of any WAL file.
func Snapshot(database *sql.DB, dest string) error {
	if database == nil {
		return fmt.Errorf("snapshot: nil database")
	}
	lock, err := lockMigrationFile(syscall.LOCK_EX | syscall.LOCK_NB)
	if err != nil {
		return fmt.Errorf("snapshot recovery ownership: %w", err)
	}
	defer lock.release()
	return snapshotInto(database, dest)
}

// checkSnapshotHeadroom requires capacity for one logical database copy plus
// an explicit reserve before any checkpoint or destination allocation begins.
func checkSnapshotHeadroom(database *sql.DB, dest string) error {
	var pages, pageSize int64
	if err := database.QueryRow(`PRAGMA page_count`).Scan(&pages); err != nil {
		return fmt.Errorf("snapshot headroom: logical page count unknown: %w", err)
	}
	if err := database.QueryRow(`PRAGMA page_size`).Scan(&pageSize); err != nil {
		return fmt.Errorf("snapshot headroom: logical page size unknown: %w", err)
	}
	logical, required, err := estimateSnapshotHeadroom(pages, pageSize)
	if err != nil {
		return err
	}
	path, err := existingDestinationFilesystemPath(dest)
	if err != nil {
		return fmt.Errorf("snapshot headroom: destination filesystem unknown (required=%d bytes): %w", required, err)
	}
	available, err := snapshotFilesystemAvailableBytes(path)
	if err != nil {
		return fmt.Errorf("snapshot headroom: available capacity unknown (required=%d bytes, filesystem=%s): %w", required, path, err)
	}
	if available < required {
		return fmt.Errorf("snapshot headroom insufficient: available=%d bytes, estimated required=%d bytes (logical database=%d bytes, reserve=%d bytes)", available, required, logical, required-logical)
	}
	return nil
}

func estimateSnapshotHeadroom(pages, pageSize int64) (uint64, uint64, error) {
	if pages < 0 || pageSize <= 0 {
		return 0, 0, fmt.Errorf("snapshot headroom: logical database size unknown (pages=%d page_size=%d)", pages, pageSize)
	}
	if uint64(pages) > ^uint64(0)/uint64(pageSize) {
		return 0, 0, fmt.Errorf("snapshot headroom: logical database size overflow (pages=%d page_size=%d)", pages, pageSize)
	}
	logical := uint64(pages) * uint64(pageSize)
	reserve := max(snapshotHeadroomReserve, logical/snapshotHeadroomFraction)
	if logical > ^uint64(0)-reserve {
		return 0, 0, fmt.Errorf("snapshot headroom: required size overflow (logical=%d reserve=%d)", logical, reserve)
	}
	return logical, logical + reserve, nil
}

// existingDestinationFilesystemPath finds the closest existing ancestor so
// the probe measures the filesystem that will contain a not-yet-created target.
func existingDestinationFilesystemPath(dest string) (string, error) {
	path, err := filepath.Abs(filepath.Dir(dest))
	if err != nil {
		return "", err
	}
	for {
		info, err := os.Stat(path)
		if err == nil {
			if !info.IsDir() {
				return "", fmt.Errorf("destination ancestor is not a directory: %s", path)
			}
			return path, nil
		}
		if !os.IsNotExist(err) {
			return "", err
		}
		parent := filepath.Dir(path)
		if parent == path {
			return "", fmt.Errorf("no existing destination ancestor")
		}
		path = parent
	}
}

func filesystemAvailableBytes(path string) (uint64, error) {
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return 0, err
	}
	if stat.Bsize <= 0 {
		return 0, fmt.Errorf("filesystem block size unknown")
	}
	blockSize := uint64(stat.Bsize)
	blocks := uint64(stat.Bavail)
	if blocks > ^uint64(0)/blockSize {
		return 0, fmt.Errorf("filesystem available capacity overflow")
	}
	return blocks * blockSize, nil
}

// snapshotInto requires the caller's migration/recovery fence.
func snapshotInto(database *sql.DB, dest string) error {
	if _, err := os.Stat(dest); err == nil {
		return fmt.Errorf("snapshot: destination already exists: %s", dest)
	} else if !os.IsNotExist(err) {
		return fmt.Errorf("snapshot: inspect destination: %w", err)
	}
	if err := checkSnapshotHeadroom(database, dest); err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return fmt.Errorf("snapshot: create dest dir: %w", err)
	}
	// Checkpoint to fold WAL contents into the main DB file. Best-effort:
	// VACUUM INTO works without it, but the snapshot is cleaner with it.
	_, _ = database.Exec(`PRAGMA wal_checkpoint(FULL)`)
	if _, err := database.Exec(`VACUUM INTO ?`, dest); err != nil {
		return fmt.Errorf("snapshot: VACUUM INTO %s: %w", dest, err)
	}
	return nil
}

// migrationLock is an exclusive flock on the database's migration lock file.
// The kernel releases it when its holder exits, including a holder killed
// while SQLite was writing a staging copy.
type migrationLock struct {
	file *os.File
}

// migrationLockPath returns the persistent lock file that gives one process
// at a time ownership of migrating the database at dbPath. It sits beside the
// database, in the directory SQLite itself must write to migrate it, so an
// unusable backup directory does not remove the fence. The file is never
// deleted: a replacement would let two holders lock different inodes.
func migrationLockPath() string {
	return filepath.Join(filepath.Dir(dbPath), "."+filepath.Base(dbPath)+".migration.lock")
}

// acquireMigrationLock blocks until this process exclusively owns migration
// of the current database. The owner holds it from the pending recheck
// through the recovery copy, the migration and retention, and every writer
// of a staging copy or of the migration recovery record, and every automatic
// removal of a recovery copy, happens under it. An error means ownership was
// not obtained.
func acquireMigrationLock() (*migrationLock, error) {
	return lockMigrationFile(syscall.LOCK_EX)
}

func lockMigrationFile(flags int) (*migrationLock, error) {
	path := migrationLockPath()
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open migration lock %s: %w", path, err)
	}
	info, err := file.Stat()
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("inspect migration lock %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		_ = file.Close()
		return nil, fmt.Errorf("migration lock %s is not a regular file", path)
	}
	for {
		err = syscall.Flock(int(file.Fd()), flags)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	if err != nil {
		_ = file.Close()
		return nil, fmt.Errorf("lock migration lock %s: %w", path, err)
	}
	return &migrationLock{file: file}, nil
}

func (l *migrationLock) release() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	if closeErr := l.file.Close(); err == nil {
		err = closeErr
	}
	l.file = nil
	return err
}

func backupBeforeMigration(ctx context.Context, database *sql.DB, fromVersion int) (*recordedCopy, string, error) {
	dir := SnapshotDir()
	ts := time.Now().UTC().Format(recoveryNameTimestampLayout)
	base := fmt.Sprintf("%sv%d-%s", migrationBackupPrefix, fromVersion, ts)
	attempted := filepath.Join(dir, base+".db")
	reportMigrationProgress(MigrationProgressEvent{Phase: "backup_start", FromVersion: fromVersion, Path: attempted})
	// The headroom check runs inside snapshotInto, after writeRecoveryCopy has
	// removed interrupted staging residue whose bytes count against it.
	dest, size, err := writeRecoveryCopy(ctx, database, dir, base, fromVersion, ts)
	if err != nil {
		return nil, attempted, err
	}
	return &recordedCopy{Name: filepath.Base(dest), Size: size}, dest, nil
}

// writeRecoveryCopy removes earlier staging residue, stages a verified copy
// and publishes it under base (with a numeric suffix if that name is taken).
// It returns the published path and size.
func writeRecoveryCopy(ctx context.Context, database *sql.DB, dir, base string, fromVersion int, ts string) (string, int64, error) {
	removed, err := removeRecoveryStagingResidue(dir)
	if len(removed) > 0 {
		slog.Info("removed interrupted recovery copy staging", "paths", removed)
	}
	if err != nil {
		// Writing another staging set beside residue that cannot be removed
		// would add one more set on every failed attempt.
		return "", 0, fmt.Errorf("interrupted staging in %s not cleared; no new copy written: %w", dir, err)
	}
	staging := recoveryStagingPath(dir, fromVersion, ts)
	// Whatever already holds this name or its companions was not written by
	// this call, so it is neither overwritten nor removed on failure.
	taken, err := pathOrCompanionExists(staging)
	if err != nil {
		return "", 0, fmt.Errorf("inspect staging name %s: %w", staging, err)
	}
	if taken {
		return "", 0, fmt.Errorf("staging name %s is already in use", staging)
	}
	observeAutomaticSnapshotHeadroom(dbPath, staging)
	size, err := stageRecoveryCopy(ctx, database, staging, fromVersion)
	if err != nil {
		return "", 0, errors.Join(err, removeRecoveryStagingSet(staging))
	}
	dest, err := publishRecoveryCopy(staging, dir, base)
	if err != nil {
		return "", 0, errors.Join(err, removeRecoveryStagingSet(staging))
	}
	return dest, size, nil
}

// recoveryStagingPath names the staging copy this process writes while it
// owns the migration lock.
func recoveryStagingPath(dir string, fromVersion int, ts string) string {
	return filepath.Join(dir, fmt.Sprintf("%sv%d-%s-%d.db", migrationStagingPrefix, fromVersion, ts, os.Getpid()))
}

// stageRecoveryCopy writes the copy to staging with VACUUM INTO, verifies it
// and returns its size. VACUUM INTO has closed the copy when it returns; the
// copy is accepted only if a separate read-only connection then reads it as a
// complete database at fromVersion and, after that connection closes, no
// SQLite companion remains.
func stageRecoveryCopy(ctx context.Context, database *sql.DB, staging string, fromVersion int) (int64, error) {
	if err := snapshotInto(database, staging); err != nil {
		return 0, err
	}
	version, err := readRecoveryCopyVersion(ctx, staging)
	if err != nil {
		return 0, fmt.Errorf("verify recovery copy: %w", err)
	}
	if version != int64(fromVersion) {
		return 0, fmt.Errorf("verify recovery copy: migration version %d, want %d", version, fromVersion)
	}
	companion, err := sqliteCompanionOf(staging)
	if err != nil {
		return 0, fmt.Errorf("verify recovery copy: %w", err)
	}
	if companion != "" {
		return 0, fmt.Errorf("verify recovery copy: SQLite companion %s remains", companion)
	}
	if err := syncPath(staging); err != nil {
		return 0, fmt.Errorf("sync recovery copy: %w", err)
	}
	info, err := os.Lstat(staging)
	if err != nil {
		return 0, fmt.Errorf("verify recovery copy: %w", err)
	}
	return info.Size(), nil
}

// publishRecoveryCopy renames a verified staging copy to the first free name
// derived from base. A name is free only when neither the file nor any SQLite
// companion of it exists, so publication never joins a foreign companion.
// The caller owns the migration lock, which every publisher holds.
func publishRecoveryCopy(staging, dir, base string) (string, error) {
	for n := 0; n <= maxRecoveryCopyNameSuffix; n++ {
		dest := filepath.Join(dir, base+".db")
		if n > 0 {
			dest = filepath.Join(dir, fmt.Sprintf("%s-%d.db", base, n))
		}
		taken, err := pathOrCompanionExists(dest)
		if err != nil {
			return "", fmt.Errorf("publish recovery copy: %w", err)
		}
		if taken {
			continue
		}
		if err := os.Rename(staging, dest); err != nil {
			return "", fmt.Errorf("publish recovery copy: %w", err)
		}
		// Callers may advance recovery ownership or retire the previous
		// image only after the published name is durable. Keep the
		// completed candidate on an uncertain publication, but report failure.
		if err := syncPath(dir); err != nil {
			return dest, fmt.Errorf("sync backup directory after publishing recovery copy %s: %w", dest, err)
		}
		return dest, nil
	}
	return "", fmt.Errorf("publish recovery copy: no free name for %s after %d suffixes", base, maxRecoveryCopyNameSuffix)
}

// readRecoveryCopyVersion opens a standalone copy read-only and returns its
// applied migration version. It fails unless the file is a rollback-journal
// SQLite database whose size is exactly its page count times its page size,
// which a copy still being written or a truncated one is not, and that holds
// weft's jobs table. A WAL-mode file is refused before opening, because
// reading it would create -wal/-shm companions.
//
// The version is the one migrations.Version reports for the live database.
// Version zero is valid; a failed read is an error, not a version.
func readRecoveryCopyVersion(ctx context.Context, path string) (int64, error) {
	info, err := os.Lstat(path)
	if err != nil {
		return 0, err
	}
	if !info.Mode().IsRegular() {
		return 0, fmt.Errorf("%s is not a regular file", path)
	}
	if err := checkRollbackJournalHeader(path); err != nil {
		return 0, err
	}
	copyDB, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=ro", path))
	if err != nil {
		return 0, fmt.Errorf("open %s: %w", path, err)
	}
	defer copyDB.Close()

	var pageCount, pageSize int64
	if err := copyDB.QueryRowContext(ctx, `PRAGMA page_count`).Scan(&pageCount); err != nil {
		return 0, fmt.Errorf("read page count of %s: %w", path, err)
	}
	if err := copyDB.QueryRowContext(ctx, `PRAGMA page_size`).Scan(&pageSize); err != nil {
		return 0, fmt.Errorf("read page size of %s: %w", path, err)
	}
	if pageCount <= 0 || pageCount*pageSize != info.Size() {
		return 0, fmt.Errorf("%s holds %d bytes, but its header describes %d pages of %d bytes", path, info.Size(), pageCount, pageSize)
	}

	var hasJobsTable bool
	if err := copyDB.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='jobs')`).Scan(&hasJobsTable); err != nil {
		return 0, fmt.Errorf("read schema of %s: %w", path, err)
	}
	if !hasJobsTable {
		return 0, fmt.Errorf("%s has no jobs table", path)
	}

	version, err := migrations.Version(ctx, copyDB)
	if err != nil {
		return 0, fmt.Errorf("read applied migration version of %s: %w", path, err)
	}
	return version, nil
}

// checkRollbackJournalHeader requires the SQLite magic and the legacy
// (rollback-journal) file format bytes at offsets 18 and 19.
func checkRollbackJournalHeader(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	header := make([]byte, 100)
	if _, err := io.ReadFull(f, header); err != nil {
		return fmt.Errorf("read SQLite header of %s: %w", path, err)
	}
	if !bytes.Equal(header[:len(sqliteHeaderMagic)], sqliteHeaderMagic) {
		return fmt.Errorf("%s is not a SQLite database", path)
	}
	if header[18] != 1 || header[19] != 1 {
		return fmt.Errorf("%s is not a rollback-journal database (format bytes %d/%d)", path, header[18], header[19])
	}
	return nil
}

// removeRecoveryStagingResidue deletes staging copies and their SQLite
// companions left in dir by an earlier migration owner. The caller owns the
// migration lock, and every writer of a staging name owns it for the whole
// copy, so any staging file present now belongs to an owner that has exited
// or returned. Only regular files whose names parse as this writer's staging
// names are removed. Lookalike names, symlinks and other non-regular entries
// are retained, as are published copies and companions of any other name.
// Entries that cannot be removed are reported.
func removeRecoveryStagingResidue(dir string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	var removed []string
	var errs []error
	for _, entry := range entries {
		if !isRecoveryStagingName(entry.Name()) {
			continue
		}
		path := filepath.Join(dir, entry.Name())
		info, err := os.Lstat(path)
		if err != nil {
			if !os.IsNotExist(err) {
				errs = append(errs, fmt.Errorf("inspect %s: %w", path, err))
			}
			continue
		}
		if !info.Mode().IsRegular() {
			slog.Warn("staging-named entry is not a regular file; retaining", "path", path, "mode", info.Mode().String())
			continue
		}
		if err := os.Remove(path); err != nil {
			if !os.IsNotExist(err) {
				errs = append(errs, fmt.Errorf("remove %s: %w", path, err))
			}
			continue
		}
		removed = append(removed, path)
	}
	return removed, errors.Join(errs...)
}

// isRecoveryStagingName reports whether name is exactly a name
// recoveryStagingPath produces, or that name with one SQLite companion
// suffix: the staging prefix, v<version>, a valid UTC timestamp and a
// positive pid, each in canonical decimal form.
func isRecoveryStagingName(name string) bool {
	body, ok := strings.CutPrefix(name, migrationStagingPrefix)
	if !ok {
		return false
	}
	for _, suffix := range sqliteCompanionSuffixes {
		if trimmed, ok := strings.CutSuffix(body, suffix); ok {
			body = trimmed
			break
		}
	}
	body, ok = strings.CutSuffix(body, ".db")
	if !ok {
		return false
	}
	fields := strings.Split(body, "-")
	if len(fields) != 4 {
		return false
	}
	if _, ok := parseRecoveryNameVersion(fields[0]); !ok {
		return false
	}
	if !isRecoveryNameTimestamp(fields[1], fields[2]) {
		return false
	}
	pid, ok := parseCanonicalDecimal(fields[3])
	return ok && pid > 0
}

// parsePublishedRecoveryCopyName returns the migration version in a name
// publishRecoveryCopy produces: jobs.db.pre-migration-v<version>-<timestamp>.db,
// optionally with a -<n> collision suffix before .db.
func parsePublishedRecoveryCopyName(name string) (int64, bool) {
	body, ok := strings.CutPrefix(name, migrationBackupPrefix)
	if !ok {
		return 0, false
	}
	body, ok = strings.CutSuffix(body, ".db")
	if !ok {
		return 0, false
	}
	fields := strings.Split(body, "-")
	switch len(fields) {
	case 3:
	case 4:
		n, ok := parseCanonicalDecimal(fields[3])
		if !ok || n < 1 || n > maxRecoveryCopyNameSuffix {
			return 0, false
		}
	default:
		return 0, false
	}
	version, ok := parseRecoveryNameVersion(fields[0])
	if !ok || !isRecoveryNameTimestamp(fields[1], fields[2]) {
		return 0, false
	}
	return version, true
}

func parseRecoveryNameVersion(field string) (int64, bool) {
	digits, ok := strings.CutPrefix(field, "v")
	if !ok {
		return 0, false
	}
	return parseCanonicalDecimal(digits)
}

// parseCanonicalDecimal parses a non-negative decimal written the way
// fmt's %d writes it: digits only, no sign, and no leading zero.
func parseCanonicalDecimal(s string) (int64, bool) {
	if s == "" || len(s) > 18 || (len(s) > 1 && s[0] == '0') {
		return 0, false
	}
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
	}
	n, err := strconv.ParseInt(s, 10, 64)
	return n, err == nil
}

func isRecoveryNameTimestamp(date, clock string) bool {
	ts := date + "-" + clock
	parsed, err := time.Parse(recoveryNameTimestampLayout, ts)
	return err == nil && parsed.Format(recoveryNameTimestampLayout) == ts
}

// removeRecoveryStagingSet removes one staging copy written by this process
// and its SQLite companions after its writer has returned.
func removeRecoveryStagingSet(staging string) error {
	var errs []error
	for _, path := range append([]string{staging}, companionPaths(staging)...) {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			errs = append(errs, fmt.Errorf("remove staging %s: %w", path, err))
		}
	}
	return errors.Join(errs...)
}

func companionPaths(path string) []string {
	paths := make([]string, 0, len(sqliteCompanionSuffixes))
	for _, suffix := range sqliteCompanionSuffixes {
		paths = append(paths, path+suffix)
	}
	return paths
}

// sqliteCompanionOf returns the first SQLite companion present beside path,
// or "" when there is none.
func sqliteCompanionOf(path string) (string, error) {
	for _, companion := range companionPaths(path) {
		if _, err := os.Lstat(companion); err == nil {
			return companion, nil
		} else if !os.IsNotExist(err) {
			return "", fmt.Errorf("inspect SQLite companion %s: %w", companion, err)
		}
	}
	return "", nil
}

func pathOrCompanionExists(path string) (bool, error) {
	if _, err := os.Lstat(path); err == nil {
		return true, nil
	} else if !os.IsNotExist(err) {
		return false, err
	}
	companion, err := sqliteCompanionOf(path)
	return companion != "", err
}

// requireStandaloneFile requires path to be a regular file with no SQLite
// companion.
func requireStandaloneFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s is not a regular file", path)
	}
	companion, err := sqliteCompanionOf(path)
	if err != nil {
		return err
	}
	if companion != "" {
		return fmt.Errorf("%s has SQLite companion %s", path, companion)
	}
	return nil
}

// syncPath flushes a file or directory to stable storage.
func syncPath(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	syncErr := f.Sync()
	if closeErr := f.Close(); syncErr == nil {
		syncErr = closeErr
	}
	return syncErr
}

// ListSnapshots returns standard-named standalone snapshots, newest first.
// Files with SQLite sidecars remain untouched outside snapshot rotation.
func ListSnapshots() ([]string, error) {
	return listBackupsByPrefix(SnapshotDir(), "")
}

// SnapshotPruneEntry describes an excess standalone copy. Recorded retained and
// pending migration copies are excluded even when keep is zero.
type SnapshotPruneEntry struct {
	Path  string
	Bytes int64
	info  os.FileInfo
}

// PlanSnapshotPrune is read-only; apply recomputes the plan under the same fence
// used by migrations and explicit snapshot writers.
func PlanSnapshotPrune(keep int) ([]SnapshotPruneEntry, error) {
	record, err := readMigrationRecoveryRecord()
	if err != nil {
		return nil, err
	}
	var protected [2]string
	copies := [2]*recordedCopy{record.Retained, nil}
	if record.Pending != nil {
		copies[1] = record.Pending.Copy
	}
	for index, copy := range copies {
		if copy == nil {
			continue
		}
		path := filepath.Join(SnapshotDir(), copy.Name)
		info, err := os.Lstat(path)
		if err != nil {
			return nil, fmt.Errorf("recorded recovery copy unavailable: %w", err)
		}
		if !info.Mode().IsRegular() || info.Size() != copy.Size {
			return nil, fmt.Errorf("recorded recovery copy changed: %s", path)
		}
		protected[index] = path
	}
	all, err := ListSnapshots()
	if err != nil {
		return nil, err
	}
	keep = max(keep, 0)
	var plan []SnapshotPruneEntry
	for i, path := range all {
		if i < keep || path == protected[0] || path == protected[1] {
			continue
		}
		info, err := os.Lstat(path)
		if err != nil {
			return nil, err
		}
		plan = append(plan, SnapshotPruneEntry{Path: path, Bytes: info.Size(), info: info})
	}
	return plan, nil
}

// PruneSnapshots refuses active migration/snapshot ownership, then removes only
// excess copies whose identity and standalone state still match its fresh plan.
func PruneSnapshots(keep int) ([]SnapshotPruneEntry, error) {
	lock, err := lockMigrationFile(syscall.LOCK_EX | syscall.LOCK_NB)
	if err != nil {
		return nil, fmt.Errorf("snapshot pruning ownership: %w", err)
	}
	defer lock.release()
	// A prior writer may have installed a new ownership record but failed its
	// directory sync. Make the observed record durable before removing a copy
	// it no longer protects.
	if err := syncPath(filepath.Dir(dbPath)); err != nil {
		return nil, fmt.Errorf("sync recovery ownership before snapshot pruning: %w", err)
	}
	plan, err := PlanSnapshotPrune(keep)
	if err != nil {
		return nil, err
	}
	deleted := make([]SnapshotPruneEntry, 0, len(plan))
	for _, entry := range plan {
		if err := requireStandaloneFile(entry.Path); err != nil {
			return deleted, err
		}
		current, err := os.Lstat(entry.Path)
		if err != nil {
			return deleted, err
		}
		if !os.SameFile(entry.info, current) || entry.Bytes != current.Size() || !entry.info.ModTime().Equal(current.ModTime()) {
			return deleted, fmt.Errorf("snapshot changed during pruning: %s", entry.Path)
		}
		if err := os.Remove(entry.Path); err != nil {
			return deleted, err
		}
		deleted = append(deleted, entry)
	}
	return deleted, nil
}

// listBackupsByPrefix selects standalone snapshots in the owned filename
// namespaces, optionally restricted by prefix, newest first.
func listBackupsByPrefix(dir, prefix string) ([]string, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	type entryInfo struct {
		path  string
		mtime time.Time
	}
	matches := make([]entryInfo, 0, len(entries))
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".db") ||
			(!strings.HasPrefix(name, migrationBackupPrefix) && !strings.HasPrefix(name, manualSnapshotPrefix)) ||
			(prefix != "" && !strings.HasPrefix(name, prefix)) {
			continue
		}
		p := filepath.Join(dir, name)
		companion, err := sqliteCompanionOf(p)
		if err != nil {
			return nil, fmt.Errorf("inspect snapshot sidecar: %w", err)
		}
		if companion != "" {
			slog.Warn("snapshot has SQLite sidecars; retaining outside snapshot rotation", "path", p)
			continue
		}
		info, err := e.Info()
		if err != nil {
			return nil, fmt.Errorf("inspect snapshot %s: %w", p, err)
		}
		if !info.Mode().IsRegular() {
			continue
		}
		matches = append(matches, entryInfo{path: p, mtime: info.ModTime()})
	}
	sort.Slice(matches, func(i, j int) bool {
		return matches[i].mtime.After(matches[j].mtime)
	})
	out := make([]string, len(matches))
	for i, m := range matches {
		out[i] = m.path
	}
	return out, nil
}

// ManualSnapshotPath returns a default path for a manual snapshot taken now.
func ManualSnapshotPath() string {
	ts := time.Now().UTC().Format("20060102-150405")
	return filepath.Join(SnapshotDir(), fmt.Sprintf("%s%s.db", manualSnapshotPrefix, ts))
}
