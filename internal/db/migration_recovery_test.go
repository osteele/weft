package db

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db/migrations"
)

const (
	migrationHelperDBEnv     = "WEFT_DB_MIGRATION_HELPER_DB"
	migrationHelperModeEnv   = "WEFT_DB_MIGRATION_HELPER_MODE"
	migrationHelperPrefixEnv = "WEFT_DB_MIGRATION_HELPER_PREFIX"

	recoverySentinelCommand    = "echo wb325-recovery-sentinel"
	recoverySentinelWorkingDir = "/tmp/wb325-recovery"
)

// TestMigrationRecoveryHelperProcess is a separate migrator process for the
// tests below. Mode "open" runs the production Open against the database and
// reports the schema it ends with. Mode "stage" takes migration ownership,
// leaves the files of an interrupted staging copy, and waits to be killed.
// Mode "interrupt" runs the production Open until the recovery copy covering
// the migration, or its absence, is recorded; then it applies the SQL in
// migrationHelperPrefixEnv to the live database as the durable prefix of the
// migration and waits, still owning migration, to be killed.
func TestMigrationRecoveryHelperProcess(t *testing.T) {
	path := os.Getenv(migrationHelperDBEnv)
	if path == "" {
		t.Skip("helper process for migration recovery tests")
	}
	restore := SetDBPath(path)
	defer restore()
	ctx := context.Background()

	switch mode := os.Getenv(migrationHelperModeEnv); mode {
	case "open":
		fmt.Println("opening")
		database, err := Open()
		if err != nil {
			fmt.Fprintf(os.Stderr, "open: %v\n", err)
			os.Exit(3)
		}
		pending, err := migrations.HasPending(ctx, database)
		if err != nil {
			fmt.Fprintf(os.Stderr, "check pending: %v\n", err)
			os.Exit(3)
		}
		version, err := migrations.Version(ctx, database)
		if err != nil {
			fmt.Fprintf(os.Stderr, "read migrated version: %v\n", err)
			os.Exit(3)
		}
		fmt.Printf("migrated version=%d pending=%t\n", version, pending)
		if err := database.Close(); err != nil {
			fmt.Fprintf(os.Stderr, "close: %v\n", err)
			os.Exit(3)
		}
	case "stage":
		lock, err := acquireMigrationLock()
		if err != nil {
			fmt.Fprintf(os.Stderr, "lock: %v\n", err)
			os.Exit(3)
		}
		// Keeps the lock file reachable, so no finalizer closes it early.
		defer func() { _ = lock.release() }()
		// The first page of the live database stands in for the prefix
		// VACUUM INTO had written when its process was killed, beside the
		// rollback journal SQLite keeps while writing the copy.
		live, err := os.ReadFile(path)
		if err != nil || len(live) < 4096 {
			fmt.Fprintf(os.Stderr, "read live database: %d bytes, %v\n", len(live), err)
			os.Exit(3)
		}
		if err := os.MkdirAll(SnapshotDir(), 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "create backup directory: %v\n", err)
			os.Exit(3)
		}
		staging := recoveryStagingPath(SnapshotDir(), int(migrations.Target()-1), "20260101-000000")
		if err := os.WriteFile(staging, live[:4096], 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write staging: %v\n", err)
			os.Exit(3)
		}
		if err := os.WriteFile(staging+"-journal", []byte("interrupted journal"), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write staging journal: %v\n", err)
			os.Exit(3)
		}
		fmt.Println("staged")
		// Not select{}: with no other goroutine the runtime aborts it as a
		// deadlock, which would release the lock before the kill.
		time.Sleep(time.Hour)
	case "interrupt":
		prefix := os.Getenv(migrationHelperPrefixEnv)
		SetMigrationProgressReporter(func(event MigrationProgressEvent) {
			switch event.Phase {
			case "backup_done", "backup_failed", "backup_resumed":
			default:
				return
			}
			live, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(30000)")
			if err != nil {
				fmt.Fprintf(os.Stderr, "open live database: %v\n", err)
				os.Exit(3)
			}
			if _, err := live.Exec(prefix); err != nil {
				fmt.Fprintf(os.Stderr, "apply interrupted migration prefix: %v\n", err)
				os.Exit(3)
			}
			if err := live.Close(); err != nil {
				fmt.Fprintf(os.Stderr, "close live database: %v\n", err)
				os.Exit(3)
			}
			fmt.Println("interrupted")
			time.Sleep(time.Hour)
		})
		fmt.Println("opening")
		database, err := Open()
		if err == nil {
			_ = database.Close()
		}
		fmt.Fprintf(os.Stderr, "Open returned before the interruption point: %v\n", err)
		os.Exit(3)
	default:
		fmt.Fprintf(os.Stderr, "unknown helper mode %q\n", mode)
		os.Exit(3)
	}
}

func TestOpen_ConcurrentMigrationProcessesShareOneRecoveryCopy(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))

	// Holding the database's migration lock makes both callers start from the
	// pre-migration schema and contend for the same ownership.
	lock, err := acquireMigrationLock()
	if err != nil {
		t.Fatalf("acquire migration lock: %v", err)
	}
	t.Cleanup(func() { _ = lock.release() })
	first := startMigrationHelper(t, dbFile, "open")
	second := startMigrationHelper(t, dbFile, "open")
	first.waitFor(t, first.opening, "opening")
	second.waitFor(t, second.opening, "opening")

	// Neither caller can copy or migrate while another process owns the lock.
	select {
	case <-first.finished:
		t.Fatalf("first caller finished while the lock was held: %v\n%s", first.err, first.stderr.String())
	case <-second.finished:
		t.Fatalf("second caller finished while the lock was held: %v\n%s", second.err, second.stderr.String())
	case <-time.After(300 * time.Millisecond):
	}
	if copies := automaticRecoveryCopies(t); len(copies) != 0 {
		t.Fatalf("recovery copies written while the lock was held: %v", copies)
	}
	if got := liveMigrationVersion(t, dbFile); got != migrations.Target()-1 {
		t.Fatalf("database at version %d while the lock was held, want %d", got, migrations.Target()-1)
	}
	if err := lock.release(); err != nil {
		t.Fatalf("release migration lock: %v", err)
	}

	for _, helper := range []*migrationHelper{first, second} {
		version, pending := helper.result(t)
		if version != migrations.Target() || pending {
			t.Fatalf("caller ended at version %d pending=%t, want version %d with nothing pending", version, pending, migrations.Target())
		}
	}

	copies := automaticRecoveryCopies(t)
	if len(copies) != 1 {
		t.Fatalf("automatic recovery copies = %v, want exactly one", copies)
	}
	if got, want := backupDirNames(t), sortedNames(filepath.Base(copies[0])); !slices.Equal(got, want) {
		t.Fatalf("backup directory = %v, want only %v", got, want)
	}
	assertPreMigrationRecoveryCopy(t, copies[0])
	if got := recoverySentinelRows(t, dbFile); got != 1 {
		t.Fatalf("live database sentinel rows = %d, want 1", got)
	}
}

func TestOpen_WaitsForWriterDuringWALInitialization(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	writer, err := sql.Open("sqlite", "file:"+dbFile+"?_pragma=busy_timeout(30000)")
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	conn, err := writer.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	var mode string
	if err := conn.QueryRowContext(t.Context(), "PRAGMA journal_mode=DELETE").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if mode != "delete" {
		t.Fatalf("fixture journal mode = %q, want delete", mode)
	}
	if _, err := conn.ExecContext(t.Context(), "BEGIN IMMEDIATE"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = conn.ExecContext(context.Background(), "ROLLBACK") }()

	caller := startMigrationHelper(t, dbFile, "open")
	caller.waitFor(t, caller.opening, "opening")
	select {
	case <-caller.finished:
		t.Fatalf("Open failed instead of waiting for the startup writer: %v\n%s", caller.err, caller.stderr.String())
	case <-time.After(300 * time.Millisecond):
	}
	if _, err := conn.ExecContext(t.Context(), "ROLLBACK"); err != nil {
		t.Fatal(err)
	}
	version, pending := caller.result(t)
	if version != migrations.Target() || pending {
		t.Fatalf("Open after writer release: version=%d pending=%t, want version=%d pending=false", version, pending, migrations.Target())
	}
	if got := recoverySentinelRows(t, dbFile); got != 1 {
		t.Fatalf("application rows after migration = %d, want 1", got)
	}
}

// A process that cannot obtain migration ownership must not migrate: the
// database stays at its pre-migration version and the existing recovery copy
// is untouched. Only the lock is unusable here; the database and backup
// directories stay writable.
func TestOpen_MigrationOwnershipFailureDoesNotMigrate(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	prior := migrateWithRecoveryCopy(t)
	priorDigest := fileDigest(t, prior)
	revertLatestMigrationForTest(t)

	// A directory where the lock file belongs cannot be opened as the lock.
	lockPath := migrationLockPath()
	if err := os.Remove(lockPath); err != nil && !os.IsNotExist(err) {
		t.Fatalf("remove migration lock file: %v", err)
	}
	if err := os.Mkdir(lockPath, 0o700); err != nil {
		t.Fatalf("occupy migration lock path: %v", err)
	}

	var phases []string
	restoreReporter := SetMigrationProgressReporter(func(event MigrationProgressEvent) {
		phases = append(phases, event.Phase)
	})
	database, err := Open()
	restoreReporter()
	if err == nil {
		version, versionErr := migrations.Version(t.Context(), database)
		_ = database.Close()
		t.Fatalf("Open succeeded without migration ownership; database at version %d (%v)", version, versionErr)
	}
	if len(phases) != 0 {
		t.Fatalf("progress phases without migration ownership = %v, want none", phases)
	}
	if got := liveMigrationVersion(t, dbFile); got != migrations.Target()-1 {
		t.Fatalf("database at version %d after refused ownership, want %d", got, migrations.Target()-1)
	}
	if got := recoverySentinelRows(t, dbFile); got != 1 {
		t.Fatalf("live database sentinel rows = %d, want 1", got)
	}
	if got, want := backupDirNames(t), sortedNames(filepath.Base(prior)); !slices.Equal(got, want) {
		t.Fatalf("backup directory = %v, want only %v", got, want)
	}
	if got := fileDigest(t, prior); got != priorDigest {
		t.Fatal("prior recovery copy changed")
	}

	// With ownership available again the same database migrates.
	if err := os.Remove(lockPath); err != nil {
		t.Fatal(err)
	}
	database, err = Open()
	if err != nil {
		t.Fatalf("Open once ownership is available: %v", err)
	}
	if got, err := migrations.Version(t.Context(), database); err != nil || got != migrations.Target() {
		t.Fatalf("migrated version = %d (%v), want %d", got, err, migrations.Target())
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
}

// A backup directory that accepts no new entries makes the copy fail, but the
// migration still waits for ownership, then runs, and the prior copy remains
// the only one.
func TestOpen_FailedRecoveryCopyStillMigratesUnderOwnershipAndKeepsPriorCopy(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses the directory permissions that make the copy fail")
	}
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	prior := migrateWithRecoveryCopy(t)
	priorDigest := fileDigest(t, prior)

	dir := SnapshotDir()
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatalf("make backup directory read-only: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

	// Each failed copy must leave the same directory behind, however often
	// the migration is retried.
	for attempt := 1; attempt <= 2; attempt++ {
		revertLatestMigrationForTest(t)

		lock, err := acquireMigrationLock()
		if err != nil {
			t.Fatalf("attempt %d: acquire migration lock: %v", attempt, err)
		}
		var mu sync.Mutex
		var phases []string
		restoreReporter := SetMigrationProgressReporter(func(event MigrationProgressEvent) {
			mu.Lock()
			phases = append(phases, event.Phase)
			mu.Unlock()
		})
		opened := make(chan error, 1)
		openDone := make(chan struct{})
		go func() {
			defer close(openDone)
			database, err := Open()
			if err == nil {
				version, versionErr := migrations.Version(context.Background(), database)
				err = versionErr
				if err == nil && version != migrations.Target() {
					err = fmt.Errorf("migrated version = %d, want %d", version, migrations.Target())
				}
				err = errors.Join(err, database.Close())
			}
			opened <- err
		}()
		// Release a blocked Open before the reporter and database path are
		// restored on an early failure.
		t.Cleanup(func() {
			_ = lock.release()
			<-openDone
		})
		t.Cleanup(restoreReporter)

		select {
		case err := <-opened:
			t.Fatalf("attempt %d: Open finished while another owner held migration: %v", attempt, err)
		case <-time.After(300 * time.Millisecond):
		}
		if got := liveMigrationVersion(t, dbFile); got != migrations.Target()-1 {
			t.Fatalf("attempt %d: database at version %d while another owner held migration, want %d", attempt, got, migrations.Target()-1)
		}
		if err := lock.release(); err != nil {
			t.Fatalf("attempt %d: release migration lock: %v", attempt, err)
		}
		select {
		case err := <-opened:
			if err != nil {
				t.Fatalf("attempt %d: Open with an unwritable backup directory: %v", attempt, err)
			}
		case <-time.After(60 * time.Second):
			t.Fatalf("attempt %d: Open did not finish after ownership was released", attempt)
		}

		mu.Lock()
		got := slices.Clone(phases)
		mu.Unlock()
		if !slices.Contains(got, "backup_failed") || slices.Contains(got, "backup_done") || !slices.Contains(got, "migration_done") {
			t.Fatalf("attempt %d: progress phases = %v, want a failed backup and a completed migration", attempt, got)
		}
		if got, want := backupDirNames(t), sortedNames(filepath.Base(prior)); !slices.Equal(got, want) {
			t.Fatalf("attempt %d: backup directory = %v, want only %v", attempt, got, want)
		}
		if got := fileDigest(t, prior); got != priorDigest {
			t.Fatalf("attempt %d: prior recovery copy changed", attempt)
		}
	}
	assertPreMigrationRecoveryCopy(t, prior)
}

func TestOpen_LaterMigrationReplacesOnlyObsoleteRecoveryCopy(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	obsolete := migrateWithRecoveryCopy(t)
	dir := SnapshotDir()

	database, err := Open()
	if err != nil {
		t.Fatal(err)
	}
	manual := ManualSnapshotPath()
	if err := Snapshot(database, manual); err != nil {
		t.Fatalf("manual snapshot: %v", err)
	}
	// A standalone automatic copy of a schema newer than the database being
	// migrated belongs to another history of it.
	newer := filepath.Join(dir, fmt.Sprintf("%sv%d-20260101-000000.db", migrationBackupPrefix, migrations.Target()))
	if err := Snapshot(database, newer); err != nil {
		t.Fatalf("newer-schema copy: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	foreign := map[string]string{
		// A copy whose writer may still be active, and a journal whose copy
		// is gone: neither is evidence that deletion is safe.
		"jobs.db.pre-migration-v80-20260101-000000.db":         "copy with live journal",
		"jobs.db.pre-migration-v80-20260101-000000.db-journal": "journal",
		"jobs.db.pre-migration-v81-20260101-000000.db-journal": "orphan journal",
		"notes.txt": "unrelated",
	}
	for name, content := range foreign {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	preserved := map[string]string{manual: fileDigest(t, manual), newer: fileDigest(t, newer)}
	for name := range foreign {
		path := filepath.Join(dir, name)
		preserved[path] = fileDigest(t, path)
	}

	revertLatestMigrationForTest(t)
	database, err = Open()
	if err != nil {
		t.Fatalf("Open for the later migration: %v", err)
	}
	if got, err := migrations.Version(t.Context(), database); err != nil || got != migrations.Target() {
		t.Fatalf("migrated version = %d (%v), want %d", got, err, migrations.Target())
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Lstat(obsolete); !os.IsNotExist(err) {
		t.Fatalf("obsolete recovery copy %s still present: %v", obsolete, err)
	}
	var replacement string
	for _, path := range automaticRecoveryCopies(t) {
		switch path {
		case newer:
		case obsolete:
			t.Fatalf("obsolete recovery copy listed: %s", path)
		default:
			if replacement != "" {
				t.Fatalf("more than one new recovery copy: %s and %s", replacement, path)
			}
			replacement = path
		}
	}
	if replacement == "" {
		t.Fatal("later migration published no recovery copy")
	}
	for path, digest := range preserved {
		if got := fileDigest(t, path); got != digest {
			t.Fatalf("%s changed", path)
		}
	}
	for _, name := range backupDirNames(t) {
		if strings.HasPrefix(name, migrationStagingPrefix) {
			t.Fatalf("staging residue %s left after a successful migration", name)
		}
	}
	assertPreMigrationRecoveryCopy(t, replacement)
	assertRetainedRecoveryCopy(t, replacement)
}

// A database with no applied migration is at the known version zero: its copy
// is recorded and, once superseded, retired like any other. A recorded copy
// whose version history cannot be read has no known version and is kept.
func TestMigrationRecoveryRecordsVersionZeroAndKeepsUnreadableHistory(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	ctx := t.Context()
	source, err := sql.Open("sqlite", dbFile)
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	if _, err := source.Exec(`DELETE FROM goose_db_version WHERE version_id != 0`); err != nil {
		t.Fatal(err)
	}
	version, err := migrations.Version(ctx, source)
	if err != nil || version != 0 {
		t.Fatalf("fixture version = %d (%v), want zero", version, err)
	}
	if err := os.MkdirAll(SnapshotDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	unreadable := writeFixtureCopy(t, source, filepath.Join(SnapshotDir(), migrationBackupPrefix+"v0-20260101-000002.db"), func(copyDB *sql.DB) error {
		_, err := copyDB.Exec(`ALTER TABLE goose_db_version RENAME COLUMN version_id TO unreadable_version`)
		return err
	})
	unreadableInfo, err := os.Lstat(unreadable)
	if err != nil {
		t.Fatal(err)
	}
	unreadableDigest := fileDigest(t, unreadable)
	if _, err := writeMigrationRecoveryRecord(migrationRecoveryRecord{
		Retained: &recordedCopy{Name: filepath.Base(unreadable), Size: unreadableInfo.Size()},
	}); err != nil {
		t.Fatal(err)
	}

	lock, err := acquireMigrationLock()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.release()
	// Each sequence is claimed and completed without migrating: what is under
	// test is the version-zero copy and its retention.
	sequenceCopy := func() recordedCopy {
		t.Helper()
		sequence, err := claimRecoverySequence(ctx, source, version, migrations.Target(), true)
		if err != nil {
			t.Fatalf("claim migration from version zero: %v", err)
		}
		if sequence.record.Pending == nil || sequence.record.Pending.Copy == nil {
			t.Fatal("a known version-zero database did not produce a recorded recovery copy")
		}
		taken := *sequence.record.Pending.Copy
		sequence.complete(ctx)
		return taken
	}

	first := sequenceCopy()
	firstPath := filepath.Join(SnapshotDir(), first.Name)
	if got := liveMigrationVersion(t, firstPath); got != 0 {
		t.Fatalf("recovery version = %d, want zero", got)
	}
	if got := recoverySentinelRows(t, firstPath); got != 1 {
		t.Fatalf("version-zero recovery copy has %d application rows, want one", got)
	}
	if got := fileDigest(t, unreadable); got != unreadableDigest {
		t.Fatal("recorded copy with unreadable version history was modified or removed")
	}

	second := sequenceCopy()
	if second.Name == first.Name {
		t.Fatalf("second sequence reused name %s", first.Name)
	}
	if _, err := os.Lstat(firstPath); !os.IsNotExist(err) {
		t.Fatalf("superseded version-zero copy remains: %v", err)
	}
	if got := liveMigrationVersion(t, filepath.Join(SnapshotDir(), second.Name)); got != 0 {
		t.Fatalf("second recovery version = %d, want zero", got)
	}
	record, err := readMigrationRecoveryRecord()
	if err != nil {
		t.Fatal(err)
	}
	if record.Pending != nil || record.Retained == nil || *record.Retained != second {
		t.Fatalf("record after completion = %+v, want only %+v retained", record, second)
	}
	if got := fileDigest(t, unreadable); got != unreadableDigest {
		t.Fatal("copy with unreadable version history was modified or removed")
	}
}

// Retention removes only the copy the recovery record retained from the
// previous migration, after it verifies under its published name at the
// applied version, as migrations.Version reports it, in that name. Every copy
// the record does not name is kept, including a verified one: it may be the
// only clean image of a migration interrupted before records existed.
func TestOpen_RetentionRemovesOnlyTheRecordedCopy(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	dir := SnapshotDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	from := migrations.Target() - 1
	published := func(version int64, second int) string {
		return filepath.Join(dir, fmt.Sprintf("%sv%d-20260101-0000%02d.db", migrationBackupPrefix, version, second))
	}

	source, err := sql.Open("sqlite", "file:"+dbFile)
	if err != nil {
		t.Fatal(err)
	}
	// The fixture's history already contains the latest migration applied and
	// reverted. Migrating this copy forward and back again repeats that, and
	// its applied version is still the one before the reverted migration.
	reverted := published(from, 1)
	writeFixtureCopy(t, source, reverted, func(copyDB *sql.DB) error {
		if err := migrations.Up(t.Context(), copyDB); err != nil {
			return err
		}
		return migrations.DownTo(t.Context(), copyDB, from)
	})
	retained := map[string]string{
		"empty history": writeFixtureCopy(t, source, published(from, 2), func(copyDB *sql.DB) error {
			_, err := copyDB.Exec(`DELETE FROM goose_db_version`)
			return err
		}),
		"no history": writeFixtureCopy(t, source, published(from, 3), func(copyDB *sql.DB) error {
			_, err := copyDB.Exec(`DROP TABLE goose_db_version`)
			return err
		}),
		"name claims an older version": writeFixtureCopy(t, source, published(from-1, 4), nil),
		"lookalike name":               writeFixtureCopy(t, source, filepath.Join(dir, fmt.Sprintf("%sv%d-user-notes.db", migrationBackupPrefix, from)), nil),
		"unrecorded verified copy":     writeFixtureCopy(t, source, published(from, 6), nil),
	}
	if err := source.Close(); err != nil {
		t.Fatal(err)
	}
	revertedInfo, err := os.Lstat(reverted)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := writeMigrationRecoveryRecord(migrationRecoveryRecord{
		Retained: &recordedCopy{Name: filepath.Base(reverted), Size: revertedInfo.Size()},
	}); err != nil {
		t.Fatal(err)
	}
	// A SQLite file with a version history but no weft schema.
	foreignDB := published(from, 5)
	foreign, err := sql.Open("sqlite", "file:"+foreignDB)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := foreign.Exec(`CREATE TABLE goose_db_version (id INTEGER PRIMARY KEY AUTOINCREMENT, version_id INTEGER NOT NULL, is_applied INTEGER NOT NULL, tstamp TIMESTAMP DEFAULT (datetime('now')))`); err != nil {
		t.Fatalf("write foreign database: %v", err)
	}
	if _, err := foreign.Exec(`INSERT INTO goose_db_version (version_id, is_applied) VALUES (0, 1), (?, 1)`, from); err != nil {
		t.Fatalf("write foreign database history: %v", err)
	}
	if err := foreign.Close(); err != nil {
		t.Fatal(err)
	}
	retained["no jobs table"] = foreignDB

	if got, err := readRecoveryCopyVersion(t.Context(), reverted); err != nil || got != from {
		t.Fatalf("reverted-history copy version = %d, %v; want %d", got, err, from)
	}
	digests := make(map[string]string, len(retained))
	for what, path := range retained {
		if _, err := os.Lstat(path + "-journal"); !os.IsNotExist(err) {
			t.Fatalf("%s copy kept a journal: %v", what, err)
		}
		digests[what] = fileDigest(t, path)
	}

	database, err := Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if got, err := migrations.Version(t.Context(), database); err != nil || got != migrations.Target() {
		t.Fatalf("migrated version = %d (%v), want %d", got, err, migrations.Target())
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := os.Lstat(reverted); !os.IsNotExist(err) {
		t.Fatalf("superseded recorded reverted-history copy %s still present: %v", reverted, err)
	}
	for what, path := range retained {
		if got := fileDigest(t, path); got != digests[what] {
			t.Fatalf("%s copy %s changed", what, path)
		}
	}
	var fresh []string
	for _, path := range automaticRecoveryCopies(t) {
		known := false
		for _, kept := range retained {
			known = known || path == kept
		}
		if !known {
			fresh = append(fresh, path)
		}
	}
	if len(fresh) != 1 {
		t.Fatalf("new recovery copies = %v, want exactly one", fresh)
	}
	assertPreMigrationRecoveryCopy(t, fresh[0])
	assertRetainedRecoveryCopy(t, fresh[0])
}

// A recorded copy is retired only while it is still exactly the recorded copy.
// One whose content no longer matches its name, or whose size changed since
// it was recorded, is kept when the next migration succeeds.
func TestOpen_RetentionKeepsRecordedCopyThatNoLongerMatches(t *testing.T) {
	for name, record := range map[string]func(t *testing.T, source *sql.DB, dir string) (string, recordedCopy){
		"name claims an older version": func(t *testing.T, source *sql.DB, dir string) (string, recordedCopy) {
			path := writeFixtureCopy(t, source, filepath.Join(dir, fmt.Sprintf("%sv%d-20260101-000001.db", migrationBackupPrefix, migrations.Target()-2)), nil)
			info, err := os.Lstat(path)
			if err != nil {
				t.Fatal(err)
			}
			return path, recordedCopy{Name: filepath.Base(path), Size: info.Size()}
		},
		"size changed since it was recorded": func(t *testing.T, source *sql.DB, dir string) (string, recordedCopy) {
			path := writeFixtureCopy(t, source, filepath.Join(dir, fmt.Sprintf("%sv%d-20260101-000001.db", migrationBackupPrefix, migrations.Target()-1)), nil)
			info, err := os.Lstat(path)
			if err != nil {
				t.Fatal(err)
			}
			return path, recordedCopy{Name: filepath.Base(path), Size: info.Size() + 4096}
		},
	} {
		t.Run(name, func(t *testing.T) {
			dbFile := seedRecoveryFixture(t)
			t.Cleanup(SetDBPath(dbFile))
			dir := SnapshotDir()
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			source, err := sql.Open("sqlite", "file:"+dbFile)
			if err != nil {
				t.Fatal(err)
			}
			path, recorded := record(t, source, dir)
			if err := source.Close(); err != nil {
				t.Fatal(err)
			}
			if _, err := writeMigrationRecoveryRecord(migrationRecoveryRecord{Retained: &recorded}); err != nil {
				t.Fatal(err)
			}
			digest := fileDigest(t, path)

			database, err := Open()
			if err != nil {
				t.Fatalf("Open: %v", err)
			}
			if err := database.Close(); err != nil {
				t.Fatal(err)
			}
			if got := fileDigest(t, path); got != digest {
				t.Fatalf("recorded copy %s that no longer matches its record was changed or removed", path)
			}
			copies := automaticRecoveryCopies(t)
			if len(copies) != 2 {
				t.Fatalf("automatic recovery copies = %v, want the mismatched copy and one new copy", copies)
			}
			for _, copyPath := range copies {
				if copyPath != path {
					assertPreMigrationRecoveryCopy(t, copyPath)
					assertRetainedRecoveryCopy(t, copyPath)
				}
			}
		})
	}
}

// A migration interrupted after its first statements — here the durable
// prefix of v87, which drops job_status and authoritative_job_attempts before
// recreating them while goose still records v86 — is retried through Open.
// The copy kept afterwards is the image taken before the first attempt: it
// restores the complete v86 schema and the application data, and the
// restored database upgrades again.
func TestOpen_RetryAfterInterruptedViewRefreshKeepsCleanPreImage(t *testing.T) {
	const cleanVersion = 86
	ctx := t.Context()
	dbFile := filepath.Join(t.TempDir(), "jobs.db")
	raw, err := sql.Open("sqlite", "file:"+dbFile)
	if err != nil {
		t.Fatal(err)
	}
	if err := migrations.UpTo(ctx, raw, cleanVersion); err != nil {
		t.Fatalf("prepare v%d database: %v", cleanVersion, err)
	}
	result, err := raw.Exec(`INSERT INTO jobs (working_dir, command, tombstoned) VALUES (?, ?, 0)`, recoverySentinelWorkingDir, recoverySentinelCommand)
	if err != nil {
		t.Fatalf("insert application job: %v", err)
	}
	jobID, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`INSERT INTO job_attempts (job_id, attempt_number, host, status, queued_at) VALUES (?, 1, '', 'queued', ?)`, jobID, time.Now().Unix()); err != nil {
		t.Fatalf("insert application attempt: %v", err)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(SetDBPath(dbFile))
	cleanSchema := schemaRows(t, "file:"+dbFile)
	for _, view := range []string{"authoritative_job_attempts", "job_status"} {
		if !slices.ContainsFunc(cleanSchema, func(row string) bool { return strings.HasPrefix(row, "view\x00"+view+"\x00") }) {
			t.Fatalf("v%d fixture has no %s view", cleanVersion, view)
		}
	}

	interruptMigrationAfterOwnership(t, dbFile, `DROP VIEW IF EXISTS job_status; DROP VIEW IF EXISTS authoritative_job_attempts`)
	if got := liveVersion(t, dbFile); got != cleanVersion {
		t.Fatalf("interrupted database at version %d, want %d", got, cleanVersion)
	}
	if views := liveViewNames(t, dbFile); slices.Contains(views, "job_status") || slices.Contains(views, "authoritative_job_attempts") {
		t.Fatalf("interrupted database still has authoritative views: %v", views)
	}
	copies := automaticRecoveryCopies(t)
	if len(copies) != 1 {
		t.Fatalf("automatic recovery copies after the interrupted attempt = %v, want exactly one", copies)
	}
	original := copies[0]
	originalDigest := fileDigest(t, original)

	database, err := Open()
	if err != nil {
		t.Fatalf("retry Open: %v", err)
	}
	if got, err := migrations.Version(ctx, database); err != nil || got != migrations.Target() {
		t.Fatalf("retried version = %d (%v), want %d", got, err, migrations.Target())
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	if got, want := backupDirNames(t), sortedNames(filepath.Base(original)); !slices.Equal(got, want) {
		t.Fatalf("backup directory after the retry = %v, want only the original image %v", got, want)
	}
	if got := fileDigest(t, original); got != originalDigest {
		t.Fatal("original recovery image changed during the retry")
	}
	assertRetainedRecoveryCopy(t, original)

	// Restore the retained image as a stopped operator would: copy it over a
	// database path.
	restoredFile := filepath.Join(t.TempDir(), "jobs.db")
	content, err := os.ReadFile(original)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(restoredFile, content, 0o600); err != nil {
		t.Fatal(err)
	}
	if got := schemaRows(t, "file:"+restoredFile+"?mode=ro"); !slices.Equal(got, cleanSchema) {
		t.Fatalf("restored schema differs from the v%d schema before the first attempt:\n got %q\nwant %q", cleanVersion, got, cleanSchema)
	}
	restored, err := sql.Open("sqlite", "file:"+restoredFile+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := migrations.Version(ctx, restored); err != nil || got != cleanVersion {
		t.Fatalf("restored version = %d (%v), want %d", got, err, cleanVersion)
	}
	var workingDir string
	if err := restored.QueryRow(`SELECT working_dir FROM job_status WHERE command = ?`, recoverySentinelCommand).Scan(&workingDir); err != nil {
		t.Fatalf("read application job through restored job_status: %v", err)
	}
	if workingDir != recoverySentinelWorkingDir {
		t.Fatalf("restored job working_dir = %q, want %q", workingDir, recoverySentinelWorkingDir)
	}
	var attempts int
	if err := restored.QueryRow(`SELECT COUNT(*) FROM authoritative_job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatalf("read restored authoritative_job_attempts: %v", err)
	}
	if attempts != 1 {
		t.Fatalf("restored authoritative attempts = %d, want 1", attempts)
	}
	if err := restored.Close(); err != nil {
		t.Fatal(err)
	}

	restorePath := SetDBPath(restoredFile)
	upgraded, err := Open()
	if err != nil {
		restorePath()
		t.Fatalf("upgrade restored image through Open: %v", err)
	}
	version, versionErr := migrations.Version(ctx, upgraded)
	var upgradedDir string
	rowErr := upgraded.QueryRow(`SELECT working_dir FROM job_status WHERE command = ?`, recoverySentinelCommand).Scan(&upgradedDir)
	closeErr := upgraded.Close()
	restorePath()
	if versionErr != nil || version != migrations.Target() {
		t.Fatalf("upgraded restored version = %d (%v), want %d", version, versionErr, migrations.Target())
	}
	if rowErr != nil || upgradedDir != recoverySentinelWorkingDir {
		t.Fatalf("upgraded restored job working_dir = %q (%v), want %q", upgradedDir, rowErr, recoverySentinelWorkingDir)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
}

// Interrupted attempts that change only data leave the version and schema as
// they were. Repeated attempts of that one migration keep the image taken
// before the first and write no further copy.
func TestOpen_RepeatedInterruptedDataChangesKeepFirstRecoveryImage(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	from := migrations.Target() - 1
	cleanSchema := schemaRows(t, "file:"+dbFile)

	var original, originalDigest string
	partialDirs := []string{"/tmp/wb325-partial-1", "/tmp/wb325-partial-2"}
	for attempt, partialDir := range partialDirs {
		interruptMigrationAfterOwnership(t, dbFile, fmt.Sprintf(`UPDATE jobs SET working_dir = '%s' WHERE command = '%s'`, partialDir, recoverySentinelCommand))
		if got := liveVersion(t, dbFile); got != from {
			t.Fatalf("attempt %d: database at version %d, want %d", attempt+1, got, from)
		}
		if got := schemaRows(t, "file:"+dbFile); !slices.Equal(got, cleanSchema) {
			t.Fatalf("attempt %d: the data-only prefix changed the schema", attempt+1)
		}
		if got := liveWorkingDir(t, dbFile); got != partialDir {
			t.Fatalf("attempt %d: live working_dir = %q, want %q", attempt+1, got, partialDir)
		}
		copies := automaticRecoveryCopies(t)
		if len(copies) != 1 {
			t.Fatalf("attempt %d: automatic recovery copies = %v, want exactly one", attempt+1, copies)
		}
		if got, want := backupDirNames(t), sortedNames(filepath.Base(copies[0])); !slices.Equal(got, want) {
			t.Fatalf("attempt %d: backup directory = %v, want only %v", attempt+1, got, want)
		}
		if attempt == 0 {
			original, originalDigest = copies[0], fileDigest(t, copies[0])
		} else if copies[0] != original || fileDigest(t, original) != originalDigest {
			t.Fatalf("attempt %d: recovery copy %s is not the original image %s", attempt+1, copies[0], original)
		}
		assertPreMigrationRecoveryCopy(t, original)
	}

	database, err := Open()
	if err != nil {
		t.Fatalf("retry Open: %v", err)
	}
	if got, err := migrations.Version(t.Context(), database); err != nil || got != migrations.Target() {
		t.Fatalf("retried version = %d (%v), want %d", got, err, migrations.Target())
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	if got, want := backupDirNames(t), sortedNames(filepath.Base(original)); !slices.Equal(got, want) {
		t.Fatalf("backup directory after the retry = %v, want only the original image %v", got, want)
	}
	if got := fileDigest(t, original); got != originalDigest {
		t.Fatal("original recovery image changed during the retry")
	}
	assertPreMigrationRecoveryCopy(t, original)
	if got := schemaRows(t, "file:"+original+"?mode=ro"); !slices.Equal(got, cleanSchema) {
		t.Fatal("retained recovery image does not hold the pre-migration schema")
	}
	assertRetainedRecoveryCopy(t, original)
	if got := liveWorkingDir(t, dbFile); got != partialDirs[len(partialDirs)-1] {
		t.Fatalf("live working_dir after the retry = %q, want the last live value %q", got, partialDirs[len(partialDirs)-1])
	}
}

// A migration whose copy failed before its first attempt has no recovery
// image. A retry after that attempt was interrupted does not copy the partial
// state as one, even once the backup directory accepts a copy again.
func TestOpen_RetryOfMigrationWithoutRecoveryCopyDoesNotCopyPartialState(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses the directory permissions that make the copy fail")
	}
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	dir := SnapshotDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatalf("make backup directory read-only: %v", err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })

	interruptMigrationAfterOwnership(t, dbFile, fmt.Sprintf(`UPDATE jobs SET working_dir = '/tmp/wb325-partial' WHERE command = '%s'`, recoverySentinelCommand))
	if names := backupDirNames(t); len(names) != 0 {
		t.Fatalf("backup directory after the failed copy = %v, want empty", names)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}

	var phases []string
	restoreReporter := SetMigrationProgressReporter(func(event MigrationProgressEvent) {
		phases = append(phases, event.Phase)
	})
	database, err := Open()
	restoreReporter()
	if err != nil {
		t.Fatalf("retry Open: %v", err)
	}
	if got, err := migrations.Version(t.Context(), database); err != nil || got != migrations.Target() {
		t.Fatalf("retried version = %d (%v), want %d", got, err, migrations.Target())
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	if slices.Contains(phases, "backup_start") || slices.Contains(phases, "backup_done") {
		t.Fatalf("retry phases = %v; the partial state was copied", phases)
	}
	if names := backupDirNames(t); len(names) != 0 {
		t.Fatalf("backup directory after the retry = %v; a recovery image of partial state was written", names)
	}
}

// Recovery ownership that cannot be read, or that this binary does not
// understand, stops the migration: the database stays as it was, no copy of
// it is written, and the record is left for an operator.
func TestOpen_UnknownRecoveryOwnershipDoesNotMigrate(t *testing.T) {
	for name, damage := range map[string]func(t *testing.T, path string){
		"corrupt record": func(t *testing.T, path string) {
			if err := os.WriteFile(path, []byte(`{"format":"weft.migration-recovery/v1","pending":`), 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"unknown format": func(t *testing.T, path string) {
			if err := os.WriteFile(path, []byte(`{"format":"weft.migration-recovery/v2"}`), 0o600); err != nil {
				t.Fatal(err)
			}
		},
		"record is not a regular file": func(t *testing.T, path string) {
			if err := os.Mkdir(path, 0o700); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			dbFile := seedRecoveryFixture(t)
			t.Cleanup(SetDBPath(dbFile))
			recordPath := migrationRecoveryRecordPath()
			damage(t, recordPath)
			before, err := os.Lstat(recordPath)
			if err != nil {
				t.Fatal(err)
			}
			var content []byte
			if before.Mode().IsRegular() {
				content, err = os.ReadFile(recordPath)
				if err != nil {
					t.Fatal(err)
				}
			}

			database, err := Open()
			if err == nil {
				version, versionErr := migrations.Version(t.Context(), database)
				_ = database.Close()
				t.Fatalf("Open migrated with unknown recovery ownership; database at version %d (%v)", version, versionErr)
			}
			if got := liveVersion(t, dbFile); got != migrations.Target()-1 {
				t.Fatalf("database at version %d, want %d", got, migrations.Target()-1)
			}
			if copies := automaticRecoveryCopies(t); len(copies) != 0 {
				t.Fatalf("recovery copies written without known ownership: %v", copies)
			}
			after, err := os.Lstat(recordPath)
			if err != nil || after.Mode().Type() != before.Mode().Type() {
				t.Fatalf("record replaced: %v, %v", after, err)
			}
			if before.Mode().IsRegular() {
				if got, err := os.ReadFile(recordPath); err != nil || !bytes.Equal(got, content) {
					t.Fatalf("record changed: %q, %v", got, err)
				}
			}
		})
	}
}

// The copy an interrupted migration owns is its only clean image. When that
// copy is gone, the retry does not migrate and does not write a replacement
// from the partial state.
func TestOpen_InterruptedMigrationWithoutItsRecordedCopyDoesNotMigrate(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	const partialDir = "/tmp/wb325-partial"
	interruptMigrationAfterOwnership(t, dbFile, fmt.Sprintf(`UPDATE jobs SET working_dir = '%s' WHERE command = '%s'`, partialDir, recoverySentinelCommand))
	copies := automaticRecoveryCopies(t)
	if len(copies) != 1 {
		t.Fatalf("automatic recovery copies = %v, want exactly one", copies)
	}
	if err := os.Remove(copies[0]); err != nil {
		t.Fatal(err)
	}

	database, err := Open()
	if err == nil {
		_ = database.Close()
		t.Fatal("Open migrated after the interrupted migration's recovery copy was removed")
	}
	if got := liveVersion(t, dbFile); got != migrations.Target()-1 {
		t.Fatalf("database at version %d, want %d", got, migrations.Target()-1)
	}
	if got := liveWorkingDir(t, dbFile); got != partialDir {
		t.Fatalf("live working_dir = %q, want the interrupted %q", got, partialDir)
	}
	if names := backupDirNames(t); len(names) != 0 {
		t.Fatalf("backup directory = %v; a replacement image of partial state was written", names)
	}
}

func TestOpen_RemovesKilledMigratorStagingOnlyAfterItsLockIsReleased(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	dir := SnapshotDir()

	holder := startMigrationHelper(t, dbFile, "stage")
	holder.waitFor(t, holder.staged, "staged")
	var staging []string
	for _, name := range backupDirNames(t) {
		if strings.HasPrefix(name, migrationStagingPrefix) {
			staging = append(staging, filepath.Join(dir, name))
		}
	}
	if len(staging) != 2 {
		t.Fatalf("staging residue = %v, want a copy and its journal", staging)
	}
	// Names in or near the staging namespace that are not names this writer
	// produces. The first also carries the published-copy prefix but is not a
	// database.
	unverifiable := "jobs.db.pre-migration-staging-v1-20260101-000000.db"
	lookalikes := []string{
		unverifiable,
		migrationStagingPrefix + "notes.txt",
		migrationStagingPrefix + "user-notes.db",
		migrationStagingPrefix + "user-notes.db-journal",
		migrationStagingPrefix + "v1-20261399-000000-77.db",
		migrationStagingPrefix + "v01-20260101-000000-77.db",
		migrationStagingPrefix + "v1-20260101-000000-0.db",
		migrationStagingPrefix + "v1-20260101-000000-77-extra.db",
		migrationStagingPrefix + "v1-20260101-000000-77.db.bak",
		migrationStagingPrefix + "v1-20260101-000000-77.db-journal-old",
		"jobs.db.pre-migration-v82-20260101-000000.db-journal",
	}
	for _, name := range lookalikes {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("not owned"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	// A symlink under a well-formed staging name is not a file this writer
	// left, and neither it nor its target is removed.
	target := filepath.Join(t.TempDir(), "elsewhere.db")
	if err := os.WriteFile(target, []byte("symlink target"), 0o600); err != nil {
		t.Fatal(err)
	}
	link := filepath.Join(dir, migrationStagingPrefix+"v1-20260101-000000-424242.db")
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}

	opened := make(chan error, 1)
	openDone := make(chan struct{})
	go func() {
		defer close(openDone)
		database, err := Open()
		if err == nil {
			err = database.Close()
		}
		opened <- err
	}()
	// On an early failure, release the blocked Open before the database path
	// is restored.
	t.Cleanup(func() {
		_ = holder.cmd.Process.Kill()
		<-openDone
	})
	// The staging set is active while its writer holds the lock.
	select {
	case err := <-opened:
		t.Fatalf("Open finished while the staging writer held the lock: %v", err)
	case <-time.After(300 * time.Millisecond):
	}
	for _, path := range staging {
		if _, err := os.Lstat(path); err != nil {
			t.Fatalf("active staging %s removed: %v", path, err)
		}
	}

	if err := holder.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill staging writer: %v", err)
	}
	holder.waitFor(t, holder.finished, "exit")
	select {
	case err := <-opened:
		if err != nil {
			t.Fatalf("Open after the staging writer died: %v", err)
		}
	case <-time.After(60 * time.Second):
		t.Fatal("Open did not finish after the staging writer died")
	}

	for _, path := range staging {
		if _, err := os.Lstat(path); !os.IsNotExist(err) {
			t.Fatalf("inactive staging %s not removed: %v", path, err)
		}
	}
	for _, name := range lookalikes {
		content, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || string(content) != "not owned" {
			t.Fatalf("unowned %s changed: content=%q err=%v", name, content, err)
		}
	}
	if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("staging-named symlink not retained: info=%v err=%v", info, err)
	}
	if content, err := os.ReadFile(target); err != nil || string(content) != "symlink target" {
		t.Fatalf("symlink target changed: content=%q err=%v", content, err)
	}
	var published []string
	for _, path := range automaticRecoveryCopies(t) {
		if filepath.Base(path) != unverifiable {
			published = append(published, path)
		}
	}
	if len(published) != 1 {
		t.Fatalf("published recovery copies = %v, want exactly one", published)
	}
	assertPreMigrationRecoveryCopy(t, published[0])
}

// seedRecoveryFixture writes a private database one migration behind the
// current schema, holding one application job.
func seedRecoveryFixture(t *testing.T) string {
	t.Helper()
	dbFile := filepath.Join(t.TempDir(), "jobs.db")
	seedPendingMigrationTestDBFile(t, dbFile)
	raw, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=foreign_keys(ON)", dbFile))
	if err != nil {
		t.Fatalf("open fixture: %v", err)
	}
	insertTestJob(t, raw, 0, recoverySentinelCommand, recoverySentinelWorkingDir, StatusCompleted)
	if err := raw.Close(); err != nil {
		t.Fatalf("close fixture: %v", err)
	}
	return dbFile
}

// writeFixtureCopy writes a standalone copy of source to path and applies
// edit to it, if given, through a rollback-journal connection that is closed
// before it returns.
func writeFixtureCopy(t *testing.T, source *sql.DB, path string, edit func(*sql.DB) error) string {
	t.Helper()
	if err := Snapshot(source, path); err != nil {
		t.Fatalf("copy fixture to %s: %v", path, err)
	}
	if edit == nil {
		return path
	}
	copyDB, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if err := edit(copyDB); err != nil {
		copyDB.Close()
		t.Fatalf("edit fixture copy %s: %v", path, err)
	}
	if err := copyDB.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

// migrateWithRecoveryCopy migrates the pending fixture through Open and
// returns its single recovery copy.
func migrateWithRecoveryCopy(t *testing.T) string {
	t.Helper()
	database, err := Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	copies := automaticRecoveryCopies(t)
	if len(copies) != 1 {
		t.Fatalf("automatic recovery copies = %v, want exactly one", copies)
	}
	assertPreMigrationRecoveryCopy(t, copies[0])
	assertRetainedRecoveryCopy(t, copies[0])
	return copies[0]
}

// revertLatestMigrationForTest makes the current database need its latest
// migration again.
func revertLatestMigrationForTest(t *testing.T) {
	t.Helper()
	database, err := Open()
	if err != nil {
		t.Fatalf("Open current schema: %v", err)
	}
	preparePreviousMigrationVersionForTest(t, database)
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
}

// assertPreMigrationRecoveryCopy requires path to be a standalone database at
// the pre-migration version that still holds the fixture's application job.
func assertPreMigrationRecoveryCopy(t *testing.T, path string) {
	t.Helper()
	for _, suffix := range []string{"-journal", "-wal", "-shm"} {
		if _, err := os.Lstat(path + suffix); !os.IsNotExist(err) {
			t.Fatalf("recovery copy %s has companion %s: %v", path, suffix, err)
		}
	}
	copyDB, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatalf("open recovery copy: %v", err)
	}
	defer copyDB.Close()
	if got, err := migrations.Version(t.Context(), copyDB); err != nil || got != migrations.Target()-1 {
		t.Fatalf("recovery copy %s version = %d (%v), want %d", path, got, err, migrations.Target()-1)
	}
	var workingDir string
	if err := copyDB.QueryRow(`SELECT working_dir FROM jobs WHERE command = ?`, recoverySentinelCommand).Scan(&workingDir); err != nil {
		t.Fatalf("read application job from recovery copy %s: %v", path, err)
	}
	if workingDir != recoverySentinelWorkingDir {
		t.Fatalf("recovery copy job working_dir = %q, want the pre-migration %q", workingDir, recoverySentinelWorkingDir)
	}
}

// assertRetainedRecoveryCopy requires the recovery record to hold no pending
// migration and to retain exactly the copy at path.
func assertRetainedRecoveryCopy(t *testing.T, path string) {
	t.Helper()
	record, err := readMigrationRecoveryRecord()
	if err != nil {
		t.Fatalf("read migration recovery record: %v", err)
	}
	if record.Pending != nil {
		t.Fatalf("migration recovery record still holds pending migration %+v", *record.Pending)
	}
	if record.Retained == nil || record.Retained.Name != filepath.Base(path) {
		t.Fatalf("migration recovery record retains %+v, want %s", record.Retained, filepath.Base(path))
	}
}

// interruptMigrationAfterOwnership runs one migration attempt through Open
// in a separate process. Once the attempt has recorded its recovery copy, or
// its failed copy, prefix is applied to the live database as the durable part
// of the migration, and the process is killed while it owns migration.
func interruptMigrationAfterOwnership(t *testing.T, dbFile, prefix string) {
	t.Helper()
	helper := startMigrationHelper(t, dbFile, "interrupt", migrationHelperPrefixEnv+"="+prefix)
	helper.waitFor(t, helper.interrupted, "the interruption point")
	if err := helper.cmd.Process.Kill(); err != nil {
		t.Fatalf("kill interrupted migrator: %v", err)
	}
	helper.waitFor(t, helper.finished, "exit")
}

// openLive opens the live database at path read-write. A killed migrator
// leaves its WAL beside the database, which a read-write connection replays.
func openLive(t *testing.T, path string) *sql.DB {
	t.Helper()
	database, err := sql.Open("sqlite", "file:"+path+"?_pragma=busy_timeout(30000)")
	if err != nil {
		t.Fatal(err)
	}
	return database
}

func liveVersion(t *testing.T, path string) int64 {
	t.Helper()
	database := openLive(t, path)
	defer database.Close()
	version, err := migrations.Version(t.Context(), database)
	if err != nil {
		t.Fatalf("read migration version of %s: %v", path, err)
	}
	return version
}

func liveWorkingDir(t *testing.T, path string) string {
	t.Helper()
	database := openLive(t, path)
	defer database.Close()
	var workingDir string
	if err := database.QueryRow(`SELECT working_dir FROM jobs WHERE command = ?`, recoverySentinelCommand).Scan(&workingDir); err != nil {
		t.Fatalf("read application job from %s: %v", path, err)
	}
	return workingDir
}

func liveViewNames(t *testing.T, path string) []string {
	t.Helper()
	database := openLive(t, path)
	defer database.Close()
	rows, err := database.Query(`SELECT name FROM sqlite_master WHERE type = 'view' ORDER BY name`)
	if err != nil {
		t.Fatalf("list views of %s: %v", path, err)
	}
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		names = append(names, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return names
}

// schemaRows returns every schema object of the database at dsn as
// "type NUL name NUL table NUL sql", ordered by type and name.
func schemaRows(t *testing.T, dsn string) []string {
	t.Helper()
	database, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	rows, err := database.Query(`SELECT type, name, tbl_name, COALESCE(sql, '') FROM sqlite_master ORDER BY type, name`)
	if err != nil {
		t.Fatalf("read schema of %s: %v", dsn, err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var kind, name, table, text string
		if err := rows.Scan(&kind, &name, &table, &text); err != nil {
			t.Fatal(err)
		}
		out = append(out, strings.Join([]string{kind, name, table, text}, "\x00"))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

// liveMigrationVersion reads the applied version of the database at path
// through a separate read-only connection.
func liveMigrationVersion(t *testing.T, path string) int64 {
	t.Helper()
	database, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	version, err := migrations.Version(t.Context(), database)
	if err != nil {
		t.Fatalf("read migration version of %s: %v", path, err)
	}
	return version
}

func recoverySentinelRows(t *testing.T, path string) int {
	t.Helper()
	database, err := sql.Open("sqlite", "file:"+path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	var n int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs WHERE command = ?`, recoverySentinelCommand).Scan(&n); err != nil {
		t.Fatalf("count sentinel rows in %s: %v", path, err)
	}
	return n
}

func automaticRecoveryCopies(t *testing.T) []string {
	t.Helper()
	copies, err := listBackupsByPrefix(SnapshotDir(), migrationBackupPrefix)
	if err != nil {
		t.Fatalf("list automatic recovery copies: %v", err)
	}
	return copies
}

func backupDirNames(t *testing.T) []string {
	t.Helper()
	entries, err := os.ReadDir(SnapshotDir())
	if err != nil {
		t.Fatalf("read backup directory: %v", err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	slices.Sort(names)
	return names
}

func sortedNames(names ...string) []string {
	slices.Sort(names)
	return names
}

func fileDigest(t *testing.T, path string) string {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	sum := sha256.Sum256(content)
	return hex.EncodeToString(sum[:])
}

// migrationHelper is one TestMigrationRecoveryHelperProcess child.
type migrationHelper struct {
	cmd         *exec.Cmd
	stderr      bytes.Buffer
	opening     chan struct{}
	staged      chan struct{}
	interrupted chan struct{}
	finished    chan struct{}
	err         error
	line        string
}

func startMigrationHelper(t *testing.T, dbFile, mode string, env ...string) *migrationHelper {
	t.Helper()
	cmd := exec.Command(os.Args[0], "-test.run=^TestMigrationRecoveryHelperProcess$", "-test.count=1")
	cmd.Env = append(append(os.Environ(), migrationHelperDBEnv+"="+dbFile, migrationHelperModeEnv+"="+mode), env...)
	h := &migrationHelper{
		cmd:         cmd,
		opening:     make(chan struct{}),
		staged:      make(chan struct{}),
		interrupted: make(chan struct{}),
		finished:    make(chan struct{}),
	}
	cmd.Stderr = &h.stderr
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatalf("start migration helper: %v", err)
	}
	go func() {
		scanner := bufio.NewScanner(stdout)
		for scanner.Scan() {
			switch text := scanner.Text(); {
			case text == "opening":
				close(h.opening)
			case text == "staged":
				close(h.staged)
			case text == "interrupted":
				close(h.interrupted)
			case strings.HasPrefix(text, "migrated "):
				h.line = text
			}
		}
		// Wait closes stdout, so it runs after reading finishes.
		h.err = cmd.Wait()
		close(h.finished)
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		<-h.finished
	})
	return h
}

func (h *migrationHelper) waitFor(t *testing.T, ready <-chan struct{}, what string) {
	t.Helper()
	select {
	case <-ready:
	case <-h.finished:
		if ready != h.finished {
			t.Fatalf("migration helper exited before %s: %v\n%s", what, h.err, h.stderr.String())
		}
	case <-time.After(60 * time.Second):
		t.Fatalf("migration helper did not reach %s", what)
	}
}

// result waits for an "open" helper to exit and returns the schema version
// it ended with and whether migrations were still pending.
func (h *migrationHelper) result(t *testing.T) (int64, bool) {
	t.Helper()
	h.waitFor(t, h.finished, "exit")
	if h.err != nil {
		t.Fatalf("migration helper failed: %v\n%s", h.err, h.stderr.String())
	}
	var version int64
	var pending bool
	if _, err := fmt.Sscanf(h.line, "migrated version=%d pending=%t", &version, &pending); err != nil {
		t.Fatalf("parse migration helper result %q: %v\n%s", h.line, err, h.stderr.String())
	}
	return version, pending
}

// Extending an interrupted migration to a newer binary's target must not turn
// the original target into a completion boundary for partially applied work.
func TestRecoverySequence_HigherTargetPreservesOriginalPreImage(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	source := openLive(t, dbFile)
	defer source.Close()
	lock, err := acquireMigrationLock()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.release()
	ctx := t.Context()
	from := migrations.Target() - 1
	first, err := claimRecoverySequence(ctx, source, from, from+1, true)
	if err != nil {
		t.Fatal(err)
	}
	if first.record.Pending == nil || first.record.Pending.Copy == nil {
		t.Fatal("initial migration has no recovery image")
	}
	original := filepath.Join(SnapshotDir(), first.record.Pending.Copy.Name)
	digest := fileDigest(t, original)
	if got := liveWorkingDir(t, original); got != recoverySentinelWorkingDir {
		t.Fatalf("initial image holds working_dir %q, want %q", got, recoverySentinelWorkingDir)
	}
	if _, err := source.Exec(`UPDATE jobs SET working_dir = ? WHERE command = ?`, "/tmp/partial-new-target", recoverySentinelCommand); err != nil {
		t.Fatal(err)
	}
	// This models a newer binary resuming the old sequence, then failing in
	// its additional migration after goose has recorded the original target.
	if _, err := claimRecoverySequence(ctx, source, from, from+2, true); err != nil {
		t.Fatal(err)
	}
	if _, err := source.Exec(`INSERT INTO goose_db_version (version_id, is_applied) VALUES (?, 1)`, from+1); err != nil {
		t.Fatal(err)
	}
	retried, err := claimRecoverySequence(ctx, source, from+1, from+2, true)
	if err != nil {
		t.Fatal(err)
	}
	if copies := automaticRecoveryCopies(t); !slices.Equal(copies, []string{original}) {
		t.Fatalf("retry copied partial state: copies = %v, want only %s", copies, original)
	}
	if retried.record.Pending == nil || retried.record.Pending.Copy == nil || retried.record.Pending.Copy.Name != filepath.Base(original) {
		t.Fatalf("retry lost the original recovery image: %+v", retried.record.Pending)
	}
	if got := fileDigest(t, original); got != digest {
		t.Fatal("retry changed the original recovery image")
	}
	if got := liveWorkingDir(t, original); got != recoverySentinelWorkingDir {
		t.Fatalf("recovery image contains partial working_dir %q, want %q", got, recoverySentinelWorkingDir)
	}
}

// An operator or concurrent collector can remove the new image while the
// migration runs. Success must not then retire the prior usable image.
func TestOpen_MissingReplacementDoesNotRetirePriorRecoveryImage(t *testing.T) {
	dbFile := seedRecoveryFixture(t)
	t.Cleanup(SetDBPath(dbFile))
	prior := migrateWithRecoveryCopy(t)
	digest := fileDigest(t, prior)
	revertLatestMigrationForTest(t)
	var removed string
	var removalErr error
	restoreReporter := SetMigrationProgressReporter(func(event MigrationProgressEvent) {
		if event.Phase != "migration_done" {
			return
		}
		record, err := readMigrationRecoveryRecord()
		if err != nil {
			removalErr = err
			return
		}
		if record.Pending == nil || record.Pending.Copy == nil {
			removalErr = fmt.Errorf("migration has no pending recovery image")
			return
		}
		removed = filepath.Join(SnapshotDir(), record.Pending.Copy.Name)
		removalErr = os.Remove(removed)
	})
	defer restoreReporter()
	database, err := Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	if removalErr != nil || removed == "" {
		t.Fatalf("replacement removal failed: path=%q error=%v", removed, removalErr)
	}
	if got := fileDigest(t, prior); got != digest {
		t.Fatal("prior recovery image was modified after its replacement disappeared")
	}
	record, err := readMigrationRecoveryRecord()
	if err != nil {
		t.Fatal(err)
	}
	if record.Pending == nil || record.Retained == nil || record.Retained.Name != filepath.Base(prior) {
		t.Fatalf("lost recovery ownership after replacement disappeared: %+v", record)
	}
}
