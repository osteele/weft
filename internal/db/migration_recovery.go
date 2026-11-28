package db

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
)

const (
	// migrationRecoveryFormat identifies the only migration recovery record
	// format this binary understands. Any other format is refused.
	migrationRecoveryFormat = "weft.migration-recovery/v1"

	// maxMigrationRecoveryRecordBytes bounds how much of the record is read.
	maxMigrationRecoveryRecordBytes = 64 << 10
)

// migrationRecoveryRecord is the durable record of which recovery copies
// belong to this database. It lives beside the database, next to the migration
// lock, because the backup directory may be unwritable while the database is
// not. Only the exclusive migration/recovery owner writes it.
//
// A migration sequence is every attempt, by any process, to migrate the
// database from one version to a target. Pending names the sequence in
// progress and the copy taken before its first attempt changed anything. It
// is persisted before migrations.Up first runs and cleared only after a run
// succeeds, so a failed, killed or partially applied attempt leaves it for
// the next owner to resume. Retained names the copy kept from the last
// completed sequence or an explicit verified recovery rotation. A missing
// record holds neither. Migration completion and rotation retire only copies
// the record names; explicit snapshot GC can prune other standalone copies.
type migrationRecoveryRecord struct {
	Format   string            `json:"format"`
	Retained *recordedCopy     `json:"retained,omitempty"`
	Pending  *pendingMigration `json:"pending,omitempty"`
}

// pendingMigration is a migration sequence that has not been recorded as
// complete.
type pendingMigration struct {
	FromVersion int64 `json:"from_version"`
	ToVersion   int64 `json:"to_version"`
	// Copy is nil when the sequence has no recovery copy: the database had no
	// schema to copy, or the copy failed before the first attempt.
	Copy *recordedCopy `json:"copy,omitempty"`
}

// recordedCopy names a published automatic recovery copy in the backup
// directory and the size it was published with.
type recordedCopy struct {
	Name string `json:"name"`
	Size int64  `json:"size"`
}

// recoverySequence is the pending migration sequence this process owns while
// it holds the migration lock.
type recoverySequence struct {
	record migrationRecoveryRecord
}

// migrationRecoveryRecordPath returns the record for the database at dbPath.
func migrationRecoveryRecordPath() string {
	return filepath.Join(filepath.Dir(dbPath), "."+filepath.Base(dbPath)+".migration-recovery.json")
}

// claimRecoverySequence decides, under migration ownership and before any
// migration runs, which recovery copy covers migrating the database from
// version to target, and makes that decision durable.
//
// A pending sequence whose range contains version is resumed. The database
// may hold any prefix of that sequence's changes, including statements of a
// migration whose version was never recorded and data changes that leave the
// schema as it was, so it is not copied again. The sequence keeps the copy
// taken before its first attempt, which must still verify as exactly the
// recorded copy, or keeps having none. A pending sequence the database has
// already reached the target of finished without being recorded and is
// completed here. A database older than the start of the pending sequence is
// not one the record describes. Otherwise a new sequence starts: a database
// with a schema is copied, and the copy, or its absence, is recorded before
// this returns. A failed copy does not stop the migration.
//
// An error means the migration must not run: the record cannot be read or
// does not describe this database, the copy it owns is no longer intact, or
// the new sequence could not be recorded.
func claimRecoverySequence(ctx context.Context, database *sql.DB, version, target int64, hasSchema bool) (*recoverySequence, error) {
	recordPath := migrationRecoveryRecordPath()
	dir := SnapshotDir()
	record, err := readMigrationRecoveryRecord()
	if err != nil {
		return nil, fmt.Errorf("migration recovery ownership is unknown: %w; inspect it and the copies in %s, then remove it to start a new recovery copy", err, dir)
	}
	if pending := record.Pending; pending != nil {
		switch {
		case version >= pending.ToVersion:
			slog.Info("completing a migration sequence that reached its target before it was recorded", "from", pending.FromVersion, "to", pending.ToVersion, "record", recordPath)
			record, err = record.completed(ctx, dir)
			if err != nil {
				return nil, fmt.Errorf("complete interrupted migration recovery: %w", err)
			}
		case version < pending.FromVersion:
			return nil, fmt.Errorf("database is at v%d, before the start of the interrupted migration from v%d to v%d recorded in %s; its recovery ownership is unknown, remove that record only once the database is known to be the one to migrate", version, pending.FromVersion, pending.ToVersion, recordPath)
		default:
			if target < pending.ToVersion {
				return nil, fmt.Errorf("cannot resume interrupted migration to v%d with a binary targeting v%d", pending.ToVersion, target)
			}
			path := ""
			if pending.Copy != nil {
				path, err = verifyRecordedCopy(ctx, dir, *pending.Copy)
				if err != nil {
					return nil, fmt.Errorf("interrupted migration from v%d to v%d owns recovery copy %s, which is no longer intact: %w; restore that copy, or remove %s to migrate without it", pending.FromVersion, pending.ToVersion, filepath.Join(dir, pending.Copy.Name), err, recordPath)
				}
			}
			if target > pending.ToVersion {
				// Up applies this binary's target. Persist that full range
				// before it can change data beyond the previous target.
				pending.ToVersion = target
				if _, err := writeMigrationRecoveryRecord(record); err != nil {
					return nil, fmt.Errorf("extend interrupted migration recovery to v%d: %w", target, err)
				}
			}
			if pending.Copy == nil {
				slog.Warn("resuming an interrupted migration that has no recovery copy; its partial state is not copied", "from", pending.FromVersion, "to", pending.ToVersion, "at", version)
			} else {
				slog.Info("resuming an interrupted migration with its original recovery copy", "path", path, "from", pending.FromVersion, "to", pending.ToVersion, "at", version)
			}
			reportResumedRecovery(hasSchema, pending.FromVersion, path)
			return &recoverySequence{record: record}, nil
		}
	}

	next := record
	next.Pending = &pendingMigration{FromVersion: version, ToVersion: target}
	var backupEvent *MigrationProgressEvent
	if hasSchema {
		taken, path, err := backupBeforeMigration(ctx, database, int(version))
		if err != nil {
			backupEvent = &MigrationProgressEvent{Phase: "backup_failed", FromVersion: int(version), Path: path, Error: err.Error()}
		} else {
			next.Pending.Copy = taken
			backupEvent = &MigrationProgressEvent{Phase: "backup_done", FromVersion: int(version), Path: path}
		}
	}
	installed, err := writeMigrationRecoveryRecord(next)
	if err != nil {
		if taken := next.Pending.Copy; taken != nil && !installed {
			// No record names this copy, so no later owner could resume with
			// it, and every refused attempt would otherwise leave one more.
			if removeErr := os.Remove(filepath.Join(dir, taken.Name)); removeErr != nil && !os.IsNotExist(removeErr) {
				err = errors.Join(err, removeErr)
			}
		}
		return nil, fmt.Errorf("record migration recovery ownership: %w", err)
	}
	// Reported only now, so a copy is announced once it is owned.
	if backupEvent != nil {
		reportMigrationProgress(*backupEvent)
	}
	return &recoverySequence{record: next}, nil
}

// reportResumedRecovery reports the "backup_resumed" phase: this attempt
// continues an interrupted sequence, covered by the copy at path that was
// taken before the sequence's first attempt, or by no copy when path is "".
// Like the other backup phases it is reported only for a database with a
// schema.
func reportResumedRecovery(hasSchema bool, fromVersion int64, path string) {
	if hasSchema {
		reportMigrationProgress(MigrationProgressEvent{Phase: "backup_resumed", FromVersion: int(fromVersion), Path: path})
	}
}

// complete records the sequence as finished after migrations.Up succeeded.
// A sequence's copy becomes the retained copy, and the copy retained before
// it is removed. A sequence without a copy leaves the earlier retained copy
// in place. Failing to record this is logged rather than returned: the
// migration has succeeded, and the next owner completes a pending sequence
// whose target the database has reached.
func (s *recoverySequence) complete(ctx context.Context) {
	next, err := s.record.completed(ctx, SnapshotDir())
	if err != nil {
		slog.Warn("migration completed without an intact replacement recovery copy; retaining prior recovery ownership", "path", migrationRecoveryRecordPath(), "error", err)
		return
	}
	if _, err := writeMigrationRecoveryRecord(next); err != nil {
		slog.Warn("record completed migration recovery failed; the next migration completes it", "path", migrationRecoveryRecordPath(), "error", err)
	}
}

// completed returns the record after its pending sequence has finished. The
// replacement must still verify before any prior recovery copy is retired.
func (r migrationRecoveryRecord) completed(ctx context.Context, dir string) (migrationRecoveryRecord, error) {
	next := migrationRecoveryRecord{Format: migrationRecoveryFormat, Retained: r.Retained}
	if r.Pending == nil || r.Pending.Copy == nil {
		return next, nil
	}
	if _, err := verifyRecordedCopy(ctx, dir, *r.Pending.Copy); err != nil {
		return r, fmt.Errorf("replacement recovery copy %s is not intact: %w", r.Pending.Copy.Name, err)
	}
	if r.Retained != nil && *r.Retained != *r.Pending.Copy {
		retireRecordedCopy(ctx, dir, *r.Retained)
	}
	next.Retained = r.Pending.Copy
	return next, nil
}

// retireRecordedCopy removes a superseded recorded copy if it is still
// exactly that copy. Anything else under its name is retained, and a copy
// that is already gone is not an error.
func retireRecordedCopy(ctx context.Context, dir string, c recordedCopy) {
	path, err := verifyRecordedCopy(ctx, dir, c)
	if errors.Is(err, fs.ErrNotExist) {
		return
	}
	if err != nil {
		slog.Warn("superseded automatic recovery copy is not the recorded copy; retaining", "path", path, "error", err)
		return
	}
	if err := os.Remove(path); err != nil {
		if !os.IsNotExist(err) {
			slog.Warn("remove superseded automatic recovery copy failed", "path", path, "error", err)
		}
		return
	}
	slog.Info("removed superseded automatic recovery copy", "path", path)
}

// verifyRecordedCopy returns the path of a recorded copy if it is still
// exactly that copy: a standalone regular file under its recorded published
// name and size whose content reads as a complete weft database at the
// version in that name.
func verifyRecordedCopy(ctx context.Context, dir string, c recordedCopy) (string, error) {
	nameVersion, err := c.version()
	if err != nil {
		return "", err
	}
	path := filepath.Join(dir, c.Name)
	if err := requireStandaloneFile(path); err != nil {
		return path, err
	}
	info, err := os.Lstat(path)
	if err != nil {
		return path, err
	}
	if info.Size() != c.Size {
		return path, fmt.Errorf("%s holds %d bytes, recorded as %d", path, info.Size(), c.Size)
	}
	version, err := readRecoveryCopyVersion(ctx, path)
	if err != nil {
		return path, err
	}
	if version != nameVersion {
		return path, fmt.Errorf("%s reads at v%d, but its name is for v%d", path, version, nameVersion)
	}
	return path, nil
}

// version returns the migration version in the copy's published name.
func (c recordedCopy) version() (int64, error) {
	if c.Name == "" || filepath.Base(c.Name) != c.Name {
		return 0, fmt.Errorf("recorded copy name %q is not a file name", c.Name)
	}
	version, ok := parsePublishedRecoveryCopyName(c.Name)
	if !ok {
		return 0, fmt.Errorf("recorded copy name %q is not a published recovery copy name", c.Name)
	}
	if c.Size <= 0 {
		return 0, fmt.Errorf("recorded copy %s has size %d", c.Name, c.Size)
	}
	return version, nil
}

func (r migrationRecoveryRecord) validate() error {
	if r.Format != migrationRecoveryFormat {
		return fmt.Errorf("unknown format %q", r.Format)
	}
	if r.Retained != nil {
		if _, err := r.Retained.version(); err != nil {
			return fmt.Errorf("retained copy: %w", err)
		}
	}
	if p := r.Pending; p != nil {
		if p.FromVersion < 0 || p.ToVersion <= p.FromVersion {
			return fmt.Errorf("pending migration from v%d to v%d is not a forward migration", p.FromVersion, p.ToVersion)
		}
		if p.Copy != nil {
			version, err := p.Copy.version()
			if err != nil {
				return fmt.Errorf("pending migration copy: %w", err)
			}
			if version != p.FromVersion {
				return fmt.Errorf("pending migration from v%d names copy %s of v%d", p.FromVersion, p.Copy.Name, version)
			}
		}
	}
	return nil
}

// readMigrationRecoveryRecord returns the record, or an empty one when no
// record exists. Every other failure, and content that is not a valid record
// in this format, is an error: the caller cannot tell whether a migration is
// in progress.
func readMigrationRecoveryRecord() (migrationRecoveryRecord, error) {
	path := migrationRecoveryRecordPath()
	file, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if errors.Is(err, fs.ErrNotExist) {
		return migrationRecoveryRecord{Format: migrationRecoveryFormat}, nil
	}
	if err != nil {
		return migrationRecoveryRecord{}, fmt.Errorf("open migration recovery record %s: %w", path, err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return migrationRecoveryRecord{}, fmt.Errorf("inspect migration recovery record %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return migrationRecoveryRecord{}, fmt.Errorf("migration recovery record %s is not a regular file", path)
	}
	data, err := io.ReadAll(io.LimitReader(file, maxMigrationRecoveryRecordBytes+1))
	if err != nil {
		return migrationRecoveryRecord{}, fmt.Errorf("read migration recovery record %s: %w", path, err)
	}
	if len(data) > maxMigrationRecoveryRecordBytes {
		return migrationRecoveryRecord{}, fmt.Errorf("migration recovery record %s exceeds %d bytes", path, maxMigrationRecoveryRecordBytes)
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	var record migrationRecoveryRecord
	if err := decoder.Decode(&record); err != nil {
		return migrationRecoveryRecord{}, fmt.Errorf("decode migration recovery record %s: %w", path, err)
	}
	if err := decoder.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return migrationRecoveryRecord{}, fmt.Errorf("migration recovery record %s has content after the record", path)
	}
	if err := record.validate(); err != nil {
		return migrationRecoveryRecord{}, fmt.Errorf("migration recovery record %s: %w", path, err)
	}
	return record, nil
}

// writeMigrationRecoveryRecord atomically replaces the record with r, or
// removes it when r names no copy and no pending sequence. New content is
// synced before it is renamed into place and the directory is synced after,
// so success means the record survives power loss. installed reports whether
// the record path now holds r, which can be true alongside an error when only
// the directory sync failed.
func writeMigrationRecoveryRecord(r migrationRecoveryRecord) (installed bool, err error) {
	path := migrationRecoveryRecordPath()
	dir := filepath.Dir(path)
	if r.Retained == nil && r.Pending == nil {
		if err := os.Remove(path); err != nil {
			if os.IsNotExist(err) {
				return true, nil
			}
			return false, fmt.Errorf("remove migration recovery record %s: %w", path, err)
		}
		if err := syncPath(dir); err != nil {
			return true, fmt.Errorf("sync %s after removing migration recovery record: %w", dir, err)
		}
		return true, nil
	}
	r.Format = migrationRecoveryFormat
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return false, fmt.Errorf("encode migration recovery record: %w", err)
	}
	data = append(data, '\n')
	tmp, err := os.CreateTemp(dir, filepath.Base(path)+".tmp-*")
	if err != nil {
		return false, fmt.Errorf("create migration recovery record: %w", err)
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		return false, fmt.Errorf("write migration recovery record: %w", err)
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return false, fmt.Errorf("write migration recovery record: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		return false, fmt.Errorf("sync migration recovery record: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return false, fmt.Errorf("write migration recovery record: %w", err)
	}
	if err := os.Rename(tmp.Name(), path); err != nil {
		return false, fmt.Errorf("install migration recovery record %s: %w", path, err)
	}
	if err := syncPath(dir); err != nil {
		return true, fmt.Errorf("sync %s after installing migration recovery record: %w", dir, err)
	}
	return true, nil
}
