package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/db/migrations"
)

// RecoveryRotation describes a verified replacement of retained recovery ownership.
// A non-nil result alongside an error means the replacement was installed, but
// its directory sync or retirement of the previous copy did not complete.
type RecoveryRotation struct {
	Path          string
	Bytes         int64
	PreviousPath  string
	PreviousBytes int64
}

// RotateRecoverySnapshot replaces retained recovery ownership without running
// migrations. It refuses pending or unknown recovery state and an out-of-date
// schema. The verified replacement and its ownership record are durable before
// the previous copy is removed. It never requires an R2 configuration.
func RotateRecoverySnapshot(ctx context.Context) (*RecoveryRotation, error) {
	if err := localLedgerRefusedError("job"); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	info, err := os.Lstat(dbPath)
	if err != nil {
		return nil, fmt.Errorf("inspect recovery source: %w", err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("recovery source %s is not a regular file", dbPath)
	}
	lock, err := lockMigrationFile(syscall.LOCK_EX | syscall.LOCK_NB)
	if err != nil {
		return nil, fmt.Errorf("recovery rotation ownership: %w", err)
	}
	defer lock.release()

	record, err := readMigrationRecoveryRecord()
	if err != nil {
		return nil, err
	}
	if record.Pending != nil {
		return nil, fmt.Errorf("recovery rotation refused: migration from v%d to v%d is pending; its original recovery ownership is unchanged", record.Pending.FromVersion, record.Pending.ToVersion)
	}
	var previous string
	var previousInfo os.FileInfo
	if record.Retained != nil {
		previous, err = verifyRecordedCopy(ctx, SnapshotDir(), *record.Retained)
		if err != nil {
			return nil, fmt.Errorf("verify retained recovery copy before replacement: %w", err)
		}
		previousInfo, err = os.Lstat(previous)
		if err != nil {
			return nil, err
		}
	}

	// Open the existing source directly: Open/OpenForReading may resume a
	// pending migration, which explicit recovery rotation must never do.
	dsn := (&url.URL{Scheme: "file", Path: dbPath, RawQuery: "mode=rw&_pragma=busy_timeout(5000)"}).String()
	database, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, err
	}
	defer database.Close()
	database.SetMaxOpenConns(1)
	version, err := migrations.Version(ctx, database)
	if err != nil {
		return nil, err
	}
	if version != migrations.Target() {
		return nil, fmt.Errorf("recovery rotation requires a current schema: database v%d, binary target v%d; no migration was run", version, migrations.Target())
	}
	if record.Retained != nil {
		retainedVersion, err := record.Retained.version()
		if err != nil {
			return nil, err
		}
		if retainedVersion > version {
			return nil, fmt.Errorf("retained recovery version v%d is newer than source v%d", retainedVersion, version)
		}
	}

	ts := time.Now().UTC().Format(recoveryNameTimestampLayout)
	base := fmt.Sprintf("%sv%d-%s", migrationBackupPrefix, version, ts)
	if err := checkSnapshotHeadroom(database, filepath.Join(SnapshotDir(), base+".db")); err != nil {
		return nil, err
	}
	path, size, err := writeRecoveryCopy(ctx, database, SnapshotDir(), base, int(version), ts)
	if err != nil {
		return nil, err
	}
	if err := verifyRecoverySnapshotIntegrity(ctx, path); err != nil {
		return nil, errors.Join(err, os.Remove(path))
	}
	replacement := &recordedCopy{Name: filepath.Base(path), Size: size}
	next := migrationRecoveryRecord{Format: migrationRecoveryFormat, Retained: replacement}
	result := &RecoveryRotation{Path: path, Bytes: size, PreviousPath: previous}
	if record.Retained != nil {
		result.PreviousBytes = record.Retained.Size
	}
	installed, err := writeMigrationRecoveryRecord(next)
	if err != nil {
		if !installed {
			return nil, errors.Join(fmt.Errorf("recovery ownership unchanged: %w", err), os.Remove(path))
		}
		// A failed directory sync cannot justify deleting either copy. A later
		// explicit GC syncs the record directory before deleting excess copies.
		return result, fmt.Errorf("replacement %s installed but durability unconfirmed; both recovery copies kept: %w", path, err)
	}
	if previous == "" {
		return result, nil
	}
	if _, err := verifyRecordedCopy(ctx, SnapshotDir(), *record.Retained); err != nil {
		return result, fmt.Errorf("replacement retained at %s; previous copy not retired: %w", path, err)
	}
	current, err := os.Lstat(previous)
	if err != nil {
		return result, err
	}
	if !os.SameFile(previousInfo, current) || !previousInfo.ModTime().Equal(current.ModTime()) {
		return result, fmt.Errorf("replacement retained at %s; previous copy changed and was not retired: %s", path, previous)
	}
	if err := os.Remove(previous); err != nil {
		return result, fmt.Errorf("replacement retained at %s; retire previous copy: %w", path, err)
	}
	if err := syncPath(SnapshotDir()); err != nil {
		return result, fmt.Errorf("replacement retained at %s; sync retired copy directory: %w", path, err)
	}
	return result, nil
}

func verifyRecoverySnapshotIntegrity(ctx context.Context, path string) error {
	dsn := (&url.URL{Scheme: "file", Path: path, RawQuery: "mode=ro"}).String()
	copyDB, err := sql.Open("sqlite", dsn)
	if err != nil {
		return err
	}
	defer copyDB.Close()
	rows, err := copyDB.QueryContext(ctx, "PRAGMA integrity_check")
	if err != nil {
		return fmt.Errorf("verify replacement integrity: %w", err)
	}
	defer rows.Close()
	checked := false
	for rows.Next() {
		var verdict string
		if err := rows.Scan(&verdict); err != nil {
			return err
		}
		if verdict != "ok" {
			return fmt.Errorf("replacement integrity check failed: %s", verdict)
		}
		checked = true
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if !checked {
		return fmt.Errorf("replacement integrity check returned no verdict")
	}
	return nil
}
