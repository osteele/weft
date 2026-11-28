package db

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"

	"github.com/osteele/weft/internal/db/migrations"
)

func setupRecoveryRotationDB(t *testing.T) *sql.DB {
	t.Helper()
	t.Cleanup(SetDBPath(filepath.Join(t.TempDir(), "jobs.db")))
	database, err := Open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	if _, err := database.Exec(`CREATE TABLE recovery_rotation_payload (id INTEGER PRIMARY KEY, value TEXT, payload BLOB)`); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO recovery_rotation_payload VALUES (1, 'original', zeroblob(1048576))`); err != nil {
		t.Fatal(err)
	}
	return database
}

func TestRotateRecoverySnapshotReplacesOwnershipAndRestoresCurrentData(t *testing.T) {
	database := setupRecoveryRotationDB(t)
	first, err := RotateRecoverySnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if first.PreviousPath != "" {
		t.Fatalf("initial recovery unexpectedly retired %s", first.PreviousPath)
	}
	// The replacement must include committed WAL data and release obsolete
	// payload pages, without changing schema version or migration history.
	if _, err := database.Exec(`UPDATE recovery_rotation_payload SET value = 'current', payload = NULL WHERE id = 1`); err != nil {
		t.Fatal(err)
	}
	second, err := RotateRecoverySnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if second.PreviousPath != first.Path || second.PreviousBytes != first.Bytes || second.Bytes >= first.Bytes {
		t.Fatalf("rotation did not replace the larger previous copy: first=%+v second=%+v", first, second)
	}
	if _, err := os.Lstat(first.Path); !os.IsNotExist(err) {
		t.Fatalf("superseded recovery copy still present: %v", err)
	}
	assertRetainedRecoveryCopy(t, second.Path)
	copyDB, err := sql.Open("sqlite", "file:"+second.Path+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer copyDB.Close()
	var value string
	var payloadIsNull bool
	if err := copyDB.QueryRow(`SELECT value, payload IS NULL FROM recovery_rotation_payload WHERE id = 1`).Scan(&value, &payloadIsNull); err != nil || value != "current" || !payloadIsNull {
		t.Fatalf("restored current data: value=%q payloadIsNull=%t err=%v", value, payloadIsNull, err)
	}
	if version, err := migrations.Version(t.Context(), copyDB); err != nil || version != migrations.Target() {
		t.Fatalf("copy schema changed: version=%d err=%v", version, err)
	}
	if deleted, err := PruneSnapshots(0); err != nil || len(deleted) != 0 {
		t.Fatalf("GC removed or failed to preserve current recovery ownership: deleted=%v err=%v", deleted, err)
	}
}

func TestRotateRecoverySnapshotRefusalsPreserveRecoveryAndData(t *testing.T) {
	for _, boundary := range []string{"pending", "unknown-record", "changed-copy", "cancelled", "low-space", "unknown-space", "busy", "old-schema"} {
		t.Run(boundary, func(t *testing.T) {
			database := setupRecoveryRotationDB(t)
			first, err := RotateRecoverySnapshot(t.Context())
			if err != nil {
				t.Fatal(err)
			}
			ctx := t.Context()
			var expected string
			switch boundary {
			case "pending":
				record, err := readMigrationRecoveryRecord()
				if err != nil {
					t.Fatal(err)
				}
				record.Pending = &pendingMigration{FromVersion: migrations.Target() - 1, ToVersion: migrations.Target()}
				if _, err := writeMigrationRecoveryRecord(record); err != nil {
					t.Fatal(err)
				}
				expected = "is pending"
			case "unknown-record":
				if err := os.WriteFile(migrationRecoveryRecordPath(), []byte(`{"format":"unknown-format"}`), 0o600); err != nil {
					t.Fatal(err)
				}
				expected = "unknown format"
			case "changed-copy":
				f, err := os.OpenFile(first.Path, os.O_APPEND|os.O_WRONLY, 0)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := f.Write([]byte("external change")); err != nil {
					t.Fatal(err)
				}
				if err := f.Close(); err != nil {
					t.Fatal(err)
				}
				expected = "verify retained recovery copy"
			case "cancelled":
				cancelled, cancel := context.WithCancel(ctx)
				cancel()
				ctx = cancelled
				expected = "context canceled"
			case "low-space":
				t.Cleanup(setSnapshotCapacityProbeForTest(func(string) (uint64, error) { return 1, nil }))
				expected = "available=1 bytes"
			case "unknown-space":
				t.Cleanup(setSnapshotCapacityProbeForTest(func(string) (uint64, error) { return 0, errors.New("statfs refused") }))
				expected = "available capacity unknown"
			case "busy":
				lock, err := lockMigrationFile(syscall.LOCK_EX | syscall.LOCK_NB)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { lock.release() })
				expected = "recovery rotation ownership"
			case "old-schema":
				if _, err := database.Exec(`DELETE FROM goose_db_version WHERE version_id = ?`, migrations.Target()); err != nil {
					t.Fatal(err)
				}
				expected = "requires a current schema"
			}
			recordBefore := fileDigest(t, migrationRecoveryRecordPath())
			copyBefore := fileDigest(t, first.Path)
			filesBefore, err := os.ReadDir(SnapshotDir())
			if err != nil {
				t.Fatal(err)
			}
			rotation, err := RotateRecoverySnapshot(ctx)
			if err == nil || !strings.Contains(err.Error(), expected) || rotation != nil {
				t.Fatalf("rotation=%+v err=%v; want refusal containing %q", rotation, err, expected)
			}
			if fileDigest(t, migrationRecoveryRecordPath()) != recordBefore || fileDigest(t, first.Path) != copyBefore {
				t.Fatal("refusal changed retained copy or recovery ownership")
			}
			filesAfter, err := os.ReadDir(SnapshotDir())
			if err != nil || !reflect.DeepEqual(snapshotEntryNames(filesBefore), snapshotEntryNames(filesAfter)) {
				t.Fatalf("refusal accumulated recovery files: before=%v after=%v err=%v", filesBefore, filesAfter, err)
			}
			var value string
			if err := database.QueryRow(`SELECT value FROM recovery_rotation_payload WHERE id = 1`).Scan(&value); err != nil || value != "original" {
				t.Fatalf("refusal changed source data: %q %v", value, err)
			}
		})
	}
}

func TestRotateRecoverySnapshotRecordPublicationFailureKeepsPreviousCopy(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires an unprivileged filesystem permission boundary")
	}
	setupRecoveryRotationDB(t)
	first, err := RotateRecoverySnapshot(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	recordBefore := fileDigest(t, migrationRecoveryRecordPath())
	copyBefore := fileDigest(t, first.Path)
	dir := filepath.Dir(dbPath)
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	rotation, err := RotateRecoverySnapshot(t.Context())
	if err == nil || !strings.Contains(err.Error(), "recovery ownership unchanged") || rotation != nil {
		t.Fatalf("rotation=%+v err=%v; want publication failure", rotation, err)
	}
	if fileDigest(t, migrationRecoveryRecordPath()) != recordBefore || fileDigest(t, first.Path) != copyBefore {
		t.Fatal("failed publication changed previous recovery ownership or copy")
	}
	copies, err := ListSnapshots()
	if err != nil || len(copies) != 1 || copies[0] != first.Path {
		t.Fatalf("failed publication accumulated another recovery copy: %v %v", copies, err)
	}
}

func snapshotEntryNames(entries []os.DirEntry) []string {
	names := make([]string, len(entries))
	for i, entry := range entries {
		names[i] = entry.Name()
	}
	return names
}
