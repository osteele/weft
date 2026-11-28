package db

import (
	"bytes"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db/migrations"
)

func TestSnapshot_ProducesValidStandaloneCopy(t *testing.T) {
	src := setupBackupTestDB(t)
	defer os.Remove(dbPath)

	if _, err := src.Exec(`CREATE TABLE x (a INTEGER PRIMARY KEY, b TEXT)`); err != nil {
		t.Fatalf("create table: %v", err)
	}
	if _, err := src.Exec(`INSERT INTO x (a, b) VALUES (1, 'hello'), (2, 'world')`); err != nil {
		t.Fatalf("insert: %v", err)
	}

	dest := filepath.Join(t.TempDir(), "snap.db")
	if err := Snapshot(src, dest); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}

	// Snapshot file must exist and be readable as an independent SQLite DB.
	info, err := os.Stat(dest)
	if err != nil || info.Size() == 0 {
		t.Fatalf("snapshot file missing or empty: %v size=%d", err, info.Size())
	}
	copy, err := sql.Open("sqlite", "file:"+dest+"?mode=ro")
	if err != nil {
		t.Fatalf("open snapshot: %v", err)
	}
	defer copy.Close()
	var n int
	if err := copy.QueryRow(`SELECT COUNT(*) FROM x`).Scan(&n); err != nil {
		t.Fatalf("query snapshot: %v", err)
	}
	if n != 2 {
		t.Fatalf("snapshot row count = %d, want 2", n)
	}
}

func TestSnapshot_RefusesExistingDestination(t *testing.T) {
	src := setupBackupTestDB(t)
	defer os.Remove(dbPath)

	dest := filepath.Join(t.TempDir(), "snap.db")
	if err := os.WriteFile(dest, []byte("existing"), 0o644); err != nil {
		t.Fatalf("seed dest: %v", err)
	}
	if err := Snapshot(src, dest); err == nil {
		t.Fatal("accepted an existing destination")
	}
	content, err := os.ReadFile(dest)
	if err != nil || string(content) != "existing" {
		t.Fatalf("existing destination changed: content=%q err=%v", content, err)
	}
}

func TestPruneSnapshots_KeepsNewestN(t *testing.T) {
	tmp := t.TempDir()
	dbFile := filepath.Join(tmp, "jobs.db")
	if err := os.WriteFile(dbFile, []byte{}, 0o644); err != nil {
		t.Fatalf("touch dbFile: %v", err)
	}
	cleanup := SetDBPath(dbFile)
	defer cleanup()

	// Create 5 snapshot files with staggered mtimes.
	dir := SnapshotDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	now := time.Now()
	for i := 0; i < 5; i++ {
		p := filepath.Join(dir, fmt.Sprintf("jobs.db.snapshot-%d.db", i))
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatalf("write %s: %v", p, err)
		}
		mtime := now.Add(time.Duration(-i) * time.Hour)
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatalf("chtimes: %v", err)
		}
	}

	deleted, err := PruneSnapshots(2)
	if err != nil {
		t.Fatalf("PruneSnapshots: %v", err)
	}
	if len(deleted) != 3 {
		t.Fatalf("deleted = %d, want 3", len(deleted))
	}
	// Two newest (i=0, i=1) must remain; i=2..4 must be gone.
	remaining, err := ListSnapshots()
	if err != nil {
		t.Fatalf("ListSnapshots: %v", err)
	}
	if len(remaining) != 2 {
		t.Fatalf("remaining = %d, want 2", len(remaining))
	}
	for _, p := range remaining {
		base := filepath.Base(p)
		if !strings.HasSuffix(base, "-0.db") && !strings.HasSuffix(base, "-1.db") {
			t.Errorf("kept unexpected snapshot: %s", base)
		}
	}
}

func TestPruneSnapshotsPreservesIncompleteAndUnrelatedFiles(t *testing.T) {
	cleanup := SetDBPath(filepath.Join(t.TempDir(), "jobs.db"))
	t.Cleanup(cleanup)
	dir := SnapshotDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	now := time.Unix(1700000000, 0)
	for i := 0; i < 4; i++ {
		p := filepath.Join(dir, fmt.Sprintf("jobs.db.snapshot-%d.db", i))
		if err := os.WriteFile(p, []byte("snapshot"), 0o600); err != nil {
			t.Fatal(err)
		}
		mtime := now.Add(-time.Duration(i) * time.Hour)
		if err := os.Chtimes(p, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	preserved := []string{
		"jobs.db.pre-migration-v86-incomplete.db",
		"jobs.db.pre-migration-v86-incomplete.db-journal",
		"unrelated.db",
		"notes.txt",
	}
	for _, name := range preserved {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("preserve"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	deleted, err := PruneSnapshots(3)
	wantDeleted := filepath.Join(dir, "jobs.db.snapshot-3.db")
	if err != nil || len(deleted) != 1 || deleted[0].Path != wantDeleted {
		t.Fatalf("deleted=%v err=%v; want only %s", deleted, err, wantDeleted)
	}
	for _, name := range preserved {
		content, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil || string(content) != "preserve" {
			t.Fatalf("retained file %s changed: content=%q err=%v", name, content, err)
		}
	}
	remaining, err := ListSnapshots()
	if err != nil || len(remaining) != 3 {
		t.Fatalf("standalone snapshots=%v err=%v; want three", remaining, err)
	}
	for _, p := range remaining {
		if filepath.Base(p) == "jobs.db.snapshot-3.db" {
			t.Fatalf("oldest standalone snapshot retained: %v", remaining)
		}
	}
}

func TestOpen_TakesMigrationBackupOnUpgrade(t *testing.T) {
	dbFile := filepath.Join(t.TempDir(), "jobs.db")
	seedCurrentTestDBFile(t, dbFile)
	cleanup := SetDBPath(dbFile)
	defer cleanup()

	// Open the cached current schema without replaying its migration history.
	database, err := Open()
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	// Revert the latest migration so both the schema and its version record
	// represent a real upgrade.
	preparePreviousMigrationVersionForTest(t, database)
	database.Close()

	// Snapshot directory must be empty before second Open.
	if entries, _ := os.ReadDir(SnapshotDir()); len(entries) != 0 {
		t.Fatalf("snapshot dir not empty before upgrade: %d entries", len(entries))
	}

	// Second Open must take a backup before running migrations.
	database, err = Open()
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	defer database.Close()

	snaps, err := ListSnapshots()
	if err != nil {
		t.Fatalf("ListSnapshots: %v", err)
	}
	if len(snaps) != 1 {
		t.Fatalf("expected 1 pre-migration snapshot, got %d: %v", len(snaps), snaps)
	}
	if !strings.Contains(filepath.Base(snaps[0]), migrationBackupPrefix) {
		t.Errorf("snapshot name missing pre-migration prefix: %s", snaps[0])
	}

	snapshot, err := sql.Open("sqlite", "file:"+snaps[0]+"?mode=ro")
	if err != nil {
		t.Fatalf("open pre-migration snapshot: %v", err)
	}
	defer snapshot.Close()
	if got, err := migrations.Version(t.Context(), snapshot); err != nil || got != migrations.Target()-1 {
		t.Fatalf("snapshot version = %d (%v), want pre-migration version %d", got, err, migrations.Target()-1)
	}
	// A backup taken after schema changes but before the version update is
	// equally unsafe: the snapshot itself must still be upgradeable.
	restoreFile := filepath.Join(t.TempDir(), "restored.db")
	if err := Snapshot(snapshot, restoreFile); err != nil {
		t.Fatalf("copy pre-migration snapshot: %v", err)
	}
	restored, err := sql.Open("sqlite", restoreFile)
	if err != nil {
		t.Fatalf("open restored snapshot: %v", err)
	}
	defer restored.Close()
	if err := migrations.Up(t.Context(), restored); err != nil {
		t.Fatalf("upgrade restored pre-migration snapshot: %v", err)
	}
	if got, err := migrations.Version(t.Context(), database); err != nil || got != migrations.Target() {
		t.Fatalf("upgraded database version = %d (%v), want %d", got, err, migrations.Target())
	}
	// Reopening the upgraded database must neither replay SQL nor back up again.
	reopened, err := Open()
	if err != nil {
		t.Fatalf("reopen upgraded database: %v", err)
	}
	defer reopened.Close()
	snaps, err = ListSnapshots()
	if err != nil {
		t.Fatalf("ListSnapshots after reopen: %v", err)
	}
	if len(snaps) != 1 {
		t.Fatalf("snapshots after reopening current schema = %d, want 1", len(snaps))
	}
}

// Interrupted recovery-copy staging occupies the snapshot filesystem. The
// pre-migration copy must measure headroom only after that residue is
// removed; checking first would refuse every later copy on a nearly full disk.
func TestOpen_MigrationBackupMeasuresHeadroomAfterClearingStagingResidue(t *testing.T) {
	dbFile := filepath.Join(t.TempDir(), "jobs.db")
	seedCurrentTestDBFile(t, dbFile)
	cleanup := SetDBPath(dbFile)
	defer cleanup()
	database, err := Open()
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	preparePreviousMigrationVersionForTest(t, database)
	database.Close()

	if err := os.MkdirAll(SnapshotDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	residue := recoveryStagingPath(SnapshotDir(), int(migrations.Target()-1), "20260101-000000")
	if err := os.WriteFile(residue, []byte("interrupted copy prefix"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Capacity is sufficient only once the residue's space is freed.
	restoreProbe := setSnapshotCapacityProbeForTest(func(string) (uint64, error) {
		if _, err := os.Stat(residue); err == nil {
			return 1, nil
		}
		return 1 << 40, nil
	})
	defer restoreProbe()

	database, err = Open()
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	defer database.Close()
	if _, err := os.Stat(residue); !os.IsNotExist(err) {
		t.Fatalf("staging residue not removed: %v", err)
	}
	snaps, err := ListSnapshots()
	if err != nil {
		t.Fatalf("ListSnapshots: %v", err)
	}
	if len(snaps) != 1 || !strings.Contains(filepath.Base(snaps[0]), migrationBackupPrefix) {
		t.Fatalf("pre-migration snapshots = %v, want one copy taken after clearing residue", snaps)
	}
}

func TestOpen_ReportsMigrationProgressBeforeBackup(t *testing.T) {
	dbFile := filepath.Join(t.TempDir(), "jobs.db")
	seedCurrentTestDBFile(t, dbFile)
	cleanup := SetDBPath(dbFile)
	defer cleanup()

	database, err := Open()
	if err != nil {
		t.Fatalf("first Open: %v", err)
	}
	preparePreviousMigrationVersionForTest(t, database)
	database.Close()

	var events []MigrationProgressEvent
	restoreReporter := SetMigrationProgressReporter(func(event MigrationProgressEvent) {
		events = append(events, event)
	})
	defer restoreReporter()

	database, err = Open()
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	defer database.Close()

	if len(events) < 4 {
		t.Fatalf("migration progress events = %#v, want at least start/backup_start/backup_done/done", events)
	}
	wantPhases := []string{"migration_start", "backup_start", "backup_done", "migration_done"}
	for i, phase := range wantPhases {
		if events[i].Phase != phase {
			t.Fatalf("event %d phase = %q, want %q; events=%#v", i, events[i].Phase, phase, events)
		}
	}
	if events[0].FromVersion != int(migrations.Target()-1) || events[0].ToVersion != int(migrations.Target()) {
		t.Fatalf("migration start versions = %d -> %d, want %d -> %d", events[0].FromVersion, events[0].ToVersion, migrations.Target()-1, migrations.Target())
	}
	if events[2].Path == "" {
		t.Fatalf("backup_done path is empty: %#v", events[2])
	}
}

func TestOpen_DoesNotReportMigrationProgressForFreshDB(t *testing.T) {
	dbFile := filepath.Join(t.TempDir(), "jobs.db")
	cleanup := SetDBPath(dbFile)
	defer cleanup()

	var events []MigrationProgressEvent
	restoreReporter := SetMigrationProgressReporter(func(event MigrationProgressEvent) {
		events = append(events, event)
	})
	defer restoreReporter()

	database, err := Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer database.Close()

	if len(events) != 0 {
		t.Fatalf("fresh DB migration progress events = %#v, want none", events)
	}
	snaps, err := ListSnapshots()
	if err != nil {
		t.Fatalf("ListSnapshots: %v", err)
	}
	if len(snaps) != 0 {
		t.Fatalf("fresh DB snapshots = %d, want none: %v", len(snaps), snaps)
	}
}

func preparePreviousMigrationVersionForTest(t *testing.T, database *sql.DB) {
	t.Helper()
	if err := migrations.DownTo(t.Context(), database, migrations.Target()-1); err != nil {
		t.Fatalf("revert latest migration: %v", err)
	}
}

func setupBackupTestDB(t *testing.T) *sql.DB {
	t.Helper()
	tmpFile, err := os.CreateTemp(t.TempDir(), "weft-snap-*.db")
	if err != nil {
		t.Fatalf("create temp file: %v", err)
	}
	tmpFile.Close()
	t.Cleanup(func() { os.Remove(tmpFile.Name()) })

	cleanup := SetDBPath(tmpFile.Name())
	t.Cleanup(cleanup)

	database, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=journal_mode(WAL)&_pragma=busy_timeout(30000)", tmpFile.Name()))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	t.Cleanup(func() { database.Close() })
	return database
}

func TestPruneSnapshotsPreservesRecordedRecoveryOwnership(t *testing.T) {
	t.Cleanup(SetDBPath(filepath.Join(t.TempDir(), "jobs.db")))
	if err := os.MkdirAll(SnapshotDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	retained := recordedCopy{Name: "jobs.db.pre-migration-v93-20260101-000000.db", Size: 8}
	pending := recordedCopy{Name: "jobs.db.pre-migration-v94-20260102-000000.db", Size: 8}
	for _, name := range []string{retained.Name, pending.Name, "jobs.db.snapshot-new.db"} {
		if err := os.WriteFile(filepath.Join(SnapshotDir(), name), []byte("snapshot"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := writeMigrationRecoveryRecord(migrationRecoveryRecord{Format: migrationRecoveryFormat, Retained: &retained, Pending: &pendingMigration{FromVersion: 94, ToVersion: 95, Copy: &pending}}); err != nil {
		t.Fatal(err)
	}
	if _, err := PruneSnapshots(0); err != nil {
		t.Fatal(err)
	}
	for _, copy := range []recordedCopy{retained, pending} {
		body, err := os.ReadFile(filepath.Join(SnapshotDir(), copy.Name))
		if err != nil || string(body) != "snapshot" {
			t.Fatalf("recorded recovery copy lost: %s: %q %v", copy.Name, body, err)
		}
	}
	if _, err := os.Stat(filepath.Join(SnapshotDir(), "jobs.db.snapshot-new.db")); !os.IsNotExist(err) {
		t.Fatalf("unowned excess snapshot retained: %v", err)
	}
}

func TestPruneSnapshotsUnknownRecoveryRecordPreservesCopies(t *testing.T) {
	t.Cleanup(SetDBPath(filepath.Join(t.TempDir(), "jobs.db")))
	if err := os.MkdirAll(SnapshotDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(SnapshotDir(), "jobs.db.snapshot-old.db")
	if err := os.WriteFile(path, []byte("snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(migrationRecoveryRecordPath(), []byte(`{"format":"unknown"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := PruneSnapshots(0); err == nil {
		t.Fatal("unknown migration ownership was treated as absent")
	}
	if body, err := os.ReadFile(path); err != nil || string(body) != "snapshot" {
		t.Fatalf("snapshot changed: %q %v", body, err)
	}
}

func TestPruneSnapshotsRefusesActiveMigrationWithoutWaiting(t *testing.T) {
	t.Cleanup(SetDBPath(filepath.Join(t.TempDir(), "jobs.db")))
	if err := os.MkdirAll(SnapshotDir(), 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(SnapshotDir(), "jobs.db.snapshot-old.db")
	if err := os.WriteFile(path, []byte("snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}
	lock, err := acquireMigrationLock()
	if err != nil {
		t.Fatal(err)
	}
	defer lock.release()
	done := make(chan error, 1)
	go func() { _, err := PruneSnapshots(0); done <- err }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("pruning ignored the active migration owner")
		}
	case <-time.After(3 * time.Second):
		_ = lock.release()
		<-done
		t.Fatal("pruning waited on an active migration")
	}
	if body, err := os.ReadFile(path); err != nil || string(body) != "snapshot" {
		t.Fatalf("active owner's snapshot changed: %q %v", body, err)
	}
}

func TestSnapshot_HeadroomUsesWALLogicalSizeAndDestinationFilesystem(t *testing.T) {
	src := setupBackupTestDB(t)
	defer os.Remove(dbPath)
	if _, err := src.Exec(`CREATE TABLE headroom_test (payload BLOB)`); err != nil {
		t.Fatal(err)
	}
	payload := make([]byte, 256<<10)
	if _, err := src.Exec(`INSERT INTO headroom_test(payload) VALUES (?)`, payload); err != nil {
		t.Fatal(err)
	}
	var pages, pageSize int64
	if err := src.QueryRow(`PRAGMA page_count`).Scan(&pages); err != nil {
		t.Fatal(err)
	}
	if err := src.QueryRow(`PRAGMA page_size`).Scan(&pageSize); err != nil {
		t.Fatal(err)
	}
	mainInfo, err := os.Stat(dbPath)
	if err != nil {
		t.Fatal(err)
	}
	if pages <= mainInfo.Size()/pageSize {
		t.Fatalf("logical page_count=%d does not include WAL growth beyond main-file pages=%d", pages, mainInfo.Size()/pageSize)
	}

	destDir := filepath.Join(t.TempDir(), "destination")
	if err := os.Mkdir(destDir, 0o700); err != nil {
		t.Fatal(err)
	}
	probed := ""
	restoreProbe := setSnapshotCapacityProbeForTest(func(path string) (uint64, error) {
		probed = path
		return ^uint64(0), nil
	})
	defer restoreProbe()
	dest := filepath.Join(destDir, "snapshot.db")
	if err := Snapshot(src, dest); err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if probed != destDir {
		t.Fatalf("capacity probe path=%q, want actual destination filesystem path %q", probed, destDir)
	}
	copyDB, err := sql.Open("sqlite", "file:"+dest+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer copyDB.Close()
	var rows int
	if err := copyDB.QueryRow(`SELECT count(*) FROM headroom_test`).Scan(&rows); err != nil || rows != 1 {
		t.Fatalf("snapshot rows=%d err=%v; want one WAL-visible row", rows, err)
	}
}

func TestSnapshot_InsufficientHeadroomHasNoDestinationOrCheckpointSideEffects(t *testing.T) {
	src := setupBackupTestDB(t)
	defer os.Remove(dbPath)
	if _, err := src.Exec(`CREATE TABLE headroom_test (payload BLOB)`); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Exec(`INSERT INTO headroom_test(payload) VALUES (?)`, make([]byte, 128<<10)); err != nil {
		t.Fatal(err)
	}
	wal := dbPath + "-wal"
	before, err := os.ReadFile(wal)
	if err != nil {
		t.Fatalf("read pre-snapshot WAL: %v", err)
	}
	destDir := filepath.Join(t.TempDir(), "not-created", "nested")
	dest := filepath.Join(destDir, "snapshot.db")
	restoreProbe := setSnapshotCapacityProbeForTest(func(string) (uint64, error) { return 1, nil })
	defer restoreProbe()
	err = Snapshot(src, dest)
	if err == nil || !strings.Contains(err.Error(), "available=1 bytes") || !strings.Contains(err.Error(), "estimated required=") {
		t.Fatalf("Snapshot error=%v; want actionable insufficient-headroom details", err)
	}
	if _, err := os.Stat(destDir); !os.IsNotExist(err) {
		t.Fatalf("destination directory was created: %v", err)
	}
	after, err := os.ReadFile(wal)
	if err != nil || !bytes.Equal(after, before) {
		t.Fatalf("WAL changed before rejection: before=%d after=%d err=%v", len(before), len(after), err)
	}
}

func TestSnapshot_UnknownCapacityFailsClosedWithoutDestination(t *testing.T) {
	src := setupBackupTestDB(t)
	defer os.Remove(dbPath)
	if _, err := src.Exec(`CREATE TABLE headroom_test (payload BLOB)`); err != nil {
		t.Fatal(err)
	}
	if _, err := src.Exec(`INSERT INTO headroom_test(payload) VALUES (?)`, []byte("probe")); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "snapshot.db")
	probeErr := errors.New("statfs denied")
	restoreProbe := setSnapshotCapacityProbeForTest(func(string) (uint64, error) { return 0, probeErr })
	defer restoreProbe()
	err := Snapshot(src, dest)
	if !errors.Is(err, probeErr) || !strings.Contains(err.Error(), "available capacity unknown") || !strings.Contains(err.Error(), "required=") {
		t.Fatalf("Snapshot error=%v; want unknown-capacity evidence and logical requirement", err)
	}
	if _, err := os.Stat(dest); !os.IsNotExist(err) {
		t.Fatalf("destination created after unknown-capacity probe: %v", err)
	}
}

func TestEstimateSnapshotHeadroomChecksOverflowAndUnknownSize(t *testing.T) {
	if _, _, err := estimateSnapshotHeadroom((1<<62)-1, 4); err == nil || !strings.Contains(err.Error(), "required size overflow") {
		t.Fatalf("required-size overflow error=%v", err)
	}
	if _, _, err := estimateSnapshotHeadroom(1<<62, 8); err == nil || !strings.Contains(err.Error(), "logical database size overflow") {
		t.Fatalf("logical-size overflow error=%v", err)
	}
	if _, _, err := estimateSnapshotHeadroom(0, 0); err == nil || !strings.Contains(err.Error(), "size unknown") {
		t.Fatalf("unknown-size error=%v", err)
	}
	if logical, required, err := estimateSnapshotHeadroom(0, 4096); err != nil || logical != 0 || required != snapshotHeadroomReserve {
		t.Fatalf("known zero-size estimate=(%d,%d,%v); want (0,%d,nil)", logical, required, err, snapshotHeadroomReserve)
	}
	logical, required, err := estimateSnapshotHeadroom(10, 4096)
	if err != nil || logical != 40960 || required != logical+snapshotHeadroomReserve {
		t.Fatalf("estimate=(%d,%d,%v); want (%d,%d,nil)", logical, required, err, 40960, uint64(40960)+snapshotHeadroomReserve)
	}
}

func TestPublishRecoveryCopyRequiresDurableDirectory(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("requires an unprivileged filesystem permission boundary")
	}
	database := setupRecoveryRotationDB(t)
	lock, err := acquireMigrationLock()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { lock.release() })
	dir := SnapshotDir()
	ts := "20260101-000001"
	version := int(migrations.Target())
	staging := recoveryStagingPath(dir, version, ts)
	if _, err := stageRecoveryCopy(t.Context(), database, staging, version); err != nil {
		t.Fatal(err)
	}
	// Write+execute permits publication, but opening the directory for its
	// durability sync fails. This exercises the real filesystem boundary.
	if err := os.Chmod(dir, 0o300); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(dir, 0o700) })
	if opened, err := os.Open(dir); err == nil {
		opened.Close()
		t.Fatal("permission boundary did not prevent opening the directory")
	} else if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("directory open error=%v; want permission denied", err)
	}
	base := fmt.Sprintf("%sv%d-%s", migrationBackupPrefix, version, ts)
	published, err := publishRecoveryCopy(staging, dir, base)
	if err == nil {
		t.Fatal("reported successful publication despite an unconfirmed directory sync")
	}
	if !errors.Is(err, os.ErrPermission) {
		t.Fatalf("publication error=%v; want the real directory sync error", err)
	}
	// Failure must leave the completed candidate available for recovery,
	// without presenting it as a durably published recovery point.
	if got, err := readRecoveryCopyVersion(t.Context(), published); err != nil || got != migrations.Target() {
		t.Fatalf("uncertain published candidate was lost: version=%d err=%v", got, err)
	}
}

func setSnapshotCapacityProbeForTest(probe func(string) (uint64, error)) func() {
	previous := snapshotFilesystemAvailableBytes
	snapshotFilesystemAvailableBytes = probe
	return func() { snapshotFilesystemAvailableBytes = previous }
}
