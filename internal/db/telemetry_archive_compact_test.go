package db

import (
	"database/sql"
	"errors"
	"os"
	"testing"
)

func compactFixture(t *testing.T) (*sql.DB, int64) {
	t.Helper()
	database := SetupTestDB(t)
	UseWALWriterForTest(t, database)
	database.SetMaxIdleConns(1)
	for _, statement := range []string{
		`PRAGMA wal_autocheckpoint = 0`,
		`PRAGMA busy_timeout = 1`,
		`CREATE TABLE compact_probe (id INTEGER PRIMARY KEY, value BLOB NOT NULL)`,
		`INSERT INTO compact_probe VALUES (1, 'retained'), (2, zeroblob(8388608))`,
	} {
		if _, err := database.Exec(statement); err != nil {
			t.Fatal(err)
		}
	}
	var busy, frames, checkpointed int
	if err := database.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &frames, &checkpointed); err != nil || busy != 0 {
		t.Fatalf("fixture checkpoint: busy=%d frames=%d checkpointed=%d err=%v", busy, frames, checkpointed, err)
	}
	info, err := os.Stat(Path())
	if err != nil {
		t.Fatal(err)
	}
	return database, info.Size()
}

func removeCompactFixturePayload(t *testing.T, database *sql.DB) {
	t.Helper()
	if _, err := database.Exec(`DELETE FROM compact_probe WHERE id = 2`); err != nil {
		t.Fatal(err)
	}
}

func requireCompactFixtureRetained(t *testing.T, database *sql.DB) {
	t.Helper()
	var value string
	if err := database.QueryRow(`SELECT value FROM compact_probe WHERE id = 1`).Scan(&value); err != nil || value != "retained" {
		t.Fatalf("retained data = %q, %v", value, err)
	}
	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM compact_probe`).Scan(&count); err != nil || count != 1 {
		t.Fatalf("retained rows = %d, %v", count, err)
	}
}

func TestCompactReclaimsMainFileAndWALBeforeReturning(t *testing.T) {
	database, before := compactFixture(t)
	removeCompactFixturePayload(t, database)
	if err := Compact(database); err != nil {
		t.Fatal(err)
	}
	after, err := os.Stat(Path())
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() >= before/2 {
		t.Fatalf("compaction returned success without reclaiming the main file: before=%d after=%d", before, after.Size())
	}
	wal, err := os.Stat(Path() + "-wal")
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if err == nil && wal.Size() != 0 {
		t.Fatalf("compaction returned success with %d WAL bytes retained", wal.Size())
	}
	requireCompactFixtureRetained(t, database)
}

func TestCompactRefusesBusyCheckpointWithoutRepacking(t *testing.T) {
	database, before := compactFixture(t)
	reader, err := sql.Open("sqlite", "file:"+Path()+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	read, err := reader.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	var observed string
	if err := read.QueryRow(`SELECT value FROM compact_probe WHERE id = 1`).Scan(&observed); err != nil || observed != "retained" {
		t.Fatalf("reader snapshot = %q, %v", observed, err)
	}
	removeCompactFixturePayload(t, database)
	if err := Compact(database); err == nil {
		t.Fatal("busy reader was reported as successful physical compaction")
	}
	var freePages int
	if err := database.QueryRow(`PRAGMA freelist_count`).Scan(&freePages); err != nil {
		t.Fatal(err)
	}
	if freePages == 0 {
		t.Fatal("VACUUM ran despite the incomplete pre-compaction checkpoint")
	}
	after, err := os.Stat(Path())
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before {
		t.Fatalf("busy checkpoint changed the main file size: before=%d after=%d", before, after.Size())
	}
	requireCompactFixtureRetained(t, database)
}

func TestCompactReportsPendingReclamationAfterRepacking(t *testing.T) {
	database, before := compactFixture(t)
	removeCompactFixturePayload(t, database)
	var busy, frames, checkpointed int
	if err := database.QueryRow(`PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &frames, &checkpointed); err != nil || busy != 0 {
		t.Fatalf("deleted payload checkpoint: busy=%d frames=%d checkpointed=%d err=%v", busy, frames, checkpointed, err)
	}
	reader, err := sql.Open("sqlite", "file:"+Path()+"?mode=ro")
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	read, err := reader.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer read.Rollback()
	var observed string
	if err := read.QueryRow(`SELECT value FROM compact_probe WHERE id = 1`).Scan(&observed); err != nil || observed != "retained" {
		t.Fatalf("reader snapshot = %q, %v", observed, err)
	}
	if err := Compact(database); err == nil {
		t.Fatal("repacking with a blocked final checkpoint was reported as successful physical compaction")
	}
	var freePages int
	if err := database.QueryRow(`PRAGMA freelist_count`).Scan(&freePages); err != nil {
		t.Fatal(err)
	}
	if freePages != 0 {
		t.Fatalf("fixture did not reach the final checkpoint: %d free pages remain", freePages)
	}
	after, err := os.Stat(Path())
	if err != nil {
		t.Fatal(err)
	}
	if after.Size() != before {
		t.Fatalf("pinned reader did not retain the main file: before=%d after=%d", before, after.Size())
	}
	wal, err := os.Stat(Path() + "-wal")
	if err != nil {
		t.Fatal(err)
	}
	if wal.Size() == 0 {
		t.Fatal("fixture did not retain the repacked database in the WAL")
	}
	requireCompactFixtureRetained(t, database)
}
