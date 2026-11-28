package logcache

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestWriteAndRead(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	content := "line1\nline2\nline3\n"
	if err := Write(42, content); err != nil {
		t.Fatalf("Write: %v", err)
	}

	got, err := Read(42)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if got != content {
		t.Fatalf("Read returned %q, want %q", got, content)
	}
}

func TestWriteCreatesMetaFile(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	if err := Write(100, "data"); err != nil {
		t.Fatalf("Write: %v", err)
	}

	// Write marks as complete by default
	if !IsComplete(100) {
		t.Fatal("expected IsComplete=true after Write")
	}

	// Meta file should exist
	if _, err := os.Stat(metaPath(100)); err != nil {
		t.Fatalf("meta file not found: %v", err)
	}
}

func TestWriteWithMetaPartial(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	if err := WriteWithMeta(200, "partial data", false); err != nil {
		t.Fatalf("WriteWithMeta: %v", err)
	}

	if IsComplete(200) {
		t.Fatal("expected IsComplete=false for partial cache")
	}

	got, err := Read(200)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	if got != "partial data" {
		t.Fatalf("Read returned %q, want %q", got, "partial data")
	}
}

func TestRunScopedCachesKeepBytesAndCompletenessIsolated(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	const jobID int64 = 201
	selectedRun := int64(77)
	loserRun := int64(78)
	if err := WriteWithMetaForRun(jobID, &selectedRun, "selected bytes", true); err != nil {
		t.Fatal(err)
	}
	if err := WriteWithMetaForRun(jobID, &loserRun, "late loser bytes", false); err != nil {
		t.Fatal(err)
	}
	got, err := ReadForRun(jobID, selectedRun)
	if err != nil || got != "selected bytes" {
		t.Fatalf("selected run read = %q, %v", got, err)
	}
	if !IsCompleteForRun(jobID, selectedRun) {
		t.Fatal("selected run completeness changed after loser write")
	}
	got, err = ReadForRun(jobID, loserRun)
	if err != nil || got != "late loser bytes" {
		t.Fatalf("loser run read = %q, %v", got, err)
	}
	if IsCompleteForRun(jobID, loserRun) {
		t.Fatal("loser partial cache became complete")
	}
	if _, err := Read(jobID); !os.IsNotExist(err) {
		t.Fatalf("run-scoped bytes leaked into unscoped read: %v", err)
	}
}

func TestWriteWithMetaWithoutRunUsesLegacyCache(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	if err := WriteWithMetaForRun(202, nil, "legacy bytes", true); err != nil {
		t.Fatal(err)
	}
	got, err := Read(202)
	if err != nil || got != "legacy bytes" {
		t.Fatalf("legacy read = %q, %v", got, err)
	}
}

func TestIsCompleteReturnsFalseForMissing(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	if IsComplete(999) {
		t.Fatal("expected IsComplete=false for non-existent job")
	}
}

func TestDeleteRemovesLegacyAndRunScopedCaches(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	if err := Write(300, "legacy data"); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := WriteForRun(300, 9, "attempt data"); err != nil {
		t.Fatalf("WriteForRun: %v", err)
	}
	if err := Delete(300); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if Exists(300) || ExistsForRun(300, 9) {
		t.Fatal("expected all job cache files to be removed")
	}
	if _, err := os.Stat(metaPath(300)); !os.IsNotExist(err) {
		t.Fatal("expected legacy metadata to be removed")
	}
	if _, err := os.Stat(metaPathForRun(300, 9)); !os.IsNotExist(err) {
		t.Fatal("expected run metadata to be removed")
	}
}

func TestDeleteNonExistentIsNoOp(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	if err := Delete(999); err != nil {
		t.Fatalf("Delete non-existent: %v", err)
	}
}

func TestPruneRemovesOldMetaFiles(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	if err := Write(400, "old data"); err != nil {
		t.Fatalf("Write: %v", err)
	}
	if err := WriteForRun(400, 12, "old attempt data"); err != nil {
		t.Fatalf("WriteForRun: %v", err)
	}
	oldTime := time.Now().Add(-48 * time.Hour)
	if err := os.Chtimes(CachePath(400), oldTime, oldTime); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(CachePathForRun(400, 12), oldTime, oldTime); err != nil {
		t.Fatal(err)
	}

	pruned, err := Prune(24 * time.Hour)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if pruned != 2 {
		t.Fatalf("expected 2 pruned logs, got %d", pruned)
	}

	if Exists(400) || ExistsForRun(400, 12) {
		t.Fatal("expected legacy and attempt log files to be pruned")
	}
	if _, err := os.Stat(metaPath(400)); !os.IsNotExist(err) {
		t.Fatal("expected legacy metadata to be pruned")
	}
	if _, err := os.Stat(metaPathForRun(400, 12)); !os.IsNotExist(err) {
		t.Fatal("expected run metadata to be pruned")
	}
}

func TestPruneKeepsRecentFiles(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	if err := Write(500, "recent data"); err != nil {
		t.Fatalf("Write: %v", err)
	}

	pruned, err := Prune(24 * time.Hour)
	if err != nil {
		t.Fatalf("Prune: %v", err)
	}
	if pruned != 0 {
		t.Fatalf("expected 0 pruned, got %d", pruned)
	}

	if !Exists(500) {
		t.Fatal("expected recent log file to be kept")
	}
}

func TestExistsAndCachePath(t *testing.T) {
	t.Setenv("HOME", t.TempDir())

	if Exists(600) {
		t.Fatal("expected Exists=false before write")
	}

	if err := Write(600, "data"); err != nil {
		t.Fatalf("Write: %v", err)
	}

	if !Exists(600) {
		t.Fatal("expected Exists=true after write")
	}

	path := CachePath(600)
	if filepath.Base(path) != "600.log" {
		t.Fatalf("unexpected cache path: %s", path)
	}
}
