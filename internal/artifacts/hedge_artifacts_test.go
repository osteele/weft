package artifacts

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestAttemptArtifactBytesRemainIsolated(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "true", "artifact isolation")
	if err != nil {
		t.Fatal(err)
	}
	first, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	firstRun := *first.LatestRunID
	if err := db.RequeueByID(database, jobID); err != nil {
		t.Fatal(err)
	}
	second, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	secondRun := *second.LatestRunID
	if firstRun == secondRun {
		t.Fatal("fixture did not create distinct attempts")
	}
	source := filepath.Join(t.TempDir(), "result.json")
	// Fetch the selected result first, then a late historical sibling. The
	// second fetch must preserve the first attempt's independently cached bytes.
	for _, item := range []struct {
		run     int64
		content string
	}{
		{secondRun, "selected result"}, {firstRun, "historical result"},
	} {
		if err := os.WriteFile(source, []byte(item.content), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := StoreLocalArtifactForRun(database, jobID, item.run, "output/result.json", source); err != nil {
			t.Fatal(err)
		}
	}
	root, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		run     int64
		content string
	}{
		{secondRun, "selected result"}, {firstRun, "historical result"},
	} {
		rows, err := db.ListArtifactsByRun(database, item.run)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) != 1 {
			t.Fatalf("attempt %d artifacts = %+v", item.run, rows)
		}
		data, err := os.ReadFile(filepath.Join(root, rows[0].StoredPath))
		if err != nil || string(data) != item.content {
			t.Fatalf("attempt %d bytes = %q, %v; want %q", item.run, data, err, item.content)
		}
	}
}

func TestRemoteArtifactTransferKeepsOriginalAttemptAttribution(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "true", "in-flight transfer")
	if err != nil {
		t.Fatal(err)
	}
	original, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	originalRun := *original.LatestRunID
	// A caller without an attempt gets one snapshot before the remote I/O.
	request := *original
	request.LatestRunID = nil
	err = StoreRemoteArtifact(database, &request, "output/result.json", "/remote/result.json", func(_, _ string, destination string) error {
		if err := db.RequeueByID(database, jobID); err != nil {
			return err
		}
		return os.WriteFile(destination, []byte("original bytes"), 0o600)
	})
	if err != nil {
		t.Fatal(err)
	}
	current, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if *current.LatestRunID == originalRun {
		t.Fatal("fixture did not advance the attempt during transfer")
	}
	originalArtifacts, err := db.ListArtifactsByRun(database, originalRun)
	if err != nil {
		t.Fatal(err)
	}
	if len(originalArtifacts) != 1 || originalArtifacts[0].JobRunID == nil || *originalArtifacts[0].JobRunID != originalRun {
		t.Fatalf("original attempt cache = %+v", originalArtifacts)
	}
	currentArtifacts, err := db.ListArtifactsByRun(database, *current.LatestRunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(currentArtifacts) != 0 {
		t.Fatalf("old bytes attributed to new attempt: %+v", currentArtifacts)
	}
	root, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(root, originalArtifacts[0].StoredPath))
	if err != nil || string(data) != "original bytes" {
		t.Fatalf("cached bytes = %q, %v", data, err)
	}
}
