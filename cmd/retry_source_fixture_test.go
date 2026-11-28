package cmd

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/db"
	srcsync "github.com/osteele/weft/internal/sync"
)

func staticSubmittedSourcePin(t *testing.T, database *sql.DB) *db.JobSourceMetadata {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "source.txt"), []byte("submitted source\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Build the pin against the caller's owning database: a nested test
	// database here would repoint the process database path away from the
	// ledger the fixture's jobs live in.
	manifest, tmpPaths, err := srcsync.BuildCloudSourceManifestForInputsAndCommands(context.Background(), database, dir, nil, nil)
	if err != nil {
		t.Fatalf("build submitted source manifest: %v", err)
	}
	for _, path := range tmpPaths {
		_ = os.Remove(path)
	}
	return jobSourceMetadataFromManifest(manifest, true)
}

// seedSubmittedSourcePin records a submitted immutable source closure on an
// existing job row, preserving any metadata the fixture already staged. A
// default (retained) retry then admits the job without rescanning the working
// tree, which is the contract under test; refresh-capture behavior is covered
// elsewhere by tests that pass overrides.RefreshSource.
func seedSubmittedSourcePin(t *testing.T, database *sql.DB, jobID int64) {
	t.Helper()
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load job %d to seed its submitted source: %v", jobID, err)
	}
	if job == nil {
		t.Fatalf("job %d not found; cannot seed its submitted source", jobID)
	}
	meta := &db.JobMetadata{}
	if job.Metadata != nil {
		meta = cloneJobMetadata(job.Metadata)
	}
	meta.Source = staticSubmittedSourcePin(t, database)
	if err := db.SetJobMetadata(database, jobID, meta); err != nil {
		t.Fatalf("seed submitted source pin on job %d: %v", jobID, err)
	}
}
