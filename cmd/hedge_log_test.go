package cmd

import (
	"context"
	"errors"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/logcache"
	"github.com/osteele/weft/internal/r2keys"
	"os"
	"testing"
)

func TestLogicalLogCacheRequiresSelectedRunAndNeverFallsBack(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	database, job, sibling := setupHedgedArtifactJob(t)
	selected := *job.LatestRunID
	if err := logcache.WriteForRun(job.ID, selected, "selected winner bytes"); err != nil {
		t.Fatal(err)
	}
	if err := logcache.WriteForRun(job.ID, sibling, "late loser bytes"); err != nil {
		t.Fatal(err)
	}
	got, err := readLogicalJobLog(database, job)
	if err != nil || got != "selected winner bytes" {
		t.Fatalf("logical read = %q, %v", got, err)
	}

	if err := logcache.Delete(job.ID); err != nil {
		t.Fatal(err)
	}
	if err := logcache.WriteForRun(job.ID, sibling, "sibling only"); err != nil {
		t.Fatal(err)
	}
	if err := logcache.Write(job.ID, "legacy only"); err != nil {
		t.Fatal(err)
	}
	if got, err := readLogicalJobLog(database, job); got != "" || !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("missing selected log substituted bytes: %q, %v", got, err)
	}
}

func TestLogicalLogCachePreservesLegacyJobsAndFailsClosedOnUnknownAuthority(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "true", "legacy log")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := logcache.Write(jobID, "legacy bytes"); err != nil {
		t.Fatal(err)
	}
	if got, err := readLogicalJobLog(database, job); err != nil || got != "legacy bytes" {
		t.Fatalf("ordinary legacy read = %q, %v", got, err)
	}

	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := readLogicalJobLog(database, job); got != "" || err == nil {
		t.Fatalf("unknown authority context read = %q, %v; want error", got, err)
	}
}

func TestCloudLogRunFallbackPolicyAndForensicAttempt(t *testing.T) {
	const jobID, selectedRun, siblingRun int64 = 4213, 36531, 36532
	legacyKey := r2keys.JobAttemptResultLog(jobID, 0)
	selectedKey := r2keys.JobAttemptResultLog(jobID, selectedRun)
	if _, err := fetchCloudLogFromR2(context.Background(), nil, jobID, selectedRun, false, 0, 0, 0); err == nil {
		t.Fatal("nil log snapshot store should return an error instead of panicking")
	}

	store := fakeCloudLogObjectStore{
		exists: map[string]bool{legacyKey: true},
		data:   map[string][]byte{legacyKey: []byte("legacy bytes")},
		errs:   map[string]error{},
	}
	if _, err := fetchCloudLogFromR2(context.Background(), store, jobID, selectedRun, false, 0, 0, 0); err == nil {
		t.Fatal("selected-run read fell back to legacy R2 bytes")
	}
	legacy, err := fetchCloudLogFromR2(context.Background(), store, jobID, selectedRun, true, 0, 0, 0)
	if err != nil || legacy.Content != "legacy bytes" {
		t.Fatalf("ordinary run legacy fallback = %+v, %v", legacy, err)
	}
	store.exists[selectedKey] = true
	store.data[selectedKey] = []byte("selected attempt bytes")
	selected, err := fetchCloudLogFromR2(context.Background(), store, jobID, selectedRun, false, 0, 0, 0)
	if err != nil || selected.Content != "selected attempt bytes" {
		t.Fatalf("exact selected run read = %+v, %v", selected, err)
	}
	forensic, err := fetchCloudLogFromR2(context.Background(), store, jobID, siblingRun, false, 0, 0, 0)
	if err == nil || forensic != nil {
		t.Fatalf("forensic sibling unexpectedly read another run: %+v, %v", forensic, err)
	}
	siblingKey := r2keys.JobAttemptResultLog(jobID, siblingRun)
	store.exists[siblingKey] = true
	store.data[siblingKey] = []byte("forensic sibling bytes")
	forensic, err = fetchCloudLogFromR2(context.Background(), store, jobID, siblingRun, false, 0, 0, 0)
	if err != nil || forensic.Content != "forensic sibling bytes" {
		t.Fatalf("exact forensic attempt read = %+v, %v", forensic, err)
	}
}
