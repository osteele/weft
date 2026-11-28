package db

import (
	"database/sql"
	"errors"
	"testing"
)

func TestArtifactExactNULLAttributionAndDefaultSelectionRemainDistinct(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/project", "true", "artifact attribution")
	if err != nil {
		t.Fatal(err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job = %+v, %v", job, err)
	}
	if err := UpsertArtifactExact(database, Artifact{
		JobID: jobID, Path: "output/legacy.txt", StoredPath: "", SizeBytes: -1,
	}); err != nil {
		t.Fatal(err)
	}
	legacy, err := FindArtifactByRunPath(database, jobID, nil, "output/legacy.txt", "")
	if err != nil {
		t.Fatalf("legacy lookup: %v", err)
	}
	if legacy.JobRunID != nil {
		t.Fatalf("exact legacy upsert invented attempt %d", *legacy.JobRunID)
	}
	if _, err := FindArtifactByRunPath(database, jobID, job.LatestRunID, "output/legacy.txt", ""); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("legacy row appeared in current attempt: %v", err)
	}

	// The long-standing default upsert API still opts into latest-run
	// attribution; only the explicit exact API preserves NULL.
	if err := UpsertArtifact(database, Artifact{
		JobID: jobID, Path: "output/current.txt", StoredPath: "current.txt", SizeBytes: 1,
	}); err != nil {
		t.Fatal(err)
	}
	current, err := FindArtifactByRunPath(database, jobID, job.LatestRunID, "output/current.txt", "")
	if err != nil || current.JobRunID == nil || *current.JobRunID != *job.LatestRunID {
		t.Fatalf("default latest-run selection changed: %+v, %v", current, err)
	}
}

func TestArtifactRemoteCopyHostLocatorAndAliasConflict(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/project", "true", "remote locators")
	if err != nil {
		t.Fatal(err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job = %+v, %v", job, err)
	}
	runID := *job.LatestRunID
	for _, name := range []string{"first", "second"} {
		if err := RecordArtifactRemoteCopy(database, ArtifactRemoteCopy{
			JobID: jobID, AttemptID: runID, Path: "output/result.bin", Name: name,
			Host: "host-alpha", RemotePath: "/retained/result.bin", SizeBytes: -1,
		}); err != nil {
			t.Fatal(err)
		}
	}
	locator, err := ArtifactRemoteCopyForPath(database, jobID, runID, "output/result.bin")
	if err != nil || locator == nil {
		t.Fatalf("locator = %+v, %v", locator, err)
	}
	if locator.JobID != jobID || locator.AttemptID != runID || locator.Host != "host-alpha" || locator.RemotePath != "/retained/result.bin" || locator.SizeBytes != -1 {
		t.Fatalf("incomplete host provenance: %+v", locator)
	}
	if err := RecordArtifactRemoteCopy(database, ArtifactRemoteCopy{
		JobID: jobID, AttemptID: runID, Path: "output/result.bin", Name: "conflict",
		Host: "host-alpha", RemotePath: "/different/result.bin", SizeBytes: -1,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := ArtifactRemoteCopyForPath(database, jobID, runID, "output/result.bin"); err == nil {
		t.Fatal("conflicting alias locators were resolved by arbitrary row selection")
	}
}

func TestArtifactRemoteCopyUnknownDoesNotDowngradeObservedSize(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/project", "true", "remote size")
	if err != nil {
		t.Fatal(err)
	}
	copy := ArtifactRemoteCopy{JobID: jobID, Path: "output/empty", R2Key: "jobs/1/runs/0/outputs/output/empty", SizeBytes: 0}
	if err := RecordArtifactRemoteCopy(database, copy); err != nil {
		t.Fatal(err)
	}
	copy.SizeBytes = -1
	if err := RecordArtifactRemoteCopy(database, copy); err != nil {
		t.Fatal(err)
	}
	locator, err := ArtifactRemoteCopyForPath(database, jobID, 0, "output/empty")
	if err != nil || locator == nil || locator.SizeBytes != 0 {
		t.Fatalf("observed empty-body size was downgraded: %+v, %v", locator, err)
	}
}

func TestArtifactExactRejectsAnotherJobsPhysicalAttemptWithoutMutatingOwner(t *testing.T) {
	database := setupTestDB(t)
	ownerID, err := RecordQueued(database, "host-alpha", "/tmp/owner", "true", "owner")
	if err != nil {
		t.Fatal(err)
	}
	otherID, err := RecordQueued(database, "host-beta", "/tmp/other", "true", "other")
	if err != nil {
		t.Fatal(err)
	}
	owner, err := GetJobByID(database, ownerID)
	if err != nil || owner.LatestRunID == nil {
		t.Fatalf("owner attempt: %+v, %v", owner, err)
	}
	runID := *owner.LatestRunID
	const rel = "outputs/result.bin"
	original := Artifact{JobID: ownerID, JobRunID: &runID, Path: rel, Name: "result", StoredPath: "owner/result.bin", SizeBytes: 5, SHA256: "owner-hash"}
	if err := UpsertArtifactExact(database, original); err != nil {
		t.Fatal(err)
	}
	if err := UpsertArtifactExact(database, Artifact{
		JobID: otherID, JobRunID: &runID, Path: rel, Name: "result", StoredPath: "wrong/result.bin", SizeBytes: 3, SHA256: "wrong-hash",
	}); err == nil {
		t.Fatal("cross-job physical attempt accepted by exact artifact upsert")
	}
	kept, err := FindArtifactByRunPath(database, ownerID, &runID, rel, "result")
	if err != nil || kept == nil || kept.StoredPath != original.StoredPath || kept.SHA256 != original.SHA256 || kept.SizeBytes != original.SizeBytes {
		t.Fatalf("owner artifact changed: %+v, %v", kept, err)
	}
	if _, err := FindArtifactByRunPath(database, otherID, &runID, rel, "result"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("wrong job gained owner's attempt artifact: %v", err)
	}

	valid := ArtifactRemoteCopy{JobID: ownerID, AttemptID: runID, Path: rel, Name: "result", Host: "host-alpha", RemotePath: "~/.cache/weft/artifacts/JOB/RUN/outputs/result.bin", SizeBytes: 5}
	if err := RecordArtifactRemoteCopy(database, valid); err != nil {
		t.Fatalf("clean home-relative immutable custody rejected: %v", err)
	}
	wrong := valid
	wrong.JobID = otherID
	wrong.Host = "host-beta"
	wrong.RemotePath = "~/.cache/weft/artifacts/OTHER/RUN/outputs/result.bin"
	if err := RecordArtifactRemoteCopy(database, wrong); err == nil {
		t.Fatal("cross-job physical attempt accepted by remote locator registration")
	}
	got, err := ArtifactRemoteCopyForPath(database, ownerID, runID, rel)
	if err != nil || got == nil || got.Host != valid.Host || got.RemotePath != valid.RemotePath || got.SizeBytes != valid.SizeBytes {
		t.Fatalf("owner locator changed: %+v, %v", got, err)
	}
	if got, err := ArtifactRemoteCopyForPath(database, otherID, runID, rel); err != nil || got != nil {
		t.Fatalf("wrong job gained authoritative locator: %+v, %v", got, err)
	}
}

func TestArtifactRemoteCopyRejectsTraversalInHomeRelativeCustody(t *testing.T) {
	database := setupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp/project", "true", "custody")
	if err != nil {
		t.Fatal(err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job attempt: %+v, %v", job, err)
	}
	copy := ArtifactRemoteCopy{JobID: jobID, AttemptID: *job.LatestRunID, Path: "outputs/result.bin", Host: "host-alpha", RemotePath: "~/.cache/weft/artifacts/JOB/RUN/outputs/../result.bin", SizeBytes: -1}
	if err := RecordArtifactRemoteCopy(database, copy); err == nil {
		t.Fatal("traversal in immutable home-relative custody was accepted")
	}
	got, err := ArtifactRemoteCopyForPath(database, jobID, copy.AttemptID, copy.Path)
	if err != nil || got != nil {
		t.Fatalf("invalid custody gained locator: %+v, %v", got, err)
	}
}
