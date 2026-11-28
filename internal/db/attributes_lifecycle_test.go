package db

import (
	"database/sql"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// Attributes are opaque client metadata recorded at submission. They must
// survive every path that opens a fresh attempt for the same logical job:
// manual requeue, fresh retry attempts, and move-target attempts all build
// new job_metadata through carryForwardPersistentMetadata.
func TestAttributesSurviveRequeue(t *testing.T) {
	database := setupTestDB(t)

	jobID := int64(4101)
	insertTestJob(t, database, jobID, "echo retry-me", "/tmp/project", StatusFailed)
	attributes := map[string]string{
		"submitter":        "agent-review",
		"review_procedure": "approval.v2",
		"model":            "claude-opus-4.6",
		"subject":          "weft/11229",
	}
	if err := SetJobMetadata(database, jobID, &JobMetadata{Attributes: attributes}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}

	if err := RequeueFreshAttemptByID(database, jobID, ""); err != nil {
		t.Fatalf("RequeueFreshAttemptByID: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job == nil || job.Metadata == nil {
		t.Fatalf("job %d has no metadata after requeue: %+v", jobID, job)
	}
	if !reflect.DeepEqual(job.Metadata.Attributes, attributes) {
		t.Fatalf("attributes after requeue = %v, want %v", job.Metadata.Attributes, attributes)
	}
}

func TestWallTimeSurvivesFreshAttemptHandoff(t *testing.T) {
	database := setupTestDB(t)
	jobID := int64(4103)
	insertTestJob(t, database, jobID, "echo bounded", "/tmp/project", StatusFailed)
	if err := SetJobMetadata(database, jobID, &JobMetadata{WallTimeSeconds: 600}); err != nil {
		t.Fatalf("SetJobMetadata submission: %v", err)
	}
	_, err := CreateAttempt(database, jobID, "host-alpha", nil, StatusFailed)
	if err != nil {
		t.Fatalf("CreateAttempt first: %v", err)
	}
	// Model restart's metadata update on the latest attempt, alongside source
	// metadata that otherwise masks the stale jobs.job_metadata fallback.
	if err := SetJobMetadata(database, jobID, &JobMetadata{
		WallTimeSeconds: 1800,
		Source:          &JobSourceMetadata{Hash: "submitted-source"},
	}); err != nil {
		t.Fatalf("SetJobMetadata restart: %v", err)
	}
	newID, err := CreateAttempt(database, jobID, "host-beta", nil, StatusQueued)
	if err != nil {
		t.Fatalf("CreateAttempt placement: %v", err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Metadata == nil || job.Metadata.WallTimeSeconds != 1800 {
		t.Fatalf("job wall time after attempt %d = %+v, want 1800 seconds", newID, job.Metadata)
	}
	if job.Metadata.Source == nil || job.Metadata.Source.Hash != "submitted-source" {
		t.Fatalf("source metadata lost across attempt: %+v", job.Metadata)
	}
}

func TestWallTimeSurvivesFreshRequeueAttempt(t *testing.T) {
	database := setupTestDB(t)
	jobID := int64(4104)
	insertTestJob(t, database, jobID, "echo requeue", "/tmp/project", StatusFailed)
	if err := SetJobMetadata(database, jobID, &JobMetadata{WallTimeSeconds: 1800, Source: &JobSourceMetadata{Hash: "source"}}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}
	if err := RequeueFreshAttemptByID(database, jobID, ""); err != nil {
		t.Fatalf("RequeueFreshAttemptByID: %v", err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Metadata == nil || job.Metadata.WallTimeSeconds != 1800 || job.Metadata.Source == nil {
		t.Fatalf("requeued metadata = %+v, want wall time and source retained", job.Metadata)
	}
}

func TestClearedWallTimeDoesNotResurrectSubmissionFallback(t *testing.T) {
	for _, withSource := range []bool{false, true} {
		t.Run(fmt.Sprintf("source_metadata_%t", withSource), func(t *testing.T) {
			database := setupTestDB(t)
			jobID := int64(4105)
			insertTestJob(t, database, jobID, "echo unlimited", "/tmp/project", StatusFailed)
			if err := SetJobMetadata(database, jobID, &JobMetadata{WallTimeSeconds: 1800}); err != nil {
				t.Fatalf("SetJobMetadata submission: %v", err)
			}
			if _, err := CreateAttempt(database, jobID, "host-alpha", nil, StatusFailed); err != nil {
				t.Fatalf("CreateAttempt first: %v", err)
			}
			// The latest object clears the limit; the submission column retains
			// its earlier positive limit.
			cleared := &JobMetadata{}
			if withSource {
				cleared.Source = &JobSourceMetadata{Hash: "source"}
			}
			if err := SetJobMetadata(database, jobID, cleared); err != nil {
				t.Fatalf("SetJobMetadata clear: %v", err)
			}
			if _, err := CreateAttempt(database, jobID, "host-beta", nil, StatusQueued); err != nil {
				t.Fatalf("CreateAttempt after clear: %v", err)
			}
			job, err := GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID: %v", err)
			}
			if job.WallTime() != 0 {
				t.Fatalf("cleared wall time = %s, want zero/unlimited", job.WallTime())
			}
		})
	}
}

func TestAttributesSurviveFreshAttemptWithoutOtherMetadata(t *testing.T) {
	database := setupTestDB(t)

	jobID := int64(4102)
	insertTestJob(t, database, jobID, "echo retry-me", "/tmp/project", StatusFailed)
	if err := SetJobMetadata(database, jobID, &JobMetadata{Attributes: map[string]string{
		"submitter": "agent-offload",
	}}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}

	attemptID, err := CreateAttempt(database, jobID, "", nil, StatusQueued)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	var raw sql.NullString
	if err := database.QueryRow(`SELECT job_metadata FROM job_attempts WHERE id = ?`, attemptID).Scan(&raw); err != nil {
		t.Fatalf("read attempt metadata: %v", err)
	}
	if !raw.Valid || strings.TrimSpace(raw.String) == "" {
		t.Fatal("fresh attempt has no metadata; attributes were dropped")
	}
	meta := decodeJobMetadata(raw)
	if meta == nil || !reflect.DeepEqual(meta.Attributes, map[string]string{"submitter": "agent-offload"}) {
		t.Fatalf("fresh attempt metadata = %+v", meta)
	}
}
