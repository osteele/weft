package db

import (
	"database/sql"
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
