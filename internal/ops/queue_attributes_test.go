package ops

import (
	"reflect"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestRecordQueuedJobPersistsAttributes(t *testing.T) {
	database := db.SetupTestDB(t)

	attributes := map[string]string{
		"submitter":        "agent-offload",
		"review_procedure": "approval.v2",
		"model":            "gpt-5.2",
	}
	jobID, err := RecordQueuedJob(database, QueueJobParams{
		Host:       "host-alpha",
		WorkingDir: "/tmp/project",
		Command:    "echo hello",
		Attributes: attributes,
	})
	if err != nil {
		t.Fatalf("RecordQueuedJob: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Metadata == nil || !reflect.DeepEqual(job.Metadata.Attributes, attributes) {
		t.Fatalf("stored attributes = %v, want %v", job.Metadata, attributes)
	}
}

func TestRecordQueuedJobAttributesWorkWithoutOtherMetadata(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := RecordQueuedJob(database, QueueJobParams{
		WorkingDir: "/tmp/project",
		Command:    "echo hello",
		Attributes: map[string]string{"submitter": "agent-review"},
	})
	if err != nil {
		t.Fatalf("RecordQueuedJob: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Metadata == nil || len(job.Metadata.Attributes) != 1 || job.Metadata.Attributes["submitter"] != "agent-review" {
		t.Fatalf("stored attributes = %+v", job.Metadata)
	}
}

func TestRecordQueuedJobRejectsInvalidAttributes(t *testing.T) {
	database := db.SetupTestDB(t)
	tests := []struct {
		name       string
		attributes map[string]string
		want       string
	}{
		{"bad key", map[string]string{"Submitter": "x"}, "must match"},
		{"empty value", map[string]string{"submitter": ""}, "got an empty value"},
		{"oversize value", map[string]string{"submitter": strings.Repeat("v", 257)}, "the maximum is"},
	}
	for _, tc := range tests {
		_, err := RecordQueuedJob(database, QueueJobParams{
			WorkingDir: "/tmp/project",
			Command:    "echo hello",
			Attributes: tc.attributes,
		})
		if err == nil {
			t.Fatalf("%s: RecordQueuedJob accepted invalid attributes", tc.name)
		}
		if !strings.Contains(err.Error(), tc.want) {
			t.Fatalf("%s: error = %q, want containing %q", tc.name, err, tc.want)
		}
	}
}

// A resend under the same submit token is handled exactly like any other
// resend whose request fields differ: only the payload set is compared, and
// the recorded job — including its original attributes — is returned
// unchanged (recordQueuedJobTx's submit-token branch never rewrites the
// recorded row).
func TestRecordQueuedJobIdempotentResendKeepsOriginalAttributes(t *testing.T) {
	database := db.SetupTestDB(t)

	params := QueueJobParams{
		WorkingDir:  "/tmp/project",
		Command:     "echo hello",
		SubmitToken: "attributes-resend-token",
		Attributes:  map[string]string{"submitter": "agent-review", "subject": "alpha"},
	}
	first, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("RecordQueuedJob: %v", err)
	}

	params.Attributes = map[string]string{"submitter": "agent-offload"}
	second, err := RecordQueuedJob(database, params)
	if err != nil {
		t.Fatalf("idempotent resend: %v", err)
	}
	if second != first {
		t.Fatalf("resend returned job %d, want the original job %d", second, first)
	}

	job, err := db.GetJobByID(database, first)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	want := map[string]string{"submitter": "agent-review", "subject": "alpha"}
	if job.Metadata == nil || !reflect.DeepEqual(job.Metadata.Attributes, want) {
		t.Fatalf("attributes after resend = %v, want the original %v", job.Metadata, want)
	}
}
