package cmd

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// `weft job list --attr KEY=VALUE` keeps only jobs whose stored attributes
// match every filter pair exactly. The flag rides the shared list-filter
// plumbing, so `weft project jobs` accepts it too.
func TestJobListAttrFilter(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)

	reviewID, err := db.RecordQueued(database, "studio", "/tmp/review", "echo review", "")
	if err != nil {
		t.Fatalf("record review job: %v", err)
	}
	if err := db.SetJobMetadata(database, reviewID, &db.JobMetadata{Attributes: map[string]string{
		"submitter": "agent-review", "subject": "alpha",
	}}); err != nil {
		t.Fatalf("set review attributes: %v", err)
	}
	offloadID, err := db.RecordQueued(database, "studio", "/tmp/offload", "echo offload", "")
	if err != nil {
		t.Fatalf("record offload job: %v", err)
	}
	if err := db.SetJobMetadata(database, offloadID, &db.JobMetadata{Attributes: map[string]string{
		"submitter": "agent-offload",
	}}); err != nil {
		t.Fatalf("set offload attributes: %v", err)
	}

	t.Run("matches one job", func(t *testing.T) {
		listAttrs = []string{"submitter=agent-review"}
		jobs, err := collectJobsForList(database, nil)
		if err != nil {
			t.Fatalf("collectJobsForList: %v", err)
		}
		if len(jobs) != 1 || jobs[0].ID != reviewID {
			t.Fatalf("filter returned %d jobs, want only %d", len(jobs), reviewID)
		}
	})

	t.Run("all pairs must match", func(t *testing.T) {
		listAttrs = []string{"submitter=agent-review", "subject=alpha"}
		jobs, err := collectJobsForList(database, nil)
		if err != nil {
			t.Fatalf("collectJobsForList: %v", err)
		}
		if len(jobs) != 1 || jobs[0].ID != reviewID {
			t.Fatalf("conjunctive filter returned %d jobs, want only %d", len(jobs), reviewID)
		}
		listAttrs = []string{"submitter=agent-review", "subject=missing"}
		jobs, err = collectJobsForList(database, nil)
		if err != nil {
			t.Fatalf("collectJobsForList: %v", err)
		}
		if len(jobs) != 0 {
			t.Fatalf("conjunctive filter returned %d jobs, want none", len(jobs))
		}
	})

	t.Run("mismatched value excludes", func(t *testing.T) {
		listAttrs = []string{"submitter=agent-offload"}
		jobs, err := collectJobsForList(database, nil)
		if err != nil {
			t.Fatalf("collectJobsForList: %v", err)
		}
		if len(jobs) != 1 || jobs[0].ID != offloadID {
			t.Fatalf("filter returned %d jobs, want only %d", len(jobs), offloadID)
		}
	})

	t.Run("invalid filter is a usage error", func(t *testing.T) {
		listAttrs = []string{"noequals"}
		_, err := collectJobsForList(database, nil)
		if err == nil {
			t.Fatal("collectJobsForList accepted an invalid --attr filter")
		}
		if !strings.Contains(err.Error(), "KEY=VALUE") {
			t.Fatalf("error = %q", err)
		}
	})
}

// The job-list JSON envelope embeds the terminal row encoder, so the
// attributes object reaches `weft job list --format json` consumers.
func TestJobListJSONIncludesAttributes(t *testing.T) {
	restoreListFlags(t)
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "studio", "/tmp/attr", "echo attr", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Attributes: map[string]string{
		"submitter": "agent-review",
	}}); err != nil {
		t.Fatalf("set attributes: %v", err)
	}

	listFormat, listAllHosts, listAll, listLimit = "json", true, true, 0
	stdout := captureStdout(t, func() {
		if err := renderListPlain(database, nil); err != nil {
			t.Fatalf("renderListPlain: %v", err)
		}
	})
	var document struct {
		Jobs []map[string]any `json:"jobs"`
	}
	if err := json.Unmarshal([]byte(stdout), &document); err != nil {
		t.Fatalf("unmarshal job-list JSON: %v\n%s", err, stdout)
	}
	if len(document.Jobs) != 1 {
		t.Fatalf("jobs = %d rows, want 1", len(document.Jobs))
	}
	attributes, ok := document.Jobs[0]["attributes"].(map[string]any)
	if !ok {
		t.Fatalf("attributes = %#v, want object", document.Jobs[0]["attributes"])
	}
	if attributes["submitter"] != "agent-review" {
		t.Fatalf("attributes = %v", attributes)
	}
}
