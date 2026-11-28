package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

func seedJobDetailFixture(t *testing.T) (*db.Job, edgeViewDeps) {
	t.Helper()
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 42, "", "/tmp/project", "uv run train.py", "fixture job", ""); err != nil {
		t.Fatal(err)
	}
	// A future fixture time suppresses the wall-clock-derived "Waiting" line
	// while keeping the job inside the published recency window.
	if _, err := database.Exec(`UPDATE jobs SET created_at = ? WHERE id = ?`, int64(4102444800), int64(42)); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, int64(4102444800), int64(42)); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, 42)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: job=%v err=%v", job, err)
	}
	return job, edgeViewDeps{DB: database, Cfg: &config.Config{}}
}

func withoutUsageHints(t *testing.T) {
	t.Helper()
	hintsMu.Lock()
	savedConfigured, savedEnabled := hintsConfigured, hintsEnabled
	hintsConfigured, hintsEnabled = true, false
	hintsMu.Unlock()
	t.Cleanup(func() {
		hintsMu.Lock()
		hintsConfigured, hintsEnabled = savedConfigured, savedEnabled
		hintsMu.Unlock()
	})
}

func setStatusEdgeFlags(t *testing.T) {
	t.Helper()
	saved := []bool{statusSync, statusNoSync, statusFast, statusWait, statusJSON}
	savedTimeout := statusSSHTimeout
	t.Cleanup(func() {
		statusSync, statusNoSync, statusFast, statusWait, statusJSON = saved[0], saved[1], saved[2], saved[3], saved[4]
		statusSSHTimeout = savedTimeout
	})
	statusSync, statusNoSync, statusFast, statusWait, statusJSON = false, true, false, false, false
	statusSSHTimeout = 0
}

func setJobInfoEdgeFlags(t *testing.T) {
	t.Helper()
	saved := []bool{jobInfoSync, jobInfoNoSync, jobInfoAllAttempts, jobInfoJSON}
	t.Cleanup(func() {
		jobInfoSync, jobInfoNoSync, jobInfoAllAttempts, jobInfoJSON = saved[0], saved[1], saved[2], saved[3]
	})
	jobInfoSync, jobInfoNoSync, jobInfoAllAttempts, jobInfoJSON = false, true, false, false
}

// TestJobDetailProducerUsesFormattedSectionID kills a mutation that publishes
// a job document under numeric or mismatched identity.
func TestJobDetailProducerUsesFormattedSectionID(t *testing.T) {
	withoutUsageHints(t)
	_, deps := seedJobDetailFixture(t)
	body, err := produceJobDetailSection(context.Background(), deps, 42)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(body, []byte(`"job_id": "wj42"`)) {
		t.Fatalf("job detail section = %s", body)
	}
}

// TestJobStatusJSONPinsStructuredFieldsAndEdgeSource kills mutations that
// omit the structured by-product or attach provenance outside the source key.
func TestJobStatusJSONPinsStructuredFieldsAndEdgeSource(t *testing.T) {
	withoutUsageHints(t)
	_, deps := seedJobDetailFixture(t)
	em := edgeTestRuntime(t, deps)
	setStatusEdgeFlags(t)
	statusJSON = true
	stdout, _, err := captureEdgeCmd(t, "status", func(cmd *cobra.Command) error {
		return runJobStatusEdge(cmd, []string{"wj42"}, em)
	})
	if err != nil {
		t.Fatal(err)
	}
	var got struct {
		Version int    `json:"version"`
		JobID   string `json:"job_id"`
		Host    string `json:"host"`
		Status  string `json:"status"`
		Source  struct {
			HubHost string `json:"hub_host"`
		} `json:"source"`
	}
	if err := json.Unmarshal([]byte(stdout), &got); err != nil {
		t.Fatal(err)
	}
	if got.Version != 1 || got.JobID != "wj42" || got.Host != "(unplaced)" || got.Status != "queued" || got.Source.HubHost != "test-hub" {
		t.Fatalf("status JSON = %+v", got)
	}
}

func TestJobStatusEdgeJSONPreservesRequestedOrder(t *testing.T) {
	withoutUsageHints(t)
	_, deps := seedJobDetailFixture(t)
	if err := db.RecordQueuedWithGPUAndID(deps.DB, 7, "", t.TempDir(), "true", "lower-ID job", ""); err != nil {
		t.Fatal(err)
	}
	em := edgeTestRuntime(t, deps)
	setStatusEdgeFlags(t)
	statusJSON = true
	stdout, _, err := captureEdgeCmd(t, "status", func(cmd *cobra.Command) error {
		return runJobStatusEdge(cmd, []string{"wj42,7", "wj42"}, em)
	})
	if err != nil {
		t.Fatal(err)
	}
	var views []struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal([]byte(stdout), &views); err != nil {
		t.Fatal(err)
	}
	if len(views) != 2 || views[0].JobID != "wj42" || views[1].JobID != "wj7" {
		t.Fatalf("edge status lost requested order or deduplication: %+v", views)
	}
}
