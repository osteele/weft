package cmd

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/spf13/cobra"
)

func TestJobInfoJSONRentalMetrics(t *testing.T) {
	stubEmptyQueueStatus(t)
	restoreJobInfoFlags(t)
	jobInfoNoSync, jobInfoJSON = true, true
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "metrics")
	if err != nil {
		t.Fatal(err)
	}
	var latest int64
	for i := range 2 {
		launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`UPDATE launches SET launched_at = 10000, ended_at = 13600, cost_per_hour_cents = 50, status = ? WHERE id = ?`, db.LaunchStatusCompleted, launchID); err != nil {
			t.Fatal(err)
		}
		if i > 0 {
			exit := 1
			if err := db.CloseAttempt(database, jobID, db.StatusFailed, &exit, 13600); err != nil {
				t.Fatal(err)
			}
			if _, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusFailed); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatal(err)
		}
		latest = launchID
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = 13569, end_time = 13600 WHERE job_id = ?`, db.StatusFailed, jobID); err != nil {
		t.Fatal(err)
	}

	readJSON := func() struct {
		TargetKind string        `json:"target_kind"`
		Timing     jobTimingView `json:"timing"`
		Cost       jobCostView   `json:"cost"`
	} {
		t.Helper()
		var buf bytes.Buffer
		cmd := &cobra.Command{}
		cmd.SetOut(&buf)
		cmd.SetErr(&buf)
		if err := runJobInfo(cmd, []string{ids.FormatJobID(jobID)}); err != nil {
			t.Fatal(err)
		}
		var result struct {
			TargetKind string        `json:"target_kind"`
			Timing     jobTimingView `json:"timing"`
			Cost       jobCostView   `json:"cost"`
		}
		if err := json.Unmarshal(buf.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		return result
	}
	got := readJSON()
	if got.TargetKind != "rental_instance" || got.Timing.DurationSeconds == nil || *got.Timing.DurationSeconds != 31 || got.Timing.Provisional {
		t.Fatalf("placement/timing = %+v", got)
	}
	if got.Cost.RentalInstanceCount != 2 || got.Cost.Total == nil || got.Cost.Total.USD != 1 || got.Cost.Total.Provisional || !got.Cost.Total.Estimated {
		t.Fatalf("total = %+v", got.Cost)
	}
	if got.Cost.LatestInstanceID != ids.FormatInstanceID(latest) || got.Cost.Latest == nil || got.Cost.Latest.USD != 0.5 {
		t.Fatalf("latest = %+v", got.Cost)
	}
	// A finished command on a live rental still has provisional cost.
	if _, err := database.Exec(`UPDATE launches SET status = ? WHERE id = ?`, db.LaunchStatusRunning, latest); err != nil {
		t.Fatal(err)
	}
	got = readJSON()
	if !got.Cost.Total.Provisional || !got.Cost.Latest.Provisional || got.Timing.Provisional {
		t.Fatalf("finality = %+v", got)
	}

	// A shared rental cannot be charged in full to both jobs.
	otherID, err := db.RecordQueued(database, "", "/tmp", "echo other", "other")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, otherID, latest); err != nil {
		t.Fatal(err)
	}
	got = readJSON()
	if got.Cost.Total != nil || got.Cost.RentalInstanceCount != 2 {
		t.Fatalf("shared total = %+v", got.Cost)
	}
	if _, err := database.Exec(`UPDATE launches SET cost_per_hour_cents = 0 WHERE id = ?`, latest); err != nil {
		t.Fatal(err)
	}
	got = readJSON()
	if got.Cost.Latest != nil {
		t.Fatalf("missing rate must be unknown, got %+v", got.Cost.Latest)
	}
}

func TestJobInfoMetricsUnstartedAndOnPrem(t *testing.T) {
	database := db.SetupTestDB(t)
	for _, host := range []string{"", "host-alpha"} {
		jobID, err := db.RecordQueued(database, host, "/tmp", "echo hi", "timing")
		if err != nil {
			t.Fatal(err)
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		job.StartTime = 0
		view := jobPresentationView{}
		if err := populateJobInfoMetrics(database, job, &view); err != nil {
			t.Fatal(err)
		}
		wantKind := db.JobTargetUnplaced
		if host != "" {
			wantKind = db.JobTargetInventoryHost
		}
		if view.TargetKind != wantKind || view.Timing.DurationSeconds != nil || view.Timing.ElapsedSeconds != nil || view.Cost.Total != nil || view.Cost.RentalInstanceCount != 0 {
			t.Fatalf("unstarted %q = %+v, %+v", host, view.Timing, view.Cost)
		}
	}
}
