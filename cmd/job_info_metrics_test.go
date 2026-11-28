package cmd

import (
	"bytes"
	"encoding/json"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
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
		cmd := commandForTest(t)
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
	attempts, err := db.ListAttempts(database, jobID)
	var rentalAttempts []db.JobAttempt
	for _, attempt := range attempts {
		if attempt.LaunchID != nil && *attempt.LaunchID > 0 {
			rentalAttempts = append(rentalAttempts, attempt)
		}
	}
	if err != nil || len(rentalAttempts) != 2 || len(got.Cost.Attempts) != 2 {
		t.Fatalf("attempt costs = %+v, attempts = %+v, err = %v", got.Cost.Attempts, attempts, err)
	}
	for i, attemptCost := range got.Cost.Attempts {
		if attemptCost.AttemptID != rentalAttempts[i].ID || attemptCost.AttemptNumber != rentalAttempts[i].AttemptNumber || attemptCost.Cost == nil {
			t.Fatalf("attempt cost %d = %+v, want attribution to attempt %+v", i, attemptCost, rentalAttempts[i])
		}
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

func TestJobInfoMachineUsesLatestExecutedAttempt(t *testing.T) {
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)
	now := time.Now().Unix()
	launchedAt := now - 600
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusCompleted, Provider: "vastai", ProviderInstanceID: "provider-old",
		MachineID: "39235", CostPerHourCents: 100, LaunchedAt: &launchedAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "", "/tmp", "echo hi", "mixed attempts")
	if err != nil {
		t.Fatal(err)
	}
	rentalAttemptID, err := db.CreateAttempt(database, jobID, db.LaunchHost(launchID), &launchID, db.StatusCanceled)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET end_time = ? WHERE id = ?`, now, rentalAttemptID); err != nil {
		t.Fatal(err)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil || len(attempts) != 1 {
		t.Fatalf("initial attempts = %+v, %v", attempts, err)
	}
	if attempts[0].ID != rentalAttemptID {
		t.Fatalf("rental attempt id = %d, want %d", attempts[0].ID, rentalAttemptID)
	}
	inventoryAttemptID, err := db.CreateAttempt(database, jobID, "studio", nil, db.StatusRunning)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ?, status = ? WHERE id = ?`, now, db.StatusRunning, inventoryAttemptID); err != nil {
		t.Fatal(err)
	}
	view, err := buildJobInfoPresentation(t.Context(), database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if view.Version != jobInfoPresentationVersion {
		t.Fatalf("info presentation version = %d, want %d", view.Version, jobInfoPresentationVersion)
	}
	wantMachine := &jobMachineView{
		AttemptID: inventoryAttemptID, AttemptNumber: 2, TargetKind: "inventory_host", Host: "studio",
		Reason: "attempt targets inventory host; no rental machine identity applies",
	}
	if view.Machine == nil || *view.Machine != *wantMachine {
		t.Fatalf("machine = %+v, want selected inventory attempt %+v", view.Machine, wantMachine)
	}
	lifecycleLine := "Lifecycle:   target_kind=inventory_host attempt_id=" + strconv.FormatInt(inventoryAttemptID, 10) + " attempt_number=2 host=studio"
	if !strings.Contains(view.Text, lifecycleLine) || strings.Contains(lifecycleLine, ids.FormatInstanceID(launchID)) {
		t.Fatalf("text lifecycle attribution is inconsistent with selected attempt:\n%s", view.Text)
	}
	if view.Cost.Latest != nil || view.Cost.LatestReason != "selected attempt has no rental instance" || len(view.Cost.Attempts) != 1 || view.Cost.Attempts[0].AttemptID != rentalAttemptID {
		t.Fatalf("cost attribution = %+v", view.Cost)
	}
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(raw), `"machine_id":"39235"`) || !strings.Contains(string(raw), `"attempt_id":`+strconv.FormatInt(inventoryAttemptID, 10)) {
		t.Fatalf("JSON attributes superseded rental as execution machine: %s", raw)
	}
}

func TestJobInfoLegacyRentalLifecycleRetainsAssociationProvenance(t *testing.T) {
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusCompleted, Provider: "vastai", ProviderInstanceID: "legacy-provider-id",
		MachineID: "39235",
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE launches SET provider_instance_id = ? WHERE id = ?`, "legacy-provider-id", launchID); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "", "/tmp", "echo hi", "legacy rental")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID = %+v, %v", job, err)
	}
	// Legacy rows carry the association on the job object but have no attempt
	// row to establish that this launch executed the job.
	job.LaunchID = &launchID
	var lifecycle bytes.Buffer
	printJobLifecycleProof(&lifecycle, database, job)
	for _, want := range []string{
		"Lifecycle:   target_kind=rental attempt_attribution=unknown",
		"provider=vastai",
		"instance_id=" + ids.FormatInstanceID(launchID),
		"provider_instance_id=legacy-provider-id",
		"machine_id=vastai/39235",
		"reason=no attempt record identifies execution",
	} {
		if !strings.Contains(lifecycle.String(), want) {
			t.Fatalf("legacy lifecycle missing %q:\n%s", want, lifecycle.String())
		}
	}
	if got := jobLaunch(database, job); got == nil || got.ID != launchID {
		t.Fatalf("legacy displayed launch = %+v, want launch %d", got, launchID)
	}
}

func TestJobInfoLegacyLifecycleReportsUnknownAttemptHistoryOnReadError(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp", "echo hi", "legacy rental")
	if err != nil {
		t.Fatal(err)
	}
	launchID := int64(42)
	job := &db.Job{ID: jobID, LaunchID: &launchID}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	var lifecycle bytes.Buffer
	printJobLifecycleProof(&lifecycle, database, job)
	for _, want := range []string{
		"Lifecycle:   target_kind=rental attempt_attribution=unknown",
		"instance_id=" + ids.FormatInstanceID(launchID),
		"reason=attempt history unknown",
	} {
		if !strings.Contains(lifecycle.String(), want) {
			t.Fatalf("lifecycle missing %q after attempt lookup failure:\n%s", want, lifecycle.String())
		}
	}
}

func TestJobInfoPureRentalKeepsMachineAndCost(t *testing.T) {
	stubEmptyQueueStatus(t)
	database := db.SetupTestDB(t)
	now := time.Now().Unix()
	launchedAt := now - 3600
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusCompleted, Provider: "vastai", ProviderInstanceID: "provider-one",
		MachineID: "32831", ActualSpendCents: 125, LaunchedAt: &launchedAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchActualSpend(database, launchID, 125); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "", "/tmp", "echo hi", "pure rental")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateAttempt(database, jobID, db.LaunchHost(launchID), &launchID, db.StatusCompleted); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = ?, end_time = ? WHERE job_id = ?`, db.StatusCompleted, now-30, now, jobID); err != nil {
		t.Fatal(err)
	}
	view, err := buildJobInfoPresentation(t.Context(), database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil || len(attempts) != 1 {
		t.Fatalf("attempts = %+v, %v", attempts, err)
	}
	if view.Machine == nil || view.Machine.AttemptID != attempts[0].ID || view.Machine.AttemptNumber != 1 || view.Machine.InstanceID != ids.FormatInstanceID(launchID) || view.Machine.MachineID != "32831" || !view.Machine.Recorded {
		t.Fatalf("pure-rental machine = %+v", view.Machine)
	}
	if view.Cost.RentalInstanceCount != 1 || len(view.Cost.Attempts) != 1 || view.Cost.Attempts[0].AttemptID != attempts[0].ID || view.Cost.Latest == nil || view.Cost.Total == nil || view.Cost.Latest.USD != 1.25 || view.Cost.Total.USD != 1.25 {
		t.Fatalf("pure-rental cost = %+v", view.Cost)
	}
}

func TestJobInfoSharedCostUsesHistoricalCoTenantAfterMove(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now().Unix()
	sharedLaunchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	launchedAt := now - 3600
	if _, err := database.Exec(`UPDATE launches SET launched_at = ?, cost_per_hour_cents = 100, actual_spend_cents = 10000 WHERE id = ?`, launchedAt, sharedLaunchID); err != nil {
		t.Fatal(err)
	}
	movedLaunchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	ownerID, err := db.RecordQueued(database, "", "/tmp", "echo owner", "owner")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, ownerID, sharedLaunchID); err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, ownerID); err != nil {
		t.Fatal(err)
	}
	coTenantID, err := db.RecordQueued(database, "", "/tmp", "echo co-tenant", "co-tenant")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, coTenantID, sharedLaunchID); err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, coTenantID); err != nil {
		t.Fatal(err)
	}
	if err := db.TransferJobToLaunch(database, coTenantID, movedLaunchID); err != nil {
		t.Fatal(err)
	}
	currentJobs, err := db.GetLaunchJobs(database, sharedLaunchID)
	if err != nil || len(currentJobs) != 1 || currentJobs[0].ID != ownerID {
		t.Fatalf("current shared-launch jobs = %+v, %v", currentJobs, err)
	}
	historicalJobs, err := db.GetLaunchJobsIncludingAttempts(database, sharedLaunchID)
	if err != nil || len(historicalJobs) != 2 {
		t.Fatalf("historical shared-launch jobs = %+v, %v", historicalJobs, err)
	}
	if err := db.UpsertJobPhaseTimings(database, &db.JobPhaseTimings{
		JobID: ownerID, SetupStart: int64PtrSC(now - 120), SetupEnd: int64PtrSC(now - 60), RunStart: int64PtrSC(now - 60),
	}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, ownerID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID = %+v, %v", job, err)
	}
	cost, err := jobCostForAttempts(database, job, time.Unix(now, 0))
	if err != nil {
		t.Fatal(err)
	}
	if cost.Latest == nil || !cost.Latest.SharedAllocation || cost.Latest.Basis != "shared instance: setup + run" {
		t.Fatalf("selected attempt cost = %+v", cost)
	}
	if cost.Latest.USD <= 0 || cost.Latest.USD >= 0.1 {
		t.Fatalf("shared allocation = $%.4f, want setup+run cost well below the $1 instance total", cost.Latest.USD)
	}
	if cost.Total == nil || cost.Total.Basis != "shared instance: setup + run" {
		t.Fatalf("single shared-attempt total = %+v", cost.Total)
	}
}
