package campaign

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

func TestExcludeReplanOffersPreservesRankOrderAndDropsExcludedKeys(t *testing.T) {
	x := cloud.Offer{Provider: cloud.ProviderRunpod, ProviderID: "X"}
	y := cloud.Offer{Provider: cloud.ProviderRunpod, ProviderID: "Y"}
	ranked := []GroupOffer{{Offer: &x}, {Offer: &y}}
	got := excludeReplanOffers(ranked, map[string]struct{}{x.Key(): {}})
	if len(got) != 1 || got[0].Offer == nil || got[0].Offer.Key() != y.Key() {
		t.Fatalf("filtered ranked offers = %+v, want Y after X is excluded", got)
	}
}

func TestRelaunchOrphanedJobsSkipsUnsatisfiedAfterDependency(t *testing.T) {
	database := db.SetupTestDB(t)
	producerID, err := db.RecordJobStarting(database, "cool30", "/tmp/p", "cmd", "producer")
	if err != nil {
		t.Fatalf("RecordJobStarting producer: %v", err)
	}
	consumerID, err := db.RecordQueuedWithGPU(database, "", "/tmp/c", "cmd", "consumer", "nvidia")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU consumer: %v", err)
	}
	if err := db.SetJobDepSpec(database, consumerID, strconv.FormatInt(producerID, 10)); err != nil {
		t.Fatalf("SetJobDepSpec consumer: %v", err)
	}

	result, err := RelaunchOrphanedJobs(context.Background(), RelaunchConfig{
		Database:             database,
		IncludeFreshUnplaced: true,
	})
	if err != nil {
		t.Fatalf("RelaunchOrphanedJobs: %v", err)
	}
	if len(result.InstanceIDs) != 0 {
		t.Fatalf("InstanceIDs = %v, want none", result.InstanceIDs)
	}
	if result.Skipped != 1 {
		t.Fatalf("Skipped = %d, want 1", result.Skipped)
	}
	reason := result.JobReasons[consumerID]
	if !strings.Contains(reason, "waiting for") || !strings.Contains(reason, "to succeed") {
		t.Fatalf("JobReasons[%d] = %q, want dependency wait", consumerID, reason)
	}
}

func TestRecordNotReplacedReason_DoesNotNestMultipleReasonsPrefix(t *testing.T) {
	result := &RelaunchResult{NotReplacedReasons: map[int64]string{}}
	recordNotReplacedReason(result, 1, "reason A")
	recordNotReplacedReason(result, 1, "reason B")
	recordNotReplacedReason(result, 1, "reason C")

	got := result.NotReplacedReasons[1]
	want := "multiple reasons (reason A; reason B; reason C)"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestRecordNotReplacedReason_DedupesIdenticalReasons(t *testing.T) {
	result := &RelaunchResult{NotReplacedReasons: map[int64]string{}}
	recordNotReplacedReason(result, 1, "reason A")
	recordNotReplacedReason(result, 1, "reason B")
	recordNotReplacedReason(result, 1, "reason A")

	got := result.NotReplacedReasons[1]
	want := "multiple reasons (reason A; reason B)"
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestRecordNotReplacedReason_PreservesParensInReasonText(t *testing.T) {
	// New "waiting for ... (running)" reasons end with ')'. Make sure we
	// don't trim that when the existing entry isn't already wrapped.
	result := &RelaunchResult{NotReplacedReasons: map[int64]string{}}
	recordNotReplacedReason(result, 1, `waiting for "X" from wj1 (running)`)
	recordNotReplacedReason(result, 1, "no offers")

	got := result.NotReplacedReasons[1]
	want := `multiple reasons (waiting for "X" from wj1 (running); no offers)`
	if got != want {
		t.Fatalf("got %q, want %q", got, want)
	}
}

func TestRecordRelaunchAssetStageEvent(t *testing.T) {
	database := db.SetupTestDB(t)
	groups := []InstanceGroup{
		{
			GPUClass: "l4",
			Jobs: []*db.Job{
				{ID: 1, Command: "echo one"},
				{ID: 2, Command: "echo two"},
			},
		},
	}

	recordRelaunchAssetStageEvent(database, groups, AssetStageStatus{
		Key:   "agent",
		Kind:  AssetStageKindAgent,
		Label: "agent",
		Phase: "checking local agent cache",
	})

	events, err := db.ListLifecycleEvents(context.Background(), database, db.LifecycleEventFilter{Kind: db.EventRelaunchAssetStage})
	if err != nil {
		t.Fatalf("ListLifecycleEvents: %v", err)
	}
	if len(events) != 1 {
		t.Fatalf("events len = %d, want 1", len(events))
	}
	if events[0].GPUSpec != "l4" {
		t.Fatalf("GPUSpec = %q, want l4", events[0].GPUSpec)
	}
	if events[0].JobCount != 2 {
		t.Fatalf("JobCount = %d, want 2", events[0].JobCount)
	}
	if events[0].Detail != "agent agent checking local agent cache" {
		t.Fatalf("Detail = %q", events[0].Detail)
	}
}

func TestDriverFailureGPUNameSatisfiesGroup_DoesNotTreatL40AsL4(t *testing.T) {
	group := InstanceGroup{GPUClass: "l4"}

	if !driverFailureGPUNameSatisfiesGroup(group, "NVIDIA L4") {
		t.Fatal("NVIDIA L4 should satisfy l4")
	}
	if driverFailureGPUNameSatisfiesGroup(group, "NVIDIA L40") {
		t.Fatal("NVIDIA L40 should not satisfy l4")
	}
	if driverFailureGPUNameSatisfiesGroup(group, "NVIDIA L40S") {
		t.Fatal("NVIDIA L40S should not satisfy l4")
	}
}

func TestFilterOffersByDriverFailureExclusions(t *testing.T) {
	exclusions := driverFailureExclusions{
		machineKeys: map[string]struct{}{
			db.ProviderMachineKey("runpod", "machine-old-driver"): {},
		},
		gpuDataCenters: map[string]struct{}{
			driverFailureGPUDataCenterKey("runpod", "NVIDIA L4", "EU-RO-1"): {},
		},
		gpuNames: map[string]struct{}{
			driverFailureGPUKey("runpod", "NVIDIA L40"): {},
		},
	}
	offers := []cloud.Offer{
		{Provider: cloud.ProviderRunpod, GPUName: "NVIDIA L4", DataCenter: "EU-RO-2", MachineID: "ok"},
		{Provider: cloud.ProviderRunpod, GPUName: "NVIDIA L4", DataCenter: "EU-RO-2", MachineID: "machine-old-driver"},
		{Provider: cloud.ProviderRunpod, GPUName: "NVIDIA L4", DataCenter: "EU-RO-1", MachineID: "other"},
		{Provider: cloud.ProviderRunpod, GPUName: "NVIDIA L40", DataCenter: "US-KS-2", MachineID: "different"},
		{Provider: cloud.ProviderVastai, GPUName: "NVIDIA L40", DataCenter: "US-KS-2", MachineID: "different"},
	}

	filtered, summary := filterOffersByDriverFailureExclusions(offers, exclusions)

	if summary.Removed != 3 {
		t.Fatalf("Removed = %d, want 3", summary.Removed)
	}
	if len(filtered) != 2 {
		t.Fatalf("filtered len = %d, want 2", len(filtered))
	}
	if filtered[0].Provider != cloud.ProviderRunpod || filtered[0].GPUName != "NVIDIA L4" || filtered[0].DataCenter != "EU-RO-2" {
		t.Fatalf("unexpected first surviving offer: %+v", filtered[0])
	}
	if filtered[1].Provider != cloud.ProviderVastai || filtered[1].GPUName != "NVIDIA L40" {
		t.Fatalf("unexpected second surviving offer: %+v", filtered[1])
	}
	wantReasons := []string{"prior incompatible gpu", "same gpu/datacenter", "same provider machine"}
	if len(summary.Reasons) != len(wantReasons) {
		t.Fatalf("Reasons = %#v, want %#v", summary.Reasons, wantReasons)
	}
	for i, want := range wantReasons {
		if summary.Reasons[i] != want {
			t.Fatalf("Reasons[%d] = %q, want %q", i, summary.Reasons[i], want)
		}
	}
}

func TestExceedsRetryBudget_FirstRetry(t *testing.T) {
	budget := RetryBudget{
		FirstTimeLimit: 45 * time.Minute,
		FirstCostCents: 100,
		NextTimeLimit:  45 * time.Minute,
		NextCostCents:  25,
	}
	if exceeded, _ := exceedsRetryBudget(budget, 1, 10*time.Minute, 50); exceeded {
		t.Fatal("first retry should not exceed budget")
	}
	if exceeded, detail := exceedsRetryBudget(budget, 1, 46*time.Minute, 50); !exceeded {
		t.Fatal("first retry time should exceed budget")
	} else if detail == "" {
		t.Fatal("expected detail for exceeded budget")
	}
	if exceeded, _ := exceedsRetryBudget(budget, 1, 10*time.Minute, 120); !exceeded {
		t.Fatal("first retry spend should exceed budget")
	}
}

func TestExceedsRetryBudget_SubsequentRetry(t *testing.T) {
	budget := RetryBudget{
		FirstTimeLimit: 45 * time.Minute,
		FirstCostCents: 100,
		NextTimeLimit:  30 * time.Minute,
		NextCostCents:  25,
	}
	if exceeded, _ := exceedsRetryBudget(budget, 2, 20*time.Minute, 20); exceeded {
		t.Fatal("subsequent retry should not exceed budget")
	}
	if exceeded, _ := exceedsRetryBudget(budget, 2, 31*time.Minute, 20); !exceeded {
		t.Fatal("subsequent retry time should exceed budget")
	}
	if exceeded, _ := exceedsRetryBudget(budget, 3, 20*time.Minute, 30); !exceeded {
		t.Fatal("subsequent retry spend should exceed budget")
	}
}

func TestLaunchElapsedAndSpendCents(t *testing.T) {
	start := time.Now().Add(-30 * time.Minute).Unix()
	end := time.Now().Add(-5 * time.Minute).Unix()
	ci := &db.Launch{
		LaunchedAt:         &start,
		EndedAt:            &end,
		CostPerHourCents:   120,
		ActualSpendCents:   0,
		ProviderRunningAt:  nil,
		ProviderInstanceID: "x",
	}
	elapsed, cents := launchElapsedAndSpendCents(ci, time.Now())
	if elapsed < 24*time.Minute || elapsed > 26*time.Minute {
		t.Fatalf("elapsed = %v, want about 25m", elapsed)
	}
	if cents < 49 || cents > 51 {
		t.Fatalf("spend cents = %d, want about 50", cents)
	}

	ci.ActualSpendCents = 77
	_, cents = launchElapsedAndSpendCents(ci, time.Now())
	if cents != 77 {
		t.Fatalf("actual spend should win, got %d", cents)
	}
}

func TestApplyRetryBudgetMultiplier_FirstRetry(t *testing.T) {
	budget := RetryBudget{
		FirstTimeLimit: 10 * time.Minute,
		FirstCostCents: 100,
		NextTimeLimit:  20 * time.Minute,
		NextCostCents:  50,
	}
	scaled := applyRetryBudgetMultiplier(budget, 1, 2.0)
	if scaled.FirstTimeLimit != 20*time.Minute {
		t.Fatalf("first time limit = %s, want 20m", scaled.FirstTimeLimit)
	}
	if scaled.FirstCostCents != 200 {
		t.Fatalf("first cost = %d, want 200", scaled.FirstCostCents)
	}
	if scaled.NextTimeLimit != budget.NextTimeLimit || scaled.NextCostCents != budget.NextCostCents {
		t.Fatal("next-tier limits should remain unchanged for first retry scaling")
	}
}

func TestApplyRetryBudgetMultiplier_SubsequentRetry(t *testing.T) {
	budget := RetryBudget{
		FirstTimeLimit: 10 * time.Minute,
		FirstCostCents: 100,
		NextTimeLimit:  15 * time.Minute,
		NextCostCents:  30,
	}
	scaled := applyRetryBudgetMultiplier(budget, 2, 2.0)
	if scaled.NextTimeLimit != 30*time.Minute {
		t.Fatalf("next time limit = %s, want 30m", scaled.NextTimeLimit)
	}
	if scaled.NextCostCents != 60 {
		t.Fatalf("next cost = %d, want 60", scaled.NextCostCents)
	}
	if scaled.FirstTimeLimit != budget.FirstTimeLimit || scaled.FirstCostCents != budget.FirstCostCents {
		t.Fatal("first-tier limits should remain unchanged for subsequent retry scaling")
	}
}

func TestRetryBudgetUsage_NoStartConsumesNoBudget(t *testing.T) {
	now := time.Unix(2_000, 0)
	launchedAt := int64(1_000)
	endedAt := int64(1_900)
	facts := relaunchAttemptFacts{
		LastLaunch: &db.Launch{
			LaunchedAt:       &launchedAt,
			EndedAt:          &endedAt,
			CostPerHourCents: 200,
		},
		LastAttemptStartTime: 0,
		LastAttemptEndTime:   &endedAt,
	}

	elapsed, spend := retryBudgetUsage(facts, now)
	if elapsed != 0 {
		t.Fatalf("elapsed = %v, want 0", elapsed)
	}
	if spend != 0 {
		t.Fatalf("spend = %d, want 0", spend)
	}
}

func TestRetryBudgetUsage_ProratesActualSpendByAttemptElapsed(t *testing.T) {
	now := time.Unix(4_000, 0)
	launchedAt := int64(1_000)
	endedAt := int64(3_000) // 2000s launch elapsed
	attemptStart := int64(2_000)
	attemptEnd := int64(3_000) // 1000s attempt elapsed (50%)
	facts := relaunchAttemptFacts{
		LastLaunch: &db.Launch{
			LaunchedAt:       &launchedAt,
			EndedAt:          &endedAt,
			ActualSpendCents: 300,
		},
		LastAttemptStartTime: attemptStart,
		LastAttemptEndTime:   &attemptEnd,
	}

	elapsed, spend := retryBudgetUsage(facts, now)
	if elapsed != time.Duration(attemptEnd-attemptStart)*time.Second {
		t.Fatalf("elapsed = %v, want %v", elapsed, time.Duration(attemptEnd-attemptStart)*time.Second)
	}
	if spend != 150 {
		t.Fatalf("spend = %d, want 150", spend)
	}
}

func TestAttemptFactsForRelaunch_SkipsCanceledAttemptForTiming(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "GPU training", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	launchA, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch A: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchA); err != nil {
		t.Fatalf("set launch A: %v", err)
	}
	failedStart := time.Now().Add(-2 * time.Hour).Unix()
	failedEnd := failedStart + 40
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = ?, end_time = ?, status = ?, cloud_outcome = ?
		 WHERE job_id = ? AND launch_id = ?`,
		failedStart, failedEnd, db.StatusFailed, db.AttemptOutcomeFailed, jobID, launchA,
	); err != nil {
		t.Fatalf("update attempt A: %v", err)
	}

	launchB, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch B: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatalf("create attempt B: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchB); err != nil {
		t.Fatalf("set launch B: %v", err)
	}
	canceledStart := time.Now().Add(-90 * time.Minute).Unix()
	canceledEnd := canceledStart + int64((12*time.Hour + 38*time.Minute + 35*time.Second).Seconds())
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = ?, end_time = ?, status = ?, cloud_outcome = ?
		 WHERE job_id = ? AND launch_id = ?`,
		canceledStart, canceledEnd, db.StatusCanceled, db.AttemptOutcomeCancelled, jobID, launchB,
	); err != nil {
		t.Fatalf("update attempt B: %v", err)
	}

	facts, err := attemptFactsForRelaunch(database, jobID)
	if err != nil {
		t.Fatalf("attemptFactsForRelaunch: %v", err)
	}
	if facts.LastAttemptStartTime != failedStart {
		t.Fatalf("LastAttemptStartTime = %d, want %d", facts.LastAttemptStartTime, failedStart)
	}
	if facts.LastAttemptEndTime == nil || *facts.LastAttemptEndTime != failedEnd {
		t.Fatalf("LastAttemptEndTime = %v, want %d", facts.LastAttemptEndTime, failedEnd)
	}

	elapsed, _ := retryBudgetUsage(facts, time.Now())
	if elapsed > time.Minute {
		t.Fatalf("elapsed = %v, want ~40s", elapsed)
	}
}

func TestAttemptFactsForRelaunch_AllCanceledYieldsZeroTiming(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "GPU", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	launch, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launch); err != nil {
		t.Fatalf("set launch: %v", err)
	}
	start := time.Now().Add(-time.Hour).Unix()
	end := start + 1800
	if _, err := database.Exec(
		`UPDATE job_attempts SET start_time = ?, end_time = ?, status = ?, cloud_outcome = ?
		 WHERE job_id = ? AND launch_id = ?`,
		start, end, db.StatusCanceled, db.AttemptOutcomeCancelled, jobID, launch,
	); err != nil {
		t.Fatalf("update attempt: %v", err)
	}

	facts, err := attemptFactsForRelaunch(database, jobID)
	if err != nil {
		t.Fatalf("attemptFactsForRelaunch: %v", err)
	}
	if facts.LastAttemptStartTime != 0 {
		t.Fatalf("LastAttemptStartTime = %d, want 0", facts.LastAttemptStartTime)
	}
	elapsed, spend := retryBudgetUsage(facts, time.Now())
	if elapsed != 0 || spend != 0 {
		t.Fatalf("elapsed=%v spend=%d, want zero", elapsed, spend)
	}
}

func TestRetryBudgetUsage_IgnoresCanceledAttemptDuration(t *testing.T) {
	// retryBudgetUsage relies on attemptFactsForRelaunch to filter out
	// canceled attempts before passing facts in; this test locks in the
	// contract at the retryBudgetUsage boundary.
	now := time.Unix(10_000, 0)
	failedStart := int64(9_960)
	failedEnd := int64(10_000)
	facts := relaunchAttemptFacts{
		LastAttemptStartTime: failedStart,
		LastAttemptEndTime:   &failedEnd,
	}
	elapsed, spend := retryBudgetUsage(facts, now)
	if elapsed != 40*time.Second {
		t.Fatalf("elapsed = %v, want 40s", elapsed)
	}
	if spend != 0 {
		t.Fatalf("spend = %d, want 0", spend)
	}
}

func TestRelaunchGroupingJobsTreatsUnplacedPendingPlacementAsQueued(t *testing.T) {
	queued := &db.Job{ID: 1, Status: db.StatusQueued}
	pendingUnplaced := &db.Job{ID: 2, Status: db.StatusPendingPlacement}
	pendingPlaced := &db.Job{ID: 3, Status: db.StatusPendingPlacement, LaunchID: testInt64Ptr(77)}

	grouping := relaunchGroupingJobs([]*db.Job{queued, pendingUnplaced, pendingPlaced})
	if len(grouping) != 3 {
		t.Fatalf("grouping len = %d, want 3", len(grouping))
	}

	if grouping[0] != queued {
		t.Fatal("queued job should be passed through")
	}
	if grouping[1] == pendingUnplaced {
		t.Fatal("pending unplaced job should be copied before normalization")
	}
	if grouping[1].Status != db.StatusQueued {
		t.Fatalf("pending unplaced normalized status = %q, want %q", grouping[1].Status, db.StatusQueued)
	}
	if pendingUnplaced.Status != db.StatusPendingPlacement {
		t.Fatalf("original pending unplaced status mutated to %q", pendingUnplaced.Status)
	}
	if grouping[2] != pendingPlaced {
		t.Fatal("pending placed job should not be rewritten")
	}
}

func testInt64Ptr(v int64) *int64 {
	return &v
}

func TestBackoffRemaining(t *testing.T) {
	now := time.Now()
	tests := []struct {
		name     string
		count    int
		hasEnd   bool
		elapsed  time.Duration
		wantZero bool
		wantMin  time.Duration
		wantMax  time.Duration
	}{
		{name: "no failures", count: 0, wantZero: true},
		{name: "missing end time falls open", count: 3, wantZero: true},
		{name: "within first window", count: 1, hasEnd: true, elapsed: 5 * time.Second, wantMin: 1, wantMax: 15 * time.Second},
		{name: "past first window", count: 1, hasEnd: true, elapsed: 30 * time.Second, wantZero: true},
		{name: "second window still pending", count: 2, hasEnd: true, elapsed: 20 * time.Second, wantMin: 1, wantMax: 30 * time.Second},
		{name: "high count clamps to 2m schedule", count: 10, hasEnd: true, elapsed: 30 * time.Second, wantMin: 60 * time.Second, wantMax: 2 * time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			facts := relaunchAttemptFacts{Count: tt.count}
			if tt.hasEnd {
				end := now.Add(-tt.elapsed).Unix()
				facts.LastAttemptEndTime = &end
			}
			got := backoffRemaining(facts, now)
			if tt.wantZero {
				if got != 0 {
					t.Fatalf("want 0, got %v", got)
				}
				return
			}
			if got < tt.wantMin || got > tt.wantMax {
				t.Fatalf("want %v..%v, got %v", tt.wantMin, tt.wantMax, got)
			}
		})
	}
}

func countLifecycleEvents(t *testing.T, database *sql.DB, kind string) int {
	t.Helper()
	counts, err := db.CountLifecycleEventsByKind(database, db.LifecycleEventFilter{Kind: kind})
	if err != nil {
		t.Fatalf("count %s events: %v", kind, err)
	}
	total := 0
	for _, c := range counts {
		total += c.Count
	}
	return total
}

// Regression: a tripped breaker blocks every relaunch pass, but only the
// first blocked pass per trip records a runaway_blocked event.
func TestEvaluateRunawayBreaker_BlockedEventOncePerTrip(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	// Distinct project label keeps this test's dedup key unique despite the
	// process-global emitted map.
	project := fmt.Sprintf("runaway-dedup-%d", time.Now().UnixNano())
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind: db.EventRelaunchRunawayTripped,
		Detail:    runawayScopeDetail(project, "test trip"),
	}); err != nil {
		t.Fatalf("insert tripped event: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "python train.py", "test", "")
	if err != nil {
		t.Fatalf("queue job: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	cfg := RelaunchConfig{
		Database:      database,
		ScopeProject:  project,
		RunawayPolicy: &RunawayPolicy{Enabled: true, Window: time.Hour, ChainNoProgressLimit: 3},
	}
	for pass := 1; pass <= 3; pass++ {
		blocked, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
		if err != nil {
			t.Fatalf("pass %d: %v", pass, err)
		}
		if !blocked {
			t.Fatalf("pass %d: blocked = false, want true while tripped", pass)
		}
	}
	if got := countLifecycleEvents(t, database, db.EventRelaunchRunawayBlocked); got != 1 {
		t.Fatalf("runaway_blocked events = %d, want 1 across 3 blocked passes", got)
	}
}

// A pass that finds nothing eligible, launches nothing, skips nothing, and
// errors nowhere writes no pass-summary event — per-pass no-op rows are
// unbounded lifecycle_events growth at autopilot cadence.
func TestRelaunchOrphanedJobs_NoopPassWritesNoSummary(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	if _, err := RelaunchOrphanedJobs(context.Background(), RelaunchConfig{Database: database}); err != nil {
		t.Fatalf("relaunch: %v", err)
	}
	if got := countLifecycleEvents(t, database, db.EventRelaunchPassSummary); got != 0 {
		t.Fatalf("pass-summary events = %d, want 0 for a no-op pass", got)
	}
}

// A pass with activity (here: a max-attempts skip) still writes the
// summary, so "was anything attempted?" stays answerable from the DB.
func TestRelaunchOrphanedJobs_ActivePassWritesSummary(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	failedID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create failed launch: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "python train.py", "test", "")
	if err != nil {
		t.Fatalf("queue job: %v", err)
	}
	if err := db.AddJobTag(database, jobID, db.TagRental); err != nil {
		t.Fatalf("tag job: %v", err)
	}
	for i := 0; i < DefaultMaxCloudAttempts; i++ {
		if _, err := db.CreateAttempt(database, jobID, "", &failedID, db.StatusFailed); err != nil {
			t.Fatalf("create attempt %d: %v", i+1, err)
		}
	}
	end := time.Now().Add(-10 * time.Minute).Unix()
	if _, err := database.Exec(
		`UPDATE job_attempts SET cloud_outcome = ?, start_time = ?, end_time = ? WHERE job_id = ? AND launch_id = ?`,
		db.AttemptOutcomeOrphaned, end-60, end, jobID, failedID,
	); err != nil {
		t.Fatalf("update attempts: %v", err)
	}

	result, err := RelaunchOrphanedJobs(context.Background(), RelaunchConfig{Database: database})
	if err != nil {
		t.Fatalf("relaunch: %v", err)
	}
	if result.Skipped != 1 {
		t.Fatalf("skipped = %d, want 1 (max attempts)", result.Skipped)
	}
	if got := countLifecycleEvents(t, database, db.EventRelaunchPassSummary); got != 1 {
		t.Fatalf("pass-summary events = %d, want 1 for an active pass", got)
	}
}

func TestRelaunchEligibleEventsIdentifyEachJob(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	want := map[int64]bool{}
	for _, description := range []string{"first", "second"} {
		jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "python train.py", description, "nvidia")
		if err != nil {
			t.Fatalf("queue %s job: %v", description, err)
		}
		if err := db.AddJobTag(database, jobID, db.TagRental); err != nil {
			t.Fatalf("tag %s job: %v", description, err)
		}
		want[jobID] = true
	}

	if _, err := RelaunchOrphanedJobs(context.Background(), RelaunchConfig{Database: database, IncludeFreshUnplaced: true}); err != nil {
		t.Fatalf("relaunch: %v", err)
	}
	events, err := db.ListLifecycleEvents(context.Background(), database, db.LifecycleEventFilter{Kind: db.EventRelaunchEligible})
	if err != nil {
		t.Fatalf("list eligible events: %v", err)
	}
	if len(events) != len(want) {
		t.Fatalf("eligible event count = %d, want %d: %+v", len(events), len(want), events)
	}
	for _, event := range events {
		if !want[event.JobID] {
			t.Fatalf("eligible event has job_id %d, want one of %v", event.JobID, want)
		}
		if event.JobCount != 1 {
			t.Fatalf("eligible event for job %d has job_count %d, want 1", event.JobID, event.JobCount)
		}
		delete(want, event.JobID)
	}
	if len(want) != 0 {
		t.Fatalf("missing eligible events for jobs %v", want)
	}
}

func TestHedgeSpeculativeOrderRotatesEqualPriorityJobs(t *testing.T) {
	jobs := []*db.Job{
		{ID: 30, Priority: 2},
		{ID: 10, Priority: 2},
		{ID: 20, Priority: 2},
		{ID: 40, Priority: 1},
	}
	firstBySlot := make(map[int64]int)
	for slot := range 3 {
		var first int64
		for _, job := range jobs {
			if job.Priority == 2 && hedgeSpeculativeOrder(job.ID, jobs, slot) == 0 {
				first = job.ID
				break
			}
		}
		if first == 0 {
			t.Fatalf("slot %d has no first equal-priority job", slot)
		}
		if previous, ok := firstBySlot[first]; ok {
			t.Fatalf("slots %d and %d both start job %d", previous, slot, first)
		}
		firstBySlot[first] = slot
		if got := hedgeSpeculativeOrder(40, jobs, slot); got != 0 {
			t.Fatalf("lower-priority job order = %d, want 0", got)
		}
	}
	if len(firstBySlot) != 3 {
		t.Fatalf("distinct first jobs = %d, want 3", len(firstBySlot))
	}
}

func TestHedgedJobDoesNotSpendFreshHedgeReservationOnAutomaticRetry(t *testing.T) {
	database := db.SetupTestDB(t)
	defer database.Close()
	launchIDs := make([]int64, 2)
	for i := range launchIDs {
		launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai"})
		if err != nil {
			t.Fatalf("create launch %d: %v", i, err)
		}
		launchIDs[i] = launchID
	}
	cohortID := launchIDs[0]
	if err := db.RegisterHedgeCohort(database, cohortID, launchIDs, 2, time.Now().Add(time.Minute)); err != nil {
		t.Fatalf("register cohort: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo retry", "retry", "nvidia")
	if err != nil {
		t.Fatalf("queue job: %v", err)
	}
	if _, err := db.CreateHedgeAttempt(database, jobID, launchIDs[0], cohortID); err != nil {
		t.Fatalf("create historical hedge attempt: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("load job: %v", err)
	}
	if _, err := database.Exec(`UPDATE launches SET status = ?, termination_reason = ? WHERE id IN (?, ?)`,
		db.LaunchStatusFailed, "infra_failure", launchIDs[0], launchIDs[1]); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ResetJobsOnTerminalLaunches(database); err != nil {
		t.Fatal(err)
	}
	result, err := RelaunchOrphanedJobs(context.Background(), RelaunchConfig{Database: database, IncludeFreshUnplaced: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.InstanceIDs) != 0 || result.JobReasons[jobID] == "" {
		t.Fatalf("exhausted hedge cohort reached ordinary replacement admission: %+v", result)
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM hedge_attempts WHERE cohort_id = ?`, cohortID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("automatic retry refilled the reserved cohort: %d attempts", attempts)
	}
}

func TestHedgeOffersDoNotAssignIntraGroupStrictDescendants(t *testing.T) {
	database := db.SetupTestDB(t)
	defer database.Close()
	producer := &db.Job{ID: 10, Tags: []string{"hedge-safe"}}
	consumer := &db.Job{ID: 20, DepSpec: "10", Tags: []string{"hedge-safe"}}
	group := InstanceGroup{Jobs: []*db.Job{producer, consumer}}
	if hedgeGroupCanBeHedged(database, group) {
		t.Fatal("group with an intra-group strict dependency remained eligible for speculative attempts")
	}
	offers, deadline := hedgeOffersForGroup(context.Background(), database, &config.Config{}, group, cloud.Offer{}, nil, nil, "", 0, nil, nil)
	if len(offers) != 0 || !deadline.IsZero() {
		t.Fatalf("intra-group strict dependency received hedge attempts: offers=%v deadline=%v", offers, deadline)
	}
}

func TestRetryTimeAuthorizationPreservesSpendAndExpiresOnSuccessor(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "echo original", "retry", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("queued attempt: %v", err)
	}
	budget := RetryBudget{FirstTimeLimit: 45 * time.Minute, FirstCostCents: 100, NextTimeLimit: 30 * time.Minute, NextCostCents: 25}
	if err := db.AuthorizeRetryTime(database, jobID, *job.LatestRunID, "operator decision"); err != nil {
		t.Fatal(err)
	}
	for _, count := range []int{1, 2} {
		effective, err := retryBudgetForQueuedAttempt(database, job, budget, count)
		if err != nil {
			t.Fatal(err)
		}
		if exceeded, reason := exceedsRetryBudget(effective, count, time.Hour, 0); exceeded {
			t.Fatalf("authorized time still blocked: %s", reason)
		}
		spend := budget.FirstCostCents
		if count > 1 {
			spend = budget.NextCostCents
		}
		if exceeded, _ := exceedsRetryBudget(effective, count, time.Hour, spend); !exceeded {
			t.Fatal("time authorization waived the spend gate")
		}
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatal(err)
	}
	effective, err := retryBudgetForQueuedAttempt(database, job, budget, 1)
	if err != nil {
		t.Fatal(err)
	}
	if exceeded, _ := exceedsRetryBudget(effective, 1, time.Hour, 0); !exceeded {
		t.Fatal("stale queued snapshot retained retry-time authorization after successor")
	}
}

func TestRelaunchRetryTimeAuthorizationStillWaitsForStrictProducer(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	producerID, err := db.RecordJobStarting(database, "host-alpha", "/tmp/producer", "echo producer", "producer")
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/consumer", "echo consumer", "consumer", "nvidia")
	if err != nil {
		t.Fatal(err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	start := time.Now().Add(-3 * time.Hour).Unix()
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ?, end_time = ?, status = 'failed', cloud_outcome = 'failed' WHERE job_id = ? AND launch_id = ?`, start, start+3600, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed); err != nil {
		t.Fatal(err)
	}
	attemptID, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobDepSpec(database, jobID, strconv.FormatInt(producerID, 10)); err != nil {
		t.Fatal(err)
	}
	cfg := RelaunchConfig{
		Database: database, ScopeJobIDs: []int64{jobID}, IncludeFreshUnplaced: true,
		RetryBudget: &RetryBudget{FirstTimeLimit: 45 * time.Minute, FirstCostCents: 10000},
	}
	before, err := RelaunchOrphanedJobs(context.Background(), cfg)
	if err != nil || before.BudgetSkip != 1 {
		t.Fatalf("historical time gate: result=%+v err=%v", before, err)
	}
	if err := db.AuthorizeRetryTime(database, jobID, attemptID, "operator decision"); err != nil {
		t.Fatal(err)
	}
	after, err := RelaunchOrphanedJobs(context.Background(), cfg)
	if err != nil || after.BudgetSkip != 0 || len(after.InstanceIDs) != 0 {
		t.Fatalf("authorized time gate: result=%+v err=%v", after, err)
	}
	if reason := after.JobReasons[jobID]; !strings.Contains(reason, "waiting for") || !strings.Contains(reason, "to succeed") {
		t.Fatalf("authorization bypassed strict producer dependency: %q", reason)
	}
}

func TestRetryTimeAdmissionCannotHedgeOrClaimAfterQueuedAttemptChanges(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "echo scientific-command", "retry", "rtx3090")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatal(err)
	}
	if err := db.AddJobTag(database, jobID, "hedge-safe"); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("queued attempt: job=%v err=%v", job, err)
	}
	attemptID := *job.LatestRunID
	group := InstanceGroup{GPUClass: "rtx3090", Jobs: []*db.Job{job}}
	primary := cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "primary", MachineID: "machine-a", GPUName: "RTX_3090", NumGPUs: 1, GPUMemGB: 24, CostPerHour: .01, Reliability: .99, DLPerf: 100}
	secondary := primary
	secondary.ProviderID, secondary.MachineID = "secondary", "machine-b"
	client := hedgeOfferSearchFixture{offers: []cloud.Offer{secondary}}
	cfg := &config.Config{}
	cfg.Campaign.Hedge.Enabled = true
	cfg.Campaign.Hedge.Count = 2
	offers, deadline := hedgeOffersForGroup(context.Background(), database, cfg, group, primary, []cloud.Client{client}, nil, "cheap", 0, nil, nil)
	if len(offers) != 2 || !deadline.After(time.Now()) {
		t.Fatalf("ordinary eligible group cannot hedge: offers=%v deadline=%v", offers, deadline)
	}
	if err := db.AuthorizeRetryTime(database, jobID, attemptID, "operator decision"); err != nil {
		t.Fatal(err)
	}
	budget, err := retryBudgetForQueuedAttempt(database, job, RetryBudget{FirstTimeLimit: 45 * time.Minute}, 1)
	if err != nil {
		t.Fatal(err)
	}
	if exceeded, reason := exceedsRetryBudget(budget, 1, time.Hour, 0); exceeded {
		t.Fatalf("authorization did not admit the original queued attempt: %s", reason)
	}
	expectedAttempts := map[int64]int64{jobID: attemptID}
	successorID, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	offers, deadline = hedgeOffersForGroup(context.Background(), database, cfg, group, primary, []cloud.Client{client}, nil, "cheap", 0, nil, expectedAttempts)
	if len(offers) != 0 || !deadline.IsZero() {
		t.Fatalf("single-attempt admission escaped into hedge reservations after successor: offers=%v deadline=%v", offers, deadline)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusPlanned, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := claimJobForLaunchWithOpts(database, jobID, launchID, false, expectedAttempts[jobID]); err == nil {
		t.Fatal("ordinary launch claimed a successor using stale retry-time admission")
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	current, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if attempts != 2 || current.LatestRunID == nil || *current.LatestRunID != successorID || current.LaunchID != nil {
		t.Fatalf("stale admission changed placement or attempts: count=%d latest=%v launch=%v", attempts, current.LatestRunID, current.LaunchID)
	}
}
