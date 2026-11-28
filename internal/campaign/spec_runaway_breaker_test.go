// Tests derived from specs/campaign-lifecycle.allium — RunawayBreakerTrips and
// RunawayBreakerClears rules. Verifies the breaker trips when repeated failures
// occur without progress, blocks subsequent relaunches, and auto-clears on retry.
package campaign

import (
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func seedOrphanedLaunches(t *testing.T, database *sql.DB, jobID int64, count int, campaignID *int64) {
	t.Helper()
	// Job-failure (non-infra) so the breaker counts these orphans. Use
	// seedOrphanedLaunchesWithReason for tests that care which reason.
	seedOrphanedLaunchesWithReason(t, database, jobID, count, campaignID, db.TerminationReasonJobFailure)
}

func seedOrphanedLaunchesWithReason(t *testing.T, database *sql.DB, jobID int64, count int, campaignID *int64, reason string) {
	t.Helper()
	for i := 0; i < count; i++ {
		launchID, err := db.CreateLaunch(database, &db.Launch{
			CampaignID: campaignID,
			Status:     db.LaunchStatusPlanned,
			Provider:   "vastai",
			GPUSpec:    "RTX_4090",
		})
		if err != nil {
			t.Fatalf("CreateLaunch[%d]: %v", i, err)
		}
		if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusLaunching); err != nil {
			t.Fatalf("launch[%d] to launching: %v", i, err)
		}
		if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusRunning); err != nil {
			t.Fatalf("launch[%d] to running: %v", i, err)
		}
		if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatalf("SetJobLaunchID[%d]: %v", i, err)
		}
		if _, err := database.Exec(
			`UPDATE job_attempts SET cloud_outcome = ?, end_time = ?
			 WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
			db.AttemptOutcomeOrphaned, time.Now().Unix(), jobID, launchID,
		); err != nil {
			t.Fatalf("mark orphaned[%d]: %v", i, err)
		}
		if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed, reason); err != nil {
			t.Fatalf("fail launch[%d]: %v", i, err)
		}
	}
}

func seedInfraFailedLaunchWithJobs(t *testing.T, database *sql.DB, jobIDs []int64, campaignID *int64, reason string) int64 {
	t.Helper()
	launchID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: campaignID,
		Status:     db.LaunchStatusPlanned,
		Provider:   "vastai",
		GPUSpec:    "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusLaunching); err != nil {
		t.Fatalf("launch to launching: %v", err)
	}
	if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusRunning); err != nil {
		t.Fatalf("launch to running: %v", err)
	}
	for _, jobID := range jobIDs {
		if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatalf("SetJobLaunchID(%d): %v", jobID, err)
		}
		if _, err := database.Exec(
			`UPDATE job_attempts SET cloud_outcome = ?, end_time = ?
			 WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
			db.AttemptOutcomeOrphaned, time.Now().Unix(), jobID, launchID,
		); err != nil {
			t.Fatalf("mark orphaned(%d): %v", jobID, err)
		}
	}
	if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed, reason); err != nil {
		t.Fatalf("fail launch: %v", err)
	}
	return launchID
}

func TestSpec_RunawayBreakerTrips_OnOrphanChurnWithNoProgress(t *testing.T) {
	// Spec: breaker trips when zero completions AND orphan count >= limit.
	database := db.SetupTestDB(t)

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("CreateCampaign: %v", err)
	}

	// Create a job in the campaign scope.
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	seedOrphanedLaunches(t, database, jobID, 10, &campaignID)

	job, _ := db.GetJobByID(database, jobID)

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			SpendNoProgressLimitCent: 500,
		},
	}

	tripped, reason, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if !tripped {
		t.Fatal("expected breaker to trip: 10 orphaned attempts with zero completions")
	}
	if reason == "" {
		t.Error("expected non-empty reason")
	}
}

func TestSpec_RunawayBreakerDoesNotTrip_WithCompletions(t *testing.T) {
	// Spec: breaker requires zero completions. If any job completed, no trip.
	database := db.SetupTestDB(t)

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("CreateCampaign: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	// Create a mix of orphaned and completed attempts.
	for i := 0; i < 10; i++ {
		launchID, err := db.CreateLaunch(database, &db.Launch{
			CampaignID: &campaignID,
			Status:     db.LaunchStatusPlanned,
			Provider:   "vastai",
			GPUSpec:    "RTX_4090",
		})
		if err != nil {
			t.Fatalf("CreateLaunch[%d]: %v", i, err)
		}
		if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusLaunching); err != nil {
			t.Fatalf("launch[%d] to launching: %v", i, err)
		}
		if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusRunning); err != nil {
			t.Fatalf("launch[%d] to running: %v", i, err)
		}
		if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatalf("SetJobLaunchID[%d]: %v", i, err)
		}

		outcome := db.AttemptOutcomeOrphaned
		if i == 5 {
			outcome = db.AttemptOutcomeCompleted // one completion breaks the breaker
		}
		if _, err := database.Exec(
			`UPDATE job_attempts SET cloud_outcome = ?, end_time = ?
			 WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
			outcome, time.Now().Unix(), jobID, launchID,
		); err != nil {
			t.Fatalf("mark outcome[%d]: %v", i, err)
		}
		if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed, db.TerminationReasonInfraFailure); err != nil {
			t.Fatalf("fail launch[%d]: %v", i, err)
		}
	}

	job, _ := db.GetJobByID(database, jobID)

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			SpendNoProgressLimitCent: 500,
		},
	}

	tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if tripped {
		t.Fatal("breaker should NOT trip when there are completions")
	}
}

func TestSpec_RunawayBreakerBlocks_WhenAlreadyTripped(t *testing.T) {
	// Spec: once tripped, subsequent evaluations return blocked without re-evaluating metrics.
	database := db.SetupTestDB(t)

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("CreateCampaign: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	// Create a launch so the job can infer the campaign ID.
	launchID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: &campaignID,
		Status:     db.LaunchStatusFailed,
		Provider:   "vastai",
		GPUSpec:    "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	// Insert a tripped event matching the empty-project scope (project=<all>).
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayTripped,
		CampaignID: campaignID,
		Detail:     "project=<all>; test trip",
	}); err != nil {
		t.Fatalf("InsertLifecycleEvent: %v", err)
	}

	job, _ := db.GetJobByID(database, jobID)

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			SpendNoProgressLimitCent: 500,
		},
	}

	tripped, reason, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if !tripped {
		t.Fatal("expected breaker to be tripped (event exists)")
	}
	if reason == "" {
		t.Error("expected non-empty reason for tripped breaker")
	}
}

func TestSpec_RunawayBreakerClears_OnResume(t *testing.T) {
	// Spec: RunawayBreakerClears — resume event after trip clears the block.
	database := db.SetupTestDB(t)

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("CreateCampaign: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	// Trip then resume.
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayTripped,
		CampaignID: campaignID,
		Detail:     "project=<all>; test trip",
	}); err != nil {
		t.Fatalf("insert tripped: %v", err)
	}
	// Small delay to ensure resume timestamp > trip timestamp.
	time.Sleep(10 * time.Millisecond)
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayResumed,
		CampaignID: campaignID,
		Detail:     "project=<all>; auto-resumed via retry",
	}); err != nil {
		t.Fatalf("insert resumed: %v", err)
	}

	launchID, err := db.CreateLaunch(database, &db.Launch{
		CampaignID: &campaignID,
		Status:     db.LaunchStatusFailed,
		Provider:   "vastai",
		GPUSpec:    "RTX_4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	job, _ := db.GetJobByID(database, jobID)

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			SpendNoProgressLimitCent: 500,
		},
	}

	tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if tripped {
		t.Fatal("breaker should NOT be tripped after resume event")
	}
}

func TestSpec_RunawayBreakerGracePeriod_SkipsCheckAfterResume(t *testing.T) {
	// After a resume, the breaker should not re-trip during the grace period,
	// even if metrics would otherwise trigger it. This prevents false positives
	// when new instances haven't completed any jobs yet.
	database := db.SetupTestDB(t)

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("CreateCampaign: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	// Trip the breaker
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayTripped,
		CampaignID: campaignID,
		Detail:     "project=<all>; test trip",
	}); err != nil {
		t.Fatalf("insert tripped: %v", err)
	}
	time.Sleep(10 * time.Millisecond)

	// Resume it
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayResumed,
		CampaignID: campaignID,
		Detail:     "project=<all>; auto-resumed via retry",
	}); err != nil {
		t.Fatalf("insert resumed: %v", err)
	}

	// Create orphaned instances that would normally re-trip the breaker
	for i := 0; i < 5; i++ {
		launchID, err := db.CreateLaunch(database, &db.Launch{
			CampaignID: &campaignID,
			Status:     db.LaunchStatusFailed,
			Provider:   "vastai",
			GPUSpec:    "RTX_4090",
		})
		if err != nil {
			t.Fatalf("CreateLaunch: %v", err)
		}
		if i == 0 {
			if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
				t.Fatalf("SetJobLaunchID: %v", err)
			}
		}
	}

	job, _ := db.GetJobByID(database, jobID)

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         3, // low threshold — would trip without grace
			SpendNoProgressLimitCent: 500,
			ResumeGracePeriod:        15 * time.Minute,
		},
	}

	// Evaluate immediately after resume — should NOT trip due to grace period
	tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if tripped {
		t.Fatal("breaker should NOT re-trip during grace period after resume")
	}
}

func TestSpec_RunawayBreakerIgnoresGracePeriodFailuresAfterResume(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, _ := db.GetJobByID(database, jobID)

	resumedAt := time.Now().Unix()
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayResumed,
		OccurredAt: resumedAt,
		Detail:     "project=<all>; manual reset via test",
	}); err != nil {
		t.Fatalf("insert resumed: %v", err)
	}

	graceAttemptAt := resumedAt + int64((5 * time.Minute).Seconds())
	for i := 0; i < 5; i++ {
		launchID, err := db.CreateLaunch(database, &db.Launch{
			Status:   db.LaunchStatusFailed,
			Provider: "vastai",
			GPUSpec:  "RTX_4090",
		})
		if err != nil {
			t.Fatalf("CreateLaunch[%d]: %v", i, err)
		}
		if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatalf("SetJobLaunchID[%d]: %v", i, err)
		}
		if _, err := database.Exec(
			`UPDATE job_attempts SET queued_at = ?, cloud_outcome = ?, end_time = ?
			 WHERE job_id = ? AND launch_id = ? AND end_time IS NULL`,
			graceAttemptAt, db.AttemptOutcomeOrphaned, graceAttemptAt, jobID, launchID,
		); err != nil {
			t.Fatalf("mark orphaned[%d]: %v", i, err)
		}
	}

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         3,
			SpendNoProgressLimitCent: 500,
			ResumeGracePeriod:        15 * time.Minute,
		},
	}

	tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Unix(resumedAt, 0).Add(16*time.Minute))
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if tripped {
		t.Fatal("breaker should ignore orphaned attempts that happened during reset grace")
	}
}

func TestSpec_RunawayBreakerDisabled(t *testing.T) {
	// Spec: RunawayBreakerTrips requires config.runaway_enabled.
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, _ := db.GetJobByID(database, jobID)

	// Disabled policy — should never trip.
	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled: false,
		},
	}

	tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if tripped {
		t.Fatal("breaker should not trip when disabled")
	}

	// Nil policy — should never trip.
	cfg.RunawayPolicy = nil
	tripped, _, err = evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker (nil policy): %v", err)
	}
	if tripped {
		t.Fatal("breaker should not trip with nil policy")
	}
}

func TestSpec_RunawayBreakerTrips_WithoutCampaignID(t *testing.T) {
	// Breaker must trip even when launches have NULL campaign_id.
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}

	seedOrphanedLaunches(t, database, jobID, 10, nil)

	job, _ := db.GetJobByID(database, jobID)

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			SpendNoProgressLimitCent: 500,
		},
	}

	tripped, reason, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if !tripped {
		t.Fatal("expected breaker to trip on 10 orphaned attempts even with NULL campaign_id")
	}
	if reason == "" {
		t.Error("expected non-empty reason")
	}
}

func TestResetGlobalRunawayBreaker_ClearsTrippedBreaker(t *testing.T) {
	// ResetGlobalRunawayBreaker should write a resume event with the
	// project=<all> scope, clearing a previously tripped global breaker.
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, _ := db.GetJobByID(database, jobID)

	// Trip the breaker without a campaign linkage (the case the new helper targets).
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind: db.EventRelaunchRunawayTripped,
		Detail:    "project=<all>; test trip",
	}); err != nil {
		t.Fatalf("InsertLifecycleEvent (trip): %v", err)
	}

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			SpendNoProgressLimitCent: 500,
			ResumeGracePeriod:        time.Nanosecond, // skip the post-resume grace window
		},
	}

	now := time.Now()
	tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, now)
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker (before reset): %v", err)
	}
	if !tripped {
		t.Fatal("expected breaker tripped before reset")
	}

	if err := ResetGlobalRunawayBreaker(database, "test"); err != nil {
		t.Fatalf("ResetGlobalRunawayBreaker: %v", err)
	}

	// Advance time past the grace window so the breaker is fully clear.
	tripped, _, err = evaluateRunawayBreaker(database, cfg, []*db.Job{job}, now.Add(time.Second))
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker (after reset): %v", err)
	}
	if tripped {
		t.Fatal("expected breaker cleared after ResetGlobalRunawayBreaker")
	}
}

func TestResetGlobalRunawayBreaker_ClearsCampaignScopedTrip(t *testing.T) {
	// A global resume must clear a trip that was originally recorded with
	// a specific campaign_id. The runaway-breaker check infers the
	// campaign from the unplaced jobs' launches, so a global reset that
	// only writes a campaign_id=NULL resume previously failed to match,
	// leaving the campaign-scoped trip in effect.
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, _ := db.GetJobByID(database, jobID)

	const campaignID int64 = 42
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayTripped,
		CampaignID: campaignID,
		Detail:     "project=<all>; test trip",
	}); err != nil {
		t.Fatalf("InsertLifecycleEvent (trip): %v", err)
	}

	now := time.Now()
	resumedAt := latestRunawayEventAt(database, db.EventRelaunchRunawayResumed, campaignID, "")
	trippedAt := latestRunawayEventAt(database, db.EventRelaunchRunawayTripped, campaignID, "")
	if !(trippedAt > resumedAt) {
		t.Fatalf("expected trip > resume before reset, got tripped=%d resumed=%d", trippedAt, resumedAt)
	}

	if err := ResetGlobalRunawayBreaker(database, "test"); err != nil {
		t.Fatalf("ResetGlobalRunawayBreaker: %v", err)
	}

	resumedAt = latestRunawayEventAt(database, db.EventRelaunchRunawayResumed, campaignID, "")
	trippedAt = latestRunawayEventAt(database, db.EventRelaunchRunawayTripped, campaignID, "")
	if resumedAt < trippedAt {
		t.Fatalf("expected global resume to override campaign-scoped trip, got tripped=%d resumed=%d", trippedAt, resumedAt)
	}

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			SpendNoProgressLimitCent: 500,
			ResumeGracePeriod:        time.Nanosecond,
		},
	}
	tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, now.Add(time.Second))
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker (after reset): %v", err)
	}
	if tripped {
		t.Fatal("expected breaker cleared by global reset even though trip was campaign-scoped")
	}
}

func TestSpec_RunawayBreakerDoesNotTrip_OnInfraOnlyOrphans(t *testing.T) {
	// Spec: orphan attempts whose launch terminated for an infrastructure
	// reason (provider_failure, infra_failure, bootstrap_timeout,
	// phase_stall, preempted) are excluded from the orphan-churn and
	// trailing-chain tallies. Vast.ai flakiness alone must not trip.
	database := db.SetupTestDB(t)

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("CreateCampaign: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	// 12 infra-side orphans — would have tripped the orphan-churn limit
	// (8) under the old behavior.
	seedOrphanedLaunchesWithReason(t, database, jobID, 12, &campaignID, db.TerminationReasonProviderFailure)
	job, _ := db.GetJobByID(database, jobID)

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			SpendNoProgressLimitCent: 1_000_000, // out of reach so spend can't trip
		},
	}
	tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if tripped {
		t.Fatal("expected breaker NOT to trip when all orphans are infra-side")
	}
}

func TestSpec_RunawayBreakerTrips_OnInfraFailureChurn(t *testing.T) {
	// Spec: infra-side failures remain excluded from the job-failure orphan
	// count, but repeated infra failures with no completions trip a separate
	// guard so autopilot cannot retry provider/bootstrap failures indefinitely.
	database := db.SetupTestDB(t)

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("CreateCampaign: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	seedOrphanedLaunchesWithReason(t, database, jobID, 6, &campaignID, db.TerminationReasonBootstrapTimeout)
	job, _ := db.GetJobByID(database, jobID)

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			InfraFailureLimit:        5,
			SpendNoProgressLimitCent: 1_000_000,
		},
	}
	tripped, reason, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if !tripped {
		t.Fatal("expected infra failure guard to trip")
	}
	if reason != "paused: repeated infrastructure failures without progress" {
		t.Fatalf("reason = %q", reason)
	}
}

func TestSpec_RunawayBreakerCountsInfraFailurePerLaunch(t *testing.T) {
	// A single failed rental can carry many queued jobs. The infrastructure
	// weather guard counts failed launches, not affected job attempts, so one
	// bootstrap failure for nine jobs must not look like nine independent
	// provider failures.
	database := db.SetupTestDB(t)

	campaignID, err := db.CreateCampaign(database, &db.Campaign{Status: db.CampaignStatusRunning})
	if err != nil {
		t.Fatalf("CreateCampaign: %v", err)
	}
	var jobIDs []int64
	var jobs []*db.Job
	for i := 0; i < 9; i++ {
		jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
		if err != nil {
			t.Fatalf("RecordQueuedWithGPU[%d]: %v", i, err)
		}
		jobIDs = append(jobIDs, jobID)
	}
	seedInfraFailedLaunchWithJobs(t, database, jobIDs, &campaignID, db.TerminationReasonBootstrapTimeout)
	for _, jobID := range jobIDs {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			t.Fatalf("GetJobByID(%d): %v", jobID, err)
		}
		jobs = append(jobs, job)
	}

	since := time.Now().Add(-time.Hour).Unix()
	metrics, err := queryRunawayMetrics(database, campaignID, jobIDs, since, time.Now().Unix())
	if err != nil {
		t.Fatalf("queryRunawayMetrics: %v", err)
	}
	if metrics.InfraFailureCount != 1 {
		t.Fatalf("InfraFailureCount = %d, want 1", metrics.InfraFailureCount)
	}
	providers, err := failingProvidersInWindow(database, jobIDs, since)
	if err != nil {
		t.Fatalf("failingProvidersInWindow: %v", err)
	}
	if providers["vastai"] != 1 {
		t.Fatalf("providers[vastai] = %d, want 1", providers["vastai"])
	}

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     100,
			OrphanChurnLimit:         100,
			InfraFailureLimit:        5,
			SpendNoProgressLimitCent: 1_000_000,
		},
	}
	tripped, reason, err := evaluateRunawayBreaker(database, cfg, jobs, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if tripped {
		t.Fatalf("breaker should not trip on one failed launch; reason=%q", reason)
	}
}

func TestSpec_RunawayBreakerTrips_OnUnknownTerminationReason(t *testing.T) {
	// Spec: empty / unknown termination_reason is NOT treated as infra —
	// otherwise the breaker has a hole for unattributed failures.
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	seedOrphanedLaunchesWithReason(t, database, jobID, 10, nil, db.TerminationReasonUnknown)
	job, _ := db.GetJobByID(database, jobID)

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			SpendNoProgressLimitCent: 1_000_000,
		},
	}
	tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if !tripped {
		t.Fatal("expected breaker to trip on 10 unknown-reason orphans")
	}
}

func TestSpec_RunawayBreakerTrips_OnMixedOrphans(t *testing.T) {
	// 5 job-failure orphans + 10 infra orphans: the infra ones don't count,
	// 5 < orphan limit (8) and < chain limit (3 trips at chain >= 3 but
	// the longest non-infra trailing chain is 5), so the chain trips here.
	// The point is to verify mixed sequences classify correctly.
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	seedOrphanedLaunchesWithReason(t, database, jobID, 10, nil, db.TerminationReasonProviderFailure)
	seedOrphanedLaunchesWithReason(t, database, jobID, 5, nil, db.TerminationReasonJobFailure)
	job, _ := db.GetJobByID(database, jobID)

	cfg := RelaunchConfig{
		Database: database,
		RunawayPolicy: &RunawayPolicy{
			Enabled:                  true,
			Window:                   24 * time.Hour,
			ChainNoProgressLimit:     3,
			OrphanChurnLimit:         8,
			SpendNoProgressLimitCent: 1_000_000,
		},
	}
	tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now())
	if err != nil {
		t.Fatalf("evaluateRunawayBreaker: %v", err)
	}
	if !tripped {
		t.Fatal("expected breaker to trip: 5 non-infra orphans form a chain >= 3")
	}
}

// seedRejectedDestinations records count never-started destination attempts
// that the receiver positively rejected: each attempt is orphaned on a
// non-infrastructure termination (so without the rejection record it would
// count) and carries the given destination-rejection abandonment reason.
func seedRejectedDestinations(t *testing.T, database *sql.DB, jobID int64, count int, reason string) {
	t.Helper()
	for i := 0; i < count; i++ {
		seedOrphanedLaunches(t, database, jobID, 1, nil)
		if _, err := database.Exec(
			`UPDATE job_attempts SET abandoned_at = ?, abandoned_reason = ?
			  WHERE id = (SELECT id FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC, id DESC LIMIT 1)`,
			time.Now().Unix(), reason, jobID,
		); err != nil {
			t.Fatalf("stamp rejected destination[%d]: %v", i, err)
		}
	}
}

func runawayPolicyForRejectionTest() RelaunchConfig {
	return RelaunchConfig{RunawayPolicy: &RunawayPolicy{
		Enabled:                  true,
		Window:                   24 * time.Hour,
		ChainNoProgressLimit:     3,
		OrphanChurnLimit:         8,
		SpendNoProgressLimitCent: 1_000_000,
	}}
}

// Rejected move and reuse destinations are neutral: they neither count as
// orphans nor extend or break the trailing chain. Genuine never-started
// orphans around them still count, and the existing thresholds still trip on
// exactly the genuine evidence.
func TestSpec_RunawayMetricsTreatRejectedDestinationsAsNeutral(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatal(err)
	}
	// Two genuine orphans, then a burst shaped like the incident: many
	// destinations that positively rejected the request before starting.
	seedOrphanedLaunches(t, database, jobID, 2, nil)
	seedRejectedDestinations(t, database, jobID, 15, db.AttemptAbandonedMoveDestinationRejected)
	seedRejectedDestinations(t, database, jobID, 11, db.AttemptAbandonedReuseDestinationRejected)

	since := time.Now().Add(-time.Hour).Unix()
	metrics, err := queryRunawayMetrics(database, 0, []int64{jobID}, since, time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	if metrics.OrphanedCount != 2 || metrics.MaxTrailingOrphaned != 2 {
		t.Fatalf("metrics = %+v, want only the 2 genuine orphans in count and chain", metrics)
	}
	cfg := runawayPolicyForRejectionTest()
	cfg.Database = database
	job, _ := db.GetJobByID(database, jobID)
	if tripped, reason, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now()); err != nil || tripped {
		t.Fatalf("breaker tripped on rejected destinations: tripped=%v reason=%q err=%v", tripped, reason, err)
	}

	// One more genuine orphan: the rejections did not break the chain, so
	// the genuine chain reaches the unchanged limit of 3 and trips.
	seedOrphanedLaunches(t, database, jobID, 1, nil)
	metrics, err = queryRunawayMetrics(database, 0, []int64{jobID}, since, time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	if metrics.OrphanedCount != 3 || metrics.MaxTrailingOrphaned != 3 {
		t.Fatalf("metrics = %+v, want 3 genuine orphans in count and chain", metrics)
	}
	job, _ = db.GetJobByID(database, jobID)
	if tripped, _, err := evaluateRunawayBreaker(database, cfg, []*db.Job{job}, time.Now()); err != nil || !tripped {
		t.Fatalf("breaker did not trip on a genuine chain of 3: tripped=%v err=%v", tripped, err)
	}
}

// A never-started orphan without destination-rejection evidence is not
// exempt: the neutral treatment is evidence-based, not start-time based.
func TestSpec_RunawayMetricsCountNeverStartedOrphansWithoutRejection(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "")
	if err != nil {
		t.Fatal(err)
	}
	seedOrphanedLaunches(t, database, jobID, 3, nil)
	// A different abandonment reason is not rejection evidence.
	if _, err := database.Exec(
		`UPDATE job_attempts SET abandoned_at = ?, abandoned_reason = ?
		  WHERE id = (SELECT id FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC, id DESC LIMIT 1)`,
		time.Now().Unix(), db.AttemptAbandonedDuplicateSuperseded, jobID,
	); err != nil {
		t.Fatal(err)
	}
	metrics, err := queryRunawayMetrics(database, 0, []int64{jobID}, time.Now().Add(-time.Hour).Unix(), time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	if metrics.OrphanedCount != 3 || metrics.MaxTrailingOrphaned != 3 {
		t.Fatalf("metrics = %+v, want all 3 never-started orphans counted", metrics)
	}
}
