package campaign

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
)

// A reconciler terminal action is one local state transition. If attempt/job
// cleanup fails, the launch status and execution-target projection must roll
// back with it.
func TestExecuteAction_LocalFailureRollsBackTerminalTransition(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "provider-atomicity"); err != nil {
		t.Fatalf("SetLaunchProviderID: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo test", "test", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(fmt.Sprintf(`
		CREATE TRIGGER fail_reconcile_job_reset
		BEFORE UPDATE ON jobs
		WHEN OLD.id = %d
		BEGIN
			SELECT RAISE(ABORT, 'injected reconcile reset failure');
		END`, jobID)); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}

	var destroyCalls atomic.Int32
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		DestroyInstanceFunc: func(string) error {
			if destroyCalls.Add(1) == 1 {
				return nil
			}
			return cloud.ErrInstanceNotFound
		},
	}
	action := InstanceAction{
		Kind:              ActionProviderDead,
		TerminalStatus:    db.LaunchStatusFailed,
		TerminationReason: db.TerminationReasonProviderFailure,
		DestroyProvider:   true,
		ResetJobs:         true,
		AttemptOutcome:    db.AttemptOutcomeOrphaned,
	}
	reconciled, terminated := ExecuteAction(context.Background(), database, client, launch, action)
	if reconciled || terminated {
		t.Fatalf("ExecuteAction = (%v, %v), want rollback result (false, false)", reconciled, terminated)
	}

	launch, err = db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch after ExecuteAction: %v", err)
	}
	if launch.Status != db.LaunchStatusRunning {
		t.Errorf("launch status = %q, want rollback to %q", launch.Status, db.LaunchStatusRunning)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LaunchID == nil || *job.LaunchID != instanceID {
		t.Errorf("job launch = %v, want rollback to %d", job.LaunchID, instanceID)
	}

	if _, err := database.Exec(`DROP TRIGGER fail_reconcile_job_reset`); err != nil {
		t.Fatalf("drop failure trigger: %v", err)
	}
	reconciled, terminated = ExecuteAction(context.Background(), database, client, launch, action)
	if !reconciled || !terminated {
		t.Fatalf("ExecuteAction retry = (%v, %v), want confirmed absence to finalize", reconciled, terminated)
	}
}

func TestExecuteAction_DestroyRequiredWithoutProviderClientFailsClosed(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "runpod",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "pod-unobservable"); err != nil {
		t.Fatalf("SetLaunchProviderID: %v", err)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}

	reconciled, terminated := ExecuteAction(context.Background(), database, nil, launch, InstanceAction{
		Kind:              ActionRunningStalled,
		TerminalStatus:    db.LaunchStatusFailed,
		TerminationReason: db.TerminationReasonInfraFailure,
		DestroyProvider:   true,
		ResetJobs:         true,
		AttemptOutcome:    db.AttemptOutcomeOrphaned,
	})
	if reconciled || terminated {
		t.Fatalf("ExecuteAction = (%v, %v), want no terminal transition without a provider client", reconciled, terminated)
	}
	launch, err = db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch after ExecuteAction: %v", err)
	}
	if launch.Status != db.LaunchStatusRunning {
		t.Fatalf("launch status = %q, want %q", launch.Status, db.LaunchStatusRunning)
	}
}

func TestExecuteAction_DestroyRequiredWithoutProviderIDFailsClosed(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}

	reconciled, terminated := ExecuteAction(context.Background(), database, &cloud.MockClient{ProviderVal: cloud.ProviderVastai}, launch, InstanceAction{
		Kind:              ActionRunningStalled,
		TerminalStatus:    db.LaunchStatusFailed,
		TerminationReason: db.TerminationReasonInfraFailure,
		DestroyProvider:   true,
		ResetJobs:         true,
		AttemptOutcome:    db.AttemptOutcomeOrphaned,
	})
	if reconciled || terminated {
		t.Fatalf("ExecuteAction = (%v, %v), want no terminal transition without a provider instance ID", reconciled, terminated)
	}
	launch, err = db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch after ExecuteAction: %v", err)
	}
	if launch.Status != db.LaunchStatusRunning {
		t.Fatalf("launch status = %q, want %q", launch.Status, db.LaunchStatusRunning)
	}
}

func TestCheckInstance_GraceExpired_ForceDestroyAfterTimeout(t *testing.T) {
	// Grace expired well past the shutdown timeout — no termination intent from agent.
	// Weft should force-destroy.
	pastDeadline := time.Now().Add(-5 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:            1,
			Status:        db.LaunchStatusGrace,
			GraceDeadline: &pastDeadline,
		},
		Now: time.Now(),
	})
	if action.Kind != ActionGraceExpired {
		t.Fatalf("action.Kind = %d, want ActionGraceExpired (%d)", action.Kind, ActionGraceExpired)
	}
	if action.TerminalStatus != db.LaunchStatusFailed {
		t.Errorf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusFailed)
	}
	if action.TerminationReason != db.TerminationReasonJobFailure {
		t.Errorf("TerminationReason = %q, want %q", action.TerminationReason, db.TerminationReasonJobFailure)
	}
	if !action.DestroyProvider {
		t.Error("DestroyProvider should be true")
	}
	if action.ResetJobs {
		t.Error("ResetJobs should be false for grace expiry (job already ran and failed)")
	}
	if action.AttemptOutcome != db.AttemptOutcomeFailed {
		t.Errorf("AttemptOutcome = %q, want %q", action.AttemptOutcome, db.AttemptOutcomeFailed)
	}
}

func TestCheckInstance_GraceExpired_WaitForAgentShutdown(t *testing.T) {
	// Grace expired recently (within shutdown timeout) and no termination intent.
	// Weft should wait, not destroy.
	recentDeadline := time.Now().Add(-30 * time.Second).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:            1,
			Status:        db.LaunchStatusGrace,
			GraceDeadline: &recentDeadline,
		},
		Now: time.Now(),
	})
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %d, want ActionDisplayOnly (%d)", action.Kind, ActionDisplayOnly)
	}
	if action.DestroyProvider {
		t.Error("DestroyProvider should be false while waiting for agent shutdown")
	}
	if action.StallMessage == "" {
		t.Error("expected a stall message")
	}
}

func TestCheckInstance_GraceExpired_AgentIntentPresent(t *testing.T) {
	// Grace expired and agent has written a termination intent.
	// Step 1 should fall through to step 3 (termination intent handler).
	pastDeadline := time.Now().Add(-5 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:            1,
			Status:        db.LaunchStatusGrace,
			GraceDeadline: &pastDeadline,
		},
		TerminationIntent: &instanceintent.Marker{
			TerminalStatus:    db.LaunchStatusFailed,
			TerminationReason: db.TerminationReasonJobFailure,
		},
		Now: time.Now(),
	})
	if action.Kind != ActionTerminationIntent {
		t.Fatalf("action.Kind = %d, want ActionTerminationIntent (%d); grace expiry should defer to termination intent", action.Kind, ActionTerminationIntent)
	}
	if action.TerminalStatus != db.LaunchStatusFailed {
		t.Errorf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusFailed)
	}
}

func TestCheckInstance_GraceNotExpired(t *testing.T) {
	futureDeadline := time.Now().Add(5 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:            1,
			Status:        db.LaunchStatusGrace,
			GraceDeadline: &futureDeadline,
		},
		Now: time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("action.Kind = %d, want ActionNone (%d)", action.Kind, ActionNone)
	}
}

func TestCheckInstance_TerminalLiveRunningPhase_SignalsStopWithoutDestroy(t *testing.T) {
	now := time.Now()
	terminalSince := now.Add(-5 * time.Minute)
	r := NewReconciler()
	var signals [][2]int64
	originalSignal := signalLivePhaseJobKill
	signalLivePhaseJobKill = func(jobID, launchID int64) {
		signals = append(signals, [2]int64{jobID, launchID})
	}
	t.Cleanup(func() { signalLivePhaseJobKill = originalSignal })

	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:     1,
			Status: db.LaunchStatusRunning,
		},
		InstancePhase:                "running:537",
		RunningPhaseJobID:            537,
		RunningPhaseJobStatus:        db.StatusFailed,
		RunningPhaseJobTerminalSince: &terminalSince,
		Now:                          now,
	})
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %d, want ActionDisplayOnly (%d)", action.Kind, ActionDisplayOnly)
	}
	if action.DestroyProvider {
		t.Fatal("fresh running phase must not destroy the provider on stale attempt evidence")
	}
	if action.ResetJobs {
		t.Fatal("fresh running phase must not orphan reset jobs on stale attempt evidence")
	}
	if len(signals) != 1 || signals[0] != [2]int64{537, 1} {
		t.Fatalf("live-phase stop signals = %+v, want one signal for job 537 on launch 1", signals)
	}
}

func TestCheckInstance_LiveRunningPhaseStillActive_DoesNotTerminate(t *testing.T) {
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:     1,
			Status: db.LaunchStatusRunning,
		},
		InstancePhase: "running:707",
		Now:           time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("action.Kind = %d, want ActionNone (%d)", action.Kind, ActionNone)
	}
}

func TestCheckInstance_BootstrapStalled(t *testing.T) {
	launchedAt := time.Now().Add(-25 * time.Minute).Unix()
	expiredDeadline := time.Now().Add(-5 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                    1,
			Status:                db.LaunchStatusRunning,
			LaunchedAt:            &launchedAt,
			BootstrapDeadlineUnix: &expiredDeadline,
		},
		// OnStart probe landed and bootstrap stage progressed, but
		// then stalled — exactly the scenario rule 5 owns. (The
		// dud-Vast watchdog short-circuits when there is no probe
		// AND no other agent signal.)
		OnStartProbePresent: true,
		JobState:            JobState{HasStartedJob: false, AllJobsTerminal: true},
		Now:                 time.Now(),
	})
	if action.Kind != ActionBootstrapStalled {
		t.Fatalf("action.Kind = %d, want ActionBootstrapStalled (%d)", action.Kind, ActionBootstrapStalled)
	}
	if action.TerminalStatus != db.LaunchStatusFailed {
		t.Errorf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusFailed)
	}
}

func TestCheckInstance_BootstrapWarnOnly(t *testing.T) {
	// Deadline 4 minutes in the future = inside the warn window
	// (BootstrapTerminateTimeout - bootstrapWarnTimeout = 10m).
	launchedAt := time.Now().Add(-16 * time.Minute).Unix()
	warnDeadline := time.Now().Add(4 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                    1,
			Status:                db.LaunchStatusRunning,
			LaunchedAt:            &launchedAt,
			BootstrapDeadlineUnix: &warnDeadline,
		},
		OnStartProbePresent: true,
		JobState:            JobState{HasStartedJob: false, AllJobsTerminal: true},
		Now:                 time.Now(),
	})
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %d, want ActionDisplayOnly (%d)", action.Kind, ActionDisplayOnly)
	}
	if action.StallMessage == "" {
		t.Error("StallMessage should be non-empty for bootstrap warning")
	}
}

func TestCheckInstance_BootstrapSurvivalExtendsExistingDeadline(t *testing.T) {
	now := time.Unix(100000, 0)
	launchedAt := now.Add(-25 * time.Minute).Unix()
	expiredDeadline := now.Add(-5 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                    1,
			Status:                db.LaunchStatusRunning,
			LaunchedAt:            &launchedAt,
			BootstrapDeadlineUnix: &expiredDeadline,
		},
		OnStartProbePresent: true,
		BootstrapSurvival: &db.BootstrapSurvival{
			SampleSize: 50,
			Warn:       db.LearnedThreshold(20 * time.Minute),
			Terminate:  db.LearnedThreshold(30 * time.Minute),
		},
		JobState: JobState{HasStartedJob: false, AllJobsTerminal: true},
		Now:      now,
	})
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %d, want ActionDisplayOnly (%d)", action.Kind, ActionDisplayOnly)
	}
}

func TestCheckInstance_BootstrapSurvivalTerminatesAfterLearnedDeadline(t *testing.T) {
	now := time.Unix(100000, 0)
	launchedAt := now.Add(-31 * time.Minute).Unix()
	expiredDeadline := now.Add(-11 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                    1,
			Status:                db.LaunchStatusRunning,
			LaunchedAt:            &launchedAt,
			BootstrapDeadlineUnix: &expiredDeadline,
		},
		OnStartProbePresent: true,
		BootstrapSurvival: &db.BootstrapSurvival{
			SampleSize: 50,
			Warn:       db.LearnedThreshold(20 * time.Minute),
			Terminate:  db.LearnedThreshold(30 * time.Minute),
		},
		JobState: JobState{HasStartedJob: false, AllJobsTerminal: true},
		Now:      now,
	})
	if action.Kind != ActionBootstrapStalled {
		t.Fatalf("action.Kind = %d, want ActionBootstrapStalled (%d)", action.Kind, ActionBootstrapStalled)
	}
}

func TestCheckInstance_BootstrapNoStallWithoutDeadline(t *testing.T) {
	// Defensive: a launch without a deadline (legacy row that somehow
	// escaped the backfill migration) is not stalled by the reconciler;
	// other paths catch it (e.g. launching-phase catch-all).
	launchedAt := time.Now().Add(-25 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		JobState: JobState{HasStartedJob: false, AllJobsTerminal: true},
		Now:      time.Now(),
	})
	if action.Kind == ActionBootstrapStalled {
		t.Fatalf("action.Kind = ActionBootstrapStalled, expected no stall when deadline column is unset")
	}
}

func TestCheckInstance_IdleAfterReadyTimeout_Terminates(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-1 * time.Hour).Unix()
	readyAt := now.Add(-20 * time.Minute).Unix() // past idleAfterReadyTimeout
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:               1,
			Status:           db.LaunchStatusRunning,
			LaunchedAt:       &launchedAt,
			AgentReadyAtUnix: &readyAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		BootstrapStage: bootstrapStageReady,
		JobState:       JobState{HasStartedJob: false},
		InstancePhase:  "",
		HeartbeatAge:   30 * time.Second, // fresh sidecar heartbeat
		Now:            now,
	})
	if action.Kind != ActionIdleAfterReadyTimeout {
		t.Fatalf("action.Kind = %s, want ActionIdleAfterReadyTimeout", action.Kind)
	}
	if action.TerminalStatus != db.LaunchStatusFailed {
		t.Errorf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusFailed)
	}
	if action.TerminationReason != db.TerminationReasonInfraFailure {
		t.Errorf("TerminationReason = %q, want %q", action.TerminationReason, db.TerminationReasonInfraFailure)
	}
	if !action.DestroyProvider {
		t.Errorf("DestroyProvider = false, want true")
	}
	if !action.ResetJobs {
		t.Errorf("ResetJobs = false, want true")
	}
}

func TestCheckInstance_IdleAfterReadyTimeout_NotYetExpired(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-15 * time.Minute).Unix()
	readyAt := now.Add(-5 * time.Minute).Unix() // before idleAfterReadyTimeout
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:               1,
			Status:           db.LaunchStatusRunning,
			LaunchedAt:       &launchedAt,
			AgentReadyAtUnix: &readyAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		BootstrapStage: bootstrapStageReady,
		JobState:       JobState{HasStartedJob: false},
		Now:            now,
	})
	if action.Kind == ActionIdleAfterReadyTimeout {
		t.Fatalf("action.Kind = ActionIdleAfterReadyTimeout, expected no termination before timeout")
	}
}

func TestCheckInstance_IdleAfterReadyTimeout_SkippedWhenJobStarted(t *testing.T) {
	// agent_ready_at is also stamped when a job starts; once a job has
	// actually started, the running-phase watchdogs cover the instance and
	// this check must not fire even past the idle timeout.
	now := time.Now()
	launchedAt := now.Add(-1 * time.Hour).Unix()
	readyAt := now.Add(-30 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:               1,
			Status:           db.LaunchStatusRunning,
			LaunchedAt:       &launchedAt,
			AgentReadyAtUnix: &readyAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusRunning},
		JobState:      JobState{HasStartedJob: true},
		InstancePhase: "running:42",
		HeartbeatAge:  30 * time.Second,
		Now:           now,
	})
	if action.Kind == ActionIdleAfterReadyTimeout {
		t.Fatalf("action.Kind = ActionIdleAfterReadyTimeout, must not fire when a job has started")
	}
}

func TestCheckInstance_SelfDestructFailed(t *testing.T) {
	r := NewReconciler()
	latestEnd := time.Now().Add(-3 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:     1,
			Status: db.LaunchStatusRunning,
		},
		ProviderInst:      &cloud.Instance{Status: cloud.ProviderStatusRunning},
		JobState:          JobState{HasStartedJob: true, AllJobsTerminal: true, AllJobsCompleted: true, LatestJobEnd: latestEnd},
		LaunchPublication: settledReadyPublication(),
		Now:               time.Now(),
	})
	if action.Kind != ActionSelfDestructFailed {
		t.Fatalf("action.Kind = %d, want ActionSelfDestructFailed (%d)", action.Kind, ActionSelfDestructFailed)
	}
	if action.TerminalStatus != db.LaunchStatusCompleted {
		t.Errorf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusCompleted)
	}
}

func TestCheckInstance_SelfDestructFailed_FailedJobsMarksLaunchFailed(t *testing.T) {
	r := NewReconciler()
	latestEnd := time.Now().Add(-3 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:     1,
			Status: db.LaunchStatusRunning,
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning},
		JobState: JobState{
			HasStartedJob:   true,
			AllJobsTerminal: true,
			LatestJobEnd:    latestEnd,
		},
		LaunchPublication: settledReadyPublication(),
		Now:               time.Now(),
	})
	if action.Kind != ActionSelfDestructFailed {
		t.Fatalf("action.Kind = %d, want ActionSelfDestructFailed (%d)", action.Kind, ActionSelfDestructFailed)
	}
	if action.TerminalStatus != db.LaunchStatusFailed {
		t.Fatalf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusFailed)
	}
	if action.TerminationReason != db.TerminationReasonJobFailure {
		t.Fatalf("TerminationReason = %q, want %q", action.TerminationReason, db.TerminationReasonJobFailure)
	}
}

func TestCheckInstance_SelfDestructFailed_BeatsStaleHeartbeatWarning(t *testing.T) {
	r := NewReconciler()
	latestEnd := time.Now().Add(-3 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:     1,
			Status: db.LaunchStatusRunning,
		},
		ProviderInst:      &cloud.Instance{Status: cloud.ProviderStatusRunning},
		HeartbeatAge:      5 * time.Minute,
		JobState:          JobState{HasStartedJob: true, AllJobsTerminal: true, AllJobsCompleted: true, LatestJobEnd: latestEnd},
		LaunchPublication: settledReadyPublication(),
		Now:               time.Now(),
	})
	if action.Kind != ActionSelfDestructFailed {
		t.Fatalf("action.Kind = %d, want ActionSelfDestructFailed (%d)", action.Kind, ActionSelfDestructFailed)
	}
}

func TestCheckInstance_SelfDestructFailed_ZeroLatestJobEnd(t *testing.T) {
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:     1,
			Status: db.LaunchStatusRunning,
		},
		ProviderInst:      &cloud.Instance{Status: cloud.ProviderStatusRunning},
		JobState:          JobState{HasStartedJob: true, AllJobsTerminal: true, AllJobsCompleted: true, LatestJobEnd: 0},
		LaunchPublication: settledReadyPublication(),
		Now:               time.Now(),
	})
	if action.Kind != ActionSelfDestructFailed {
		t.Fatalf("action.Kind = %d, want ActionSelfDestructFailed (%d); LatestJobEnd=0 should still trigger cleanup", action.Kind, ActionSelfDestructFailed)
	}
	if action.TerminalStatus != db.LaunchStatusCompleted {
		t.Errorf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusCompleted)
	}
}

func TestCheckInstance_EmptyStatusTimeout(t *testing.T) {
	launchedAt := time.Now().Add(-5 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: ""},
		Now:          time.Now(),
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%d)", action.Kind, ActionEmptyStatusTimeout)
	}
}

func TestCheckInstance_TerminationIntent_Completed(t *testing.T) {
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning},
		TerminationIntent: &instanceintent.Marker{
			TerminalStatus:    db.LaunchStatusCompleted,
			TerminationReason: db.TerminationReasonCompleted,
		},
		Now: time.Now(),
	})
	if action.Kind != ActionTerminationIntent {
		t.Fatalf("action.Kind = %d, want ActionTerminationIntent (%d)", action.Kind, ActionTerminationIntent)
	}
	if action.TerminalStatus != db.LaunchStatusCompleted {
		t.Errorf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusCompleted)
	}
	if !action.DestroyProvider {
		t.Error("DestroyProvider should be true for running provider")
	}
}

func TestCheckInstance_TerminationIntent_Failed(t *testing.T) {
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning},
		TerminationIntent: &instanceintent.Marker{
			TerminalStatus:    db.LaunchStatusFailed,
			TerminationReason: db.TerminationReasonDiskFull,
		},
		Now: time.Now(),
	})
	if action.Kind != ActionTerminationIntent {
		t.Fatalf("action.Kind = %d, want ActionTerminationIntent (%d)", action.Kind, ActionTerminationIntent)
	}
	if action.TerminalStatus != db.LaunchStatusFailed {
		t.Errorf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusFailed)
	}
	if !action.ResetJobs {
		t.Error("ResetJobs should be true for failed termination")
	}
}

// TestCheckInstance_TerminationIntent_PreservesFailureDetail is the regression
// test for driver-preflight failures being reduced to a generic infrastructure
// diagnosis after the agent self-destructs successfully.
func TestCheckInstance_TerminationIntent_PreservesFailureDetail(t *testing.T) {
	ci := &db.Launch{ID: 42, Status: db.LaunchStatusRunning}
	intent := &instanceintent.Marker{
		TerminalStatus:    db.LaunchStatusFailed,
		TerminationReason: db.TerminationReasonInfraFailure,
		Phase:             phaseDriverTooOld,
		Detail:            "host driver 550.67 (major 550) is below required major 560; terminating before workloads run",
		State:             instanceintent.StateSucceeded,
	}

	action := (&Reconciler{}).checkTerminationIntent(ci, nil, intent, false)
	if got, want := action.StallMessage, intent.Detail; got != want {
		t.Fatalf("StallMessage = %q, want %q", got, want)
	}
}

func TestCheckInstance_TerminationIntent_UnknownProviderStillRequiresDestroy(t *testing.T) {
	action := NewReconciler().CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
		},
		ProviderErr: errors.New("provider API unavailable"),
		TerminationIntent: &instanceintent.Marker{
			TerminalStatus:    db.LaunchStatusFailed,
			TerminationReason: db.TerminationReasonDiskFull,
		},
		Now: time.Now(),
	})

	if action.Kind != ActionTerminationIntent {
		t.Fatalf("action.Kind = %v, want ActionTerminationIntent", action.Kind)
	}
	if !action.DestroyProvider {
		t.Fatal("unknown provider state was treated as already destroyed")
	}
}

func TestCheckInstance_TerminationIntent_BillableTerminalProviderStillRequiresDestroy(t *testing.T) {
	for _, status := range []string{cloud.ProviderStatusExited, cloud.ProviderStatusStopped, cloud.ProviderStatusError} {
		t.Run(status, func(t *testing.T) {
			action := NewReconciler().CheckInstance(CheckInstanceParams{
				CI:           &db.Launch{ID: 1, Status: db.LaunchStatusRunning, ProviderInstanceID: "billable-1"},
				ProviderInst: &cloud.Instance{ProviderID: "billable-1", Status: status},
				TerminationIntent: &instanceintent.Marker{
					TerminalStatus: db.LaunchStatusFailed,
				},
				Now: time.Now(),
			})
			if action.Kind != ActionTerminationIntent || !action.DestroyProvider {
				t.Fatalf("action = %+v, want termination intent with provider destroy", action)
			}
		})
	}
}

func TestExecuteAction_BillableTerminalProviderDestroyedBeforeLocalTransition(t *testing.T) {
	for _, status := range []string{cloud.ProviderStatusExited, cloud.ProviderStatusError} {
		t.Run(status, func(t *testing.T) {
			database := setupTestDB(t)
			launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
			if err != nil {
				t.Fatalf("CreateLaunch: %v", err)
			}
			if err := db.SetLaunchProviderID(database, launchID, "billable-1"); err != nil {
				t.Fatalf("SetLaunchProviderID: %v", err)
			}
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo test", "test", "")
			if err != nil {
				t.Fatalf("RecordQueuedWithGPU: %v", err)
			}
			if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
				t.Fatalf("SetJobLaunchID: %v", err)
			}
			ci, _ := db.GetLaunch(database, launchID)
			action := NewReconciler().CheckInstance(CheckInstanceParams{
				CI:           ci,
				ProviderInst: &cloud.Instance{ProviderID: "billable-1", Status: status},
				TerminationIntent: &instanceintent.Marker{
					TerminalStatus:    db.LaunchStatusFailed,
					TerminationReason: db.TerminationReasonInfraFailure,
				},
				Now: time.Now(),
			})
			destroyed := false
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				DestroyInstanceFunc: func(string) error {
					before, getErr := db.GetLaunch(database, launchID)
					if getErr != nil {
						t.Fatalf("GetLaunch during destroy: %v", getErr)
					}
					if before.Status != db.LaunchStatusRunning {
						t.Fatalf("launch status during provider destroy = %q, want running", before.Status)
					}
					destroyed = true
					return nil
				},
			}
			ExecuteAction(context.Background(), database, client, ci, action)
			if !destroyed {
				t.Fatal("DestroyInstance was not called for billable terminal provider state")
			}
			after, _ := db.GetLaunch(database, launchID)
			if after.Status != db.LaunchStatusFailed {
				t.Fatalf("launch status after destroy = %q, want failed", after.Status)
			}
			job, _ := db.GetJobByID(database, jobID)
			if job.Status != db.StatusQueued || job.LaunchID != nil {
				t.Fatalf("job after transition = status %q launch %v, want queued/unassigned", job.Status, job.LaunchID)
			}
		})
	}
}

func TestCheckInstance_DudProvider_UnknownMarkerObservationsDoNotProveAbsence(t *testing.T) {
	launchedAt := time.Now().Add(-dudVastTimeout - time.Minute).Unix()
	for _, mutate := range []func(*CheckInstanceParams){
		func(p *CheckInstanceParams) { p.InstancePhaseUnknown = true },
		func(p *CheckInstanceParams) { p.BootstrapStageUnknown = true },
	} {
		params := CheckInstanceParams{
			CI:  &db.Launch{ID: 1, Status: db.LaunchStatusRunning, LaunchedAt: &launchedAt},
			Now: time.Now(),
		}
		mutate(&params)
		if action := NewReconciler().CheckInstance(params); action.Kind != ActionNone {
			t.Fatalf("unknown marker observation produced destructive action: %+v", action)
		}
	}
}

func TestCheckInstance_TerminationIntentSucceededDoesNotDestroyProvider(t *testing.T) {
	destroyedAt := time.Now().Add(-7 * time.Hour).Truncate(time.Second)
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning},
		TerminationIntent: &instanceintent.Marker{
			TerminalStatus:         db.LaunchStatusFailed,
			TerminationReason:      db.TerminationReasonJobFailure,
			State:                  instanceintent.StateSucceeded,
			DestroySucceededAtUnix: destroyedAt.Unix(),
			DestroyStartedAtUnix:   destroyedAt.Add(-2 * time.Second).Unix(),
			RequestedAtUnix:        destroyedAt.Add(-4 * time.Second).Unix(),
			DestroyAttempts:        1,
			LastAttemptAtUnix:      destroyedAt.Add(-1 * time.Second).Unix(),
		},
		Now: time.Now(),
	})
	if action.Kind != ActionTerminationIntent {
		t.Fatalf("action.Kind = %d, want ActionTerminationIntent (%d)", action.Kind, ActionTerminationIntent)
	}
	if action.DestroyProvider {
		t.Error("DestroyProvider should be false after the termination intent already recorded destroy success")
	}
	if !action.TerminalAt.Equal(destroyedAt) {
		t.Errorf("TerminalAt = %s, want destroy success time %s", action.TerminalAt, destroyedAt)
	}
	if !action.ResetJobs {
		t.Error("ResetJobs should remain true for failed termination")
	}
}

func TestExecuteActionUsesTerminationIntentDestroyTime(t *testing.T) {
	database := setupTestDB(t)
	destroyedAt := time.Now().Add(-7 * time.Hour).Truncate(time.Second)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "RTX 4090",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "recorded-destroy"); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchTerminationIntent(database, instanceID, &instanceintent.Marker{
		Provider: "vastai", ProviderInstanceID: "recorded-destroy",
		TerminalStatus: db.LaunchStatusCompleted, TerminationReason: db.TerminationReasonCompleted,
		State: instanceintent.StateSucceeded, RequestedAtUnix: destroyedAt.Add(-4 * time.Second).Unix(),
		DestroyStartedAtUnix:   destroyedAt.Add(-2 * time.Second).Unix(),
		DestroySucceededAtUnix: destroyedAt.Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}

	action := NewReconciler().checkTerminationIntent(launch, nil, launch.TerminationIntent, false)
	reconciled, terminated := ExecuteAction(context.Background(), database, nil, launch, action)
	if !reconciled || !terminated {
		t.Fatalf("ExecuteAction = (%v, %v), want (true, true)", reconciled, terminated)
	}

	launch, err = db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch after ExecuteAction: %v", err)
	}
	if launch.EndedAt == nil || *launch.EndedAt != destroyedAt.Unix() {
		t.Fatalf("EndedAt = %v, want %d", launch.EndedAt, destroyedAt.Unix())
	}
}

func TestCheckInstance_ProviderDead_WithHysteresis(t *testing.T) {
	r := NewReconciler()
	now := time.Now()
	params := CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusExited},
		Now:          now,
	}

	// First check: should be ActionNone (waiting to confirm)
	action := r.CheckInstance(params)
	if action.Kind != ActionNone {
		t.Fatalf("first check: action.Kind = %d, want ActionNone", action.Kind)
	}

	// Second check after confirm time: should detect dead
	params.Now = now.Add(minDeadConfirmTime + time.Second)
	action = r.CheckInstance(params)
	if action.Kind != ActionProviderDead {
		t.Fatalf("second check: action.Kind = %d, want ActionProviderDead (%d)", action.Kind, ActionProviderDead)
	}
	if action.TerminalStatus != db.LaunchStatusFailed {
		t.Errorf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusFailed)
	}
}

func TestCheckInstance_ProviderDead_NoHysteresis(t *testing.T) {
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1, // disable hysteresis
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusExited},
		Now:          time.Now(),
	})
	if action.Kind != ActionProviderDead {
		t.Fatalf("action.Kind = %d, want ActionProviderDead (%d)", action.Kind, ActionProviderDead)
	}
}

// A confirmed absence from the authoritative per-instance lookup enters the
// same provider-dead hysteresis as a terminal provider status.
func TestCheckInstance_ConfirmedNotFound_ProviderDead(t *testing.T) {
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	launchedAt := time.Now().Add(-10 * time.Minute).Unix()
	agentReadyAt := time.Now().Add(-8 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
			LaunchedAt:         &launchedAt,
			AgentReadyAtUnix:   &agentReadyAt,
		},
		ProviderErr: fmt.Errorf("provider instance test-123: %w", cloud.ErrInstanceNotFound),
		Now:         time.Now(),
	})
	if action.Kind != ActionProviderDead || action.TerminalStatus != db.LaunchStatusFailed {
		t.Fatalf("confirmed absence action = %+v, want failed provider-dead action", action)
	}
}

// Regression for the never-polled nil: a nil ProviderInst with a nil
// ProviderErr means no lookup happened this pass (no provider ID recorded
// yet, or no client configured for the provider). Rule 7 must not read
// that as provider-dead — doing so reaped launches mid-create (the
// 2026-05-15 16-orphan incident) and healthy launches whose provider
// client was absent from the session's client list.
func TestCheckInstance_NeverPolled_NotProviderDead(t *testing.T) {
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1, // disable hysteresis: a single pass would terminate
	}
	launchedAt := time.Now().Add(-10 * time.Minute).Unix()
	agentReadyAt := time.Now().Add(-8 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123", // provider ID known, but no client polled it
			LaunchedAt:         &launchedAt,
			AgentReadyAtUnix:   &agentReadyAt,
		},
		ProviderInst: nil,
		ProviderErr:  nil,
		Now:          time.Now(),
	})
	if action.Kind == ActionProviderDead {
		t.Fatalf("never-polled launch must not be provider-dead; got %v", action.Kind)
	}
	if action.TerminalStatus != "" {
		t.Fatalf("never-polled launch must not reach a terminal status; got %q", action.TerminalStatus)
	}
}

// Regression for the create window: a `launching` row has no provider ID
// until CreateInstance returns and SetLaunchProviderID runs — a stretch
// that can span minutes of create attempts and offer searches. During
// that window the reconciler sees (nil, nil) and must leave the launch
// alone; the launching-phase timeout (rule 4c) and the bootstrap
// deadline (rule 5) are the adjudicators for a create that never lands.
func TestCheckInstance_LaunchingWithoutProviderID_NotProviderDead(t *testing.T) {
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:        1,
			Status:    db.LaunchStatusLaunching,
			CreatedAt: time.Now().Add(-2 * time.Minute).Unix(),
		},
		ProviderInst: nil,
		ProviderErr:  nil,
		Now:          time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("launching row without provider ID: action.Kind = %v, want ActionNone", action.Kind)
	}
}

func TestCheckInstance_PauseTolerant_Exited_Preempted(t *testing.T) {
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	agentReadyAt := now.Add(-25 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
			LaunchedAt:         &launchedAt,
			AgentReadyAtUnix:   &agentReadyAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusExited},
		JobState:      JobState{HasStartedJob: true},
		PauseTolerant: true,
		Now:           now,
	})
	if action.Kind != ActionProviderDead {
		t.Fatalf("action.Kind = %d, want ActionProviderDead (%d)", action.Kind, ActionProviderDead)
	}
	if action.TerminationReason != db.TerminationReasonPreempted {
		t.Errorf("TerminationReason = %q, want %q", action.TerminationReason, db.TerminationReasonPreempted)
	}
	if action.AttemptOutcome != db.AttemptOutcomePreempted {
		t.Errorf("AttemptOutcome = %q, want %q", action.AttemptOutcome, db.AttemptOutcomePreempted)
	}
	if !action.ResetJobs {
		t.Error("expected ResetJobs=true so interruptible work relaunches")
	}
}

func TestCheckInstance_ProviderDead_BeatsStaleHeartbeatWarning(t *testing.T) {
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusExited},
		HeartbeatAge: 5 * time.Minute,
		Now:          time.Now(),
	})
	if action.Kind != ActionProviderDead {
		t.Fatalf("action.Kind = %d, want ActionProviderDead (%d)", action.Kind, ActionProviderDead)
	}
}

func TestCheckInstance_ProviderDead_UsesTerminalJobsForCompletedLaunch(t *testing.T) {
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusExited},
		JobState: JobState{
			HasStartedJob:    true,
			AllJobsTerminal:  true,
			AllJobsCompleted: true,
			LatestJobEnd:     time.Now().Add(-2 * time.Minute).Unix(),
		},
		Now: time.Now(),
	})
	if action.TerminalStatus != db.LaunchStatusCompleted {
		t.Fatalf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusCompleted)
	}
}

func TestCheckInstance_ProviderDead_SkipsGraceInstances(t *testing.T) {
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	deadline := time.Now().Add(5 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusGrace,
			ProviderInstanceID: "test-123",
			GraceDeadline:      &deadline,
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusExited},
		Now:          time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("action.Kind = %d, want ActionNone (grace instances should skip dead detection)", action.Kind)
	}
}

func TestComputeJobState_HistoricalOrphanedAttemptCountsAsStartedAndTerminal(t *testing.T) {
	start := time.Now().Add(-3 * time.Minute).Unix()
	end := time.Now().Add(-2 * time.Minute).Unix()
	jobs := []*db.Job{{
		ID:        88,
		Status:    db.StatusQueued,
		StartTime: start,
		EndTime:   &end,
	}}
	state := ComputeJobState(jobs, map[int64]string{88: db.AttemptOutcomeOrphaned})
	if !state.HasStartedJob {
		t.Fatal("HasStartedJob = false, want true")
	}
	if !state.AllJobsTerminal {
		t.Fatal("AllJobsTerminal = false, want true")
	}
	if state.LatestJobEnd != end {
		t.Fatalf("LatestJobEnd = %d, want %d", state.LatestJobEnd, end)
	}
	if got, reason, ok := state.TerminalLaunchStatus(); !ok || got != db.LaunchStatusFailed || reason != db.TerminationReasonInfraFailure {
		t.Fatalf("TerminalLaunchStatus() = (%q, %q, %v), want (%q, %q, true)", got, reason, ok, db.LaunchStatusFailed, db.TerminationReasonInfraFailure)
	}
}

func TestComputeJobState_MixedFailedAndOrphanedUsesJobFailure(t *testing.T) {
	startA := time.Now().Add(-3 * time.Minute).Unix()
	endA := time.Now().Add(-2 * time.Minute).Unix()
	startB := time.Now().Add(-2 * time.Minute).Unix()
	endB := time.Now().Add(-90 * time.Second).Unix()
	jobs := []*db.Job{
		{ID: 88, Status: db.StatusQueued, StartTime: startA, EndTime: &endA},
		{ID: 89, Status: db.StatusQueued, StartTime: startB, EndTime: &endB},
	}
	state := ComputeJobState(jobs, map[int64]string{
		88: db.AttemptOutcomeOrphaned,
		89: db.AttemptOutcomeFailed,
	})
	if got, reason, ok := state.TerminalLaunchStatus(); !ok || got != db.LaunchStatusFailed || reason != db.TerminationReasonJobFailure {
		t.Fatalf("TerminalLaunchStatus() = (%q, %q, %v), want (%q, %q, true)", got, reason, ok, db.LaunchStatusFailed, db.TerminationReasonJobFailure)
	}
}

func TestComputeJobState_DeadAndKilledAreTerminal(t *testing.T) {
	deadEnd := time.Now().Add(-3 * time.Minute).Unix()
	killedEnd := time.Now().Add(-1 * time.Minute).Unix()
	jobs := []*db.Job{
		{ID: 1, Status: db.StatusDead, EndTime: &deadEnd},
		{ID: 2, Status: db.StatusKilled, EndTime: &killedEnd},
	}
	state := ComputeJobState(jobs, nil)
	if !state.AllJobsTerminal {
		t.Fatal("AllJobsTerminal = false, want true")
	}
	if state.LatestJobEnd != killedEnd {
		t.Fatalf("LatestJobEnd = %d, want %d", state.LatestJobEnd, killedEnd)
	}
}

// Regression for wi2317: a job canceled at the job level before any
// execution started must NOT count as "started on instance". Otherwise
// rule 4a (provider-status-unavailable) and rule 5a (idle-after-ready)
// silently skip the watchdog and the launch wedges in `running` after
// the provider has destroyed its container.
func TestComputeJobState_CanceledBeforeStartIsNotStarted(t *testing.T) {
	jobs := []*db.Job{{
		ID:        1733,
		Status:    db.StatusCanceled,
		StartTime: 0,
		EndTime:   nil,
	}}
	state := ComputeJobState(jobs, nil)
	if state.HasStartedJob {
		t.Fatal("HasStartedJob = true, want false (canceled with no start_time/end_time)")
	}
}

// A canceled job that did record a start_time must still count as
// started — the cancel happened mid-run. Distinguishes this case from
// the regression above.
func TestComputeJobState_CanceledAfterStartIsStarted(t *testing.T) {
	start := time.Now().Add(-5 * time.Minute).Unix()
	jobs := []*db.Job{{
		ID:        1733,
		Status:    db.StatusCanceled,
		StartTime: start,
	}}
	state := ComputeJobState(jobs, nil)
	if !state.HasStartedJob {
		t.Fatal("HasStartedJob = false, want true (canceled after start_time was set)")
	}
}

func TestCheckInstance_NilCI(t *testing.T) {
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{Now: time.Now()})
	if action.Kind != ActionNone {
		t.Fatalf("action.Kind = %d, want ActionNone for nil CI", action.Kind)
	}
}

func TestCheckInstance_StaleCreatedStatus(t *testing.T) {
	launchedAt := time.Now().Add(-6 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusCreated},
		Now:          time.Now(),
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%d)", action.Kind, ActionEmptyStatusTimeout)
	}
	if !action.ResetJobs {
		t.Error("expected ResetJobs to be true")
	}
}

func TestCheckInstance_CreatedStatusUnderTimeout(t *testing.T) {
	launchedAt := time.Now().Add(-2 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusCreated},
		Now:          time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("action.Kind = %d, want ActionNone (%d) — instance still within timeout", action.Kind, ActionNone)
	}
}

func TestCheckInstance_StaleLoadingStatus(t *testing.T) {
	launchedAt := time.Now().Add(-6 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusLoading},
		Now:          time.Now(),
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%d)", action.Kind, ActionEmptyStatusTimeout)
	}
	if !action.ResetJobs {
		t.Error("expected ResetJobs to be true")
	}
}

func TestCheckInstance_LoadingStatusUnderTimeout(t *testing.T) {
	launchedAt := time.Now().Add(-2 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusLoading},
		Now:          time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("action.Kind = %d, want ActionNone (%d) — instance still within timeout", action.Kind, ActionNone)
	}
}

func TestCheckInstance_LoadingStatusUsesCreatedAtFallback(t *testing.T) {
	createdAt := time.Now().Add(-6 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			CreatedAt:          createdAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusLoading},
		Now:          time.Now(),
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%d)", action.Kind, ActionEmptyStatusTimeout)
	}
}

// TestCheckInstance_NoAgentReadyDoesNotKill verifies the post-refactor
// behavior: when an instance has never reached agent_ready and the
// provider list is unavailable, the missing-from-list 25m watchdog is
// no longer the kill path. Such instances are now caught by the
// bootstrap_timeout (rule 5) instead. Vast's list-absence is too
// unreliable to use as a kill signal on its own (it produced 25-minute
// false-kill windows on healthy rentals).
func TestCheckInstance_NoAgentReadyDoesNotKill(t *testing.T) {
	launchedAt := time.Now().Add(-26 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		// Probe landed: this test is about provider-API
		// flakiness, not dud-Vast. Without the probe flag set, the
		// dud watchdog would also fire here.
		OnStartProbePresent: true,
		ProviderErr:         fmt.Errorf("provider API timeout"),
		JobState:            JobState{},
		Now:                 time.Now(),
	})
	if action.Kind == ActionEmptyStatusTimeout {
		t.Fatalf("provider absence alone should no longer kill; got ActionEmptyStatusTimeout")
	}
}

func TestCheckInstance_ProviderStatusUnavailableWaitsBeforeTimeout(t *testing.T) {
	launchedAt := time.Now().Add(-7 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderErr: fmt.Errorf("provider instance test-123 missing from batch list"),
		JobState:    JobState{},
		Now:         time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("action.Kind = %d, want ActionNone (%d)", action.Kind, ActionNone)
	}
}

// TestCheckInstance_StaleAgentHeartbeatRequiresProbe verifies that the pure
// decision layer only displays heartbeat staleness. The reconciler performs
// the SSH probe and evidence/hysteresis checks before it may terminate.
func TestCheckInstance_StaleAgentHeartbeatRequiresProbe(t *testing.T) {
	// Agent is past the early-life window so the steady-state threshold
	// applies; heartbeat age exceeds it.
	launchedAt := time.Now().Add(-30 * time.Minute).Unix()
	agentReady := time.Now().Add(-25 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			AgentReadyAtUnix:   &agentReady,
			ProviderInstanceID: "test-123",
		},
		// Provider liveness cannot prove the agent is dead, and heartbeat
		// silence can be an R2 path failure rather than a workload failure.
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase: "running:531",
		HeartbeatAge:  heartbeatStaleThreshold + time.Minute,
		JobState:      JobState{HasStartedJob: true},
		Now:           time.Now(),
	})
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %d, want ActionDisplayOnly (%d) — stale heartbeat requires a probe", action.Kind, ActionDisplayOnly)
	}
	if action.DestroyProvider || action.ResetJobs || action.TerminalStatus != "" {
		t.Fatalf("stale heartbeat display action is destructive: %+v", action)
	}
}

// TestCheckInstance_DudProvider_KillsWhenNoProbeAfterTimeout verifies the
// dud-provider watchdog: status=running for ≥dudVastTimeout with no
// OnStart probe in R2 means the container never started, even though
// the provider says it is. The OnStart probe arrival distribution is bimodal
// (within ~60s OR never), so the timeout doesn't false-kill slow-but-
// progressing launches; it cuts a binary host-level failure short
// well below the adaptive bootstrap deadline (often 90+ min).
func TestCheckInstance_DudProvider_KillsWhenNoProbeAfterTimeout(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-dudVastTimeout - time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-dud",
		},
		ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent: false,
		Now:                 now,
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%q)", action.Kind, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "dud provider") {
		t.Errorf("StallMessage = %q, want it to mention 'dud provider'", action.StallMessage)
	}
	if !action.ResetJobs {
		t.Error("ResetJobs should be true so orphaned jobs requeue")
	}
}

// TestCheckInstance_DudProvider_QuietBeforeTimeout: pre-timeout window
// with no probe yet should leave the launch alone.
func TestCheckInstance_DudProvider_QuietBeforeTimeout(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-dudVastTimeout / 2).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-young",
		},
		ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent: false,
		Now:                 now,
	})
	if action.Kind == ActionEmptyStatusTimeout && strings.Contains(action.StallMessage, "dud provider") {
		t.Fatalf("dud watchdog fired early: %q", action.StallMessage)
	}
}

// TestCheckInstance_DudProvider_QuietWhenProbeLanded verifies the probe-
// present case bypasses the watchdog: OnStart did execute and we
// trust the bootstrap-deadline machinery for any later stall.
func TestCheckInstance_DudProvider_QuietWhenProbeLanded(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-pulled",
		},
		ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent: true,
		Now:                 now,
	})
	if action.Kind == ActionEmptyStatusTimeout && strings.Contains(action.StallMessage, "dud provider") {
		t.Fatalf("dud watchdog fired despite probe present: %q", action.StallMessage)
	}
}

func TestCheckInstance_DudProvider_QuietWhenHeartbeatTimestampIsCurrent(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	action := NewReconciler().CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-heartbeat",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning},
		Heartbeat:    &HeartbeatSample{Ts: now.Unix()},
		HeartbeatAge: 0,
		Now:          now,
	})

	if action.Kind == ActionEmptyStatusTimeout && strings.Contains(action.StallMessage, "dud provider") {
		t.Fatalf("dud watchdog fired despite a present current-second heartbeat: %q", action.StallMessage)
	}
}

func TestCheckInstance_DudProvider_QuietWhenBootstrapActivitySeen(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-progress",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   false,
		BootstrapActivitySeen: true,
		Now:                   now,
	})
	if action.Kind == ActionEmptyStatusTimeout && strings.Contains(action.StallMessage, "dud provider") {
		t.Fatalf("dud watchdog fired despite historical bootstrap activity: %q", action.StallMessage)
	}
}

// TestCheckInstance_OnStartFailureMarker_Terminates: a terminal OnStart
// install-failure marker (rule 4e) reaps the instance immediately rather than
// waiting the adaptive bootstrap deadline.
func TestCheckInstance_OnStartFailureMarker_Terminates(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	for _, stage := range []string{"apt-failed", "uv-failed", "rclone-failed", "rclone-missing-exit", "bootstrap-config-failed", "bootstrap-fetch-failed", "bootstrap-missing-exit"} {
		t.Run(stage, func(t *testing.T) {
			r := NewReconciler()
			action := r.CheckInstance(CheckInstanceParams{
				CI: &db.Launch{
					ID:                 1,
					Status:             db.LaunchStatusRunning,
					LaunchedAt:         &launchedAt,
					ProviderInstanceID: "test-onstart-failed",
				},
				ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
				OnStartProbePresent: true,
				OnStartStage:        stage,
				Now:                 now,
			})
			if action.Kind != ActionBootstrapStalled {
				t.Fatalf("action.Kind = %d, want ActionBootstrapStalled (%q)", action.Kind, action.StallMessage)
			}
			if !strings.Contains(action.StallMessage, "OnStart failed at "+stage) {
				t.Errorf("StallMessage = %q, want it to mention OnStart failure at %q", action.StallMessage, stage)
			}
			if !action.ResetJobs || !action.DestroyProvider {
				t.Errorf("want ResetJobs and DestroyProvider so orphaned jobs requeue on a fresh offer")
			}
			if action.TerminationReason != db.TerminationReasonInfraFailure {
				t.Errorf("TerminationReason = %q, want infra failure", action.TerminationReason)
			}
		})
	}
}

func TestCheckInstance_OnStartFailureRequiresConfirmedNoBootstrapActivity(t *testing.T) {
	now := time.Now()
	launched := now.Add(-time.Minute).Unix()
	for _, tc := range []struct {
		name    string
		observe func(*CheckInstanceParams)
	}{
		{"heartbeat unknown", func(p *CheckInstanceParams) { p.HeartbeatUnknown = true }},
		{"instance phase unknown", func(p *CheckInstanceParams) { p.InstancePhaseUnknown = true }},
		{"bootstrap stage unknown", func(p *CheckInstanceParams) { p.BootstrapStageUnknown = true }},
		{"bootstrap activity observed", func(p *CheckInstanceParams) { p.BootstrapActivitySeen = true }},
		{"heartbeat observed", func(p *CheckInstanceParams) { p.HeartbeatAge = time.Second }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := CheckInstanceParams{
				CI:                  &db.Launch{ID: 1, Status: db.LaunchStatusRunning, LaunchedAt: &launched, ProviderInstanceID: "test-onstart-progress"},
				ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
				OnStartProbePresent: true,
				OnStartStage:        "uv-failed",
				Now:                 now,
			}
			tc.observe(&p)
			action := NewReconciler().CheckInstance(p)
			if action.DestroyProvider || action.ResetJobs {
				t.Fatalf("OnStart marker destroyed/requeued work without confirmed absence of bootstrap activity: %+v", action)
			}
		})
	}
}

// TestCheckInstance_OnStartStall_Terminates: an in-progress OnStart stage
// frozen past onStartStallTimeout (rule 4f) — the wi4102 incident: the probe
// landed, apt hung, bootstrap.sh never ran — is reaped without waiting the
// full adaptive deadline.
func TestCheckInstance_OnStartStall_Terminates(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	stageAt := now.Add(-onStartStallTimeout - time.Minute)
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-onstart-hung",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "apt-installing",
		OnStartStageChangedAt: &stageAt,
		Now:                   now,
	})
	if action.Kind != ActionBootstrapStalled {
		t.Fatalf("action.Kind = %d, want ActionBootstrapStalled (%q)", action.Kind, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "OnStart stalled at apt-installing") {
		t.Errorf("StallMessage = %q, want it to mention the stalled OnStart stage", action.StallMessage)
	}
	if !action.ResetJobs || !action.DestroyProvider {
		t.Errorf("want ResetJobs and DestroyProvider so orphaned jobs requeue on a fresh offer")
	}
}

// TestCheckInstance_OnStartStall_NotYetStalled: an in-progress stage that is
// still advancing (changed recently) must not trip rule 4f.
func TestCheckInstance_OnStartStall_NotYetStalled(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	stageAt := now.Add(-onStartStallTimeout / 2)
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-onstart-progressing",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "rclone-installing",
		OnStartStageChangedAt: &stageAt,
		Now:                   now,
	})
	if strings.Contains(action.StallMessage, "OnStart") {
		t.Fatalf("OnStart watchdog fired while the stage was still advancing: %q", action.StallMessage)
	}
}

// TestCheckInstance_OnStartRestartLoop_Terminates: the wi5105 incident — a
// RunPod OnStart that re-runs from the top on each failure keeps the stage
// marker perpetually fresh, so rule 4f (per-stage stall) never fires. Rule 4g
// anchors on FirstOnStartProbeSeenUnix (set-once) and reaps the looping
// instance regardless of marker churn.
func TestCheckInstance_OnStartRestartLoop_Terminates(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-40 * time.Minute).Unix()
	firstProbe := now.Add(-onStartTotalActiveTimeout - time.Minute).Unix()
	// Marker looks fresh (well under onStartStallTimeout) — the loop just
	// rewrote it — so rule 4f must NOT be what fires here.
	stageAt := now.Add(-30 * time.Second)
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                        1,
			Status:                    db.LaunchStatusLaunching,
			LaunchedAt:                &launchedAt,
			FirstOnStartProbeSeenUnix: &firstProbe,
			ProviderInstanceID:        "test-onstart-loop",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "onstart-deps-ready",
		OnStartStageChangedAt: &stageAt,
		Now:                   now,
	})
	if action.Kind != ActionBootstrapStalled {
		t.Fatalf("action.Kind = %d, want ActionBootstrapStalled (%q)", action.Kind, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "OnStart active") {
		t.Errorf("StallMessage = %q, want it to mention total OnStart-active time", action.StallMessage)
	}
	if !action.ResetJobs || !action.DestroyProvider {
		t.Errorf("want ResetJobs and DestroyProvider so orphaned jobs requeue on a fresh offer")
	}
	if action.TerminationReason != db.TerminationReasonInfraFailure {
		t.Errorf("TerminationReason = %q, want infra failure", action.TerminationReason)
	}
}

// TestCheckInstance_OnStartTotalCap_NotYetExceeded: a fresh, genuinely
// progressing OnStart (probe seen recently, marker advancing) must not trip
// rule 4g — the cap sits well above onStartStallTimeout so slow-but-healthy
// setup is not clipped.
func TestCheckInstance_OnStartTotalCap_NotYetExceeded(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-6 * time.Minute).Unix()
	firstProbe := now.Add(-5 * time.Minute).Unix()
	stageAt := now.Add(-30 * time.Second)
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                        1,
			Status:                    db.LaunchStatusLaunching,
			LaunchedAt:                &launchedAt,
			FirstOnStartProbeSeenUnix: &firstProbe,
			ProviderInstanceID:        "test-onstart-young",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "rclone-installing",
		OnStartStageChangedAt: &stageAt,
		Now:                   now,
	})
	if strings.Contains(action.StallMessage, "OnStart") {
		t.Fatalf("OnStart watchdog fired on a young, progressing OnStart: %q", action.StallMessage)
	}
}

// TestCheckInstance_OnStartStall_QuietOnceBootstrapStarted: once bootstrap.sh
// has written a stage, the bootstrap-deadline machinery (rules 5/5a) owns the
// adjudication — the OnStart rules must stand down even if a stale OnStart
// marker lingers.
func TestCheckInstance_OnStartStall_QuietOnceBootstrapStarted(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	stageAt := now.Add(-onStartStallTimeout - time.Minute)
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-onstart-handed-off",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "apt-installing",
		OnStartStageChangedAt: &stageAt,
		BootstrapStage:        "agent_installing",
		Now:                   now,
	})
	if strings.Contains(action.StallMessage, "OnStart") {
		t.Fatalf("OnStart watchdog fired after bootstrap.sh took over: %q", action.StallMessage)
	}
}

// TestEffectiveHeartbeatStaleThreshold_EarlyLifeIsLenient locks in
// the lenient threshold during the first heartbeatEarlyLifeWindow
// after agent_ready_at — a window calibrated to cover the
// memory-intensive uv-sync + HF-download burst right after the
// agent pulls its first job. Once past that window, threshold
// tightens to the steady-state value where the sidecar should
// heartbeat reliably.
func TestEffectiveHeartbeatStaleThreshold_EarlyLifeIsLenient(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name     string
		readyAge time.Duration
		readyAt  *int64
		want     time.Duration
	}{
		{"no agent_ready_at", 0, nil, heartbeatStaleThreshold},
		{"early-life: just reached ready", 30 * time.Second, nil, heartbeatStaleThresholdEarlyLife},
		{"early-life: at boundary", heartbeatEarlyLifeWindow - time.Second, nil, heartbeatStaleThresholdEarlyLife},
		{"steady-state: past window", heartbeatEarlyLifeWindow + time.Minute, nil, heartbeatStaleThreshold},
		{"steady-state: long-running", time.Hour, nil, heartbeatStaleThreshold},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var ready *int64
			if tc.readyAge > 0 {
				ts := now.Add(-tc.readyAge).Unix()
				ready = &ts
			} else {
				ready = tc.readyAt
			}
			got := effectiveHeartbeatStaleThreshold(ready, now)
			if got != tc.want {
				t.Fatalf("readyAge=%s threshold=%s, want %s", tc.readyAge, got, tc.want)
			}
		})
	}
}

// TestJobStartedOnInstance_EndTimeAloneNotSufficient locks in that
// jobStartedOnInstance does NOT treat end_time alone as evidence of
// execution. The supersede paths (tryPlaceOntoExistingInstances on
// dep-blocked or producer-missing jobs) stamp end_time on canceled
// attempts that the agent never saw; if those counted as "started",
// HasStartedJob would silence the bootstrap-stall and idle-after-ready
// watchdogs forever. wi2349 hit this with 360+ canceled-with-end_time
// attempts on wj1756 — instance ran 95 min past its 1h32m bootstrap
// deadline without rule 5 firing.
func TestJobStartedOnInstance_EndTimeAloneNotSufficient(t *testing.T) {
	end := int64(1000)
	canceled := &db.Job{ID: 1, StartTime: 0, EndTime: &end}
	if jobStartedOnInstance(canceled) {
		t.Fatal("end_time set without start_time must not signal a run; that is how supersede chains thrash")
	}
	started := &db.Job{ID: 2, StartTime: 100, EndTime: &end}
	if !jobStartedOnInstance(started) {
		t.Fatal("start_time set must signal a run")
	}
	queued := &db.Job{ID: 3}
	if jobStartedOnInstance(queued) {
		t.Fatal("a queued job with no times must not signal a run")
	}
}

// TestCheckInstance_LaunchingPhaseTimeout verifies that an instance stuck
// in `launching` (provider never reported status=running, so no
// BootstrapOrigin) is killed once launchingPhaseTimeout elapses since
// CreatedAt — and not before. Calibration: ~1500 historical launches
// show pre-running provisioning is fast-or-never, with observed max
// 6.2 min and p99 ≤ 2 min, so 12 min has ~2× margin over the worst
// recorded case.
func TestCheckInstance_LaunchingPhaseTimeout(t *testing.T) {
	now := time.Now()
	cases := []struct {
		name       string
		age        time.Duration
		expectKill bool
	}{
		{"under threshold", launchingPhaseTimeout - time.Minute, false},
		{"at threshold", launchingPhaseTimeout, true},
		{"over threshold", launchingPhaseTimeout + 5*time.Minute, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			created := now.Add(-tc.age).Unix()
			r := NewReconciler()
			action := r.CheckInstance(CheckInstanceParams{
				CI: &db.Launch{
					ID:                 1,
					Status:             db.LaunchStatusLaunching,
					CreatedAt:          created,
					ProviderInstanceID: "test-123",
				},
				// ProviderInst nil simulates the real failure mode wi2350
				// hit: Vast neither in the batch list nor returning a
				// ShowInstance hit. With a non-nil ProviderInst the
				// empty-status rule 4 fires first.
				ProviderInst: nil,
				Now:          now,
			})
			killed := action.Kind == ActionEmptyStatusTimeout && strings.Contains(action.StallMessage, "launching phase exceeded")
			if killed != tc.expectKill {
				t.Fatalf("age=%s killed_by_4c=%v, want killed_by_4c=%v (action=%d, msg=%q)",
					tc.age, killed, tc.expectKill, action.Kind, action.StallMessage)
			}
		})
	}
}

// TestCheckInstance_LaunchingPhaseTimeoutInertOnceRunning verifies that
// rule 4c is inert once the provider has reported status=running
// (LaunchedAt is stamped, BootstrapOrigin is non-nil) — the adaptive
// bootstrap watchdog should take over from there.
func TestCheckInstance_LaunchingPhaseTimeoutInertOnceRunning(t *testing.T) {
	now := time.Now()
	created := now.Add(-30 * time.Minute).Unix()
	launchedAt := now.Add(-29 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusLaunching,
			CreatedAt:          created,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning},
		Now:          now,
	})
	if action.Kind == ActionEmptyStatusTimeout && strings.Contains(action.StallMessage, "launching phase exceeded") {
		t.Fatalf("rule 4c should not fire once LaunchedAt is set (BootstrapOrigin non-nil); got: %q", action.StallMessage)
	}
}

// TestCheckInstance_StaleHeartbeatYieldsToPaused verifies that the
// stale-heartbeat watchdog defers to the paused-provider rule: a
// paused container stops writing heartbeats, so without this carve-out
// rule 4a would always fire first and we'd destroy paused-but-
// recoverable instances.
func TestCheckInstance_StaleHeartbeatYieldsToPaused(t *testing.T) {
	launchedAt := time.Now().Add(-30 * time.Minute).Unix()
	agentReady := time.Now().Add(-25 * time.Minute).Unix()
	for _, status := range []string{cloud.ProviderStatusStopped, cloud.ProviderStatusOffline} {
		t.Run(status, func(t *testing.T) {
			r := NewReconciler()
			action := r.CheckInstance(CheckInstanceParams{
				CI: &db.Launch{
					ID:                 1,
					Status:             db.LaunchStatusRunning,
					LaunchedAt:         &launchedAt,
					AgentReadyAtUnix:   &agentReady,
					CreatedAt:          launchedAt,
					ProviderInstanceID: "test-123",
				},
				ProviderInst:  &cloud.Instance{Status: status},
				HeartbeatAge:  10 * time.Minute,
				JobState:      JobState{HasStartedJob: true},
				PauseTolerant: true,
				Now:           time.Now(),
			})
			if action.Kind == ActionEmptyStatusTimeout {
				t.Fatalf("provider status %q with stale heartbeat: rule 4a fired (terminating) instead of yielding to rule 4a-pause", status)
			}
			if action.Kind != ActionPause {
				t.Fatalf("provider status %q: action.Kind = %d, want ActionPause", status, action.Kind)
			}
		})
	}
}

// TestCheckInstance_FreshHeartbeatLeavesAlone verifies that a fresh
// heartbeat keeps the instance running even if the provider list is
// noisy.
func TestCheckInstance_FreshHeartbeatLeavesAlone(t *testing.T) {
	launchedAt := time.Now().Add(-26 * time.Minute).Unix()
	agentReady := time.Now().Add(-25 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			AgentReadyAtUnix:   &agentReady,
			ProviderInstanceID: "test-123",
		},
		ProviderErr:   fmt.Errorf("provider instance test-123 missing from batch list"),
		InstancePhase: "running:531",
		HeartbeatAge:  30 * time.Second,
		JobState:      JobState{HasStartedJob: true},
		Now:           time.Now(),
	})
	if action.Kind == ActionEmptyStatusTimeout {
		t.Fatalf("fresh heartbeat should keep instance alive even if provider list misses it")
	}
}

func TestCheckInstance_PauseTolerant_RecentPause_Pause(t *testing.T) {
	// Running launch whose provider instance just transitioned to stopped:
	// flip the launch to paused.
	r := NewReconciler()
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
			CreatedAt:          launchedAt,
			LaunchedAt:         &launchedAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusStopped},
		PauseTolerant: true,
		Now:           now,
	})
	if action.Kind != ActionPause {
		t.Fatalf("action.Kind = %d, want ActionPause (%d)", action.Kind, ActionPause)
	}
}

func TestCheckInstance_AlreadyPaused_DisplayOnly(t *testing.T) {
	// Launch already in paused state, provider still stopped: keep paused, no
	// repeated DB writes.
	r := NewReconciler()
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusPaused,
			ProviderInstanceID: "test-123",
			CreatedAt:          launchedAt,
			LaunchedAt:         &launchedAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusStopped},
		PauseTolerant: true,
		Now:           now,
	})
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %d, want ActionDisplayOnly (%d)", action.Kind, ActionDisplayOnly)
	}
}

func TestCheckInstance_PausedLaunchResumed(t *testing.T) {
	// Launch is paused, provider now reports running again: emit ActionResume.
	r := NewReconciler()
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusPaused,
			ProviderInstanceID: "test-123",
			CreatedAt:          launchedAt,
			LaunchedAt:         &launchedAt,
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning},
		Now:          now,
	})
	if action.Kind != ActionResume {
		t.Fatalf("action.Kind = %d, want ActionResume (%d)", action.Kind, ActionResume)
	}
}

func TestCheckInstance_PauseTolerant_StalePause_Preempted(t *testing.T) {
	// Interruptible instance paused past stalePauseTimeout: should be terminated
	// with TerminationReasonPreempted and jobs reset for relaunch.
	r := NewReconciler()
	now := time.Now()
	launchedAt := now.Add(-7 * time.Hour).Unix()
	agentReadyAt := now.Add(-6*time.Hour - 55*time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
			CreatedAt:          launchedAt,
			LaunchedAt:         &launchedAt,
			AgentReadyAtUnix:   &agentReadyAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusStopped},
		PauseTolerant: true,
		Now:           now,
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%d)", action.Kind, ActionEmptyStatusTimeout)
	}
	if action.TerminationReason != db.TerminationReasonPreempted {
		t.Errorf("TerminationReason = %q, want %q", action.TerminationReason, db.TerminationReasonPreempted)
	}
	if action.AttemptOutcome != db.AttemptOutcomePreempted {
		t.Errorf("AttemptOutcome = %q, want %q", action.AttemptOutcome, db.AttemptOutcomePreempted)
	}
	if !action.ResetJobs {
		t.Error("expected ResetJobs=true so relaunch picks a fresh offer")
	}
	if !action.DestroyProvider {
		t.Error("expected DestroyProvider=true")
	}
}

func TestCheckInstance_PauseTolerant_RecentPauseUsesStatusTransition(t *testing.T) {
	r := NewReconciler()
	now := time.Now()
	launchedAt := now.Add(-7 * time.Hour).Unix()
	lastChange := now.Add(-10 * time.Minute)
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
			CreatedAt:          launchedAt,
			LaunchedAt:         &launchedAt,
		},
		ProviderInst:               &cloud.Instance{Status: cloud.ProviderStatusStopped},
		PauseTolerant:              true,
		LastProviderStatusChangeAt: &lastChange,
		Now:                        now,
	})
	if action.Kind != ActionPause {
		t.Fatalf("action.Kind = %d, want ActionPause (%d)", action.Kind, ActionPause)
	}
}

func TestCheckInstance_IntendedStatusStopped(t *testing.T) {
	// Provider allocated but intended_status is "stopped" while actual_status is "created".
	// isProviderTerminal should detect this immediately via intended_status check.
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1, // disable hysteresis
	}
	ci := &db.Launch{
		ID:                 1,
		Status:             db.LaunchStatusRunning,
		Provider:           "vastai",
		ProviderInstanceID: "test-123",
		MachineID:          "49863",
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI:           ci,
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusCreated, IntendedStatus: cloud.ProviderStatusStopped, StatusMsg: "host failure"},
		Now:          time.Now(),
	})
	if action.Kind != ActionProviderDead {
		t.Fatalf("action.Kind = %d, want ActionProviderDead (%d)", action.Kind, ActionProviderDead)
	}
	if !action.ResetJobs {
		t.Error("expected ResetJobs to be true for dead instance")
	}
	// The termination detail and the oplog event must say why "created"
	// counted as terminal.
	if !strings.Contains(action.StallMessage, `provider status=created intended=stopped msg="host failure"`) {
		t.Errorf("StallMessage missing provider intended status/message: %s", action.StallMessage)
	}
	event := formatActionDetail(ci, action)
	for _, want := range []string{"action=provider_dead", "provider=vastai", "provider_instance_id=test-123", "machine_id=49863", `intended="stopped"`, `status_msg="host failure"`} {
		if !strings.Contains(event, want) {
			t.Errorf("oplog detail missing %q\nfull: %s", want, event)
		}
	}
}

func TestCheckInstance_IntendedStatusStoppedButRunning(t *testing.T) {
	// If Status is "running", IntendedStatus "stopped" should NOT trigger
	// provider-terminal — the instance is still alive and the stop hasn't taken effect.
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning, IntendedStatus: cloud.ProviderStatusStopped},
		JobState:     JobState{HasStartedJob: true},
		Now:          time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("action.Kind = %d, want ActionNone (%d) — running overrides intended stop", action.Kind, ActionNone)
	}
}

func TestCheckInstance_HeartbeatStale_DisplayOnly(t *testing.T) {
	r := NewReconciler()
	// LatestJobEnd is recent (< 2 min ago), so step 6 (self-destruct) defers;
	// instead the stale heartbeat warning fires.
	recentEnd := time.Now().Add(-30 * time.Second).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning},
		HeartbeatAge: heartbeatStaleThreshold + time.Minute,
		JobState:     JobState{HasStartedJob: true, AllJobsTerminal: true, LatestJobEnd: recentEnd},
		Now:          time.Now(),
	})
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %d, want ActionDisplayOnly (%d)", action.Kind, ActionDisplayOnly)
	}
	if action.StallMessage == "" {
		t.Error("StallMessage should be non-empty for stale heartbeat")
	}
}

func TestCheckInstance_SetupStall_Terminate(t *testing.T) {
	launchedAt := time.Now().Add(-50 * time.Minute).Unix()
	phaseStart := time.Now().Add(-46 * time.Minute)
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:  "setup:459",
		PhaseChangedAt: &phaseStart,
		JobState:       JobState{HasStartedJob: true},
		Now:            time.Now(),
	})
	if action.Kind != ActionSetupStalled {
		t.Fatalf("action.Kind = %d, want ActionSetupStalled (%d)", action.Kind, ActionSetupStalled)
	}
	if action.TerminalStatus != db.LaunchStatusFailed {
		t.Errorf("TerminalStatus = %q, want %q", action.TerminalStatus, db.LaunchStatusFailed)
	}
	if !action.ResetJobs {
		t.Error("ResetJobs should be true")
	}
}

func TestCheckInstance_SetupStall_Warn(t *testing.T) {
	launchedAt := time.Now().Add(-35 * time.Minute).Unix()
	phaseStart := time.Now().Add(-30 * time.Minute)
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:  "setup:459",
		PhaseChangedAt: &phaseStart,
		JobState:       JobState{HasStartedJob: true},
		Now:            time.Now(),
	})
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %d, want ActionDisplayOnly (%d)", action.Kind, ActionDisplayOnly)
	}
	if action.StallMessage == "" {
		t.Error("StallMessage should be non-empty")
	}
}

func TestCheckInstance_SetupStall_ToleratesLongQuietInstall(t *testing.T) {
	launchedAt := time.Now().Add(-30 * time.Minute).Unix()
	phaseStart := time.Now().Add(-26 * time.Minute)
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:  "setup:459",
		PhaseChangedAt: &phaseStart,
		JobState:       JobState{HasStartedJob: true},
		Now:            time.Now(),
	})
	if action.Kind == ActionSetupStalled {
		t.Fatal("26 minute setup phase should not be terminated by default")
	}
}

func TestCheckInstance_SetupStall_UnderThreshold(t *testing.T) {
	launchedAt := time.Now().Add(-12 * time.Minute).Unix()
	phaseStart := time.Now().Add(-10 * time.Minute)
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:  "setup:459",
		PhaseChangedAt: &phaseStart,
		JobState:       JobState{HasStartedJob: true},
		Now:            time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("action.Kind = %d, want ActionNone (%d)", action.Kind, ActionNone)
	}
}

func TestCheckInstance_SetupStall_NonSetupPhase(t *testing.T) {
	launchedAt := time.Now().Add(-30 * time.Minute).Unix()
	phaseStart := time.Now().Add(-26 * time.Minute)
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:  "running:459",
		PhaseChangedAt: &phaseStart,
		JobState:       JobState{HasStartedJob: true},
		Now:            time.Now(),
	})
	// Running/uploading phases should NOT trigger setup stall
	if action.Kind == ActionSetupStalled {
		t.Fatalf("action.Kind = ActionSetupStalled, but non-setup phase should not trigger stall")
	}
}

// TestCheckInstance_SetupStall_NilPhaseChangedAt_DoesNotTerminate is the
// regression test for wi7023: launch age is not setup age, so an unknown setup
// start cannot support a destructive phase-stall decision.
func TestCheckInstance_SetupStall_NilPhaseChangedAt_DoesNotTerminate(t *testing.T) {
	launchedAt := time.Now().Add(-50 * time.Minute).Unix()
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase: "setup:459",
		// PhaseChangedAt is nil: launch time must not substitute for setup start.
		JobState: JobState{HasStartedJob: true},
		Now:      time.Now(),
	})
	if action.Kind == ActionSetupStalled {
		t.Fatal("unknown setup start must not trigger destructive setup-stall handling")
	}
}

func TestCheckInstance_SetupStall_StaleR2SetupButDBRunning_DoesNotTerminate(t *testing.T) {
	launchedAt := time.Now().Add(-3 * time.Hour).Unix()
	phaseStart := time.Now().Add(-3 * time.Hour)
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:  "running:1189", // reconciled phase from DB authority
		PhaseChangedAt: &phaseStart,
		JobState:       JobState{HasStartedJob: true},
		Now:            time.Now(),
	})
	if action.Kind == ActionSetupStalled {
		t.Fatalf("action.Kind = ActionSetupStalled, want non-setup behavior")
	}
}

func TestCheckInstance_SetupStall_QueuedJobNoPhaseChangedAt_DoesNotTerminate(t *testing.T) {
	launchedAt := time.Now().Add(-50 * time.Minute).Unix()
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase: "setup:1189",
		// PhaseChangedAt intentionally missing; queued state supplies no timing evidence.
		JobState: JobState{HasStartedJob: false},
		Now:      time.Now(),
	})
	if action.Kind == ActionSetupStalled {
		t.Fatal("unknown setup start must not trigger destructive setup-stall handling")
	}
}

func TestCheckInstance_SetupStall_CustomSurvival(t *testing.T) {
	launchedAt := time.Now().Add(-12 * time.Minute).Unix()
	phaseStart := time.Now().Add(-8 * time.Minute)
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	// Custom survival with very short thresholds
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:  "setup:459",
		PhaseChangedAt: &phaseStart,
		SetupSurvival: &db.SetupSurvival{
			SampleSize: 50,
			Warn:       db.LearnedThreshold(5 * time.Minute),
			Terminate:  db.LearnedThreshold(7 * time.Minute),
		},
		JobState: JobState{HasStartedJob: true},
		Now:      time.Now(),
	})
	if action.Kind != ActionSetupStalled {
		t.Fatalf("action.Kind = %d, want ActionSetupStalled (%d) with custom survival thresholds", action.Kind, ActionSetupStalled)
	}
}

func TestCheckInstance_StaleStructuredProgressDoesNotTerminate(t *testing.T) {
	// Progress parsing is a scrape of an output convention, so an unrecognized
	// format is indistinguishable from a stalled task. It must never terminate
	// an instance. See docs/decisions/0025-progress-parsing-never-terminates-an-instance.md.
	launchedAt := time.Now().Add(-90 * time.Minute).Unix()
	progressChangedAt := time.Now().Add(-65 * time.Minute)
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:         &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:        "running:531",
		HeartbeatAge:         30 * time.Second,
		JobProgressID:        531,
		JobProgressPct:       25,
		JobProgressChangedAt: &progressChangedAt,
		JobState:             JobState{HasStartedJob: true},
		Now:                  time.Now(),
	})
	if action.Kind == ActionRunningStalled {
		t.Fatalf("stale structured progress terminated the instance: %+v", action)
	}
	if action.DestroyProvider {
		t.Fatalf("stale structured progress destroyed the provider instance: %+v", action)
	}
}

func TestExecuteAction_RunningStallFailsJobWithoutRequeue(t *testing.T) {
	database := setupTestDB(t)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "provider-running-stall"); err != nil {
		t.Fatalf("SetLaunchProviderID: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "echo test", "test")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}
	if err := db.UpdateStartTime(database, jobID, time.Now().Add(-time.Hour).Unix()); err != nil {
		t.Fatalf("UpdateStartTime: %v", err)
	}

	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("GetLaunch: %v", err)
	}
	action := InstanceAction{
		Kind:              ActionRunningStalled,
		TerminalStatus:    db.LaunchStatusFailed,
		TerminationReason: db.TerminationReasonJobFailure,
		StallMessage:      "campaign agent exited while instance was still running — terminating instance",
		DestroyProvider:   true,
		AttemptOutcome:    db.AttemptOutcomeFailed,
	}
	reconciled, terminated := ExecuteAction(context.Background(), database, &cloud.MockClient{ProviderVal: cloud.ProviderVastai}, launch, action)
	if !reconciled || !terminated {
		t.Fatalf("ExecuteAction = (%v, %v), want (true, true)", reconciled, terminated)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Status != db.StatusFailed {
		t.Fatalf("job status = %q, want %q", job.Status, db.StatusFailed)
	}
	if job.LaunchID == nil || *job.LaunchID != instanceID {
		t.Fatalf("job launch = %v, want failed launch %d", job.LaunchID, instanceID)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatalf("ListAttempts: %v", err)
	}
	if len(attempts) != 1 {
		t.Fatalf("attempt count = %d, want 1", len(attempts))
	}
	if attempts[0].CloudOutcome != db.AttemptOutcomeFailed {
		t.Fatalf("attempt outcome = %q, want %q", attempts[0].CloudOutcome, db.AttemptOutcomeFailed)
	}
}

func TestCheckInstance_ProviderUnknownDefersEveryDestructiveLivenessAction(t *testing.T) {
	kinds := []InstanceActionKind{
		ActionEmptyStatusTimeout,
		ActionBootstrapStalled,
		ActionSetupStalled,
		ActionRunningStalled,
		ActionIdleAfterReadyTimeout,
		ActionTerminalLivePhase,
		ActionStaleHeartbeat,
	}
	providerErr := errors.New("provider status unavailable")
	for _, kind := range kinds {
		t.Run(fmt.Sprint(kind), func(t *testing.T) {
			params := CheckInstanceParams{
				CI:                       &db.Launch{InstanceType: cloud.InstanceTypeInterruptible},
				ProviderErr:              providerErr,
				ProviderStatusUnknownFor: time.Hour,
			}
			if !isDestructiveLivenessAction(kind) {
				t.Fatalf("kind %v missing from destructive liveness policy", kind)
			}
			deferred, ok := deferTerminationForUnknownStatus(params, "test watchdog")
			if !ok || deferred.Kind != ActionDisplayOnly {
				t.Fatalf("kind %v deferral = (%+v, %v), want display-only", kind, deferred, ok)
			}

			params.CI.InstanceType = cloud.InstanceTypeOnDemand
			if _, ok := deferTerminationForUnknownStatus(params, "test watchdog"); ok {
				t.Fatalf("kind %v deferred for on-demand launch", kind)
			}
			params.CI.InstanceType = cloud.InstanceTypeInterruptible
			params.ProviderStatusUnknownFor = stalePauseTimeout
			if _, ok := deferTerminationForUnknownStatus(params, "test watchdog"); ok {
				t.Fatalf("kind %v deferred after bounded unknown window", kind)
			}
		})
	}

	for _, kind := range []InstanceActionKind{ActionTerminationIntent, ActionProviderDead, ActionSelfDestructFailed, ActionGraceExpired, ActionDonorComplete} {
		if isDestructiveLivenessAction(kind) {
			t.Fatalf("positive/non-liveness action %v incorrectly classified as liveness-derived", kind)
		}
	}
}

func TestCheckInstance_ProviderUnknownDefersSetupStallUntilBound(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-2 * time.Hour).Unix()
	phaseChangedAt := now.Add(-90 * time.Minute)
	providerErr := errors.New("provider status unavailable")
	params := CheckInstanceParams{
		CI: &db.Launch{
			ID:           1,
			Status:       db.LaunchStatusRunning,
			InstanceType: cloud.InstanceTypeInterruptible,
			LaunchedAt:   &launchedAt,
		},
		ProviderErr:              providerErr,
		ProviderStatusUnknownFor: time.Hour,
		InstancePhase:            "setup:531",
		PhaseChangedAt:           &phaseChangedAt,
		JobState:                 JobState{HasStartedJob: true},
		Now:                      now,
	}
	if action := NewReconciler().CheckInstance(params); action.Kind != ActionDisplayOnly {
		t.Fatalf("interruptible action = %+v, want bounded display-only deferral", action)
	}

	params.CI.InstanceType = cloud.InstanceTypeOnDemand
	if action := NewReconciler().CheckInstance(params); action.Kind != ActionSetupStalled {
		t.Fatalf("on-demand action = %+v, want setup-stalled adjudication", action)
	}

	params.CI.InstanceType = cloud.InstanceTypeInterruptible
	params.ProviderStatusUnknownFor = stalePauseTimeout
	if action := NewReconciler().CheckInstance(params); action.Kind != ActionSetupStalled {
		t.Fatalf("bounded interruptible action = %+v, want setup-stalled adjudication", action)
	}
}

func TestCheckInstance_RunningStall_NoStructuredProgressNoAction(t *testing.T) {
	launchedAt := time.Now().Add(-60 * time.Minute).Unix()
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase: "running:531",
		HeartbeatAge:  65 * time.Minute,
		JobState:      JobState{HasStartedJob: true},
		Now:           time.Now(),
	})
	if action.Kind == ActionRunningStalled {
		t.Fatal("activity/liveness evidence alone must not trigger a task-progress stall")
	}
}

func TestCheckInstance_RunningStall_FreshStructuredProgressNoAction(t *testing.T) {
	launchedAt := time.Now().Add(-60 * time.Minute).Unix()
	progressChangedAt := time.Now().Add(-5 * time.Minute)
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:         &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:        "running:531",
		HeartbeatAge:         70 * time.Minute,
		JobProgressID:        531,
		JobProgressPct:       26,
		JobProgressChangedAt: &progressChangedAt,
		JobState:             JobState{HasStartedJob: true},
		Now:                  time.Now(),
	})
	if action.Kind == ActionRunningStalled {
		t.Fatal("should not trigger running stall when structured progress is fresh")
	}
}

func TestCheckInstance_AgentExitedHeartbeatTerminates(t *testing.T) {
	launchedAt := time.Now().Add(-10 * time.Minute).Unix()
	agentAlive := false
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase: "running:531",
		Heartbeat:     &HeartbeatSample{Ts: time.Now().Unix(), Phase: "running:531", AgentPID: 1234, AgentAlive: &agentAlive},
		HeartbeatAge:  30 * time.Second,
		JobState:      JobState{HasStartedJob: true},
		Now:           time.Now(),
	})
	if action.Kind != ActionRunningStalled {
		t.Fatalf("action.Kind = %d, want ActionRunningStalled (%d)", action.Kind, ActionRunningStalled)
	}
	if action.TerminationReason != db.TerminationReasonInfraFailure {
		t.Fatalf("termination reason = %q, want %q", action.TerminationReason, db.TerminationReasonInfraFailure)
	}
	if !action.DestroyProvider || !action.ResetJobs {
		t.Fatal("expected agent-exited heartbeat to destroy provider and reset jobs")
	}
}

func TestCheckInstance_RunningStall_RepeatedActivityWithoutProgressNoActionWhenUninstrumented(t *testing.T) {
	launchedAt := time.Now().Add(-60 * time.Minute).Unix()
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase: "running:531",
		HeartbeatAge:  0,
		JobState:      JobState{HasStartedJob: true},
		Now:           time.Now(),
	})
	if action.Kind == ActionRunningStalled {
		t.Fatal("uninstrumented jobs should remain bounded by runtime/spend limits")
	}
}

func TestCheckInstance_PauseTolerant_OfflineFlipsToPaused(t *testing.T) {
	// Vast.ai reports an interruptible instance as "offline" when it has been
	// preempted (data preserved). Treat the same as "stopped": flip the launch
	// to paused and wait for resume.
	r := NewReconciler()
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
			CreatedAt:          launchedAt,
			LaunchedAt:         &launchedAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusOffline},
		PauseTolerant: true,
		Now:           now,
	})
	if action.Kind != ActionPause {
		t.Fatalf("action.Kind = %d, want ActionPause (%d)", action.Kind, ActionPause)
	}
	if action.ObservedProviderStatus != cloud.ProviderStatusOffline {
		t.Errorf("ObservedProviderStatus = %q, want %q", action.ObservedProviderStatus, cloud.ProviderStatusOffline)
	}
}

func TestCheckInstance_OnDemand_StaleOffline_ProviderFailure(t *testing.T) {
	// On-demand Vast "offline" is provider-dead evidence, not a resumable
	// interruptible preemption. It should skip the paused state.
	r := &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
	now := time.Now()
	launchedAt := now.Add(-7 * time.Hour).Unix()
	agentReadyAt := now.Add(-6*time.Hour - 55*time.Minute).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
			CreatedAt:          launchedAt,
			LaunchedAt:         &launchedAt,
			AgentReadyAtUnix:   &agentReadyAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusOffline},
		JobState:      JobState{HasStartedJob: true},
		PauseTolerant: false,
		Now:           now,
	})
	if action.Kind != ActionProviderDead {
		t.Fatalf("action.Kind = %d, want ActionProviderDead (%d)", action.Kind, ActionProviderDead)
	}
	if action.TerminationReason != db.TerminationReasonProviderFailure {
		t.Errorf("TerminationReason = %q, want %q", action.TerminationReason, db.TerminationReasonProviderFailure)
	}
	if action.AttemptOutcome != db.AttemptOutcomeOrphaned {
		t.Errorf("AttemptOutcome = %q, want %q", action.AttemptOutcome, db.AttemptOutcomeOrphaned)
	}
}

func TestCheckInstance_PreviouslyRunning_FreshDeadlineForNonRunning(t *testing.T) {
	// Instance launched 30m ago, ran for most of that time, just transitioned
	// to a non-running, non-terminal status (e.g. "loading") two minutes ago.
	// Should not fire rule 4b yet — the 5-minute deadline anchors on the
	// last-status-change, not on launched_at.
	r := NewReconciler()
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	lastChange := now.Add(-2 * time.Minute)
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
			CreatedAt:          launchedAt,
			LaunchedAt:         &launchedAt,
		},
		// OnStart already ran (instance was running for most of the
		// 30 min), so the dud-Vast watchdog is not the rule under test.
		OnStartProbePresent:        true,
		ProviderInst:               &cloud.Instance{Status: cloud.ProviderStatusLoading},
		LastProviderStatusChangeAt: &lastChange,
		Now:                        now,
	})
	if action.Kind == ActionEmptyStatusTimeout {
		t.Fatalf("rule 4b fired prematurely: action=%+v", action)
	}
}

func TestCheckInstance_PreviouslyRunning_TerminatesAfterFreshDeadline(t *testing.T) {
	// Same setup, but the status has been non-running for 6 minutes — past
	// the 5-minute threshold. Should terminate as infra_failure.
	r := NewReconciler()
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	lastChange := now.Add(-6 * time.Minute)
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
			CreatedAt:          launchedAt,
			LaunchedAt:         &launchedAt,
		},
		ProviderInst:               &cloud.Instance{Status: cloud.ProviderStatusLoading},
		LastProviderStatusChangeAt: &lastChange,
		Now:                        now,
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%d)", action.Kind, ActionEmptyStatusTimeout)
	}
	if action.TerminationReason != db.TerminationReasonInfraFailure {
		t.Errorf("TerminationReason = %q, want %q", action.TerminationReason, db.TerminationReasonInfraFailure)
	}
}

func TestCheckInstance_PauseTolerant_StaleOffline_Preempted(t *testing.T) {
	// Interruptible instance offline past stalePauseTimeout: terminate with
	// TerminationReasonPreempted, parallels the existing stopped variant.
	r := NewReconciler()
	now := time.Now()
	launchedAt := now.Add(-7 * time.Hour).Unix()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			ProviderInstanceID: "test-123",
			CreatedAt:          launchedAt,
			LaunchedAt:         &launchedAt,
		},
		ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusOffline},
		PauseTolerant: true,
		Now:           now,
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%d)", action.Kind, ActionEmptyStatusTimeout)
	}
	if action.TerminationReason != db.TerminationReasonPreempted {
		t.Errorf("TerminationReason = %q, want %q", action.TerminationReason, db.TerminationReasonPreempted)
	}
	if action.AttemptOutcome != db.AttemptOutcomePreempted {
		t.Errorf("AttemptOutcome = %q, want %q", action.AttemptOutcome, db.AttemptOutcomePreempted)
	}
}

func TestFormatActionDetail_IncludesProviderSnapshot(t *testing.T) {
	got := formatActionDetail(&db.Launch{
		ID:                 42,
		Provider:           "vastai",
		ProviderInstanceID: "31415",
		MachineID:          "49863",
	}, InstanceAction{
		Kind:                           ActionEmptyStatusTimeout,
		TerminationReason:              db.TerminationReasonInfraFailure,
		StallMessage:                   "stuck in offline",
		ObservedProviderStatus:         "offline",
		ObservedProviderIntendedStatus: "running",
		ObservedProviderStatusMsg:      "host unreachable",
	})
	for _, want := range []string{
		"launch_id=42",
		"reason=" + db.TerminationReasonInfraFailure,
		"provider=vastai",
		"provider_instance_id=31415",
		"machine_id=49863",
		`status="offline"`,
		`intended="running"`,
		`status_msg="host unreachable"`,
		`detail="stuck in offline"`,
	} {
		if !strings.Contains(got, want) {
			t.Errorf("formatActionDetail missing %q\nfull: %s", want, got)
		}
	}
}

func TestFormatActionDetail_OmitsEmptyFields(t *testing.T) {
	got := formatActionDetail(&db.Launch{ID: 7}, InstanceAction{Kind: ActionPause})
	if strings.Contains(got, "status=") || strings.Contains(got, "intended=") || strings.Contains(got, "status_msg=") ||
		strings.Contains(got, "provider=") || strings.Contains(got, "provider_instance_id=") || strings.Contains(got, "machine_id=") {
		t.Errorf("formatActionDetail leaked empty provider fields: %s", got)
	}
	if !strings.Contains(got, "launch_id=7") {
		t.Errorf("formatActionDetail missing launch_id: %s", got)
	}
}

func TestBuildProviderDeadDetail_PopulatesEvidence(t *testing.T) {
	now := time.Unix(2_000_000_000, 0)
	launched := now.Add(-3 * time.Minute).Unix()
	ready := now.Add(-90 * time.Second).Unix()
	ci := &db.Launch{
		ID:               42,
		LaunchedAt:       &launched,
		AgentReadyAtUnix: &ready,
	}
	inst := &cloud.Instance{Status: "exited"}
	got := buildProviderDeadDetail(ci, inst, db.TerminationReasonUnknown, db.TerminationReasonUnknown, now)
	for _, want := range []string{
		"provider dead with no completion or intent marker",
		"provider status=exited",
		"launched 3m0s ago",
		"agent ready 1m30s ago",
		"no R2 disk-failure marker",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("buildProviderDeadDetail missing %q\nfull: %s", want, got)
		}
	}
}

func TestBuildProviderDeadDetail_AgentNeverReady(t *testing.T) {
	now := time.Unix(2_000_000_000, 0)
	launched := now.Add(-45 * time.Second).Unix()
	ci := &db.Launch{ID: 7, LaunchedAt: &launched}
	got := buildProviderDeadDetail(ci, nil, db.TerminationReasonUnknown, db.TerminationReasonUnknown, now)
	for _, want := range []string{
		"provider returned no instance",
		"agent never reported ready",
		"launched 45s ago",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("buildProviderDeadDetail missing %q\nfull: %s", want, got)
		}
	}
}

func TestBuildProviderDeadDetail_R2Refined(t *testing.T) {
	now := time.Unix(2_000_000_000, 0)
	got := buildProviderDeadDetail(nil, nil, db.TerminationReasonUnknown, db.TerminationReasonDiskFull, now)
	if !strings.Contains(got, "R2 marker refined reason unknown→disk_full") {
		t.Errorf("expected R2 refinement note, got: %s", got)
	}
}

func TestBuildProviderDeadDetail_ProviderIntendedStatusAndMessage(t *testing.T) {
	now := time.Unix(2_000_000_000, 0)
	launched := now.Add(-(14*time.Minute + 10*time.Second)).Unix()
	ci := &db.Launch{ID: 7912, LaunchedAt: &launched}
	tests := []struct {
		name    string
		inst    *cloud.Instance
		want    []string
		notWant []string
	}{
		{
			name: "intended status and message present",
			inst: &cloud.Instance{Status: cloud.ProviderStatusCreated, IntendedStatus: cloud.ProviderStatusStopped, StatusMsg: "Error response from daemon: manifest unknown"},
			want: []string{
				`provider status=created intended=stopped msg="Error response from daemon: manifest unknown"`,
				"launched 14m10s ago",
			},
		},
		{
			name:    "neither present",
			inst:    &cloud.Instance{Status: cloud.ProviderStatusCreated},
			want:    []string{"provider status=created; launched 14m10s ago"},
			notWant: []string{"intended=", "msg="},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := buildProviderDeadDetail(ci, tc.inst, db.TerminationReasonProviderFailure, db.TerminationReasonProviderFailure, now)
			for _, want := range tc.want {
				if !strings.Contains(got, want) {
					t.Errorf("buildProviderDeadDetail missing %q\nfull: %s", want, got)
				}
			}
			for _, notWant := range tc.notWant {
				if strings.Contains(got, notWant) {
					t.Errorf("buildProviderDeadDetail contains %q\nfull: %s", notWant, got)
				}
			}
		})
	}
}

func TestBuildProviderDeadDetail_TruncatesLongStatusMessage(t *testing.T) {
	now := time.Unix(2_000_000_000, 0)
	tail := "TAIL-SHOULD-BE-CUT"
	msg := strings.Repeat("x", 5000) + tail
	inst := &cloud.Instance{Status: cloud.ProviderStatusCreated, IntendedStatus: cloud.ProviderStatusStopped, StatusMsg: msg}
	got := buildProviderDeadDetail(nil, inst, db.TerminationReasonUnknown, db.TerminationReasonUnknown, now)
	if strings.Contains(got, tail) {
		t.Errorf("long status message was not truncated: %d bytes", len(got))
	}
	if len(got) > 1000 {
		t.Errorf("detail length %d exceeds bound; status message not truncated", len(got))
	}
	for _, want := range []string{`msg="xxxx`, "intended=stopped", "agent never reported ready", "no R2 disk-failure marker"} {
		if !strings.Contains(got, want) {
			t.Errorf("truncation dropped %q\nfull: %s", want, got)
		}
	}
}

// --- Provider-status-unknown deferral for interruptible launches ---
//
// When status polling fails (ProviderInst nil, ProviderErr set), an
// interruptible launch that has stopped heartbeating may simply be outbid
// (offline, recoverable), not dead. The watchdogs must defer termination
// until either a poll succeeds or the unknown window exceeds
// stalePauseTimeout. See the wj3741 incident: 16 consecutive orphaned
// attempts because "vastai show instances" timeouts were conflated with
// instance death.

func unknownStatusStaleHeartbeatParams(instanceType string, unknownFor time.Duration) CheckInstanceParams {
	launchedAt := time.Now().Add(-30 * time.Minute).Unix()
	agentReady := time.Now().Add(-25 * time.Minute).Unix()
	return CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			AgentReadyAtUnix:   &agentReady,
			ProviderInstanceID: "test-123",
			InstanceType:       instanceType,
		},
		ProviderErr:              fmt.Errorf("vastai show instances timed out after 30s"),
		ProviderStatusUnknownFor: unknownFor,
		InstancePhase:            "running:531",
		HeartbeatAge:             heartbeatStaleThreshold + time.Minute,
		JobState:                 JobState{HasStartedJob: true},
		PauseTolerant:            true,
		Now:                      time.Now(),
	}
}

func TestCheckInstance_UnknownStatus_InterruptibleStaleHeartbeatDefers(t *testing.T) {
	r := NewReconciler()
	action := r.CheckInstance(unknownStatusStaleHeartbeatParams(cloud.InstanceTypeInterruptible, 5*time.Minute))
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %v, want ActionDisplayOnly (defer) — got message %q", action.Kind, action.StallMessage)
	}
	if action.StallMessage != "heartbeat stale" {
		t.Errorf("StallMessage = %q, want heartbeat stale", action.StallMessage)
	}
}

func TestCheckInstance_UnknownStatus_OnDemandStaleHeartbeatRequiresProbe(t *testing.T) {
	for _, instanceType := range []string{cloud.InstanceTypeOnDemand, ""} {
		t.Run("type="+instanceType, func(t *testing.T) {
			r := NewReconciler()
			action := r.CheckInstance(unknownStatusStaleHeartbeatParams(instanceType, 5*time.Minute))
			if action.Kind != ActionDisplayOnly {
				t.Fatalf("action.Kind = %v, want ActionDisplayOnly — heartbeat silence alone is not terminal evidence", action.Kind)
			}
			if action.DestroyProvider || action.ResetJobs || action.TerminalStatus != "" {
				t.Fatalf("stale heartbeat display action is destructive: %+v", action)
			}
		})
	}
}

func TestCheckInstance_UnknownStatus_InterruptibleStillRequiresProbePastBound(t *testing.T) {
	r := NewReconciler()
	action := r.CheckInstance(unknownStatusStaleHeartbeatParams(cloud.InstanceTypeInterruptible, stalePauseTimeout+time.Minute))
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %v, want ActionDisplayOnly — heartbeat silence remains non-terminal evidence", action.Kind)
	}
}

// Ambiguous not-found text is an unknown poll and cannot trigger termination,
// even once the interruptible unknown-status deferral has elapsed.
func TestCheckInstance_NotFoundStatus_InterruptibleRequiresConfirmation(t *testing.T) {
	r := NewReconciler()
	params := unknownStatusStaleHeartbeatParams(cloud.InstanceTypeInterruptible, 5*time.Minute)
	params.ProviderErr = errors.New("provider instance test-123 not found")
	action := r.CheckInstance(params)
	if action.Kind == ActionProviderDead || action.DestroyProvider || action.ResetJobs || action.TerminalStatus != "" {
		t.Fatalf("ambiguous not-found caused a destructive action: %+v", action)
	}
}

// TestCheckInstance_KnownPausedStatus_InterruptibleStillPauses verifies the
// deferral does not disturb the existing pause-wait path: when the poll
// SUCCEEDS and reports a recoverable paused status, rule 4a-pause still
// marks the launch paused.
func TestCheckInstance_KnownPausedStatus_InterruptibleStillPauses(t *testing.T) {
	params := unknownStatusStaleHeartbeatParams(cloud.InstanceTypeInterruptible, 0)
	params.ProviderErr = nil
	params.ProviderInst = &cloud.Instance{Status: cloud.ProviderStatusOffline}
	params.CI.CreatedAt = *params.CI.LaunchedAt
	r := NewReconciler()
	action := r.CheckInstance(params)
	if action.Kind != ActionPause {
		t.Fatalf("action.Kind = %v, want ActionPause — successful poll showing paused status keeps pause-wait behavior", action.Kind)
	}
}

func TestCheckInstance_UnknownStatus_InterruptibleBootstrapTimeoutDefers(t *testing.T) {
	launchedAt := time.Now().Add(-25 * time.Minute).Unix()
	expiredDeadline := time.Now().Add(-5 * time.Minute).Unix()
	params := CheckInstanceParams{
		CI: &db.Launch{
			ID:                    1,
			Status:                db.LaunchStatusRunning,
			LaunchedAt:            &launchedAt,
			BootstrapDeadlineUnix: &expiredDeadline,
			ProviderInstanceID:    "test-123",
			InstanceType:          cloud.InstanceTypeInterruptible,
		},
		ProviderErr:              fmt.Errorf("vastai show instances timed out after 30s"),
		ProviderStatusUnknownFor: 5 * time.Minute,
		OnStartProbePresent:      true,
		JobState:                 JobState{HasStartedJob: false, AllJobsTerminal: true},
		Now:                      time.Now(),
	}
	r := NewReconciler()
	action := r.CheckInstance(params)
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %v, want ActionDisplayOnly (defer) — got message %q", action.Kind, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "provider status unknown") {
		t.Errorf("StallMessage = %q, want unknown-status deferral message", action.StallMessage)
	}

	// Same scenario with a non-interruptible launch terminates as today.
	params.CI.InstanceType = cloud.InstanceTypeOnDemand
	action = NewReconciler().CheckInstance(params)
	if action.Kind != ActionBootstrapStalled {
		t.Fatalf("action.Kind = %v, want ActionBootstrapStalled for on-demand launch", action.Kind)
	}
}

// TestReconcilerNoteProviderStatusPoll verifies the unknown-window tracking:
// duration grows across consecutive failed polls and resets on any pass
// where status is known.
func TestReconcilerNoteProviderStatusPoll(t *testing.T) {
	r := NewReconciler()
	t0 := time.Unix(1_000_000, 0)

	if d := r.noteProviderStatusPoll(1, true, t0); d != 0 {
		t.Fatalf("first unknown pass duration = %s, want 0", d)
	}
	if d := r.noteProviderStatusPoll(1, true, t0.Add(3*time.Minute)); d != 3*time.Minute {
		t.Fatalf("second unknown pass duration = %s, want 3m", d)
	}
	// Independent launches track independently.
	if d := r.noteProviderStatusPoll(2, true, t0.Add(3*time.Minute)); d != 0 {
		t.Fatalf("other launch duration = %s, want 0", d)
	}
	// A known-status pass clears the window.
	if d := r.noteProviderStatusPoll(1, false, t0.Add(4*time.Minute)); d != 0 {
		t.Fatalf("known-status pass duration = %s, want 0", d)
	}
	if d := r.noteProviderStatusPoll(1, true, t0.Add(5*time.Minute)); d != 0 {
		t.Fatalf("post-reset unknown pass duration = %s, want 0 (fresh window)", d)
	}
}

// TestCheckInstance_EmptyStatusTimeout_SurvivalExtends: with learned bootstrap
// survival data, the empty-status watchdog (rule 4) waits for the learned
// terminate threshold instead of the legacy 1-minute constant.
func TestCheckInstance_EmptyStatusTimeout_SurvivalExtends(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-5 * time.Minute).Unix() // past legacy 1m, under learned 30m
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst:      &cloud.Instance{Status: ""},
		BootstrapSurvival: &db.BootstrapSurvival{SampleSize: 30, Warn: db.DefaultThreshold(15 * time.Minute), Terminate: db.LearnedThreshold(30 * time.Minute)},
		Now:               now,
	})
	if action.Kind == ActionEmptyStatusTimeout {
		t.Fatalf("empty-status watchdog fired at 5m despite learned 30m terminate threshold: %q", action.StallMessage)
	}
}

// TestCheckInstance_EmptyStatusTimeout_SurvivalTerminates: past the learned
// terminate threshold, the empty-status watchdog fires with the same action
// the legacy tests assert — here with a learned threshold SHORTER than the
// legacy constant, so the kill is attributable to the learned value.
func TestCheckInstance_EmptyStatusTimeout_SurvivalTerminates(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-45 * time.Second).Unix() // past learned 30s, under legacy 1m
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: ""},
		// The probe suppresses the dud-provider watchdog (rule 4d), which
		// reads the same survival threshold and would otherwise mask the
		// empty-status rule this test targets.
		OnStartProbePresent: true,
		BootstrapSurvival:   &db.BootstrapSurvival{SampleSize: 30, Warn: db.DefaultThreshold(15 * time.Second), Terminate: db.LearnedThreshold(30 * time.Second)},
		Now:                 now,
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%d)", action.Kind, ActionEmptyStatusTimeout)
	}
}

// TestCheckInstance_EmptyStatusTimeout_UnlearnedDefaultsFallBackToConstant:
// ComputeBootstrapSurvival returns a populated struct carrying *default*
// thresholds (20m terminate) when history is insufficient, with
// TerminateLearned false. Those defaults must not displace the legacy
// 1-minute constant — gating on TerminateAfter > 0 instead of the flag
// stretched every cold-database watchdog window to 20 minutes.
func TestCheckInstance_EmptyStatusTimeout_UnlearnedDefaultsFallBackToConstant(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-5 * time.Minute).Unix() // past legacy 1m, under the 20m default
	// Mirrors ComputeBootstrapSurvival on a database with no launch history.
	unlearned := &db.BootstrapSurvival{
		SampleSize: 3,
		Warn:       db.DefaultThreshold(15 * time.Minute),
		Terminate:  db.DefaultThreshold(20 * time.Minute),
	}
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst:      &cloud.Instance{Status: ""},
		BootstrapSurvival: unlearned,
		Now:               now,
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%d) — unlearned defaults must fall back to the legacy constant", action.Kind, ActionEmptyStatusTimeout)
	}

	// Under the legacy constant the watchdog must still stay quiet before 1m.
	youngLaunchedAt := now.Add(-45 * time.Second).Unix()
	action = r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 2,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &youngLaunchedAt,
			ProviderInstanceID: "test-456",
		},
		ProviderInst:      &cloud.Instance{Status: ""},
		BootstrapSurvival: unlearned,
		Now:               now,
	})
	if action.Kind == ActionEmptyStatusTimeout {
		t.Fatalf("empty-status watchdog fired at 45s, before the legacy 1m constant: %q", action.StallMessage)
	}
}

// TestCheckInstance_PreRunningStatus_SurvivalExtends: with learned bootstrap
// survival data, the stale non-running status watchdog (rule 4b) waits for
// the learned terminate threshold instead of the legacy 5-minute constant.
func TestCheckInstance_PreRunningStatus_SurvivalExtends(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-6 * time.Minute).Unix() // past legacy 5m, under learned 30m
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst:      &cloud.Instance{Status: cloud.ProviderStatusCreated},
		BootstrapSurvival: &db.BootstrapSurvival{SampleSize: 30, Warn: db.DefaultThreshold(15 * time.Minute), Terminate: db.LearnedThreshold(30 * time.Minute)},
		Now:               now,
	})
	if action.Kind == ActionEmptyStatusTimeout {
		t.Fatalf("pre-running watchdog fired at 6m despite learned 30m terminate threshold: %q", action.StallMessage)
	}
}

// TestCheckInstance_PreRunningStatus_SurvivalTerminates: past the learned
// terminate threshold, the stale non-running status watchdog fires exactly as
// it does past the legacy constant — here with a learned threshold SHORTER
// than legacy, so the kill is attributable to the learned value.
func TestCheckInstance_PreRunningStatus_SurvivalTerminates(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-4 * time.Minute).Unix() // past learned 3m, under legacy 5m
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-123",
		},
		ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusCreated},
		// The probe suppresses the dud-provider watchdog (rule 4d), which
		// reads the same survival threshold and would otherwise mask the
		// pre-running rule this test targets.
		OnStartProbePresent: true,
		BootstrapSurvival:   &db.BootstrapSurvival{SampleSize: 30, Warn: db.DefaultThreshold(2 * time.Minute), Terminate: db.LearnedThreshold(3 * time.Minute)},
		Now:                 now,
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%d)", action.Kind, ActionEmptyStatusTimeout)
	}
	if !action.ResetJobs {
		t.Error("expected ResetJobs to be true")
	}
}

// TestCheckInstance_LaunchingPhaseTimeout_SurvivalExtends: with learned
// bootstrap survival data, the launching-phase safety net (rule 4c) waits for
// the learned terminate threshold instead of the legacy 12-minute constant.
func TestCheckInstance_LaunchingPhaseTimeout_SurvivalExtends(t *testing.T) {
	now := time.Now()
	created := now.Add(-(launchingPhaseTimeout + time.Minute)).Unix() // past legacy 12m, under learned 30m
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusLaunching,
			CreatedAt:          created,
			ProviderInstanceID: "test-123",
		},
		ProviderInst:      nil,
		BootstrapSurvival: &db.BootstrapSurvival{SampleSize: 30, Warn: db.DefaultThreshold(15 * time.Minute), Terminate: db.LearnedThreshold(30 * time.Minute)},
		Now:               now,
	})
	if action.Kind == ActionEmptyStatusTimeout && strings.Contains(action.StallMessage, "launching phase exceeded") {
		t.Fatalf("rule 4c fired at %s despite learned 30m terminate threshold: %q", launchingPhaseTimeout+time.Minute, action.StallMessage)
	}
}

// TestCheckInstance_LaunchingPhaseTimeout_SurvivalTerminates: past the
// learned terminate threshold, the launching-phase safety net fires exactly
// as it does past the legacy constant — here with a learned threshold SHORTER
// than legacy, so the kill is attributable to the learned value.
func TestCheckInstance_LaunchingPhaseTimeout_SurvivalTerminates(t *testing.T) {
	now := time.Now()
	created := now.Add(-11 * time.Minute).Unix() // past learned 10m, under legacy 12m
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusLaunching,
			CreatedAt:          created,
			ProviderInstanceID: "test-123",
		},
		ProviderInst:      nil,
		BootstrapSurvival: &db.BootstrapSurvival{SampleSize: 30, Warn: db.DefaultThreshold(8 * time.Minute), Terminate: db.LearnedThreshold(10 * time.Minute)},
		Now:               now,
	})
	killed := action.Kind == ActionEmptyStatusTimeout && strings.Contains(action.StallMessage, "launching phase exceeded")
	if !killed {
		t.Fatalf("rule 4c did not fire past the learned 10m threshold (action=%d, msg=%q)", action.Kind, action.StallMessage)
	}
}

// TestCheckInstance_DudProvider_SurvivalExtends: with learned bootstrap
// survival data, the dud-provider watchdog (rule 4d) waits for the learned
// terminate threshold instead of the legacy 8-minute constant.
func TestCheckInstance_DudProvider_SurvivalExtends(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-(dudVastTimeout + time.Minute)).Unix() // past legacy 8m, under learned 30m
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-dud",
		},
		ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent: false,
		BootstrapSurvival:   &db.BootstrapSurvival{SampleSize: 30, Warn: db.DefaultThreshold(15 * time.Minute), Terminate: db.LearnedThreshold(30 * time.Minute)},
		Now:                 now,
	})
	if action.Kind == ActionEmptyStatusTimeout && strings.Contains(action.StallMessage, "dud provider") {
		t.Fatalf("dud watchdog fired at %s despite learned 30m terminate threshold: %q", dudVastTimeout+time.Minute, action.StallMessage)
	}
}

// TestCheckInstance_DudProvider_SurvivalTerminates: past the learned
// terminate threshold, the dud-provider watchdog fires exactly as it does
// past the legacy constant — here with a learned threshold SHORTER than
// legacy, so the kill is attributable to the learned value.
func TestCheckInstance_DudProvider_SurvivalTerminates(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-7 * time.Minute).Unix() // past learned 6m, under legacy 8m
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-dud",
		},
		ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent: false,
		BootstrapSurvival:   &db.BootstrapSurvival{SampleSize: 30, Warn: db.DefaultThreshold(4 * time.Minute), Terminate: db.LearnedThreshold(6 * time.Minute)},
		Now:                 now,
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%q)", action.Kind, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "dud provider") {
		t.Errorf("StallMessage = %q, want it to mention 'dud provider'", action.StallMessage)
	}
	if !action.ResetJobs {
		t.Error("ResetJobs should be true so orphaned jobs requeue")
	}
}

// TestCheckInstance_OnStartStall_SurvivalExtends: with learned setup survival
// data, the per-stage OnStart stall watchdog (rule 4f) waits for the learned
// terminate threshold instead of the legacy 10-minute constant.
func TestCheckInstance_OnStartStall_SurvivalExtends(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-12 * time.Minute).Unix()
	stageAt := now.Add(-(onStartStallTimeout + time.Minute)) // past legacy 10m, under learned 30m
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-onstart-hung",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "apt-installing",
		OnStartStageChangedAt: &stageAt,
		SetupSurvival:         &db.SetupSurvival{SampleSize: 30, Warn: db.DefaultThreshold(15 * time.Minute), Terminate: db.LearnedThreshold(30 * time.Minute)},
		Now:                   now,
	})
	if strings.Contains(action.StallMessage, "OnStart") {
		t.Fatalf("OnStart watchdog fired at %s despite learned 30m terminate threshold: %q", onStartStallTimeout+time.Minute, action.StallMessage)
	}
}

// TestCheckInstance_OnStartStall_SurvivalTerminates: past the learned
// terminate threshold, the per-stage OnStart stall watchdog fires exactly as
// it does past the legacy constant — here with a learned threshold SHORTER
// than legacy, so the kill is attributable to the learned value.
func TestCheckInstance_OnStartStall_SurvivalTerminates(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-10 * time.Minute).Unix()
	stageAt := now.Add(-9 * time.Minute) // past learned 8m, under legacy 10m
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-onstart-hung",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "apt-installing",
		OnStartStageChangedAt: &stageAt,
		SetupSurvival:         &db.SetupSurvival{SampleSize: 30, Warn: db.DefaultThreshold(5 * time.Minute), Terminate: db.LearnedThreshold(8 * time.Minute)},
		Now:                   now,
	})
	if action.Kind != ActionBootstrapStalled {
		t.Fatalf("action.Kind = %d, want ActionBootstrapStalled (%q)", action.Kind, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "OnStart stalled at apt-installing") {
		t.Errorf("StallMessage = %q, want it to mention the stalled OnStart stage", action.StallMessage)
	}
	if !action.ResetJobs || !action.DestroyProvider {
		t.Errorf("want ResetJobs and DestroyProvider so orphaned jobs requeue on a fresh offer")
	}
}

// TestCheckInstance_OnStartStall_UnlearnedDefaultsFallBackToConstant:
// ComputeSetupSurvival returns default thresholds (25m terminate) with
// TerminateLearned false when history is insufficient. Those defaults must not
// displace the legacy 10-minute stall constant.
func TestCheckInstance_OnStartStall_UnlearnedDefaultsFallBackToConstant(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-30 * time.Minute).Unix()
	stageAt := now.Add(-onStartStallTimeout - time.Minute) // past legacy 10m, under the 25m default
	// Mirrors ComputeSetupSurvival on a database with no setup history.
	unlearned := &db.SetupSurvival{
		SampleSize: 3,
		Warn:       db.DefaultThreshold(15 * time.Minute),
		Terminate:  db.DefaultThreshold(25 * time.Minute),
	}
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-onstart-hung",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "apt-installing",
		OnStartStageChangedAt: &stageAt,
		SetupSurvival:         unlearned,
		Now:                   now,
	})
	if action.Kind != ActionBootstrapStalled {
		t.Fatalf("action.Kind = %d, want ActionBootstrapStalled (%q) — unlearned defaults must fall back to the legacy constant", action.Kind, action.StallMessage)
	}

	// Under the legacy constant the watchdog must still stay quiet before 10m.
	youngStageAt := now.Add(-5 * time.Minute)
	action = r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 2,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-onstart-young",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "apt-installing",
		OnStartStageChangedAt: &youngStageAt,
		SetupSurvival:         unlearned,
		Now:                   now,
	})
	if strings.Contains(action.StallMessage, "OnStart") {
		t.Fatalf("OnStart watchdog fired at 5m, before the legacy 10m constant: %q", action.StallMessage)
	}
}

// TestCheckInstance_OnStartTotalCap_SurvivalExtends: with learned setup
// survival data, the total OnStart active-time cap (rule 4g) waits for the
// learned terminate threshold instead of the legacy 25-minute constant.
func TestCheckInstance_OnStartTotalCap_SurvivalExtends(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-40 * time.Minute).Unix()
	firstProbe := now.Add(-(onStartTotalActiveTimeout + time.Minute)).Unix() // past legacy 25m, under learned 40m
	// Marker looks fresh so rule 4f is not what would fire here.
	stageAt := now.Add(-30 * time.Second)
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                        1,
			Status:                    db.LaunchStatusLaunching,
			LaunchedAt:                &launchedAt,
			FirstOnStartProbeSeenUnix: &firstProbe,
			ProviderInstanceID:        "test-onstart-loop",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "onstart-deps-ready",
		OnStartStageChangedAt: &stageAt,
		SetupSurvival:         &db.SetupSurvival{SampleSize: 30, Warn: db.DefaultThreshold(20 * time.Minute), Terminate: db.LearnedThreshold(40 * time.Minute)},
		Now:                   now,
	})
	if strings.Contains(action.StallMessage, "OnStart") {
		t.Fatalf("OnStart watchdog fired at %s despite learned 40m terminate threshold: %q", onStartTotalActiveTimeout+time.Minute, action.StallMessage)
	}
}

// TestCheckInstance_OnStartTotalCap_SurvivalTerminates: past the learned
// terminate threshold, the total OnStart active-time cap fires exactly as it
// does past the legacy constant — here with a learned threshold SHORTER than
// legacy, so the kill is attributable to the learned value.
func TestCheckInstance_OnStartTotalCap_SurvivalTerminates(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-40 * time.Minute).Unix()
	firstProbe := now.Add(-21 * time.Minute).Unix() // past learned 20m, under legacy 25m
	// Marker looks fresh so rule 4f is not what fires here.
	stageAt := now.Add(-30 * time.Second)
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                        1,
			Status:                    db.LaunchStatusLaunching,
			LaunchedAt:                &launchedAt,
			FirstOnStartProbeSeenUnix: &firstProbe,
			ProviderInstanceID:        "test-onstart-loop",
		},
		ProviderInst:          &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:   true,
		OnStartStage:          "onstart-deps-ready",
		OnStartStageChangedAt: &stageAt,
		SetupSurvival:         &db.SetupSurvival{SampleSize: 30, Warn: db.DefaultThreshold(10 * time.Minute), Terminate: db.LearnedThreshold(20 * time.Minute)},
		Now:                   now,
	})
	if action.Kind != ActionBootstrapStalled {
		t.Fatalf("action.Kind = %d, want ActionBootstrapStalled (%q)", action.Kind, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "OnStart active") {
		t.Errorf("StallMessage = %q, want it to mention total OnStart-active time", action.StallMessage)
	}
	if !action.ResetJobs || !action.DestroyProvider {
		t.Errorf("want ResetJobs and DestroyProvider so orphaned jobs requeue on a fresh offer")
	}
}

// TestCheckInstance_SetupStall_UnlearnedDefaultsFallBackToConstant: unlearned
// setup survival must not govern the setup-stall watchdog. Its defaults
// (15m warn / 25m terminate) are TIGHTER than the constants (25m / 45m), which
// were deliberately loosened to avoid false-killing slow setups; adopting the
// defaults quietly undid that. At 30m an unlearned instance is past the
// survival default but short of the constant, so it warns and survives.
func TestCheckInstance_SetupStall_UnlearnedDefaultsFallBackToConstant(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-35 * time.Minute).Unix()
	phaseStart := now.Add(-30 * time.Minute)
	// Mirrors ComputeSetupSurvival on a database with too little history.
	unlearned := &db.SetupSurvival{
		SampleSize: 4,
		Warn:       db.DefaultThreshold(15 * time.Minute),
		Terminate:  db.DefaultThreshold(25 * time.Minute),
	}
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:  "setup:1",
		PhaseChangedAt: &phaseStart,
		SetupSurvival:  unlearned,
		JobState:       JobState{HasStartedJob: true},
		Now:            now,
	})
	if action.Kind == ActionSetupStalled {
		t.Fatalf("setup-stall fired at 30m on unlearned defaults; the 45m constant governs: %q", action.StallMessage)
	}

	// Past the constant it must still terminate.
	oldPhaseStart := now.Add(-50 * time.Minute)
	action = r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         2,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:  "setup:2",
		PhaseChangedAt: &oldPhaseStart,
		SetupSurvival:  unlearned,
		JobState:       JobState{HasStartedJob: true},
		Now:            now,
	})
	if action.Kind != ActionSetupStalled {
		t.Fatalf("action.Kind = %d, want ActionSetupStalled (%d) past the 45m constant", action.Kind, ActionSetupStalled)
	}
}

// TestCheckInstance_SetupStall_ZeroValuedSurvivalDoesNotTerminateOnSight: a
// non-nil survival struct with zero thresholds must not be read as a 0s
// deadline. Reading the raw fields made `phaseAge >= 0` trivially true, so a
// freshly entered setup phase would be terminated immediately.
func TestCheckInstance_SetupStall_ZeroValuedSurvivalDoesNotTerminateOnSight(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-5 * time.Minute).Unix()
	phaseStart := now.Add(-30 * time.Second)
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         1,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		ProviderInst:   &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:  "setup:1",
		PhaseChangedAt: &phaseStart,
		SetupSurvival:  &db.SetupSurvival{},
		JobState:       JobState{HasStartedJob: true},
		Now:            now,
	})
	if action.Kind == ActionSetupStalled {
		t.Fatalf("zero-valued survival terminated a 30s-old setup phase: %q", action.StallMessage)
	}
}

// wi7309LearnedSurvival is the provider bootstrap survival curve from the
// wi7309 incident: a mature sample whose terminate quantile sits far past any
// plausible OnStart probe arrival.
func wi7309LearnedSurvival() *db.BootstrapSurvival {
	return &db.BootstrapSurvival{
		SampleSize: 3814,
		Warn:       db.LearnedThreshold(81 * time.Minute),
		Terminate:  db.LearnedThreshold(110 * time.Minute),
	}
}

// TestCheckInstance_DudProvider_LearnedTerminateIsCapped pins the ceiling on
// how far learned bootstrap survival data may stretch the dud window.
//
// Regression: wi7309's provider curve had learned a 1h50m bootstrap terminate
// threshold, and effectiveDudVastTimeout adopted it wholesale. The dud rule
// reasons about probe arrival (bimodal — a couple of minutes, or never), not
// bootstrap completion, so the 8-minute detector became a 110-minute one and
// an instance whose container never ran burned $3.80 before anything reaped
// it. The learned value must not push the window past dudVastTimeoutCeiling.
func TestCheckInstance_DudProvider_LearnedTerminateIsCapped(t *testing.T) {
	now := time.Now()
	// Past the ceiling, but far short of the learned 1h50m threshold.
	launchedAt := now.Add(-(dudVastTimeoutCeiling + time.Minute)).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-dud-capped",
		},
		ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent: false,
		BootstrapSurvival:   wi7309LearnedSurvival(),
		Now:                 now,
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout — the learned 110m threshold must be capped at %s (%q)", action.Kind, dudVastTimeoutCeiling, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "dud provider") {
		t.Errorf("StallMessage = %q, want it to mention 'dud provider'", action.StallMessage)
	}
	if !action.ResetJobs || !action.DestroyProvider {
		t.Error("want ResetJobs and DestroyProvider so the orphaned job requeues on a fresh offer")
	}
}

// TestCheckInstance_DudProvider_QuietUnderCeiling guards the other side of the
// clamp: capping the learned value must not turn the dud rule into a hair
// trigger for instances still inside the window.
func TestCheckInstance_DudProvider_QuietUnderCeiling(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-(dudVastTimeoutCeiling - time.Minute)).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-dud-under-ceiling",
		},
		ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent: false,
		BootstrapSurvival:   wi7309LearnedSurvival(),
		Now:                 now,
	})
	if action.Kind == ActionEmptyStatusTimeout && strings.Contains(action.StallMessage, "dud provider") {
		t.Fatalf("dud watchdog fired at %s, inside the %s ceiling: %q", dudVastTimeoutCeiling-time.Minute, dudVastTimeoutCeiling, action.StallMessage)
	}
}

// TestCheckInstance_OnStartTotalCap_FiresWithoutStageMarker pins rule 4g's
// independence from the OnStart stage marker.
//
// Regression: wi7306 and wi7307 landed their OnStart probe and then never
// wrote a stage. Rule 4d stood down (the probe is a sign of life), rules
// 4e/4f could not read a stage that was never written, and 4g — which needs
// only the set-once probe timestamp — was gated behind the same
// OnStartStage != "" guard as 4e/4f. Nothing adjudicated, and both instances
// bled ~116 minutes to the bootstrap deadline.
func TestCheckInstance_OnStartTotalCap_FiresWithoutStageMarker(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-40 * time.Minute).Unix()
	firstProbe := now.Add(-onStartTotalActiveTimeout - time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                        1,
			Status:                    db.LaunchStatusLaunching,
			LaunchedAt:                &launchedAt,
			FirstOnStartProbeSeenUnix: &firstProbe,
			ProviderInstanceID:        "test-onstart-no-stage",
		},
		ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent: true,
		// No OnStartStage and no OnStartStageChangedAt: the shell died between
		// its probe line and its first stage write.
		Now: now,
	})
	if action.Kind != ActionBootstrapStalled {
		t.Fatalf("action.Kind = %d, want ActionBootstrapStalled — rule 4g must fire on the probe anchor alone (%q)", action.Kind, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "no stage marker written") {
		t.Errorf("StallMessage = %q, want it to say no stage marker was written", action.StallMessage)
	}
	if !action.ResetJobs || !action.DestroyProvider {
		t.Error("want ResetJobs and DestroyProvider so orphaned jobs requeue on a fresh offer")
	}
}

// TestCheckInstance_OnStartTotalCap_QuietWithoutStageBeforeCap confirms the
// ungated 4g still respects its timeout: a probe that landed recently with no
// stage yet is normal early OnStart, not a stall.
func TestCheckInstance_OnStartTotalCap_QuietWithoutStageBeforeCap(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-3 * time.Minute).Unix()
	firstProbe := now.Add(-2 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                        1,
			Status:                    db.LaunchStatusLaunching,
			LaunchedAt:                &launchedAt,
			FirstOnStartProbeSeenUnix: &firstProbe,
			ProviderInstanceID:        "test-onstart-no-stage-young",
		},
		ProviderInst:        &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent: true,
		Now:                 now,
	})
	if strings.Contains(action.StallMessage, "OnStart active") {
		t.Fatalf("rule 4g fired on an OnStart that had only just probed: %q", action.StallMessage)
	}
}

// TestCheckInstance_OnStartScriptMissing_TerminatesImmediately pins rule 4c-onstart:
// a container weft has read, whose start script lacks the weft sentinel, is
// terminated on that evidence without waiting out any window.
//
// Regression: wi7309 (2026-08-18). vast.ai accepted weft's --onstart-cmd,
// stored the script in its instance record and injected extra_env into the
// container, but never wrote the script to disk — /root/onstart.sh was the
// provider's own 82-byte stub. No probe could ever be written, so every
// signal rule 4d reads was absent, and the instance billed 86 minutes.
func TestCheckInstance_OnStartScriptMissing_TerminatesImmediately(t *testing.T) {
	now := time.Now()
	// Well inside every timeout: only the positive verdict justifies the kill.
	launchedAt := now.Add(-3 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-onstart-missing",
		},
		ProviderInst:              &cloud.Instance{Status: cloud.ProviderStatusRunning},
		OnStartProbePresent:       false,
		OnStartScriptVerification: cloud.OnStartConfirmedMissing,
		BootstrapSurvival:         wi7309LearnedSurvival(),
		Now:                       now,
	})
	if action.Kind != ActionEmptyStatusTimeout {
		t.Fatalf("action.Kind = %d, want ActionEmptyStatusTimeout (%q)", action.Kind, action.StallMessage)
	}
	if !strings.Contains(action.StallMessage, "never installed the OnStart script") {
		t.Errorf("StallMessage = %q, want it to name the missing OnStart script", action.StallMessage)
	}
	if !action.ResetJobs || !action.DestroyProvider {
		t.Error("want ResetJobs and DestroyProvider so the orphaned job requeues on a fresh offer")
	}
	if action.TerminationReason != db.TerminationReasonInfraFailure {
		t.Errorf("TerminationReason = %q, want infra failure", action.TerminationReason)
	}
}

// TestCheckInstance_OnStartScriptNonMissingVerdicts_DoNotTerminate is the
// invariant that matters most: ConfirmedMissing is the only verdict that
// licenses a kill. An SSH failure, a timeout, and an unreadable file all yield
// Unknown, and Unknown must never be read as confirmed-missing — the
// observer's own network is the likelier fault and terminating is
// irreversible. ConfirmedInstalled means the container is healthy so far, so
// the timeout rules stay the adjudicator.
func TestCheckInstance_OnStartScriptNonMissingVerdicts_DoNotTerminate(t *testing.T) {
	for _, verdict := range []cloud.OnStartVerification{
		cloud.OnStartVerificationUnknown,
		cloud.OnStartConfirmedInstalled,
	} {
		t.Run(verdict.String(), func(t *testing.T) {
			now := time.Now()
			launchedAt := now.Add(-3 * time.Minute).Unix()
			r := NewReconciler()
			action := r.CheckInstance(CheckInstanceParams{
				CI: &db.Launch{
					ID:                 1,
					Status:             db.LaunchStatusRunning,
					LaunchedAt:         &launchedAt,
					ProviderInstanceID: "test-onstart-" + verdict.String(),
				},
				ProviderInst:              &cloud.Instance{Status: cloud.ProviderStatusRunning},
				OnStartProbePresent:       false,
				OnStartScriptVerification: verdict,
				BootstrapSurvival:         wi7309LearnedSurvival(),
				Now:                       now,
			})
			if action.Kind == ActionEmptyStatusTimeout {
				t.Fatalf("terminated on a %s verdict: %q", verdict, action.StallMessage)
			}
		})
	}
}

// TestCheckInstance_OnStartScriptMissing_QuietOnceJobStarted: a job that has
// already started proves the chain worked, so a stale or wrong verdict must
// not reach in and kill a working instance. AgentReadyAtUnix is deliberately
// left unset so the started-job conjunct is the one under test.
func TestCheckInstance_OnStartScriptMissing_QuietOnceJobStarted(t *testing.T) {
	now := time.Now()
	launchedAt := now.Add(-10 * time.Minute).Unix()
	r := NewReconciler()
	action := r.CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-onstart-running-job",
		},
		ProviderInst:              &cloud.Instance{Status: cloud.ProviderStatusRunning},
		JobState:                  JobState{HasStartedJob: true},
		OnStartScriptVerification: cloud.OnStartConfirmedMissing,
		Now:                       now,
	})
	if strings.Contains(action.StallMessage, "never installed the OnStart script") {
		t.Fatalf("rule 4c-onstart fired on an instance with a started job: %q", action.StallMessage)
	}
}

// preRunningWatchdogAction runs the watchdogs against an instance that weft
// marked running `age` ago and the provider reports as providerStatus. Five
// rules return ActionEmptyStatusTimeout, so callers assert on StallMessage to
// say which one they mean.
func preRunningWatchdogAction(t *testing.T, age time.Duration, providerStatus string) InstanceAction {
	t.Helper()
	now := time.Now()
	launchedAt := now.Add(-age).Unix()
	return NewReconciler().CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:                 1,
			Status:             db.LaunchStatusRunning,
			LaunchedAt:         &launchedAt,
			ProviderInstanceID: "test-prerunning",
		},
		ProviderInst:      &cloud.Instance{Status: providerStatus},
		BootstrapSurvival: wi7309LearnedSurvival(),
		Now:               now,
	})
}

// TestCheckInstance_EmptyStatusTimeout_LearnedTerminateIsCapped pins the
// ceiling on the empty-status window.
//
// BootstrapSurvival is measured from provider_running_at forward, so it
// describes a window this rule has already finished waiting on; borrowing its
// quantile stretched a one-minute detector past an hour and a half. The
// existing survival tests could not catch this because they use a 30-minute
// learned value — small enough that the pathology never shows. This one uses
// the value the wi7309 provider curve had actually learned.
func TestCheckInstance_EmptyStatusTimeout_LearnedTerminateIsCapped(t *testing.T) {
	action := preRunningWatchdogAction(t, maxEmptyStatusTimeCeiling+time.Minute, "")
	if !strings.Contains(action.StallMessage, "empty status") {
		t.Fatalf("want the empty-status watchdog to fire once the learned 110m threshold is capped at %s; got kind %d (%q)", maxEmptyStatusTimeCeiling, action.Kind, action.StallMessage)
	}
}

// TestCheckInstance_EmptyStatusTimeout_QuietUnderCeiling guards the other side
// of the clamp.
func TestCheckInstance_EmptyStatusTimeout_QuietUnderCeiling(t *testing.T) {
	action := preRunningWatchdogAction(t, maxEmptyStatusTimeCeiling-time.Minute, "")
	if action.Kind == ActionEmptyStatusTimeout {
		t.Fatalf("empty-status watchdog fired inside the %s ceiling: %q", maxEmptyStatusTimeCeiling, action.StallMessage)
	}
}

// TestCheckInstance_PreRunningStatus_LearnedTerminateIsCapped pins the ceiling
// on the stale-non-running window. Looser than the empty-status ceiling
// because provisioning and image pull happen here: on current data the
// 5-minute constant sits near p88 and 30 minutes above p99.
func TestCheckInstance_PreRunningStatus_LearnedTerminateIsCapped(t *testing.T) {
	action := preRunningWatchdogAction(t, maxPreRunningStatusTimeCeiling+time.Minute, cloud.ProviderStatusCreated)
	if !strings.Contains(action.StallMessage, "stuck in") {
		t.Fatalf("want the stale-non-running watchdog to fire once the learned 110m threshold is capped at %s; got kind %d (%q)", maxPreRunningStatusTimeCeiling, action.Kind, action.StallMessage)
	}
}

// TestCheckInstance_PreRunningStatus_QuietInsideP99 is the false-kill guard
// that matters for this ceiling. On current data 12.5% of vast.ai launches
// take longer than the 5-minute constant to reach `running` and go on to run
// normally; the ceiling must sit well clear of them.
func TestCheckInstance_PreRunningStatus_QuietInsideP99(t *testing.T) {
	// p99 of launched_at→provider_running_at is ~23 min (vast.ai), ~26 (RunPod).
	action := preRunningWatchdogAction(t, 26*time.Minute, cloud.ProviderStatusCreated)
	if action.Kind == ActionEmptyStatusTimeout {
		t.Fatalf("pre-running watchdog fired at 26m, inside the observed p99 of legitimate provisioning: %q", action.StallMessage)
	}
}

// TestCheckInstance_DudDetection_StandsDownWhilePreRunning is the standalone
// guard on rule 4d's stand-down. At 26 minutes the instance is past
// dudVastTimeoutCeiling, so without the guard 4d destroys a rental the
// provider has not finished provisioning — and it would report that as a dud,
// not as the pre-running case QuietInsideP99 is named for.
func TestCheckInstance_DudDetection_StandsDownWhilePreRunning(t *testing.T) {
	action := preRunningWatchdogAction(t, 26*time.Minute, cloud.ProviderStatusCreated)
	if strings.Contains(action.StallMessage, "dud provider") {
		t.Fatalf("rule 4d fired on an instance the provider still reports as %q: %q", cloud.ProviderStatusCreated, action.StallMessage)
	}
}

func TestCheckInstance_SpendCap(t *testing.T) {
	launchedAt := time.Now().Add(-2 * time.Hour).Unix()
	newReconciler := func() *Reconciler {
		return &Reconciler{
			firstDeadAt:        make(map[int64]time.Time),
			probeFailures:      make(map[int64]probeFailureState),
			lastProviderStatus: make(map[int64]string),
			deadConfirmTime:    -1,
		}
	}
	// 2h elapsed at $2.00/hr = $4.00 spent.
	launch := func(maxSpendCents, ratePerHourCents int) *db.Launch {
		return &db.Launch{
			ID:               1,
			Status:           db.LaunchStatusRunning,
			LaunchedAt:       &launchedAt,
			MaxSpendCents:    maxSpendCents,
			CostPerHourCents: ratePerHourCents,
		}
	}
	check := func(ci *db.Launch) InstanceAction {
		return newReconciler().CheckInstance(CheckInstanceParams{
			CI:            ci,
			ProviderInst:  &cloud.Instance{Status: cloud.ProviderStatusRunning},
			InstancePhase: "running:531",
			HeartbeatAge:  30 * time.Second,
			JobState:      JobState{HasStartedJob: true},
			Now:           time.Now(),
		})
	}

	t.Run("terminates once observed spend reaches the ceiling", func(t *testing.T) {
		action := check(launch(250, 200)) // $4.00 spent against a $2.50 ceiling
		if action.Kind != ActionSpendCapReached {
			t.Fatalf("action.Kind = %d, want ActionSpendCapReached (%d)", action.Kind, ActionSpendCapReached)
		}
		if action.TerminationReason != db.TerminationReasonSpendCapReached {
			t.Errorf("termination reason = %q, want %q", action.TerminationReason, db.TerminationReasonSpendCapReached)
		}
		if !action.DestroyProvider {
			t.Error("expected DestroyProvider = true")
		}
		if action.ResetJobs {
			t.Error("jobs must not be requeued: relaunching would spend past the same ceiling")
		}
	})

	t.Run("stays under the ceiling", func(t *testing.T) {
		if action := check(launch(1000, 200)); action.Kind == ActionSpendCapReached {
			t.Fatalf("terminated at $4.00 against a $10.00 ceiling: %+v", action)
		}
	})

	t.Run("unknown rate is not evidence of staying under", func(t *testing.T) {
		// No hourly rate: spend is unknown, not zero. Terminating here would
		// destroy work on the strength of a missing rate.
		if action := check(launch(250, 0)); action.Kind == ActionSpendCapReached {
			t.Fatalf("terminated on unknown spend: %+v", action)
		}
	})

	t.Run("no ceiling declared", func(t *testing.T) {
		if action := check(launch(0, 200)); action.Kind == ActionSpendCapReached {
			t.Fatalf("terminated with no ceiling declared: %+v", action)
		}
	})
}

// preCommandParams reproduces wb186: wj9624 wrote .started, the agent never
// launched its command, the heartbeat stayed fresh in phase "starting", the R2
// phase marker was never written, and reconciliation reported running:9624.
func preCommandParams(sinceStarted, heartbeatAge time.Duration, heartbeatPhase string) CheckInstanceParams {
	now := time.Now()
	launchedAt := now.Add(-sinceStarted - 5*time.Minute).Unix()
	readyAt := now.Add(-sinceStarted - time.Minute).Unix()
	started := now.Add(-sinceStarted)
	alive := true
	return CheckInstanceParams{
		CI: &db.Launch{
			ID:               8040,
			Status:           db.LaunchStatusRunning,
			LaunchedAt:       &launchedAt,
			AgentReadyAtUnix: &readyAt,
		},
		ProviderInst:     &cloud.Instance{Status: cloud.ProviderStatusRunning},
		InstancePhase:    "running:9624",
		RawInstancePhase: "",
		PreCommandSince:  &started,
		PhaseChangedAt:   &started,
		Heartbeat:        &HeartbeatSample{Phase: heartbeatPhase, AgentAlive: &alive},
		HeartbeatAge:     heartbeatAge,
		JobState:         JobState{HasStartedJob: true},
		Now:              now,
	}
}

func newPreCommandReconciler() *Reconciler {
	return &Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}
}

// Display-only: a fresh heartbeat in a pre-command phase does not show the
// agent is stuck, since HF prewarm runs in that window. wj9762, declaring six
// models, was destroyed three times at ~47m by the terminating version.
func TestCheckInstance_PreCommandStall_WarnsAndNeverTerminates(t *testing.T) {
	for _, since := range []time.Duration{110 * time.Minute, 3 * time.Hour} {
		action := newPreCommandReconciler().CheckInstance(preCommandParams(since, 30*time.Second, PhaseStarting))
		if action.Kind != ActionDisplayOnly {
			t.Fatalf("after %s: action.Kind = %s (%q), want ActionDisplayOnly", since, action.Kind, action.StallMessage)
		}
		if action.DestroyProvider || action.ResetJobs {
			t.Fatalf("after %s: pre-command rule must not destroy or reset: %+v", since, action)
		}
	}
}

func TestCheckInstance_PreCommandStall_SetupPhaseNamedByHeartbeat(t *testing.T) {
	p := preCommandParams(50*time.Minute, 30*time.Second, "setup:9624")
	p.RawInstancePhase = "setup:9624"
	action := newPreCommandReconciler().CheckInstance(p)
	if action.Kind != ActionDisplayOnly || !strings.Contains(action.StallMessage, "setup:9624") {
		t.Fatalf("action = %s (%q), want a display-only warning naming setup:9624", action.Kind, action.StallMessage)
	}
}

func TestCheckInstance_PreCommandStall_WarnsAtThreshold(t *testing.T) {
	action := newPreCommandReconciler().CheckInstance(preCommandParams(30*time.Minute, 30*time.Second, PhaseStarting))
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("action.Kind = %s (%q), want ActionDisplayOnly", action.Kind, action.StallMessage)
	}
}

func TestCheckInstance_PreCommandStall_UnderThreshold(t *testing.T) {
	action := newPreCommandReconciler().CheckInstance(preCommandParams(10*time.Minute, 30*time.Second, PhaseStarting))
	if action.Kind != ActionNone {
		t.Fatalf("action.Kind = %s (%q), want ActionNone", action.Kind, action.StallMessage)
	}
}

func TestCheckInstance_PreCommandStall_UsesLearnedSetupThreshold(t *testing.T) {
	p := preCommandParams(50*time.Minute, 30*time.Second, PhaseStarting)
	p.SetupSurvival = &db.SetupSurvival{
		SampleSize: 50, Warn: db.LearnedThreshold(60 * time.Minute), Terminate: db.LearnedThreshold(90 * time.Minute),
	}
	if action := newPreCommandReconciler().CheckInstance(p); action.Kind != ActionNone {
		t.Fatalf("action.Kind = %s (%q), want ActionNone under the learned 90m threshold", action.Kind, action.StallMessage)
	}
}

// Each case removes the positive evidence that the agent is still pre-command.
// None may terminate the instance through the pre-command rule.
func TestCheckInstance_PreCommandStall_RequiresPositiveEvidence(t *testing.T) {
	dead := false
	cases := map[string]func(*CheckInstanceParams){
		// A dropped running:<job> PUT leaves R2 at setup while the heartbeat,
		// re-sent every tick, says the command is running.
		"heartbeat says running": func(p *CheckInstanceParams) {
			p.Heartbeat.Phase = "running:9624"
			p.RawInstancePhase = "setup:9624"
		},
		"R2 phase says running":   func(p *CheckInstanceParams) { p.RawInstancePhase = "running:9624" },
		"phase read unknown":      func(p *CheckInstanceParams) { p.InstancePhaseUnknown = true },
		"heartbeat read unknown":  func(p *CheckInstanceParams) { p.HeartbeatUnknown = true },
		"no heartbeat":            func(p *CheckInstanceParams) { p.Heartbeat = nil; p.HeartbeatAge = 0 },
		"heartbeat stale":         func(p *CheckInstanceParams) { p.HeartbeatAge = 20 * time.Minute },
		"agent reported dead":     func(p *CheckInstanceParams) { p.Heartbeat.AgentAlive = &dead },
		"no started job":          func(p *CheckInstanceParams) { p.JobState.HasStartedJob = false },
		"no start time":           func(p *CheckInstanceParams) { p.PreCommandSince = nil },
		"between jobs":            func(p *CheckInstanceParams) { p.Heartbeat.Phase = "ready_for_next_job" },
		"slotted execution":       func(p *CheckInstanceParams) { p.Heartbeat.Phase = "running_slotted:3" },
		"grace":                   func(p *CheckInstanceParams) { p.Heartbeat.Phase = PhaseGrace },
		"uploading after the job": func(p *CheckInstanceParams) { p.Heartbeat.Phase = "uploading:9624" },
	}
	for name, mutate := range cases {
		t.Run(name, func(t *testing.T) {
			p := preCommandParams(110*time.Minute, 30*time.Second, PhaseStarting)
			lastProgress := p.Now.Add(-50 * time.Minute).Unix()
			p.Heartbeat.ProgressAt = &lastProgress
			mutate(&p)
			action := newPreCommandReconciler().CheckInstance(p)
			if action.Kind == ActionSetupStalled || strings.Contains(action.StallMessage, "its command has not launched") {
				t.Fatalf("pre-command rule fired without positive evidence: %q", action.StallMessage)
			}
		})
	}
}

// TestCheckInstance_ProviderUnknownDeferralFreshHeartbeatNotDeferred: a fresh
// heartbeat is positive evidence the container is running, so an unknown
// provider status must not defer termination.
func TestCheckInstance_ProviderUnknownDeferralFreshHeartbeatNotDeferred(t *testing.T) {
	now := time.Now()
	providerErr := errors.New("provider status unavailable")
	base := CheckInstanceParams{
		CI: &db.Launch{
			ID:           1,
			Status:       db.LaunchStatusRunning,
			InstanceType: cloud.InstanceTypeInterruptible,
		},
		ProviderErr:              providerErr,
		ProviderStatusUnknownFor: time.Hour,
		Heartbeat:                &HeartbeatSample{Ts: now.Add(-30 * time.Second).Unix()},
		HeartbeatAge:             30 * time.Second,
		Now:                      now,
	}
	if _, ok := deferTerminationForUnknownStatus(base, "test watchdog"); ok {
		t.Fatal("fresh heartbeat: termination deferred on unknown provider status")
	}

	stale := base
	stale.HeartbeatAge = heartbeatStaleThreshold + time.Minute
	if _, ok := deferTerminationForUnknownStatus(stale, "test watchdog"); !ok {
		t.Fatal("stale heartbeat should keep the deferral")
	}

	unknown := base
	unknown.HeartbeatUnknown = true
	if _, ok := deferTerminationForUnknownStatus(unknown, "test watchdog"); !ok {
		t.Fatal("unknown heartbeat read should keep the deferral")
	}

	noHeartbeat := base
	noHeartbeat.Heartbeat = nil
	noHeartbeat.HeartbeatAge = 0
	if _, ok := deferTerminationForUnknownStatus(noHeartbeat, "test watchdog"); !ok {
		t.Fatal("absent heartbeat should keep the deferral")
	}
}

// TestCheckInstance_SpendCapNeverDeferredOnUnknownStatus: a declared spend
// ceiling is not conditional on provider status, so the spend-cap rule
// terminates even while status polls fail.
func TestCheckInstance_SpendCapNeverDeferredOnUnknownStatus(t *testing.T) {
	launchedAt := time.Now().Add(-2 * time.Hour).Unix()
	action := (&Reconciler{
		firstDeadAt:        make(map[int64]time.Time),
		probeFailures:      make(map[int64]probeFailureState),
		lastProviderStatus: make(map[int64]string),
		deadConfirmTime:    -1,
	}).CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:               1,
			Status:           db.LaunchStatusRunning,
			LaunchedAt:       &launchedAt,
			InstanceType:     cloud.InstanceTypeInterruptible,
			MaxSpendCents:    250, // $4.00 spent against a $2.50 ceiling
			CostPerHourCents: 200,
		},
		ProviderErr:              errors.New("provider status unavailable"),
		ProviderStatusUnknownFor: time.Hour,
		InstancePhase:            "running:531",
		HeartbeatAge:             65 * time.Minute, // stale: not fresh-heartbeat evidence
		JobState:                 JobState{HasStartedJob: true},
		Now:                      time.Now(),
	})
	if action.Kind != ActionSpendCapReached {
		t.Fatalf("action.Kind = %v, want ActionSpendCapReached — spend cap deferred on unknown status: %+v", action.Kind, action)
	}
	if !action.DestroyProvider {
		t.Error("expected DestroyProvider = true")
	}
}

type cancelOnProviderClient struct {
	*cloud.MockClient
	cancel context.CancelFunc
}

func (c *cancelOnProviderClient) Provider() cloud.Provider {
	c.cancel()
	return cloud.ProviderVastai
}

func TestExecuteActionCancellationAfterDestroyIntentSkipsProviderDestroy(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: string(cloud.ProviderVastai), GPUSpec: "RTX_4090",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "cancel-before-destroy"); err != nil {
		t.Fatal(err)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	destroys := 0
	client := &cancelOnProviderClient{
		MockClient: &cloud.MockClient{
			ProviderVal: cloud.ProviderVastai,
			DestroyInstanceFunc: func(string) error {
				destroys++
				return nil
			},
		},
		cancel: cancel,
	}
	action := InstanceAction{
		Kind: ActionProviderDead, TerminalStatus: db.LaunchStatusFailed,
		TerminationReason: db.TerminationReasonProviderFailure, DestroyProvider: true,
	}
	reconciled, terminated := ExecuteAction(ctx, database, client, launch, action)
	if reconciled || terminated || destroys != 0 {
		t.Fatalf("ExecuteAction = (%v, %v), destroys = %d; want no reconciliation or provider destroy after cancellation", reconciled, terminated, destroys)
	}
}

func TestSettleRentalTeardownCancellationDuringDestroySkipsShow(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	f.makeAllocated(t)
	ctx, cancel := context.WithCancel(context.Background())
	shows := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		DestroyInstanceFunc: func(string) error {
			cancel()
			return nil
		},
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			shows++
			return nil, cloud.ErrInstanceNotFound
		},
	}
	err := SettleRentalTeardown(ctx, f.database, client, 0, f.launchID, f.providerID, time.Time{})
	if err == nil || shows != 0 {
		t.Fatalf("settlement error = %v, ShowInstance calls = %d; want cancellation and no follow-up provider observation", err, shows)
	}
}
