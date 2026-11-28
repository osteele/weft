package campaign

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

func TestFetchHeartbeat_LastSeenAloneProvesLiveness(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	lastSeen := fmt.Sprintf("%d", now.Add(-30*time.Second).Unix())

	sample, age := fetchHeartbeatFromMarkers(
		context.Background(),
		42,
		now,
		func(_ context.Context, key string) (string, bool, error) {
			switch key {
			case r2keys.InstanceHeartbeat(42):
				return "", false, nil
			case r2keys.InstanceLastSeen(42):
				return lastSeen, true, nil
			default:
				return "", false, fmt.Errorf("unexpected key %q", key)
			}
		},
	)

	if sample != nil {
		t.Fatalf("sample = %+v, want nil without a metric heartbeat", sample)
	}
	if age != 30*time.Second {
		t.Fatalf("liveness age = %s, want 30s from last-seen", age)
	}
}

func TestFetchHeartbeat_CurrentSecondLastSeenDoesNotBecomeAbsence(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	sample, age := fetchHeartbeatFromMarkers(
		context.Background(),
		42,
		now,
		func(_ context.Context, key string) (string, bool, error) {
			switch key {
			case r2keys.InstanceHeartbeat(42):
				return "", false, nil
			case r2keys.InstanceLastSeen(42):
				return fmt.Sprintf("%d", now.Unix()), true, nil
			default:
				return "", false, fmt.Errorf("unexpected key %q", key)
			}
		},
	)
	if sample != nil {
		t.Fatalf("sample = %+v, want nil without a metric heartbeat", sample)
	}
	if age <= 0 {
		t.Fatalf("liveness age = %s, want positive presence distinct from the zero absence sentinel", age)
	}

	launchedAt := now.Add(-dudVastTimeout - time.Minute).Unix()
	action := NewReconciler().CheckInstance(CheckInstanceParams{
		CI: &db.Launch{
			ID:         42,
			Status:     db.LaunchStatusRunning,
			LaunchedAt: &launchedAt,
		},
		HeartbeatAge: age,
		Now:          now,
	})
	if action.Kind != ActionNone {
		t.Fatalf("current-second last-seen-only action = %+v, want no dud-provider classification", action)
	}
}

func TestFetchHeartbeat_ReadErrorsAreUnknownNotAbsent(t *testing.T) {
	sample, age := fetchHeartbeatFromMarkers(
		context.Background(), 42, time.Unix(1_700_000_000, 0),
		func(context.Context, string) (string, bool, error) {
			return "", false, errors.New("R2 unavailable")
		},
	)
	if sample == nil || !sample.observationUnknown || age != 0 {
		t.Fatalf("heartbeat observation = (%+v, %s), want explicit unknown sentinel", sample, age)
	}

	launchedAt := time.Now().Add(-dudVastTimeout - time.Minute).Unix()
	action := NewReconciler().CheckInstance(CheckInstanceParams{
		CI:               &db.Launch{ID: 42, Status: db.LaunchStatusRunning, LaunchedAt: &launchedAt},
		HeartbeatUnknown: true,
		Now:              time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("heartbeat read failure action = %+v, want no dud classification from unknown evidence", action)
	}
}

func TestFetchHeartbeat_StaleMarkerPlusOtherReadErrorRemainsUnknown(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	sample, age := fetchHeartbeatFromMarkers(
		context.Background(), 42, now,
		func(_ context.Context, key string) (string, bool, error) {
			switch key {
			case r2keys.InstanceHeartbeat(42):
				return fmt.Sprintf(`{"ts":%d}`, now.Add(-10*time.Minute).Unix()), true, nil
			case r2keys.InstanceLastSeen(42):
				return "", false, context.DeadlineExceeded
			default:
				return "", false, fmt.Errorf("unexpected key %q", key)
			}
		},
	)
	if sample == nil || !sample.observationUnknown {
		t.Fatalf("sample = %+v, want explicit unknown because unread last-seen may be fresh", sample)
	}
	if age != 10*time.Minute {
		t.Fatalf("known upper-bound age = %s, want 10m", age)
	}
}

func TestFormatPlainUpdate_Initial(t *testing.T) {
	prev := InstanceUpdate{}
	curr := InstanceUpdate{
		Launch: &db.Launch{
			ID:               5,
			Status:           db.LaunchStatusLaunching,
			VastaiInstanceID: "12345678",
		},
	}

	output := FormatPlainUpdate(prev, curr)
	if !strings.Contains(output, "instance "+ids.FormatInstanceID(5)) {
		t.Errorf("should contain instance ID, got %q", output)
	}
	if !strings.Contains(output, "status=launching") {
		t.Errorf("should contain status, got %q", output)
	}
	if !strings.Contains(output, "provider_id=12345678") {
		t.Errorf("should contain provider instance ID, got %q", output)
	}
}

func TestFormatPlainUpdate_WithSSH(t *testing.T) {
	prev := InstanceUpdate{}
	curr := InstanceUpdate{
		Launch: &db.Launch{
			ID:               5,
			Status:           db.LaunchStatusRunning,
			VastaiInstanceID: "12345678",
		},
		Instance: &cloud.Instance{
			ProviderID: "12345678",
			SSHHost:    "ssh6.vast.ai",
			SSHPort:    34567,
		},
	}

	output := FormatPlainUpdate(prev, curr)
	if !strings.Contains(output, "ssh=") {
		t.Errorf("should contain SSH command, got %q", output)
	}
}

func TestFormatPlainUpdate_JobStatusChange(t *testing.T) {
	prev := InstanceUpdate{
		Launch: &db.Launch{ID: 5, Status: db.LaunchStatusRunning},
		Jobs:   []*db.Job{{ID: 88, Status: db.StatusQueued}},
	}
	curr := InstanceUpdate{
		Launch: &db.Launch{ID: 5, Status: db.LaunchStatusRunning},
		Jobs:   []*db.Job{{ID: 88, Status: db.StatusRunning, WorkingDir: "/work/alpha"}},
	}

	output := FormatPlainUpdate(prev, curr)
	if !strings.Contains(output, "job wj88 status=running") {
		t.Errorf("should contain job status change, got %q", output)
	}
	if !strings.Contains(output, "dir=alpha") {
		t.Errorf("should contain job directory tail, got %q", output)
	}
}

func TestFormatPlainUpdate_NoChange(t *testing.T) {
	ci := &db.Launch{ID: 5, Status: db.LaunchStatusRunning}
	jobs := []*db.Job{{ID: 88, Status: db.StatusRunning}}

	prev := InstanceUpdate{Launch: ci, Jobs: jobs}
	curr := InstanceUpdate{Launch: ci, Jobs: jobs}

	output := FormatPlainUpdate(prev, curr)
	if output != "" {
		t.Errorf("no change should produce empty output, got %q", output)
	}
}

func TestInstancePhaseLabel(t *testing.T) {
	tests := []struct {
		phase string
		want  string
	}{
		{"setup:42", "setup (job 42)"},
		{"staging:42", "staging inputs (job 42)"},
		{"gpu_warmup:42", "gpu warmup (job 42)"},
		{"running:123", "running job 123"},
		{"finalizing:7", "finalizing job 7"},
		{"uploading:7", "uploading outputs (job 7)"},
		{"uploading-results:7", "uploading logs/results (job 7)"},
		{"disk-full:7", "disk full (job 7)"},
		{"grace", "grace period"},
		{"unknown", "unknown"},
	}
	for _, tt := range tests {
		if got := InstancePhaseLabel(tt.phase); got != tt.want {
			t.Errorf("InstancePhaseLabel(%q) = %q, want %q", tt.phase, got, tt.want)
		}
	}
}

func TestIsActiveInstancePhase(t *testing.T) {
	tests := []struct {
		phase string
		want  bool
	}{
		{"setup:42", true},
		{"staging:42", false}, // staging must not count as post-start activity
		{"gpu_warmup:42", true},
		{"running:123", true},
		{"finalizing:7", true},
		{"uploading:7", true},
		{"uploading-results:7", true},
		{"disk-full:7", true},
		{"grace", true},
		{"handoff", true},
		{"destroying", true},
		{"post_job_uploads_drained:3583", false},
		{"ready_for_next_job", false},
		{"unknown", false},
	}
	for _, tt := range tests {
		if got := isActiveInstancePhase(tt.phase); got != tt.want {
			t.Errorf("isActiveInstancePhase(%q) = %v, want %v", tt.phase, got, tt.want)
		}
	}
}

func TestInstanceActivityStatus(t *testing.T) {
	tests := []struct {
		name, launchStatus, phase, want string
	}{
		{"running job", db.LaunchStatusRunning, "running:42", db.LaunchStatusRunning},
		{"runner finalizing", db.LaunchStatusRunning, "finalizing:42", InstanceActivityFinalizing},
		{"output upload", db.LaunchStatusRunning, "uploading:42", InstanceActivityFinalizing},
		{"result upload", db.LaunchStatusRunning, "uploading-results:42", InstanceActivityFinalizing},
		{"post-job cleanup", db.LaunchStatusRunning, "post_job_cleanup:42", InstanceActivityFinalizing},
		{"uploads drained", db.LaunchStatusRunning, "post_job_uploads_drained:42", InstanceActivityFinalizing},
		{"destroying", db.LaunchStatusRunning, PhaseDestroying, InstanceActivitySelfDestructing},
		{"handoff", db.LaunchStatusRunning, PhaseHandoff, InstanceActivityHandoff},
		{"terminal row wins", db.LaunchStatusCompleted, PhaseDestroying, db.LaunchStatusCompleted},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := InstanceActivityStatus(tt.launchStatus, tt.phase); got != tt.want {
				t.Fatalf("InstanceActivityStatus(%q, %q) = %q, want %q", tt.launchStatus, tt.phase, got, tt.want)
			}
		})
	}
}

func TestDisplayPhase_ReconcilesWithDBStatus(t *testing.T) {
	tests := []struct {
		name      string
		r2Phase   string
		jobs      []*db.Job
		statuses  map[int64]string
		wantPhase string
		wantVerb  string
	}{
		{
			name:      "setup becomes running when DB is running",
			r2Phase:   "setup:42",
			jobs:      []*db.Job{{ID: 42, Status: db.StatusRunning, StartTime: time.Now().Add(-10 * time.Minute).Unix()}},
			statuses:  map[int64]string{42: db.StatusRunning},
			wantPhase: "running:42",
			wantVerb:  PhaseRunning,
		},
		{
			name:      "setup stays setup while queued",
			r2Phase:   "setup:42",
			jobs:      []*db.Job{{ID: 42, Status: db.StatusQueued}},
			statuses:  map[int64]string{42: db.StatusQueued},
			wantPhase: "setup:42",
			wantVerb:  PhaseSetup,
		},
		{
			name:      "finalizing is preserved for completed job",
			r2Phase:   "finalizing:42",
			jobs:      []*db.Job{{ID: 42, Status: db.StatusCompleted}},
			statuses:  map[int64]string{42: db.StatusCompleted},
			wantPhase: "finalizing:42",
			wantVerb:  PhaseFinalizing,
		},
		{
			name:      "empty R2 phase falls back to running job",
			r2Phase:   "",
			jobs:      []*db.Job{{ID: 99, Status: db.StatusRunning, StartTime: time.Now().Add(-5 * time.Minute).Unix()}},
			statuses:  map[int64]string{99: db.StatusRunning},
			wantPhase: "running:99",
			wantVerb:  PhaseRunning,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotPhase, gotVerb := displayPhase(tt.statuses, tt.jobs, tt.r2Phase)
			if gotPhase != tt.wantPhase {
				t.Fatalf("displayPhase() phase = %q, want %q", gotPhase, tt.wantPhase)
			}
			if gotVerb != tt.wantVerb {
				t.Fatalf("displayPhase() verb = %q, want %q", gotVerb, tt.wantVerb)
			}
		})
	}
}

func TestBootstrapStageLabel(t *testing.T) {
	tests := []struct {
		stage string
		want  string
	}{
		{"agent_installing", "installing agent"},
		{"agent_installed", "agent installed"},
		{"sources_extracting:1/3", "extracting sources (1/3)"},
		{"sources_extracted", "sources extracted"},
		{"deps_installing", "installing dependencies"},
		{"deps_installed", "dependencies installed"},
		{"hf_tool_installing", "installing HF download tool"},
		{"hf_tool_installed", "HF download tool installed"},
		{"downloading_models:2/5", "downloading models (2/5)"},
		{"downloading_hf:1/2", "downloading HF assets (1/2)"},
		{"failed:127", "bootstrap failed (127)"},
		{"starting_jobs", "starting jobs"},
		{"agent_starting", "starting agent"},
		{"ready", "ready"},
	}
	for _, tt := range tests {
		if got := BootstrapStageLabel(tt.stage); got != tt.want {
			t.Errorf("BootstrapStageLabel(%q) = %q, want %q", tt.stage, got, tt.want)
		}
	}
}

func TestJobAttemptProgressKey_UsesLatestRunID(t *testing.T) {
	runID := int64(77)
	jobs := []*db.Job{
		{ID: 42, LatestRunID: &runID},
	}

	got := jobAttemptProgressKey(42, jobs)
	want := "jobs/42/runs/77/progress"
	if got != want {
		t.Fatalf("jobAttemptProgressKey() = %q, want %q", got, want)
	}
}

func TestJobAttemptProgressKey_FallsBackToJobScopedOnlyWithoutRun(t *testing.T) {
	got := jobAttemptProgressKey(42, []*db.Job{{ID: 42}})
	want := "jobs/42/progress"
	if got != want {
		t.Fatalf("jobAttemptProgressKey() = %q, want %q", got, want)
	}
}

func TestInferInitialPhaseChangedAt_RunningUsesJobStartTime(t *testing.T) {
	startTime := time.Now().Add(-45 * time.Second).Unix()
	got := inferInitialPhaseChangedAt(
		"running:42",
		nil,
		[]*db.Job{{ID: 42, StartTime: startTime}},
		nil,
	)
	if got == nil {
		t.Fatal("expected non-nil phase start")
	}
	if got.Unix() != startTime {
		t.Fatalf("phase start = %d, want %d", got.Unix(), startTime)
	}
}

func TestInferInitialPhaseChangedAt_UnknownUploadPhaseReturnsNil(t *testing.T) {
	got := inferInitialPhaseChangedAt(
		"uploading-results:42",
		nil,
		[]*db.Job{{ID: 42, StartTime: time.Now().Unix()}},
		nil,
	)
	if got != nil {
		t.Fatalf("phase start = %v, want nil", got)
	}
}

func TestInferInitialPhaseChangedAt_ClampsToLaunchedAt(t *testing.T) {
	launchedAt := time.Now().Add(-2 * time.Minute).Truncate(time.Second)
	staleSetupStart := launchedAt.Add(-108 * time.Hour).Unix()
	ci := &db.Launch{LaunchedAt: phaseTestInt64Ptr(launchedAt.Unix())}

	got := inferInitialPhaseChangedAt(
		"setup:42",
		ci,
		[]*db.Job{{ID: 42}},
		map[int64]*db.JobPhaseTimings{
			42: {JobID: 42, SetupStart: phaseTestInt64Ptr(staleSetupStart)},
		},
	)
	if got == nil {
		t.Fatal("expected non-nil phase start")
	}
	if !got.Equal(launchedAt) {
		t.Fatalf("phase start = %v, want launched_at %v", got, launchedAt)
	}
}

func TestInferInitialPhaseChangedAt_PreservesCurrentAttemptSetupStart(t *testing.T) {
	launchedAt := time.Now().Add(-5 * time.Minute).Truncate(time.Second)
	setupStart := launchedAt.Add(90 * time.Second)
	ci := &db.Launch{LaunchedAt: phaseTestInt64Ptr(launchedAt.Unix())}

	got := inferInitialPhaseChangedAt(
		"setup:42",
		ci,
		[]*db.Job{{ID: 42}},
		map[int64]*db.JobPhaseTimings{
			42: {JobID: 42, SetupStart: phaseTestInt64Ptr(setupStart.Unix())},
		},
	)
	if got == nil {
		t.Fatal("expected non-nil phase start")
	}
	if !got.Equal(setupStart) {
		t.Fatalf("phase start = %v, want setup_start %v", got, setupStart)
	}
}

func TestInferInitialPhaseChangedAt_FallsBackToReadyAtThenCreatedAt(t *testing.T) {
	readyAt := time.Now().Add(-3 * time.Minute).Truncate(time.Second)
	staleSetupStart := readyAt.Add(-2 * time.Hour).Unix()
	gotReady := inferInitialPhaseChangedAt(
		"setup:42",
		&db.Launch{ReadyAt: phaseTestInt64Ptr(readyAt.Unix())},
		[]*db.Job{{ID: 42}},
		map[int64]*db.JobPhaseTimings{
			42: {JobID: 42, SetupStart: phaseTestInt64Ptr(staleSetupStart)},
		},
	)
	if gotReady == nil || !gotReady.Equal(readyAt) {
		t.Fatalf("phase start with ready_at = %v, want %v", gotReady, readyAt)
	}

	createdAt := time.Now().Add(-4 * time.Minute).Truncate(time.Second)
	gotCreated := inferInitialPhaseChangedAt(
		"setup:42",
		&db.Launch{CreatedAt: createdAt.Unix()},
		[]*db.Job{{ID: 42}},
		map[int64]*db.JobPhaseTimings{
			42: {JobID: 42, SetupStart: phaseTestInt64Ptr(staleSetupStart)},
		},
	)
	if gotCreated == nil || !gotCreated.Equal(createdAt) {
		t.Fatalf("phase start with created_at = %v, want %v", gotCreated, createdAt)
	}
}

func phaseTestInt64Ptr(v int64) *int64 {
	return &v
}

func TestFailureTerminationReasonFromPhase(t *testing.T) {
	if got := failureTerminationReasonFromPhase("disk-full:42", db.TerminationReasonProviderFailure); got != db.TerminationReasonDiskFull {
		t.Fatalf("failureTerminationReasonFromPhase(disk-full:42) = %q, want %q", got, db.TerminationReasonDiskFull)
	}
	if got := failureTerminationReasonFromPhase("running:42", db.TerminationReasonProviderFailure); got != db.TerminationReasonProviderFailure {
		t.Fatalf("failureTerminationReasonFromPhase(running:42) = %q, want %q", got, db.TerminationReasonProviderFailure)
	}
}

func TestFormatPlainUpdate_PhaseChange(t *testing.T) {
	ci := &db.Launch{ID: 5, Status: db.LaunchStatusRunning}
	prev := InstanceUpdate{Launch: ci, InstancePhase: "setup:42"}
	changedAt := time.Now().Add(-5 * time.Second)
	curr := InstanceUpdate{Launch: ci, InstancePhase: "running:42", PhaseChangedAt: &changedAt}

	output := FormatPlainUpdate(prev, curr)
	if !strings.Contains(output, "phase: running job 42 (for") {
		t.Errorf("should contain phase change, got %q", output)
	}
}

func TestFormatPlainUpdate_TerminationDetail(t *testing.T) {
	ci := &db.Launch{ID: 5, Status: db.LaunchStatusFailed}
	prev := InstanceUpdate{Launch: ci}
	curr := InstanceUpdate{
		Launch: ci,
		TerminationIntent: &instanceintent.Marker{
			TerminalStatus:  db.LaunchStatusFailed,
			RequestedAtUnix: time.Now().Add(-3 * time.Second).Unix(),
			DestroyAttempts: 2,
			LastError:       "exit status 22",
		},
	}

	output := FormatPlainUpdate(prev, curr)
	if !strings.Contains(output, "cleanup detail:") {
		t.Fatalf("expected cleanup detail, got %q", output)
	}
	if !strings.Contains(output, "attempts=2") {
		t.Fatalf("expected attempt count, got %q", output)
	}
}

func TestTerminationIntentDetail_HidesCompletedCleanup(t *testing.T) {
	marker := &instanceintent.Marker{
		TerminalStatus:         db.LaunchStatusCompleted,
		RequestedAtUnix:        time.Now().Add(-5 * time.Second).Unix(),
		DestroyStartedAtUnix:   time.Now().Add(-4 * time.Second).Unix(),
		DestroySucceededAtUnix: time.Now().Add(-3 * time.Second).Unix(),
	}
	if got := TerminationIntentLabel(marker); got != "" {
		t.Fatalf("TerminationIntentLabel() = %q, want empty", got)
	}
	if got := TerminationIntentDetail(marker); got != "" {
		t.Fatalf("TerminationIntentDetail() = %q, want empty", got)
	}
}

func TestFormatPlainUpdate_BootstrapStallWarning(t *testing.T) {
	ci := &db.Launch{ID: 7, Status: db.LaunchStatusRunning}
	prev := InstanceUpdate{Launch: ci}
	curr := InstanceUpdate{
		Launch:       ci,
		StallMessage: "bootstrap stalled — no activity after 15m0s",
	}

	output := FormatPlainUpdate(prev, curr)
	if !strings.Contains(output, "WARNING") {
		t.Errorf("should contain WARNING, got %q", output)
	}
	if !strings.Contains(output, "bootstrap stalled") {
		t.Errorf("should contain stall message, got %q", output)
	}
}

func TestFormatPlainUpdate_BootstrapStallTerminate(t *testing.T) {
	ci := &db.Launch{ID: 7, Status: db.LaunchStatusFailed}
	prev := InstanceUpdate{Launch: &db.Launch{ID: 7, Status: db.LaunchStatusRunning}}
	curr := InstanceUpdate{
		Launch:       ci,
		StallMessage: "bootstrap timeout after 20m0s — terminating instance, jobs reset to queued",
	}

	output := FormatPlainUpdate(prev, curr)
	if !strings.Contains(output, "terminating instance") {
		t.Errorf("should contain termination message, got %q", output)
	}
	if !strings.Contains(output, "status=failed") {
		t.Errorf("should contain failed status, got %q", output)
	}
}

func TestFormatPlainUpdate_BootstrapStallNoRepeat(t *testing.T) {
	ci := &db.Launch{ID: 7, Status: db.LaunchStatusRunning}
	msg := "bootstrap stalled — no activity after 15m0s"
	prev := InstanceUpdate{Launch: ci, StallMessage: msg}
	curr := InstanceUpdate{Launch: ci, StallMessage: msg}

	output := FormatPlainUpdate(prev, curr)
	if strings.Contains(output, "WARNING") {
		t.Errorf("should not repeat same stall warning, got %q", output)
	}
}

// Regression: WatchInstance must not panic when passed a nil cloud client
// (e.g. when the user config has no client for the instance's provider).
// The watch loop should continue emitting DB-only updates and skip the
// provider poll entirely.
func TestWatchInstance_NilClientSkipsProviderPoll(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "mock",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "nil-client-test"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
	defer cancel()

	ch := WatchInstance(ctx, nil, database, instanceID, 20*time.Millisecond, 20*time.Millisecond)

	gotUpdate := false
	for update := range ch {
		if update.Launch != nil && update.Launch.ID == instanceID {
			gotUpdate = true
		}
	}
	if !gotUpdate {
		t.Fatal("expected at least one DB-only update with a nil client")
	}
}

func TestWatchInstance_BootstrapTimeout(t *testing.T) {
	database := db.SetupTestDB(t)

	// Create a cloud instance, then set launched_at and provider_instance_id
	// (CreateLaunch doesn't persist these fields)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "mock",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}
	// Set launched_at to 25 minutes ago and a bootstrap deadline 5 min
	// in the past (beyond terminate threshold). With the deadline column
	// as the single source of truth (specs/job-move.allium §
	// InstanceReadiness), reconciler stalls fire when now > deadline.
	launchedAt := time.Now().Add(-25 * time.Minute).Unix()
	expiredDeadline := time.Now().Add(-5 * time.Minute).Unix()
	_, err = database.Exec(
		`UPDATE launches SET launched_at = ?, provider_instance_id = ?, bootstrap_deadline_unix = ? WHERE id = ?`,
		launchedAt, "test-123", expiredDeadline, instanceID)
	if err != nil {
		t.Fatalf("update launched_at: %v", err)
	}

	// Create a queued job assigned to this instance
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo test", "test", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set cloud instance: %v", err)
	}

	var destroyed bool
	mockClient := &cloud.MockClient{
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{ProviderID: id, Status: cloud.ProviderStatusRunning}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyed = true
			return nil
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ch := WatchInstance(ctx, mockClient, database, instanceID, 100*time.Millisecond, 100*time.Millisecond)

	var gotStallMsg bool
	var gotTerminateMsg bool
	for update := range ch {
		if update.StallMessage != "" {
			gotStallMsg = true
		}
		if strings.Contains(update.StallMessage, "terminating instance") {
			gotTerminateMsg = true
		}
	}

	if !gotStallMsg {
		t.Error("expected StallMessage to be set")
	}
	if !gotTerminateMsg {
		t.Error("expected termination message")
	}
	if !destroyed {
		t.Error("expected DestroyInstance to be called")
	}

	// Verify instance was marked as failed in DB
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusFailed {
		t.Errorf("instance status = %q, want %q", ci.Status, db.LaunchStatusFailed)
	}
}

func TestWatchInstance_GraceExpiration(t *testing.T) {
	database := db.SetupTestDB(t)

	// Create a grace-period instance with an expired deadline
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusGrace,
		Provider: "mock",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "grace-test-123"); err != nil {
		t.Fatalf("set provider id: %v", err)
	}
	// Set grace deadline in the past
	pastDeadline := time.Now().Add(-5 * time.Minute).Unix()
	if err := db.SetLaunchGraceStarted(database, instanceID, pastDeadline); err != nil {
		t.Fatalf("set grace started: %v", err)
	}

	// Create a queued job assigned to this instance
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo test", "test", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set cloud instance: %v", err)
	}

	var destroyed bool
	mockClient := &cloud.MockClient{
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{ProviderID: id, Status: cloud.ProviderStatusRunning}, nil
		},
		DestroyInstanceFunc: func(id string) error {
			destroyed = true
			return nil
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	ch := WatchInstance(ctx, mockClient, database, instanceID, 100*time.Millisecond, 100*time.Millisecond)

	var gotGraceExpiredMsg bool
	for update := range ch {
		if strings.Contains(update.StallMessage, "grace period expired") {
			gotGraceExpiredMsg = true
		}
	}

	if !gotGraceExpiredMsg {
		t.Error("expected grace period expired stall message")
	}
	if !destroyed {
		t.Error("expected DestroyInstance to be called for expired grace instance")
	}

	// Verify instance was marked as failed in DB
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusFailed {
		t.Errorf("instance status = %q, want %q", ci.Status, db.LaunchStatusFailed)
	}
}

func TestWatchInstance_ShowInstanceErrorDoesNotMarkFailed(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "mock",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}
	_, err = database.Exec(`UPDATE launches SET provider_instance_id = ? WHERE id = ?`,
		"test-err", instanceID)
	if err != nil {
		t.Fatalf("update provider_instance_id: %v", err)
	}

	var showCalls int
	mockClient := &cloud.MockClient{
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			showCalls++
			return nil, errors.New("transient API failure")
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	ch := WatchInstance(ctx, mockClient, database, instanceID, 20*time.Millisecond, 20*time.Millisecond)
	for range ch {
	}

	if showCalls == 0 {
		t.Fatal("expected ShowInstance to be called at least once")
	}

	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusRunning {
		t.Errorf("instance status = %q, want %q", ci.Status, db.LaunchStatusRunning)
	}
}

func TestWatchInstance_TransientPollAfterSuccessDoesNotUseStaleProviderState(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:       db.LaunchStatusRunning,
		Provider:     "mock",
		InstanceType: cloud.InstanceTypeInterruptible,
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}
	launchedAt := time.Now().Unix()
	futureDeadline := time.Now().Add(time.Hour).Unix()
	if _, err := database.Exec(
		`UPDATE launches SET launched_at = ?, provider_instance_id = ?, bootstrap_deadline_unix = ? WHERE id = ?`,
		launchedAt, "test-stale", futureDeadline, instanceID,
	); err != nil {
		t.Fatalf("initialize launch: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo test", "test", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set cloud instance: %v", err)
	}

	var showCalls atomic.Int32
	var destroyed bool
	mockClient := &cloud.MockClient{
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			if showCalls.Add(1) == 1 {
				return &cloud.Instance{ProviderID: id, Status: cloud.ProviderStatusRunning}, nil
			}
			return nil, errors.New("transient provider API failure")
		},
		DestroyInstanceFunc: func(string) error {
			destroyed = true
			return nil
		},
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	updates := WatchInstance(ctx, mockClient, database, instanceID, 20*time.Millisecond, 20*time.Millisecond)
	if _, ok := <-updates; !ok {
		t.Fatal("watch ended before the first successful provider observation")
	}
	expiredDeadline := time.Now().Add(-time.Minute).Unix()
	if _, err := database.Exec(`UPDATE launches SET bootstrap_deadline_unix = ? WHERE id = ?`, expiredDeadline, instanceID); err != nil {
		t.Fatalf("expire bootstrap deadline: %v", err)
	}
	deadline := time.NewTimer(3 * time.Second)
	defer deadline.Stop()
	for showCalls.Load() < 2 {
		select {
		case _, ok := <-updates:
			if !ok {
				t.Fatal("watch ended before the second provider poll")
			}
		case <-deadline.C:
			t.Fatal("timed out waiting for the second provider poll")
		}
	}
	cancel()
	for range updates {
	}

	if got := showCalls.Load(); got < 2 {
		t.Fatalf("ShowInstance calls = %d, want at least two", got)
	}
	if destroyed {
		t.Fatal("stale successful provider snapshot authorized destruction after a failed poll")
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get launch: %v", err)
	}
	if launch.Status != db.LaunchStatusRunning {
		t.Fatalf("launch status = %q, want %q", launch.Status, db.LaunchStatusRunning)
	}
}

// Not-found alone must not reap the launch, no matter how sustained:
// vast.ai's per-instance lookup transiently reports not-found for
// still-booting instances, so the watch path routes it to the
// heartbeat/bootstrap watchdogs (which not-found does not defer — see
// deferTerminationForUnknownStatus) instead of the provider-dead path.
func TestWatchInstance_InstanceNotFoundDoesNotMarkTerminal(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "mock",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}
	_, err = database.Exec(`UPDATE launches SET provider_instance_id = ? WHERE id = ?`,
		"test-gone", instanceID)
	if err != nil {
		t.Fatalf("update provider_instance_id: %v", err)
	}

	var showCalls int
	mockClient := &cloud.MockClient{
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			showCalls++
			return nil, cloud.ErrInstanceNotFound
		},
	}

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()

	ch := WatchInstance(ctx, mockClient, database, instanceID, 20*time.Millisecond, 20*time.Millisecond)
	for range ch {
	}

	if showCalls == 0 {
		t.Fatal("expected ShowInstance to be called at least once")
	}
	// Sustained not-found backs the poll off (providerPollInterval), so the
	// call count stays well below one call per providerInterval tick.
	if showCalls > 8 {
		t.Errorf("ShowInstance calls = %d, want backoff to keep it <= 8 over the watch window", showCalls)
	}

	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatalf("get instance: %v", err)
	}
	if ci.Status != db.LaunchStatusRunning {
		t.Errorf("instance status = %q, want %q; not-found is adjudicated by the heartbeat/bootstrap watchdogs, not the provider-dead path", ci.Status, db.LaunchStatusRunning)
	}
}

func TestProviderPollInterval_NotFoundBackoff(t *testing.T) {
	base := 10 * time.Second
	for _, tt := range []struct {
		streak int
		want   time.Duration
	}{
		{0, base},
		{1, 2 * base},
		{2, 4 * base},
		{3, 8 * base},
		{4, 8 * base},  // capped
		{50, 8 * base}, // capped
	} {
		if got := providerPollInterval(base, tt.streak); got != tt.want {
			t.Errorf("providerPollInterval(base, %d) = %s, want %s", tt.streak, got, tt.want)
		}
	}
}

func TestWatchInstance_UsesLivePhaseBeforeJobLeavesQueued(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "mock",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo test", "test", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set cloud instance: %v", err)
	}

	prevFetchIntent := syncFetchTermIntent
	prevFetchPhase := syncFetchInstancePhase
	prevFetchBootstrap := syncFetchBootstrapStage
	prevFetchHeartbeat := syncFetchHeartbeat
	prevFetchProgress := syncFetchJobProgress
	t.Cleanup(func() {
		syncFetchTermIntent = prevFetchIntent
		syncFetchInstancePhase = prevFetchPhase
		syncFetchBootstrapStage = prevFetchBootstrap
		syncFetchHeartbeat = prevFetchHeartbeat
		syncFetchJobProgress = prevFetchProgress
	})

	syncFetchTermIntent = func(context.Context, *r2.Client, int64) (*instanceintent.Marker, error) {
		return nil, nil
	}

	phaseCalls := 0
	bootstrapCalls := 0
	syncFetchInstancePhase = func(context.Context, *r2.Client, int64) string {
		phaseCalls++
		return "setup:1"
	}
	syncFetchBootstrapStage = func(context.Context, *r2.Client, int64) string {
		bootstrapCalls++
		return "starting_jobs"
	}
	syncFetchHeartbeat = func(context.Context, *r2.Client, int64) (*HeartbeatSample, time.Duration) {
		return nil, 0
	}
	syncFetchJobProgress = func(context.Context, *r2.Client, string, []*db.Job) (int64, int, int) {
		return 0, -1, 0
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := WatchInstance(ctx, &cloud.MockClient{}, database, instanceID, 10*time.Millisecond, time.Hour, &r2.Client{})
	update := <-ch

	if update.InstancePhase != "setup:1" {
		t.Fatalf("InstancePhase = %q, want %q", update.InstancePhase, "setup:1")
	}
	if update.BootstrapStage != "" {
		t.Fatalf("BootstrapStage = %q, want empty string", update.BootstrapStage)
	}
	if phaseCalls == 0 {
		t.Fatal("expected instance phase fetch to be called")
	}
	if bootstrapCalls != 0 {
		t.Fatalf("bootstrap stage fetch count = %d, want 0", bootstrapCalls)
	}
}

func TestFormatPlainUpdate_ProgressChange(t *testing.T) {
	ci := &db.Launch{ID: 5, Status: db.LaunchStatusRunning}
	prev := InstanceUpdate{Launch: ci, InstancePhase: "running:42", JobProgress: -1}
	curr := InstanceUpdate{Launch: ci, InstancePhase: "running:42", JobProgress: 50, JobProgressID: 42}

	output := FormatPlainUpdate(prev, curr)
	if !strings.Contains(output, "job wj42 progress: 50%") {
		t.Errorf("should contain progress update, got %q", output)
	}
}

func TestFormatPlainUpdate_ProgressNoChange(t *testing.T) {
	ci := &db.Launch{ID: 5, Status: db.LaunchStatusRunning}
	prev := InstanceUpdate{Launch: ci, InstancePhase: "running:42", JobProgress: 50, JobProgressID: 42}
	curr := InstanceUpdate{Launch: ci, InstancePhase: "running:42", JobProgress: 50, JobProgressID: 42}

	output := FormatPlainUpdate(prev, curr)
	if strings.Contains(output, "progress") {
		t.Errorf("should not report unchanged progress, got %q", output)
	}
}

func TestFormatPlainUpdate_ProgressNoReport(t *testing.T) {
	ci := &db.Launch{ID: 5, Status: db.LaunchStatusRunning}
	prev := InstanceUpdate{Launch: ci, InstancePhase: "running:42", JobProgress: -1}
	curr := InstanceUpdate{Launch: ci, InstancePhase: "running:42", JobProgress: -1}

	output := FormatPlainUpdate(prev, curr)
	if strings.Contains(output, "progress") {
		t.Errorf("should not report when no progress, got %q", output)
	}
}

func TestAttemptDisplayStatus(t *testing.T) {
	tests := []struct {
		name     string
		status   string
		outcomes map[int64]string
		want     string
	}{
		{
			name:     "no outcomes, returns job status",
			status:   db.StatusRunning,
			outcomes: nil,
			want:     db.StatusRunning,
		},
		{
			name:     "queued with orphaned outcome shows outcome",
			status:   db.StatusQueued,
			outcomes: map[int64]string{1: db.AttemptOutcomeOrphaned},
			want:     db.AttemptOutcomeOrphaned,
		},
		{
			name:     "queued with failed outcome shows outcome",
			status:   db.StatusQueued,
			outcomes: map[int64]string{1: db.AttemptOutcomeFailed},
			want:     db.AttemptOutcomeFailed,
		},
		{
			name:     "running with outcome shows outcome",
			status:   db.StatusRunning,
			outcomes: map[int64]string{1: db.AttemptOutcomeFailed},
			want:     db.AttemptOutcomeFailed,
		},
		{
			name:     "queued with no matching outcome shows queued",
			status:   db.StatusQueued,
			outcomes: map[int64]string{99: db.AttemptOutcomeFailed},
			want:     db.StatusQueued,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			j := &db.Job{ID: 1, Status: tt.status}
			got := AttemptDisplayStatus(j, tt.outcomes)
			if got != tt.want {
				t.Errorf("AttemptDisplayStatus() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestFormatPlainUpdate_AttemptDisplayStatusUsed(t *testing.T) {
	ci := &db.Launch{ID: 5, Status: db.LaunchStatusFailed}
	prev := InstanceUpdate{
		Launch: &db.Launch{ID: 5, Status: db.LaunchStatusRunning},
		Jobs:   []*db.Job{{ID: 88, Status: db.StatusRunning}},
	}
	curr := InstanceUpdate{
		Launch:             ci,
		Jobs:               []*db.Job{{ID: 88, Status: db.StatusQueued}},
		JobAttemptOutcomes: map[int64]string{88: db.AttemptOutcomeOrphaned},
	}

	output := FormatPlainUpdate(prev, curr)
	if !strings.Contains(output, "job wj88 status=orphaned") {
		t.Errorf("should show attempt outcome instead of queued, got %q", output)
	}
}

func TestIsJobTerminal(t *testing.T) {
	tests := []struct {
		status string
		want   bool
	}{
		{db.StatusCompleted, true},
		{db.StatusFailed, true},
		{db.StatusDead, true},
		{db.StatusKilled, true},
		{db.AttemptOutcomeOrphaned, true},
		{db.AttemptOutcomeCancelled, true},
		{db.StatusQueued, false},
		{db.StatusRunning, false},
	}
	for _, tt := range tests {
		if got := IsJobTerminal(tt.status); got != tt.want {
			t.Errorf("IsJobTerminal(%q) = %v, want %v", tt.status, got, tt.want)
		}
	}
}

func TestIsInstanceTerminal(t *testing.T) {
	tests := []struct {
		status string
		want   bool
	}{
		{db.LaunchStatusCompleted, true},
		{db.LaunchStatusFailed, true},
		{db.LaunchStatusCancelled, true},
		{db.LaunchStatusRunning, false},
		{db.LaunchStatusLaunching, false},
		{db.LaunchStatusPlanned, false},
	}
	for _, tt := range tests {
		if got := IsInstanceTerminal(tt.status); got != tt.want {
			t.Errorf("IsInstanceTerminal(%q) = %v, want %v", tt.status, got, tt.want)
		}
	}
}

func TestWatchInstance_TransitionsQueuedJobToRunningFromR2Phase(t *testing.T) {
	database := db.SetupTestDB(t)

	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "mock",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}

	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo test", "test", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set cloud instance: %v", err)
	}

	// Verify job starts as queued
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Status != db.StatusQueued {
		t.Fatalf("initial status = %q, want %q", job.Status, db.StatusQueued)
	}

	prevFetchIntent := syncFetchTermIntent
	prevFetchPhase := syncFetchInstancePhase
	prevFetchBootstrap := syncFetchBootstrapStage
	prevFetchHeartbeat := syncFetchHeartbeat
	prevFetchProgress := syncFetchJobProgress
	t.Cleanup(func() {
		syncFetchTermIntent = prevFetchIntent
		syncFetchInstancePhase = prevFetchPhase
		syncFetchBootstrapStage = prevFetchBootstrap
		syncFetchHeartbeat = prevFetchHeartbeat
		syncFetchJobProgress = prevFetchProgress
	})

	syncFetchTermIntent = func(context.Context, *r2.Client, int64) (*instanceintent.Marker, error) {
		return nil, nil
	}
	syncFetchInstancePhase = func(context.Context, *r2.Client, int64) string {
		return fmt.Sprintf("running:%d", jobID)
	}
	syncFetchBootstrapStage = func(context.Context, *r2.Client, int64) string {
		return ""
	}
	syncFetchHeartbeat = func(context.Context, *r2.Client, int64) (*HeartbeatSample, time.Duration) {
		return nil, 0
	}
	syncFetchJobProgress = func(context.Context, *r2.Client, string, []*db.Job) (int64, int, int) {
		return jobID, 50, 0
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	ch := WatchInstance(ctx, &cloud.MockClient{}, database, instanceID, 10*time.Millisecond, time.Hour, &r2.Client{})
	<-ch

	// Verify job was transitioned to running in the DB
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job after watch: %v", err)
	}
	if job.Status != db.StatusRunning {
		t.Fatalf("status after R2 phase = %q, want %q", job.Status, db.StatusRunning)
	}
}

func TestWatchInstanceCreditsDurableCompletionBeforeTeardown(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: string(cloud.ProviderVastai),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, instanceID, "completed-watch"); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo done", "watch completion", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateStatusAndLastSynced(database, jobID, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil || job.LatestRunID == nil {
		t.Fatalf("running job: %+v, %v", job, err)
	}
	runID := *job.LatestRunID
	now := time.Now()
	if err := db.UpdateLaunchTerminationIntent(database, instanceID, &instanceintent.Marker{
		TerminalStatus: db.LaunchStatusCompleted, TerminationReason: db.TerminationReasonCompleted,
		RequestedAtUnix: now.Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("list-type") == "2" {
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated></ListBucketResult>`)
			return
		}
		if strings.TrimPrefix(r.URL.Path, "/test/") == r2keys.JobAttemptComplete(jobID, runID) {
			w.Header().Set("Last-Modified", now.UTC().Format(http.TimeFormat))
			fmt.Fprint(w, "0")
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	r2c, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test", AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			return &cloud.Instance{ProviderID: id, Status: cloud.ProviderStatusRunning}, nil
		},
		DestroyInstanceFunc: func(string) error { return nil },
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for range WatchInstance(ctx, client, database, instanceID, time.Millisecond, time.Millisecond, r2c) {
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusCompleted || job.ExitCode == nil || *job.ExitCode != 0 {
		t.Fatalf("durably completed job was lost during watch teardown: status=%s exit=%v", job.Status, job.ExitCode)
	}
	launch, err := db.GetLaunch(database, instanceID)
	if err != nil {
		t.Fatal(err)
	}
	if launch.Status != db.LaunchStatusCompleted {
		t.Fatalf("launch status=%s, want completed", launch.Status)
	}
}
