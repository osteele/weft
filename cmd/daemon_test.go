package cmd

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/orchestration"
	"github.com/osteele/weft/internal/syncorch"
)

func TestEmitDaemonPassRedactsCredentials(t *testing.T) {
	const secret = "0123456789abcdef0123456789abcdef"
	out := captureStdout(t, func() {
		emitDaemonPass(daemonPassResult{
			pass:    1,
			started: time.Now(),
			outcome: outcomeError,
			runErr:  errors.New("request failed with api_key=" + secret),
		}, time.Minute)
	})
	if strings.Contains(out, secret) {
		t.Fatalf("daemon output contains API key: %q", out)
	}
	if !strings.Contains(out, "api_key=<redacted>") {
		t.Fatalf("daemon output = %q, want redaction marker", out)
	}
}

func setupDaemonTestDB(t *testing.T) *sql.DB {
	t.Helper()
	tmpFile, err := os.CreateTemp(t.TempDir(), "weft-daemon-test-*.db")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	_ = tmpFile.Close()

	cleanup := db.SetDBPath(tmpFile.Name())
	t.Cleanup(func() {
		cleanup()
		_ = os.Remove(tmpFile.Name())
	})

	database, err := db.Open()
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { _ = database.Close() })
	return database
}

func TestCapDaemonWaitForInterruptibles(t *testing.T) {
	database := setupDaemonTestDB(t)
	longWait := time.Minute

	if got := capDaemonWaitForInterruptibles(database, longWait); got != longWait {
		t.Fatalf("wait without interruptibles = %s, want %s", got, longWait)
	}

	if _, err := db.CreateLaunch(database, &db.Launch{
		Status:       db.LaunchStatusRunning,
		Provider:     "vastai",
		InstanceType: cloud.InstanceTypeInterruptible,
	}); err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}

	if got := capDaemonWaitForInterruptibles(database, longWait); got != daemonInterruptiblePollInterval {
		t.Fatalf("wait with interruptible = %s, want %s", got, daemonInterruptiblePollInterval)
	}
}

func TestRunDaemonHostSyncTimesOut(t *testing.T) {
	oldSyncAll := daemonSyncAll
	oldGrace := daemonPrePassSyncGrace
	t.Cleanup(func() {
		daemonSyncAll = oldSyncAll
		daemonPrePassSyncGrace = oldGrace
	})

	daemonPrePassSyncGrace = 0
	workerStopped := make(chan struct{})
	daemonSyncAll = func(_ *sql.DB, _ *config.Config, opts syncorch.SyncOptions) syncorch.SyncResult {
		defer close(workerStopped)
		<-opts.Context.Done()
		return syncorch.SyncResult{AllCompleted: false}
	}

	start := time.Now()
	result := runDaemonHostSync(context.Background(), nil, nil, syncorch.SyncOptions{
		HostTimeout:  10 * time.Millisecond,
		CloudMode:    syncorch.CloudBounded,
		CloudTimeout: 10 * time.Millisecond,
	})
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Fatalf("runDaemonHostSync took %s, want bounded return", elapsed)
	}
	if result.AllCompleted {
		t.Fatal("AllCompleted = true, want false after timeout")
	}
	select {
	case <-workerStopped:
	default:
		t.Fatal("daemonSyncAll was still running after runDaemonHostSync returned")
	}
}

func TestDaemonHostSyncStopsInFlightRefresh(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	database := setupDaemonTestDB(t)
	oldSyncAll := daemonSyncAll
	t.Cleanup(func() { daemonSyncAll = oldSyncAll })

	entered := make(chan struct{})
	returned := make(chan struct{})
	daemonSyncAll = func(_ *sql.DB, _ *config.Config, opts syncorch.SyncOptions) syncorch.SyncResult {
		defer close(returned)
		close(entered)
		<-opts.Context.Done()
		return syncorch.SyncResult{AllCompleted: false}
	}
	stop := startDaemonHostSync(context.Background(), database, &config.Config{})
	t.Cleanup(stop)
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("host refresh did not start")
	}
	stop()
	select {
	case <-returned:
	default:
		t.Fatal("host refresh outlived its worker shutdown")
	}
}

func TestDaemonHostSyncRetriesWhileWakeStateIsUnavailable(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	database := setupDaemonTestDB(t)
	database.SetMaxOpenConns(1)
	oldSyncAll := daemonSyncAll
	t.Cleanup(func() { daemonSyncAll = oldSyncAll })
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	var held *sql.Conn
	defer func() {
		if held != nil {
			_ = held.Close()
		}
	}()
	var holdErr error
	refreshes := 0
	daemonSyncAll = func(database *sql.DB, _ *config.Config, opts syncorch.SyncOptions) syncorch.SyncResult {
		refreshes++
		if refreshes == 1 {
			held, holdErr = database.Conn(opts.Context)
			if holdErr != nil {
				cancel()
			}
		} else {
			cancel()
		}
		return syncorch.SyncResult{AllCompleted: true}
	}
	runDaemonHostSyncLoop(ctx, database, &config.Config{})
	if holdErr != nil {
		t.Fatal(holdErr)
	}
	if refreshes != 2 {
		t.Fatalf("host synchronization ran %d times; an unavailable cadence observation prevented its retry", refreshes)
	}
}

func TestRunDaemonPassRetriesLifecycleHooks(t *testing.T) {
	database := setupDaemonTestDB(t)
	now := time.Now()
	if _, err := db.ClaimLifecycleHookDeliveries(context.Background(), database, "daemon-test", 0, 0, now, time.Minute, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RecordQueued(database, "test-host", t.TempDir(), "true", "daemon event"); err != nil {
		t.Fatal(err)
	}
	out := t.TempDir() + "/handled"
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{{
		ID:      "daemon-test",
		Command: []string{"sh", "-c", `cat >/dev/null; : > "$1"; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"handled"}'`, "hook", out},
	}}}}

	oldSyncAll := daemonSyncAll
	t.Cleanup(func() { daemonSyncAll = oldSyncAll })
	daemonSyncAll = func(_ *sql.DB, _ *config.Config, _ syncorch.SyncOptions) syncorch.SyncResult {
		return syncorch.SyncResult{AllCompleted: true}
	}

	runDaemonPass(context.Background(), database, cfg, 1, orchestration.PassRefreshOnly, campaign.AwaitNeeds())
	if _, err := os.Stat(out); err != nil {
		t.Fatalf("daemon pass did not retry hook delivery: %v", err)
	}
}

func TestReleaseDaemonAutopilotClaimClearsStoppedDaemonPID(t *testing.T) {
	database := setupDaemonTestDB(t)
	const daemonPID = 4242
	claimed, paused, existing, err := db.TryClaimAutopilotPass(database, daemonPID, "daemon/4242", "host", time.Minute, db.BinaryIdentity{})
	if err != nil {
		t.Fatalf("TryClaimAutopilotPass: %v", err)
	}
	if !claimed || paused || existing != nil {
		t.Fatalf("claim = %v paused = %v existing = %+v, want fresh claim", claimed, paused, existing)
	}

	if err := releaseDaemonAutopilotClaim(daemonPID, "daemon stopped"); err != nil {
		t.Fatalf("releaseDaemonAutopilotClaim: %v", err)
	}

	state, err := db.LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state.ActiveRunnerPID != 0 || !state.PassStartedAt.IsZero() || !state.LastHeartbeat.IsZero() {
		t.Fatalf("active autopilot state = %+v, want cleared", state)
	}
	if state.LastPassSummary != "daemon stopped" {
		t.Fatalf("last pass summary = %q, want daemon stopped", state.LastPassSummary)
	}
}

func TestReleaseDaemonAutopilotClaimDoesNotClearOtherPID(t *testing.T) {
	database := setupDaemonTestDB(t)
	const daemonPID = 4242
	claimed, _, _, err := db.TryClaimAutopilotPass(database, daemonPID, "daemon/4242", "host", time.Minute, db.BinaryIdentity{})
	if err != nil {
		t.Fatalf("TryClaimAutopilotPass: %v", err)
	}
	if !claimed {
		t.Fatal("expected fresh autopilot claim")
	}

	if err := releaseDaemonAutopilotClaim(9999, "daemon stopped"); err != nil {
		t.Fatalf("releaseDaemonAutopilotClaim: %v", err)
	}

	state, err := db.LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state.ActiveRunnerPID != daemonPID {
		t.Fatalf("active runner pid = %d, want %d", state.ActiveRunnerPID, daemonPID)
	}
}

func TestDaemonSyncCadence(t *testing.T) {
	busy := orchestration.WakeSnapshot{ActiveJobs: 1}
	quiet := orchestration.WakeSnapshot{}
	adaptive := orchestration.AutopilotCooldownIdle

	tests := []struct {
		name             string
		snapshot         orchestration.WakeSnapshot
		wait             time.Duration
		syncIncomplete   bool
		incompleteStreak int
		want             time.Duration
	}{
		{
			name:     "work in flight keeps the adaptive cadence",
			snapshot: busy,
			wait:     adaptive,
			want:     adaptive,
		},
		{
			name:     "quiet system backs off to the quiet interval",
			snapshot: quiet,
			wait:     adaptive,
			want:     daemonQuietSyncInterval,
		},
		{
			// An unreachable host leaves its state unknown. Unknown is a
			// reason to look again soon, not a reason to stand down — the
			// system may only look quiet because we could not see it.
			name:             "first incomplete sync holds the short cadence even when quiet",
			snapshot:         quiet,
			wait:             adaptive,
			syncIncomplete:   true,
			incompleteStreak: 1,
			want:             adaptive,
		},
		{
			name:             "second consecutive incomplete sync backs off",
			snapshot:         quiet,
			wait:             adaptive,
			syncIncomplete:   true,
			incompleteStreak: 2,
			want:             2 * adaptive,
		},
		{
			name:             "third consecutive incomplete sync doubles again",
			snapshot:         quiet,
			wait:             adaptive,
			syncIncomplete:   true,
			incompleteStreak: 3,
			want:             4 * adaptive,
		},
		{
			name:             "escalation caps at the quiet interval",
			snapshot:         quiet,
			wait:             adaptive,
			syncIncomplete:   true,
			incompleteStreak: 6,
			want:             daemonQuietSyncInterval,
		},
		{
			// A completed sync resets the streak: a leftover positive streak
			// must not keep escalating a quiet, synced system.
			name:             "a completed sync resets the streak",
			snapshot:         quiet,
			wait:             adaptive,
			incompleteStreak: 4,
			want:             daemonQuietSyncInterval,
		},
		{
			name:             "work in flight keeps the short cadence despite a long streak",
			snapshot:         busy,
			wait:             adaptive,
			syncIncomplete:   true,
			incompleteStreak: 7,
			want:             adaptive,
		},
		{
			name:     "a cooldown longer than the quiet interval is not shortened",
			snapshot: quiet,
			wait:     2 * daemonQuietSyncInterval,
			want:     2 * daemonQuietSyncInterval,
		},
		{
			name:             "incomplete sync never shortens a cooldown above the quiet interval",
			snapshot:         quiet,
			wait:             2 * daemonQuietSyncInterval,
			syncIncomplete:   true,
			incompleteStreak: 3,
			want:             2 * daemonQuietSyncInterval,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := daemonSyncCadence(tc.snapshot, tc.wait, tc.syncIncomplete, tc.incompleteStreak)
			if got != tc.want {
				t.Errorf("daemonSyncCadence = %s, want %s", got, tc.want)
			}
		})
	}
}

// Every field that makes a snapshot non-quiet must be one the daemon would
// want to sync for. A field missing from Quiet() lets the daemon back off to
// the five-minute cadence while work is in flight.
func TestWakeSnapshotQuietCoversEveryWorkSignal(t *testing.T) {
	tests := []struct {
		name     string
		snapshot orchestration.WakeSnapshot
	}{
		{name: "unplaced job", snapshot: orchestration.WakeSnapshot{UnplacedJobs: 1}},
		{name: "active job", snapshot: orchestration.WakeSnapshot{ActiveJobs: 1}},
		{name: "live launch", snapshot: orchestration.WakeSnapshot{LiveLaunches: 1}},
		{name: "open placement intent", snapshot: orchestration.WakeSnapshot{OpenPlacementIntents: 1}},
		{name: "open move intent", snapshot: orchestration.WakeSnapshot{OpenMoveIntents: 1}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if tc.snapshot.Quiet() {
				t.Errorf("%+v reads as quiet; the daemon would back off while work is in flight", tc.snapshot)
			}
		})
	}
	if !(orchestration.WakeSnapshot{}).Quiet() {
		t.Error("an empty snapshot must read as quiet")
	}
}

// The daemon's per-pass log line reports how long it will sleep, so it must be
// computed from the wait the loop actually applies rather than the autopilot
// cooldown alone.
func TestDaemonEffectiveWait(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	fullBackstop := now.Add(orchestration.AutopilotQuietBackstop)
	tests := []struct {
		name             string
		wait             time.Duration
		quietWait        time.Duration
		timerRunsPass    bool
		planningDeadline time.Time
		want             time.Duration
	}{
		{
			name:             "armed timer shorter than the sync cadence wins",
			wait:             orchestration.AutopilotCooldownProgress,
			quietWait:        daemonQuietSyncInterval,
			timerRunsPass:    true,
			planningDeadline: fullBackstop,
			want:             orchestration.AutopilotCooldownProgress,
		},
		{
			name:             "unarmed timer leaves the sync cadence",
			wait:             orchestration.AutopilotCooldownIdle,
			quietWait:        daemonQuietSyncInterval,
			timerRunsPass:    false,
			planningDeadline: fullBackstop,
			want:             daemonQuietSyncInterval,
		},
		{
			name:             "sync cadence shorter than the cooldown wins",
			wait:             orchestration.AutopilotCooldownError,
			quietWait:        orchestration.AutopilotCooldownIdle,
			timerRunsPass:    true,
			planningDeadline: fullBackstop,
			want:             orchestration.AutopilotCooldownIdle,
		},
		{
			name:             "planning deadline bounds a wait with nothing else armed",
			planningDeadline: fullBackstop,
			want:             orchestration.AutopilotQuietBackstop,
		},
		{
			name:             "planning deadline caps a longer cadence",
			quietWait:        2 * orchestration.AutopilotQuietBackstop,
			planningDeadline: fullBackstop,
			want:             orchestration.AutopilotQuietBackstop,
		},
		{
			// After refresh-only iterations the deadline is closer than a
			// full backstop; the reported wait must say so.
			name:             "a partly spent planning deadline caps the sync cadence",
			wait:             orchestration.AutopilotCooldownIdle,
			quietWait:        daemonQuietSyncInterval,
			planningDeadline: now.Add(2 * time.Minute),
			want:             2 * time.Minute,
		},
		{
			name:             "a passed planning deadline reports no wait",
			quietWait:        daemonQuietSyncInterval,
			planningDeadline: now.Add(-time.Second),
			want:             0,
		},
		{
			name:          "a paused daemon reports its paused cadence",
			wait:          autopilotRunPausedWait,
			quietWait:     daemonQuietSyncInterval,
			timerRunsPass: true,
			want:          autopilotRunPausedWait,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := daemonEffectiveWait(tc.wait, tc.quietWait, tc.timerRunsPass, tc.planningDeadline, now)
			if got != tc.want {
				t.Errorf("daemonEffectiveWait(%s, %s, %v, deadline %v) = %s, want %s",
					tc.wait, tc.quietWait, tc.timerRunsPass, tc.planningDeadline, got, tc.want)
			}
		})
	}
}

func TestNextIncompleteSyncStreak(t *testing.T) {
	if got := nextIncompleteSyncStreak(0, true); got != 1 {
		t.Errorf("first incomplete sync: streak = %d, want 1", got)
	}
	if got := nextIncompleteSyncStreak(3, true); got != 4 {
		t.Errorf("consecutive incomplete sync: streak = %d, want 4", got)
	}
	if got := nextIncompleteSyncStreak(3, false); got != 0 {
		t.Errorf("completed sync must reset the streak: streak = %d, want 0", got)
	}
}

func TestRunDaemonPassCountsHookDispatchInItsDuration(t *testing.T) {
	database := setupDaemonTestDB(t)
	if _, err := db.ClaimLifecycleHookDeliveries(context.Background(), database, "slow", 0, 0, time.Now().Add(-time.Minute), time.Minute, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RecordQueued(database, "test-host", t.TempDir(), "true", "daemon event"); err != nil {
		t.Fatal(err)
	}
	cfg := &config.Config{Events: config.EventsConfig{Hooks: []config.EventHookConfig{{
		ID:      "slow",
		Command: []string{"sh", "-c", `cat >/dev/null; sleep 0.3; printf '%s\n' '{"schema_version":"weft-hook-ack/v1","disposition":"handled"}'`},
	}}}}
	oldSyncAll := daemonSyncAll
	t.Cleanup(func() { daemonSyncAll = oldSyncAll })
	daemonSyncAll = func(_ *sql.DB, _ *config.Config, _ syncorch.SyncOptions) syncorch.SyncResult {
		return syncorch.SyncResult{AllCompleted: true}
	}

	before := time.Now()
	result := runDaemonPass(context.Background(), database, cfg, 1, orchestration.PassRefreshOnly, campaign.AwaitNeeds())
	if result.started.After(before.Add(100 * time.Millisecond)) {
		t.Fatalf("pass started %s after the call; hook dispatch is outside its duration", result.started.Sub(before))
	}
	if !result.hooksRan || result.hookSummary.Delivered != 1 || result.hookDuration < 300*time.Millisecond {
		t.Fatalf("hook report = ran %v %+v in %s, want one 300ms delivery", result.hooksRan, result.hookSummary, result.hookDuration)
	}
	out := captureStdout(t, func() { emitDaemonPass(result, time.Minute) })
	if !strings.Contains(out, "hooks=1") || !strings.Contains(out, "hookdur=") {
		t.Fatalf("pass line = %q, want hook count and duration", out)
	}
}

func TestRunDaemonPassSettlesPassedLegacyNotifications(t *testing.T) {
	database := setupDaemonTestDB(t)
	if _, err := db.ClaimLifecycleHookDeliveries(context.Background(), database, "notifications/legacy", 0, -1, time.Now().Add(-time.Hour), time.Minute, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.RecordQueued(database, "test-host", t.TempDir(), "true", "never dispatched"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ClaimLifecycleHookDeliveries(context.Background(), database, "notifications/legacy", 0, -1, time.Now(), time.Minute, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_lifecycle_events SET occurred_at = ?`, time.Now().Add(-2*time.Hour).Unix()); err != nil {
		t.Fatal(err)
	}
	oldSyncAll := daemonSyncAll
	t.Cleanup(func() { daemonSyncAll = oldSyncAll })
	daemonSyncAll = func(_ *sql.DB, _ *config.Config, _ syncorch.SyncOptions) syncorch.SyncResult {
		return syncorch.SyncResult{AllCompleted: true}
	}

	// No structured hooks are configured; the sweep still runs.
	runDaemonPass(context.Background(), database, &config.Config{}, 1, orchestration.PassRefreshOnly, campaign.AwaitNeeds())

	var pending int
	if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_hook_deliveries WHERE hook_id = 'notifications/legacy' AND state = 'pending'`).Scan(&pending); err != nil {
		t.Fatal(err)
	}
	if pending != 0 {
		t.Fatalf("pending legacy deliveries after a daemon pass = %d, want 0", pending)
	}
}
