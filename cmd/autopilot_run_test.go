package cmd

import (
	"context"
	"testing"
	"time"

	"github.com/osteele/weft/internal/orchestration"
)

// The pass classification, timer policy, and wake snapshot are shared with the
// daemon and the TUI; they are tested in internal/orchestration/dispatch_test.go.
// What remains here is the headless runner's own presentation and wiring.

func TestAnyBlockedReason(t *testing.T) {
	if got := anyBlockedReason(nil); got != "" {
		t.Errorf("nil map: got %q, want empty", got)
	}
	if got := anyBlockedReason(map[int64]string{1: "  ", 2: ""}); got != "" {
		t.Errorf("blank reasons: got %q, want empty", got)
	}
	if got := anyBlockedReason(map[int64]string{1: " hello "}); got != "hello" {
		t.Errorf("trimmed: got %q, want %q", got, "hello")
	}
}

func TestClassifyAutopilotPassDelegatesToSharedPolicy(t *testing.T) {
	pausedWait := 42 * time.Second
	result := &orchestration.GroupedAutoPilotResult{Launched: 1}

	gotOutcome, gotWait := classifyAutopilotPass(result, nil, pausedWait)
	wantOutcome, wantWait := orchestration.ClassifyPass(result, nil, pausedWait)
	if gotOutcome != wantOutcome || gotWait != wantWait {
		t.Fatalf("classifyAutopilotPass = (%q, %s), want (%q, %s)",
			gotOutcome, gotWait, wantOutcome, wantWait)
	}
}

// The runners' shared wait ends at the planning deadline even when its
// cooldown is far longer — here with no change source, the fallback a runner
// takes when its database watch could not be opened.
func TestAutopilotWaitEndsAtPlanningDeadline(t *testing.T) {
	baseline := autopilotWakeSnapshot{LifecycleID: 3}
	start := time.Now()
	snapshot, reason := waitForAutopilotInvalidation(context.Background(), autopilotWaitParams{
		baseline:         baseline,
		wait:             time.Hour,
		planningDeadline: start.Add(20 * time.Millisecond),
	})
	if reason != orchestration.WakeBackstop || snapshot != baseline {
		t.Fatalf("wait = (%+v, %q), want (baseline, %q)", snapshot, reason, orchestration.WakeBackstop)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("wait took %s, want it cut at the 20ms planning deadline", elapsed)
	}
}

// A paused runner has no planning deadline, so its wait is its paused
// cadence; a passed deadline from before the pause must not end it at once.
func TestAutopilotWaitPausedKeepsItsCadence(t *testing.T) {
	liveness := orchestration.NewPlanningLiveness(orchestration.AutopilotQuietBackstop, time.Now().Add(-time.Hour))
	liveness.Record(orchestration.PassPlanning, outcomePaused, time.Now())

	const pausedWait = 30 * time.Millisecond
	start := time.Now()
	_, reason := waitForAutopilotInvalidation(context.Background(), autopilotWaitParams{
		wait:             pausedWait,
		timerRunsPass:    autopilotTimerRunsPass(outcomePaused, nil),
		planningDeadline: liveness.Deadline(),
	})
	if reason != orchestration.WakeTimer {
		t.Fatalf("paused wait reason = %q, want %q", reason, orchestration.WakeTimer)
	}
	if elapsed := time.Since(start); elapsed < pausedWait {
		t.Fatalf("paused wait returned after %s, before its %s cadence", elapsed, pausedWait)
	}
}
