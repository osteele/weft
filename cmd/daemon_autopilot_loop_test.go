package cmd

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/orchestration"
)

// advancingWaiter is a change source that never reports a change: each wait
// advances the shared fake clock by exactly the caller's maxWait.
type advancingWaiter struct {
	now *time.Time
}

func (w advancingWaiter) Wait(ctx context.Context, maxWait time.Duration) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	if maxWait <= 0 {
		return false, errors.New("daemon wait armed no deadline")
	}
	*w.now = w.now.Add(maxWait)
	return false, nil
}

// testDaemonLoop drives the daemon's real schedule through the shared wait on
// a fake clock. Only the pass and the snapshot read are scripted.
func testDaemonLoop(now *time.Time, read func(context.Context) (autopilotWakeSnapshot, error), runPass func(context.Context, int, orchestration.PassMode) daemonPassResult) daemonAutopilotLoop {
	clock := func() time.Time { return *now }
	return daemonAutopilotLoop{
		backstop:     orchestration.AutopilotQuietBackstop,
		now:          clock,
		runPass:      runPass,
		readSnapshot: read,
		wait: func(ctx context.Context, p autopilotWaitParams) (autopilotWakeSnapshot, autopilotWakeReason) {
			return orchestration.WaitForInvalidation(ctx, orchestration.InvalidationOptions{
				Waiter:           advancingWaiter{now: now},
				ReadSnapshot:     read,
				Baseline:         p.baseline,
				Wait:             p.wait,
				TimerRunsPass:    p.timerRunsPass,
				QuietWait:        p.quietWait,
				PlanningDeadline: p.planningDeadline,
				Debounce:         autopilotLifecycleDebounce,
				Now:              clock,
			})
		},
		emit: func(daemonPassResult, time.Duration) {},
	}
}

// daemonTestPass classifies an iteration the way runDaemonPass does: a
// refresh-only iteration never consults the planner, so planErr only applies
// to planning iterations.
func daemonTestPass(pass int, mode orchestration.PassMode, planErr error) daemonPassResult {
	var runErr error
	if mode == orchestration.PassPlanning {
		runErr = planErr
	}
	outcome, wait := classifyAutopilotPass(nil, runErr, autopilotRunPausedWait)
	return daemonPassResult{pass: pass, mode: mode, outcome: outcome, wait: wait, runErr: runErr}
}

func TestDaemonLoopBlockedPausedReadStillRechecksPause(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	baseline := autopilotWakeSnapshot{LifecycleID: 7, ActiveJobs: 1}
	passes := 0
	loop := daemonAutopilotLoop{
		backstop: time.Minute,
		now:      time.Now,
		runPass: func(_ context.Context, pass int, mode orchestration.PassMode) daemonPassResult {
			passes++
			if mode != orchestration.PassPlanning {
				t.Fatalf("pause recheck used %s, want planning", mode)
			}
			outcome := outcomePaused
			if passes == 2 {
				outcome = outcomeIdle
				cancel()
			}
			return daemonPassResult{pass: pass, mode: mode, outcome: outcome, wait: 10 * time.Millisecond}
		},
		readSnapshot: func(ctx context.Context) (autopilotWakeSnapshot, error) {
			<-ctx.Done()
			return autopilotWakeSnapshot{}, ctx.Err()
		},
		wait: func(ctx context.Context, p autopilotWaitParams) (autopilotWakeSnapshot, autopilotWakeReason) {
			if p.baseline != baseline {
				t.Fatalf("failed observation replaced the known baseline: %+v", p.baseline)
			}
			if ctx.Err() != nil {
				return p.baseline, autopilotWakeDone
			}
			return p.baseline, orchestration.WakeTimer
		},
		emit: func(daemonPassResult, time.Duration) {},
	}
	loop.run(ctx, baseline)
	if passes != 2 {
		t.Fatalf("completed %d pause checks, want resumed planning despite the blocked observation", passes)
	}
}

// The daemon refreshes on its own cadence and leaves a timer wake that the
// policy did not arm to refresh only. That cadence is shorter than the
// backstop, so a backstop that restarted with each wait never fired and the
// daemon stopped planning for as long as nothing else woke it.
func TestDaemonLoopRefreshCadenceCannotStarvePlanning(t *testing.T) {
	const backstop = orchestration.AutopilotQuietBackstop
	tests := []struct {
		name     string
		snapshot autopilotWakeSnapshot
	}{
		{name: "work in flight refreshes on the cooldown", snapshot: autopilotWakeSnapshot{ActiveJobs: 1}},
		{name: "quiet system refreshes on the quiet interval", snapshot: autopilotWakeSnapshot{}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Unix(1_700_000_000, 0)
			now := start
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()

			var planned []time.Time
			refreshes := 0
			read := func(context.Context) (autopilotWakeSnapshot, error) { return tc.snapshot, nil }
			loop := testDaemonLoop(&now, read, func(_ context.Context, pass int, mode orchestration.PassMode) daemonPassResult {
				if mode == orchestration.PassPlanning {
					planned = append(planned, now)
				} else {
					refreshes++
				}
				if now.Sub(start) >= 3*backstop || pass > 10_000 {
					cancel()
				}
				return daemonTestPass(pass, mode, nil)
			})
			loop.run(ctx, tc.snapshot)

			if refreshes == 0 {
				t.Fatal("no refresh-only iterations; the fixture did not exercise the refresh cadence")
			}
			want := []time.Time{start, start.Add(backstop), start.Add(2 * backstop), start.Add(3 * backstop)}
			if len(planned) != len(want) {
				t.Fatalf("planning passes at %v, want %v (%d refresh-only iterations ran)", offsets(start, planned), offsets(start, want), refreshes)
			}
			for i := range want {
				if !planned[i].Equal(want[i]) {
					t.Fatalf("planning passes at %v, want %v", offsets(start, planned), offsets(start, want))
				}
			}
		})
	}
}

// A pause that begins after the planning deadline was armed leaves that
// deadline in the past. Honoring it would end every paused wait at once; the
// daemon must instead keep its paused cadence and re-check the pause through
// the planner on every wake, never as a refresh that skips the check.
func TestDaemonLoopPausedDoesNotSpin(t *testing.T) {
	const backstop = orchestration.AutopilotQuietBackstop
	start := time.Unix(1_700_000_000, 0)
	pausedFrom := start.Add(5 * time.Minute)
	now := start
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	type iteration struct {
		at   time.Time
		mode orchestration.PassMode
	}
	var afterPause []iteration
	iterations := 0
	snapshot := autopilotWakeSnapshot{ActiveJobs: 1}
	read := func(context.Context) (autopilotWakeSnapshot, error) { return snapshot, nil }
	loop := testDaemonLoop(&now, read, func(_ context.Context, pass int, mode orchestration.PassMode) daemonPassResult {
		iterations++
		if iterations > 10_000 {
			cancel()
		}
		var planErr error
		if !now.Before(pausedFrom) {
			planErr = orchestration.ErrAutopilotPaused
			afterPause = append(afterPause, iteration{at: now, mode: mode})
		}
		if now.Sub(start) >= 4*backstop {
			cancel()
		}
		return daemonTestPass(pass, mode, planErr)
	})
	loop.run(ctx, snapshot)

	if iterations > 10_000 {
		t.Fatal("paused daemon spun: more than 10000 iterations")
	}
	// Only a planning iteration reads the pause flag. The first one after
	// the pause began is the pass the planning deadline forces, and by then
	// the deadline armed at start has passed.
	first := -1
	for i, it := range afterPause {
		if it.mode == orchestration.PassPlanning {
			first = i
			break
		}
	}
	if first < 0 {
		t.Fatal("no planning iteration observed the pause")
	}
	if !afterPause[first].at.Equal(start.Add(backstop)) {
		t.Fatalf("pause first observed at %s, want the forced planning pass at %s", afterPause[first].at.Sub(start), backstop)
	}
	paused := afterPause[first:]
	if len(paused) < 2 {
		t.Fatalf("paused iterations = %d, want the pause observed repeatedly", len(paused))
	}
	for i := 1; i < len(paused); i++ {
		if paused[i].mode != orchestration.PassPlanning {
			t.Fatalf("paused iteration %d was %q; a paused wake must re-check the pause", i, paused[i].mode)
		}
		if gap := paused[i].at.Sub(paused[i-1].at); gap != autopilotRunPausedWait {
			t.Fatalf("paused iterations %d and %d were %s apart, want the paused cadence %s", i-1, i, gap, autopilotRunPausedWait)
		}
	}
}

// The post-pass snapshot read is bounded by the planning deadline. A read
// stuck behind the pool fails there, the daemon keeps the state it knew, and
// the planning deadline still produces the next pass.
func TestDaemonLoopBlockedSnapshotReadKeepsBaseline(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	now := start
	known := autopilotWakeSnapshot{LifecycleID: 5, ActiveJobs: 2}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	reads := 0
	read := func(readCtx context.Context) (autopilotWakeSnapshot, error) {
		reads++
		if reads > 1 {
			return known, nil
		}
		select {
		case <-readCtx.Done():
			return autopilotWakeSnapshot{}, readCtx.Err()
		case <-time.After(5 * time.Second):
			t.Error("post-pass snapshot read was not bounded by the planning deadline")
			return autopilotWakeSnapshot{}, errors.New("unbounded read")
		}
	}
	var modes []orchestration.PassMode
	loop := testDaemonLoop(&now, read, func(_ context.Context, pass int, mode orchestration.PassMode) daemonPassResult {
		modes = append(modes, mode)
		if pass >= 2 {
			cancel()
		}
		return daemonTestPass(pass, mode, nil)
	})
	loop.backstop = 50 * time.Millisecond
	var baselines []autopilotWakeSnapshot
	wait := loop.wait
	loop.wait = func(ctx context.Context, p autopilotWaitParams) (autopilotWakeSnapshot, autopilotWakeReason) {
		baselines = append(baselines, p.baseline)
		return wait(ctx, p)
	}
	loop.run(ctx, known)

	if len(baselines) == 0 || baselines[0] != known {
		t.Fatalf("wait baselines = %+v, want the known snapshot %+v kept after the failed read", baselines, known)
	}
	if len(modes) < 2 || modes[1] != orchestration.PassPlanning {
		t.Fatalf("iteration modes = %v, want the planning deadline to force a planning pass", modes)
	}
	if elapsed := now.Sub(start); elapsed != loop.backstop {
		t.Fatalf("second pass after %s, want the %s planning deadline", elapsed, loop.backstop)
	}
}

// Canceling the daemon ends its loop from inside a wait.
func TestDaemonLoopStopsOnCancel(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	passes := 0
	read := func(context.Context) (autopilotWakeSnapshot, error) { return autopilotWakeSnapshot{}, nil }
	loop := testDaemonLoop(&now, read, func(_ context.Context, pass int, mode orchestration.PassMode) daemonPassResult {
		passes++
		cancel()
		return daemonTestPass(pass, mode, nil)
	})

	done := make(chan struct{})
	go func() {
		defer close(done)
		loop.run(ctx, autopilotWakeSnapshot{})
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("daemon loop did not stop after cancellation")
	}
	if passes != 1 {
		t.Fatalf("passes = %d, want 1", passes)
	}
}

// A planning iteration — including one the planning deadline forced — reads
// the pause flag before the planner and never reaches it while paused.
func TestRunDaemonPassPlanningWhilePausedNeverPlans(t *testing.T) {
	database := setupDaemonTestDB(t)
	if _, err := db.PauseAutopilot(database, "test", "hold placement"); err != nil {
		t.Fatalf("PauseAutopilot: %v", err)
	}
	if paused, err := orchestration.IsAutopilotPaused(database); err != nil || !paused {
		t.Fatalf("IsAutopilotPaused = %v, %v; the fixture did not pause the autopilot", paused, err)
	}

	result := runDaemonPass(context.Background(), database, &config.Config{}, 1, orchestration.PassPlanning, campaign.AwaitNeeds())

	if result.result != nil {
		t.Fatalf("paused planning iteration produced a pass result %+v", result.result)
	}
	if !errors.Is(result.runErr, orchestration.ErrAutopilotPaused) || result.outcome != outcomePaused {
		t.Fatalf("paused planning iteration = (%q, %v), want (%q, %v)", result.outcome, result.runErr, outcomePaused, orchestration.ErrAutopilotPaused)
	}
	if result.mode != orchestration.PassPlanning {
		t.Fatalf("mode = %q, want %q", result.mode, orchestration.PassPlanning)
	}
}

func offsets(start time.Time, times []time.Time) []time.Duration {
	out := make([]time.Duration, len(times))
	for i, at := range times {
		out[i] = at.Sub(start)
	}
	return out
}
