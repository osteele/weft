package orchestration

import (
	"context"
	"errors"
	"testing"
	"time"
)

// The daemon wakes on its own refresh cadence and treats an unarmed timer
// wake as refresh-only. Before the planning deadline was anchored to the last
// planning pass, each of those waits restarted the backstop, so a refresh
// cadence shorter than the backstop postponed planning forever. This drives
// the real wait with the daemon's schedule: quiet 10ms, backstop 40ms.
func TestRepeatedQuietRefreshCannotStarvePlanning(t *testing.T) {
	const quiet = 10 * time.Millisecond
	const backstop = 40 * time.Millisecond
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	start := clock.now
	baseline := WakeSnapshot{LifecycleID: 7}
	liveness := NewPlanningLiveness(backstop, start)

	var modes []PassMode
	var reasons []WakeReason
	for i := 0; i < 50; i++ {
		_, reason := WaitForInvalidation(context.Background(), InvalidationOptions{
			Waiter:           &scriptedWaiter{clock: clock},
			ReadSnapshot:     func(context.Context) (WakeSnapshot, error) { return baseline, nil },
			Baseline:         baseline,
			Wait:             AutopilotCooldownIdle,
			TimerRunsPass:    false,
			QuietWait:        quiet,
			PlanningDeadline: liveness.Deadline(),
			Debounce:         2 * time.Second,
			Now:              clock.Now,
		})
		reasons = append(reasons, reason)
		mode := NextPassMode(reason, false)
		modes = append(modes, mode)
		liveness.Record(mode, OutcomeIdle, clock.now)
		if mode == PassPlanning {
			break
		}
	}

	if got := modes[len(modes)-1]; got != PassPlanning {
		t.Fatalf("no planning pass in %d quiet refresh iterations (reasons %v); the refresh cadence starved planning", len(modes), reasons)
	}
	if elapsed := clock.now.Sub(start); elapsed != backstop {
		t.Fatalf("planning pass ran after %s, want exactly the backstop %s", elapsed, backstop)
	}
	wantReasons := []WakeReason{WakeTimer, WakeTimer, WakeTimer, WakeBackstop}
	if len(reasons) != len(wantReasons) {
		t.Fatalf("wake reasons = %v, want %v", reasons, wantReasons)
	}
	for i := range wantReasons {
		if reasons[i] != wantReasons[i] {
			t.Fatalf("wake reasons = %v, want %v (the planning deadline wins its tie with the quiet timer)", reasons, wantReasons)
		}
	}
	if got, want := liveness.Deadline(), start.Add(2*backstop); !got.Equal(want) {
		t.Fatalf("deadline after the planning pass = %v, want %v (re-armed from the pass)", got, want)
	}
}

// The same schedule on the real clock and a waiter that really sleeps, as in
// the original reproduction. The bound is generous; the defect never fired.
func TestRepeatedQuietRefreshReachesPlanningOnRealClock(t *testing.T) {
	const quiet = 10 * time.Millisecond
	const backstop = 40 * time.Millisecond
	start := time.Now()
	liveness := NewPlanningLiveness(backstop, start)
	baseline := WakeSnapshot{LifecycleID: 7}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	timerWakes := 0
	for ctx.Err() == nil {
		_, reason := WaitForInvalidation(ctx, InvalidationOptions{
			Waiter:           sleepingWaiter{},
			ReadSnapshot:     func(context.Context) (WakeSnapshot, error) { return baseline, nil },
			Baseline:         baseline,
			Wait:             AutopilotCooldownIdle,
			QuietWait:        quiet,
			PlanningDeadline: liveness.Deadline(),
		})
		if reason == WakeBackstop {
			if elapsed := time.Since(start); elapsed < backstop {
				t.Fatalf("backstop after %s, before the %s deadline", elapsed, backstop)
			}
			if timerWakes == 0 {
				t.Fatal("no quiet refresh wakes before the backstop; the fixture did not exercise the refresh cadence")
			}
			return
		}
		if reason != WakeTimer {
			t.Fatalf("reason = %q, want quiet timer wakes until the backstop", reason)
		}
		timerWakes++
		liveness.Record(NextPassMode(reason, false), OutcomeIdle, time.Now())
	}
	t.Fatalf("no backstop within 5s after %d quiet refresh wakes", timerWakes)
}

// sleepingWaiter reports no changes; it only sleeps out the caller's wait.
type sleepingWaiter struct{}

func (sleepingWaiter) Wait(ctx context.Context, maxWait time.Duration) (bool, error) {
	if maxWait <= 0 {
		<-ctx.Done()
		return false, ctx.Err()
	}
	t := time.NewTimer(maxWait)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false, ctx.Err()
	case <-t.C:
		return false, nil
	}
}

func TestPlanningLivenessRecord(t *testing.T) {
	const backstop = time.Minute
	start := time.Unix(1_700_000_000, 0)
	later := start.Add(25 * time.Second)

	tests := []struct {
		name    string
		mode    PassMode
		outcome PassOutcome
		want    time.Time
	}{
		{name: "planning progress re-arms", mode: PassPlanning, outcome: OutcomeProgress, want: later.Add(backstop)},
		{name: "planning idle re-arms", mode: PassPlanning, outcome: OutcomeIdle, want: later.Add(backstop)},
		{name: "planning blocked re-arms", mode: PassPlanning, outcome: OutcomeBlockedMarket, want: later.Add(backstop)},
		{name: "planning error re-arms", mode: PassPlanning, outcome: OutcomeError, want: later.Add(backstop)},
		{name: "busy slot holder is planning", mode: PassPlanning, outcome: OutcomeBusy, want: later.Add(backstop)},
		{name: "paused has no deadline", mode: PassPlanning, outcome: OutcomePaused, want: time.Time{}},
		{name: "refresh-only never moves it", mode: PassRefreshOnly, outcome: OutcomeIdle, want: start.Add(backstop)},
		{name: "refresh-only progress never moves it", mode: PassRefreshOnly, outcome: OutcomeProgress, want: start.Add(backstop)},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			liveness := NewPlanningLiveness(backstop, start)
			liveness.Record(tc.mode, tc.outcome, later)
			if got := liveness.Deadline(); !got.Equal(tc.want) {
				t.Fatalf("Deadline() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestPlanningLivenessIsMonotonic(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	liveness := NewPlanningLiveness(time.Minute, start)
	liveness.Record(PassPlanning, OutcomeIdle, start.Add(30*time.Second))
	liveness.Record(PassPlanning, OutcomeIdle, start.Add(10*time.Second))
	if got, want := liveness.Deadline(), start.Add(90*time.Second); !got.Equal(want) {
		t.Fatalf("Deadline() = %v, want %v: a clock reading from the past must not pull it back", got, want)
	}
}

// A pass that finds the autopilot paused does not count, and resuming re-arms
// the deadline from the first pass that does.
func TestPlanningLivenessResumeRearms(t *testing.T) {
	start := time.Unix(1_700_000_000, 0)
	liveness := NewPlanningLiveness(time.Minute, start)
	liveness.Record(PassPlanning, OutcomePaused, start.Add(time.Hour))
	liveness.Record(PassRefreshOnly, OutcomeIdle, start.Add(2*time.Hour))
	if got := liveness.Deadline(); !got.IsZero() {
		t.Fatalf("Deadline() while paused = %v, want none", got)
	}
	resumed := start.Add(3 * time.Hour)
	liveness.Record(PassPlanning, OutcomeIdle, resumed)
	if got, want := liveness.Deadline(), resumed.Add(time.Minute); !got.Equal(want) {
		t.Fatalf("Deadline() after resume = %v, want %v", got, want)
	}
}

// A paused runner's planning deadline has long passed. If the wait still
// honored it, every wait would end at once and the runner would spin; a
// paused runner keeps its paused cadence, and the wake it gets re-checks the
// pause rather than placing.
func TestPausedRunnerDoesNotSpinOnPassedDeadline(t *testing.T) {
	const pausedWait = 30 * time.Second
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	liveness := NewPlanningLiveness(AutopilotQuietBackstop, clock.now.Add(-time.Hour))
	baseline := WakeSnapshot{LifecycleID: 7}

	for i := 0; i < 5; i++ {
		outcome, wait := ClassifyPass(nil, ErrAutopilotPaused, pausedWait)
		liveness.Record(PassPlanning, outcome, clock.now)
		timerRunsPass := TimerRunsPass(outcome, nil)
		start := clock.now
		_, reason := WaitForInvalidation(context.Background(), InvalidationOptions{
			Waiter:           &scriptedWaiter{clock: clock},
			ReadSnapshot:     func(context.Context) (WakeSnapshot, error) { return baseline, nil },
			Baseline:         baseline,
			Wait:             wait,
			TimerRunsPass:    timerRunsPass,
			QuietWait:        5 * time.Minute,
			PlanningDeadline: liveness.Deadline(),
			Debounce:         2 * time.Second,
			Now:              clock.Now,
		})
		if reason != WakeTimer {
			t.Fatalf("paused wait %d ended with %q, want the paused timer", i, reason)
		}
		if elapsed := clock.now.Sub(start); elapsed != pausedWait {
			t.Fatalf("paused wait %d lasted %s, want the paused cadence %s", i, elapsed, pausedWait)
		}
		// The wake re-checks the pause through the gated planner, which is
		// what refuses placement; it is never a refresh that skips the check.
		if mode := NextPassMode(reason, timerRunsPass); mode != PassPlanning {
			t.Fatalf("paused wake mode = %q, want %q so the pause is re-checked", mode, PassPlanning)
		}
	}
}

// A snapshot read stuck behind pool contention must not hold the wait past
// the planning deadline. The cut-off read reports no state.
func TestWaitForInvalidationBoundsBlockedReadAtPlanningDeadline(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	baseline := WakeSnapshot{LifecycleID: 7}
	reported := 0
	released := make(chan struct{})
	defer close(released)

	// 50ms of the planning deadline remain when the notification arrives.
	snapshot, reason := WaitForInvalidation(context.Background(), InvalidationOptions{
		Waiter:           &scriptedWaiter{clock: clock, steps: []waiterStep{{after: time.Second, changed: true}}},
		ReadSnapshot:     blockingRead(t, released),
		Baseline:         baseline,
		Wait:             AutopilotCooldownIdle,
		PlanningDeadline: clock.now.Add(time.Second + 50*time.Millisecond),
		Debounce:         2 * time.Second,
		Now:              clock.Now,
		OnError:          func(error) { reported++ },
	})

	if reason != WakeBackstop {
		t.Fatalf("reason = %q, want %q — a blocked read must not defeat the planning deadline", reason, WakeBackstop)
	}
	if snapshot != baseline {
		t.Fatalf("snapshot = %+v, want the baseline: a cut-off read has no state", snapshot)
	}
	if reported != 0 {
		t.Fatalf("OnError calls = %d, want 0: the deadline ended the read, the source did not fail", reported)
	}
}

// When the daemon's quiet timer comes before the planning deadline, a blocked
// read is cut at the quiet timer instead and reports it.
func TestWaitForInvalidationBoundsBlockedReadAtQuietTimer(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	baseline := WakeSnapshot{LifecycleID: 7}
	released := make(chan struct{})
	defer close(released)

	snapshot, reason := WaitForInvalidation(context.Background(), InvalidationOptions{
		Waiter:           &scriptedWaiter{clock: clock, steps: []waiterStep{{after: time.Second, changed: true}}},
		ReadSnapshot:     blockingRead(t, released),
		Baseline:         baseline,
		Wait:             AutopilotCooldownIdle,
		QuietWait:        time.Second + 50*time.Millisecond,
		PlanningDeadline: clock.now.Add(AutopilotQuietBackstop),
		Debounce:         2 * time.Second,
		Now:              clock.Now,
	})

	if reason != WakeTimer || snapshot != baseline {
		t.Fatalf("blocked read = (%+v, %q), want (baseline, %q)", snapshot, reason, WakeTimer)
	}
}

// The headless runner's quiet-timeout probe (a cloud sync) is bounded the same
// way.
func TestWaitForInvalidationBoundsBlockedProbeAtPlanningDeadline(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	baseline := WakeSnapshot{LifecycleID: 7}

	snapshot, reason := WaitForInvalidation(context.Background(), InvalidationOptions{
		Waiter:           &scriptedWaiter{clock: clock},
		ReadSnapshot:     func(context.Context) (WakeSnapshot, error) { return WakeSnapshot{LifecycleID: 99}, nil },
		Baseline:         baseline,
		Wait:             time.Second,
		PlanningDeadline: clock.now.Add(time.Second + 50*time.Millisecond),
		Debounce:         2 * time.Second,
		Now:              clock.Now,
		OnQuietTimeout: func(probeCtx context.Context) bool {
			select {
			case <-probeCtx.Done():
				return true
			case <-time.After(5 * time.Second):
				t.Error("quiet-timeout probe was not bounded by the planning deadline")
				return false
			}
		},
	})

	if reason != WakeBackstop || snapshot != baseline {
		t.Fatalf("blocked probe = (%+v, %q), want (baseline, %q)", snapshot, reason, WakeBackstop)
	}
}

// A failed read is unknown state: the wait runs a pass and the caller keeps
// its previous baseline rather than a zero snapshot.
func TestWaitForInvalidationReadFailureKeepsBaseline(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	baseline := WakeSnapshot{LifecycleID: 7, ActiveJobs: 3}

	snapshot, reason := WaitForInvalidation(context.Background(), InvalidationOptions{
		Waiter:           &scriptedWaiter{clock: clock, steps: []waiterStep{{after: time.Second, changed: true}}},
		ReadSnapshot:     func(context.Context) (WakeSnapshot, error) { return WakeSnapshot{}, errors.New("database is locked") },
		Baseline:         baseline,
		Wait:             AutopilotCooldownIdle,
		PlanningDeadline: clock.now.Add(AutopilotQuietBackstop),
		Debounce:         2 * time.Second,
		Now:              clock.Now,
		OnError:          func(error) {},
	})

	if reason != WakeAction || snapshot != baseline {
		t.Fatalf("failed read = (%+v, %q), want (baseline %+v, %q)", snapshot, reason, baseline, WakeAction)
	}
}

// Cancellation while a bounded read is in flight ends the wait as done, not
// as a deadline or a failure.
func TestWaitForInvalidationCancelDuringBoundedRead(t *testing.T) {
	clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
	baseline := WakeSnapshot{LifecycleID: 7}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reported := 0

	snapshot, reason := WaitForInvalidation(ctx, InvalidationOptions{
		Waiter: &scriptedWaiter{clock: clock, steps: []waiterStep{{after: time.Second, changed: true}}},
		ReadSnapshot: func(readCtx context.Context) (WakeSnapshot, error) {
			cancel()
			<-readCtx.Done()
			return WakeSnapshot{}, readCtx.Err()
		},
		Baseline:         baseline,
		Wait:             AutopilotCooldownIdle,
		PlanningDeadline: clock.now.Add(AutopilotQuietBackstop),
		Debounce:         2 * time.Second,
		Now:              clock.Now,
		OnError:          func(error) { reported++ },
	})

	if reason != WakeDone || snapshot != baseline || reported != 0 {
		t.Fatalf("canceled read = (%+v, %q, %d errors), want (baseline, %q, 0)", snapshot, reason, reported, WakeDone)
	}
}

// A runner whose change source could not be opened sleeps instead of
// watching. The sleep still ends at the planning deadline.
func TestWaitWithoutWatcherHonorsPlanningDeadline(t *testing.T) {
	baseline := WakeSnapshot{LifecycleID: 7}

	t.Run("deadline ahead", func(t *testing.T) {
		start := time.Now()
		_, reason := WaitForInvalidation(context.Background(), InvalidationOptions{
			Baseline:         baseline,
			Wait:             time.Hour,
			PlanningDeadline: start.Add(20 * time.Millisecond),
		})
		if reason != WakeBackstop {
			t.Fatalf("reason = %q, want %q", reason, WakeBackstop)
		}
		if elapsed := time.Since(start); elapsed > 5*time.Second {
			t.Fatalf("watcherless wait took %s, want it cut at the 20ms planning deadline", elapsed)
		}
	})

	t.Run("deadline passed", func(t *testing.T) {
		_, reason := WaitForInvalidation(context.Background(), InvalidationOptions{
			Baseline:         baseline,
			Wait:             time.Hour,
			PlanningDeadline: time.Now().Add(-time.Second),
		})
		if reason != WakeBackstop {
			t.Fatalf("reason = %q, want %q", reason, WakeBackstop)
		}
	})

	t.Run("canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		_, reason := WaitForInvalidation(ctx, InvalidationOptions{
			Baseline:         baseline,
			Wait:             time.Hour,
			PlanningDeadline: time.Now().Add(-time.Second),
		})
		if reason != WakeDone {
			t.Fatalf("reason = %q, want %q: cancellation outranks a due deadline", reason, WakeDone)
		}
	})
}

func TestNextPassMode(t *testing.T) {
	tests := []struct {
		reason        WakeReason
		timerRunsPass bool
		want          PassMode
	}{
		{WakeAction, false, PassPlanning},
		{WakeBackstop, false, PassPlanning},
		{WakeTimer, true, PassPlanning},
		{WakeTimer, false, PassRefreshOnly},
	}
	for _, tc := range tests {
		if got := NextPassMode(tc.reason, tc.timerRunsPass); got != tc.want {
			t.Errorf("NextPassMode(%q, %v) = %q, want %q", tc.reason, tc.timerRunsPass, got, tc.want)
		}
	}
}

// blockingRead models a snapshot read waiting on a pool connection: it
// returns only when its context ends, or fails the test if that never happens.
func blockingRead(t *testing.T, released <-chan struct{}) func(context.Context) (WakeSnapshot, error) {
	t.Helper()
	return func(readCtx context.Context) (WakeSnapshot, error) {
		select {
		case <-readCtx.Done():
			return WakeSnapshot{}, readCtx.Err()
		case <-released:
			return WakeSnapshot{}, errors.New("test ended")
		case <-time.After(5 * time.Second):
			t.Error("snapshot read was not bounded by the wait's deadline")
			return WakeSnapshot{}, errors.New("unbounded read")
		}
	}
}
