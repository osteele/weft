package campaign

import (
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// Regression: a flickering provider response (alive observation between dead
// observations) must reset the dead-confirm timer. Previously firstDeadAt was
// only cleared inside checkProviderDead, so a flicker would still reach the
// terminal action on the second dead observation if the first dead time had
// already aged past confirmTime.
func TestCheckInstance_LiveObservationResetsDeadConfirmTimer(t *testing.T) {
	r := NewReconciler()
	r.deadConfirmTime = 30 * time.Second
	ci := &db.Launch{
		ID:     42,
		Status: db.LaunchStatusRunning,
	}

	// 1) First pass: provider reports the instance terminal. Hysteresis
	//    starts the dead-confirm timer; no terminal action yet.
	action := r.CheckInstance(CheckInstanceParams{
		CI:           ci,
		ProviderInst: &cloud.Instance{ProviderID: "abc", Status: cloud.ProviderStatusExited},
		Now:          time.Now(),
	})
	if action.Kind != ActionNone {
		t.Fatalf("first dead observation: action.Kind = %d, want ActionNone", action.Kind)
	}
	if _, seen := r.firstDeadAt[ci.ID]; !seen {
		t.Fatalf("first dead observation should have started the dead-confirm timer")
	}

	// 2) Second pass: provider returns the instance alive. The timer must be
	//    cleared so a future dead stretch starts fresh.
	action = r.CheckInstance(CheckInstanceParams{
		CI: ci,
		ProviderInst: &cloud.Instance{
			ProviderID: "abc",
			Status:     cloud.ProviderStatusRunning,
		},
		Now: time.Now().Add(20 * time.Second),
	})
	if _, seen := r.firstDeadAt[ci.ID]; seen {
		t.Fatalf("alive observation should clear firstDeadAt for instance %d", ci.ID)
	}
	_ = action // step 7 doesn't fire when instance is alive; result is ActionNone
}

// Regression: an instance that disappeared 20s ago, came back briefly, then
// disappeared again should NOT be marked dead just because cumulative wall
// time since the first absence exceeds confirmTime. The hysteresis reset on
// alive observations forces a fresh stretch of consecutive dead observations.
func TestCheckInstance_FlickerDoesNotMarkDeadPrematurely(t *testing.T) {
	r := NewReconciler()
	r.deadConfirmTime = 30 * time.Second
	ci := &db.Launch{
		ID:     43,
		Status: db.LaunchStatusRunning,
	}
	t0 := time.Now()

	// Dead observation at t=0
	r.CheckInstance(CheckInstanceParams{CI: ci, ProviderInst: &cloud.Instance{ProviderID: "abc", Status: cloud.ProviderStatusExited}, Now: t0})
	// Alive observation at t=20s — resets timer
	r.CheckInstance(CheckInstanceParams{
		CI:           ci,
		ProviderInst: &cloud.Instance{ProviderID: "abc", Status: cloud.ProviderStatusRunning},
		Now:          t0.Add(20 * time.Second),
	})
	// Dead again at t=40s. Since the timer was reset, this should be the
	// first observation of a new dead stretch — not 40s into the old one.
	action := r.CheckInstance(CheckInstanceParams{CI: ci, ProviderInst: &cloud.Instance{ProviderID: "abc", Status: cloud.ProviderStatusExited}, Now: t0.Add(40 * time.Second)})
	if action.Kind == ActionProviderDead {
		t.Fatalf("flicker (dead→alive→dead within 40s) should not mark instance dead; got %d", action.Kind)
	}
}

func TestCheckInstance_ConfirmedProviderDeathOutranksTerminalRunningPhase(t *testing.T) {
	for _, tc := range []struct {
		name        string
		instance    *cloud.Instance
		err         error
		wantDestroy bool
	}{
		{name: "confirmed absent", err: cloud.ErrInstanceNotFound},
		{name: "observed exited", instance: &cloud.Instance{ProviderID: "fictional-instance", Status: cloud.ProviderStatusExited}, wantDestroy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 10, 23, 12, 0, 0, 0, time.UTC)
			terminalSince := now.Add(-5 * time.Minute) // conflict older than rule 3b's 2-minute window
			reconciler := NewReconciler()
			reconciler.deadConfirmTime = 30 * time.Second
			previousSignal := signalLivePhaseJobKill
			signals := 0
			signalLivePhaseJobKill = func(_, _ int64) { signals++ }
			t.Cleanup(func() { signalLivePhaseJobKill = previousSignal })
			// Terminal JobState: without the rule-6 deferral this exact
			// combination returned ActionSelfDestructFailed on the first dead
			// observation and destroyed the provider before rule 7's
			// dead-confirm hysteresis could absorb a single flapped reading.
			params := CheckInstanceParams{
				CI:                           &db.Launch{ID: 41, Status: db.LaunchStatusRunning},
				ProviderInst:                 tc.instance,
				ProviderErr:                  tc.err,
				InstancePhase:                "running:537",
				RunningPhaseJobID:            537,
				RunningPhaseJobStatus:        db.StatusFailed,
				RunningPhaseJobTerminalSince: &terminalSince,
				JobState: JobState{
					HasStartedJob:   true,
					AllJobsTerminal: true,
					AnyFailed:       true,
					LatestJobEnd:    now.Add(-5 * time.Minute).Unix(),
				},
				Now: now,
			}
			if action := reconciler.CheckInstance(params); action.Kind != ActionNone {
				t.Fatalf("first dead observation = %+v; want bounded confirmation, not a phase-conflict or terminal-job action", action)
			}
			params.Now = now.Add(20 * time.Second)
			if action := reconciler.CheckInstance(params); action.Kind != ActionNone {
				t.Fatalf("dead evidence held 20s (< confirmTime) = %+v; want no destruction before confirmation", action)
			}
			params.Now = now.Add(31 * time.Second)
			action := reconciler.CheckInstance(params)
			if action.Kind != ActionProviderDead {
				t.Fatalf("confirmed provider death masked by phase conflict or terminal jobs: %+v", action)
			}
			if action.TerminalStatus != db.LaunchStatusFailed {
				t.Fatalf("TerminalStatus = %q, want %q carried from the failed job outcome", action.TerminalStatus, db.LaunchStatusFailed)
			}
			if action.TerminationReason != db.TerminationReasonJobFailure {
				t.Fatalf("TerminationReason = %q, want %q", action.TerminationReason, db.TerminationReasonJobFailure)
			}
			if action.DestroyProvider != tc.wantDestroy {
				t.Fatalf("destroy=%v, want %v for the observed resource state", action.DestroyProvider, tc.wantDestroy)
			}
			if action.ResetJobs {
				t.Fatalf("the terminal job outcome closed the launch; ResetJobs would orphan the finished attempts")
			}
			if signals != 0 {
				t.Fatalf("sent %d job-stop signals to a confirmed non-running provider", signals)
			}
		})
	}
}

// Keep the original no-terminal-job regression alongside the terminal-job
// reproduction: confirmed provider death must still close through hysteresis
// when JobState carries no terminal outcome to preserve.
func TestCheckInstance_ConfirmedProviderDeathOutranksTerminalRunningPhaseWithoutTerminalJobs(t *testing.T) {
	for _, tc := range []struct {
		name        string
		instance    *cloud.Instance
		err         error
		wantDestroy bool
	}{
		{name: "confirmed absent", err: cloud.ErrInstanceNotFound},
		{name: "observed exited", instance: &cloud.Instance{ProviderID: "fictional-instance", Status: cloud.ProviderStatusExited}, wantDestroy: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			now := time.Date(2026, 10, 23, 12, 0, 0, 0, time.UTC)
			terminalSince := now.Add(-5 * time.Minute)
			reconciler := NewReconciler()
			reconciler.deadConfirmTime = 30 * time.Second
			params := CheckInstanceParams{
				CI:                           &db.Launch{ID: 46, Status: db.LaunchStatusRunning},
				ProviderInst:                 tc.instance,
				ProviderErr:                  tc.err,
				InstancePhase:                "running:537",
				RunningPhaseJobID:            537,
				RunningPhaseJobStatus:        db.StatusFailed,
				RunningPhaseJobTerminalSince: &terminalSince,
				Now:                          now,
			}
			if action := reconciler.CheckInstance(params); action.Kind != ActionNone {
				t.Fatalf("first dead observation without terminal jobs = %+v; want bounded confirmation", action)
			}
			params.Now = now.Add(31 * time.Second)
			action := reconciler.CheckInstance(params)
			if action.Kind != ActionProviderDead || action.TerminalStatus != db.LaunchStatusFailed {
				t.Fatalf("confirmed provider death without terminal jobs = %+v; want provider-dead failure", action)
			}
			if action.DestroyProvider != tc.wantDestroy {
				t.Fatalf("destroy=%v, want %v for the observed resource state", action.DestroyProvider, tc.wantDestroy)
			}
		})
	}
}

// Regression: with a terminal JobState and a retained running phase, a single
// confirmed-dead provider observation must start the dead-confirm timer, an
// alive observation must reset it, and the next dead observation must start a
// fresh stretch. Rule 6's self-destruct cleanup must not short-circuit any of
// these steps.
func TestCheckInstance_TerminalJobDeadConfirmResetsOnAliveObservation(t *testing.T) {
	r := NewReconciler()
	r.deadConfirmTime = 30 * time.Second
	ci := &db.Launch{ID: 44, Status: db.LaunchStatusRunning}
	now := time.Date(2026, 10, 23, 12, 0, 0, 0, time.UTC)
	terminalSince := now.Add(-5 * time.Minute)
	previousSignal := signalLivePhaseJobKill
	signals := 0
	signalLivePhaseJobKill = func(_, _ int64) { signals++ }
	t.Cleanup(func() { signalLivePhaseJobKill = previousSignal })
	jobState := JobState{
		HasStartedJob:   true,
		AllJobsTerminal: true,
		AnyFailed:       true,
		LatestJobEnd:    now.Add(-5 * time.Minute).Unix(),
	}

	// 1) Dead observation with terminal jobs at t=0: the confirmation window
	//    starts; no terminal or destructive action.
	action := r.CheckInstance(CheckInstanceParams{
		CI:                           ci,
		ProviderInst:                 &cloud.Instance{ProviderID: "abc", Status: cloud.ProviderStatusExited},
		InstancePhase:                "running:537",
		RunningPhaseJobID:            537,
		RunningPhaseJobStatus:        db.StatusFailed,
		RunningPhaseJobTerminalSince: &terminalSince,
		JobState:                     jobState,
		Now:                          now,
	})
	if action.Kind != ActionNone {
		t.Fatalf("first dead observation with terminal jobs = %+v; want confirmation window", action)
	}
	if first, seen := r.firstDeadAt[ci.ID]; !seen || !first.Equal(now) {
		t.Fatalf("firstDeadAt = %v (seen=%v), want armed at %v", first, seen, now)
	}

	// 2) Alive observation at t=20s: the timer must reset. The retained
	//    running phase against a healthy provider is rule 3b's case — the
	//    agent gets the stop signal and the launch stays non-terminal.
	action = r.CheckInstance(CheckInstanceParams{
		CI:                           ci,
		ProviderInst:                 &cloud.Instance{ProviderID: "abc", Status: cloud.ProviderStatusRunning},
		InstancePhase:                "running:537",
		RunningPhaseJobID:            537,
		RunningPhaseJobStatus:        db.StatusFailed,
		RunningPhaseJobTerminalSince: &terminalSince,
		JobState:                     jobState,
		Now:                          now.Add(20 * time.Second),
	})
	if _, seen := r.firstDeadAt[ci.ID]; seen {
		t.Fatalf("alive observation should clear firstDeadAt for instance %d", ci.ID)
	}
	if action.Kind != ActionDisplayOnly {
		t.Fatalf("alive provider with stale phase conflict = %+v; want rule 3b display-only stop signal", action)
	}
	if signals != 1 {
		t.Fatalf("sent %d job-stop signals to the alive provider, want exactly the rule 3b signal", signals)
	}

	// 3) Dead again at t=40s: a fresh dead stretch, not 40s into the old one.
	//    No ActionProviderDead and no ActionSelfDestructFailed.
	action = r.CheckInstance(CheckInstanceParams{
		CI:                           ci,
		ProviderInst:                 &cloud.Instance{ProviderID: "abc", Status: cloud.ProviderStatusExited},
		InstancePhase:                "running:537",
		RunningPhaseJobID:            537,
		RunningPhaseJobStatus:        db.StatusFailed,
		RunningPhaseJobTerminalSince: &terminalSince,
		JobState:                     jobState,
		Now:                          now.Add(40 * time.Second),
	})
	if action.Kind != ActionNone {
		t.Fatalf("fresh dead stretch after alive reset = %+v; want continued confirmation, not destruction", action)
	}
	if first, seen := r.firstDeadAt[ci.ID]; !seen || !first.Equal(now.Add(40*time.Second)) {
		t.Fatalf("firstDeadAt = %v (seen=%v), want re-armed at the second dead observation", first, seen)
	}
}

// Controls: a retained running phase defers terminal-job cleanup regardless of
// provider evidence. Healthy cleanup without a phase conflict remains intact.
func TestCheckInstance_TerminalJobSelfDestructControls(t *testing.T) {
	now := time.Date(2026, 10, 23, 12, 0, 0, 0, time.UTC)
	jobState := JobState{
		HasStartedJob:   true,
		AllJobsTerminal: true,
		AnyFailed:       true,
		LatestJobEnd:    now.Add(-5 * time.Minute).Unix(),
	}
	oldConflict := now.Add(-5 * time.Minute)   // past rule 3b's 2-minute window
	youngConflict := now.Add(-1 * time.Minute) // inside the window

	for _, tc := range []struct {
		name          string
		instance      *cloud.Instance
		err           error
		terminalSince *time.Time
		wantKind      InstanceActionKind
		wantSignals   int
	}{
		{
			name:     "healthy provider, no phase conflict",
			instance: &cloud.Instance{ProviderID: "abc", Status: cloud.ProviderStatusRunning},
			wantKind: ActionSelfDestructFailed,
		},
		{
			name:          "healthy provider, young phase conflict",
			instance:      &cloud.Instance{ProviderID: "abc", Status: cloud.ProviderStatusRunning},
			terminalSince: &youngConflict,
			wantKind:      ActionNone,
		},
		{
			name:          "never polled (nil/nil), young phase conflict",
			terminalSince: &youngConflict,
			wantKind:      ActionNone,
		},
		{
			name:          "failed lookup, young phase conflict",
			err:           errors.New("provider API 500"),
			terminalSince: &youngConflict,
			wantKind:      ActionNone,
		},
		{
			name:          "never polled (nil/nil), old phase conflict is rule 3b, not destruction",
			terminalSince: &oldConflict,
			wantKind:      ActionDisplayOnly,
			wantSignals:   1,
		},
		{
			name:          "failed lookup, old phase conflict is rule 3b, not destruction",
			err:           errors.New("provider API 500"),
			terminalSince: &oldConflict,
			wantKind:      ActionDisplayOnly,
			wantSignals:   1,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previousSignal := signalLivePhaseJobKill
			signals := 0
			signalLivePhaseJobKill = func(_, _ int64) { signals++ }
			t.Cleanup(func() { signalLivePhaseJobKill = previousSignal })
			action := NewReconciler().CheckInstance(CheckInstanceParams{
				CI:                           &db.Launch{ID: 45, Status: db.LaunchStatusRunning},
				ProviderInst:                 tc.instance,
				ProviderErr:                  tc.err,
				InstancePhase:                "running:537",
				RunningPhaseJobID:            537,
				RunningPhaseJobStatus:        db.StatusFailed,
				RunningPhaseJobTerminalSince: tc.terminalSince,
				JobState:                     jobState,
				LaunchPublication:            settledReadyPublication(),
				Now:                          now,
			})
			if action.Kind != tc.wantKind {
				t.Fatalf("action.Kind = %d, want %d", action.Kind, tc.wantKind)
			}
			if signals != tc.wantSignals {
				t.Fatalf("sent %d job-stop signals, want %d", signals, tc.wantSignals)
			}
			if tc.wantKind == ActionSelfDestructFailed {
				if action.TerminalStatus != db.LaunchStatusFailed || action.TerminationReason != db.TerminationReasonJobFailure {
					t.Fatalf("self-destruct outcome = %s/%s, want failed/job_failure", action.TerminalStatus, action.TerminationReason)
				}
				if !action.DestroyProvider {
					t.Fatalf("self-destruct cleanup must keep DestroyProvider for the lingering resource")
				}
			}
		})
	}
}
