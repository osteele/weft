package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

var supervisorTestEpoch = time.Date(2026, 10, 2, 12, 0, 0, 0, time.UTC)

// supervisorTickTimes returns tick times from 0 to end in
// heartbeatSidecarInterval steps, with end always included. Scripts must
// advance at the real tick cadence: a larger gap is a pause and resets the
// stall anchors by design.
func supervisorTickTimes(end time.Duration) []time.Duration {
	var times []time.Duration
	for at := time.Duration(0); at < end; at += heartbeatSidecarInterval {
		times = append(times, at)
	}
	return append(times, end)
}

// runSupervisorScript ticks a fresh state through the given times with a
// constant observation and returns the final verdict.
func runSupervisorScript(settings cloud.SupervisorSettings, phase string, alive bool, end time.Duration) supervisorVerdict {
	st := newSupervisorState(settings, supervisorTestEpoch)
	var verdict supervisorVerdict
	for _, at := range supervisorTickTimes(end) {
		verdict = evaluateSupervisor(st, supervisorObservation{phase: phase, agentAlive: alive}, supervisorTestEpoch.Add(at))
	}
	return verdict
}

// TestEvaluateSupervisorThresholds covers each rule firing at its threshold
// and not firing just under it.
func TestEvaluateSupervisorThresholds(t *testing.T) {
	tests := []struct {
		name       string
		settings   cloud.SupervisorSettings
		phase      string
		alive      bool
		at         time.Duration
		wantFire   bool
		wantReason string
		wantJob    int64
	}{
		{
			name:     "agent dead fires at grace threshold",
			settings: cloud.SupervisorSettings{AgentDeadGraceSeconds: 60},
			phase:    "running:5", alive: false, at: 60 * time.Second,
			wantFire: true, wantReason: db.TerminationReasonInfraFailure,
		},
		{
			name:     "agent dead does not fire just under grace",
			settings: cloud.SupervisorSettings{AgentDeadGraceSeconds: 60},
			phase:    "running:5", alive: false, at: 59 * time.Second,
		},
		{
			name:     "starting phase fires at starting threshold",
			settings: cloud.SupervisorSettings{StartingSeconds: 1800},
			phase:    "starting", alive: true, at: 1800 * time.Second,
			wantFire: true, wantReason: db.TerminationReasonPhaseStall,
		},
		{
			name:     "starting phase does not fire just under threshold",
			settings: cloud.SupervisorSettings{StartingSeconds: 1800},
			phase:    "starting", alive: true, at: 1799 * time.Second,
		},
		{
			name:     "setup phase fires at stall threshold with job id",
			settings: cloud.SupervisorSettings{SetupStallSeconds: 2700},
			phase:    "setup:42", alive: true, at: 2700 * time.Second,
			wantFire: true, wantReason: db.TerminationReasonPhaseStall, wantJob: 42,
		},
		{
			name:     "benchmark gate stall preserves job attribution",
			settings: cloud.SupervisorSettings{SetupStallSeconds: 2700},
			phase:    "setup:42:benchmark_gpu_idle|77|1|x", alive: true, at: 2700 * time.Second,
			wantFire: true, wantReason: db.TerminationReasonPhaseStall, wantJob: 42,
		},
		{
			name:     "agent death during benchmark gate preserves job attribution",
			settings: cloud.SupervisorSettings{AgentDeadGraceSeconds: 60, SetupStallSeconds: 2700},
			phase:    "setup:42:benchmark_gpu_idle|77|1|x", alive: false, at: 60 * time.Second,
			wantFire: true, wantReason: db.TerminationReasonInfraFailure, wantJob: 42,
		},
		{
			name:     "setup phase does not fire just under threshold",
			settings: cloud.SupervisorSettings{SetupStallSeconds: 2700},
			phase:    "setup:42", alive: true, at: 2699 * time.Second,
		},
		{
			name:     "staging phase fires at staging threshold with job id",
			settings: cloud.SupervisorSettings{StagingSeconds: 600},
			phase:    "staging:11", alive: true, at: 600 * time.Second,
			wantFire: true, wantReason: db.TerminationReasonPhaseStall, wantJob: 11,
		},
		{
			name:     "staging phase does not fire just under threshold",
			settings: cloud.SupervisorSettings{StagingSeconds: 600},
			phase:    "staging:11", alive: true, at: 599 * time.Second,
		},
		{
			name:     "staging does not use the setup stall threshold",
			settings: cloud.SupervisorSettings{StagingSeconds: 3600, SetupStallSeconds: 600},
			phase:    "staging:11", alive: true, at: 600 * time.Second,
		},
		{
			name:     "zero settings use documented staging default",
			settings: cloud.SupervisorSettings{},
			phase:    "staging:9", alive: true, at: 60 * time.Minute,
			wantFire: true, wantReason: db.TerminationReasonPhaseStall, wantJob: 9,
		},
		{
			name:     "zero settings staging does not fire under documented default",
			settings: cloud.SupervisorSettings{},
			phase:    "staging:9", alive: true, at: 60*time.Minute - time.Second,
		},
		{
			name:     "gpu_warmup phase fires at stall threshold with job id",
			settings: cloud.SupervisorSettings{SetupStallSeconds: 600},
			phase:    "gpu_warmup:7", alive: true, at: 600 * time.Second,
			wantFire: true, wantReason: db.TerminationReasonPhaseStall, wantJob: 7,
		},
		{
			name:     "gpu_warmup does not fire just under threshold",
			settings: cloud.SupervisorSettings{SetupStallSeconds: 600},
			phase:    "gpu_warmup:7", alive: true, at: 599 * time.Second,
		},
		{
			name:     "lifetime fires at max lifetime",
			settings: cloud.SupervisorSettings{MaxLifetimeSeconds: 3600},
			phase:    "running:5", alive: true, at: 3600 * time.Second,
			wantFire: true,
		},
		{
			name:     "lifetime does not fire just under max lifetime",
			settings: cloud.SupervisorSettings{MaxLifetimeSeconds: 3600},
			phase:    "running:5", alive: true, at: 3599 * time.Second,
		},
		{
			name:     "zero settings use documented starting default",
			settings: cloud.SupervisorSettings{},
			phase:    "starting", alive: true, at: 30 * time.Minute,
			wantFire: true, wantReason: db.TerminationReasonPhaseStall,
		},
		{
			name:     "zero settings use documented setup stall default",
			settings: cloud.SupervisorSettings{},
			phase:    "setup:9", alive: true, at: 45 * time.Minute,
			wantFire: true, wantReason: db.TerminationReasonPhaseStall, wantJob: 9,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			verdict := runSupervisorScript(tt.settings, tt.phase, tt.alive, tt.at)
			if verdict.fire != tt.wantFire {
				t.Fatalf("verdict.fire = %v, want %v (verdict %+v)", verdict.fire, tt.wantFire, verdict)
			}
			if tt.wantReason != "" && verdict.reason != tt.wantReason {
				t.Fatalf("verdict.reason = %q, want %q", verdict.reason, tt.wantReason)
			}
			if tt.wantJob != 0 && verdict.jobID != tt.wantJob {
				t.Fatalf("verdict.jobID = %d, want %d", verdict.jobID, tt.wantJob)
			}
		})
	}
}

// TestEvaluateSupervisorNonStallPhases verifies that no phase outside the
// pre-command set can fire, no matter how long it is unchanged.
func TestEvaluateSupervisorNonStallPhases(t *testing.T) {
	phases := []string{
		"running:9", "uploading:9", "post_job_uploads_drained:9", "post_job_cleanup:9",
		"ready_for_next_job", "grace", "handoff", "destroying", "ready",
		"running_slotted:2", "disk-full:3", "running", "",
	}
	for _, phase := range phases {
		t.Run(phase, func(t *testing.T) {
			verdict := runSupervisorScript(cloud.SupervisorSettings{}, phase, true, 48*time.Hour)
			if verdict.fire {
				t.Fatalf("non-stall phase %q fired: %+v", phase, verdict)
			}
		})
	}
}

// A rental in grace with no later phase change must not be destroyed by
// PhaseStall: the sidecar reads only the local phase file, and "grace" is
// not a stall phase. The Lifetime rule has neither a published end nor a
// static bound here. Ticks run 60s apart — under the 3-interval
// pause-detection gap, so stall anchors are never reset — for ten hours,
// far past every stall threshold.
func TestSidecarGracePhaseDoesNotFirePhaseStall(t *testing.T) {
	dir := t.TempDir()
	phaseFile := filepath.Join(dir, "phase.txt")
	if err := os.WriteFile(phaseFile, []byte("grace"), 0o644); err != nil {
		t.Fatal(err)
	}
	rec := new(recordedSidecarTicks)
	loop := &heartbeatSidecarLoop{
		parsed: heartbeatSidecarArgs{
			R2Bucket:   "bucket",
			InstanceID: 7,
			PhaseFile:  phaseFile,
		},
		markerPath:        filepath.Join(dir, "absent-marker"),
		latchPath:         filepath.Join(dir, "latch.json"),
		authorizedEndPath: filepath.Join(dir, "absent-end"),
		supervisor:        newSupervisorState(cloud.SupervisorSettings{}, supervisorTestEpoch),
		deps:              fakeSidecarDeps(rec, true),
	}
	for at := time.Duration(0); at <= 10*time.Hour; at += time.Minute {
		loop.tick(supervisorTestEpoch.Add(at))
	}
	if fires, rescues, _ := rec.snapshot(); fires != 0 || rescues != 0 {
		t.Fatalf("sidecar fired %d times and rescued %d times over 10h in grace, want 0", fires, rescues)
	}
}

// A stale published end survives a container restart (/var/run persists),
// and grace publishes an end even without a time budget. At startup the
// agent must remove the file when the launch has no budget: absence falls
// back to MaxLifetimeSeconds, which is 0 without a budget, so the Lifetime
// rule stays disarmed instead of firing on the stale grace end.
func TestResetSupervisorAuthorizedEndRemovesStaleFileWithoutBudget(t *testing.T) {
	dir := t.TempDir()
	prev := supervisorAuthorizedEndPath
	t.Cleanup(func() { supervisorAuthorizedEndPath = prev })
	supervisorAuthorizedEndPath = filepath.Join(dir, supervisorAuthorizedEndMarker)

	// Stale: the grace deadline of a rental paused during grace, now past.
	writeSupervisorAuthorizedEnd(time.Now().Add(-time.Hour))

	resetSupervisorAuthorizedEnd(time.Now(), 0, 15*time.Minute)
	if end, unbounded := readSupervisorAuthorizedEnd(supervisorAuthorizedEndPath); !end.IsZero() || unbounded {
		t.Fatalf("stale published end survived startup reset without a budget: end=%v unbounded=%v", end, unbounded)
	}
}

// With a time budget, startup overwrites whatever end the previous agent
// process published — grace extension, resubmit, or a stale value from
// before a container restart — with firstStart + MaxTime + grace.
func TestResetSupervisorAuthorizedEndOverwritesWithBudget(t *testing.T) {
	dir := t.TempDir()
	prev := supervisorAuthorizedEndPath
	t.Cleanup(func() { supervisorAuthorizedEndPath = prev })
	supervisorAuthorizedEndPath = filepath.Join(dir, supervisorAuthorizedEndMarker)

	writeSupervisorAuthorizedEnd(time.Now().Add(-time.Hour))

	firstStart := supervisorTestEpoch
	resetSupervisorAuthorizedEnd(firstStart, time.Hour, 15*time.Minute)
	end, unbounded := readSupervisorAuthorizedEnd(supervisorAuthorizedEndPath)
	if unbounded {
		t.Fatal("authorized end read as unbounded after a budgeted reset")
	}
	if want := firstStart.Add(75 * time.Minute); !end.Equal(want) {
		t.Fatalf("published end = %v, want %v (firstStart + MaxTime + grace)", end, want)
	}
}

func TestEvaluateSupervisorDisabled(t *testing.T) {
	settings := cloud.SupervisorSettings{
		Disabled:              true,
		StartingSeconds:       1,
		AgentDeadGraceSeconds: 1,
		MaxLifetimeSeconds:    1,
	}
	verdict := runSupervisorScript(settings, "starting", false, 48*time.Hour)
	if verdict.fire {
		t.Fatalf("disabled supervisor fired: %+v", verdict)
	}
}

func TestEvaluateSupervisorPhaseChangeResetsAnchor(t *testing.T) {
	settings := cloud.SupervisorSettings{SetupStallSeconds: 2700}
	st := newSupervisorState(settings, supervisorTestEpoch)
	// "starting" for 1700s, then a switch to setup:1.
	for _, at := range supervisorTickTimes(1700 * time.Second) {
		evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: true}, supervisorTestEpoch.Add(at))
	}
	var verdict supervisorVerdict
	for _, at := range supervisorTickTimes(2699 * time.Second) {
		verdict = evaluateSupervisor(st, supervisorObservation{phase: "setup:1", agentAlive: true}, supervisorTestEpoch.Add(1700*time.Second+at))
	}
	if verdict.fire {
		t.Fatalf("fired before setup threshold from the phase change: %+v", verdict)
	}
	verdict = evaluateSupervisor(st, supervisorObservation{phase: "setup:1", agentAlive: true}, supervisorTestEpoch.Add(1700*time.Second+2700*time.Second))
	if !verdict.fire || verdict.reason != db.TerminationReasonPhaseStall {
		t.Fatalf("verdict at setup threshold = %+v, want phase_stall fire", verdict)
	}
}

func TestEvaluateSupervisorPauseResetsStallAnchors(t *testing.T) {
	settings := cloud.SupervisorSettings{StartingSeconds: 1800, AgentDeadGraceSeconds: 60}
	st := newSupervisorState(settings, supervisorTestEpoch)
	evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: true}, supervisorTestEpoch)
	evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: false}, supervisorTestEpoch.Add(30*time.Second))
	// Next tick is a 1670s gap: the container was paused. The agent-gone
	// anchor restarts at the resume tick even though the agent is still gone.
	evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: false}, supervisorTestEpoch.Add(1700*time.Second))
	verdict := evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: false}, supervisorTestEpoch.Add(1730*time.Second))
	if verdict.fire {
		t.Fatalf("agent-dead fired before the resumed grace elapsed: %+v", verdict)
	}
	verdict = evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: false}, supervisorTestEpoch.Add(1760*time.Second))
	if !verdict.fire || verdict.reason != db.TerminationReasonInfraFailure {
		t.Fatalf("agent-dead after resumed grace = %+v, want infra_failure fire", verdict)
	}

	// The phase-stall anchor resets the same way: "starting" ran 1700s
	// pre-pause but the threshold is measured from the resume.
	st = newSupervisorState(settings, supervisorTestEpoch)
	evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: true}, supervisorTestEpoch)
	evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: true}, supervisorTestEpoch.Add(30*time.Second))
	evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: true}, supervisorTestEpoch.Add(1700*time.Second))
	for at := 30 * time.Second; at <= 1770*time.Second; at += 30 * time.Second {
		verdict = evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: true}, supervisorTestEpoch.Add(1700*time.Second+at))
	}
	if verdict.fire {
		t.Fatalf("phase stall fired before the resumed threshold: %+v", verdict)
	}
	verdict = evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: true}, supervisorTestEpoch.Add(1700*time.Second+1800*time.Second))
	if !verdict.fire || verdict.reason != db.TerminationReasonPhaseStall {
		t.Fatalf("phase stall after resumed threshold = %+v, want phase_stall fire", verdict)
	}
}

func TestEvaluateSupervisorPauseDoesNotResetLifetime(t *testing.T) {
	settings := cloud.SupervisorSettings{MaxLifetimeSeconds: 3600}
	st := newSupervisorState(settings, supervisorTestEpoch)
	evaluateSupervisor(st, supervisorObservation{phase: "running:1", agentAlive: true}, supervisorTestEpoch)
	// One giant pause gap (container preempted for an hour).
	verdict := evaluateSupervisor(st, supervisorObservation{phase: "running:1", agentAlive: true}, supervisorTestEpoch.Add(3600*time.Second))
	if !verdict.fire {
		t.Fatalf("lifetime did not fire across pause gap: %+v", verdict)
	}
}

// The live Lifetime bound is the agent's published authorized end plus the
// drain allowance — the same allowance the launcher adds when it computes
// MaxLifetimeSeconds, so the initial publication reproduces the static
// bound and a later publication (grace extension, grace resubmit) moves it.
// Without a published end the rule falls back to MaxLifetimeSeconds.
func TestEvaluateSupervisorLifetimePublishedEnd(t *testing.T) {
	settings := cloud.SupervisorSettings{MaxLifetimeSeconds: 3600}
	drain := cloud.SupervisorDrainAllowanceSeconds * time.Second

	run := func(published time.Time, end time.Duration) supervisorVerdict {
		st := newSupervisorState(settings, supervisorTestEpoch)
		var verdict supervisorVerdict
		for _, at := range supervisorTickTimes(end) {
			verdict = evaluateSupervisor(st, supervisorObservation{
				phase: "running:1", agentAlive: true, publishedEnd: published,
			}, supervisorTestEpoch.Add(at))
		}
		return verdict
	}

	t.Run("no fire before published end plus drain", func(t *testing.T) {
		published := supervisorTestEpoch.Add(2 * time.Hour)
		if v := run(published, 2*time.Hour+drain-time.Second); v.fire {
			t.Fatalf("fired before published end + drain: %+v", v)
		}
	})
	t.Run("fires at published end plus drain", func(t *testing.T) {
		published := supervisorTestEpoch.Add(2 * time.Hour)
		v := run(published, 2*time.Hour+drain)
		if !v.fire || v.reason != supervisorLifetimeTerminationReason {
			t.Fatalf("verdict = %+v, want lifetime fire at published end + drain", v)
		}
	})
	t.Run("later published end postpones the fire", func(t *testing.T) {
		// The static bound (3600s) lies well in the past; only the later
		// published end governs.
		published := supervisorTestEpoch.Add(5 * time.Hour)
		if v := run(published, 5*time.Hour+drain-time.Second); v.fire {
			t.Fatalf("fired at the earlier static bound: %+v", v)
		}
		if v := run(published, 5*time.Hour+drain); !v.fire || v.reason != supervisorLifetimeTerminationReason {
			t.Fatalf("verdict = %+v, want fire at the postponed bound", v)
		}
	})
	t.Run("absent published end falls back to max lifetime", func(t *testing.T) {
		if v := run(time.Time{}, 3599*time.Second); v.fire {
			t.Fatalf("fired before the fallback bound: %+v", v)
		}
		if v := run(time.Time{}, 3600*time.Second); !v.fire || v.reason != supervisorLifetimeTerminationReason {
			t.Fatalf("verdict = %+v, want fire at the fallback bound", v)
		}
	})
	t.Run("pause does not move the published bound", func(t *testing.T) {
		published := supervisorTestEpoch.Add(time.Hour)
		st := newSupervisorState(settings, supervisorTestEpoch)
		evaluateSupervisor(st, supervisorObservation{phase: "running:1", agentAlive: true, publishedEnd: published}, supervisorTestEpoch)
		// One giant pause gap (container preempted): the stall anchors
		// reset, the wall-clock lifetime bound does not move.
		v := evaluateSupervisor(st, supervisorObservation{phase: "running:1", agentAlive: true, publishedEnd: published}, supervisorTestEpoch.Add(time.Hour+drain))
		if !v.fire {
			t.Fatalf("lifetime did not fire across pause gap: %+v", v)
		}
	})
}

// A grace extension can push the authorized end past MaxTime + grace + the
// drain allowance — the static MaxLifetimeSeconds the launcher computed.
// Once the later end is published, the supervisor must not fire at the
// static bound.
func TestSupervisorDoesNotFireWhenGraceExtensionCrossesStaticBound(t *testing.T) {
	const maxTime = time.Hour
	const grace = 15 * time.Minute
	staticBound := maxTime + grace + cloud.SupervisorDrainAllowanceSeconds*time.Second
	settings := cloud.SupervisorSettings{MaxLifetimeSeconds: int(staticBound.Seconds())}

	// The agent extends grace by 2h mid-rental: its authorized end is now
	// firstStart + MaxTime + grace + 2h.
	extendedEnd := supervisorTestEpoch.Add(maxTime + grace + 2*time.Hour)
	st := newSupervisorState(settings, supervisorTestEpoch)
	var verdict supervisorVerdict
	for _, at := range supervisorTickTimes(staticBound) {
		verdict = evaluateSupervisor(st, supervisorObservation{
			phase: "grace", agentAlive: true, publishedEnd: extendedEnd,
		}, supervisorTestEpoch.Add(at))
	}
	if verdict.fire {
		t.Fatalf("supervisor fired at the static bound after a grace extension: %+v", verdict)
	}

	// Instrument check: without the publication the same script fires at
	// the static bound.
	st = newSupervisorState(settings, supervisorTestEpoch)
	for _, at := range supervisorTickTimes(staticBound) {
		verdict = evaluateSupervisor(st, supervisorObservation{phase: "grace", agentAlive: true}, supervisorTestEpoch.Add(at))
	}
	if !verdict.fire {
		t.Fatal("instrument check failed: static bound did not fire without a published end")
	}
}

// The sidecar reads the authorized-end marker on every tick: a future
// published end suppresses a fire the static fallback bound would already
// have made, and a republication fires on a later tick without a sidecar
// restart.
func TestSidecarReadsAuthorizedEndEveryTick(t *testing.T) {
	dir := t.TempDir()
	endPath := filepath.Join(dir, supervisorAuthorizedEndMarker)
	writeEnd := func(end time.Time) {
		if err := os.WriteFile(endPath, []byte(strconv.FormatInt(end.Unix(), 10)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// MaxLifetimeSeconds is 1s: with no published end the fallback would
	// fire on the first tick. The published end is hours away.
	settings := cloud.SupervisorSettings{AgentDeadGraceSeconds: 3600, StartingSeconds: 3600, MaxLifetimeSeconds: 1}
	writeEnd(supervisorTestEpoch.Add(2 * time.Hour))

	latchPath := filepath.Join(dir, "latch.json")
	rec := new(recordedSidecarTicks)
	loop := &heartbeatSidecarLoop{
		parsed: heartbeatSidecarArgs{
			R2Bucket:   "bucket",
			InstanceID: 7,
			PhaseFile:  filepath.Join(dir, "phase.txt"),
		},
		markerPath:        filepath.Join(dir, "absent-marker"),
		latchPath:         latchPath,
		authorizedEndPath: endPath,
		supervisor:        newSupervisorState(settings, supervisorTestEpoch),
		deps:              fakeSidecarDeps(rec, true),
	}
	stop, ticks, done := driveSidecarLoop(loop)

	ticks <- supervisorTestEpoch.Add(30 * time.Second)
	ticks <- supervisorTestEpoch.Add(60 * time.Second)
	waitForCondition(t, "two ticks", func() bool {
		_, _, emits := rec.snapshot()
		return emits >= 2
	})
	if fires, _, _ := rec.snapshot(); fires != 0 {
		t.Fatalf("fired with a future published end: %d fires", fires)
	}

	// The agent publishes an end that, plus the drain allowance, is already
	// past: the next tick fires.
	writeEnd(supervisorTestEpoch.Add(-25 * time.Minute))
	ticks <- supervisorTestEpoch.Add(90 * time.Second)
	waitForCondition(t, "fire after republication", func() bool {
		fires, _, _ := rec.snapshot()
		return fires == 1
	})

	close(stop)
	<-done
}

func TestEvaluateSupervisorSpeculativeDeadlineRequiresCurrentRetainedWork(t *testing.T) {
	deadline := supervisorTestEpoch.Add(time.Minute)
	settings := cloud.SupervisorSettings{SpeculativeDeadlineUnix: deadline.Unix()}
	st := newSupervisorState(settings, supervisorTestEpoch)
	before := evaluateSupervisor(st, supervisorObservation{
		phase: "setup:73", agentAlive: true,
	}, deadline.Add(-time.Second))
	if before.fire {
		t.Fatalf("speculative startup fired before deadline: %+v", before)
	}

	st = newSupervisorState(settings, supervisorTestEpoch)
	retained := evaluateSupervisor(st, supervisorObservation{
		phase: "running:73", agentAlive: true, hedgeRetained: true,
	}, deadline)
	if retained.fire {
		t.Fatalf("deadline terminated adopted useful work: %+v", retained)
	}

	st = newSupervisorState(settings, supervisorTestEpoch)
	expired := evaluateSupervisor(st, supervisorObservation{
		phase: "setup:73", agentAlive: true,
	}, deadline)
	if !expired.fire || expired.reason != db.TerminationReasonCompleted {
		t.Fatalf("unadopted speculative attempt at deadline = %+v, want completed termination", expired)
	}
}

func TestEvaluateSupervisorFiresAtMostOnce(t *testing.T) {
	settings := cloud.SupervisorSettings{AgentDeadGraceSeconds: 60, MaxLifetimeSeconds: 3600}
	st := newSupervisorState(settings, supervisorTestEpoch)
	first := evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: false}, supervisorTestEpoch.Add(3600*time.Second))
	if !first.fire {
		t.Fatalf("first verdict = %+v, want fire", first)
	}
	second := evaluateSupervisor(st, supervisorObservation{phase: "starting", agentAlive: false}, supervisorTestEpoch.Add(3600*time.Second+30*time.Second))
	if second.fire {
		t.Fatalf("second verdict fired: %+v", second)
	}
}

func TestObserveSelfDestructMarker(t *testing.T) {
	dir := t.TempDir()
	markerPath := filepath.Join(dir, supervisorSelfDestructMarker)
	now := supervisorTestEpoch

	if present, _ := observeSelfDestructMarker(markerPath, now, new(bool)); present {
		t.Fatal("absent marker reported present")
	}
	if err := os.WriteFile(markerPath, []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	setAge := func(age time.Duration) {
		t.Helper()
		old := now.Add(-age)
		if err := os.Chtimes(markerPath, old, old); err != nil {
			t.Fatal(err)
		}
	}

	// A fresh marker suppresses rules without a rescue.
	setAge(time.Minute)
	rescueIssued := false
	present, rescue := observeSelfDestructMarker(markerPath, now, &rescueIssued)
	if !present || rescue {
		t.Fatalf("fresh marker: present=%v rescue=%v, want suppress only", present, rescue)
	}

	// At exactly the rescue age it still only suppresses (the boundary is
	// strictly older).
	setAge(supervisorMarkerRescueAge)
	present, rescue = observeSelfDestructMarker(markerPath, now, &rescueIssued)
	if !present || rescue {
		t.Fatalf("marker at rescue age: present=%v rescue=%v, want suppress only", present, rescue)
	}

	// Past the rescue age the first observation requests the single rescue.
	setAge(supervisorMarkerRescueAge + time.Minute)
	present, rescue = observeSelfDestructMarker(markerPath, now, &rescueIssued)
	if !present || !rescue {
		t.Fatalf("stale marker: present=%v rescue=%v, want rescue", present, rescue)
	}
	if !rescueIssued {
		t.Fatal("rescueIssued not latched")
	}

	// The rescue never repeats.
	present, rescue = observeSelfDestructMarker(markerPath, now.Add(time.Hour), &rescueIssued)
	if !present || rescue {
		t.Fatalf("stale marker second look: present=%v rescue=%v, want suppress only", present, rescue)
	}
}

// The command reaches the sidecar from the manifest, through the start
// arguments. Nothing sets it in the agent's own environment, so a command
// read from there is always empty: an earlier version did that and every
// supervisor rule wrote its intent and then skipped the destroy.
func TestHeartbeatSidecarCmdSelfDestructCmdInEnvNotArgs(t *testing.T) {
	const secret = "vast destroy cmd --api-key=SECRET"
	t.Setenv(selfDestructCmdEnv, "") // the agent's environment never carries it
	settings := cloud.SupervisorSettings{
		Disabled:           true,
		MaxLifetimeSeconds: 7200,
	}
	cmd := heartbeatSidecarCmd("/usr/local/bin/weft-agent", heartbeatSidecarArgs{
		R2Bucket:        "bucket",
		InstanceID:      7,
		DiskPath:        "/mnt",
		PhaseFile:       "/tmp/weft-logs/instance-phase.txt",
		FatalFile:       "/tmp/weft-logs/agent-fatal.txt",
		ParentPID:       123,
		AgentStartUnix:  1_790_000_000,
		Supervisor:      settings,
		SelfDestructCmd: secret,
	})
	joined := strings.Join(cmd.Args, " ")
	if strings.Contains(joined, secret) {
		t.Fatalf("self-destruct command leaked into argv: %v", cmd.Args)
	}
	if strings.Contains(joined, "supervisor") || strings.Contains(joined, "7200") {
		t.Fatalf("supervisor settings leaked into argv: %v", cmd.Args)
	}
	if !strings.Contains(joined, "--agent-start-unix=1790000000") {
		t.Fatalf("lifetime anchor missing from argv: %v", cmd.Args)
	}
	// The child sees the last assignment of a repeated variable.
	got := ""
	gotSettings := ""
	for _, env := range cmd.Env {
		if v, ok := strings.CutPrefix(env, selfDestructCmdEnv+"="); ok {
			got = v
		}
		if v, ok := strings.CutPrefix(env, supervisorSettingsEnv+"="); ok {
			gotSettings = v
		}
	}
	if got != secret {
		t.Fatalf("child %s = %q, want the manifest command", selfDestructCmdEnv, got)
	}
	// The settings reach the child through the environment alone; no file
	// needs to exist. A sidecar reading them back sees the launch's
	// Disabled kill switch and lifetime bound intact.
	var roundTrip cloud.SupervisorSettings
	if err := json.Unmarshal([]byte(gotSettings), &roundTrip); err != nil {
		t.Fatalf("child %s is not valid settings JSON: %v", supervisorSettingsEnv, err)
	}
	if roundTrip != settings {
		t.Fatalf("child %s = %+v, want %+v", supervisorSettingsEnv, roundTrip, settings)
	}
	t.Setenv(supervisorSettingsEnv, gotSettings)
	if loaded := loadSupervisorSettings(); loaded != settings {
		t.Fatalf("loadSupervisorSettings from env = %+v, want %+v", loaded, settings)
	}
}

// The Lifetime anchor is the rental's first agent start, passed in, not the
// sidecar's own start: a restarted sidecar or a resumed container must not
// extend the bound.
func TestSidecarLifetimeAnchorFromAgentStart(t *testing.T) {
	args, err := parseHeartbeatSidecarArgs([]string{"--r2-bucket=b", "--instance-id=1", "--agent-start-unix=1790000000"})
	if err != nil {
		t.Fatal(err)
	}
	if args.AgentStartUnix != 1_790_000_000 {
		t.Fatalf("AgentStartUnix = %d", args.AgentStartUnix)
	}
}

func TestLoadSupervisorSettings(t *testing.T) {
	// Missing value: the sidecar runs on the documented defaults.
	t.Setenv(supervisorSettingsEnv, "")
	if got := loadSupervisorSettings(); got != (cloud.SupervisorSettings{}) {
		t.Fatalf("unset env = %+v, want zero", got)
	}
	// Malformed value: same fallback, no crash.
	t.Setenv(supervisorSettingsEnv, "{not json")
	if got := loadSupervisorSettings(); got != (cloud.SupervisorSettings{}) {
		t.Fatalf("malformed env = %+v, want zero", got)
	}
	t.Setenv(supervisorSettingsEnv, `{"setup_stall_seconds":123,"disabled":true,"max_lifetime_seconds":7200}`)
	got := loadSupervisorSettings()
	want := cloud.SupervisorSettings{SetupStallSeconds: 123, Disabled: true, MaxLifetimeSeconds: 7200}
	if got != want {
		t.Fatalf("loaded settings = %+v, want %+v", got, want)
	}
}

// The self-destruct marker must live outside the log dir: cleanLogDir wipes
// the log dir between jobs, and a marker left by a failed destroy has to
// survive that to keep suppressing the sidecar's own termination intent.
func TestSelfDestructMarkerPathOutsideLogDir(t *testing.T) {
	logDir := t.TempDir()
	marker := selfDestructMarkerPath()
	if marker == "" {
		t.Fatal("empty marker path")
	}
	if filepath.Dir(marker) == logDir || strings.HasPrefix(marker, logDir+string(os.PathSeparator)) {
		t.Fatalf("self-destruct marker %q lives in the log dir; cleanLogDir deletes it between jobs", marker)
	}
	if want := filepath.Join(supervisorMarkerDir, supervisorSelfDestructMarker); marker != want {
		t.Fatalf("marker path = %q, want the fixed path %q", marker, want)
	}
}

func TestCapSupervisorDiagnostics(t *testing.T) {
	short := "small bundle"
	if got := capSupervisorDiagnostics(short); got != short {
		t.Fatalf("short bundle changed: %q", got)
	}
	long := strings.Repeat("x", supervisorDiagnosticsMaxBytes+100)
	got := capSupervisorDiagnostics(long)
	if len(got) > supervisorDiagnosticsMaxBytes {
		t.Fatalf("capped bundle = %d bytes, want <= %d", len(got), supervisorDiagnosticsMaxBytes)
	}
	if !strings.HasSuffix(got, "[diagnostics truncated]") {
		t.Fatalf("capped bundle missing truncation marker: %q…", got[len(got)-40:])
	}
}

// recordedSidecarTicks counts the side-effect calls a fake deps set makes.
type recordedSidecarTicks struct {
	mu      sync.Mutex
	fires   int
	rescues int
	emits   int
}

func (r *recordedSidecarTicks) snapshot() (fires, rescues, emits int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.fires, r.rescues, r.emits
}

func fakeSidecarDeps(rec *recordedSidecarTicks, agentAlive bool) supervisorTickDeps {
	count := func(counter *int) func() {
		return func() {
			rec.mu.Lock()
			*counter++
			rec.mu.Unlock()
		}
	}
	emit, fire, rescue := count(&rec.emits), count(&rec.fires), count(&rec.rescues)
	return supervisorTickDeps{
		parentAlive:    func(int) bool { return agentAlive },
		writeAgentDied: func() {},
		emit:           func(bool, time.Time) { emit() },
		fire:           func(supervisorVerdict) { fire() },
		rescue:         rescue,
	}
}

// driveSidecarLoop runs loop.run against a manual ticker. The caller sends
// tick times on ticks (buffered, so sends never block even if the loop
// exits) and must close stop, then wait on done, to finish.
func driveSidecarLoop(loop *heartbeatSidecarLoop) (stop chan struct{}, ticks chan time.Time, done chan struct{}) {
	stop = make(chan struct{})
	ticks = make(chan time.Time, 8)
	done = make(chan struct{})
	go func() {
		defer close(done)
		loop.run(stop, ticks)
	}()
	return stop, ticks, done
}

func waitForCondition(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

// After a rule fires the sidecar must keep looping: exiting would let the
// agent's restart loop relaunch it with cleared latches, re-firing the
// destroy and, after maxSidecarRestarts, leaving the agent unsupervised.
func TestSidecarLoopContinuesAfterFire(t *testing.T) {
	dir := t.TempDir()
	latchPath := filepath.Join(dir, "latch.json")
	rec := new(recordedSidecarTicks)
	loop := &heartbeatSidecarLoop{
		parsed: heartbeatSidecarArgs{
			R2Bucket:   "bucket",
			InstanceID: 7,
			PhaseFile:  filepath.Join(dir, "phase.txt"),
		},
		markerPath: filepath.Join(dir, "absent-marker"),
		latchPath:  latchPath,
		supervisor: newSupervisorState(cloud.SupervisorSettings{AgentDeadGraceSeconds: 60}, supervisorTestEpoch),
		deps:       fakeSidecarDeps(rec, false),
	}
	stop, ticks, done := driveSidecarLoop(loop)

	// Tick 1 at +60s is the first observation of the dead agent; tick 2 at
	// +120s crosses the 60s grace and fires.
	ticks <- supervisorTestEpoch.Add(60 * time.Second)
	ticks <- supervisorTestEpoch.Add(120 * time.Second)
	waitForCondition(t, "supervisor fire", func() bool {
		fires, _, _ := rec.snapshot()
		return fires == 1
	})

	// The loop is still running: later ticks emit without a second fire.
	ticks <- supervisorTestEpoch.Add(150 * time.Second)
	ticks <- supervisorTestEpoch.Add(180 * time.Second)
	waitForCondition(t, "emits after fire", func() bool {
		_, _, emits := rec.snapshot()
		return emits >= 4
	})
	select {
	case <-done:
		t.Fatal("sidecar loop returned after firing")
	default:
	}
	close(stop)
	<-done
	if fires, _, _ := rec.snapshot(); fires != 1 {
		t.Fatalf("sidecar fired %d times across ticks, want 1 (latched)", fires)
	}
	// The fire latch is on disk for a crash-restarted sidecar.
	if latch := loadSupervisorLatch(latchPath); !latch.Fired {
		t.Fatal("fire latch not persisted")
	}
}

// A stale-marker rescue runs once and the sidecar keeps looping: exiting
// would restart it with cleared latches, re-writing a termination intent.
func TestSidecarLoopContinuesAfterRescue(t *testing.T) {
	dir := t.TempDir()
	markerPath := filepath.Join(dir, supervisorSelfDestructMarker)
	if err := os.WriteFile(markerPath, []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	stale := supervisorTestEpoch.Add(-supervisorMarkerRescueAge - time.Minute)
	if err := os.Chtimes(markerPath, stale, stale); err != nil {
		t.Fatal(err)
	}

	latchPath := filepath.Join(dir, "latch.json")
	rec := new(recordedSidecarTicks)
	loop := &heartbeatSidecarLoop{
		parsed: heartbeatSidecarArgs{
			R2Bucket:   "bucket",
			InstanceID: 7,
			PhaseFile:  filepath.Join(dir, "phase.txt"),
		},
		markerPath: markerPath,
		latchPath:  latchPath,
		supervisor: newSupervisorState(cloud.SupervisorSettings{}, supervisorTestEpoch),
		deps:       fakeSidecarDeps(rec, true),
	}
	stop, ticks, done := driveSidecarLoop(loop)

	// Tick 1: the marker is present and past the rescue age, so the rescue
	// runs once.
	ticks <- supervisorTestEpoch
	waitForCondition(t, "stale-marker rescue", func() bool {
		_, rescues, _ := rec.snapshot()
		return rescues == 1
	})

	// The marker is still present and still stale: later ticks must neither
	// exit nor re-run the rescue.
	ticks <- supervisorTestEpoch.Add(30 * time.Second)
	ticks <- supervisorTestEpoch.Add(60 * time.Second)
	waitForCondition(t, "emits after rescue", func() bool {
		_, _, emits := rec.snapshot()
		return emits >= 3
	})
	select {
	case <-done:
		t.Fatal("sidecar loop returned after the rescue")
	default:
	}
	close(stop)
	<-done
	if _, rescues, _ := rec.snapshot(); rescues != 1 {
		t.Fatalf("rescue ran %d times, want 1 (latched)", rescues)
	}
	latch := loadSupervisorLatch(latchPath)
	if !latch.RescueIssued {
		t.Fatal("rescue latch not persisted")
	}
	// A restarted sidecar inheriting this latch does not rescue again.
	st := newSupervisorState(cloud.SupervisorSettings{}, supervisorTestEpoch)
	st.rescueIssued = latch.RescueIssued
	if _, rescue := observeSelfDestructMarker(markerPath, supervisorTestEpoch.Add(2*time.Hour), &st.rescueIssued); rescue {
		t.Fatal("restarted sidecar re-issued the rescue")
	}
}

// A latch file written by one sidecar sets the latch in the next: a
// crash-restarted sidecar must not fire a second destroy.
func TestSupervisorLatchSurvivesRestart(t *testing.T) {
	dir := t.TempDir()
	latchPath := filepath.Join(dir, "latch.json")

	settings := cloud.SupervisorSettings{AgentDeadGraceSeconds: 60}
	st := newSupervisorState(settings, supervisorTestEpoch)
	// First gone observation anchors agentGone; the grace crossing one tick
	// later fires (mirrors TestEvaluateSupervisorThresholds).
	evaluateSupervisor(st, supervisorObservation{phase: "running:5", agentAlive: false}, supervisorTestEpoch.Add(60*time.Second))
	verdict := evaluateSupervisor(st, supervisorObservation{phase: "running:5", agentAlive: false}, supervisorTestEpoch.Add(120*time.Second))
	if !verdict.fire {
		t.Fatalf("first sidecar did not fire: %+v", verdict)
	}
	writeSupervisorLatch(latchPath, st)

	// The restarted sidecar loads the latch the way runHeartbeatSidecar does.
	st2 := newSupervisorState(settings, supervisorTestEpoch)
	latch := loadSupervisorLatch(latchPath)
	st2.fired = latch.Fired
	st2.rescueIssued = latch.RescueIssued
	if !st2.fired {
		t.Fatal("restarted sidecar did not inherit the fired latch")
	}
	second := evaluateSupervisor(st2, supervisorObservation{phase: "running:5", agentAlive: false}, supervisorTestEpoch.Add(90*time.Second))
	if second.fire {
		t.Fatalf("restarted sidecar re-fired: %+v", second)
	}

	if got := loadSupervisorLatch(filepath.Join(dir, "missing.json")); got != (supervisorLatch{}) {
		t.Fatalf("missing latch = %+v, want zero", got)
	}
	bad := filepath.Join(dir, "bad.json")
	if err := os.WriteFile(bad, []byte("{nope"), 0o644); err != nil {
		t.Fatal(err)
	}
	if got := loadSupervisorLatch(bad); got != (supervisorLatch{}) {
		t.Fatalf("malformed latch = %+v, want zero", got)
	}
}

// Stop must return in bounded time even when it lands in the window between
// the restart loop's delay and its registration of the new child: the loop
// refuses registration once stop is requested, kills the just-started stub,
// and lets stop return. No child is left running.
func TestStopSidecarDuringRestartDelay(t *testing.T) {
	origBuilder, origDelay, origStep := sidecarCmdBuilder, minSidecarRestartDelay, minSidecarRestartDelayStep
	defer func() {
		sidecarCmdBuilder, minSidecarRestartDelay, minSidecarRestartDelayStep = origBuilder, origDelay, origStep
	}()
	// One delay step covering the whole delay: the loop's single isStopped
	// check happens at the delay's start, so a stop called afterwards lands
	// deterministically in the register-refuse window.
	minSidecarRestartDelay = 3 * time.Second
	minSidecarRestartDelayStep = 3 * time.Second

	var mu sync.Mutex
	var started []*exec.Cmd
	calls := 0
	sidecarCmdBuilder = func(exe string, args heartbeatSidecarArgs) *exec.Cmd {
		mu.Lock()
		defer mu.Unlock()
		calls++
		var cmd *exec.Cmd
		if calls == 1 {
			// Exits on its own after 300ms, forcing the restart delay.
			cmd = exec.Command("sleep", "0.3")
		} else {
			cmd = exec.Command("sleep", "30")
		}
		started = append(started, cmd)
		return cmd
	}

	dir := t.TempDir()
	stopSidecar := startHeartbeatSidecarProcess("bucket", 7, "/", filepath.Join(dir, "phase.txt"), filepath.Join(dir, "fatal.txt"), cloud.SupervisorSettings{}, "", supervisorTestEpoch)

	waitForCondition(t, "first sidecar start", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return calls >= 1
	})
	// The first child exits at ~300ms and the delay starts; its single
	// isStopped check has passed by ~600ms, so stop called now lands in the
	// window between the delay and registration.
	time.Sleep(600 * time.Millisecond)

	done := make(chan struct{})
	go func() {
		stopSidecar()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("stop blocked past the restart delay")
	}

	// Registration was refused, so the loop killed the child it had just
	// started: every child is reaped and none is left running.
	mu.Lock()
	defer mu.Unlock()
	if len(started) < 2 {
		t.Fatalf("restart loop started %d children, want 2 (the restart after the delay)", len(started))
	}
	for i, cmd := range started {
		// ProcessState is set by Wait; a killed child is reaped too (it is
		// Signaled(), not Exited()).
		if cmd.ProcessState == nil {
			t.Fatalf("sidecar child %d left running after stop", i)
		}
	}
}
