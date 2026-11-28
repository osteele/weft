package main

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
)

// TestExtendGraceDeadlineForJobsShiftsByElapsed is the regression test for
// the wj2297 incident (2026-05-31). The agent had been computing
// `deadline := time.Now().Add(cfg.Timeout)` once at grace-wait startup and
// then running resubmitted jobs against that same clock. A 21-minute
// resubmitted job inside a 15-minute grace window caused the agent to
// self-destruct the instant the job finished, even though the grace clock
// should only count idle wait time between failures. On the sync side
// side this produced `grace_deadline < grace_started_at` in the launches
// table (deadline frozen from the original R2 payload; grace_started_at
// refreshed by the next reconcile pass).
func TestExtendGraceDeadlineForJobsShiftsByElapsed(t *testing.T) {
	jobStart := time.Date(2026, 5, 31, 23, 47, 0, 0, time.UTC)
	deadline := jobStart.Add(15 * time.Minute) // 00:02 — same as wj2297 incident
	jobEnd := jobStart.Add(21 * time.Minute)   // wj2297 ran ~21min before failing

	got := extendGraceDeadlineForJobs(deadline, jobStart, jobEnd)
	want := deadline.Add(21 * time.Minute) // shifted forward, still 15min ahead of jobEnd

	if !got.Equal(want) {
		t.Fatalf("deadline = %s, want %s (15min grace remaining after %s job)",
			got.Format(time.RFC3339), want.Format(time.RFC3339), jobEnd.Sub(jobStart))
	}

	// The post-shift deadline must be strictly after jobEnd — otherwise the
	// agent will self-destruct on the next ticker tick.
	if !got.After(jobEnd) {
		t.Fatalf("deadline %s is not after jobEnd %s — agent would self-destruct immediately",
			got.Format(time.RFC3339), jobEnd.Format(time.RFC3339))
	}
}

func TestExtendGraceDeadlineForJobsZeroDuration(t *testing.T) {
	now := time.Now()
	deadline := now.Add(15 * time.Minute)

	got := extendGraceDeadlineForJobs(deadline, now, now)
	if !got.Equal(deadline) {
		t.Fatalf("zero-duration run shifted deadline: got %s, want %s",
			got.Format(time.RFC3339), deadline.Format(time.RFC3339))
	}
}

func TestExtendGraceDeadlineForJobsClockSkew(t *testing.T) {
	// jobEnd before jobStart (negative duration from clock skew); helper
	// should not shift backwards, which would expire grace artificially.
	jobStart := time.Now()
	jobEnd := jobStart.Add(-5 * time.Second)
	deadline := jobStart.Add(15 * time.Minute)

	got := extendGraceDeadlineForJobs(deadline, jobStart, jobEnd)
	if !got.Equal(deadline) {
		t.Fatalf("negative elapsed shifted deadline: got %s, want %s",
			got.Format(time.RFC3339), deadline.Format(time.RFC3339))
	}
}

func TestExtendGraceDeadlineForJobsPreservesUserExtensions(t *testing.T) {
	// If the user extended grace before the job ran (e.g. `weft instance
	// extend <id> 30m`), the full pre-job idle window (base + extension)
	// should still be available after the job finishes. Elapsed job time
	// does not consume the wait clock.
	jobStart := time.Date(2026, 5, 31, 23, 47, 0, 0, time.UTC)
	deadline := jobStart.Add(15*time.Minute + 30*time.Minute) // 15m base + 30m extension
	jobEnd := jobStart.Add(10 * time.Minute)

	got := extendGraceDeadlineForJobs(deadline, jobStart, jobEnd)
	idleRemaining := got.Sub(jobEnd)
	want := 45 * time.Minute // full pre-job idle window preserved

	if idleRemaining != want {
		t.Fatalf("idle time remaining = %s, want %s", idleRemaining, want)
	}
}

// A grace resubmit publishes an authorized end covering the resubmitted
// jobs BEFORE they run: the sidecar's Lifetime rule reads the marker on
// every tick, and the jobs legitimately run past the static launch bound.
func TestGraceResubmitPublishesAuthorizedEndBeforeJobsRun(t *testing.T) {
	dir := t.TempDir()
	prevPath := supervisorAuthorizedEndPath
	prevRunner := runJobSequenceForGrace
	t.Cleanup(func() { supervisorAuthorizedEndPath = prevPath; runJobSequenceForGrace = prevRunner })
	supervisorAuthorizedEndPath = filepath.Join(dir, supervisorAuthorizedEndMarker)

	deadline := time.Now().Add(15 * time.Minute)
	jobs := []cloud.AgentJob{
		{ID: 1, WallTimeSeconds: 1800},
		{ID: 2, WallTimeSeconds: 600},
	}

	var publishedAtRun time.Time
	var recordedPhase string
	runJobSequenceForGrace = func(_ []cloud.AgentJob, seq jobSequenceConfig) jobSequenceResult {
		publishedAtRun, _ = readSupervisorAuthorizedEnd(supervisorAuthorizedEndPath)
		if seq.OnPhase == nil {
			t.Fatal("grace resubmission lost the local phase setter")
		}
		seq.OnPhase("setup:1")
		return jobSequenceResult{}
	}

	cfg := graceWaitConfig{R2Bucket: "bucket", LogDir: dir, SkipWorkdirDeletion: true,
		OnPhase: func(phase string) { recordedPhase = phase }}

	_, newDeadline := runGraceResubmission(cfg, 9, "phase", deadline, jobs)
	if recordedPhase != "setup:1" {
		t.Fatalf("resubmission phase = %q, want setup:1 delivered locally", recordedPhase)
	}

	want := deadline.Add(40 * time.Minute)
	if publishedAtRun.IsZero() {
		t.Fatal("resubmitted jobs ran with no authorized end published")
	}
	if publishedAtRun.Unix() != want.Unix() {
		t.Fatalf("published end at job start = %s, want %s (grace deadline + declared wall time)",
			publishedAtRun.Format(time.RFC3339), want.Format(time.RFC3339))
	}
	if !newDeadline.After(deadline) {
		t.Fatalf("grace deadline not pushed by the jobs' runtime: %s", newDeadline)
	}

	// A job without a declared wall time makes the published end unbounded,
	// also before the jobs run.
	var unboundedAtRun bool
	runJobSequenceForGrace = func(_ []cloud.AgentJob, _ jobSequenceConfig) jobSequenceResult {
		_, unboundedAtRun = readSupervisorAuthorizedEnd(supervisorAuthorizedEndPath)
		return jobSequenceResult{}
	}
	runGraceResubmission(cfg, 9, "phase", deadline, []cloud.AgentJob{{ID: 3}})
	if !unboundedAtRun {
		t.Fatal("a resubmitted job without a wall time ran under a bounded authorized end")
	}
}

// A grace resubmit whose declared wall times push the authorized end past
// MaxTime + grace + the drain allowance (the static launch bound) must not
// be killed at that bound: the published end governs.
func TestSupervisorDoesNotFireWhenResubmitCrossesStaticBound(t *testing.T) {
	const maxTime = time.Hour
	const grace = 15 * time.Minute
	staticBound := maxTime + grace + cloud.SupervisorDrainAllowanceSeconds*time.Second
	settings := cloud.SupervisorSettings{MaxLifetimeSeconds: int(staticBound.Seconds())}

	// Grace entered at budget exhaustion; the resubmitted job declares a 3h
	// wall time, so the published end reaches 3h past the static bound.
	deadline := supervisorTestEpoch.Add(maxTime)
	jobs := []cloud.AgentJob{{ID: 1, WallTimeSeconds: int((3 * time.Hour).Seconds())}}
	budget, bounded := graceResubmitWallBudget(jobs)
	if !bounded {
		t.Fatal("a job with a declared wall time must give a bounded budget")
	}
	published := deadline.Add(budget)

	st := newSupervisorState(settings, supervisorTestEpoch)
	var verdict supervisorVerdict
	for _, at := range supervisorTickTimes(staticBound) {
		verdict = evaluateSupervisor(st, supervisorObservation{
			phase: "running:1", agentAlive: true, publishedEnd: published,
		}, supervisorTestEpoch.Add(at))
	}
	if verdict.fire {
		t.Fatalf("supervisor fired at the static bound while a resubmitted job ran: %+v", verdict)
	}

	// Instrument check: without the publication the same script fires at
	// the static bound.
	st = newSupervisorState(settings, supervisorTestEpoch)
	for _, at := range supervisorTickTimes(staticBound) {
		verdict = evaluateSupervisor(st, supervisorObservation{phase: "running:1", agentAlive: true}, supervisorTestEpoch.Add(at))
	}
	if !verdict.fire {
		t.Fatal("instrument check failed: static bound did not fire without a published end")
	}
}

// A resubmitted job with no declared wall time runs with no time cap on the
// agent, so the rental has no authorized end while it runs. Publishing the
// grace deadline instead would let the Lifetime rule destroy that healthy
// job at deadline + drain allowance.
func TestGraceResubmitWithoutWallTimeIsUnbounded(t *testing.T) {
	jobs := []cloud.AgentJob{
		{ID: 1, WallTimeSeconds: int(time.Hour.Seconds())},
		{ID: 2},
	}
	if _, bounded := graceResubmitWallBudget(jobs); bounded {
		t.Fatal("a job without a wall time must make the budget unbounded")
	}

	settings := cloud.SupervisorSettings{MaxLifetimeSeconds: int(time.Hour.Seconds())}
	st := newSupervisorState(settings, supervisorTestEpoch)
	for _, at := range supervisorTickTimes(10 * time.Hour) {
		if v := evaluateSupervisor(st, supervisorObservation{
			phase: "running:2", agentAlive: true, unbounded: true,
		}, supervisorTestEpoch.Add(at)); v.fire {
			t.Fatalf("Lifetime fired at %s while the agent published no authorized end: %+v", at, v)
		}
	}
}

func TestReadSupervisorAuthorizedEndUnbounded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "end")
	if err := os.WriteFile(path, []byte(supervisorUnboundedEnd+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	end, unbounded := readSupervisorAuthorizedEnd(path)
	if !unbounded || !end.IsZero() {
		t.Fatalf("read = (%v, %v), want (zero, true)", end, unbounded)
	}
}

// stubGraceLoopR2 fakes the R2 list/put seams the grace loop touches and
// shortens its poll interval so the loop reaches its (already expired)
// deadline on the first tick and returns. Marker writes to /var/run fail
// harmlessly when the test user is not root.
func stubGraceLoopR2(t *testing.T) {
	t.Helper()
	resetGraceJobDecisions(t)
	prevList, prevPut := graceR2List, r2PutForAgent
	prevPoll := graceWaitPollInterval
	t.Cleanup(func() {
		graceR2List, r2PutForAgent = prevList, prevPut
		graceWaitPollInterval = prevPoll
	})
	graceR2List = func(_ context.Context, _, _ string) ([]string, error) { return nil, nil }
	r2PutForAgent = func(_, _, _ string) error { return nil }
	graceWaitPollInterval = 5 * time.Millisecond
	// The loop publishes its authorized end and, on expiry, writes the
	// self-destruct marker; keep both out of the real /var/run.
	prevDir, prevEnd := supervisorMarkerDir, supervisorAuthorizedEndPath
	t.Cleanup(func() { supervisorMarkerDir, supervisorAuthorizedEndPath = prevDir, prevEnd })
	supervisorMarkerDir = t.TempDir()
	supervisorAuthorizedEndPath = filepath.Join(supervisorMarkerDir, supervisorAuthorizedEndMarker)
}

// The grace loop must record every phase it writes to R2 through the
// injected setter as well: the sidecar reads only the local phase file, and
// a rental that enters grace with a stall phase (staging:<job>, setup:<job>)
// still on disk would otherwise be destroyed by PhaseStall mid-grace.
func TestGraceWaitLoopRecordsGracePhaseThroughSetter(t *testing.T) {
	stubGraceLoopR2(t)

	var phases []string
	graceWaitLoop(graceWaitConfig{
		InstanceID:      "42",
		R2Bucket:        "bucket",
		Timeout:         time.Millisecond, // expired by the first tick
		SelfDestructCmd: "true",
		LogDir:          t.TempDir(),
		OnPhase:         func(phase string) { phases = append(phases, phase) },
	})
	if !slices.Contains(phases, "grace") || !slices.Contains(phases, "destroying") ||
		slices.Index(phases, "grace") >= slices.Index(phases, "destroying") {
		t.Fatalf("recorded phases = %v, want grace then destroying through the injected setter", phases)
	}
}

// A rejected source update wrote a per-job phase but has no job to run;
// grace must be restored on both R2 and the sidecar's local phase surface.
func TestGraceWaitLoopRejectedSourceUpdateRestoresGrace(t *testing.T) {
	stubGraceLoopR2(t)
	prevGet, prevDelete := graceR2Get, graceR2Delete
	t.Cleanup(func() { graceR2Get, graceR2Delete = prevGet, prevDelete })
	graceR2Delete = func(_ context.Context, _, _ string) error { return nil }
	listed := false
	graceR2List = func(_ context.Context, _, prefix string) ([]string, error) {
		if prefix == controlplane.GraceReleasePrefix(42) && listed {
			return []string{"release.json"}, nil
		}
		if prefix == controlplane.GraceJobsPrefix(42) && !listed {
			listed = true
			return []string{"bad.json"}, nil
		}
		return nil, nil
	}
	graceR2Get = func(_ context.Context, _, key string) (string, error) {
		if key == controlplane.GraceCommandAckKey(42, "bad") {
			return "", controlplane.ErrControlObjectNotFound
		}
		// A well-formed exact-attempt job whose source update names its own
		// project root but no pinned key: admission passes, and the update
		// is rejected after the per-job staging phase was written.
		return `{"jobs":[{"id":42,"run_id":420,"dir":"/workspace/.weft/attempts/job-42-run-420/project"}],` +
			`"sources":[{"remote_dir":"/workspace/.weft/attempts/job-42-run-420/project"}]}`, nil
	}
	var phases []string
	graceWaitLoop(graceWaitConfig{
		InstanceID: "42", R2Bucket: "bucket", Timeout: time.Minute,
		SelfDestructCmd: "true", LogDir: t.TempDir(),
		OnPhase: func(phase string) { phases = append(phases, phase) },
	})
	idx := slices.Index(phases, "staging:42")
	if idx < 0 || !slices.Contains(phases[idx+1:], "grace") {
		t.Fatalf("phases = %v, want staging:42 followed by grace after rejection", phases)
	}
}

// With no injected setter (the standalone grace-wait subcommand), the loop
// must still keep the sidecar's local phase file current.
func TestGraceWaitLoopDefaultSetterWritesLocalPhaseFile(t *testing.T) {
	stubGraceLoopR2(t)

	logDir := t.TempDir()
	graceWaitLoop(graceWaitConfig{
		InstanceID:      "42",
		R2Bucket:        "bucket",
		Timeout:         time.Millisecond,
		SelfDestructCmd: "true",
		LogDir:          logDir,
	})
	data, err := os.ReadFile(filepath.Join(logDir, "instance-phase.txt"))
	if err != nil {
		t.Fatalf("read local phase file: %v", err)
	}
	if strings.TrimSpace(string(data)) != "destroying" {
		t.Fatalf("local phase file = %q, want destroying after grace expiry", data)
	}
}

func TestGraceResubmissionInfraFailureRetiresWithoutAnotherGracePoll(t *testing.T) {
	stubGraceLoopR2(t)
	installFakeRcloneForSourceTarballs(t, t.TempDir())
	prevGet, prevDelete, prevRunner := graceR2Get, graceR2Delete, runJobSequenceForGrace
	t.Cleanup(func() { graceR2Get, graceR2Delete, runJobSequenceForGrace = prevGet, prevDelete, prevRunner })
	graceR2Delete = func(_ context.Context, _, _ string) error { return nil }
	ran, polledAfterFailure := false, false
	graceR2List = func(_ context.Context, _, prefix string) ([]string, error) {
		if prefix == controlplane.GraceReleasePrefix(42) && ran {
			polledAfterFailure = true
			return []string{"release.json"}, nil // bounds the regression path
		}
		if prefix == controlplane.GraceJobsPrefix(42) && !ran {
			return []string{"jobs.json"}, nil
		}
		return nil, nil
	}
	graceR2Get = func(_ context.Context, _, key string) (string, error) {
		if key == controlplane.GraceCommandAckKey(42, "jobs") {
			return "", controlplane.ErrControlObjectNotFound
		}
		return `{"jobs":[{"id":96,"run_id":960,"dir":"/workspace/.weft/attempts/job-96-run-960/project"}]}`, nil
	}
	runJobSequenceForGrace = func(_ []cloud.AgentJob, _ jobSequenceConfig) jobSequenceResult {
		ran = true
		return jobSequenceResult{AnyFailed: true, AnyInfraFailed: true, FailedJobs: []int64{96}}
	}
	graceWaitLoop(graceWaitConfig{
		InstanceID: "42", R2Bucket: "bucket", Timeout: time.Minute,
		SelfDestructCmd: "true", LogDir: t.TempDir(),
	})
	if !ran || polledAfterFailure {
		t.Fatalf("ran=%t, resumed grace after infra failure=%t", ran, polledAfterFailure)
	}
	if _, err := os.Stat(selfDestructMarkerPath()); err != nil {
		t.Fatalf("rental did not retire: %v", err)
	}
}
