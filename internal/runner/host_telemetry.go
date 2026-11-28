package runner

import (
	"log/slog"
	"os"
	"time"

	"github.com/osteele/weft/internal/hosttelemetry"
)

type runningHostSampler struct {
	runID     int64
	startedAt int64
	stop      func()
}

func startHostSampler(paths JobPaths, pid, pgid int, started time.Time, jobID, runID int64) func() {
	return hosttelemetry.Start(paths.HostTelemetry, pid, pgid, runID, started, func(err error) {
		slog.Warn("host telemetry collection failed", "component", "runner", "job_id", jobID, "error", err)
	})
}

// attemptTelemetrySealed reports whether Weft-owned collectors must not append
// to the attempt's raw streams, judged by the persisted completion marker. A
// record naming this attempt seals them. Unreadable evidence, or a readable
// record that cannot be compared because the running entry has no attempt
// identity, also seals them: unknown is never confirmed absence. A readable
// record for a different attempt does not seal the current one.
func attemptTelemetrySealed(paths JobPaths, attempt RunningJobState) bool {
	rec, err := ReadCompletionRecord(paths)
	if err != nil {
		return !os.IsNotExist(err)
	}
	if attempt.RunID == 0 && attempt.StartedAt == 0 {
		return true
	}
	return completionMatchesRunningAttempt(rec, attempt)
}

// publishAttemptCompletion makes completion visibility a telemetry seal for
// one exact attempt (RunID+StartedAt). Under the telemetry fence it joins that
// attempt's host collector, then calls write only while the attempt still
// owns its running entry and no completion (or unreadable evidence) is
// visible for it. Basic/rich sampling and host collector starts take the same
// fence and re-check the marker, so once write returns no Weft collector can
// append for the attempt. write runs with the current running entry and must
// stay local: no remote upload, workdir handoff, or log-uploader stop.
// published reports whether write ran; err is write's result.
func (r *Runner) publishAttemptCompletion(jobID string, attempt RunningJobState, paths JobPaths, write func(current RunningJobState) error) (published bool, err error) {
	r.telemetryMu.Lock()
	defer r.telemetryMu.Unlock()
	// The stop is exact: a stale identity never stops a newer attempt.
	r.stopRunningHostSampler(jobID, attempt)
	current, ok := r.state.GetRunning(jobID)
	if !ok || !exactRunningAttempt(current, attempt) || attemptTelemetrySealed(paths, current) {
		return false, nil
	}
	return true, write(current)
}

// exactRunningAttempt is the RunID+StartedAt identity used by host collector
// ownership; a retry that reuses a run ID still has a distinct start.
func exactRunningAttempt(current, expected RunningJobState) bool {
	return current.RunID == expected.RunID && current.StartedAt == expected.StartedAt
}

// appendAttemptSample runs one basic/rich collection for the exact running
// attempt while holding the telemetry fence and stores the collected
// observations on the running entry before releasing it, so a completion
// published next reflects them. It refuses a missing or different attempt and
// a sealed stream. collect returns false when it appended nothing.
func (r *Runner) appendAttemptSample(jobID string, expected RunningJobState, paths JobPaths, collect func(current *RunningJobState) bool) (appended, stored bool) {
	r.telemetryMu.Lock()
	defer r.telemetryMu.Unlock()
	current, ok := r.state.GetRunning(jobID)
	if !ok || !exactRunningAttempt(current, expected) || attemptTelemetrySealed(paths, current) {
		return false, false
	}
	next := current
	if !collect(&next) {
		return false, false
	}
	return true, r.state.UpdateRunningAttempt(jobID, current, next)
}

func (r *Runner) startRunningHostSampler(jobID string, rs RunningJobState, paths JobPaths, pid, pgid int, started time.Time) {
	if !rs.HostTelemetryEnabled {
		return
	}
	// Ordered against completion publication: a sealed attempt never
	// acquires a new host collector (startup resume, failed re-exec resume).
	r.telemetryMu.Lock()
	defer r.telemetryMu.Unlock()
	if attemptTelemetrySealed(paths, rs) {
		return
	}
	r.processesMu.Lock()
	defer r.processesMu.Unlock()
	current, ok := r.state.GetRunning(jobID)
	if !ok || !exactRunningAttempt(current, rs) {
		return
	}
	if r.hostSamplers == nil {
		r.hostSamplers = make(map[string]runningHostSampler)
	}
	if _, exists := r.hostSamplers[jobID]; exists {
		return
	}
	r.hostSamplers[jobID] = runningHostSampler{
		runID: rs.RunID, startedAt: rs.StartedAt,
		stop: startHostSampler(paths, pid, pgid, started, mustParseInt64(jobID), rs.RunID),
	}
}

// stopRunningHostSampler stops and joins only the sampler owned by the exact
// expected attempt; the returned state guarantees that collector has made its
// final append.
func (r *Runner) stopRunningHostSampler(jobID string, expected RunningJobState) {
	r.processesMu.Lock()
	sampler, exists := r.hostSamplers[jobID]
	if exists && sampler.runID == expected.RunID && sampler.startedAt == expected.StartedAt {
		delete(r.hostSamplers, jobID)
	} else {
		exists = false
	}
	r.processesMu.Unlock()
	if exists {
		sampler.stop()
	}
}

func (r *Runner) stopHostSamplers() {
	r.processesMu.Lock()
	defer r.processesMu.Unlock()
	r.stopHostSamplersLocked()
}

// Samplers do not acquire processesMu; joining under it fences re-exec against
// a waiter or recovery path installing another sampler.
func (r *Runner) stopHostSamplersLocked() {
	for _, sampler := range r.hostSamplers {
		sampler.stop()
	}
	clear(r.hostSamplers)
}

func (r *Runner) resumeHostSamplers() {
	for _, jobID := range r.state.RunningIDs() {
		rs, ok := r.state.GetRunning(jobID)
		if !ok || !rs.HostTelemetryEnabled || rs.HostTelemetryStartedAtNano <= 0 {
			continue
		}
		paths := NewJobPaths(r.logDir, mustParseInt64(jobID))
		// Completion evidence (matching or unreadable) is checked under the
		// telemetry fence inside startRunningHostSampler.
		if _, complete := ReadStatusFile(paths.Status); complete {
			continue
		}
		pid, ok := ReadPIDFile(paths.PID)
		if !ok || !CheckPIDAlive(pid) {
			continue
		}
		pgid, _ := ReadPIDFile(paths.PGID)
		started := time.Unix(0, rs.HostTelemetryStartedAtNano)
		r.startRunningHostSampler(jobID, rs, paths, pid, pgid, started)
	}
}
