package runner

import (
	"log/slog"
	"os"
	"path/filepath"
)

// recoverCanceledAttempts supervises only canceled work during handover. Other
// running attempts remain intact for the successor, and no new work starts.
func (r *Runner) recoverCanceledAttempts() bool {
	drained := true
	for _, key := range r.state.RunningIDs() {
		running, present := r.state.GetRunning(key)
		if !present {
			continue
		}
		jobID := mustParseInt64(key)
		if !r.state.AttemptCanceled(jobID, running.RunID) {
			continue
		}
		r.recoverCanceledAttempt(key, running, NewJobPaths(r.logDir, jobID))
		if current, present := r.state.GetRunning(key); present && exactRunningAttempt(current, running) {
			drained = false
		}
	}
	return drained
}

// recoverCanceledAttempt replaces a lost waiter only after positive group
// absence. Persisted PIDs never authorize signals, and live/unknown groups keep
// their scheduler slot and deferred-successor fence.
func (r *Runner) recoverCanceledAttempt(key string, running RunningJobState, paths JobPaths) bool {
	r.processesMu.Lock()
	owned := r.processes[key] != nil || r.launching[key] != nil || r.drainingCanceled[key] != nil
	r.processesMu.Unlock()
	if owned {
		return false
	}
	jobID := mustParseInt64(key)
	pid, hasPID, pidErr := ReadPIDFileDetailed(paths.PID)
	pgid, hasPGID, pgidErr := ReadPIDFileDetailed(paths.PGID)
	if pidErr != nil || pgidErr != nil || !hasPID || !hasPGID || pid <= 0 || pid != pgid {
		slog.Warn("canceled attempt process identity unknown; retaining occupancy", "job_id", jobID, "run_id", running.RunID, "pid_error", pidErr, "pgid_error", pgidErr)
		return false
	}
	if group := observeProcessGroup(pgid); group != processGroupAbsent {
		if group == processGroupUnknown {
			slog.Warn("canceled attempt group census unknown; retaining occupancy", "job_id", jobID, "run_id", running.RunID, "pgid", pgid)
		}
		return false
	}

	if completion, err := ReadCompletionRecord(paths); err == nil {
		if !completionMatchesRunningAttempt(completion, running) {
			return false
		}
		return r.finishRecoveredAttempt(key, running, paths, completion.ExitCode, completion.EndTime,
			recoveredCompletionCapture(jobID, running, completion, filepath.Dir(paths.Log)))
	} else if !os.IsNotExist(err) {
		slog.Warn("canceled attempt completion unreadable; retaining occupancy", "job_id", jobID, "run_id", running.RunID, "error", err)
		return false
	}

	// Without a saved exit, report cancellation failure, not inferred success
	// or an invented terminating signal. A fresh wrapper status retains its
	// actual exit code, including completion racing the cancellation command.
	exitCode, missingStatus := 1, false
	if _, err := os.Stat(paths.Status); err == nil {
		var found bool
		exitCode, found = ReadStatusFile(paths.Status)
		if !found || !statusFileFreshForRunningAttempt(paths.Status, running) {
			return false
		}
	} else if os.IsNotExist(err) {
		missingStatus = true
	} else {
		return false
	}
	ended := r.now().Unix()
	var outputs []OutputFile
	published, err := r.publishAttemptCompletion(key, running, paths, func(current RunningJobState) error {
		if missingStatus {
			WriteStatusFile(paths, ExitInfo{ExitCode: exitCode})
		}
		WriteKillReasonFile(paths, KillReasonCancelAttempt)
		if exitCode != 0 {
			r.recordRecoveredDeclaredArtifacts(jobID, paths)
		}
		outputs = r.discoverRecoveredOutputs(jobID, exitCode, current, paths)
		WriteRusageFile(paths, current)
		return WriteCompletionRecord(paths, ExitInfo{ExitCode: exitCode}, current, KillReasonCancelAttempt, "", current.StartedAt, ended, outputs)
	})
	if !published || err != nil {
		if err != nil {
			slog.Warn("canceled attempt completion write failed; retaining occupancy", "job_id", jobID, "run_id", running.RunID, "error", err)
		}
		return false
	}
	return r.finishRecoveredAttempt(key, running, paths, exitCode, ended, PostJobCapture{
		JobID: jobID, RunID: running.RunID, WorkDir: running.DiskPath,
		LogDir: filepath.Dir(paths.Log), ExitCode: exitCode, StartTime: running.StartedAt,
		EndTime: ended, OutputDirs: running.OutputDirs, OutputFiles: outputs, SkipOutputs: exitCode != 0,
	})
}
