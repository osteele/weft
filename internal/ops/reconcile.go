// Package ops provides unified job operations shared between CLI and TUI.
package ops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hooks"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/session"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/workdir"
)

// ReconcileResult describes what happened during reconciliation.
type ReconcileResult struct {
	Action     string // "none", "update_db", "update_remote", "conflict_resolved"
	OldStatus  string
	NewStatus  string
	Conflict   bool
	Resolution string
	Error      error
	// StatusUnobserved reports that reconciliation did not observe the job's
	// remote status: the queue writer was unknown, or the runner state was
	// inconclusive about the attempt.
	StatusUnobserved bool
	// NoRemoteContact reports that nothing remote was read.
	NoRemoteContact bool
}

// ReconcileOptions configures reconciliation behavior.
type ReconcileOptions struct {
	Timeout           time.Duration
	QueueUnknownAfter time.Duration
	Now               func() time.Time
}

var queueSourceSync = syncQueueJobSources
var queueAppender = AppendJobToQueueWithSourceAndR2

func syncQueueJobSources(database *sql.DB, job *db.Job, timeout time.Duration) (string, error) {
	if job.WorkingDir == "" {
		return "", nil
	}
	localDir := workdir.ResolveLocal(job.WorkingDir)
	remoteDir := workdir.ToTildeRelative(job.WorkingDir)
	sourceSHA256 := ""
	hash, hashErr := srcsync.ComputeSourceSHA256ForCommands(context.Background(), database, localDir, []string{job.Command}, job.ID)
	if hashErr == nil {
		sourceSHA256 = hash
	}
	if err := srcsync.SyncSourcesToHostForCommands(context.Background(), database, job.Host, localDir, remoteDir, job.Inputs, []string{job.Command}, job.ID); err != nil {
		return "", fmt.Errorf("sync sources: %w", err)
	}
	if sourceSHA256 != "" {
		if err := srcsync.WriteRemoteSourceMarkerForJob(job.Host, remoteDir, job.ID, sourceSHA256, timeout); err != nil {
			return "", fmt.Errorf("write source marker: %w", err)
		}
	}
	return sourceSHA256, nil
}

// Reconcile performs three-way merge between base (last synced), local (pending),
// and remote (probed) states. It determines what action to take based on which
// states have diverged.
//
// The three states are:
//   - Base: job.LastSyncedStatus - what remote was at last successful sync
//   - Local: job.PendingStatus - what user wants (nil = no pending change)
//   - Remote: remoteStatus - what remote actually is now
//
// Returns a ReconcileResult describing what action was taken.
func Reconcile(database *sql.DB, job *db.Job, remoteStatus string, opts ReconcileOptions) (*ReconcileResult, error) {
	base := job.LastSyncedStatus
	local := job.PendingStatus
	remote := remoteStatus

	// If base is empty (legacy job or first sync), treat current status as base
	if base == "" {
		base = job.Status
	}

	// Log reconcile inputs for debugging
	pendingStr := "nil"
	if local != nil {
		pendingStr = *local
	}
	oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
		oplog.WithDetailf("reconcile-input: base=%s pending=%s remote=%s", base, pendingStr, remote))
	// Terminal job intent cannot rewrite a finished attempt. Clear the stale
	// request regardless of the remote observation; the job-level requested
	// status already carries the user's cancellation or kill.
	if local != nil && (*local == db.StatusCanceled || *local == db.StatusKilled) &&
		db.LatestAttemptHasRecordedOutcome(database, job.ID) {
		if err := db.ClearPendingStatus(database, job.ID); err != nil {
			return nil, err
		}
		oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
			oplog.WithDetailf("cleared stale %s intent on a finished attempt", *local))
		return &ReconcileResult{
			Action:     "update_db",
			OldStatus:  base,
			NewStatus:  remote,
			Resolution: fmt.Sprintf("cleared stale %s intent on a finished attempt", *local),
		}, nil
	}

	// Case 1: No local intent and remote unchanged from base
	if local == nil && base == remote {
		return &ReconcileResult{Action: "none"}, nil
	}

	// Case 2: Remote changed, no local intent (pure sync)
	if local == nil && base != remote {
		if err := db.UpdateStatusAndLastSynced(database, job.ID, remote); err != nil {
			return nil, err
		}
		oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
			oplog.WithDetailf("sync: %s -> %s", base, remote))
		return &ReconcileResult{
			Action:    "update_db",
			OldStatus: base,
			NewStatus: remote,
		}, nil
	}

	// Case 3: Local intent, remote unchanged from base (pure ops)
	if local != nil && base == remote {
		result, err := applyPendingToRemote(database, job, *local, opts)
		if err != nil {
			// If connection error, leave pending in place for retry
			if ssh.IsConnectionError(err.Error()) {
				return &ReconcileResult{
					Action: "none",
					Error:  err,
				}, nil
			}
			if errors.Is(err, ErrPinnedHostDispatchHeld) {
				return &ReconcileResult{
					Action:     "none",
					Resolution: "deferred: " + err.Error(),
				}, nil
			}
			// The intent was stamped on an attempt that had already
			// finished. Leaving it in place would re-offer the same
			// no-op every pass; the attempt's outcome is what stands.
			if errors.Is(err, db.ErrAttemptAlreadyTerminal) {
				if clearErr := db.ClearPendingStatus(database, job.ID); clearErr != nil {
					return nil, clearErr
				}
				oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
					oplog.WithDetailf("dropped stale %s intent on a finished attempt", *local))
				return &ReconcileResult{
					Action:     "update_db",
					OldStatus:  base,
					NewStatus:  remote,
					Resolution: fmt.Sprintf("dropped stale %s intent recorded against a finished attempt", *local),
				}, nil
			}
			return nil, err
		}
		return result, nil
	}

	// Case 4: Both changed to same state (convergence)
	if local != nil && *local == remote {
		// A terminal request stamped on an attempt that already has an
		// outcome is complete at the job level; do not rewrite that attempt
		// (Failed -> Canceled is intentionally not a lifecycle transition).
		if (*local == db.StatusCanceled || *local == db.StatusKilled) &&
			db.LatestAttemptHasRecordedOutcome(database, job.ID) {
			if err := db.ClearPendingStatus(database, job.ID); err != nil {
				return nil, err
			}
			return &ReconcileResult{
				Action:     "update_db",
				OldStatus:  base,
				NewStatus:  remote,
				Resolution: fmt.Sprintf("cleared stale %s intent on a finished attempt", *local),
			}, nil
		}
		if err := db.ClearPendingAndUpdateStatus(database, job.ID, remote); err != nil {
			return nil, err
		}
		oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
			oplog.WithDetailf("converged: pending %s matches remote", remote))
		return &ReconcileResult{
			Action:    "update_db",
			OldStatus: base,
			NewStatus: remote,
		}, nil
	}

	// Case 5: Job is queued locally but does not exist remotely
	if job.Status == db.StatusQueued && remoteStatus == "" {
		if err := applyQueueToRemote(database, job, opts.Timeout); err != nil {
			if errors.Is(err, ErrPinnedHostDispatchHeld) {
				return &ReconcileResult{
					Action:     "none",
					Resolution: "deferred: " + err.Error(),
				}, nil
			}
			return nil, err
		}
		// Set queued_at when job is successfully added to the remote queue
		if err := db.SetQueuedAtNow(database, job.ID); err != nil {
			return nil, err
		}
		return &ReconcileResult{
			Action:    "update_remote",
			OldStatus: job.Status,
			NewStatus: db.StatusQueued,
		}, nil
	}

	// Case 6: Conflict - local wants one thing, remote became something else
	return resolveConflict(database, job, base, *local, remote, opts)
}

// resolveConflict handles the case where both local and remote have diverged from base.
func resolveConflict(database *sql.DB, job *db.Job, base, local, remote string, opts ReconcileOptions) (*ReconcileResult, error) {
	oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
		oplog.WithDetailf("conflict: base=%s local=%s remote=%s", base, local, remote))

	if db.IsTerminalStatus(remote) {
		// If local intent is to requeue, the terminal state is from the previous run.
		// Apply the requeue rather than accepting stale completion.
		if local == db.StatusQueued {
			result, err := applyPendingToRemote(database, job, local, opts)
			switch {
			case err == nil:
				result.Conflict = true
				result.Resolution = fmt.Sprintf("requeued over stale terminal state %s", remote)
				return result, nil
			case errors.Is(err, ErrPinnedHostDispatchHeld):
				return &ReconcileResult{
					Action:     "none",
					Conflict:   true,
					Resolution: "deferred: " + err.Error(),
				}, nil
			case ssh.IsConnectionError(err.Error()):
				return &ReconcileResult{
					Action:     "none",
					Conflict:   true,
					Resolution: "deferred: connection error",
					Error:      err,
				}, nil
			case errors.Is(err, db.ErrAttemptAlreadyTerminal):
				// The intent was stamped on an attempt that had already
				// finished, so it describes no run anyone asked for. Fall
				// through to accepting the remote's terminal state, which
				// also clears the stale intent.
			default:
				return nil, err
			}
		}

		// Remote reached a terminal state - accept it
		if err := db.ClearPendingAndUpdateStatus(database, job.ID, remote); err != nil {
			return nil, err
		}
		return &ReconcileResult{
			Action:     "conflict_resolved",
			OldStatus:  base,
			NewStatus:  remote,
			Conflict:   true,
			Resolution: fmt.Sprintf("accepted terminal remote state %s (pending was %s)", remote, local),
		}, nil
	}

	// Remote not terminal - keep trying for local intent
	result, err := applyPendingToRemote(database, job, local, opts)
	if err != nil {
		if errors.Is(err, ErrPinnedHostDispatchHeld) {
			return &ReconcileResult{
				Action:     "none",
				Conflict:   true,
				Resolution: "deferred: " + err.Error(),
			}, nil
		}
		if ssh.IsConnectionError(err.Error()) {
			return &ReconcileResult{
				Action:     "none",
				Conflict:   true,
				Resolution: "deferred: connection error",
				Error:      err,
			}, nil
		}
		return nil, err
	}
	result.Conflict = true
	result.Resolution = fmt.Sprintf("applied local intent %s (remote was %s)", local, remote)
	return result, nil
}

// applyPendingToRemote attempts to make the remote state match the pending status.
func applyPendingToRemote(database *sql.DB, job *db.Job, targetStatus string, opts ReconcileOptions) (*ReconcileResult, error) {
	timeout := opts.Timeout
	if timeout == 0 {
		timeout = 30 * time.Second
	}

	// A queue/draft intent recorded against an attempt that has already
	// finished is stale: a real requeue opens a fresh attempt, so the latest
	// one is never terminal. Refuse before touching the remote, because the
	// remote work here is an sbatch submission or a queue append — telling a
	// cluster to run a job that already ran, and only then discovering from
	// ErrAttemptAlreadyTerminal that the local write is refused.
	if targetStatus == db.StatusQueued || targetStatus == db.StatusDraft {
		if db.LatestAttemptHasRecordedOutcome(database, job.ID) {
			return nil, fmt.Errorf("%w: job %d intent %s", db.ErrAttemptAlreadyTerminal, job.ID, targetStatus)
		}
	}

	var err error
	resolvedStatus := targetStatus
	switch targetStatus {
	case db.StatusKilled:
		err = applyKillToRemote(job, timeout)
	case db.StatusCanceled:
		err = applyCancelToRemote(job, timeout)
	case db.StatusDead:
		// Legacy: treat pending dead as a kill request.
		err = applyKillToRemote(job, timeout)
		resolvedStatus = db.StatusKilled
	case db.StatusRunning:
		if job.UsesSlurm() {
			err = applyStartToRemote(database, job, timeout)
			resolvedStatus = db.StatusQueued
		} else if job.Status == db.StatusPaused {
			err = applyResumeToRemote(job, timeout)
		} else {
			err = applyStartToRemote(database, job, timeout)
		}
	case db.StatusQueued:
		err = applyQueueToRemote(database, job, timeout)
	case db.StatusPaused:
		err = applyPauseToRemote(job, timeout)
	case db.StatusDraft:
		err = applyDraftToRemote(job, timeout)
	default:
		return nil, fmt.Errorf("unsupported pending status: %s", targetStatus)
	}

	if err != nil {
		return nil, err
	}

	// Success - update status and clear pending
	if err := db.ClearPendingAndUpdateStatus(database, job.ID, resolvedStatus); err != nil {
		return nil, err
	}

	// Set queued_at when job is successfully added to the remote queue
	if resolvedStatus == db.StatusQueued {
		if err := db.SetQueuedAtNow(database, job.ID); err != nil {
			return nil, err
		}
	}

	oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
		oplog.WithDetailf("applied pending: %s -> %s", job.Status, targetStatus))

	return &ReconcileResult{
		Action:    "update_remote",
		OldStatus: job.Status,
		NewStatus: resolvedStatus,
	}, nil
}

// applyKillToRemote kills the job on the remote host.
func applyKillToRemote(job *db.Job, timeout time.Duration) error {
	if job.UsesSlurm() {
		return cancelSlurmJob(job, timeout)
	}
	// Queue-runner jobs (no session name) are killed via PID
	if job.UsesQueueRunner() {
		return killQueueRunnerJob(job, timeout)
	}

	// Regular jobs have their own tmux sessions
	tmuxSession := session.JobTmuxSession(job.ID, job.SessionName)
	killCmd := fmt.Sprintf("tmux kill-session -t '%s'", tmuxSession)
	_, stderr, err := ssh.RunWithTimeout(job.Host, killCmd, timeout)
	if err != nil {
		if ssh.IsConnectionError(stderr) {
			return fmt.Errorf("connection error: %s", stderr)
		}
		// Session might already be gone - that's OK
	}
	return nil
}

func applyPauseToRemote(job *db.Job, timeout time.Duration) error {
	if job.UsesSlurm() {
		return fmt.Errorf("%w for slurm jobs", ErrPauseNotSupported)
	}
	// Create .paused marker file so queue runner knows this is intentional
	pausedFile := session.SimplePausedFile(job.ID)
	touchCmd := fmt.Sprintf("touch %s", pausedFile)
	if _, stderr, err := ssh.RunWithTimeout(job.Host, touchCmd, timeout); err != nil {
		if ssh.IsConnectionError(stderr) {
			return fmt.Errorf("connection error: %s", strings.TrimSpace(stderr))
		}
		return fmt.Errorf("create paused marker: %w", err)
	}
	return signalJobProcess(job, "STOP", timeout)
}

func applyResumeToRemote(job *db.Job, timeout time.Duration) error {
	if job.UsesSlurm() {
		return fmt.Errorf("%w for slurm jobs", ErrResumeNotSupported)
	}
	if err := signalJobProcess(job, "CONT", timeout); err != nil {
		return err
	}
	// Remove .paused marker file
	pausedFile := session.SimplePausedFile(job.ID)
	rmCmd := fmt.Sprintf("rm -f %s", pausedFile)
	_, _, _ = ssh.RunWithTimeout(job.Host, rmCmd, timeout) // Best effort
	return nil
}

func signalJobProcess(job *db.Job, signal string, timeout time.Duration) error {
	pgidFile := session.SimplePgidFile(job.ID)
	pidPattern := session.PidFilePattern(job.ID)
	// Try PGID file first (for queue-runner jobs that use setsid).
	// Then fall back to PID file, but signal the entire process group to reach child processes.
	// Using ps to get the PGID ensures we signal all processes spawned by the job.
	cmd := fmt.Sprintf(`pgid=$(cat %s 2>/dev/null | head -1); `+
		`if [ -n "$pgid" ] && ps -p $pgid > /dev/null 2>&1; then `+
		`kill -%s -$pgid; exit 0; fi; `+
		`pid=$(cat %s 2>/dev/null | head -1); `+
		`if [ -n "$pid" ] && ps -p $pid > /dev/null 2>&1; then `+
		`pgid=$(ps -o pgid= -p $pid 2>/dev/null | tr -d " "); `+
		`if [ -n "$pgid" ]; then kill -%s -$pgid; else kill -%s $pid; fi; exit 0; fi; `+
		`echo "no running process found" >&2; exit 3`,
		pgidFile, signal, pidPattern, signal, signal)
	_, stderr, err := ssh.RunWithTimeout(job.Host, cmd, timeout)
	if err != nil {
		if ssh.IsConnectionError(stderr) {
			return fmt.Errorf("connection error: %s", strings.TrimSpace(stderr))
		}
		if strings.TrimSpace(stderr) != "" {
			return fmt.Errorf("%s signal failed: %s", signal, strings.TrimSpace(stderr))
		}
		return fmt.Errorf("%s signal failed", signal)
	}
	return nil
}

// applyCancelToRemote removes a queued job from the remote queue.
// If the job is already running (queue runner started it before cancel),
// this also kills the running process.
func applyCancelToRemote(job *db.Job, timeout time.Duration) error {
	if job.UsesSlurm() {
		return cancelSlurmJob(job, timeout)
	}

	// Remove from queue file (in case it's still queued)
	if err := removeFromQueueFile(job.Host, job.ID, timeout); err != nil {
		// Only fail on connection errors, non-connection errors are OK
		if ssh.IsConnectionError(err.Error()) {
			return err
		}
	}

	// Also kill the process if it's running. applyKillToRemote dispatches on
	// the job's execution backend (queue-runner PID kill vs tmux session kill),
	// so this covers both a queue-runner job the runner started after the
	// cancel was requested and a cancel issued against an already-running
	// tmux-session job.
	return applyKillToRemote(job, timeout)
}

// KillQueueRunnerJob is an exported wrapper around killQueueRunnerJob for
// callers in other packages that need to SSH-kill a queue-runner-managed
// job's process tree given a snapshot of its pre-move host and start_time.
// Used by the --force move path after TransferClaim has closed the source
// attempt in the DB; the source process on the on-prem host still needs an
// explicit kill because the on-prem queue runner doesn't watch attempt
// state in the central DB.
func KillQueueRunnerJob(job *db.Job, timeout time.Duration) error {
	return killQueueRunnerJob(job, timeout)
}

// killQueueRunnerJob kills a queue-runner managed job via its PID and process group.
func killQueueRunnerJob(job *db.Job, timeout time.Duration) error {
	pidFile := session.JobPidFile(job.ID, job.StartTime)
	pgidFile := session.SimplePgidFile(job.ID)
	killReasonFile := session.SimpleKillReasonFile(job.ID)
	statusFile := session.SimpleStatusFile(job.ID)

	// Write kill reason before sending signals, then kill both the wrapper process
	// (pid file) and the command's process group (pgid file). After SIGKILL,
	// give the wrapper's SIGTERM trap a moment to write the status file
	// (see WrapCommandWithExitCapture); if it didn't (SIGKILL beat it, or
	// the wrapper was already wedged), write a synthetic status so the
	// runner's refreshRunningJobs can free the slot promptly. Without this
	// fallback, the wrapper becomes a zombie and the slot stays occupied
	// until the zombie-detection path catches up.
	// Note: pidFile contains ~ which must NOT be single-quoted (prevents expansion)
	killCmd := fmt.Sprintf(`
		# Write kill reason before sending signals
		echo "user_kill" > %s
		# Record whether the job ever actually started — we'll only write a
		# synthetic .status if at least one of pid/pgid existed at kill time.
		# Otherwise this kill targets a queued-but-never-started job and a
		# 137 status file would falsely tell the runner the job had run and
		# completed, blocking later `+"`weft restart`"+`.
		had_proc=0
		# Kill wrapper process
		if [ -f %s ]; then had_proc=1; kill $(cat %s) 2>/dev/null || true; fi
		# Kill process group (setsid tree) - the minus sign targets the whole group
		if [ -f %s ]; then
			had_proc=1
			pgid=$(cat %s 2>/dev/null)
			if [ -n "$pgid" ]; then
				kill -TERM -$pgid 2>/dev/null || true
				sleep 0.5
				kill -KILL -$pgid 2>/dev/null || true
			fi
			rm -f %s
		fi
		# Belt-and-suspenders: ensure a .status file exists so the queue runner
		# can recover the slot even if the wrapper's TERM trap didn't fire OR
		# fired but was preempted by SIGKILL mid-write (leaves an empty file).
		# Test -s (non-empty) rather than -f (exists) so we overwrite a partial
		# write from a trap that started but didn't finish.
		if [ $had_proc -eq 1 ]; then
			sleep 0.2
			if [ ! -s %s ]; then echo 137 > %s; fi
		fi
	`, killReasonFile, pidFile, pidFile, pgidFile, pgidFile, pgidFile, statusFile, statusFile)

	_, stderr, err := ssh.RunWithTimeout(job.Host, killCmd, timeout)
	if err != nil && ssh.IsConnectionError(stderr) {
		return fmt.Errorf("connection error: %s", stderr)
	}
	return nil
}

// removeFromQueueFile removes a job from the remote queue by issuing a cancel command.
func removeFromQueueFile(host string, jobID int64, timeout time.Duration) error {
	cancelCmd := opsqueue.NewCancelCommand(jobID)
	opts := opsqueue.AppendCommandOptions{Timeout: timeout}
	if err := appendQueueCommand(host, cancelCmd, opts); err != nil {
		if hostUsesR2Queue(host) {
			return err
		}
		var qaErr *opsqueue.QueueAppendError
		if e, ok := err.(*opsqueue.QueueAppendError); ok {
			qaErr = e
			if qaErr.IsConnectionError() {
				return fmt.Errorf("connection error: %s", qaErr.Stderr)
			}
		} else if ssh.IsConnectionError(err.Error()) {
			return fmt.Errorf("connection error: %s", err.Error())
		}
		// Non-connection errors are OK (job might not be in queue)
	}
	return nil
}

// applyDraftToRemote ensures no remote execution state exists for a draft job.
// This removes the job from any queue and kills any running process.
func applyDraftToRemote(job *db.Job, timeout time.Duration) error {
	if job.UsesSlurm() {
		return cancelSlurmJob(job, timeout)
	}

	// Remove from queue if present
	if err := removeFromQueueFile(job.Host, job.ID, timeout); err != nil {
		if ssh.IsConnectionError(err.Error()) {
			return err
		}
		// Non-connection errors are OK (not in queue)
	}

	// Kill if running
	if err := applyKillToRemote(job, timeout); err != nil {
		return err
	}

	return nil
}

// applyQueueToRemote adds a job to the remote queue file.
func applyQueueToRemote(database *sql.DB, job *db.Job, timeout time.Duration) error {
	if job != nil && job.UsesSlurm() {
		if err := pinnedDispatchCordonGate(context.Background(), database, job, nil, db.IsInventoryExecutionTargetCordoned); err != nil {
			return err
		}
	}
	if job.Host != "" && jobReusesRecordedSource(job) {
		// The row's stored backend chooses the branch below, but the
		// destination may since have been configured differently; admit
		// source reuse only against the destination as resolved now.
		destination, err := resolveSourceReuseDestinationBackend(job.Host, timeout)
		if err != nil {
			return err
		}
		if err := sourceReuseAdmissionError(job, destination); err != nil {
			return err
		}
		if job.UsesSlurm() {
			return fmt.Errorf("%w: job %s is recorded for the slurm backend, whose submission path syncs the live working tree; resubmit it to host %s",
				ErrSourceReuseUnsupported, ids.FormatJobID(job.ID), job.Host)
		}
	}
	if job.UsesSlurm() {
		var sourceWrites map[string]bool
		var beforeSourceWrite func(string)
		if len(job.Needs) > 0 {
			sourceWrites = make(map[string]bool)
			beforeSourceWrite = func(remotePath string) {
				sourceWrites[path.Clean(workdir.ToTildeRelative(remotePath))] = true
			}
		}
		if job.WorkingDir != "" {
			if err := srcsync.SyncSourcesToHostWithTimeout(context.Background(), database, job.Host, workdir.ResolveLocal(job.WorkingDir), workdir.ToTildeRelative(job.WorkingDir), job.Inputs, timeout, beforeSourceWrite, job.ID); err != nil {
				return fmt.Errorf("sync sources: %w", err)
			}
		}
		if failures := stageArtifactNeedsForHost(database, job.Host, db.BackendSlurm, []*db.Job{job}, timeout, defaultR2Client, sourceWrites); len(failures) > 0 {
			if err := failures[job.ID]; err != nil {
				return fmt.Errorf("stage artifact needs: %w", err)
			}
			return fmt.Errorf("stage artifact needs: unknown failure")
		}
		_, _, err := submitSlurmJob(database, job, timeout)
		return err
	}
	// Jobs with no host (e.g., cloud instance jobs whose instance has ended)
	// are requeued locally — no SSH needed. The scheduler will place them on a
	// new host when the user launches a new campaign or assignment.
	if job.Host == "" {
		return nil
	}
	sourceSHA256 := ""
	if !jobReusesRecordedSource(job) {
		// A source-reuse entry runs from its recorded manifest (attached by
		// the appender), so the live tree is never synced for it.
		var err error
		sourceSHA256, err = queueSourceSync(database, job, timeout)
		if err != nil {
			return err
		}
	}
	if !hostUsesR2Queue(job.Host) {
		if failures := stageArtifactNeedsForHost(database, job.Host, db.BackendQueueRunner, []*db.Job{job}, timeout, defaultR2Client, nil); len(failures) > 0 {
			if err := failures[job.ID]; err != nil {
				return fmt.Errorf("stage artifact needs: %w", err)
			}
			return fmt.Errorf("stage artifact needs: unknown failure")
		}
	}
	return queueAppender(database, job, timeout, sourceSHA256, "")
}

// QueueJobToRemote applies the standard on-prem queue dispatch path for an
// already-recorded host-targeted queued job.
func QueueJobToRemote(database *sql.DB, job *db.Job, timeout time.Duration) error {
	return applyQueueToRemote(database, job, timeout)
}

// applyStartToRemote starts a queued or draft job on the remote host.
func applyStartToRemote(database *sql.DB, job *db.Job, timeout time.Duration) error {
	if job.UsesSlurm() {
		return applyQueueToRemote(database, job, timeout)
	}
	// For draft jobs, first add to queue
	if job.Status == db.StatusDraft {
		if err := applyQueueToRemote(database, job, timeout); err != nil {
			return fmt.Errorf("queue draft job: %w", err)
		}
		// Set queued_at since job is now in queue
		if err := db.SetQueuedAtNow(database, job.ID); err != nil {
			return fmt.Errorf("set queued_at: %w", err)
		}
		// Update job status to queued for startQueuedJobNow.
		// Don't clear pending_status yet - startQueuedJobNow will clear it on success,
		// and we need it preserved for retry if startQueuedJobNow fails.
		if err := db.QueueDraftForStart(database, job.ID); err != nil {
			return fmt.Errorf("update status to queued: %w", err)
		}
	} else if job.Status != db.StatusQueued {
		return fmt.Errorf("can only start queued or draft jobs, got status %s", job.Status)
	}

	// Signal the queue runner to start this job immediately
	return startQueuedJobNow(database, job, timeout)
}

// ProbeRemoteStatus determines the current status of a job on the remote host.
// Returns the detected status or an error if probing failed.
func ProbeRemoteStatus(job *db.Job, timeout time.Duration) (string, error) {
	if timeout == 0 {
		timeout = 10 * time.Second
	}

	if job.UsesSlurm() {
		info, err := probeSlurmInfo(job, timeout)
		if err != nil {
			return "", err
		}
		if info == nil {
			if job.RemoteID == "" {
				return "", nil
			}
			return job.Status, nil
		}
		return slurmStateToLocal(job, info), nil
	}

	// Queue-runner jobs use pattern-based file lookup
	if job.UsesQueueRunner() {
		return probeQueueRunnerJobStatus(job, timeout)
	}

	// Regular jobs have their own tmux sessions
	tmuxSession := session.JobTmuxSession(job.ID, job.SessionName)
	exists, err := ssh.TmuxSessionExistsQuickTimeout(job.Host, tmuxSession, timeout)
	if err != nil {
		return "", err
	}

	if exists {
		paused := queueRemoteClient.ProcessPaused(job.Host, job.ID, timeout)
		if paused.IsSome() && paused.Unwrap() {
			return db.StatusPaused, nil
		}
		return db.StatusRunning, nil
	}

	// Session doesn't exist - check for status file
	statusFile := session.JobStatusFile(job.ID, job.StartTime, job.SessionName)
	result, err := ReadStatusFile(job.Host, statusFile, timeout)
	if err != nil {
		return "", err
	}

	if result != nil {
		return db.StatusCompleted, nil
	}

	// No session, no status file.
	// For running/paused jobs, this means the job vanished — report as failed.
	// For other states, this could be a race during startup.
	if job.Status == db.StatusRunning || job.Status == db.StatusPaused {
		return db.StatusFailed, nil
	}
	return job.Status, nil
}

// probeQueueRunnerJobStatus checks status for queue-runner managed jobs.
type queueRunnerProbeObservation struct {
	Status              string
	UnresolvedCandidate bool
	Positive            bool
}

func probeQueueRunnerJobStatus(job *db.Job, timeout time.Duration) (string, error) {
	observation, err := probeQueueRunnerJobObservation(job, timeout)
	return observation.Status, err
}

func probeQueueRunnerJobObservation(job *db.Job, timeout time.Duration) (queueRunnerProbeObservation, error) {
	// Check if job is completed (has status file)
	exitCode, _, found := queueRemoteClient.StatusFile(job.Host, job.ID, job.LatestRunID, timeout)
	if found.IsSome() && found.Unwrap() {
		if exitCode == 0 {
			return queueRunnerProbeObservation{Status: db.StatusCompleted, Positive: true}, nil
		}
		return queueRunnerProbeObservation{Status: db.StatusFailed, Positive: true}, nil
	}

	paused := queueRemoteClient.ProcessPaused(job.Host, job.ID, timeout)
	if paused.IsSome() && paused.Unwrap() {
		return queueRunnerProbeObservation{Status: db.StatusPaused, Positive: true}, nil
	}

	// Check if job is current in queue runner
	current := queueRemoteClient.CurrentJob(job.Host, job.ID, timeout)

	// Check if job is still in queue file
	queued := queueRemoteClient.InQueue(job.Host, job.ID, timeout)
	if queued.IsSome() && queued.Unwrap() {
		return queueRunnerProbeObservation{Status: db.StatusQueued, Positive: true}, nil
	}

	// Check if process is running via PID
	running := queueRemoteClient.ProcessRunning(job.Host, job.ID, timeout)
	if running.IsSome() && running.Unwrap() {
		return queueRunnerProbeObservation{Status: db.StatusRunning, Positive: true}, nil
	}
	if current.IsSome() && current.Unwrap() && !(found.IsSome() && !found.Unwrap() && running.IsSome() && !running.Unwrap()) {
		return queueRunnerProbeObservation{Status: db.StatusRunning}, nil
	}

	allDefinitelyAbsent := found.IsSome() && !found.Unwrap() &&
		paused.IsSome() && !paused.Unwrap() &&
		current.IsSome() && !current.Unwrap() &&
		queued.IsSome() && !queued.Unwrap() &&
		running.IsSome() && !running.Unwrap()
	if !allDefinitelyAbsent {
		// A failed or incomplete lookup is unknown, not evidence that the job
		// disappeared. Preserve the local status until every independent probe
		// confirms absence.
		candidate := found.IsSome() && !found.Unwrap() &&
			running.IsSome() && !running.Unwrap() &&
			(job.Status == db.StatusRunning || job.Status == db.StatusStarting || job.Status == db.StatusPaused || job.Status == db.StatusUnresolved)
		return queueRunnerProbeObservation{Status: job.Status, UnresolvedCandidate: candidate}, nil
	}

	// If job has pending cancel/kill/draft status and no remote state, honor it.
	if job.PendingStatus != nil {
		switch *job.PendingStatus {
		case db.StatusCanceled:
			return queueRunnerProbeObservation{Status: db.StatusCanceled, Positive: true}, nil
		case db.StatusKilled, db.StatusDead:
			return queueRunnerProbeObservation{Status: db.StatusKilled, Positive: true}, nil
		case db.StatusDraft:
			return queueRunnerProbeObservation{Status: db.StatusDraft, Positive: true}, nil
		case db.StatusRunning:
			return queueRunnerProbeObservation{Status: db.StatusQueued, Positive: true}, nil
		}
	}
	if isQueuedAndActive(job) {
		// Queue dispatch and runner state publication are not atomic. Keep the
		// durable target queued so the host-sync redispatch path can converge it.
		return queueRunnerProbeObservation{Status: db.StatusQueued, Positive: true}, nil
	}
	if job.Status == db.StatusRunning || job.Status == db.StatusStarting || job.Status == db.StatusPaused || job.Status == db.StatusUnresolved {
		return queueRunnerProbeObservation{Status: job.Status, UnresolvedCandidate: true}, nil
	}
	return queueRunnerProbeObservation{Status: db.StatusDead, Positive: true}, nil
}

// SyncAndReconcile probes remote state and reconciles with local state.
// This is the unified entry point that replaces separate sync and deferred ops execution.
func SyncAndReconcile(database *sql.DB, job *db.Job, opts ReconcileOptions) (*ReconcileResult, error) {
	oldStatus := job.Status
	// Probe remote state
	remoteStatus := ""
	var err error
	writerEvidence, writerContacted := observeExactQueueWriterContact(job)
	if writerEvidence == exactQueueWriterUnknown {
		// Preserve the open attempt and any durable intent through the bounded
		// observation window. With no intent or a start intent, the attempt
		// becomes unresolved at the bound. Terminal and pause intents stay
		// pending until ownership can be observed safely.
		mayBecomeUnresolved := job.PendingStatus == nil || *job.PendingStatus == db.StatusRunning
		becameUnresolved := false
		var observeErr error
		if mayBecomeUnresolved {
			becameUnresolved, observeErr = observeQueueOutcomeUnresolved(database, job, syncNow(opts.Now), effectiveQueueUnknownAfter(opts.QueueUnknownAfter), queueOutcomeWriterUnknownReason)
			if observeErr != nil {
				return nil, observeErr
			}
		}
		if becameUnresolved {
			return &ReconcileResult{Action: "update_db", OldStatus: oldStatus, NewStatus: db.StatusUnresolved, Resolution: queueOutcomeWriterUnknownReason, StatusUnobserved: true, NoRemoteContact: !writerContacted}, nil
		}
		return &ReconcileResult{Action: "none", Resolution: "queue writer observation unknown", StatusUnobserved: true, NoRemoteContact: !writerContacted}, nil
	}
	if writerEvidence == exactQueueWriterActive {
		if err := db.ClearSessionName(database, job.ID); err != nil {
			return nil, err
		}
		job.SessionName = ""
		remoteStatus = db.StatusRunning
	}
	if writerEvidence == exactQueueWriterActive {
		// The attempt-fenced queue writer wins ownership over the tentative
		// tmux handoff. Reconcile against that positive running observation.
		if err := clearQueueOutcomeUnknown(database, job); err != nil {
			return nil, err
		}
	} else if job.UsesSlurm() {
		info, probeErr := probeSlurmInfo(job, opts.Timeout)
		if probeErr != nil {
			err = probeErr
		} else if info != nil {
			if err := db.SetJobRemoteState(database, job.ID, info.State, info.FailureReason); err != nil {
				return nil, err
			}
			remoteStatus = slurmStateToLocal(job, info)
		} else {
			if job.RemoteID == "" {
				remoteStatus = ""
			} else {
				remoteStatus = job.Status
			}
		}
	} else if job.UsesQueueRunner() {
		observation, probeErr := probeQueueRunnerJobObservation(job, opts.Timeout)
		err = probeErr
		remoteStatus = observation.Status
		if err == nil && observation.UnresolvedCandidate {
			becameUnresolved, observeErr := observeQueueOutcomeUnresolved(database, job, syncNow(opts.Now), effectiveQueueUnknownAfter(opts.QueueUnknownAfter), queueOutcomeUnresolvedReason)
			if observeErr != nil {
				return nil, observeErr
			}
			if becameUnresolved {
				return &ReconcileResult{Action: "update_db", OldStatus: oldStatus, NewStatus: db.StatusUnresolved, Resolution: queueOutcomeUnresolvedReason, StatusUnobserved: true}, nil
			}
			return &ReconcileResult{Action: "none", StatusUnobserved: true}, nil
		}
		if err == nil && !observation.UnresolvedCandidate {
			// Positive evidence resolves the observation. Unknown evidence
			// breaks continuity and must not count toward the absence bound.
			err = clearQueueOutcomeUnknown(database, job)
		}
	} else {
		remoteStatus, err = ProbeRemoteStatus(job, opts.Timeout)
	}
	if err != nil {
		oplog.LogJob(oplog.OpJobProbe, job.ID, job.Host,
			oplog.WithDetailf("error current=%s", job.Status),
			oplog.WithError(err))
		return nil, fmt.Errorf("probe remote: %w", err)
	}

	// Log probe result
	oplog.LogJob(oplog.OpJobProbe, job.ID, job.Host,
		oplog.WithDetailf("result=%s current=%s", remoteStatus, job.Status))

	// Reconcile the three states
	result, reconcileErr := Reconcile(database, job, remoteStatus, opts)
	if reconcileErr != nil {
		return nil, reconcileErr
	}

	// Fire hook and record outputs if job transitioned from non-terminal to terminal
	if result != nil && result.NewStatus != "" && hooks.ShouldFireHook(oldStatus, result.NewStatus) {
		updated, fetchErr := db.GetJobByID(database, job.ID)
		if fetchErr == nil && updated != nil {
			hooks.RunOnJobComplete(updated)
			RecordJobOutputs(database, updated)
		}
	}

	return result, nil
}
