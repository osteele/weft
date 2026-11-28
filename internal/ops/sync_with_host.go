package ops

import (
	"context"
	"database/sql"
	"log/slog"
	"strconv"
	"time"

	"github.com/osteele/weft/internal/db"
	logutil "github.com/osteele/weft/internal/logging"
	"github.com/osteele/weft/internal/remote"
)

// SyncQueueRunnerJobWithProber syncs a queue runner job using the provided Prober and Host.
// This is the testable version that accepts interfaces for mocking.
func SyncQueueRunnerJobWithProber(
	database *sql.DB,
	job *db.Job,
	prober remote.Prober,
	host remote.Host,
	opts SyncOptions,
) (result SyncResult, err error) {
	timeout := effectiveSyncTimeout(opts.Timeout)
	unknownAfter := effectiveQueueUnknownAfter(opts.QueueUnknownAfter)

	defer func() {
		if err != nil || opts.SkipSamples {
			return
		}
		metaUpdated, metaErr := updateJobCPUSamples(database, job, opts.Timeout)
		if metaErr != nil {
			err = metaErr
			return
		}
		if metaUpdated {
			result.Updated = true
		}
	}()

	// Probe 1: Check if status file exists (job completed)
	completedResult, completionInfo := prober.ProbeCompleted(job.ID)
	if completedResult == remote.ProbeTrue && completionInfo != nil {
		if completionInfo.RunID != 0 && job.LatestRunID != nil && completionInfo.RunID != *job.LatestRunID {
			completedResult = remote.ProbeFalse
		} else {
			capture, ready, captureErr := readSSHCompletion(job, completionInfo.ExitCode, timeout)
			if captureErr != nil || !ready {
				return SyncResult{HostContacted: true}, captureErr
			}
			recordQueueDispatchOK(database, job.ID)
			metaEndTime, _, metaErr := UpdateTimesFromMetadata(database, job, timeout)
			if metaErr != nil {
				return SyncResult{HostContacted: true}, metaErr
			}
			endTime := completionInfo.EndTime
			if metaEndTime > 0 {
				endTime = metaEndTime
			}
			if err := recordSSHCompletion(database, job, completionInfo.ExitCode, endTime, completionInfo.RunID, capture); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			CacheCompletedJobLog(job, timeout)
			// Fetch resource usage data (best-effort)
			_, _ = updateJobResourceUsage(database, job, timeout)
			if err := syncJobTimeseries(database, job, timeout); err != nil {
				slog.Warn("failed to sync timeseries", "component", "sync", "job_id", job.ID, "error", err)
			}
			if err := syncJobTelemetry(database, job, timeout); err != nil {
				slog.Warn("failed to sync telemetry", "component", "sync", "job_id", job.ID, "error", err)
			}
			if err := syncJobHostTelemetry(database, job, timeout); err != nil {
				logutil.WarnDaemonCoalescedID(slog.Default(), logutil.SiteHostTelemetry, job.ID, "failed to sync host telemetry", "component", "sync", "job_id", job.ID, "error", err)
			}
			// Clear the current job marker on remote if it matches this job.
			clearCurrentJobIfMatches(job.Host, job.ID, timeout)
			return SyncResult{Updated: true, HostContacted: true}, nil
		}
	}

	// Process evidence is collected before trusting queue-runner bookkeeping.
	// A stale current/running entry must not keep an absent worker active forever.
	processResult := prober.ProbeProcessRunning(job.ID)

	// Probe 2: Check if job is the current job in queue runner
	currentResult := prober.ProbeCurrent(job.ID)
	if completedResult == remote.ProbeFalse && processResult == remote.ProbeFalse && currentResult == remote.ProbeTrue &&
		(job.Status == db.StatusRunning || job.Status == db.StatusStarting || job.Status == db.StatusPaused || job.Status == db.StatusUnresolved) {
		becameUnresolved, err := observeQueueOutcomeUnresolved(database, job, syncNow(opts.Now), unknownAfter, queueOutcomeCurrentMarkerUnknownReason)
		if err != nil {
			return SyncResult{HostContacted: true}, err
		}
		return SyncResult{Updated: becameUnresolved, HostContacted: true}, nil
	}
	if currentResult == remote.ProbeTrue {
		if processResult == remote.ProbeTrue {
			if err := clearQueueOutcomeUnknown(database, job); err != nil {
				return SyncResult{HostContacted: true}, err
			}
		}
		recordQueueDispatchOK(database, job.ID)
		metadata, err := UpdateStartTimeFromMetadata(database, job, timeout)
		if err != nil {
			return SyncResult{HostContacted: true}, err
		}
		syncPhysicalGPUDevicesFromMetadata(database, job, metadata, timeout)
		if processResult == remote.ProbeTrue {
			if err := syncJobHostTelemetry(database, job, timeout); err != nil {
				logutil.WarnDaemonCoalescedID(slog.Default(), logutil.SiteHostTelemetry, job.ID, "failed to sync host telemetry", "component", "sync", "job_id", job.ID, "error", err)
			}
		}
		switch job.Status {
		case db.StatusQueued:
			if err := db.MarkQueuedJobRunning(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		case db.StatusStarting:
			if err := db.MarkRunningByID(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		case db.StatusDead, db.StatusFailed, db.StatusKilled, db.StatusCanceled:
			if err := db.MarkRunningFromTerminal(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		case db.StatusUnresolved:
			if processResult != remote.ProbeTrue {
				return SyncResult{HostContacted: true}, nil
			}
			if err := db.MarkRunningFromUnresolved(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		}
		return SyncResult{HostContacted: true}, nil
	}

	// Probe 3: Check if job is in queue file (waiting)
	inQueueResult := prober.ProbeInQueue(job.ID)
	if inQueueResult == remote.ProbeTrue {
		if err := clearQueueOutcomeUnknown(database, job); err != nil {
			return SyncResult{HostContacted: true}, err
		}
		recordQueueDispatchOK(database, job.ID)
		if job.PendingStatus != nil && (*job.PendingStatus == db.StatusCanceled || *job.PendingStatus == db.StatusKilled || *job.PendingStatus == db.StatusDead) {
			if err := host.RemoveFromQueue(job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			finalStatus := db.StatusCanceled
			if *job.PendingStatus == db.StatusKilled || *job.PendingStatus == db.StatusDead {
				finalStatus = db.StatusKilled
			}
			if err := db.ClearPendingAndUpdateStatus(database, job.ID, finalStatus); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		}

		// Job is queued - if DB says running, fix it
		if job.Status == db.StatusRunning || job.Status == db.StatusUnresolved {
			if err := db.MarkQueuedByID(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		}
		return SyncResult{HostContacted: true}, nil
	}

	// Probe 4: Check if process is paused via PID
	pausedResult := prober.ProbeProcessPaused(job.ID)
	if pausedResult == remote.ProbeTrue {
		if err := clearQueueOutcomeUnknown(database, job); err != nil {
			return SyncResult{HostContacted: true}, err
		}
		metadata, err := UpdateStartTimeFromMetadata(database, job, timeout)
		if err != nil {
			return SyncResult{HostContacted: true}, err
		}
		syncPhysicalGPUDevicesFromMetadata(database, job, metadata, timeout)
		switch job.Status {
		case db.StatusQueued, db.StatusStarting, db.StatusRunning:
			if err := db.MarkPausedByID(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		case db.StatusDead, db.StatusFailed, db.StatusKilled, db.StatusCanceled:
			if err := db.MarkPausedFromTerminal(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		case db.StatusUnresolved:
			if err := db.MarkPausedFromUnresolved(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		case db.StatusPaused:
			return SyncResult{HostContacted: true}, nil
		}
	}

	// Probe 5: Check if process is running via PID
	if processResult == remote.ProbeTrue {
		if err := clearQueueOutcomeUnknown(database, job); err != nil {
			return SyncResult{HostContacted: true}, err
		}
		recordQueueDispatchOK(database, job.ID)
		metadata, err := UpdateStartTimeFromMetadata(database, job, timeout)
		if err != nil {
			return SyncResult{HostContacted: true}, err
		}
		syncPhysicalGPUDevicesFromMetadata(database, job, metadata, timeout)
		if err := syncJobHostTelemetry(database, job, timeout); err != nil {
			logutil.WarnDaemonCoalescedID(slog.Default(), logutil.SiteHostTelemetry, job.ID, "failed to sync host telemetry", "component", "sync", "job_id", job.ID, "error", err)
		}
		switch job.Status {
		case db.StatusQueued, db.StatusStarting:
			// Job is running but not marked as "current" - this happens when
			// multiple jobs run concurrently and only one is tracked as "current"
			if err := db.MarkQueuedJobRunning(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		case db.StatusDead, db.StatusFailed, db.StatusKilled, db.StatusCanceled:
			if err := db.MarkRunningByID(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		case db.StatusPaused:
			if err := db.MarkRunningFromPaused(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		case db.StatusUnresolved:
			if err := db.MarkRunningFromUnresolved(database, job.ID); err != nil {
				return SyncResult{HostContacted: true}, err
			}
			return SyncResult{Updated: true, HostContacted: true}, nil
		}
		return SyncResult{HostContacted: true}, nil
	}

	// Handle pending start-now request
	// Only attempt if we got at least one definitive probe result (host is reachable).
	// If all probes returned unknown, the host is likely offline - don't flicker the status.
	hostReachable := completedResult != remote.ProbeUnknown ||
		currentResult != remote.ProbeUnknown ||
		inQueueResult != remote.ProbeUnknown ||
		pausedResult != remote.ProbeUnknown ||
		processResult != remote.ProbeUnknown

	if job.PendingStatus != nil && *job.PendingStatus == db.StatusRunning && job.Status == db.StatusQueued {
		if !hostReachable {
			// Host unreachable - leave pending status for retry when host comes online
			return SyncResult{HostContacted: false}, nil
		}
		if err := startQueuedJobNow(database, job, timeout); err != nil {
			return SyncResult{HostContacted: true}, err
		}
		return SyncResult{Updated: true, HostContacted: true}, nil
	}

	// Queue-ensure for unsynced queued jobs is now handled by
	// ensureQueuedJobsOnRemote in SyncHost, which runs after all sync paths.

	// Only treat remote bookkeeping as absent when every probe returned a
	// definitive false. Pending user intent and queued dispatch races still
	// take precedence over unresolved-outcome handling.
	allDefinitelyFalse := completedResult == remote.ProbeFalse &&
		currentResult == remote.ProbeFalse &&
		inQueueResult == remote.ProbeFalse &&
		pausedResult == remote.ProbeFalse &&
		processResult == remote.ProbeFalse
	if allDefinitelyFalse {
		if job.PendingStatus != nil {
			switch *job.PendingStatus {
			case db.StatusCanceled:
				if err := db.ClearPendingAndUpdateStatus(database, job.ID, db.StatusCanceled); err != nil {
					return SyncResult{HostContacted: true}, err
				}
				return SyncResult{Updated: true, HostContacted: true}, nil
			case db.StatusKilled, db.StatusDead:
				if err := db.ClearPendingAndUpdateStatus(database, job.ID, db.StatusKilled); err != nil {
					return SyncResult{HostContacted: true}, err
				}
				return SyncResult{Updated: true, HostContacted: true}, nil
			}
		}
		if isQueuedAndActive(job) {
			return SyncResult{HostContacted: true}, nil
		}
	}

	// A status-file miss and a definitely absent process establish that this
	// worker is not consuming compute. Missing or stale runner bookkeeping
	// cannot establish the execution outcome, so age that evidence for a
	// bounded interval and then release capacity as unresolved.
	unresolvedCandidate := completedResult == remote.ProbeFalse &&
		processResult == remote.ProbeFalse &&
		pausedResult != remote.ProbeTrue && inQueueResult != remote.ProbeTrue &&
		(job.Status == db.StatusRunning || job.Status == db.StatusStarting || job.Status == db.StatusPaused || job.Status == db.StatusUnresolved)
	if unresolvedCandidate {
		becameUnresolved, err := observeQueueOutcomeUnresolved(database, job, syncNow(opts.Now), unknownAfter, queueOutcomeUnresolvedReason)
		if err != nil {
			return SyncResult{HostContacted: hostReachable}, err
		}
		return SyncResult{Updated: becameUnresolved, HostContacted: hostReachable}, nil
	}

	if allDefinitelyFalse {
		if err := db.MarkDeadByID(database, job.ID); err != nil {
			return SyncResult{HostContacted: true}, err
		}
		return SyncResult{Updated: true, HostContacted: true}, nil
	}

	// Unknown evidence breaks a run of confirmed absence. Reset the age anchor
	// so an observer outage cannot count toward the bound.
	if err := clearQueueOutcomeUnknown(database, job); err != nil {
		return SyncResult{HostContacted: hostReachable}, err
	}
	return SyncResult{HostContacted: hostReachable}, nil
}

// isQueuedAndActive returns true if the job is queued locally without pending
// operations. Such jobs should not be marked dead — they are either waiting
// for the queue runner to process them, or waiting for ensureQueuedJobsOnRemote
// (in SyncHost) to push them to the remote queue.
func isQueuedAndActive(job *db.Job) bool {
	return job.Status == db.StatusQueued && job.PendingStatus == nil
}

func syncPhysicalGPUDevicesFromMetadata(database *sql.DB, job *db.Job, metadata map[string]string, timeout time.Duration) {
	rawRunID := metadata["run_id"]
	if rawRunID == "" || metadata["gpu_devices"] == "" {
		return
	}
	runID, err := strconv.ParseInt(rawRunID, 10, 64)
	if err != nil || runID <= 0 {
		slog.Warn("invalid metadata run ID", "job_id", job.ID, "run_id", rawRunID)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	syncGPUDevicesToMetadata(ctx, database, job, runID, metadata["gpu_devices"])
}
