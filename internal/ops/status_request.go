package ops

import (
	"database/sql"
	"fmt"
	"strings"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ssh"
)

// RequestStatus sets the target status for a job and attempts immediate reconciliation.
// This is the unified entry point for all status transition requests (kill, start, queue, draft).
// The TimeoutMode parameter controls timeout behavior based on caller context.
func RequestStatus(database *sql.DB, job *db.Job, targetStatus string, mode TimeoutMode) (Result, error) {
	if job == nil {
		return Result{}, fmt.Errorf("job is nil")
	}
	if job.Backend == db.BackendSkyPilot {
		return Result{}, fmt.Errorf("job %s is owned by SkyPilot; local status requests are unsupported", ids.FormatJobID(job.ID))
	}

	oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
		oplog.WithDetailf("requesting status transition to %s", targetStatus))

	outcome, err := requestJobStatus(database, job, targetStatus, OptionsForMode(mode))
	if err != nil {
		return Result{}, err
	}
	if outcome.deferredReason != "" {
		return Result{
			Success:  true,
			Deferred: true,
			JobID:    job.ID,
			Message:  fmt.Sprintf("Job %s dispatch pending: %s", ids.FormatJobID(job.ID), strings.TrimPrefix(outcome.deferredReason, "deferred: ")),
		}, nil
	}

	if !outcome.hostAvailable {
		return Result{
			Success:  true,
			Deferred: true,
			JobID:    job.ID,
			Message:  fmt.Sprintf("Job %s %s pending (host unreachable)", ids.FormatJobID(job.ID), targetStatus),
		}, nil
	}

	if !outcome.resolved {
		return Result{
			Success:  true,
			Deferred: true,
			JobID:    job.ID,
			Message:  fmt.Sprintf("Job %s %s pending (remote state uncertain)", ids.FormatJobID(job.ID), targetStatus),
		}, nil
	}

	return Result{
		Success: true,
		JobID:   job.ID,
		Message: fmt.Sprintf("Job %s now %s", ids.FormatJobID(job.ID), outcome.currentStatus),
	}, nil
}

// statusRequestOutcome captures the result of requesting a state transition.
type statusRequestOutcome struct {
	jobID          int64
	targetStatus   string
	hostAvailable  bool
	resolved       bool
	currentStatus  string
	deferredReason string
}

// requestJobStatus records the desired status transition and immediately attempts
// to reconcile the job on the remote host. Connection failures are treated as
// deferred work (resolved = false, hostAvailable = false).
func requestJobStatus(database *sql.DB, job *db.Job, targetStatus string, opts ExecuteOptions) (statusRequestOutcome, error) {
	outcome := statusRequestOutcome{
		jobID:        job.ID,
		targetStatus: targetStatus,
		currentStatus: func() string {
			if job == nil {
				return ""
			}
			return job.Status
		}(),
	}

	if err := db.SetPendingStatus(database, job.ID, targetStatus); err != nil {
		return outcome, fmt.Errorf("set pending status: %w", err)
	}

	// Reload job so reconciliation sees the pending state.
	refreshed, err := db.GetJobByID(database, job.ID)
	if err != nil {
		return outcome, fmt.Errorf("reload job: %w", err)
	}
	if refreshed == nil {
		return outcome, fmt.Errorf("job %s not found after setting pending status", ids.FormatJobID(job.ID))
	}
	job = refreshed
	outcome.currentStatus = job.Status

	if !job.HasInventoryHost() && !job.IsLaunchJob() && (targetStatus == db.StatusQueued || targetStatus == db.StatusDraft) {
		if err := db.SetRequestedStatus(database, job.ID, targetStatus); err != nil {
			return outcome, fmt.Errorf("set requested status: %w", err)
		}
		updated, err := db.GetJobByID(database, job.ID)
		if err != nil {
			return outcome, fmt.Errorf("reload job after status request: %w", err)
		}
		if updated == nil {
			return outcome, fmt.Errorf("job %s not found after status request", ids.FormatJobID(job.ID))
		}
		outcome.hostAvailable = true
		outcome.resolved = true
		outcome.currentStatus = updated.Status
		return outcome, nil
	}

	reconcileOpts := ReconcileOptions{
		Timeout: opts.Timeout,
	}

	res, err := SyncAndReconcile(database, job, reconcileOpts)
	if err != nil {
		// Connection errors leave the request pending for later sync.
		if ssh.IsConnectionError(err.Error()) {
			return outcome, nil
		}
		return outcome, err
	}

	if res != nil && res.Error != nil {
		if ssh.IsConnectionError(res.Error.Error()) {
			return outcome, nil
		}
	}
	if res != nil && strings.Contains(res.Resolution, ErrPinnedHostDispatchHeld.Error()) {
		outcome.deferredReason = res.Resolution
	}

	outcome.hostAvailable = true

	updated, err := db.GetJobByID(database, job.ID)
	if err != nil {
		return outcome, fmt.Errorf("reload job after sync: %w", err)
	}
	if updated != nil {
		outcome.currentStatus = updated.Status
		outcome.resolved = updated.PendingStatus == nil
	}

	return outcome, nil
}
