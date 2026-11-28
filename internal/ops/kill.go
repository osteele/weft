package ops

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/oplog"
)

// KillJob sets the pending status to killed and attempts to reconcile immediately.
// Uses the three-way merge model: sets pending_status as user intent, then
// tries to apply to remote. If successful, status is updated; if not, the
// pending_status remains for later reconciliation during sync.
func KillJob(database *sql.DB, job *db.Job, opts ExecuteOptions) (Result, error) {
	return StopJob(database, job, db.StatusKilled, opts)
}

func killAttributionValues(attribution StopAttribution) (string, string, int64) {
	actor := strings.TrimSpace(attribution.Actor)
	if actor == "" {
		actor = "weft"
	}
	requestedAt := attribution.RequestedAt
	if requestedAt.IsZero() {
		requestedAt = time.Now()
	}
	return actor, attribution.Reason, requestedAt.Unix()
}

// recordStopIntent records the user's stop on the job — kill attribution or
// cancel time — and nothing else. It never writes an attempt's physical facts.
func recordStopIntent(database *sql.DB, jobID int64, targetStatus string, attribution StopAttribution) error {
	actor, reason, requestedAt := killAttributionValues(attribution)
	if err := db.RecordStopIntent(database, jobID, targetStatus, actor, reason, requestedAt); err != nil {
		if targetStatus == db.StatusKilled {
			return fmt.Errorf("record kill intent: %w", err)
		}
		return fmt.Errorf("set requested status: %w", err)
	}
	return nil
}

func stopOps(targetStatus string) (requestOp, doneOp, noun string, err error) {
	switch targetStatus {
	case db.StatusKilled:
		return oplog.OpJobKill, oplog.OpJobKilled, "kill", nil
	case db.StatusCanceled:
		return oplog.OpJobCancel, oplog.OpJobCancel, "cancel", nil
	default:
		return "", "", "", fmt.Errorf("unsupported stop status %q", targetStatus)
	}
}

// stopRecordedAsIntent is the result of a stop against an attempt that may
// have executed outside local observation. The stop is the user's intent and
// is authoritative for the job's status; the attempt keeps whatever physical
// facts were observed (none are invented from the request time) so its own
// start, exit and completion reports — or a teardown record — can land on it.
func stopRecordedAsIntent(job *db.Job, targetStatus string, custody db.StopCustody) Result {
	requestOp, _, noun, _ := stopOps(targetStatus)
	if custody.LaunchID > 0 {
		oplog.LogJob(requestOp, job.ID, job.Host, oplog.WithDetailf(
			"%s recorded; attempt on rental %s left open until the instance reports",
			noun, ids.FormatInstanceID(custody.LaunchID)))
		return Result{
			Success:  true,
			Deferred: true,
			JobID:    job.ID,
			Message: fmt.Sprintf("Job %s %s recorded; rental instance %s may already have started it — whether it ran and when it stopped are known only from the instance's reports",
				ids.FormatJobID(job.ID), noun, ids.FormatInstanceID(custody.LaunchID)),
		}
	}
	oplog.LogJob(requestOp, job.ID, job.Host, oplog.WithDetailf(
		"%s recorded; started attempt with no recorded instance left open until its exit is observed", noun))
	return Result{
		Success:  true,
		Deferred: true,
		JobID:    job.ID,
		Message: fmt.Sprintf("Job %s %s recorded; its attempt was observed starting and has no rental instance recorded, so it stays open until its own exit is observed",
			ids.FormatJobID(job.ID), noun),
	}
}

// stopOffInventory is the one stop path for jobs no inventory host owns
// (unplaced, rental, or legacy hostless rows). It records intent first and
// then distinguishes the two cases by custody, never by launch bookkeeping:
//
//   - a job whose open attempts carry no rental binding and no observed start
//     was never dispatched; it closes locally, because nothing else will;
//   - any other job may already be running on an instance — the local
//     "queued" row is only the last observation, a missing/unknown/terminal
//     launch row is not evidence the instance never received it — so the
//     attempt is left open with no invented end, exit or status.
func stopOffInventory(database *sql.DB, job *db.Job, targetStatus string, opts ExecuteOptions) (Result, error) {
	requestOp, _, noun, err := stopOps(targetStatus)
	if err != nil {
		return Result{}, fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), err)
	}
	custody, err := db.StopCustodyForJob(database, job.ID)
	if err != nil {
		return Result{}, err
	}
	if err := recordStopIntent(database, job.ID, targetStatus, opts.StopAttribution); err != nil {
		return Result{}, err
	}
	if !custody.MayHaveExecuted() {
		closeErr := db.CloseUndispatchedAttemptForStop(database, job.ID, targetStatus)
		switch {
		case closeErr == nil:
			if err := db.ClearPendingStatus(database, job.ID); err != nil {
				return Result{}, err
			}
			oplog.LogJob(requestOp, job.ID, job.Host, oplog.WithDetailf("%sed (hostless local transition)", noun))
			return Result{
				Success: true,
				JobID:   job.ID,
				Message: fmt.Sprintf("Job %s %sed locally; if a launch was already dispatched it is stopped when the instance reports in", ids.FormatJobID(job.ID), noun),
			}, nil
		case errors.Is(closeErr, db.ErrStopNotUndispatched):
			// An assignment or start landed after custody was read. The
			// intent stands; the attempt now belongs to its evidence.
			if custody, err = db.StopCustodyForJob(database, job.ID); err != nil {
				return Result{}, err
			}
		default:
			return Result{}, closeErr
		}
	}
	return stopRecordedAsIntent(job, targetStatus, custody), nil
}

// StopJob stops a live (running/starting/paused) job, recording targetStatus
// (killed or canceled) as the user intent. The stop mechanics are identical
// for both intents; only the recorded terminal status differs, so a user
// cancel must land as canceled, not killed.
// Uses the three-way merge model: sets pending_status as user intent, then
// tries to apply to remote. If successful, status is updated; if not, the
// pending_status remains for later reconciliation during sync.
//
// A job no inventory host owns has no host to reconcile against: if its
// attempt may have executed (rental custody or an observed start), the stop is
// recorded as intent only and the attempt's physical facts are left to its own
// reports. Remote reconciliation would otherwise apply the pending status as
// if a probe had observed the stop.
func StopJob(database *sql.DB, job *db.Job, targetStatus string, opts ExecuteOptions) (Result, error) {
	if job == nil {
		return Result{}, fmt.Errorf("job is nil")
	}
	if job.Backend == db.BackendSkyPilot {
		return Result{}, fmt.Errorf("job %s is owned by SkyPilot; use external cancellation", ids.FormatJobID(job.ID))
	}

	requestOp, doneOp, noun, err := stopOps(targetStatus)
	if err != nil {
		return Result{}, fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), err)
	}
	verb := noun + "ed"

	if !job.HasInventoryHost() {
		custody, err := db.StopCustodyForJob(database, job.ID)
		if err != nil {
			return Result{}, err
		}
		if custody.MayHaveExecuted() {
			if err := recordStopIntent(database, job.ID, targetStatus, opts.StopAttribution); err != nil {
				return Result{}, err
			}
			return stopRecordedAsIntent(job, targetStatus, custody), nil
		}
	}

	if err := recordStopIntent(database, job.ID, targetStatus, opts.StopAttribution); err != nil {
		return Result{}, err
	}

	oplog.LogJob(requestOp, job.ID, job.Host, oplog.WithDetailf("%sing job", noun))

	outcome, err := requestJobStatus(database, job, targetStatus, opts)
	if err != nil {
		return Result{}, err
	}

	if !outcome.hostAvailable {
		oplog.LogJob(requestOp, job.ID, job.Host,
			oplog.WithDetailf("%s deferred: host unreachable", noun))
		return Result{
			Success:  true,
			Deferred: !outcome.hostAvailable,
			JobID:    job.ID,
			Message:  fmt.Sprintf("Job %s %s pending (host unreachable)", ids.FormatJobID(job.ID), noun),
		}, nil
	}

	if !outcome.resolved {
		return Result{}, fmt.Errorf("unable to reconcile %s for job %s (status: %s)", noun, ids.FormatJobID(job.ID), outcome.currentStatus)
	}

	switch outcome.currentStatus {
	case targetStatus:
		oplog.LogJob(doneOp, job.ID, job.Host,
			oplog.WithDetailf("%s via reconciliation", verb))
		return Result{
			Success: true,
			JobID:   job.ID,
			Message: fmt.Sprintf("Job %s %s", ids.FormatJobID(job.ID), verb),
		}, nil
	case db.StatusCompleted:
		return Result{
			Success: true,
			JobID:   job.ID,
			Message: fmt.Sprintf("Job %s already completed", ids.FormatJobID(job.ID)),
		}, nil
	case db.StatusFailed, db.StatusDead, db.StatusKilled:
		return Result{
			Success: true,
			JobID:   job.ID,
			Message: fmt.Sprintf("Job %s already %s", ids.FormatJobID(job.ID), outcome.currentStatus),
		}, nil
	default:
		return Result{}, fmt.Errorf("job %s remains %s after %s request", ids.FormatJobID(job.ID), outcome.currentStatus, noun)
	}
}

// KillQueuedJob prevents a queued job from starting and records the explicit
// kill actor, reason, and request time. Inventory-host jobs retain the
// ordinary remote reconciliation path; every other job goes through
// stopOffInventory, which closes only a truly undispatched attempt locally.
func KillQueuedJob(database *sql.DB, job *db.Job, opts ExecuteOptions) (Result, error) {
	if job == nil {
		return Result{}, fmt.Errorf("job is nil")
	}
	if job.Backend == db.BackendSkyPilot {
		return Result{}, fmt.Errorf("job %s is owned by SkyPilot; use external cancellation", ids.FormatJobID(job.ID))
	}
	if effectiveStatus := job.EffectiveStatus(); effectiveStatus != db.StatusQueued {
		return Result{}, fmt.Errorf("job %s (status: %s): %w", ids.FormatJobID(job.ID), effectiveStatus, ErrNotQueued)
	}
	if job.HasInventoryHost() {
		return StopJob(database, job, db.StatusKilled, opts)
	}
	return stopOffInventory(database, job, db.StatusKilled, opts)
}

// CancelQueuedJob cancels a queued job so it won't run when the queue drains to it.
// Uses the three-way merge model: sets pending_status to canceled and reconciles
// via the sync path. If the host is unreachable, the pending status remains for
// later reconciliation.
//
// A job no inventory host owns goes through stopOffInventory. A job bound to a
// rental — live, terminal, or with no launch row at all — is different from a
// never-dispatched one: the local "queued" row is only the last thing weft
// observed, the job already travels in the instance payload, and the agent
// never re-reads cancellation before starting it. The cancel is recorded as
// intent (requested_status and cancel_requested_at), and the physical attempt
// is left exactly as it was — open, with no end time — so the instance's own
// start, completion and exit reports can still land on it, and a start after
// the cancel stays visible to the stop sweep
// (orchestration.StopJobsStartedAfterCancel). Whether it ran, and when it
// stopped, is unknown until the instance reports; the result is therefore
// Deferred rather than a confirmed removal.
func CancelQueuedJob(database *sql.DB, job *db.Job, opts ExecuteOptions) (Result, error) {
	if job == nil {
		return Result{}, fmt.Errorf("job is nil")
	}
	if job.Backend == db.BackendSkyPilot {
		return Result{}, fmt.Errorf("job %s is owned by SkyPilot; use external cancellation", ids.FormatJobID(job.ID))
	}

	effectiveStatus := job.EffectiveStatus()
	if effectiveStatus != db.StatusQueued {
		return Result{}, fmt.Errorf("job %s (status: %s): %w", ids.FormatJobID(job.ID), effectiveStatus, ErrNotQueued)
	}

	if !job.HasInventoryHost() {
		return stopOffInventory(database, job, db.StatusCanceled, opts)
	}

	if err := db.SetRequestedStatus(database, job.ID, db.StatusCanceled); err != nil {
		return Result{}, fmt.Errorf("set requested status: %w", err)
	}

	oplog.LogJob(oplog.OpJobCancel, job.ID, job.Host, oplog.WithDetail("canceling queued job"))

	outcome, err := requestJobStatus(database, job, db.StatusCanceled, opts)
	if err != nil {
		return Result{}, err
	}

	if !outcome.hostAvailable {
		oplog.LogJob(oplog.OpJobCancel, job.ID, job.Host,
			oplog.WithDetail("cancel deferred: host unreachable"))
		return Result{
			Success:  true,
			Deferred: true,
			JobID:    job.ID,
			Message:  fmt.Sprintf("Job %s cancel pending (host unreachable)", ids.FormatJobID(job.ID)),
		}, nil
	}

	if !outcome.resolved {
		return Result{
			Success:  true,
			Deferred: true,
			JobID:    job.ID,
			Message:  fmt.Sprintf("Job %s cancel pending (remote state uncertain)", ids.FormatJobID(job.ID)),
		}, nil
	}

	switch outcome.currentStatus {
	case db.StatusCanceled:
		oplog.LogJob(oplog.OpJobCancel, job.ID, job.Host, oplog.WithDetail("canceled"))
		return Result{
			Success: true,
			JobID:   job.ID,
			Message: fmt.Sprintf("Job %s canceled", ids.FormatJobID(job.ID)),
		}, nil
	case db.StatusCompleted:
		return Result{
			Success: true,
			JobID:   job.ID,
			Message: fmt.Sprintf("Job %s already completed", ids.FormatJobID(job.ID)),
		}, nil
	case db.StatusFailed, db.StatusDead, db.StatusKilled:
		return Result{
			Success: true,
			JobID:   job.ID,
			Message: fmt.Sprintf("Job %s already %s", ids.FormatJobID(job.ID), outcome.currentStatus),
		}, nil
	default:
		return Result{
			Success: true,
			JobID:   job.ID,
			Message: fmt.Sprintf("Job %s now %s", ids.FormatJobID(job.ID), outcome.currentStatus),
		}, nil
	}
}
