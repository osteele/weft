package ops

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"time"

	"database/sql"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

// RequireMoveSourceReceiverProtocol observes source compatibility before any
// destination admission. Unknown receiver state is never source absence.
func RequireMoveSourceReceiverProtocol(host string, timeout time.Duration) error {
	if host == "" {
		return fmt.Errorf("inventory move source host is unknown")
	}
	transport, err := queueTransportForHost(host)
	if err != nil {
		return fmt.Errorf("observe move source receiver %s: %w", host, err)
	}
	state, err := queueStateForUpdate(host, transport, timeout)
	if err != nil {
		return fmt.Errorf("observe move source receiver %s: %w", host, err)
	}
	return queueProtocolCompatibilityError(host, state, opsqueue.QueueProtocolVersionCancelAttempt)
}

// DeliverMoveInventorySourceStops drains accepted move obligations pinned to
// host. It never consults the job's current/latest attempt: that is the target
// after acceptance. The caller may invoke it immediately and each host sync
// retries it until exact receiver evidence is observed.
func DeliverMoveInventorySourceStops(database *sql.DB, host string, timeout time.Duration) error {
	stops, err := db.ListPendingMoveInventorySourceStops(database, host)
	if err != nil || len(stops) == 0 {
		return err
	}
	transport, err := queueTransportForHost(host)
	if err != nil {
		return err
	}
	state, err := queueStateForUpdate(host, transport, timeout)
	if err != nil {
		return fmt.Errorf("observe move source receiver %s: %w", host, err)
	}
	if err := queueProtocolCompatibilityError(host, state, opsqueue.QueueProtocolVersionCancelAttempt); err != nil {
		return err
	}
	var firstErr error
	for _, stop := range stops {
		if stop.JobID <= 0 || stop.RunID <= 0 || stop.Host != host {
			return fmt.Errorf("move intent %d has invalid source identity", stop.IntentID)
		}
		key := strconv.FormatInt(stop.RunID, 10)
		binding, fenced := state.CanceledAttempts[key]
		fenced = fenced && binding.JobID == stop.JobID && binding.RunID == stop.RunID
		if fenced {
			// The fence is applied by the receiver, but a process stop needs
			// independent evidence. A different run in the same job slot is
			// not proof that the former process and descendants exited.
			_, hasRunning := state.Running[strconv.FormatInt(stop.JobID, 10)]
			for _, running := range state.Running {
				if running.RunID == stop.RunID {
					hasRunning = true
				}
			}
			if err := db.RecordMoveInventorySourceObservation(database, stop, false, true, !hasRunning); err != nil {
				return err
			}
			if !hasRunning {
				continue
			}
		}
		// A published queue entry is not an acknowledgment. Re-send an
		// idempotent exact command until the receiver publishes its fence;
		// also re-send if it still reports running work after a fence.
		command := opsqueue.NewCancelAttemptCommand(stop.JobID, stop.RunID)
		if err := appendQueueCommand(host, command, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
			if firstErr == nil {
				firstErr = fmt.Errorf("publish exact source stop for job %d run %d on %s: %w", stop.JobID, stop.RunID, host, err)
			}
			continue
		}
		if err := db.RecordMoveInventorySourceObservation(database, stop, true, false, false); err != nil {
			return err
		}
	}
	return firstErr
}

// moveRunStillRunning reports whether fresh runner state still shows the run
// holding a running reservation. A different run in the same job slot is not
// proof that the former process and descendants exited, so it also counts.
func moveRunStillRunning(state *opsqueue.RunnerState, jobID, runID int64) bool {
	_, running := state.Running[strconv.FormatInt(jobID, 10)]
	for _, reservation := range state.Running {
		if reservation.RunID == runID {
			running = true
		}
	}
	return running
}

// DeliverAutomaticMoveTargetObligations drains the automatic-drain obligations
// whose destination is host: exact cancellation of source_won/canceled
// targets, and exact release of confirmed targets still held. It is separate
// from DeliverMoveInventorySourceStops: automatic sources are never stopped
// through that kill-capable outbox. With no obligation for host it contacts
// nothing. Every failure is reported and retried on the next host sync.
func DeliverAutomaticMoveTargetObligations(ctx context.Context, database *sql.DB, host string, timeout time.Duration) error {
	if host == "" {
		return nil
	}
	cancellations, err := db.ListAutomaticMoveTargetCancellations(ctx, database, host)
	if err != nil {
		return fmt.Errorf("list automatic move target cancellations for %s: %w", host, err)
	}
	confirmed, err := db.ListConfirmedUnreleasedAutomaticMoveTargets(ctx, database, host)
	if err != nil {
		return fmt.Errorf("list confirmed automatic move targets for %s: %w", host, err)
	}
	var errs []error
	for _, cancellation := range cancellations {
		if err := CancelAutomaticMoveTarget(ctx, database, cancellation, timeout); err != nil {
			errs = append(errs, fmt.Errorf("automatic move intent %d target cancellation: %w", cancellation.IntentID, err))
		}
	}
	for _, handoff := range confirmed {
		if err := ReleaseConfirmedAutomaticMoveTarget(ctx, database, handoff, timeout); err != nil {
			errs = append(errs, fmt.Errorf("automatic move intent %d target release: %w", handoff.IntentID, err))
		}
	}
	return errors.Join(errs...)
}

// CancelAutomaticMoveTarget drives one listed target cancellation obligation
// of a source_won or canceled automatic handoff on the target receiver. It
// records only positive exact evidence: the receiver's exact cancel fence for
// the run, and runner absence once that fenced run no longer holds a running
// reservation. Until both are observed it publishes the exact protocol-6
// cancel_attempt for the destination run (never for the source); publication
// is recorded as publication only. Unobserved or older receivers change
// nothing and are reported with ErrMoveReceiverUnobserved or
// ErrMoveHandoffUnsupported.
func CancelAutomaticMoveTarget(ctx context.Context, database *sql.DB, cancellation db.AutomaticMoveTargetCancellation, timeout time.Duration) error {
	if cancellation.IntentID <= 0 || cancellation.JobID <= 0 || cancellation.RunID <= 0 || cancellation.Host == "" {
		return fmt.Errorf("automatic move intent %d has an invalid target cancellation identity", cancellation.IntentID)
	}
	transport, err := queueTransportForHost(cancellation.Host)
	if err != nil {
		return fmt.Errorf("%w: %w", ErrMoveReceiverUnobserved, err)
	}
	state, err := queueStateForUpdate(cancellation.Host, transport, timeout)
	if err != nil {
		return fmt.Errorf("%w: observe automatic move target receiver %s: %w", ErrMoveReceiverUnobserved, cancellation.Host, err)
	}
	if state == nil {
		return fmt.Errorf("%w: %s published no runner state", ErrMoveReceiverUnobserved, cancellation.Host)
	}
	if err := queueProtocolCompatibilityError(cancellation.Host, state, opsqueue.QueueProtocolVersionCancelAttempt); err != nil {
		return fmt.Errorf("%w: %w", ErrMoveHandoffUnsupported, err)
	}
	now := time.Now()
	fence, fenced := state.CanceledAttempts[strconv.FormatInt(cancellation.RunID, 10)]
	if fenced && fence.JobID == cancellation.JobID && fence.RunID == cancellation.RunID {
		running := moveRunStillRunning(state, cancellation.JobID, cancellation.RunID)
		if err := db.RecordAutomaticMoveTargetCancelObservation(ctx, database, cancellation, false, true, !running, now); err != nil {
			return err
		}
		if !running {
			return nil
		}
	}
	command := opsqueue.NewCancelAttemptCommand(cancellation.JobID, cancellation.RunID)
	if err := appendQueueCommand(cancellation.Host, command, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
		return fmt.Errorf("publish automatic move target cancellation for job %d run %d on %s: %w",
			cancellation.JobID, cancellation.RunID, cancellation.Host, err)
	}
	return db.RecordAutomaticMoveTargetCancelObservation(ctx, database, cancellation, true, false, false, now)
}

// ReleaseConfirmedAutomaticMoveTarget drives the release of one confirmed
// automatic target that is still held: it records the exact released receipt
// when fresh target state shows it, and otherwise publishes the exact
// release_move_attempt (ReleaseMoveTarget publishes nothing unless the exact
// held receipt is observed). A confirmed target is never resubmitted.
func ReleaseConfirmedAutomaticMoveTarget(ctx context.Context, database *sql.DB, handoff db.AutomaticMoveHandoff, timeout time.Duration) error {
	if handoff.Phase != db.AutomaticMovePhaseConfirmed || handoff.TargetRunID <= 0 {
		return fmt.Errorf("automatic move intent %d is %s, not a confirmed bound target", handoff.IntentID, handoff.Phase)
	}
	observation, err := ObserveMoveTargetAdmission(handoff.TargetHost, handoff.JobID, handoff.TargetRunID, handoff.IntentID, timeout)
	if err != nil {
		return err
	}
	if !observation.Released() {
		return ReleaseMoveTarget(handoff.TargetHost, handoff.JobID, handoff.TargetRunID, handoff.IntentID, timeout)
	}
	outcome, err := db.RecordAutomaticMoveTargetReleased(ctx, database, handoff.Binding(), db.MoveTargetAdmissionReceipt{
		Host: handoff.TargetHost, JobID: handoff.JobID, RunID: handoff.TargetRunID, MoveIntentID: handoff.IntentID,
		State: db.MoveAdmissionReleased, ObservedAt: time.Now(),
	})
	if err != nil {
		return err
	}
	if outcome.Result == db.AutomaticMoveConflict {
		return fmt.Errorf("automatic move intent %d released receipt conflicts with the ledger: %s", handoff.IntentID, outcome.Reason)
	}
	return nil
}

// ReportMoveInventorySourceStopForIntent attempts prompt delivery after a
// destination accepts. The outbox, not the job's current placement, chooses
// the original inventory host; host sync retries after crashes or failures.
func ReportMoveInventorySourceStopForIntent(database *sql.DB, intentID int64) {
	stop, err := db.GetMoveInventorySourceStop(database, intentID)
	if err != nil {
		slog.Warn("read move inventory source stop", "intent_id", intentID, "error", err)
		return
	}
	if stop != nil {
		ReportMoveInventorySourceStops(database, stop.Host)
	}
}

// ReportMoveInventorySourceStops keeps independent host failures visible while
// letting other move/launch reconciliation proceed.
func ReportMoveInventorySourceStops(database *sql.DB, host string) {
	if host == "" {
		return
	}
	if err := DeliverMoveInventorySourceStops(database, host, 30*time.Second); err != nil {
		slog.Warn("move inventory source stop remains outstanding", "host", host, "error", err)
	}
}
