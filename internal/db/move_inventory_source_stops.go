package db

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// MoveInventorySourceStop is an intent-owned, immutable source identity. Its
// observations are deliberately separate: queue publication is not receiver
// application, and a fence is not a physical process-exit report.
type MoveInventorySourceStop struct {
	IntentID        int64
	Host            string
	JobID           int64
	RunID           int64
	PublishedAt     *int64
	FenceObservedAt *int64
	RunningAbsentAt *int64
}

// GetMoveInventorySourceStop returns the pinned source, including for a
// resolved intent. A nil result means that intent had no inventory source.
// The pinned identity is policy-neutral; whether a manual exact cancel may be
// delivered for it is decided by ListPendingMoveInventorySourceStops.
func GetMoveInventorySourceStop(database *sql.DB, intentID int64) (*MoveInventorySourceStop, error) {
	var stop MoveInventorySourceStop
	var host sql.NullString
	err := database.QueryRow(`SELECT id, source_inventory_host, job_id, source_attempt_id
		FROM move_intents WHERE id = ? AND source_attempt_id IS NOT NULL AND source_launch_id IS NULL AND source_unplaced = 0`, intentID).
		Scan(&stop.IntentID, &host, &stop.JobID, &stop.RunID)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if !host.Valid || host.String == "" {
		return nil, fmt.Errorf("move intent %d inventory source host unknown", intentID)
	}
	stop.Host = host.String
	return &stop, nil
}

// ListPendingMoveInventorySourceStops returns accepted manual moves with
// outstanding fence or runner-quiescence observations. No recency limit
// applies: a source that was observable when the move was accepted may be
// offline afterwards and reappear long after the intent has been resolved.
// A move whose source receiver cannot be observed at request time is refused
// before acceptance (see ops.RequireMoveSourceReceiverProtocol), so an
// unreachable source never produces an entry here.
//
// Automatic-drain intents are never listed: their source is retired only by
// the receiver's conditional retire_queued_move_source command (see
// ListArmedAutomaticMoveSourceRetirements), never by the kill-capable manual
// cancel_attempt this outbox drives.
func ListPendingMoveInventorySourceStops(database *sql.DB, host string) ([]MoveInventorySourceStop, error) {
	rows, err := database.Query(`
		SELECT id, source_inventory_host, job_id, source_attempt_id,
		       source_stop_published_at, source_stop_fence_observed_at, source_stop_running_absent_at
		  FROM move_intents
		 WHERE state = 'confirmed' AND source_inventory_host = ?
		   AND cutover_policy = 'manual'
		   AND (source_stop_fence_observed_at IS NULL OR source_stop_running_absent_at IS NULL)
		 ORDER BY id`, host)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var stops []MoveInventorySourceStop
	for rows.Next() {
		var stop MoveInventorySourceStop
		var published, fenced, absent sql.NullInt64
		if err := rows.Scan(&stop.IntentID, &stop.Host, &stop.JobID, &stop.RunID, &published, &fenced, &absent); err != nil {
			return nil, err
		}
		if published.Valid {
			stop.PublishedAt = &published.Int64
		}
		if fenced.Valid {
			stop.FenceObservedAt = &fenced.Int64
		}
		if absent.Valid {
			stop.RunningAbsentAt = &absent.Int64
		}
		stops = append(stops, stop)
	}
	return stops, rows.Err()
}

// RecordMoveInventorySourceObservation records only positive, exact evidence.
// An unknown or missing runner state never closes an obligation. Only manual
// intents carry this obligation.
func RecordMoveInventorySourceObservation(database *sql.DB, stop MoveInventorySourceStop, publication, fence, runningAbsent bool) error {
	if stop.IntentID <= 0 || stop.JobID <= 0 || stop.RunID <= 0 || stop.Host == "" {
		return fmt.Errorf("invalid move inventory source identity")
	}
	if runningAbsent && !fence && stop.FenceObservedAt == nil {
		return fmt.Errorf("runner absence without observed exact fence")
	}
	if !publication && !fence && !runningAbsent {
		return nil
	}
	// Do not infer receipt from publication. Every field is monotone and
	// guarded against a concurrent change to intent authority or identity.
	now := time.Now().Unix()
	_, err := database.Exec(`
		UPDATE move_intents
		   SET source_stop_published_at = CASE WHEN ? THEN COALESCE(source_stop_published_at, ?) ELSE source_stop_published_at END,
		       source_stop_fence_observed_at = CASE WHEN ? THEN COALESCE(source_stop_fence_observed_at, ?) ELSE source_stop_fence_observed_at END,
		       source_stop_running_absent_at = CASE WHEN ? AND (source_stop_fence_observed_at IS NOT NULL OR ?) THEN COALESCE(source_stop_running_absent_at, ?) ELSE source_stop_running_absent_at END
		 WHERE id = ? AND source_inventory_host = ? AND job_id = ? AND source_attempt_id = ? AND state = 'confirmed'
		   AND cutover_policy = 'manual'`,
		publication, now, fence, now, runningAbsent, fence, now,
		stop.IntentID, stop.Host, stop.JobID, stop.RunID)
	return err
}

// AutomaticSourceRetirement is one armed conditional retirement obligation of
// an automatic-drain handoff, in the exact protocol-7 retire_queued_move_source
// identity: job_id, run_id (the pinned source attempt), move_intent_id, and the
// EXPECTED applied source cordon generation (admission_generation). It is
// distinct from MoveInventorySourceStop: the receiver may retire only that
// exact pending, unstarted attempt while it still holds that exact cordon
// generation, and must never kill, signal or preempt a started source.
//
// PublishedAt records only that the command was appended to the transport;
// it is not application. Only RecordAutomaticMoveRetirementOutcome with the
// receiver's exact move_source_retirements record changes the handoff phase.
type AutomaticSourceRetirement struct {
	IntentID            int64
	Host                string
	JobID               int64
	RunID               int64
	AdmissionGeneration int64
	ArmedAt             int64
	PublishedAt         *int64
}

// ListArmedAutomaticMoveSourceRetirements returns every armed, unresolved
// conditional retirement pinned to sourceHost. No recency limit applies; an
// armed handoff stays listed until an exact receiver outcome is recorded.
func ListArmedAutomaticMoveSourceRetirements(ctx context.Context, database *sql.DB, sourceHost string) ([]AutomaticSourceRetirement, error) {
	rows, err := database.QueryContext(ctx, `
		SELECT intent_id, source_host, job_id, source_run_id, retirement_generation,
		       retirement_armed_at, retirement_published_at
		  FROM move_automatic_handoffs
		 WHERE phase = 'retirement_armed' AND source_host = ?
		 ORDER BY intent_id`, sourceHost)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []AutomaticSourceRetirement
	for rows.Next() {
		var r AutomaticSourceRetirement
		var published sql.NullInt64
		if err := rows.Scan(&r.IntentID, &r.Host, &r.JobID, &r.RunID, &r.AdmissionGeneration, &r.ArmedAt, &published); err != nil {
			return nil, err
		}
		if published.Valid {
			r.PublishedAt = &published.Int64
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// RecordAutomaticMoveRetirementPublished records that the exact armed
// retire_queued_move_source command was appended to the source host's queue
// transport. It is publication only, never application, and is recorded only
// while the identical retirement is still armed. It reports whether the armed
// obligation matched.
func RecordAutomaticMoveRetirementPublished(ctx context.Context, database *sql.DB, r AutomaticSourceRetirement, now time.Time) (bool, error) {
	if r.IntentID <= 0 || r.JobID <= 0 || r.RunID <= 0 || r.AdmissionGeneration <= 0 || r.Host == "" {
		return false, fmt.Errorf("invalid automatic source retirement identity")
	}
	res, err := database.ExecContext(ctx, `
		UPDATE move_automatic_handoffs
		   SET retirement_published_at = COALESCE(retirement_published_at, ?)
		 WHERE intent_id = ? AND source_host = ? AND job_id = ? AND source_run_id = ?
		   AND retirement_generation = ? AND phase = 'retirement_armed'`,
		now.Unix(), r.IntentID, r.Host, r.JobID, r.RunID, r.AdmissionGeneration)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}
