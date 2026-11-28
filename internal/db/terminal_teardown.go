package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"time"

	"github.com/osteele/weft/internal/instanceintent"
)

var ErrTerminalTeardownConflict = errors.New("terminal teardown proof conflicts with durable state")

type TerminalTeardownProof struct {
	ExpectedLaunch     *Launch
	ExpectedAttempts   []*RentalCreateAttempt
	Provider           string
	ProviderInstanceID string
	ObservedAt         time.Time
	Marker             *instanceintent.Marker
}

// TerminalLaunchHasActiveWork reports whether a non-abandoned attempt still has a nonterminal status.
func TerminalLaunchHasActiveWork(ctx context.Context, database *sql.DB, launchID int64) (bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var active int
	err := database.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM job_attempts ja LEFT JOIN execution_targets et ON et.id=ja.target_id AND et.kind='rental_instance' WHERE COALESCE(et.launch_id,ja.launch_id)=? AND ja.abandoned_at IS NULL AND ja.status NOT IN (?,?,?,?,?,?))`, launchID, StatusCompleted, StatusDead, StatusFailed, StatusKilled, StatusCanceled, StatusSkipped).Scan(&active)
	return active != 0, err
}

// ApplyTerminalTeardownProof atomically binds a legacy successful teardown marker
// to the single canonical allocation whose settled receipt and fresh absence were observed.
func ApplyTerminalTeardownProof(ctx context.Context, database *sql.DB, proof TerminalTeardownProof) error {
	conflict := func(reason string) error { return fmt.Errorf("%w: %s", ErrTerminalTeardownConflict, reason) }
	l := proof.ExpectedLaunch
	if database == nil || l == nil || l.ID <= 0 || (l.Status != LaunchStatusCompleted && l.Status != LaunchStatusFailed && l.Status != LaunchStatusCancelled) {
		return conflict("launch must be an observed terminal record")
	}
	if proof.Provider == "" || proof.ProviderInstanceID == "" || proof.Provider != l.Provider || proof.ObservedAt.IsZero() || proof.ObservedAt.After(time.Now().UTC()) || proof.Marker == nil {
		return conflict("exact provider identity and fresh observation are required")
	}
	if effective := l.EffectiveProviderID(); effective != "" && effective != proof.ProviderInstanceID {
		return conflict("launch identity conflicts")
	}
	if len(proof.ExpectedAttempts) != 1 {
		return conflict("exactly one canonical create allocation is required")
	}
	a := proof.ExpectedAttempts[0]
	if a == nil || a.LaunchID != l.ID || a.Provider != proof.Provider || a.ProviderInstanceID != proof.ProviderInstanceID || a.State != RentalAttemptGone || a.Label == "" || a.CreatedAt.IsZero() || a.DestroySucceededAt.IsZero() || a.AbsentObservedAt.IsZero() || (a.ProvisionalMicros == nil && a.ActualMicros == nil) {
		return conflict("canonical allocation receipt is incomplete or inconsistent")
	}
	started := a.DispatchedAt
	if started.IsZero() {
		started = a.CreatedAt
	}
	if a.CreatedAt.After(proof.ObservedAt) || (!a.DispatchedAt.IsZero() && a.DispatchedAt.Before(a.CreatedAt)) || a.DestroySucceededAt.Before(started) || a.AbsentObservedAt.Before(a.DestroySucceededAt) || proof.ObservedAt.Before(a.AbsentObservedAt) {
		return conflict("canonical teardown chronology is inconsistent")
	}
	marker := proof.Marker
	if l.TerminationIntent == nil || marker.EffectiveState() != instanceintent.StateSucceeded || marker.IsActive() || marker.TerminalStatus != l.Status || marker.DestroyAttempts <= 0 || (marker.Provider != "" && marker.Provider != proof.Provider) || (marker.ProviderInstanceID != "" && marker.ProviderInstanceID != proof.ProviderInstanceID) {
		return conflict("legacy teardown marker is active, conflicting, or not successful")
	}
	expectedMarker := *l.TerminationIntent
	expectedMarker.Provider = proof.Provider
	expectedMarker.ProviderInstanceID = proof.ProviderInstanceID
	if !reflect.DeepEqual(&expectedMarker, marker) {
		return conflict("repair may change only omitted provider identity fields")
	}
	if marker.RequestedAtUnix <= 0 || marker.DestroyStartedAtUnix <= 0 || marker.DestroySucceededAtUnix <= 0 || marker.RequestedAtUnix < a.CreatedAt.Unix() || marker.RequestedAtUnix > marker.DestroyStartedAtUnix || marker.DestroySucceededAtUnix > proof.ObservedAt.Unix() || marker.DestroyStartedAtUnix < started.Unix() || marker.DestroyStartedAtUnix > marker.DestroySucceededAtUnix || (l.TerminationRequestedAt != nil && *l.TerminationRequestedAt != marker.RequestedAtUnix) {
		return conflict("existing marker timestamps conflict with the canonical receipt")
	}
	encoded, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	return RunWriteTxContext(ctx, database, "reconcile terminal teardown identity", func(tx *sql.Tx) error {
		current, err := scanLaunchFrom(tx.QueryRowContext(ctx, `SELECT `+launchSelectColumns+` FROM launches WHERE id=?`, l.ID))
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, l) {
			return conflict("launch changed after provider observation")
		}
		currentAttempts, err := listRentalCreateAttempts(tx, RentalCreateAttemptFilter{LaunchID: l.ID})
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(currentAttempts, proof.ExpectedAttempts) {
			return conflict("canonical create ledger changed after observation")
		}
		var active int
		err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM job_attempts ja LEFT JOIN execution_targets et ON et.id=ja.target_id AND et.kind='rental_instance' WHERE COALESCE(et.launch_id,ja.launch_id)=? AND ja.abandoned_at IS NULL AND ja.status NOT IN (?,?,?,?,?,?))`, l.ID, StatusCompleted, StatusDead, StatusFailed, StatusKilled, StatusCanceled, StatusSkipped).Scan(&active)
		if err != nil {
			return err
		}
		if active != 0 {
			return conflict("launch still has active work")
		}
		res, err := tx.ExecContext(ctx, `UPDATE launches SET provider_instance_id=?,termination_intent_json=? WHERE id=? AND status=? AND provider=? AND (COALESCE(provider_instance_id,'')='' OR provider_instance_id=?)`, proof.ProviderInstanceID, string(encoded), l.ID, l.Status, proof.Provider, proof.ProviderInstanceID)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n != 1 {
			return conflict("launch compare-and-swap matched no row")
		}
		return nil
	})
}
