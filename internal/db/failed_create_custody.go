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

// ErrFailedCreateCustodyConflict means the provider proof no longer matches the
// durable launch, its create-attempt receipts, or its execution fence.
var ErrFailedCreateCustodyConflict = errors.New("failed-create custody proof conflicts with durable state")

// FailedCreateCustodyProof is the complete durable input to a singular
// failed-create launch projection. ExpectedLaunch and ExpectedAttempts must be
// the snapshots from which the provider observations were derived. The write
// transaction rereads and compares both, so no provider call is made under a
// database write lock and stale evidence cannot be committed.
type FailedCreateCustodyProof struct {
	ExpectedLaunch         *Launch
	ExpectedAttempts       []*RentalCreateAttempt
	Provider               string
	ProviderInstanceID     string
	FreshAbsenceObservedAt time.Time
	Marker                 *instanceintent.Marker
}

func failedCreateCustodyConflict(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrFailedCreateCustodyConflict, fmt.Sprintf(format, args...))
}

// FailedCreateExecutionEvidence reports execution or destination-acceptance
// evidence which makes failed-create cleanup unsafe. Open queued attempts are
// deliberately not execution evidence: LaunchInstance creates them before the
// provider call and resets them only after failed-create custody is settled.
// Canceled, never-started attempts are likewise harmless on an idempotent
// retry. Started attempts, exits, non-queued live states, confirmed move
// targets, and launch admission timestamps remain hard fences.
func FailedCreateExecutionEvidence(ctx context.Context, database *sql.DB, launch *Launch) (bool, error) {
	if launch == nil {
		return false, fmt.Errorf("launch is required for failed-create execution evidence")
	}
	if (launch.ReadyAt != nil && *launch.ReadyAt > 0) ||
		(launch.LaunchedAt != nil && *launch.LaunchedAt > 0) ||
		(launch.AgentReadyAtUnix != nil && *launch.AgentReadyAtUnix > 0) ||
		(launch.ProviderRunningAt != nil && *launch.ProviderRunningAt > 0) ||
		(launch.FirstOnStartProbeSeenUnix != nil && *launch.FirstOnStartProbeSeenUnix > 0) {
		return true, nil
	}
	var found int
	err := database.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM job_attempts ja
		LEFT JOIN execution_targets et ON et.id=ja.target_id AND et.kind='rental_instance'
		WHERE COALESCE(et.launch_id,ja.launch_id)=?
		  AND ja.abandoned_at IS NULL
		  AND (
			COALESCE(ja.start_time,0)>0 OR ja.exit_code IS NOT NULL
			OR ja.status NOT IN (?,?,?)
			OR EXISTS(
				SELECT 1 FROM move_intents mi
				WHERE mi.id=ja.move_intent_id AND mi.state=?
			)
		  )
	)`, launch.ID, StatusQueued, StatusPendingPlacement, StatusCanceled, MoveIntentStateConfirmed).Scan(&found)
	return found != 0, err
}

func failedCreateExecutionEvidenceTx(ctx context.Context, tx *sql.Tx, launch *Launch) (bool, error) {
	if (launch.ReadyAt != nil && *launch.ReadyAt > 0) ||
		(launch.LaunchedAt != nil && *launch.LaunchedAt > 0) ||
		(launch.AgentReadyAtUnix != nil && *launch.AgentReadyAtUnix > 0) ||
		(launch.ProviderRunningAt != nil && *launch.ProviderRunningAt > 0) ||
		(launch.FirstOnStartProbeSeenUnix != nil && *launch.FirstOnStartProbeSeenUnix > 0) {
		return true, nil
	}
	var found int
	err := tx.QueryRowContext(ctx, `SELECT EXISTS(
		SELECT 1 FROM job_attempts ja
		LEFT JOIN execution_targets et ON et.id=ja.target_id AND et.kind='rental_instance'
		WHERE COALESCE(et.launch_id,ja.launch_id)=?
		  AND ja.abandoned_at IS NULL
		  AND (
			COALESCE(ja.start_time,0)>0 OR ja.exit_code IS NOT NULL
			OR ja.status NOT IN (?,?,?)
			OR EXISTS(
				SELECT 1 FROM move_intents mi
				WHERE mi.id=ja.move_intent_id AND mi.state=?
			)
		  )
	)`, launch.ID, StatusQueued, StatusPendingPlacement, StatusCanceled, MoveIntentStateConfirmed).Scan(&found)
	return found != 0, err
}

func validateFailedCreateCustodyProof(proof FailedCreateCustodyProof, requiredStatus string) (*RentalCreateAttempt, error) {
	launch := proof.ExpectedLaunch
	if launch == nil || launch.ID <= 0 || launch.Status != requiredStatus {
		return nil, failedCreateCustodyConflict("a %s launch snapshot is required", requiredStatus)
	}
	if launch.Provider != proof.Provider || proof.Provider == "" || proof.ProviderInstanceID == "" {
		return nil, failedCreateCustodyConflict("singular provider identity does not match the launch")
	}
	if effective := launch.EffectiveProviderID(); effective != "" && effective != proof.ProviderInstanceID {
		return nil, failedCreateCustodyConflict("launch provider identity changed")
	}
	if launch.TerminationIntent != nil && launch.TerminationIntent.IsActive() {
		return nil, failedCreateCustodyConflict("launch has an active termination intent")
	}
	if len(proof.ExpectedAttempts) == 0 || proof.Marker == nil || proof.FreshAbsenceObservedAt.IsZero() {
		return nil, failedCreateCustodyConflict("complete attempt, absence, and marker evidence is required")
	}
	if proof.FreshAbsenceObservedAt.After(time.Now().UTC()) {
		return nil, failedCreateCustodyConflict("fresh absence timestamp is in the future")
	}
	var receipt *RentalCreateAttempt
	identities := make(map[string]int64)
	attemptIDs := make(map[int64]bool)
	for _, attempt := range proof.ExpectedAttempts {
		if attempt == nil || attempt.LaunchID != launch.ID || attempt.ID <= 0 || attemptIDs[attempt.ID] {
			return nil, failedCreateCustodyConflict("attempt ownership or identity is inconsistent")
		}
		attemptIDs[attempt.ID] = true
		if attempt.Provider == "" || attempt.Label == "" || attempt.CreatedAt.IsZero() {
			return nil, failedCreateCustodyConflict("attempt %d lacks positive create provenance", attempt.ID)
		}
		if !attempt.DispatchedAt.IsZero() && attempt.DispatchedAt.Before(attempt.CreatedAt) {
			return nil, failedCreateCustodyConflict("attempt %d dispatch precedes creation", attempt.ID)
		}
		switch attempt.State {
		case RentalAttemptNoAllocation:
			if attempt.ProviderInstanceID != "" || attempt.LastError == "" || !attempt.DestroySucceededAt.IsZero() || !attempt.AbsentObservedAt.IsZero() {
				return nil, failedCreateCustodyConflict("attempt %d lacks consistent positive no-allocation evidence", attempt.ID)
			}
		case RentalAttemptGone:
			if attempt.ProviderInstanceID == "" || attempt.DestroySucceededAt.IsZero() || attempt.AbsentObservedAt.IsZero() ||
				(attempt.ProvisionalMicros == nil && attempt.ActualMicros == nil) {
				return nil, failedCreateCustodyConflict("attempt %d has an incomplete teardown receipt", attempt.ID)
			}
			started := attempt.DispatchedAt
			if started.IsZero() {
				started = attempt.CreatedAt
			}
			if attempt.DestroySucceededAt.Before(started) || attempt.AbsentObservedAt.Before(attempt.DestroySucceededAt) ||
				proof.FreshAbsenceObservedAt.Before(attempt.AbsentObservedAt) {
				return nil, failedCreateCustodyConflict("attempt %d teardown chronology is stale", attempt.ID)
			}
			key := attempt.Provider + "\x00" + attempt.ProviderInstanceID
			if identities[key] != 0 {
				return nil, failedCreateCustodyConflict("multiple attempts claim one provider allocation")
			}
			identities[key] = attempt.ID
			if receipt != nil {
				return nil, failedCreateCustodyConflict("aggregate allocations have no singular launch projection")
			}
			receipt = attempt
		default:
			return nil, failedCreateCustodyConflict("attempt %d is not fully settled", attempt.ID)
		}
	}
	if receipt == nil || receipt.Provider != proof.Provider || receipt.ProviderInstanceID != proof.ProviderInstanceID {
		return nil, failedCreateCustodyConflict("canonical teardown receipt is missing")
	}
	marker := proof.Marker
	if marker.TerminalStatus != LaunchStatusFailed || marker.Provider != proof.Provider ||
		marker.ProviderInstanceID != proof.ProviderInstanceID || marker.EffectiveState() != instanceintent.StateSucceeded ||
		marker.RequestedAtUnix != receipt.CreatedAt.Unix() || marker.DestroyStartedAtUnix != receipt.DestroySucceededAt.Unix() ||
		marker.DestroySucceededAtUnix != receipt.DestroySucceededAt.Unix() || marker.RequestedAtUnix <= 0 {
		return nil, failedCreateCustodyConflict("teardown marker is not bound to the canonical receipt")
	}
	if launch.TerminationRequestedAt != nil && *launch.TerminationRequestedAt != marker.RequestedAtUnix {
		return nil, failedCreateCustodyConflict("termination request timestamp differs from the canonical receipt")
	}
	return receipt, nil
}

// ApplyFailedCreateCustodyProof atomically projects one exact, freshly absent
// failed-create allocation onto its launch. It changes only launches; job and
// attempt status, source, and financial-cap fields are outside this repair.
func ApplyFailedCreateCustodyProof(ctx context.Context, database *sql.DB, proof FailedCreateCustodyProof) (bool, error) {
	return applyFailedCreateCustodyProof(ctx, database, proof, LaunchStatusFailed)
}

// FinalizeLaunchingCreateCustodyProof closes a never-started launch whose sole
// canonical allocation is acknowledged and freshly absent. The same transaction
// releases only its still-current pending attempts for ordinary same-ID retry;
// source, caps, previous attempts and missing start clocks remain unchanged.
func FinalizeLaunchingCreateCustodyProof(ctx context.Context, database *sql.DB, proof FailedCreateCustodyProof) (bool, error) {
	return applyFailedCreateCustodyProof(ctx, database, proof, LaunchStatusLaunching)
}

// ReleaseFailedCreateNoAllocationClaims releases only the failed launch's
// claims after rechecking its exact positive no-allocation and execution
// evidence in the same transaction. Newer claims and sibling attempts retain
// their authority.
func ReleaseFailedCreateNoAllocationClaims(ctx context.Context, database *sql.DB, expected *Launch, expectedAttempts []*RentalCreateAttempt) error {
	if database == nil || expected == nil || expected.ID <= 0 || expected.Status != LaunchStatusFailed || len(expectedAttempts) == 0 {
		return failedCreateCustodyConflict("a failed launch and exact create-attempt snapshots are required")
	}
	return RunWriteTxContext(ctx, database, "release failed-create no-allocation claims", func(tx *sql.Tx) error {
		current, err := scanLaunchFrom(tx.QueryRowContext(ctx, `SELECT `+launchSelectColumns+` FROM launches WHERE id=?`, expected.ID))
		if err != nil {
			return err
		}
		attempts, err := listRentalCreateAttempts(tx, RentalCreateAttemptFilter{LaunchID: expected.ID})
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, expected) || !reflect.DeepEqual(attempts, expectedAttempts) {
			return failedCreateCustodyConflict("launch or create-attempt evidence changed before claim release")
		}
		if current.EffectiveProviderID() != "" || (current.TerminationIntent != nil && current.TerminationIntent.IsActive()) {
			return failedCreateCustodyConflict("launch has provider identity or active termination custody")
		}
		positive, err := positiveNoAllocation(tx, current.ID)
		if err != nil {
			return err
		}
		if !positive {
			return failedCreateCustodyConflict("all create attempts must positively establish no allocation")
		}
		execution, err := failedCreateExecutionEvidenceTx(ctx, tx, current)
		if err != nil {
			return err
		}
		if execution {
			return failedCreateCustodyConflict("launch has execution or destination-acceptance evidence")
		}
		rows, err := tx.QueryContext(ctx, `SELECT mi.id,mi.job_id,a.id
			FROM move_intents mi JOIN job_attempts a ON a.move_intent_id=mi.id
			WHERE mi.target_launch_id=? AND a.launch_id=? AND mi.target_attempt_id=a.id AND mi.state=?`,
			current.ID, current.ID, string(MoveIntentStateOpen))
		if err != nil {
			return err
		}
		type moveClaim struct{ intent, job, attempt int64 }
		var moves []moveClaim
		for rows.Next() {
			var claim moveClaim
			if err := rows.Scan(&claim.intent, &claim.job, &claim.attempt); err != nil {
				rows.Close()
				return err
			}
			moves = append(moves, claim)
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		now := time.Now().Unix()
		outcome := AttemptOutcomeOrphaned
		abandonedReason := AttemptAbandonedMoveDestinationInfraFailed
		if current.TerminationReason == TerminationReasonOfferUnavailable {
			outcome = AttemptOutcomeCancelled
			abandonedReason = AttemptAbandonedMoveDestinationRejected
		}
		for _, claim := range moves {
			transition, err := handleMoveTargetFailedBeforeStartTx(tx, claim.job, current.ID, now, outcome)
			if err != nil {
				return err
			}
			if !transition.Handled {
				if err := AbandonAttempt(tx, claim.attempt, abandonedReason, &claim.intent); err != nil {
					return err
				}
				if _, err := resolveMoveIntentRestoredToSourceTx(tx, now, claim.intent); err != nil {
					return err
				}
			}
		}
		_, err = resetLaunchJobsTx(tx, current.ID, outcome)
		return err
	})
}

func applyFailedCreateCustodyProof(ctx context.Context, database *sql.DB, proof FailedCreateCustodyProof, requiredStatus string) (bool, error) {
	if database == nil {
		return false, fmt.Errorf("database is required")
	}
	if _, err := validateFailedCreateCustodyProof(proof, requiredStatus); err != nil {
		return false, err
	}
	launchID := proof.ExpectedLaunch.ID
	markerJSON, err := json.Marshal(proof.Marker)
	if err != nil {
		return false, err
	}
	err = RunWriteTxContext(ctx, database, "apply failed-create custody proof", func(tx *sql.Tx) error {
		current, err := scanLaunchFrom(tx.QueryRowContext(ctx, `SELECT `+launchSelectColumns+` FROM launches WHERE id=?`, launchID))
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, proof.ExpectedLaunch) {
			return failedCreateCustodyConflict("launch changed after provider observation")
		}
		attempts, err := listRentalCreateAttempts(tx, RentalCreateAttemptFilter{LaunchID: launchID})
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(attempts, proof.ExpectedAttempts) {
			return failedCreateCustodyConflict("create-attempt evidence changed after provider observation")
		}
		execution, err := failedCreateExecutionEvidenceTx(ctx, tx, current)
		if err != nil {
			return err
		}
		if execution {
			return failedCreateCustodyConflict("launch has execution or destination-acceptance evidence")
		}
		if current.TerminationIntent != nil && !reflect.DeepEqual(current.TerminationIntent, proof.Marker) {
			return failedCreateCustodyConflict("termination marker differs from the canonical proof")
		}
		res, err := tx.ExecContext(ctx, `UPDATE launches
			SET provider_instance_id=?,termination_requested_at=?,termination_intent_json=?
			WHERE id=? AND status=? AND provider=?
			  AND (COALESCE(provider_instance_id,'')='' OR provider_instance_id=?)`,
			proof.ProviderInstanceID, proof.Marker.RequestedAtUnix, string(markerJSON), launchID,
			requiredStatus, proof.Provider, proof.ProviderInstanceID)
		if err != nil {
			return err
		}
		changed, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if changed != 1 {
			return failedCreateCustodyConflict("launch compare-and-swap matched no row")
		}
		if requiredStatus == LaunchStatusLaunching {
			if err := updateLaunchStatusWithExecer(tx, launchID, LaunchStatusFailed, time.Now().Unix(), proof.Marker.TerminationReason, proof.Marker.Detail); err != nil {
				return err
			}
			if _, err := resetLaunchJobsTx(tx, launchID, AttemptOutcomeCancelled); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return true, nil
}

// LaunchingCreateIdentityProof is the durable input for binding one exact,
// positively observed provider allocation back onto its still-launching owner.
// ExpectedLaunch and ExpectedAttempts must be the snapshots from which the
// positive provider observation was derived; the write transaction rereads and
// compares both so a concurrent launch, job, or attempt change refuses the
// binding instead of racing it.
type LaunchingCreateIdentityProof struct {
	ExpectedLaunch     *Launch
	ExpectedAttempts   []*RentalCreateAttempt
	AttemptID          int64
	ProviderInstanceID string
}

func validateLaunchingCreateIdentityProof(proof LaunchingCreateIdentityProof) (*RentalCreateAttempt, error) {
	launch := proof.ExpectedLaunch
	if launch == nil || launch.ID <= 0 || launch.Status != LaunchStatusLaunching {
		return nil, failedCreateCustodyConflict("an actively launching launch snapshot is required")
	}
	if proof.ProviderInstanceID == "" {
		return nil, failedCreateCustodyConflict("a positive provider allocation identity is required")
	}
	if len(proof.ExpectedAttempts) == 0 {
		return nil, failedCreateCustodyConflict("exact create-attempt snapshots are required")
	}
	if launch.TerminationIntent != nil {
		return nil, failedCreateCustodyConflict("launch already carries termination custody")
	}
	if effective := launch.EffectiveProviderID(); effective != "" {
		return nil, failedCreateCustodyConflict("launch already binds provider identity %s", effective)
	}
	var receipt *RentalCreateAttempt
	for _, attempt := range proof.ExpectedAttempts {
		if attempt == nil || attempt.LaunchID != launch.ID {
			return nil, failedCreateCustodyConflict("attempt ownership is inconsistent")
		}
		if attempt.ID == proof.AttemptID {
			receipt = attempt
		}
	}
	if receipt == nil {
		return nil, failedCreateCustodyConflict("recovered identity does not name one of the launch's exact create attempts")
	}
	if receipt.Provider != launch.Provider || receipt.Label == "" {
		return nil, failedCreateCustodyConflict("create attempt provenance does not match the launch provider")
	}
	if receipt.ProviderInstanceID != "" && receipt.ProviderInstanceID != proof.ProviderInstanceID {
		return nil, failedCreateCustodyConflict("create attempt %d already binds a different provider identity", receipt.ID)
	}
	switch receipt.State {
	case RentalAttemptReserved, RentalAttemptUnknown, RentalAttemptAllocated:
	default:
		return nil, failedCreateCustodyConflict("create attempt %d is not an unresolved launch allocation", receipt.ID)
	}
	if receipt.State == RentalAttemptUnknown && receipt.ProviderInstanceID != "" {
		return nil, failedCreateCustodyConflict("create attempt %d retains rejected-allocation cleanup custody", receipt.ID)
	}
	return receipt, nil
}

// ApplyLaunchingCreateIdentity atomically restores the primary identity a
// crashed launcher lost between the provider accepting its create call and the
// launch recording it. It binds the exact attempt receipt and the launch row in
// one transaction, changes no launch status, writes no termination marker, and
// never destroys the allocation: the launch keeps its jobs and its ordinary
// readiness and liveness custody. Every write is compare-and-swap guarded.
func ApplyLaunchingCreateIdentity(ctx context.Context, database *sql.DB, proof LaunchingCreateIdentityProof) (bool, error) {
	if database == nil {
		return false, fmt.Errorf("database is required")
	}
	receipt, err := validateLaunchingCreateIdentityProof(proof)
	if err != nil {
		return false, err
	}
	launchID := proof.ExpectedLaunch.ID
	err = RunWriteTxContext(ctx, database, "apply launching create identity", func(tx *sql.Tx) error {
		current, err := scanLaunchFrom(tx.QueryRowContext(ctx, `SELECT `+launchSelectColumns+` FROM launches WHERE id=?`, launchID))
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(current, proof.ExpectedLaunch) {
			return failedCreateCustodyConflict("launch changed after provider observation")
		}
		attempts, err := listRentalCreateAttempts(tx, RentalCreateAttemptFilter{LaunchID: launchID})
		if err != nil {
			return err
		}
		if !reflect.DeepEqual(attempts, proof.ExpectedAttempts) {
			return failedCreateCustodyConflict("create-attempt evidence changed after provider observation")
		}
		execution, err := failedCreateExecutionEvidenceTx(ctx, tx, current)
		if err != nil {
			return err
		}
		if execution {
			return failedCreateCustodyConflict("launch has execution or destination-acceptance evidence")
		}
		if receipt.ProviderInstanceID == "" {
			res, err := tx.ExecContext(ctx, `UPDATE rental_create_attempts
				SET provider_instance_id=?,state=?
				WHERE id=? AND launch_id=? AND provider=?
				  AND state IN (?,?,?)
				  AND (provider_instance_id IS NULL OR provider_instance_id='')`,
				proof.ProviderInstanceID, RentalAttemptAllocated, proof.AttemptID, launchID, receipt.Provider,
				RentalAttemptReserved, RentalAttemptUnknown, RentalAttemptAllocated)
			if err != nil {
				return err
			}
			changed, err := res.RowsAffected()
			if err != nil {
				return err
			}
			if changed != 1 {
				return failedCreateCustodyConflict("create attempt compare-and-swap matched no row")
			}
		}
		res, err := tx.ExecContext(ctx, `UPDATE launches
			SET provider_instance_id=?
			WHERE id=? AND status=? AND provider=? AND (provider_instance_id IS NULL OR provider_instance_id='')`,
			proof.ProviderInstanceID, launchID, LaunchStatusLaunching, current.Provider)
		if err != nil {
			return err
		}
		changed, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if changed != 1 {
			return failedCreateCustodyConflict("launch compare-and-swap matched no row")
		}
		return nil
	})
	if err != nil {
		return false, err
	}
	return true, nil
}
