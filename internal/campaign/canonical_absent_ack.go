package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
)

// AcknowledgeAbsentCreateAllocation settles only the selected canonical create
// allocation after fresh provider absence. It does not bind a launch identity,
// change launch/job status or clocks, or allocate a replacement. Apply obtains
// a real idempotent destroy acknowledgment and a subsequent absence observation
// through the ordinary rental settlement path; it never fabricates a receipt.
func AcknowledgeAbsentCreateAllocation(ctx context.Context, database *sql.DB, clients []cloud.Client, launchID, attemptID int64, apply bool) (FailedCreateCustodyReport, error) {
	r := FailedCreateCustodyReport{LaunchID: launchID, Resource: "unknown"}
	if database == nil || launchID <= 0 || attemptID <= 0 {
		return r, fmt.Errorf("database and positive launch and create-attempt IDs required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	launch, err := db.GetLaunch(database, launchID)
	if err != nil {
		return r, err
	}
	if launch == nil {
		return r, sql.ErrNoRows
	}
	if launch.Status != db.LaunchStatusLaunching && launch.Status != db.LaunchStatusFailed {
		r.Detail = "absence acknowledgment requires a launching or failed create record"
		return r, nil
	}
	if launch.TerminationIntent != nil && launch.TerminationIntent.IsActive() {
		r.Detail = "active termination intent retains cleanup custody"
		return r, nil
	}
	attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: launchID})
	if err != nil {
		return r, err
	}
	r.CreateAttempts = attempts
	allocations, detail := scanFailedCreateAttemptEvidence(launchID, attempts, time.Now().UTC())
	if detail != "" {
		r.Detail = detail
		return r, nil
	}
	if len(allocations) != 1 || allocations[0].attempt.ID != attemptID {
		r.Detail = "the selected create attempt must be the sole canonical provider allocation"
		return r, nil
	}
	target := allocations[0].attempt
	if target.Provider != launch.Provider || target.ProviderInstanceID == "" || target.DispatchedAt.IsZero() {
		r.Detail = "selected create attempt lacks exact dispatched launch/provider identity"
		return r, nil
	}
	if bound := launch.EffectiveProviderID(); bound != "" && bound != target.ProviderInstanceID {
		r.Detail = "launch provider identity conflicts with the selected create attempt"
		return r, nil
	}
	if target.State != db.RentalAttemptAllocated && target.State != db.RentalAttemptUnknown && target.State != db.RentalAttemptGone {
		r.Detail = "selected create attempt has no acknowledged allocation custody"
		return r, nil
	}
	for _, attempt := range attempts {
		if attempt.ID != attemptID && attempt.State != db.RentalAttemptNoAllocation {
			r.Detail = "unresolved sibling attempts prevent exact absence acknowledgment"
			return r, nil
		}
	}
	execution, err := db.FailedCreateExecutionEvidence(ctx, database, launch)
	if err != nil {
		return r, err
	}
	if execution {
		r.Detail = "launch has execution or destination-acceptance evidence"
		return r, nil
	}
	var client cloud.Client
	for _, candidate := range clients {
		if candidate != nil && string(candidate.Provider()) == target.Provider {
			if client != nil {
				r.Detail = "multiple clients supplied for the selected provider"
				return r, nil
			}
			client = candidate
		}
	}
	if client == nil {
		r.Detail = "provider client unavailable for exact absence observation"
		return r, nil
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	observed, showErr, observedAt := failedCreateObservation(client, target.ProviderInstanceID)
	if observed != nil || !errors.Is(showErr, cloud.ErrInstanceNotFound) {
		r.Detail = "exact allocation absence is not confirmed; no acknowledgment attempted"
		return r, nil
	}
	if observedAt.Before(target.DispatchedAt) || observedAt.Before(target.AbsentObservedAt) || observedAt.Before(target.DestroySucceededAt) {
		r.Detail = "fresh provider absence predates the canonical receipt"
		return r, nil
	}
	r.ProviderInstanceID = target.ProviderInstanceID
	r.absenceObservedAt = observedAt
	if target.State == db.RentalAttemptGone {
		r.Resource = "gone"
		r.Applied = apply
		r.Detail = "canonical absence acknowledgment already settled; original timestamps and launch/job state retained"
		return r, nil
	}
	if !apply {
		r.Detail = "exact allocation is absent; idempotent acknowledgment requires --apply and has not been recorded"
		return r, nil
	}
	if err := ctx.Err(); err != nil {
		return r, err
	}
	if err := SettleRentalTeardown(ctx, database, client, target.BudgetID, launchID, target.ProviderInstanceID, time.Time{}); err != nil {
		r.Detail = "idempotent acknowledgment or subsequent absence remains unknown; canonical exposure retained"
		current, readErr := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: launchID})
		if readErr == nil {
			r.CreateAttempts = current
		}
		return r, errors.Join(err, readErr)
	}
	r.Applied = true
	settled, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: launchID})
	if err != nil {
		return r, err
	}
	r.CreateAttempts = settled
	allocations, detail = scanFailedCreateAttemptEvidence(launchID, settled, time.Now().UTC())
	if detail != "" || len(allocations) != 1 || allocations[0].attempt.ID != attemptID || allocations[0].attempt.State != db.RentalAttemptGone {
		r.Detail = "acknowledgment returned but canonical allocation settlement could not be verified"
		return r, nil
	}
	for _, attempt := range settled {
		if attempt.ID != attemptID && attempt.State != db.RentalAttemptNoAllocation {
			r.Detail = "selected allocation acknowledged; changed sibling custody remains unknown"
			return r, nil
		}
	}
	r.Resource = "gone"
	r.Detail = "exact canonical allocation acknowledged absent; launch identity, launch/job status, clocks, source and caps unchanged"
	return r, nil
}

// FinalizeAbsentCreateAllocation is an explicit terminal-and-retry disposition,
// separate from allocation-only acknowledgment and presence-only identity repair.
// It never calls provider destroy or allocates a replacement.
func FinalizeAbsentCreateAllocation(ctx context.Context, database *sql.DB, clients []cloud.Client, launchID, attemptID int64, apply bool) (FailedCreateCustodyReport, error) {
	if database == nil || launchID <= 0 || attemptID <= 0 {
		return FailedCreateCustodyReport{LaunchID: launchID, Resource: "unknown"}, fmt.Errorf("database and positive launch and create-attempt IDs required")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	expected, err := db.GetLaunch(database, launchID)
	if err != nil {
		return FailedCreateCustodyReport{LaunchID: launchID, Resource: "unknown"}, err
	}
	report, err := AcknowledgeAbsentCreateAllocation(ctx, database, clients, launchID, attemptID, false)
	if err != nil || report.Resource != "gone" {
		return report, err
	}
	if expected.Status == db.LaunchStatusFailed {
		return ReconcileFailedCreateCustody(ctx, database, clients, launchID, apply)
	}
	report.Detail = "exact acknowledged allocation freshly absent; eligible to fail the unstarted launch and release its pending original jobs for normal retry"
	if !apply {
		return report, nil
	}
	var receipt *db.RentalCreateAttempt
	for _, candidate := range report.CreateAttempts {
		if candidate.ID == attemptID {
			receipt = candidate
			break
		}
	}
	if receipt == nil || receipt.State != db.RentalAttemptGone {
		report.Resource = "unknown"
		report.Detail = "exact canonical acknowledged allocation receipt is unavailable"
		return report, nil
	}
	marker := &instanceintent.Marker{
		TerminalStatus:         db.LaunchStatusFailed,
		TerminationReason:      db.TerminationReasonInfraFailure,
		Provider:               receipt.Provider,
		ProviderInstanceID:     receipt.ProviderInstanceID,
		Detail:                 report.Detail,
		State:                  instanceintent.StateSucceeded,
		RequestedAtUnix:        receipt.CreatedAt.Unix(),
		DestroyStartedAtUnix:   receipt.DestroySucceededAt.Unix(),
		DestroySucceededAtUnix: receipt.DestroySucceededAt.Unix(),
	}
	report.Applied, err = db.FinalizeLaunchingCreateCustodyProof(ctx, database, db.FailedCreateCustodyProof{
		ExpectedLaunch:         expected,
		ExpectedAttempts:       report.CreateAttempts,
		Provider:               receipt.Provider,
		ProviderInstanceID:     receipt.ProviderInstanceID,
		FreshAbsenceObservedAt: report.absenceObservedAt,
		Marker:                 marker,
	})
	if err != nil {
		report.Resource = "unknown"
		report.Detail = "launch finalization refused; original source, caps and allocation custody retained"
		return report, err
	}
	report.Detail = "unstarted launch failed from exact acknowledged absence; only its still-current pending original jobs released for normal same-ID retry"
	return report, nil
}
