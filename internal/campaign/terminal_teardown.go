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

type TerminalTeardownReport struct {
	LaunchID           int64
	Resource           string
	Applied            bool
	Detail             string
	ProviderInstanceID string
	ObservedAt         time.Time
	CreateAttempts     []*db.RentalCreateAttempt
}

// ReconcileTerminalTeardown repairs identity binding only after fresh positive
// provider absence and a singular, settled canonical create-allocation receipt.
func ReconcileTerminalTeardown(ctx context.Context, database *sql.DB, clients []cloud.Client, launchID int64, apply bool) (TerminalTeardownReport, error) {
	r := TerminalTeardownReport{LaunchID: launchID, Resource: "unknown"}
	if database == nil || launchID <= 0 {
		return r, fmt.Errorf("database and positive launch id required")
	}
	launch, err := db.GetLaunch(database, launchID)
	if err != nil {
		return r, err
	}
	if launch == nil {
		return r, sql.ErrNoRows
	}
	if launch.Status != db.LaunchStatusCompleted && launch.Status != db.LaunchStatusFailed && launch.Status != db.LaunchStatusCancelled {
		r.Detail = "launch is not terminal"
		return r, nil
	}
	active, err := db.TerminalLaunchHasActiveWork(ctx, database, launchID)
	if err != nil {
		return r, err
	}
	if active {
		r.Detail = "launch still has active work"
		return r, nil
	}
	marker := launch.TerminationIntent
	if marker == nil || marker.EffectiveState() != instanceintent.StateSucceeded || marker.IsActive() {
		r.Detail = "legacy teardown marker is missing or not a completed succeeded teardown"
		return r, nil
	}
	attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: launchID})
	if err != nil {
		return r, err
	}
	r.CreateAttempts = attempts
	if len(attempts) != 1 {
		r.Detail = "canonical ledger does not prove exactly one allocation"
		return r, nil
	}
	a := attempts[0]
	if a == nil || a.LaunchID != launchID || a.Provider != launch.Provider || a.Provider == "" || a.ProviderInstanceID == "" || a.Label == "" || a.State != db.RentalAttemptGone || a.CreatedAt.IsZero() || a.DestroySucceededAt.IsZero() || a.AbsentObservedAt.IsZero() || (a.ProvisionalMicros == nil && a.ActualMicros == nil) {
		r.Detail = "canonical allocation receipt is missing or contradictory"
		return r, nil
	}
	if launch.EffectiveProviderID() != "" && launch.EffectiveProviderID() != a.ProviderInstanceID {
		r.Detail = "launch provider identity conflicts with canonical allocation"
		return r, nil
	}
	if marker.Provider != "" && marker.Provider != a.Provider || marker.ProviderInstanceID != "" && marker.ProviderInstanceID != a.ProviderInstanceID || marker.TerminalStatus != launch.Status || marker.DestroyAttempts <= 0 {
		r.Detail = "legacy teardown marker conflicts with canonical allocation"
		return r, nil
	}
	started := a.DispatchedAt
	if started.IsZero() {
		started = a.CreatedAt
	}
	now := time.Now().UTC()
	// Marker events and canonical settlement can describe separate destroy calls.
	if marker.RequestedAtUnix <= 0 || marker.DestroyStartedAtUnix <= 0 || marker.DestroySucceededAtUnix <= 0 || marker.RequestedAtUnix < a.CreatedAt.Unix() || marker.RequestedAtUnix > marker.DestroyStartedAtUnix || marker.DestroySucceededAtUnix > now.Unix() || marker.DestroyStartedAtUnix < started.Unix() || marker.DestroyStartedAtUnix > marker.DestroySucceededAtUnix || (launch.TerminationRequestedAt != nil && *launch.TerminationRequestedAt != marker.RequestedAtUnix) {
		r.Detail = "legacy teardown chronology conflicts with canonical receipt"
		return r, nil
	}
	if (!a.DispatchedAt.IsZero() && a.DispatchedAt.Before(a.CreatedAt)) || a.DestroySucceededAt.Before(started) || a.AbsentObservedAt.Before(a.DestroySucceededAt) || a.AbsentObservedAt.After(now) {
		r.Detail = "canonical teardown chronology is invalid"
		return r, nil
	}
	var client cloud.Client
	for _, candidate := range clients {
		if candidate != nil && string(candidate.Provider()) == a.Provider {
			if client != nil {
				r.Detail = "multiple clients supplied for provider"
				return r, nil
			}
			client = candidate
		}
	}
	if client == nil {
		r.Detail = "provider client unavailable for fresh absence"
		return r, nil
	}
	observed, showErr := client.ShowInstance(a.ProviderInstanceID)
	observedAt := time.Now().UTC()
	if !errors.Is(showErr, cloud.ErrInstanceNotFound) || observed != nil {
		r.Detail = "fresh exact provider absence was not positively observed"
		return r, nil
	}
	if observedAt.Before(a.DestroySucceededAt) || observedAt.Before(a.AbsentObservedAt) {
		r.Detail = "canonical teardown timestamps postdate fresh observation"
		return r, nil
	}
	r.Resource = "gone"
	r.ProviderInstanceID = a.ProviderInstanceID
	r.ObservedAt = observedAt
	r.Detail = "exact canonical allocation freshly confirmed absent"
	if !apply {
		r.Detail += "; dry-run, no changes written"
		return r, nil
	}
	updated := *marker
	updated.Provider = a.Provider
	updated.ProviderInstanceID = a.ProviderInstanceID
	err = db.ApplyTerminalTeardownProof(ctx, database, db.TerminalTeardownProof{ExpectedLaunch: launch, ExpectedAttempts: attempts, Provider: a.Provider, ProviderInstanceID: a.ProviderInstanceID, ObservedAt: observedAt, Marker: &updated})
	if errors.Is(err, db.ErrTerminalTeardownConflict) {
		r.Resource = "unknown"
		r.ProviderInstanceID = ""
		r.Detail = "durable launch, ledger, or active-work evidence changed before reconciliation"
		return r, nil
	}
	if err != nil {
		return r, err
	}
	r.Applied = true
	r.Detail = "terminal teardown identity reconciled from canonical receipt and fresh absence"
	return r, nil
}
