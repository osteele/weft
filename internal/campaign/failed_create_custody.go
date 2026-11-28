package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/runpod"
)

// FailedCreateCustodyReport describes custody for one launch's create: either a
// terminal failed record (remaining/gone/unknown) or an actively launching
// record whose lost create identity can be recovered presence-only.
type FailedCreateCustodyReport struct {
	LaunchID           int64
	Resource           string
	Applied            bool
	Detail             string
	ProviderInstanceID string
	CreateAttempts     []*db.RentalCreateAttempt
	absenceObservedAt  time.Time
}

type failedCreateAllocation struct {
	provider string
	id       string
	attempt  *db.RentalCreateAttempt
}

func failedCreateObservation(client cloud.Client, providerID string) (*cloud.Instance, error, time.Time) {
	observed, err := client.ShowInstance(providerID)
	return observed, err, time.Now().UTC()
}

func freshFailedCreateAbsence(client cloud.Client, attempt *db.RentalCreateAttempt) (time.Time, string) {
	observed, err, observedAt := failedCreateObservation(client, attempt.ProviderInstanceID)
	if !errors.Is(err, cloud.ErrInstanceNotFound) {
		if err == nil {
			return time.Time{}, "provider returned an instance after recorded teardown"
		}
		return time.Time{}, "fresh provider absence observation failed"
	}
	if observed != nil {
		return time.Time{}, "provider returned a non-nil contradiction with absence"
	}
	if observedAt.Before(attempt.AbsentObservedAt) || observedAt.Before(attempt.DestroySucceededAt) {
		return time.Time{}, "recorded teardown timestamps postdate the fresh observation"
	}
	return observedAt, ""
}

// ReconcileFailedCreateCustody inspects only the named launch and its exact
// durable create attempts. Dry-run is read-only. Apply uses the existing
// guarded rental cleanup for a positively identified live allocation, then
// atomically binds a singular launch identity and its canonical teardown proof.
// A still-launching launch with lost create identity is handled separately:
// its custody is presence-only, so its ordinary lifecycle keeps governing the
// launch.
func ReconcileFailedCreateCustody(ctx context.Context, database *sql.DB, clients []cloud.Client, launchID int64, apply bool) (FailedCreateCustodyReport, error) {
	r := FailedCreateCustodyReport{LaunchID: launchID, Resource: "unknown"}
	if database == nil || launchID <= 0 {
		return r, fmt.Errorf("database and positive launch id required")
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
	// Enumerate the exact attempts before any status refusal so every audit
	// reports the canonical create evidence the custody decision rests on.
	attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: launchID})
	if err != nil {
		return r, err
	}
	r.CreateAttempts = attempts
	if len(attempts) == 0 {
		r.Detail = "no create-attempt evidence"
		return r, nil
	}
	switch launch.Status {
	case db.LaunchStatusFailed:
		return reconcileTerminalFailedCreateCustody(ctx, database, clients, launch, attempts, apply, r)
	case db.LaunchStatusLaunching:
		return reconcileLaunchingCreateCustody(ctx, database, clients, launch, attempts, apply, r)
	default:
		r.Detail = "launch is not terminal failed or actively launching"
		return r, nil
	}
}

func reconcileTerminalFailedCreateCustody(ctx context.Context, database *sql.DB, clients []cloud.Client, launch *db.Launch, attempts []*db.RentalCreateAttempt, apply bool, r FailedCreateCustodyReport) (FailedCreateCustodyReport, error) {
	launchID := launch.ID
	if launch.TerminationIntent != nil && launch.TerminationIntent.IsActive() {
		r.Detail = "active termination intent"
		return r, nil
	}
	execution, err := db.FailedCreateExecutionEvidence(ctx, database, launch)
	if err != nil {
		return r, err
	}
	if execution {
		r.Detail = "launch has execution or destination-acceptance evidence"
		return r, nil
	}

	byProvider := make(map[string]cloud.Client)
	for _, client := range clients {
		if client == nil {
			continue
		}
		provider := string(client.Provider())
		if byProvider[provider] != nil {
			r.Detail = "multiple clients supplied for one provider"
			return r, nil
		}
		byProvider[provider] = client
	}

	refuse := func(detail string) {
		if r.Detail == "" {
			r.Detail = detail
		}
	}
	allocations, detail := scanFailedCreateAttemptEvidence(launchID, attempts, time.Now().UTC())
	if detail != "" {
		r.Detail = detail
		return r, nil
	}
	if len(allocations) > 0 {
		providerFound := false
		identityFound := launch.EffectiveProviderID() == ""
		for _, allocation := range allocations {
			providerFound = providerFound || allocation.provider == launch.Provider
			identityFound = identityFound || (allocation.provider == launch.Provider && allocation.id == launch.EffectiveProviderID())
		}
		if !providerFound || !identityFound {
			r.Detail = "create attempts conflict with launch provider identity"
			return r, nil
		}
	} else if launch.EffectiveProviderID() != "" {
		r.Detail = "no-allocation evidence conflicts with bound launch identity"
		return r, nil
	}
	if len(allocations) == 1 && allocations[0].provider != launch.Provider {
		r.Detail = "singular allocation conflicts with launch provider"
		return r, nil
	}
	if intent := launch.TerminationIntent; intent != nil {
		if intent.EffectiveState() != instanceintent.StateSucceeded ||
			(intent.TerminalStatus != "" && intent.TerminalStatus != db.LaunchStatusFailed) {
			r.Detail = "existing termination marker is not a canonical succeeded failed-create receipt"
			return r, nil
		}
		matches := len(allocations) == 0 && intent.Provider == "" && intent.ProviderInstanceID == ""
		for _, allocation := range allocations {
			providerMatches := intent.Provider == "" || intent.Provider == allocation.provider
			identityMatches := intent.ProviderInstanceID == "" || intent.ProviderInstanceID == allocation.id
			matches = matches || (providerMatches && identityMatches)
		}
		if !matches {
			r.Detail = "existing termination marker conflicts with create-attempt identity"
			return r, nil
		}
		for _, attempt := range attempts {
			if attempt.State != db.RentalAttemptGone && attempt.State != db.RentalAttemptNoAllocation {
				r.Detail = "existing terminal marker cannot authorize cleanup of an unresolved attempt"
				return r, nil
			}
		}
	}

	unresolved := 0
	knownPresent := 0
	freshObservedAt := time.Time{}
	for i, attempt := range attempts {
		switch attempt.State {
		case db.RentalAttemptNoAllocation:
			continue
		case db.RentalAttemptGone:
			client := byProvider[attempt.Provider]
			if client == nil {
				unresolved++
				refuse("provider client unavailable for fresh absence")
				continue
			}
			observedAt, detail := freshFailedCreateAbsence(client, attempt)
			if detail != "" {
				unresolved++
				refuse(detail)
				continue
			}
			if observedAt.After(freshObservedAt) {
				freshObservedAt = observedAt
			}
		case db.RentalAttemptAllocated, db.RentalAttemptUnknown:
			if attempt.ProviderInstanceID == "" {
				settled, settleDetail, settleErr := settleTypedCreateRejection(database, apply, attempt)
				if settleErr != nil {
					return r, settleErr
				}
				if settled != nil {
					attempts[i] = settled
					continue
				}
				unresolved++
				refuse(settleDetail)
				continue
			}
			client := byProvider[attempt.Provider]
			if client == nil {
				unresolved++
				refuse("provider client unavailable")
				continue
			}
			observed, showErr, _ := failedCreateObservation(client, attempt.ProviderInstanceID)
			if showErr != nil {
				unresolved++
				if errors.Is(showErr, cloud.ErrInstanceNotFound) {
					refuse("absence lacks recorded destroy acknowledgement")
				} else {
					refuse("provider inspection failed")
				}
				continue
			}
			if observed == nil {
				unresolved++
				refuse("provider returned a nil observation without absence")
				continue
			}
			if observed.ProviderID != attempt.ProviderInstanceID || observed.Provider != client.Provider() || observed.Label != attempt.Label {
				unresolved++
				refuse("provider returned mismatched identity, provider, or label")
				continue
			}
			if !apply {
				knownPresent++
				refuse("exact allocation remains present")
				continue
			}
			if err := destroyRentalAttempt(ctx, database, client, attempt); err != nil {
				unresolved++
				refuse("guarded destroy and fresh absence did not complete")
				continue
			}
			settled, err := db.GetRentalCreateAttempt(database, attempt.ID)
			if err != nil {
				return r, err
			}
			if settled == nil || settled.State != db.RentalAttemptGone {
				unresolved++
				refuse("destroyed attempt lacks a durable teardown receipt")
				continue
			}
			attempts[i] = settled
			for j, allocation := range allocations {
				if allocation.attempt.ID == settled.ID {
					allocations[j].attempt = settled
				}
			}
			observedAt := time.Now().UTC()
			if observedAt.Before(settled.AbsentObservedAt) {
				unresolved++
				refuse("new teardown receipt postdates its reconciliation")
				continue
			}
			if observedAt.After(freshObservedAt) {
				freshObservedAt = observedAt
			}
		case db.RentalAttemptReserved, "":
			unresolved++
			refuse("attempt has no terminal allocation evidence")
		}
	}

	// Derive the result from evidence after cleanup, not from the states and
	// counters captured before provider calls.
	r.CreateAttempts = attempts
	if knownPresent > 0 {
		r.Resource = "remaining"
	} else if unresolved > 0 {
		r.Resource = "unknown"
	} else {
		r.Resource = "gone"
	}
	if len(allocations) == 1 && (r.Resource == "gone" || r.Resource == "remaining") {
		r.ProviderInstanceID = allocations[0].id
	}
	if r.Resource != "gone" {
		return r, nil
	}
	if len(allocations) > 1 {
		r.ProviderInstanceID = ""
		r.Detail = fmt.Sprintf("all %d provider allocations freshly confirmed absent; aggregate custody has no singular launch identity", len(allocations))
		r.Applied = apply
		return r, nil
	}
	if len(allocations) == 0 {
		r.Detail = "all create attempts carry positive no-allocation evidence"
		if apply {
			var cleanupErr error
			if err := settleFailedCreateNoAllocationAdmissions(database, launchID); err != nil {
				cleanupErr = fmt.Errorf("settle failed-create job admissions: %w", err)
			}
			if err := db.ReleaseFailedCreateNoAllocationClaims(ctx, database, launch, attempts); err != nil {
				if errors.Is(err, db.ErrFailedCreateCustodyConflict) {
					r.Resource = "unknown"
					r.Detail = "durable launch, execution, or attempt evidence changed before claim release"
					return r, cleanupErr
				}
				cleanupErr = errors.Join(cleanupErr, fmt.Errorf("release failed-create claims: %w", err))
			}
			if cleanupErr != nil {
				return r, cleanupErr
			}
		}
		r.Applied = apply
		return r, nil
	}
	if !apply {
		r.Detail = "singular allocation freshly confirmed absent; launch projection not applied during dry-run"
		return r, nil
	}

	receipt := allocations[0].attempt
	marker := launch.TerminationIntent
	if marker == nil {
		marker = &instanceintent.Marker{
			TerminalStatus:         db.LaunchStatusFailed,
			TerminationReason:      launch.TerminationReason,
			Provider:               receipt.Provider,
			ProviderInstanceID:     receipt.ProviderInstanceID,
			Detail:                 fmt.Sprintf("failed create allocation attempt %d confirmed destroyed; fresh absence observed at %s", receipt.ID, freshObservedAt.Format(time.RFC3339Nano)),
			State:                  instanceintent.StateSucceeded,
			RequestedAtUnix:        receipt.CreatedAt.Unix(),
			DestroyStartedAtUnix:   receipt.DestroySucceededAt.Unix(),
			DestroySucceededAtUnix: receipt.DestroySucceededAt.Unix(),
		}
	}
	_, err = db.ApplyFailedCreateCustodyProof(ctx, database, db.FailedCreateCustodyProof{
		ExpectedLaunch:         launch,
		ExpectedAttempts:       attempts,
		Provider:               receipt.Provider,
		ProviderInstanceID:     receipt.ProviderInstanceID,
		FreshAbsenceObservedAt: freshObservedAt,
		Marker:                 marker,
	})
	if errors.Is(err, db.ErrFailedCreateCustodyConflict) {
		r.Resource = "unknown"
		r.ProviderInstanceID = ""
		r.Detail = "durable launch, execution, or attempt evidence changed before terminal reconciliation"
		return r, nil
	}
	if err != nil {
		return r, err
	}
	r.Applied = true
	r.Detail = marker.Detail
	return r, nil
}

// settleFailedCreateNoAllocationAdmissions only visits admissions attached to
// the failed launch's physical attempts. The DB closer rechecks the entire
// native create journal and each exact job/attempt's grant, meter and finality
// in its own transaction; a missing row is never invented as a receipt.
func settleFailedCreateNoAllocationAdmissions(database *sql.DB, launchID int64) error {
	rows, err := database.Query(`SELECT c.job_id,c.attempt_id FROM job_rental_accounting c
		JOIN job_attempts a ON a.id=c.attempt_id AND a.job_id=c.job_id
		WHERE a.launch_id=?`, launchID)
	if err != nil {
		return err
	}
	type claim struct{ job, attempt int64 }
	var claims []claim
	for rows.Next() {
		var c claim
		if err := rows.Scan(&c.job, &c.attempt); err != nil {
			rows.Close()
			return err
		}
		claims = append(claims, c)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	var settlementErr error
	for _, c := range claims {
		if err := db.CloseJobRentalAdmissionNoAllocation(database, c.job, c.attempt); err != nil {
			settlementErr = errors.Join(settlementErr, fmt.Errorf("job %d attempt %d: %w", c.job, c.attempt, err))
		}
	}
	return settlementErr
}

// reconcileLaunchingCreateCustody recovers the primary identity a crashed
// launcher lost between the provider accepting its create call and the launch
// recording it. Custody here is presence-only: positive provider evidence binds
// the exact original identity durably so the launch's ordinary readiness,
// liveness, and deadline machinery resumes. It never destroys, never treats an
// active or unknown creator as absence, and never forces the launch terminal.
func reconcileLaunchingCreateCustody(ctx context.Context, database *sql.DB, clients []cloud.Client, launch *db.Launch, attempts []*db.RentalCreateAttempt, apply bool, r FailedCreateCustodyReport) (FailedCreateCustodyReport, error) {
	if launch.TerminationIntent != nil {
		r.Detail = "launch already carries termination custody"
		return r, nil
	}
	if launch.EffectiveProviderID() != "" {
		r.Detail = "launch already binds provider identity"
		return r, nil
	}
	execution, err := db.FailedCreateExecutionEvidence(ctx, database, launch)
	if err != nil {
		return r, err
	}
	if execution {
		r.Detail = "launch has execution or destination-acceptance evidence"
		return r, nil
	}

	byProvider := make(map[string]cloud.Client)
	for _, client := range clients {
		if client == nil {
			continue
		}
		provider := string(client.Provider())
		if byProvider[provider] != nil {
			r.Detail = "multiple clients supplied for one provider"
			return r, nil
		}
		byProvider[provider] = client
	}

	refuse := func(detail string) {
		if r.Detail == "" {
			r.Detail = detail
		}
	}
	allocations, detail := scanFailedCreateAttemptEvidence(launch.ID, attempts, time.Now().UTC())
	if detail != "" {
		r.Detail = detail
		return r, nil
	}
	if len(allocations) == 1 && allocations[0].provider != launch.Provider {
		r.Detail = "singular allocation conflicts with launch provider"
		return r, nil
	}

	type launchIdentityCandidate struct {
		provider string
		id       string
		attempt  *db.RentalCreateAttempt
	}
	var candidates []launchIdentityCandidate
	candidateKeys := make(map[string]bool)
	unresolved := 0
	inventories := make(map[string][]cloud.Instance)
	inventoryLoaded := make(map[string]bool)
	inventoryErrs := make(map[string]error)
	for _, attempt := range attempts {
		if attempt.State == db.RentalAttemptGone || attempt.State == db.RentalAttemptNoAllocation {
			continue
		}
		// Identity-bearing unknown receipts retain rejected-create cleanup
		// custody; adopting one would race the maintained destroy recovery.
		if attempt.State == db.RentalAttemptUnknown && attempt.ProviderInstanceID != "" {
			unresolved++
			refuse("rejected-create allocation retains cleanup custody")
			continue
		}
		client := byProvider[attempt.Provider]
		if client == nil {
			unresolved++
			refuse("provider client unavailable")
			continue
		}
		if attempt.ProviderInstanceID != "" {
			observed, showErr, _ := failedCreateObservation(client, attempt.ProviderInstanceID)
			if showErr != nil {
				unresolved++
				if errors.Is(showErr, cloud.ErrInstanceNotFound) {
					refuse("absence lacks recorded destroy acknowledgement")
				} else {
					refuse("provider inspection failed")
				}
				continue
			}
			if observed == nil {
				unresolved++
				refuse("provider returned a nil observation without absence")
				continue
			}
			if observed.ProviderID != attempt.ProviderInstanceID || observed.Provider != client.Provider() || observed.Label != attempt.Label {
				unresolved++
				refuse("provider returned mismatched identity, provider, or label")
				continue
			}
			key := attempt.Provider + "\x00" + observed.ProviderID
			if candidateKeys[key] {
				unresolved++
				refuse("multiple attempts resolve one live provider allocation")
				continue
			}
			candidateKeys[key] = true
			candidates = append(candidates, launchIdentityCandidate{provider: attempt.Provider, id: observed.ProviderID, attempt: attempt})
			continue
		}
		// The attempt carries no durable identity. Only a positive exact-label
		// match in the provider inventory recovers one; an empty or failed
		// listing is never absence.
		if !inventoryLoaded[attempt.Provider] {
			inventoryLoaded[attempt.Provider] = true
			inventory, listErr := listInstancesForOrphanSweep(context.Background(), client)
			inventories[attempt.Provider] = inventory
			inventoryErrs[attempt.Provider] = listErr
		}
		if inventoryErrs[attempt.Provider] != nil {
			unresolved++
			refuse("provider inventory unavailable")
			continue
		}
		var matched *cloud.Instance
		ambiguous, mismatched := false, false
		for i := range inventories[attempt.Provider] {
			inv := &inventories[attempt.Provider][i]
			if inv.Label != attempt.Label || inv.ProviderID == "" {
				continue
			}
			if inv.Provider != "" && inv.Provider != client.Provider() {
				mismatched = true
				break
			}
			if matched != nil && matched.ProviderID != inv.ProviderID {
				ambiguous = true
				break
			}
			matched = inv
		}
		switch {
		case mismatched:
			unresolved++
			refuse("provider inventory returned mismatched provider")
		case ambiguous:
			unresolved++
			refuse("ambiguous multiple provider allocations carry one attempt label")
		case matched != nil:
			key := attempt.Provider + "\x00" + matched.ProviderID
			if candidateKeys[key] {
				unresolved++
				refuse("multiple attempts resolve one live provider allocation")
				continue
			}
			candidateKeys[key] = true
			candidates = append(candidates, launchIdentityCandidate{provider: attempt.Provider, id: matched.ProviderID, attempt: attempt})
		default:
			unresolved++
			refuse("attempt has no positive provider allocation identity")
		}
	}

	if len(candidates) > 1 {
		r.Detail = fmt.Sprintf("launching custody observed %d live provider allocations; no singular launch identity to bind", len(candidates))
		return r, nil
	}
	if len(candidates) == 1 && unresolved > 0 {
		r.Resource = "remaining"
		r.Detail = "positive allocation observed, but unresolved sibling attempts prevent singular identity binding"
		return r, nil
	}
	if len(candidates) == 1 {
		candidate := candidates[0]
		if !apply {
			r.Resource = "remaining"
			r.ProviderInstanceID = candidate.id
			r.Detail = "positive provider allocation observed for the launching record; identity binding not applied during dry-run"
			return r, nil
		}
		_, err = db.ApplyLaunchingCreateIdentity(ctx, database, db.LaunchingCreateIdentityProof{
			ExpectedLaunch:     launch,
			ExpectedAttempts:   attempts,
			AttemptID:          candidate.attempt.ID,
			ProviderInstanceID: candidate.id,
		})
		if errors.Is(err, db.ErrFailedCreateCustodyConflict) {
			r.Detail = "durable launch or attempt evidence changed before identity binding"
			return r, nil
		}
		if err != nil {
			return r, err
		}
		r.Resource = "remaining"
		r.ProviderInstanceID = candidate.id
		r.Applied = true
		r.Detail = fmt.Sprintf("recovered launch identity binds create attempt %d to provider allocation %s; launch custody resumes unchanged", candidate.attempt.ID, candidate.id)
		return r, nil
	}
	if r.Detail == "" {
		r.Detail = "launching custody has no positively observed provider allocation"
	}
	return r, nil
}

// scanFailedCreateAttemptEvidence derives the durable allocation identities and
// the first structural refusal across a launch's exact create attempts. An
// empty refusal means every attempt carries internally consistent provenance.
func scanFailedCreateAttemptEvidence(launchID int64, attempts []*db.RentalCreateAttempt, now time.Time) ([]failedCreateAllocation, string) {
	allocations := make([]failedCreateAllocation, 0, len(attempts))
	allocationKeys := make(map[string]bool)
	detail := ""
	refuse := func(d string) {
		if detail == "" {
			detail = d
		}
	}
	for _, attempt := range attempts {
		if attempt == nil || attempt.LaunchID != launchID || attempt.Provider == "" || attempt.Label == "" || attempt.CreatedAt.IsZero() {
			return nil, "create attempt lacks exact launch and provider provenance"
		}
		if attempt.CreatedAt.After(now) || (!attempt.DispatchedAt.IsZero() && (attempt.DispatchedAt.Before(attempt.CreatedAt) || attempt.DispatchedAt.After(now))) {
			return nil, "create-attempt dispatch chronology is stale"
		}
		if attempt.ProviderInstanceID != "" {
			key := attempt.Provider + "\x00" + attempt.ProviderInstanceID
			if allocationKeys[key] {
				return nil, "multiple attempts claim one provider allocation"
			}
			allocationKeys[key] = true
			allocations = append(allocations, failedCreateAllocation{provider: attempt.Provider, id: attempt.ProviderInstanceID, attempt: attempt})
		}
		switch attempt.State {
		case db.RentalAttemptNoAllocation:
			// The state alone is insufficient: the original provider rejection or
			// explicit pre-dispatch decision must remain in the durable receipt.
			if attempt.ProviderInstanceID != "" || strings.TrimSpace(attempt.LastError) == "" ||
				!attempt.DestroySucceededAt.IsZero() || !attempt.AbsentObservedAt.IsZero() {
				refuse("no-allocation attempt lacks positive provider or pre-dispatch evidence")
			}
		case db.RentalAttemptGone:
			started := attempt.DispatchedAt
			if started.IsZero() {
				started = attempt.CreatedAt
			}
			if attempt.ProviderInstanceID == "" || attempt.DestroySucceededAt.IsZero() || attempt.AbsentObservedAt.IsZero() ||
				attempt.DestroySucceededAt.Before(started) || attempt.AbsentObservedAt.Before(attempt.DestroySucceededAt) ||
				(attempt.ProvisionalMicros == nil && attempt.ActualMicros == nil) {
				refuse("gone attempt has incomplete or stale teardown evidence")
			}
		case db.RentalAttemptAllocated, db.RentalAttemptUnknown, db.RentalAttemptReserved, "":
			// Provider inspection below resolves only exact positive identities.
		default:
			refuse("unrecognized create-attempt state")
		}
	}
	return allocations, detail
}

// settleTypedCreateRejection releases an identity-less unknown create attempt
// to canonical no-allocation custody when its retained failure receipt is the
// provider's own typed, versioned synchronous create rejection: a 4xx problem
// envelope returned by the create call itself. The envelope — not the
// human-readable detail — is the evidence, and receipts that wrap the same
// sentinel around post-create conflicts, timeouts, or server failures stay
// unknown. Apply performs the durable release through the existing guarded
// no-allocation surface; dry-run only reports the settleable receipt.
func settleTypedCreateRejection(database *sql.DB, apply bool, attempt *db.RentalCreateAttempt) (*db.RentalCreateAttempt, string, error) {
	const unresolved = "attempt has no positive provider allocation identity"
	if attempt.State != db.RentalAttemptUnknown || attempt.Provider != string(cloud.ProviderRunpod) {
		return nil, unresolved, nil
	}
	if strings.TrimSpace(attempt.LastError) == "" {
		return nil, unresolved, nil
	}
	if _, ok := runpod.TypedCreateRejectionStatus(attempt.LastError); !ok {
		return nil, unresolved, nil
	}
	if !apply {
		return nil, "retained typed provider create rejection settles as explicit no-allocation only with --apply", nil
	}
	if err := db.ReleaseRentalAttemptNoAllocation(database, attempt.ID, attempt.LastError); err != nil {
		return nil, "", err
	}
	settled, err := db.GetRentalCreateAttempt(database, attempt.ID)
	if err != nil {
		return nil, "", err
	}
	if settled == nil || settled.State != db.RentalAttemptNoAllocation {
		return nil, "typed create rejection release did not persist", nil
	}
	return settled, "", nil
}
