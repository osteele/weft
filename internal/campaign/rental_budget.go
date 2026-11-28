package campaign

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"math/bits"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

const rentalMicrosPerCent int64 = 10_000

// A budget is a financial scope, not permission to duplicate job execution.
// Ordinary bootstrap acceptance remains bound to one exact provider ID.
func rentalBudgetForGroup(group InstanceGroup) (int64, error) {
	id := group.RentalBudgetID
	if id < 0 {
		return 0, fmt.Errorf("rental budget authorization has not been persisted")
	}
	if len(group.Jobs) == 0 {
		return id, nil
	}
	for _, job := range group.Jobs {
		if job == nil || job.RentalBudgetID != id {
			return 0, fmt.Errorf("rental group mixes cumulative budget scopes")
		}
	}
	return id, nil
}

// Shared donors must have one unambiguous payer. Separate scopes download
// independently rather than silently spending another budget's authorization.
func commonRentalBudget(groups []InstanceGroup) (int64, bool) {
	if len(groups) == 0 {
		return 0, true
	}
	id := groups[0].RentalBudgetID
	for _, group := range groups {
		checkedID, err := rentalBudgetForGroup(group)
		if err != nil || checkedID != id {
			return 0, false
		}
	}
	return id, true
}

type rentalCreateTracker struct {
	database            *sql.DB
	budgetID            int64
	launchID            int64
	requestedSpendCents int
	opts                *LaunchOpts
	attempt             *db.RentalCreateAttempt
}

func (t *rentalCreateTracker) reserve(client cloud.Client, offer cloud.Offer, createOpts *cloud.CreateOpts) error {
	if t.budgetID > 0 {
		if err := recoverRentalCreates(context.Background(), t.database, []cloud.Client{client}, t.budgetID); err != nil {
			return err
		}
		if offer.CostPerHour <= 0 || math.IsNaN(offer.CostPerHour) || math.IsInf(offer.CostPerHour, 0) {
			return fmt.Errorf("rental budget %d: provider hourly rate is unknown", t.budgetID)
		}
	}
	rateUSD := offer.CostPerHour
	// Create options can authorize an initial bid above the asking price.
	// Meter at least that authorized ceiling.
	if createOpts != nil && createOpts.MaxBidPrice > rateUSD {
		rateUSD = createOpts.MaxBidPrice
	}
	rate := math.Ceil(rateUSD * 1_000_000)
	if math.IsNaN(rate) || math.IsInf(rate, 0) || rate < 0 || rate >= float64(math.MaxInt64) {
		return fmt.Errorf("provider hourly rate cannot be represented in USD micros")
	}
	label := launchProviderLabel(t.launchID) + "-a" + rand.Text()
	t.attempt = &db.RentalCreateAttempt{
		BudgetID: t.budgetID, LaunchID: t.launchID,
		ReservationKey: label, Label: label, Provider: string(client.Provider()),
		HourlyRateMicros: int64(rate), CreatedAt: time.Now().UTC(),
	}
	var rejectedReservation int64
	for {
		if t.budgetID > 0 {
			balance, err := db.GetRentalBudgetBalance(t.database, t.budgetID)
			if err != nil {
				return fmt.Errorf("load rental budget: %w", err)
			}
			if balance == nil {
				return fmt.Errorf("rental budget %d not found", t.budgetID)
			}
			reservation := balance.AvailableMicros / rentalMicrosPerCent * rentalMicrosPerCent
			if t.requestedSpendCents > 0 && int64(t.requestedSpendCents) <= math.MaxInt64/rentalMicrosPerCent {
				reservation = min(reservation, int64(t.requestedSpendCents)*rentalMicrosPerCent)
			}
			if reservation < rentalMicrosPerCent {
				return fmt.Errorf("%w: budget %d has %d USD micros available for normal admissions", db.ErrRentalBudgetExceeded, t.budgetID, balance.AvailableMicros)
			}
			if rejectedReservation > 0 && reservation >= rejectedReservation {
				return fmt.Errorf("%w: budget %d changed during admission", db.ErrRentalBudgetExceeded, t.budgetID)
			}
			t.attempt.ReservationMicros = reservation
		}
		id, err := db.ReserveRentalCreateAttempt(t.database, t.attempt)
		if err == nil {
			t.attempt.ID = id
			break
		}
		if t.budgetID <= 0 || !errors.Is(err, db.ErrRentalBudgetExceeded) {
			return err
		}
		// Another claimant can consume headroom after the read. Reconsider a
		// strictly smaller cap; this cannot add a provider call or grow an
		// existing reservation, and whole-cent descent bounds contention.
		rejectedReservation = t.attempt.ReservationMicros
	}
	createOpts.Label = label
	if t.budgetID > 0 {
		cents := int(t.attempt.ReservationMicros / rentalMicrosPerCent)
		if err := db.SetLaunchMaxSpendCents(t.database, t.launchID, cents); err != nil {
			return errors.Join(err, t.releaseBeforeDispatch("persist effective instance financial cap failed"))
		}
		launch, err := db.GetLaunch(t.database, t.launchID)
		if err != nil {
			return errors.Join(err, t.releaseBeforeDispatch("effective cap unknown"))
		}
		if launch == nil {
			return errors.Join(fmt.Errorf("effective instance cap missing"), t.releaseBeforeDispatch("effective cap unknown"))
		}
		t.opts.MaxSpendCents = launch.MaxSpendCents
	}
	return nil
}

func (t *rentalCreateTracker) releaseBeforeDispatch(reason string) error {
	if t.attempt == nil {
		return nil
	}
	return db.ReleaseRentalAttemptNoAllocation(t.database, t.attempt.ID, reason)
}

func (t *rentalCreateTracker) dispatched() error {
	if t.attempt == nil {
		return fmt.Errorf("provider create has no durable attempt reservation")
	}
	now := time.Now().UTC()
	if err := db.MarkRentalAttemptDispatched(t.database, t.attempt.ID, now); err != nil {
		return errors.Join(err, t.releaseBeforeDispatch("record dispatch intent failed before provider call"))
	}
	t.attempt.DispatchedAt = now
	return nil
}

func (t *rentalCreateTracker) finish(client cloud.Client, inst *cloud.Instance, createErr error) error {
	if inst != nil && inst.ProviderID != "" {
		if err := db.RecordRentalAttemptAllocation(t.database, t.attempt.ID, inst.ProviderID); err != nil {
			return errors.Join(createErr, fmt.Errorf("retain provider allocation %s: %w", inst.ProviderID, err))
		}
		t.attempt.ProviderInstanceID = inst.ProviderID
		if createErr == nil {
			return nil
		}
		stateErr := db.RecordRentalAttemptUnknown(t.database, t.attempt.ID, createErr.Error())
		cleanupErr := destroyRentalAttempt(context.Background(), t.database, client, t.attempt)
		if cleanupErr != nil {
			stateErr = errors.Join(stateErr, db.RecordRentalAttemptUnknown(t.database, t.attempt.ID, errors.Join(createErr, cleanupErr).Error()))
		}
		return errors.Join(createErr, stateErr, cleanupErr)
	}
	if createErr == nil {
		createErr = fmt.Errorf("%w: provider returned no allocated instance", cloud.ErrProviderRejected)
	}
	if cloud.CreateAllocation(createErr) == cloud.CreateAllocationNone {
		return errors.Join(createErr, db.ReleaseRentalAttemptNoAllocation(t.database, t.attempt.ID, createErr.Error()))
	}
	return errors.Join(createErr, db.RecordRentalAttemptUnknown(t.database, t.attempt.ID, createErr.Error()))
}

func provisionalRentalCharge(attempt *db.RentalCreateAttempt, ended time.Time) (int64, error) {
	started := attempt.DispatchedAt
	if started.IsZero() {
		started = attempt.CreatedAt
	}
	if attempt.HourlyRateMicros <= 0 || started.IsZero() || ended.Before(started) {
		return 0, fmt.Errorf("rental attempt %d has unknown metered exposure", attempt.ID)
	}
	high, low := bits.Mul64(uint64(attempt.HourlyRateMicros), uint64(ended.Sub(started)))
	if high >= uint64(time.Hour) {
		return 0, fmt.Errorf("rental attempt %d metered exposure overflow", attempt.ID)
	}
	micros, remainder := bits.Div64(high, low, uint64(time.Hour))
	if micros > math.MaxInt64 || (micros == math.MaxInt64 && remainder != 0) {
		return 0, fmt.Errorf("rental attempt %d metered exposure overflow", attempt.ID)
	}
	if remainder != 0 {
		micros++
	}
	return int64(micros), nil
}

func populateRentalBudgetSpend(database *sql.DB, params *CheckInstanceParams) {
	launch := params.CI
	if launch.RentalBudgetID <= 0 || launch.EffectiveProviderID() == "" || db.IsTerminalLaunchStatus(launch.Status) {
		return
	}
	attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: launch.ID})
	if err != nil {
		slog.Warn("primary rental metering unavailable", "launch_id", launch.ID, "error", err)
		return
	}
	for _, attempt := range attempts {
		if attempt.Provider != launch.Provider || attempt.ProviderInstanceID != launch.EffectiveProviderID() {
			continue
		}
		if attempt.BudgetID != launch.RentalBudgetID || attempt.ReservationMicros <= 0 {
			slog.Warn("primary rental metering scope inconsistent", "launch_id", launch.ID, "attempt_id", attempt.ID)
			return
		}
		if attempt.State == db.RentalAttemptGone || attempt.State == db.RentalAttemptNoAllocation {
			return
		}
		metered, meterErr := provisionalRentalCharge(attempt, params.Now)
		if meterErr != nil {
			slog.Warn("primary rental metering unknown", "launch_id", launch.ID, "attempt_id", attempt.ID, "error", meterErr)
			return
		}
		params.RentalBudgetReservationMicros = attempt.ReservationMicros
		params.RentalBudgetMeteredMicros = metered
		return
	}
	slog.Warn("primary rental has no exact create-attempt custody", "launch_id", launch.ID, "provider_id", launch.EffectiveProviderID())
}

// Destroy acknowledgement and a fresh, explicit absence are both required.
// A timeout, nil observation, or stopped container does not release exposure.
func destroyRentalAttempt(ctx context.Context, database *sql.DB, client cloud.Client, attempt *db.RentalCreateAttempt) error {
	if attempt.ProviderInstanceID == "" || attempt.Provider != string(client.Provider()) {
		return fmt.Errorf("rental attempt %d has no exact provider identity", attempt.ID)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := client.DestroyInstance(attempt.ProviderInstanceID); err != nil && !errors.Is(err, cloud.ErrInstanceNotFound) {
		return fmt.Errorf("rental attempt %d cleanup status unknown: %w", attempt.ID, err)
	}
	destroyedAt := time.Now().UTC()
	return confirmRentalAttemptGone(ctx, database, client, attempt, destroyedAt)
}

func confirmRentalAttemptGone(ctx context.Context, database *sql.DB, client cloud.Client, attempt *db.RentalCreateAttempt, destroyedAt time.Time) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	observed, err := client.ShowInstance(attempt.ProviderInstanceID)
	if !errors.Is(err, cloud.ErrInstanceNotFound) || observed != nil {
		if err == nil {
			err = fmt.Errorf("provider has not confirmed resource absence")
		} else if errors.Is(err, cloud.ErrInstanceNotFound) && observed != nil {
			err = fmt.Errorf("provider returned an instance together with absence: %w", err)
		}
		return fmt.Errorf("rental attempt %d teardown status unknown: %w", attempt.ID, err)
	}
	observedAt := time.Now().UTC()
	provisional, err := provisionalRentalCharge(attempt, observedAt)
	if err != nil {
		return err
	}
	return db.RecordRentalAttemptGone(database, attempt.ID, destroyedAt, observedAt, provisional)
}

func settlePrimaryRentalTeardown(ctx context.Context, database *sql.DB, client cloud.Client, launch *db.Launch, destroyedAt time.Time) error {
	if launch.RentalBudgetID != 0 && client != nil && launch.Provider != string(client.Provider()) {
		return fmt.Errorf("budgeted launch %d teardown identity is unobserved; reservation retained", launch.ID)
	}
	return SettleRentalTeardown(ctx, database, client, launch.RentalBudgetID, launch.ID, launch.EffectiveProviderID(), destroyedAt)
}

// SettleRentalTeardown settles exact ledger custody after acknowledged destruction
// and a fresh confirmed absence. A zero destroyedAt performs the destroy first;
// unknown identity or absence retains canonical custody and metered exposure.
func SettleRentalTeardown(ctx context.Context, database *sql.DB, client cloud.Client, budgetID, launchID int64, providerID string, destroyedAt time.Time) error {
	identityMissing := client == nil || providerID == ""
	if budgetID != 0 && identityMissing {
		return fmt.Errorf("launch %d teardown identity is unobserved; canonical custody retained", launchID)
	}
	attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{BudgetID: budgetID, LaunchID: launchID})
	if err != nil {
		return err
	}
	if budgetID == 0 && len(attempts) == 0 {
		return nil
	}
	if identityMissing {
		return fmt.Errorf("launch %d teardown identity is unobserved; canonical custody retained", launchID)
	}
	provider := string(client.Provider())
	for _, attempt := range attempts {
		if attempt.BudgetID != budgetID || attempt.Provider != provider || attempt.ProviderInstanceID != providerID {
			continue
		}
		if attempt.State == db.RentalAttemptGone {
			return nil
		}
		if destroyedAt.IsZero() {
			err = destroyRentalAttempt(ctx, database, client, attempt)
		} else {
			err = confirmRentalAttemptGone(ctx, database, client, attempt, destroyedAt)
		}
		if err != nil {
			return errors.Join(err, db.RecordRentalAttemptUnknown(database, attempt.ID, err.Error()))
		}
		return nil
	}
	return fmt.Errorf("budgeted launch %d has no exact create-attempt custody; reservation retained", launchID)
}

// recoverRentalCreates only uses positive exact-label matches. An empty or
// failed inventory lookup leaves the reservation intact and does not forbid
// another attempt whose full exposure fits the remaining admission budget.
func recoverRentalCreates(ctx context.Context, database *sql.DB, clients []cloud.Client, budgetID int64) error {
	attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{BudgetID: budgetID})
	if err != nil {
		return err
	}
	for _, client := range clients {
		if err := ctx.Err(); err != nil {
			return err
		}
		var inventory []cloud.Instance
		loadedInventory := false
		for _, attempt := range attempts {
			if attempt.Provider != string(client.Provider()) || attempt.State == db.RentalAttemptGone {
				continue
			}
			launch, err := db.GetLaunch(database, attempt.LaunchID)
			if err != nil {
				return err
			}
			if launch == nil {
				return fmt.Errorf("rental attempt %d owning launch is unobserved", attempt.ID)
			}
			abandoned := attempt.State == db.RentalAttemptUnknown || attempt.State == db.RentalAttemptNoAllocation || launch.IsTerminal()
			if attempt.ProviderInstanceID == "" {
				if !loadedInventory {
					if err := ctx.Err(); err != nil {
						return err
					}
					inventory, err = listInstancesForOrphanSweep(ctx, client)
					loadedInventory = true
					if err != nil {
						slog.Warn("rental create recovery status unknown", "provider", client.Provider(), "error", err)
					}
				}
				var matched *cloud.Instance
				for i := range inventory {
					if inventory[i].Label != attempt.Label {
						continue
					}
					if matched != nil && matched.ProviderID != inventory[i].ProviderID {
						return fmt.Errorf("rental attempt %d has ambiguous multiple provider allocations; no new admission permitted", attempt.ID)
					}
					matched = &inventory[i]
				}
				if matched == nil {
					continue
				}
				if err := db.RecordRentalAttemptAllocation(database, attempt.ID, matched.ProviderID); err != nil {
					return err
				}
				attempt.ProviderInstanceID = matched.ProviderID
			}
			if launch.EffectiveProviderID() != "" && launch.EffectiveProviderID() != attempt.ProviderInstanceID {
				abandoned = true
			}
			if !abandoned {
				continue
			}
			if err := destroyRentalAttempt(ctx, database, client, attempt); err != nil {
				slog.Warn("rental attempt exposure retained", "attempt_id", attempt.ID, "error", err)
				if recordErr := db.RecordRentalAttemptUnknown(database, attempt.ID, err.Error()); recordErr != nil {
					return recordErr
				}
			}
		}
	}
	return nil
}

// ReconcileRentalBudgets refreshes resource evidence and actual provider billing.
// Billing failure preserves the conservative provisional charge. This is not an
// invoice gate on each create retry: admission reads the durable current ledger.
func ReconcileRentalBudgets(ctx context.Context, database *sql.DB, clients []cloud.Client, budgetID int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := recoverRentalCreates(ctx, database, clients, budgetID); err != nil {
		return err
	}
	attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{BudgetID: budgetID})
	if err != nil {
		return err
	}
	var diagnostics []error
	var missingProviders map[string]struct{}
	for _, attempt := range attempts {
		if attempt.BudgetID <= 0 || attempt.State == db.RentalAttemptNoAllocation || (attempt.State == db.RentalAttemptGone && attempt.ActualFinal) || clientForProvider(clients, cloud.Provider(attempt.Provider)) != nil {
			continue
		}
		if _, reported := missingProviders[attempt.Provider]; reported {
			continue
		}
		if missingProviders == nil {
			missingProviders = make(map[string]struct{})
		}
		missingProviders[attempt.Provider] = struct{}{}
		diagnostics = append(diagnostics, fmt.Errorf("%s client unavailable; resource and billing status unknown", attempt.Provider))
	}
	for _, client := range clients {
		var ids []string
		var since time.Time
		for _, attempt := range attempts {
			if attempt.BudgetID <= 0 || attempt.Provider != string(client.Provider()) || attempt.State != db.RentalAttemptGone || attempt.ProviderInstanceID == "" || attempt.ActualFinal {
				continue
			}
			ids = append(ids, attempt.ProviderInstanceID)
			if since.IsZero() || attempt.CreatedAt.Before(since) {
				since = attempt.CreatedAt
			}
		}
		if len(ids) == 0 {
			continue
		}
		billingClient, ok := client.(cloud.BillingClient)
		if !ok {
			diagnostics = append(diagnostics, fmt.Errorf("%s does not provide versioned instance billing; provisional exposure retained", client.Provider()))
			continue
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		bills, err := billingClient.GetInstanceBilling(ctx, ids, since)
		if err != nil {
			diagnostics = append(diagnostics, fmt.Errorf("%s billing status unknown: %w", client.Provider(), err))
			continue
		}
		for _, attempt := range attempts {
			if attempt.BudgetID <= 0 || attempt.Provider != string(client.Provider()) || attempt.State != db.RentalAttemptGone || attempt.ProviderInstanceID == "" || attempt.ActualFinal {
				continue
			}
			bill, reported := bills[attempt.ProviderInstanceID]
			if !reported {
				diagnostics = append(diagnostics, fmt.Errorf("%s instance %s charges not yet reported; provisional exposure retained", client.Provider(), attempt.ProviderInstanceID))
				continue
			}
			if bill.ProviderInstanceID != attempt.ProviderInstanceID {
				diagnostics = append(diagnostics, fmt.Errorf("%s billing instance identity mismatch", client.Provider()))
				continue
			}
			if err := db.SetRentalAttemptActualBilling(database, attempt.ID, bill.TotalMicros, bill.Source, bill.ObservedAt, bill.Final); err != nil {
				diagnostics = append(diagnostics, err)
			}
		}
	}
	return errors.Join(diagnostics...)
}

func bindRequestedRentalBudget(database *sql.DB, groups []InstanceGroup, opts *LaunchOpts) error {
	if opts.BudgetTargetMicros == 0 {
		return nil
	}
	var ids []int64
	seen := make(map[int64]bool)
	for _, group := range groups {
		for _, job := range group.Jobs {
			if job == nil {
				return fmt.Errorf("rental budget cannot bind an unobserved job")
			}
			if !seen[job.ID] {
				ids = append(ids, job.ID)
				seen[job.ID] = true
			}
		}
	}
	budget, err := db.CreateOrReuseRentalBudget(database, ids, opts.BudgetTargetMicros, opts.BillingSlopMicros)
	if err != nil {
		return err
	}
	for i := range groups {
		groups[i].RentalBudgetID = budget.ID
		for _, job := range groups[i].Jobs {
			job.RentalBudgetID = budget.ID
		}
	}
	opts.BudgetTargetMicros = 0
	return nil
}

func donorFitsRentalBudget(database *sql.DB, budgetID int64, opts LaunchOpts) (bool, error) {
	if budgetID == 0 {
		return true, nil
	}
	balance, err := db.GetRentalBudgetBalance(database, budgetID)
	if err != nil {
		return false, err
	}
	if balance == nil {
		return false, fmt.Errorf("rental budget %d not found", budgetID)
	}
	workerReservation := balance.AvailableMicros
	if opts.MaxSpendCents > 0 && int64(opts.MaxSpendCents) <= math.MaxInt64/rentalMicrosPerCent {
		workerReservation = int64(opts.MaxSpendCents) * rentalMicrosPerCent
	}
	// A cache optimization must leave room for at least one useful worker.
	// Otherwise every worker would fail admission while the donor held the
	// entire authorization, causing paid cache-only retries without progress.
	return workerReservation > 0 && workerReservation <= balance.AvailableMicros/2, nil
}
