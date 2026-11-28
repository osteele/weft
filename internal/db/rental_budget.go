package db

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/bits"
	"sort"
	"strings"
	"time"
)

var ErrRentalBudgetExceeded = errors.New("rental budget exceeded")
var ErrRentalBudgetConflict = errors.New("rental budget conflicts with existing scope or authorization")
var ErrRentalAttemptResourceConflict = errors.New("provider resource conflicts with an existing rental-attempt attribution")

const (
	RentalAttemptReserved     = "reserved"
	RentalAttemptUnknown      = "unknown"
	RentalAttemptAllocated    = "allocated"
	RentalAttemptNoAllocation = "confirmed_no_allocation"
	RentalAttemptGone         = "gone"
)

type RentalBudget struct {
	ID, TargetMicros, BillingSlopMicros int64
	CreatedAt                           time.Time
}
type RentalBudgetBalance struct {
	RentalBudget
	ReservedMicros, ProvisionalMicros, ActualMicros, AdmissionUsedMicros, BillingCorrectionMicros, ExposureMicros, AvailableMicros int64
}
type RentalCreateAttempt struct {
	ID, BudgetID, LaunchID                                                          int64
	ReservationKey, Provider, Label, ProviderInstanceID, State, LastError           string
	ReservationMicros, HourlyRateMicros                                             int64
	CreatedAt, DispatchedAt, DestroySucceededAt, AbsentObservedAt, ActualObservedAt time.Time
	ProvisionalMicros, ActualMicros                                                 *int64
	ActualSource                                                                    string
	ActualFinal                                                                     bool
}
type RentalCreateAttemptFilter struct {
	BudgetID, LaunchID int64
	Provider, State    string
}
type RentalBudgetSnapshot struct {
	Balance  *RentalBudgetBalance
	JobIDs   []int64
	Attempts []*RentalCreateAttempt
}

func CreateOrReuseRentalBudget(database *sql.DB, jobIDs []int64, targetMicros, slopMicros int64) (*RentalBudget, error) {
	if targetMicros <= 0 || slopMicros < 0 || targetMicros > math.MaxInt64-slopMicros || len(jobIDs) == 0 {
		return nil, fmt.Errorf("invalid rental budget scope")
	}
	ids := append([]int64(nil), jobIDs...)
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for i, id := range ids {
		if id <= 0 || (i > 0 && ids[i-1] == id) {
			return nil, fmt.Errorf("invalid or duplicate job id %d", id)
		}
	}
	return RetryOnDatabaseLockedValue(context.Background(), "create or reuse rental budget", func() (*RentalBudget, error) {
		return createOrReuseRentalBudgetOnce(database, ids, targetMicros, slopMicros)
	})
}

func createOrReuseRentalBudgetOnce(database *sql.DB, ids []int64, targetMicros, slopMicros int64) (*RentalBudget, error) {
	tx, err := database.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var existing sql.NullInt64
	unbound := false
	for _, id := range ids {
		var bid sql.NullInt64
		if err = tx.QueryRow(`SELECT rental_budget_id FROM jobs WHERE id=?`, id).Scan(&bid); err != nil {
			return nil, err
		}
		if bid.Valid {
			if existing.Valid && existing.Int64 != bid.Int64 {
				return nil, ErrRentalBudgetConflict
			}
			existing = bid
		} else {
			unbound = true
		}
	}
	if existing.Valid && unbound {
		return nil, ErrRentalBudgetConflict
	}
	var b RentalBudget
	if existing.Valid {
		err = tx.QueryRow(`SELECT id,target_micros,billing_slop_micros,created_at FROM rental_budgets WHERE id=?`, existing.Int64).Scan(&b.ID, &b.TargetMicros, &b.BillingSlopMicros, &b.CreatedAt)
		if err != nil {
			return nil, err
		}
		if b.TargetMicros != targetMicros || b.BillingSlopMicros != slopMicros {
			return nil, ErrRentalBudgetConflict
		}
	} else {
		now := time.Now().UTC()
		res, e := tx.Exec(`INSERT INTO rental_budgets(target_micros,billing_slop_micros,created_at) VALUES(?,?,?)`, targetMicros, slopMicros, now)
		if e != nil {
			return nil, e
		}
		b.ID, _ = res.LastInsertId()
		b.TargetMicros, b.BillingSlopMicros, b.CreatedAt = targetMicros, slopMicros, now
	}
	for _, id := range ids {
		var incompatible int
		if err = tx.QueryRow(`SELECT EXISTS(
			SELECT 1 FROM job_open_attempts jo
			JOIN authoritative_job_attempts ja ON ja.id=jo.attempt_id
			JOIN launches l ON l.id=ja.launch_id
			WHERE jo.job_id=? AND ja.end_time IS NULL AND ja.abandoned_at IS NULL
			  AND ja.launch_id IS NOT NULL
			  AND COALESCE(l.rental_budget_id,0) != ?
		)`, id, b.ID).Scan(&incompatible); err != nil {
			return nil, err
		}
		if incompatible != 0 {
			return nil, ErrRentalBudgetConflict
		}
	}
	for _, id := range ids {
		res, e := tx.Exec(`UPDATE jobs SET rental_budget_id=? WHERE id=? AND rental_budget_id IS NULL`, b.ID, id)
		if e != nil {
			return nil, e
		}
		n, e := res.RowsAffected()
		if e != nil {
			return nil, e
		}
		if n == 0 {
			var bid sql.NullInt64
			if e = tx.QueryRow(`SELECT rental_budget_id FROM jobs WHERE id=?`, id).Scan(&bid); e != nil {
				return nil, e
			}
			if !bid.Valid || bid.Int64 != b.ID {
				return nil, ErrRentalBudgetConflict
			}
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return &b, nil
}
func scanRentalBudget(row *sql.Row) (*RentalBudget, error) {
	var b RentalBudget
	err := row.Scan(&b.ID, &b.TargetMicros, &b.BillingSlopMicros, &b.CreatedAt)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return &b, err
}
func GetRentalBudget(database *sql.DB, id int64) (*RentalBudget, error) {
	return scanRentalBudget(database.QueryRow(`SELECT id,target_micros,billing_slop_micros,created_at FROM rental_budgets WHERE id=?`, id))
}
func ListRentalBudgets(database *sql.DB) ([]*RentalBudget, error) {
	rows, err := database.Query(`SELECT id,target_micros,billing_slop_micros,created_at FROM rental_budgets ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*RentalBudget{}
	for rows.Next() {
		var b RentalBudget
		if err = rows.Scan(&b.ID, &b.TargetMicros, &b.BillingSlopMicros, &b.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, &b)
	}
	return out, rows.Err()
}

// rentalBalanceQueryer is satisfied by *sql.DB, *sql.Conn and *sql.Tx.
type rentalBalanceQueryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func rentalBalance(ctx context.Context, queryer rentalBalanceQueryer, id int64) (*RentalBudgetBalance, error) {
	b, err := scanRentalBudget(queryer.QueryRowContext(ctx, `SELECT id,target_micros,billing_slop_micros,created_at FROM rental_budgets WHERE id=?`, id))
	if err != nil || b == nil {
		return nil, err
	}
	out := &RentalBudgetBalance{RentalBudget: *b}
	rows, err := queryer.QueryContext(ctx, `SELECT state,reservation_micros,provisional_micros,actual_micros,actual_final FROM rental_create_attempts WHERE budget_id=?`, id)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var state string
		var reservation int64
		var provisional, actual sql.NullInt64
		var final bool
		if err = rows.Scan(&state, &reservation, &provisional, &actual, &final); err != nil {
			return nil, err
		}
		if state == RentalAttemptNoAllocation {
			continue
		}
		if state == RentalAttemptReserved || state == RentalAttemptUnknown || state == RentalAttemptAllocated {
			for _, total := range []*int64{&out.ReservedMicros, &out.AdmissionUsedMicros, &out.ExposureMicros} {
				if err = addRentalMicros(total, reservation); err != nil {
					return nil, err
				}
			}
			continue
		}
		if state == RentalAttemptGone && !provisional.Valid && !actual.Valid {
			return nil, fmt.Errorf("gone rental attempt %d has neither provisional nor actual billing", id)
		}
		if provisional.Valid {
			p := provisional.Int64
			if err = addRentalMicros(&out.ProvisionalMicros, p); err != nil {
				return nil, err
			}
			admission := p
			effective := p
			if actual.Valid {
				if err = addSignedRentalMicros(&out.ActualMicros, actual.Int64); err != nil {
					return nil, err
				}
				if actual.Int64 > p {
					if err = addRentalMicros(&out.BillingCorrectionMicros, actual.Int64-p); err != nil {
						return nil, err
					}
				}
				if final {
					admission = min(p, max(actual.Int64, 0))
					effective = max(actual.Int64, 0)
				} else if actual.Int64 > effective {
					effective = actual.Int64
				}
			}
			if err = addRentalMicros(&out.AdmissionUsedMicros, admission); err != nil {
				return nil, err
			}
			if err = addRentalMicros(&out.ExposureMicros, effective); err != nil {
				return nil, err
			}
		} else if actual.Valid {
			if err = addSignedRentalMicros(&out.ActualMicros, actual.Int64); err != nil {
				return nil, err
			}
			conservative := max(actual.Int64, 0)
			if err = addRentalMicros(&out.AdmissionUsedMicros, conservative); err != nil {
				return nil, err
			}
			if err = addRentalMicros(&out.ExposureMicros, conservative); err != nil {
				return nil, err
			}
		}
	}
	if err = rows.Err(); err != nil {
		return nil, err
	}
	availableTarget := int64(0)
	if out.AdmissionUsedMicros < out.TargetMicros {
		availableTarget = out.TargetMicros - out.AdmissionUsedMicros
	}
	totalCap := out.TargetMicros + out.BillingSlopMicros
	availableTotal := int64(0)
	if out.ExposureMicros < totalCap {
		availableTotal = totalCap - out.ExposureMicros
	}
	out.AvailableMicros = availableTarget
	if availableTotal < out.AvailableMicros {
		out.AvailableMicros = availableTotal
	}
	if out.BillingCorrectionMicros > out.BillingSlopMicros {
		out.AvailableMicros = 0
	}
	return out, nil
}

func addRentalMicros(total *int64, amount int64) error {
	if amount < 0 || *total > math.MaxInt64-amount {
		return fmt.Errorf("rental budget accounting overflow")
	}
	*total += amount
	return nil
}
func addSignedRentalMicros(total *int64, amount int64) error {
	if (amount > 0 && *total > math.MaxInt64-amount) || (amount < 0 && *total < math.MinInt64-amount) {
		return fmt.Errorf("rental billing total overflow")
	}
	*total += amount
	return nil
}
func GetRentalBudgetBalance(database *sql.DB, id int64) (*RentalBudgetBalance, error) {
	return rentalBalance(context.Background(), database, id)
}
func GetRentalBudgetSnapshot(database *sql.DB, id int64) (*RentalBudgetSnapshot, error) {
	ctx := context.Background()
	tx, err := database.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	balance, err := rentalBalance(ctx, tx, id)
	if err != nil {
		return nil, err
	}
	if balance == nil {
		return nil, nil
	}
	rows, err := tx.Query(`SELECT id FROM jobs WHERE rental_budget_id=? ORDER BY id`, id)
	if err != nil {
		return nil, err
	}
	jobIDs := make([]int64, 0)
	for rows.Next() {
		var jobID int64
		if err = rows.Scan(&jobID); err != nil {
			rows.Close()
			return nil, err
		}
		jobIDs = append(jobIDs, jobID)
	}
	if err = rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	if err = rows.Close(); err != nil {
		return nil, err
	}
	attempts, err := listRentalCreateAttempts(tx, RentalCreateAttemptFilter{BudgetID: id})
	if err != nil {
		return nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return &RentalBudgetSnapshot{Balance: balance, JobIDs: jobIDs, Attempts: attempts}, nil
}

const attemptColumns = `id,budget_id,launch_id,reservation_key,provider,label,provider_instance_id,reservation_micros,hourly_rate_micros,created_at,dispatched_at,destroy_succeeded_at,absent_observed_at,provisional_micros,actual_micros,actual_source,actual_observed_at,actual_final,last_error,state`

func scanRentalAttempt(s interface{ Scan(...any) error }) (*RentalCreateAttempt, error) {
	var a RentalCreateAttempt
	var budget sql.NullInt64
	var key, provider, label, instance, state, source, last sql.NullString
	var created, dispatched, destroyed, absent, observed sql.NullTime
	var provisional, actual sql.NullInt64
	err := s.Scan(&a.ID, &budget, &a.LaunchID, &key, &provider, &label, &instance, &a.ReservationMicros, &a.HourlyRateMicros, &created, &dispatched, &destroyed, &absent, &provisional, &actual, &source, &observed, &a.ActualFinal, &last, &state)
	if err != nil {
		return nil, err
	}
	if budget.Valid {
		a.BudgetID = budget.Int64
	}
	a.ReservationKey, a.Provider, a.Label, a.ProviderInstanceID = key.String, provider.String, label.String, instance.String
	a.State, a.ActualSource, a.LastError = state.String, source.String, last.String
	a.CreatedAt, a.DispatchedAt, a.DestroySucceededAt = created.Time, dispatched.Time, destroyed.Time
	a.AbsentObservedAt, a.ActualObservedAt = absent.Time, observed.Time
	if provisional.Valid {
		a.ProvisionalMicros = &provisional.Int64
	}
	if actual.Valid {
		a.ActualMicros = &actual.Int64
	}
	return &a, nil
}
func ReserveRentalCreateAttempt(database *sql.DB, a *RentalCreateAttempt) (int64, error) {
	if a == nil || a.ReservationKey == "" || a.Label == "" || a.LaunchID <= 0 || a.ReservationMicros < 0 || a.HourlyRateMicros < 0 {
		return 0, fmt.Errorf("invalid rental create attempt")
	}
	return RetryOnDatabaseLockedValue(context.Background(), "reserve rental create attempt", func() (int64, error) {
		return reserveRentalCreateAttemptOnce(database, a)
	})
}

func reserveRentalCreateAttemptOnce(database *sql.DB, a *RentalCreateAttempt) (int64, error) {
	tx, err := database.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var launchBudget sql.NullInt64
	var launchStatus string
	if err = tx.QueryRow(`SELECT rental_budget_id, status FROM launches WHERE id=?`, a.LaunchID).Scan(&launchBudget, &launchStatus); err != nil {
		return 0, err
	}
	launchBudgetID := int64(0)
	if launchBudget.Valid {
		launchBudgetID = launchBudget.Int64
	}
	if launchBudgetID != a.BudgetID {
		return 0, ErrRentalBudgetConflict
	}
	if id, err := attemptByKey(tx, a); err != nil || id > 0 {
		return id, err
	}
	// A terminal launch with no create attempt may have been settled as
	// never dispatched, which holds only while no attempt exists; a first
	// reservation now would let a create escape that settlement. (The
	// settlement in turn refuses once any attempt exists.)
	if IsTerminalLaunchStatus(launchStatus) {
		var attempted bool
		if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM rental_create_attempts WHERE launch_id=?)`, a.LaunchID).Scan(&attempted); err != nil {
			return 0, err
		}
		if !attempted {
			return 0, ErrLaunchTerminal
		}
	}
	if a.BudgetID > 0 {
		bal, err := rentalBalance(context.Background(), tx, a.BudgetID)
		if err != nil {
			return 0, err
		}
		if bal == nil {
			return 0, fmt.Errorf("rental budget %d not found", a.BudgetID)
		}
		if a.ReservationMicros > bal.TargetMicros || bal.AdmissionUsedMicros > bal.TargetMicros-a.ReservationMicros ||
			a.ReservationMicros > bal.TargetMicros+bal.BillingSlopMicros ||
			bal.ExposureMicros > bal.TargetMicros+bal.BillingSlopMicros-a.ReservationMicros ||
			bal.BillingCorrectionMicros > bal.BillingSlopMicros {
			return 0, ErrRentalBudgetExceeded
		}
	}
	if a.CreatedAt.IsZero() {
		a.CreatedAt = time.Now().UTC()
	} else {
		a.CreatedAt = a.CreatedAt.UTC()
	}
	a.DispatchedAt = a.DispatchedAt.UTC()
	if a.State == "" {
		a.State = RentalAttemptReserved
	}
	res, err := tx.Exec(`INSERT INTO rental_create_attempts(budget_id,launch_id,reservation_key,provider,label,provider_instance_id,reservation_micros,hourly_rate_micros,created_at,dispatched_at,state,last_error) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)`,
		nullZero(a.BudgetID), a.LaunchID, a.ReservationKey, a.Provider, a.Label, nullEmpty(a.ProviderInstanceID),
		a.ReservationMicros, a.HourlyRateMicros, a.CreatedAt, nullTime(a.DispatchedAt), a.State, nullEmpty(a.LastError))
	if err != nil {
		return 0, err
	}
	id, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	return id, nil
}
func attemptByKey(tx *sql.Tx, a *RentalCreateAttempt) (int64, error) {
	var id, budget, launch, reservation, rate int64
	var provider, label string
	err := tx.QueryRow(`SELECT id,COALESCE(budget_id,0),launch_id,provider,label,reservation_micros,hourly_rate_micros FROM rental_create_attempts WHERE reservation_key=?`, a.ReservationKey).Scan(&id, &budget, &launch, &provider, &label, &reservation, &rate)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	if budget != a.BudgetID || launch != a.LaunchID || provider != a.Provider || label != a.Label || reservation != a.ReservationMicros || rate != a.HourlyRateMicros {
		return 0, fmt.Errorf("reservation key payload mismatch")
	}
	return id, nil
}
func nullZero(v int64) any {
	if v == 0 {
		return nil
	}
	return v
}
func nullEmpty(v string) any {
	if v == "" {
		return nil
	}
	return v
}
func nullTime(v time.Time) any {
	if v.IsZero() {
		return nil
	}
	return v
}
func GetRentalCreateAttempt(database *sql.DB, id int64) (*RentalCreateAttempt, error) {
	return scanRentalAttempt(database.QueryRow(`SELECT `+attemptColumns+` FROM rental_create_attempts WHERE id=?`, id))
}

// RaiseRentalAttemptHourlyRate durably binds the conservative maximum rate for
// this exact budgeted launch allocation before a provider bid mutation. It
// never changes the finite reservation or lowers a previously recorded rate.
func RaiseRentalAttemptHourlyRate(database *sql.DB, budgetID, launchID int64, provider, providerID string, hourlyRateMicros int64, now time.Time) error {
	if budgetID <= 0 || launchID <= 0 || strings.TrimSpace(provider) == "" || strings.TrimSpace(providerID) == "" || hourlyRateMicros <= 0 || now.IsZero() {
		return fmt.Errorf("invalid rental bid rate authorization")
	}
	now = now.UTC()
	return RetryOnDatabaseLocked(context.Background(), "raise rental attempt hourly rate", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		var launchBudget sql.NullInt64
		var launchProvider, launchProviderID string
		if err = tx.QueryRow(`SELECT rental_budget_id,provider,COALESCE(provider_instance_id,'') FROM launches WHERE id=?`, launchID).Scan(&launchBudget, &launchProvider, &launchProviderID); err != nil {
			return err
		}
		if !launchBudget.Valid || launchBudget.Int64 != budgetID || launchProvider != provider || launchProviderID != providerID {
			return ErrRentalBudgetConflict
		}
		var attempt RentalCreateAttempt
		var dispatched sql.NullTime
		err = tx.QueryRow(`SELECT id,reservation_micros,hourly_rate_micros,dispatched_at,state,provider_instance_id FROM rental_create_attempts WHERE budget_id=? AND launch_id=? AND provider=? AND provider_instance_id=?`, budgetID, launchID, provider, providerID).Scan(&attempt.ID, &attempt.ReservationMicros, &attempt.HourlyRateMicros, &dispatched, &attempt.State, &attempt.ProviderInstanceID)
		if err != nil {
			return err
		}
		if attempt.State != RentalAttemptAllocated || !dispatched.Valid || attempt.ReservationMicros <= 0 || attempt.HourlyRateMicros <= 0 {
			return ErrRentalBudgetConflict
		}
		elapsed := now.Sub(dispatched.Time)
		if elapsed < 0 {
			return fmt.Errorf("rental bid rate observation precedes dispatch")
		}
		rateCeiling := max(hourlyRateMicros, attempt.HourlyRateMicros)
		high, low := bits.Mul64(uint64(rateCeiling), uint64(elapsed))
		if high >= uint64(time.Hour) {
			return fmt.Errorf("raised rental rate exposure overflow")
		}
		micros, remainder := bits.Div64(high, low, uint64(time.Hour))
		reservation := uint64(attempt.ReservationMicros)
		if micros > reservation || (micros == reservation && remainder != 0) {
			return ErrRentalBudgetExceeded
		}
		if hourlyRateMicros > attempt.HourlyRateMicros {
			result, err := tx.Exec(`UPDATE rental_create_attempts SET hourly_rate_micros=? WHERE id=? AND state='allocated' AND provider_instance_id=? AND hourly_rate_micros<?`, hourlyRateMicros, attempt.ID, providerID, hourlyRateMicros)
			if err != nil {
				return err
			}
			changed, err := result.RowsAffected()
			if err != nil {
				return err
			}
			if changed != 1 {
				return ErrRentalBudgetConflict
			}
		}
		return tx.Commit()
	})
}

// FindRentalCreateAttemptForProviderInstance matches a current provider observation
// by resource ID or exact label, rejecting conflicting custody rather than choosing.
func FindRentalCreateAttemptForProviderInstance(database *sql.DB, provider, providerID, label string) (*RentalCreateAttempt, error) {
	rows, err := database.Query(`SELECT `+attemptColumns+` FROM rental_create_attempts WHERE provider=? AND (provider_instance_id=NULLIF(?, '') OR label=?) LIMIT 2`, provider, providerID, label)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	if !rows.Next() {
		return nil, rows.Err()
	}
	attempt, err := scanRentalAttempt(rows)
	if err != nil {
		return nil, err
	}
	if rows.Next() || (attempt.ProviderInstanceID != "" && attempt.ProviderInstanceID != providerID) {
		return nil, ErrRentalAttemptResourceConflict
	}
	return attempt, rows.Err()
}
func ListRentalCreateAttempts(database *sql.DB, f RentalCreateAttemptFilter) ([]*RentalCreateAttempt, error) {
	return listRentalCreateAttempts(database, f)
}

func listRentalCreateAttempts(queryer interface {
	Query(query string, args ...any) (*sql.Rows, error)
}, f RentalCreateAttemptFilter) ([]*RentalCreateAttempt, error) {
	q := `SELECT ` + attemptColumns + ` FROM rental_create_attempts WHERE (?=0 OR budget_id=?) AND (?=0 OR launch_id=?) AND (?='' OR provider=?) AND (?='' OR state=?) ORDER BY id`
	rows, err := queryer.Query(q, f.BudgetID, f.BudgetID, f.LaunchID, f.LaunchID, f.Provider, f.Provider, f.State, f.State)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make([]*RentalCreateAttempt, 0)
	for rows.Next() {
		a, err := scanRentalAttempt(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, a)
	}
	return out, rows.Err()
}
func updateAttempt(database *sql.DB, id int64, query string, args ...any) error {
	updateArgs := make([]any, len(args)+1)
	copy(updateArgs, args)
	updateArgs[len(args)] = id
	return RetryOnDatabaseLocked(context.Background(), "update rental create attempt", func() error {
		res, err := database.Exec(query, updateArgs...)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err == nil && n == 0 {
			return sql.ErrNoRows
		}
		return err
	})
}
func MarkRentalAttemptDispatched(database *sql.DB, attemptID int64, dispatchedAt time.Time) error {
	if attemptID <= 0 || dispatchedAt.IsZero() || dispatchedAt.Unix() <= 0 {
		return fmt.Errorf("attempt id and positive dispatch timestamp required")
	}
	dispatchedAt = dispatchedAt.UTC()
	err := updateAttempt(database, attemptID, `UPDATE rental_create_attempts SET dispatched_at=? WHERE state='reserved' AND created_at<=? AND (dispatched_at IS NULL OR dispatched_at<=?) AND id=?`, dispatchedAt, dispatchedAt, dispatchedAt)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var state string
	var existing sql.NullTime
	if err = database.QueryRow(`SELECT state,dispatched_at FROM rental_create_attempts WHERE id=?`, attemptID).Scan(&state, &existing); err != nil {
		return err
	}
	if state == RentalAttemptReserved && existing.Valid && existing.Time.Equal(dispatchedAt) {
		return nil
	}
	return sql.ErrNoRows
}

// RecordRentalAttemptAllocation records positive allocation evidence, restoring
// the original reservation when it contradicts an earlier no-allocation result.
func RecordRentalAttemptAllocation(database *sql.DB, id int64, providerID string) error {
	if strings.TrimSpace(providerID) == "" {
		return fmt.Errorf("empty provider instance id")
	}
	return RetryOnDatabaseLocked(context.Background(), "record rental attempt allocation", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		var provider string
		var existingID sql.NullString
		if err = tx.QueryRow(`SELECT provider,provider_instance_id FROM rental_create_attempts WHERE id=?`, id).Scan(&provider, &existingID); err != nil {
			return err
		}
		if existingID.Valid {
			if existingID.String == providerID {
				return nil
			}
			return ErrRentalAttemptResourceConflict
		}
		var owner int64
		err = tx.QueryRow(`SELECT id FROM rental_create_attempts WHERE provider=? AND provider_instance_id=?`, provider, providerID).Scan(&owner)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		if err == nil && owner != id {
			return ErrRentalAttemptResourceConflict
		}
		res, err := tx.Exec(`UPDATE rental_create_attempts SET provider_instance_id=?,state='allocated' WHERE id=? AND state IN ('reserved','unknown','allocated','confirmed_no_allocation')`, providerID, id)
		if err != nil {
			return err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return sql.ErrNoRows
		}
		return tx.Commit()
	})
}
func RecordRentalAttemptUnknown(database *sql.DB, id int64, detail string) error {
	return updateAttempt(database, id, `UPDATE rental_create_attempts SET state='unknown',last_error=? WHERE id=? AND state IN ('reserved','unknown','allocated')`, detail)
}

func ReleaseRentalAttemptNoAllocation(database *sql.DB, id int64, reason string) error {
	if strings.TrimSpace(reason) == "" {
		return fmt.Errorf("no-allocation evidence required")
	}
	return updateAttempt(database, id, `UPDATE rental_create_attempts SET state='confirmed_no_allocation',last_error=? WHERE id=? AND provider_instance_id IS NULL AND state IN ('reserved','unknown')`, reason)
}

func RecordRentalAttemptGone(database *sql.DB, id int64, destroyed, absent time.Time, provisional int64) error {
	// The caller observes absence after destroy returns; both observations
	// can share one wall-clock tick.
	if destroyed.IsZero() || absent.IsZero() || absent.Before(destroyed) || provisional < 0 {
		return fmt.Errorf("positive teardown and subsequent absence evidence required")
	}
	destroyed, absent = destroyed.UTC(), absent.UTC()
	err := updateAttempt(database, id, `UPDATE rental_create_attempts SET state='gone',destroy_succeeded_at=?,absent_observed_at=?,provisional_micros=? WHERE state IN ('allocated','unknown') AND provider_instance_id IS NOT NULL AND absent_observed_at IS NULL AND id=?`, destroyed, absent, provisional)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	var state string
	var gotDestroyed, gotAbsent sql.NullTime
	var gotProvisional sql.NullInt64
	if err = database.QueryRow(`SELECT state,destroy_succeeded_at,absent_observed_at,provisional_micros FROM rental_create_attempts WHERE id=?`, id).Scan(&state, &gotDestroyed, &gotAbsent, &gotProvisional); err != nil {
		return err
	}
	if state == RentalAttemptGone && gotDestroyed.Valid && gotAbsent.Valid && gotProvisional.Valid {
		return nil
	}
	return sql.ErrNoRows
}
func SetRentalAttemptActualBilling(database *sql.DB, id, actual int64, source string, observed time.Time, final bool) error {
	if strings.TrimSpace(source) == "" || observed.IsZero() {
		return fmt.Errorf("invalid actual billing evidence")
	}
	observed = observed.UTC()
	return updateAttempt(database, id, `UPDATE rental_create_attempts SET actual_micros=?,actual_source=?,actual_observed_at=?,actual_final=MAX(actual_final,?) WHERE state='gone' AND (actual_observed_at IS NULL OR actual_observed_at<=?) AND (actual_final=0 OR ?=1) AND id=?`, actual, source, observed, final, observed, final)
}

// PendingRentalBudgetFingerprint covers admission headroom for queued work.
// Repeated billing observations with the same headroom do not wake dispatch.
//
// Its rental_budget_id IS NOT NULL predicate lets the planner drive the
// candidate scan from the partial jobs_rental_budget_id_idx, so only
// budget-bound jobs reach job_status evaluation. Every statement, including
// each budget's balance read, runs under ctx. Any failure returns an error,
// never a fingerprint of the budgets read so far.
func PendingRentalBudgetFingerprint(ctx context.Context, database *sql.DB) ([32]byte, error) {
	var fingerprint [32]byte
	rows, err := database.QueryContext(ctx, `SELECT DISTINCT rental_budget_id FROM job_status
		WHERE rental_budget_id IS NOT NULL AND COALESCE(pending_status, status) IN (?, ?)
		ORDER BY rental_budget_id`, StatusQueued, StatusPendingPlacement)
	if err != nil {
		return fingerprint, withContextCause(ctx, err)
	}
	defer rows.Close()
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return fingerprint, withContextCause(ctx, err)
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		return fingerprint, withContextCause(ctx, err)
	}
	if err := rows.Close(); err != nil {
		return fingerprint, withContextCause(ctx, err)
	}
	if len(ids) == 0 {
		return fingerprint, nil
	}
	digest := sha256.New()
	var encoded [16]byte
	for _, id := range ids {
		balance, err := rentalBalance(ctx, database, id)
		if err != nil {
			return [32]byte{}, withContextCause(ctx, err)
		}
		if balance == nil {
			return fingerprint, fmt.Errorf("queued rental budget %d is missing", id)
		}
		binary.LittleEndian.PutUint64(encoded[:8], uint64(id))
		binary.LittleEndian.PutUint64(encoded[8:], uint64(balance.AvailableMicros))
		_, _ = digest.Write(encoded[:])
	}
	digest.Sum(fingerprint[:0])
	return fingerprint, nil
}

// rentalCreateJournalVersion is the migration that created
// rental_create_attempts. From then on every provider create reserves its
// attempt row before dispatch.
const rentalCreateJournalVersion = 84

// RentalCreateJournalSince returns when this database applied the
// create-attempt journal migration; ok is false when no application time is
// recorded, which callers must treat as unknown.
func RentalCreateJournalSince(ctx context.Context, database *sql.DB) (since time.Time, ok bool, err error) {
	var unix sql.NullInt64
	err = database.QueryRowContext(ctx,
		`SELECT CAST(strftime('%s', MIN(tstamp)) AS INTEGER) FROM goose_db_version WHERE version_id = ? AND is_applied`,
		rentalCreateJournalVersion).Scan(&unix)
	if err != nil || !unix.Valid || unix.Int64 <= 0 {
		return time.Time{}, false, err
	}
	return time.Unix(unix.Int64, 0).UTC(), true, nil
}
