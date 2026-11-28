package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"

	"github.com/osteele/weft/internal/jobspend"
)

// JobRentalSpendPolicyError is an individual job's monetary hold, not an
// infrastructure failure of the launch containing other jobs.
type JobRentalSpendPolicyError struct{ Reason string }

func (e *JobRentalSpendPolicyError) Error() string { return e.Reason }
func spendHold(s string) error                     { return &JobRentalSpendPolicyError{Reason: s} }
func JobRentalSpendRefusalReason(err error) (string, bool) {
	var e *JobRentalSpendPolicyError
	if errors.As(err, &e) {
		return e.Reason, true
	}
	return "", false
}

func spendCap(q interface{ QueryRow(string, ...any) *sql.Row }, jobID int64) (*int64, error) {
	var raw string
	if err := q.QueryRow(`SELECT COALESCE(cli_overrides,'') FROM jobs WHERE id=?`, jobID).Scan(&raw); err != nil {
		return nil, err
	}
	var o CLIResourceOverrides
	if raw != "" {
		if err := json.Unmarshal([]byte(raw), &o); err != nil {
			return nil, spendHold("malformed job spend policy")
		}
	}
	if o.MaxSpendCents == nil || *o.MaxSpendCents <= 0 {
		return nil, nil
	}
	if int64(*o.MaxSpendCents) > math.MaxInt64/10000 {
		return nil, spendHold("job spend cap overflow")
	}
	cap := int64(*o.MaxSpendCents) * 10000
	return &cap, nil
}

func exactGrant(raw string, job, attempt int64) (jobspend.Grant, error) {
	var g jobspend.Grant
	if err := json.Unmarshal([]byte(raw), &g); err != nil {
		return g, spendHold("malformed rental grant")
	}
	if err := g.Validate(); err != nil {
		return g, spendHold("invalid rental grant: " + err.Error())
	}
	if g.JobID != job || g.AttemptID != attempt {
		return g, spendHold("foreign rental grant")
	}
	return g, nil
}

// rentalExposure visits physical attempts, not merely accounting rows. NULL
// admissions are unknown legacy history; absence of an R2 object or a start
// timestamp is never evidence of a free attempt. Read-only for preflight.
func rentalExposure(tx *sql.Tx, jobID int64) (settled, outstanding int64, err error) {
	activeCap, e := spendCap(tx, jobID)
	if e != nil {
		return 0, 0, e
	}
	rows, e := tx.Query(`SELECT a.id,a.launch_id,t.launch_id,a.cost,a.start_time,a.end_time,a.exit_code,
 c.job_id,c.grant_json,c.receipt_json,c.charged_micros,c.settled,c.admission_state,c.started_unix_nano,c.observed_unix_nano
 FROM job_attempts a LEFT JOIN execution_targets t ON t.id=a.target_id
 LEFT JOIN job_rental_accounting c ON c.attempt_id=a.id
 WHERE a.job_id=? AND (a.launch_id IS NOT NULL OR t.launch_id IS NOT NULL OR c.attempt_id IS NOT NULL)`, jobID)
	if e != nil {
		return 0, 0, e
	}
	defer rows.Close()
	type entry struct {
		id                   int64
		launch, shadow       sql.NullInt64
		cost                 sql.NullFloat64
		start, end, exit     sql.NullInt64
		owner                sql.NullInt64
		grant, receipt       sql.NullString
		charge               sql.NullInt64
		done                 sql.NullBool
		admission            sql.NullString
		meterStart, observed sql.NullInt64
	}
	var all []entry
	for rows.Next() {
		var a entry
		if e = rows.Scan(&a.id, &a.launch, &a.shadow, &a.cost, &a.start, &a.end, &a.exit, &a.owner, &a.grant, &a.receipt, &a.charge, &a.done, &a.admission, &a.meterStart, &a.observed); e != nil {
			return 0, 0, e
		}
		all = append(all, a)
	}
	if e = rows.Err(); e != nil {
		return 0, 0, e
	}
	add := func(total *int64, n int64) error {
		if n < 0 || *total > math.MaxInt64-n {
			return spendHold("job rental accounting overflow")
		}
		*total += n
		return nil
	}
	for _, a := range all {
		if a.launch.Valid && a.shadow.Valid && a.launch.Int64 != a.shadow.Int64 {
			return 0, 0, spendHold("rental target launch conflict")
		}
		launch := a.launch
		if !launch.Valid {
			launch = a.shadow
		}
		if a.owner.Valid && a.owner.Int64 != jobID {
			return 0, 0, spendHold("foreign rental accounting")
		}
		if a.done.Valid {
			if a.charge.Valid && a.charge.Int64 < 0 {
				return 0, 0, spendHold("invalid rental charge")
			}
			if a.done.Bool && !a.charge.Valid {
				return 0, 0, spendHold("unknown settled rental charge")
			}
			if a.done.Bool && a.charge.Int64 == 0 && a.cost.Valid && a.cost.Float64 > 0 {
				return 0, 0, spendHold("zero finality contradicts attributed rental cost")
			}
			if a.grant.Valid {
				g, e := exactGrant(a.grant.String, jobID, a.id)
				if e != nil {
					return 0, 0, e
				}
				if !a.done.Bool && (g.CapMicros == nil || activeCap == nil || *g.CapMicros != *activeCap) {
					return 0, 0, spendHold("open rental authority predates current job cap")
				}
				if g.CapMicros != nil {
					var history string
					e = tx.QueryRow(`SELECT grant_json FROM job_rental_grant_history WHERE attempt_id=? AND generation=?`, a.id, g.Generation).Scan(&history)
					if e == sql.ErrNoRows || e == nil && history != a.grant.String {
						return 0, 0, spendHold("rental grant history unknown or altered")
					}
					if e != nil {
						return 0, 0, e
					}
				}
				if a.done.Bool && !a.receipt.Valid {
					return 0, 0, spendHold("settled grant lacks physical finality")
				}
				if !a.done.Bool && g.CapMicros == nil {
					return 0, 0, spendHold("uncapped meter has unknown physical finality")
				}
				if !a.done.Bool {
					amount := max(a.charge.Int64, g.ReservationMicros)
					if e = add(&outstanding, amount); e != nil {
						return 0, 0, e
					}
					continue
				}
			} else if !a.done.Bool {
				if a.admission.String == "unoffered" && !a.start.Valid && !a.meterStart.Valid && !a.observed.Valid && !a.charge.Valid {
					continue
				}
				return 0, 0, spendHold("rental admission has no funded authority")
			} else if a.charge.Int64 == 0 && !a.receipt.Valid && (a.admission.String != "unoffered" || a.start.Valid || a.meterStart.Valid || a.observed.Valid || a.cost.Valid && a.cost.Float64 > 0) {
				return 0, 0, spendHold("zero rental charge lacks proof")
			}
			if a.receipt.Valid {
				var final jobspend.Receipt
				if e = json.Unmarshal([]byte(a.receipt.String), &final); e != nil {
					return 0, 0, spendHold("malformed rental finality")
				}
				if e = final.Validate(); e != nil || final.Grant.JobID != jobID || final.Grant.AttemptID != a.id || final.Micros != a.charge.Int64 {
					return 0, 0, spendHold("contradictory rental finality")
				}
			}
			if e = add(&settled, a.charge.Int64); e != nil {
				return 0, 0, e
			}
			continue
		}
		// Legacy attributed costs are accepted only after a positive terminal
		// attempt with an explicit cost, or a positive no-allocation create journal.
		if !launch.Valid {
			return 0, 0, spendHold("rental attempt has no launch")
		}
		noAllocation, e := positiveNoAllocation(tx, launch.Int64)
		if e != nil {
			return 0, 0, e
		}
		if noAllocation && !a.start.Valid && !a.cost.Valid {
			continue
		}
		if !a.end.Valid || a.end.Int64 <= 0 || !a.exit.Valid || !a.cost.Valid || math.IsNaN(a.cost.Float64) || math.IsInf(a.cost.Float64, 0) || a.cost.Float64 < 0 || a.cost.Float64*1e6 >= float64(math.MaxInt64) {
			return 0, 0, spendHold(fmt.Sprintf("job %d attempt %d rental exposure unknown", jobID, a.id))
		}
		if e = add(&settled, int64(math.Ceil(a.cost.Float64*1e6))); e != nil {
			return 0, 0, e
		}
	}
	return settled, outstanding, nil
}

func positiveNoAllocation(tx *sql.Tx, launch int64) (bool, error) {
	var yes bool
	err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM launches l WHERE l.id=? AND COALESCE(l.provider_instance_id,'')=''
 AND EXISTS(SELECT 1 FROM rental_create_attempts r WHERE r.launch_id=l.id AND r.state='confirmed_no_allocation')
 AND NOT EXISTS(SELECT 1 FROM rental_create_attempts r WHERE r.launch_id=l.id AND r.state<>'confirmed_no_allocation'))`, launch).Scan(&yes)
	return yes, err
}

func rentalAvailable(tx *sql.Tx, jobID, cap int64) (settled, available int64, err error) {
	settled, open, err := rentalExposure(tx, jobID)
	if err != nil {
		return 0, 0, err
	}
	if settled > cap || open > cap-settled {
		return settled, 0, spendHold("job rental spend cap exceeded or unknown")
	}
	return settled, cap - settled - open, nil
}

// CheckJobRentalSpend performs no writes, including no backfill of legacy rows.
func CheckJobRentalSpend(database *sql.DB, jobID, offeredRateMicros int64) error {
	tx, err := database.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	cap, err := spendCap(tx, jobID)
	if err != nil {
		return err
	}
	if cap == nil {
		return nil
	}
	if offeredRateMicros <= 0 {
		return spendHold("job rental rate unknown")
	}
	_, available, err := rentalAvailable(tx, jobID, *cap)
	if err != nil {
		return err
	}
	if available <= 0 {
		return spendHold(fmt.Sprintf("job %d spend cap exhausted", jobID))
	}
	return tx.Commit()
}

// RenewJobRentalSpend records progress and grants an additional disjoint
// cumulative allowance in the same serialized transaction. A denied request
// retains its observation high-water; it can never release funds.
func RenewJobRentalSpend(database *sql.DB, request *jobspend.RenewalRequest) (*jobspend.Grant, error) {
	if request == nil {
		return nil, spendHold("missing renewal")
	}
	if err := request.Validate(); err != nil {
		return nil, spendHold(err.Error())
	}
	return RetryOnDatabaseLockedValue(context.Background(), "renew job rental spend", func() (*jobspend.Grant, error) {
		tx, err := database.Begin()
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		var raw string
		var done bool
		var charged, started, observed sql.NullInt64
		err = tx.QueryRow(`SELECT grant_json,settled,charged_micros,started_unix_nano,observed_unix_nano FROM job_rental_accounting WHERE job_id=? AND attempt_id=?`, request.Grant.JobID, request.Grant.AttemptID).Scan(&raw, &done, &charged, &started, &observed)
		if err == sql.ErrNoRows {
			return nil, spendHold("renewal has no recorded grant")
		}
		if err != nil {
			return nil, err
		}
		current, err := exactGrant(raw, request.Grant.JobID, request.Grant.AttemptID)
		if err != nil {
			return nil, err
		}
		_, launchRate, _, err := rentalAttempt(tx, current.JobID, current.AttemptID)
		if err != nil {
			return nil, err
		}
		if launchRate > current.HourlyRateMicros {
			return nil, spendHold("launch rental rate exceeds immutable grant rate")
		}
		if done || current.CapMicros == nil {
			return nil, spendHold("renewal attempt is settled or uncapped")
		}
		var historical string
		err = tx.QueryRow(`SELECT grant_json FROM job_rental_grant_history WHERE attempt_id=? AND generation=?`, current.AttemptID, request.Grant.Generation).Scan(&historical)
		if err == sql.ErrNoRows {
			return nil, spendHold("unknown renewal generation")
		}
		if err != nil {
			return nil, err
		}
		prior, err := exactGrant(historical, current.JobID, current.AttemptID)
		if err != nil {
			return nil, err
		}
		if prior != request.Grant { // pointer-valued cap needs value equality below
			if prior.Scope != request.Grant.Scope || prior.Generation != request.Grant.Generation || prior.PriorMicros != request.Grant.PriorMicros || prior.ReservationMicros != request.Grant.ReservationMicros || prior.HourlyRateMicros != request.Grant.HourlyRateMicros || prior.CapMicros == nil || request.Grant.CapMicros == nil || *prior.CapMicros != *request.Grant.CapMicros {
				return nil, spendHold("foreign or altered renewal authority")
			}
		}
		if current.Generation < prior.Generation || current.HourlyRateMicros != prior.HourlyRateMicros || *current.CapMicros != *prior.CapMicros || current.ReservationMicros < prior.ReservationMicros || current.PriorMicros < prior.PriorMicros {
			return nil, spendHold("renewal history conflict")
		}
		if started.Valid && started.Int64 != request.StartedUnixNano || observed.Valid && observed.Int64 > request.ObservedUnixNano || charged.Valid && charged.Int64 > request.Micros {
			return nil, spendHold("renewal meter observation regressed")
		}
		if request.Micros > prior.ReservationMicros {
			return nil, spendHold("renewal reports unfunded work")
		}
		if request.Micros > *current.CapMicros {
			return nil, spendHold("renewal exceeds job cap")
		}
		if _, err = tx.Exec(`UPDATE job_rental_accounting SET started_unix_nano=COALESCE(started_unix_nano,?),observed_unix_nano=?,charged_micros=? WHERE attempt_id=?`, request.StartedUnixNano, request.ObservedUnixNano, request.Micros, current.AttemptID); err != nil {
			return nil, err
		}
		// After observing, a replay of an older request may only return the
		// already committed authority; it never issues another increment.
		if current.Generation > prior.Generation {
			if err = tx.Commit(); err != nil {
				return nil, err
			}
			return &current, nil
		}
		cap, err := spendCap(tx, current.JobID)
		if err != nil {
			return nil, err
		}
		if cap == nil || *cap != *current.CapMicros {
			return nil, spendHold("job cap changed; renewal withheld")
		}
		_, available, err := rentalAvailable(tx, current.JobID, *cap)
		if err != nil {
			if _, policy := JobRentalSpendRefusalReason(err); policy {
				if commitErr := tx.Commit(); commitErr != nil {
					return nil, commitErr
				}
			}
			return nil, err
		}
		if available <= 0 {
			if err = tx.Commit(); err != nil {
				return nil, err
			}
			return nil, spendHold("shared job rental funding unavailable")
		}
		increment, err := jobspend.LeaseIncrement(available, current.HourlyRateMicros)
		if err != nil {
			return nil, spendHold(err.Error())
		}
		if current.Generation == math.MaxInt64 || current.ReservationMicros > math.MaxInt64-increment {
			return nil, spendHold("renewal overflow")
		}
		next := current
		next.Generation++
		next.ReservationMicros += increment
		if err = current.ValidateRenewal(next); err != nil {
			return nil, spendHold(err.Error())
		}
		data, err := json.Marshal(next)
		if err != nil {
			return nil, err
		}
		if _, err = tx.Exec(`INSERT INTO job_rental_grant_history(attempt_id,generation,grant_json) VALUES(?,?,?)`, next.AttemptID, next.Generation, string(data)); err != nil {
			return nil, err
		}
		if _, err = tx.Exec(`UPDATE job_rental_accounting SET grant_json=? WHERE attempt_id=? AND job_id=?`, string(data), next.AttemptID, next.JobID); err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		return &next, nil
	})
}

func JobRentalGrantGeneration(database *sql.DB, attemptID, generation int64) (*jobspend.Grant, error) {
	var raw string
	if err := database.QueryRow(`SELECT grant_json FROM job_rental_grant_history WHERE attempt_id=? AND generation=?`, attemptID, generation).Scan(&raw); err != nil {
		return nil, err
	}
	var g jobspend.Grant
	if err := json.Unmarshal([]byte(raw), &g); err != nil {
		return nil, err
	}
	if err := g.Validate(); err != nil {
		return nil, err
	}
	return &g, nil
}
