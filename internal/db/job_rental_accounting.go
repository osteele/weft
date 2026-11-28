package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"

	"github.com/osteele/weft/internal/jobspend"
)

func rentalAttempt(tx *sql.Tx, jobID, attemptID int64) (launch int64, rate int64, started bool, err error) {
	var primary, shadow sql.NullInt64
	var start sql.NullInt64
	err = tx.QueryRow(`SELECT a.launch_id,t.launch_id,a.start_time FROM job_attempts a LEFT JOIN execution_targets t ON t.id=a.target_id WHERE a.id=? AND a.job_id=?`, attemptID, jobID).Scan(&primary, &shadow, &start)
	if err == sql.ErrNoRows {
		return 0, 0, false, spendHold("rental attempt not claimed by job")
	}
	if err != nil {
		return
	}
	if primary.Valid && shadow.Valid && primary.Int64 != shadow.Int64 {
		return 0, 0, false, spendHold("rental attempt target changed")
	}
	if !primary.Valid {
		primary = shadow
	}
	if !primary.Valid {
		return 0, 0, false, spendHold("rental attempt has no physical launch")
	}
	launch = primary.Int64
	started = start.Valid
	var cost, bid sql.NullInt64
	err = tx.QueryRow(`SELECT cost_per_hour_cents,max_bid_price_cents FROM launches WHERE id=?`, launch).Scan(&cost, &bid)
	if err != nil {
		return
	}
	cents := max(cost.Int64, bid.Int64)
	if cents > math.MaxInt64/10000 {
		return 0, 0, false, spendHold("rental rate overflow")
	}
	return launch, cents * 10000, started, nil
}

// AuthorizeJobRentalSpend binds an immutable physical rate and reserves only
// one renewable quantum. Other live hedges retain their own disjoint escrow.
func AuthorizeJobRentalSpend(database *sql.DB, jobID, attemptID, offeredRateMicros int64) (*jobspend.Grant, error) {
	return RetryOnDatabaseLockedValue(context.Background(), "authorize job rental spend", func() (*jobspend.Grant, error) {
		tx, err := database.Begin()
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		cap, err := spendCap(tx, jobID)
		if err != nil {
			return nil, err
		}
		_, rate, started, err := rentalAttempt(tx, jobID, attemptID)
		if err != nil {
			return nil, err
		}
		rate = max(rate, offeredRateMicros)
		var existing sql.NullString
		var settled bool
		var admission sql.NullString
		err = tx.QueryRow(`SELECT grant_json,settled,admission_state FROM job_rental_accounting WHERE attempt_id=? AND job_id=?`, attemptID, jobID).Scan(&existing, &settled, &admission)
		if err != nil && err != sql.ErrNoRows {
			return nil, err
		}
		if existing.Valid {
			g, e := exactGrant(existing.String, jobID, attemptID)
			if e != nil {
				return nil, e
			}
			if settled {
				return nil, spendHold("settled rental attempt cannot be offered again")
			}
			if cap == nil && g.CapMicros != nil || cap != nil && (g.CapMicros == nil || *g.CapMicros != *cap) {
				return nil, spendHold("rental cap changed")
			}
			if rate > g.HourlyRateMicros {
				return nil, spendHold("rental rate increased; previous grant cannot fund replacement")
			}
			if cap != nil {
				var history string
				e = tx.QueryRow(`SELECT grant_json FROM job_rental_grant_history WHERE attempt_id=? AND generation=?`, attemptID, g.Generation).Scan(&history)
				if e == sql.ErrNoRows {
					return nil, spendHold("grant history unavailable")
				}
				if e != nil {
					return nil, e
				}
				if history != existing.String {
					return nil, spendHold("grant history conflict")
				}
			}
			return &g, nil
		}
		if cap == nil {
			// Ordinary uncapped work keeps legacy admission and must not acquire a
			// restrictive new job escrow or reserve against an unrelated job.
			return nil, nil
		}
		if settled || !admission.Valid || admission.String != "unoffered" {
			return nil, spendHold("capped attempt lacks an unoffered admission claim")
		}
		if started {
			return nil, spendHold("rental attempt already started without funding")
		}
		if rate <= 0 {
			return nil, spendHold("job rental rate unknown")
		}
		settledCost, available, err := rentalAvailable(tx, jobID, *cap)
		if err != nil {
			return nil, err
		}
		if available <= 0 {
			return nil, spendHold(fmt.Sprintf("job %d cumulative spend cap exhausted", jobID))
		}
		quantum, err := jobspend.LeaseIncrement(available, rate)
		if err != nil {
			return nil, spendHold(err.Error())
		}
		g := jobspend.Grant{Scope: jobspend.Scope, JobID: jobID, AttemptID: attemptID, CapMicros: cap, HourlyRateMicros: rate, Generation: 1, ReservationMicros: quantum, PriorMicros: settledCost}
		if err = g.Validate(); err != nil {
			return nil, spendHold(err.Error())
		}
		data, err := json.Marshal(g)
		if err != nil {
			return nil, err
		}
		if admission.Valid {
			_, err = tx.Exec(`UPDATE job_rental_accounting SET grant_json=? WHERE attempt_id=? AND job_id=? AND admission_state='unoffered' AND grant_json IS NULL AND settled=0`, string(data), attemptID, jobID)
		} else {
			_, err = tx.Exec(`INSERT INTO job_rental_accounting(attempt_id,job_id,grant_json) VALUES(?,?,?)`, attemptID, jobID, string(data))
		}
		if err != nil {
			return nil, err
		}
		if _, err = tx.Exec(`INSERT INTO job_rental_grant_history(attempt_id,generation,grant_json) VALUES(?,?,?)`, attemptID, g.Generation, string(data)); err != nil {
			return nil, err
		}
		if err = tx.Commit(); err != nil {
			return nil, err
		}
		return &g, nil
	})
}

// RecordJobRentalReceipt is physical finality. It validates exact generation
// history, immutable meter start and progress chronology before refunding any
// unused reservation. A never-started receipt needs affirmative admission
// evidence; absent anchors alone cannot certify zero.
func RecordJobRentalReceipt(database *sql.DB, jobID, attemptID int64, receipt *jobspend.Receipt) error {
	if receipt == nil {
		return nil
	}
	if err := receipt.Validate(); err != nil {
		return spendHold(err.Error())
	}
	if receipt.Grant.JobID != jobID || receipt.Grant.AttemptID != attemptID {
		return spendHold("foreign rental receipt")
	}
	return RetryOnDatabaseLocked(context.Background(), "record rental receipt", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		_, _, nativeStarted, err := rentalAttempt(tx, jobID, attemptID)
		if err != nil {
			return err
		}
		var raw sql.NullString
		var old sql.NullString
		var charge, start, observed sql.NullInt64
		var done bool
		var admission sql.NullString
		err = tx.QueryRow(`SELECT grant_json,receipt_json,charged_micros,started_unix_nano,observed_unix_nano,settled,admission_state FROM job_rental_accounting WHERE attempt_id=? AND job_id=?`, attemptID, jobID).Scan(&raw, &old, &charge, &start, &observed, &done, &admission)
		if err == sql.ErrNoRows {
			return spendHold("receipt has no known authorization")
		}
		if err != nil {
			return err
		}
		if !raw.Valid {
			return spendHold("receipt has no grant")
		}
		current, err := exactGrant(raw.String, jobID, attemptID)
		if err != nil {
			return err
		}
		wire, err := json.Marshal(receipt.Grant)
		if err != nil {
			return err
		}
		if current.CapMicros != nil {
			var history string
			err = tx.QueryRow(`SELECT grant_json FROM job_rental_grant_history WHERE attempt_id=? AND generation=?`, attemptID, receipt.Grant.Generation).Scan(&history)
			if err == sql.ErrNoRows {
				return spendHold("unknown final grant generation")
			}
			if err != nil {
				return err
			}
			if history != string(wire) {
				return spendHold("receipt grant differs from recorded authority")
			}
		} else if string(wire) != raw.String {
			return spendHold("receipt grant differs from uncapped meter")
		}
		if receipt.Grant.Generation > current.Generation {
			return spendHold("receipt grant is from the future")
		}
		if done {
			// Finality is immutable. In particular, a later zero receipt cannot
			// erase a metered charge or refund an already-final physical attempt.
			if !old.Valid || old.String != mustReceiptJSON(receipt) {
				return spendHold("conflicting rental finality")
			}
			return tx.Commit()
		}
		if receipt.Outcome == jobspend.ReceiptNeverStarted {
			if nativeStarted || charge.Valid && charge.Int64 > 0 || start.Valid || observed.Valid {
				return spendHold("metered work cannot be never-started")
			}
			// An agent journal receipt certifies no command ran only when this is an
			// offered, known grant; no-grant closures use the admission journal API.
			if admission.String != "offered" && admission.String != "unoffered" {
				return spendHold("never-started receipt lacks admission proof")
			}
		} else {
			if start.Valid && start.Int64 != receipt.StartedUnixNano || observed.Valid && receipt.EndedUnixNano < observed.Int64 || charge.Valid && receipt.Micros < charge.Int64 {
				return spendHold("receipt regresses observed rental meter")
			}
			// Physical shutdown can outlast funded time. Record its actual charge;
			// excess cost withholds future funding instead of erasing finality.
		}
		data := mustReceiptJSON(receipt)
		if _, err = tx.Exec(`UPDATE job_rental_accounting SET receipt_json=?,charged_micros=?,settled=1,started_unix_nano=CASE WHEN ?=0 THEN started_unix_nano ELSE COALESCE(started_unix_nano,?) END,observed_unix_nano=CASE WHEN ?=0 THEN observed_unix_nano ELSE ? END WHERE job_id=? AND attempt_id=?`, data, receipt.Micros, receipt.StartedUnixNano, receipt.StartedUnixNano, receipt.EndedUnixNano, receipt.EndedUnixNano, jobID, attemptID); err != nil {
			return err
		}
		return tx.Commit()
	})
}
func mustReceiptJSON(r *jobspend.Receipt) string { b, _ := json.Marshal(r); return string(b) }

func JobRentalCharge(database *sql.DB, attemptID int64) (micros int64, known, recorded bool, err error) {
	var amount sql.NullInt64
	err = database.QueryRow(`SELECT charged_micros,settled FROM job_rental_accounting WHERE attempt_id=?`, attemptID).Scan(&amount, &known)
	if err == sql.ErrNoRows {
		return 0, false, false, nil
	}
	return amount.Int64, known && amount.Valid, err == nil, err
}
