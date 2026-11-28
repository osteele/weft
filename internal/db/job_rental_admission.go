package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"github.com/osteele/weft/internal/jobspend"
)

func admissionTransaction(database *sql.DB, jobID, attemptID int64, fn func(*sql.Tx, int64) error) error {
	return RetryOnDatabaseLocked(context.Background(), "job rental admission", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		cap, err := spendCap(tx, jobID)
		if err != nil {
			return err
		}
		if cap == nil {
			return tx.Commit()
		}
		launch, _, _, err := rentalAttempt(tx, jobID, attemptID)
		if err != nil {
			return err
		}
		if err = fn(tx, launch); err != nil {
			return err
		}
		return tx.Commit()
	})
}

// BeginJobRentalAdmission is positive evidence of a new never-offered claim.
func BeginJobRentalAdmission(database *sql.DB, jobID, attemptID int64) error {
	return admissionTransaction(database, jobID, attemptID, func(tx *sql.Tx, _ int64) error {
		var state, grant sql.NullString
		var settled bool
		var charge, started, observed sql.NullInt64
		err := tx.QueryRow(`SELECT admission_state,grant_json,settled,charged_micros,started_unix_nano,observed_unix_nano FROM job_rental_accounting WHERE attempt_id=? AND job_id=?`, attemptID, jobID).Scan(&state, &grant, &settled, &charge, &started, &observed)
		if err == sql.ErrNoRows {
			var fence int64
			if e := tx.QueryRow(`SELECT last_legacy_attempt_id FROM job_rental_admission_fence WHERE id=1`).Scan(&fence); e != nil {
				return e
			}
			if attemptID <= fence {
				return spendHold("legacy attempt cannot be claimed as newly unoffered")
			}
			var start, end sql.NullInt64
			if e := tx.QueryRow(`SELECT start_time,end_time FROM job_attempts WHERE id=? AND job_id=?`, attemptID, jobID).Scan(&start, &end); e != nil {
				return e
			}
			if start.Valid || end.Valid {
				return spendHold("cannot claim prior physical attempt as unoffered")
			}
			_, e := tx.Exec(`INSERT INTO job_rental_accounting(attempt_id,job_id,admission_state) VALUES(?,?,'unoffered')`, attemptID, jobID)
			return e
		}
		if err != nil {
			return err
		}
		if state.String != "unoffered" || settled || charge.Valid || started.Valid || observed.Valid {
			return spendHold("rental admission already offered, closed, or unknown")
		}
		if grant.Valid {
			if _, err = exactGrant(grant.String, jobID, attemptID); err != nil {
				return err
			}
		}
		return nil
	})
}

// MarkJobRentalAdmissionOffered commits before remote publication.
func MarkJobRentalAdmissionOffered(database *sql.DB, jobID, attemptID int64) error {
	return admissionTransaction(database, jobID, attemptID, func(tx *sql.Tx, _ int64) error {
		var raw sql.NullString
		var done bool
		var state sql.NullString
		err := tx.QueryRow(`SELECT grant_json,settled,admission_state FROM job_rental_accounting WHERE attempt_id=? AND job_id=?`, attemptID, jobID).Scan(&raw, &done, &state)
		if err == sql.ErrNoRows {
			return spendHold("offer has no funded admission")
		}
		if err != nil {
			return err
		}
		if done || !raw.Valid || (state.String != "unoffered" && state.String != "offered") {
			return spendHold("offer has unknown or closed admission")
		}
		g, err := exactGrant(raw.String, jobID, attemptID)
		if err != nil {
			return err
		}
		cap, err := spendCap(tx, jobID)
		if err != nil {
			return err
		}
		if g.CapMicros == nil || cap == nil || *g.CapMicros != *cap {
			return spendHold("offer has no current capped funding")
		}
		var history string
		err = tx.QueryRow(`SELECT grant_json FROM job_rental_grant_history WHERE attempt_id=? AND generation=?`, attemptID, g.Generation).Scan(&history)
		if err != nil && err != sql.ErrNoRows {
			return err
		}
		if err == sql.ErrNoRows || history != raw.String {
			return spendHold("offer has no exact recorded funding")
		}
		_, err = tx.Exec(`UPDATE job_rental_accounting SET admission_state='offered' WHERE attempt_id=? AND job_id=?`, attemptID, jobID)
		return err
	})
}

func closeRentalAdmission(database *sql.DB, jobID, attemptID int64, needNoAllocation bool, rejectedRequest string) error {
	return admissionTransaction(database, jobID, attemptID, func(tx *sql.Tx, launch int64) error {
		var grant, receipt, state sql.NullString
		var done bool
		var charge, meterStart, observed sql.NullInt64
		err := tx.QueryRow(`SELECT grant_json,receipt_json,admission_state,settled,charged_micros,started_unix_nano,observed_unix_nano FROM job_rental_accounting WHERE attempt_id=? AND job_id=?`, attemptID, jobID).Scan(&grant, &receipt, &state, &done, &charge, &meterStart, &observed)
		if err == sql.ErrNoRows {
			return spendHold("missing admission is not no-start proof")
		}
		if err != nil {
			return err
		}
		if !state.Valid || (!needNoAllocation && rejectedRequest == "" && state.String != "unoffered") ||
			(needNoAllocation || rejectedRequest != "") && state.String != "unoffered" && state.String != "offered" {
			return spendHold("admission was offered or unknown")
		}
		var start sql.NullInt64
		var cost sql.NullFloat64
		var abandoned sql.NullString
		if err = tx.QueryRow(`SELECT start_time,cost,abandoned_reason FROM job_attempts WHERE id=? AND job_id=?`, attemptID, jobID).Scan(&start, &cost, &abandoned); err != nil {
			return err
		}
		if start.Valid || meterStart.Valid || observed.Valid || charge.Valid && charge.Int64 != 0 || cost.Valid && cost.Float64 != 0 {
			return spendHold("physical meter contradicts no-start closure")
		}
		if rejectedRequest != "" {
			var bound bool
			err = tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM deferred_operations
				WHERE operation=? AND job_id=?
				AND CAST(json_extract(CASE WHEN json_valid(payload) THEN payload END,'$.launch_id') AS INTEGER)=?
				AND json_extract(CASE WHEN json_valid(payload) THEN payload END,'$.request_id')=?
				AND CAST(json_extract(CASE WHEN json_valid(payload) THEN payload END,'$.attempt_id') AS INTEGER)=?)`,
				OpAwaitReuseJobsAck, jobID, launch, rejectedRequest, attemptID).Scan(&bound)
			if err != nil {
				return err
			}
			if !bound || abandoned.String != AttemptAbandonedReuseDestinationRejected {
				return spendHold("no exact receiver rejection for unstarted reuse attempt")
			}
		}
		if needNoAllocation {
			yes, e := positiveNoAllocation(tx, launch)
			if e != nil {
				return e
			}
			if !yes {
				return spendHold("no positive exact-launch no-allocation journal")
			}
		}
		var data any
		if grant.Valid {
			g, e := exactGrant(grant.String, jobID, attemptID)
			if e != nil {
				return e
			}
			if g.CapMicros == nil {
				return spendHold("uncapped admission cannot be closed by capped journal")
			}
			var history string
			e = tx.QueryRow(`SELECT grant_json FROM job_rental_grant_history WHERE attempt_id=? AND generation=?`, attemptID, g.Generation).Scan(&history)
			if e != nil && e != sql.ErrNoRows {
				return e
			}
			if e == sql.ErrNoRows || history != grant.String {
				return spendHold("closed grant has no exact history")
			}
			b, e := json.Marshal(jobspend.Receipt{Grant: g, Outcome: jobspend.ReceiptNeverStarted})
			if e != nil {
				return e
			}
			data = string(b)
		}
		if done {
			if charge.Int64 != 0 || (grant.Valid && (!receipt.Valid || receipt.String != data)) {
				return spendHold("conflicting admission finality")
			}
			return nil
		}
		_, err = tx.Exec(`UPDATE job_rental_accounting SET charged_micros=0,receipt_json=?,settled=1 WHERE attempt_id=? AND job_id=?`, data, attemptID, jobID)
		return err
	})
}

func CloseJobRentalAdmissionNeverOffered(database *sql.DB, jobID, attemptID int64) error {
	return closeRentalAdmission(database, jobID, attemptID, false, "")
}
func CloseJobRentalAdmissionNoAllocation(database *sql.DB, jobID, attemptID int64) error {
	return closeRentalAdmission(database, jobID, attemptID, true, "")
}

// CloseJobRentalAdmissionReuseRejected closes only an exact bound reuse claim
// already marked rejected by the receiver-ack rollback. The destination rental
// itself may be allocated; it is not no-allocation evidence for this job.
func CloseJobRentalAdmissionReuseRejected(database *sql.DB, jobID, attemptID int64, requestID string) error {
	if requestID == "" {
		return spendHold("missing reuse rejection request identity")
	}
	return closeRentalAdmission(database, jobID, attemptID, false, requestID)
}
