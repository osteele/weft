package campaign

import (
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
)

type jobRentalAdmissionHoldError struct {
	jobID int64
	cause error
}

func (e *jobRentalAdmissionHoldError) Error() string {
	return fmt.Sprintf("job %s rental spending authorization held: %v", ids.FormatJobID(e.jobID), e.cause)
}

func (e *jobRentalAdmissionHoldError) Unwrap() error { return e.cause }

// Monetary holds leave ordinary siblings eligible without allocating an attempt
// for the held job. Moves and hedge cohorts retain their indivisible admission
// boundary. Infrastructure errors are not reclassified as policy decisions.
func preflightJobRentalSpend(database *sql.DB, jobs []*db.Job, rateMicros int64, allowDefer bool) (admitted, deferred []*db.Job, err error) {
	var holds []error
	for i, job := range jobs {
		if job == nil {
			if admitted == nil {
				admitted = append(make([]*db.Job, 0, len(jobs)), jobs[:i]...)
			}
			continue
		}
		checkErr := db.CheckJobRentalSpend(database, job.ID, rateMicros)
		if checkErr == nil {
			if admitted != nil {
				admitted = append(admitted, job)
			}
			continue
		}
		if _, policy := db.JobRentalSpendRefusalReason(checkErr); !policy {
			return nil, nil, checkErr
		}
		hold := &jobRentalAdmissionHoldError{jobID: job.ID, cause: checkErr}
		if !allowDefer {
			return nil, nil, hold
		}
		if admitted == nil {
			admitted = append(make([]*db.Job, 0, len(jobs)), jobs[:i]...)
		}
		slog.Info("deferring job until rental spending authorization is available", "component", "spend_admission", "job_id", job.ID, "reason", checkErr)
		deferred = append(deferred, job)
		holds = append(holds, hold)
	}
	if admitted == nil {
		admitted = jobs
	}
	if len(admitted) == 0 && len(holds) > 0 {
		return nil, deferred, errors.Join(holds...)
	}
	return admitted, deferred, nil
}

func transitionJobRentalAdmissions(database *sql.DB, jobs []*db.Job, transition func(*sql.DB, int64, int64) error) error {
	for _, job := range jobs {
		if job == nil || job.ID <= 0 || job.LatestRunID == nil || *job.LatestRunID <= 0 {
			return fmt.Errorf("rental admission lacks a positive job and physical attempt identity")
		}
		if err := transition(database, job.ID, *job.LatestRunID); err != nil {
			return fmt.Errorf("job %s attempt %d rental admission: %w", ids.FormatJobID(job.ID), *job.LatestRunID, err)
		}
	}
	return nil
}
