package cmd

import (
	"database/sql"
	"fmt"
	"io"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
)

type attemptDisplayProvenance struct {
	latest           *db.JobAttempt
	latestStarted    *db.JobAttempt
	currentUnstarted bool
}

func loadAttemptDisplayProvenance(database *sql.DB, job *db.Job) (attemptDisplayProvenance, error) {
	var provenance attemptDisplayProvenance
	if database == nil || job == nil {
		return provenance, nil
	}
	attempts, err := db.ListAttempts(database, job.ID)
	if err != nil {
		return provenance, err
	}
	hedged, err := db.IsHedgedJob(database, job.ID)
	if err != nil {
		return provenance, err
	}
	for i := range attempts {
		attempt := &attempts[i]
		if hedged && (job.LatestRunID == nil || attempt.ID != *job.LatestRunID) {
			continue
		}
		if provenance.latest == nil {
			provenance.latest = attempt
		}
		if attempt.StartTime != nil && provenance.latestStarted == nil {
			provenance.latestStarted = attempt
			break
		}
	}
	switch job.EffectiveStatus() {
	case db.StatusQueued, db.StatusPendingPlacement:
		provenance.currentUnstarted = provenance.latest == nil || provenance.latest.StartTime == nil
	}
	return provenance, nil
}

func printStatusAttemptProvenance(w io.Writer, provenance attemptDisplayProvenance) {
	if provenance.latest == nil {
		return
	}
	if !provenance.currentUnstarted {
		fmt.Fprintf(w, "Attempt:  #%d\n", provenance.latest.AttemptNumber)
		return
	}
	fmt.Fprintln(w, "Attempt:  current retry has not started")
	if provenance.latestStarted != nil {
		attempt := provenance.latestStarted
		fmt.Fprintf(w, "Evidence: #%d %s on %s (latest started attempt)\n",
			attempt.AttemptNumber, attemptStatus(*attempt), attemptTarget(*attempt))
	}
}

func printAttemptLogHint(w io.Writer, jobID int64, attempt *db.JobAttempt) {
	if attempt == nil {
		return
	}
	fmt.Fprintf(w, "Logs:        weft log %s --attempt %d\n", ids.FormatJobID(jobID), attempt.AttemptNumber)
}

func jobForAttempt(job *db.Job, attempt *db.JobAttempt) *db.Job {
	if job == nil || attempt == nil {
		return job
	}
	selected := *job
	selected.Host = attempt.Host
	selected.LaunchID = attempt.LaunchID
	selected.LatestRunID = &attempt.ID
	selected.Status = attempt.Status
	selected.QueuedAt = 0
	if attempt.QueuedAt != nil {
		selected.QueuedAt = *attempt.QueuedAt
	}
	selected.StartTime = 0
	if attempt.StartTime != nil {
		selected.StartTime = *attempt.StartTime
	}
	selected.EndTime = attempt.EndTime
	selected.ExitCode = attempt.ExitCode
	selected.ErrorMessage = attempt.ErrorMessage
	selected.FailureReason = attempt.FailureReason
	selected.PendingStatus = nil
	selected.PendingAt = nil
	if attempt.Backend != "" {
		selected.Backend = attempt.Backend
	}
	return &selected
}
