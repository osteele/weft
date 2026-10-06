package cmd

import (
	"database/sql"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/estimate"
	"github.com/osteele/weft/internal/ids"
)

type jobTimingView struct {
	DurationSeconds *int64 `json:"duration_seconds"`
	ElapsedSeconds  *int64 `json:"elapsed_seconds"`
	Provisional     bool   `json:"provisional"`
}

type jobCostAmountView struct {
	USD         float64 `json:"usd"`
	Basis       string  `json:"basis"`
	Provisional bool    `json:"provisional"`
	Estimated   bool    `json:"estimated"`
}

type jobCostView struct {
	RentalInstanceCount int                `json:"rental_instance_count"`
	LatestInstanceID    string             `json:"latest_instance_id,omitempty"`
	Latest              *jobCostAmountView `json:"latest"`
	Total               *jobCostAmountView `json:"total"`
}

func populateJobInfoMetrics(database *sql.DB, job *db.Job, view *jobPresentationView) error {
	now := time.Now()
	view.TargetKind = job.TargetKind()
	view.Timing = &jobTimingView{
		Provisional: job.LaunchID != nil && !db.IsTerminalStatus(job.EffectiveStatus()),
	}
	if job.StartTime > 0 {
		elapsed := int64(estimate.JobElapsedDuration(job, now).Seconds())
		view.Timing.ElapsedSeconds = &elapsed
		if job.EndTime != nil && *job.EndTime >= job.StartTime {
			duration := *job.EndTime - job.StartTime
			view.Timing.DurationSeconds = &duration
		}
	}

	attempts, err := db.ListAttempts(database, job.ID)
	if err != nil {
		return err
	}
	launchIDs := make(map[int64]struct{})
	for _, attempt := range attempts {
		if attempt.LaunchID != nil && *attempt.LaunchID > 0 {
			launchIDs[*attempt.LaunchID] = struct{}{}
		}
	}
	if job.LaunchID != nil && *job.LaunchID > 0 {
		launchIDs[*job.LaunchID] = struct{}{}
	}
	view.Cost = &jobCostView{RentalInstanceCount: len(launchIDs)}
	if job.LaunchID != nil && *job.LaunchID > 0 {
		view.Cost.LatestInstanceID = ids.FormatInstanceID(*job.LaunchID)
		if summary, ok := estimate.RentalCostSummary(database, job, now); ok {
			view.Cost.Latest = &jobCostAmountView{
				USD: summary.Cost, Basis: summary.Basis,
				Provisional: summary.Provisional, Estimated: true,
			}
		}
	}
	if summary, ok := estimate.RentalHistoryCostSummary(database, job, now); ok && summary.Launches == len(launchIDs) {
		view.Cost.Total = &jobCostAmountView{
			USD: summary.Cost, Basis: "exclusive instance totals",
			Provisional: summary.Provisional, Estimated: true,
		}
	} else if len(launchIDs) == 1 {
		view.Cost.Total = view.Cost.Latest
	}
	return nil
}
