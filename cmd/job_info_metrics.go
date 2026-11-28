package cmd

import (
	"database/sql"
	"math"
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
	USD              float64 `json:"usd"`
	Basis            string  `json:"basis"`
	Provisional      bool    `json:"provisional"`
	Estimated        bool    `json:"estimated"`
	SharedAllocation bool    `json:"-"`
}

type jobAttemptCostView struct {
	AttemptID     int64              `json:"attempt_id"`
	AttemptNumber int                `json:"attempt_number"`
	InstanceID    string             `json:"instance_id,omitempty"`
	Cost          *jobCostAmountView `json:"cost"`
	Reason        string             `json:"reason,omitempty"`
}

type jobCostView struct {
	RentalInstanceCount int                  `json:"rental_instance_count"`
	LatestAttemptID     int64                `json:"latest_attempt_id,omitempty"`
	LatestAttemptNumber int                  `json:"latest_attempt_number,omitempty"`
	LatestInstanceID    string               `json:"latest_instance_id,omitempty"`
	Latest              *jobCostAmountView   `json:"latest"`
	LatestReason        string               `json:"latest_reason,omitempty"`
	Total               *jobCostAmountView   `json:"total"`
	TotalReason         string               `json:"total_reason,omitempty"`
	Attempts            []jobAttemptCostView `json:"attempts"`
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

	cost, err := jobCostForAttempts(database, job, now)
	if err != nil {
		return err
	}
	view.Cost = cost
	return nil
}

func jobCostForAttempts(database *sql.DB, job *db.Job, now time.Time) (*jobCostView, error) {
	attempts, err := db.ListAttempts(database, job.ID)
	if err != nil {
		return nil, err
	}
	view := &jobCostView{Attempts: make([]jobAttemptCostView, 0)}
	launchCounts := make(map[int64]int)
	for _, attempt := range attempts {
		if attempt.LaunchID != nil && *attempt.LaunchID > 0 {
			launchCounts[*attempt.LaunchID]++
		}
	}
	if len(attempts) == 0 && job.LaunchID != nil && *job.LaunchID > 0 {
		launchCounts[*job.LaunchID] = 1
	}
	view.RentalInstanceCount = len(launchCounts)
	selected := selectedJobInfoAttempt(attempts)
	if selected != nil {
		view.LatestAttemptID = selected.ID
		view.LatestAttemptNumber = selected.AttemptNumber
		if selected.LaunchID != nil && *selected.LaunchID > 0 {
			view.LatestInstanceID = ids.FormatInstanceID(*selected.LaunchID)
		}
	} else if job.LaunchID != nil && *job.LaunchID > 0 {
		view.LatestInstanceID = ids.FormatInstanceID(*job.LaunchID)
		view.LatestReason = "job has a rental association but no attempt record identifies its cost"
	}
	var totalUSD float64
	allKnown := true
	hasSharedAllocation := false
	totalProvisional := false
	totalBasis := "cumulative attributed rental cost"
	for _, attempt := range attempts {
		if attempt.LaunchID == nil || *attempt.LaunchID <= 0 {
			continue
		}
		entry := jobAttemptCostView{AttemptID: attempt.ID, AttemptNumber: attempt.AttemptNumber, InstanceID: ids.FormatInstanceID(*attempt.LaunchID)}
		micros, known, recorded, meterErr := db.JobRentalCharge(database, attempt.ID)
		if meterErr != nil {
			return nil, meterErr
		}
		if known {
			entry.Cost = &jobCostAmountView{USD: float64(micros) / 1e6, Basis: "logical job: attributed setup + run"}
		} else if recorded {
			entry.Reason = "exact-attempt rental exposure unresolved; authorization retained"
		} else {
			entry.Cost, entry.Reason = attemptRentalCost(database, job, *attempt.LaunchID, launchCounts[*attempt.LaunchID], selected != nil && selected.ID == attempt.ID, now)
		}
		view.Attempts = append(view.Attempts, entry)
		if entry.Cost == nil {
			allKnown = false
		} else {
			totalUSD += entry.Cost.USD
			totalProvisional = totalProvisional || entry.Cost.Provisional
			if entry.Cost.SharedAllocation {
				hasSharedAllocation = true
			}
		}
		if selected != nil && selected.ID == attempt.ID {
			view.Latest = entry.Cost
			view.LatestReason = entry.Reason
		}
	}
	if selected != nil && (selected.LaunchID == nil || *selected.LaunchID <= 0) {
		view.LatestReason = "selected attempt has no rental instance"
	}
	if hasSharedAllocation && len(view.Attempts) > 1 {
		allKnown = false
	}
	if len(view.Attempts) == 0 && view.Latest == nil {
		view.TotalReason = "job has no rental attempts"
		if len(attempts) == 0 && job.LaunchID != nil && *job.LaunchID > 0 {
			view.TotalReason = "job has a rental association but no attempt record identifies its cost"
		}
	} else if allKnown {
		view.Total = &jobCostAmountView{USD: totalUSD, Basis: totalBasis, Estimated: true, Provisional: totalProvisional}
		if len(view.Attempts) == 1 && view.Latest != nil {
			view.Total = view.Latest
		}
	} else {
		view.TotalReason = "one or more rental attempts have unknown or ambiguous cost"
		if hasSharedAllocation && len(view.Attempts) > 1 {
			view.TotalReason = "shared rental allocation is attempt-specific and cannot be summed as exclusive instance totals"
		}
	}
	if view.Latest == nil && view.LatestReason == "" {
		view.LatestReason = "selected attempt has no attributable rental cost"
	}
	return view, nil
}

func attemptRentalCost(database *sql.DB, job *db.Job, launchID int64, attemptsForLaunch int, selectedAttempt bool, now time.Time) (*jobCostAmountView, string) {
	if attemptsForLaunch != 1 {
		return nil, "rental launch is associated with multiple attempts; per-attempt allocation is unknown"
	}
	launch, err := db.GetLaunch(database, launchID)
	if err != nil || launch == nil {
		return nil, "rental launch record is unavailable"
	}
	jobs, err := db.GetLaunchJobsIncludingAttempts(database, launchID)
	if err != nil {
		return nil, "rental job attribution could not be read"
	}
	if len(jobs) == 1 && jobs[0] != nil && jobs[0].ID == job.ID {
		knownSpend := launch.ActualSpendCents > 0 || (launch.LaunchedAt != nil && *launch.LaunchedAt > 0 && launch.CostPerHourCents > 0)
		if !knownSpend {
			if !launch.IsTerminal() {
				return nil, "instance total to date is unknown: no recorded spend or usable rate and launch time (finalizes after teardown)"
			}
			return nil, "instance total unknown: no recorded spend or usable rate and launch time"
		}
		if now.IsZero() {
			now = time.Now()
		}
		return &jobCostAmountView{
			USD: estimate.LaunchCostSoFar(launch, now), Basis: "instance total",
			Provisional: !launch.IsTerminal(), Estimated: true,
		}, ""
	}
	if !selectedAttempt {
		return nil, "shared rental cost is only attributable to the selected attempt"
	}
	rate := float64(launch.CostPerHourCents) / 100
	if rate <= 0 {
		return nil, "shared rental has no usable hourly rate"
	}
	timings, _ := db.GetJobPhaseTimings(database, job.ID)
	billable := estimate.JobSetupDuration(job, timings, now) + estimate.JobRunElapsedDuration(job, timings, now)
	if billable <= 0 {
		return nil, "shared rental has no usable setup+run allocation evidence"
	}
	return &jobCostAmountView{
		USD: math.Max(0, billable.Hours()*rate), Basis: "shared instance: setup + run",
		Provisional: !launch.IsTerminal(), Estimated: true, SharedAllocation: true,
	}, ""
}
