package campaign

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
)

// ErrCoverageJobNotReusable is returned when a job from a distinct_machines
// campaign is offered to an existing rental. A coverage job's datapoint must
// come from a machine chosen by a fresh offer search under its campaign's
// coverage exclusion; queueing it on a live rental would put it on whatever
// machine that rental holds, often one a sibling datapoint is using.
// See campaign-lifecycle.allium § CoverageJobsNeverReuse.
var ErrCoverageJobNotReusable = fmt.Errorf("job belongs to a distinct-machines campaign and must be relaunched on a fresh distinct machine")

// JobCoverageCampaign returns the distinct_machines campaign of the job's
// latest launch attempt, or nil when that campaign is not a coverage
// campaign or the job has never launched. An error means the lookup failed
// and the answer is unknown; callers making placement decisions must treat
// unknown as "may be a coverage job" and not place it.
func JobCoverageCampaign(database *sql.DB, job *db.Job) (*db.Campaign, error) {
	if database == nil || job == nil {
		return nil, nil
	}
	attempts, err := db.GetLaunchAttempts(database, job.ID)
	if err != nil {
		return nil, fmt.Errorf("launch attempts for %s: %w", ids.FormatJobID(job.ID), err)
	}
	if len(attempts) == 0 {
		return nil, nil
	}
	launch, err := db.GetLaunch(database, attempts[len(attempts)-1].LaunchID)
	if err != nil {
		return nil, fmt.Errorf("latest launch for %s: %w", ids.FormatJobID(job.ID), err)
	}
	if launch == nil || launch.CampaignID == nil {
		return nil, nil
	}
	c, err := db.GetCampaign(database, *launch.CampaignID)
	if err != nil {
		return nil, fmt.Errorf("campaign for %s: %w", ids.FormatJobID(job.ID), err)
	}
	if c == nil || !c.DistinctMachines {
		return nil, nil
	}
	return c, nil
}

// checkJobsNotCoverage refuses reuse placement for coverage jobs and for
// jobs whose coverage status cannot be determined.
func checkJobsNotCoverage(database *sql.DB, jobs []*db.Job) error {
	for _, job := range jobs {
		c, err := JobCoverageCampaign(database, job)
		if err != nil {
			return fmt.Errorf("job %s: coverage status unknown, not reusing an instance: %w", ids.FormatJobID(job.ID), err)
		}
		if c != nil {
			return fmt.Errorf("job %s (batch %d): %w", ids.FormatJobID(job.ID), c.ID, ErrCoverageJobNotReusable)
		}
	}
	return nil
}

type coverageJob struct {
	job      *db.Job
	campaign *db.Campaign
}

// partitionCoverageJobs splits coverage jobs out of an unplaced set. Jobs
// whose coverage status is unknown are held back this pass with a reason.
func partitionCoverageJobs(database *sql.DB, jobs []*db.Job, result *RelaunchResult) ([]*db.Job, []coverageJob) {
	rest := make([]*db.Job, 0, len(jobs))
	var coverage []coverageJob
	for _, job := range jobs {
		if job == nil || job.HasTag(db.TagInventory) {
			rest = append(rest, job)
			continue
		}
		c, err := JobCoverageCampaign(database, job)
		if err != nil {
			result.Skipped++
			recordJobSkipReason(result, job.ID, 0, "coverage status unknown: "+err.Error())
			continue
		}
		if c != nil {
			coverage = append(coverage, coverageJob{job: job, campaign: c})
			continue
		}
		rest = append(rest, job)
	}
	return rest, coverage
}

// relaunchCoverageJobs relaunches each coverage job alone, in its own
// campaign, with that campaign's coverage exclusion applied to the offer
// search (CoverageReplacementResearchesOffer). A coverage job never shares
// a group or a reuse placement with other jobs.
func relaunchCoverageJobs(ctx context.Context, cfg RelaunchConfig, jobs []coverageJob, result *RelaunchResult) {
	for _, cj := range jobs {
		clients, err := DistinctMachineClients(cfg.Clients)
		if err != nil {
			result.Skipped++
			recordJobSkipReason(result, cj.job.ID, 0, err.Error())
			continue
		}
		sub := cfg
		sub.coverageCampaign = cj.campaign
		sub.ScopeJobIDs = []int64{cj.job.ID}
		sub.Clients = clients
		sub.LaunchOpts.DistinctMachines = true
		sub.LaunchOpts.AvoidMachines = cj.campaign.AvoidMachines
		sub.LaunchOpts.AffinityMachines = cj.campaign.AffinityMachines
		r, err := RelaunchOrphanedJobs(ctx, sub)
		if err != nil {
			result.Errors = append(result.Errors, fmt.Errorf("coverage relaunch %s: %w", ids.FormatJobID(cj.job.ID), err))
			continue
		}
		mergeRelaunchResult(result, r)
	}
}

// applyCoverageExclusions drops offers on machines the coverage campaign has
// covered, has in flight, or was told to avoid. Vast.ai offers without a
// machine id cannot be checked and are dropped; RunPod offers carry no
// machine identity before create and are checked after create by
// LaunchInstance. A group left with no offers reports
// ErrDistinctMachinesExhausted. A no-op outside a coverage pass.
func applyCoverageExclusions(cfg RelaunchConfig, raw []GroupRawOffers) error {
	c := cfg.coverageCampaign
	if c == nil {
		return nil
	}
	excluded, err := distinctMachineExclusions(cfg.Database, c.ID, c.AvoidMachines)
	if err != nil {
		return fmt.Errorf("coverage exclusion for batch %d: %w", c.ID, err)
	}
	for i := range raw {
		if raw[i].Err != nil || len(raw[i].Offers) == 0 {
			continue
		}
		kept := make([]cloud.Offer, 0, len(raw[i].Offers))
		for _, offer := range raw[i].Offers {
			switch offer.Provider {
			case cloud.ProviderRunpod:
				kept = append(kept, offer)
			case cloud.ProviderVastai:
				key := offerMachineClaimKey(offer)
				if key == "" {
					continue
				}
				if _, skip := excluded[key]; skip {
					continue
				}
				kept = append(kept, offer)
			}
		}
		if len(kept) == 0 {
			raw[i].Err = ErrDistinctMachinesExhausted
		}
		raw[i].Offers = kept
	}
	return nil
}

func mergeRelaunchResult(dst, src *RelaunchResult) {
	if src == nil {
		return
	}
	dst.InstanceIDs = append(dst.InstanceIDs, src.InstanceIDs...)
	dst.Skipped += src.Skipped
	dst.BudgetSkip += src.BudgetSkip
	dst.Errors = append(dst.Errors, src.Errors...)
	if dst.BlockedReason == "" {
		dst.BlockedReason = src.BlockedReason
	}
	for k, v := range src.NotReplacedReasons {
		dst.NotReplacedReasons[k] = v
	}
	for k, v := range src.BudgetBlocked {
		dst.BudgetBlocked[k] = v
	}
	for k, v := range src.JobReasons {
		dst.JobReasons[k] = v
	}
}
