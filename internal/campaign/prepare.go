package campaign

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"log/slog"
	"sort"
)

// bidLossEscalationThreshold is the number of consecutive interruptible
// launches a job may lose (orphaned or preempted attempts) before the next
// launch for its group searches on-demand offers instead of placing another
// bid. Motivated by the wj3741 incident: the job was orphaned 16 consecutive
// times on bid instances that kept getting outbid, with no escape hatch.
// Escalation is per-launch-attempt — a successful on-demand run breaks the
// consecutive chain, so subsequent launches may bid again.
const bidLossEscalationThreshold = 3

// ApplyBidLossEscalation marks groups whose preemptible jobs have repeatedly
// lost interruptible instances so the next offer search goes on-demand (see
// bidLossEscalationThreshold and offerConstraintsForGroup). It only ever
// reduces the interruptible opt-in; groups without preemptible jobs are
// untouched, and on-demand is never converted to a bid.
func ApplyBidLossEscalation(database *sql.DB, groups []InstanceGroup) {
	if database == nil {
		return
	}
	for i := range groups {
		g := &groups[i]
		if !g.HasPreemptibleJob() {
			continue
		}
		for _, job := range g.Jobs {
			if job == nil || !job.UsesPreemptiblePlacement() {
				continue
			}
			n, err := db.ConsecutiveInterruptibleOrphans(database, job.ID)
			if err != nil {
				slog.Warn("bid-loss escalation check failed", "component", "campaign", "job", job.ID, "error", err)
				continue
			}
			if n >= bidLossEscalationThreshold {
				g.EscalateToOnDemand = true
				slog.Info(
					"bid-loss escalation: consecutive bid instances lost — searching on-demand",
					"component", "campaign", "job", job.ID, "consecutive_losses", n,
					"threshold", bidLossEscalationThreshold,
				)
				break
			}
		}
	}
}

// PrepareGroups builds launch-ready instance groups from a list of jobs:
// groups by GPU affinity, filters by GPU class, splits by Docker image,
// and estimates disk needs. ctx is the owning request context: the disk
// estimation inside observes its cancellation, and a canceled or failed
// estimate is reported as an error instead of an empty group set.
func PrepareGroups(ctx context.Context, jobs []*db.Job, database *sql.DB, gpuFilter string, r2Client *r2.Client) ([]InstanceGroup, error) {
	return PrepareGroupsWithConfig(ctx, jobs, database, nil, gpuFilter, r2Client)
}

func PrepareGroupsWithConfig(ctx context.Context, jobs []*db.Job, database *sql.DB, cfg *config.Config, gpuFilter string, r2Client *r2.Client) ([]InstanceGroup, error) {
	groups := GroupByAffinity(jobs, dataloc.LookupCachedModelSize)
	groups = FilterByGPUClass(groups, gpuFilter)
	groups = SplitGroupsByImage(database, groups)
	groups = ApplyImageMetadataRequirements(cfg, groups)
	ApplyBidLossEscalation(database, groups)
	// A failed or canceled estimate is an error, not "no groups": callers
	// must refuse the launch instead of silently proceeding with nothing.
	groups, err := EstimateGroupDisks(ctx, groups, database, r2Client)
	if err != nil {
		return nil, fmt.Errorf("estimate placement disk requirements: %w", err)
	}
	return groups, nil
}

// FlattenGroupJobs collects all jobs from the given groups, sorted by ID.
func FlattenGroupJobs(groups []InstanceGroup) []*db.Job {
	var jobs []*db.Job
	for _, g := range groups {
		jobs = append(jobs, g.Jobs...)
	}
	sort.Slice(jobs, func(i, j int) bool { return jobs[i].ID < jobs[j].ID })
	return jobs
}
