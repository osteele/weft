package orchestration

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"log/slog"
	"strings"
	"sync"
	"time"
)

var autoPilotBuildCloudClients = BuildCloudClients

func buildAutoPlacementPlan(
	ctx context.Context,
	database *sql.DB,
	cfg *config.Config,
	jobs []*db.Job,
	reusable []campaign.InstanceCapacity,
) (campaign.AutoPlacementPlan, error) {
	return buildAutoPlacementPlanWithOptions(ctx, database, cfg, jobs, reusable, campaign.AutoPlannerOptions(cfg))
}

func buildAutoPlacementPlanWithOptions(
	ctx context.Context,
	database *sql.DB,
	cfg *config.Config,
	jobs []*db.Job,
	reusable []campaign.InstanceCapacity,
	options campaign.PlanOptions,
) (campaign.AutoPlacementPlan, error) {
	if cfg == nil {
		var err error
		cfg, err = config.Load()
		if err != nil {
			return campaign.AutoPlacementPlan{}, err
		}
	}
	clients, err := autoPilotBuildCloudClients(cfg)
	if err != nil {
		clients = nil
	}
	predCfg := buildPredictorConfig(cfg)
	overheadModel := buildOverheadModel(database)
	survivalModel := buildSurvivalModel(database)
	return campaign.BuildAutoPlacementPlanWithOptions(
		ctx,
		database,
		cfg,
		clients,
		jobs,
		reusable,
		&predCfg,
		overheadModel,
		survivalModel,
		0,
		options,
	)
}

type autoPilotOfferSnapshotEntry struct {
	raw       campaign.GroupRawOffers
	fetchedAt time.Time
}

// autoPilotOfferPreparationTimeout bounds the offer snapshot's disk
// estimation and candidate grouping.
var autoPilotOfferPreparationTimeout = campaign.PlacementPreparationTimeout

// autoPilotOfferQueueReadTimeout bounds the offer snapshot's queue reads. It
// is separate from the preparation bound so a slow read cannot spend
// estimation's budget, and finite so a read stalled waiting for a database
// connection fails the snapshot and lets planning fall back to live offers.
var autoPilotOfferQueueReadTimeout = campaign.PlacementPreparationTimeout

// autoPilotPlannerOptions returns the pass's planner options, carrying the
// cached offer snapshot when it is available. The snapshot only pre-fetches
// offers: when it fails while the pass is still live, the pass plans with live
// offers and runs its own bounded disk estimate, so a slow snapshot never
// blocks inventory placement or rental planning. Cancellation of the pass
// itself is still returned.
func autoPilotPlannerOptions(ctx context.Context, database *sql.DB, cfg *config.Config, scopedJobs []*db.Job) (campaign.PlanOptions, error) {
	options, err := buildAutoPilotCachedOfferOptions(ctx, database, cfg, scopedJobs)
	if err == nil {
		return options, nil
	}
	if ctx.Err() != nil {
		return options, err
	}
	slog.Warn("autopilot offer snapshot unavailable; planning with live offers",
		"component", "autopilot", "error", err)
	return campaign.AutoPlannerOptions(cfg), nil
}

var autoPilotOfferSnapshotCache = struct {
	sync.Mutex
	entries map[string]autoPilotOfferSnapshotEntry
}{
	entries: make(map[string]autoPilotOfferSnapshotEntry),
}

func buildAutoPilotCachedOfferOptions(ctx context.Context, database *sql.DB, cfg *config.Config, scopedJobs []*db.Job) (campaign.PlanOptions, error) {
	options := campaign.AutoPlannerOptions(cfg)
	raw, err := fetchAutoPilotOfferSnapshot(ctx, database, cfg, scopedJobs)
	if err != nil {
		return options, err
	}
	if len(raw) == 0 {
		return options, nil
	}
	options.RawOffers = raw
	options.CachedOffersOnly = true
	return options, nil
}

func fetchAutoPilotOfferSnapshot(ctx context.Context, database *sql.DB, cfg *config.Config, scopedJobs []*db.Job) ([]campaign.GroupRawOffers, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if database == nil || cfg == nil {
		return nil, nil
	}
	groups, err := autoPilotOfferSnapshotGroups(ctx, database, cfg, scopedJobs)
	if err != nil {
		return nil, err
	}
	if len(groups) == 0 {
		return nil, nil
	}
	minReliability := cfg.CampaignReliability()
	ttl := cfg.AutopilotOfferSnapshotTTL()
	if cached, ok := cachedAutoPilotRawOffers(groups, minReliability, ttl); ok {
		return cached, nil
	}

	clients, err := autoPilotBuildCloudClients(cfg)
	if err != nil || len(clients) == 0 {
		return fallbackAutoPilotRawOffers(groups, minReliability, ttl, err), nil
	}
	raw := campaign.FetchGroupRawOffers(clients, groups, minReliability)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	now := time.Now()
	autoPilotOfferSnapshotCache.Lock()
	for _, groupRaw := range raw {
		if groupRaw.Err != nil {
			continue
		}
		key := campaign.GroupRawOfferCacheKey(groupRaw.Group, minReliability)
		autoPilotOfferSnapshotCache.entries[key] = autoPilotOfferSnapshotEntry{
			raw:       cloneGroupRawOffers(groupRaw),
			fetchedAt: now,
		}
	}
	autoPilotOfferSnapshotCache.Unlock()

	for i := range raw {
		if raw[i].Err == nil {
			continue
		}
		if cached, ok := cachedAutoPilotRawOffer(raw[i].Group, minReliability, ttl); ok {
			raw[i] = cached
		} else {
			raw[i].Err = fmt.Errorf("%w: %v", campaign.ErrOfferSnapshotUnavailable, raw[i].Err)
		}
	}
	return raw, nil
}

func autoPilotOfferSnapshotGroups(ctx context.Context, database *sql.DB, cfg *config.Config, scopedJobs []*db.Job) ([]campaign.InstanceGroup, error) {
	scoped := make(map[int64]struct{}, len(scopedJobs))
	for _, job := range scopedJobs {
		if job != nil {
			scoped[job.ID] = struct{}{}
		}
	}
	readCtx, cancelRead := context.WithTimeout(ctx, autoPilotOfferQueueReadTimeout)
	movingJobs, err := db.JobIDsWithOpenMoveOrPlacementIntents(readCtx, database)
	if err != nil {
		cancelRead()
		return nil, fmt.Errorf("read active placement intents: %w", err)
	}
	unplacedJobs, err := db.ListUnplacedJobs(readCtx, database)
	cancelRead()
	if err != nil {
		return nil, fmt.Errorf("read unplaced jobs: %w", err)
	}
	candidates := make([]*db.Job, 0, len(unplacedJobs))
	for _, job := range unplacedJobs {
		if job == nil || !job.IsUnplacedAwaitingPlacement() || job.HasTag(db.TagInventory) {
			continue
		}
		if _, moving := movingJobs[job.ID]; moving {
			continue
		}
		if len(scoped) > 0 {
			if _, ok := scoped[job.ID]; !ok {
				continue
			}
		}
		candidates = append(candidates, job)
	}
	groups := campaign.GroupByAffinity(candidates, nil)
	groups = campaign.SplitGroupsByImage(database, groups)
	groups = campaign.ApplyImageMetadataRequirements(cfg, groups)
	campaign.ApplyBidLossEscalation(database, groups)
	// The preparation bound covers disk estimation and candidate grouping, as
	// it does in the planner: the queue reads above have their own bound and
	// must not spend this budget.
	ctx, cancel := context.WithTimeout(ctx, autoPilotOfferPreparationTimeout)
	defer cancel()
	diskSession := campaign.NewDiskEstimationSession(ctx, database, nil)
	groups, err = diskSession.EstimateGroupDisks(groups)
	if err != nil {
		return nil, fmt.Errorf("estimate placement disk requirements: %w", err)
	}
	return uniqueAutoPilotOfferSnapshotGroups(ctx, diskSession, groups, cfg.CampaignReliability())
}

func uniqueAutoPilotOfferSnapshotGroups(ctx context.Context, diskSession *campaign.DiskEstimationSession, groups []campaign.InstanceGroup, minReliability float64) ([]campaign.InstanceGroup, error) {
	merged, packed, parallel, groupingErr := campaign.CandidateGroupings(groups, diskSession.DiskEstimator())
	if groupingErr != nil {
		slog.Warn("candidate disk estimate unavailable; retaining independently qualified groups",
			"component", "disk", "error", groupingErr)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := diskSession.Err(); err != nil {
		return nil, fmt.Errorf("candidate grouping disk requirements: %w", err)
	}
	candidates := make([]campaign.InstanceGroup, 0, len(groups)*4)
	candidates = append(candidates, groups...)
	candidates = append(candidates, merged...)
	candidates = append(candidates, packed...)
	candidates = append(candidates, parallel...)

	seen := make(map[string]struct{}, len(candidates))
	out := make([]campaign.InstanceGroup, 0, len(candidates))
	for _, group := range candidates {
		key := campaign.GroupRawOfferCacheKey(group, minReliability)
		if strings.TrimSpace(key) == "" {
			continue
		}
		if _, ok := seen[key]; ok {
			continue
		}
		seen[key] = struct{}{}
		out = append(out, group)
	}
	return out, nil
}

func cachedAutoPilotRawOffers(groups []campaign.InstanceGroup, minReliability float64, ttl time.Duration) ([]campaign.GroupRawOffers, bool) {
	raw := make([]campaign.GroupRawOffers, 0, len(groups))
	for _, group := range groups {
		cached, ok := cachedAutoPilotRawOffer(group, minReliability, ttl)
		if !ok {
			return nil, false
		}
		raw = append(raw, cached)
	}
	return raw, true
}

func cachedAutoPilotRawOffer(group campaign.InstanceGroup, minReliability float64, ttl time.Duration) (campaign.GroupRawOffers, bool) {
	key := campaign.GroupRawOfferCacheKey(group, minReliability)
	autoPilotOfferSnapshotCache.Lock()
	entry, ok := autoPilotOfferSnapshotCache.entries[key]
	autoPilotOfferSnapshotCache.Unlock()
	if !ok {
		return campaign.GroupRawOffers{}, false
	}
	if ttl <= 0 || time.Since(entry.fetchedAt) >= ttl {
		return campaign.GroupRawOffers{}, false
	}
	raw := cloneGroupRawOffers(entry.raw)
	raw.Group = group
	return raw, true
}

func fallbackAutoPilotRawOffers(groups []campaign.InstanceGroup, minReliability float64, ttl time.Duration, fetchErr error) []campaign.GroupRawOffers {
	raw := make([]campaign.GroupRawOffers, 0, len(groups))
	for _, group := range groups {
		if cached, ok := cachedAutoPilotRawOffer(group, minReliability, ttl); ok {
			raw = append(raw, cached)
			continue
		}
		err := campaign.ErrOfferSnapshotUnavailable
		if fetchErr != nil {
			err = fmt.Errorf("%w: %v", err, fetchErr)
		}
		raw = append(raw, campaign.GroupRawOffers{Group: group, Err: err})
	}
	return raw
}

func cloneGroupRawOffers(raw campaign.GroupRawOffers) campaign.GroupRawOffers {
	raw.Offers = append([]cloud.Offer(nil), raw.Offers...)
	return raw
}

func mergeCachedOfferOptions(base campaign.PlanOptions, snapshot campaign.PlanOptions) campaign.PlanOptions {
	base.RawOffers = snapshot.RawOffers
	base.CachedOffersOnly = snapshot.CachedOffersOnly
	if base.OpportunityCostWeight <= 0 {
		base.OpportunityCostWeight = snapshot.OpportunityCostWeight
	}
	if len(base.InitialClaimedMachines) == 0 {
		base.InitialClaimedMachines = snapshot.InitialClaimedMachines
	}
	if len(base.MachineAffinity) == 0 {
		base.MachineAffinity = snapshot.MachineAffinity
	}
	return base
}
