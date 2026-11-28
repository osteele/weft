package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"github.com/osteele/weft/internal/bidding"
	"github.com/osteele/weft/internal/blockkind"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/estimate"
	"github.com/osteele/weft/internal/predictor"
	"math"
	"regexp"
	"sort"
	"strings"
	"time"
)

// PlacementPreparationTimeout bounds database-backed placement preparation.
// Provider quote requests keep their own timeouts.
const PlacementPreparationTimeout = 2 * time.Minute

// AutoPlacementPlan captures planner decisions for one unattended auto pass.
type AutoPlacementPlan struct {
	ReuseAssignments []ReuseAssignment
	LaunchGroups     []LaunchGroup
	LaunchJobIDs     []int64
	// LaunchRateCentsPerHour is the projected aggregate $/hr for new instances
	// implied by this pass's launchable candidate groups.
	LaunchRateCentsPerHour int
	// BlockedReasons carries the sanitized, single-line reason for each job
	// the planner could not place. Use these for display surfaces that need a
	// compact form.
	BlockedReasons map[int64]string
	// BlockedReasonDetails carries the full, untruncated underlying reason
	// (e.g. multi-line vastai stderr) per job ID, suitable for the TUI
	// disclosure expand view and CLI diagnose/show surfaces. Entries are
	// present only when the detail is meaningfully richer than the sanitized
	// BlockedReasons entry — callers should fall back to BlockedReasons when
	// the map has no entry for a job.
	BlockedReasonDetails map[int64]string
	// BlockedReasonFingerprints carries the stable error-class fingerprint
	// (e.g. "vastai/search-offers/400/bad-field:driver_vers") per job ID
	// when applyGroupOffer's offer.Err was a *cloud.ProviderError. Display
	// surfaces use these to coalesce systemic upstream failures across many
	// jobs into one incident headline instead of fragmenting per
	// filter-prefix variation. Empty entries mean "no upstream
	// classification available" and the row keeps today's per-message
	// bucketing.
	BlockedReasonFingerprints map[int64]string
	// BlockedDiagnoses carries what the planner knew when it blocked each
	// job: the structured-diagnosis ingredients (category, the group's own
	// offer search, the filter stage that emptied the set). campaign cannot
	// import blockreason (the import runs the other way), so orchestration
	// composes the blockreason.Diagnosis from this carrier. Entries exist
	// only for planner-blocked jobs; orchestration still owns summary,
	// fingerprint, reuse rejections, and the structural verdict.
	BlockedDiagnoses map[int64]*BlockDiagnosis
}

// PlannerBlockCategory enumerates the block categories only the planner can
// name. orchestration maps these onto the stable blockreason category codes
// (no_offers, offer_fetch_unavailable) that surface in the activity
// snapshot's placement_diagnosis.category.
type PlannerBlockCategory int

const (
	// PlannerBlockNoOffers: the provider search completed and returned
	// nothing, or every returned offer was filtered out.
	PlannerBlockNoOffers PlannerBlockCategory = iota + 1
	// PlannerBlockOfferFetchUnavailable: the market is unknown — the
	// provider search failed or no cached snapshot existed.
	PlannerBlockOfferFetchUnavailable
)

// BlockDiagnosis carries the planner-side diagnosis ingredients for one
// blocked job. FilterStage uses the FilterStats stage codes (FilterStage*
// constants); it is "" unless offers existed and a filter stage emptied the
// set. OffersFound is meaningful only when SearchCompleted. The Survival*
// fields are set only when FilterStage is FilterStageSurvival:
// SurvivalThreshold is the group floor that rejected every offer,
// and SurvivalBestRejected the best predicted survival among the rejects.
type BlockDiagnosis struct {
	Category             PlannerBlockCategory
	Search               cloud.OfferConstraints
	SearchProvider       string
	OffersFound          int
	SearchCompleted      bool
	FilterStage          string
	SurvivalThreshold    float64
	SurvivalBestRejected float64
}

// LaunchGroup captures one launchable candidate group and its projected run-rate cost.
type LaunchGroup struct {
	JobIDs           []int64
	CostPerHourCents int
	Offer            *cloud.Offer
	Priority         int
	// RateCapAuthorized is true when every job in the group carries an
	// explicit hourly-rate cap and the selected offer satisfies all caps.
	// Such a group bypasses the global unattended run-rate soft target.
	RateCapAuthorized bool
}

// AutoPlannerProfile returns the cost/time profile for unattended auto mode.
func AutoPlannerProfile(cfg *config.Config) bidding.ScoreProfile {
	objective := "cost_first"
	if cfg != nil {
		objective = cfg.AutoObjective()
	}
	switch objective {
	case "balanced":
		return bidding.ScoreProfile{ID: "auto_balanced", Weights_: bidding.StrategyWeights{Cost: 1.0, Time: 1.0}}
	case "time_first":
		return bidding.ScoreProfile{ID: "auto_time_first", Weights_: bidding.StrategyWeights{Cost: 0.35, Time: 1.0}}
	default:
		return bidding.ScoreProfile{ID: "auto_cost_first", Weights_: bidding.StrategyWeights{Cost: 1.0, Time: 0.35}}
	}
}

// AutoPlannerOptions returns planner options for unattended auto mode.
// Preparation deadlines are owned by BuildAutoPlacementPlanWithOptions.
func AutoPlannerOptions(cfg *config.Config) PlanOptions {
	opts := defaultPlanOptions()
	if cfg != nil {
		opts.OpportunityCostWeight = cfg.CampaignOpportunityCostWeight()
		opts.MinReliability = cfg.CampaignReliability()
	}
	return opts
}

// BuildAutoPlacementPlan computes a single-pass reuse-vs-launch plan for the
// provided queued jobs. The context is the owning request/pass context: the
// disk-estimation reads inside the planner observe its cancellation, so a
// canceled caller cannot stay blocked on the database or receive a plan that
// was assembled after the request died.
func BuildAutoPlacementPlan(
	ctx context.Context,
	database *sql.DB,
	cfg *config.Config,
	clients []cloud.Client,
	jobs []*db.Job,
	reusable []InstanceCapacity,
	predCfg *predictor.Config,
	overheadModel *estimate.OverheadModel,
	survivalModel *bidding.SurvivalModel,
	minSurvival float64,
) (AutoPlacementPlan, error) {
	return BuildAutoPlacementPlanWithOptions(
		ctx,
		database,
		cfg,
		clients,
		jobs,
		reusable,
		predCfg,
		overheadModel,
		survivalModel,
		minSurvival,
		AutoPlannerOptions(cfg),
	)
}

// BuildAutoPlacementPlanWithOptions computes a single-pass reuse-vs-launch plan
// for the provided queued jobs using explicit planner options.
func BuildAutoPlacementPlanWithOptions(
	ctx context.Context,
	database *sql.DB,
	cfg *config.Config,
	clients []cloud.Client,
	jobs []*db.Job,
	reusable []InstanceCapacity,
	predCfg *predictor.Config,
	overheadModel *estimate.OverheadModel,
	survivalModel *bidding.SurvivalModel,
	minSurvival float64,
	options PlanOptions,
) (AutoPlacementPlan, error) {
	plan := AutoPlacementPlan{BlockedReasons: map[int64]string{}}
	if len(jobs) == 0 {
		return plan, nil
	}
	if err := ctx.Err(); err != nil {
		return plan, err
	}

	groups := GroupByAffinity(jobs, nil)
	groups = SplitGroupsByImage(database, groups)
	groups = ApplyImageMetadataRequirements(cfg, groups)
	ApplyBidLossEscalation(database, groups)
	// The estimator reads the operational database (observed inputs, payload
	// and history sizes) and honors ctx: a canceled pass unwinds here instead
	// of blocking on a connection. Its error is part of the contract — a
	// canceled or failed estimate is returned as an error, never silently
	// degraded into an empty group set that would read as a placement
	// verdict.
	preparationCtx, cancelPreparation := context.WithTimeout(ctx, PlacementPreparationTimeout)
	groups, err := EstimateGroupDisks(preparationCtx, groups, database, nil)
	cancelPreparation()
	if err != nil {
		return plan, fmt.Errorf("estimate placement disk requirements: %w", err)
	}
	if len(groups) == 0 {
		return plan, fmt.Errorf("auto planner produced no groups for %d queued jobs", len(jobs))
	}

	options.preparationTimeout = PlacementPreparationTimeout
	profile := AutoPlannerProfile(cfg)
	minReliability := 0.95
	if cfg != nil {
		minReliability = cfg.CampaignReliability()
	}
	specs := []ProfilePlanSpec{{Profile: profile, CandidateMode: CandidatePlanModeFull}}
	plans := BuildProfilePlansFromSplitRawWithPlanSpecsAndOptions(
		ctx,
		database,
		clients,
		groups,
		options.RawOffers,
		reusable,
		predCfg,
		overheadModel,
		survivalModel,
		specs,
		minReliability,
		minSurvival,
		nil,
		options,
	)
	if err := ctx.Err(); err != nil {
		return AutoPlacementPlan{}, err
	}
	strategyPlan, ok := plans[profile.ID]
	if !ok {
		return plan, fmt.Errorf("auto planner did not return profile %q", profile.ID)
	}
	if strategyPlan.preparationErr != nil {
		return AutoPlacementPlan{}, fmt.Errorf("estimate placement candidate disk requirements: %w", strategyPlan.preparationErr)
	}
	plan.ReuseAssignments = append(plan.ReuseAssignments, strategyPlan.ReuseAssignments...)

	reused := make(map[int64]struct{}, len(strategyPlan.ReuseAssignments))
	for _, assignment := range strategyPlan.ReuseAssignments {
		if assignment.Job != nil {
			reused[assignment.Job.ID] = struct{}{}
		}
	}

	// Classify actual execution groups: parallel splits can have different
	// offer outcomes that their aggregate display projection cannot represent.
	classificationGroups, classificationOffers := groups, strategyPlan.DisplayOffers
	if candidate := strategyPlan.NewCandidate; candidate != nil {
		classificationGroups, classificationOffers = candidate.Groups, candidate.Offers
	}
	for i, group := range classificationGroups {
		if len(group.Jobs) == 0 {
			continue
		}
		offer := GroupOffer{}
		if i < len(classificationOffers) {
			offer = classificationOffers[i]
		}
		applyGroupOffer(&plan, group, offer, reused, minReliability)
	}
	plan.LaunchGroups = buildLaunchGroups(strategyPlan.NewCandidate, reused)
	// Every job must leave the planner classified as reuse, launch, or blocked
	// by a concrete offer/capacity reason. A missing classification is an
	// internal planner defect, not a user-facing placement reason.
	launchedIDs := make(map[int64]struct{}, 16)
	for _, lg := range plan.LaunchGroups {
		for _, id := range lg.JobIDs {
			launchedIDs[id] = struct{}{}
		}
	}
	var unclassified []int64
	for _, job := range jobs {
		if job == nil {
			continue
		}
		if _, ok := reused[job.ID]; ok {
			continue
		}
		if _, ok := launchedIDs[job.ID]; ok {
			continue
		}
		if _, ok := plan.BlockedReasons[job.ID]; ok {
			continue
		}
		unclassified = append(unclassified, job.ID)
	}
	if len(unclassified) > 0 {
		return plan, fmt.Errorf("auto planner left queued jobs unclassified: %v", unclassified)
	}
	plan.LaunchRateCentsPerHour = 0
	for _, group := range plan.LaunchGroups {
		plan.LaunchRateCentsPerHour += group.CostPerHourCents
		plan.LaunchJobIDs = append(plan.LaunchJobIDs, group.JobIDs...)
	}

	sortLaunchJobIDsByScheduling(plan.LaunchJobIDs, jobs)
	if err := ctx.Err(); err != nil {
		return AutoPlacementPlan{}, err
	}
	return plan, nil
}

func buildLaunchGroups(candidate *CandidateResult, reused map[int64]struct{}) []LaunchGroup {
	if candidate == nil || len(candidate.Groups) == 0 || len(candidate.Offers) == 0 {
		return nil
	}
	launchGroups := make([]LaunchGroup, 0, len(candidate.Groups))
	for idx, group := range candidate.Groups {
		if idx < 0 || idx >= len(candidate.Offers) {
			continue
		}
		groupOffer := candidate.Offers[idx]
		if groupOffer.Err != nil || groupOffer.Offer == nil {
			continue
		}
		jobIDs := make([]int64, 0, len(group.Jobs))
		for _, job := range group.Jobs {
			if job == nil {
				continue
			}
			if _, ok := reused[job.ID]; ok {
				continue
			}
			jobIDs = append(jobIDs, job.ID)
		}
		if len(jobIDs) == 0 {
			continue
		}
		sort.SliceStable(jobIDs, func(i, j int) bool {
			return db.SchedulingLess(jobByID(group.Jobs, jobIDs[i]), jobByID(group.Jobs, jobIDs[j]))
		})
		launchGroups = append(launchGroups, LaunchGroup{
			JobIDs:            jobIDs,
			CostPerHourCents:  int(math.Round(groupOffer.Offer.CostPerHour * 100)),
			Offer:             groupOffer.Offer,
			Priority:          maxJobPriority(group.Jobs),
			RateCapAuthorized: launchGroupHasAuthorizedRateCap(group, *groupOffer.Offer),
		})
	}
	return launchGroups
}

func maxJobPriority(jobs []*db.Job) int {
	maxPriority := 0
	for _, job := range jobs {
		if job != nil && job.Priority > maxPriority {
			maxPriority = job.Priority
		}
	}
	return maxPriority
}

func sortLaunchJobIDsByScheduling(jobIDs []int64, jobs []*db.Job) {
	sort.SliceStable(jobIDs, func(i, j int) bool {
		return db.SchedulingLess(jobByID(jobs, jobIDs[i]), jobByID(jobs, jobIDs[j]))
	})
}

func jobByID(jobs []*db.Job, id int64) *db.Job {
	for _, job := range jobs {
		if job != nil && job.ID == id {
			return job
		}
	}
	return &db.Job{ID: id}
}

func applyGroupOffer(plan *AutoPlacementPlan, group InstanceGroup, offer GroupOffer, reused map[int64]struct{}, minReliability float64) {
	launchable := offer.Offer != nil && offer.Err == nil
	rawReason := ""
	fingerprint := ""
	if !launchable {
		if offer.Err != nil {
			rawReason = offer.Err.Error()
			fingerprint = cloud.FingerprintOf(offer.Err)
			var imageErr *ImagePrestartFailureError
			if errors.As(offer.Err, &imageErr) {
				fingerprint = imageErr.Fingerprint()
			}
		} else {
			constraintStr := FormatOfferConstraints(offerConstraintsForGroup(group, minReliability))
			rawReason = offer.FilterStats.NoOffersDetail(constraintStr)
			// Empty-after-filter is itself a categorized failure; coalesce
			// jobs that share the same filter-stage failure into one incident
			// even though the constraint strings differ across groups.
			fingerprint = filterStatsFingerprint(offer.FilterStats)
		}
	}
	compact := SanitizeBlockedReason(rawReason)
	full := strings.TrimSpace(rawReason)
	// Whether the full text actually adds information beyond the compact form
	// (it does when SanitizeBlockedReason collapsed multiple lines or hit the
	// 240-char cap). Offer-fetch failures are intentionally preserved even
	// when single-line: the compact line tells users the market is unknown,
	// while the detail carries the concrete provider/cache cause.
	detailAddsInfo := full != "" && full != compact &&
		(strings.ContainsRune(full, '\n') || len(full) > len(compact) || errors.Is(offer.Err, ErrOfferSnapshotUnavailable))
	detail := full
	if errors.Is(offer.Err, ErrOfferSnapshotUnavailable) {
		detail = offerFetchUnavailableDetail(full)
	}
	var diagnosis *BlockDiagnosis
	if !launchable {
		diagnosis = blockDiagnosisForGroupOffer(group, offer, minReliability)
	}
	for _, job := range group.Jobs {
		if job == nil {
			continue
		}
		if _, ok := reused[job.ID]; ok {
			continue
		}
		if !launchable {
			plan.BlockedReasons[job.ID] = "planner: " + compact
			if detailAddsInfo {
				if plan.BlockedReasonDetails == nil {
					plan.BlockedReasonDetails = map[int64]string{}
				}
				plan.BlockedReasonDetails[job.ID] = detail
			}
			if fingerprint != "" {
				if plan.BlockedReasonFingerprints == nil {
					plan.BlockedReasonFingerprints = map[int64]string{}
				}
				plan.BlockedReasonFingerprints[job.ID] = fingerprint
			}
			if diagnosis != nil {
				if plan.BlockedDiagnoses == nil {
					plan.BlockedDiagnoses = map[int64]*BlockDiagnosis{}
				}
				plan.BlockedDiagnoses[job.ID] = diagnosis
			}
		}
	}
}

// blockDiagnosisForGroupOffer records what the planner knew when it blocked
// the group: why the market failed (search emptied by a filter stage vs. the
// fetch itself failing) and the constraints this group's search ran with. It
// never parses a reason string; every field comes from the offer error or the
// FilterStats counters.
func blockDiagnosisForGroupOffer(group InstanceGroup, offer GroupOffer, minReliability float64) *BlockDiagnosis {
	d := &BlockDiagnosis{
		Search:         offerConstraintsForGroup(group, minReliability),
		SearchProvider: strings.TrimSpace(group.Provider),
	}
	if offer.Err != nil {
		// Only a failed fetch leaves the market unknown. Errors raised after a
		// completed search (image pre-start blocks, machine-affinity or
		// distinct-machine exhaustion) say nothing about the market and carry
		// no category.
		if errors.Is(offer.Err, ErrOfferSnapshotUnavailable) {
			d.Category = PlannerBlockOfferFetchUnavailable
		}
		return d
	}
	d.Category = PlannerBlockNoOffers
	d.SearchCompleted = true
	d.OffersFound = offer.FilterStats.RawCount
	d.FilterStage = filterStageCode(offer.FilterStats)
	if d.FilterStage == FilterStageSurvival && offer.FilterStats.SurvivalThreshold > 0 {
		d.SurvivalThreshold = offer.FilterStats.SurvivalThreshold
		d.SurvivalBestRejected = offer.FilterStats.BestRejectedSurvival
	}
	return d
}

func offerFetchUnavailableDetail(reason string) string {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return ""
	}
	const prefix = "offer fetch unavailable"
	if detail, ok := strings.CutPrefix(reason, prefix+":"); ok {
		return strings.TrimSpace(detail)
	}
	return reason
}

// Filter stage codes for the OfferFilterStats stages, in pipeline order. They
// surface verbatim in placement_diagnosis.filter_stage.
const (
	FilterStagePlatform         = "platform"
	FilterStageAuthorizedTarget = "authorized_target"
	FilterStageSKUMemory        = "sku_memory"
	FilterStageVRAM             = "vram"
	FilterStageGPUCount         = "gpu_count"
	FilterStageHostRAM          = "host_ram"
	FilterStageInterconnect     = "interconnect"
	FilterStageCUDA             = "cuda"
	FilterStageProviderDriver   = "provider_driver"
	FilterStageForwardCompat    = "forward_compat_driver"
	FilterStageTorchArch        = "torch_arch"
	FilterStageHourlyRateCap    = "hourly_rate_cap"
	FilterStageSurvival         = "survival"
)

// filterStageCode returns the stage that emptied the offer set: the stage
// that removed offers and left none. It returns "" when the search returned
// nothing or no stage shows that evidence. A remaining-count of zero alone is
// not evidence: stages after the one that emptied the set never ran, so their
// counters read zero too.
func filterStageCode(s OfferFilterStats) string {
	if s.RawCount == 0 {
		return ""
	}
	for _, stage := range []struct {
		code             string
		removed, remains int
	}{
		{FilterStagePlatform, s.PlatformFiltered, s.AfterPlatform},
		{FilterStageAuthorizedTarget, s.AuthorizedTargetFiltered, s.AfterAuthorizedTarget},
		{FilterStageSKUMemory, s.SKUMemoryFiltered, s.AfterSKUMemory},
		{FilterStageVRAM, s.VRAMFiltered, s.AfterVRAM},
		{FilterStageGPUCount, s.GPUCountFiltered, s.AfterGPUCount},
		{FilterStageHostRAM, s.HostRAMFiltered, s.AfterHostRAM},
		{FilterStageInterconnect, s.InterconnectFiltered, s.AfterInterconnect},
		{FilterStageCUDA, s.CUDAFiltered, s.AfterCUDA},
		{FilterStageProviderDriver, s.ProviderCompatibilityFiltered, s.AfterProvider},
		{FilterStageForwardCompat, s.ForwardCompatFiltered, s.AfterForward},
		{FilterStageTorchArch, s.TorchArchFiltered, s.AfterTorchArch},
		{FilterStageHourlyRateCap, s.HourlyRateFiltered, s.AfterHourlyRate},
		{FilterStageSurvival, s.SurvivalRejected, s.AfterSurvival},
	} {
		if stage.removed > 0 && stage.remains == 0 {
			return stage.code
		}
	}
	return ""
}

// filterStatsFingerprint maps the OfferFilterStats post-filter outcome to a
// stable coalescing key. Returns "" when the stats don't identify a
// categorical failure stage (so the caller falls back to today's per-message
// bucketing).
func filterStatsFingerprint(s OfferFilterStats) string {
	switch {
	case s.RawCount == 0:
		return "vastai/search-offers/empty-result:no-offers"
	// Platform and target authorization precede memory checks, so their
	// rejections carry no VRAM-stage evidence.
	case s.PlatformFiltered > 0 && s.AfterPlatform == 0:
		return "vastai/search-offers/empty-result:platform"
	case s.AuthorizedTargetFiltered > 0 && s.AfterAuthorizedTarget == 0:
		return "vastai/search-offers/empty-result:authorized-target"
	case s.SKUMemoryFiltered > 0 && s.AfterSKUMemory == 0:
		return "vastai/search-offers/empty-result:sku-memory"
	case s.AfterVRAM == 0:
		return "vastai/search-offers/empty-result:vram"
	case s.AfterCUDA == 0:
		return "vastai/search-offers/empty-result:cuda"
	case s.ProviderCompatibilityFiltered > 0 && s.AfterProvider == 0:
		return "vastai/search-offers/empty-result:provider-driver"
	case s.ForwardCompatFiltered > 0 && s.AfterForward == 0:
		return "vastai/search-offers/empty-result:forward-compat-driver"
	case (s.TorchArchMinCap != "" || s.TorchArchMaxCap != "") && s.AfterTorchArch == 0:
		return "vastai/search-offers/empty-result:torch-arch"
	case s.HourlyRateCapCents > 0 && s.AfterHourlyRate == 0:
		return "vastai/search-offers/empty-result:hourly-rate-cap"
	case s.AfterSurvival == 0:
		return "vastai/search-offers/empty-result:survival"
	}
	return ""
}

// SanitizeBlockedReason collapses multi-line errors (e.g. Python tracebacks
// bubbled up from the vastai CLI, or wrapped S3 upload failures) into a compact
// single-line summary suitable for TUI display and oplog details. It keeps the
// first non-empty line and appends the final exception-style line when present,
// then truncates to a reasonable length.
func SanitizeBlockedReason(reason string) string {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return reason
	}
	lines := strings.Split(reason, "\n")
	first := ""
	last := ""
	for _, ln := range lines {
		ln = strings.TrimSpace(ln)
		if ln == "" {
			continue
		}
		if first == "" {
			first = ln
		}
		last = ln
	}
	summary := first
	if last != "" && last != first && looksLikeExceptionLine(last) {
		summary = first + " … " + last
	}
	summary = strings.ReplaceAll(summary, "provider returned success=false: provider rejected request", "provider rejected request")
	summary = NormalizeBlockedReasonWording(summary)
	summary = strings.ReplaceAll(summary,
		"There are no longer any instances available with the requested specifications. Please refresh and try again.",
		"requested instance type is no longer available; Weft will retry with fresh offers")
	if isRetryableCreateProviderRejection(summary) && !strings.Contains(summary, "Weft will retry with fresh offers") {
		summary += "; Weft will retry with fresh offers"
	}
	summary = blockkind.NormalizeOfferFetchUnavailable(summary)
	summary = strings.TrimRight(summary, ".;")
	const maxLen = 240
	if len(summary) > maxLen {
		summary = summary[:maxLen-1] + "…"
	}
	return summary
}

var survivalRequiredPercentPattern = regexp.MustCompile(`< required ([0-9]+(?:\.[0-9]+)?%)`)

// NormalizeBlockedReasonWording updates legacy persisted wording without
// otherwise compacting or truncating the reason. Detail renderers use this to
// keep historical structured evidence consistent with current CLI language.
func NormalizeBlockedReasonWording(reason string) string {
	if !strings.Contains(strings.ToLower(reason), "survival") {
		return reason
	}
	return survivalRequiredPercentPattern.ReplaceAllString(reason, "< $1")
}

func isRetryableCreateProviderRejection(reason string) bool {
	reason = strings.ToLower(reason)
	return strings.Contains(reason, "provider rejected request") &&
		strings.Contains(reason, "create-instance")
}

func looksLikeExceptionLine(s string) bool {
	// Heuristic: Python exception lines are "pkg.Error: message" — a
	// colon-separated identifier prefix with no spaces before the colon.
	idx := strings.Index(s, ":")
	if idx <= 0 {
		return false
	}
	prefix := s[:idx]
	if strings.ContainsAny(prefix, " \t") {
		return false
	}
	return strings.Contains(prefix, "Error") || strings.Contains(prefix, "Exception")
}
