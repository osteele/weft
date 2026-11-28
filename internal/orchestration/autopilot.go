package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/explain"
	"github.com/osteele/weft/internal/gpucatalog"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/queueblock"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/retrypolicy"
	weftsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/vastai"
)

type GroupedAutoPilotResult struct {
	Placed        int
	Rebalanced    int
	Launched      int
	AutoReplanned int
	ReuseFilled   int
	OverloadMoved int
	// PoolRelocated counts automatic pool relocation progress: handoffs
	// opened plus handoffs whose durable phase advanced in this pass.
	PoolRelocated int
	LaunchedClass string
	// BlockedReasons holds the authoritative one-line reason per still-unplaced
	// job (back-compat flat form).
	BlockedReasons map[int64]string
	// StructuredBlocked holds the full launch/reuse breakdown for jobs whose
	// blocker is a placement-avenue failure. Single-cause blockers
	// (preconditions, cooldowns) are absent — their BlockedReasons entry is
	// already the whole story.
	StructuredBlocked map[int64]*blockreason.Structured
	// Recheck is the settled aggregate recheck need for the pass's blocked
	// jobs. nil means the pass never settled verdicts (early error return, no
	// blockers reached the epilogue) and the caller must classify the
	// BlockedReasons strings itself.
	Recheck *blockreason.RecheckNeed
}

// recheckNeed returns the settled typed need, or false when the pass never
// computed one (the caller must fall back to string classification).
func (r *GroupedAutoPilotResult) recheckNeed() (blockreason.RecheckNeed, bool) {
	if r == nil || r.Recheck == nil {
		return blockreason.RecheckNone, false
	}
	return *r.Recheck, true
}

var autoPilotBuildPlan = buildAutoPlacementPlan
var autoPilotBuildPlanWithOptions = buildAutoPlacementPlanWithOptions

// autoPilotCheckProviderCreditHealth is overridable in tests; it gates the
// pre-launch path so the autopilot stops calling provider create endpoints
// when all enabled provider accounts are out of credit.
var autoPilotCheckProviderCreditHealth = CheckProviderCreditHealth

var autoPilotRelaunch = RelaunchOrphanedJobs
var autoPilotSubmitJobsToInstance = campaign.SubmitJobsToInstance
var autoPilotSendSuccessHandoff = controlplane.SendSuccessHandoff

const deferredDemandHandoffWindow = 2 * time.Minute

// autoPilotPlaceOnPremBeforeRental is overridable in tests; the real pass
// probes inventory hosts for bounded live metrics.
var autoPilotPlaceOnPremBeforeRental = placeOnPremBeforeRental

// autoPilotLoadOnPremHostNames and autoPilotCollectOnPremMetrics seam the
// bounded metrics collection behind the on-prem pre-rental pass (mirroring
// the rental_onprem_rebalance hooks) so tests can drive the real scorer
// without SSH.
var autoPilotLoadOnPremHostNames = placement.LoadHostNames
var autoPilotCollectOnPremMetrics = placement.CollectMetrics
var autoPilotLaunchMoveIntentRetry = launchMoveIntentRetry
var autoPilotDrainOverloadedInventoryHosts = drainOverloadedInventoryHosts
var autoPilotRelocateCordonedPoolJobs = relocateCordonedPoolJobsForPass
var autoPilotRebalanceQueuedRentalJobsToOnPrem = rebalanceQueuedRentalJobsToOnPrem
var autoPilotRebalanceQueuedJobsAcrossInstances = RebalanceQueuedJobsAcrossInstances
var autoPilotFillReusableInstances = fillReusableInstances
var autoReplanUnplaceQueuedJob = ops.UnplaceQueuedJob
var autoPilotPublishCheckpointToR2 = campaign.PublishCheckpointToR2

// autoPilotFilterRentalNeedsReady removes rental --needs consumers whose
// producer's exact attempt has no positively verified R2 publication before
// any rental-planning side effect. A var so tests can observe the filter.
var autoPilotFilterRentalNeedsReady = campaign.FilterRentalNeedsReady

// autoPilotBuildR2Client builds the pass's R2 client from config. A var so
// tests can point the pass at a fixture transport.
var autoPilotBuildR2Client = BuildR2Client

var needsDeferralState = struct {
	sync.Mutex
	reasons map[int64]string
}{reasons: map[int64]string{}}

// autoReplanConfigEnabled reports whether the autopilot should run
// AutoReplanStuckInventoryDispatch this pass. Wrapped in a var so tests
// can swap it without touching the on-disk config.
var autoReplanConfigEnabled = func() bool {
	cfg, err := config.Load()
	if err != nil {
		// Conservative on config-load failure: behave as if disabled
		// rather than silently changing job placement.
		return false
	}
	return cfg.AutoReplanStuckInventoryDispatchEnabled()
}

// placementIntentProtectionWindow shields freshly-opened intents from
// auto-prune; it must exceed a healthy relaunch's offer-search →
// instance-create window (a few seconds typically, up to ~90s under load).
const placementIntentProtectionWindow = 5 * time.Minute

const autoPublishCheckpointCooldown = 10 * time.Minute

// RunGroupedAutoPilotPass runs one ungated autopilot pass. needs is how the
// pass learns rental --needs readiness: a sustained loop passes
// campaign.ObserveNeeds with the observer it owns, so the pass never waits
// on R2 before planning; see campaign.FilterRentalNeedsReady.
func RunGroupedAutoPilotPass(ctx context.Context, database *sql.DB, scopedJobs []*db.Job, needs campaign.NeedsSource) (out *GroupedAutoPilotResult, outErr error) {
	return runGroupedAutoPilotPassWithOptions(ctx, database, scopedJobs, campaign.PlanOptions{}, needs)
}

func autoPublishMissingCheckpoints(ctx context.Context, database *sql.DB, cfg *config.Config, r2Client *r2.Client, jobs []*db.Job) (int, map[int64]string, error) {
	reasons := make(map[int64]string)
	if database == nil || cfg == nil || !cfg.AutoPublishCheckpointsEnabled() {
		return 0, reasons, nil
	}
	if r2Client == nil {
		for _, job := range jobs {
			if jobNeedsCheckpoint(job) {
				reasons[job.ID] = "checkpoint auto-publish deferred: R2 is not configured"
			}
		}
		return 0, reasons, nil
	}
	maxBytes := cfg.AutoPublishCheckpointMaxBytes()
	now := time.Now()
	var published int
	for _, job := range jobs {
		if job == nil || job.HasTag(db.TagInventory) || job.EffectiveStatus() != db.StatusQueued {
			continue
		}
		for _, raw := range job.Inputs {
			asset, ok := dataloc.ParseAssetRef(raw)
			if !ok || asset.Kind != dataloc.AssetCheckpoint {
				continue
			}
			entry, reason, ok := checkpointAutoPublishCandidate(database, asset, maxBytes)
			if !ok {
				if reason != "" {
					reasons[job.ID] = reason
				}
				continue
			}
			attemptKey := fmt.Sprintf("%d:%s", job.ID, asset.Ref())
			// The cooldown is derived from the persisted attempt event stream,
			// so a fresh pass in another runner process sees it: one attempt
			// per (job, asset) per autoPublishCheckpointCooldown.
			attempted, err := db.CheckpointAutoPublishAttemptedWithinCooldown(database, job.ID, attemptKey, autoPublishCheckpointCooldown, now)
			if err != nil {
				reasons[job.ID] = fmt.Sprintf("checkpoint auto-publish deferred: could not read attempt history for %s: %v", asset.Ref(), err)
				continue
			}
			if attempted {
				reasons[job.ID] = fmt.Sprintf("checkpoint auto-publish deferred: recently attempted %s; waiting before retry", asset.Ref())
				continue
			}
			// Record the attempt before publishing: a deferred or failed
			// upload still gates the next pass, and the cooldown must not be
			// lost if the runner crashes mid-upload.
			if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind:  db.EventCheckpointAutoPublishAttempt,
				JobID:      job.ID,
				Detail:     attemptKey,
				OccurredAt: now.Unix(),
			}); err != nil {
				reasons[job.ID] = fmt.Sprintf("checkpoint auto-publish deferred: could not record attempt for %s: %v", asset.Ref(), err)
				continue
			}
			r2Cfg, err := cfg.R2Settings().ToCloudR2Config()
			if err != nil {
				reasons[job.ID] = fmt.Sprintf("checkpoint auto-publish deferred: %v", err)
				continue
			}
			result, err := autoPilotPublishCheckpointToR2(ctx, database, r2Client, r2Cfg, asset)
			if err != nil {
				if errors.Is(err, campaign.ErrCheckpointPublishDeferred) {
					reasons[job.ID] = fmt.Sprintf("checkpoint auto-publish deferred: %v", err)
					continue
				}
				// A confirmed upload failure is recorded per-job and logged, but
				// must not abort the pass: other jobs still get placed, and the
				// cooldown-gated next pass retries this checkpoint.
				reasons[job.ID] = fmt.Sprintf("checkpoint auto-publish failed: %v", err)
				oplog.Log("auto_pilot.checkpoint_auto_publish_error",
					oplog.WithError(err),
					oplog.WithDetailf("job=%s asset=%s host=%s", ids.FormatJobID(job.ID), asset.Ref(), entry.Host))
				continue
			}
			if result.Uploaded {
				published++
			}
		}
	}
	return published, reasons, nil
}

func jobNeedsCheckpoint(job *db.Job) bool {
	if job == nil {
		return false
	}
	for _, raw := range job.Inputs {
		asset, ok := dataloc.ParseAssetRef(raw)
		if ok && asset.Kind == dataloc.AssetCheckpoint {
			return true
		}
	}
	return false
}

func checkpointAutoPublishCandidate(database *sql.DB, asset dataloc.DataAsset, maxBytes int64) (dataloc.HostDataEntry, string, bool) {
	entries, err := dataloc.FindAssetHosts(context.Background(), database, asset)
	if err != nil {
		return dataloc.HostDataEntry{}, fmt.Sprintf("checkpoint auto-publish deferred: could not read inventory for %s: %v", asset.Ref(), err), false
	}
	if len(entries) == 0 {
		return dataloc.HostDataEntry{}, fmt.Sprintf("checkpoint auto-publish deferred: %s is not registered", asset.Ref()), false
	}
	entry := entries[0]
	for _, candidate := range entries[1:] {
		if candidate.SizeBytes > entry.SizeBytes {
			entry = candidate
		}
	}
	if entry.ContentHash == "" || entry.SizeBytes <= 0 {
		return entry, fmt.Sprintf("checkpoint auto-publish deferred: %s on %s lacks content hash/size; rerun `weft data add`", asset.Ref(), entry.Host), false
	}
	if entry.SizeBytes > maxBytes {
		return entry, fmt.Sprintf("checkpoint auto-publish deferred: %s is %s, above autopilot cap %s",
			asset.Ref(), formatBytesForAutopilot(entry.SizeBytes), formatBytesForAutopilot(maxBytes)), false
	}
	return entry, "", true
}

func formatBytesForAutopilot(size int64) string {
	if size <= 0 {
		return "0B"
	}
	const unit = 1024
	units := []string{"B", "KiB", "MiB", "GiB", "TiB"}
	value := float64(size)
	idx := 0
	for idx+1 < len(units) && value >= unit {
		value /= unit
		idx++
	}
	if idx == 0 {
		return fmt.Sprintf("%d%s", size, units[idx])
	}
	return fmt.Sprintf("%.1f%s", value, units[idx])
}

func removeCheckpointDeferredJobsFromPlan(plan *campaign.AutoPlacementPlan, reasons map[int64]string) {
	if plan == nil || len(reasons) == 0 {
		return
	}
	blocked := make(map[int64]struct{}, len(reasons))
	for jobID, reason := range reasons {
		if strings.TrimSpace(reason) != "" {
			blocked[jobID] = struct{}{}
		}
	}
	if len(blocked) == 0 {
		return
	}

	launchIDs := plan.LaunchJobIDs[:0]
	for _, jobID := range plan.LaunchJobIDs {
		if _, ok := blocked[jobID]; ok {
			continue
		}
		launchIDs = append(launchIDs, jobID)
	}
	plan.LaunchJobIDs = launchIDs

	groups := plan.LaunchGroups[:0]
	rate := 0
	for _, group := range plan.LaunchGroups {
		jobIDs := group.JobIDs[:0]
		for _, jobID := range group.JobIDs {
			if _, ok := blocked[jobID]; ok {
				continue
			}
			jobIDs = append(jobIDs, jobID)
		}
		if len(jobIDs) == 0 {
			continue
		}
		group.JobIDs = jobIDs
		groups = append(groups, group)
		rate += group.CostPerHourCents
	}
	plan.LaunchGroups = groups
	plan.LaunchRateCentsPerHour = rate

	reuse := plan.ReuseAssignments[:0]
	for _, assignment := range plan.ReuseAssignments {
		if assignment.Job != nil {
			if _, ok := blocked[assignment.Job.ID]; ok {
				continue
			}
		}
		reuse = append(reuse, assignment)
	}
	plan.ReuseAssignments = reuse
}

// passAccum carries the progress counters and blocked-reason state that
// the exit paths of runGroupedAutoPilotPassWithOptions report through
// result(), so every path returns the same assembly and none can skip
// it. The finalize fields hold the deferred epilogue's per-path inputs:
// each exit path that reaches a settled blocked-reason outcome arms the
// epilogue with the candidate snapshot it finalizes against.
//
// Blocked-reason state is accumulated as per-job blockreason.VerdictBuilders
// (verdicts) plus a live flat projection (blockedReasons) that the pass's
// mid-pass control flow reads. The epilogue settles each verdict and replaces
// both maps with the settled forms.
type passAccum struct {
	placed        int
	rebalanced    int
	launched      int
	autoReplanned int
	reuseFilled   int
	overloadMoved int
	poolRelocated int
	launchedClass string

	// verdicts holds the unsettled per-job blocked-reason builders; it
	// replaces the parallel blockedReasons/structuredBlocked/reuseDiagnostics/
	// recordedReuse/onPremDetails maps the pass used to thread around.
	verdicts map[int64]*blockreason.VerdictBuilder
	// blockedReasons is the live flat projection of the verdicts, used for
	// mid-pass control flow and as the result's BlockedReasons until the
	// epilogue replaces it with the settled map.
	blockedReasons map[int64]string
	// structuredBlocked is the settled structured breakdown produced by the
	// epilogue.
	structuredBlocked map[int64]*blockreason.Structured
	// recheck is the settled aggregate recheck need; nil when the pass never
	// settled verdicts.
	recheck *blockreason.RecheckNeed

	// finalizeRemaining and finalizeCandidates differ by arming path: the
	// run-rate branch finalizes the remaining launch candidates, later
	// branches the full unplaced-candidate snapshot.
	finalizeArmed      bool
	finalizeRemaining  map[int64]*db.Job
	finalizeCandidates []int64
}

func (a *passAccum) result() *GroupedAutoPilotResult {
	return &GroupedAutoPilotResult{
		Placed:            a.placed,
		Rebalanced:        a.rebalanced,
		Launched:          a.launched,
		AutoReplanned:     a.autoReplanned,
		ReuseFilled:       a.reuseFilled,
		OverloadMoved:     a.overloadMoved,
		PoolRelocated:     a.poolRelocated,
		LaunchedClass:     a.launchedClass,
		BlockedReasons:    a.blockedReasons,
		StructuredBlocked: a.structuredBlocked,
		Recheck:           a.recheck,
	}
}

// armFinalize supplies the candidate snapshot the deferred epilogue must
// finalize against; the snapshot is per-path, so callers pass whichever
// list their branch would have finalized.
func (a *passAccum) armFinalize(remainingByID map[int64]*db.Job, candidates []int64) {
	a.finalizeArmed = true
	a.finalizeRemaining = remainingByID
	a.finalizeCandidates = candidates
}

func (a *passAccum) verdict(jobID int64) *blockreason.VerdictBuilder {
	if a.verdicts == nil {
		a.verdicts = map[int64]*blockreason.VerdictBuilder{}
	}
	vb := a.verdicts[jobID]
	if vb == nil {
		vb = &blockreason.VerdictBuilder{}
		a.verdicts[jobID] = vb
	}
	return vb
}

// setLaunchBlocker records an authoritative launch blocker of the given kind.
// The first recorded reason wins (blockreason.VerdictBuilder semantics); the
// flat projection stays in lockstep so mid-pass presence checks keep working.
func (a *passAccum) setLaunchBlocker(jobID int64, kind blockreason.BlockerKind, reason string) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return
	}
	a.verdict(jobID).SetLaunchBlocker(kind, reason)
	if a.blockedReasons == nil {
		a.blockedReasons = map[int64]string{}
	}
	if _, exists := a.blockedReasons[jobID]; !exists {
		a.blockedReasons[jobID] = reason
	}
}

// addBlocker records an authoritative blocker that joins onto any earlier
// one instead of being dropped (gates discovered mid-pass, e.g. a job
// dependency found during reuse fill on a job the planner already blocked).
func (a *passAccum) addBlocker(jobID int64, kind blockreason.BlockerKind, reason string) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return
	}
	vb := a.verdict(jobID)
	vb.AddBlocker(kind, reason)
	if a.blockedReasons == nil {
		a.blockedReasons = map[int64]string{}
	}
	a.blockedReasons[jobID] = vb.BaseReason()
}

// replaceLaunchBlocker overwrites the job's verdict with a fresher one (the
// reuse-preferred retry planner re-blocking a job its first plan already
// blocked).
func (a *passAccum) replaceLaunchBlocker(jobID int64, kind blockreason.BlockerKind, reason string) {
	reason = strings.TrimSpace(reason)
	if reason == "" {
		return
	}
	a.verdict(jobID).ReplaceLaunchBlocker(kind, reason)
	if a.blockedReasons == nil {
		a.blockedReasons = map[int64]string{}
	}
	a.blockedReasons[jobID] = reason
}

func (a *passAccum) addReuseDiagnostic(jobID int64, diag string) {
	a.verdict(jobID).AddReuseDiagnostic(diag)
}

func (a *passAccum) recordReuse(jobID int64, rejections []blockreason.ReuseRejection) {
	a.verdict(jobID).RecordReuse(rejections)
}

func (a *passAccum) setOnPremDetail(jobID int64, detail string) {
	a.verdict(jobID).SetOnPremDetail(detail)
}

func (a *passAccum) setPlannerStructured(jobID int64, s *blockreason.Structured) {
	a.verdict(jobID).SetPlannerStructured(s)
}

// isBlocked reports whether a launch blocker has been recorded for the job.
func (a *passAccum) isBlocked(jobID int64) bool {
	if a.verdicts == nil {
		return false
	}
	vb := a.verdicts[jobID]
	return vb != nil && vb.HasLaunchBlocker()
}

// remove drops the job's verdict and flat entry, for jobs placed mid-pass.
func (a *passAccum) remove(jobID int64) {
	if a.verdicts != nil {
		delete(a.verdicts, jobID)
	}
	if a.blockedReasons != nil {
		delete(a.blockedReasons, jobID)
	}
}

// flatReason returns the live authoritative reason for a job.
func (a *passAccum) flatReason(jobID int64) (string, bool) {
	reason, ok := a.blockedReasons[jobID]
	return reason, ok
}

// sampleFlatReason returns any non-blank live authoritative reason, for oplog
// detail.
func (a *passAccum) sampleFlatReason() string {
	for _, reason := range a.blockedReasons {
		if trimmed := strings.TrimSpace(reason); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func runGroupedAutoPilotPassWithOptions(ctx context.Context, database *sql.DB, scopedJobs []*db.Job, plannerOptions campaign.PlanOptions, needs campaign.NeedsSource) (out *GroupedAutoPilotResult, outErr error) {
	acc := &passAccum{}
	if database == nil {
		return acc.result(), nil
	}
	hostSpecs, err := inventory.LoadHosts()
	if err != nil {
		oplog.Log("auto_pilot.cordon_schedule_inventory_error", oplog.WithError(err))
	} else if err := EvaluateInventoryCordonSchedules(ctx, database, hostSpecs, time.Now()); err != nil {
		oplog.Log("auto_pilot.cordon_schedule_evaluation_error", oplog.WithError(err))
	}
	// Inventory-tagged unplaced jobs are surfaced via this map so every return
	// path can attach a fresh "waiting for on-prem host" reason to them
	// without each path needing to know about the inventory partition.
	var inventoryAwaitingReasons map[int64]string
	var needsWaitingReasons map[int64]string
	defer func() {
		if out != nil {
			mergeInventoryReasons(out, inventoryAwaitingReasons)
			mergeNeedsWaitingReasons(out, needsWaitingReasons)
		}
	}()
	scoped := make(map[int64]struct{}, len(scopedJobs))
	for _, job := range scopedJobs {
		if job != nil {
			scoped[job.ID] = struct{}{}
		}
	}

	// Requeue jobs stranded on dead cloud-instance host references. Intent
	// drift is now resolved by DB triggers (see 00004 + 00005); the old
	// imperative reconciler that swept open MoveIntent / PlacementIntent
	// rows is gone, because every placement-landing event closes the
	// intent in the same transaction.
	if stale, err := db.ReconcileStaleCloudHostJobs(database, db.ReconcileStaleCloudHostJobsOptions{}); err != nil {
		oplog.Log("auto_pilot.stale_cloud_host_reconcile_error", oplog.WithError(err))
	} else if len(stale.Actions) > 0 {
		jobIDs := make([]int64, 0, len(stale.Actions))
		for _, action := range stale.Actions {
			jobIDs = append(jobIDs, action.JobID)
			_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind: db.EventPlacementIntentPruned,
				JobID:     action.JobID,
				Detail:    fmt.Sprintf("stale_cloud_host detail=%s", action.Detail),
			})
		}
		oplog.Log("auto_pilot.stale_cloud_host_requeued",
			oplog.WithDetailf("actions=%d job_ids=%v", len(stale.Actions), jobIDs))
	}
	if skipped, err := queueblock.PropagateTerminalDependencySkips(database); err != nil {
		oplog.Log("auto_pilot.dependency_skip_error", oplog.WithError(err))
	} else if len(skipped) > 0 {
		oplog.Log("auto_pilot.dependency_skipped", oplog.WithDetailf("jobs=%v", skipped))
	}

	// Complete cancels whose work started anyway. A cancel writes local state
	// and cannot recall a launch already dispatched — the job travels in the
	// instance payload and the agent never re-reads cancellation — so the
	// cancel's effect has to be finished here, once the start is observable.
	// This is the pass every runner shares, so one call covers the headless
	// runner, the daemon, and the TUI.
	// The count and the error are independent: a start with no instance to
	// signal always contributes an error, so an else-if would drop the record
	// of every job the same pass did stop.
	stoppedAfterCancel, cancelSweepErr := StopJobsStartedAfterCancel(database)
	if stoppedAfterCancel > 0 {
		oplog.Log("auto_pilot.cancel_after_start_stopped", oplog.WithDetailf("jobs=%d", stoppedAfterCancel))
	}
	if cancelSweepErr != nil {
		oplog.Log("auto_pilot.cancel_after_start_error", oplog.WithError(cancelSweepErr))
	}

	// Lift wedge auto-cordons whose retest cooldown has elapsed so a host whose
	// source-sync mount has recovered rejoins placement automatically. Still-
	// wedged hosts re-cordon on their next failed dispatch.
	if lifted, err := ops.AutoUncordonRecoveredSourceSyncHosts(database, time.Now()); err != nil {
		oplog.Log("auto_pilot.source_sync_uncordon_error", oplog.WithError(err))
	} else if lifted > 0 {
		oplog.Log("auto_pilot.source_sync_uncordon", oplog.WithDetailf("hosts=%d", lifted))
	}

	// Cordon hosts whose runner state has been unobserved for a sustained
	// period and lift those that have been stable again. Unlike the wedge
	// handler above, this needs no failed dispatch to trigger it.
	if report, err := ops.HandleHostConnectivity(ctx, database, time.Now()); err != nil {
		oplog.Log("auto_pilot.connectivity_cordon_error", oplog.WithError(err))
	} else if report.Cordoned > 0 || report.Lifted > 0 {
		oplog.Log("auto_pilot.connectivity_cordon", oplog.WithDetailf("cordoned=%d lifted=%d", report.Cordoned, report.Lifted))
	}
	moveRetryLaunches, err := fulfillOpenMoveToNewIntents(ctx, database, scoped)
	acc.launched = moveRetryLaunches
	if err != nil {
		oplog.Log("auto_pilot.move_intents_retry_error", oplog.WithError(err))
	}

	// Any job with an open intent (move or placement) is being handled by
	// another path; the autopilot must not race it. See
	// specs/job-move.allium § AutopilotIgnoresMovingJobs.
	movingJobs, err := db.JobIDsWithOpenMoveOrPlacementIntents(context.Background(), database)
	if err != nil {
		return nil, err
	}
	// Auto-replan is off by default — it converts an on-prem inventory job
	// into an unplaced (rental-eligible) job after 10 min of dispatch
	// failures, which is rarely what the user wants when the host's problem
	// is transient (slow HF download, SSH wedge, host reboot). Enable via
	// [autopilot] auto_replan_stuck_inventory_dispatch = true. See
	// internal/config AutopilotConfig and specs/campaign-lifecycle.allium §
	// AutoReplanStuckInventoryDispatch.
	if autoReplanConfigEnabled() {
		acc.autoReplanned, err = autoReplanStuckInventoryJobs(ctx, database, scoped, movingJobs)
		if err != nil {
			oplog.Log("auto_pilot.auto_replan_error", oplog.WithError(err))
		}
	}
	cfg, err := config.Load()
	if err != nil {
		return acc.result(), err
	}
	acc.overloadMoved, err = autoPilotDrainOverloadedInventoryHosts(ctx, database, cfg, scoped, movingJobs)
	if err != nil {
		oplog.Log("auto_pilot.overload_drain_error", oplog.WithError(err))
	}
	// Automatic pool relocation off acknowledged cordons: resume every
	// outstanding handoff, then open a bounded number of new ones.
	acc.poolRelocated, err = autoPilotRelocateCordonedPoolJobs(ctx, database, cfg, scoped, movingJobs)
	if err != nil {
		oplog.Log("auto_pilot.pool_relocation_error", oplog.WithError(err))
	}
	onPremRebalanced, err := autoPilotRebalanceQueuedRentalJobsToOnPrem(ctx, database, cfg, scoped, movingJobs)
	if err != nil {
		oplog.Log("auto_pilot.rebalance_onprem_error", oplog.WithError(err))
	}

	unplacedJobs, err := db.ListUnplacedJobs(ctx, database)
	if err != nil {
		return nil, err
	}
	unplaced := make([]*db.Job, 0, len(unplacedJobs))
	inventoryAwaiting := make([]*db.Job, 0)
	for _, job := range unplacedJobs {
		// IsUnplacedAwaitingPlacement (rather than IsUnplacedQueued) so jobs
		// stuck in pending_placement still get a blocked reason — see
		// internal/orchestration/pending_placement.go.
		if !job.IsUnplacedAwaitingPlacement() {
			continue
		}
		// A job with an open MoveIntent or PlacementIntent is already being
		// handled by another path; treat it as placed for the autopilot's
		// purposes. See specs/job-move.allium § AutopilotIgnoresMovingJobs.
		if _, moving := movingJobs[job.ID]; moving {
			continue
		}
		if len(scoped) > 0 {
			if _, ok := scoped[job.ID]; !ok {
				continue
			}
		}
		// Inventory-tagged jobs belong on on-prem hosts; the cloud planner
		// must not see them. Otherwise it builds phantom launch groups that
		// inflate run-rate projections (triggering spurious "run-rate
		// headroom exhausted" reasons on cloud-eligible jobs) and never
		// execute because the rentalScope filter at line 337 — and
		// relaunch.go:1756/2041 — correctly exclude inventory jobs from
		// cloud launches. The autopilot pass itself assigns them on-prem
		// below (autoPilotPlaceOnPremBeforeRental); the interactive hostsync
		// worker (internal/app/hostsync/worker.go) remains a secondary path
		// for when a TUI is open.
		if job.HasTag(db.TagInventory) {
			inventoryAwaiting = append(inventoryAwaiting, job)
			continue
		}
		unplaced = append(unplaced, job)
	}
	// Consider eligible inventory hosts before the rental planner, in the
	// order documented in docs/guides/placement.md: inventory hosts first,
	// then existing rentals, then new rentals. Inventory-tagged jobs are
	// on-prem-only and never reach the cloud planner; ordinary hostless
	// jobs take an eligible on-prem host unless the existing scorer expects
	// a faster rental (cpu-intensive keeps its wider spill margin). Only
	// jobs no host can take remain for rental planning. Without this pass,
	// on-prem placement of ordinary jobs depended entirely on the
	// interactive hostsync worker, so they sat unplaced whenever no TUI was
	// open or its single sync goroutine was starved by a hung cloud sync.
	inventoryAwaiting, unplaced, onPremPlaced := autoPilotPlaceOnPremBeforeRental(ctx, database, cfg, inventoryAwaiting, unplaced)
	acc.placed = onPremPlaced
	if err := ctx.Err(); err != nil {
		return acc.result(), err
	}
	inventoryAwaitingReasons = persistInventoryAwaitingReasons(database, inventoryAwaiting)
	r2Client, _ := autoPilotBuildR2Client(cfg)
	// Rental --needs consumers without a completed ready observation stay out
	// of planning. Preserve their in-memory reasons for pass/status displays;
	// never persist a consumer-side placement block. The owning observer keeps
	// R2 work off this pass and only a completed observation of the current
	// dependency generation can admit a consumer.
	needsCandidates := unplaced
	var waiting []*db.Job
	unplaced, waiting, needsWaitingReasons = autoPilotFilterRentalNeedsReady(ctx, database, r2Client, needs, unplaced)
	logNeedsDeferralChanges(needsCandidates, waiting, needsWaitingReasons)
	if len(unplaced) == 0 {
		persistBlockedReasonsForUnplaced(database, inventoryAwaitingReasons, nil)
		rebalanceResult, rebErr := autoPilotRebalanceQueuedJobsAcrossInstances(ctx, database, QueueRebalanceOptions{
			Apply:      true,
			Operation:  "auto_pilot.rebalance",
			MovingJobs: movingJobs,
		})
		if rebErr != nil {
			return acc.result(), rebErr
		}
		acc.rebalanced = onPremRebalanced + len(rebalanceResult.Moves)
		return acc.result(), nil
	}
	checkpointPublishReasons := map[int64]string{}
	if cfg.AutoPublishCheckpointsEnabled() {
		published, reasons, publishErr := autoPublishMissingCheckpoints(ctx, database, cfg, r2Client, unplaced)
		for jobID, reason := range reasons {
			checkpointPublishReasons[jobID] = reason
		}
		if publishErr != nil {
			return acc.result(), publishErr
		}
		if published > 0 {
			oplog.Log("auto_pilot.checkpoint_auto_publish", oplog.WithDetailf("published=%d", published))
		}
	}
	plannedCandidateIDs := make(map[int64]struct{}, len(unplaced))
	for _, job := range unplaced {
		if job != nil {
			plannedCandidateIDs[job.ID] = struct{}{}
		}
	}
	for jobID, detail := range logAutoPilotOnPremDiagnostics(ctx, database, unplaced) {
		acc.setOnPremDetail(jobID, detail)
	}

	launches, err := db.ListRunningLaunches(database)
	if err != nil {
		return acc.result(), err
	}
	capacities := make([]campaign.InstanceCapacity, 0, len(launches))
	for _, ci := range launches {
		jobs, jobsErr := db.GetLaunchJobsIncludingAttempts(database, ci.ID)
		if jobsErr != nil {
			continue
		}
		if cap, ok := campaign.NewInstanceCapacity(ci, countRunningJobs(jobs)); ok {
			capacities = append(capacities, cap)
		}
	}
	if handoffCapacities, handoffErr := campaign.FindReusableInstances(ctx, database); handoffErr != nil {
		oplog.Log("auto_pilot.success_handoff_capacity_error", oplog.WithError(handoffErr))
	} else {
		sendDeferredDemandHandoffs(ctx, database, r2Client, unplaced, handoffCapacities)
	}

	var plan campaign.AutoPlacementPlan
	if plannerOptions.CachedOffersOnly {
		plan, err = autoPilotBuildPlanWithOptions(ctx, database, cfg, unplaced, capacities, plannerOptions)
	} else {
		plan, err = autoPilotBuildPlan(ctx, database, cfg, unplaced, capacities)
	}
	if err != nil {
		oplog.Log("auto_pilot.planner_error",
			oplog.WithError(err),
			oplog.WithDetailf("unplaced=%d capacities=%d", len(unplaced), len(capacities)))
		return acc.result(), err
	}
	for jobID, reason := range plan.BlockedReasons {
		if strings.TrimSpace(reason) != "" {
			acc.setLaunchBlocker(jobID, blockreason.KindMarket, reason)
		}
	}
	for jobID, reason := range checkpointPublishReasons {
		if strings.TrimSpace(reason) != "" {
			acc.setLaunchBlocker(jobID, blockreason.KindPrecondition, reason)
		}
	}
	if len(checkpointPublishReasons) > 0 {
		removeCheckpointDeferredJobsFromPlan(&plan, checkpointPublishReasons)
	}
	// Lift the planner's per-job full-detail map (e.g. multi-line vastai
	// stderr) into the structured form so the TUI disclosure expand view and
	// CLI surfaces can show the underlying provider message. Lift the
	// fingerprint independently so jobs with a structured upstream error but
	// short single-line detail still participate in incident coalescing.
	structuredBlocked := map[int64]*blockreason.Structured{}
	liftStructured := func(jobID int64) *blockreason.Structured {
		if s, ok := structuredBlocked[jobID]; ok && s != nil {
			return s
		}
		flat, ok := acc.flatReason(jobID)
		if !ok || strings.TrimSpace(flat) == "" {
			return nil
		}
		s := &blockreason.Structured{Summary: flat, Launch: flat}
		structuredBlocked[jobID] = s
		return s
	}
	for jobID, detail := range plan.BlockedReasonDetails {
		if s := liftStructured(jobID); s != nil {
			s.LaunchDetail = detail
		}
	}
	for jobID, fp := range plan.BlockedReasonFingerprints {
		if strings.TrimSpace(fp) == "" {
			continue
		}
		if s := liftStructured(jobID); s != nil {
			s.Fingerprint = fp
		}
	}
	// Record the planner's diagnosis and fill the reuse avenue the planner
	// cannot see: the running instances that refused the job, with their
	// mismatch codes. It rides on the job's verdict rather than creating a
	// planner form, so a job without one still gets Settle's reuse probe;
	// summary and fingerprint are mirrored in at settle time.
	jobsByID := make(map[int64]*db.Job, len(unplaced))
	for _, job := range unplaced {
		if job != nil {
			jobsByID[job.ID] = job
		}
	}
	for jobID, d := range plan.BlockedDiagnoses {
		if d == nil {
			continue
		}
		if _, blocked := acc.flatReason(jobID); !blocked {
			continue
		}
		diag := plannerDiagnosis(d)
		if job := jobsByID[jobID]; job != nil {
			diag.RejectedInstances = reuseDiagnosisInstances(job, capacities, r2Client)
		}
		acc.verdict(jobID).SetPlannerDiagnosis(diag)
	}
	for jobID, s := range structuredBlocked {
		if s != nil {
			acc.setPlannerStructured(jobID, s)
		}
	}
	planDetail := fmt.Sprintf("unplaced=%d capacities=%d reuse=%d launch=%d blocked=%d",
		len(unplaced), len(capacities), len(plan.ReuseAssignments), len(plan.LaunchJobIDs), len(acc.blockedReasons))
	if sampleReason := acc.sampleFlatReason(); sampleReason != "" {
		planDetail += fmt.Sprintf(" reason=%q", sampleReason)
	}
	oplog.Log("auto_pilot.plan", oplog.WithDetail(planDetail))

	// Single deferred epilogue for the settled-outcome exit paths below:
	// a path arms it with the candidate snapshot it finalizes against, and
	// the call fires once at return. Unarmed paths — every return above and
	// the mid-pass error returns below that never reached a settled
	// outcome — must not persist reasons. This defer is registered after the
	// inventory-reasons defer above, so it runs before it: persistence must
	// not see the inventory overlay, which that defer merges only into the
	// in-memory result.
	defer func() {
		if !acc.finalizeArmed {
			return
		}
		flat, structured, need, unclassified, verifyErr := finalizeUnplacedBlockedReasons(database, acc.verdicts, acc.finalizeRemaining, acc.finalizeCandidates, capacities, r2Client)
		acc.blockedReasons = flat
		acc.structuredBlocked = structured
		acc.recheck = &need
		if out != nil {
			out.BlockedReasons = flat
			out.StructuredBlocked = structured
			out.Recheck = &need
		}
		// Terminal-classification invariant, generalized from the rental path
		// to every path: any planned candidate still unplaced after settling
		// with no verdict is an orchestration defect, not a blocked reason.
		if outErr == nil && verifyErr != nil {
			outErr = verifyErr
		}
		if outErr == nil && len(unclassified) > 0 {
			outErr = fmt.Errorf("autopilot left queued jobs unclassified: %v", unclassified)
		}
	}()

	runRateTarget := cfg.AutoRunRateSoftTargetCentsPerHour()
	reusePreferredFallback := false
	if runRateTarget > 0 && len(plan.LaunchJobIDs) > 0 && plan.LaunchRateCentsPerHour > 0 {
		currentRate, rateErr := db.SumActiveLaunchCostPerHourCents(database)
		if rateErr == nil {
			projectedRate := currentRate + plan.LaunchRateCentsPerHour
			if projectedRate > runRateTarget {
				headroom := max(0, runRateTarget-currentRate)
				acceptedGroups, rejectedGroups, usedHeadroom := selectLaunchGroupsWithinHeadroom(plan.LaunchGroups, headroom)
				remainingHeadroom := max(0, headroom-usedHeadroom)
				oplog.Log("auto_pilot.run_rate_subset",
					oplog.WithDetailf(
						"headroom=%s/hr accepted_groups=%d rejected_groups=%d accepted_rate=%s/hr rejected_rate=%s/hr",
						formatRateCents(headroom),
						len(acceptedGroups),
						len(rejectedGroups),
						formatRateCents(sumLaunchGroupCost(acceptedGroups)),
						formatRateCents(sumLaunchGroupCost(rejectedGroups)),
					))
				if len(acceptedGroups) > 0 {
					applyAcceptedLaunchGroups(&plan, acceptedGroups, acc)
					for _, group := range rejectedGroups {
						reason := fmt.Sprintf(
							"run-rate headroom exhausted (%s/hr free, this group needs %s/hr)",
							formatRateCents(remainingHeadroom),
							formatRateCents(group.CostPerHourCents),
						)
						for _, jobID := range group.JobIDs {
							acc.setLaunchBlocker(jobID, blockreason.KindBudget, reason)
						}
					}
				} else {
					cheapest := cheapestLaunchGroupCost(plan.LaunchGroups)
					if cheapest > 0 && headroom < cheapest && len(capacities) > 0 {
						retryOptions := campaign.AutoPlannerOptions(cfg)
						retryOptions.PreferReuse = true
						if plannerOptions.CachedOffersOnly {
							retryOptions = mergeCachedOfferOptions(retryOptions, plannerOptions)
						}
						retryPlan, retryErr := autoPilotBuildPlanWithOptions(ctx, database, cfg, unplaced, capacities, retryOptions)
						if retryErr == nil && len(retryPlan.ReuseAssignments) > 0 {
							reusePreferredFallback = true
							plan.ReuseAssignments = retryPlan.ReuseAssignments
							plan.LaunchGroups = nil
							plan.LaunchJobIDs = nil
							plan.LaunchRateCentsPerHour = 0
							plan.BlockedReasons = retryPlan.BlockedReasons
							for jobID, reason := range retryPlan.BlockedReasons {
								if strings.TrimSpace(reason) != "" {
									// The retry planner re-evaluated the job just now;
									// its verdict supersedes the first plan's.
									acc.replaceLaunchBlocker(jobID, blockreason.KindMarket, reason)
									if d := retryPlan.BlockedDiagnoses[jobID]; d != nil {
										diag := plannerDiagnosis(d)
										if job := jobsByID[jobID]; job != nil {
											diag.RejectedInstances = reuseDiagnosisInstances(job, capacities, r2Client)
										}
										acc.verdict(jobID).SetPlannerDiagnosis(diag)
									}
								}
							}
							for _, job := range unplaced {
								if job == nil {
									continue
								}
								if acc.isBlocked(job.ID) {
									continue
								}
								reason := noRentalHeadroomReason(job, capacities, r2Client)
								acc.setLaunchBlocker(job.ID, blockreason.KindBudget, reason)
								plan.BlockedReasons[job.ID] = reason
							}
						}
					}
					if !reusePreferredFallback {
						reason := FormatRunRateTargetExceededReason(
							runRateTarget,
							currentRate,
							plan.LaunchRateCentsPerHour,
							projectedRate,
							headroom,
							cheapest,
							plan.LaunchJobIDs,
						)
						for _, jobID := range plan.LaunchJobIDs {
							acc.setLaunchBlocker(jobID, blockreason.KindBudget, reason)
						}
						remainingByID, candidateIDs := remainingLaunchCandidates(database, plan.LaunchJobIDs)
						acc.armFinalize(remainingByID, candidateIDs)
						// The run-rate-exhausted verdict reports zero placement
						// progress; on-prem placements earlier in this pass are not
						// counted on this exit.
						acc.placed = 0
						return acc.result(), nil
					}
				}
			}
		}
	}

	acc.placed = onPremPlaced + submitAutoPilotReuseAssignments(ctx, database, r2Client, plan.ReuseAssignments, acc)

	rebalanceResult, err := autoPilotRebalanceQueuedJobsAcrossInstances(ctx, database, QueueRebalanceOptions{
		Apply:      true,
		R2Client:   r2Client,
		Operation:  "auto_pilot.rebalance",
		MovingJobs: movingJobs,
	})
	if err != nil {
		return acc.result(), err
	}
	acc.rebalanced = len(rebalanceResult.Moves) + onPremRebalanced

	acc.reuseFilled, err = autoPilotFillReusableInstances(ctx, database, r2Client, scoped, movingJobs, acc)
	if err != nil {
		oplog.Log("auto_pilot.reuse_fill_error", oplog.WithError(err))
	}
	acc.placed += acc.reuseFilled

	remaining, err := db.ListUnplacedJobs(context.Background(), database)
	if err != nil {
		return acc.result(), err
	}
	rentalScope := make([]int64, 0, len(remaining))
	allCandidates := make([]int64, 0, len(remaining))
	remainingByID := make(map[int64]*db.Job, len(remaining))
	for _, job := range remaining {
		if job != nil {
			remainingByID[job.ID] = job
		}
		if job == nil || job.HasTag(db.TagInventory) {
			continue
		}
		if job.EffectiveStatus() != db.StatusQueued {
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
		if _, planned := plannedCandidateIDs[job.ID]; !planned {
			continue
		}
		allCandidates = append(allCandidates, job.ID)
		if acc.isBlocked(job.ID) {
			continue
		}
		// The job may have been selected for reuse earlier in this pass and
		// rejected at submit time. Once it is still unplaced and has no
		// concrete blocker, fresh rental is the remaining placement avenue.
		rentalScope = append(rentalScope, job.ID)
	}
	if len(rentalScope) == 0 {
		oplog.Log("auto_pilot.no_rental_scope",
			oplog.WithDetailf("candidates=%d blocked=%d", len(allCandidates), len(acc.blockedReasons)))
		acc.armFinalize(remainingByID, allCandidates)
		return acc.result(), nil
	}

	// Pre-launch credit gate: if every enabled provider's account credit is
	// exhausted, every CreateInstance call below would fail with a cryptic
	// "provider returned empty response" / "account lacks credit" error, mint
	// a failed-instance row per attempt, and pollute the survival model with
	// non-signal noise. Skip the launch and attribute the blocked reason to
	// the actual cause.
	creditStatuses := autoPilotCheckProviderCreditHealth(cfg)
	logProviderCreditGate(creditStatuses, len(rentalScope))
	if AllEnabledProvidersExhausted(creditStatuses) {
		reason := FormatCreditExhaustionReason(creditStatuses)
		for _, jobID := range rentalScope {
			acc.setLaunchBlocker(jobID, blockreason.KindMarket, reason)
		}
		acc.armFinalize(remainingByID, allCandidates)
		return acc.result(), nil
	}

	oplog.Log("auto_pilot.launching",
		oplog.WithDetailf("rental_scope=%d", len(rentalScope)))

	failedInstanceByJob := BuildFailedInstanceByJob(database, rentalScope)
	result, err := autoPilotRelaunch(ctx, database, cfg, 0, nil, rentalScope, "", false, true, needs)
	if err != nil {
		oplog.Log("auto_pilot.launch_error",
			oplog.WithError(err),
			oplog.WithDetailf("rental_scope=%d", len(rentalScope)))
		launchReason := campaign.SanitizeBlockedReason(err.Error())
		for _, jobID := range rentalScope {
			acc.setLaunchBlocker(jobID, blockreason.KindMarket, launchReason)
		}
		acc.armFinalize(remainingByID, allCandidates)
		return acc.result(), err
	}
	if result == nil {
		acc.armFinalize(remainingByID, allCandidates)
		return acc.result(), fmt.Errorf("autopilot relaunch returned no result for jobs %v", rentalScope)
	}
	if result.BlockedReason != "" {
		for _, jobID := range rentalScope {
			acc.setLaunchBlocker(jobID, blockreason.KindPrecondition, result.BlockedReason)
		}
		if len(capacities) > 0 {
			fallbackJobs := jobsByIDInOrder(remainingByID, rentalScope)
			retryOptions := campaign.AutoPlannerOptions(cfg)
			retryOptions.PreferReuse = true
			if plannerOptions.CachedOffersOnly {
				retryOptions = mergeCachedOfferOptions(retryOptions, plannerOptions)
			}
			retryPlan, retryErr := autoPilotBuildPlanWithOptions(ctx, database, cfg, fallbackJobs, capacities, retryOptions)
			if retryErr == nil && len(retryPlan.ReuseAssignments) > 0 {
				fallbackPlaced := submitAutoPilotReuseAssignments(ctx, database, r2Client, retryPlan.ReuseAssignments, acc)
				if fallbackPlaced > 0 {
					acc.placed += fallbackPlaced
					for _, assignment := range retryPlan.ReuseAssignments {
						if assignment.Job != nil {
							acc.remove(assignment.Job.ID)
						}
					}
					oplog.Log("auto_pilot.reuse_after_launch_block",
						oplog.WithDetailf("placed=%d launch_scope=%d reason=%q", fallbackPlaced, len(rentalScope), result.BlockedReason))
				}
			} else if retryErr != nil {
				oplog.Log("auto_pilot.reuse_after_launch_block_error",
					oplog.WithError(retryErr),
					oplog.WithDetailf("launch_scope=%d", len(rentalScope)))
			}
		}
	}
	mergeRelaunchReasonsIntoBlockedReasons(acc, result, failedInstanceByJob)
	// Use per-job queue-floor (QueuedAt/CreatedAt) rather than a single
	// passStartedAt floor: skip events are often logged on a prior pass
	// (e.g. retry-budget cooldown), but remain the authoritative reason
	// while the job is still queued.
	floorByJob := make(map[int64]int64, len(rentalScope))
	for _, jobID := range rentalScope {
		if j, ok := remainingByID[jobID]; ok && j != nil {
			floor := j.QueuedAt
			if floor <= 0 {
				floor = j.CreatedAt
			}
			floorByJob[jobID] = floor
		}
	}
	eventReasons := RelaunchBlockedReasonsFromEventsWithFloor(ctx, database, floorByJob)
	for jobID, reason := range eventReasons {
		if strings.TrimSpace(reason) == "" {
			continue
		}
		acc.setLaunchBlocker(jobID, blockreason.KindUnclassified, reason)
	}
	for jobID := range acc.verdicts {
		if _, exists := remainingByID[jobID]; !exists {
			acc.remove(jobID)
		}
	}
	recordLaunchDecisions(database, result.InstanceIDs, "autopilot_launch", "no reusable instance matched; launched a new instance")
	acc.launched += len(result.InstanceIDs)
	acc.launchedClass = launchedClassFromResult(database, result.InstanceIDs)
	acc.armFinalize(remainingByID, allCandidates)

	return acc.result(), nil
}

func fillReusableInstances(
	ctx context.Context,
	database *sql.DB,
	r2Client *r2.Client,
	scoped map[int64]struct{},
	movingJobs map[int64]struct{},
	acc *passAccum,
) (int, error) {
	jobs, err := db.ListUnplacedJobs(context.Background(), database)
	if err != nil {
		return 0, fmt.Errorf("list unplaced jobs for reuse fill: %w", err)
	}
	capacities, err := campaign.FindReusableInstances(ctx, database)
	if err != nil {
		return 0, fmt.Errorf("find reusable instances: %w", err)
	}
	candidates := make([]*db.Job, 0, len(jobs))
	for _, job := range jobs {
		if job == nil || job.EffectiveStatus() != db.StatusQueued || job.HasTag(db.TagInventory) {
			continue
		}
		if len(scoped) > 0 {
			if _, ok := scoped[job.ID]; !ok {
				continue
			}
		}
		if _, moving := movingJobs[job.ID]; moving {
			continue
		}
		if reason, blocked := queueblock.WaitingOnJobDependencyReason(database, job); blocked {
			acc.addBlocker(job.ID, blockreason.KindPrecondition, reason)
			oplog.LogJob("auto_pilot.reuse_fill_blocked", job.ID, "",
				oplog.WithDetail(reason))
			continue
		}
		// Coverage jobs relaunch on a fresh distinct machine through
		// RelaunchOrphanedJobs; they never fill an existing rental.
		if c, err := campaign.JobCoverageCampaign(database, job); err != nil || c != nil {
			if err != nil {
				oplog.LogJob("auto_pilot.reuse_fill_skipped", job.ID, "", oplog.WithError(err),
					oplog.WithDetail("coverage status unknown"))
			}
			continue
		}
		candidates = append(candidates, job)
	}
	sendDeferredDemandHandoffs(ctx, database, r2Client, jobs, capacities)
	if len(candidates) == 0 {
		return 0, nil
	}
	if len(capacities) == 0 {
		return 0, nil
	}
	assignments, remaining := campaign.PlanReuse(candidates, capacities)
	placed := submitAutoPilotReuseAssignments(ctx, database, r2Client, assignments, acc)
	if placed > 0 {
		oplog.Log("auto_pilot.reuse_fill", oplog.WithDetailf("placed=%d candidates=%d reusable=%d", placed, len(candidates), len(capacities)))
	}
	for _, job := range remaining {
		if reason := reuseRejectionReason(job, capacities, r2Client); reason != "" {
			acc.addReuseDiagnostic(job.ID, reason)
			oplog.LogJob("auto_pilot.reuse_fill_blocked", job.ID, "",
				oplog.WithDetail(reason))
		}
	}
	return placed, nil
}

func sendDeferredDemandHandoffs(ctx context.Context, database *sql.DB, r2Client *r2.Client, jobs []*db.Job, capacities []campaign.InstanceCapacity) {
	if database == nil || r2Client == nil || len(jobs) == 0 || len(capacities) == 0 {
		return
	}
	capacityByLaunch := make(map[int64]campaign.InstanceCapacity, len(capacities))
	for _, cap := range capacities {
		if cap.Instance != nil {
			capacityByLaunch[cap.Instance.ID] = cap
		}
	}
	deferredByLaunch := map[int64][]int64{}
	for _, job := range jobs {
		if job == nil || job.EffectiveStatus() != db.StatusQueued {
			continue
		}
		if _, blocked := queueblock.WaitingOnJobDependencyReason(database, job); !blocked {
			continue
		}
		for _, launchID := range queueblock.StrictDependencyLaunchIDs(database, job) {
			cap, ok := capacityByLaunch[launchID]
			if !ok {
				continue
			}
			if compatible, _ := campaign.MatchJobToInstanceWithUV(job, cap, r2Client); compatible {
				deferredByLaunch[launchID] = append(deferredByLaunch[launchID], job.ID)
			}
		}
	}
	deadline := time.Now().Add(deferredDemandHandoffWindow)
	for launchID, jobIDs := range deferredByLaunch {
		if err := autoPilotSendSuccessHandoff(ctx, r2Client, launchID, "deferred-demand", deadline, jobIDs); err != nil {
			oplog.Log("auto_pilot.success_handoff_error", oplog.WithError(err), oplog.WithDetailf("instance=%s jobs=%v", ids.FormatInstanceID(launchID), jobIDs))
			continue
		}
		oplog.Log("auto_pilot.success_handoff", oplog.WithDetailf("instance=%s jobs=%v deadline=%s", ids.FormatInstanceID(launchID), jobIDs, deadline.UTC().Format(time.RFC3339)))
	}
}

func reuseRejectionReason(job *db.Job, capacities []campaign.InstanceCapacity, r2Client *r2.Client) string {
	if job == nil || len(capacities) == 0 {
		return ""
	}
	reasons := make([]string, 0, 3)
	for _, cap := range capacities {
		if cap.Instance == nil {
			continue
		}
		ok, reason := campaign.MatchJobToInstanceWithUV(job, cap, r2Client)
		if ok {
			return ""
		}
		if len(reasons) < 3 {
			reasons = append(reasons, fmt.Sprintf("%s %s: %s", ids.FormatInstanceID(cap.Instance.ID), cap.Instance.DisplayGPUBrief(), reason))
		}
	}
	if len(reasons) == 0 {
		return ""
	}
	if len(capacities) > len(reasons) {
		reasons = append(reasons, fmt.Sprintf("+%d more", len(capacities)-len(reasons)))
	}
	return "could not reuse running instances: " + strings.Join(reasons, "; ")
}

// inventoryAwaitingReason describes inventory-tagged jobs that no eligible
// on-prem host could accept in the autopilot's inventory-first pass.
// Hostsync may also assign them; inventory-tagged jobs never enter rental planning.
const inventoryAwaitingReason = "inventory-tagged: waiting for on-prem host"

// persistInventoryAwaitingReasons writes the "waiting for on-prem host"
// reason to placement_reasons for each inventory-tagged unplaced job and
// returns the same map for inclusion in the autopilot result so the TUI's
// in-memory autoBlockReasons is consistent with what was just persisted.
func persistInventoryAwaitingReasons(database *sql.DB, jobs []*db.Job) map[int64]string {
	if len(jobs) == 0 {
		return nil
	}
	reasons := make(map[int64]string, len(jobs))
	for _, job := range jobs {
		if job == nil {
			continue
		}
		reasons[job.ID] = inventoryAwaitingReason
		appendPlacementReason(database, job.ID, inventoryAwaitingReason)
	}
	return reasons
}

// logNeedsDeferralChanges emits one entry when a candidate enters or changes
// its in-memory rental-needs deferral state. Jobs outside this pass's
// candidate set retain their last state until observed again.
func logNeedsDeferralChanges(candidates, waiting []*db.Job, reasons map[int64]string) {
	needsDeferralState.Lock()
	defer needsDeferralState.Unlock()
	active := make(map[int64]struct{}, len(waiting))
	observed := make(map[int64]struct{}, len(candidates))
	for _, job := range candidates {
		if job != nil {
			observed[job.ID] = struct{}{}
		}
	}
	for _, job := range waiting {
		if job == nil {
			continue
		}
		active[job.ID] = struct{}{}
		reason := reasons[job.ID]
		if previous, exists := needsDeferralState.reasons[job.ID]; exists && previous == reason {
			continue
		}
		needsDeferralState.reasons[job.ID] = reason
		oplog.LogJob("auto_pilot.needs_deferred", job.ID, "", oplog.WithDetailf("reason=%q", reason))
	}
	for jobID := range needsDeferralState.reasons {
		if _, wasObserved := observed[jobID]; wasObserved {
			if _, stillWaiting := active[jobID]; !stillWaiting {
				delete(needsDeferralState.reasons, jobID)
			}
		}
	}
}

// mergeNeedsWaitingReasons adds pass-local deferral reasons to the result
// without persisting them to consumer rows.
func mergeNeedsWaitingReasons(result *GroupedAutoPilotResult, waiting map[int64]string) *GroupedAutoPilotResult {
	if result == nil || len(waiting) == 0 {
		return result
	}
	if result.BlockedReasons == nil {
		result.BlockedReasons = make(map[int64]string, len(waiting))
	}
	for jobID, reason := range waiting {
		if _, exists := result.BlockedReasons[jobID]; !exists {
			result.BlockedReasons[jobID] = reason
		}
	}
	return result
}

// mergeInventoryReasons folds inventory-awaiting reasons into an
// autopilot result. Existing entries are not overwritten — the cloud
// path's reason wins if (somehow) the same job appears in both.
func mergeInventoryReasons(result *GroupedAutoPilotResult, inventory map[int64]string) *GroupedAutoPilotResult {
	if result == nil || len(inventory) == 0 {
		return result
	}
	if result.BlockedReasons == nil {
		result.BlockedReasons = make(map[int64]string, len(inventory))
	}
	for jobID, reason := range inventory {
		if _, exists := result.BlockedReasons[jobID]; exists {
			continue
		}
		result.BlockedReasons[jobID] = reason
	}
	return result
}

func persistBlockedReasonsForUnplaced(database *sql.DB, blockedReasons map[int64]string, structuredBlocked map[int64]*blockreason.Structured) {
	if database == nil {
		return
	}
	jobs, err := db.ListUnplacedJobs(context.Background(), database)
	if err != nil {
		return
	}
	unplaced := make(map[int64]struct{}, len(jobs))
	for _, job := range jobs {
		if job != nil {
			unplaced[job.ID] = struct{}{}
		}
	}
	for jobID, reason := range blockedReasons {
		if _, ok := unplaced[jobID]; !ok {
			delete(blockedReasons, jobID)
			continue
		}
		appendPlacementReason(database, jobID, reason)
		// Refresh the structured breakdown every pass. A single-cause
		// blocker has no entry in structuredBlocked; Marshal of a nil
		// reason is the empty string, which clears any stale value.
		_ = db.SetJobPlacementBlocked(database, jobID, structuredBlocked[jobID].Marshal())
	}
	for _, job := range jobs {
		if job == nil {
			continue
		}
		if _, blocked := blockedReasons[job.ID]; blocked {
			continue
		}
		if strings.TrimSpace(job.PlacementBlockedJSON) == "" {
			continue
		}
		// Provider-side or aged-out blockers must not linger after this pass.
		_ = db.SetJobPlacementBlocked(database, job.ID, "")
	}
}

// finalizeUnplacedBlockedReasons settles each candidate's verdict into its
// final (flat, *Structured) form, persists it, and returns the settled maps,
// the aggregate recheck need, and any candidate that ended the pass unplaced
// with no terminal verdict. The precedence rules that used to live in the four
// loops here are now a property of blockreason.VerdictBuilder.Settle; this
// function only iterates the verdicts, probes each job, and persists. See
// specs/campaign-lifecycle.allium § AutoPilotBlockedReasonIsAuthoritative.
func finalizeUnplacedBlockedReasons(
	database *sql.DB,
	verdicts map[int64]*blockreason.VerdictBuilder,
	remainingByID map[int64]*db.Job,
	candidateIDs []int64,
	capacities []campaign.InstanceCapacity,
	r2Client *r2.Client,
) (flat map[int64]string, structured map[int64]*blockreason.Structured, need blockreason.RecheckNeed, unclassified []int64, verifyErr error) {
	flat = map[int64]string{}
	structured = map[int64]*blockreason.Structured{}
	need = blockreason.RecheckNone
	for jobID, vb := range verdicts {
		if vb == nil {
			continue
		}
		job, ok := remainingByID[jobID]
		if !ok || job == nil {
			continue
		}
		probe := func(kind blockreason.BlockerKind, launch string) *blockreason.Structured {
			return placementFailureStructured(job, capacities, r2Client, kind, launch)
		}
		reason, s := vb.Settle(probe)
		if reason != "" {
			flat[jobID] = reason
			if jn := vb.Need(); jn > need {
				need = jn
			}
		}
		if s != nil {
			attachStructuralProof(job, s)
			structured[jobID] = s
		}
	}
	persistBlockedReasonsForUnplaced(database, flat, structured)
	// Terminal-classification invariant: any planned candidate still unplaced
	// with no settled verdict is an orchestration defect, not a blocked
	// reason. A failed re-list means the invariant cannot be checked, not
	// that it holds — surface the error rather than silently passing.
	currentUnplaced, listErr := db.ListUnplacedJobs(context.Background(), database)
	if listErr != nil {
		return flat, structured, need, nil, fmt.Errorf("verify autopilot outcomes: %w", listErr)
	}
	unplacedIDs := make(map[int64]struct{}, len(currentUnplaced))
	for _, j := range currentUnplaced {
		if j != nil {
			unplacedIDs[j.ID] = struct{}{}
		}
	}
	for _, jobID := range candidateIDs {
		if _, isUnplaced := unplacedIDs[jobID]; !isUnplaced {
			continue
		}
		if _, settled := flat[jobID]; !settled {
			unclassified = append(unclassified, jobID)
		}
	}
	return flat, structured, need, unclassified, nil
}

// attachStructuralProof sets the structural verdict the pass can prove from
// the job spec alone: its per-GPU memory floor exceeds every catalogued GPU
// its class matches. The proof outranks the by-construction-transient default
// — it is a property of the job spec and stays true even when the current
// blocker is also transient. Market emptiness is never structural: it cannot
// prove that an H200 offer will not appear.
func attachStructuralProof(job *db.Job, s *blockreason.Structured) {
	if job == nil || s == nil || s.Diagnosis == nil {
		return
	}
	if s.Diagnosis.Structural != nil && *s.Diagnosis.Structural {
		return
	}
	constraints := placement.ConstraintsFromJob(job)
	if strings.TrimSpace(constraints.GPUClass) == "" {
		return
	}
	// The floor placement enforces, not the stored one: a historical +2GB
	// headroom is rolled back before both search and reuse compare it.
	floor := max(constraints.GPUCapacityGB, vastai.StoredMemFloorGB(constraints.GPUClass, constraints.GPUMemGB))
	if basis := blockreason.StructuralBasisForMemoryFloor(constraints.GPUClass, floor, catalogPartsMatching(constraints.GPUClass)); basis != "" {
		s.Diagnosis.SetStructuralProof(basis)
	}
}

// catalogPartsMatching returns the catalogued part names that placement's
// class matcher accepts for class, so families ("nvidia") and generations
// ("ampere+") resolve exactly as they do for offers.
func catalogPartsMatching(class string) []string {
	constraint := placement.ParseGPUConstraint(strings.TrimSpace(class))
	seen := map[string]bool{}
	var parts []string
	for _, norm := range gpucatalog.KnownNormalizedClasses() {
		for _, name := range gpucatalog.NamesForNormalizedClass(norm) {
			if !seen[name] && constraint.MatchesGPUFullName(name) {
				seen[name] = true
				parts = append(parts, name)
			}
		}
	}
	return parts
}

func remainingLaunchCandidates(database *sql.DB, launchJobIDs []int64) (map[int64]*db.Job, []int64) {
	remainingByID := map[int64]*db.Job{}
	if database == nil || len(launchJobIDs) == 0 {
		return remainingByID, nil
	}
	launchScope := make(map[int64]struct{}, len(launchJobIDs))
	for _, jobID := range launchJobIDs {
		launchScope[jobID] = struct{}{}
	}
	jobs, err := db.ListUnplacedJobs(context.Background(), database)
	if err != nil {
		return remainingByID, nil
	}
	candidateIDs := make([]int64, 0, len(launchScope))
	for _, job := range jobs {
		if job == nil {
			continue
		}
		remainingByID[job.ID] = job
		if _, ok := launchScope[job.ID]; ok {
			candidateIDs = append(candidateIDs, job.ID)
		}
	}
	return remainingByID, candidateIDs
}

// autoReplanStuckInventoryJobs unplaces inventory-host queued jobs whose
// dispatch has been blocked past the replan threshold. ctx is the owning
// pass context: the per-job explanation reads producer declarations, so the
// scan must stop when the pass is canceled.
func autoReplanStuckInventoryJobs(ctx context.Context, database *sql.DB, scoped map[int64]struct{}, movingJobs map[int64]struct{}) (int, error) {
	jobs, err := db.ListJobs(database, db.StatusQueued, "", 0, nil, "unprocessed")
	if err != nil {
		return 0, fmt.Errorf("list queued jobs for auto-replan: %w", err)
	}
	now := time.Now()
	replanned := 0
	for _, job := range jobs {
		if ctx.Err() != nil {
			return replanned, ctx.Err()
		}
		if job == nil || !job.HasInventoryHost() || job.EffectiveStatus() != db.StatusQueued {
			continue
		}
		if len(scoped) > 0 {
			if _, ok := scoped[job.ID]; !ok {
				continue
			}
		}
		if _, moving := movingJobs[job.ID]; moving {
			continue
		}
		x := explain.ForJob(ctx, database, job, now)
		if !x.AutoReplanAllowed {
			continue
		}
		// A pool-intent job has no host pin to bring it back to the same host, so
		// unplacing it would let ordinary placement choose any host without
		// qualification. It stays queued here, and its placement reason says why
		// it was not replanned.
		if job.CLIResourceOverrides.BindsPoolIntent() {
			appendPlacementReason(database, job.ID, db.PoolIntentHeldReason(job.Host, "dispatch is blocked"))
			continue
		}
		oldTarget := job.TargetDisplay()
		if _, err := autoReplanUnplaceQueuedJob(database, job, ops.OptionsForMode(ops.TimeoutFast)); err != nil {
			return replanned, fmt.Errorf("auto-replan %s from %s: %w", ids.FormatJobID(job.ID), oldTarget, err)
		}
		reason := fmt.Sprintf("auto-replanned from %s after sustained dispatch block: %s", oldTarget, x.PrimaryReason)
		appendPlacementReason(database, job.ID, reason)
		_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
			EventKind: db.EventQueueDispatchAutoReplanned,
			JobID:     job.ID,
			Detail:    reason,
		})
		oplog.LogJob("auto_pilot.auto_replan", job.ID, oldTarget, oplog.WithDetail(reason))
		replanned++
	}
	if replanned > 0 {
		oplog.Log("auto_pilot.auto_replan", oplog.WithDetailf("jobs=%d", replanned))
	}
	return replanned, nil
}

func fulfillOpenMoveToNewIntents(ctx context.Context, database *sql.DB, scoped map[int64]struct{}) (int, error) {
	pruned, err := db.PruneMoveIntents(database, placementIntentProtectionWindow)
	if err != nil {
		return 0, err
	}
	for _, intent := range pruned {
		oplog.LogJob("auto_pilot.move_intent_pruned", intent.JobID, "",
			oplog.WithDetailf("intent=%d created_at=%d state=%s resolution=%q",
				intent.ID, intent.CreatedAt, intent.State, intent.Resolution))
	}
	intents, err := db.ListOpenNewMoveIntents(database)
	if err != nil {
		return 0, err
	}
	if len(intents) == 0 {
		return 0, nil
	}
	var launched int
	for _, intent := range intents {
		if intent == nil || intent.JobID <= 0 {
			continue
		}
		if len(scoped) > 0 {
			if _, ok := scoped[intent.JobID]; !ok {
				continue
			}
		}
		action, err := moveIntentRetryAction(database, intent)
		if err != nil {
			return launched, err
		}
		switch action {
		case moveIntentActionWait:
			continue
		case moveIntentActionConfirm:
			if err := db.ConfirmMoveTargetAccepted(database, intent.ID, "target accepted job before terminal"); err != nil {
				return launched, err
			}
			ops.ReportMoveInventorySourceStopForIntent(database, intent.ID)
			continue
		case moveIntentActionExhaust:
			if err := db.ResolveMoveIntent(database, intent.ID, db.MoveIntentStateCanceled, fmt.Sprintf("move-to-new exhausted %d launch attempts", intent.MaxAttempts)); err != nil {
				return launched, err
			}
			continue
		case moveIntentActionRetry:
			n, err := autoPilotLaunchMoveIntentRetry(ctx, database, intent)
			launched += n
			if err != nil {
				return launched, err
			}
		}
	}
	return launched, nil
}

type moveIntentAction int

const (
	moveIntentActionWait moveIntentAction = iota
	moveIntentActionRetry
	moveIntentActionExhaust
	moveIntentActionConfirm
	// moveIntentActionCleanupAndRetry means the target launch is terminal and
	// never started the job. The caller must consume the failed target
	// (HandleMoveTargetFailedBeforeStart / ResetLaunchJobs) before retrying;
	// the decision is not final because the transition outcome (Exhausted) is
	// only known after that cleanup, and the caller folds it into the final
	// action exactly as the original if-tree did.
	moveIntentActionCleanupAndRetry
)

// moveIntentObservation is the read-only input to decideMoveIntentAction. It
// captures every fact moveIntentRetryAction reads from the DB and the intent,
// so the decision stays side-effect-free and table-testable.
type moveIntentObservation struct {
	HasTargetLaunch        bool
	TargetLaunchID         int64 // set when HasTargetLaunch; the caller's cleanup needs it
	WithinProtectionWindow bool
	AttemptCount           int
	MaxAttempts            int
	LaunchFound            bool
	LaunchTerminal         bool
	AgentReady             bool
	TargetStartedJob       bool
}

// decideMoveIntentAction classifies an open move-to-new intent's next action
// from the gathered observation. It has no DB access and no side effects.
//
// The protection window applies only while no target launch exists; once a
// target launch is recorded, that launch's own lifecycle decides. A terminal
// launch that never started the job maps to moveIntentActionCleanupAndRetry:
// the caller performs the target cleanup, then folds the transition outcome.
func decideMoveIntentAction(obs moveIntentObservation) moveIntentAction {
	if !obs.HasTargetLaunch {
		if obs.WithinProtectionWindow {
			return moveIntentActionWait
		}
		if obs.AttemptCount >= obs.MaxAttempts {
			return moveIntentActionExhaust
		}
		return moveIntentActionRetry
	}
	if !obs.LaunchFound {
		if obs.AttemptCount >= obs.MaxAttempts {
			return moveIntentActionExhaust
		}
		return moveIntentActionRetry
	}
	if obs.TargetStartedJob {
		return moveIntentActionConfirm
	}
	if !obs.LaunchTerminal {
		if obs.AgentReady {
			return moveIntentActionConfirm
		}
		return moveIntentActionWait
	}
	return moveIntentActionCleanupAndRetry
}

func moveIntentRetryAction(database *sql.DB, intent *db.MoveIntent) (moveIntentAction, error) {
	obs, err := gatherMoveIntentObservation(database, intent)
	if err != nil {
		return moveIntentActionWait, err
	}
	action := decideMoveIntentAction(obs)
	if action != moveIntentActionCleanupAndRetry {
		return action, nil
	}
	// Terminal target launch that never started the job: consume the failed
	// target, then fold the transition outcome into the final action exactly
	// as the original if-tree did — Exhausted, or a spent durable attempt
	// budget, closes the intent; otherwise retry with a fresh target launch.
	transition, err := db.HandleMoveTargetFailedBeforeStart(database, intent.JobID, obs.TargetLaunchID, db.AttemptOutcomeOrphaned)
	if err != nil {
		return moveIntentActionWait, err
	}
	if !transition.Handled {
		if _, err := db.ResetLaunchJobs(database, obs.TargetLaunchID, db.AttemptOutcomeOrphaned); err != nil {
			return moveIntentActionWait, err
		}
	}
	if transition.Exhausted || obs.AttemptCount >= obs.MaxAttempts {
		return moveIntentActionExhaust, nil
	}
	return moveIntentActionRetry, nil
}

// gatherMoveIntentObservation reads the DB facts the retry decision needs.
// Any read error is surfaced to the caller, which maps it to Wait (with the
// error): a decision reached on a failed read is a guess.
func gatherMoveIntentObservation(database *sql.DB, intent *db.MoveIntent) (moveIntentObservation, error) {
	obs := moveIntentObservation{
		WithinProtectionWindow: time.Since(time.Unix(intent.CreatedAt, 0)) < placementIntentProtectionWindow,
		AttemptCount:           intent.AttemptCount,
		MaxAttempts:            intent.MaxAttempts,
	}
	if intent.TargetLaunchID == nil || *intent.TargetLaunchID <= 0 {
		return obs, nil
	}
	obs.HasTargetLaunch = true
	obs.TargetLaunchID = *intent.TargetLaunchID
	launch, err := db.GetLaunch(database, obs.TargetLaunchID)
	if err != nil {
		return obs, err
	}
	if launch == nil {
		return obs, nil
	}
	obs.LaunchFound = true
	started, err := moveIntentTargetStartedJob(database, intent.JobID, obs.TargetLaunchID)
	if err != nil {
		return obs, err
	}
	obs.TargetStartedJob = started
	obs.LaunchTerminal = campaign.IsInstanceTerminal(launch.Status)
	obs.AgentReady = launch.AgentReadyAtUnix != nil
	return obs, nil
}

func moveIntentTargetStartedJob(database *sql.DB, jobID, launchID int64) (bool, error) {
	var count int
	err := database.QueryRow(
		`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND launch_id = ? AND start_time IS NOT NULL AND start_time > 0`,
		jobID, launchID,
	).Scan(&count)
	return count > 0, err
}

func launchMoveIntentRetry(ctx context.Context, database *sql.DB, intent *db.MoveIntent) (int, error) {
	cfg, err := config.Load()
	if err != nil {
		return 0, err
	}
	clients, err := BuildCloudClients(cfg)
	if err != nil {
		return 0, err
	}
	if len(clients) == 0 {
		return 0, fmt.Errorf("no cloud providers available")
	}
	job, err := db.GetJobByID(database, intent.JobID)
	if err != nil {
		return 0, err
	}
	if job == nil {
		return 0, fmt.Errorf("job %d not found", intent.JobID)
	}
	launches, err := db.ListRunningLaunches(database)
	if err != nil {
		return 0, err
	}
	capacities := make([]campaign.InstanceCapacity, 0, len(launches))
	queuedCounts := make(map[int64]int, len(launches))
	for _, ci := range launches {
		liveJobs, jobsErr := db.GetLaunchJobsIncludingAttempts(database, ci.ID)
		if jobsErr != nil {
			continue
		}
		if cap, ok := campaign.NewInstanceCapacity(ci, countRunningJobsForMove(liveJobs)); ok {
			capacities = append(capacities, cap)
		}
		for _, j := range liveJobs {
			if j != nil && j.EffectiveStatus() == db.StatusQueued {
				queuedCounts[ci.ID]++
			}
		}
	}
	var sourceLaunchID int64
	if intent.SourceLaunchID != nil {
		sourceLaunchID = *intent.SourceLaunchID
	} else if job.LaunchID != nil {
		sourceLaunchID = *job.LaunchID
	}
	excludedMachines, err := db.FailedMoveTargetMachineIDs(database, intent)
	if err != nil {
		return 0, err
	}
	options, err := BuildOptionsWithSurvivalAndTelemetry(database, clients, job, capacities, queuedCounts, sourceLaunchID, cfg.CampaignReliability(), buildSurvivalModel(database), 0.4, excludedMachines)
	if err != nil {
		return 0, err
	}
	var selected *Option
	for i := range options {
		if options[i].IsNew {
			selected = &options[i]
			break
		}
	}
	if selected == nil {
		oplog.LogJob("auto_pilot.move_intent_retry_blocked", intent.JobID, "",
			oplog.WithDetail("no compatible new-instance destination found"))
		return 0, nil
	}
	if _, err := executeMoveOption(ctx, database, nil, cfg, clients, job, *selected, intent); err != nil {
		return 0, err
	}
	return 1, nil
}

// placeOnPremBeforeRental considers eligible inventory hosts for unplaced
// jobs before the rental planner sees them, in the order documented in
// docs/guides/placement.md: inventory hosts first, then existing rentals,
// then new rentals. It returns the inventory-tagged jobs still awaiting an
// on-prem host (for the caller to mark "waiting for on-prem host"), the
// remaining hostless jobs for rental planning, and the number placed.
//
// One bounded metrics collection allows up to a minute for SSH pool readiness
// and status collection, capped by the remaining pass deadline. Hosts are
// probed in parallel; missing metrics never imply confirmed eligibility.
// Assigned jobs enter their host queue through the existing on-prem sync path.
//
// Inventory-tagged jobs are on-prem-only: they are never compared against a
// rental estimate. The remaining hostless jobs — ordinary and cpu-intensive
// alike — take an eligible on-prem host unless the existing scorer expects a
// faster rental: ShouldSpillToRental keeps the wider 30-minute margin for
// cpu-intensive jobs and defers ordinary jobs to rental planning when a
// rental is estimated strictly faster. Rental-tagged and provider-pinned
// jobs pass through untouched (the shared eligibility predicate also rejects
// provider pins and machine affinity for any job it does evaluate).
func placeOnPremBeforeRental(ctx context.Context, database *sql.DB, cfg *config.Config, inventoryAwaiting []*db.Job, unplaced []*db.Job) ([]*db.Job, []*db.Job, int) {
	if database == nil || (len(inventoryAwaiting) == 0 && len(unplaced) == 0) {
		return inventoryAwaiting, unplaced, 0
	}
	hostNames, err := autoPilotLoadOnPremHostNames()
	if err != nil || len(hostNames) == 0 {
		return inventoryAwaiting, unplaced, 0
	}
	hostNames = placement.FilterUncordonedHostNames(ctx, database, hostNames)
	if len(hostNames) == 0 {
		return inventoryAwaiting, unplaced, 0
	}
	probeBudget := time.Minute
	if deadline, ok := ctx.Deadline(); ok {
		if remaining := time.Until(deadline); remaining < probeBudget {
			probeBudget = remaining
		}
	}
	if ctx.Err() != nil || probeBudget <= 0 {
		return inventoryAwaiting, unplaced, 0
	}
	metrics := autoPilotCollectOnPremMetrics(database, hostNames, probeBudget)
	if len(metrics) == 0 {
		return inventoryAwaiting, unplaced, 0
	}
	r2Client, _ := autoPilotBuildR2Client(cfg)
	onPremSource := &placement.OnPremSource{Metrics: metrics, R2Client: r2Client}
	placed := 0
	inventoryAwaiting, n := placeOnPremCandidates(ctx, database, cfg, onPremSource, inventoryAwaiting, false)
	placed += n
	unplaced, n = placeOnPremCandidates(ctx, database, cfg, onPremSource, unplaced, true)
	placed += n
	return inventoryAwaiting, unplaced, placed

}

// placeOnPremCandidates assigns each job to an eligible on-prem host scored
// by the shared placement engine. When beforeRental is set, rental-only and
// provider-pinned jobs pass through and the scorer's spill comparison may
// leave a job for rental planning instead; inventory jobs (beforeRental
// false) are assigned on-prem or left waiting, never spilled.
func placeOnPremCandidates(ctx context.Context, database *sql.DB, cfg *config.Config, onPremSource *placement.OnPremSource, jobs []*db.Job, beforeRental bool) ([]*db.Job, int) {
	remaining := make([]*db.Job, 0, len(jobs))
	placed := 0
	for _, job := range jobs {
		if job == nil {
			continue
		}
		if _, blocked := queueblock.WaitingOnJobDependencyReason(database, job); blocked {
			remaining = append(remaining, job)
			continue
		}
		constraints := placement.ConstraintsFromJob(job)
		excluded, err := db.FailedStagingTimeoutHosts(database, job.ID)
		if err != nil {
			// Unknown history must never send this job to a possibly failed host.
			remaining = append(remaining, job)
			continue
		}
		for host := range excluded {
			constraints.ExcludedHosts = append(constraints.ExcludedHosts, host)
		}
		sort.Strings(constraints.ExcludedHosts)
		if beforeRental && (db.HasRentalTag(constraints.Tags) || constraints.Provider != "") {
			remaining = append(remaining, job)
			continue
		}
		predict := placement.BuildJobPredictorFromConfig(cfg, constraints)
		plan, err := placement.Evaluate(ctx, placement.EvaluateRequest{
			Constraints: constraints,
			Predictor:   predict,
			Sources:     []placement.CandidateSource{onPremSource},
			Database:    database,
		})
		if err != nil || plan == nil || plan.Unplaced {
			remaining = append(remaining, job)
			continue
		}
		pick := plan.Fast
		if pick == nil {
			pick = plan.Cheap
		}
		if pick == nil || pick.Kind != placement.CandidateOnPrem || pick.OnPrem == nil || pick.OnPrem.Host == "" {
			remaining = append(remaining, job)
			continue
		}
		if beforeRental {
			rental := placement.EstimateRentalCompletion(database, constraints, predict)
			if rental != nil && placement.ShouldSpillToRental(pick.OnPrem.CompletionEst, rental.Total, constraints.Tags) {
				remaining = append(remaining, job)
				continue
			}
		}
		assigned, err := db.AssignJobHost(database, job.ID, pick.OnPrem.Host)
		if err != nil || !assigned {
			remaining = append(remaining, job)
			continue
		}
		placed++
		label := "auto_pilot.inventory_onprem"
		if beforeRental {
			label = "auto_pilot.compute_intensive_onprem"
			if !job.HasTag(db.TagComputeIntensive) {
				label = "auto_pilot.onprem_before_rental"
			}
		}
		oplog.LogJob(label, job.ID, pick.OnPrem.Host,
			oplog.WithDetailf("onprem_min=%.0f", pick.OnPrem.CompletionEst.Mean.Minutes()))
	}
	return remaining, placed

}

// logAutoPilotOnPremDiagnostics logs per-job on-prem eligibility and returns
// the per-job rejection detail for jobs no inventory host would take, so the
// caller can persist it on the structured blocked reason (the oplog line
// alone does not survive into weft info/explain).
func logAutoPilotOnPremDiagnostics(ctx context.Context, database *sql.DB, jobs []*db.Job) map[int64]string {
	if database == nil || len(jobs) == 0 {
		return nil
	}
	hostNames, err := placement.LoadHostNames()
	if err != nil || len(hostNames) == 0 {
		oplog.Log("auto_pilot.onprem_diagnostics_unavailable", oplog.WithError(err))
		return nil
	}
	metrics, recent, err := placement.RecentHostMetrics(database, hostNames, db.HostInfoStaleThreshold)
	if err != nil || !recent {
		oplog.Log("auto_pilot.onprem_diagnostics_unavailable", oplog.WithError(err), oplog.WithDetailf("recent=%t hosts=%d", recent, len(hostNames)))
		return nil
	}
	details := map[int64]string{}
	for _, job := range jobs {
		if job == nil || db.HasRentalTag(job.Tags) {
			continue
		}
		constraints := placement.ConstraintsFromJob(job)
		if constraints.Provider != "" {
			continue
		}
		scores, err := placement.ScoreHostsWithPredictor(ctx, database, constraints, metrics, nil)
		if err != nil {
			oplog.LogJob("auto_pilot.onprem_diagnostics_error", job.ID, "", oplog.WithError(err))
			continue
		}
		best := ""
		for _, score := range scores {
			if score.Eligible {
				best = score.Host
				break
			}
		}
		if best != "" {
			oplog.LogJob("auto_pilot.onprem_diagnostics", job.ID, best, oplog.WithDetail("eligible_onprem=true"))
			continue
		}
		detail := placement.FormatScoreRejectionDetail(scores, 4)
		details[job.ID] = detail
		oplog.LogJob("auto_pilot.onprem_diagnostics", job.ID, "", oplog.WithDetail("eligible_onprem=false "+detail))
	}
	return details

}

func submitAutoPilotReuseAssignments(ctx context.Context, database *sql.DB, r2Client *r2.Client, assignments []campaign.ReuseAssignment, acc *passAccum) int {
	recordReuse := func(jobID, instanceID int64, reason, detail string) {
		acc.recordReuse(jobID, []blockreason.ReuseRejection{{
			Instance: ids.FormatInstanceID(instanceID),
			Reason:   reason,
			Detail:   detail,
		}})
	}
	placed := 0
	for _, assignment := range assignments {
		if assignment.Job == nil || assignment.Instance.Instance == nil {
			continue
		}
		// Launch-attempt cap and backoff. The reuseBackoffRemaining check
		// below only tracks failed *submits*; a submit that succeeds and
		// then orphans resets nothing there, so without this gate an
		// instance that keeps bouncing a job would re-accept it every
		// autopilot pass without bound.
		if blocked, reason := campaign.ReuseRetryBlocked(database, assignment.Job.ID, 0, time.Now()); blocked {
			acc.addReuseDiagnostic(assignment.Job.ID, reason)
			recordReuse(assignment.Job.ID, assignment.Instance.Instance.ID, reason, "")
			continue
		}
		if remaining, count := reuseBackoffRemaining(database, assignment.Job.ID, time.Now()); remaining > 0 {
			detail := fmt.Sprintf("reuse backoff %s remaining (after %d failed submit(s))", remaining.Truncate(time.Second), count)
			emitReuseBackoffEvent(database, assignment.Job.ID, count, detail)
			acc.addReuseDiagnostic(assignment.Job.ID, detail)
			recordReuse(assignment.Job.ID, assignment.Instance.Instance.ID, detail, "")
			continue
		}
		if ok, reason := campaign.MatchJobToInstanceWithUV(assignment.Job, assignment.Instance, r2Client); !ok {
			acc.addReuseDiagnostic(assignment.Job.ID,
				fmt.Sprintf("could not reuse %s: %s", ids.FormatInstanceID(assignment.Instance.Instance.ID), reason))
			recordReuse(assignment.Job.ID, assignment.Instance.Instance.ID, reason, "")
			oplog.LogJob("auto_pilot.reuse_skipped", assignment.Job.ID, "",
				oplog.WithDetailf("instance=%d reason=%s", assignment.Instance.Instance.ID, reason))
			continue
		}
		submitResult, err := autoPilotSubmitJobsToInstance(ctx, database, r2Client, assignment.Instance.Instance.ID, []*db.Job{assignment.Job})
		if errors.Is(err, db.ErrJobCanceled) {
			oplog.LogJob("auto_pilot.reuse_skipped", assignment.Job.ID, "",
				oplog.WithDetailf("instance=%d reason=job canceled before claim", assignment.Instance.Instance.ID))
			continue
		}
		if err != nil {
			oplog.LogJob("auto_pilot.reuse_failed", assignment.Job.ID, "",
				oplog.WithError(err),
				oplog.WithDetailf("instance=%d", assignment.Instance.Instance.ID))
			// The submit path validates the source before claiming (see
			// campaign.ValidateJobSourceForCloud); a deterministic
			// rejection means the job is blocked on EVERY cloud avenue, so
			// it becomes the authoritative blocked reason — not a
			// per-instance reuse diagnostic — and stays out of the
			// reuse.submit_failed backoff stream (retrying cannot help).
			if errors.Is(err, weftsync.ErrSourceTooLarge) {
				acc.setLaunchBlocker(assignment.Job.ID, blockreason.KindPrecondition, err.Error())
				continue
			}
			acc.addReuseDiagnostic(assignment.Job.ID,
				fmt.Sprintf("could not reuse %s: submit failed: %s", ids.FormatInstanceID(assignment.Instance.Instance.ID), SummarizeAutoPilotError(err)))
			recordReuse(assignment.Job.ID, assignment.Instance.Instance.ID,
				"submit failed: "+SummarizeAutoPilotError(err), err.Error())
			_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind: db.EventReuseSubmitFailed,
				JobID:     assignment.Job.ID,
				LaunchID:  assignment.Instance.Instance.ID,
				ErrorText: SummarizeAutoPilotError(err),
			})
			continue
		}
		if len(submitResult.SubmittedJobIDs) != 1 || submitResult.SubmittedJobIDs[0] != assignment.Job.ID {
			continue
		}
		reuseBackoffEventEmitted.Delete(assignment.Job.ID)
		// A delivered request whose receipt is still pending is not yet a
		// success: campaign.ReconcilePendingReuseJobsRequests records
		// reuse.submit_ok when the destination admits it and
		// reuse.submit_failed when it rejects it, so the existing reuse
		// backoff streak reflects the receiver's actual decision.
		if submitResult.ReceiptConfirmed {
			_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind: db.EventReuseSubmitOK,
				JobID:     assignment.Job.ID,
				LaunchID:  assignment.Instance.Instance.ID,
			})
		}
		recordAutoPilotReuseDecision(database, assignment.Job, assignment.Instance, acc.verdict(assignment.Job.ID).RecordedReuse())
		placed++
	}
	return placed
}

// reuseBackoffEventEmitted tracks the last streak count for which a
// reuse.skipped.backoff event was recorded per job, so the per-pass loop
// emits at most one event per (job, count) pair (mirrors the relaunch
// path's backoffEventEmitted).
var reuseBackoffEventEmitted sync.Map

// reuseBackoffRemaining derives the reuse-path backoff from the persisted
// reuse.submit_failed streak (retrypolicy.BackoffRemaining owns the window
// arithmetic, shared with the relaunch path). Only the automatic autopilot
// paths are gated; manual weft job move bypasses this.
func reuseBackoffRemaining(database *sql.DB, jobID int64, now time.Time) (time.Duration, int) {
	count, lastFailureAt, err := db.ReuseFailureStreak(database, jobID)
	if err != nil {
		return 0, count
	}
	return retrypolicy.BackoffRemaining(count, time.Unix(lastFailureAt, 0), now), count
}

func emitReuseBackoffEvent(database *sql.DB, jobID int64, count int, detail string) {
	if prev, ok := reuseBackoffEventEmitted.Load(jobID); ok && prev.(int) == count {
		return
	}
	reuseBackoffEventEmitted.Store(jobID, count)
	_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:     db.EventReuseSkippedBackoff,
		JobID:         jobID,
		AttemptNumber: count,
		Detail:        detail,
	})
}

func jobsByIDInOrder(jobs map[int64]*db.Job, ids []int64) []*db.Job {
	out := make([]*db.Job, 0, len(ids))
	for _, id := range ids {
		if job := jobs[id]; job != nil {
			out = append(out, job)
		}
	}
	return out
}

// mergeRelaunchReasonsIntoBlockedReasons populates blocked-reason verdicts
// from a RelaunchResult. Per-job reasons (result.JobReasons) take precedence
// over per-instance reasons (result.NotReplacedReasons), because the latter is
// keyed by failed predecessor instance and aggregates reasons across every
// sibling job that shared that instance — yielding a "multiple reasons (...)"
// string that is incorrect for any individual job. The per-instance map is
// retained as a fallback for jobs that lack a per-job reason entry. The
// reasons arrive as external strings from the campaign package, so they are
// recorded as KindUnclassified and classified by the string path.
func mergeRelaunchReasonsIntoBlockedReasons(
	acc *passAccum,
	result *campaign.RelaunchResult,
	failedInstanceByJob map[int64]int64,
) {
	if acc == nil || result == nil {
		return
	}
	for jobID, reason := range result.JobReasons {
		if strings.TrimSpace(reason) == "" {
			continue
		}
		acc.setLaunchBlocker(jobID, blockreason.KindUnclassified, reason)
	}
	for jobID, failedID := range failedInstanceByJob {
		if failedID == 0 {
			continue
		}
		if acc.isBlocked(jobID) {
			continue
		}
		if reason, ok := result.NotReplacedReasons[failedID]; ok && strings.TrimSpace(reason) != "" {
			acc.setLaunchBlocker(jobID, blockreason.KindUnclassified, reason)
		}
	}
}

func selectLaunchGroupsWithinHeadroom(groups []campaign.LaunchGroup, headroom int) ([]campaign.LaunchGroup, []campaign.LaunchGroup, int) {
	if len(groups) == 0 {
		return nil, nil, 0
	}
	sorted := append([]campaign.LaunchGroup(nil), groups...)
	sort.SliceStable(sorted, func(i, j int) bool {
		a := sorted[i]
		b := sorted[j]
		if maxLaunchGroupPriority(a) != maxLaunchGroupPriority(b) {
			return maxLaunchGroupPriority(a) > maxLaunchGroupPriority(b)
		}
		ratioA := launchGroupValue(a)
		ratioB := launchGroupValue(b)
		if ratioA != ratioB {
			return ratioA > ratioB
		}
		if a.CostPerHourCents != b.CostPerHourCents {
			return a.CostPerHourCents < b.CostPerHourCents
		}
		return minLaunchGroupJobID(a) < minLaunchGroupJobID(b)
	})

	accepted := make([]campaign.LaunchGroup, 0, len(sorted))
	rejected := make([]campaign.LaunchGroup, 0, len(sorted))
	used := 0
	for _, group := range sorted {
		if group.RateCapAuthorized {
			accepted = append(accepted, group)
			continue
		}
		if group.CostPerHourCents <= 0 {
			continue
		}
		if used+group.CostPerHourCents <= headroom {
			accepted = append(accepted, group)
			used += group.CostPerHourCents
			continue
		}
		rejected = append(rejected, group)
	}
	return accepted, rejected, used
}

func applyAcceptedLaunchGroups(plan *campaign.AutoPlacementPlan, groups []campaign.LaunchGroup, acc *passAccum) {
	plan.LaunchGroups = append([]campaign.LaunchGroup(nil), groups...)
	plan.LaunchJobIDs = nil
	plan.LaunchRateCentsPerHour = 0
	for _, group := range groups {
		plan.LaunchRateCentsPerHour += group.CostPerHourCents
		jobIDs := append([]int64(nil), group.JobIDs...)
		sort.Slice(jobIDs, func(i, j int) bool { return jobIDs[i] < jobIDs[j] })
		plan.LaunchJobIDs = append(plan.LaunchJobIDs, jobIDs...)
		for _, jobID := range jobIDs {
			acc.remove(jobID)
		}
	}
}

func maxLaunchGroupPriority(group campaign.LaunchGroup) int {
	return group.Priority
}

func cheapestLaunchGroupCost(groups []campaign.LaunchGroup) int {
	cheapest := 0
	for _, group := range groups {
		if group.CostPerHourCents <= 0 {
			continue
		}
		if cheapest == 0 || group.CostPerHourCents < cheapest {
			cheapest = group.CostPerHourCents
		}
	}
	return cheapest
}

func launchGroupValue(group campaign.LaunchGroup) float64 {
	cost := group.CostPerHourCents
	if cost <= 0 {
		return 0
	}
	return float64(len(group.JobIDs)) / float64(cost)
}

func sumLaunchGroupCost(groups []campaign.LaunchGroup) int {
	total := 0
	for _, group := range groups {
		if group.CostPerHourCents > 0 {
			total += group.CostPerHourCents
		}
	}
	return total
}

func minLaunchGroupJobID(group campaign.LaunchGroup) int64 {
	if len(group.JobIDs) == 0 {
		return 0
	}
	minID := group.JobIDs[0]
	for _, id := range group.JobIDs[1:] {
		if id < minID {
			minID = id
		}
	}
	return minID
}

// Launch-side reasons used to compose the launch+reuse breakdown. Both are
// shared with the dispatch policy's reason classifier, which must be able to
// recognize these fragments to tell a budget verdict from a market one.
const (
	noRentalHeadroomLaunchReason  = blockreason.NoRentalHeadroomHeadline
	reuseRejectedHeadlineFragment = blockreason.ReuseRejectedHeadline
)

// blockReasonBase composes the combined launch+reuse summary headline from a
// launch-side reason. The result reads "<launch>; running instances couldn't
// accept this job".
func blockReasonBase(launch string) string {
	return launch + "; " + reuseRejectedHeadlineFragment
}

func noRentalHeadroomReason(job *db.Job, capacities []campaign.InstanceCapacity, r2Client *r2.Client) string {
	return placementFailureStructured(job, capacities, r2Client, blockreason.KindBudget, noRentalHeadroomLaunchReason).Flat()
}

// reuseDiagnosisInstances re-probes the running-instance avenue for a
// planner-blocked job and returns the coded per-instance diagnosis entries.
func reuseDiagnosisInstances(job *db.Job, capacities []campaign.InstanceCapacity, r2Client *r2.Client) []blockreason.DiagnosisRejectedInstance {
	_, instances := reuseDiagnosisRejections(job, capacities, r2Client)
	return instances
}

// plannerDiagnosis composes the versioned diagnosis from the planner's
// carrier. campaign cannot import blockreason (the import runs the other
// way), so the enum-to-code mapping and the search projection live here.
func plannerDiagnosis(d *campaign.BlockDiagnosis) *blockreason.Diagnosis {
	diag := blockreason.NewDiagnosis()
	switch d.Category {
	case campaign.PlannerBlockNoOffers:
		diag.Category = blockreason.CategoryNoOffers
	case campaign.PlannerBlockOfferFetchUnavailable:
		diag.Category = blockreason.CategoryOfferFetchUnavailable
	}
	diag.Search = blockreason.DiagnosisSearchFromOfferConstraints(d.Search, d.SearchProvider, d.OffersFound, d.SearchCompleted)
	diag.FilterStage = d.FilterStage
	if d.FilterStage == campaign.FilterStageSurvival && d.SurvivalThreshold > 0 {
		diag.Survival = &blockreason.DiagnosisSurvival{
			Threshold:    d.SurvivalThreshold,
			BestRejected: d.SurvivalBestRejected,
		}
	}
	return diag
}

// placementFailureStructured builds the full launch/reuse breakdown for a job
// the autopilot could neither launch a new instance for nor reuse onto a
// running one. Launch is the authoritative primary reason (supplied by the
// caller — "no rental headroom" for the run-rate gate); each running instance that refused the job
// contributes a secondary reuse-rejection entry. When any running instance is
// compatible, the launch reason is the whole story and no reuse detail is
// attached.
//
// The structured form also carries the versioned placement diagnosis: the
// category the blocker kind maps to (when it maps to one) and the coded
// per-instance reuse rejections.
func placementFailureStructured(job *db.Job, capacities []campaign.InstanceCapacity, r2Client *r2.Client, kind blockreason.BlockerKind, launchReason string) *blockreason.Structured {
	summary := blockReasonBase(launchReason)
	s := &blockreason.Structured{
		Summary: summary,
		Launch:  launchReason,
	}
	rejections, instances := reuseDiagnosisRejections(job, capacities, r2Client)
	if rejections == nil {
		return s
	}
	s.Reuse = rejections
	for _, r := range rejections {
		if r.Reason != "" {
			s.Summary = summary + ": " + r.Reason
			break
		}
	}
	if category := blockreason.CategoryForKind(kind); category != "" || len(instances) > 0 {
		diag := blockreason.NewDiagnosis()
		diag.Category = category
		diag.RejectedInstances = instances
		s.Diagnosis = diag
	}
	return s
}

// reuseDiagnosisRejections re-probes the reuse avenue: it matches the job
// against every candidate instance in instance-ID order and returns the prose
// rejections alongside their coded diagnosis form. A compatible instance
// short-circuits to (nil, nil) — reuse was blocked elsewhere, so there is
// nothing per-instance to report.
func reuseDiagnosisRejections(job *db.Job, capacities []campaign.InstanceCapacity, r2Client *r2.Client) ([]blockreason.ReuseRejection, []blockreason.DiagnosisRejectedInstance) {
	if job == nil || len(capacities) == 0 {
		return nil, nil
	}
	sorted := append([]campaign.InstanceCapacity(nil), capacities...)
	sort.Slice(sorted, func(i, j int) bool {
		a := int64(0)
		b := int64(0)
		if sorted[i].Instance != nil {
			a = sorted[i].Instance.ID
		}
		if sorted[j].Instance != nil {
			b = sorted[j].Instance.ID
		}
		return a < b
	})
	rejections := make([]blockreason.ReuseRejection, 0, len(sorted))
	instances := make([]blockreason.DiagnosisRejectedInstance, 0, len(sorted))
	for _, cap := range sorted {
		ok := false
		reason := ""
		var code campaign.MismatchCode
		if r2Client != nil {
			ok, reason, code = campaign.MatchJobToInstanceWithUVDiagnosed(job, cap, r2Client)
		} else {
			ok, reason, code = campaign.MatchJobToInstanceDiagnosed(job, cap)
		}
		if ok {
			// A running instance is compatible; reuse was blocked elsewhere,
			// so the launch reason is the whole story.
			return nil, nil
		}
		inst := blockreason.DiagnosisRejectedInstance{
			Reason: string(code),
			Detail: strings.TrimSpace(reason),
		}
		if cap.Instance != nil {
			inst.InstanceID = ids.FormatInstanceID(cap.Instance.ID)
			inst.Label = strings.TrimSpace(cap.Instance.DisplayGPUBrief())
		}
		entry := blockreason.ReuseRejection{Instance: inst.InstanceID, Reason: strings.TrimSpace(reason)}
		rejections = append(rejections, entry)
		instances = append(instances, inst)
	}
	return rejections, instances
}

func countRunningJobs(jobs []*db.Job) int {
	count := 0
	for _, j := range jobs {
		if j != nil && j.EffectiveStatus() == db.StatusRunning {
			count++
		}
	}
	return count
}

func launchedClassFromResult(database *sql.DB, instanceIDs []int64) string {
	if database == nil || len(instanceIDs) != 1 {
		return ""
	}
	launch, err := db.GetLaunch(database, instanceIDs[0])
	if err != nil || launch == nil {
		return ""
	}
	if label := strings.TrimSpace(launch.DisplayGPUBrief()); label != "" {
		return label
	}
	if label := strings.TrimSpace(launch.DisplayGPUSpec()); label != "" {
		return label
	}
	return ""
}

func formatRateCents(cents int) string {
	return fmt.Sprintf("$%.2f", float64(cents)/100)
}
