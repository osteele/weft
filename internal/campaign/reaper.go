package campaign

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// Reaper rule names from specs/campaign-lifecycle.allium § ExternalReaper.
const (
	ReaperRuleNeverBooted        = "NeverBooted"
	ReaperRuleBootstrapStuck     = "BootstrapStuck"
	ReaperRuleAgentGone          = "AgentGone"
	ReaperRuleLifetimeExceeded   = "LifetimeExceeded"
	ReaperRuleSelfDestructFailed = "SelfDestructFailed"
)

// Default reaper thresholds (spec: reaper.*). Each sits far above the
// reconciler's and the on-instance supervisor's so those act first; the
// reaper is the backstop for when neither is running.
const (
	DefaultReaperNeverBooted    = 45 * time.Minute
	DefaultReaperBootstrapStuck = 90 * time.Minute
	DefaultReaperAgentGone      = 60 * time.Minute
	DefaultReaperLifetimeMargin = 30 * time.Minute
	DefaultReaperCompleteMargin = 30 * time.Minute
	// DefaultReaperPausedHold is how long the age and heartbeat rules wait
	// on an instance the provider reports paused ("stopped" / "offline"):
	// a paused container writes nothing, and the reconciler deliberately
	// waits stalePauseTimeout for an outbid interruptible to resume.
	DefaultReaperPausedHold = stalePauseTimeout + time.Hour

	// DefaultReaperReadTimeout bounds each individual R2 marker read.
	DefaultReaperReadTimeout = 3 * time.Second
)

// ReaperThresholds holds the five rule thresholds. The zero value is not
// usable; start from DefaultReaperThresholds and override.
type ReaperThresholds struct {
	NeverBooted    time.Duration
	BootstrapStuck time.Duration
	AgentGone      time.Duration
	LifetimeMargin time.Duration
	CompleteMargin time.Duration
	PausedHold     time.Duration
}

// DefaultReaperThresholds returns the spec defaults.
func DefaultReaperThresholds() ReaperThresholds {
	return ReaperThresholds{
		NeverBooted:    DefaultReaperNeverBooted,
		BootstrapStuck: DefaultReaperBootstrapStuck,
		AgentGone:      DefaultReaperAgentGone,
		LifetimeMargin: DefaultReaperLifetimeMargin,
		CompleteMargin: DefaultReaperCompleteMargin,
		PausedHold:     DefaultReaperPausedHold,
	}
}

// MarkerPresence is the three-valued state of one R2 marker read, per the
// repo's absence-of-evidence rule: confirmed present (with the R2
// last-modified time), confirmed absent (not-found), or unknown (anything
// else, including timeouts and the observer's own network being down).
type MarkerPresence int

const (
	MarkerUnknown MarkerPresence = iota
	MarkerAbsent
	MarkerPresent
)

// ReaperMarker is the observation of a single R2 marker.
type ReaperMarker struct {
	Presence MarkerPresence
	// ModTime is the object's R2 last-modified time; meaningful only when
	// Presence is MarkerPresent.
	ModTime time.Time
}

// ReaperObservations is everything the reaper knows about one weft-labeled
// provider instance. Every field derived from an R2 read is three-valued:
// the Known booleans distinguish "read confirmed present" from "could not
// read" so an unreadable manifest never masquerades as a young launch.
type ReaperObservations struct {
	// LaunchTime is the earliest R2 write time among the launch-requested
	// marker (written just before the provider create) and the campaign
	// manifest (uploaded after it); these are the launch's only dateable
	// anchors on a host without the SQLite database. LaunchTimeKnown is
	// false unless one of them was confirmed present.
	LaunchTime      time.Time
	LaunchTimeKnown bool
	// MaxLifetime is the manifest's supervisor.max_lifetime_seconds (which
	// already includes the grace period and drain allowance); zero means
	// the manifest set no lifetime bound. MaxLifetimeKnown is false when
	// the manifest itself was not confirmed present (or its body was
	// unreadable), so this rule input stays unknown rather than defaulting.
	MaxLifetime      time.Duration
	MaxLifetimeKnown bool
	OnStartStage     ReaperMarker
	BootstrapStage   ReaperMarker
	Heartbeat        ReaperMarker
	// GraceActivity is any object under the launch's grace prefix (status,
	// jobs, acks, extend requests). Grace extension and grace resubmission
	// both move the authorized end, which only the instance knows, so any
	// grace activity (or an unreadable prefix) makes the lifetime bound
	// unknowable here.
	GraceActivity ReaperMarker
	Complete      ReaperMarker
	// AgentStartup is the marker the agent rewrites on every start. The
	// supervisor measures MaxLifetime from the agent's first start; this
	// marker's time is that or later, so measuring from it can only make the
	// reaper act after the supervisor would.
	AgentStartup ReaperMarker
	// ProviderPaused reports that the provider lists the instance as paused
	// ("stopped" / "offline"); the age and heartbeat rules then wait
	// PausedHold instead of their own thresholds.
	ProviderPaused bool
}

// ReaperDecision is the outcome of evaluating one instance. Exactly one of
// Rule or Skipped is populated in the no-fire case: Rule names the first
// firing rule (spec order) with its Evidence; when no rule fires, Skipped
// lists each rule that could not be evaluated because a marker it consults
// is unknown (e.g. "AgentGone: heartbeat marker unknown"). An empty Rule
// with an empty Skipped means the instance is within every threshold.
type ReaperDecision struct {
	Rule     string
	Evidence string
	Skipped  []string
}

// EvaluateReaper applies the ExternalReaper rules to one instance's
// observations. It is pure: no I/O, no clocks other than the now argument.
func EvaluateReaper(obs ReaperObservations, now time.Time, th ReaperThresholds) ReaperDecision {
	var skipped []string
	if obs.ProviderPaused {
		// A paused container writes no markers; the reconciler waits
		// stalePauseTimeout for a resume, so the reaper waits longer still.
		th.NeverBooted = max(th.NeverBooted, th.PausedHold)
		th.BootstrapStuck = max(th.BootstrapStuck, th.PausedHold)
		th.AgentGone = max(th.AgentGone, th.PausedHold)
	}

	// NeverBooted — launch age over the threshold and none of the three
	// bootstrap-activity markers exists. Consults the manifest (launch
	// time) and the onstart stage, bootstrap stage, and heartbeat markers.
	if reason := neverBootedSkip(obs); reason != "" {
		skipped = append(skipped, ReaperRuleNeverBooted+": "+reason)
	} else if age := now.Sub(obs.LaunchTime); age >= th.NeverBooted &&
		obs.OnStartStage.Presence == MarkerAbsent &&
		obs.BootstrapStage.Presence == MarkerAbsent &&
		obs.Heartbeat.Presence == MarkerAbsent {
		return ReaperDecision{Rule: ReaperRuleNeverBooted, Evidence: fmt.Sprintf(
			"launch age %s ≥ never-booted threshold %s; onstart stage, bootstrap stage, and heartbeat markers all confirmed absent",
			age.Round(time.Second), th.NeverBooted)}
	}

	// BootstrapStuck — the bootstrap chain started (a stage marker exists)
	// but no heartbeat ever appeared, and the most recent stage write is
	// over the threshold. Consults the heartbeat and both stage markers.
	if reason := bootstrapStuckSkip(obs); reason != "" {
		skipped = append(skipped, ReaperRuleBootstrapStuck+": "+reason)
	} else if obs.Heartbeat.Presence == MarkerAbsent {
		if latest, ok := latestStageWrite(obs); ok && now.Sub(latest) >= th.BootstrapStuck {
			return ReaperDecision{Rule: ReaperRuleBootstrapStuck, Evidence: fmt.Sprintf(
				"heartbeat marker confirmed absent; %s marker last written %s ago ≥ bootstrap-stuck threshold %s",
				latestStageName(obs), now.Sub(latest).Round(time.Second), th.BootstrapStuck)}
		}
	}

	// AgentGone — the heartbeat exists but has not been rewritten within
	// the threshold. A missing heartbeat is never evidence for this rule;
	// that shape is NeverBooted's.
	switch obs.Heartbeat.Presence {
	case MarkerUnknown:
		skipped = append(skipped, ReaperRuleAgentGone+": heartbeat marker unknown")
	case MarkerPresent:
		if age := now.Sub(obs.Heartbeat.ModTime); age >= th.AgentGone {
			return ReaperDecision{Rule: ReaperRuleAgentGone, Evidence: fmt.Sprintf(
				"heartbeat last written %s ago ≥ agent-gone threshold %s",
				age.Round(time.Second), th.AgentGone)}
		}
	}

	// LifetimeExceeded — the manifest bounds the rental, the bound plus the
	// margin has passed, and the grace prefix is confirmed empty. Grace
	// extension and resubmission move the authorized end to one only the
	// instance knows; present or unknown grace activity blocks the rule.
	switch {
	case !obs.MaxLifetimeKnown:
		skipped = append(skipped, ReaperRuleLifetimeExceeded+": manifest supervisor settings unknown")
	case obs.MaxLifetime <= 0:
		// Manifest positively sets no lifetime bound: the rule's
		// "max_lifetime_seconds is set" requirement fails.
	case obs.AgentStartup.Presence == MarkerUnknown:
		skipped = append(skipped, ReaperRuleLifetimeExceeded+": agent-startup marker unknown")
	case obs.AgentStartup.Presence == MarkerAbsent:
		// The supervisor measures the bound from the agent's start; with no
		// agent start there is no lifetime running (NeverBooted and
		// BootstrapStuck cover that shape).
	case obs.GraceActivity.Presence == MarkerUnknown:
		skipped = append(skipped, ReaperRuleLifetimeExceeded+": grace activity unknown")
	case obs.GraceActivity.Presence == MarkerPresent:
		// Grace extended or resubmitted: the authorized end moved and is
		// not knowable from here.
	default:
		if age := now.Sub(obs.AgentStartup.ModTime); age >= obs.MaxLifetime+th.LifetimeMargin {
			return ReaperDecision{Rule: ReaperRuleLifetimeExceeded, Evidence: fmt.Sprintf(
				"agent running %s ≥ manifest max lifetime %s plus %s margin; no grace activity",
				age.Round(time.Second), obs.MaxLifetime, th.LifetimeMargin)}
		}
	}

	// SelfDestructFailed — the campaign-complete marker says the agent
	// finished and self-destructed, but the instance is still billable.
	switch obs.Complete.Presence {
	case MarkerUnknown:
		skipped = append(skipped, ReaperRuleSelfDestructFailed+": campaign-complete marker unknown")
	case MarkerPresent:
		if age := now.Sub(obs.Complete.ModTime); age >= th.CompleteMargin {
			return ReaperDecision{Rule: ReaperRuleSelfDestructFailed, Evidence: fmt.Sprintf(
				"campaign-complete marker written %s ago ≥ complete-margin threshold %s and instance still billable",
				age.Round(time.Second), th.CompleteMargin)}
		}
	}

	return ReaperDecision{Skipped: skipped}
}

// neverBootedSkip returns the skip reason when a marker NeverBooted consults
// is unknown, or "" when the rule is evaluable.
func neverBootedSkip(obs ReaperObservations) string {
	switch {
	case !obs.LaunchTimeKnown:
		return "launch time unknown (manifest not confirmed present)"
	case obs.OnStartStage.Presence == MarkerUnknown:
		return "onstart stage marker unknown"
	case obs.BootstrapStage.Presence == MarkerUnknown:
		return "bootstrap stage marker unknown"
	case obs.Heartbeat.Presence == MarkerUnknown:
		return "heartbeat marker unknown"
	}
	return ""
}

// bootstrapStuckSkip returns the skip reason when a marker BootstrapStuck
// consults is unknown, or "" when the rule is evaluable.
func bootstrapStuckSkip(obs ReaperObservations) string {
	switch {
	case obs.Heartbeat.Presence == MarkerUnknown:
		return "heartbeat marker unknown"
	case obs.OnStartStage.Presence == MarkerUnknown:
		return "onstart stage marker unknown"
	case obs.BootstrapStage.Presence == MarkerUnknown:
		return "bootstrap stage marker unknown"
	}
	return ""
}

// latestStageWrite returns the most recent R2 write time across the stage
// markers that are confirmed present, and whether any is present at all.
func latestStageWrite(obs ReaperObservations) (time.Time, bool) {
	latest := time.Time{}
	ok := false
	for _, m := range []ReaperMarker{obs.OnStartStage, obs.BootstrapStage} {
		if m.Presence == MarkerPresent && (!ok || m.ModTime.After(latest)) {
			latest, ok = m.ModTime, true
		}
	}
	return latest, ok
}

// latestStageName names which stage marker is the later write, for evidence
// strings.
func latestStageName(obs ReaperObservations) string {
	switch {
	case obs.OnStartStage.Presence == MarkerPresent &&
		(obs.BootstrapStage.Presence != MarkerPresent || !obs.BootstrapStage.ModTime.After(obs.OnStartStage.ModTime)):
		return "onstart stage"
	case obs.BootstrapStage.Presence == MarkerPresent:
		return "bootstrap stage"
	default:
		return "stage"
	}
}

// ReaperRuleTermination maps a firing reaper rule to the launch terminal
// status and termination reason recorded in the intent marker, so the
// laptop records the cause the way its own rules would.
func ReaperRuleTermination(rule string) (terminalStatus, terminationReason string) {
	switch rule {
	case ReaperRuleSelfDestructFailed:
		return db.LaunchStatusCompleted, db.TerminationReasonCompleted
	case ReaperRuleNeverBooted, ReaperRuleBootstrapStuck:
		return db.LaunchStatusFailed, db.TerminationReasonBootstrapTimeout
	default: // AgentGone, LifetimeExceeded
		return db.LaunchStatusFailed, db.TerminationReasonInfraFailure
	}
}

// ReaperStore is the minimal R2 surface the reaper observer uses; *r2.Client
// satisfies it. Small so command-level tests can substitute a fake without
// mocking the module under test.
type ReaperStore interface {
	// HeadObject probes a marker key for existence plus last-modified time.
	HeadObject(ctx context.Context, key string) (*r2.ObjectInfo, error)
	// GetObjectWithMeta reads a small object's body plus last-modified time
	// (used for the campaign manifest).
	GetObjectWithMeta(ctx context.Context, key string) ([]byte, time.Time, error)
	// ListObjectsLimited probes a prefix for any object (grace activity).
	ListObjectsLimited(ctx context.Context, prefix string, maxObjects int) ([]r2.ObjectInfo, bool, error)
	// PutObject writes the termination intent marker.
	PutObject(ctx context.Context, key string, body io.Reader, contentType string) error
}

// ReaperSweepOptions configures RunReaperSweep.
type ReaperSweepOptions struct {
	Thresholds ReaperThresholds
	// ReadTimeout bounds each individual R2 read; zero uses
	// DefaultReaperReadTimeout.
	ReadTimeout time.Duration
	// Apply false is a dry run: decisions are reported, nothing is
	// destroyed and no intent is written.
	Apply bool
	// Now overrides the clock for tests; zero uses time.Now.
	Now time.Time
}

// ReaperListingError records a provider whose instance listing failed. That
// provider's instances are never destroyed this sweep: a listing you could
// not complete is unknown, and the reaper destroys only on positive evidence.
type ReaperListingError struct {
	Provider cloud.Provider
	Err      error
}

// ReaperInstanceReport is the per-instance outcome of one sweep.
type ReaperInstanceReport struct {
	Provider   cloud.Provider
	ProviderID string
	Label      string
	LaunchID   int64
	Decision   ReaperDecision
	// WouldDestroy is true when a rule fired and Apply was false (dry run).
	WouldDestroy bool
	// Destroyed is true when Apply was set and the provider destroy
	// succeeded.
	Destroyed bool
	// IntentErr records a termination-intent write failure. It never blocks
	// the destroy: the reaper exists for when the rest of the system is
	// unavailable.
	IntentErr error
	// DestroyErr records a failed provider destroy.
	DestroyErr error
}

// ReaperSweepResult aggregates one sweep.
type ReaperSweepResult struct {
	Reports       []ReaperInstanceReport
	ListingErrors []ReaperListingError
	// SkippedUnlabeled counts listed instances without a weft label/name;
	// they are never touched or reported per-instance.
	SkippedUnlabeled int
	// SkippedNoLaunchID counts weft-labeled instances whose label names a
	// campaign rather than a launch (weft/c42): the reaper cannot date
	// them from the provider label alone.
	SkippedNoLaunchID int
}

// RunReaperSweep lists weft-labeled instances from every provider, observes
// each one's R2 markers with bounded reads, evaluates the ExternalReaper
// rules, and — only with opts.Apply — writes a termination intent and
// destroys. A provider whose listing fails is reported and skipped entirely.
// No SQLite database is opened or consulted anywhere on this path.
func RunReaperSweep(ctx context.Context, clients []cloud.Client, store ReaperStore, opts ReaperSweepOptions) ReaperSweepResult {
	now := opts.Now
	if now.IsZero() {
		now = time.Now()
	}
	timeout := opts.ReadTimeout
	if timeout <= 0 {
		timeout = DefaultReaperReadTimeout
	}
	var result ReaperSweepResult
	for _, client := range clients {
		instances, err := listInstancesForOrphanSweep(ctx, client)
		if err != nil {
			result.ListingErrors = append(result.ListingErrors, ReaperListingError{Provider: client.Provider(), Err: err})
			continue
		}
		for i := range instances {
			inst := &instances[i]
			if !isWeftInstance(inst.Label) {
				result.SkippedUnlabeled++
				continue
			}
			launchID, ok := extractLaunchID(inst.Label)
			if !ok {
				result.SkippedNoLaunchID++
				continue
			}
			if !needsProviderDestroy(inst) {
				continue // already destroyed/dead: nothing billable to reap
			}
			obs := observeReaperInstance(ctx, store, launchID, timeout)
			obs.ProviderPaused = isPausedProviderStatus(inst.Status) ||
				(inst.IntendedStatus == cloud.ProviderStatusStopped && inst.Status != cloud.ProviderStatusRunning)
			decision := EvaluateReaper(obs, now, opts.Thresholds)
			report := ReaperInstanceReport{
				Provider:   client.Provider(),
				ProviderID: inst.ProviderID,
				Label:      inst.Label,
				LaunchID:   launchID,
				Decision:   decision,
			}
			if decision.Rule == "" {
				result.Reports = append(result.Reports, report)
				continue
			}
			report.WouldDestroy = true
			if opts.Apply {
				report.IntentErr, report.DestroyErr = reapInstance(ctx, store, client, report, decision, now)
				report.Destroyed = report.DestroyErr == nil
			}
			result.Reports = append(result.Reports, report)
		}
	}
	return result
}

// observeReaperInstance reads the campaign manifest and the five rule
// markers for one launch. Every read is bounded by timeout and lands in one
// of the three presence states; anything but a confirmed present or
// confirmed not-found is unknown.
func observeReaperInstance(ctx context.Context, store ReaperStore, launchID int64, timeout time.Duration) ReaperObservations {
	var obs ReaperObservations

	manifestCtx, cancel := context.WithTimeout(ctx, timeout)
	body, lastModified, err := store.GetObjectWithMeta(manifestCtx, r2keys.CampaignManifest(launchID))
	cancel()
	switch {
	case err == nil:
		obs.LaunchTime, obs.LaunchTimeKnown = lastModified, true
		var manifest cloud.CampaignManifest
		if jsonErr := json.Unmarshal(body, &manifest); jsonErr == nil {
			obs.MaxLifetime = time.Duration(manifest.Supervisor.MaxLifetimeSeconds) * time.Second
			obs.MaxLifetimeKnown = true
		}
		// An unreadable body dates the launch but leaves the supervisor
		// settings unknown.
	case r2.IsNotFound(err):
		// Confirmed absent: the launch is not one the reaper can date.
	default:
		// Unknown: not evidence either way.
	}

	obs.OnStartStage = headReaperMarker(ctx, store, r2keys.InstanceOnStartStage(launchID), timeout)
	obs.BootstrapStage = headReaperMarker(ctx, store, r2keys.BootstrapStage(launchID), timeout)
	obs.Heartbeat = headReaperMarker(ctx, store, r2keys.InstanceHeartbeat(launchID), timeout)
	obs.GraceActivity = listReaperPrefix(ctx, store, r2keys.GracePrefix(launchID), timeout)
	if requested := headReaperMarker(ctx, store, r2keys.InstanceLaunchRequested(launchID), timeout); requested.Presence == MarkerPresent {
		if !obs.LaunchTimeKnown || requested.ModTime.Before(obs.LaunchTime) {
			obs.LaunchTime, obs.LaunchTimeKnown = requested.ModTime, true
		}
	}
	obs.Complete = headReaperMarker(ctx, store, r2keys.CampaignComplete(launchID), timeout)
	obs.AgentStartup = headReaperMarker(ctx, store, r2keys.InstanceAgentStartup(launchID), timeout)
	return obs
}

// headReaperMarker probes one marker key, mapping the read onto the
// three-valued presence states: confirmed present (with last-modified),
// confirmed absent (not-found), unknown (anything else).
func headReaperMarker(ctx context.Context, store ReaperStore, key string, timeout time.Duration) ReaperMarker {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	info, err := store.HeadObject(probeCtx, key)
	cancel()
	switch {
	case err == nil && info != nil:
		return ReaperMarker{Presence: MarkerPresent, ModTime: info.LastModified}
	case err == nil:
		return ReaperMarker{Presence: MarkerUnknown}
	case r2.IsNotFound(err):
		return ReaperMarker{Presence: MarkerAbsent}
	default:
		return ReaperMarker{Presence: MarkerUnknown}
	}
}

// reapInstance writes the termination intent and destroys one provider
// instance. The intent write is best-effort and never blocks the destroy;
// the final intent state is written afterwards so the laptop reconciler can
// record the outcome (an active intent on a still-billable instance keeps
// the reconciler's own destroy requirement).
func reapInstance(ctx context.Context, store ReaperStore, client cloud.Client, report ReaperInstanceReport, decision ReaperDecision, now time.Time) (intentErr, destroyErr error) {
	terminalStatus, terminationReason := ReaperRuleTermination(decision.Rule)
	marker := instanceintent.Marker{
		TerminalStatus:     terminalStatus,
		TerminationReason:  terminationReason,
		ProviderInstanceID: report.ProviderID,
		Detail:             fmt.Sprintf("reaper:%s: %s", decision.Rule, decision.Evidence),
		State:              instanceintent.StateOpen,
		RequestedAtUnix:    now.Unix(),
	}

	if err := writeReaperIntent(ctx, store, report.LaunchID, &marker); err != nil {
		intentErr = err
	}

	marker.State = instanceintent.StateDestroying
	marker.DestroyStartedAtUnix = time.Now().Unix()
	marker.DestroyAttempts = 1
	destroyErr = client.DestroyInstance(report.ProviderID)
	if errors.Is(destroyErr, cloud.ErrInstanceNotFound) {
		// Gone between the listing and the delete: confirmed absent.
		destroyErr = nil
	}
	if destroyErr != nil {
		marker.LastError = destroyErr.Error()
	} else {
		marker.State = instanceintent.StateSucceeded
		marker.DestroySucceededAtUnix = time.Now().Unix()
	}
	if err := writeReaperIntent(ctx, store, report.LaunchID, &marker); err != nil && intentErr == nil {
		intentErr = err
	}
	return intentErr, destroyErr
}

// writeReaperIntent marshals and writes the termination intent marker.
func writeReaperIntent(ctx context.Context, store ReaperStore, launchID int64, marker *instanceintent.Marker) error {
	data, err := json.Marshal(marker)
	if err != nil {
		return fmt.Errorf("marshal termination intent: %w", err)
	}
	if err := store.PutObject(ctx, r2keys.InstanceTerminationIntent(launchID), bytes.NewReader(data), "application/json"); err != nil {
		return fmt.Errorf("write termination intent: %w", err)
	}
	return nil
}

// Compile-time check that the production R2 client satisfies the reaper's
// store interface.
var _ ReaperStore = (*r2.Client)(nil)

// listReaperPrefix reports whether any object exists under prefix, mapped
// onto the three presence states. ModTime is not meaningful here.
func listReaperPrefix(ctx context.Context, store ReaperStore, prefix string, timeout time.Duration) ReaperMarker {
	probeCtx, cancel := context.WithTimeout(ctx, timeout)
	objects, _, err := store.ListObjectsLimited(probeCtx, prefix, 1)
	cancel()
	switch {
	case err != nil:
		return ReaperMarker{Presence: MarkerUnknown}
	case len(objects) > 0:
		return ReaperMarker{Presence: MarkerPresent}
	default:
		return ReaperMarker{Presence: MarkerAbsent}
	}
}
