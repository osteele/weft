package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
	logutil "github.com/osteele/weft/internal/logging"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// signalLivePhaseJobKill asks the agent to stop the actual process when a
// fresh running phase conflicts with a stale terminal attempt row. It is a
// package-level seam so tests can observe the signal without R2.
var signalLivePhaseJobKill = func(jobID, launchID int64) {
	cfg, err := config.Load()
	if err != nil {
		slog.Warn("cannot signal live-phase job stop without config", "component", "reconcile", "job_id", jobID, "instance", launchID, "error", err)
		return
	}
	r2Cfg, err := cfg.R2Settings().ToCloudR2Config()
	if err != nil {
		slog.Warn("cannot signal live-phase job stop without credentials", "component", "reconcile", "job_id", jobID, "instance", launchID, "error", err)
		return
	}
	r2Client, err := r2.New(r2.Config{
		AccountID:       r2Cfg.AccountID,
		AccessKeyID:     r2Cfg.AccessKeyID,
		SecretAccessKey: r2Cfg.SecretAccessKey,
		Bucket:          r2Cfg.Bucket,
	})
	if err != nil || r2Client == nil {
		slog.Warn("cannot signal live-phase job stop without R2", "component", "reconcile", "job_id", jobID, "instance", launchID, "error", err)
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	body := strings.NewReader(fmt.Sprintf("%d", jobID))
	if err := r2Client.PutObject(ctx, r2keys.InstanceKillJobRequest(launchID, jobID), body, "text/plain"); err != nil {
		slog.Warn("failed to signal live-phase job stop", "component", "reconcile", "job_id", jobID, "instance", launchID, "error", err)
	}
}

// InstanceActionKind describes what reconciliation action should be taken.
type InstanceActionKind int

const (
	ActionNone                  InstanceActionKind = iota
	ActionDisplayOnly                              // stall message only, no state change
	ActionGraceExpired                             // grace deadline passed -> destroy + fail
	ActionDonorComplete                            // donor ready marker -> destroy + complete
	ActionTerminationIntent                        // R2 intent -> destroy + mark terminal
	ActionEmptyStatusTimeout                       // stuck with no provider status -> fail
	ActionBootstrapStalled                         // no bootstrap progress -> fail
	ActionBootstrapComplete                        // bootstrap stalled but R2 completion marker found -> complete
	ActionProviderDead                             // provider says dead (with hysteresis) -> fail/complete
	ActionSelfDestructFailed                       // jobs terminal, instance lingering -> finalize launch + destroy
	ActionSetupStalled                             // setup phase unchanged too long -> fail
	ActionRunningStalled                           // running phase + stale heartbeat too long -> fail
	ActionIdleAfterReadyTimeout                    // agent reached ready but never started a job -> fail
	ActionPause                                    // provider stopped instance (preempted / account pause) -> launch=paused
	ActionResume                                   // previously paused launch resumed by provider -> launch=running
	ActionHedgeRedundant                           // DB adjudication proved this launch has no retained useful work
	ActionTerminalLivePhase                        // live phase reports running job that is already terminal in DB
	ActionStaleHeartbeat                           // heartbeat stale + agent probe dead/unreachable -> fail (reconciler-only)
	ActionSpendCapReached                          // observed spend reached the declared ceiling -> destroy
)

// graceShutdownTimeout is how long after the grace deadline Weft
// waits for the agent to write a termination intent before force-destroying.
// The agent normally self-destructs within seconds of its deadline; this
// timeout is a safety net for unresponsive agents.
const graceShutdownTimeout = 2 * time.Minute

// InstanceAction describes what reconciliation action to take for a cloud instance.
type InstanceAction struct {
	Kind              InstanceActionKind
	TerminalStatus    string    // db status to set (failed, completed, "")
	TerminalAt        time.Time // authoritative terminal time; zero means execution time
	TerminationReason string    // reason string for DB
	StallMessage      string    // human-readable message
	DestroyProvider   bool      // whether to destroy the provider instance
	ResetJobs         bool      // whether to reset jobs to unplaced
	AttemptOutcome    string    // attempt outcome when resetting/closing

	// Provider-state snapshot at the time the action was decided. Carried
	// through to the oplog at ExecuteAction time so post-mortems can see
	// the raw classifier inputs without re-fetching from the provider.
	ObservedProviderStatus         string
	ObservedProviderIntendedStatus string
	ObservedProviderStatusMsg      string
}

// JobState summarizes the aggregate state of jobs associated with a cloud instance.
type JobState struct {
	HasStartedJob    bool
	AllJobsTerminal  bool
	AllJobsCompleted bool
	AllJobsCanceled  bool
	AnyFailed        bool
	AnyOrphaned      bool
	LatestJobEnd     int64 // unix timestamp of latest job end, 0 if none
}

// ComputeJobState computes aggregate job state from a list of jobs.
func ComputeJobState(jobs []*db.Job, outcomes map[int64]string) JobState {
	s := JobState{
		AllJobsTerminal:  true,
		AllJobsCompleted: len(jobs) > 0,
		AllJobsCanceled:  len(jobs) > 0,
	}
	for _, j := range jobs {
		displayStatus := AttemptDisplayStatus(j, outcomes)
		if jobStartedOnInstance(j) {
			s.HasStartedJob = true
		}
		// A superseded attempt migrated to a newer attempt (e.g. requeued by
		// `weft edit --retry`); its outcome belongs to that new attempt, not to
		// this launch. Treat it as terminal-and-neutral: it neither blocks
		// AllJobsTerminal nor drags the launch to a failed/canceled terminal
		// status. Without this, a launch whose only job was requeued away sits
		// non-terminal forever and is never reaped.
		if displayStatus != db.AttemptOutcomeSuperseded {
			if !IsJobTerminal(displayStatus) {
				s.AllJobsTerminal = false
				s.AllJobsCompleted = false
				s.AllJobsCanceled = false
			} else {
				if displayStatus != db.StatusCompleted {
					s.AllJobsCompleted = false
				}
				if displayStatus != db.StatusCanceled {
					s.AllJobsCanceled = false
				}

				switch displayStatus {
				case db.StatusFailed, db.StatusDead, db.StatusKilled:
					s.AnyFailed = true
				case db.AttemptOutcomeOrphaned:
					s.AnyOrphaned = true
				}
			}
		}
		if j.EndTime != nil && *j.EndTime > s.LatestJobEnd {
			s.LatestJobEnd = *j.EndTime
		}
	}
	return s
}

// jobStartedOnInstance reports whether the job actually executed.
// start_time is the only reliable signal; see specs/campaign-lifecycle.allium
// Instance.has_started_job for the watchdog rationale and accepted edge case.
func jobStartedOnInstance(j *db.Job) bool {
	if j == nil {
		return false
	}
	return j.StartTime > 0
}

func (s JobState) TerminalLaunchStatus() (status string, reason string, ok bool) {
	if !s.HasStartedJob || !s.AllJobsTerminal {
		return "", "", false
	}
	switch {
	case s.AllJobsCompleted:
		return db.LaunchStatusCompleted, db.TerminationReasonCompleted, true
	case s.AllJobsCanceled:
		return db.LaunchStatusCancelled, db.TerminationReasonCancelled, true
	case s.AnyFailed:
		return db.LaunchStatusFailed, db.TerminationReasonJobFailure, true
	case s.AnyOrphaned:
		return db.LaunchStatusFailed, db.TerminationReasonInfraFailure, true
	default:
		return db.LaunchStatusFailed, db.TerminationReasonJobFailure, true
	}
}

// CheckInstanceParams holds all the pre-fetched state needed to evaluate an instance.
type CheckInstanceParams struct {
	CI           *db.Launch
	ProviderInst *cloud.Instance
	ProviderErr  error
	// Exact quoted-rate metering belongs to the primary provider create
	// attempt. Zero reservation means this evidence is unavailable.
	RentalBudgetReservationMicros int64
	RentalBudgetMeteredMicros     int64
	// ProviderStatusUnknownFor is how long provider status polling has been
	// continuously failing for this launch — the unbroken stretch of passes
	// where ProviderInst was nil with a non-nil ProviderErr, tracked by
	// Reconciler.noteProviderStatusPoll. Zero on the first failing pass and
	// whenever the most recent poll returned instance data. Only meaningful
	// when ProviderInst == nil && ProviderErr != nil; consulted by the
	// watchdog rules that defer terminating interruptible launches while
	// provider status is unknown (a failed poll is not evidence of death —
	// an outbid interruptible instance must be waited on, not destroyed).
	ProviderStatusUnknownFor time.Duration
	R2Client                 *r2.Client
	JobState                 JobState
	PauseTolerant            bool
	InstancePhase            string // reconciled display/check phase
	// RawInstancePhase is the phase marker exactly as read from R2, before
	// reconciliation with DB job status. Empty with InstancePhaseUnknown
	// false means the read succeeded and the agent has written no phase.
	RawInstancePhase string
	// PreCommandSince is the named job's .started time, or the latest started
	// non-terminal job's time. Staging uses its own PhaseChangedAt instead:
	// another job having started does not anchor the current job's prewarm.
	PreCommandSince *time.Time
	BootstrapStage  string // from R2
	// OnStartStage is the last value of the OnStart shell's stage marker
	// (e.g. apt-installing, rclone-failed, onstart-deps-ready) — the step
	// the provider's OnStart script reached before bootstrap.sh took over.
	// Empty once bootstrap.sh starts (BootstrapStage takes over) or once a
	// job phase is reported. OnStartStageChangedAt is the R2 last-modified
	// time of that marker, i.e. when the stage last advanced; a frozen value
	// means the OnStart chain stalled mid-install. Used by rules 4e/4f.
	OnStartStage          string
	OnStartStageChangedAt *time.Time
	HeartbeatAge          time.Duration
	Heartbeat             *HeartbeatSample
	HeartbeatUnknown      bool
	InstancePhaseUnknown  bool
	BootstrapStageUnknown bool
	Now                   time.Time

	// TerminationIntent from R2 or DB (pre-fetched by caller)
	TerminationIntent *instanceintent.Marker

	// BootstrapSurvival holds bootstrap thresholds from historical survival
	// analysis. Individual thresholds may remain configured defaults when the
	// observed curve does not cross their cutoff. Nil uses package defaults.
	BootstrapSurvival *db.BootstrapSurvival

	// PhaseChangedAt is when the current InstancePhase was first observed.
	// Nil means unknown (phase stall check is skipped).
	PhaseChangedAt *time.Time

	// Structured job progress is a semantic task-progress signal emitted by
	// the job. ChangedAt advances only when the (job, phase, percent) tuple
	// changes; repeated reports of the same value do not prove progress.
	JobProgressID        int64
	JobProgressPct       int
	JobProgressChangedAt *time.Time

	// LastProviderStatusChangeAt is the time of the most recent
	// provider_status_transitions row for this launch that records an actual
	// status change; rows marking the provider first becoming legible carry an
	// empty old_status and are excluded. Used to anchor
	// rule 4b's pre-running timeout on time-since-status-went-non-running
	// instead of launched_at, so a previously-running instance gets a
	// fresh deadline when it transitions to a non-running status.
	// Nil means unknown — falls back to lifecycle start.
	LastProviderStatusChangeAt *time.Time

	// SetupSurvival holds setup-phase thresholds from historical survival
	// analysis. Individual thresholds may remain configured defaults when the
	// observed curve does not cross their cutoff. Nil uses package defaults.
	SetupSurvival *db.SetupSurvival

	// OnStartProbePresent is true when the OnStart script's first-line
	// probe (a curl PUT to the presigned URL) has landed in R2. The
	// probe is the earliest evidence the container actually executed
	// OnStart with outbound network. Used by the dud-provider watchdog
	// (rule 4d) to distinguish "provider says running but container never
	// started" from "container running, OnStart in flight".
	OnStartProbePresent bool

	// OnStartScriptVerification is the SSH-observed verdict on whether the
	// provider installed weft's OnStart script into the container. Unknown
	// unless the dud-window check ran and completed. Only
	// cloud.OnStartConfirmedMissing licenses action; see rule 4c-onstart.
	OnStartScriptVerification cloud.OnStartVerification

	// BootstrapActivitySeen is true when current or historical bootstrap
	// stage data exists for the launch. It protects the dud-provider
	// watchdog from false-firing on transient empty R2 reads after
	// bootstrap has already shown progress.
	BootstrapActivitySeen bool

	// RunningPhaseJobTerminalSince is set when InstancePhase reports
	// running:<job> but that job's attempt on this launch is already
	// terminal in the DB. A fresh heartbeat can otherwise keep a dead
	// launch alive forever while queued attempts stay attached to it.
	RunningPhaseJobID            int64
	RunningPhaseJobStatus        string
	RunningPhaseJobTerminalSince *time.Time

	// LaunchPublication carries the aggregated exact-attempt publication and
	// drain verdict for the physical attempts that ran on this launch,
	// collected from the canonical attempt_publication_state rows by
	// SyncedState.CheckParams. The zero value is unsettled: rule 6's
	// terminal-job cleanup shortcut runs only on positive evidence that
	// every deciding attempt's required-artifact publication and drain
	// terminally settled (or settled with an explicit terminal failure).
	// Pending, absent-report, legacy-unknown, lookup-error, and
	// identity-ambiguous evidence must defer the shortcut, never authorize
	// it.
	LaunchPublication LaunchPublicationEvidence
}

// setupStallThresholds returns the setup-phase warn and terminate thresholds
// shared by rules 5b and 5c. Learned thresholds only: assigning the raw
// survival fields adopted the survival *defaults* (15m/25m) whenever a struct
// was present, which is nearly always, so the deliberately loosened constants
// almost never took effect — and a zero-valued struct would have set a 0s
// deadline that fires on sight.
func (p CheckInstanceParams) setupStallThresholds() (warn, terminate time.Duration) {
	warn = defaultSetupStallWarn
	terminate = defaultSetupStallTerminate
	if learned, ok := p.SetupSurvival.LearnedWarn(); ok {
		warn = learned
	}
	if learned, ok := p.SetupSurvival.LearnedTerminate(); ok {
		terminate = learned
	}
	return warn, terminate
}

// agentReportsPreCommand reports positive, fresh evidence that the agent has
// not launched a command: a fresh heartbeat from a live agent whose phase is
// pre-command, and a successful R2 phase read that does not contradict it.
// An unknown or stale heartbeat, or an unknown phase read, is not evidence.
func (p CheckInstanceParams) agentReportsPreCommand() bool {
	hb := p.Heartbeat
	if hb == nil || p.HeartbeatUnknown || p.InstancePhaseUnknown {
		return false
	}
	if hb.AgentAlive != nil && !*hb.AgentAlive {
		return false
	}
	if p.HeartbeatAge <= 0 || p.HeartbeatAge > effectiveHeartbeatStaleThreshold(p.CI.AgentReadyAtUnix, p.Now) {
		return false
	}
	return isPreCommandPhase(hb.Phase) && isPreCommandPhase(p.RawInstancePhase)
}

// isPreCommandPhase reports phases before command launch: none, starting,
// staging, setup or GPU warmup. Execution, finalizing, uploads, between-job,
// grace and slotted phases are not pre-command.
func isPreCommandPhase(phase string) bool {
	phase = strings.TrimSpace(phase)
	if phase == "" || phase == PhaseStarting {
		return true
	}
	verb, _, ok := ParsePhaseJobID(phase)
	return ok && (verb == PhaseStaging || verb == PhaseSetup || verb == PhaseGPUWarmup)
}

// providerObservedNotRunning reports a positive provider reading of a
// non-running status. It is the population StaleNonRunningStatus (rule 4b)
// and, once terminal statuses are excluded, ProviderDead (rule 7) adjudicate;
// DudVastDetection (rule 4d) stands down on it. A nil or empty status is
// unknown, never not-running: the unknown-streak bound governs that case.
func (p CheckInstanceParams) providerObservedNotRunning() bool {
	return p.ProviderInst != nil &&
		p.ProviderInst.Status != "" &&
		p.ProviderInst.Status != cloud.ProviderStatusRunning
}

// effectiveMaxEmptyStatusTime returns the empty-status kill threshold. A
// learned bootstrap terminate threshold replaces the legacy 1-minute constant
// so slow provider status propagation is not misclassified as a provider
// failure, clamped to maxEmptyStatusTimeCeiling; see that constant for the
// derivation.
func (p CheckInstanceParams) effectiveMaxEmptyStatusTime() time.Duration {
	if d, ok := p.BootstrapSurvival.LearnedTerminate(); ok {
		return min(d, maxEmptyStatusTimeCeiling)
	}
	return maxEmptyStatusTime
}

// effectiveMaxPreRunningStatusTime returns the pre-running-status kill
// threshold. Uses the learned bootstrap survival terminate threshold when one
// exists, clamped to maxPreRunningStatusTimeCeiling; see that constant for the
// derivation and for why the legacy fallback is too tight.
func (p CheckInstanceParams) effectiveMaxPreRunningStatusTime() time.Duration {
	if d, ok := p.BootstrapSurvival.LearnedTerminate(); ok {
		return min(d, maxPreRunningStatusTimeCeiling)
	}
	return maxPreRunningStatusTime
}

// effectiveLaunchingPhaseTimeout returns the launching-phase safety-net
// timeout. Uses the learned bootstrap survival terminate threshold when one
// exists.
func (p CheckInstanceParams) effectiveLaunchingPhaseTimeout() time.Duration {
	if d, ok := p.BootstrapSurvival.LearnedTerminate(); ok {
		return d
	}
	return launchingPhaseTimeout
}

// effectiveDudVastTimeout returns the dud-provider detection window. Uses the
// learned bootstrap survival terminate threshold when one exists, clamped to
// dudVastTimeoutCeiling: the learned curve measures bootstrap completion, not
// probe arrival, so it may extend this window but must not define it.
func (p CheckInstanceParams) effectiveDudVastTimeout() time.Duration {
	if d, ok := p.BootstrapSurvival.LearnedTerminate(); ok {
		return min(d, dudVastTimeoutCeiling)
	}
	return dudVastTimeout
}

// effectiveOnStartStallTimeout returns the per-stage OnStart stall timeout.
// Uses the learned setup survival terminate threshold when one exists.
func (p CheckInstanceParams) effectiveOnStartStallTimeout() time.Duration {
	if d, ok := p.SetupSurvival.LearnedTerminate(); ok {
		return d
	}
	return onStartStallTimeout
}

// effectiveOnStartTotalActiveTimeout returns the total OnStart active-time
// cap. Uses the learned setup survival terminate threshold when one exists.
func (p CheckInstanceParams) effectiveOnStartTotalActiveTimeout() time.Duration {
	if d, ok := p.SetupSurvival.LearnedTerminate(); ok {
		return d
	}
	return onStartTotalActiveTimeout
}

// deferTerminationForUnknownStatus returns a display-only deferral action
// when a watchdog termination must be held back: the launch is interruptible,
// provider status is unknown (the most recent poll failed — ProviderInst nil
// with a non-nil ProviderErr), and status has been unknown for less than
// stalePauseTimeout. An outbid interruptible instance stops heartbeating and
// making phase progress while it waits for resume or a bid raise; when
// status polling is also failing (e.g. `vastai show instances` timing out on
// a slow network) the watchdogs cannot distinguish "outbid, recoverable"
// from "dead", so they defer instead of destroying a recoverable rental.
// Past stalePauseTimeout — the same bound the pause-wait path uses — the
// caller terminates as usual. Non-interruptible launches and passes where
// the poll succeeded are never deferred. Two further exemptions: a fresh
// heartbeat (read, not unknown, within the effective stale threshold) is
// positive evidence the container is running, so unknown provider status
// gives no reason to wait; and the spend-cap rule is never deferred at all
// (a declared ceiling is not conditional on provider status). context
// describes the watchdog condition that would have fired (e.g. "agent
// heartbeat stale for 5m").
func deferTerminationForUnknownStatus(p CheckInstanceParams, context string) (InstanceAction, bool) {
	if p.CI == nil || p.CI.InstanceType != cloud.InstanceTypeInterruptible {
		return InstanceAction{}, false
	}
	if p.ProviderInst != nil || p.ProviderErr == nil {
		return InstanceAction{}, false // provider status known (or never polled)
	}
	if errors.Is(p.ProviderErr, cloud.ErrInstanceNotFound) {
		// A definitive not-found is an answer, not a failed poll: the provider
		// says the instance no longer exists, so deferring only delays requeue
		// of its jobs. The dead-confirm hysteresis still absorbs single blips.
		return InstanceAction{}, false
	}
	if p.ProviderStatusUnknownFor >= stalePauseTimeout {
		return InstanceAction{}, false
	}
	if p.Heartbeat != nil && !p.HeartbeatUnknown && p.HeartbeatAge > 0 &&
		p.HeartbeatAge <= effectiveHeartbeatStaleThreshold(p.CI.AgentReadyAtUnix, p.Now) {
		// A fresh heartbeat is positive evidence the container is running,
		// not paused: the agent is ticking, so a failed provider status poll
		// gives no reason to wait. (ProviderStatusUnknownDefersTermination.)
		return InstanceAction{}, false
	}
	return InstanceAction{
		Kind:         ActionDisplayOnly,
		StallMessage: fmt.Sprintf("%s but provider status unknown (poll failing for %s) — deferring termination for interruptible instance", context, p.ProviderStatusUnknownFor.Truncate(time.Second)),
	}, true
}

// CheckInstance evaluates what reconciliation action should be taken for a
// single cloud instance. This is the single source of truth for all instance
// reconciliation decisions. It does not mutate state, but may perform read-only
// R2 queries (donor ready check, completion marker).
//
// Hysteresis state (dead confirmation, probe failures) is tracked on the
// Reconciler. For WatchInstance, use a per-goroutine Reconciler.
func (r *Reconciler) CheckInstance(p CheckInstanceParams) InstanceAction {
	action := r.checkInstance(p)
	if !isDestructiveLivenessAction(action.Kind) {
		return action
	}
	if action.Kind == ActionSpendCapReached {
		// A ceiling the user declared is not conditional on provider status:
		// unknown status never defers the spend cap.
		return action
	}
	context := action.StallMessage
	if context == "" {
		context = "liveness watchdog would terminate instance"
	}
	if deferred, ok := deferTerminationForUnknownStatus(p, context); ok {
		return deferred
	}
	return action
}

func isDestructiveLivenessAction(kind InstanceActionKind) bool {
	switch kind {
	case ActionEmptyStatusTimeout, ActionBootstrapStalled, ActionSetupStalled,
		ActionRunningStalled, ActionIdleAfterReadyTimeout, ActionTerminalLivePhase,
		ActionStaleHeartbeat, ActionSpendCapReached:
		return true
	default:
		return false
	}
}

func (r *Reconciler) checkInstance(p CheckInstanceParams) (action InstanceAction) {
	ci := p.CI
	if ci == nil {
		return InstanceAction{Kind: ActionNone}
	}

	// Stamp the provider snapshot onto every non-no-op action so
	// ExecuteAction can record it in the oplog.
	defer func() {
		if action.Kind == ActionNone || action.Kind == ActionDisplayOnly || p.ProviderInst == nil {
			return
		}
		action.ObservedProviderStatus = p.ProviderInst.Status
		action.ObservedProviderIntendedStatus = p.ProviderInst.IntendedStatus
		action.ObservedProviderStatusMsg = p.ProviderInst.StatusMsg
	}()

	// 0. Spend ceiling reached. Checked before the phase rules because an
	// instance burns money in every phase, not only while running.
	//
	// Only positive evidence terminates. launchElapsedAndSpendCents returns 0
	// both for an instance that has spent nothing and for one whose hourly rate
	// weft does not know, and those are not the same fact — so a zero is
	// treated as unknown spend and never as proof of staying under the
	// ceiling. Terminating on unknown spend would destroy work on the strength
	// of a missing rate.
	if p.RentalBudgetReservationMicros > 0 && p.RentalBudgetMeteredMicros >= p.RentalBudgetReservationMicros && !db.IsTerminalLaunchStatus(ci.Status) {
		return InstanceAction{
			Kind:              ActionSpendCapReached,
			TerminalStatus:    db.LaunchStatusFailed,
			TerminationReason: db.TerminationReasonSpendCapReached,
			StallMessage:      fmt.Sprintf("conservative metered exposure %dµUSD reached the create reservation %dµUSD — terminating instance", p.RentalBudgetMeteredMicros, p.RentalBudgetReservationMicros),
			DestroyProvider:   true,
			AttemptOutcome:    db.AttemptOutcomeFailed,
		}
	}
	if ci.MaxSpendCents > 0 && !db.IsTerminalLaunchStatus(ci.Status) {
		if _, spentCents := launchElapsedAndSpendCents(ci, p.Now); spentCents > 0 && spentCents >= ci.MaxSpendCents {
			return InstanceAction{
				Kind:              ActionSpendCapReached,
				TerminalStatus:    db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonSpendCapReached,
				StallMessage:      fmt.Sprintf("instance-total spend $%.2f reached the independent $%.2f ceiling — terminating instance", float64(spentCents)/100, float64(ci.MaxSpendCents)/100),
				DestroyProvider:   true,
				AttemptOutcome:    db.AttemptOutcomeFailed,
			}
		}
	}

	// 1. Grace expiry: deadline has passed.
	// The instance entered grace because a job failed. Don't reset jobs to
	// queued (ResetJobs: false) — the job already ran and errored, so
	// re-queuing would cause an infinite retry loop. Close the attempts as
	// "failed" instead.
	//
	// Instead of immediately destroying, we give the agent time to shut down
	// gracefully (upload logs, write termination intent). Weft
	// only force-destroys after graceShutdownTimeout with no agent response.
	if ci.Status == db.LaunchStatusGrace && ci.GraceDeadline != nil && p.Now.Unix() > *ci.GraceDeadline {
		if p.TerminationIntent != nil {
			// Agent already signaled intent to shut down — fall through
			// to step 3 which handles termination intent properly.
		} else {
			graceOverdueBy := p.Now.Sub(time.Unix(*ci.GraceDeadline, 0))
			if graceOverdueBy > graceShutdownTimeout {
				return InstanceAction{
					Kind:              ActionGraceExpired,
					TerminalStatus:    db.LaunchStatusFailed,
					TerminationReason: db.TerminationReasonJobFailure,
					StallMessage:      fmt.Sprintf("grace period expired %s ago with no agent shutdown — force terminating", graceOverdueBy.Truncate(time.Second)),
					DestroyProvider:   true,
					AttemptOutcome:    db.AttemptOutcomeFailed,
				}
			}
			return InstanceAction{
				Kind:         ActionDisplayOnly,
				StallMessage: "grace period expired — waiting for agent shutdown",
			}
		}
	}

	// 2. Donor completion
	if ci.InstanceRole == "donor" && ci.Status == db.LaunchStatusRunning && p.R2Client != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		exists, _ := p.R2Client.ObjectExists(ctx, r2keys.DonorReady(ci.ID))
		cancel()
		if exists {
			return InstanceAction{
				Kind:              ActionDonorComplete,
				TerminalStatus:    db.LaunchStatusCompleted,
				TerminationReason: db.TerminationReasonCompleted,
				DestroyProvider:   true,
			}
		}
	}

	// 3. Termination intent from R2/DB
	if p.TerminationIntent != nil {
		if action := r.checkTerminationIntent(ci, p.ProviderInst, p.TerminationIntent, p.PauseTolerant); action.Kind != ActionNone {
			return action
		}
	}

	// 3a. The heartbeat sidecar is alive, but it reports that the campaign
	// agent process has exited. Treat this as a genuine agent death instead of
	// waiting for the heartbeat object to go stale.
	if ci.Status == db.LaunchStatusRunning && p.Heartbeat != nil && p.Heartbeat.AgentAlive != nil && !*p.Heartbeat.AgentAlive {
		stallMessage := "campaign agent exited while instance was still running — terminating instance"
		if p.Heartbeat.AgentFatal != "" {
			stallMessage = "campaign agent panicked: " + p.Heartbeat.AgentFatal + " — terminating instance"
		}
		return InstanceAction{
			Kind:              ActionRunningStalled,
			TerminalStatus:    db.LaunchStatusFailed,
			TerminationReason: db.TerminationReasonInfraFailure,
			StallMessage:      stallMessage,
			DestroyProvider:   true,
			ResetJobs:         true,
			AttemptOutcome:    db.AttemptOutcomeOrphaned,
		}
	}

	providerObserved := p.ProviderErr == nil && p.ProviderInst != nil
	providerTerminal := providerObserved && isProviderTerminalWithPolicy(p.ProviderInst, p.PauseTolerant)
	providerGone := p.ProviderInst == nil && errors.Is(p.ProviderErr, cloud.ErrInstanceNotFound)

	// 3b. The phase marker and DB attempt can disagree during completion sync.
	// A fresh running phase is positive process evidence, so a terminal attempt
	// row alone is stale conflicting evidence, not authority to destroy the
	// provider. Route through the shared kill signal: the agent stops the actual
	// process and reports the outcome, after which normal completion sync makes
	// the launch terminal. Destruction remains for confirmed dead evidence.
	// Confirmed provider death outranks a retained running phase. Unknown
	// provider status still requires the agent's stop acknowledgement.
	if ci.Status == db.LaunchStatusRunning && p.RunningPhaseJobTerminalSince != nil && !providerTerminal && !providerGone {
		age := p.Now.Sub(*p.RunningPhaseJobTerminalSince)
		if age > 2*time.Minute {
			status := strings.TrimSpace(p.RunningPhaseJobStatus)
			if status == "" {
				status = "terminal"
			}
			signalLivePhaseJobKill(p.RunningPhaseJobID, ci.ID)
			// This pass positively observed a live provider, so reset any
			// in-flight dead-confirm timer exactly as rule 7's fall-through
			// does. Without this, the display-only early return would leave
			// an older dead observation armed and let the next dead pass
			// confirm without a fresh stretch of dead evidence. Unknown
			// provider evidence (no observed instance) is not a live signal
			// and does not reset.
			if providerObserved {
				r.mu.Lock()
				delete(r.firstDeadAt, ci.ID)
				r.mu.Unlock()
			}
			return InstanceAction{
				Kind:         ActionDisplayOnly,
				StallMessage: fmt.Sprintf("live phase reports wj%d running, but its attempt is %s for %s — signaling job stop", p.RunningPhaseJobID, status, age.Truncate(time.Second)),
			}
		}
	}

	// 4. Empty provider status timeout
	if p.ProviderInst != nil && p.ProviderInst.Status == "" {
		if lifecycleStart := cloudInstanceLifecycleStart(ci); lifecycleStart != nil {
			age := p.Now.Sub(*lifecycleStart)
			if age > p.effectiveMaxEmptyStatusTime() {
				return InstanceAction{
					Kind:              ActionEmptyStatusTimeout,
					TerminalStatus:    db.LaunchStatusFailed,
					TerminationReason: db.TerminationReasonInfraFailure,
					StallMessage:      "provider instance has empty status — terminating",
					DestroyProvider:   true,
					ResetJobs:         true,
					AttemptOutcome:    db.AttemptOutcomeOrphaned,
				}
			}
		}
	}

	// 4a-resume. Previously paused launch is now running again at the provider.
	if ci.Status == db.LaunchStatusPaused && p.ProviderInst != nil &&
		p.ProviderInst.Status == cloud.ProviderStatusRunning {
		return InstanceAction{
			Kind:         ActionResume,
			StallMessage: "instance resumed by provider",
		}
	}

	// 4a-pause. Provider paused the instance. Vast.ai reports interruptible
	// preemption as "offline"; stopped covers explicit provider pauses such as
	// account/credit holds. Only pause statuses that can reasonably resume are
	// reflected as LaunchStatusPaused.
	if p.ProviderInst != nil && isRecoverablePausedProviderStatus(p.ProviderInst.Status, p.PauseTolerant) {
		if pauseStart := stalePreRunningAnchor(ci, p.LastProviderStatusChangeAt); pauseStart != nil {
			age := p.Now.Sub(*pauseStart)
			if age > stalePauseTimeout {
				reason := db.TerminationReasonPreempted
				outcome := db.AttemptOutcomePreempted
				if !p.PauseTolerant {
					reason = db.TerminationReasonProviderFailure
					outcome = db.AttemptOutcomeOrphaned
				}
				return InstanceAction{
					Kind:              ActionEmptyStatusTimeout,
					TerminalStatus:    db.LaunchStatusFailed,
					TerminationReason: reason,
					StallMessage:      fmt.Sprintf("instance %s for %s with no resume — giving up", p.ProviderInst.Status, age.Truncate(time.Minute)),
					DestroyProvider:   true,
					ResetJobs:         true,
					AttemptOutcome:    outcome,
				}
			}
		}
		if ci.Status != db.LaunchStatusPaused {
			return InstanceAction{
				Kind:         ActionPause,
				StallMessage: fmt.Sprintf("provider reports %s instance — marking paused", p.ProviderInst.Status),
			}
		}
		return InstanceAction{
			Kind:         ActionDisplayOnly,
			StallMessage: fmt.Sprintf("provider reports %s instance; waiting for resume/replacement", p.ProviderInst.Status),
		}
	}

	// 4b. Stale non-running status. Anchored on the most recent provider
	// status transition (or lifecycle start when no transitions are
	// recorded), so a previously-running instance that drops back to a
	// non-running state gets a fresh deadline rather than inheriting an
	// already-exceeded one. Skip when IntendedStatus already signals
	// termination — step 8 catches that faster.
	if p.providerObservedNotRunning() && !isProviderTerminalWithPolicy(p.ProviderInst, p.PauseTolerant) {
		if anchor := stalePreRunningAnchor(ci, p.LastProviderStatusChangeAt); anchor != nil {
			age := p.Now.Sub(*anchor)
			if age > p.effectiveMaxPreRunningStatusTime() {
				return InstanceAction{
					Kind:              ActionEmptyStatusTimeout,
					TerminalStatus:    db.LaunchStatusFailed,
					TerminationReason: db.TerminationReasonInfraFailure,
					StallMessage:      fmt.Sprintf("provider instance stuck in %q status for %s — terminating", p.ProviderInst.Status, age.Truncate(time.Second)),
					DestroyProvider:   true,
					ResetJobs:         true,
					AttemptOutcome:    db.AttemptOutcomeOrphaned,
				}
			}
		}
	}

	// 4c. Launching phase catch-all: no BootstrapOrigin means rule 5 and
	// spec BootstrapTimeout can't anchor. Fire on CreatedAt; reason
	// infra_failure so the retry path applies. See spec LaunchingPhaseTimeout.
	if ci.Status == db.LaunchStatusLaunching && ci.BootstrapOrigin() == nil {
		timeout := p.effectiveLaunchingPhaseTimeout()
		if start := cloudInstanceLifecycleStart(ci); start != nil && p.Now.Sub(*start) >= timeout {
			if action, ok := deferTerminationForUnknownStatus(p, fmt.Sprintf("launching phase exceeded %s", timeout)); ok {
				return action
			}
			return InstanceAction{
				Kind:              ActionEmptyStatusTimeout,
				TerminalStatus:    db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonInfraFailure,
				StallMessage:      fmt.Sprintf("launching phase exceeded %s with no provider progress — terminating", timeout),
				DestroyProvider:   true,
				ResetJobs:         true,
				AttemptOutcome:    db.AttemptOutcomeOrphaned,
			}
		}
	}

	// The pre-bootstrap window shared by the OnStart rules below: the provider
	// has the container, but nothing downstream of OnStart has reported in.
	preBootstrap := (ci.Status == db.LaunchStatusRunning || ci.Status == db.LaunchStatusLaunching) &&
		ci.AgentReadyAtUnix == nil &&
		!p.JobState.HasStartedJob

	// 4c-onstart. Confirmed-missing OnStart script: weft read the container
	// and found a start script without its sentinel, so no probe, stage,
	// heartbeat or phase can ever appear and waiting cannot help. This is the
	// one pre-bootstrap rule that acts on a positive observation rather than
	// an absence conjunction, so it needs no window. Only ConfirmedMissing
	// acts; Unknown falls through to 4d's timeout.
	// See campaign-lifecycle.allium § OnStartScriptMissing and ADR 0009.
	if preBootstrap && p.OnStartScriptVerification == cloud.OnStartConfirmedMissing {
		return InstanceAction{
			Kind:              ActionEmptyStatusTimeout,
			TerminalStatus:    db.LaunchStatusFailed,
			TerminationReason: db.TerminationReasonInfraFailure,
			StallMessage:      "provider never installed the OnStart script (verified in container) — terminating instance, jobs reset to queued",
			DestroyProvider:   true,
			ResetJobs:         true,
			AttemptOutcome:    db.AttemptOutcomeOrphaned,
		}
	}

	// 4d. Dud-provider detection. The provider reports the rental as `running`
	// (LaunchedAt is set), but no agent activity has appeared in R2
	// after the dud timeout: no OnStart probe, no heartbeat, no phase,
	// no current or historical bootstrap stage. This is a host-level binary failure
	// signature (zombie offer, wedged docker daemon, image-pull block)
	// and would otherwise wait the full adaptive bootstrap deadline
	// (often 90+ min). The full conjunction is intentional: any single
	// signal of life means a downstream rule (heartbeat-stale,
	// bootstrap-stalled) is the right adjudicator.
	// See campaign-lifecycle.allium § DudVastDetection.
	//
	// providerObservedNotRunning stands the rule down: ci.Status becomes
	// running when the launch call returns, not when the provider reaches
	// running, so weft holds status=running over instances the provider still
	// has in `created` or `loading`. Those have not failed to bootstrap — they
	// have not been given the chance — and rules 4b and 7 own them by status.
	// See ADR 0010.
	if ci.Status == db.LaunchStatusRunning &&
		!p.providerObservedNotRunning() &&
		ci.LaunchedAt != nil && *ci.LaunchedAt > 0 &&
		ci.AgentReadyAtUnix == nil &&
		!p.OnStartProbePresent &&
		!p.BootstrapActivitySeen &&
		!p.HeartbeatUnknown &&
		!p.InstancePhaseUnknown &&
		!p.BootstrapStageUnknown &&
		p.Heartbeat == nil &&
		p.HeartbeatAge == 0 &&
		p.InstancePhase == "" &&
		p.BootstrapStage == "" {
		runningAt := time.Unix(*ci.LaunchedAt, 0)
		if p.Now.Sub(runningAt) >= p.effectiveDudVastTimeout() {
			return InstanceAction{
				Kind:              ActionEmptyStatusTimeout,
				TerminalStatus:    db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonInfraFailure,
				StallMessage:      fmt.Sprintf("dud provider: %s post-running with no agent activity — terminating instance, jobs reset to queued", p.Now.Sub(runningAt).Truncate(time.Second)),
				DestroyProvider:   true,
				ResetJobs:         true,
				AttemptOutcome:    db.AttemptOutcomeOrphaned,
			}
		}
	}

	// 4e/4f. OnStart chain failed or stalled. The OnStart probe landed (so
	// rule 4d deferred to "a downstream adjudicator"), but the OnStart shell
	// then failed or hung during the apt/uv/rclone install, before bootstrap.sh
	// ran — so neither the bootstrap `failed:` marker (rule 5a) nor the
	// bootstrap deadline's progress signal ever appears, and the instance would
	// otherwise wait the full adaptive deadline (often 1h+). These two rules
	// adjudicate that window using the OnStart stage marker the watchdog now
	// carries. Gated pre-bootstrap (BootstrapStage empty), pre-ready, pre-job.
	// See campaign-lifecycle.allium § OnStartChainWatchdog.
	onStartActive := preBootstrap &&
		!p.BootstrapActivitySeen &&
		!p.HeartbeatUnknown &&
		!p.InstancePhaseUnknown &&
		!p.BootstrapStageUnknown &&
		p.Heartbeat == nil &&
		p.HeartbeatAge == 0 &&
		p.InstancePhase == "" &&
		p.BootstrapStage == ""
	if onStartActive && p.OnStartStage != "" {
		// 4e. A definitive install failure marker — terminate now.
		if isOnStartFailureStage(p.OnStartStage) {
			return InstanceAction{
				Kind:              ActionBootstrapStalled,
				TerminalStatus:    db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonInfraFailure,
				StallMessage:      fmt.Sprintf("OnStart failed at %s — terminating instance, jobs reset to queued", p.OnStartStage),
				DestroyProvider:   true,
				ResetJobs:         true,
				AttemptOutcome:    db.AttemptOutcomeOrphaned,
			}
		}
		// 4f. An in-progress stage frozen past the stall timeout — the chain
		// hung (e.g. an unresponsive apt mirror) and will not recover.
		if p.OnStartStageChangedAt != nil {
			stalled := p.Now.Sub(*p.OnStartStageChangedAt)
			if stalled >= p.effectiveOnStartStallTimeout() {
				return InstanceAction{
					Kind:              ActionBootstrapStalled,
					TerminalStatus:    db.LaunchStatusFailed,
					TerminationReason: db.TerminationReasonInfraFailure,
					StallMessage:      fmt.Sprintf("OnStart stalled at %s for %s — terminating instance, jobs reset to queued", p.OnStartStage, stalled.Truncate(time.Second)),
					DestroyProvider:   true,
					ResetJobs:         true,
					AttemptOutcome:    db.AttemptOutcomeOrphaned,
				}
			}
		}
	}

	// 4g. Total OnStart time exceeded without ever reaching bootstrap.sh or
	// agent-ready. Rule 4f measures the stall from the marker's R2
	// last-modified, so a provider that re-runs a failed OnStart from the top
	// (e.g. RunPod) refreshes the marker every loop and 4f never fires.
	// Anchoring on FirstOnStartProbeSeenUnix (set-once, immune to marker
	// rewrites) reaps the looping instance instead of letting it bleed to the
	// ~2h adaptive bootstrap deadline.
	//
	// Deliberately outside the OnStartStage guard that 4e/4f need: the probe
	// alone is a sufficient anchor. A probe that lands with no stage ever
	// following is its own failure mode — the OnStart shell died between its
	// first line and its first stage write, or the provider injected the env
	// carrying the probe URL but never materialised the script. In that window
	// 4d stands down (the probe is a sign of life) and 4e/4f have no stage to
	// read, so this rule is the only adjudicator; without it the instance
	// bleeds to the adaptive bootstrap deadline.
	if onStartActive && ci.FirstOnStartProbeSeenUnix != nil {
		active := p.Now.Sub(time.Unix(*ci.FirstOnStartProbeSeenUnix, 0))
		if active >= p.effectiveOnStartTotalActiveTimeout() {
			stageDesc := "no stage marker written"
			if p.OnStartStage != "" {
				stageDesc = "marker at " + p.OnStartStage + "; likely restarting/looping"
			}
			return InstanceAction{
				Kind:              ActionBootstrapStalled,
				TerminalStatus:    db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonInfraFailure,
				StallMessage:      fmt.Sprintf("OnStart active %s without reaching bootstrap (%s) — terminating instance, jobs reset to queued", active.Truncate(time.Second), stageDesc),
				DestroyProvider:   true,
				ResetJobs:         true,
				AttemptOutcome:    db.AttemptOutcomeOrphaned,
			}
		}
	}

	// 5. Bootstrap stall: no job progress past the per-launch deadline.
	// Fires during `running` (post-bootstrap wait) and `launching`. The
	// deadline is set once at LaunchInstance time and backfilled for
	// pre-#4 rows (specs/job-move.allium § InstanceReadiness); the
	// reconciler also honors later adaptive survival thresholds so already
	// running launches are not killed by an older, shorter stamped deadline.
	bootstrapPhaseActive := ci.Status == db.LaunchStatusRunning || ci.Status == db.LaunchStatusLaunching
	if bootstrapPhaseActive && strings.HasPrefix(strings.TrimSpace(p.BootstrapStage), "failed:") && !p.JobState.HasStartedJob {
		return InstanceAction{
			Kind:              ActionBootstrapStalled,
			TerminalStatus:    db.LaunchStatusFailed,
			TerminationReason: db.TerminationReasonInfraFailure,
			StallMessage:      fmt.Sprintf("bootstrap failed at %s — terminating instance, jobs reset to queued", BootstrapStageLabel(p.BootstrapStage)),
			DestroyProvider:   true,
			ResetJobs:         true,
			AttemptOutcome:    db.AttemptOutcomeOrphaned,
		}
	}
	if bootstrapPhaseActive && ci.BootstrapDeadlineUnix != nil && !p.JobState.HasStartedJob && p.InstancePhase == "" && p.BootstrapStage != bootstrapStageReady {
		deadline := time.Unix(*ci.BootstrapDeadlineUnix, 0)
		warnTimeout := bootstrapWarnTimeout
		termTimeout := BootstrapTerminateTimeout
		if p.BootstrapSurvival != nil {
			// bootstrapWarnTimeout/BootstrapTerminateTimeout equal the survival
			// defaults, so reading only learned values leaves this unchanged
			// while keeping defaults out of the kill decision.
			if learned, ok := p.BootstrapSurvival.LearnedWarn(); ok {
				warnTimeout = learned
			}
			if learned, ok := p.BootstrapSurvival.LearnedTerminate(); ok {
				termTimeout = learned
			}
			if originUnix := ci.BootstrapOrigin(); originUnix != nil {
				learnedDeadline := time.Unix(*originUnix, 0).Add(termTimeout)
				if learnedDeadline.After(deadline) {
					deadline = learnedDeadline
				}
			}
		}
		remaining := deadline.Sub(p.Now)
		warnRemaining := termTimeout - warnTimeout
		if remaining <= warnRemaining {
			// Check R2 completion marker only past the warn threshold,
			// to avoid an R2 call on every reconciliation tick.
			if hasR2CompletionMarker(p.R2Client, ci.ID) {
				return InstanceAction{
					Kind:            ActionBootstrapComplete,
					TerminalStatus:  db.LaunchStatusCompleted,
					StallMessage:    "instance completed but self-destruct failed — cleaning up",
					DestroyProvider: true,
				}
			}
			stageLabel := strings.TrimSpace(BootstrapStageLabel(p.BootstrapStage))
			if stageLabel == "" || p.BootstrapStage == bootstrapStageReady {
				stageLabel = "bootstrap"
			}
			if remaining <= 0 {
				elapsed := termTimeout - remaining
				if action, ok := deferTerminationForUnknownStatus(p, fmt.Sprintf("%s timeout after %s", stageLabel, elapsed.Truncate(time.Second))); ok {
					return action
				}
				return InstanceAction{
					Kind:              ActionBootstrapStalled,
					TerminalStatus:    db.LaunchStatusFailed,
					TerminationReason: db.TerminationReasonBootstrapTimeout,
					StallMessage:      fmt.Sprintf("%s timeout after %s — terminating instance, jobs reset to queued", stageLabel, elapsed.Truncate(time.Second)),
					DestroyProvider:   true,
					ResetJobs:         true,
					AttemptOutcome:    db.AttemptOutcomeOrphaned,
				}
			}
			return InstanceAction{
				Kind:         ActionDisplayOnly,
				StallMessage: fmt.Sprintf("%s stalled — no activity (terminating in %s)", stageLabel, remaining.Truncate(time.Second)),
			}
		}
	}

	// 5a. Idle after agent_ready: ready but no job ever started — see
	// idleAfterReadyTimeout doc for the watchdog dead-zone this closes.
	if ci.Status == db.LaunchStatusRunning && ci.AgentReadyAtUnix != nil &&
		!p.JobState.HasStartedJob && p.InstancePhase == "" {
		readyAge := p.Now.Sub(time.Unix(*ci.AgentReadyAtUnix, 0))
		if readyAge >= idleAfterReadyTimeout {
			return InstanceAction{
				Kind:              ActionIdleAfterReadyTimeout,
				TerminalStatus:    db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonInfraFailure,
				StallMessage:      fmt.Sprintf("agent reached ready %s ago but never started a job — terminating instance, jobs reset to queued", readyAge.Truncate(time.Second)),
				DestroyProvider:   true,
				ResetJobs:         true,
				AttemptOutcome:    db.AttemptOutcomeOrphaned,
			}
		}
	}

	// 5c. HF staging precedes .started and the job wall clock, but remains
	// inside financial authorization. Its timing belongs to the exact job
	// named by heartbeat, raw phase and reconciled phase. HasStartedJob is
	// instance history, not evidence that this prewarm has a .started marker.
	// Post-.started setup retains its marker-based anchor.
	// See campaign-lifecycle.allium § PreCommandStall.
	if ci.Status == db.LaunchStatusRunning && p.agentReportsPreCommand() {
		anchorSince, eligible := p.PreCommandSince, p.JobState.HasStartedJob
		rawVerb, phaseJobID, rawOK := ParsePhaseJobID(strings.TrimSpace(p.RawInstancePhase))
		hbVerb, hbJobID, hbOK := ParsePhaseJobID(strings.TrimSpace(p.Heartbeat.Phase))
		instanceVerb, instanceJobID, instanceOK := ParsePhaseJobID(strings.TrimSpace(p.InstancePhase))
		staging := rawVerb == PhaseStaging || hbVerb == PhaseStaging || instanceVerb == PhaseStaging
		if staging {
			// Never fall back to a previous job's marker when current phase
			// sources disagree or the staging clock is unknown.
			anchorSince = p.PhaseChangedAt
			eligible = rawOK && hbOK && instanceOK && rawVerb == PhaseStaging &&
				hbVerb == PhaseStaging && instanceVerb == PhaseStaging &&
				phaseJobID > 0 && hbJobID == phaseJobID && instanceJobID == phaseJobID &&
				anchorSince != nil && anchorSince.Unix() > 0
		}
		if eligible && anchorSince != nil {
			anchor := *anchorSince
			progressAt := p.Heartbeat.ProgressAt
			progressKnown := progressAt != nil && *progressAt > 0
			if staging && progressKnown && *progressAt < anchor.Unix() {
				// The shared sidecar clock can still describe an earlier job.
				progressKnown = false
			}
			if progressKnown && *progressAt > anchor.Unix() {
				anchor = time.Unix(*progressAt, 0)
			}
			age := p.Now.Sub(anchor)
			warnTimeout, termTimeout := p.setupStallThresholds()
			if progressKnown && age >= termTimeout {
				return InstanceAction{
					Kind:              ActionSetupStalled,
					TerminalStatus:    db.LaunchStatusFailed,
					TerminationReason: db.TerminationReasonPhaseStall,
					StallMessage:      fmt.Sprintf("job command has not launched (agent phase %q); no byte progress for %s — terminating instance", strings.TrimSpace(p.Heartbeat.Phase), age.Truncate(time.Second)),
					DestroyProvider:   true,
					ResetJobs:         true,
					AttemptOutcome:    db.AttemptOutcomeOrphaned,
				}
			}
			if age >= warnTimeout {
				return InstanceAction{
					Kind:         ActionDisplayOnly,
					StallMessage: fmt.Sprintf("command has not launched for %s (agent phase %q)", age.Truncate(time.Second), strings.TrimSpace(p.Heartbeat.Phase)),
				}
			}
		}
	}

	// 5b. Setup phase stall: instance in setup/warmup phase for too long.
	// Running is DB-authoritative via phase reconciliation, so setup checks
	// only apply when reconciled phase is still setup/warmup.
	if ci.Status == db.LaunchStatusRunning {
		verb, _, _ := ParsePhaseJobID(p.InstancePhase)
		if verb == PhaseSetup || verb == PhaseGPUWarmup {
			phaseStart := p.PhaseChangedAt
			// Launch age is not setup age. Legacy rows may lack a phase timestamp;
			// that absence is unknown timing evidence and cannot justify a
			// destructive setup-stall decision.
			if phaseStart != nil {
				phaseAge := p.Now.Sub(*phaseStart)
				warnTimeout, termTimeout := p.setupStallThresholds()

				if phaseAge >= termTimeout {
					return InstanceAction{
						Kind:              ActionSetupStalled,
						TerminalStatus:    db.LaunchStatusFailed,
						TerminationReason: db.TerminationReasonPhaseStall,
						StallMessage:      fmt.Sprintf("setup phase stalled for %s — terminating instance", phaseAge.Truncate(time.Second)),
						DestroyProvider:   true,
						ResetJobs:         true,
						AttemptOutcome:    db.AttemptOutcomeOrphaned,
					}
				}
				if phaseAge >= warnTimeout {
					remaining := termTimeout - phaseAge
					return InstanceAction{
						Kind:         ActionDisplayOnly,
						StallMessage: fmt.Sprintf("setup phase stalled for %s (terminating in %s)", phaseAge.Truncate(time.Second), remaining.Truncate(time.Second)),
					}
				}
			}
		}
	}

	// Structured job progress deliberately does not terminate an instance. It is
	// a scrape of an output convention, so an unrecognized format is
	// indistinguishable from a stalled task, and the job never agreed to the
	// convention. Running-phase stalls are caught by directly observed signals:
	// the agent's stdout-silence and GPU-idle watchdogs, heartbeat staleness,
	// provider status, and the rental's time and spend budgets.
	// See docs/decisions/0025-progress-parsing-never-terminates-an-instance.md.

	// 6. Failed self-destruct: jobs reached a terminal state but the instance is lingering.
	// A retained running phase conflicts with the terminal attempt, so self-destruct
	// must leave the launch to phase-stop or provider-death reconciliation.
	//
	// Publication can outlive execution. Linger cleanup requires both canonical
	// facets to settle for every deciding physical attempt. Unsettled evidence
	// surfaces as a diagnostic after the independent termination checks below.
	// Terminal publication failures permit bounded cleanup and remain failed.
	var selfDestructDeferred string
	if ci.Status == db.LaunchStatusRunning && p.JobState.HasStartedJob && p.JobState.AllJobsTerminal &&
		p.RunningPhaseJobTerminalSince == nil {
		if terminalStatus, reason, ok := p.JobState.TerminalLaunchStatus(); ok {
			switch p.LaunchPublication.Verdict {
			case LaunchPublicationReady, LaunchPublicationFailed:
				var sinceEnd time.Duration
				if p.JobState.LatestJobEnd > 0 {
					sinceEnd = p.Now.Sub(time.Unix(p.JobState.LatestJobEnd, 0))
				} else {
					// end_time unknown (was 0) — use a conservative fallback.
					// It only supplements an already-settled publication
					// verdict; no elapsed fallback substitutes for the
					// publication requirement.
					sinceEnd = 3 * time.Minute
				}
				if sinceEnd > 2*time.Minute {
					stallMessage := "jobs reached terminal state and attempt publication settled — cleaning up"
					if p.LaunchPublication.Verdict == LaunchPublicationFailed {
						stallMessage = fmt.Sprintf("jobs reached terminal state but attempt publication terminally failed (%s) — cleaning up; the failed publication stays recorded, not treated as success", p.LaunchPublication.Detail)
					}
					return InstanceAction{
						Kind:              ActionSelfDestructFailed,
						TerminalStatus:    terminalStatus,
						TerminationReason: reason,
						StallMessage:      stallMessage,
						DestroyProvider:   true,
					}
				}
			default:
				selfDestructDeferred = fmt.Sprintf("jobs reached terminal state but exact-attempt publication is not settled (%s) — deferring self-destruct cleanup", p.LaunchPublication.Detail)
			}
		}
	}

	// 7. Provider dead detection (with hysteresis). Requires positive provider
	// evidence: either a terminal observed status or confirmed absence from an
	// authoritative per-instance lookup. Bulk-list omission never supplies it.
	// Nil with nil error means not polled; nil with any other error is unknown.
	// See providerConfirmedTerminal for the expected-destroy counterpart.
	// Skip grace-period instances — a transient API failure shouldn't kill the session.
	if (providerTerminal || providerGone) && !IsInstanceTerminal(ci.Status) && ci.Status != db.LaunchStatusGrace {
		instDescr := "provider returned confirmed not-found"
		if p.ProviderInst != nil {
			instDescr = fmt.Sprintf("status=%q intended=%q providerID=%q", p.ProviderInst.Status, p.ProviderInst.IntendedStatus, p.ProviderInst.ProviderID)
		}
		slog.Debug("reconcile: entering provider_dead path", "component", "reconcile", "instance", ci.ID, "inst", instDescr, "ci_status", ci.Status)
		return r.checkProviderDead(ci, p.ProviderInst, p.R2Client, p.JobState, p.Now, p.PauseTolerant)
	}
	// Definitive live signal: provider returned a non-terminal instance. Reset
	// any in-flight dead-confirm timer so the hysteresis requires a fresh
	// stretch of dead observations rather than inheriting an old one. Without
	// this, an instance that flickers (alive, dead, alive, dead) over
	// confirmTime would be marked dead on the second dead observation.
	if providerObserved && !providerTerminal {
		r.mu.Lock()
		delete(r.firstDeadAt, ci.ID)
		r.mu.Unlock()
	}

	// 8. Stale heartbeat (display-only warning — the reconciler's probe logic is separate)
	if p.HeartbeatAge > effectiveHeartbeatStaleThreshold(ci.AgentReadyAtUnix, p.Now) && ci.Status == db.LaunchStatusRunning {
		return InstanceAction{
			Kind:         ActionDisplayOnly,
			StallMessage: "heartbeat stale",
		}
	}

	// The publication-deferred terminal-job linger surfaces as a diagnostic
	// only after every destructive adjudicator above had its chance: provider
	// death, termination intent, and stall watchdogs outrank this deferral,
	// so an instance whose rental died or whose budget ran out is still
	// reaped without waiting for a publication that can no longer settle.
	if selfDestructDeferred != "" {
		return InstanceAction{
			Kind:         ActionDisplayOnly,
			StallMessage: selfDestructDeferred,
		}
	}

	return InstanceAction{Kind: ActionNone}
}

func (r *Reconciler) checkTerminationIntent(ci *db.Launch, inst *cloud.Instance, intent *instanceintent.Marker, _ bool) InstanceAction {
	if intent == nil {
		return InstanceAction{Kind: ActionNone}
	}
	if ci != nil && ci.Provider != "" {
		if providerID := ci.EffectiveProviderID(); providerID != "" {
			observed := db.Launch{
				Provider: ci.Provider, ProviderInstanceID: providerID, TerminationIntent: intent,
			}
			if !terminationEvidenceMatches(&observed, cloud.Provider(ci.Provider), providerID) {
				slog.Warn("termination intent observation identity conflicts with launch; action deferred", "component", "reconcile", "instance", ci.ID)
				return InstanceAction{Kind: ActionNone}
			}
		}
	}

	reason := intent.TerminationReason
	// A missing provider observation is unknown, not proof that the expected
	// destroy already happened. Keep the destroy requirement until either the
	// provider is confirmed gone or the durable intent records success. An
	// exited/stopped/error instance is terminal for execution but may remain
	// billable, so it still requires DestroyInstance.
	destroyProvider := inst == nil || needsProviderDestroy(inst)
	var terminalAt time.Time
	if intent.EffectiveState() == instanceintent.StateSucceeded {
		destroyProvider = false
		if intent.DestroySucceededAtUnix > 0 {
			terminalAt = time.Unix(intent.DestroySucceededAtUnix, 0)
		}
	}
	switch intent.TerminalStatus {
	case db.LaunchStatusCompleted:
		if reason == "" {
			reason = db.TerminationReasonCompleted
		}
		return InstanceAction{
			Kind:              ActionTerminationIntent,
			TerminalStatus:    db.LaunchStatusCompleted,
			TerminalAt:        terminalAt,
			TerminationReason: reason,
			DestroyProvider:   destroyProvider,
			AttemptOutcome:    db.AttemptOutcomeCompleted,
		}
	case db.LaunchStatusFailed:
		if reason == "" {
			reason = db.TerminationReasonJobFailure
		}
		return InstanceAction{
			Kind:              ActionTerminationIntent,
			TerminalStatus:    db.LaunchStatusFailed,
			TerminalAt:        terminalAt,
			TerminationReason: reason,
			StallMessage:      strings.TrimSpace(intent.Detail),
			DestroyProvider:   destroyProvider,
			ResetJobs:         true,
			AttemptOutcome:    db.AttemptOutcomeOrphaned,
		}
	case db.LaunchStatusCancelled:
		if reason == "" {
			reason = db.TerminationReasonCancelled
		}
		return InstanceAction{
			Kind:              ActionTerminationIntent,
			TerminalStatus:    db.LaunchStatusCancelled,
			TerminalAt:        terminalAt,
			TerminationReason: reason,
			DestroyProvider:   destroyProvider,
			ResetJobs:         true,
			AttemptOutcome:    db.AttemptOutcomeCancelled,
		}
	default:
		return InstanceAction{Kind: ActionNone}
	}
}

func (r *Reconciler) checkProviderDead(ci *db.Launch, inst *cloud.Instance, r2Client *r2.Client, jobState JobState, now time.Time, pauseTolerant bool) InstanceAction {
	// Check R2 for completion marker before assuming failure.
	if hasR2CompletionMarker(r2Client, ci.ID) {
		slog.Debug("provider dead: found R2 completion marker",
			"component", "reconcile", "instance", ci.ID)
		r.mu.Lock()
		delete(r.firstDeadAt, ci.ID)
		r.mu.Unlock()
		return InstanceAction{
			Kind:              ActionProviderDead,
			TerminalStatus:    db.LaunchStatusCompleted,
			TerminationReason: db.TerminationReasonCompleted,
			AttemptOutcome:    db.AttemptOutcomeCompleted,
			DestroyProvider:   needsProviderDestroy(inst),
		}
	}

	// Check R2 termination intent — the agent may have written it before dying.
	// This catches the race where the agent writes the intent, self-destructs,
	// and the provider shows "exited" before the reconciler's step 3 picks it up.
	if intent, err := fetchReconcileTerminationIntent(context.Background(), r2Client, ci.ID); err == nil && intent != nil {
		if action := r.checkTerminationIntent(ci, inst, intent, false); action.Kind != ActionNone {
			slog.Debug("provider dead: found termination intent",
				"component", "reconcile", "instance", ci.ID,
				"intent_status", intent.TerminalStatus, "intent_reason", intent.TerminationReason)
			r.mu.Lock()
			delete(r.firstDeadAt, ci.ID)
			r.mu.Unlock()
			return action
		}
	}

	// Require the instance to appear dead for confirmTime before declaring terminal.
	confirmTime := r.confirmTime()
	r.mu.Lock()
	first, seen := r.firstDeadAt[ci.ID]
	if !seen {
		r.firstDeadAt[ci.ID] = now
		r.mu.Unlock()
		if confirmTime > 0 {
			return InstanceAction{Kind: ActionNone} // waiting to confirm
		}
	} else {
		r.mu.Unlock()
	}
	if confirmTime > 0 && now.Sub(first) < confirmTime {
		return InstanceAction{Kind: ActionNone} // still confirming
	}
	r.mu.Lock()
	delete(r.firstDeadAt, ci.ID)
	r.mu.Unlock()

	if terminalStatus, reason, ok := jobState.TerminalLaunchStatus(); ok {
		return InstanceAction{
			Kind:              ActionProviderDead,
			TerminalStatus:    terminalStatus,
			TerminationReason: reason,
			DestroyProvider:   needsProviderDestroy(inst),
		}
	}

	// Use "unknown" as the default reason — we can't determine what happened.
	// R2 markers may override below with a more specific reason.
	reason := db.TerminationReasonUnknown
	outcome := db.AttemptOutcomeOrphaned
	if ci.LaunchedAt != nil {
		if pauseTolerant && inst != nil && inst.Status == cloud.ProviderStatusExited {
			reason = db.TerminationReasonPreempted
			outcome = db.AttemptOutcomePreempted
		} else {
			reason = db.TerminationReasonProviderFailure
		}
	}
	reasonAfterR2 := failureTerminationReasonFromR2(context.Background(), r2Client, ci.ID, reason)
	if reasonAfterR2 != reason && reasonAfterR2 != db.TerminationReasonPreempted {
		outcome = db.AttemptOutcomeOrphaned
	}
	detail := buildProviderDeadDetail(ci, inst, reason, reasonAfterR2, now)

	slog.Warn("provider dead: no completion marker or termination intent found, resetting jobs",
		"component", "reconcile", "instance", ci.ID, "reason", reasonAfterR2, "detail", detail)
	return InstanceAction{
		Kind:              ActionProviderDead,
		TerminalStatus:    db.LaunchStatusFailed,
		TerminationReason: reasonAfterR2,
		StallMessage:      detail,
		ResetJobs:         true,
		AttemptOutcome:    outcome,
		DestroyProvider:   needsProviderDestroy(inst),
	}
}

// buildProviderDeadDetail summarises the evidence the classifier had at the
// point where it marked an instance failed without a completion marker or
// termination intent. Intended for the launches.termination_detail column
// and operator-facing logs: the post-mortem otherwise has nothing to say
// beyond "termination_reason=unknown".
func buildProviderDeadDetail(ci *db.Launch, inst *cloud.Instance, baseReason, finalReason string, now time.Time) string {
	parts := []string{"provider dead with no completion or intent marker"}
	if inst == nil {
		parts = append(parts, "provider returned no instance")
	} else {
		// Intended status and status message say why the provider counts as
		// terminal (e.g. Vast created+intended=stopped after an image-load or
		// host failure); without them the post-mortem cannot tell (wb171).
		observed := "provider status empty"
		if inst.Status != "" {
			observed = fmt.Sprintf("provider status=%s", inst.Status)
		}
		if inst.IntendedStatus != "" {
			observed += fmt.Sprintf(" intended=%s", inst.IntendedStatus)
		}
		if inst.StatusMsg != "" {
			observed += fmt.Sprintf(" msg=%q", truncateProviderStatusMsg(inst.StatusMsg))
		}
		parts = append(parts, observed)
	}
	if ci != nil && ci.LaunchedAt != nil {
		parts = append(parts, fmt.Sprintf("launched %s ago", now.Sub(time.Unix(*ci.LaunchedAt, 0)).Truncate(time.Second)))
	}
	if ci != nil && ci.AgentReadyAtUnix != nil {
		parts = append(parts, fmt.Sprintf("agent ready %s ago", now.Sub(time.Unix(*ci.AgentReadyAtUnix, 0)).Truncate(time.Second)))
	} else {
		parts = append(parts, "agent never reported ready")
	}
	if finalReason != baseReason {
		parts = append(parts, fmt.Sprintf("R2 marker refined reason %s→%s", baseReason, finalReason))
	} else {
		parts = append(parts, "no R2 disk-failure marker")
	}
	return strings.Join(parts, "; ")
}

// maxProviderStatusMsgRunes bounds the provider status message carried in
// launches.termination_detail; provider messages can embed whole image-pull
// or startup errors.
const maxProviderStatusMsgRunes = 200

func truncateProviderStatusMsg(msg string) string {
	runes := []rune(msg)
	if len(runes) <= maxProviderStatusMsgRunes {
		return msg
	}
	return string(runes[:maxProviderStatusMsgRunes]) + "…"
}

// ExecuteAction performs the side effects described by an InstanceAction: destroying
// the provider instance, updating DB status, and resetting/closing job attempts.
// Returns (reconciled, terminated).
func ExecuteAction(ctx context.Context, database *sql.DB, client cloud.Client, ci *db.Launch, action InstanceAction) (bool, bool) {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return false, false
	}
	if action.Kind == ActionNone || action.Kind == ActionDisplayOnly {
		return false, false
	}

	// Pause/resume are non-terminal status flips; no destroy, no job reset.
	if action.Kind == ActionPause || action.Kind == ActionResume {
		newStatus := db.LaunchStatusPaused
		op := oplog.OpLaunchPaused
		if action.Kind == ActionResume {
			newStatus = db.LaunchStatusRunning
			op = oplog.OpLaunchResumed
		}
		if err := db.UpdateLaunchStatus(database, ci.ID, newStatus, "", action.StallMessage); err != nil {
			slog.Warn("failed to update instance status", "component", "reconcile", "instance", ci.ID, "status", newStatus, "error", err)
			return false, false
		}
		oplog.Log(op, oplog.WithDetail(formatActionDetail(ci, action)))
		if eventKind := actionEventKind(action.Kind); eventKind != "" {
			_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind: eventKind,
				LaunchID:  ci.ID,
				GPUSpec:   ci.GPUSpec,
				Detail:    action.StallMessage,
			})
		}
		return true, false
	}

	providerID := ci.EffectiveProviderID()
	var destroyIntent *instanceintent.Marker
	var destroyAcknowledgedAt time.Time

	requireNoCreateAttempt := false
	if action.DestroyProvider && providerID == "" {
		// Without a provider ID nothing can be destroyed. Only positive
		// evidence that the create was never dispatched lets the launch end;
		// otherwise it waits, since an unrecorded instance may still bill.
		detail, neverDispatched := neverDispatchedEvidence(ctx, database, client, ci, time.Now())
		if !neverDispatched {
			logutil.WarnDaemonCoalescedID(slog.Default(), logutil.SiteCampaignMissingProviderID, ci.ID, "cannot destroy instance without provider instance ID; deferring terminal status", "component", "reconcile", "instance", ci.ID, "provider", ci.Provider, "detail", detail)
			return false, false
		}
		action.DestroyProvider = false
		requireNoCreateAttempt = true
		if action.StallMessage == "" {
			action.StallMessage = detail
		} else {
			action.StallMessage += "; " + detail
		}
	}
	if action.DestroyProvider {
		if client == nil {
			slog.Warn("cannot destroy instance without provider client; deferring terminal status", "component", "reconcile", "instance", ci.ID, "provider", ci.Provider)
			return false, false
		}
		var err error
		destroyIntent, err = db.RecordLaunchDestroyIntent(database, ci.ID, action.TerminalStatus, action.TerminationReason)
		if err != nil {
			slog.Warn("failed to record provider destroy intent; deferring destroy", "component", "reconcile", "instance", ci.ID, "error", err)
			return false, false
		}
		if destroyIntent.Provider != ci.Provider || destroyIntent.ProviderInstanceID != providerID || client.Provider() != cloud.Provider(ci.Provider) {
			slog.Warn("recorded destroy identity differs from requested resource; deferring destroy", "component", "reconcile", "instance", ci.ID, "provider", ci.Provider, "provider_instance", providerID)
			return false, false
		}
		if ctx.Err() != nil {
			return false, false
		}
		if err := client.DestroyInstance(destroyIntent.ProviderInstanceID); err != nil && !errors.Is(err, cloud.ErrInstanceNotFound) {
			// The retry loop re-runs this on the next reconcile pass, so the
			// provider error must live where operators look: wi7795 recorded
			// 52 failed destroy attempts while weft info showed completion
			// unknown and nothing but the daemon log carried the cause.
			failedIntent := *destroyIntent
			destroyIntent.LastError = err.Error()
			updated, updateErr := db.CompareAndSwapLaunchTerminationIntent(database, ci.ID, &failedIntent, destroyIntent, ci.Provider, providerID)
			if updateErr != nil || !updated {
				slog.Warn("failed to record destroy failure on current termination intent", "component", "reconcile", "instance", ci.ID, "error", updateErr)
			}
			_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind: db.EventReconcileDestroyFailed,
				LaunchID:  ci.ID,
				GPUSpec:   ci.GPUSpec,
				Detail:    action.StallMessage,
				ErrorText: err.Error(),
			})
			slog.Warn("failed to destroy instance, deferring terminal status to next reconcile pass", "component", "reconcile", "instance", ci.ID, "provider", providerID, "error", err)
			return false, false
		}
		destroyAcknowledgedAt = time.Now().UTC()
		expectedIntent := *destroyIntent
		destroyIntent.State = instanceintent.StateSucceeded
		destroyIntent.DestroySucceededAtUnix = destroyAcknowledgedAt.Unix()
		updated, updateErr := db.CompareAndSwapLaunchTerminationIntent(database, ci.ID, &expectedIntent, destroyIntent, ci.Provider, providerID)
		if updateErr != nil || !updated {
			slog.Warn("destroy acknowledged but intent generation changed; deferring terminal transition", "component", "reconcile", "instance", ci.ID, "error", updateErr)
			return false, false
		}
	} else if action.Kind == ActionTerminationIntent {
		if ci.TerminationIntent == nil || !terminationEvidenceMatches(ci, cloud.Provider(ci.Provider), providerID) {
			slog.Warn("terminal intent lacks bound receipt; transition deferred", "component", "reconcile", "instance", ci.ID)
			return false, false
		}
		destroyIntent = ci.TerminationIntent
		if destroyIntent.Provider == "" || destroyIntent.ProviderInstanceID == "" {
			bound := *destroyIntent
			bound.Provider = ci.Provider
			bound.ProviderInstanceID = providerID
			updated, err := db.CompareAndSwapLaunchTerminationIntent(database, ci.ID, destroyIntent, &bound, ci.Provider, providerID)
			if err != nil || !updated {
				slog.Warn("termination intent binding changed; transition deferred", "component", "reconcile", "instance", ci.ID, "error", err)
				return false, false
			}
			destroyIntent = &bound
			ci.TerminationIntent = destroyIntent
		}
		if destroyIntent.DestroySucceededAtUnix > 0 {
			destroyAcknowledgedAt = time.Unix(destroyIntent.DestroySucceededAtUnix, 0)
		}
	}

	if action.TerminalStatus != "" {
		resetCount, err := db.ApplyLaunchTerminalTransition(database, ci.ID, db.LaunchTerminalTransition{
			Status:            action.TerminalStatus,
			EndedAt:           action.TerminalAt,
			TerminationReason: action.TerminationReason,
			TerminationDetail: action.StallMessage,
			ResetJobs:         action.ResetJobs,
			AttemptOutcome:    action.AttemptOutcome,
			TerminationIntent: destroyIntent,
			// A never-dispatched settlement holds only while no create
			// attempt exists; reservations refuse terminal launches.
			RequireNoCreateAttempt: requireNoCreateAttempt,
		})
		if err != nil {
			slog.Warn("failed to update instance status", "component", "reconcile", "instance", ci.ID, "status", action.TerminalStatus, "error", err)
			return false, false
		}
		if action.DestroyProvider || IsInstanceTerminal(action.TerminalStatus) {
			if err := settlePrimaryRentalTeardown(ctx, database, client, ci, destroyAcknowledgedAt); err != nil {
				slog.Warn("primary rental reservation retained after teardown", "component", "reconcile", "instance", ci.ID, "error", err)
			}
		}
		if resetCount > 0 {
			slog.Debug("reset jobs from instance to unplaced", "component", "reconcile", "count", resetCount, "instance", ci.ID)
		}
		op := oplog.OpLaunchTerminated
		if action.TerminalStatus == db.LaunchStatusFailed {
			op = oplog.OpLaunchLaunchFailed
		}
		oplog.Log(op, oplog.WithDetail(formatActionDetail(ci, action)))
		if eventKind := actionEventKind(action.Kind); eventKind != "" {
			_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind: eventKind,
				LaunchID:  ci.ID,
				GPUSpec:   ci.GPUSpec,
				Detail:    action.StallMessage,
			})
		}
	}

	return true, IsInstanceTerminal(action.TerminalStatus)
}

// String returns a stable name for use in oplog details, slog fields,
// and `%v` formatting. Falls back to the numeric form for unknown values.
func (k InstanceActionKind) String() string {
	switch k {
	case ActionNone:
		return "none"
	case ActionDisplayOnly:
		return "display_only"
	case ActionGraceExpired:
		return "grace_expired"
	case ActionDonorComplete:
		return "donor_complete"
	case ActionTerminationIntent:
		return "termination_intent"
	case ActionEmptyStatusTimeout:
		return "empty_status_timeout"
	case ActionBootstrapStalled:
		return "bootstrap_stalled"
	case ActionBootstrapComplete:
		return "bootstrap_complete"
	case ActionSetupStalled:
		return "setup_stalled"
	case ActionRunningStalled:
		return "running_stalled"
	case ActionIdleAfterReadyTimeout:
		return "idle_after_ready_timeout"
	case ActionProviderDead:
		return "provider_dead"
	case ActionSelfDestructFailed:
		return "self_destruct_failed"
	case ActionPause:
		return "pause"
	case ActionResume:
		return "resume"
	case ActionHedgeRedundant:
		return "hedge_redundant"
	case ActionTerminalLivePhase:
		return "terminal_live_phase"
	case ActionStaleHeartbeat:
		return "stale_heartbeat"
	default:
		return fmt.Sprintf("kind_%d", int(k))
	}
}

// formatActionDetail formats the per-action oplog detail string. Includes
// the launch's provider identity and the provider-status snapshot captured
// by CheckInstance so post-mortems can identify status-classification bugs
// without re-fetching from the provider. Empty fields are omitted.
func formatActionDetail(ci *db.Launch, action InstanceAction) string {
	parts := []string{fmt.Sprintf("launch_id=%d", ci.ID), fmt.Sprintf("action=%s", action.Kind)}
	if action.TerminationReason != "" {
		parts = append(parts, fmt.Sprintf("reason=%s", action.TerminationReason))
	}
	if ci.Provider != "" {
		parts = append(parts, fmt.Sprintf("provider=%s", ci.Provider))
	}
	if providerID := ci.EffectiveProviderID(); providerID != "" {
		parts = append(parts, fmt.Sprintf("provider_instance_id=%s", providerID))
	}
	if ci.MachineID != "" {
		parts = append(parts, fmt.Sprintf("machine_id=%s", ci.MachineID))
	}
	if action.ObservedProviderStatus != "" {
		parts = append(parts, fmt.Sprintf("status=%q", action.ObservedProviderStatus))
	}
	if action.ObservedProviderIntendedStatus != "" {
		parts = append(parts, fmt.Sprintf("intended=%q", action.ObservedProviderIntendedStatus))
	}
	if action.ObservedProviderStatusMsg != "" {
		parts = append(parts, fmt.Sprintf("status_msg=%q", action.ObservedProviderStatusMsg))
	}
	if action.StallMessage != "" {
		parts = append(parts, fmt.Sprintf("detail=%q", action.StallMessage))
	}
	return strings.Join(parts, " ")
}

// actionEventKind maps an InstanceActionKind to a lifecycle event kind constant.
func actionEventKind(kind InstanceActionKind) string {
	switch kind {
	case ActionBootstrapStalled:
		return db.EventReconcileBootstrapTimeout
	case ActionGraceExpired:
		return db.EventReconcileGraceExpired
	case ActionProviderDead:
		return db.EventReconcileProviderDead
	case ActionSelfDestructFailed:
		return db.EventReconcileSelfDestructFail
	case ActionEmptyStatusTimeout:
		return db.EventReconcileEmptyStatus
	case ActionDonorComplete:
		return db.EventReconcileDonorComplete
	case ActionTerminationIntent:
		return db.EventReconcileTerminationIntent
	case ActionBootstrapComplete:
		return db.EventReconcileBootstrapComplete
	case ActionSetupStalled:
		return db.EventReconcileSetupStall
	case ActionRunningStalled:
		return db.EventReconcileRunningStall
	case ActionPause:
		return db.EventReconcileProviderPaused
	case ActionResume:
		return db.EventReconcileProviderResumed
	case ActionHedgeRedundant:
		return db.EventReconcileHedgeCull
	case ActionTerminalLivePhase:
		return db.EventReconcileRunningStall
	case ActionStaleHeartbeat:
		return db.EventReconcileStaleHeartbeat
	default:
		return ""
	}
}
