package terminal

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/osteele/weft/internal/app/dbwatch"
	"github.com/osteele/weft/internal/app/hostsync"
	"github.com/osteele/weft/internal/bidding"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/orchestration"
	"github.com/osteele/weft/internal/queueblock"
	"github.com/osteele/weft/internal/r2"
)

// ---------------------------------------------------------------------------
// Retry helpers
// ---------------------------------------------------------------------------

func (m watchModel) retryFailedInstances(extraAttempts int) tea.Cmd {
	database := m.database
	cfg := m.appConfig
	retryBudgetMultipliers := m.retryBudgetMultiplier
	scopeJobIDs := rentalScopedUnplacedJobIDs(m.unplacedJobs)
	ctx := m.ctx
	return func() tea.Msg {
		// A user-requested retry: one-shot, off the UI goroutine, reporting
		// its own outcome, so it classifies --needs inline.
		result, err := attemptRelaunchOrphanedJobs(ctx, database, cfg, extraAttempts, retryBudgetMultipliers, scopeJobIDs, m.projectFilter, false, false, campaign.AwaitNeeds())
		if err != nil {
			return retryResultMsg{err: err}
		}
		if result == nil {
			return retryResultMsg{}
		}
		return retryResultMsg{
			instanceIDs:         result.InstanceIDs,
			skipped:             result.Skipped,
			budgetSkip:          result.BudgetSkip,
			blockedReason:       result.BlockedReason,
			notReplacedReasons:  result.NotReplacedReasons,
			budgetBlockedByInst: result.BudgetBlocked,
		}
	}
}

func rentalScopedUnplacedJobIDs(jobs []*db.Job) []int64 {
	scope := make([]int64, 0, len(jobs))
	for _, job := range jobs {
		if job == nil || job.EffectiveStatus() != db.StatusQueued || job.HasTag(db.TagInventory) {
			continue
		}
		scope = append(scope, job.ID)
	}
	return scope
}

func (m watchModel) hasRetryableFailures() bool {
	for _, id := range m.instanceIDs {
		u, ok := m.updates[id]
		if ok && u.Launch != nil && db.IsRetryableTermination(u.Launch) {
			return true
		}
	}
	return len(m.partialErrors) > 0 && !m.partialErrorsRetried
}

func (m watchModel) countRetryableFailedInstances() int {
	count := 0
	for _, id := range m.instanceIDs {
		u, ok := m.updates[id]
		if ok && u.Launch != nil && db.IsRetryableTermination(u.Launch) {
			count++
		}
	}
	if len(m.partialErrors) > 0 && !m.partialErrorsRetried {
		count++
	}
	return count
}

// ---------------------------------------------------------------------------
// Autopilot commands
// ---------------------------------------------------------------------------

// autopilotEnabled reports whether the singleton autopilot is enabled,
// reading the authoritative DB state and refreshing the cached display
// fields. Used by action gates (auto-relaunch) that do not flow through
// runAutoPilot's own pause check.
func (m *watchModel) autopilotEnabled() bool {
	if m.database == nil {
		return false
	}
	m.autopilotPaused, m.autopilotPausedReason = autopilotPauseState(m.database)
	return !m.autopilotPaused
}

// runAutoPilot fires auto-placement and auto-launch commands if applicable.
// It sets autoPlacing/autoLaunching flags on m (caller must use the returned
// model state, as in Bubble Tea's value-receiver pattern).
func (m *watchModel) runAutoPilot() tea.Cmd {
	if m.autoNoopReasons == nil {
		m.autoNoopReasons = map[int64]string{}
	}
	// Honor the global pause flag. We don't claim the singleton pass slot here
	// (watch_tui's auto-place and auto-launch run as concurrent commands), but
	// we short-circuit so paused autopilot truly takes no actions. The pause
	// state is also stored on the model so the status line and footer reflect
	// it (see autopilotStatusLine / autopilotFooterState).
	if m.database != nil {
		m.autopilotPaused, m.autopilotPausedReason = autopilotPauseState(m.database)
		if m.autopilotPaused {
			m.autoPassInFlight = false
			return nil
		}
	}
	// New unplaced set => clear stale diagnostics and launch backoff.
	if sig := autoUnplacedSignature(m.unplacedJobs); sig != m.autoLastUnplacedSig {
		m.autoLastUnplacedSig = sig
		m.autoNoopReasons = map[int64]string{}
		m.resetAutoLaunchBackoff()
		m.clearAutoPilotPersistentState()
	}

	var cmds []tea.Cmd
	globalReasons := make([]string, 0, 2)
	reasonsByJob := map[int64]string{}
	hasPlaceable := false
	if len(m.unplacedJobs) > 0 && !m.autoPlacing {
		cmd, reason, byJob, placeable := m.autoPlaceUnplacedJobs()
		hasPlaceable = placeable
		for jobID, detail := range byJob {
			reasonsByJob[jobID] = detail
		}
		if cmd != nil {
			m.autoPlacing = true
			cmds = append(cmds, cmd)
		} else if reason != "" {
			globalReasons = append(globalReasons, reason)
		}
	}
	if len(m.unplacedJobs) > 0 && !m.autoLaunching {
		cmd, reason := m.autoLaunchForUnplacedJobs(hasPlaceable)
		if cmd != nil {
			m.autoLaunching = true
			cmds = append(cmds, cmd)
		} else if reason != "" {
			globalReasons = append(globalReasons, reason)
		}
	}
	m.autoNoopReasons = reasonsByJob
	if len(cmds) == 0 {
		m.autoPassInFlight = false
		if m.autoPilotUnplacedCount() > 0 {
			reason := strings.TrimSpace(strings.Join(globalReasons, " | "))
			if reason == "" {
				reason = orchestration.SummarizeAutoLaunchReasons(reasonsByJob, "")
			}
			reason = strings.TrimSpace(reason)
			if reason != "" {
				m.autoPersistentBlocked = reason
				n := 0
				for _, r := range reasonsByJob {
					if strings.TrimSpace(r) != "" {
						n++
					}
				}
				if n <= 0 {
					n = m.autoPilotUnplacedCount()
				}
				m.autoPersistentBlockedN = n
			}
		}
		return nil
	}
	m.autoPassInFlight = true
	m.autoPassStartedAt = time.Now()
	m.autoPersistentError = ""
	return tea.Batch(cmds...)
}

// autoPlaceUnplacedJobs tries to submit unplaced jobs to compatible active instances.
func (m watchModel) autoPlaceUnplacedJobs() (tea.Cmd, string, map[int64]string, bool) {
	reasonsByJob := map[int64]string{}
	capacities := m.buildInstanceCapacities()
	queued := make([]*db.Job, 0, len(m.unplacedJobs))
	for _, job := range m.unplacedJobs {
		if job != nil && job.EffectiveStatus() == db.StatusQueued {
			queued = append(queued, job)
		}
	}
	if len(queued) == 0 {
		return nil, "", reasonsByJob, false
	}
	if len(capacities) == 0 {
		for _, job := range queued {
			reasonsByJob[job.ID] = "auto-place: no active reusable instances"
		}
		return nil, "auto-place: no active reusable instances", reasonsByJob, false
	}

	plan, err := buildAutoPlacementPlan(m.ctx, m.database, m.appConfig, queued, capacities)
	if err != nil {
		for _, job := range queued {
			reasonsByJob[job.ID] = "auto-place: planner error"
		}
		return nil, fmt.Sprintf("auto-place: planner error: %v", err), reasonsByJob, false
	}
	for jobID, reason := range plan.BlockedReasons {
		if reason != "" {
			reasonsByJob[jobID] = "auto-place: " + reason
		}
	}
	if len(plan.ReuseAssignments) == 0 {
		if len(plan.LaunchJobIDs) > 0 {
			return nil, "auto-place: no reusable match (launch candidates available)", reasonsByJob, false
		}
		for _, job := range queued {
			if _, ok := reasonsByJob[job.ID]; !ok {
				reasonsByJob[job.ID] = autoNoCompatibleReason(job, capacities)
			}
		}
		return nil, "auto-place: no compatible active instances", reasonsByJob, false
	}

	assignment := plan.ReuseAssignments[0]
	if assignment.Job == nil || assignment.Instance.Instance == nil {
		return nil, "auto-place: planner produced invalid assignment", reasonsByJob, false
	}
	jobID := assignment.Job.ID
	instanceID := assignment.Instance.Instance.ID
	ctx := m.ctx
	database := m.database
	r2Client := m.r2Client
	return func() tea.Msg {
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job == nil {
			return autoPlaceDoneMsg{jobID: jobID, instanceID: instanceID, err: fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)}
		}
		result, err := campaign.SubmitJobsToInstance(ctx, database, r2Client, instanceID, []*db.Job{job})
		if err != nil {
			return autoPlaceDoneMsg{jobID: jobID, instanceID: instanceID, err: err}
		}
		if len(result.SubmittedJobIDs) != 1 || result.SubmittedJobIDs[0] != jobID {
			return autoPlaceDoneMsg{jobID: jobID, instanceID: instanceID, err: db.ErrJobCanceled}
		}
		return autoPlaceDoneMsg{jobID: jobID, instanceID: instanceID}
	}, "", reasonsByJob, true
}

// autoLaunchForUnplacedJobs launches new instances for unplaced rental jobs.
func (m *watchModel) autoLaunchForUnplacedJobs(hasPlaceable bool) (tea.Cmd, string) {
	if hasPlaceable {
		m.resetAutoLaunchBackoff()
		return nil, "auto-launch: waiting for auto-place to finish"
	}

	// Check if any unplaced jobs are rental-eligible
	hasRental := false
	for _, job := range m.unplacedJobs {
		if job != nil && !job.HasTag(db.TagInventory) {
			hasRental = true
			break
		}
	}
	if !hasRental {
		m.resetAutoLaunchBackoff()
		return nil, "auto-launch: no rental-eligible unplaced jobs"
	}

	// Back off repeated launch attempts when conditions are unchanged.
	if !m.autoLaunchBackoffUntil.IsZero() && time.Now().Before(m.autoLaunchBackoffUntil) {
		wait := waitUntil(m.autoLaunchBackoffUntil)
		if !m.autoLaunchBackoffArmed {
			m.autoLaunchBackoffArmed = true
			return tea.Tick(wait, func(time.Time) tea.Msg { return autoPilotBackoffReadyMsg{} }),
				fmt.Sprintf("auto-launch: backing off for %s (%s)", wait, m.autoLaunchBackoffReason)
		}
		return nil, fmt.Sprintf("auto-launch: backing off for %s (%s)", wait, m.autoLaunchBackoffReason)
	}

	database := m.database
	cfg := m.appConfig
	scopeJobIDs := rentalScopedUnplacedJobIDs(m.unplacedJobs)
	planScope := make([]*db.Job, 0, len(m.unplacedJobs))
	for _, job := range m.unplacedJobs {
		if job != nil && job.EffectiveStatus() == db.StatusQueued && !job.HasTag(db.TagInventory) {
			planScope = append(planScope, job)
		}
	}
	capacities := m.buildInstanceCapacities()
	plan, planErr := buildAutoPlacementPlan(m.ctx, database, cfg, planScope, capacities)
	if planErr == nil && len(plan.LaunchJobIDs) > 0 {
		scopeJobIDs = append([]int64(nil), plan.LaunchJobIDs...)
	}
	if planErr == nil && len(scopeJobIDs) > 0 {
		if reason, blocked := orchestration.CheckRunRateProjection(database, m.autoRunRateTargetCents, plan.LaunchRateCentsPerHour); blocked {
			return nil, reason
		}
	}
	launchCtx := m.ctx
	return func() tea.Msg {
		// The watch view's auto-launch command runs off the UI goroutine
		// and owns no needs observer; it classifies --needs inline.
		result, err := attemptRelaunchOrphanedJobs(launchCtx, database, cfg, 0, nil, scopeJobIDs, m.projectFilter, false, true, campaign.AwaitNeeds())
		if err != nil {
			return autoLaunchDoneMsg{err: err}
		}
		if result == nil {
			return autoLaunchDoneMsg{}
		}
		return autoLaunchDoneMsg{
			instanceIDs:   result.InstanceIDs,
			skipped:       result.Skipped,
			budgetSkip:    result.BudgetSkip,
			blockedReason: result.BlockedReason,
			reasons:       result.NotReplacedReasons,
		}
	}, ""
}

func (m *watchModel) resetAutoLaunchBackoff() {
	m.autoLaunchBackoffUntil = time.Time{}
	m.autoLaunchBackoffReason = ""
	m.autoLaunchBackoffArmed = false
	m.autoLaunchBackoffStep = 0
}

func autoUnplacedSignature(jobs []*db.Job) string {
	if len(jobs) == 0 {
		return ""
	}
	ids := make([]int64, 0, len(jobs))
	for _, job := range jobs {
		if job != nil && job.EffectiveStatus() == db.StatusQueued {
			ids = append(ids, job.ID)
		}
	}
	if len(ids) == 0 {
		return ""
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var b strings.Builder
	for i, id := range ids {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(fmt.Sprintf("%d", id))
	}
	return b.String()
}

func autoNoCompatibleReason(job *db.Job, capacities []campaign.InstanceCapacity) string {
	if job == nil {
		return "auto-place: no compatible active instances"
	}
	for _, cap := range capacities {
		if ok, reason := campaign.MatchJobToInstance(job, cap); !ok && reason != "" {
			return "auto-place: " + reason
		}
	}
	return "auto-place: no compatible active instances"
}

// ---------------------------------------------------------------------------
// On-prem sync helpers
// ---------------------------------------------------------------------------

func (m watchModel) requestOnPremSyncs() {
	if m.syncWorker == nil {
		return
	}
	jobs, err := db.ListActiveOnPremJobs(m.database)
	if err != nil {
		return
	}
	byHost := make(map[string][]*db.Job)
	for _, job := range jobs {
		if job != nil && job.Host != "" {
			byHost[job.Host] = append(byHost[job.Host], job)
		}
	}
	for host, hostJobs := range byHost {
		m.syncWorker.Request(hostsync.Request{
			Host: host,
			Rate: hostsync.GetHostSyncRate(hostJobs),
			Mode: hostsync.GetHostSyncMode(hostJobs),
		})
	}
}

// ---------------------------------------------------------------------------
// Job preservation
// ---------------------------------------------------------------------------

func preserveWatchCurrentJobs(instanceID int64, prevJobs, jobs []*db.Job) ([]*db.Job, bool) {
	if instanceID == 0 {
		return jobs, false
	}
	if len(jobs) == 0 && len(prevJobs) > 0 {
		return prevJobs, true
	}
	if len(jobs) == 0 {
		return jobs, false
	}

	currentJobIDs := make(map[int64]struct{})
	for _, job := range prevJobs {
		if job == nil || job.LaunchID == nil || *job.LaunchID != instanceID {
			continue
		}
		currentJobIDs[job.ID] = struct{}{}
	}
	if len(currentJobIDs) == 0 {
		return jobs, false
	}

	preserved := make([]*db.Job, 0, len(jobs))
	usedPreservedAttachment := false
	for _, job := range jobs {
		if job == nil {
			preserved = append(preserved, nil)
			continue
		}
		if _, ok := currentJobIDs[job.ID]; !ok {
			preserved = append(preserved, job)
			continue
		}
		if job.LaunchID != nil && *job.LaunchID == instanceID {
			preserved = append(preserved, job)
			continue
		}

		jobCopy := *job
		preservedInstanceID := instanceID
		jobCopy.LaunchID = &preservedInstanceID
		preserved = append(preserved, &jobCopy)
		usedPreservedAttachment = true
	}
	return preserved, usedPreservedAttachment
}

// ---------------------------------------------------------------------------
// Refresh commands
// ---------------------------------------------------------------------------

func refreshWatchInstancesFromDB(ctx context.Context, database *sql.DB, instanceIDs []int64, quitAfter bool) tea.Cmd {
	return func() tea.Msg {
		cloudInstances := make(map[int64]*db.Launch, len(instanceIDs))
		jobs := make(map[int64][]*db.Job, len(instanceIDs))
		outcomes := make(map[int64]map[int64]string, len(instanceIDs))
		for _, id := range instanceIDs {
			if ci, err := db.GetLaunch(database, id); err == nil && ci != nil {
				cloudInstances[id] = ci
			}
			if instanceJobs, err := db.GetLaunchJobsIncludingAttempts(database, id); err == nil && instanceJobs != nil {
				orchestration.HydrateCloudQueuedRetryBlockedReasons(ctx, database, instanceJobs)
				jobs[id] = instanceJobs
			}
			if instanceOutcomes, err := db.GetAttemptOutcomesByLaunch(database, id); err == nil {
				outcomes[id] = instanceOutcomes
			}
		}
		return watchJobsRefreshedMsg{
			cloudInstances: cloudInstances,
			jobs:           jobs,
			outcomes:       outcomes,
			quitAfter:      quitAfter,
		}
	}
}

func refreshWatchSystem(ctx context.Context, database *sql.DB, cfg *config.Config, previousLaunches []*db.Launch) tea.Cmd {
	previousLaunchIDs := make([]int64, 0, len(previousLaunches))
	for _, launch := range previousLaunches {
		if launch == nil {
			continue
		}
		previousLaunchIDs = append(previousLaunchIDs, launch.ID)
	}
	return func() tea.Msg {
		snapshot, err := loadWatchSystemSnapshot(ctx, database, cfg, nil, false, previousLaunchIDs)
		return watchAllRefreshedMsg{snapshot: snapshot, err: err}
	}
}

func requestWatchJobUnplace(database *sql.DB, jobID int64) tea.Cmd {
	return func() tea.Msg {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return watchUnplaceDoneMsg{err: fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)}
		}
		if job == nil {
			return watchUnplaceDoneMsg{err: fmt.Errorf("job %s not found", ids.FormatJobID(jobID))}
		}
		result, err := ops.UnplaceQueuedJob(database, job, ops.OptionsForMode(ops.TimeoutFast))
		if err != nil {
			return watchUnplaceDoneMsg{err: err}
		}
		updatedJob, err := db.GetJobByID(database, jobID)
		if err != nil {
			return watchUnplaceDoneMsg{err: fmt.Errorf("reload job %s: %w", ids.FormatJobID(jobID), err)}
		}
		return watchUnplaceDoneMsg{job: updatedJob, message: result.Message}
	}
}

func requestWatchJobSubmit(ctx context.Context, database *sql.DB, r2Client *r2.Client, jobID, instanceID int64) tea.Cmd {
	return func() tea.Msg {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return watchSubmitDoneMsg{jobID: jobID, instanceID: instanceID, err: fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)}
		}
		if job == nil {
			return watchSubmitDoneMsg{jobID: jobID, instanceID: instanceID, err: fmt.Errorf("job %s not found", ids.FormatJobID(jobID))}
		}
		result, err := campaign.SubmitJobsToInstance(ctx, database, r2Client, instanceID, []*db.Job{job})
		if err != nil {
			return watchSubmitDoneMsg{jobID: jobID, instanceID: instanceID, err: err}
		}
		if len(result.SubmittedJobIDs) != 1 || result.SubmittedJobIDs[0] != jobID {
			return watchSubmitDoneMsg{jobID: jobID, instanceID: instanceID, err: db.ErrJobCanceled}
		}
		return watchSubmitDoneMsg{jobID: jobID, instanceID: instanceID}
	}
}

func requestWatchJobKill(ctx context.Context, database *sql.DB, jobID int64) tea.Cmd {
	return func() tea.Msg {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return watchKillDoneMsg{jobID: jobID, err: err}
		}
		if job != nil && job.Backend == db.BackendSkyPilot {
			binding, err := db.GetExternalJobBindingByJobID(database, jobID)
			if err != nil {
				return watchKillDoneMsg{jobID: jobID, err: err}
			}
			cancelCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
			defer cancel()
			requested, err := skyClientForTUI.CancelBinding(cancelCtx, database, binding)
			if err != nil {
				return watchKillDoneMsg{jobID: jobID, err: err}
			}
			if !requested {
				return watchKillDoneMsg{jobID: jobID, message: fmt.Sprintf("SkyPilot job %s is already terminal", ids.FormatJobID(jobID))}
			}
			return watchKillDoneMsg{jobID: jobID, message: fmt.Sprintf("Cancel requested for SkyPilot job %s; awaiting terminal confirmation", ids.FormatJobID(jobID))}
		}
		result, err := orchestration.KillOrCancelJob(database, jobID, db.StatusKilled, ops.TimeoutFast, ops.StopAttribution{
			Actor:       ops.LocalActor(),
			RequestedAt: time.Now(),
		})
		if err != nil {
			return watchKillDoneMsg{jobID: jobID, err: err}
		}
		return watchKillDoneMsg{jobID: jobID, message: result.Message}
	}
}

func requestWatchJobCordon(database *sql.DB, job *db.Job, cordon bool) tea.Cmd {
	jobID := int64(0)
	if job != nil {
		jobID = job.ID
	}
	return func() tea.Msg {
		if job == nil {
			return watchCordonDoneMsg{err: fmt.Errorf("no job selected")}
		}
		switch job.TargetKind() {
		case db.JobTargetRentalInstance:
			if job.LaunchID == nil {
				return watchCordonDoneMsg{jobID: jobID, err: fmt.Errorf("rental job has no launch id")}
			}
			if err := db.SetLaunchCordoned(database, *job.LaunchID, cordon, ""); err != nil {
				return watchCordonDoneMsg{jobID: jobID, err: err}
			}
			return watchCordonDoneMsg{
				jobID:       jobID,
				targetLabel: "instance " + job.TargetDisplay(),
				cordoned:    cordon,
			}
		case db.JobTargetInventoryHost:
			setCordon := db.SetInventoryExecutionTargetCordoned
			if !cordon {
				setCordon = db.SetInventoryExecutionTargetCordonedManually
			}
			if err := setCordon(database, job.Host, cordon, ""); err != nil {
				return watchCordonDoneMsg{jobID: jobID, err: err}
			}
			return watchCordonDoneMsg{
				jobID:       jobID,
				targetLabel: "host " + job.TargetDisplay(),
				cordoned:    cordon,
			}
		}
		return watchCordonDoneMsg{jobID: jobID, err: fmt.Errorf("job has no placement target")}
	}
}

func requestWatchInstanceTerminate(database *sql.DB, instanceID int64) tea.Cmd {
	return func() tea.Msg {
		_, errs := terminateInstancesParallel(database, []int64{instanceID})
		if len(errs) > 0 {
			return watchTerminateDoneMsg{instanceID: instanceID, err: errs[0]}
		}
		return watchTerminateDoneMsg{instanceID: instanceID, message: fmt.Sprintf("Instance %s terminated", ids.FormatInstanceID(instanceID))}
	}
}

func requestWatchJobMarkProcessed(database *sql.DB, jobID int64) tea.Cmd {
	return func() tea.Msg {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return watchProcessDoneMsg{jobID: jobID, err: fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)}
		}
		if job == nil {
			return watchProcessDoneMsg{jobID: jobID, err: fmt.Errorf("job %s not found", ids.FormatJobID(jobID))}
		}
		if err := db.AddJobTag(database, jobID, db.ProcessedTag); err != nil {
			return watchProcessDoneMsg{jobID: jobID, err: fmt.Errorf("mark processed: %w", err)}
		}
		return watchProcessDoneMsg{
			jobID:   jobID,
			message: fmt.Sprintf("Job #%d marked as processed", jobID),
		}
	}
}

func requestWatchJobToggleProcessed(database *sql.DB, jobID int64) tea.Cmd {
	return func() tea.Msg {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return watchProcessDoneMsg{jobID: jobID, err: fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)}
		}
		if job == nil {
			return watchProcessDoneMsg{jobID: jobID, err: fmt.Errorf("job %s not found", ids.FormatJobID(jobID))}
		}
		if job.HasTag(db.ProcessedTag) {
			if err := db.RemoveJobTag(database, jobID, db.ProcessedTag); err != nil {
				return watchProcessDoneMsg{jobID: jobID, err: fmt.Errorf("mark unprocessed: %w", err)}
			}
			return watchProcessDoneMsg{
				jobID:   jobID,
				message: fmt.Sprintf("Job #%d marked as unprocessed", jobID),
			}
		}
		if err := db.AddJobTag(database, jobID, db.ProcessedTag); err != nil {
			return watchProcessDoneMsg{jobID: jobID, err: fmt.Errorf("mark processed: %w", err)}
		}
		return watchProcessDoneMsg{
			jobID:   jobID,
			message: fmt.Sprintf("Job #%d marked as processed", jobID),
		}
	}
}

// refreshWatchOnPrem refreshes on-prem hosts and the unplaced pool under the
// watch session's context: the blocked-reason hydration re-resolves producer
// declarations, so a closed session stops the reads.
func refreshWatchOnPrem(ctx context.Context, database *sql.DB) tea.Cmd {
	return func() tea.Msg {
		onPremJobs, err := db.ListActiveOnPremJobs(database)
		if err != nil {
			return watchOnPremRefreshedMsg{err: err}
		}
		queueblock.Apply(onPremJobs, queueblock.Fetch(onPremJobs, 5*time.Second))
		unplacedJobs, err := listUnplacedJobsWithRoots(database)
		if err != nil {
			return watchOnPremRefreshedMsg{err: err}
		}
		orchestration.HydrateUnplacedBlockedReasons(ctx, database, unplacedJobs)
		return watchOnPremRefreshedMsg{
			updateOnPremHosts:  true,
			onPremHosts:        groupOnPremHosts(onPremJobs),
			updateUnplacedJobs: true,
			unplacedJobs:       unplacedJobs,
			autoPassPhase:      loadLatestAutoPilotPhase(ctx, database),
		}
	}
}

func refreshWatchUnplacedJobs(ctx context.Context, database *sql.DB) tea.Cmd {
	return func() tea.Msg {
		unplacedJobs, err := listUnplacedJobsWithRoots(database)
		if err != nil {
			return watchOnPremRefreshedMsg{err: err}
		}
		orchestration.HydrateUnplacedBlockedReasons(ctx, database, unplacedJobs)
		return watchOnPremRefreshedMsg{
			updateUnplacedJobs: true,
			unplacedJobs:       unplacedJobs,
			autoPassPhase:      loadLatestAutoPilotPhase(ctx, database),
		}
	}
}

// ---------------------------------------------------------------------------
// Tick scheduling
// ---------------------------------------------------------------------------

func (m watchModel) scheduleSyncTick() tea.Cmd {
	return tea.Tick(throttledInterval(TerminalSyncInterval, m.focused), func(time.Time) tea.Msg {
		return watchSyncTickMsg{}
	})
}

func (m watchModel) scheduleCheckDone() tea.Cmd {
	return tea.Tick(throttledInterval(5*time.Second, m.focused), func(time.Time) tea.Msg {
		return watchCheckDoneMsg{}
	})
}

func (m watchModel) scheduleWatchAllTick() tea.Cmd {
	return tea.Tick(throttledInterval(TerminalSyncInterval, m.focused), func(time.Time) tea.Msg {
		return watchAllTickMsg{}
	})
}

// ---------------------------------------------------------------------------
// Project-mode commands
// ---------------------------------------------------------------------------

func (m watchModel) reloadProjectGroups() tea.Cmd {
	database := m.database
	recentWindow := m.projectRecent
	return func() tea.Msg {
		groups, err := loadProjectWatchGroups(database, recentWindow)
		if err == nil {
			groups = filterProjectGroups(groups, m.projectFilter)
		}
		return watchProjectLoadedMsg{groups: groups, err: err}
	}
}

func (m watchModel) runProjectBackgroundSync(full bool) tea.Cmd {
	database := m.database
	ctx := m.ctx
	return func() tea.Msg {
		return watchProjectSyncFinishedMsg{warnings: syncProjectWatchTUIData(ctx, database, full), full: full}
	}
}

func (m watchModel) startDBWatcher() tea.Cmd {
	return func() tea.Msg {
		source, err := dbwatch.OpenChangeSource()
		if err != nil {
			return watchDBWatcherReadyMsg{err: err}
		}
		if source == nil {
			return nil
		}
		return watchDBWatcherReadyMsg{source: source}
	}
}

func (m watchModel) waitForDBEvent() tea.Cmd {
	if m.dbWatcher == nil {
		return nil
	}
	source := m.dbWatcher
	ctx := m.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	return func() tea.Msg {
		_, err := source.Wait(ctx, 0)
		if err != nil && ctx.Err() == nil {
			return watchDBWatchEventMsg{err: err}
		}
		return watchDBWatchEventMsg{}
	}
}

func (m watchModel) requestProjectActiveSyncs() {
	if m.syncWorker == nil {
		return
	}
	hosts := make(map[string][]*db.Job)
	for _, g := range m.projectGroups {
		for _, job := range append(g.Running, g.Queued...) {
			if job != nil && job.Host != "" {
				hosts[job.Host] = append(hosts[job.Host], job)
			}
		}
	}
	for host, jobs := range hosts {
		m.syncWorker.Request(hostsync.Request{
			Host: host,
			Rate: hostsync.GetHostSyncRate(jobs),
			Mode: hostsync.GetHostSyncMode(jobs),
		})
	}
}

func (m watchModel) scheduleProjectSyncTick() tea.Cmd {
	return tea.Tick(throttledInterval(projectWatchSyncInterval, m.focused), func(time.Time) tea.Msg {
		return watchProjectSyncTickMsg{}
	})
}

func scheduleMoveLookupTick(requestID int64) tea.Cmd {
	return tea.Tick(500*time.Millisecond, func(time.Time) tea.Msg {
		return moveLookupTickMsg{requestID: requestID}
	})
}

// ---------------------------------------------------------------------------
// Move picker commands
// ---------------------------------------------------------------------------

// requestMoveOptions builds the list of existing move destinations (on-prem hosts and running rentals).
// sourceInstanceID is the instance the job is currently on (excluded from existing options).
// queuedCounts is a snapshot of queued-job counts per instance (built on the main goroutine
// to avoid a data race on the updates map).
func requestMoveOptions(
	ctx context.Context,
	requestID int64,
	database *sql.DB,
	cfg *config.Config,
	loadingNew bool,
	job *db.Job,
	capacities []campaign.InstanceCapacity,
	queuedCounts map[int64]int,
	sourceInstanceID int64,
) tea.Cmd {
	jobID := job.ID
	jobHost := job.Host
	return func() tea.Msg {
		if err := ctx.Err(); err != nil {
			return moveOptionsReadyMsg{requestID: requestID, jobID: jobID, err: err, loadingNew: loadingNew}
		}
		lookupStarted := time.Now()
		logPhase := func(phase string, started time.Time, detail string, err error) {
			msg := "phase=" + phase
			if detail != "" {
				msg += " " + detail
			}
			opts := []oplog.Option{
				oplog.WithDetail(msg),
				oplog.WithDuration(time.Since(started)),
			}
			if err != nil {
				opts = append(opts, oplog.WithError(err))
			}
			oplog.LogJob(oplog.OpTUIAction, jobID, jobHost, opts...)
		}
		oplog.LogJob(oplog.OpTUIAction, jobID, jobHost, oplog.WithDetail("key=m action=move_lookup_start"))

		// --- Existing destinations ---
		existingStarted := time.Now()
		jmOptions := orchestration.BuildMovePickerExistingOptions(ctx, database, cfg, job, capacities, queuedCounts, sourceInstanceID)
		if err := ctx.Err(); err != nil {
			return moveOptionsReadyMsg{requestID: requestID, jobID: jobID, err: err, loadingNew: loadingNew}
		}
		options := moveOptionsFromOrchestration(jmOptions)
		existingCount, _, disabledCount := countMoveOptions(options)
		logPhase("existing_instances", existingStarted, fmt.Sprintf("count=%d", existingCount), nil)
		logPhase("existing_reasons", existingStarted, fmt.Sprintf("disabled=%d", disabledCount), nil)

		if len(options) == 0 && !loadingNew {
			logPhase("complete", lookupStarted, "options=0", fmt.Errorf("no compatible destinations found"))
			return moveOptionsReadyMsg{requestID: requestID, jobID: jobID, err: fmt.Errorf("no compatible destinations found"), loadingNew: loadingNew}
		}
		logPhase("complete", lookupStarted, fmt.Sprintf("options=%d", len(options)), nil)
		slog.Debug("move lookup complete", "component", "tui", "job_id", jobID, "options", len(options), "elapsed", time.Since(lookupStarted).Truncate(time.Millisecond))
		return moveOptionsReadyMsg{requestID: requestID, jobID: jobID, options: options, loadingNew: loadingNew}
	}
}

func (m watchModel) requestMoveOptionsForActivePicker() tea.Cmd {
	if !m.movePicker.active || m.movePicker.jobID == 0 {
		return nil
	}
	job, err := db.GetJobByID(m.database, m.movePicker.jobID)
	if err != nil || job == nil {
		return nil
	}
	capacities := m.buildInstanceCapacities()
	queuedCounts := make(map[int64]int)
	for id, u := range m.updates {
		for _, j := range u.Jobs {
			if j != nil && j.EffectiveStatus() == db.StatusQueued {
				queuedCounts[id]++
			}
		}
	}
	sourceInstanceID := int64(0)
	if job.LaunchID != nil {
		sourceInstanceID = *job.LaunchID
	}
	return requestMoveOptions(m.ctx, m.movePicker.requestID, m.database, m.appConfig, false, job, capacities, queuedCounts, sourceInstanceID)
}

func requestMoveNewOptions(
	requestID int64,
	cfg *config.Config,
	cloudClients []cloud.Client,
	job *db.Job,
) tea.Cmd {
	jobID := job.ID
	jobHost := job.Host
	return func() tea.Msg {
		started := time.Now()
		logPhase := func(detail string, err error) {
			opts := []oplog.Option{
				oplog.WithDetail(detail),
				oplog.WithDuration(time.Since(started)),
			}
			if err != nil {
				opts = append(opts, oplog.WithError(err))
			}
			oplog.LogJob(oplog.OpTUIAction, jobID, jobHost, opts...)
		}
		if cfg == nil {
			err := fmt.Errorf("cloud config unavailable")
			logPhase("phase=rank_offers", err)
			return moveOptionsReadyMsg{requestID: requestID, jobID: jobID, err: err, newOnly: true}
		}
		options, err := orchestration.BuildNewOptionsWithSurvival(cloudClients, job, cfg.CampaignReliability(), nil, 0, nil)
		if err != nil {
			logPhase("phase=rank_offers", err)
			return moveOptionsReadyMsg{requestID: requestID, jobID: jobID, err: err, newOnly: true}
		}
		moveOptions := moveOptionsFromOrchestration(options)
		logPhase(fmt.Sprintf("phase=rank_offers new_options=%d", len(moveOptions)), nil)
		return moveOptionsReadyMsg{requestID: requestID, jobID: jobID, options: moveOptions, newOnly: true}
	}
}

// requestMoveExecute performs the selected move option via shared move service.
func requestMoveExecute(
	ctx context.Context,
	database *sql.DB,
	r2Client *r2.Client,
	cfg *config.Config,
	cloudClients []cloud.Client,
	jobID int64,
	opt moveOption,
) tea.Cmd {
	return func() tea.Msg {
		targetDesc, execErr := orchestration.ExecuteOption(ctx, database, r2Client, cfg, cloudClients, jobID, orchestration.Option{
			Kind:        opt.kind,
			IsNew:       opt.isNew,
			Host:        opt.host,
			InstanceID:  opt.instanceID,
			Offer:       opt.offer,
			Strategy:    opt.strategy,
			WaitTime:    opt.waitTime,
			CostPerHour: opt.costPerHour,
			GPUName:     opt.gpuName,
			Eligible:    opt.eligible,
			Reason:      opt.reason,
		})
		if execErr != nil {
			return moveExecuteDoneMsg{jobID: jobID, err: execErr}
		}
		return moveExecuteDoneMsg{jobID: jobID, targetDesc: targetDesc}
	}
}

func requestLaunchNewForJob(
	ctx context.Context,
	database *sql.DB,
	r2Client *r2.Client,
	cfg *config.Config,
	cloudClients []cloud.Client,
	jobID int64,
) tea.Cmd {
	return func() tea.Msg {
		targetDesc, execErr := orchestration.LaunchNewForJob(
			ctx, database, r2Client, cfg, cloudClients, jobID, bidding.StrategyFastest,
		)
		if execErr != nil {
			return moveExecuteDoneMsg{jobID: jobID, action: moveExecuteActionLaunchNew, err: execErr}
		}
		return moveExecuteDoneMsg{jobID: jobID, action: moveExecuteActionLaunchNew, targetDesc: launchInstanceIDFromDesc(targetDesc)}
	}
}

func launchInstanceIDFromDesc(desc string) string {
	for _, token := range strings.Fields(desc) {
		clean := strings.Trim(token, ",.;:()[]")
		if id, err := ids.ParseInstanceID(clean); err == nil && id > 0 {
			return ids.FormatInstanceID(id)
		}
	}
	return desc
}
