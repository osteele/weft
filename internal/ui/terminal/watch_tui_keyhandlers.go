package terminal

import (
	"fmt"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/orchestration"
)

// ---------------------------------------------------------------------------
// Key handling
// ---------------------------------------------------------------------------

// handleToggleAutoPilot flips the singleton autopilot enabled/disabled state.
// The A key is a control for the one global flag — there is no per-surface
// toggle — so it writes autopilot_state, which every surface then reflects.
func (m watchModel) handleToggleAutoPilot() (tea.Model, tea.Cmd) {
	if m.database == nil {
		return m, nil
	}
	if m.autopilotPaused {
		if _, err := db.ResumeAutopilot(m.database); err != nil {
			return m, m.flash.Set("Autopilot resume failed: "+err.Error(), true)
		}
		m.autopilotPaused = false
		m.autopilotPausedReason = ""
		m.clearAutoPilotPersistentState()
		cmds := []tea.Cmd{m.flash.Set("Autopilot enabled", false)}
		if cmd := m.runAutoPilot(); cmd != nil {
			cmds = append(cmds, cmd)
		}
		if !m.retrying && m.hasRetryableFailures() {
			m.retryAttempt = 0
			m.retrying = true
			m.retryResult = ""
			cmds = append(cmds, m.retryFailedInstances(0))
		}
		return m, tea.Batch(cmds...)
	}
	if _, err := db.PauseAutopilot(m.database, autopilotActor(), ""); err != nil {
		return m, m.flash.Set("Autopilot pause failed: "+err.Error(), true)
	}
	m.autopilotPaused = true
	m.autoNoopReasons = map[int64]string{}
	m.resetAutoLaunchBackoff()
	m.autoPassInFlight = false
	m.clearAutoPilotPersistentState()
	return m, m.flash.Set("Autopilot paused", false)
}

func (m watchModel) handleKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	// Delegate to move picker overlay when active
	if m.movePicker.active {
		return m.handleMovePickerKey(msg)
	}
	if m.autoRunRateInputActive {
		return m.handleAutoRunRateInputKey(msg)
	}
	if m.projectHelp {
		switch msg.String() {
		case "?", "esc", "q", "enter":
			m.projectHelp = false
			return m, nil
		}
		return m, nil
	}

	if m.mode == watchModeProject {
		return m.handleProjectKey(msg)
	}

	switch msg.String() {
	case "ctrl+c", "q":
		if m.dbWatcher != nil {
			_ = m.dbWatcher.Close()
		}
		m.cancel()
		stopSyncWorkerAfterQuit(m.syncWorker)
		return m, tea.Quit
	case "ctrl+z":
		return m, tea.Suspend
	case "up", "k":
		m.moveCursor(-1)
		return m, nil
	case "down", "j":
		m.moveCursor(1)
		return m, nil
	case "pgup", "ctrl+u":
		m.moveCursor(-m.pageSize())
		return m, nil
	case "pgdown", "ctrl+d":
		m.moveCursor(m.pageSize())
		return m, nil
	case "home", "g":
		m.cursor = 0
		return m, nil
	case "end", "G":
		count := m.selectableRowCount()
		if count > 0 {
			m.cursor = count - 1
		}
		return m, nil
	case "r":
		if !m.retrying && m.hasRetryableFailures() {
			m.clearAutoPilotPersistentState()
			if m.database != nil {
				_ = db.InsertLifecycleEvent(m.database, &db.LifecycleEvent{
					EventKind:  db.EventRetryManualTriggered,
					CampaignID: m.campaignID,
				})
			}
			m.retryAttempt = 0
			m.retrying = true
			m.retryResult = ""
			m.retryExtraAttempts = campaign.DefaultMaxCloudAttempts
			return m, m.retryFailedInstances(m.retryExtraAttempts)
		}
	case "B":
		if m.retrying {
			return m, nil
		}
		instID := m.selectedCloudInstanceID()
		if instID == 0 {
			return m, m.flash.Set("Select a failed instance header row first", true)
		}
		if !m.budgetBlockedFailed[instID] {
			return m, m.flash.Set("Selected instance was not blocked by retry budget", true)
		}
		scale := m.retryBudgetMultiplier[instID]
		if scale <= 0 {
			scale = 1
		}
		scale *= 2
		m.retryBudgetMultiplier[instID] = scale
		m.clearAutoPilotPersistentState()
		m.retryAttempt = 0
		m.retrying = true
		m.retryResult = fmt.Sprintf("Retry: doubled budget for failed instance %s (x%.1f)", ids.FormatInstanceID(instID), scale)
		return m, m.retryFailedInstances(0)
	case "u":
		// Try cloud job row first
		if job := m.selectedCloudJob(); job != nil && job.EffectiveStatus() == db.StatusQueued {
			m.clearAutoPilotPersistentState()
			return m, requestWatchJobUnplace(m.database, job.ID)
		}
		job := m.selectedUnplacedJob()
		if job == nil {
			job = m.selectedOnPremJob()
		}
		if job == nil || job.EffectiveStatus() != db.StatusQueued {
			return m, nil
		}
		m.clearAutoPilotPersistentState()
		return m, requestWatchJobUnplace(m.database, job.ID)
	case "x":
		var job *db.Job
		if j := m.selectedCloudJob(); j != nil && j.EffectiveStatus() == db.StatusRunning {
			job = j
		} else if j := m.selectedOnPremJob(); j != nil && j.EffectiveStatus() == db.StatusRunning {
			job = j
		}
		if job == nil {
			if j := m.selectedUnplacedJob(); j != nil && j.EffectiveStatus() == db.StatusQueued {
				job = j
			}
		}
		if job != nil {
			m.clearAutoPilotPersistentState()
			flashCmd := m.flash.Set(m.spinner.View()+fmt.Sprintf(" Killing job #%d...", job.ID), false)
			return m, tea.Batch(flashCmd, requestWatchJobKill(m.ctx, m.database, job.ID))
		}
	case "t":
		// Terminate a cloud instance
		if instID := m.selectedCloudInstanceID(); instID != 0 {
			m.clearAutoPilotPersistentState()
			flashCmd := m.flash.Set(m.spinner.View()+fmt.Sprintf(" Terminating instance %s...", ids.FormatInstanceID(instID)), false)
			return m, tea.Batch(flashCmd, requestWatchInstanceTerminate(m.database, instID))
		}
	case "s":
		job := m.selectedUnplacedJob()
		if job == nil || job.EffectiveStatus() != db.StatusQueued {
			return m, nil
		}
		capacities := m.buildInstanceCapacities()
		if len(capacities) == 0 {
			return m, m.flash.Set("No active instances available", true)
		}
		ranked := campaign.RankForJob(job, capacities)
		if len(ranked) == 0 {
			_, reason := campaign.MatchJobToInstance(job, capacities[0])
			return m, m.flash.Set(fmt.Sprintf("No compatible instance for job #%d (%s)", job.ID, reason), true)
		}
		m.clearAutoPilotPersistentState()
		best := ranked[0]
		flashCmd := m.flash.Set(m.spinner.View()+fmt.Sprintf(" Submitting job #%d to instance %s...", job.ID, ids.FormatInstanceID(best.Instance.ID)), false)
		return m, tea.Batch(flashCmd, requestWatchJobSubmit(m.ctx, m.database, m.r2Client, job.ID, best.Instance.ID))
	case "l":
		if len(m.unplacedJobs) == 0 {
			return m, m.flash.Set("No unplaced jobs to launch", true)
		}
		m.clearAutoPilotPersistentState()
		return m, func() tea.Msg { return switchToLaunchMsg{} }
	case "J":
		m.clearAutoPilotPersistentState()
		return m, func() tea.Msg { return switchToListMsg{groupedByStatus: false} }
	case "U":
		m.clearAutoPilotPersistentState()
		return m, func() tea.Msg { return switchToListMsg{groupedByStatus: true} }
	case "H":
		m.clearAutoPilotPersistentState()
		return m, func() tea.Msg { return switchToHostsMsg{} }
	case "m":
		job := m.selectedCloudJob()
		if job == nil {
			return m, nil
		}
		status := job.EffectiveStatus()
		switch status {
		case db.StatusQueued, db.StatusPendingPlacement,
			db.StatusRunning, db.StatusStarting, db.StatusPaused:
			// Standard move for queued/pending; force-move semantics for
			// running/starting/paused (source attempt atomically superseded
			// inside the launch, source process killed on success).
		default:
			return m, m.flash.Set(fmt.Sprintf("Move not available for job in status %s", status), true)
		}
		m.clearAutoPilotPersistentState()
		m.moveLookupSeq++
		requestID := m.moveLookupSeq
		m.moveLookupPending = true
		m.moveLookupRequestID = requestID
		capacities := m.buildInstanceCapacities()
		// Snapshot queued-job counts on the main goroutine to avoid a data
		// race — the updates map must not be read from a background goroutine.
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
		m.movePicker = movePickerModel{
			active:       true,
			jobID:        job.ID,
			requestID:    requestID,
			cursor:       -1,
			loadingNew:   true,
			loadingStart: time.Now(),
			status:       "Searching move destinations...",
			existingDone: false,
		}
		flashCmd := m.flash.Set(m.movePicker.status, false)
		cmds := []tea.Cmd{
			flashCmd,
			scheduleMoveLookupTick(requestID),
			requestMoveOptions(m.ctx, requestID, m.database, m.appConfig, len(m.cloudClients) > 0, job, capacities, queuedCounts, sourceInstanceID),
		}
		if len(m.cloudClients) > 0 {
			cmds = append(cmds, requestMoveNewOptions(requestID, m.appConfig, m.cloudClients, job))
		}
		return m, tea.Batch(cmds...)
	case "N":
		job := m.selectedCloudJob()
		if job == nil || job.EffectiveStatus() != db.StatusQueued {
			return m, nil
		}
		m.clearAutoPilotPersistentState()
		flashCmd := m.flash.Set(m.spinner.View()+fmt.Sprintf(" Launching new instance for job #%d...", job.ID), false)
		return m, tea.Batch(flashCmd, requestLaunchNewForJob(
			m.ctx, m.database, m.r2Client, m.appConfig, m.cloudClients, job.ID,
		))
	case "a":
		if job := m.selectedAnyJob(); job != nil {
			return m, func() tea.Msg { return switchToAttemptsMsg{jobID: job.ID} }
		}
		return m, m.flash.Set("Select a job row to view attempts", true)
	case "A":
		return m.handleToggleAutoPilot()
	case "$":
		return m.beginAutoRunRateInput()
	case "enter":
		job := m.selectedUnplacedJob()
		if job == nil {
			return m, nil
		}
		d := blockreason.ForJob(job)
		if d == nil || !d.IsPlacementFailure() {
			return m, nil
		}
		if m.expandedBlocked == nil {
			m.expandedBlocked = map[int64]bool{}
		}
		m.expandedBlocked[job.ID] = !m.expandedBlocked[job.ID]
		return m, nil
	case "O":
		anyExpanded := false
		for _, open := range m.expandedBlocked {
			if open {
				anyExpanded = true
				break
			}
		}
		next := map[int64]bool{}
		if !anyExpanded {
			for _, job := range m.unplacedJobs {
				if job == nil {
					continue
				}
				if d := blockreason.ForJob(job); d != nil && d.IsPlacementFailure() {
					next[job.ID] = true
				}
			}
		}
		m.expandedBlocked = next
		return m, nil
	case "?":
		m.projectHelp = true
		return m, nil
	}
	return m, nil
}

// handleMovePickerKey handles keys when the move picker overlay is active.
func (m watchModel) handleMovePickerKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	switch msg.String() {
	case "esc", "q":
		if m.moveLookupPending {
			m.moveLookupPending = false
			m.moveLookupRequestID = 0
		}
		m.movePicker.reset()
		return m, m.flash.Set("Move lookup canceled", false)
	case "up", "k":
		m.movePicker.moveCursor(-1)
		return m, nil
	case "down", "j":
		m.movePicker.moveCursor(1)
		return m, nil
	case "enter":
		opt := m.movePicker.selectedOption()
		if opt == nil {
			return m, nil
		}
		jobID := m.movePicker.jobID
		selected := *opt
		if m.moveLookupPending {
			m.moveLookupPending = false
			m.moveLookupRequestID = 0
		}
		m.movePicker.reset()
		targetDesc := fmt.Sprintf("instance %s", ids.FormatInstanceID(selected.instanceID))
		if selected.kind == orchestration.OptionKindOnPrem {
			targetDesc = fmt.Sprintf("host %s", selected.host)
		} else if selected.isNew {
			targetDesc = fmt.Sprintf("new %s instance", selected.gpuName)
		}
		flashCmd := m.flash.Set(m.spinner.View()+fmt.Sprintf(" Moving job #%d to %s...", jobID, targetDesc), false)
		return m, tea.Batch(flashCmd, requestMoveExecute(
			m.ctx, m.database, m.r2Client, m.appConfig, m.cloudClients,
			jobID, selected,
		))
	}
	return m, nil
}

func (m watchModel) handleProjectKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	if m.projectHelp {
		switch msg.String() {
		case "?", "esc", "q", "enter":
			m.projectHelp = false
			return m, nil
		}
		return m, nil
	}

	switch msg.String() {
	case "ctrl+c", "q", "esc":
		if m.dbWatcher != nil {
			_ = m.dbWatcher.Close()
		}
		m.cancel()
		stopSyncWorkerAfterQuit(m.syncWorker)
		return m, tea.Quit
	case "ctrl+z":
		return m, tea.Suspend
	case "up", "k":
		m.moveCursor(-1)
		m.adjustProjectOffset()
		return m, nil
	case "down", "j":
		m.moveCursor(1)
		m.adjustProjectOffset()
		return m, nil
	case "g", "home":
		m.cursor = 0
		m.adjustProjectOffset()
		return m, nil
	case "G", "end":
		if lines := m.projectLines; len(lines) > 0 {
			m.cursor = len(lines) - 1
		}
		m.adjustProjectOffset()
		return m, nil
	case "pgdown", "space":
		m.moveCursor(m.projectPageSize())
		m.adjustProjectOffset()
		return m, nil
	case "pgup", "b":
		m.moveCursor(-m.projectPageSize())
		m.adjustProjectOffset()
		return m, nil
	case "u":
		job, bucket := m.selectedProjectJob()
		if job == nil {
			return m, m.flash.Set("Select a queued job row to unplace", true)
		}
		if bucket != "queued" {
			if bucket == "unplaced" {
				return m, m.flash.Set(fmt.Sprintf("Job #%d is already unplaced", job.ID), true)
			}
			return m, m.flash.Set("Only queued job rows can be unplaced", true)
		}
		if job.EffectiveStatus() != db.StatusQueued {
			return m, m.flash.Set("Only queued jobs can be unplaced", true)
		}
		m.clearAutoPilotPersistentState()
		flashCmd := m.flash.Set(m.spinner.View()+fmt.Sprintf(" Unplacing job #%d...", job.ID), false)
		return m, tea.Batch(flashCmd, requestWatchJobUnplace(m.database, job.ID))
	case "r":
		if m.projectSyncing {
			return m, nil
		}
		m.projectSyncing = true
		m.projectStatus = "Refreshing..."
		if m.syncWorker != nil {
			m.requestProjectActiveSyncs()
			return m, m.reloadProjectGroups()
		}
		return m, m.runProjectBackgroundSync(false)
	case "l":
		// Check if there are any unplaced jobs across all projects
		hasUnplaced := false
		for _, g := range m.projectGroups {
			if len(g.Unplaced) > 0 {
				hasUnplaced = true
				break
			}
		}
		if !hasUnplaced {
			return m, m.flash.Set("No unplaced jobs to launch", true)
		}
		m.clearAutoPilotPersistentState()
		return m, func() tea.Msg { return switchToLaunchMsg{} }
	case "a":
		job, _ := m.selectedProjectJob()
		if job == nil {
			return m, m.flash.Set("Select a job row to view attempts", true)
		}
		return m, func() tea.Msg { return switchToAttemptsMsg{jobID: job.ID} }
	case "A":
		return m.handleToggleAutoPilot()
	case "$":
		return m.beginAutoRunRateInput()
	case "?":
		m.projectHelp = true
		return m, nil
	}
	return m, nil
}

func (m watchModel) currentBudgetState() autoBudgetState {
	return autoBudgetState{
		Active:      m.autoRunRateInputActive,
		Phase:       m.autoRunRateInputPhase,
		Value:       m.autoRunRateInputValue,
		HourlyCents: m.autoRunRateTargetCents,
		DailyCents:  m.autoDailyCapCents,
	}
}

func (m *watchModel) applyBudgetState(s autoBudgetState) {
	m.autoRunRateInputActive = s.Active
	m.autoRunRateInputPhase = s.Phase
	m.autoRunRateInputValue = s.Value
	m.autoRunRateTargetCents = s.HourlyCents
	m.autoDailyCapCents = s.DailyCents
}

func (m watchModel) beginAutoRunRateInput() (tea.Model, tea.Cmd) {
	m.applyBudgetState(beginAutoBudget(m.autoRunRateTargetCents, m.autoDailyCapCents))
	return m, nil
}

func (m watchModel) handleAutoRunRateInputKey(msg tea.KeyMsg) (tea.Model, tea.Cmd) {
	next, eff := handleAutoBudgetKey(m.currentBudgetState(), msg, m.database)
	m.applyBudgetState(next)
	var flashCmd tea.Cmd
	if eff.StatusText != "" {
		flashCmd = m.flash.Set(eff.StatusText, eff.StatusIsError)
	}
	if eff.RetriggerPilot && len(m.unplacedJobs) > 0 {
		if cmd := m.runAutoPilot(); cmd != nil {
			if flashCmd != nil {
				return m, tea.Batch(flashCmd, cmd)
			}
			return m, cmd
		}
	}
	return m, flashCmd
}
