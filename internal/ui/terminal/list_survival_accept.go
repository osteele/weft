package terminal

import (
	"fmt"
	"math"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
)

// survivalAcceptArmWindow is the two-press confirmation window for the L
// key: lowering a near-miss job's survival floor spends money on a weaker
// rental, so the first press only arms the action and a second L within the
// window applies it.
const survivalAcceptArmWindow = 5 * time.Second

// survivalAcceptArmExpiredMsg disarms an armed survival-floor accept when
// its confirmation window closes.
type survivalAcceptArmExpiredMsg struct{}

// nearMissSurvivalGap is the largest threshold-to-best-rejected gap (in
// probability points) that still counts as a near miss.
const nearMissSurvivalGap = 0.05

// nearMissSurvival evaluates the structured blocked detail for the survival
// near-miss predicate: the survival stage emptied the offer set, the best
// rejected offer came within nearMissSurvivalGap of the floor. A per-job
// floor always takes effect: launch groups are keyed on each job's survival
// override, and an explicit override replaces the planner default even when
// lower. It returns the floor the accept action would set,
// math.Floor(bestRejected*100)/100, just below the best rejected offer.
func nearMissSurvival(d *blockreason.Structured) (floor float64, ok bool) {
	if d == nil || d.Diagnosis == nil || d.Diagnosis.Survival == nil {
		return 0, false
	}
	s := d.Diagnosis.Survival
	if s.BestRejected <= 0 {
		return 0, false
	}
	// The epsilon keeps the inclusive 0.05 boundary stable under float64
	// subtraction (0.40-0.35 is 0.050000000000000044).
	if gap := s.Threshold - s.BestRejected; gap < 0 || gap > nearMissSurvivalGap+1e-9 {
		return 0, false
	}
	return math.Floor(s.BestRejected*100) / 100, true
}

// selectedNearMissSurvival returns the selected grouped job and the floor an
// accept would set, when the selection satisfies the near-miss predicate.
func (m listTUIModel) selectedNearMissSurvival() (*db.Job, float64, bool) {
	job := m.selectedGroupedJob()
	if job == nil {
		return nil, 0, false
	}
	floor, ok := nearMissSurvival(m.effectiveBlockedDetail()[job.ID])
	if !ok {
		return nil, 0, false
	}
	return job, floor, true
}

func (m *listTUIModel) disarmSurvivalAccept() {
	m.survivalAcceptJobID = 0
	m.survivalAcceptFloor = 0
	m.survivalAcceptDeadline = time.Time{}
}

// handleAcceptSurvivalKey implements L: two presses to lower a near-miss
// job's survival floor to just below the best rejected offer.
func (m listTUIModel) handleAcceptSurvivalKey() (tea.Model, tea.Cmd) {
	if !m.isStatusGroupedView() {
		m.statusMessage = "Survival accept is available in grouped-by-status view"
		return m, nil
	}
	job := m.selectedGroupedJob()
	if job == nil {
		return m, nil
	}
	d := m.effectiveBlockedDetail()[job.ID]
	floor, ok := nearMissSurvival(d)
	if !ok {
		return m, nil
	}
	if m.survivalAcceptJobID == job.ID && time.Now().Before(m.survivalAcceptDeadline) {
		return m.applySurvivalFloor(job, floor)
	}
	// Arm. Arming on a different selection drops the previous arm: anything
	// but a second L on the same job restarts the confirmation.
	m.survivalAcceptJobID = job.ID
	m.survivalAcceptFloor = floor
	m.survivalAcceptDeadline = time.Now().Add(survivalAcceptArmWindow)
	best := d.Diagnosis.Survival.BestRejected
	m.flash.Message = fmt.Sprintf("Press L again within 5s to lower %s's survival floor to %.0f%% (best offer %.1f%%)",
		ids.FormatJobID(job.ID), floor*100, best*100)
	m.flash.IsError = false
	m.flash.Expiry = m.survivalAcceptDeadline
	return m, tea.Tick(survivalAcceptArmWindow, func(time.Time) tea.Msg { return survivalAcceptArmExpiredMsg{} })
}

// applySurvivalFloor writes the job's MinSurvival override, preserving every
// other override field, and re-triggers the autopilot so the lowered floor is
// evaluated on the next pass. A paused autopilot does not block the write;
// the flash says the pass waits for it.
func (m listTUIModel) applySurvivalFloor(job *db.Job, floor float64) (tea.Model, tea.Cmd) {
	// Merge into the stored overrides, not the list's copy: the row may predate
	// an edit made elsewhere, and writing it back would undo that edit.
	current, err := db.GetJobByID(m.database, job.ID)
	if err != nil {
		m.disarmSurvivalAccept()
		return m, m.flash.Set(fmt.Sprintf("Lower survival floor failed: %v", err), true)
	}
	snap := db.CLIResourceOverrides{}
	if current != nil && current.CLIResourceOverrides != nil {
		snap = *current.CLIResourceOverrides
	}
	snap.MinSurvival = &floor
	if err := db.SetJobCLIResourceOverrides(m.database, job.ID, &snap); err != nil {
		m.disarmSurvivalAccept()
		return m, m.flash.Set(fmt.Sprintf("Lower survival floor failed: %v", err), true)
	}
	job.CLIResourceOverrides = &snap
	m.disarmSurvivalAccept()
	m.clearAutoPilotPersistentState()
	m.resumeAutoPilotNow()
	text := fmt.Sprintf("%s: survival floor %.0f%% for this job", ids.FormatJobID(job.ID), floor*100)
	if m.autopilotPaused {
		text += " (autopilot off — takes effect when it runs)"
	}
	flashCmd := m.flash.Set(text, false)
	if cmd := m.runAutoPilot(); cmd != nil {
		return m, tea.Batch(flashCmd, cmd)
	}
	return m, flashCmd
}
