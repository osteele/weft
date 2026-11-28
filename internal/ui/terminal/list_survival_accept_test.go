package terminal

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/db"
)

func survivalBlockedStructured(threshold, bestRejected float64) *blockreason.Structured {
	return &blockreason.Structured{
		Summary: "5 offers rejected (best predicted survival 39.7% < 40%)",
		Launch:  "5 offers rejected (best predicted survival 39.7% < 40%)",
		Diagnosis: &blockreason.Diagnosis{
			Schema:      blockreason.DiagnosisSchema,
			Category:    blockreason.CategoryNoOffers,
			FilterStage: "survival",
			Survival: &blockreason.DiagnosisSurvival{
				Threshold:    threshold,
				BestRejected: bestRejected,
			},
		},
	}
}

func TestNearMissSurvivalBoundaries(t *testing.T) {
	tests := []struct {
		name      string
		s         *blockreason.DiagnosisSurvival
		wantOK    bool
		wantFloor float64
	}{
		{"gap 0.05 inclusive", &blockreason.DiagnosisSurvival{Threshold: 0.40, BestRejected: 0.35}, true, 0.35},
		{"gap 0.051 excluded", &blockreason.DiagnosisSurvival{Threshold: 0.40, BestRejected: 0.349}, false, 0},
		{"best rejected 0 excluded", &blockreason.DiagnosisSurvival{Threshold: 0.40, BestRejected: 0}, false, 0},
		{"near miss actionable", &blockreason.DiagnosisSurvival{Threshold: 0.40, BestRejected: 0.397}, true, 0.39},
		// A raised default floor is lowered by a per-job override too: the
		// override replaces the default rather than being clamped by it.
		{"raised default floor actionable", &blockreason.DiagnosisSurvival{Threshold: 0.70, BestRejected: 0.69}, true, 0.69},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			d := &blockreason.Structured{Diagnosis: &blockreason.Diagnosis{Schema: blockreason.DiagnosisSchema, Survival: tt.s}}
			floor, ok := nearMissSurvival(d)
			if ok != tt.wantOK {
				t.Fatalf("nearMissSurvival() ok = %v, want %v", ok, tt.wantOK)
			}
			if ok && floor != tt.wantFloor {
				t.Fatalf("nearMissSurvival() floor = %v, want %v", floor, tt.wantFloor)
			}
		})
	}

	if floor, ok := nearMissSurvival(nil); ok || floor != 0 {
		t.Fatalf("nearMissSurvival(nil) = %v %v, want 0 false", floor, ok)
	}
	if floor, ok := nearMissSurvival(&blockreason.Structured{}); ok || floor != 0 {
		t.Fatalf("nearMissSurvival(empty) = %v %v, want 0 false", floor, ok)
	}
	noSurvival := &blockreason.Structured{Diagnosis: &blockreason.Diagnosis{Schema: blockreason.DiagnosisSchema, FilterStage: "survival"}}
	if floor, ok := nearMissSurvival(noSurvival); ok || floor != 0 {
		t.Fatalf("nearMissSurvival(no survival) = %v %v, want 0 false", floor, ok)
	}
}

func TestNearMissSurvivalFloorRounding(t *testing.T) {
	for _, tt := range []struct{ best, want float64 }{{0.397, 0.39}, {0.3999, 0.39}, {0.35, 0.35}} {
		d := survivalBlockedStructured(0.40, tt.best)
		floor, ok := nearMissSurvival(d)
		if !ok || floor != tt.want {
			t.Fatalf("nearMissSurvival(best=%v) = %v %v, want %v true", tt.best, floor, ok, tt.want)
		}
	}
}

// survivalAcceptTestModel builds a status-grouped model with one queued job
// whose structured blocked detail is a survival near miss, selected.
func survivalAcceptTestModel(t *testing.T, database *sql.DB, job *db.Job, detail map[int64]*blockreason.Structured) listTUIModel {
	t.Helper()
	m := listTUIModel{
		title:           "Jobs",
		groupedByStatus: true,
		width:           96,
		height:          30,
		jobs:            []*db.Job{job},
		database:        database,
		ctx:             t.Context(),
		autopilotPaused: true,
		autoBlockDetail: detail,
	}
	m.rebuildGroupedRows()
	for pos, rowIdx := range m.groupedSelectableRows {
		if row := m.groupedRows[rowIdx]; row.job != nil && row.job.ID == job.ID {
			m.cursor = pos
			return m
		}
	}
	t.Fatalf("job %d not found among selectable rows", job.ID)
	return m
}

func TestAcceptSurvivalArmDisarmApply(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "", "python train.py", "near miss", "RTX-2080-Ti")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	spend := 123
	floor := 0.4
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &spend, MinSurvival: &floor}); err != nil {
		t.Fatalf("SetJobCLIResourceOverrides: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	detail := map[int64]*blockreason.Structured{job.ID: survivalBlockedStructured(0.40, 0.397)}

	// First press arms: flash explains the second press, nothing written.
	m := survivalAcceptTestModel(t, database, job, detail)
	next, cmd := m.handleAcceptSurvivalKey()
	armed, ok := next.(listTUIModel)
	if !ok {
		t.Fatalf("handleAcceptSurvivalKey() returned %T, want listTUIModel", next)
	}
	if cmd == nil {
		t.Fatal("arm press returned no command, want the window tick")
	}
	if armed.survivalAcceptJobID != job.ID {
		t.Fatalf("armed job = %d, want %d", armed.survivalAcceptJobID, job.ID)
	}
	if !strings.Contains(armed.flash.Message, "Press L again within 5s") ||
		!strings.Contains(armed.flash.Message, "39%") ||
		!strings.Contains(armed.flash.Message, "best offer 39.7%") {
		t.Fatalf("arm flash = %q", armed.flash.Message)
	}
	stored, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID after arm: %v", err)
	}
	if stored.CLIResourceOverrides == nil || stored.CLIResourceOverrides.MinSurvival == nil || *stored.CLIResourceOverrides.MinSurvival != 0.4 {
		t.Fatalf("arm press wrote the override: %+v", stored.CLIResourceOverrides)
	}

	// Any other key disarms — cursor movement reaches the grouped key
	// handler through the navigation bindings.
	moveMsg := tea.KeyMsg{Type: tea.KeyRunes, Runes: []rune{'j'}, Alt: false}
	next, _ = armed.handleGroupedKey(moveMsg)
	moved, ok := next.(listTUIModel)
	if !ok {
		t.Fatalf("handleGroupedKey() returned %T, want listTUIModel", next)
	}
	if moved.survivalAcceptJobID != 0 {
		t.Fatalf("cursor-move key left the accept armed for %d", moved.survivalAcceptJobID)
	}

	// The window expiring disarms silently. The tick arrives at the
	// deadline, so wind the clock past it first. Uses its own copy: the
	// apply step below still needs the live deadline.
	expiring := armed
	expiring.survivalAcceptDeadline = time.Now().Add(-time.Second)
	expiring.flash.Expiry = time.Now().Add(-time.Second)
	next, _ = expiring.Update(survivalAcceptArmExpiredMsg{})
	expired, ok := next.(listTUIModel)
	if !ok {
		t.Fatalf("Update(survivalAcceptArmExpiredMsg) returned %T, want listTUIModel", next)
	}
	if expired.survivalAcceptJobID != 0 || expired.flash.Message != "" {
		t.Fatalf("expired arm = job %d flash %q, want disarmed and cleared", expired.survivalAcceptJobID, expired.flash.Message)
	}

	// A tick cannot be cancelled: an earlier arm's tick that lands while a
	// later arm's window is open must leave the later arm in place.
	next, _ = armed.Update(survivalAcceptArmExpiredMsg{})
	stillArmed, ok := next.(listTUIModel)
	if !ok {
		t.Fatalf("Update(stale survivalAcceptArmExpiredMsg) returned %T, want listTUIModel", next)
	}
	if stillArmed.survivalAcceptJobID != job.ID {
		t.Fatalf("stale tick disarmed an open window: armed job = %d, want %d", stillArmed.survivalAcceptJobID, job.ID)
	}

	// An edit made elsewhere after the list loaded the row must survive the
	// merge: the stored overrides, not the list's copy, are the base.
	rate := 250
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &spend, MinSurvival: &floor, MaxHourlyRateCents: &rate}); err != nil {
		t.Fatalf("SetJobCLIResourceOverrides (concurrent edit): %v", err)
	}

	// Second L on the same job within the window applies: the floor is
	// written and every other override field survives.
	next, _ = armed.handleAcceptSurvivalKey()
	applied, ok := next.(listTUIModel)
	if !ok {
		t.Fatalf("second handleAcceptSurvivalKey() returned %T, want listTUIModel", next)
	}
	if applied.survivalAcceptJobID != 0 {
		t.Fatalf("apply left the accept armed for %d", applied.survivalAcceptJobID)
	}
	stored, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID after apply: %v", err)
	}
	if stored.CLIResourceOverrides.MinSurvival == nil || *stored.CLIResourceOverrides.MinSurvival != 0.39 {
		t.Fatalf("MinSurvival = %v, want 0.39", stored.CLIResourceOverrides.MinSurvival)
	}
	if stored.CLIResourceOverrides.MaxSpendCents == nil || *stored.CLIResourceOverrides.MaxSpendCents != 123 {
		t.Fatalf("MaxSpendCents = %v, want 123 preserved", stored.CLIResourceOverrides.MaxSpendCents)
	}
	if stored.CLIResourceOverrides.MaxHourlyRateCents == nil || *stored.CLIResourceOverrides.MaxHourlyRateCents != 250 {
		t.Fatalf("MaxHourlyRateCents = %v, want the concurrent edit's 250 preserved", stored.CLIResourceOverrides.MaxHourlyRateCents)
	}
	if !strings.Contains(applied.flash.Message, "survival floor 39% for this job") {
		t.Fatalf("apply flash = %q", applied.flash.Message)
	}
	if !strings.Contains(applied.flash.Message, "autopilot off") {
		t.Fatalf("apply flash should note the paused autopilot: %q", applied.flash.Message)
	}
}

func TestAcceptSurvivalNotOfferedOutsideNearMiss(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "", "python train.py", "far miss", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	// Ten points short is not a near miss: L does nothing.
	m := survivalAcceptTestModel(t, database, job, map[int64]*blockreason.Structured{
		job.ID: survivalBlockedStructured(0.40, 0.30),
	})
	next, cmd := m.handleAcceptSurvivalKey()
	got, ok := next.(listTUIModel)
	if !ok {
		t.Fatalf("handleAcceptSurvivalKey() returned %T, want listTUIModel", next)
	}
	if cmd != nil || got.survivalAcceptJobID != 0 {
		t.Fatalf("far-miss job armed: cmd %v job %d", cmd != nil, got.survivalAcceptJobID)
	}
}

func TestAcceptSurvivalKeyExcludedFromClickTargets(t *testing.T) {
	if !controlsLineKeyExcludedFromClick(listKeyAcceptSurvival.keys) {
		t.Fatal("L must stay keyboard-only: it changes a policy that spends money")
	}
}

func TestAcceptSurvivalControlsLineTokenOnlyForNearMiss(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "", "python train.py", "near miss", "RTX-2080-Ti")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	detail := map[int64]*blockreason.Structured{job.ID: survivalBlockedStructured(0.40, 0.397)}
	m := survivalAcceptTestModel(t, database, job, detail)
	if line := m.groupedControlsText(false, 200); !strings.Contains(line, "L:accept survival") {
		t.Fatalf("controls line for a near-miss selection missing the token:\n%s", line)
	}
	// A selection without the survival diagnosis offers no token.
	plain := survivalAcceptTestModel(t, database, job, map[int64]*blockreason.Structured{
		job.ID: {Summary: "planner: no offers from providers", Launch: "planner: no offers from providers"},
	})
	if line := plain.groupedControlsText(false, 200); strings.Contains(line, "L:accept survival") {
		t.Fatalf("controls line for a non-near-miss selection carries the token:\n%s", line)
	}
}

func TestAcceptSurvivalBucketHeaderHint(t *testing.T) {
	now := time.Unix(5_000, 0)
	job := &db.Job{
		ID:                 9760,
		Status:             db.StatusQueued,
		Project:            "proj",
		Description:        "j09",
		QueuedAt:           4_000,
		QueueBlockedReason: "planner: 5 offers rejected (best predicted survival 39.7% < 40%)",
	}
	detail := map[int64]*blockreason.Structured{9760: survivalBlockedStructured(0.40, 0.397)}
	opts := groupedStatusRenderOptions{
		now:                 now,
		blockedDetail:       detail,
		interactive:         true,
		nearMissAcceptJobID: 9760,
		nearMissAcceptFloor: 0.39,
	}
	out := groupedRowsText(buildGroupedStatusRowsWithOptions([]*db.Job{job}, 0, opts))
	if !strings.Contains(out, "(L: accept 39%)") {
		t.Fatalf("interactive bucket header missing the accept hint:\n%s", out)
	}

	opts.interactive = false
	out = groupedRowsText(buildGroupedStatusRowsWithOptions([]*db.Job{job}, 0, opts))
	if strings.Contains(out, "(L: accept") {
		t.Fatalf("plain output must not carry the key hint:\n%s", out)
	}

	// A bucket not holding the selected near miss gets no hint.
	opts.interactive = true
	opts.nearMissAcceptJobID = 9753
	out = groupedRowsText(buildGroupedStatusRowsWithOptions([]*db.Job{job}, 0, opts))
	if strings.Contains(out, "(L: accept") {
		t.Fatalf("unrelated bucket carries the accept hint:\n%s", out)
	}
}
