package terminal

import (
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/charmbracelet/lipgloss"
	"github.com/charmbracelet/x/ansi"
	"github.com/osteele/weft/internal/db"
)

// wrapTestModel returns a grouped-by-status model with a selected queued job
// whose "Job:" footer line exceeds narrowWidth once the diagnose hint is
// appended.
func wrapTestModel() listTUIModel {
	longReason := "planner: provider offer fetch unavailable: cached offer snapshot missing; market unknown; Weft will retry shortly"
	m := listTUIModel{
		groupedByStatus: true,
		width:           50,
		height:          30,
		jobs: []*db.Job{{
			ID:                 7701,
			Status:             db.StatusQueued,
			Project:            "demo",
			Description:        "blocked job",
			QueueBlockedReason: longReason,
			CreatedAt:          time.Now().Unix() - 300,
		}},
	}
	m.rebuildGroupedRows()
	return m
}

func TestSelectedDetailPlanLinesWrapsJobLine(t *testing.T) {
	m := wrapTestModel()
	const width = 50

	lines := m.selectedDetailPlanLines(width)
	if len(lines) < 2 {
		t.Fatalf("expected the long Job: line to wrap, got %d lines", len(lines))
	}
	first, second := lines[0], lines[1]
	if !strings.HasPrefix(first.text, "Job: ") {
		t.Fatalf("first line = %q, want Job: detail", first.text)
	}
	if !strings.HasPrefix(second.text, "  ") {
		t.Fatalf("continuation line = %q, want two-space indent", second.text)
	}
	if first.target.kind != targetDiagnose || second.target.kind != targetDiagnose {
		t.Fatalf("both wrapped lines must carry the diagnose target, got %+v / %+v", first.target, second.target)
	}
	if strings.Contains(second.text, "z:diagnose") {
		t.Fatalf("continuation must not repeat the hint, got %q", second.text)
	}
	if lipgloss.Width(first.text) > width || lipgloss.Width(second.text) > width {
		t.Fatalf("wrapped lines exceed width %d: %q / %q", width, first.text, second.text)
	}
	// The blocker reason must survive onto the second line; the second line
	// is where truncation happens, so only its tail may be cut.
	if !strings.Contains(first.text+second.text, "planner: provider offer fetch") {
		t.Fatalf("blocker reason lost in wrap: %q / %q", first.text, second.text)
	}
	if lipgloss.Width(first.text)+lipgloss.Width(second.text) <= width {
		t.Fatalf("wrap should use the second line's space: %q / %q", first.text, second.text)
	}

	// The layout must reserve the wrapped line: it sees the same count the
	// plan renders.
	layout := m.buildGroupedViewLayout(m.groupedRows, m.jobs)
	if len(layout.selectedDetails) != len(lines) {
		t.Fatalf("layout reserved %d detail lines, want %d", len(layout.selectedDetails), len(lines))
	}
}

func TestSelectedDetailPlanLinesNoWrapWhenItFits(t *testing.T) {
	m := wrapTestModel()
	lines := m.selectedDetailPlanLines(400)
	for _, line := range lines {
		if strings.HasPrefix(line.text, "  ") {
			t.Fatalf("no continuation expected at wide width, got %q", line.text)
		}
	}
}

func TestHandleAutoRunRateInputKeyRoutesStatusToFlash(t *testing.T) {
	m := listTUIModel{
		groupedByStatus:        true,
		database:               setupBudgetTest(t),
		ctx:                    t.Context(),
		autoRunRateInputActive: true,
		autoRunRateInputPhase:  autoBudgetPhaseEditHourly,
		autoRunRateInputValue:  "3.50",
	}
	next, cmd := m.handleAutoRunRateInputKey(tea.KeyMsg{Type: tea.KeyEnter})
	if cmd == nil {
		t.Fatal("save should schedule the flash expiry command")
	}
	got := next.(listTUIModel)
	if got.statusMessage != "" {
		t.Fatalf("statusMessage = %q, want empty — a completed budget edit flashes, not sticks", got.statusMessage)
	}
	if got.flash.Message != "Hourly target set to $3.50/hr" {
		t.Fatalf("flash message = %q, want the budget status text", got.flash.Message)
	}
	if got.flash.IsError {
		t.Fatal("a successful save must not flash as an error")
	}
}

func TestGroupedControlsTextFitsWidthAndKeepsHelp(t *testing.T) {
	m := wrapTestModel()
	m.width = 96
	line := m.groupedControlsText(true, m.width)

	if !strings.HasSuffix(line, "?:help") {
		t.Fatalf("controls line must always end with ?:help, got %q", line)
	}
	if strings.Contains(line, "…") {
		t.Fatalf("controls line must drop tokens whole, never truncate: %q", line)
	}
	if lipgloss.Width(line) > m.width {
		t.Fatalf("controls line width = %d, want <= %d: %q", lipgloss.Width(line), m.width, line)
	}
	// At 96 columns the priority tokens up to r:refresh fit; q:quit needs
	// 102 and is dropped whole.
	priority := []string{"A:autopilot (on)", "z:diagnose", "a:attempts", "x:kill/cancel", "p:toggle processed", "r:refresh"}
	last := -1
	for _, token := range priority {
		x := strings.Index(line, token)
		if x < 0 {
			t.Fatalf("controls line missing priority token %q: %q", token, line)
		}
		if x <= last {
			t.Fatalf("priority token %q out of order: %q", token, line)
		}
		last = x
	}

	// A wide terminal keeps the full priority order, /:project filter and
	// r:refresh included.
	wide := m.groupedControlsText(true, 400)
	for _, token := range []string{"A:autopilot (on)", "z:diagnose", "a:attempts", "x:kill/cancel", "p:toggle processed", "/:project filter", "r:refresh", "q:quit", "u:unplace", "?:help"} {
		if !strings.Contains(wide, token) {
			t.Fatalf("wide controls line missing %q: %q", token, wide)
		}
	}

	// Narrow terminals still get help, alone if nothing else fits.
	narrow := m.groupedControlsText(true, 10)
	if narrow != "?:help" {
		t.Fatalf("narrow controls line = %q, want bare ?:help", narrow)
	}
}

func TestGroupedFooterUsesRuleSeparator(t *testing.T) {
	m := wrapTestModel()
	m.width = 72
	plan := m.buildGroupedScreenPlan()
	found := false
	for _, line := range plan.Lines {
		plain := ansi.Strip(line.Text)
		if strings.HasPrefix(plain, "─") {
			found = true
			if lipgloss.Width(plain) != m.width {
				t.Fatalf("rule width = %d, want %d", lipgloss.Width(plain), m.width)
			}
			continue
		}
		if found && strings.TrimSpace(plain) != "" {
			// The rule sits immediately above the footer block.
			return
		}
	}
	t.Fatal("grouped plan has no footer rule line")
}

func TestFlatFooterUsesRuleSeparator(t *testing.T) {
	m := listTUIModel{
		width:  72,
		height: 24,
		jobs:   []*db.Job{{ID: 8801, Status: db.StatusRunning, Description: "running"}},
	}
	plan := m.buildFlatScreenPlan()
	for _, line := range plan.Lines {
		plain := ansi.Strip(line.Text)
		if strings.HasPrefix(plain, "─") {
			if lipgloss.Width(plain) != m.width {
				t.Fatalf("rule width = %d, want %d", lipgloss.Width(plain), m.width)
			}
			return
		}
	}
	t.Fatal("flat plan has no footer rule line")
}

func TestGroupedStatusInteractiveColoring(t *testing.T) {
	useTrueColorProfile(t)

	header := groupedStatusRow{isHeader: true, section: "running", text: "Running (1)"}
	got := colorGroupedStatusInteractiveRow(header, header.text)
	want := lipgloss.NewStyle().Bold(true).Foreground(tuiRunningColor).Render(header.text)
	if got != want {
		t.Fatalf("running header = %q, want %q", got, want)
	}

	for section, color := range map[string]lipgloss.Color{
		"completions":     tuiRunningColor,
		"paused":          tuiWarnColor,
		"unresolved":      tuiWarnColor,
		"killed_canceled": tuiCompletedColor,
		// Red is for alerts and a failed job is routine; work awaiting
		// placement is progressing. These headers are bold only.
		"failures":  "",
		"unplaced":  "",
		"queued":    "",
		"placing":   "",
		"launching": "",
	} {
		row := groupedStatusRow{isHeader: true, section: section, text: section}
		got := colorGroupedStatusInteractiveRow(row, row.text)
		wantStyle := lipgloss.NewStyle().Bold(true)
		if color != "" {
			wantStyle = wantStyle.Foreground(color)
		}
		want := wantStyle.Render(row.text)
		if got != want {
			t.Fatalf("section %q header = %q, want %q", section, got, want)
		}
		if ansi.Strip(got) != row.text {
			t.Fatalf("section %q header changed the text: %q", section, got)
		}
	}

	// Unknown sections get bold only.
	other := groupedStatusRow{isHeader: true, section: "failed_instances", text: "Recent failed instances"}
	got = colorGroupedStatusInteractiveRow(other, other.text)
	want = lipgloss.NewStyle().Bold(true).Render(other.text)
	if got != want {
		t.Fatalf("unmapped header = %q, want bold-only %q", got, want)
	}

	// Blocked/waiting bucket headers get the warning color, not bold.
	bucket := groupedStatusRow{isBlocked: true, wrap: true, section: "unplaced", text: "  blocked: no offers — 2 jobs"}
	got = colorGroupedStatusInteractiveRow(bucket, bucket.text)
	want = tuiWarnStyle.Render(bucket.text)
	if got != want {
		t.Fatalf("bucket header = %q, want %q", got, want)
	}
	// A waiting bucket is expected progress, not a warning.
	waitingBucket := groupedStatusRow{isBlocked: true, wrap: true, waiting: true, section: "unplaced", text: "  waiting: source sync — 1 job"}
	if got := colorGroupedStatusInteractiveRow(waitingBucket, waitingBucket.text); got != waitingBucket.text {
		t.Fatalf("waiting bucket header = %q, want uncolored", got)
	}

	// Job rows keep descriptions uncolored; only the project column is faint.
	rows := appendGroupedStatusJobRow(nil, &db.Job{
		ID:          8802,
		Status:      db.StatusRunning,
		Project:     "alpha",
		Description: "train model",
	}, groupedStatusSection{title: "Running", key: "running"}, 5, 80, nil, nil, nil, nil, time.Now(), "", groupedStatusLaunchingETA{}, "", "", nil)
	if len(rows) != 1 {
		t.Fatalf("job rows = %d, want 1", len(rows))
	}
	row := rows[0]
	if !strings.Contains(row.text, "\x1b[2m") {
		t.Fatalf("project column should render faint, got %q", row.text)
	}
	desc := row.text[strings.Index(row.text, "train model"):]
	if strings.Contains(desc, "\x1b[") {
		t.Fatalf("description must stay uncolored, got %q", desc)
	}

	// In the Failed section the status word appears only for exceptions, and
	// renders bold; an ordinary failed row carries no word to style.
	exitRows := appendGroupedStatusJobRow(nil, &db.Job{
		ID:          8803,
		Status:      db.StatusCompleted,
		ExitCode:    testIntPtr(2),
		Project:     "alpha",
		Description: "nonzero exit",
	}, groupedStatusSection{title: "Failed", key: "failures"}, 5, 80, nil, nil, nil, nil, time.Now(), "", groupedStatusLaunchingETA{}, "", "", nil)
	if want := groupedExceptionStyle.Render("completed (exit 2)"); !strings.Contains(exitRows[0].text, want) {
		t.Fatalf("failed-section exception word should render bold, got %q", exitRows[0].text)
	}
	if strings.Contains(exitRows[0].text, tuiFailedStyle.Render("completed (exit 2)")) {
		t.Fatalf("failed-section exception word must not be red, got %q", exitRows[0].text)
	}
	killedRows := appendGroupedStatusJobRow(nil, &db.Job{
		ID:          8804,
		Status:      db.StatusKilled,
		Project:     "alpha",
		Description: "mixed section",
	}, groupedStatusSection{title: "Killed/Canceled", key: "killed_canceled"}, 5, 80, nil, nil, nil, nil, time.Now(), "", groupedStatusLaunchingETA{}, "", "", nil)
	if strings.Contains(killedRows[0].text, tuiFailedStyle.Render("killed")) {
		t.Fatalf("killed/canceled status words stay uncolored, got %q", killedRows[0].text)
	}

	// The selected-row highlight still strips inner styling and spans the row.
	highlighted := renderSelectedRow(row.text, 80)
	if strings.Contains(highlighted, "\x1b[2m") {
		t.Fatalf("selected row must strip inner faint styling, got %q", highlighted)
	}
	if !strings.HasPrefix(highlighted, "\x1b[7m") {
		t.Fatalf("selected row must be reversed, got %q", highlighted)
	}
}
