package dashboard

import (
	"strings"
	"testing"
	"time"

	"github.com/charmbracelet/bubbles/spinner"
	tea "github.com/charmbracelet/bubbletea"
	"github.com/osteele/weft/internal/db"
)

type unrelatedMsg struct{}

// TestIdleDashboardStopsSpinnerChain is the wb185 regression: an unconditional
// spinner chain redrew an idle dashboard ten times a second.
func TestIdleDashboardStopsSpinnerChain(t *testing.T) {
	model := Model{width: 120, height: 40, spinner: spinner.New(), spinnerTicking: true}
	next, cmd := model.Update(spinner.TickMsg{ID: model.spinner.ID()})
	if cmd != nil {
		t.Fatal("idle dashboard re-armed the spinner tick")
	}
	if next.(Model).spinnerTicking {
		t.Fatal("spinner chain still marked as ticking after it stopped")
	}
}

func TestLoadingStateStartsSpinnerChain(t *testing.T) {
	model := Model{width: 120, height: 40, spinner: spinner.New(), logLoading: true}
	next, cmd := model.Update(unrelatedMsg{})
	if cmd == nil {
		t.Fatal("a visible loading spinner did not start its tick chain")
	}
	updated := next.(Model)
	if !updated.spinnerTicking {
		t.Fatal("spinner chain not marked as ticking")
	}

	// While the spinner is visible, each tick schedules the next one.
	_, cmd = updated.Update(spinner.TickMsg{ID: updated.spinner.ID()})
	if cmd == nil {
		t.Fatal("visible spinner stopped ticking")
	}

	// A second message while the chain runs must not start another chain.
	_, cmd = updated.Update(unrelatedMsg{})
	if cmd != nil {
		t.Fatal("a running spinner chain was started a second time")
	}
}

// TestStatusBarUsesCachedDaemonStatus: reading daemon status spawns `ps`, so
// the status bar renders the cached line instead of reading status per frame.
func TestStatusBarUsesCachedDaemonStatus(t *testing.T) {
	model := Model{width: 200, height: 40, daemonStatusLine: "cached-daemon-line"}
	if bar := model.renderStatusBar(); !strings.Contains(bar, "cached-daemon-line") {
		t.Fatalf("status bar does not show the cached daemon status: %q", bar)
	}
	if bar := model.renderHostsStatusBar(); !strings.Contains(bar, "cached-daemon-line") {
		t.Fatalf("hosts status bar does not show the cached daemon status: %q", bar)
	}
}

func TestDaemonStatusRefreshAfterRestartDoesNotStartSecondChain(t *testing.T) {
	model := Model{width: 120, height: 40}
	next, cmd := model.Update(daemonStatusTickMsg{line: "x", rearm: false})
	if cmd != nil {
		t.Fatal("an out-of-band daemon status refresh scheduled another tick")
	}
	if next.(Model).daemonStatusLine != "x" {
		t.Fatal("daemon status line not updated")
	}
	if _, cmd := model.Update(daemonStatusTickMsg{line: "y", rearm: true}); cmd == nil {
		t.Fatal("the periodic daemon status chain did not re-arm")
	}
}

var _ tea.Msg = unrelatedMsg{}

// TestReadOnlyInitSchedulesDaemonStatus: the Hosts view is reachable from a
// read-only dashboard and renders the cached daemon status, so read-only Init
// must schedule the paced status refresh too.
func TestReadOnlyInitSchedulesDaemonStatus(t *testing.T) {
	model := Model{readOnly: true, width: 120, height: 40, database: db.SetupTestDB(t)}
	batch, ok := model.Init()().(tea.BatchMsg)
	if !ok {
		t.Fatal("read-only Init did not return a batch")
	}
	msgs := make(chan tea.Msg, len(batch))
	for _, cmd := range batch {
		if cmd == nil {
			continue
		}
		go func(cmd tea.Cmd) { msgs <- cmd() }(cmd)
	}
	deadline := time.After(2 * time.Second)
	for {
		select {
		case msg := <-msgs:
			if _, ok := msg.(daemonStatusTickMsg); ok {
				return
			}
		case <-deadline:
			t.Fatal("read-only Init scheduled no daemon status refresh")
		}
	}
}
