package dashboard

import (
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/osteele/weft/internal/daemoncontrol"
)

func (m *Model) ensureCurrentDaemonForTick() tea.Cmd {
	if m.daemonRestartInProgress {
		return nil
	}
	status, err := daemoncontrol.CurrentStatus(daemoncontrol.DefaultPaths())
	if err != nil || !status.ActiveBinaryStale {
		return nil
	}
	m.daemonRestartInProgress = true
	return func() tea.Msg {
		status, action, err := daemoncontrol.EnsureCurrent(daemoncontrol.DefaultPaths(), 2*time.Second)
		return daemonRestartedMsg{pid: status.PID, action: action, err: err}
	}
}

// daemonStatusRefreshInterval paces the status-bar daemon check. Reading
// daemon status spawns `ps`, so it runs on this timer rather than per frame.
const daemonStatusRefreshInterval = 15 * time.Second

// daemonStatusTickMsg carries a freshly rendered status-bar line. rearm is
// set only on the periodic chain, so an out-of-band refresh (after a
// restart) cannot start a second chain.
type daemonStatusTickMsg struct {
	line  string
	rearm bool
}

func readDaemonStatusLine() string {
	status, err := daemoncontrol.CurrentStatus(daemoncontrol.DefaultPaths())
	return renderDashboardDaemonStatus(status, err)
}

// refreshDaemonStatus reads daemon status off the UI goroutine. With rearm,
// the result also schedules the next periodic read.
func (m Model) refreshDaemonStatus(rearm bool) tea.Cmd {
	return func() tea.Msg {
		return daemonStatusTickMsg{line: readDaemonStatusLine(), rearm: rearm}
	}
}

func (m Model) startDaemonStatusTicker() tea.Cmd {
	return tea.Tick(throttledInterval(daemonStatusRefreshInterval, m.focused), func(time.Time) tea.Msg {
		return daemonStatusTickMsg{line: readDaemonStatusLine(), rearm: true}
	})
}
