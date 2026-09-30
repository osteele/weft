package dashboard

import (
	"context"
	"fmt"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/osteele/weft/internal/daemonapi"
	"github.com/osteele/weft/internal/daemoncontrol"
)

// A read-only dashboard learns about changes to its session's jobs from the
// daemon's scoped_jobs feed instead of watching jobs.db: the database is
// shared by every session, and waking on each unrelated write multiplied
// idle cost by the number of open dashboards. When the daemon is absent the
// dashboard starts it but never restarts or stops one, since several
// dashboards share it. While the feed is down the status bar says so, and
// the periodic sync tick keeps refreshing slowly.

const (
	scopedFeedConnectTimeout = 3 * time.Second
	scopedFeedLaunchWait     = 5 * time.Second
	scopedFeedMinBackoff     = time.Second
	scopedFeedMaxBackoff     = time.Minute
)

type scopedFeed struct {
	socketPath string
	// ensureDaemon starts a missing daemon. It must never stop or restart
	// a live one.
	ensureDaemon func() error

	sub              *daemonapi.Subscription
	version          string
	unavailableSince time.Time
	lastErr          error
	backoff          time.Duration
}

func newScopedFeed() *scopedFeed {
	paths := daemoncontrol.DefaultPaths()
	return &scopedFeed{
		socketPath: paths.SocketFile,
		ensureDaemon: func() error {
			_, _, err := daemoncontrol.EnsureRunning(paths, scopedFeedLaunchWait)
			return err
		},
	}
}

type scopedFeedConnectedMsg struct{ sub *daemonapi.Subscription }
type scopedFeedFailedMsg struct{ err error }
type scopedFeedEventMsg struct {
	sub   *daemonapi.Subscription
	event daemonapi.Event
}
type scopedFeedRetryMsg struct{}

// connectScopedFeed subscribes, starting the daemon once if the first dial
// fails.
func (m Model) connectScopedFeed() tea.Cmd {
	feed, scope := m.scopedFeed, m.jobScope
	ctx := m.ctx
	if ctx == nil {
		ctx = context.Background()
	}
	return func() tea.Msg {
		dial := func() (*daemonapi.Subscription, error) {
			return daemonapi.DialSubscribeScopedJobs(ctx, feed.socketPath, scope.SubmitterSession, scope.ProjectRoot, scopedFeedConnectTimeout)
		}
		sub, err := dial()
		if err == nil {
			return scopedFeedConnectedMsg{sub: sub}
		}
		if ensureErr := feed.ensureDaemon(); ensureErr != nil {
			return scopedFeedFailedMsg{err: fmt.Errorf("%w; starting daemon: %v", err, ensureErr)}
		}
		sub, err = dial()
		if err != nil {
			return scopedFeedFailedMsg{err: err}
		}
		return scopedFeedConnectedMsg{sub: sub}
	}
}

func waitScopedFeedEvent(sub *daemonapi.Subscription) tea.Cmd {
	return func() tea.Msg {
		event, err := sub.Next()
		if err != nil {
			return scopedFeedFailedMsg{err: fmt.Errorf("daemon feed closed: %w", err)}
		}
		return scopedFeedEventMsg{sub: sub, event: event}
	}
}

func (m Model) handleScopedFeedConnected(msg scopedFeedConnectedMsg) (Model, tea.Cmd) {
	feed := m.scopedFeed
	feed.sub = msg.sub
	feed.unavailableSince = time.Time{}
	feed.lastErr = nil
	feed.backoff = 0
	return m, waitScopedFeedEvent(msg.sub)
}

func (m Model) handleScopedFeedEvent(msg scopedFeedEventMsg) (Model, tea.Cmd) {
	feed := m.scopedFeed
	if msg.sub != feed.sub {
		return m, nil
	}
	if msg.event.Type == daemonapi.EventError {
		return m.handleScopedFeedFailed(scopedFeedFailedMsg{err: fmt.Errorf("daemon feed error: %s", msg.event.Error)})
	}
	next := waitScopedFeedEvent(msg.sub)
	payload := msg.event.ScopedJobs
	if payload == nil || payload.Version == feed.version {
		return m, next
	}
	feed.version = payload.Version
	return m, tea.Batch(next, m.refreshJobs())
}

func (m Model) handleScopedFeedFailed(msg scopedFeedFailedMsg) (Model, tea.Cmd) {
	feed := m.scopedFeed
	if feed.sub != nil {
		_ = feed.sub.Close()
		feed.sub = nil
	}
	if feed.unavailableSince.IsZero() {
		feed.unavailableSince = time.Now()
	}
	feed.lastErr = msg.err
	feed.backoff = min(max(feed.backoff*2, scopedFeedMinBackoff), scopedFeedMaxBackoff)
	return m, tea.Tick(feed.backoff, func(time.Time) tea.Msg { return scopedFeedRetryMsg{} })
}

// scopedFeedStatus is the status-bar note while live updates are down.
func (m Model) scopedFeedStatus() string {
	feed := m.scopedFeed
	if feed == nil || feed.unavailableSince.IsZero() {
		return ""
	}
	return errorStyle.Render(fmt.Sprintf("live updates unavailable since %s; retrying", feed.unavailableSince.Format("15:04:05")))
}

// newScopedFeedFor returns the feed for a read-only, session-scoped
// dashboard, the only kind that uses it.
func newScopedFeedFor(opts ModelOptions) *scopedFeed {
	if !opts.ReadOnly || opts.JobScope == nil {
		return nil
	}
	return newScopedFeed()
}

// startLiveUpdates subscribes a scoped read-only dashboard to the daemon
// feed. A read-only dashboard without a scope has no feed to subscribe to
// and keeps watching the database.
func (m Model) startLiveUpdates() tea.Cmd {
	if m.scopedFeed == nil {
		return m.startDBWatcher()
	}
	return m.connectScopedFeed()
}
