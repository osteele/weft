package dashboard

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	tea "github.com/charmbracelet/bubbletea"
	"github.com/osteele/weft/internal/daemonapi"
	"github.com/osteele/weft/internal/db"
)

func scopedFeedTestModel(t *testing.T, socketPath string, ensure func() error) Model {
	t.Helper()
	database := db.SetupTestDB(t)
	const session, root = "session-a", "/projects/weft"
	jobID, err := db.RecordQueued(database, "studio", root, "echo scoped", "scoped")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobSubmitterSession(database, jobID, session); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET project_root = ? WHERE id = ?`, root, jobID); err != nil {
		t.Fatal(err)
	}
	model := NewModelWithOptions(database, ModelOptions{ReadOnly: true, JobScope: &JobScope{SubmitterSession: session, ProjectRoot: root}, SyncActiveInterval: time.Millisecond, SyncIdleInterval: time.Millisecond})
	model.width, model.height = 200, 40
	model.scopedFeed = &scopedFeed{socketPath: socketPath, ensureDaemon: ensure}
	t.Cleanup(model.cancel)
	return model
}

func messagesOf(cmd tea.Cmd) []tea.Msg {
	if cmd == nil {
		return nil
	}
	msg := cmd()
	batch, ok := msg.(tea.BatchMsg)
	if !ok {
		return []tea.Msg{msg}
	}
	var out []tea.Msg
	for _, child := range batch {
		out = append(out, messagesOf(child)...)
	}
	return out
}

func TestReadOnlyDashboardRefreshesOnlyWhenScopeVersionChanges(t *testing.T) {
	socketPath := fmt.Sprintf("/tmp/weft-dash-%d-%d.sock", os.Getpid(), time.Now().UnixNano())
	t.Cleanup(func() { _ = os.Remove(socketPath) })
	model := scopedFeedTestModel(t, socketPath, func() error {
		t.Fatal("dashboard tried to start a daemon that is already running")
		return nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	server, err := daemonapi.StartServer(ctx, model.database, socketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	connected, ok := model.connectScopedFeed()().(scopedFeedConnectedMsg)
	if !ok {
		t.Fatal("dashboard did not connect to a running daemon")
	}
	next, wait := model.Update(connected)
	model = next.(Model)
	first, ok := wait().(scopedFeedEventMsg)
	if !ok || first.event.ScopedJobs == nil {
		t.Fatalf("first feed message = %#v, want a scoped_jobs snapshot", first)
	}

	// Closing the subscription makes the follow-up read fail at once, so the
	// commands a handler returns can be run without blocking.
	_ = connected.sub.Close()
	next, cmd := model.Update(first)
	model = next.(Model)
	for _, msg := range messagesOf(cmd) {
		if _, ok := msg.(jobsRefreshedMsg); ok {
			next, _ := model.Update(msg)
			model = next.(Model)
		}
	}
	if len(model.jobs) != 1 || model.jobs[0].Status != db.StatusQueued {
		t.Fatalf("new scope version did not load queued job: %+v", model.jobs)
	}
	if err := db.SetRequestedStatus(model.database, model.jobs[0].ID, db.StatusDraft); err != nil {
		t.Fatal(err)
	}
	next, cmd = model.Update(first)
	model = next.(Model)
	for _, msg := range messagesOf(cmd) {
		if _, ok := msg.(jobsRefreshedMsg); ok {
			next, _ := model.Update(msg)
			model = next.(Model)
		}
	}
	if len(model.jobs) != 1 || model.jobs[0].Status != db.StatusQueued {
		t.Fatalf("unchanged version refreshed local state: %+v", model.jobs)
	}
}

func TestReadOnlyDashboardStartsMissingDaemonOnceThenBacksOff(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "absent.sock")
	ensures := 0
	model := scopedFeedTestModel(t, socketPath, func() error {
		ensures++
		return nil
	})

	failed, ok := model.connectScopedFeed()().(scopedFeedFailedMsg)
	if !ok {
		t.Fatal("connecting to an absent daemon did not fail")
	}
	if ensures != 1 {
		t.Fatalf("daemon start attempted %d times per connect, want 1", ensures)
	}

	var backoffs []time.Duration
	for range 8 {
		next, cmd := model.Update(failed)
		model = next.(Model)
		if cmd == nil {
			t.Fatal("a failed feed scheduled no retry")
		}
		backoffs = append(backoffs, model.scopedFeed.backoff)
	}
	want := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second, 8 * time.Second, 16 * time.Second, 32 * time.Second, time.Minute, time.Minute}
	for i := range want {
		if backoffs[i] != want[i] {
			t.Fatalf("retry backoffs = %v, want %v", backoffs, want)
		}
	}
	if bar := model.renderStatusBar(); !strings.Contains(bar, "live updates unavailable since") {
		t.Fatalf("status bar does not report the lost feed: %q", bar)
	}

	// Reconnecting clears the indicator and resets the backoff.
	next, _ := model.Update(scopedFeedConnectedMsg{sub: nil})
	model = next.(Model)
	if model.scopedFeedStatus() != "" || model.scopedFeed.backoff != 0 {
		t.Fatalf("reconnect left status %q, backoff %v", model.scopedFeedStatus(), model.scopedFeed.backoff)
	}
}

func TestReadOnlyDashboardTicksUseScopedFeedOrFallback(t *testing.T) {
	for _, mode := range []string{"connected", "disconnected", "unscoped"} {
		t.Run(mode, func(t *testing.T) {
			socket := fmt.Sprintf("/tmp/weft-tick-%d-%d.sock", os.Getpid(), time.Now().UnixNano())
			t.Cleanup(func() { _ = os.Remove(socket) })
			model := scopedFeedTestModel(t, socket, func() error { return nil })
			if mode == "unscoped" {
				model.jobScope = nil
				model.scopedFeed = nil
			}
			for _, msg := range messagesOf(model.refreshJobs()) {
				if _, ok := msg.(jobsRefreshedMsg); ok {
					next, _ := model.Update(msg)
					model = next.(Model)
				}
			}
			if len(model.jobs) != 1 || model.jobs[0].Status != db.StatusQueued {
				t.Fatalf("initial state=%+v", model.jobs)
			}
			if mode == "connected" {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				server, err := daemonapi.StartServer(ctx, model.database, socket)
				if err != nil {
					t.Fatal(err)
				}
				defer server.Close()
				connected, ok := model.connectScopedFeed()().(scopedFeedConnectedMsg)
				if !ok {
					t.Fatal("feed did not connect")
				}
				defer connected.sub.Close()
				next, _ := model.Update(connected)
				model = next.(Model)
			}
			if err := db.SetRequestedStatus(model.database, model.jobs[0].ID, db.StatusDraft); err != nil {
				t.Fatal(err)
			}
			next, cmd := model.Update(tickMsg(time.Now()))
			model = next.(Model)
			for _, msg := range messagesOf(cmd) {
				if _, ok := msg.(jobsRefreshedMsg); ok {
					next, _ := model.Update(msg)
					model = next.(Model)
				}
			}
			want := db.StatusDraft
			if mode == "connected" {
				want = db.StatusQueued
			}
			if len(model.jobs) != 1 || model.jobs[0].Status != want {
				t.Fatalf("tick state=%+v, want %s", model.jobs, want)
			}
		})
	}
}
