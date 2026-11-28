package daemonapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func recordScopedTestJob(t *testing.T, database *sql.DB, session, root string) int64 {
	t.Helper()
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
	return jobID
}

// scopedEventStream runs subscribeScopedJobs against a pipe and delivers
// its events on a channel.
func scopedEventStream(t *testing.T, database *sql.DB, sub SubscriptionRequest, changes *changeBroadcaster, heartbeat time.Duration) <-chan Event {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	reader, writer := io.Pipe()
	events := make(chan Event, 16)
	go func() {
		defer writer.Close()
		subscribeScopedJobs(ctx, database, json.NewEncoder(writer), "test", sub, changes, heartbeat)
	}()
	go func() {
		decoder := json.NewDecoder(reader)
		for {
			var event Event
			if err := decoder.Decode(&event); err != nil {
				close(events)
				return
			}
			events <- event
		}
	}()
	t.Cleanup(func() {
		cancel()
		_ = reader.Close()
	})
	return events
}

func nextScopedEvent(t *testing.T, events <-chan Event, within time.Duration) Event {
	t.Helper()
	select {
	case event, ok := <-events:
		if !ok {
			t.Fatal("scoped_jobs stream ended")
		}
		return event
	case <-time.After(within):
		t.Fatalf("no scoped_jobs event within %v", within)
		return Event{}
	}
}

func expectNoScopedEvent(t *testing.T, events <-chan Event, within time.Duration) {
	t.Helper()
	select {
	case event := <-events:
		t.Fatalf("unexpected scoped_jobs event: %+v", event)
	case <-time.After(within):
	}
}

func TestScopedJobsEmitsOnlyForChangesInScope(t *testing.T) {
	database := db.SetupTestDB(t)
	const session, root = "session-a", "/projects/weft"
	mine := recordScopedTestJob(t, database, session, root)
	theirs := recordScopedTestJob(t, database, "session-b", root)
	changes := newChangeBroadcaster()
	events := scopedEventStream(t, database, SubscriptionRequest{
		Resource: ResourceScopedJobs, SubmitterSession: session, ProjectRoot: root,
	}, changes, time.Hour)

	initial := nextScopedEvent(t, events, 5*time.Second)
	if initial.Type != EventSubscriptionSnapshot || initial.ScopedJobs == nil ||
		!slices.Equal(initial.ScopedJobs.JobIDs, []int64{mine}) || initial.ScopedJobs.Version == "" {
		t.Fatalf("initial event = %+v, want a snapshot of job %d", initial, mine)
	}

	// A write outside the scope wakes the subscription but emits nothing.
	if err := db.UpdateAttemptRunning(database, theirs); err != nil {
		t.Fatal(err)
	}
	changes.notify()
	expectNoScopedEvent(t, events, 300*time.Millisecond)

	// A write inside the scope emits a new version.
	if err := db.UpdateAttemptRunning(database, mine); err != nil {
		t.Fatal(err)
	}
	changes.notify()
	changed := nextScopedEvent(t, events, 5*time.Second)
	if changed.ScopedJobs == nil || changed.ScopedJobs.Version == initial.ScopedJobs.Version {
		t.Fatalf("in-scope change event = %+v, want a new version", changed)
	}
}

// TestScopedJobsHeartbeatReemitsUnchanged: like activity, a heartbeat proves
// liveness and must not refresh ObservedAt, which tells clients how old the
// observation is.
func TestScopedJobsHeartbeatReemitsUnchanged(t *testing.T) {
	database := db.SetupTestDB(t)
	const session, root = "session-a", "/projects/weft"
	recordScopedTestJob(t, database, session, root)
	events := scopedEventStream(t, database, SubscriptionRequest{
		Resource: ResourceScopedJobs, SubmitterSession: session, ProjectRoot: root,
	}, newChangeBroadcaster(), 150*time.Millisecond)

	initial := nextScopedEvent(t, events, 5*time.Second)
	beat := nextScopedEvent(t, events, 2*time.Second)
	if beat.ScopedJobs == nil || beat.ScopedJobs.Version != initial.ScopedJobs.Version ||
		!beat.ScopedJobs.ObservedAt.Equal(initial.ScopedJobs.ObservedAt) {
		t.Fatalf("heartbeat = %+v, want the initial payload unchanged %+v", beat.ScopedJobs, initial.ScopedJobs)
	}
}

func TestScopedJobsOverDaemonSocket(t *testing.T) {
	database := db.SetupTestDB(t)
	const session, root = "session-a", "/projects/weft"
	mine := recordScopedTestJob(t, database, session, root)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	socketPath := fmt.Sprintf("/tmp/weft-daemonapi-%d-%d.sock", os.Getpid(), time.Now().UnixNano())
	t.Cleanup(func() { _ = os.Remove(socketPath) })
	server, err := StartServer(ctx, database, socketPath)
	if err != nil {
		t.Fatalf("StartServer: %v", err)
	}
	defer server.Close()

	sub, err := DialSubscribeScopedJobs(ctx, socketPath, session, root, 5*time.Second)
	if err != nil {
		t.Fatalf("DialSubscribeScopedJobs: %v", err)
	}
	defer sub.Close()
	if sub.Ready.Resource != ResourceScopedJobs {
		t.Fatalf("ready = %+v", sub.Ready)
	}
	event, err := sub.Next()
	if err != nil {
		t.Fatal(err)
	}
	if event.ScopedJobs == nil || !slices.Equal(event.ScopedJobs.JobIDs, []int64{mine}) {
		t.Fatalf("first event = %+v, want job %d", event, mine)
	}

	missing, err := DialSubscribe(ctx, socketPath, SubscriptionRequest{Resource: ResourceScopedJobs, Follow: true}, 5*time.Second)
	if err != nil {
		t.Fatalf("dial without scope: %v", err)
	}
	defer missing.Close()
	rejected, err := missing.Next()
	if err != nil {
		t.Fatal(err)
	}
	if rejected.Type != EventError {
		t.Fatalf("scope-less subscription got %+v, want an error", rejected)
	}
}
