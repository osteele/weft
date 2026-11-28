package daemonapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/osteele/weft/internal/app/dbwatch"
	"github.com/osteele/weft/internal/db"
)

// ResourceScopedJobs streams a change signal for the jobs one agent session
// submitted from one project root. It carries no job rows: a client that
// reads the database itself (the read-only dashboard) re-reads when the
// version changes, instead of watching the database file and reacting to
// every unrelated write.
const ResourceScopedJobs = "scoped_jobs"

// scopedJobsBackstopInterval bounds how long a missed file-change event can
// hide a scope change: each subscription re-checks on this interval
// regardless of events.
const scopedJobsBackstopInterval = 30 * time.Second

const scopedJobsCheckInterval = time.Second
const scopedJobsCheckTimeout = 5 * time.Second

// ScopedJobsPayload is the scoped_jobs snapshot body.
type ScopedJobsPayload struct {
	// Version is opaque and changes when any column of any scoped job's
	// job_status row changes, or when a job enters or leaves the scope.
	Version string `json:"version"`
	// JobIDs lists the scoped jobs in ascending order.
	JobIDs []int64 `json:"job_ids"`
	// ObservedAt is when the check that produced Version ran. A heartbeat
	// re-emits the last payload unchanged, including this time.
	ObservedAt time.Time `json:"observed_at"`
}

// changeBroadcaster fans one database change signal out to every waiting
// subscription. Waiters take the current channel and are woken by closing
// it; notify replaces it for the next round.
type changeBroadcaster struct {
	mu sync.Mutex
	ch chan struct{}
}

func newChangeBroadcaster() *changeBroadcaster {
	return &changeBroadcaster{ch: make(chan struct{})}
}

func (b *changeBroadcaster) current() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.ch
}

func (b *changeBroadcaster) notify() {
	b.mu.Lock()
	defer b.mu.Unlock()
	close(b.ch)
	b.ch = make(chan struct{})
}

// startDatabaseChangeFeed wakes subscribers on each coarse jobs-DB change.
// One watcher serves every subscription; without it subscribers still see
// changes through their backstop re-check. The watcher opens before this
// returns, so the server's standing goroutines exist once the server does.
func (b *changeBroadcaster) startDatabaseChangeFeed(ctx context.Context) {
	source, err := dbwatch.OpenChangeSource()
	if err != nil {
		slog.Warn("scoped_jobs DB watch unavailable; subscribers rely on the backstop re-check",
			"component", "daemonapi", "error", err, "backstop", scopedJobsBackstopInterval)
		return
	}
	if source == nil {
		return
	}
	go b.feed(ctx, source)
}

func (b *changeBroadcaster) feed(ctx context.Context, source *dbwatch.Source) {
	defer source.Close()
	for {
		changed, err := source.Wait(ctx, 0)
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.Warn("scoped_jobs DB watch failed; subscribers rely on the backstop re-check",
				"component", "daemonapi", "error", err, "backstop", scopedJobsBackstopInterval)
			return
		}
		if changed {
			b.notify()
		}
	}
}

func subscribeScopedJobs(parent context.Context, database *sql.DB, encoder *json.Encoder, id string, sub SubscriptionRequest, changes *changeBroadcaster, heartbeat time.Duration) {
	if database == nil {
		_ = encoder.Encode(Event{Type: EventError, Resource: sub.Resource, SubscriptionID: id,
			Error: "scoped jobs database unavailable"})
		return
	}
	if sub.SubmitterSession == "" || sub.ProjectRoot == "" {
		_ = encoder.Encode(Event{Type: EventError, Resource: sub.Resource, SubscriptionID: id,
			Error: "scoped_jobs subscription requires submitter_session and project_root"})
		return
	}
	ctx := parent
	cancel := func() {}
	if sub.TimeoutSeconds > 0 {
		ctx, cancel = context.WithTimeout(parent, time.Duration(sub.TimeoutSeconds)*time.Second)
	}
	defer cancel()

	fingerprinter, err := db.NewScopedJobsFingerprinter(database)
	if err != nil {
		_ = encoder.Encode(Event{Type: EventError, Resource: sub.Resource, SubscriptionID: id, Error: err.Error()})
		return
	}
	defer fingerprinter.Close()

	backstop := time.NewTicker(scopedJobsBackstopInterval)
	defer backstop.Stop()
	heartbeatTicker := time.NewTicker(heartbeat)
	defer heartbeatTicker.Stop()
	checkTicker := time.NewTicker(scopedJobsCheckInterval)
	defer checkTicker.Stop()

	var last *ScopedJobsPayload
	emit := func(payload *ScopedJobsPayload) bool {
		if err := encoder.Encode(Event{
			Type:           EventSubscriptionSnapshot,
			APIVersion:     1,
			Resource:       sub.Resource,
			SubscriptionID: id,
			ScopedJobs:     payload,
		}); err != nil {
			return false
		}
		heartbeatTicker.Reset(heartbeat)
		return true
	}
	// check emits when the version moved (or on the first check) and reports
	// whether the subscription should continue.
	check := func() bool {
		if last != nil {
			select {
			case <-ctx.Done():
				return false
			case <-checkTicker.C:
			}
		}
		checkCtx, checkCancel := context.WithTimeout(ctx, scopedJobsCheckTimeout)
		defer checkCancel()
		version, ids, err := fingerprinter.Fingerprint(checkCtx, sub.SubmitterSession, sub.ProjectRoot)
		if err != nil {
			if ctx.Err() == nil {
				_ = encoder.Encode(Event{Type: EventError, Resource: sub.Resource, SubscriptionID: id,
					Error: fmt.Sprintf("check scoped jobs: %v", err)})
			}
			return false
		}
		if last != nil && last.Version == version {
			return true
		}
		last = &ScopedJobsPayload{Version: version, JobIDs: slices.Clip(ids), ObservedAt: time.Now().UTC()}
		return emit(last)
	}

	// Take the change channel before each check, so a change that lands
	// while a check runs wakes the next wait instead of being missed.
	changed := changes.current()
	if !check() {
		return
	}
	for {
		select {
		case <-ctx.Done():
			return
		case <-changed:
			changed = changes.current()
			if !check() {
				return
			}
		case <-backstop.C:
			changed = changes.current()
			if !check() {
				return
			}
		case <-heartbeatTicker.C:
			if !emit(last) {
				return
			}
		}
	}
}
