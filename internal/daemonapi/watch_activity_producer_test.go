package daemonapi

import (
	"context"
	"database/sql"
	"encoding/json"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// seedProducerConsumerForActivity seeds a rental producer (wj100, running,
// declared via jobs.produces) and an unplaced queued consumer (wj101) whose
// --needs point at the producer and whose persisted placement reason names
// the wait. The persisted placement reason is what makes blockreason.Resolve
// report the consumer as blocked, which is the branch that runs
// queueblock.TraceWaitingOnProducer → db.ResolveArtifactProducer during the
// real narrate snapshot build.
func seedProducerConsumerForActivity(t *testing.T, database *sql.DB) {
	t.Helper()
	now := time.Now().Unix()
	if err := db.RecordQueuedWithGPUAndID(database, 100, "", "/tmp/p", "python produce.py", "producer", ""); err != nil {
		t.Fatalf("seed producer: %v", err)
	}
	if _, err := database.Exec(
		`INSERT OR IGNORE INTO launches (id, status, provider, created_at) VALUES (1, 'running', 'vastai', ?)`, now,
	); err != nil {
		t.Fatalf("seed producer launch: %v", err)
	}
	if _, err := database.Exec(`DELETE FROM job_attempts WHERE job_id = 100`); err != nil {
		t.Fatalf("clear producer attempts: %v", err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, host, launch_id, status, queued_at, start_time)
		 VALUES (100, 1, ?, 1, ?, ?, ?)`,
		db.LaunchHost(1), db.StatusRunning, now-30, now-20,
	); err != nil {
		t.Fatalf("seed producer attempt: %v", err)
	}
	if err := db.SetJobProduces(database, 100, []string{"output/m.pt:100"}); err != nil {
		t.Fatalf("declare producer: %v", err)
	}

	if err := db.RecordQueuedWithGPUAndID(database, 101, "", "/tmp/c", "python consume.py", "consumer", ""); err != nil {
		t.Fatalf("seed consumer: %v", err)
	}
	if err := db.SetJobNeeds(database, 101, []string{"output/m.pt:100"}); err != nil {
		t.Fatalf("seed consumer needs: %v", err)
	}
	if _, err := database.Exec(`DELETE FROM job_attempts WHERE job_id = 101`); err != nil {
		t.Fatalf("clear consumer attempts: %v", err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, status, queued_at) VALUES (101, 1, ?, ?)`,
		db.StatusQueued, now,
	); err != nil {
		t.Fatalf("seed consumer attempt: %v", err)
	}
	if err := db.SetJobPlacementReasons(database, 101, []string{`waiting for "output/m.pt" from wj100 (running)`}); err != nil {
		t.Fatalf("seed consumer placement reason: %v", err)
	}
}

// waitInFlightActivityLoad polls the cache until project "" has an unfinished
// single-flight load, giving the test a deterministic barrier at "the
// subscriber's build is inside the real producer-dependent read".
func waitInFlightActivityLoad(t *testing.T, cache *activityInputsCache) *activityInputsEntry {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cache.mu.Lock()
		entry := cache.entries[""]
		inFlight := entry != nil && !entry.finished()
		cache.mu.Unlock()
		if inFlight {
			return entry
		}
		if time.Now().After(deadline) {
			t.Fatal("subscriber build never reached the shared project load")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitAbandonedActivityLoad polls until the given single-flight load has
// finished, giving the test a deterministic barrier at "the abandoned build
// gave up and the cache recorded its outcome".
func waitAbandonedActivityLoad(t *testing.T, cache *activityInputsCache, entry *activityInputsEntry) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cache.mu.Lock()
		finished := entry.finished()
		cache.mu.Unlock()
		if finished {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("abandoned build never gave up after its owner was canceled")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func decodeFirstActivityEvent(t *testing.T, conn net.Conn, decoder *json.Decoder) Event {
	t.Helper()
	if err := conn.SetReadDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	var event Event
	if err := decoder.Decode(&event); err != nil {
		t.Fatalf("decode activity event: %v", err)
	}
	return event
}

// TestActivityLoopCanceledSubscriberDoesNotBlockSupersedingBuild is the
// consumer-visible cancellation/supersession regression at the real activity
// loop boundary: it runs runActivitySubscriptionLoop with the production
// build chain (buildCachedActivityPayload → shared activityInputsCache →
// narrate.BuildSnapshot → explain.ForJob → queueblock →
// db.ResolveArtifactProducer) against a real ledger.
//
// Subscriber A's build is parked mid-read by exhausting the ledger pool
// (pool waits for context-blind queries stay parked until released; every
// read after the parked one rechecks the canceled context), then its context
// is canceled. The consumer-visible contract asserted here:
//
//  1. The loop exits promptly while its build is still in flight: the
//     canceled subscriber's stream carries no fabricated snapshot, and the
//     loop never waits out a dead subscriber (heartbeats and terminal
//     cancellation are preserved; nothing is leaked).
//  2. The abandoned build records who canceled it, so the shared cache can
//     tell "the owner went away" from a real build failure.
//  3. The superseding subscriber B builds successfully through the same
//     cache: the abandoned attempt is discarded, not handed to B as B's
//     failure, and B does not block behind it.
//  4. B's payload carries the producer truth resolved from the declaration
//     index — the consumer explanation names wj100 (running) — proving a
//     canceled observation is never presented as a missing producer, and
//     normal producer resolution still works end to end.
func TestActivityLoopCanceledSubscriberDoesNotBlockSupersedingBuild(t *testing.T) {
	database := db.SetupTestDB(t)
	seedProducerConsumerForActivity(t, database)
	cache := &activityInputsCache{}

	// Warm the shared inputs and the runaway-breaker cache while the pool is
	// unrestricted, so the parked build below blocks inside the producer-
	// dependent snapshot load rather than on an unrelated first lookup.
	if _, err := cache.load(context.Background(), database, "", time.Now()); err != nil {
		t.Fatalf("warm project inputs: %v", err)
	}
	breakers := &runawayBreakerCache{}
	if _, err := breakers.load(context.Background(), database, time.Now()); err != nil {
		t.Fatalf("warm runaway breakers: %v", err)
	}

	// Park every later build: the loop's reads block in database/sql waiting
	// for the only pooled connection.
	database.SetMaxOpenConns(1)
	held, err := database.Conn(context.Background())
	if err != nil {
		t.Fatalf("hold pooled connection: %v", err)
	}
	defer held.Close()

	// Age the warmed inputs past the TTL so subscriber A becomes the load's
	// owner instead of getting a cache hit.
	cache.mu.Lock()
	cache.entries[""].refreshedAt = time.Now().Add(-activityInputsCacheTTL - time.Second)
	cache.mu.Unlock()

	includeFormatted := false
	subA := SubscriptionRequest{
		Resource:         ResourceActivity,
		Follow:           true,
		PollSeconds:      3600,
		IncludeFormatted: &includeFormatted,
		MaxEventBytes:    DefaultActivityMaxEventBytes,
	}
	ctxA, cancelA := context.WithCancel(context.Background())
	defer cancelA()
	serverA, clientA := net.Pipe()
	defer serverA.Close()
	defer clientA.Close()
	doneA := make(chan struct{})
	go func() {
		defer close(doneA)
		runActivitySubscriptionLoop(ctxA, database, json.NewEncoder(serverA), "canceled-sub", subA, 0, breakers, cache, 0)
	}()

	// Barrier: A's build is in the single-flight load (and therefore parked
	// on the held connection inside the narrate build).
	entry := waitInFlightActivityLoad(t, cache)
	cancelA()

	// The loop must not wait out the canceled build: it exits promptly and
	// emits nothing — in particular no snapshot fabricated from a build the
	// subscriber abandoned.
	select {
	case <-doneA:
	case <-time.After(2 * time.Second):
		t.Fatal("activity loop did not exit promptly after its subscriber was canceled")
	}
	if err := clientA.SetReadDeadline(time.Now().Add(250 * time.Millisecond)); err != nil {
		t.Fatalf("set read deadline: %v", err)
	}
	var phantom Event
	if err := json.NewDecoder(clientA).Decode(&phantom); err == nil {
		t.Fatalf("canceled subscriber received %+v; the loop must not emit from an abandoned build", phantom)
	}

	// Release the parked read. The abandoned build fails at its next context
	// recheck (it never resumes producer resolution on behalf of the dead
	// subscriber), and the cache records whose context canceled it.
	if err := held.Close(); err != nil {
		t.Fatalf("release pooled connection: %v", err)
	}
	waitAbandonedActivityLoad(t, cache, entry)
	cache.mu.Lock()
	abandoned := entry.loadErr != nil && entry.ownerCtx != nil && entry.ownerCtx.Err() != nil
	cache.mu.Unlock()
	if !abandoned {
		t.Fatalf("cache entry = %+v, want a finished load abandoned by its canceled owner", entry)
	}

	// A superseding subscriber on the same cache: the abandoned attempt must
	// neither be returned to it as its own failure nor block it.
	subB := subA
	ctxB, cancelB := context.WithCancel(context.Background())
	serverB, clientB := net.Pipe()
	doneB := make(chan struct{})
	go func() {
		defer close(doneB)
		runActivitySubscriptionLoop(ctxB, database, json.NewEncoder(serverB), "superseding-sub", subB, 0, breakers, cache, 0)
	}()
	t.Cleanup(func() {
		cancelB()
		select {
		case <-doneB:
		case <-time.After(5 * time.Second):
			t.Error("superseding activity loop did not exit after cancellation")
		}
		_ = serverB.Close()
		_ = clientB.Close()
	})

	snapshotEvent := decodeFirstActivityEvent(t, clientB, json.NewDecoder(clientB))
	if snapshotEvent.Type != EventSubscriptionSnapshot || snapshotEvent.Activity == nil || snapshotEvent.Activity.Snapshot == nil {
		t.Fatalf("superseding subscriber's first event = %+v, want a real activity snapshot", snapshotEvent)
	}
	consumer, ok := snapshotEvent.Activity.Snapshot.Jobs[101]
	if !ok {
		t.Fatalf("snapshot missing consumer wj101: %+v", snapshotEvent.Activity.Snapshot.Jobs)
	}
	// The producer resolution ran through the real declaration index: the
	// consumer's explanation names the running producer. A canceled or
	// failed observation must not surface here as "producer not found" or
	// as an unknown-state note.
	explanation := consumer.Explanation
	if !strings.Contains(explanation, `waiting for "output/m.pt"`) || !strings.Contains(explanation, "wj100") {
		t.Fatalf("consumer explanation = %q, want the resolved producer wait on wj100", explanation)
	}
	if strings.Contains(explanation, "producer not found") || strings.Contains(explanation, "unknown") {
		t.Fatalf("consumer explanation = %q, want resolved producer state rather than a failed observation", explanation)
	}

	cancelB()
	select {
	case <-doneB:
	case <-time.After(5 * time.Second):
		t.Fatal("superseding activity loop did not exit after cancellation")
	}

}

type activityCacheWaitContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *activityCacheWaitContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestActivityCacheRetainsNewerEntryWhenAbandonedWaiterResumes(t *testing.T) {
	database := db.SetupTestDB(t)
	seedProducerConsumerForActivity(t, database)
	cache := &activityInputsCache{}
	if _, err := cache.load(t.Context(), database, "", time.Now()); err != nil {
		t.Fatal(err)
	}
	owner, cancelOwner := context.WithCancel(t.Context())
	defer cancelOwner()
	abandoned := &activityInputsEntry{
		done: make(chan struct{}), ownerCtx: owner,
	}
	cache.mu.Lock()
	healthy := cache.entries[""]
	cache.entries[""] = abandoned
	cache.mu.Unlock()

	database.SetMaxOpenConns(1)
	held, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	waiter := &activityCacheWaitContext{Context: ctx, waiting: make(chan struct{})}
	type result struct {
		inputs activityInputs
		err    error
	}
	done := make(chan result, 1)
	go func() {
		inputs, err := cache.load(waiter, database, "", time.Now())
		done <- result{inputs: inputs, err: err}
	}()
	select {
	case <-waiter.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("subscriber never joined the abandoned load")
	}
	// Another subscriber has installed healthy inputs before this waiter
	// handles the old owner's cancellation.
	cache.mu.Lock()
	cache.entries[""] = healthy
	abandoned.loadErr = context.Canceled
	cancelOwner()
	close(abandoned.done)
	cache.mu.Unlock()
	select {
	case got := <-done:
		if got.err != nil {
			t.Fatal(got.err)
		}
		consumer, ok := got.inputs.snapshot.Jobs[101]
		if !ok || !strings.Contains(consumer.Explanation, "wj100") {
			t.Fatalf("healthy producer observation was lost: %+v", got.inputs.snapshot)
		}
	case <-time.After(5 * time.Second):
		cancel()
		_ = held.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("discarded-cache read did not stop after fixture release")
		}
		t.Fatal("abandoned waiter discarded healthy inputs and started another blocked database read")
	}
}
