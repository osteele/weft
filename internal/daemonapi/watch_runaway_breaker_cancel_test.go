package daemonapi

import (
	"context"
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
)

// The activity payload's runaway-breaker read runs on the owning subscriber's
// observation context. These tests hold the native regressions against the
// real SQLite ledger:
//
//  1. The lifecycle SQL behind the cached and uncached breaker reads stops
//     when the subscriber's context is canceled, instead of staying parked
//     on the connection pool for an observation nobody will read.
//  2. Cache waiting respects each waiter's own cancellation: a follower
//     joined to a healthy in-flight refresh leaves with its own context
//     error and no snapshot.
//  3. A canceled or failed refresh never advances refreshedAt and never
//     caches a healthy empty breaker set; a live follower recovers from an
//     abandoned owner by running its own read and observes the real seeded
//     trip, without treating unknown as "no breaker".
//
// Contention is real, not simulated: the pool is capped at one connection,
// the test holds it, and DBStats.WaitCount must advance before any
// cancellation is asserted, so the parked SQL wait is provably in flight.

// seedRunawayTripForWatch seeds one real tripped scope so a healthy payload
// has actual breaker state to observe after the pool is released.
func seedRunawayTripForWatch(t *testing.T, database *sql.DB) {
	t.Helper()
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		OccurredAt: time.Now().Add(-time.Hour).Unix(),
		EventKind:  db.EventRelaunchRunawayTripped,
		CampaignID: 77,
		Detail:     "project=augur; no-progress runaway: chain=2 orphaned=4 spend=$0.50 window=24h0m0s",
	}); err != nil {
		t.Fatalf("insert runaway trip: %v", err)
	}
}

// holdOnlyConnection caps the pool at one connection and parks it, so every
// later database/sql call waits behind the held connection until released.
func holdOnlyConnection(t *testing.T, database *sql.DB) *sql.Conn {
	t.Helper()
	database.SetMaxOpenConns(1)
	held, err := database.Conn(context.Background())
	if err != nil {
		t.Fatalf("hold pooled connection: %v", err)
	}
	t.Cleanup(func() { _ = held.Close() })
	return held
}

// waitParkedOnPool polls DBStats.WaitCount until it advances past before,
// proving the read under test is genuinely contending for the held
// connection rather than racing ahead of the cancellation.
func waitParkedOnPool(t *testing.T, database *sql.DB, before int64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if database.Stats().WaitCount > before {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("breaker read never contended for the pool: WaitCount = %d", database.Stats().WaitCount)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitInFlightBreakerLoad polls until the cache has an unfinished
// single-flight refresh, giving the test a deterministic barrier at "the
// refresh is registered but not finished".
func waitInFlightBreakerLoad(t *testing.T, cache *runawayBreakerCache) *runawayBreakerLoad {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cache.mu.Lock()
		attempt := cache.attempt
		inFlight := attempt != nil && !attempt.finished()
		cache.mu.Unlock()
		if inFlight {
			return attempt
		}
		if time.Now().After(deadline) {
			t.Fatal("breaker refresh never reached the shared single-flight load")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// waitFinishedBreakerAttempt polls until the given refresh attempt has
// finished, so the test reads its recorded outcome only after it is closed.
func waitFinishedBreakerAttempt(t *testing.T, cache *runawayBreakerCache, attempt *runawayBreakerLoad) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		cache.mu.Lock()
		finished := attempt.finished()
		cache.mu.Unlock()
		if finished {
			return
		}
		if time.Now().After(deadline) {
			t.Fatal("abandoned breaker refresh never finished")
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// cacheUnchangedByCanceledLoad asserts the cache carried no refresh clock and
// no snapshot away from a canceled or failed refresh.
func cacheUnchangedByCanceledLoad(t *testing.T, cache *runawayBreakerCache) {
	t.Helper()
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if !cache.refreshedAt.IsZero() || cache.infos != nil {
		t.Fatalf("cache after canceled refresh: refreshedAt=%v infos=%+v, want untouched", cache.refreshedAt, cache.infos)
	}
}

func TestActivityBreakerSQLGivesUpWhenSubscriberCanceled(t *testing.T) {
	database := db.SetupTestDB(t)
	seedRunawayTripForWatch(t, database)
	held := holdOnlyConnection(t, database)

	before := database.Stats().WaitCount
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type buildResult struct {
		payload *ActivityPayload
		active  bool
		err     error
	}
	done := make(chan buildResult, 1)
	go func() {
		payload, active, err := buildActivityPayload(ctx, database, SubscriptionRequest{Resource: ResourceActivity}, nil, false, 0)
		done <- buildResult{payload: payload, active: active, err: err}
	}()
	waitParkedOnPool(t, database, before)

	// The subscriber goes away while its breaker read is parked behind the
	// held connection. The build must end with the context error promptly
	// — no healthy payload, and no waiting out the pool release.
	cancel()
	select {
	case res := <-done:
		if res.err == nil {
			t.Fatalf("canceled subscriber built a healthy payload (%+v) from a read it abandoned", res.payload)
		}
		if res.payload != nil {
			t.Fatalf("canceled subscriber payload = %+v alongside error %v, want no payload", res.payload, res.err)
		}
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("build error = %v, want context.Canceled", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled subscriber's breaker read stayed parked behind the held connection")
	}

	// Once the pool is released, a fresh uncanceled caller observes the
	// real seeded breaker state: the canceled observation changed nothing.
	if err := held.Close(); err != nil {
		t.Fatalf("release pooled connection: %v", err)
	}
	payload, _, err := buildActivityPayload(context.Background(), database, SubscriptionRequest{Resource: ResourceActivity}, nil, false, 0)
	if err != nil {
		t.Fatalf("fresh build after release: %v", err)
	}
	if len(payload.RunawayBreakers) != 1 || payload.RunawayBreakers[0].CampaignID != 77 {
		t.Fatalf("runaway breakers after release = %+v, want the seeded campaign-77 trip", payload.RunawayBreakers)
	}
}

func TestCachedActivityBreakerLoadGivesUpWhenSubscriberCanceled(t *testing.T) {
	database := db.SetupTestDB(t)
	seedRunawayTripForWatch(t, database)
	breakers := &runawayBreakerCache{}
	inputs := &activityInputsCache{}
	held := holdOnlyConnection(t, database)

	before := database.Stats().WaitCount
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	sub := SubscriptionRequest{Resource: ResourceActivity}
	done := make(chan error, 1)
	go func() {
		_, _, err := buildCachedActivityPayload(ctx, database, sub, nil, false, 0, breakers, inputs)
		done <- err
	}()
	waitParkedOnPool(t, database, before)
	cancel()
	select {
	case err := <-done:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled subscriber's cached build error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled subscriber stayed parked on the cached breaker refresh")
	}

	// The canceled refresh must not advance the refresh clock or cache a
	// snapshot — in particular not a healthy empty breaker set.
	cacheUnchangedByCanceledLoad(t, breakers)
	// The refresh attempt installed before the canceled SQL read (proven
	// in flight by the WaitCount barrier above) stays recorded; nothing
	// replaces it until a live subscriber loads again.
	breakers.mu.Lock()
	attempt := breakers.attempt
	breakers.mu.Unlock()
	if attempt == nil {
		t.Fatal("canceled refresh left no recorded attempt")
	}
	waitFinishedBreakerAttempt(t, breakers, attempt)
	breakers.mu.Lock()
	abandoned := attempt.loadErr != nil && attempt.ownerCtx != nil && attempt.ownerCtx.Err() != nil
	breakers.mu.Unlock()
	if !abandoned {
		t.Fatalf("cache attempt loadErr=%v ownerCanceled=%v, want a load abandoned by its canceled owner",
			attempt.loadErr, attempt.ownerCtx != nil && attempt.ownerCtx.Err() != nil)
	}

	// A live subscriber after the release must recover through the same
	// cache: the abandoned unknown is not reused as "no breaker", and the
	// healthy read observes the seeded trip.
	if err := held.Close(); err != nil {
		t.Fatalf("release pooled connection: %v", err)
	}
	payload, _, err := buildCachedActivityPayload(context.Background(), database, sub, nil, false, 0, breakers, inputs)
	if err != nil {
		t.Fatalf("fresh cached build after release: %v", err)
	}
	if len(payload.RunawayBreakers) != 1 || payload.RunawayBreakers[0].CampaignID != 77 {
		t.Fatalf("cached build after release = %+v, want the seeded campaign-77 trip", payload.RunawayBreakers)
	}
}

func TestBreakerCacheCanceledFollowerDoesNotBlockOrPoison(t *testing.T) {
	database := db.SetupTestDB(t)
	seedRunawayTripForWatch(t, database)
	cache := &runawayBreakerCache{}
	held := holdOnlyConnection(t, database)
	before := database.Stats().WaitCount

	// A live owner starts the shared refresh; its SQL parks behind the
	// held connection.
	ownerCtx, cancelOwner := context.WithCancel(context.Background())
	defer cancelOwner()
	type loadResult struct {
		infos []campaign.RunawayBreakerInfo
		err   error
	}
	ownerDone := make(chan loadResult, 1)
	go func() {
		infos, err := cache.load(ownerCtx, database, time.Now())
		ownerDone <- loadResult{infos: infos, err: err}
	}()
	attempt := waitInFlightBreakerLoad(t, cache)
	waitParkedOnPool(t, database, before)

	// A second subscriber joins that in-flight refresh, then goes away.
	// Its wait ends with its own cancellation — promptly, without waiting
	// behind the cache mutex or the owner's parked SQL — and yields no
	// snapshot.
	followerCtx, cancelFollower := context.WithCancel(context.Background())
	defer cancelFollower()
	waiter := &activityCacheWaitContext{Context: followerCtx, waiting: make(chan struct{})}
	followerDone := make(chan loadResult, 1)
	go func() {
		infos, err := cache.load(waiter, database, time.Now())
		followerDone <- loadResult{infos: infos, err: err}
	}()
	select {
	case <-waiter.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("follower never joined the in-flight breaker refresh")
	}
	cancelFollower()
	select {
	case res := <-followerDone:
		if res.err == nil || res.infos != nil {
			t.Fatalf("canceled follower got infos=%+v err=%v, want its own cancellation and no snapshot", res.infos, res.err)
		}
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("follower error = %v, want context.Canceled", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled follower stayed blocked behind the in-flight breaker refresh")
	}

	// The abandoned owner gives up its parked read too; the cache records
	// the failed attempt without caching anything.
	cancelOwner()
	select {
	case res := <-ownerDone:
		if !errors.Is(res.err, context.Canceled) {
			t.Fatalf("abandoned owner error = %v, want context.Canceled", res.err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("abandoned owner's breaker read stayed parked behind the held connection")
	}
	waitFinishedBreakerAttempt(t, cache, attempt)
	cacheUnchangedByCanceledLoad(t, cache)
	if !errors.Is(attempt.loadErr, context.Canceled) {
		t.Fatalf("attempt loadErr = %v, want context.Canceled", attempt.loadErr)
	}

	// A live follower after the release runs its own read: it recovers
	// from the abandoned attempt and observes the real seeded trip.
	if err := held.Close(); err != nil {
		t.Fatalf("release pooled connection: %v", err)
	}
	infos, err := cache.load(context.Background(), database, time.Now())
	if err != nil {
		t.Fatalf("live follower load after abandoned owner: %v", err)
	}
	if len(infos) != 1 || infos[0].CampaignID != 77 {
		t.Fatalf("live follower after abandoned owner = %+v, want the seeded campaign-77 trip", infos)
	}

	// The healthy refresh advanced the refresh clock: a further load
	// within the breaker refresh interval reuses the cached snapshot
	// without starting another attempt.
	cache.mu.Lock()
	refreshedAt := cache.refreshedAt
	healthyAttempt := cache.attempt
	cache.mu.Unlock()
	if refreshedAt.IsZero() || healthyAttempt == attempt {
		t.Fatalf("cache after healthy refresh: refreshedAt=%v attemptReused=%v, want fresh clock and a new attempt", refreshedAt, healthyAttempt == attempt)
	}
	cached, err := cache.load(context.Background(), database, time.Now())
	if err != nil {
		t.Fatalf("cached load within refresh interval: %v", err)
	}
	if len(cached) != 1 || cached[0].CampaignID != 77 {
		t.Fatalf("cached snapshot within interval = %+v, want the healthy campaign-77 snapshot", cached)
	}
	cache.mu.Lock()
	attemptAfterCached := cache.attempt
	cache.mu.Unlock()
	if attemptAfterCached != healthyAttempt {
		t.Fatal("cached load within the refresh interval started a new refresh attempt")
	}
}
