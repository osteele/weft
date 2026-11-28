package orchestration

import (
	"context"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

func setOfferPreparationTimeout(t *testing.T, d time.Duration) {
	t.Helper()
	orig := autoPilotOfferPreparationTimeout
	t.Cleanup(func() { autoPilotOfferPreparationTimeout = orig })
	autoPilotOfferPreparationTimeout = d
}

// The snapshot's preparation bound covers disk estimation, not the queue read
// before it: a slow queue read on a loaded host must not leave estimation
// starting past its deadline.
func TestOfferSnapshotBoundExcludesQueueRead(t *testing.T) {
	database := db.SetupTestDB(t)
	database.SetMaxOpenConns(1)
	occupied, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	release := time.AfterFunc(1500*time.Millisecond, func() { _ = occupied.Close() })
	defer release.Stop()
	setOfferPreparationTimeout(t, 500*time.Millisecond)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	if _, err := buildAutoPilotCachedOfferOptions(ctx, database, &config.Config{}, nil); err != nil {
		t.Fatalf("offer snapshot failed after a slow queue read: %v", err)
	}
}

// A queue read stalled waiting for a database connection fails the snapshot
// within its own bound, so planning can fall back to live offers instead of
// waiting on the pass's lifetime.
func TestOfferSnapshotQueueReadIsBounded(t *testing.T) {
	database := db.SetupTestDB(t)
	database.SetMaxOpenConns(1)
	occupied, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = occupied.Close() })
	orig := autoPilotOfferQueueReadTimeout
	t.Cleanup(func() { autoPilotOfferQueueReadTimeout = orig })
	autoPilotOfferQueueReadTimeout = 200 * time.Millisecond

	done := make(chan error, 1)
	go func() {
		_, err := buildAutoPilotCachedOfferOptions(t.Context(), database, &config.Config{}, nil)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("offer snapshot succeeded while its queue read could not get a connection")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("offer snapshot queue read waited past its bound for a database connection")
	}
}

// A failed offer snapshot does not fail the pass: planning proceeds with live
// offers. Cancellation of the pass itself is still reported.
func TestFailedOfferSnapshotFallsBackToLiveOffers(t *testing.T) {
	database := db.SetupTestDB(t)
	if _, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "ordinary cpu job", "cpu"); err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	setOfferPreparationTimeout(t, time.Nanosecond)
	cfg := &config.Config{}
	if _, err := buildAutoPilotCachedOfferOptions(t.Context(), database, cfg, nil); err == nil {
		t.Fatal("setup: offer snapshot succeeded; the expired preparation bound should fail disk estimation")
	}
	options, err := autoPilotPlannerOptions(t.Context(), database, cfg, nil)
	if err != nil {
		t.Fatalf("planner options failed with a live pass: %v", err)
	}
	if options.CachedOffersOnly || len(options.RawOffers) != 0 {
		t.Fatalf("fallback options still restrict planning to cached offers: cachedOnly=%v raw=%d", options.CachedOffersOnly, len(options.RawOffers))
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := autoPilotPlannerOptions(canceled, database, cfg, nil); err == nil {
		t.Fatal("canceled pass reported planner options instead of its cancellation")
	}
}
