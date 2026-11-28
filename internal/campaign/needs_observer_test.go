package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/cloudneeds"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
)

func TestNeedsObserverRetainsReadyNeedsAcrossTimedOutRounds(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "needs observer", "")
	if err != nil {
		t.Fatal(err)
	}
	needs := []string{"asset:a", "asset:b", "asset:c", "asset:d"}
	if err := db.SetJobNeeds(database, jobID, needs); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID = %v, %v", job, err)
	}

	previous := resolveCloudNeedsFunc
	t.Cleanup(func() { resolveCloudNeedsFunc = previous })
	calls := map[string]int{}
	var firstRoundCancel context.CancelFunc
	resolveCloudNeedsFunc = func(ctx context.Context, _ *sql.DB, _ *r2.Client, specs []string) ([]cloud.CloudNeed, error) {
		spec := specs[0]
		calls[spec]++
		if spec == "asset:c" && calls[spec] == 1 {
			firstRoundCancel()
			return nil, ctx.Err()
		}
		return nil, nil
	}

	o := NewNeedsObserver(context.Background(), NeedsObserverOptions{MaxInFlight: 1, ItemTimeout: time.Second})
	defer o.Close()
	key, err := needsGenerationKey(context.Background(), database, job)
	if err != nil {
		t.Fatal(err)
	}

	firstCtx, cancel := context.WithCancel(context.Background())
	firstRoundCancel = cancel
	first := &needsRequest{key: key, jobID: jobID, needs: needs, database: database, client: &r2.Client{}, ctx: firstCtx, cancel: cancel}
	o.mu.Lock()
	o.entries[jobID] = &needsEntry{inflight: first}
	o.running = 1
	o.mu.Unlock()
	o.wg.Add(1)
	o.run(first)
	if got := o.entries[jobID].result; got == nil || !errors.Is(got.err, cloudneeds.ErrArtifactPublicationUnknown) {
		t.Fatalf("first result = %+v, want unknown after partial timeout", got)
	} else if fmt.Sprint(got.ready) != fmt.Sprint(needs[:2]) {
		t.Fatalf("first ready progress = %v, want %v", got.ready, needs[:2])
	}
	select {
	case <-o.Wake():
	default:
		t.Fatal("partial ready progress did not wake the planning loop")
	}

	secondCtx, secondCancel := context.WithTimeout(context.Background(), time.Second)
	defer secondCancel()
	prior := o.entries[jobID].result
	second := &needsRequest{key: key, jobID: jobID, needs: needs, ready: append([]string(nil), prior.ready...), database: database, client: &r2.Client{}, ctx: secondCtx, cancel: secondCancel}
	o.mu.Lock()
	o.entries[jobID].inflight = second
	o.running = 1
	o.mu.Unlock()
	o.wg.Add(1)
	o.run(second)
	result := o.entries[jobID].result
	if result == nil || result.err != nil || fmt.Sprint(result.ready) != fmt.Sprint(needs) {
		t.Fatalf("second result = %+v, want all four needs ready", result)
	}
	if calls["asset:a"] != 1 || calls["asset:b"] != 1 || calls["asset:c"] != 2 || calls["asset:d"] != 1 {
		t.Fatalf("resolution calls = %v; ready needs must not be repeated", calls)
	}
}

func TestNeedsObserverScalesDefaultItemTimeoutWithLoad(t *testing.T) {
	previous := needsObserverLoadPerCPU
	needsObserverLoadPerCPU = func() float64 { return 1 }
	t.Cleanup(func() { needsObserverLoadPerCPU = previous })

	o := NewNeedsObserver(context.Background(), NeedsObserverOptions{})
	defer o.Close()
	// A long-lived observer must sample current load as each item starts.
	needsObserverLoadPerCPU = func() float64 { return 3 }
	if want := 3 * DefaultNeedsObservationTimeout; o.observationTimeout() != want {
		t.Fatalf("default item timeout = %s, want load-scaled %s", o.observationTimeout(), want)
	}
}

func TestNeedsObserverKeepsExplicitItemTimeout(t *testing.T) {
	previous := needsObserverLoadPerCPU
	needsObserverLoadPerCPU = func() float64 { return 6 }
	t.Cleanup(func() { needsObserverLoadPerCPU = previous })

	const requested = 7 * time.Second
	o := NewNeedsObserver(context.Background(), NeedsObserverOptions{ItemTimeout: requested})
	defer o.Close()
	if o.observationTimeout() != requested {
		t.Fatalf("explicit item timeout = %s, want caller-selected %s", o.observationTimeout(), requested)
	}
}

func TestNeedsObserverAccumulatesPartialConfirmationsAcrossRounds(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "needs observer", "")
	if err != nil {
		t.Fatal(err)
	}
	needs := []string{"asset:a", "asset:b", "asset:c", "asset:d", "asset:e", "asset:f"}
	if err := db.SetJobNeeds(database, jobID, needs); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID = %v, %v", job, err)
	}

	o := NewNeedsObserver(context.Background(), NeedsObserverOptions{MaxInFlight: 1, ItemTimeout: time.Hour})
	defer o.Close()
	previous := resolveCloudNeedsFunc
	calls := map[string]int{}
	resolveCloudNeedsFunc = func(ctx context.Context, _ *sql.DB, _ *r2.Client, specs []string) ([]cloud.CloudNeed, error) {
		spec := specs[0]
		calls[spec]++
		// Simulate the per-item budget expiring after two newly confirmed
		// needs in each of the first two rounds.
		if (spec == "asset:c" && calls[spec] == 1) || (spec == "asset:e" && calls[spec] == 1) {
			o.mu.Lock()
			req := o.entries[jobID].inflight
			o.mu.Unlock()
			if req == nil {
				t.Errorf("no in-flight request while resolving %s", spec)
				return nil, context.Canceled
			}
			req.cancel()
			return nil, ctx.Err()
		}
		return nil, nil
	}
	t.Cleanup(func() { resolveCloudNeedsFunc = previous })

	filter := func() (ready, waiting []*db.Job) {
		ready, waiting, _ = FilterRentalNeedsReady(context.Background(), database, &r2.Client{}, ObserveNeeds(o), []*db.Job{job})
		return ready, waiting
	}
	waitForWake := func() {
		t.Helper()
		select {
		case <-o.Wake():
		case <-time.After(5 * time.Second):
			t.Fatal("partial needs observation did not wake the next planning round")
		}
	}

	for round := 1; round <= 2; round++ {
		ready, waiting := filter()
		if len(ready) != 0 || len(waiting) != 1 {
			t.Fatalf("round %d partition = ready %v, waiting %v; want consumer waiting", round, ready, waiting)
		}
		waitForWake()
	}
	ready, waiting := filter()
	if len(ready) != 0 || len(waiting) != 1 {
		t.Fatalf("round 3 partition = ready %v, waiting %v; want final checks in flight", ready, waiting)
	}
	waitForWake()
	ready, waiting = filter()
	if len(ready) != 1 || len(waiting) != 0 {
		t.Fatalf("final partition = ready %v, waiting %v; want consumer admitted", ready, waiting)
	}
	for _, spec := range needs {
		want := 1
		if spec == "asset:c" || spec == "asset:e" {
			want = 2
		}
		if calls[spec] != want {
			t.Errorf("resolution calls for %s = %d, want %d (confirmed needs must persist)", spec, calls[spec], want)
		}
	}
}
