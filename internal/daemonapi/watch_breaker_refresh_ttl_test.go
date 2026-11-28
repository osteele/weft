package daemonapi

import (
	"context"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
)

func TestBreakerCacheJoinedRefreshKeepsFollowersFreshnessWindow(t *testing.T) {
	database := db.SetupTestDB(t)
	seedRunawayTripForWatch(t, database)
	cache := &runawayBreakerCache{}
	held := holdOnlyConnection(t, database)
	before := database.Stats().WaitCount
	ownerNow := time.Now()
	followerNow := ownerNow.Add(runawayBreakerRefreshInterval)
	type loadResult struct {
		infos []campaign.RunawayBreakerInfo
		err   error
	}
	ownerDone := make(chan loadResult, 1)
	go func() {
		infos, err := cache.load(context.Background(), database, ownerNow)
		ownerDone <- loadResult{infos: infos, err: err}
	}()
	waitInFlightBreakerLoad(t, cache)
	waitParkedOnPool(t, database, before)
	waiter := &activityCacheWaitContext{Context: context.Background(), waiting: make(chan struct{})}
	followerDone := make(chan loadResult, 1)
	go func() {
		infos, err := cache.load(waiter, database, followerNow)
		followerDone <- loadResult{infos: infos, err: err}
	}()
	select {
	case <-waiter.waiting:
	case <-time.After(5 * time.Second):
		t.Fatal("follower did not join the held refresh")
	}
	if err := held.Close(); err != nil {
		t.Fatal(err)
	}
	for _, done := range []chan loadResult{ownerDone, followerDone} {
		select {
		case result := <-done:
			if result.err != nil || len(result.infos) != 1 || result.infos[0].CampaignID != 77 {
				t.Fatalf("initial trip observation = %+v, %v", result.infos, result.err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("refresh did not finish after pool release")
		}
	}
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		OccurredAt: time.Now().Unix(), EventKind: db.EventRelaunchRunawayResumed,
		CampaignID: 77, Detail: "project=augur",
	}); err != nil {
		t.Fatal(err)
	}
	infos, err := cache.load(context.Background(), database, followerNow.Add(time.Second))
	if err != nil || len(infos) != 1 || infos[0].CampaignID != 77 {
		t.Fatalf("joined follower lost its fresh interval: infos=%+v err=%v", infos, err)
	}
	infos, err = cache.load(context.Background(), database, followerNow.Add(runawayBreakerRefreshInterval))
	if err != nil || len(infos) != 0 {
		t.Fatalf("refresh after follower TTL did not observe the real resume: infos=%+v err=%v", infos, err)
	}
}
