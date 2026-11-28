package syncorch

import (
	"context"
	"database/sql"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

type panicCloudClient struct{}

func (panicCloudClient) Provider() cloud.Provider { return cloud.ProviderVastai }
func (panicCloudClient) Available() error         { return nil }
func (panicCloudClient) SearchOffers(cloud.OfferConstraints) ([]cloud.Offer, error) {
	panic("cloud client should not be contacted while lease is held")
}
func (panicCloudClient) CreateInstance(string, cloud.CreateOpts) (*cloud.Instance, error) {
	panic("cloud client should not be contacted while lease is held")
}
func (panicCloudClient) ShowInstance(string) (*cloud.Instance, error) {
	panic("cloud client should not be contacted while lease is held")
}
func (panicCloudClient) WaitReady(string, time.Duration) (*cloud.Instance, error) {
	panic("cloud client should not be contacted while lease is held")
}
func (panicCloudClient) ListAllInstances() ([]cloud.Instance, error) {
	panic("cloud client should not be contacted while lease is held")
}
func (panicCloudClient) DestroyInstance(string) error {
	panic("cloud client should not be contacted while lease is held")
}
func (panicCloudClient) CopyBetweenInstances(string, string, string, string) error {
	panic("cloud client should not be contacted while lease is held")
}
func (panicCloudClient) SelfDestructCmd(string, string) string { return "" }

func TestSyncCloudDefaultLeaseSkipsProviderWhenHeld(t *testing.T) {
	database := db.SetupTestDB(t)
	acquired, err := db.AcquireAutoLease(t.Context(), database, DefaultCloudSyncLeaseScope, "other-process", time.Minute)
	if err != nil {
		t.Fatalf("seed lease: %v", err)
	}
	if !acquired {
		t.Fatal("seed lease was not acquired")
	}

	result := SyncCloud(nil, database, CloudSyncOptions{
		Clients:     []any{panicCloudClient{}},
		SyncResults: false,
	})
	if !result.Completed {
		t.Fatal("SyncCloud should complete DB-local fallback while lease is held")
	}
	if result.Updated != 0 {
		t.Fatalf("Updated = %d, want 0", result.Updated)
	}
}

func TestCompletedMarkerFallbackSafeRejectsCurrentlyRunningJob(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	const jobID = int64(1881)
	if _, err := db.UpsertLaunchLiveState(database, db.LaunchLiveState{
		LaunchID:      launchID,
		InstancePhase: "running:1881",
		UpdatedAt:     time.Now().Unix(),
	}); err != nil {
		t.Fatalf("UpsertLaunchLiveState: %v", err)
	}

	if completedMarkerFallbackSafe(database, db.StatusRunning, sqlNullInt64(launchID), jobID) {
		t.Fatal("fallback should be unsafe while live phase is running the same job")
	}
	if !completedMarkerFallbackSafe(database, db.StatusRunning, sqlNullInt64(launchID), 1884) {
		t.Fatal("fallback should be safe when live phase is running a different job")
	}
}

func sqlNullInt64(v int64) sql.NullInt64 {
	return sql.NullInt64{Int64: v, Valid: true}
}

// A reconcile canceled by its deadline skipped the instance checks it had not
// reached; recording it as the last cloud sync would hide that no watchdog ran.
func TestSyncCloudCanceledReconcileIsNotRecorded(t *testing.T) {
	database := db.SetupTestDB(t)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	SyncCloud(nil, database, CloudSyncOptions{Context: ctx, DisableLease: true, Clients: []any{emptyCloudClient{}}})
	if last := db.GetLastCloudSync(database); !last.IsZero() {
		t.Fatalf("canceled reconcile recorded as last cloud sync at %s", last)
	}

	SyncCloud(nil, database, CloudSyncOptions{DisableLease: true, Clients: []any{emptyCloudClient{}}})
	if db.GetLastCloudSync(database).IsZero() {
		t.Fatal("completed reconcile was not recorded")
	}
}

func TestSyncCloudTimeoutKeepsLeaseUntilProviderDrain(t *testing.T) {
	database := db.SetupTestDB(t)
	const scope = "sync:cloud:draining-test"
	const owner = "draining-worker"
	const ttl = 6 * time.Second
	providerStarted := make(chan struct{})
	providerRelease := make(chan struct{})
	providerReturned := make(chan struct{})
	var releaseOnce sync.Once
	var listCalls atomic.Int32
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai}
	client.ListAllInstancesFunc = func() ([]cloud.Instance, error) {
		if listCalls.Add(1) == 1 {
			close(providerStarted)
			<-providerRelease
			close(providerReturned)
		}
		return nil, nil
	}
	readLease := func() (string, int64, error) {
		var gotOwner string
		var expires int64
		err := database.QueryRow(`SELECT owner, expires_at FROM auto_leases WHERE scope = ?`, scope).Scan(&gotOwner, &expires)
		return gotOwner, expires, err
	}
	waitLeaseReleased := func(timeout time.Duration) bool {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		deadline := time.NewTimer(timeout)
		defer deadline.Stop()
		for {
			select {
			case <-ticker.C:
				_, _, readErr := readLease()
				if errors.Is(readErr, sql.ErrNoRows) {
					return true
				}
			case <-deadline.C:
				return false
			}
		}
	}
	defer func() {
		releaseOnce.Do(func() { close(providerRelease) })
		select {
		case <-providerStarted:
			select {
			case <-providerReturned:
			case <-time.After(5 * time.Second):
				t.Error("provider worker did not drain during cleanup")
			}
			if !waitLeaseReleased(5 * time.Second) {
				t.Error("lease worker did not release during cleanup")
			}
		default:
		}
	}()

	firstDone := make(chan CloudSyncResult, 1)
	go func() {
		firstDone <- SyncCloud(nil, database, CloudSyncOptions{
			Timeout: 300 * time.Millisecond, LeaseScope: scope, LeaseOwner: owner, LeaseTTL: ttl,
			Clients: []any{client},
		})
	}()
	select {
	case <-providerStarted:
	case <-time.After(5 * time.Second):
		t.Fatal("provider call did not start")
	}
	first := <-firstDone
	if first.Completed {
		t.Fatal("bounded SyncCloud completed while its provider call was still blocked")
	}

	leaseOwner, initialExpiry, err := readLease()
	if err != nil || leaseOwner != owner {
		t.Fatalf("lease while provider is blocked = (%q, %v), error %v; want owner %q", leaseOwner, initialExpiry, err, owner)
	}

	renewed := make(chan int64, 1)
	go func() {
		ticker := time.NewTicker(20 * time.Millisecond)
		defer ticker.Stop()
		deadline := time.NewTimer(8 * time.Second)
		defer deadline.Stop()
		for {
			select {
			case <-ticker.C:
				currentOwner, expires, readErr := readLease()
				if readErr == nil && currentOwner == owner && expires > initialExpiry {
					renewed <- expires
					return
				}
			case <-deadline.C:
				return
			}
		}
	}()
	select {
	case expires := <-renewed:
		if expires <= initialExpiry {
			t.Fatalf("renewed expiration = %d, initial = %d", expires, initialExpiry)
		}
	case <-time.After(9 * time.Second):
		t.Fatal("lease was not renewed after the pass deadline while provider call remained in flight")
	}

	second := SyncCloud(nil, database, CloudSyncOptions{
		LeaseScope: scope, LeaseOwner: owner, LeaseTTL: ttl, Clients: []any{client},
	})
	if len(second.Warnings) == 0 || listCalls.Load() != 1 {
		t.Fatalf("second SyncCloud = %+v, provider list calls = %d; want local draining skip and no concurrent pass", second, listCalls.Load())
	}
	leaseOwner, _, err = readLease()
	if err != nil || leaseOwner != owner {
		t.Fatalf("lease before provider release = (%q), error %v; want retained owner %q", leaseOwner, err, owner)
	}
	if acquired, acquireErr := db.AcquireAutoLease(t.Context(), database, scope, "other-process", ttl); acquireErr != nil || acquired {
		t.Fatalf("competing process acquired draining lease: acquired=%v err=%v", acquired, acquireErr)
	}

	releaseOnce.Do(func() { close(providerRelease) })
	select {
	case <-providerReturned:
	case <-time.After(5 * time.Second):
		t.Fatal("blocked provider call did not return after release")
	}
	released := make(chan struct{})
	go func() {
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		deadline := time.NewTimer(5 * time.Second)
		defer deadline.Stop()
		for {
			select {
			case <-ticker.C:
				_, _, readErr := readLease()
				if errors.Is(readErr, sql.ErrNoRows) {
					close(released)
					return
				}
			case <-deadline.C:
				return
			}
		}
	}()
	select {
	case <-released:
	case <-time.After(6 * time.Second):
		t.Fatal("lease was not released after the provider worker drained")
	}
}

// emptyCloudClient is a provider account with no instances; any other call
// fails the test through panicCloudClient.
type emptyCloudClient struct{ panicCloudClient }

func (emptyCloudClient) ListAllInstances() ([]cloud.Instance, error) { return nil, nil }
