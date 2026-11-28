package campaign

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestProviderListingOutageKeepsLastGoodAdvisoryAndIsolatesProviders(t *testing.T) {
	r := NewReconciler()
	failed := false
	first := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, AccountIdentityVal: "vast-account-a", ListAllInstancesFunc: func() ([]cloud.Instance, error) {
		if failed {
			return nil, errors.New("provider unavailable")
		}
		return []cloud.Instance{{ProviderID: "old", Status: "exited"}}, nil
	}}
	second := &cloud.MockClient{ProviderVal: cloud.ProviderRunpod, AccountIdentityVal: "runpod-account", ListAllInstancesFunc: func() ([]cloud.Instance, error) {
		return []cloud.Instance{{ProviderID: "healthy", Status: "running"}}, nil
	}}
	before := r.batchFetchProviderInstances(context.Background(), []cloud.Client{first, second})["vastai"]
	failed = true
	observations := r.batchFetchProviderInstances(context.Background(), []cloud.Client{first, second})
	unknown := observations["vastai"]
	if unknown.err == nil || unknown.instances != nil || unknown.lastGood.observedAt != before.lastGood.observedAt || unknown.lastGood.instances["old"].Status != "exited" {
		t.Fatalf("outage substituted stale facts for a current observation: %+v", unknown)
	}
	if healthy := observations["runpod"]; healthy.err != nil || healthy.instances["healthy"].Status != "running" {
		t.Fatalf("independent provider lost its current observation: %+v", healthy)
	}
	first.ListAllInstancesFunc = func() ([]cloud.Instance, error) { return []cloud.Instance{}, nil }
	recovered := r.batchFetchProviderInstances(context.Background(), []cloud.Client{first})["vastai"]
	if recovered.err != nil || recovered.instances == nil || len(recovered.instances) != 0 || len(recovered.lastGood.instances) != 0 {
		t.Fatalf("confirmed empty recovery retained stale instances: %+v", recovered)
	}
	replacement := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, AccountIdentityVal: "vast-account-b", ListAllInstancesFunc: func() ([]cloud.Instance, error) { return nil, errors.New("different account unavailable") }}
	if replacementObservation := r.batchFetchProviderInstances(context.Background(), []cloud.Client{replacement})["vastai"]; !replacementObservation.lastGood.observedAt.IsZero() {
		t.Fatalf("replacement client inherited another account's facts: %+v", replacementObservation)
	}
	first.ListAllInstancesFunc = func() ([]cloud.Instance, error) { return nil, errors.New("original account unavailable") }
	// The configured Vast account changed to B, so A's facts were retired.
	if retired := r.batchFetchProviderInstances(context.Background(), []cloud.Client{first})["vastai"]; !retired.lastGood.observedAt.IsZero() {
		t.Fatalf("replaced account's observation survived its configured lifetime: %+v", retired)
	}
}

func TestReconcileProviderOutageDoesNotReapFromStaleTerminalListing(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	launches := []int64{}
	addLaunch := func(provider, providerID string) int64 {
		t.Helper()
		id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: provider, GPUSpec: "A100"})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.SetLaunchProviderID(database, id, providerID); err != nil {
			t.Fatal(err)
		}
		return id
	}
	first := addLaunch("vastai", "private-0")
	launches = append(launches, first)
	healthy := addLaunch("runpod", "healthy")
	polls, shows, destroys := 0, 0, 0
	client := &cloud.MockClient{
		ProviderVal:        cloud.ProviderVastai,
		AccountIdentityVal: "vast-account",
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{{ProviderID: "private-0", Status: "exited"}}, nil
		},
		ShowInstanceFunc:    func(string) (*cloud.Instance, error) { shows++; return nil, cloud.ErrInstanceNotFound },
		DestroyInstanceFunc: func(string) error { destroys++; return nil },
	}
	independent := &cloud.MockClient{ProviderVal: cloud.ProviderRunpod, AccountIdentityVal: "runpod-account", ListAllInstancesFunc: func() ([]cloud.Instance, error) {
		return []cloud.Instance{{ProviderID: "healthy", Status: "running"}}, nil
	}}
	r := NewReconciler()
	r.deadConfirmTime = -1
	if seeded := r.batchFetchProviderInstances(context.Background(), []cloud.Client{client})["vastai"]; seeded.lastGood.instances["private-0"].Status != "exited" {
		t.Fatalf("positive control: stale terminal fact was not remembered: %+v", seeded)
	}
	client.ListAllInstancesFunc = func() ([]cloud.Instance, error) { polls++; return nil, errors.New("current batch timed out") }
	singleLaunchPolls := 0
	for _, count := range []int{1, 12} {
		for len(launches) < count {
			launches = append(launches, addLaunch("vastai", fmt.Sprintf("private-%d", len(launches))))
		}
		polls = 0
		if _, err := r.ReconcileLaunches(context.Background(), database, []cloud.Client{client, independent}, nil); err != nil {
			t.Fatal(err)
		}
		if count == 1 {
			singleLaunchPolls = polls
			if singleLaunchPolls == 0 {
				t.Fatal("failed-provider poll instrument did not observe the positive control")
			}
		} else if polls > singleLaunchPolls {
			t.Fatalf("batch calls grew with launch count: one launch=%d, %d launches=%d", singleLaunchPolls, count, polls)
		}
		for _, id := range launches {
			launch, err := db.GetLaunch(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if launch.Status != db.LaunchStatusRunning {
				t.Fatalf("stale terminal or absent listing changed launch %d to %q", id, launch.Status)
			}
			transitions, err := db.GetProviderStatusTransitions(database, id)
			if err != nil {
				t.Fatal(err)
			}
			for _, transition := range transitions {
				if transition.NewStatus == "exited" {
					t.Fatalf("stale provider fact became authoritative for launch %d: %+v", id, transition)
				}
			}
		}
		if shows != 0 || destroys != 0 {
			t.Fatalf("outage per-ID fan-out or destructive action: shows=%d destroys=%d", shows, destroys)
		}
	}
	progress, err := db.GetProviderStatusTransitions(database, healthy)
	if err != nil {
		t.Fatal(err)
	}
	if len(progress) == 0 || progress[len(progress)-1].NewStatus != "running" {
		t.Fatalf("independent provider did not publish its confirmed running observation: %+v", progress)
	}
}

func TestProviderObservationWriteFailureDoesNotPoisonNextObservation(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	database.SetMaxOpenConns(1)
	id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "A100"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec("PRAGMA query_only = ON"); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordProviderStatus(context.Background(), database, id, time.Now(), "", "running"); err == nil {
		t.Fatal("read-only fixture accepted a provider-history write")
	}
	reconciler := NewReconciler()
	reconciler.recordProviderStatusTransition(context.Background(), database, id, "running")
	if _, err := database.Exec("PRAGMA query_only = OFF"); err != nil {
		t.Fatal(err)
	}
	reconciler.recordProviderStatusTransition(context.Background(), database, id, "running")
	transitions, err := db.GetProviderStatusTransitions(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if len(transitions) != 1 || transitions[0].NewStatus != "running" {
		t.Fatalf("recovered storage did not retain the next confirmed provider observation: %+v", transitions)
	}
}

func TestReconcileProviderListingEmptyAndUnsupportedAllowPositiveConfirmation(t *testing.T) {
	for _, mode := range []string{"empty", "unsupported"} {
		t.Run(mode, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "A100"})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetLaunchProviderID(database, id, "confirmed"); err != nil {
				t.Fatal(err)
			}
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				ListAllInstancesFunc: func() ([]cloud.Instance, error) {
					if mode == "unsupported" {
						return nil, nil
					}
					return []cloud.Instance{}, nil
				},
				ShowInstanceFunc: func(string) (*cloud.Instance, error) {
					return &cloud.Instance{ProviderID: "confirmed", Status: "running"}, nil
				},
			}
			if _, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil); err != nil {
				t.Fatal(err)
			}
			transitions, err := db.GetProviderStatusTransitions(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if len(transitions) == 0 || transitions[len(transitions)-1].NewStatus != "running" {
				t.Fatalf("%s batch lost authoritative per-ID confirmation: %+v", mode, transitions)
			}
		})
	}
}

type nonComparableListingClient struct {
	cloud.Client
	account []string
}

type wrappedListingClient struct{ cloud.Client }

func TestProviderListingClientWithUncomparableDynamicIdentity(t *testing.T) {
	polls := 0
	base := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ListAllInstancesFunc: func() ([]cloud.Instance, error) {
		polls++
		return nil, errors.New("unavailable")
	}}
	client := wrappedListingClient{Client: nonComparableListingClient{Client: base, account: []string{"private"}}}
	observation := NewReconciler().batchFetchProviderInstances(context.Background(), []cloud.Client{client})["vastai"]
	if polls != 1 || observation.err == nil || !observation.lastGood.observedAt.IsZero() {
		t.Fatalf("non-cacheable client lost unknown observation: polls=%d observation=%+v", polls, observation)
	}
}

// Once the pass context ends (lost lease or deadline) no further provider
// listing is started.
func TestBatchFetchProviderInstancesStopsAfterContextEnds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	secondListed := false
	first := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ListAllInstancesFunc: func() ([]cloud.Instance, error) {
		cancel()
		return nil, nil
	}}
	second := &cloud.MockClient{ProviderVal: cloud.ProviderRunpod, ListAllInstancesFunc: func() ([]cloud.Instance, error) {
		secondListed = true
		return nil, nil
	}}
	NewReconciler().batchFetchProviderInstances(ctx, []cloud.Client{first, second})
	if secondListed {
		t.Fatal("a provider listing started after the pass context ended")
	}
}
