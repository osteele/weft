package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

type rentalBudgetFixture struct {
	database           *sql.DB
	budgetID, launchID int64
	group              InstanceGroup
	offer              cloud.Offer
	opts               LaunchOpts
}

func newRentalBudgetFixture(t *testing.T) *rentalBudgetFixture {
	t.Helper()
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo budget-fixture", "budget-fixture", "")
	if err != nil {
		t.Fatal(err)
	}
	budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_750_000, 250_000)
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{RentalBudgetID: budget.ID, Status: db.LaunchStatusLaunching, Provider: string(cloud.ProviderVastai)})
	if err != nil {
		t.Fatal(err)
	}
	return &rentalBudgetFixture{database: database, budgetID: budget.ID, launchID: launchID,
		group: InstanceGroup{RentalBudgetID: budget.ID, Jobs: []*db.Job{job}},
		offer: cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "offer-1", GPUName: "RTX 3090", GPUMemGB: 24, NumGPUs: 1, CostPerHour: .06},
		opts:  LaunchOpts{MaxSpendCents: 150}}
}

func (f *rentalBudgetFixture) tracker() *rentalCreateTracker {
	return &rentalCreateTracker{database: f.database, budgetID: f.budgetID, launchID: f.launchID, requestedSpendCents: f.opts.MaxSpendCents, opts: &f.opts}
}

func (f *rentalBudgetFixture) create(client cloud.Client, tracker *rentalCreateTracker) error {
	next := 1
	_, _, _, err := createInstanceWithReplacement(client, func(cloud.Provider) cloud.Client { return client }, f.group, f.offer, cloud.CreateOpts{}, func(string) {}, nil, nil,
		func(map[string]struct{}) (*cloud.Offer, error) {
			next++
			offer := f.offer
			offer.ProviderID = fmt.Sprintf("offer-%d", next)
			return &offer, nil
		}, tracker)
	return err
}

func (f *rentalBudgetFixture) attempts(t *testing.T) []*db.RentalCreateAttempt {
	t.Helper()
	attempts, err := db.ListRentalCreateAttempts(f.database, db.RentalCreateAttemptFilter{BudgetID: f.budgetID})
	if err != nil {
		t.Fatal(err)
	}
	return attempts
}

func TestRentalBudgetPreservesFourCreatesAndOuterReplan(t *testing.T) {
	f := newRentalBudgetFixture(t)
	calls := 0
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai}
	client.CreateInstanceFunc = func(_ string, opts cloud.CreateOpts) (*cloud.Instance, error) {
		calls++
		var matched *db.RentalCreateAttempt
		for _, attempt := range f.attempts(t) {
			if attempt.Label == opts.Label {
				matched = attempt
			}
		}
		if matched == nil || matched.DispatchedAt.IsZero() || matched.ReservationMicros != 1_500_000 {
			t.Fatalf("provider called without its durable dispatched reservation: %+v", matched)
		}
		return nil, &cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: cloud.ErrOfferUnavailable}
	}
	_, _, _, err := runGroupLaunchWithReplan(f.offer, client, 1,
		func(_ cloud.Client, _ cloud.Offer) (int64, error) {
			if calls > 0 {
				id, createErr := db.CreateLaunch(f.database, &db.Launch{RentalBudgetID: f.budgetID, Status: db.LaunchStatusLaunching, Provider: string(cloud.ProviderVastai)})
				if createErr != nil {
					t.Fatal(createErr)
				}
				f.launchID = id
			}
			err := f.create(client, f.tracker())
			return f.launchID, err
		}, func(map[string]struct{}) (*cloud.Offer, error) {
			offer := f.offer
			offer.ProviderID = "fresh-chain"
			return &offer, nil
		},
		func(cloud.Provider) cloud.Client { return client }, func(string) {})
	if !errors.Is(err, cloud.ErrOfferUnavailable) || calls != 8 {
		t.Fatalf("eligible no-allocation creates = %d, error %v; want four per chain and one replan", calls, err)
	}
	for _, attempt := range f.attempts(t) {
		if attempt.State != db.RentalAttemptNoAllocation || attempt.ProviderInstanceID != "" {
			t.Fatalf("rejected allocation remains charged: %+v", attempt)
		}
	}
	balance, err := db.GetRentalBudgetBalance(f.database, f.budgetID)
	if err != nil {
		t.Fatal(err)
	}
	if balance.ExposureMicros != 0 || balance.AvailableMicros != 1_750_000 {
		t.Fatalf("no-allocation attempts consumed authorization: %+v", balance)
	}
}

func TestRentalBudgetUnknownRetainsExposureAndUsesOnlyNormalHeadroom(t *testing.T) {
	for _, succeeds := range []bool{false, true} {
		t.Run(fmt.Sprint("second-succeeds-", succeeds), func(t *testing.T) {
			f := newRentalBudgetFixture(t)
			calls := 0
			client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
				ListAllInstancesFunc: func() ([]cloud.Instance, error) { return []cloud.Instance{}, nil }}
			client.CreateInstanceFunc = func(string, cloud.CreateOpts) (*cloud.Instance, error) {
				calls++
				if succeeds && calls == 2 {
					return &cloud.Instance{ProviderID: "winner"}, nil
				}
				return nil, cloud.ErrProviderCommandTimeout
			}
			err := f.create(client, f.tracker())
			if succeeds && err != nil {
				t.Fatal(err)
			}
			if !succeeds && !errors.Is(err, db.ErrRentalBudgetExceeded) {
				t.Fatalf("expected financial hold after two unknown creates, got %v", err)
			}
			attempts := f.attempts(t)
			if calls != 2 || len(attempts) != 2 {
				t.Fatalf("provider calls/attempts = %d/%d; wanted two funded creates", calls, len(attempts))
			}
			if attempts[0].State != db.RentalAttemptUnknown || attempts[0].ReservationMicros != 1_500_000 || attempts[0].ProvisionalMicros != nil {
				t.Fatalf("empty inventory falsely released unknown create: %+v", attempts[0])
			}
			if attempts[1].ReservationMicros != 250_000 {
				t.Fatalf("replacement did not share remaining normal headroom: %+v", attempts[1])
			}
			balance, err := db.GetRentalBudgetBalance(f.database, f.budgetID)
			if err != nil {
				t.Fatal(err)
			}
			if balance.ReservedMicros != 1_750_000 || balance.AvailableMicros != 0 || balance.BillingCorrectionMicros != 0 {
				t.Fatalf("billing slop funded a create or unknown exposure disappeared: %+v", balance)
			}
			launch, err := db.GetLaunch(f.database, f.launchID)
			if err != nil {
				t.Fatal(err)
			}
			if launch.MaxSpendCents != 25 {
				t.Fatalf("effective replacement cap = %d cents, wanted 25", launch.MaxSpendCents)
			}
		})
	}
}

func TestRentalBudgetKnownAllocatedFailuresRetryWithoutInvoices(t *testing.T) {
	f := newRentalBudgetFixture(t)
	live := map[string]bool{}
	calls := 0
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai}
	client.CreateInstanceFunc = func(string, cloud.CreateOpts) (*cloud.Instance, error) {
		calls++
		id := fmt.Sprintf("allocated-%d", calls)
		live[id] = true
		if calls < 4 {
			return &cloud.Instance{ProviderID: id}, &cloud.CreateError{Disposition: cloud.CreateAllocationKnown, Err: cloud.ErrProviderRejected}
		}
		return &cloud.Instance{ProviderID: id}, nil
	}
	client.DestroyInstanceFunc = func(id string) error { delete(live, id); return nil }
	client.ShowInstanceFunc = func(id string) (*cloud.Instance, error) {
		if live[id] {
			return &cloud.Instance{ProviderID: id, Status: "running"}, nil
		}
		return nil, cloud.ErrInstanceNotFound
	}
	if err := f.create(client, f.tracker()); err != nil {
		t.Fatal(err)
	}
	attempts := f.attempts(t)
	if calls != 4 || len(attempts) != 4 || !live["allocated-4"] || len(live) != 1 {
		t.Fatalf("cleanup/retry did not produce only the final live resource: calls=%d live=%v", calls, live)
	}
	for _, attempt := range attempts[:3] {
		if attempt.State != db.RentalAttemptGone || attempt.ProvisionalMicros == nil || attempt.ActualMicros != nil {
			t.Fatalf("retry required an invoice or lacked positive teardown: %+v", attempt)
		}
	}
}

func TestRentalBudgetDestroyAckWithoutFreshAbsenceRetainsReservation(t *testing.T) {
	f := newRentalBudgetFixture(t)
	calls := 0
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
		DestroyInstanceFunc: func(string) error { return nil },
		ShowInstanceFunc:    func(string) (*cloud.Instance, error) { return nil, nil }}
	client.CreateInstanceFunc = func(string, cloud.CreateOpts) (*cloud.Instance, error) {
		calls++
		if calls == 1 {
			return &cloud.Instance{ProviderID: "uncertain-cleanup"}, &cloud.CreateError{Disposition: cloud.CreateAllocationKnown, Err: cloud.ErrProviderRejected}
		}
		return &cloud.Instance{ProviderID: "winner"}, nil
	}
	if err := f.create(client, f.tracker()); err != nil {
		t.Fatal(err)
	}
	attempts := f.attempts(t)
	if len(attempts) != 2 || attempts[0].State != db.RentalAttemptUnknown || attempts[0].ProvisionalMicros != nil || attempts[0].ProviderInstanceID != "uncertain-cleanup" || attempts[1].ReservationMicros != 250_000 {
		t.Fatalf("ambiguous teardown released exposure or lost identity: %+v", attempts)
	}
}

type rentalBudgetBillingClient struct {
	*cloud.MockClient
	bills map[string]cloud.InstanceBilling
}

func (c *rentalBudgetBillingClient) GetInstanceBilling(context.Context, []string, time.Time) (map[string]cloud.InstanceBilling, error) {
	return c.bills, nil
}

func TestRentalBudgetActualReplacesProvisionalAndBlocksLateOverrun(t *testing.T) {
	f := newRentalBudgetFixture(t)
	client := &rentalBudgetBillingClient{MockClient: &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
		DestroyInstanceFunc: func(string) error { return nil },
		ShowInstanceFunc:    func(string) (*cloud.Instance, error) { return nil, cloud.ErrInstanceNotFound }}}
	tracker := f.tracker()
	var opts cloud.CreateOpts
	if err := tracker.reserve(client, f.offer, &opts); err != nil {
		t.Fatal(err)
	}
	if err := tracker.dispatched(); err != nil {
		t.Fatal(err)
	}
	if err := tracker.finish(client, &cloud.Instance{ProviderID: "billed"}, cloud.ErrProviderRejected); !errors.Is(err, cloud.ErrProviderRejected) {
		t.Fatal(err)
	}
	attempt := f.attempts(t)[0]
	if attempt.ProvisionalMicros == nil {
		t.Fatal("positive-gone attempt lacks provisional cost")
	}
	actual := *attempt.ProvisionalMicros + 300_000
	client.bills = map[string]cloud.InstanceBilling{"billed": {ProviderInstanceID: "billed", TotalMicros: actual, Source: "fixture invoices-v1", ObservedAt: time.Now().UTC()}}
	for range 2 {
		if err := ReconcileRentalBudgets(context.Background(), f.database, []cloud.Client{client}, f.budgetID); err != nil {
			t.Fatal(err)
		}
	}
	balance, err := db.GetRentalBudgetBalance(f.database, f.budgetID)
	if err != nil {
		t.Fatal(err)
	}
	if balance.ActualMicros != actual || balance.ExposureMicros != actual || balance.AdmissionUsedMicros != *attempt.ProvisionalMicros || balance.BillingCorrectionMicros != 300_000 || balance.AvailableMicros != 0 {
		t.Fatalf("actual double-counted/clamped or shared slop refreshed: %+v", balance)
	}
	if err := f.tracker().reserve(client, f.offer, &opts); !errors.Is(err, db.ErrRentalBudgetExceeded) {
		t.Fatalf("late overrun admitted another paid create: %v", err)
	}
}

func TestRentalBudgetOrphanSweepPreservesProvisionalUntilExplicitBillingSync(t *testing.T) {
	f := newRentalBudgetFixture(t)
	client := &rentalBudgetBillingClient{
		MockClient: &cloud.MockClient{
			ProviderVal:          cloud.ProviderVastai,
			ListAllInstancesFunc: func() ([]cloud.Instance, error) { return nil, nil },
			DestroyInstanceFunc:  func(string) error { return nil },
			ShowInstanceFunc:     func(string) (*cloud.Instance, error) { return nil, cloud.ErrInstanceNotFound },
		},
		bills: map[string]cloud.InstanceBilling{
			"explicit-billing": {
				ProviderInstanceID: "explicit-billing", TotalMicros: 40_000,
				Source: "fixture invoices-v1", ObservedAt: time.Now().UTC(),
			},
		},
	}
	tracker := f.tracker()
	var opts cloud.CreateOpts
	if err := tracker.reserve(client, f.offer, &opts); err != nil {
		t.Fatal(err)
	}
	if err := tracker.dispatched(); err != nil {
		t.Fatal(err)
	}
	if err := tracker.finish(client, &cloud.Instance{ProviderID: "explicit-billing"}, cloud.ErrProviderRejected); !errors.Is(err, cloud.ErrProviderRejected) {
		t.Fatal(err)
	}
	before := f.attempts(t)[0]
	if before.State != db.RentalAttemptGone || before.ProvisionalMicros == nil {
		t.Fatalf("fixture did not settle its positively observed allocation: %+v", before)
	}
	if _, err := SweepOrphanedInstances(context.Background(), f.database, []cloud.Client{client}); err != nil {
		t.Fatal(err)
	}
	afterSweep := f.attempts(t)[0]
	balance, err := db.GetRentalBudgetBalance(f.database, f.budgetID)
	if err != nil {
		t.Fatal(err)
	}
	if afterSweep.ActualMicros != nil || balance.ExposureMicros != *before.ProvisionalMicros {
		t.Fatalf("automatic orphan sweep replaced provisional exposure with provider billing: attempt=%+v balance=%+v", afterSweep, balance)
	}
	if err := ReconcileRentalBudgets(context.Background(), f.database, []cloud.Client{client}, f.budgetID); err != nil {
		t.Fatal(err)
	}
	afterSync := f.attempts(t)[0]
	balance, err = db.GetRentalBudgetBalance(f.database, f.budgetID)
	if err != nil {
		t.Fatal(err)
	}
	if afterSync.ActualMicros == nil || *afterSync.ActualMicros != 40_000 || balance.ActualMicros != 40_000 || balance.ExposureMicros != 40_000 {
		t.Fatalf("explicit synchronization failed to observe the available provider charge: attempt=%+v balance=%+v", afterSync, balance)
	}
}

func TestRentalBudgetSweepPreservesInFlightAttemptIdentity(t *testing.T) {
	f := newRentalBudgetFixture(t)
	tracker := f.tracker()
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai}
	var opts cloud.CreateOpts
	if err := tracker.reserve(client, f.offer, &opts); err != nil {
		t.Fatal(err)
	}
	if err := tracker.dispatched(); err != nil {
		t.Fatal(err)
	}
	live := true
	client.ListAllInstancesFunc = func() ([]cloud.Instance, error) {
		return []cloud.Instance{{Provider: cloud.ProviderVastai, ProviderID: "in-flight", Label: opts.Label, Status: "running"}}, nil
	}
	client.DestroyInstanceFunc = func(string) error { live = false; return nil }
	if _, err := SweepOrphanedInstances(context.Background(), f.database, []cloud.Client{client}); err != nil {
		t.Fatal(err)
	}
	attempt := f.attempts(t)[0]
	if !live || attempt.ProviderInstanceID != "in-flight" || attempt.State != db.RentalAttemptAllocated {
		t.Fatalf("unique attempt label caused healthy in-flight destruction or lost custody: live=%v attempt=%+v", live, attempt)
	}
}

func TestRentalBudgetMeteringUsesDispatchAndConservativeIntegerCeiling(t *testing.T) {
	start := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name    string
		rate    int64
		elapsed time.Duration
		want    int64
		bad     bool
	}{
		{"submicro", 3_600, time.Nanosecond, 1, false},
		{"exact", 3_600, time.Second, 1, false},
		{"large-rate", math.MaxInt64, time.Nanosecond, 2_562_048, false},
		{"largest-exact", math.MaxInt64, time.Hour, math.MaxInt64, false},
		{"overflow", math.MaxInt64, time.Hour + time.Nanosecond, 0, true},
		{"clock-backwards", 3_600, -time.Second, 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempt := &db.RentalCreateAttempt{ID: 1, HourlyRateMicros: tc.rate, CreatedAt: start.Add(-24 * time.Hour), DispatchedAt: start}
			got, err := provisionalRentalCharge(attempt, start.Add(tc.elapsed))
			if tc.bad {
				if err == nil {
					t.Fatalf("accepted invalid metering: %d", got)
				}
				return
			}
			if err != nil || got != tc.want {
				t.Fatalf("metered = %d, %v; want %d", got, err, tc.want)
			}
		})
	}
}

func TestRentalBudgetFractionalCentHourlyRateEnforcesPrimaryReservation(t *testing.T) {
	f := newRentalBudgetFixture(t)
	f.opts.MaxSpendCents = 1
	f.offer.CostPerHour = .001
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
		return &cloud.Instance{ProviderID: "primary"}, nil
	}}
	tracker := f.tracker()
	if err := f.create(client, tracker); err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(f.database, f.launchID, "primary"); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchStatus(f.database, f.launchID, db.LaunchStatusRunning, "", ""); err != nil {
		t.Fatal(err)
	}
	launch, err := db.GetLaunch(f.database, f.launchID)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		elapsed time.Duration
		reached bool
	}{{9 * time.Hour, false}, {11 * time.Hour, true}} {
		state := &SyncedState{}
		params := state.CheckParams(f.database, launch, nil, f.group.Jobs, nil, JobState{}, ProviderObservation{Inst: &cloud.Instance{ProviderID: "primary", Status: "running"}}, SurvivalThresholds{}, tracker.attempt.DispatchedAt.Add(tc.elapsed))
		action := NewReconciler().CheckInstance(params)
		if (action.Kind == ActionSpendCapReached) != tc.reached {
			t.Fatalf("fractional-cent metering at %s: action=%s metered=%d cap=%d", tc.elapsed, action.Kind, params.RentalBudgetMeteredMicros, params.RentalBudgetReservationMicros)
		}
	}
}

func TestRentalBudgetReuseDoesNotCrossAuthorizationScopes(t *testing.T) {
	for _, tc := range []struct{ job, launch int64 }{{1, 0}, {0, 1}, {1, 2}, {-1, 0}} {
		job := &db.Job{RentalBudgetID: tc.job}
		instance := InstanceCapacity{Instance: &db.Launch{RentalBudgetID: tc.launch}}
		ok, _, code := matchJobToInstance(job, instance, nil)
		if ok || code != MismatchRentalBudgetScope {
			t.Fatalf("cross-scope reuse admitted job=%d rental=%d: ok=%v code=%s", tc.job, tc.launch, ok, code)
		}
	}
}

func TestRentalBudgetMissingProviderIsUnknownRatherThanSynced(t *testing.T) {
	f := newRentalBudgetFixture(t)
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
		DestroyInstanceFunc: func(string) error { return nil },
		ShowInstanceFunc:    func(string) (*cloud.Instance, error) { return nil, cloud.ErrInstanceNotFound }}
	tracker := f.tracker()
	var opts cloud.CreateOpts
	if err := tracker.reserve(client, f.offer, &opts); err != nil {
		t.Fatal(err)
	}
	if err := tracker.dispatched(); err != nil {
		t.Fatal(err)
	}
	if err := tracker.finish(client, &cloud.Instance{ProviderID: "awaiting-provider"}, cloud.ErrProviderRejected); !errors.Is(err, cloud.ErrProviderRejected) {
		t.Fatal(err)
	}
	before := f.attempts(t)[0]
	if before.ProvisionalMicros == nil {
		t.Fatal("positive teardown did not settle conservative cost")
	}
	if err := ReconcileRentalBudgets(context.Background(), f.database, nil, f.budgetID); err == nil {
		t.Fatal("missing provider was silently reported as synchronized")
	}
	after := f.attempts(t)[0]
	if after.ActualMicros != nil || after.ProvisionalMicros == nil || *after.ProvisionalMicros != *before.ProvisionalMicros {
		t.Fatalf("unavailable provider fabricated actual cost or changed provisional evidence: %+v", after)
	}
}

func TestRentalBudgetAuthorizationHoldDoesNotInventRunawaySpend(t *testing.T) {
	for _, disposition := range []string{"not_dispatched", "confirmed_no_allocation", "unknown"} {
		t.Run(disposition, func(t *testing.T) {
			f := newRentalBudgetFixture(t)
			if err := db.SetJobLaunchID(f.database, f.group.Jobs[0].ID, f.launchID); err != nil {
				t.Fatal(err)
			}
			now := time.Now().Unix()
			if disposition != "not_dispatched" {
				tracker := f.tracker()
				createOpts := cloud.CreateOpts{}
				client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai}
				if err := tracker.reserve(client, f.offer, &createOpts); err != nil {
					t.Fatal(err)
				}
				if err := tracker.dispatched(); err != nil {
					t.Fatal(err)
				}
				if disposition == "confirmed_no_allocation" {
					if err := db.ReleaseRentalAttemptNoAllocation(f.database, tracker.attempt.ID, "explicit provider rejection"); err != nil {
						t.Fatal(err)
					}
				} else {
					if err := db.RecordRentalAttemptUnknown(f.database, tracker.attempt.ID, "transport timeout"); err != nil {
						t.Fatal(err)
					}
				}
			}
			if err := db.UpdateLaunchStatus(f.database, f.launchID, db.LaunchStatusCancelled); err != nil {
				t.Fatal(err)
			}
			if _, err := f.database.Exec(`UPDATE launches SET created_at=?,launched_at=?,ended_at=?,cost_per_hour_cents=100 WHERE id=?`, now-3600, now-3600, now, f.launchID); err != nil {
				t.Fatal(err)
			}
			if _, err := f.database.Exec(`UPDATE job_attempts SET cloud_outcome=?,end_time=? WHERE job_id=? AND launch_id=? AND end_time IS NULL`, db.AttemptOutcomeCancelled, now, f.group.Jobs[0].ID, f.launchID); err != nil {
				t.Fatal(err)
			}
			metrics, err := queryRunawayMetrics(f.database, 0, []int64{f.group.Jobs[0].ID}, now-7200, now)
			if err != nil {
				t.Fatal(err)
			}
			want := 0
			if disposition == "unknown" {
				want = 100
			}
			if metrics.SpendCents != want {
				t.Fatalf("%s: runaway spend=%d; want %d", disposition, metrics.SpendCents, want)
			}
		})
	}
}

func TestRentalBudgetPrimaryTeardownSettlesImmediately(t *testing.T) {
	for _, tc := range []struct {
		name    string
		elapsed time.Duration
		unknown bool
	}{{"completed", time.Hour, false}, {"already-gone", time.Hour, false}, {"over-reservation", 30 * time.Hour, false}, {"absence-unknown", time.Hour, true}} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRentalBudgetFixture(t)
			dispatched := time.Now().UTC().Add(-tc.elapsed)
			attemptID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
				BudgetID: f.budgetID, LaunchID: f.launchID, ReservationKey: "primary",
				Provider: string(cloud.ProviderVastai), Label: "weft/primary",
				ReservationMicros: 1_500_000, HourlyRateMicros: 60_000,
				CreatedAt: dispatched.Add(-time.Second),
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.MarkRentalAttemptDispatched(f.database, attemptID, dispatched); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordRentalAttemptAllocation(f.database, attemptID, "primary"); err != nil {
				t.Fatal(err)
			}
			if err := db.SetLaunchProviderID(f.database, f.launchID, "primary"); err != nil {
				t.Fatal(err)
			}
			launch, err := db.GetLaunch(f.database, f.launchID)
			if err != nil {
				t.Fatal(err)
			}
			destroyed := false
			client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
				DestroyInstanceFunc: func(string) error { destroyed = true; return nil },
				ShowInstanceFunc: func(string) (*cloud.Instance, error) {
					if !destroyed {
						t.Fatal("absence polled before destroy acknowledgement")
					}
					if tc.unknown {
						return nil, cloud.ErrProviderCommandTimeout
					}
					return nil, cloud.ErrInstanceNotFound
				},
			}
			action := InstanceAction{Kind: ActionGraceExpired, TerminalStatus: db.LaunchStatusCompleted,
				TerminationReason: db.TerminationReasonCompleted, DestroyProvider: true}
			if tc.name == "over-reservation" {
				action.Kind, action.TerminalStatus, action.TerminationReason = ActionSpendCapReached, db.LaunchStatusFailed, db.TerminationReasonSpendCapReached
			}
			if tc.name == "already-gone" {
				action.Kind, action.DestroyProvider = ActionProviderDead, false
				client.DestroyInstanceFunc = func(string) error { destroyed = true; return cloud.ErrInstanceNotFound }
			}
			if _, terminated := ExecuteAction(context.Background(), f.database, client, launch, action); !terminated {
				t.Fatal("acknowledged teardown did not terminate launch")
			}
			attempt, err := db.GetRentalCreateAttempt(f.database, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			balance, err := db.GetRentalBudgetBalance(f.database, f.budgetID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.unknown {
				if attempt.State != db.RentalAttemptUnknown || attempt.ProvisionalMicros != nil || balance.ReservedMicros != 1_500_000 {
					t.Fatalf("unconfirmed absence released exposure: attempt=%+v balance=%+v", attempt, balance)
				}
				return
			}
			minimum := int64(tc.elapsed/time.Hour) * 60_000
			if attempt.State != db.RentalAttemptGone || attempt.ProvisionalMicros == nil ||
				*attempt.ProvisionalMicros < minimum || *attempt.ProvisionalMicros >= minimum+10_000 || balance.ReservedMicros != 0 {
				t.Fatalf("primary teardown left or inflated reservation: attempt=%+v balance=%+v", attempt, balance)
			}
			before := *attempt.ProvisionalMicros
			client.DestroyInstanceFunc = func(string) error { t.Fatal("settled primary destroyed again"); return nil }
			if err := recoverRentalCreates(context.Background(), f.database, []cloud.Client{client}, f.budgetID); err != nil {
				t.Fatal(err)
			}
			after, err := db.GetRentalCreateAttempt(f.database, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			if after.ProvisionalMicros == nil || *after.ProvisionalMicros != before || !after.AbsentObservedAt.Equal(attempt.AbsentObservedAt) {
				t.Fatalf("later recovery changed settled evidence: before=%+v after=%+v", attempt, after)
			}
		})
	}
}

func TestRentalBudgetTeardownUsesExactAllocatedIdentityWithoutLaunchColumn(t *testing.T) {
	for _, variation := range []string{"exact", "provider", "provider-id", "launch", "budget"} {
		t.Run(variation, func(t *testing.T) {
			f := newRentalBudgetFixture(t)
			// Keep budget and launch identifiers in distinct namespaces.
			launchID, err := db.CreateLaunch(f.database, &db.Launch{
				RentalBudgetID: f.budgetID, Status: db.LaunchStatusLaunching, Provider: string(cloud.ProviderVastai),
			})
			if err != nil {
				t.Fatal(err)
			}
			dispatched := time.Now().UTC().Add(-time.Hour)
			attemptID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
				BudgetID: f.budgetID, LaunchID: launchID, ReservationKey: "known-destroy",
				Provider: string(cloud.ProviderVastai), Label: "weft/known-destroy",
				ReservationMicros: 1_500_000, HourlyRateMicros: 60_000,
				CreatedAt: dispatched.Add(-time.Second),
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.MarkRentalAttemptDispatched(f.database, attemptID, dispatched); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordRentalAttemptAllocation(f.database, attemptID, "owned-allocation"); err != nil {
				t.Fatal(err)
			}
			launch, err := db.GetLaunch(f.database, launchID)
			if err != nil {
				t.Fatal(err)
			}
			if launch.EffectiveProviderID() != "" {
				t.Fatal("test requires the provider identity to exist only in create-attempt custody")
			}
			budgetID, candidateLaunchID, providerID := f.budgetID, launchID, "owned-allocation"
			provider := cloud.ProviderVastai
			switch variation {
			case "provider":
				provider = cloud.ProviderRunpod
			case "provider-id":
				providerID = "unowned-allocation"
			case "launch":
				candidateLaunchID++
			case "budget":
				budgetID++
			}
			shows := 0
			client := &cloud.MockClient{ProviderVal: provider,
				ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
					shows++
					if variation != "exact" || id != "owned-allocation" {
						t.Fatalf("queried a resource without exact budget/launch/provider custody: %s", id)
					}
					return nil, cloud.ErrInstanceNotFound
				},
			}
			err = SettleRentalTeardown(context.Background(), f.database, client, budgetID, candidateLaunchID, providerID, time.Now().UTC())
			attempt, getErr := db.GetRentalCreateAttempt(f.database, attemptID)
			if getErr != nil {
				t.Fatal(getErr)
			}
			balance, balanceErr := db.GetRentalBudgetBalance(f.database, f.budgetID)
			if balanceErr != nil {
				t.Fatal(balanceErr)
			}
			if variation != "exact" {
				if err == nil || shows != 0 || attempt.ProvisionalMicros != nil || balance.ReservedMicros != 1_500_000 {
					t.Fatalf("mismatched custody released or queried an allocation: error=%v shows=%d attempt=%+v balance=%+v", err, shows, attempt, balance)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if shows != 1 || attempt.State != db.RentalAttemptGone || attempt.ProvisionalMicros == nil ||
				*attempt.ProvisionalMicros < 60_000 || *attempt.ProvisionalMicros >= 70_000 || balance.ReservedMicros != 0 ||
				balance.ExposureMicros != *attempt.ProvisionalMicros {
				t.Fatalf("exact allocated identity did not settle conservatively: shows=%d attempt=%+v balance=%+v", shows, attempt, balance)
			}
		})
	}
}

func TestRentalBudgetZeroTeardownRetainsUnknownObservation(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	f.makeAllocated(t)
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			return nil, context.DeadlineExceeded
		},
	}
	err := SettleRentalTeardown(context.Background(), f.database, client, 0, f.launchID, f.providerID, f.destroyed)
	attempt := f.attempt(t)
	if err == nil || attempt.State != db.RentalAttemptUnknown || attempt.ProviderInstanceID != f.providerID ||
		!attempt.DestroySucceededAt.IsZero() || !attempt.AbsentObservedAt.IsZero() || attempt.ProvisionalMicros != nil {
		t.Fatalf("unknown provider observation released unbudgeted custody: attempt=%+v error=%v", attempt, err)
	}
}

func TestRentalBudgetMeterAvailabilityPreservesSpendCap(t *testing.T) {
	for _, tc := range []struct {
		name                 string
		rate, cap            int
		reservation, metered int64
		reached, terminal    bool
	}{
		{name: "missing custody over cap", rate: 100, cap: 150, reached: true},
		{name: "missing custody under cap", rate: 100, cap: 300},
		{name: "unknown legacy rate", cap: 150},
		{name: "exact budget meter preserves independent instance cap", rate: 100, cap: 150, reservation: 1500000, metered: 500000, reached: true},
		{name: "exact meter reaches reservation", cap: 150, reservation: 1500000, metered: 1500000, reached: true},
		{name: "terminal launch", rate: 100, cap: 150, terminal: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRentalBudgetFixture(t)
			if err := db.SetLaunchProviderID(f.database, f.launchID, "allocated"); err != nil {
				t.Fatal(err)
			}
			if err := db.SetLaunchMaxSpendCents(f.database, f.launchID, tc.cap); err != nil {
				t.Fatal(err)
			}
			launch, err := db.GetLaunch(f.database, f.launchID)
			if err != nil {
				t.Fatal(err)
			}
			now := time.Now().UTC()
			started := now.Add(-2 * time.Hour).Unix()
			launch.Status, launch.LaunchedAt, launch.CostPerHourCents = db.LaunchStatusRunning, &started, tc.rate
			if tc.terminal {
				launch.Status = db.LaunchStatusCompleted
			}
			params := CheckInstanceParams{
				CI: launch, ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning},
				InstancePhase: "running:531", HeartbeatAge: time.Second,
				JobState: JobState{HasStartedJob: true}, Now: now,
			}
			populateRentalBudgetSpend(f.database, &params)
			params.RentalBudgetReservationMicros, params.RentalBudgetMeteredMicros = tc.reservation, tc.metered
			action := (&Reconciler{}).CheckInstance(params)
			if got := action.Kind == ActionSpendCapReached; got != tc.reached {
				t.Fatalf("spend cap reached=%v want=%v: %+v", got, tc.reached, action)
			}
			if tc.reached && (!action.DestroyProvider || action.ResetJobs) {
				t.Fatalf("spend cap must stop the rental without requeueing: %+v", action)
			}
		})
	}
}

type cancelOnBillingClient struct {
	*cloud.MockClient
	cancel      context.CancelFunc
	billingCall int
}

func (c *cancelOnBillingClient) Provider() cloud.Provider {
	c.cancel()
	return cloud.ProviderVastai
}

func (c *cancelOnBillingClient) GetInstanceBilling(context.Context, []string, time.Time) (map[string]cloud.InstanceBilling, error) {
	c.billingCall++
	return nil, nil
}

func TestReconcileRentalBudgetsCancellationSkipsBilling(t *testing.T) {
	f := newRentalBudgetFixture(t)
	now := time.Now().UTC()
	attemptID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
		BudgetID: f.budgetID, LaunchID: f.launchID, ReservationKey: "cancel-before-billing",
		Provider: string(cloud.ProviderVastai), Label: "weft/cancel-before-billing",
		ReservationMicros: 1_500_000, HourlyRateMicros: 60_000, CreatedAt: now.Add(-time.Hour),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkRentalAttemptDispatched(f.database, attemptID, now.Add(-time.Minute)); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptAllocation(f.database, attemptID, "cancel-before-billing"); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptGone(f.database, attemptID, now.Add(-time.Second), now, 1_000); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	client := &cancelOnBillingClient{
		MockClient: &cloud.MockClient{ProviderVal: cloud.ProviderVastai},
		cancel:     cancel,
	}
	err = ReconcileRentalBudgets(ctx, f.database, []cloud.Client{client}, f.budgetID)
	if !errors.Is(err, context.Canceled) || client.billingCall != 0 {
		t.Fatalf("ReconcileRentalBudgets error = %v, billing calls = %d; want canceled with no billing request", err, client.billingCall)
	}
}
