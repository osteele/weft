package campaign

import (
	"context"
	"errors"
	"math"
	"reflect"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestBudgetedInterruptibleBidRaisePersistsConservativeRateBeforeProviderCall(t *testing.T) {
	for _, reject := range []bool{false, true} {
		t.Run(map[bool]string{false: "accepted", true: "provider-uncertain"}[reject], func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo bid-budget", "bid-budget", "")
			if err != nil {
				t.Fatal(err)
			}
			budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_750_000, 250_000)
			if err != nil {
				t.Fatal(err)
			}
			bid, onDemand := 14, 20
			launchedAt := time.Now().Add(-3 * time.Hour).Unix()
			launchID, err := db.CreateLaunch(database, &db.Launch{RentalBudgetID: budget.ID, Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090", CostPerHourCents: bid, InstanceType: cloud.InstanceTypeInterruptible, MaxBidPriceCents: &bid, OnDemandRefCents: &onDemand, CreatedAt: launchedAt, LaunchedAt: &launchedAt})
			if err != nil {
				t.Fatal(err)
			}
			const providerID = "budgeted-rescue-instance"
			if err := db.SetLaunchProviderID(database, launchID, providerID); err != nil {
				t.Fatal(err)
			}
			started := time.Now().Add(-5 * time.Minute).UTC().Truncate(time.Second)
			attempt := &db.RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "rescue-attempt", Label: "rescue-attempt", Provider: "vastai", ReservationMicros: 300_000, HourlyRateMicros: 140_000, CreatedAt: time.Unix(launchedAt, 0).UTC()}
			attemptID, err := db.ReserveRentalCreateAttempt(database, attempt)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.MarkRentalAttemptDispatched(database, attemptID, started); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordRentalAttemptAllocation(database, attemptID, providerID); err != nil {
				t.Fatal(err)
			}
			siblingID, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
				BudgetID: budget.ID, LaunchID: launchID, Provider: "vastai",
				ReservationKey: "sibling", Label: "sibling", ReservationMicros: 50_000,
				HourlyRateMicros: 70_000, CreatedAt: started,
			})
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			mockClient := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
				ListAllInstancesFunc: func() ([]cloud.Instance, error) {
					return []cloud.Instance{{ProviderID: providerID, Status: cloud.ProviderStatusStopped}}, nil
				},
				ChangeBidFunc: func(id string, price float64) error {
					calls++
					if id != providerID || price != .20 {
						t.Fatalf("ChangeBid(%q, %v), want exact custody and $0.20", id, price)
					}
					bound, e := db.GetRentalCreateAttempt(database, attemptID)
					if e != nil {
						t.Fatalf("read durable attempt in provider callback: %v", e)
					}
					if bound.HourlyRateMicros < 200_000 {
						t.Fatalf("provider mutation preceded durable conservative rate: %+v", bound)
					}
					if bound.ReservationMicros != 300_000 || bound.BudgetID != budget.ID || bound.LaunchID != launchID || bound.ProviderInstanceID != providerID {
						t.Fatalf("price commitment changed authorization or custody: %+v", bound)
					}
					if reject {
						return errors.New("provider timed out after bid request")
					}
					return nil
				},
			}
			result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{mockClient}, nil)
			if err != nil {
				t.Fatalf("reconcile: %v", err)
			}
			if calls != 1 {
				t.Fatalf("ChangeBid calls = %d, want 1", calls)
			}
			if (result.BidsRaised == 1) == reject {
				t.Fatalf("BidsRaised = %d, provider rejected=%v", result.BidsRaised, reject)
			}
			bound, err := db.GetRentalCreateAttempt(database, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			if bound.HourlyRateMicros < 200_000 || bound.ReservationMicros != 300_000 {
				t.Fatalf("raise/rejection did not retain higher ceiling and fixed R: %+v", bound)
			}
			// Advance this fixture's elapsed-time origin after the affordable raise.
			started = time.Now().Add(-2 * time.Hour).UTC().Truncate(time.Second)
			if _, err := database.Exec(`UPDATE rental_create_attempts SET dispatched_at=? WHERE id=?`, started, attemptID); err != nil {
				t.Fatal(err)
			}
			bound, err = db.GetRentalCreateAttempt(database, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			settledAt := time.Now().UTC()
			wantP, err := provisionalRentalCharge(bound, settledAt)
			if err != nil {
				t.Fatal(err)
			}
			if wantP < 400_000 {
				t.Fatalf("metered/provisional charge %d did not include two hours at raised rate", wantP)
			}
			liveLaunch, err := db.GetLaunch(database, launchID)
			if err != nil {
				t.Fatal(err)
			}
			meterNow := settledAt
			params := CheckInstanceParams{CI: liveLaunch, ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning}, Now: meterNow, HeartbeatAge: time.Second, JobState: JobState{HasStartedJob: true}}
			populateRentalBudgetSpend(database, &params)
			if params.RentalBudgetMeteredMicros < 400_000 || params.RentalBudgetReservationMicros != 300_000 {
				t.Fatalf("live meter did not charge raised rate across unchanged R: %+v", params)
			}
			action := (&Reconciler{}).CheckInstance(params)
			if action.Kind != ActionSpendCapReached {
				t.Fatalf("raised-rate meter did not trip reserved spend cap: %+v", action)
			}
			teardownClient := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
				DestroyInstanceFunc: func(id string) error {
					if id != providerID {
						t.Fatalf("destroyed unrelated allocation %q", id)
					}
					return nil
				},
				ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
					if id != providerID {
						t.Fatalf("showed unrelated allocation %q", id)
					}
					return nil, cloud.ErrInstanceNotFound
				},
			}
			if err := SettleRentalTeardown(context.Background(), database, teardownClient, budget.ID, launchID, providerID, time.Time{}); err != nil {
				t.Fatalf("settle positive gone evidence: %v", err)
			}
			settled, err := db.GetRentalCreateAttempt(database, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			if settled.State != db.RentalAttemptGone || settled.ProvisionalMicros == nil || *settled.ProvisionalMicros < 400_000 {
				t.Fatalf("teardown settled stale creation rate instead of conservative P: %+v", settled)
			}
			balance, err := db.GetRentalBudgetBalance(database, budget.ID)
			if err != nil {
				t.Fatal(err)
			}
			if balance.TargetMicros != 1_750_000 || balance.BillingSlopMicros != 250_000 ||
				balance.AvailableMicros != balance.TargetMicros-*settled.ProvisionalMicros-50_000 {
				t.Fatalf("replacement headroom did not account for raised-rate P: balance=%+v attempt=%+v", balance, settled)
			}
			sibling, err := db.GetRentalCreateAttempt(database, siblingID)
			if err != nil {
				t.Fatal(err)
			}
			if sibling.HourlyRateMicros != 70_000 || sibling.ReservationMicros != 50_000 || sibling.State != db.RentalAttemptReserved {
				t.Fatalf("bid mutation changed sibling authorization: %+v", sibling)
			}
			replacementID, err := db.CreateLaunch(database, &db.Launch{
				RentalBudgetID: budget.ID, Provider: "vastai", Status: db.LaunchStatusLaunching,
			})
			if err != nil {
				t.Fatal(err)
			}
			// Old P=.28 plus sibling R=.05 would admit R=1.40 under B=1.75;
			// the raised-rate P>=.40 must refuse that same replacement.
			_, err = db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
				BudgetID: budget.ID, LaunchID: replacementID, Provider: "vastai",
				ReservationKey: "replacement", Label: "replacement", ReservationMicros: 1_400_000,
				HourlyRateMicros: 140_000, CreatedAt: time.Now().UTC(),
			})
			if !errors.Is(err, db.ErrRentalBudgetExceeded) {
				t.Fatalf("replacement spent headroom released by stale P: %v", err)
			}
		})
	}
}

func TestBudgetedBidRateCeilingDoesNotDecreaseForLowerRescueTarget(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo monotone", "bid-monotone", "")
	if err != nil {
		t.Fatal(err)
	}
	budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_000_000, 0)
	if err != nil {
		t.Fatal(err)
	}
	bid, onDemand := 20, 25
	launchedAt := time.Now().Add(-time.Hour).Unix()
	launchID, err := db.CreateLaunch(database, &db.Launch{RentalBudgetID: budget.ID, Status: db.LaunchStatusRunning, Provider: "vastai", InstanceType: cloud.InstanceTypeInterruptible, CostPerHourCents: bid, MaxBidPriceCents: &bid, OnDemandRefCents: &onDemand, CreatedAt: launchedAt, LaunchedAt: &launchedAt})
	if err != nil {
		t.Fatal(err)
	}
	const providerID = "monotone-rescue"
	if err := db.SetLaunchProviderID(database, launchID, providerID); err != nil {
		t.Fatal(err)
	}
	started := time.Now().Add(-time.Minute).UTC().Truncate(time.Second)
	attempt := &db.RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "monotone", Label: "monotone", Provider: "vastai", ReservationMicros: 900_000, HourlyRateMicros: 300_000, CreatedAt: started.Add(-time.Minute)}
	id, err := db.ReserveRentalCreateAttempt(database, attempt)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkRentalAttemptDispatched(database, id, started); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptAllocation(database, id, providerID); err != nil {
		t.Fatal(err)
	}
	calls := 0
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ListAllInstancesFunc: func() ([]cloud.Instance, error) {
		return []cloud.Instance{{ProviderID: providerID, Status: cloud.ProviderStatusStopped}}, nil
	}, ChangeBidFunc: func(string, float64) error { calls++; return nil }}
	if _, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("funded lower target was not sent: calls=%d", calls)
	}
	got, err := db.GetRentalCreateAttempt(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.HourlyRateMicros != 300_000 {
		t.Fatalf("lower rescue target reduced prior ceiling: %+v", got)
	}
}

func TestBudgetedBidRescueFencesUnfundedOrUnownedMutations(t *testing.T) {
	for _, variation := range []string{
		"missing", "wrong-budget", "wrong-launch", "wrong-provider", "wrong-allocation",
		"unknown", "gone", "undispatched", "unknown-rate", "backward-clock",
		"raised-ceiling-exhausted", "same-ceiling-exhausted", "higher-ceiling-exhausted",
		"unrepresentable-quote", "exposure-overflow", "write-failed", "write-ignored",
	} {
		t.Run(variation, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo fenced-bid", "fenced-bid", "")
			if err != nil {
				t.Fatal(err)
			}
			budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_750_000, 250_000)
			if err != nil {
				t.Fatal(err)
			}
			bid, target := 14, 20
			launchedAt := time.Now().Add(-time.Minute).Unix()
			launchID, err := db.CreateLaunch(database, &db.Launch{
				RentalBudgetID: budget.ID, Status: db.LaunchStatusRunning, Provider: "vastai",
				InstanceType: cloud.InstanceTypeInterruptible, CostPerHourCents: bid,
				MaxBidPriceCents: &bid, OnDemandRefCents: &target, CreatedAt: launchedAt, LaunchedAt: &launchedAt,
			})
			if err != nil {
				t.Fatal(err)
			}
			const providerID = "fenced-allocation"
			if err := db.SetLaunchProviderID(database, launchID, providerID); err != nil {
				t.Fatal(err)
			}
			started := time.Now().Add(-time.Minute).UTC()
			attemptID, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
				BudgetID: budget.ID, LaunchID: launchID, Provider: "vastai",
				ReservationKey: "fenced", Label: "fenced", ReservationMicros: 300_000,
				HourlyRateMicros: 140_000, CreatedAt: started.Add(-3 * time.Hour),
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.MarkRentalAttemptDispatched(database, attemptID, started); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordRentalAttemptAllocation(database, attemptID, providerID); err != nil {
				t.Fatal(err)
			}
			switch variation {
			case "missing":
				_, err = database.Exec(`DELETE FROM rental_create_attempts WHERE id=?`, attemptID)
			case "wrong-budget":
				otherJob, createErr := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo other-budget", "other-budget", "")
				if createErr != nil {
					t.Fatal(createErr)
				}
				other, createErr := db.CreateOrReuseRentalBudget(database, []int64{otherJob}, 1_750_000, 250_000)
				if createErr != nil {
					t.Fatal(createErr)
				}
				_, err = database.Exec(`UPDATE rental_create_attempts SET budget_id=? WHERE id=?`, other.ID, attemptID)
			case "wrong-launch":
				other, createErr := db.CreateLaunch(database, &db.Launch{RentalBudgetID: budget.ID, Provider: "vastai", Status: db.LaunchStatusCompleted})
				if createErr != nil {
					t.Fatal(createErr)
				}
				_, err = database.Exec(`UPDATE rental_create_attempts SET launch_id=? WHERE id=?`, other, attemptID)
			case "wrong-provider":
				_, err = database.Exec(`UPDATE rental_create_attempts SET provider='runpod' WHERE id=?`, attemptID)
			case "wrong-allocation":
				_, err = database.Exec(`UPDATE rental_create_attempts SET provider_instance_id='unowned' WHERE id=?`, attemptID)
			case "unknown":
				err = db.RecordRentalAttemptUnknown(database, attemptID, "provider observation unavailable")
			case "gone":
				now := time.Now().UTC()
				err = db.RecordRentalAttemptGone(database, attemptID, now, now, 3_000)
			case "undispatched":
				_, err = database.Exec(`UPDATE rental_create_attempts SET dispatched_at=NULL WHERE id=?`, attemptID)
			case "unknown-rate":
				_, err = database.Exec(`UPDATE rental_create_attempts SET hourly_rate_micros=0 WHERE id=?`, attemptID)
			case "backward-clock":
				_, err = database.Exec(`UPDATE rental_create_attempts SET dispatched_at=? WHERE id=?`, time.Now().Add(time.Hour).UTC(), attemptID)
			case "raised-ceiling-exhausted", "same-ceiling-exhausted", "higher-ceiling-exhausted", "exposure-overflow":
				rate := int64(140_000)
				switch variation {
				case "same-ceiling-exhausted":
					rate = 200_000
				case "higher-ceiling-exhausted":
					rate = 300_000
				case "exposure-overflow":
					rate = math.MaxInt64
				}
				elapsed := 2 * time.Hour
				if variation == "exposure-overflow" {
					elapsed = 3 * time.Hour
				}
				_, err = database.Exec(`UPDATE rental_create_attempts SET hourly_rate_micros=?,dispatched_at=? WHERE id=?`, rate, time.Now().Add(-elapsed).UTC(), attemptID)
			case "unrepresentable-quote":
				_, err = database.Exec(`UPDATE launches SET on_demand_ref_cents=? WHERE id=?`, int64(math.MaxInt64), launchID)
			case "write-failed":
				_, err = database.Exec(`CREATE TRIGGER reject_rate BEFORE UPDATE OF hourly_rate_micros ON rental_create_attempts BEGIN SELECT RAISE(FAIL,'rate storage unavailable'); END`)
			case "write-ignored":
				_, err = database.Exec(`CREATE TRIGGER ignore_rate BEFORE UPDATE OF hourly_rate_micros ON rental_create_attempts BEGIN SELECT RAISE(IGNORE); END`)
			}
			if err != nil {
				t.Fatal(err)
			}
			var before *db.RentalCreateAttempt
			if variation != "missing" {
				before, err = db.GetRentalCreateAttempt(database, attemptID)
				if err != nil {
					t.Fatal(err)
				}
			}
			calls := 0
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				ListAllInstancesFunc: func() ([]cloud.Instance, error) {
					return []cloud.Instance{{ProviderID: providerID, Status: cloud.ProviderStatusStopped}}, nil
				},
				ChangeBidFunc: func(string, float64) error { calls++; return nil },
			}
			result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if calls != 0 || result.BidsRaised != 0 {
				t.Fatalf("unfunded/unowned bid escaped its fence: calls=%d result=%+v", calls, result)
			}
			if before != nil {
				after, getErr := db.GetRentalCreateAttempt(database, attemptID)
				if getErr != nil {
					t.Fatal(getErr)
				}
				if before.ReservationMicros != after.ReservationMicros || before.HourlyRateMicros != after.HourlyRateMicros ||
					before.BudgetID != after.BudgetID || before.LaunchID != after.LaunchID ||
					before.Provider != after.Provider || before.ProviderInstanceID != after.ProviderInstanceID ||
					!reflect.DeepEqual(before.ProvisionalMicros, after.ProvisionalMicros) ||
					!reflect.DeepEqual(before.ActualMicros, after.ActualMicros) {
					t.Fatalf("denied bid changed durable authorization: before=%+v after=%+v", before, after)
				}
			}
		})
	}
}

func TestUnbudgetedBidRescuePreservesProviderBehavior(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	bid, target := 14, 20
	launchedAt := time.Now().Add(-time.Minute).Unix()
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", InstanceType: cloud.InstanceTypeInterruptible,
		CostPerHourCents: bid, MaxBidPriceCents: &bid, OnDemandRefCents: &target, CreatedAt: launchedAt, LaunchedAt: &launchedAt,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, launchID, "legacy-rescue"); err != nil {
		t.Fatal(err)
	}
	calls := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{{ProviderID: "legacy-rescue", Status: cloud.ProviderStatusStopped}}, nil
		},
		ChangeBidFunc: func(id string, price float64) error {
			calls++
			if id != "legacy-rescue" || price != .20 {
				t.Fatalf("unbudgeted rescue changed identity or price: %q %v", id, price)
			}
			return nil
		},
	}
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 || result.BidsRaised != 1 {
		t.Fatalf("unbudgeted rescue was disabled: calls=%d result=%+v", calls, result)
	}
}

func TestRentalBudgetInitialBidMetersAuthorizedQuote(t *testing.T) {
	f := newRentalBudgetFixture(t)
	calls := 0
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai}
	client.CreateInstanceFunc = func(_ string, opts cloud.CreateOpts) (*cloud.Instance, error) {
		calls++
		attempts := f.attempts(t)
		if len(attempts) != 1 || attempts[0].HourlyRateMicros < 150_000 {
			t.Fatalf("paid initial bid escaped its conservative meter: opts=%+v attempts=%+v", opts, attempts)
		}
		return &cloud.Instance{ProviderID: "initial-bid", Status: cloud.ProviderStatusRunning}, nil
	}
	_, _, _, err := createInstanceWithReplacement(client, func(cloud.Provider) cloud.Client { return client },
		f.group, f.offer, cloud.CreateOpts{InstanceType: cloud.InstanceTypeInterruptible, MaxBidPrice: .15},
		func(string) {}, nil, nil, nil, f.tracker())
	if err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("authorized initial bid was not created: %d", calls)
	}
	attempt := f.attempts(t)[0]
	charge, err := provisionalRentalCharge(attempt, attempt.DispatchedAt.Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	if charge < 150_000 {
		t.Fatalf("initial bid meter used the lower asking price: charge=%d attempt=%+v", charge, attempt)
	}
}
