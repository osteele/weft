package campaign

import (
	"context"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestRentalBudgetOrphanPreservesCustodyAcrossInventoryRecovery(t *testing.T) {
	for _, tc := range []struct {
		name         string
		failJournal  bool
		noAllocation bool
		terminal     bool
	}{
		{"bind-and-settle", false, false, true},
		{"journal-failure-defers-destroy", true, false, true},
		{"contradict-no-allocation-and-settle", false, true, true},
		{"contradict-no-allocation-journal-failure-defers-destroy", true, true, true},
		{"contradict-no-allocation-active-launch", false, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newRentalBudgetFixture(t)
			dispatched := time.Now().UTC().Add(-time.Hour)
			label := launchProviderLabel(f.launchID) + "-a-recovered"
			attemptID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
				BudgetID: f.budgetID, LaunchID: f.launchID, ReservationKey: "orphan-recovery",
				Provider: string(cloud.ProviderVastai), Label: label,
				ReservationMicros: 1_500_000, HourlyRateMicros: 60_000, CreatedAt: dispatched.Add(-time.Second),
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.MarkRentalAttemptDispatched(f.database, attemptID, dispatched); err != nil {
				t.Fatal(err)
			}
			if tc.noAllocation {
				if err := db.ReleaseRentalAttemptNoAllocation(f.database, attemptID, "provider explicitly rejected allocation"); err != nil {
					t.Fatal(err)
				}
			} else if err := db.RecordRentalAttemptUnknown(f.database, attemptID, "original create response unavailable"); err != nil {
				t.Fatal(err)
			}
			if tc.terminal {
				if err := db.UpdateLaunchStatus(f.database, f.launchID, db.LaunchStatusFailed, db.TerminationReasonInfraFailure); err != nil {
					t.Fatal(err)
				}
			}
			if tc.failJournal {
				if _, err := f.database.Exec("CREATE TRIGGER orphan_custody_failure BEFORE UPDATE OF provider_instance_id ON rental_create_attempts WHEN NEW.provider_instance_id != '' BEGIN SELECT RAISE(ABORT,'injected custody write failure'); END"); err != nil {
					t.Fatal(err)
				}
			}
			inventories, destroys, shows := 0, 0, 0
			client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
				ListAllInstancesFunc: func() ([]cloud.Instance, error) {
					inventories++
					if destroys > 0 {
						return nil, nil
					}
					if inventories == 1 && !tc.noAllocation {
						return nil, cloud.ErrProviderCommandTimeout
					}
					return []cloud.Instance{{ProviderID: "discovered-owned", Label: label, Status: cloud.ProviderStatusRunning}}, nil
				},
				DestroyInstanceFunc: func(id string) error {
					destroys++
					attempt, err := db.GetRentalCreateAttempt(f.database, attemptID)
					if err != nil {
						t.Fatal(err)
					}
					if id != "discovered-owned" || attempt.ProviderInstanceID != id {
						t.Errorf("destroyed orphan before recording its exact allocation ID: id=%s attempt=%+v", id, attempt)
					}
					balance, err := db.GetRentalBudgetBalance(f.database, f.budgetID)
					if err != nil {
						t.Fatal(err)
					}
					if attempt.State != db.RentalAttemptAllocated || balance.ReservedMicros != 1_500_000 || balance.ExposureMicros != 1_500_000 || balance.AdmissionUsedMicros != 1_500_000 {
						t.Fatalf("destroyed observed allocation without restoring its full reservation: attempt=%+v balance=%+v", attempt, balance)
					}
					return nil
				},
				ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
					shows++
					if id != "discovered-owned" || destroys == 0 {
						t.Fatalf("absence polled before exact orphan destroy: id=%s destroys=%d", id, destroys)
					}
					return nil, cloud.ErrInstanceNotFound
				},
			}
			_, sweepErr := SweepOrphanedInstances(context.Background(), f.database, []cloud.Client{client})
			attempt, err := db.GetRentalCreateAttempt(f.database, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			balance, err := db.GetRentalBudgetBalance(f.database, f.budgetID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.failJournal {
				wantReserved := int64(1_500_000)
				if tc.noAllocation {
					wantReserved = 0
				}
				if sweepErr == nil || destroys != 0 || shows != 0 || attempt.ProviderInstanceID != "" || attempt.ProvisionalMicros != nil || balance.ReservedMicros != wantReserved {
					t.Fatalf("failed custody write did not defer orphan destruction: error=%v destroys=%d shows=%d attempt=%+v balance=%+v", sweepErr, destroys, shows, attempt, balance)
				}
				return
			}
			if sweepErr != nil {
				t.Fatal(sweepErr)
			}
			if destroys != 1 || shows != 1 || attempt.ProviderInstanceID != "discovered-owned" || attempt.State != db.RentalAttemptGone || attempt.ProvisionalMicros == nil || balance.ReservedMicros != 0 {
				t.Fatalf("recovered orphan lost custody or retained its reservation: destroys=%d shows=%d attempt=%+v balance=%+v", destroys, shows, attempt, balance)
			}
			if *attempt.ProvisionalMicros < 60_000 || *attempt.ProvisionalMicros >= 70_000 || balance.ExposureMicros != *attempt.ProvisionalMicros {
				t.Fatalf("recovered orphan did not settle conservative cost: attempt=%+v balance=%+v", attempt, balance)
			}
		})
	}
}

func TestSweepOrphanedInstancesCancellationDuringRecoverySkipsDestroy(t *testing.T) {
	f := newRentalBudgetFixture(t)
	label := launchProviderLabel(f.launchID) + "-cancel-recovery"
	attemptID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
		BudgetID: f.budgetID, LaunchID: f.launchID, ReservationKey: "cancel-recovery",
		Provider: string(cloud.ProviderVastai), Label: label,
		ReservationMicros: 1_500_000, HourlyRateMicros: 60_000, CreatedAt: time.Now().UTC(),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkRentalAttemptDispatched(f.database, attemptID, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptUnknown(f.database, attemptID, "synthetic missing create response"); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	destroys := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			cancel()
			return []cloud.Instance{{ProviderID: "recovered-after-cancel", Label: label, Status: cloud.ProviderStatusRunning}}, nil
		},
		DestroyInstanceFunc: func(string) error {
			destroys++
			return nil
		},
	}
	_, _ = SweepOrphanedInstances(ctx, f.database, []cloud.Client{client})
	if destroys != 0 {
		t.Fatalf("DestroyInstance calls = %d, want 0 after cancellation during inventory recovery", destroys)
	}
}
