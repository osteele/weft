package orchestration

import (
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestBudgetedUserTerminationSettlesConfirmedAbsence(t *testing.T) {
	for _, operation := range []string{"cancel-empty", "terminate"} {
		for _, outcome := range []string{"gone", "already-gone", "absence-unknown", "destroy-unknown"} {
			t.Run(operation+"/"+outcome, func(t *testing.T) {
				database := db.SetupTestDB(t)
				jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "true", "budget-teardown", "")
				if err != nil {
					t.Fatal(err)
				}
				budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_750_000, 250_000)
				if err != nil {
					t.Fatal(err)
				}
				launchID, err := db.CreateLaunch(database, &db.Launch{RentalBudgetID: budget.ID, Status: db.LaunchStatusRunning, Provider: string(cloud.ProviderVastai)})
				if err != nil {
					t.Fatal(err)
				}
				if err := db.SetLaunchProviderID(database, launchID, "owned-termination"); err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
					t.Fatal(err)
				}
				if err := db.SetRequestedStatus(database, jobID, db.StatusKilled); err != nil {
					t.Fatal(err)
				}
				if err := db.UpdateStatusAndLastSynced(database, jobID, db.StatusKilled); err != nil {
					t.Fatal(err)
				}
				dispatched := time.Now().UTC().Add(-time.Hour)
				attemptID, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
					BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "user-termination", Provider: string(cloud.ProviderVastai), Label: "weft/user-termination",
					ReservationMicros: 1_500_000, HourlyRateMicros: 60_000, CreatedAt: dispatched.Add(-time.Second),
				})
				if err != nil {
					t.Fatal(err)
				}
				if err := db.MarkRentalAttemptDispatched(database, attemptID, dispatched); err != nil {
					t.Fatal(err)
				}
				if err := db.RecordRentalAttemptAllocation(database, attemptID, "owned-termination"); err != nil {
					t.Fatal(err)
				}
				acknowledged := false
				shows := 0
				client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
					DestroyInstanceFunc: func(id string) error {
						if id != "owned-termination" {
							t.Errorf("wrong destroy identity: %s", id)
							return errors.New("wrong destroy identity")
						}
						if outcome == "destroy-unknown" {
							return cloud.ErrProviderCommandTimeout
						}
						acknowledged = true
						if outcome == "already-gone" {
							return cloud.ErrInstanceNotFound
						}
						return nil
					},
					ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
						shows++
						if id != "owned-termination" || !acknowledged {
							t.Errorf("absence was not observed after the exact destroy acknowledgement: %s", id)
							return nil, errors.New("absence observed before exact destroy acknowledgement")
						}
						if outcome == "absence-unknown" {
							return nil, cloud.ErrProviderCommandTimeout
						}
						return nil, cloud.ErrInstanceNotFound
					},
				}
				factory := func(string) (cloud.Client, error) { return client, nil }
				if operation == "cancel-empty" {
					_, err = cancelLaunchIfNoActiveJobs(database, launchID, factory)
				} else {
					_, failures := terminateInstancesParallel(database, []int64{launchID}, factory)
					err = errors.Join(failures...)
				}
				if outcome == "destroy-unknown" {
					if !errors.Is(err, cloud.ErrProviderCommandTimeout) {
						t.Fatalf("destroy error lost: %v", err)
					}
				} else if err != nil {
					t.Fatal(err)
				}
				attempt, err := db.GetRentalCreateAttempt(database, attemptID)
				if err != nil {
					t.Fatal(err)
				}
				balance, err := db.GetRentalBudgetBalance(database, budget.ID)
				if err != nil {
					t.Fatal(err)
				}
				if outcome == "destroy-unknown" || outcome == "absence-unknown" {
					if attempt.ProvisionalMicros != nil || balance.ReservedMicros != 1_500_000 || balance.AvailableMicros != 250_000 {
						t.Fatalf("unknown user teardown released authorization: attempt=%+v balance=%+v", attempt, balance)
					}
					return
				}
				if shows != 1 || attempt.State != db.RentalAttemptGone || attempt.ProvisionalMicros == nil || balance.ReservedMicros != 0 {
					t.Fatalf("user teardown retained full reservation after acknowledged absence: shows=%d attempt=%+v balance=%+v", shows, attempt, balance)
				}
				if *attempt.ProvisionalMicros < 60_000 || *attempt.ProvisionalMicros >= 70_000 || balance.ExposureMicros != *attempt.ProvisionalMicros {
					t.Fatalf("user teardown did not preserve conservative provisional exposure: attempt=%+v balance=%+v", attempt, balance)
				}
			})
		}
	}
}
