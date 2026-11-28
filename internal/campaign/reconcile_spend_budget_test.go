package campaign

import (
	"context"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestUncappedJobGrantDoesNotOverrideBidRentalReservation(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo budget", "budget", "")
	if err != nil {
		t.Fatal(err)
	}
	budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_000_000, 0)
	if err != nil {
		t.Fatal(err)
	}
	bid, target := 14, 20
	launchID, err := db.CreateLaunch(database, &db.Launch{
		RentalBudgetID: budget.ID, Status: db.LaunchStatusRunning, Provider: "vastai",
		InstanceType: cloud.InstanceTypeInterruptible, CostPerHourCents: bid,
		MaxBidPriceCents: &bid, OnDemandRefCents: &target,
	})
	if err != nil {
		t.Fatal(err)
	}
	const providerID = "reserved-paused-rental"
	if err := db.SetLaunchProviderID(database, launchID, providerID); err != nil {
		t.Fatal(err)
	}
	res, err := database.Exec(`INSERT INTO job_attempts(job_id,launch_id,attempt_number,status,queued_at) VALUES(?,?,1,'queued',?)`, jobID, launchID, time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	attemptID, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	grant, err := db.AuthorizeJobRentalSpend(database, jobID, attemptID, 0)
	if err != nil || grant != nil {
		t.Fatalf("uncapped job should not reserve job escrow, got %+v, %v", grant, err)
	}
	created := time.Now().Add(-3 * time.Hour).UTC()
	reservationID, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
		BudgetID: budget.ID, LaunchID: launchID, Provider: "vastai", ReservationKey: "paused-reservation",
		Label: "paused-reservation", ReservationMicros: 300_000, HourlyRateMicros: 140_000, CreatedAt: created,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkRentalAttemptDispatched(database, reservationID, time.Now().Add(-2*time.Hour).UTC()); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptAllocation(database, reservationID, providerID); err != nil {
		t.Fatal(err)
	}
	calls := 0
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ChangeBidFunc: func(string, float64) error { calls++; return nil }}
	launch, err := db.GetLaunch(database, launchID)
	if err != nil {
		t.Fatal(err)
	}
	if maybeRaiseInterruptibleBid(context.Background(), database, client, launch, &cloud.Instance{ProviderID: providerID, Status: cloud.ProviderStatusOffline}) || calls != 0 {
		t.Fatalf("bid escaped insufficient rental reservation: provider calls=%d", calls)
	}
	attempt, err := db.GetRentalCreateAttempt(database, reservationID)
	if err != nil {
		t.Fatal(err)
	}
	if attempt.HourlyRateMicros != 140_000 || attempt.ReservationMicros != 300_000 {
		t.Fatalf("failed raise changed rental authorization: %+v", attempt)
	}
	stored, err := db.GetLaunch(database, launchID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.MaxBidPriceCents == nil || *stored.MaxBidPriceCents != bid {
		t.Fatalf("budget-refused bid was recorded: %+v", stored)
	}
}
