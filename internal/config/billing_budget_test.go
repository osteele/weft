package config_test

import (
	"errors"
	"math"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

func TestConfiguredBillingSlopChangesCorrectionAdmissionNotPlannedTarget(t *testing.T) {
	zero := 0.0
	for _, tc := range []struct {
		name     string
		slop     *float64
		admitted bool
	}{{"default-shared-tolerance", nil, true}, {"explicit-zero-strict", &zero, false}} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{Campaign: config.CampaignConfig{BillingSlop: tc.slop}}
			slop, err := cfg.RentalBillingSlopMicros()
			if err != nil {
				t.Fatal(err)
			}
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo billing", "billing-config", "")
			if err != nil {
				t.Fatal(err)
			}
			budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_750_000, slop)
			if err != nil {
				t.Fatal(err)
			}
			launchID, err := db.CreateLaunch(database, &db.Launch{RentalBudgetID: budget.ID, Provider: "vastai", Status: db.LaunchStatusLaunching})
			if err != nil {
				t.Fatal(err)
			}
			start := time.Now().UTC().Add(-time.Hour)
			first := &db.RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, Provider: "vastai", Label: "configured-first", ReservationKey: "configured-first", ReservationMicros: 1_500_000, HourlyRateMicros: 200_000, CreatedAt: start}
			id, err := db.ReserveRentalCreateAttempt(database, first)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.MarkRentalAttemptDispatched(database, id, start); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordRentalAttemptAllocation(database, id, "configured-resource"); err != nil {
				t.Fatal(err)
			}
			absent := time.Now().UTC()
			if err := db.RecordRentalAttemptGone(database, id, absent.Add(-time.Second), absent, 200_000); err != nil {
				t.Fatal(err)
			}
			if err := db.SetRentalAttemptActualBilling(database, id, 250_000, "configured invoice observation", absent, false); err != nil {
				t.Fatal(err)
			}
			candidate := &db.RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, Provider: "vastai", Label: "configured-replacement", ReservationKey: "configured-replacement", ReservationMicros: 1_500_000, HourlyRateMicros: 200_000, CreatedAt: absent}
			_, err = db.ReserveRentalCreateAttempt(database, candidate)
			if tc.admitted && err != nil {
				t.Fatalf("default tolerance blocked affordable correction-backed retry: %v", err)
			}
			if !tc.admitted && !errors.Is(err, db.ErrRentalBudgetExceeded) {
				t.Fatalf("strict zero admitted a billing correction: %v", err)
			}
			if tc.admitted {
				candidate.Label, candidate.ReservationKey, candidate.ReservationMicros = "beyond-normal-target", "beyond-normal-target", 50_001
				if _, err := db.ReserveRentalCreateAttempt(database, candidate); !errors.Is(err, db.ErrRentalBudgetExceeded) {
					t.Fatalf("shared slop funded planned exposure above normal target: %v", err)
				}
			}
		})
	}
}

func TestBillingSlopRejectsUnrepresentableAuthorization(t *testing.T) {
	for _, amount := range []float64{-0.01, math.NaN(), math.Inf(1), math.MaxFloat64} {
		cfg := &config.Config{Campaign: config.CampaignConfig{BillingSlop: &amount}}
		if micros, err := cfg.RentalBillingSlopMicros(); err == nil {
			t.Fatalf("invalid tolerance %v accepted as %d micros", amount, micros)
		}
	}
}
