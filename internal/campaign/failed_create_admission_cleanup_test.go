package campaign

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestNoAllocationCleanupContinuesAfterAdmissionWriteFailure(t *testing.T) {
	for _, failedIndex := range []int{0, 1} {
		t.Run(fmt.Sprintf("failed_admission_%d", failedIndex), func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai", CostPerHourCents: 6})
			if err != nil {
				t.Fatal(err)
			}
			type claim struct{ job, attempt int64 }
			var claims []claim
			for i := 0; i < 2; i++ {
				jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo no allocation", "independent settlement", "")
				capCents := 100
				if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
					t.Fatal(err)
				}
				job := mustJob(t, database, jobID)
				if job.LatestRunID == nil {
					t.Fatal("physical attempt missing")
				}
				attempt := *job.LatestRunID
				if err := db.BeginJobRentalAdmission(database, jobID, attempt); err != nil {
					t.Fatal(err)
				}
				if _, err := db.AuthorizeJobRentalSpend(database, jobID, attempt, 60_000); err != nil {
					t.Fatal(err)
				}
				if err := db.MarkJobRentalAdmissionOffered(database, jobID, attempt); err != nil {
					t.Fatal(err)
				}
				claims = append(claims, claim{jobID, attempt})
			}
			create, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{LaunchID: launchID, ReservationKey: "independent-no-allocation", Provider: "vastai", Label: "independent-no-allocation"})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.ReleaseRentalAttemptNoAllocation(database, create, "provider positively rejected create"); err != nil {
				t.Fatal(err)
			}
			if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed, db.TerminationReasonOfferUnavailable, "create rejected"); err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(fmt.Sprintf(`CREATE TRIGGER refuse_one_settlement BEFORE UPDATE OF settled ON job_rental_accounting
				WHEN OLD.job_id=%d BEGIN SELECT RAISE(ABORT,'injected exact admission write failure'); END`, claims[failedIndex].job)); err != nil {
				t.Fatal(err)
			}
			report, err := ReconcileFailedCreateCustody(context.Background(), database, nil, launchID, true)
			if err == nil || !strings.Contains(err.Error(), "injected exact admission write failure") || report.Resource != "gone" {
				t.Fatalf("settlement error lost or custody changed: %+v %v", report, err)
			}
			for i, claim := range claims {
				settled, charged := rentalAdmissionState(t, database, claim.attempt)
				if i == failedIndex {
					if settled || charged.Valid {
						t.Fatalf("failed admission fabricated a receipt: %v %v", settled, charged)
					}
				} else if !settled || !charged.Valid || charged.Int64 != 0 {
					t.Fatalf("unrelated admission was not settled: %v %v", settled, charged)
				}
				job := mustJob(t, database, claim.job)
				if job.LaunchID != nil || job.Status != db.StatusQueued {
					t.Fatalf("no-allocation claim cleanup was blocked: %+v", job)
				}
			}
		})
	}
}
