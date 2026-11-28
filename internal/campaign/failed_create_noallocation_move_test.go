package campaign

import (
	"context"
	"database/sql"
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestLaterNoAllocationCustodyPreservesMoveSource(t *testing.T) {
	for _, liveSource := range []bool{true, false} {
		name := "live_source"
		if !liveSource {
			name = "failed_source"
		}
		t.Run(name, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			source, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", CostPerHourCents: 6})
			if err != nil {
				t.Fatal(err)
			}
			target, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai", CostPerHourCents: 6})
			if err != nil {
				t.Fatal(err)
			}
			jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo move", "delayed move custody", "")
			capCents := 100
			if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobLaunchID(database, jobID, source); err != nil {
				t.Fatal(err)
			}
			original := mustJob(t, database, jobID)
			if original.LatestRunID == nil {
				t.Fatal("source physical attempt missing")
			}
			sourceAttempt := *original.LatestRunID
			if err := db.BeginJobRentalAdmission(database, jobID, sourceAttempt); err != nil {
				t.Fatal(err)
			}
			if _, err := db.AuthorizeJobRentalSpend(database, jobID, sourceAttempt, 0); err != nil {
				t.Fatal(err)
			}
			if err := db.MarkJobRentalAdmissionOffered(database, jobID, sourceAttempt); err != nil {
				t.Fatal(err)
			}
			intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{JobID: jobID, TargetKind: db.MoveTargetNew})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.AttachMoveIntentTargetLaunch(database, intent, target); err != nil {
				t.Fatal(err)
			}
			attempt, err := db.CreateMoveTargetAttempt(database, intent.ID, jobID, "", &target, db.StatusQueued)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.BeginJobRentalAdmission(database, jobID, attempt); err != nil {
				t.Fatal(err)
			}
			if _, err := db.AuthorizeJobRentalSpend(database, jobID, attempt, 60_000); err != nil {
				t.Fatal(err)
			}
			if err := db.MarkJobRentalAdmissionOffered(database, jobID, attempt); err != nil {
				t.Fatal(err)
			}
			create, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{LaunchID: target, ReservationKey: "delayed-move-no-allocation", Provider: "vastai", Label: "delayed-move-no-allocation"})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.ReleaseRentalAttemptNoAllocation(database, create, "provider positively rejected create"); err != nil {
				t.Fatal(err)
			}
			if err := db.UpdateLaunchStatus(database, target, db.LaunchStatusFailed, db.TerminationReasonOfferUnavailable, "create rejected"); err != nil {
				t.Fatal(err)
			}
			if !liveSource {
				if err := db.UpdateLaunchStatus(database, source, db.LaunchStatusFailed, db.TerminationReasonInfraFailure, "source failed independently"); err != nil {
					t.Fatal(err)
				}
			}
			report, err := ReconcileFailedCreateCustody(context.Background(), database, nil, target, true)
			if err != nil || !report.Applied || report.Resource != "gone" {
				t.Fatalf("later move custody %+v: %v", report, err)
			}
			current := mustJob(t, database, jobID)
			if current.LaunchID == nil || *current.LaunchID != source || current.LatestRunID == nil || *current.LatestRunID != sourceAttempt {
				t.Fatalf("source authority changed: %+v", current)
			}
			settled, charged := rentalAdmissionState(t, database, attempt)
			if !settled || !charged.Valid || charged.Int64 != 0 {
				t.Fatalf("target reservation remains: %v %v", settled, charged)
			}
			if settled, _ := rentalAdmissionState(t, database, sourceAttempt); settled {
				t.Fatal("target proof settled source admission")
			}
			var ended, abandoned sql.NullInt64
			if err := database.QueryRow(`SELECT end_time,abandoned_at FROM job_attempts WHERE id=?`, attempt).Scan(&ended, &abandoned); err != nil {
				t.Fatal(err)
			}
			if (!ended.Valid || ended.Int64 <= 0) && (!abandoned.Valid || abandoned.Int64 <= 0) {
				t.Fatal("failed target attempt remains open and authoritative")
			}
			if !liveSource {
				open, err := db.GetOpenMoveIntent(database, jobID)
				if err != nil || open != nil {
					t.Fatalf("unusable source retained failed destination intent: %+v %v", open, err)
				}
			}
		})
	}
}
