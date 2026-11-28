package campaign

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func rentalAdmissionState(t *testing.T, database *sql.DB, attempt int64) (bool, sql.NullInt64) {
	t.Helper()
	var settled bool
	var charged sql.NullInt64
	if err := database.QueryRow(`SELECT settled,charged_micros FROM job_rental_accounting WHERE attempt_id=?`, attempt).Scan(&settled, &charged); err != nil {
		t.Fatal(err)
	}
	return settled, charged
}

func TestLaterFailedCreateCustodySettlesFundedNoAllocationOnlyOnApply(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: string(cloud.ProviderVastai), CostPerHourCents: 6})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo late custody", "late custody", "")
	if err != nil {
		t.Fatal(err)
	}
	capCents := 100
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("fixture claim %+v: %v", job, err)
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
	create, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
		LaunchID: launchID, ReservationKey: "positive-later-no-allocation", Provider: string(cloud.ProviderVastai), Label: "positive-later-no-allocation",
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed, db.TerminationReasonOfferUnavailable, "provider result unresolved"); err != nil {
		t.Fatal(err)
	}
	unknown, err := ReconcileFailedCreateCustody(context.Background(), database, nil, launchID, true)
	if err != nil || unknown.Applied || unknown.Resource != "unknown" {
		t.Fatalf("unresolved create %+v: %v", unknown, err)
	}
	held, err := db.GetJobByID(database, jobID)
	if err != nil || held.LaunchID == nil || *held.LaunchID != launchID {
		t.Fatalf("unknown custody released claim: %+v %v", held, err)
	}
	if settled, charge := rentalAdmissionState(t, database, attempt); settled || charge.Valid {
		t.Fatal("unknown custody released reservation")
	}
	if err := db.ReleaseRentalAttemptNoAllocation(database, create, "provider positively rejected create"); err != nil {
		t.Fatal(err)
	}
	dry, err := ReconcileFailedCreateCustody(context.Background(), database, nil, launchID, false)
	if err != nil || dry.Applied || dry.Resource != "gone" {
		t.Fatalf("dry run %+v: %v", dry, err)
	}
	settled, charge := rentalAdmissionState(t, database, attempt)
	if settled || charge.Valid {
		t.Fatal("dry run modified funded admission")
	}
	held, err = db.GetJobByID(database, jobID)
	if err != nil || held.LaunchID == nil || *held.LaunchID != launchID {
		t.Fatalf("dry run released claim: %+v %v", held, err)
	}
	for i := 0; i < 2; i++ {
		applied, err := ReconcileFailedCreateCustody(context.Background(), database, nil, launchID, true)
		if err != nil || !applied.Applied || applied.Resource != "gone" {
			t.Fatalf("apply %d: %+v %v", i, applied, err)
		}
	}
	settled, charge = rentalAdmissionState(t, database, attempt)
	if !settled || !charge.Valid || charge.Int64 != 0 {
		t.Fatalf("later custody did not settle exact grant: %v %v", settled, charge)
	}
	released, err := db.GetJobByID(database, jobID)
	if err != nil || released.LaunchID != nil || released.Status != db.StatusQueued {
		t.Fatalf("positive later custody retained failed-launch claim: %+v %v", released, err)
	}
	successor, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, successor); err != nil {
		t.Fatal(err)
	}
	successorClaim := mustJob(t, database, jobID)
	if successorClaim.LatestRunID == nil {
		t.Fatal("successor physical attempt missing")
	}
	report, err := ReconcileFailedCreateCustody(context.Background(), database, nil, launchID, true)
	if err != nil || !report.Applied || report.Resource != "gone" {
		t.Fatalf("repeat old custody %+v: %v", report, err)
	}
	current := mustJob(t, database, jobID)
	if current.LaunchID == nil || *current.LaunchID != successor || current.LatestRunID == nil || *current.LatestRunID != *successorClaim.LatestRunID {
		t.Fatalf("old custody cleared successor claim: %+v", current)
	}
}

func TestFailedOfferRaceClosesOnlyPositivelyUnallocatedFundedAdmission(t *testing.T) {
	for _, positive := range []bool{true, false} {
		name := "confirmed_no_allocation"
		if !positive {
			name = "unknown_create"
		}
		t.Run(name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			database := setupTestDB(t)
			defer database.Close()
			jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo synthetic", "capped rental", "")
			capCents := 100
			if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
				t.Fatal(err)
			}
			prior, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", CostPerHourCents: 25})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobLaunchID(database, jobID, prior); err != nil {
				t.Fatal(err)
			}
			paidJob, err := db.GetJobByID(database, jobID)
			if err != nil || paidJob.LatestRunID == nil {
				t.Fatalf("historical claim %+v: %v", paidJob, err)
			}
			if _, err := database.Exec(`UPDATE job_attempts SET status='completed',end_time=?,exit_code=0,cost=0.21 WHERE id=?`, time.Now().Unix(), *paidJob.LatestRunID); err != nil {
				t.Fatal(err)
			}
			if err := db.ResetJobToUnplaced(database, jobID); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			r2Client, _ := newHedgeReconcileTestR2(t)
			creates := 0
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				CreateInstanceFunc: func(_ string, opts cloud.CreateOpts) (*cloud.Instance, error) {
					creates++
					if opts.Label == "" {
						t.Fatal("create has no durable rental identity")
					}
					if positive {
						return nil, &cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: cloud.ErrOfferUnavailable}
					}
					return nil, cloud.ErrProviderCommandTimeout
				},
			}
			offer := cloud.Offer{ProviderID: "synthetic-sold-out-offer", Provider: cloud.ProviderVastai, GPUName: "RTX 4090", GPUMemGB: 24, NumGPUs: 1, CostPerHour: .06}
			launchID, launchErr := LaunchInstance(context.Background(), client, nil, database, nil,
				InstanceGroup{GPUClass: "RTX_4090", GPUMemGB: 24, Jobs: []*db.Job{job}}, offer,
				LaunchOpts{}, cloud.R2Config{Bucket: "synthetic", AccountID: "synthetic"},
				cloud.CreateOpts{Image: "nvidia/cuda:12.2-devel-ubuntu22.04"},
				R2Assets{Client: r2Client, AgentR2Key: "agents/test"}, nil, func(string) {}, nil)
			if launchID <= 0 || launchErr == nil || creates != 1 {
				t.Fatalf("funded provider create launch=%d creates=%d err=%v", launchID, creates, launchErr)
			}
			var attempt int64
			if err := database.QueryRow(`SELECT a.id FROM job_attempts a JOIN job_rental_accounting c ON c.attempt_id=a.id WHERE a.job_id=? AND a.launch_id=?`, jobID, launchID).Scan(&attempt); err != nil {
				t.Fatal(err)
			}
			firstGrant, err := db.JobRentalGrantGeneration(database, attempt, 1)
			if err != nil || firstGrant == nil || firstGrant.PriorMicros != 210_000 {
				t.Fatalf("first funded grant lost actual history: %+v %v", firstGrant, err)
			}
			settled, charged := rentalAdmissionState(t, database, attempt)
			if positive {
				if !settled || !charged.Valid || charged.Int64 != 0 {
					t.Fatalf("positive no allocation left grant outstanding: settled=%v charged=%v", settled, charged)
				}
				for i := 0; i < 2; i++ {
					report, err := ReconcileFailedCreateCustody(context.Background(), database, nil, launchID, true)
					if err != nil || report.Resource != "gone" || !report.Applied {
						t.Fatalf("idempotent later custody %+v: %v", report, err)
					}
				}
				released, err := db.GetJobByID(database, jobID)
				if err != nil || released.LaunchID != nil || released.Status != db.StatusQueued {
					t.Fatalf("positive custody did not release claim: %+v %v", released, err)
				}
				other, err := db.CreateLaunch(database, &db.Launch{Provider: "vastai", Status: db.LaunchStatusLaunching, CostPerHourCents: 6})
				if err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobLaunchID(database, jobID, other); err != nil {
					t.Fatal(err)
				}
				claimed, err := db.GetJobByID(database, jobID)
				if err != nil || claimed.LatestRunID == nil {
					t.Fatalf("second claim %+v: %v", claimed, err)
				}
				if err := db.BeginJobRentalAdmission(database, jobID, *claimed.LatestRunID); err != nil {
					t.Fatal(err)
				}
				grant, err := db.AuthorizeJobRentalSpend(database, jobID, *claimed.LatestRunID, 60_000)
				if err != nil || grant == nil || grant.PriorMicros != 210_000 || grant.ReservationMicros != firstGrant.ReservationMicros {
					t.Fatalf("next admission did not recover unchanged funds: %+v %v", grant, err)
				}
				if err := db.CloseJobRentalAdmissionNoAllocation(database, jobID, *claimed.LatestRunID); err == nil {
					t.Fatal("another launch's admission settled using the failed launch's journal")
				}
			} else {
				if settled || charged.Valid {
					t.Fatalf("timeout was refunded: settled=%v charged=%v", settled, charged)
				}
				if err := db.CloseJobRentalAdmissionNoAllocation(database, jobID, attempt); err == nil {
					t.Fatal("unknown create counted as no allocation")
				}
				report, err := ReconcileFailedCreateCustody(context.Background(), database, nil, launchID, true)
				if err != nil || report.Resource != "unknown" {
					t.Fatalf("unknown custody %+v: %v", report, err)
				}
				settled, _ = rentalAdmissionState(t, database, attempt)
				if settled {
					t.Fatal("unknown later custody refunded reservation")
				}
			}
		})
	}
}
