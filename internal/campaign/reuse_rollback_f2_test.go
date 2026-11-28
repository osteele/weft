package campaign

import (
	"context"
	"database/sql"
	"errors"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	weftsync "github.com/osteele/weft/internal/sync"
)

// The transport failure does not prove non-delivery. Only the move's logical
// claim is undone; the capped offer stays reserved.
func TestMoveReuseRollbackOfferedAdmission(t *testing.T) {
	for _, capped := range []bool{true, false} {
		name := "uncapped"
		if capped {
			name = "capped"
		}
		t.Run(name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			src, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090", CostPerHourCents: 360})
			if err != nil {
				t.Fatal(err)
			}
			dst, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_4090", CostPerHourCents: 360, InstanceType: cloud.InstanceTypeOnDemand})
			if err != nil {
				t.Fatal(err)
			}
			type entry struct{ jobID, sourceAttempt, intentID int64 }
			var entries []entry
			var jobs []*db.Job
			for i := 0; i < 2; i++ {
				jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "python train.py", "move", "")
				if capped {
					capCents := 100
					if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
						t.Fatal(err)
					}
				}
				if err := db.SetJobLaunchID(database, jobID, src); err != nil {
					t.Fatal(err)
				}
				sourceAttempt, err := db.GetLatestAttemptID(database, jobID)
				if err != nil {
					t.Fatal(err)
				}
				if capped {
					if err := db.BeginJobRentalAdmission(database, jobID, sourceAttempt); err != nil {
						t.Fatal(err)
					}
					if _, err := db.AuthorizeJobRentalSpend(database, jobID, sourceAttempt, 0); err != nil {
						t.Fatal(err)
					}
					if err := db.MarkJobRentalAdmissionOffered(database, jobID, sourceAttempt); err != nil {
						t.Fatal(err)
					}
				}
				intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{JobID: jobID, TargetKind: db.MoveTargetExisting, TargetLaunchID: &dst})
				if err != nil {
					t.Fatal(err)
				}
				entries = append(entries, entry{jobID, sourceAttempt, intent.ID})
				jobs = append(jobs, mustJob(t, database, jobID))
			}
			oldUpload, oldSend := uploadSourceToR2, sendGraceJobPayloadNoAck
			t.Cleanup(func() { uploadSourceToR2, sendGraceJobPayloadNoAck = oldUpload, oldSend })
			uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, dir string, _ []string) (weftsync.SourceUploadResult, error) {
				return testSourceUploadResult(dir, "sources/test.tar.gz"), nil
			}
			sendErr := errors.New("transport outcome unknown")
			sendGraceJobPayloadNoAck = func(_ context.Context, _ controlplane.GraceStore, _ int64, _ controlplane.GraceJobsRequest) (string, error) {
				if capped {
					for _, e := range entries {
						var state string
						if err := database.QueryRow(`SELECT admission_state FROM job_rental_accounting WHERE job_id = ? AND attempt_id != ?`, e.jobID, e.sourceAttempt).Scan(&state); err != nil {
							t.Fatal(err)
						}
						if state != "offered" {
							t.Fatalf("admission state = %q", state)
						}
					}
				}
				return "", sendErr
			}
			err = SubmitJobsToInstanceForMove(context.Background(), database, nil, dst, jobs)
			if !errors.Is(err, sendErr) {
				t.Fatalf("send error lost: %v", err)
			}
			if _, hold := db.JobRentalSpendRefusalReason(err); hold != capped {
				t.Fatalf("closure hold = %v, want %v: %v", hold, capped, err)
			}
			for _, e := range entries {
				intent, err := db.GetOpenMoveIntent(database, e.jobID)
				if err != nil || intent != nil {
					t.Fatalf("open intent: %+v, %v", intent, err)
				}
				job := mustJob(t, database, e.jobID)
				if job.LaunchID == nil || *job.LaunchID != src || job.LatestRunID == nil || *job.LatestRunID != e.sourceAttempt {
					t.Fatalf("source authority changed: %+v", job)
				}
				var attemptID int64
				var reason string
				if err := database.QueryRow(`SELECT id, COALESCE(abandoned_reason, '') FROM job_attempts WHERE move_intent_id = ?`, e.intentID).Scan(&attemptID, &reason); err != nil {
					t.Fatal(err)
				}
				if reason != db.AttemptAbandonedMoveDestinationRejected {
					t.Fatalf("loser %d reason = %q", attemptID, reason)
				}
				if capped {
					var state string
					var settled bool
					if err := database.QueryRow(`SELECT admission_state, settled FROM job_rental_accounting WHERE job_id = ? AND attempt_id = ?`, e.jobID, attemptID).Scan(&state, &settled); err != nil {
						t.Fatal(err)
					}
					if state != "offered" || settled {
						t.Fatalf("reservation changed: %q settled=%v", state, settled)
					}
				}
			}
		})
	}
}

func TestRollbackReuseClaimsUnofferedAndCleanupErrors(t *testing.T) {
	database := db.SetupTestDB(t)
	src, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", CostPerHourCents: 360})
	if err != nil {
		t.Fatal(err)
	}
	dst, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", CostPerHourCents: 360})
	if err != nil {
		t.Fatal(err)
	}
	var jobs []*db.Job
	var moves []reuseMoveClaim
	for i := 0; i < 2; i++ {
		jobID, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), "echo ok", "move", "")
		if err != nil {
			t.Fatal(err)
		}
		capCents := 100
		if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
			t.Fatal(err)
		}
		if err := db.SetJobLaunchID(database, jobID, src); err != nil {
			t.Fatal(err)
		}
		sourceAttempt, err := db.GetLatestAttemptID(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.BeginJobRentalAdmission(database, jobID, sourceAttempt); err != nil {
			t.Fatal(err)
		}
		if _, err := db.AuthorizeJobRentalSpend(database, jobID, sourceAttempt, 0); err != nil {
			t.Fatal(err)
		}
		if err := db.MarkJobRentalAdmissionOffered(database, jobID, sourceAttempt); err != nil {
			t.Fatal(err)
		}
		intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{JobID: jobID, TargetKind: db.MoveTargetExisting, TargetLaunchID: &dst})
		if err != nil {
			t.Fatal(err)
		}
		attempt, err := db.CreateMoveTargetAttempt(database, intent.ID, jobID, "", &dst, db.StatusQueued)
		if err != nil {
			t.Fatal(err)
		}
		if err := db.BeginJobRentalAdmission(database, jobID, attempt); err != nil {
			t.Fatal(err)
		}
		if _, err := db.AuthorizeJobRentalSpend(database, jobID, attempt, 0); err != nil {
			t.Fatal(err)
		}
		job := mustJob(t, database, jobID)
		job.LatestRunID = &attempt
		jobs = append(jobs, job)
		moves = append(moves, reuseMoveClaim{intentID: intent.ID, jobID: jobID, attemptID: attempt})
	}
	moves[0].attemptID = 0 // Real invalid-attempt error; later intent still resolves.
	err = rollbackReuseClaims(database, jobs, nil, moves, true)
	if err == nil {
		t.Fatal("expected loser cleanup error")
	}
	for _, move := range moves {
		intent, err := db.GetOpenMoveIntent(database, move.jobID)
		if err != nil || intent != nil {
			t.Fatalf("intent still open: %+v, %v", intent, err)
		}
	}
	var reason string
	if err := database.QueryRow(`SELECT COALESCE(abandoned_reason, '') FROM job_attempts WHERE id = ?`, moves[1].attemptID).Scan(&reason); err != nil {
		t.Fatal(err)
	}
	if reason != db.AttemptAbandonedMoveDestinationRejected {
		t.Fatalf("second loser reason = %q", reason)
	}
	for _, job := range jobs {
		var state string
		var settled bool
		if err := database.QueryRow(`SELECT admission_state, settled FROM job_rental_accounting WHERE job_id = ? AND attempt_id = ?`, job.ID, *job.LatestRunID).Scan(&state, &settled); err != nil {
			t.Fatal(err)
		}
		if state != "unoffered" || !settled {
			t.Fatalf("unoffered admission: %q settled=%v", state, settled)
		}
	}
}

func TestRollbackReuseClaimsOrdinaryOfferedHold(t *testing.T) {
	database := db.SetupTestDB(t)
	launch, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", CostPerHourCents: 360})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), "echo ok", "ordinary", "")
	if err != nil {
		t.Fatal(err)
	}
	capCents := 100
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, launch); err != nil {
		t.Fatal(err)
	}
	attempt, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.BeginJobRentalAdmission(database, jobID, attempt); err != nil {
		t.Fatal(err)
	}
	if _, err := db.AuthorizeJobRentalSpend(database, jobID, attempt, 0); err != nil {
		t.Fatal(err)
	}
	if err := db.MarkJobRentalAdmissionOffered(database, jobID, attempt); err != nil {
		t.Fatal(err)
	}
	err = rollbackReuseClaims(database, []*db.Job{mustJob(t, database, jobID)}, []int64{jobID}, nil, false)
	if _, hold := db.JobRentalSpendRefusalReason(err); !hold {
		t.Fatalf("closure error lost: %v", err)
	}
	if job := mustJob(t, database, jobID); job.LaunchID != nil {
		t.Fatalf("ordinary claim not reset: %+v", job)
	}
	var state string
	var settled bool
	if err := database.QueryRow(`SELECT admission_state, settled FROM job_rental_accounting WHERE attempt_id = ?`, attempt).Scan(&state, &settled); err != nil {
		t.Fatal(err)
	}
	if state != "offered" || settled {
		t.Fatalf("reservation changed: %q settled=%v", state, settled)
	}
}
