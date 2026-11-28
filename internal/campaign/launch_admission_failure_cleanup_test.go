package campaign

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestLaunchAdmissionFailureCleansClaimsAndTerminatesLaunch(t *testing.T) {
	for _, mode := range []string{"ordinary", "hedge"} {
		for _, failure := range []string{"database", "policy"} {
			t.Run(mode+"/"+failure, func(t *testing.T) {
				t.Setenv("HOME", t.TempDir())
				database := setupTestDB(t)
				defer database.Close()
				store := newBootstrapTestStore(t, "")
				first := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo first", "first", "")
				second := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo second", "second", "")
				capCents := 100
				for _, jobID := range []int64{first, second} {
					if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
						t.Fatal(err)
					}
				}
				if failure == "database" {
					// Fail the native ledger write, after an earlier claim has
					// already established its admission. No campaign code is mocked.
					_, err := database.Exec(fmt.Sprintf(`CREATE TRIGGER fail_admission_write BEFORE INSERT ON job_rental_accounting
						WHEN NEW.job_id=%d BEGIN SELECT RAISE(ABORT,'injected admission write failure'); END`, second))
					if err != nil {
						t.Fatal(err)
					}
				} else {
					// Advance the durable legacy fence at claim time, after healthy
					// preflight but before BeginJobRentalAdmission. Exercise its real
					// policy refusal rather than relabeling a SQL error as a hold.
					for _, event := range []string{"INSERT", "UPDATE OF launch_id"} {
						name := "advance_admission_fence_insert"
						if event != "INSERT" {
							name = "advance_admission_fence_update"
						}
						_, err := database.Exec(fmt.Sprintf(`CREATE TRIGGER %s AFTER %s ON job_attempts
							WHEN NEW.job_id=%d AND NEW.launch_id IS NOT NULL BEGIN
							UPDATE job_rental_admission_fence SET last_legacy_attempt_id=MAX(last_legacy_attempt_id,NEW.id) WHERE id=1; END`, name, event, second))
						if err != nil {
							t.Fatal(err)
						}
					}
				}
				jobs := []*db.Job{mustJob(t, database, first), mustJob(t, database, second)}
				creates := 0
				client := &bootstrapPublicationClient{MockClient: &cloud.MockClient{
					ProviderVal: cloud.ProviderVastai,
					CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
						creates++
						return nil, fmt.Errorf("unexpected provider create after admission failure")
					},
				}}
				opts := LaunchOpts{}
				var peerLaunchID int64
				var peerDone chan error
				peerJoined := false
				if mode == "hedge" {
					var err error
					peerLaunchID, err = db.CreateLaunch(database, &db.Launch{
						Provider: "vastai", Status: db.LaunchStatusLaunching, CostPerHourCents: 25,
					})
					if err != nil {
						t.Fatal(err)
					}
					opts.hedgeBatch = newHedgeLaunchBatch(database, store.client, jobs, 2, time.Now().Add(10*time.Minute))
					opts.hedgeSlot = 0
					opts.hedgeDeadline = opts.hedgeBatch.deadline
					peerDone = make(chan error, 1)
					batch := opts.hedgeBatch
					go func() {
						_, err := batch.register(1, peerLaunchID)
						peerDone <- err
					}()
					t.Cleanup(func() {
						batch.abortUnregistered(0, fmt.Errorf("fixture ended before registration"))
						if !peerJoined {
							select {
							case <-peerDone:
							case <-time.After(5 * time.Second):
								t.Error("hedge registration fixture did not stop")
							}
						}
					})
				}
				launchID, err := LaunchInstance(context.Background(), client, []cloud.Client{client}, database, nil,
					InstanceGroup{Jobs: jobs}, cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "offer", CostPerHour: .25},
					opts, cloud.R2Config{Bucket: "test"}, cloud.CreateOpts{Image: cloud.DefaultImage},
					R2Assets{Client: store.client, AgentR2Key: "agents/test"}, nil, nil, nil)
				if peerDone != nil {
					select {
					case peerErr := <-peerDone:
						peerJoined = true
						if peerErr != nil {
							t.Fatalf("native hedge registration: %v", peerErr)
						}
					case <-time.After(5 * time.Second):
						t.Fatal("native hedge registration did not complete")
					}
				}
				if launchID <= 0 || err == nil || creates != 0 {
					t.Fatalf("fixture missed native admission boundary: launch=%d creates=%d err=%v", launchID, creates, err)
				}
				_, policy := db.JobRentalSpendRefusalReason(err)
				if failure == "policy" {
					if !policy {
						t.Fatalf("native policy hold was lost: %v", err)
					}
				} else if policy || !strings.Contains(err.Error(), "injected admission write failure") {
					t.Fatalf("SQL failure hidden or misclassified: %v", err)
				}
				launch, getErr := db.GetLaunch(database, launchID)
				if getErr != nil {
					t.Fatal(getErr)
				}
				wantStatus, wantReason := db.LaunchStatusFailed, db.TerminationReasonInfraFailure
				if failure == "policy" {
					wantStatus, wantReason = db.LaunchStatusCancelled, db.TerminationReasonCancelled
				}
				if launch.Status != wantStatus || launch.TerminationReason != wantReason {
					t.Errorf("admission failure stranded or misclassified launch: status=%s reason=%s want=%s/%s", launch.Status, launch.TerminationReason, wantStatus, wantReason)
				}
				for _, jobID := range []int64{first, second} {
					job := mustJob(t, database, jobID)
					claimedByFailedLaunch := job.LaunchID != nil && *job.LaunchID == launchID
					unexpectedClaim := job.LaunchID != nil && (mode != "hedge" || *job.LaunchID != peerLaunchID)
					if job.Status != db.StatusQueued || claimedByFailedLaunch || unexpectedClaim {
						t.Errorf("admission failure stranded claim: job=%d status=%s launch=%v", jobID, job.Status, job.LaunchID)
					}
				}
				var open, providerAttempts int
				if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE launch_id=? AND (end_time IS NULL OR end_time=0)`, launchID).Scan(&open); err != nil {
					t.Fatal(err)
				}
				if err := database.QueryRow(`SELECT COUNT(*) FROM rental_create_attempts WHERE launch_id=?`, launchID).Scan(&providerAttempts); err != nil {
					t.Fatal(err)
				}
				if open != 0 || providerAttempts != 0 {
					t.Errorf("unstarted launch retained physical claims or created provider custody: open=%d provider_attempts=%d", open, providerAttempts)
				}
				if mode == "ordinary" || failure == "database" {
					var settled bool
					if err := database.QueryRow(`SELECT settled FROM job_rental_accounting WHERE job_id=?`, first).Scan(&settled); err != nil || !settled {
						t.Errorf("earlier never-offered admission not settled: settled=%v err=%v", settled, err)
					}
				}
				if mode == "hedge" {
					peer, err := db.GetLaunch(database, peerLaunchID)
					if err != nil || peer.Status != db.LaunchStatusLaunching {
						t.Errorf("failed slot changed sibling launch: %+v, %v", peer, err)
					}
					var siblingOpen int
					if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE launch_id=? AND (end_time IS NULL OR end_time=0)`, peerLaunchID).Scan(&siblingOpen); err != nil || siblingOpen != len(jobs) {
						t.Errorf("failed slot closed sibling attempts: open=%d want=%d err=%v", siblingOpen, len(jobs), err)
					}
				}
			})
		}
	}
}
