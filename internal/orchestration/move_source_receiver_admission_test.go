package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/bidding"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

func TestMoveSourceReceiverRefusalPreservesQueuedSource(t *testing.T) {
	for _, target := range []struct {
		name string
		opt  Option
	}{
		{name: "inventory", opt: Option{Kind: OptionKindOnPrem, Host: "host-beta", Eligible: true}},
		{name: "existing rental", opt: Option{Kind: OptionKindExisting, InstanceID: 1, Eligible: true}},
		{name: "new rental", opt: Option{Kind: OptionKindNew, IsNew: true, Eligible: true,
			Offer: &cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "destination-offer", GPUName: "A100"}}},
	} {
		for _, sourceState := range []string{"protocol five", "unobservable receiver"} {
			t.Run(target.name+"/"+sourceState, func(t *testing.T) {
				database := db.SetupTestDB(t)
				job := recordMoveReceiverJob(t, database, "host-alpha")
				opt := target.opt
				wantRentals := 0
				if opt.Kind == OptionKindExisting {
					launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: string(cloud.ProviderVastai)})
					if err != nil {
						t.Fatal(err)
					}
					opt.InstanceID = launchID
					wantRentals = 1
				}
				sourceErr := fmt.Errorf("inventory source host-alpha: %s", sourceState)
				stubMoveReceiverObservation(t, func(host string, _ time.Duration) error {
					if host != "host-alpha" {
						t.Fatalf("source observation targeted %q, want original host-alpha", host)
					}
					return sourceErr
				})
				oldQueue := queueHostMoveJob
				queueHostMoveJob = func(*sql.DB, *db.Job, time.Duration) error {
					return errors.New("destination queue must not accept an incompatible source")
				}
				t.Cleanup(func() { queueHostMoveJob = oldQueue })

				_, err := ExecuteOption(context.Background(), database, nil, nil, nil, job.ID, opt)
				if !errors.Is(err, sourceErr) {
					t.Fatalf("move error = %v, want original source refusal %v", err, sourceErr)
				}
				assertMoveSourceUnchanged(t, database, job)
				assertMoveRentalCount(t, database, wantRentals)
				intent, err := db.GetMoveIntent(database, 1)
				if err != nil {
					t.Fatal(err)
				}
				if intent == nil || intent.State != db.MoveIntentStateCanceled || intent.TargetAttemptID != nil {
					t.Fatalf("refused move intent = %+v, want canceled without a destination attempt", intent)
				}
			})
		}
	}
}

func TestBulkMoveSourceReceiverRefusalPrecedesEveryRentalAllocation(t *testing.T) {
	for _, sourceState := range []string{"protocol five", "unobservable receiver"} {
		t.Run(sourceState, func(t *testing.T) {
			database := db.SetupTestDB(t)
			unplaced := recordMoveReceiverJob(t, database, "")
			source := recordMoveReceiverJob(t, database, "host-alpha")
			sourceErr := fmt.Errorf("inventory source host-alpha: %s", sourceState)
			stubMoveReceiverObservation(t, func(host string, _ time.Duration) error {
				if host != "host-alpha" {
					t.Fatalf("source observation targeted %q, want host-alpha", host)
				}
				return sourceErr
			})

			_, err := executeNewInstanceLaunchWithMoveIntents(newInstanceLaunchExecutionOptions{
				Database: database,
				Groups: []campaign.InstanceGroup{
					{Jobs: []*db.Job{unplaced}},
					{Jobs: []*db.Job{source}},
				},
				LaunchCampaign: allocateMoveReceiverRental,
			})
			if !errors.Is(err, sourceErr) {
				t.Fatalf("bulk move error = %v, want original source refusal %v", err, sourceErr)
			}
			assertMoveRentalCount(t, database, 0)
			assertMoveSourceUnchanged(t, database, unplaced)
			assertMoveSourceUnchanged(t, database, source)
			for _, job := range []*db.Job{unplaced, source} {
				var open, targeted int
				if err := database.QueryRow(`SELECT COUNT(*) FROM move_intents WHERE job_id = ? AND state = 'open'`, job.ID).Scan(&open); err != nil {
					t.Fatal(err)
				}
				if err := database.QueryRow(`SELECT COUNT(*) FROM move_intents WHERE job_id = ? AND target_attempt_id IS NOT NULL`, job.ID).Scan(&targeted); err != nil {
					t.Fatal(err)
				}
				if open != 0 || targeted != 0 {
					t.Fatalf("job %d after bulk refusal: open intents=%d, destination attempts=%d", job.ID, open, targeted)
				}
			}
		})
	}
}

func TestBulkMoveAdmitsCompatibleAndSourceFreeJobs(t *testing.T) {
	for _, sourceHost := range []string{"", "host-alpha"} {
		name := sourceHost
		if name == "" {
			name = "unplaced"
		}
		t.Run(name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			job := recordMoveReceiverJob(t, database, sourceHost)
			stubMoveReceiverObservation(t, func(host string, _ time.Duration) error {
				if sourceHost == "" || host != sourceHost {
					t.Fatalf("unexpected source receiver observation %q for source %q", host, sourceHost)
				}
				return nil
			})
			execution, err := executeNewInstanceLaunchWithMoveIntents(newInstanceLaunchExecutionOptions{
				Database:       database,
				Groups:         []campaign.InstanceGroup{{Jobs: []*db.Job{job}}},
				LaunchCampaign: allocateMoveReceiverRental,
			})
			if err != nil {
				t.Fatal(err)
			}
			execution.Confirm("destination accepted")
			after, err := db.GetJobByID(database, job.ID)
			if err != nil {
				t.Fatal(err)
			}
			if after.LaunchID == nil || execution.Result == nil || len(execution.Result.InstanceIDs) != 1 || *after.LaunchID != execution.Result.InstanceIDs[0] {
				t.Fatalf("job destination = %v, launch result = %+v", after.LaunchID, execution.Result)
			}
			if after.LatestRunID == nil || (job.LatestRunID != nil && *after.LatestRunID == *job.LatestRunID) {
				t.Fatalf("destination did not receive its own attempt: before=%v after=%v", job.LatestRunID, after.LatestRunID)
			}
		})
	}
}

func recordMoveReceiverJob(t *testing.T, database *sql.DB, host string) *db.Job {
	t.Helper()
	jobID, err := db.RecordQueuedWithGPU(database, host, t.TempDir(), "python train.py", "move receiver admission", "A100")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if host != "" && job.LatestRunID == nil {
		t.Fatal("queued job has no source attempt")
	}
	return job
}

func stubMoveReceiverObservation(t *testing.T, observe func(string, time.Duration) error) {
	t.Helper()
	previous := requireMoveSourceReceiverProtocol
	requireMoveSourceReceiverProtocol = observe
	t.Cleanup(func() { requireMoveSourceReceiverProtocol = previous })
}

func assertMoveSourceUnchanged(t *testing.T, database *sql.DB, before *db.Job) {
	t.Helper()
	after, err := db.GetJobByID(database, before.ID)
	if err != nil {
		t.Fatal(err)
	}
	sameAttempt := after.LatestRunID == nil && before.LatestRunID == nil
	if after.LatestRunID != nil && before.LatestRunID != nil {
		sameAttempt = *after.LatestRunID == *before.LatestRunID
	}
	if after.Status != db.StatusQueued || after.Host != before.Host || after.LaunchID != nil || !sameAttempt {
		t.Fatalf("source changed after refusal: before=%+v after=%+v", before, after)
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, before.ID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	wantAttempts := 0
	if before.LatestRunID != nil {
		wantAttempts = 1
	}
	if attempts != wantAttempts {
		t.Fatalf("job %d has %d attempts after refusal, want original count %d", before.ID, attempts, wantAttempts)
	}
}

func assertMoveRentalCount(t *testing.T, database *sql.DB, want int) {
	t.Helper()
	var rentals int
	if err := database.QueryRow(`SELECT COUNT(*) FROM launches`).Scan(&rentals); err != nil {
		t.Fatal(err)
	}
	if rentals != want {
		t.Fatalf("rental count after source admission refusal = %d, want unchanged %d", rentals, want)
	}
}

func allocateMoveReceiverRental(
	_ []cloud.Client,
	database *sql.DB,
	groups []campaign.InstanceGroup,
	_ []cloud.Offer,
	_ []campaign.CostEstimate,
	_ *bidding.SurvivalModel,
	_ campaign.LaunchOpts,
	_ cloud.R2Config,
	_ func(cloud.Provider) (cloud.CreateOpts, error),
	_ func(campaign.LaunchEvent),
	_ func(int64),
	onInstanceRegistered func(campaign.InstanceGroup, int64),
) (*campaign.LaunchResult, error) {
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: string(cloud.ProviderVastai)})
	if err != nil {
		return nil, err
	}
	for _, group := range groups {
		onInstanceRegistered(group, launchID)
		for _, job := range group.Jobs {
			intent, err := db.GetOpenMoveIntent(database, job.ID)
			if err != nil {
				return nil, err
			}
			if intent == nil {
				return nil, fmt.Errorf("job %d has no pending move intent", job.ID)
			}
			if _, err := db.CreateMoveTargetAttempt(database, intent.ID, job.ID, "", &launchID, db.StatusQueued); err != nil {
				return nil, err
			}
			if err := db.ConfirmMoveTargetAccepted(database, intent.ID, "destination accepted"); err != nil {
				return nil, err
			}
		}
	}
	return &campaign.LaunchResult{InstanceIDs: []int64{launchID}}, nil
}
