package campaign

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	weftsync "github.com/osteele/weft/internal/sync"
)

// A real legacy attempt without attributed cost has unknown exposure. Neither
// a terminal queue claim nor the absence of a new accounting row makes it free.
func recordSpendHeldCandidate(t *testing.T, database *sql.DB) int64 {
	t.Helper()
	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo held", "held", "")
	capCents := 100
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
		t.Fatal(err)
	}
	priorLaunch, err := db.CreateLaunch(database, &db.Launch{Provider: "vastai", Status: db.LaunchStatusRunning, CostPerHourCents: 25})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, priorLaunch, "prior-meter-unknown"); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, priorLaunch); err != nil {
		t.Fatal(err)
	}
	if err := db.ResetJobToUnplaced(database, jobID); err != nil {
		t.Fatal(err)
	}
	return jobID
}

func TestJobSpendLaunchHoldDoesNotAllocateOrBlockHealthySibling(t *testing.T) {
	for _, withSibling := range []bool{false, true} {
		t.Run(fmt.Sprintf("healthy_sibling=%v", withSibling), func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			database := setupTestDB(t)
			defer database.Close()
			store := newBootstrapTestStore(t, "")
			heldID := recordSpendHeldCandidate(t, database)
			heldBefore := mustJob(t, database, heldID)
			var attemptsBefore, launchesBefore int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id=?`, heldID).Scan(&attemptsBefore); err != nil {
				t.Fatal(err)
			}
			if err := database.QueryRow(`SELECT COUNT(*) FROM launches`).Scan(&launchesBefore); err != nil {
				t.Fatal(err)
			}
			jobs := []*db.Job{heldBefore}
			var siblingID int64
			if withSibling {
				siblingID = recordQueuedFixtureJob(t, database, testProjectDir(t), "echo healthy", "healthy", "")
				jobs = append(jobs, mustJob(t, database, siblingID))
			}
			var launchID int64
			var manifest cloud.CampaignManifest
			creates := 0
			client := &bootstrapPublicationClient{MockClient: &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
					creates++
					if err := json.Unmarshal(store.object(r2keys.CampaignManifest(launchID)), &manifest); err != nil {
						t.Fatalf("actual provider startup lacks manifest: %v", err)
					}
					return &cloud.Instance{ProviderID: "healthy-rental", Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
				},
				ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
					return &cloud.Instance{ProviderID: id, Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
				},
			}}
			actualLaunch, launchErr := LaunchInstance(context.Background(), client, []cloud.Client{client}, database, nil,
				InstanceGroup{Jobs: jobs}, cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "offer", CostPerHour: .25},
				LaunchOpts{}, cloud.R2Config{Bucket: "test"}, cloud.CreateOpts{Image: cloud.DefaultImage},
				R2Assets{Client: store.client, AgentR2Key: "agents/test"}, nil, nil, func(id int64) { launchID = id })
			if withSibling {
				if launchErr != nil || creates != 1 || actualLaunch <= 0 {
					t.Fatalf("healthy sibling did not launch: id=%d creates=%d err=%v", actualLaunch, creates, launchErr)
				}
				if len(manifest.Jobs) != 1 || manifest.Jobs[0].ID != siblingID {
					t.Fatalf("funding-held job reached provider manifest: %+v", manifest.Jobs)
				}
			} else {
				if _, policy := db.JobRentalSpendRefusalReason(launchErr); !policy || creates != 0 || actualLaunch != 0 {
					t.Fatalf("hold became a rental/infrastructure failure: id=%d creates=%d err=%v", actualLaunch, creates, launchErr)
				}
				var launchesAfter int
				if err := database.QueryRow(`SELECT COUNT(*) FROM launches`).Scan(&launchesAfter); err != nil || launchesAfter != launchesBefore {
					t.Fatalf("policy hold allocated a launch row: before=%d after=%d err=%v", launchesBefore, launchesAfter, err)
				}
			}
			heldAfter := mustJob(t, database, heldID)
			if heldAfter.LaunchID != nil || heldAfter.Status != db.StatusQueued || int64OrZeroForSpendTest(heldAfter.LatestRunID) != int64OrZeroForSpendTest(heldBefore.LatestRunID) {
				t.Fatalf("held job was failed or reattempted: before=%+v after=%+v", heldBefore, heldAfter)
			}
			var attemptsAfter int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id=?`, heldID).Scan(&attemptsAfter); err != nil || attemptsAfter != attemptsBefore {
				t.Fatalf("held job minted an attempt: before=%d after=%d err=%v", attemptsBefore, attemptsAfter, err)
			}
		})
	}
}

func int64OrZeroForSpendTest(value *int64) int64 {
	if value == nil {
		return 0
	}
	return *value
}

func TestJobSpendReuseHoldLeavesHealthySiblingAdmitted(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	database := db.SetupTestDB(t)
	client := publicationReportClient(t, false)
	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090", CostPerHourCents: 25,
	})
	if err != nil {
		t.Fatal(err)
	}
	heldID := recordSpendHeldCandidate(t, database)
	healthyID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo healthy reuse", "healthy reuse", "")
	heldBefore := mustJob(t, database, heldID)
	var attemptsBefore int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id=?`, heldID).Scan(&attemptsBefore); err != nil {
		t.Fatal(err)
	}
	previousUpload, previousPut := uploadSourceToR2, putGraceJobPayload
	t.Cleanup(func() {
		uploadSourceToR2 = previousUpload
		putGraceJobPayload = previousPut
	})
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, sourceDir+".tar.gz"), nil
	}
	var accepted controlplane.GraceJobsRequest
	puts := 0
	putGraceJobPayload = func(_ context.Context, _ controlplane.GraceStore, _ int64, _ string, payload controlplane.GraceJobsRequest) error {
		accepted = payload
		puts++
		return nil
	}
	result, err := SubmitJobsToInstance(context.Background(), database, client, instanceID,
		[]*db.Job{heldBefore, mustJob(t, database, healthyID)})
	if err != nil || len(result.SubmittedJobIDs) != 1 || result.SubmittedJobIDs[0] != healthyID {
		t.Fatalf("spending hold blocked unrelated reuse: submitted=%v err=%v", result.SubmittedJobIDs, err)
	}
	if puts != 1 || len(accepted.Jobs) != 1 || accepted.Jobs[0].ID != healthyID {
		t.Fatalf("held job reached actual reuse request: puts=%d payload=%+v", puts, accepted)
	}
	heldAfter := mustJob(t, database, heldID)
	if heldAfter.LaunchID != nil || heldAfter.Status != db.StatusQueued || int64OrZeroForSpendTest(heldAfter.LatestRunID) != int64OrZeroForSpendTest(heldBefore.LatestRunID) {
		t.Fatalf("held reuse candidate lost prior custody: before=%+v after=%+v", heldBefore, heldAfter)
	}
	var attemptsAfter int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id=?`, heldID).Scan(&attemptsAfter); err != nil || attemptsAfter != attemptsBefore {
		t.Fatalf("deferred reuse minted an attempt: before=%d after=%d err=%v", attemptsBefore, attemptsAfter, err)
	}
}

func TestJobSpendAdmissionDoesNotRelabelDatabaseFailureAsPolicy(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	database := setupTestDB(t)
	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo healthy", "healthy", "")
	job := mustJob(t, database, jobID)
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	var one int
	original := database.QueryRow(`SELECT 1`).Scan(&one)
	if original == nil {
		t.Fatal("closed database did not produce the intended infrastructure failure")
	}
	creates := 0
	client := &bootstrapPublicationClient{MockClient: &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
			creates++
			return nil, fmt.Errorf("unexpected provider call")
		},
	}}
	launchID, err := LaunchInstance(context.Background(), client, []cloud.Client{client}, database, nil,
		InstanceGroup{Jobs: []*db.Job{job}}, cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "offer", CostPerHour: .25},
		LaunchOpts{}, cloud.R2Config{Bucket: "test"}, cloud.CreateOpts{Image: cloud.DefaultImage},
		R2Assets{Client: &r2.Client{}, AgentR2Key: "agents/test"}, nil, nil, nil)
	if _, policy := db.JobRentalSpendRefusalReason(err); policy || !errors.Is(err, original) || launchID != 0 || creates != 0 {
		t.Fatalf("database failure was hidden as a monetary hold: launch=%d creates=%d err=%v", launchID, creates, err)
	}
}
