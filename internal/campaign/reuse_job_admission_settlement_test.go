package campaign

import (
	"context"
	"database/sql"
	"testing"

	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	weftsync "github.com/osteele/weft/internal/sync"
)

func submitCappedReuseAdmission(t *testing.T) reuseReceiptFixture {
	t.Helper()
	database := db.SetupTestDB(t)
	store := newMemGraceStore()
	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090", CostPerHourCents: 25})
	if err != nil {
		t.Fatal(err)
	}
	jobID := recordQueuedFixtureJob(t, database, testProjectDir(t), "echo reuse", "capped reuse", "")
	capCents := 100
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	oldUpload, oldPut := uploadSourceToR2, putGraceJobPayload
	t.Cleanup(func() { uploadSourceToR2, putGraceJobPayload = oldUpload, oldPut })
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, "sources/test.tar.gz"), nil
	}
	putGraceJobPayload = func(ctx context.Context, _ controlplane.GraceStore, launchID int64, requestID string, payload controlplane.GraceJobsRequest) error {
		return controlplane.PutGraceJobPayload(ctx, store, launchID, requestID, payload)
	}
	result, err := SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{job})
	if err != nil || len(result.SubmittedJobIDs) != 1 || result.PendingRequestID == "" {
		t.Fatalf("reuse submission %+v: %v", result, err)
	}
	claimed, err := db.GetJobByID(database, jobID)
	if err != nil || claimed.LatestRunID == nil {
		t.Fatalf("reuse claim %+v: %v", claimed, err)
	}
	return reuseReceiptFixture{database: database, store: store, instanceID: instanceID, jobID: jobID, attemptID: *claimed.LatestRunID, requestID: result.PendingRequestID}
}

func TestFundedReuseRejectionReleasesOnlyExactPendingClaim(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	f := submitCappedReuseAdmission(t)
	settled, charge := rentalAdmissionState(t, f.database, f.attemptID)
	if settled || charge.Valid {
		t.Fatalf("offered reuse was not reserved: %v %v", settled, charge)
	}
	if err := db.CloseJobRentalAdmissionNoAllocation(f.database, f.jobID, f.attemptID); err == nil {
		t.Fatal("allocated reuse host was misread as a new no-allocation rental")
	}
	if err := db.CloseJobRentalAdmissionReuseRejected(f.database, f.jobID, f.attemptID, f.requestID); err == nil {
		t.Fatal("pending request alone is not a receiver rejection")
	}
	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
	f.requireClaimRetained(t)
	f.store.putRaw(controlplane.GraceCommandAckKey(f.instanceID, f.requestID), []byte("{unreadable"))
	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
	f.requireClaimRetained(t)
	settled, _ = rentalAdmissionState(t, f.database, f.attemptID)
	if settled {
		t.Fatal("missing or unreadable ack released reservation")
	}
	f.store.agentDecides(t, f.instanceID, controlplane.GraceCommandAck{RequestID: f.requestID, Kind: controlplane.GraceCommandJobs, Accepted: false, Message: "receiver refused before starting"})
	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
	f.requireRolledBackNeutral(t)
	settled, charge = rentalAdmissionState(t, f.database, f.attemptID)
	if !settled || !charge.Valid || charge.Int64 != 0 {
		t.Fatalf("positive no-start rejection still outstanding: %v %v", settled, charge)
	}
	ReconcilePendingReuseJobsRequests(context.Background(), f.database, f.store)
	if n := f.submitFailedEvents(t); n != 1 {
		t.Fatalf("replayed rejection appended %d events", n)
	}
	other, err := db.CreateLaunch(f.database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai", CostPerHourCents: 25})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(f.database, f.jobID, other); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(f.database, f.jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("next attempt %+v: %v", job, err)
	}
	if err := db.BeginJobRentalAdmission(f.database, f.jobID, *job.LatestRunID); err != nil {
		t.Fatal(err)
	}
	grant, err := db.AuthorizeJobRentalSpend(f.database, f.jobID, *job.LatestRunID, 250_000)
	if err != nil || grant == nil || grant.PriorMicros != 0 || grant.ReservationMicros <= 0 {
		t.Fatalf("rejected job cap was not available to a fresh attempt: %+v %v", grant, err)
	}
}
