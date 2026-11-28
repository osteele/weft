package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/cloudneeds"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	weftsync "github.com/osteele/weft/internal/sync"
)

func dependencyAdmissionJobs(t *testing.T, database *sql.DB) (*db.Job, *db.Job) {
	t.Helper()
	producerID := recordQueuedFixtureJob(t, database, testProjectDir(t), "produce", "producer", "")
	if _, err := db.CreateAttempt(database, producerID, "", nil, db.StatusCompleted); err != nil {
		t.Fatal(err)
	}
	newJob := func(command string) *db.Job {
		id := recordQueuedFixtureJob(t, database, testProjectDir(t), command, command, "")
		job, err := db.GetJobByID(database, id)
		if err != nil {
			t.Fatal(err)
		}
		return job
	}
	consumer := newJob("consume")
	if err := db.SetJobNeeds(database, consumer.ID, []string{fmt.Sprintf("output/model:%d", producerID)}); err != nil {
		t.Fatal(err)
	}
	// Leave the caller's Needs stale: admission must read durable semantics.
	return consumer, newJob("healthy sibling")
}

// assertConsumerDependencyState checks the consumer's disposition after a
// dependency refusal: a confirmed failure is terminal and actionable, any
// other outcome leaves it unplaced, waitable, and without an active rental claim.
// Neither may poison breaker or provider health.
func assertConsumerDependencyState(t *testing.T, database *sql.DB, consumer *db.Job, failed bool) {
	t.Helper()
	got, err := db.GetJobByID(database, consumer.ID)
	if err != nil {
		t.Fatal(err)
	}
	if failed {
		if got.Status != db.StatusFailed || got.FailureReason != db.FailureReasonDependencyFailed || !strings.Contains(got.ErrorMessage, "output/model") {
			t.Fatalf("consumer = status %q, failure %q, error %q; want actionable terminal dependency failure", got.Status, got.FailureReason, got.ErrorMessage)
		}
	} else if got.Status != db.StatusQueued || got.FailureReason != "" || got.LaunchID != nil {
		t.Fatalf("consumer = status %q, failure %q, launch %v; unconfirmed evidence must remain waitable", got.Status, got.FailureReason, got.LaunchID)
	}
	unplaced, err := db.ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatal(err)
	}
	consumerEligible := false
	for _, job := range unplaced {
		consumerEligible = consumerEligible || job.ID == consumer.ID
	}
	if consumerEligible == failed {
		t.Fatalf("next-pass eligibility: consumer=%t, terminal=%t", consumerEligible, failed)
	}
	metrics, err := queryRunawayMetrics(database, 0, []int64{consumer.ID}, time.Now().Add(-time.Hour).Unix(), time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	if metrics.InfraFailureCount != 0 || metrics.OrphanedCount != 0 {
		t.Fatalf("dependency admission poisoned breaker counts: %+v", metrics)
	}
	providers, err := failingProvidersInWindow(database, []int64{consumer.ID}, time.Now().Add(-time.Hour).Unix())
	if err != nil {
		t.Fatal(err)
	}
	if len(providers) != 0 {
		t.Fatalf("dependency admission penalized healthy providers: %v", providers)
	}
}

// assertDependencyAdmissionState is assertConsumerDependencyState plus a
// sibling that this placement did not touch and remains eligible.
func assertDependencyAdmissionState(t *testing.T, database *sql.DB, consumer, sibling *db.Job, failed bool) {
	t.Helper()
	assertConsumerDependencyState(t, database, consumer, failed)
	unplaced, err := db.ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatal(err)
	}
	for _, job := range unplaced {
		if job.ID == sibling.ID {
			return
		}
	}
	t.Fatalf("sibling %d is not eligible for a later pass", sibling.ID)
}

var dependencyAdmissionCauses = []struct {
	name   string
	cause  error
	failed bool
}{
	{"ready bytes absent", cloudneeds.ErrArtifactPublicationMissing, true},
	{"publication failed", cloudneeds.ErrArtifactPublicationFailed, true},
	{"publication pending", cloudneeds.ErrArtifactPublicationPending, false},
	{"publication unknown", cloudneeds.ErrArtifactPublicationUnknown, false},
	{"network unavailable", context.DeadlineExceeded, false},
}

func stubDependencyCause(t *testing.T, cause error) {
	t.Helper()
	previous := resolveCloudNeedsFunc
	t.Cleanup(func() { resolveCloudNeedsFunc = previous })
	resolveCloudNeedsFunc = func(_ context.Context, _ *sql.DB, _ *r2.Client, specs []string) ([]cloud.CloudNeed, error) {
		return nil, fmt.Errorf("%w: requires %s", cause, specs[0])
	}
}

// A fresh launch whose only job waits on (or has confirmed failure of) its
// dependency allocates nothing at all: no launch row, no provider create, no
// attempt.
func TestCloudDependencyPreflightBeforeAllocation(t *testing.T) {
	for _, tc := range dependencyAdmissionCauses {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			consumer, sibling := dependencyAdmissionJobs(t, database)
			stubDependencyCause(t, tc.cause)
			client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
				t.Fatal("provider creation must not occur after failed dependency admission")
				return nil, nil
			}}
			id, err := LaunchInstance(context.Background(), client, nil, database, nil, InstanceGroup{Jobs: []*db.Job{consumer}}, cloud.Offer{Provider: cloud.ProviderVastai}, LaunchOpts{}, cloud.R2Config{}, cloud.CreateOpts{}, R2Assets{Client: &r2.Client{}}, nil, nil, nil)
			if id != 0 {
				t.Fatalf("allocated launch %d before dependency admission", id)
			}
			if !errors.Is(err, tc.cause) {
				t.Fatalf("admission error = %v, want %v", err, tc.cause)
			}
			var rentalAttempts int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND launch_id IS NOT NULL`, consumer.ID).Scan(&rentalAttempts); err != nil {
				t.Fatal(err)
			}
			if rentalAttempts != 0 {
				t.Fatalf("pre-allocation dependency refusal created %d rental attempts", rentalAttempts)
			}
			assertDependencyAdmissionState(t, database, consumer, sibling, tc.failed)
		})
	}
}

// One unready or failed dependency never holds back a healthy independent
// sibling: the batch is filtered, not refused.
func TestPreflightCloudNeedsKeepsHealthySiblingAdmitted(t *testing.T) {
	for _, tc := range dependencyAdmissionCauses {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			consumer, sibling := dependencyAdmissionJobs(t, database)
			stubDependencyCause(t, tc.cause)
			admitted, deferred, err := preflightCloudNeeds(context.Background(), database, &r2.Client{}, []*db.Job{consumer, sibling}, true)
			if err != nil {
				t.Fatalf("preflight refused the healthy sibling: %v", err)
			}
			if got := jobIDList(admitted); len(got) != 1 || got[0] != sibling.ID {
				t.Fatalf("admitted = %v, want only sibling %d", got, sibling.ID)
			}
			if tc.failed {
				if len(deferred) != 0 {
					t.Fatalf("deferred = %v; a confirmed failure is not deferred", jobIDList(deferred))
				}
			} else if got := jobIDList(deferred); len(got) != 1 || got[0] != consumer.ID {
				t.Fatalf("deferred = %v, want consumer %d", got, consumer.ID)
			}
			assertDependencyAdmissionState(t, database, consumer, sibling, tc.failed)
		})
	}
}

// Reuse admission filters the same way: the healthy sibling is claimed and
// submitted, the consumer is deferred (or failed alone) without a claim, and
// the healthy instance is not disturbed.
func TestReuseSubmissionSubmitsHealthySiblingAndDefersConsumer(t *testing.T) {
	for _, tc := range dependencyAdmissionCauses {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			consumer, sibling := dependencyAdmissionJobs(t, database)
			stubDependencyCause(t, tc.cause)
			instanceID, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090"})
			if err != nil {
				t.Fatal(err)
			}
			prevUpload, prevPut := uploadSourceToR2, putGraceJobPayload
			t.Cleanup(func() { uploadSourceToR2, putGraceJobPayload = prevUpload, prevPut })
			uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
				return testSourceUploadResult(sourceDir, sourceDir+".tar.gz"), nil
			}
			var payloads []controlplane.GraceJobsRequest
			putGraceJobPayload = func(_ context.Context, _ controlplane.GraceStore, _ int64, _ string, payload controlplane.GraceJobsRequest) error {
				payloads = append(payloads, payload)
				return nil
			}
			result, err := SubmitJobsToInstance(context.Background(), database, &r2.Client{}, instanceID, []*db.Job{sibling, consumer})
			if err != nil {
				t.Fatalf("reuse refused the healthy sibling: %v", err)
			}
			if len(result.SubmittedJobIDs) != 1 || result.SubmittedJobIDs[0] != sibling.ID {
				t.Fatalf("submitted = %v, want only sibling %d", result.SubmittedJobIDs, sibling.ID)
			}
			if len(payloads) != 1 || len(payloads[0].Jobs) != 1 || payloads[0].Jobs[0].ID != sibling.ID {
				t.Fatalf("payloads = %+v, want only the sibling", payloads)
			}
			assertConsumerDependencyState(t, database, consumer, tc.failed)
			launch, err := db.GetLaunch(database, instanceID)
			if err != nil {
				t.Fatal(err)
			}
			if launch.Status != db.LaunchStatusRunning {
				t.Fatalf("healthy reuse launch changed to %s", launch.Status)
			}
		})
	}
}

func TestLaunchInstanceDependencyChangesAfterClaim(t *testing.T) {
	for _, cause := range []error{cloudneeds.ErrArtifactPublicationMissing, cloudneeds.ErrArtifactPublicationPending, context.DeadlineExceeded} {
		t.Run(cause.Error(), func(t *testing.T) {
			database := db.SetupTestDB(t)
			consumer, sibling := dependencyAdmissionJobs(t, database)
			previous := resolveCloudNeedsFunc
			t.Cleanup(func() { resolveCloudNeedsFunc = previous })
			claimed := false
			resolveCloudNeedsFunc = func(_ context.Context, _ *sql.DB, _ *r2.Client, specs []string) ([]cloud.CloudNeed, error) {
				if claimed {
					return nil, fmt.Errorf("%w: requires %s", cause, specs[0])
				}
				return []cloud.CloudNeed{{Spec: specs[0], Path: "output/model", R2Key: "jobs/producer/output/model"}}, nil
			}
			client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
				t.Fatal("provider create after rejected dependency")
				return nil, nil
			}}
			id, err := LaunchInstance(context.Background(), client, nil, database, nil, InstanceGroup{Jobs: []*db.Job{sibling, consumer}}, cloud.Offer{Provider: cloud.ProviderVastai}, LaunchOpts{}, cloud.R2Config{}, cloud.CreateOpts{}, R2Assets{Client: &r2.Client{}}, nil, nil, func(int64) { claimed = true })
			if !errors.Is(err, cause) || id == 0 {
				t.Fatalf("launch id=%d error=%v, want allocated launch rejected for %v", id, err, cause)
			}
			launch, err := db.GetLaunch(database, id)
			if err != nil {
				t.Fatal(err)
			}
			failed := confirmedCloudDependencyFailure(cause)
			wantReason := db.TerminationReasonCancelled
			if failed {
				wantReason = db.TerminationReasonInvalidRequest
			}
			if !db.IsTerminalLaunchStatus(launch.Status) || launch.TerminationReason != wantReason {
				t.Fatalf("launch status=%q reason=%q, want terminal %s", launch.Status, launch.TerminationReason, wantReason)
			}
			assertDependencyAdmissionState(t, database, consumer, sibling, failed)
		})
	}
}

// sameBatchNeedsJobs records an unfinished producer, its consumer and an
// unrelated sibling, all unplaced.
func sameBatchNeedsJobs(t *testing.T, database *sql.DB) (producer, consumer, sibling *db.Job) {
	t.Helper()
	record := func(command string) *db.Job {
		id, err := db.RecordQueued(database, "", testProjectDir(t), command, command)
		if err != nil {
			t.Fatal(err)
		}
		return mustJob(t, database, id)
	}
	producer = record("produce")
	consumer = record("consume")
	sibling = record("sibling")
	if err := db.SetJobNeeds(database, consumer.ID, []string{fmt.Sprintf("output/model:%d", producer.ID)}); err != nil {
		t.Fatal(err)
	}
	return producer, mustJob(t, database, consumer.ID), sibling
}

func jobIDList(jobs []*db.Job) []int64 {
	out := make([]int64, 0, len(jobs))
	for _, job := range jobs {
		out = append(out, job.ID)
	}
	return out
}

func TestPreflightCloudNeedsDefersConsumerOfSameBatchProducer(t *testing.T) {
	database := db.SetupTestDB(t)
	producer, consumer, sibling := sameBatchNeedsJobs(t, database)
	previous := resolveCloudNeedsFunc
	t.Cleanup(func() { resolveCloudNeedsFunc = previous })
	resolveCloudNeedsFunc = func(context.Context, *sql.DB, *r2.Client, []string) ([]cloud.CloudNeed, error) {
		t.Fatal("an unfinished producer has nothing to look up in R2")
		return nil, nil
	}
	reasonsBefore, err := db.GetJobPlacementReasons(context.Background(), database, consumer.ID)
	if err != nil {
		t.Fatal(err)
	}

	admitted, deferred, err := preflightCloudNeeds(context.Background(), database, &r2.Client{}, []*db.Job{consumer, producer, sibling}, true)
	if err != nil {
		t.Fatalf("preflight rejected the batch: %v; the producer must stay schedulable", err)
	}
	if got, want := jobIDList(admitted), []int64{producer.ID, sibling.ID}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("admitted = %v, want %v", got, want)
	}
	if got := jobIDList(deferred); len(got) != 1 || got[0] != consumer.ID {
		t.Fatalf("deferred = %v, want consumer %d", got, consumer.ID)
	}
	got := mustJob(t, database, consumer.ID)
	if got.Status != db.StatusQueued || got.FailureReason != "" || got.LaunchID != nil {
		t.Fatalf("deferred consumer = status %q failure %q launch %v; want unplaced and waitable", got.Status, got.FailureReason, got.LaunchID)
	}
	// Deferral is side-effect free for the consumer.
	reasonsAfter, err := db.GetJobPlacementReasons(context.Background(), database, consumer.ID)
	if err != nil || fmt.Sprint(reasonsAfter) != fmt.Sprint(reasonsBefore) {
		t.Fatalf("placement reasons = %v, %v; want unchanged %v while deferred", reasonsAfter, err, reasonsBefore)
	}

	// Moves and hedge cohorts cannot drop a member: the batch is refused,
	// nothing is failed, and the consumer remains waitable.
	if _, _, err := preflightCloudNeeds(context.Background(), database, &r2.Client{}, []*db.Job{consumer, producer}, false); !errors.Is(err, cloudneeds.ErrArtifactPublicationPending) {
		t.Fatalf("non-deferring preflight error = %v, want pending publication", err)
	}
	// A producer outside the batch is an ordinary unready dependency: the
	// consumer defers and the sibling stays admitted.
	admitted, deferred, err = preflightCloudNeeds(context.Background(), database, &r2.Client{}, []*db.Job{consumer, sibling}, true)
	if err != nil || len(admitted) != 1 || admitted[0].ID != sibling.ID || len(deferred) != 1 {
		t.Fatalf("external producer preflight = admitted %v deferred %v err %v; want sibling admitted, consumer deferred", jobIDList(admitted), jobIDList(deferred), err)
	}
	// Alone, the consumer allocates nothing.
	if _, _, err := preflightCloudNeeds(context.Background(), database, &r2.Client{}, []*db.Job{consumer}, true); !errors.Is(err, cloudneeds.ErrArtifactPublicationPending) {
		t.Fatalf("lone consumer preflight error = %v, want pending publication", err)
	}
	if got := mustJob(t, database, consumer.ID); got.Status != db.StatusQueued || got.FailureReason != "" {
		t.Fatalf("consumer = status %q failure %q; refusals must stay waitable", got.Status, got.FailureReason)
	}
}

// Confirmed failure is still attributed even when the producer is in the
// batch: deferral applies only to evidence that may still become ready.
func TestPreflightCloudNeedsSameBatchConfirmedFailureIsNotDeferred(t *testing.T) {
	database := db.SetupTestDB(t)
	consumer, sibling := dependencyAdmissionJobs(t, database)
	consumer = mustJob(t, database, consumer.ID)
	var producerID int64
	if _, err := fmt.Sscanf(consumer.Needs[0], "output/model:%d", &producerID); err != nil {
		t.Fatal(err)
	}
	producer := mustJob(t, database, producerID)
	previous := resolveCloudNeedsFunc
	t.Cleanup(func() { resolveCloudNeedsFunc = previous })
	resolveCloudNeedsFunc = func(_ context.Context, _ *sql.DB, _ *r2.Client, specs []string) ([]cloud.CloudNeed, error) {
		return nil, fmt.Errorf("%w: requires %s", cloudneeds.ErrArtifactPublicationFailed, specs[0])
	}
	admitted, deferred, err := preflightCloudNeeds(context.Background(), database, &r2.Client{}, []*db.Job{consumer, producer, sibling}, true)
	if err != nil || len(deferred) != 0 {
		t.Fatalf("preflight = deferred %v error %v; want failed consumer and terminal producer dropped", jobIDList(deferred), err)
	}
	if got, want := jobIDList(admitted), []int64{sibling.ID}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("admitted = %v, want %v", got, want)
	}
	assertConsumerDependencyState(t, database, consumer, true)
	if after := mustJob(t, database, producer.ID); after.Status != producer.Status {
		t.Fatalf("consumer publication failure changed terminal producer: %s -> %s", producer.Status, after.Status)
	}
}

func TestReuseDependencyChangesAfterClaim(t *testing.T) {
	for _, cause := range []error{cloudneeds.ErrArtifactPublicationMissing, cloudneeds.ErrArtifactPublicationPending, context.DeadlineExceeded} {
		t.Run(cause.Error(), func(t *testing.T) {
			database := db.SetupTestDB(t)
			consumer, sibling := dependencyAdmissionJobs(t, database)
			instanceID, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090"})
			if err != nil {
				t.Fatal(err)
			}
			previousResolve := resolveCloudNeedsFunc
			previousUpload := uploadSourceToR2
			t.Cleanup(func() {
				resolveCloudNeedsFunc = previousResolve
				uploadSourceToR2 = previousUpload
			})
			claimed := false
			uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
				claimed = true
				return testSourceUploadResult(sourceDir, "sources/test.tar.gz"), nil
			}
			resolveCloudNeedsFunc = func(_ context.Context, _ *sql.DB, _ *r2.Client, specs []string) ([]cloud.CloudNeed, error) {
				if claimed {
					return nil, fmt.Errorf("%w: requires %s", cause, specs[0])
				}
				return []cloud.CloudNeed{{Spec: specs[0], Path: "output/model", R2Key: "jobs/producer/output/model"}}, nil
			}
			_, err = SubmitJobsToInstance(context.Background(), database, nil, instanceID, []*db.Job{sibling, consumer})
			if !errors.Is(err, cause) || !claimed {
				t.Fatalf("claimed=%t error=%v, want late dependency rejection for %v", claimed, err, cause)
			}
			assertDependencyAdmissionState(t, database, consumer, sibling, confirmedCloudDependencyFailure(cause))
			launch, err := db.GetLaunch(database, instanceID)
			if err != nil {
				t.Fatal(err)
			}
			if launch.Status != db.LaunchStatusRunning {
				t.Fatalf("reuse failure changed healthy instance to %q", launch.Status)
			}
		})
	}
}
