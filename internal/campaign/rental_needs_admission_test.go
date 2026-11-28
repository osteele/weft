package campaign

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/cloudneeds"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2resolve"
	"github.com/osteele/weft/internal/runner"
	weftsync "github.com/osteele/weft/internal/sync"
)

// These regressions exercise rental --needs admission end to end: same-rental
// producers are never a backing, a same-batch consumer waits without blocking
// its producer or healthy siblings, and only the producer's exact-attempt R2
// publication admits the consumer. Only R2 object transport is replaced
// (r2resolve's documented existence/listing seams and an HTTP fixture for
// publication reports).

func recordCloudQueuedJob(t *testing.T, database *sql.DB, launchID int64, command string) int64 {
	t.Helper()
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", command, command, "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	return jobID
}

func mustJob(t *testing.T, database *sql.DB, jobID int64) *db.Job {
	t.Helper()
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID %d: %v", jobID, err)
	}
	if job == nil {
		t.Fatalf("job %d not found", jobID)
	}
	return job
}

// publishedObjects stands in for R2 object existence. probed records every
// key or prefix the resolver looked at.
type publishedObjects struct {
	mu     sync.Mutex
	keys   map[string]bool
	probed []string
}

func stubPublishedObjects(t *testing.T) *publishedObjects {
	t.Helper()
	objects := &publishedObjects{keys: map[string]bool{}}
	prevExists, prevList := r2resolve.ObjectExistsFunc, r2resolve.ListObjectsFunc
	t.Cleanup(func() {
		r2resolve.ObjectExistsFunc = prevExists
		r2resolve.ListObjectsFunc = prevList
	})
	r2resolve.ObjectExistsFunc = func(_ context.Context, _ r2resolve.Store, key string) (bool, error) {
		objects.mu.Lock()
		defer objects.mu.Unlock()
		objects.probed = append(objects.probed, key)
		return objects.keys[key], nil
	}
	r2resolve.ListObjectsFunc = func(_ context.Context, _ r2resolve.Lister, prefix string) ([]r2.ObjectInfo, error) {
		objects.mu.Lock()
		defer objects.mu.Unlock()
		objects.probed = append(objects.probed, prefix)
		var out []r2.ObjectInfo
		for key := range objects.keys {
			if strings.HasPrefix(key, prefix) {
				out = append(out, r2.ObjectInfo{Key: key})
			}
		}
		return out, nil
	}
	return objects
}

func (o *publishedObjects) put(key string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	o.keys[key] = true
}

func (o *publishedObjects) takeProbes() []string {
	o.mu.Lock()
	defer o.mu.Unlock()
	probes := o.probed
	o.probed = nil
	return probes
}

// publicationReportClient serves no objects. deny makes every request fail
// with AccessDenied so publication readiness cannot be observed.
func publicationReportClient(t *testing.T, deny bool) *r2.Client {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		if deny {
			w.WriteHeader(http.StatusForbidden)
			_, _ = w.Write([]byte("<Error><Code>AccessDenied</Code></Error>"))
			return
		}
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte("<Error><Code>NoSuchKey</Code></Error>"))
	}))
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "fixture", AccessKeyID: "test", SecretAccessKey: "test"})
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// recordProducerPublication stores the agent's publication report for the
// producer's current authoritative attempt and returns that attempt and the
// exact payload key it declares for artifactPath.
func recordProducerPublication(t *testing.T, database *sql.DB, producerID int64, artifactPath, execution, state string) (int64, string) {
	t.Helper()
	producer := mustJob(t, database, producerID)
	if producer.LatestRunID == nil || *producer.LatestRunID <= 0 {
		t.Fatalf("producer %d has no attempt", producerID)
	}
	runID := *producer.LatestRunID
	key := r2keys.JobAttemptOutputsPrefix(producerID, runID) + artifactPath
	recordProducerPublicationKey(t, database, producerID, runID, artifactPath, execution, state, key)
	return runID, key
}

func recordProducerPublicationKey(t *testing.T, database *sql.DB, producerID, runID int64, artifactPath, execution, state, key string) {
	t.Helper()
	sequence := int64(1)
	if previous, err := db.GetAttemptPublicationState(database, runID); err == nil && previous != nil {
		sequence = previous.Sequence + 1
	}
	if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
		AttemptID: runID, JobID: producerID, Sequence: sequence, ObservedAt: time.Now().Unix(),
		ExecutionState: execution, RequiredArtifactsState: state, DrainState: state,
		Artifacts: []db.AttemptPublicationArtifact{{Name: "model", Path: artifactPath, State: state, PayloadKey: key}},
	}); err != nil {
		t.Fatalf("record publication: %v", err)
	}
}

func completeProducer(t *testing.T, database *sql.DB, producerID int64) {
	t.Helper()
	exitCode := 0
	if err := db.CloseAttempt(database, producerID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
		t.Fatalf("complete producer: %v", err)
	}
}

func assertConsumerWaitsUnplaced(t *testing.T, database *sql.DB, consumerID int64) {
	t.Helper()
	got := mustJob(t, database, consumerID)
	if got.LaunchID != nil || got.Status != db.StatusQueued || got.FailureReason != "" {
		t.Fatalf("consumer = launch %v status %q failure %q; want unplaced and waitable", got.LaunchID, got.Status, got.FailureReason)
	}
	var rentalAttempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND launch_id IS NOT NULL`, consumerID).Scan(&rentalAttempts); err != nil {
		t.Fatal(err)
	}
	if rentalAttempts != 0 {
		t.Fatalf("consumer has %d rental attempts, want none before publication", rentalAttempts)
	}
	unplaced, err := db.ListUnplacedJobs(context.Background(), database)
	if err != nil {
		t.Fatal(err)
	}
	for _, job := range unplaced {
		if job.ID == consumerID {
			return
		}
	}
	t.Fatalf("consumer %d is not eligible for a later placement pass", consumerID)
}

var publicationSentinels = []error{
	cloudneeds.ErrArtifactPublicationPending,
	cloudneeds.ErrArtifactPublicationUnknown,
	cloudneeds.ErrArtifactPublicationFailed,
	cloudneeds.ErrArtifactPublicationMissing,
}

func TestRentalNeedsAdmissionDistinguishesPublicationReadiness(t *testing.T) {
	for _, tc := range []struct {
		name      string
		executing bool
		execution string
		state     string // "" records no publication report
		object    bool
		deny      bool
		want      error
	}{
		{name: "producer on this rental still executing with early ready report and visible bytes",
			executing: true, execution: db.PublicationExecutionPending, state: db.PublicationStateReady, object: true,
			want: cloudneeds.ErrArtifactPublicationPending},
		{name: "artifact still publishing although bytes are visible",
			execution: db.PublicationExecutionComplete, state: db.PublicationStatePending, object: true,
			want: cloudneeds.ErrArtifactPublicationPending},
		{name: "publication failed",
			execution: db.PublicationExecutionComplete, state: db.PublicationStateFailed, object: true,
			want: cloudneeds.ErrArtifactPublicationFailed},
		{name: "readiness unobservable",
			object: true, deny: true,
			want: cloudneeds.ErrArtifactPublicationUnknown},
		{name: "reported ready but payload absent",
			execution: db.PublicationExecutionComplete, state: db.PublicationStateReady,
			want: cloudneeds.ErrArtifactPublicationMissing},
		{name: "exact attempt published",
			execution: db.PublicationExecutionComplete, state: db.PublicationStateReady, object: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			objects := stubPublishedObjects(t)
			launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			producerID := recordCloudQueuedJob(t, database, launchID, "python produce.py")
			consumerID := recordCloudQueuedJob(t, database, launchID, "python consume.py")
			spec := fmt.Sprintf("out/model.pt:%d", producerID)
			if err := db.SetJobNeeds(database, consumerID, []string{spec}); err != nil {
				t.Fatal(err)
			}
			if tc.executing {
				if err := db.UpdateQueuedToRunning(database, producerID); err != nil {
					t.Fatal(err)
				}
			} else {
				completeProducer(t, database, producerID)
			}
			key := r2keys.JobAttemptOutputsPrefix(producerID, *mustJob(t, database, producerID).LatestRunID) + "out/model.pt"
			if tc.state != "" {
				_, key = recordProducerPublication(t, database, producerID, "out/model.pt", tc.execution, tc.state)
			}
			if tc.object {
				objects.put(key)
			}

			needs, err := resolveCloudNeedsForJob(context.Background(), database, publicationReportClient(t, tc.deny), mustJob(t, database, consumerID))
			if tc.want == nil {
				want := []cloud.CloudNeed{{Spec: spec, Path: "out/model.pt", R2Key: key}}
				if err != nil || !reflect.DeepEqual(needs, want) {
					t.Fatalf("needs = %+v, %v; want exact attempt backing %+v", needs, err, want)
				}
				return
			}
			if len(needs) != 0 {
				t.Fatalf("needs = %+v, want none", needs)
			}
			for _, sentinel := range publicationSentinels {
				if errors.Is(err, sentinel) != (sentinel == tc.want) {
					t.Fatalf("error = %v; errors.Is(%v) = %t, want only %v", err, sentinel, errors.Is(err, sentinel), tc.want)
				}
			}
			wantConfirmed := tc.want == cloudneeds.ErrArtifactPublicationFailed || tc.want == cloudneeds.ErrArtifactPublicationMissing
			if confirmedCloudDependencyFailure(err) != wantConfirmed {
				t.Fatalf("confirmed failure = %t for %v, want %t", !wantConfirmed, err, wantConfirmed)
			}
			if tc.want != cloudneeds.ErrArtifactPublicationMissing {
				if probes := objects.takeProbes(); len(probes) != 0 {
					t.Fatalf("visible bytes were consulted without ready publication: %v", probes)
				}
			}
		})
	}
}

// A ready report whose payload key names another attempt (a forged or stale
// client body) is not exact-run authority: the foreign key is never probed or
// shipped, and the consumer stays waitable rather than failed.
func TestRentalNeedsAdmissionRefusesForeignAttemptPayloadKey(t *testing.T) {
	database := db.SetupTestDB(t)
	objects := stubPublishedObjects(t)
	client := publicationReportClient(t, false)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	producerID := recordCloudQueuedJob(t, database, launchID, "python produce.py")
	otherID := recordCloudQueuedJob(t, database, launchID, "python other.py")
	consumerID := recordCloudQueuedJob(t, database, launchID, "python consume.py")
	spec := fmt.Sprintf("out/model.pt:%d", producerID)
	if err := db.SetJobNeeds(database, consumerID, []string{spec}); err != nil {
		t.Fatal(err)
	}
	completeProducer(t, database, producerID)
	runID := *mustJob(t, database, producerID).LatestRunID
	otherRun := *mustJob(t, database, otherID).LatestRunID
	forged := r2keys.JobAttemptOutputsPrefix(otherID, otherRun) + "out/model.pt"
	recordProducerPublicationKey(t, database, producerID, runID, "out/model.pt", db.PublicationExecutionComplete, db.PublicationStateReady, forged)
	objects.put(forged)

	needs, err := resolveCloudNeedsForJob(context.Background(), database, client, mustJob(t, database, consumerID))
	if err == nil || len(needs) != 0 {
		t.Fatalf("needs = %+v, %v; a foreign attempt key must not back the consumer", needs, err)
	}
	if confirmedCloudDependencyFailure(err) {
		t.Fatalf("foreign key classified as confirmed failure: %v", err)
	}
	for _, probe := range objects.takeProbes() {
		if strings.HasPrefix(probe, forged) {
			t.Fatalf("foreign attempt key %q was consulted", probe)
		}
	}
}

func TestRentalNeedsAdmissionNeverReusesOlderProducerAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	objects := stubPublishedObjects(t)
	client := publicationReportClient(t, false)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	producerID := recordCloudQueuedJob(t, database, launchID, "python produce.py")
	consumerID := recordCloudQueuedJob(t, database, launchID, "python consume.py")
	spec := fmt.Sprintf("out/model.pt:%d", producerID)
	if err := db.SetJobNeeds(database, consumerID, []string{spec}); err != nil {
		t.Fatal(err)
	}
	resolve := func() ([]cloud.CloudNeed, error) {
		return resolveCloudNeedsForJob(context.Background(), database, client, mustJob(t, database, consumerID))
	}

	completeProducer(t, database, producerID)
	firstRun, firstKey := recordProducerPublication(t, database, producerID, "out/model.pt", db.PublicationExecutionComplete, db.PublicationStateReady)
	objects.put(firstKey)
	if needs, err := resolve(); err != nil || len(needs) != 1 || needs[0].R2Key != firstKey {
		t.Fatalf("first attempt admission = %+v, %v; want %q", needs, err, firstKey)
	}
	objects.takeProbes()

	// The producer is retried. The older attempt's published bytes stay in
	// R2 but are no longer the authoritative attempt.
	retryRun, err := db.CreateAttempt(database, producerID, "", &launchID, db.StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if retryRun == firstRun {
		t.Fatalf("retry reused attempt %d", firstRun)
	}
	if _, err := resolve(); !errors.Is(err, cloudneeds.ErrArtifactPublicationPending) {
		t.Fatalf("retry in flight admission error = %v, want pending", err)
	}
	completeProducer(t, database, producerID)
	recordProducerPublication(t, database, producerID, "out/model.pt", db.PublicationExecutionComplete, db.PublicationStatePending)
	if _, err := resolve(); !errors.Is(err, cloudneeds.ErrArtifactPublicationPending) {
		t.Fatalf("retry publishing admission error = %v, want pending", err)
	}
	for _, probe := range objects.takeProbes() {
		if strings.HasPrefix(probe, firstKey) {
			t.Fatalf("older attempt bytes %q consulted while retry %d is authoritative", probe, retryRun)
		}
	}

	_, retryKey := recordProducerPublication(t, database, producerID, "out/model.pt", db.PublicationExecutionComplete, db.PublicationStateReady)
	objects.put(retryKey)
	needs, err := resolve()
	if err != nil || len(needs) != 1 || needs[0].R2Key != retryKey || retryKey == firstKey {
		t.Fatalf("retry admission = %+v, %v; want retry attempt key %q (not %q)", needs, err, retryKey, firstKey)
	}
	for _, probe := range objects.takeProbes() {
		if strings.HasPrefix(probe, firstKey) {
			t.Fatalf("older attempt bytes %q consulted for retry admission", probe)
		}
	}
}

// FilterRentalNeedsReady is the pre-planning gate: a consumer whose producer
// has not published leaves the candidate set with no write of any kind —
// no claim, attempt, failure, placement reason, structured blocker, or
// lifecycle event — while a healthy independent job and the producer stay
// candidates. Once the exact attempt publishes, the consumer is a candidate.
func TestFilterRentalNeedsReadyDefersWithoutConsumerSideEffects(t *testing.T) {
	database := db.SetupTestDB(t)
	objects := stubPublishedObjects(t)
	client := publicationReportClient(t, false)
	record := func(command string) int64 {
		id, err := db.RecordQueuedWithGPU(database, "", testProjectDir(t), command, command, "")
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	producerID := record("python produce.py")
	consumerID := record("python consume.py")
	siblingID := record("python sibling.py")
	staleEmptyConsumer := mustJob(t, database, consumerID)
	spec := fmt.Sprintf("out/model.pt:%d", producerID)
	if err := db.SetJobNeeds(database, consumerID, []string{spec}); err != nil {
		t.Fatal(err)
	}
	snapshot := func() string {
		t.Helper()
		var placement, blocked string
		var events, attempts int
		if err := database.QueryRow(`SELECT COALESCE(placement_reasons, ''), COALESCE(placement_blocked, '') FROM jobs WHERE id = ?`, consumerID).Scan(&placement, &blocked); err != nil {
			t.Fatal(err)
		}
		if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_events WHERE job_id = ?`, consumerID).Scan(&events); err != nil {
			t.Fatal(err)
		}
		if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, consumerID).Scan(&attempts); err != nil {
			t.Fatal(err)
		}
		job := mustJob(t, database, consumerID)
		return fmt.Sprintf("status=%s failure=%s launch=%v placement=%q blocked=%q events=%d attempts=%d",
			job.Status, job.FailureReason, job.LaunchID, placement, blocked, events, attempts)
	}
	before := snapshot()
	candidates := func() []*db.Job {
		return []*db.Job{mustJob(t, database, consumerID), mustJob(t, database, producerID), mustJob(t, database, siblingID)}
	}

	ready, waiting, reasons := FilterRentalNeedsReady(context.Background(), database, client, AwaitNeeds(), []*db.Job{
		staleEmptyConsumer, mustJob(t, database, producerID), mustJob(t, database, siblingID),
	})
	if got, want := jobIDList(ready), []int64{producerID, siblingID}; fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("ready = %v, want producer and sibling %v", got, want)
	}
	if got := jobIDList(waiting); len(got) != 1 || got[0] != consumerID {
		t.Fatalf("waiting = %v, want consumer %d", got, consumerID)
	}
	if !strings.Contains(reasons[consumerID], "unknown") {
		t.Fatalf("waiting reason = %q, want unknown needs-admission reason", reasons[consumerID])
	}
	if after := snapshot(); after != before {
		t.Fatalf("deferred consumer was written:\nbefore %s\nafter  %s", before, after)
	}

	// The producer completes but its publication is still draining: still
	// waiting, still untouched.
	if _, err := db.CreateAttempt(database, producerID, "", nil, db.StatusRunning); err != nil {
		t.Fatal(err)
	}
	completeProducer(t, database, producerID)
	_, key := recordProducerPublication(t, database, producerID, "out/model.pt", db.PublicationExecutionComplete, db.PublicationStatePending)
	objects.put(key)
	before = snapshot()
	if _, waiting, _ = FilterRentalNeedsReady(context.Background(), database, client, AwaitNeeds(), candidates()); len(waiting) != 1 {
		t.Fatalf("waiting = %v, want consumer while publication drains", jobIDList(waiting))
	}
	if after := snapshot(); after != before {
		t.Fatalf("deferred consumer was written while draining:\nbefore %s\nafter  %s", before, after)
	}

	recordProducerPublication(t, database, producerID, "out/model.pt", db.PublicationExecutionComplete, db.PublicationStateReady)
	ready, waiting, _ = FilterRentalNeedsReady(context.Background(), database, client, AwaitNeeds(), []*db.Job{mustJob(t, database, consumerID)})
	if len(waiting) != 0 || len(ready) != 1 || ready[0].ID != consumerID {
		t.Fatalf("after publication ready=%v waiting=%v, want consumer ready", jobIDList(ready), jobIDList(waiting))
	}
}

func TestLaunchInstanceLaunchesProducerAndSiblingWhileSameBatchConsumerWaits(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	database := setupTestDB(t)
	defer database.Close()
	store := newBootstrapTestStore(t, "")
	objects := stubPublishedObjects(t)
	record := func(command string) int64 {
		return recordQueuedFixtureJob(t, database, testProjectDir(t), command, command, "")
	}
	producerID := record("python produce.py")
	consumerID := record("python consume.py")
	siblingID := record("python sibling.py")
	spec := fmt.Sprintf("out/model.pt:%d", producerID)
	if err := db.SetJobNeeds(database, consumerID, []string{spec}); err != nil {
		t.Fatal(err)
	}
	reasonsBefore, err := db.GetJobPlacementReasons(context.Background(), database, consumerID)
	if err != nil {
		t.Fatal(err)
	}

	launch := func(jobs ...*db.Job) (int64, cloud.CampaignManifest) {
		t.Helper()
		var launchID int64
		var manifest cloud.CampaignManifest
		creates := 0
		client := &bootstrapPublicationClient{MockClient: &cloud.MockClient{
			ProviderVal: cloud.ProviderVastai,
			CreateInstanceFunc: func(string, cloud.CreateOpts) (*cloud.Instance, error) {
				creates++
				if err := json.Unmarshal(store.object(r2keys.CampaignManifest(launchID)), &manifest); err != nil {
					t.Fatalf("manifest unavailable at provider create: %v", err)
				}
				return &cloud.Instance{ProviderID: fmt.Sprintf("created-%d", launchID), Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
			},
			ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
				return &cloud.Instance{ProviderID: id, Provider: cloud.ProviderVastai, Status: cloud.ProviderStatusRunning}, nil
			},
		}}
		_, err := LaunchInstance(context.Background(), client, []cloud.Client{client}, database, nil, InstanceGroup{Jobs: jobs},
			cloud.Offer{Provider: cloud.ProviderVastai, ProviderID: "offer", CostPerHour: .25},
			LaunchOpts{}, cloud.R2Config{Bucket: "test"}, cloud.CreateOpts{Image: cloud.DefaultImage},
			R2Assets{Client: store.client, AgentR2Key: "agents/test"}, nil, nil, func(id int64) { launchID = id })
		if err != nil {
			t.Fatalf("LaunchInstance: %v", err)
		}
		if creates != 1 {
			t.Fatalf("provider creates = %d, want 1", creates)
		}
		return launchID, manifest
	}

	// Pass 1: producer, consumer and an independent sibling arrive together.
	// The producer and sibling launch; the consumer is neither claimed nor
	// shipped with future keys, and nothing about it is written.
	producerLaunch, manifest := launch(mustJob(t, database, consumerID), mustJob(t, database, producerID), mustJob(t, database, siblingID))
	gotIDs := make([]int64, 0, len(manifest.Jobs))
	for _, job := range manifest.Jobs {
		gotIDs = append(gotIDs, job.ID)
	}
	if fmt.Sprint(gotIDs) != fmt.Sprint([]int64{producerID, siblingID}) {
		t.Fatalf("first manifest jobs = %v, want producer %d and sibling %d", gotIDs, producerID, siblingID)
	}
	if producer := mustJob(t, database, producerID); producer.LaunchID == nil || *producer.LaunchID != producerLaunch {
		t.Fatalf("producer launch = %v, want %d", producer.LaunchID, producerLaunch)
	}
	assertConsumerWaitsUnplaced(t, database, consumerID)
	if reasons, err := db.GetJobPlacementReasons(context.Background(), database, consumerID); err != nil || fmt.Sprint(reasons) != fmt.Sprint(reasonsBefore) {
		t.Fatalf("deferred consumer placement reasons = %v, %v; want untouched %v", reasons, err, reasonsBefore)
	}

	// Pass 2: the producer's exact attempt publishes. Only now is the
	// consumer admitted, with that attempt's R2 key.
	completeProducer(t, database, producerID)
	_, key := recordProducerPublication(t, database, producerID, "out/model.pt", db.PublicationExecutionComplete, db.PublicationStateReady)
	objects.put(key)
	_, manifest = launch(mustJob(t, database, consumerID))
	if len(manifest.Jobs) != 1 || manifest.Jobs[0].ID != consumerID {
		t.Fatalf("second manifest jobs = %+v, want consumer %d", manifest.Jobs, consumerID)
	}
	want := []cloud.CloudNeed{{Spec: spec, Path: "out/model.pt", R2Key: key}}
	if got := manifest.Jobs[0]; !reflect.DeepEqual(got.CloudNeeds, want) {
		t.Fatalf("consumer manifest needs = %+v; want only %+v", got.CloudNeeds, want)
	}
}

func TestSubmitJobsToInstanceAdmitsSameRentalConsumerOnlyAfterPublication(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	database := db.SetupTestDB(t)
	objects := stubPublishedObjects(t)
	client := publicationReportClient(t, false)
	instanceID, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX_3090"})
	if err != nil {
		t.Fatal(err)
	}
	record := func(command string) int64 {
		return recordQueuedFixtureJob(t, database, testProjectDir(t), command, command, "")
	}
	producerID := record("python produce.py")
	consumerID := record("python consume.py")
	spec := fmt.Sprintf("out/model.pt:%d", producerID)
	if err := db.SetJobNeeds(database, consumerID, []string{spec}); err != nil {
		t.Fatal(err)
	}

	prevUpload, prevPut := uploadSourceToR2, putGraceJobPayload
	t.Cleanup(func() {
		uploadSourceToR2 = prevUpload
		putGraceJobPayload = prevPut
	})
	uploadSourceToR2 = func(_ context.Context, _ *sql.DB, _ []int64, _ *r2.Client, sourceDir string, _ []string) (weftsync.SourceUploadResult, error) {
		return testSourceUploadResult(sourceDir, sourceDir+".tar.gz"), nil
	}
	var payloads []controlplane.GraceJobsRequest
	putGraceJobPayload = func(_ context.Context, _ controlplane.GraceStore, _ int64, _ string, payload controlplane.GraceJobsRequest) error {
		payloads = append(payloads, payload)
		return nil
	}

	// Same batch: the producer is admitted, the consumer stays unclaimed.
	result, err := SubmitJobsToInstance(context.Background(), database, client, instanceID,
		[]*db.Job{mustJob(t, database, consumerID), mustJob(t, database, producerID)})
	if err != nil {
		t.Fatalf("same-batch submission rejected the producer: %v", err)
	}
	if len(result.SubmittedJobIDs) != 1 || result.SubmittedJobIDs[0] != producerID {
		t.Fatalf("submitted = %v, want only producer %d", result.SubmittedJobIDs, producerID)
	}
	if len(payloads) != 1 || len(payloads[0].Jobs) != 1 || payloads[0].Jobs[0].ID != producerID {
		t.Fatalf("payloads = %+v, want only the producer", payloads)
	}
	assertConsumerWaitsUnplaced(t, database, consumerID)

	// The producer finished on this very instance: its output bytes are in R2
	// and a local satisfied marker exists, but its publication report has not
	// declared the artifact ready. None of that is readiness.
	completeProducer(t, database, producerID)
	_, key := recordProducerPublication(t, database, producerID, "out/model.pt", db.PublicationExecutionComplete, db.PublicationStatePending)
	objects.put(key)
	marker := runner.ArtifactSatisfiedFile(filepath.Join(home, ".cache", "weft", "logs"), "out/model.pt", producerID)
	if err := os.MkdirAll(filepath.Dir(marker), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(marker, []byte("0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	result, err = SubmitJobsToInstance(context.Background(), database, client, instanceID, []*db.Job{mustJob(t, database, consumerID)})
	if !errors.Is(err, cloudneeds.ErrArtifactPublicationPending) || len(result.SubmittedJobIDs) != 0 || len(payloads) != 1 {
		t.Fatalf("unpublished same-instance producer: submitted=%v payloads=%d err=%v; want pending refusal", result.SubmittedJobIDs, len(payloads), err)
	}
	assertConsumerWaitsUnplaced(t, database, consumerID)

	// Exact-attempt publication admits the consumer onto the same rental
	// with that attempt's R2 key.
	recordProducerPublication(t, database, producerID, "out/model.pt", db.PublicationExecutionComplete, db.PublicationStateReady)
	result, err = SubmitJobsToInstance(context.Background(), database, client, instanceID, []*db.Job{mustJob(t, database, consumerID)})
	if err != nil || len(result.SubmittedJobIDs) != 1 || result.SubmittedJobIDs[0] != consumerID {
		t.Fatalf("published producer: submitted=%v err=%v; want consumer admitted", result.SubmittedJobIDs, err)
	}
	if len(payloads) != 2 || len(payloads[1].Jobs) != 1 {
		t.Fatalf("payloads = %+v, want consumer payload", payloads)
	}
	want := []cloud.CloudNeed{{Spec: spec, Path: "out/model.pt", R2Key: key}}
	if got := payloads[1].Jobs[0]; got.ID != consumerID || !reflect.DeepEqual(got.CloudNeeds, want) {
		t.Fatalf("consumer payload = id %d needs %+v; want %+v", got.ID, got.CloudNeeds, want)
	}
}

func TestRentalNeedsAdmissionWithdrawsObsoleteConsumerSnapshots(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status string
		remove bool
		ready  bool
	}{
		{name: "queued cleared", status: db.StatusQueued, ready: true},
		{name: "completed cleared", status: db.StatusCompleted},
		{name: "failed cleared", status: db.StatusFailed},
		{name: "canceled cleared", status: db.StatusCanceled},
		{name: "draft cleared", status: db.StatusDraft},
		{name: "deleted", remove: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			id, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "true", "consumer", "")
			if err != nil {
				t.Fatal(err)
			}
			runID, err := db.GetLatestAttemptID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if runID == 0 {
				if _, err := db.CreateAttempt(database, id, "", nil, db.StatusQueued); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.SetJobNeeds(database, id, []string{"out/model.pt:999"}); err != nil {
				t.Fatal(err)
			}
			stale := mustJob(t, database, id)
			if tc.remove {
				if _, err := database.Exec("DELETE FROM job_attempts WHERE job_id = ?", id); err != nil {
					t.Fatal(err)
				}
				if _, err := database.Exec("DELETE FROM jobs WHERE id = ?", id); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := db.SetJobNeeds(database, id, nil); err != nil {
					t.Fatal(err)
				}
				if tc.status == db.StatusDraft {
					if err := db.MarkJobDraftPending(database, id); err != nil {
						t.Fatal(err)
					}
				} else if tc.status != db.StatusQueued {
					var exitCode *int
					if tc.status != db.StatusCanceled {
						code := 1
						if tc.status == db.StatusCompleted {
							code = 0
						}
						exitCode = &code
					}
					if err := db.CloseAttempt(database, id, tc.status, exitCode, time.Now().Unix()); err != nil {
						t.Fatal(err)
					}
				}
				if current := mustJob(t, database, id); current.Status != tc.status {
					t.Fatalf("physical transition fixture: status=%s want %s", current.Status, tc.status)
				}
			}
			ready, waiting, err := preflightCloudNeeds(context.Background(), database, nil, []*db.Job{stale}, true)
			if tc.ready {
				if err != nil || len(ready) != 1 || ready[0].ID != id || len(waiting) != 0 {
					t.Fatalf("known queued consumer: ready=%v waiting=%v err=%v", ready, waiting, err)
				}
			} else if err == nil || len(ready) != 0 || len(waiting) != 0 {
				t.Fatalf("obsolete consumer remained admissible: ready=%v waiting=%v err=%v", ready, waiting, err)
			}
		})
	}
}

func TestResolveCloudNeedsRefusesUnknownOrMissingConsumer(t *testing.T) {
	for _, mode := range []string{"present", "deleted", "unobservable"} {
		t.Run(mode, func(t *testing.T) {
			database := db.SetupTestDB(t)
			id, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "true", "consumer", "")
			if err != nil {
				t.Fatal(err)
			}
			stale := mustJob(t, database, id)
			switch mode {
			case "deleted":
				if _, err := database.Exec("DELETE FROM job_attempts WHERE job_id = ?", id); err != nil {
					t.Fatal(err)
				}
				if _, err := database.Exec("DELETE FROM jobs WHERE id = ?", id); err != nil {
					t.Fatal(err)
				}
			case "unobservable":
				if err := database.Close(); err != nil {
					t.Fatal(err)
				}
			}
			needs, err := resolveCloudNeedsForJob(context.Background(), database, nil, stale)
			if mode == "present" {
				if err != nil || len(needs) != 0 {
					t.Fatalf("known empty dependency set: needs=%v err=%v", needs, err)
				}
			} else if err == nil {
				t.Fatalf("%s consumer was resolved from an unverified stale snapshot", mode)
			}
		})
	}
}

func TestRentalNeedsAdmissionRespectsRequestedWithdrawal(t *testing.T) {
	for _, requested := range []string{db.StatusDraft, db.StatusCanceled, db.StatusKilled} {
		t.Run(requested, func(t *testing.T) {
			database := db.SetupTestDB(t)
			id, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "true", "consumer", "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.CreateAttempt(database, id, "", nil, db.StatusQueued); err != nil {
				t.Fatal(err)
			}
			stale := mustJob(t, database, id)
			if err := db.SetRequestedStatus(database, id, requested); err != nil {
				t.Fatal(err)
			}
			ready, waiting, err := preflightCloudNeeds(context.Background(), database, nil, []*db.Job{stale}, true)
			if err == nil || len(ready) != 0 || len(waiting) != 0 {
				t.Fatalf("requested %s consumer entered placement: ready=%v waiting=%v err=%v", requested, ready, waiting, err)
			}
			if requested != db.StatusDraft && !errors.Is(err, db.ErrJobCanceled) {
				t.Fatalf("requested %s lost cancellation identity: %v", requested, err)
			}
			if _, err := resolveCloudNeedsForJob(context.Background(), database, nil, stale); err == nil {
				t.Fatalf("requested %s consumer entered manifest construction", requested)
			}
		})
	}
}
