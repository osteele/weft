package ops

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/telemetryarchive"
)

// r2LoopFixture creates a running inventory job whose attempt keeps an
// optimistic controller-side start stamp and a requested placement, and
// publishes exactly the runner-state envelope the host bridge emits for it:
// the running observation carries the worker's own versioned runtime evidence
// while the runner's own started_at clock differs from the worker's setup
// clock. The producer's terminal evidence is withheld until the caller
// publishes it, so the first pass observes runtime before completion.
func r2LoopFixture(t *testing.T) (*sql.DB, *db.Job, *sourceReceiptStore, string, int64, int64) {
	t.Helper()
	database := db.SetupTestDB(t)
	host := "studio-loop"
	id, err := db.RecordQueued(database, host, t.TempDir(), "true", "r2 loop runtime")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, id); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = ?`, time.Now().Add(-time.Hour).Unix(), id); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	runID := *job.LatestRunID
	const workerStart = 1700000100
	current := id
	envelope, err := json.Marshal(inventoryqueue.State{
		Version: inventoryqueue.Version, Host: host, AgentVersion: "loop-agent",
		UpdatedAt: time.Now().UTC(),
		Runner: opsqueue.RunnerState{
			Current: &current,
			Running: map[string]opsqueue.RunnerJobState{
				strconv.FormatInt(id, 10): {
					RunID: runID, StartedAt: workerStart - 600,
					Runtime: &opsqueue.RunnerJobRuntime{
						SchemaVersion: db.AttemptRuntimeSchemaVersion,
						Host:          "worker-actual",
						StartTime:     workerStart,
					},
				},
			},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	stateKey, err := inventoryqueue.StateKey(host)
	if err != nil {
		t.Fatal(err)
	}
	store := &sourceReceiptStore{fakeInventoryQueueStore: fakeInventoryQueueStore{objects: map[string][]byte{
		stateKey: envelope,
	}}}
	return database, job, store, host, workerStart, workerStart + 300
}

func stubR2LoopConfig(t *testing.T, host string, store *sourceReceiptStore) {
	t.Helper()
	oldConfig, oldStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = oldConfig, oldStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{host: {QueueTransport: queueTransportR2Pull}}}, nil
	}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
}

// TestR2RunnerStateLoopRecordsWorkerRuntimeBeforeCompletion exercises the
// native R2 runner-state producer -> reader -> batch loop for a RUNNING job:
// the requested placement and the runner's own clocks differ from the worker's
// hostname and setup clock, the batch loop records the worker's evidence for
// the exact attempt, and a late producer completion then extends the same
// observation with the producer end clock.
func TestR2RunnerStateLoopRecordsWorkerRuntimeBeforeCompletion(t *testing.T) {
	database, job, store, host, workerStart, completionEnd := r2LoopFixture(t)
	runID := *job.LatestRunID
	stubR2LoopConfig(t, host, store)

	if _, err := BatchSyncQueueRunnerJobs(database, host, []*db.Job{job}, time.Second); err != nil {
		t.Fatalf("batch sync of running job: %v", err)
	}
	observed := attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil {
		t.Fatal("active runner state carried worker runtime evidence that the batch loop dropped")
	}
	if observed.SchemaVersion != db.AttemptRuntimeSchemaVersion ||
		observed.Host != "worker-actual" || observed.StartTime != workerStart || observed.EndTime != 0 {
		t.Fatalf("running runtime observation = %+v, want worker host with setup clock %d and no invented end", observed, workerStart)
	}
	running, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if running.Status != db.StatusRunning {
		t.Fatalf("runtime observation settled the job early: status %s", running.Status)
	}
	// The worker's evidence stays independent of the requested placement and
	// of the controller-side optimistic stamp.
	var attemptHost string
	var attemptStart int64
	if err := database.QueryRow(`SELECT host, start_time FROM job_attempts WHERE id = ?`, runID).Scan(&attemptHost, &attemptStart); err != nil {
		t.Fatal(err)
	}
	if attemptHost != host || attemptHost == observed.Host {
		t.Fatalf("worker hostname displaced the requested placement: %q", attemptHost)
	}
	if attemptStart <= 0 || attemptStart == observed.StartTime {
		t.Fatalf("runtime start %d was projected onto the attempt stamp %d", observed.StartTime, attemptStart)
	}

	// The producer's completion capture lands late, while the runner still
	// reports the attempt as running. The same observation gains only the
	// producer end clock.
	prefix := r2keys.JobAttemptResultsPrefix(job.ID, runID)
	const token = "llllllllllllllllllllllllllllllll"
	store.objects[prefix+fmt.Sprintf("%d.completion.json", job.ID)] = fmt.Appendf(nil,
		`{"run_id":%d,"completion_token":%q,"exit_code":0,"start_time":%d,"end_time":%d}`,
		runID, token, workerStart+60, completionEnd)
	store.objects[prefix+fmt.Sprintf("%d.meta", job.ID)] = fmt.Appendf(nil,
		"completion_token=%s\njob_id=%d\nrun_id=%d\nworking_dir=/private/attempt\nstart_time=%d\nhost=worker-actual\n",
		token, job.ID, runID, workerStart)
	if _, err := BatchSyncQueueRunnerJobs(database, host, []*db.Job{job}, time.Second); err != nil {
		t.Fatalf("batch sync after late completion: %v", err)
	}
	observed = attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil || observed.Host != "worker-actual" || observed.StartTime != workerStart || observed.EndTime != completionEnd {
		t.Fatalf("late completion did not extend the same observation: %+v, want producer end %d", observed, completionEnd)
	}
	completed, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != db.StatusCompleted {
		t.Fatalf("late completion did not settle the job: %s", completed.Status)
	}
}

// TestIncompleteRuntimeKeepsHostEligibleUntilProducerEndArrives covers the
// pending-refresh contract: an ACTIVE runtime observation that never gained
// its producer end must keep the idle host eligible, and the bounded refresh
// must complete it from the late terminal capture rather than letting the
// incomplete object permanently suppress the refresh.
func TestIncompleteRuntimeKeepsHostEligibleUntilProducerEndArrives(t *testing.T) {
	database, job, store, metaStart, completionEnd := nativeRuntimeFixture(t)
	runID := *job.LatestRunID
	// The active route recorded the worker's running observation earlier.
	if _, err := db.RecordAttemptRuntimeObservation(context.Background(), database, job.ID, runID,
		db.AttemptRuntimeObservation{SchemaVersion: db.AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: metaStart}); err != nil {
		t.Fatal(err)
	}
	metaKey := r2keys.JobAttemptResultsPrefix(job.ID, runID) + fmt.Sprintf("%d.meta", job.ID)
	meta := store.objects[metaKey]
	delete(store.objects, metaKey)
	if _, err := syncJobStatusFromR2WithClient(context.Background(), store, database, job); err != nil {
		t.Fatal(err)
	}
	observed := attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil || observed.StartTime != metaStart || observed.EndTime != 0 {
		t.Fatalf("incomplete observation after settled completion = %+v", observed)
	}
	stubR2LoopConfig(t, "host-alpha", store)
	useTelemetryStore(t, telemetryarchive.NewMemoryStore())
	if err := syncInventoryRawTelemetryWithClient(context.Background(), inventoryBundle(job.ID, runID), database, job); err != nil {
		t.Fatal(err)
	}
	ready := fmt.Appendf(nil, `{"sequence":1,"observed_at_unix":%d,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"}}`, time.Now().Unix())
	if _, err := db.IngestAttemptPublicationReport(database, ready, job.ID, runID); err != nil {
		t.Fatal(err)
	}
	hosts, err := HostsWithSettlingPublication(context.Background(), database, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(hosts, "host-alpha") {
		t.Fatalf("incomplete runtime object permanently suppressed the idle-host refresh: %v", hosts)
	}
	store.objects[metaKey] = meta
	if updates := syncPendingInventoryRuntimes(context.Background(), database, "host-alpha", time.Now()); updates != 1 {
		t.Fatalf("late producer end updates = %d, want 1", updates)
	}
	observed = attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil || observed.Host != "worker-actual" || observed.StartTime != metaStart || observed.EndTime != completionEnd {
		t.Fatalf("bounded refresh did not complete the observation: %+v, want producer end %d", observed, completionEnd)
	}
	hosts, err = HostsWithSettlingPublication(context.Background(), database, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(hosts, "host-alpha") {
		t.Fatalf("completed runtime evidence kept the idle host eligible: %v", hosts)
	}
}

// ctxAwareObjectStore fails reads with the caller's cancellation so a canceled
// refresh cannot silently proceed over a cooperative store.
type ctxAwareObjectStore struct {
	fakeInventoryQueueStore
}

func (s *ctxAwareObjectStore) GetObject(ctx context.Context, key string) ([]byte, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return s.fakeInventoryQueueStore.GetObject(ctx, key)
}

func (s *ctxAwareObjectStore) PutObject(ctx context.Context, key string, body io.Reader, kind string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return s.fakeInventoryQueueStore.PutObject(ctx, key, body, kind)
}

// TestSyncPendingInventoryRuntimesHonorsCallerCancellation: a canceled caller
// must stop the refresh and neither invent nor misattribute runtime evidence.
func TestSyncPendingInventoryRuntimesHonorsCallerCancellation(t *testing.T) {
	database, job, store, _, _ := nativeRuntimeFixture(t)
	runID := *job.LatestRunID
	// The attempt settles terminal with its runtime evidence still missing,
	// so the bounded refresh has real pending work when the caller cancels.
	metaKey := r2keys.JobAttemptResultsPrefix(job.ID, runID) + fmt.Sprintf("%d.meta", job.ID)
	delete(store.objects, metaKey)
	if _, err := syncJobStatusFromR2WithClient(context.Background(), store, database, job); err != nil {
		t.Fatal(err)
	}
	if got := attemptRuntimeObservation(t, database, job.ID, runID); got != nil {
		t.Fatalf("fixture recorded runtime evidence without its sidecar: %+v", got)
	}
	oldConfig, oldStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = oldConfig, oldStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{"host-alpha": {QueueTransport: queueTransportR2Pull}}}, nil
	}
	newInventoryQueueStore = func() (inventoryQueueStore, error) {
		return &ctxAwareObjectStore{fakeInventoryQueueStore: store.fakeInventoryQueueStore}, nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if updates := syncPendingInventoryRuntimes(ctx, database, "host-alpha", time.Now()); updates != 0 {
		t.Fatalf("canceled refresh reported %d updates", updates)
	}
	if got := attemptRuntimeObservation(t, database, job.ID, runID); got != nil {
		t.Fatalf("canceled refresh recorded runtime evidence: %+v", got)
	}
}

func TestRuntimeRefreshProgressSurvivesPublicationQueryFailure(t *testing.T) {
	database, job, store, host, workerStart, completionEnd := r2LoopFixture(t)
	runID := *job.LatestRunID
	if err := db.RecordCompletionByID(database, job.ID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	prefix := r2keys.JobAttemptResultsPrefix(job.ID, runID)
	const token = "rrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrr"
	store.objects[prefix+fmt.Sprintf("%d.meta", job.ID)] = fmt.Appendf(nil,
		"completion_token=%s\njob_id=%d\nrun_id=%d\nworking_dir=/private/attempt\nstart_time=%d\nhost=worker-actual\n",
		token, job.ID, runID, workerStart)
	store.objects[prefix+fmt.Sprintf("%d.completion.json", job.ID)] = fmt.Appendf(nil,
		`{"run_id":%d,"completion_token":%q,"exit_code":0,"start_time":%d,"end_time":%d}`,
		runID, token, workerStart, completionEnd)
	stubR2LoopConfig(t, host, store)
	if _, err := database.Exec(`DROP TABLE attempt_publication_state`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ListJobsWithUnsettledPublication(context.Background(), database, host, 0, 0); err == nil {
		t.Fatal("publication-query failure fixture did not fail")
	}
	updates := syncSettlingInventoryPublications(context.Background(), database, host, nil, time.Now())
	observed := attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil || observed.Host != "worker-actual" || observed.StartTime != workerStart || observed.EndTime != completionEnd {
		t.Fatalf("runtime observation did not commit before the unrelated query failed: %+v", observed)
	}
	if updates != 1 {
		t.Fatalf("committed runtime observation was lost from refresh progress: %d", updates)
	}
}
