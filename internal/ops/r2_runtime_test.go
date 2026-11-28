package ops

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/telemetryarchive"
	"github.com/osteele/weft/internal/transferbw"
)

// nativeRuntimeFixture settles a completed, non-pinned native attempt whose
// worker sidecar and completion record carry the worker's own runtime
// evidence. The attempt row keeps an optimistic controller-side start stamp
// and a requested placement that differ from the worker's recorded evidence.
func nativeRuntimeFixture(t *testing.T) (*sql.DB, *db.Job, *sourceReceiptStore, int64, int64) {
	t.Helper()
	database := db.SetupTestDB(t)
	id, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "native runtime")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, id); err != nil {
		t.Fatal(err)
	}
	// Optimistic controller stamp written before the worker ran. Runtime
	// evidence must never be derived from, or repair, this column.
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = ?`, time.Now().Add(-time.Hour).Unix(), id); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	runID := *job.LatestRunID
	metaStart := time.Now().Add(-5 * time.Minute).Unix()
	// The command-phase clock the worker's completion record carries differs
	// from the sidecar's Weft setup clock; the recorded setup clock wins.
	completionStart := metaStart + 60
	completionEnd := time.Now().Add(-2 * time.Minute).Unix()
	const token = "rrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrr"
	prefix := r2keys.JobAttemptResultsPrefix(id, runID)
	store := &sourceReceiptStore{fakeInventoryQueueStore: fakeInventoryQueueStore{objects: map[string][]byte{
		prefix + fmt.Sprintf("%d.meta", id): fmt.Appendf(nil,
			"completion_token=%s\njob_id=%d\nrun_id=%d\nworking_dir=/private/attempt\nstart_time=%d\nhost=worker-actual\n",
			token, id, runID, metaStart),
		prefix + fmt.Sprintf("%d.completion.json", id): fmt.Appendf(nil,
			`{"run_id":%d,"completion_token":"%s","exit_code":0,"start_time":%d,"end_time":%d}`,
			runID, token, completionStart, completionEnd),
	}}}
	return database, job, store, metaStart, completionEnd
}

func attemptRuntimeObservation(t *testing.T, database *sql.DB, jobID, runID int64) *db.AttemptRuntimeObservation {
	t.Helper()
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	for _, attempt := range attempts {
		if attempt.ID == runID {
			if attempt.Metadata == nil {
				return nil
			}
			return attempt.Metadata.Runtime
		}
	}
	t.Fatalf("physical attempt %d not found", runID)
	return nil
}

func TestR2RuntimeEvidenceIsIndependentOfSourcePinning(t *testing.T) {
	database, job, store, metaStart, completionEnd := nativeRuntimeFixture(t)
	runID := *job.LatestRunID
	result, err := syncJobStatusFromR2WithClient(context.Background(), store, database, job)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Updated {
		t.Fatal("completion did not settle")
	}
	observed := attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil {
		t.Fatal("native completion without a source block recorded no runtime evidence")
	}
	if observed.SchemaVersion != db.AttemptRuntimeSchemaVersion ||
		observed.Host != "worker-actual" ||
		observed.StartTime != metaStart ||
		observed.EndTime != completionEnd {
		t.Fatalf("runtime observation = %+v, want worker host with setup start %d and completion end %d", observed, metaStart, completionEnd)
	}
	// The requested placement and the optimistic admission stamp remain
	// untouched: recorded evidence is not projected onto control columns.
	var host string
	var startTime int64
	if err := database.QueryRow(`SELECT host, start_time FROM job_attempts WHERE id = ?`, runID).Scan(&host, &startTime); err != nil {
		t.Fatal(err)
	}
	if host != "host-alpha" || host == observed.Host {
		t.Fatalf("worker hostname displaced the requested placement: %q", host)
	}
	if startTime == observed.StartTime || startTime <= 0 {
		t.Fatalf("runtime start %d did not stay independent of the pre-existing stamp %d", observed.StartTime, startTime)
	}
	// No source block: source evidence stays unknown while runtime evidence
	// landed — the two outcomes are independent.
	attempts, err := db.ListAttempts(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if attempts[0].Metadata == nil || attempts[0].Metadata.Source != nil {
		t.Fatalf("missing source block invented source evidence: %+v", attempts[0].Metadata)
	}
}

func TestR2RuntimeEvidenceKeepsProducerClockOverCompletionRecordStart(t *testing.T) {
	// The completion record's start_time is the worker's command-phase clock;
	// the sidecar's start_time is the recorded Weft setup clock. Terminal
	// ingestion must keep the sidecar clock that the active observation also
	// reports, and take only the end from the producer completion.
	database, job, store, metaStart, completionEnd := nativeRuntimeFixture(t)
	runID := *job.LatestRunID
	if _, err := db.RecordAttemptRuntimeObservation(context.Background(), database, job.ID, runID,
		db.AttemptRuntimeObservation{SchemaVersion: db.AttemptRuntimeSchemaVersion, Host: "worker-actual", StartTime: metaStart}); err != nil {
		t.Fatal(err)
	}
	if _, err := syncJobStatusFromR2WithClient(context.Background(), store, database, job); err != nil {
		t.Fatal(err)
	}
	observed := attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil || observed.StartTime != metaStart || observed.EndTime != completionEnd {
		t.Fatalf("terminal observation = %+v, want setup start %d kept and producer end %d added", observed, metaStart, completionEnd)
	}
}

func TestR2RuntimeReceiptRejectsCaptureJobRunAndSchemaConflicts(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(job *db.Job, objects map[string][]byte, completionEnd int64)
	}{
		{"job", func(job *db.Job, objects map[string][]byte, _ int64) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = []byte(strings.Replace(string(objects[key]), fmt.Sprintf("job_id=%d\n", job.ID), "job_id=999999\n", 1))
		}},
		{"run", func(job *db.Job, objects map[string][]byte, _ int64) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = []byte(strings.Replace(string(objects[key]),
				fmt.Sprintf("run_id=%d\n", *job.LatestRunID), fmt.Sprintf("run_id=%d\n", *job.LatestRunID+1), 1))
		}},
		{"completion run", func(job *db.Job, objects map[string][]byte, _ int64) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.completion.json", job.ID)
			objects[key] = []byte(strings.Replace(string(objects[key]),
				fmt.Sprintf(`"run_id":%d,`, *job.LatestRunID), fmt.Sprintf(`"run_id":%d,`, *job.LatestRunID+1), 1))
		}},
		{"token", func(job *db.Job, objects map[string][]byte, _ int64) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = []byte(strings.Replace(string(objects[key]), "completion_token=", "completion_token=foreign-", 1))
		}},
		{"duplicate host", func(job *db.Job, objects map[string][]byte, _ int64) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = append(objects[key], []byte("host=worker-impostor\n")...)
		}},
		{"duplicate start", func(job *db.Job, objects map[string][]byte, _ int64) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = append(objects[key], []byte("start_time=123\n")...)
		}},
		{"invalid start", func(job *db.Job, objects map[string][]byte, _ int64) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = []byte(strings.Replace(string(objects[key]), "start_time=", "start_time=not-a-clock-", 1))
		}},
		{"sidecar end contradicts completion", func(job *db.Job, objects map[string][]byte, completionEnd int64) {
			metaKey := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[metaKey] = append(objects[metaKey], fmt.Appendf(nil, "end_time=%d\n", completionEnd+1)...)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			database, job, store, _, completionEnd := nativeRuntimeFixture(t)
			test.mutate(job, store.objects, completionEnd)
			if _, err := SyncAttemptRuntimeReceipt(context.Background(), store, database, job.ID, *job.LatestRunID); err == nil {
				t.Fatal("foreign or contradictory runtime receipt was accepted")
			}
			if got := attemptRuntimeObservation(t, database, job.ID, *job.LatestRunID); got != nil {
				t.Fatalf("refused runtime receipt stamped metadata: %+v", got)
			}
		})
	}
}

func TestR2RuntimeReceiptMissingOrLegacyEvidenceStaysUnknown(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(job *db.Job, objects map[string][]byte)
	}{
		{"missing sidecar", func(job *db.Job, objects map[string][]byte) {
			delete(objects, r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID)+fmt.Sprintf("%d.meta", job.ID))
		}},
		{"legacy sidecar without runtime fields", func(job *db.Job, objects map[string][]byte) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = []byte(fmt.Sprintf("completion_token=rrrrrrrrrrrrrrrrrrrrrrrrrrrrrrrr\njob_id=%d\n", job.ID))
		}},
		{"legacy completion without capture token", func(job *db.Job, objects map[string][]byte) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.completion.json", job.ID)
			objects[key] = []byte(`{"exit_code":0,"end_time":1}`)
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			database, job, store, _, _ := nativeRuntimeFixture(t)
			test.mutate(job, store.objects)
			changed, err := SyncAttemptRuntimeReceipt(context.Background(), store, database, job.ID, *job.LatestRunID)
			if err != nil || changed {
				t.Fatalf("missing legacy runtime evidence reported change: changed=%v err=%v", changed, err)
			}
			if got := attemptRuntimeObservation(t, database, job.ID, *job.LatestRunID); got != nil {
				t.Fatalf("missing evidence fell back to placement or clocks: %+v", got)
			}
		})
	}
}

func TestR2RuntimeReceiptRetryTargetsOnlyItsPhysicalAttempt(t *testing.T) {
	database, job, store, metaStart, _ := nativeRuntimeFixture(t)
	oldRun := *job.LatestRunID
	metaKey := r2keys.JobAttemptResultsPrefix(job.ID, oldRun) + fmt.Sprintf("%d.meta", job.ID)
	var newRun int64
	store.beforeGet = func(key string) {
		if key != metaKey || newRun != 0 {
			return
		}
		if err := db.RequeueByID(database, job.ID); err != nil {
			t.Fatal(err)
		}
		latest, err := db.GetJobByID(database, job.ID)
		if err != nil {
			t.Fatal(err)
		}
		newRun = *latest.LatestRunID
	}
	if changed, err := SyncAttemptRuntimeReceipt(context.Background(), store, database, job.ID, oldRun); err != nil || !changed {
		t.Fatalf("old receipt import: changed=%v error=%v", changed, err)
	}
	if newRun == 0 || newRun == oldRun {
		t.Fatal("retry did not create a distinct physical attempt")
	}
	old := attemptRuntimeObservation(t, database, job.ID, oldRun)
	if old == nil || old.Host != "worker-actual" || old.StartTime != metaStart {
		t.Fatalf("superseded attempt lost its own runtime evidence: %+v", old)
	}
	if got := attemptRuntimeObservation(t, database, job.ID, newRun); got != nil {
		t.Fatalf("stale runtime evidence contaminated the retry attempt: %+v", got)
	}
	// The retry's own worker can still record its own distinct evidence.
	if changed, err := db.RecordAttemptRuntimeObservation(context.Background(), database, job.ID, newRun,
		db.AttemptRuntimeObservation{SchemaVersion: db.AttemptRuntimeSchemaVersion, Host: "worker-next", StartTime: metaStart + 10}); err != nil || !changed {
		t.Fatalf("retry attempt runtime record: changed=%v err=%v", changed, err)
	}
	if got := attemptRuntimeObservation(t, database, job.ID, newRun); got == nil || got.Host != "worker-next" {
		t.Fatalf("retry attempt runtime = %+v", got)
	}
}

func TestRuntimeEvidenceArrivesLateThroughPendingLoop(t *testing.T) {
	database, job, store, _, _ := nativeRuntimeFixture(t)
	runID := *job.LatestRunID
	metaKey := r2keys.JobAttemptResultsPrefix(job.ID, runID) + fmt.Sprintf("%d.meta", job.ID)
	meta := store.objects[metaKey]
	delete(store.objects, metaKey)
	if _, err := syncJobStatusFromR2WithClient(context.Background(), store, database, job); err != nil {
		t.Fatal(err)
	}
	if got := attemptRuntimeObservation(t, database, job.ID, runID); got != nil {
		t.Fatalf("missing sidecar invented runtime evidence: %+v", got)
	}
	oldConfig, oldStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = oldConfig, oldStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{"host-alpha": {QueueTransport: queueTransportR2Pull}}}, nil
	}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	// Settle publication telemetry independently so this scenario isolates
	// runtime-evidence liveness rather than leaving another refresh reason.
	// The missing-report publication facet is settled with a ready report,
	// exactly as the source-receipt liveness scenario does; without it the
	// idle host stays eligible for publication refresh for the whole
	// missing-publication window and the runtime isolation would be masked.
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
		t.Fatalf("host with only missing runtime evidence was omitted from refresh: %v", hosts)
	}
	store.objects[metaKey] = meta
	if updates := syncPendingInventoryRuntimes(context.Background(), database, "host-alpha", time.Now()); updates != 1 {
		t.Fatalf("late runtime updates = %d, want 1", updates)
	}
	observed := attemptRuntimeObservation(t, database, job.ID, runID)
	if observed == nil || observed.Host != "worker-actual" || observed.EndTime == 0 {
		t.Fatalf("late producer runtime evidence not imported: %+v", observed)
	}
	hosts, err = HostsWithSettlingPublication(context.Background(), database, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(hosts, "host-alpha") {
		t.Fatalf("settled runtime evidence kept the idle host eligible for refresh: %v", hosts)
	}
}
func TestR2StagingTimeoutIsCensoredDuringSync(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := transferbw.InitSchema(database); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "staging timeout observation")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	status := queueBatchStatus{
		FromR2: true, RunID: *job.LatestRunID, StagingBytes: 2048,
		StagingDuration: 3_600_000, StagingOutcome: "timeout",
	}
	recordStagingObservation(database, job, status)
	estimate, err := transferbw.ComputeBandwidth(t.Context(), database, transferbw.R2Endpoint().Key(), transferbw.OnPremEndpoint(job.Host).Key())
	if err != nil {
		t.Fatal(err)
	}
	if estimate != nil {
		t.Fatalf("staging timeout entered true bandwidth EMA: %+v", estimate)
	}
	var censored int
	if err := database.QueryRow(`SELECT COUNT(*) FROM transfer_censored_observations`).Scan(&censored); err != nil {
		t.Fatal(err)
	}
	if censored != 1 {
		t.Fatalf("censored observation count = %d, want 1", censored)
	}
}
func TestR2StagingSuccessRecordsIdempotentBandwidth(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := transferbw.InitSchema(database); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "staging success observation")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	status := queueBatchStatus{
		FromR2: true, RunID: *job.LatestRunID, StagingBytes: 2048,
		StagingDuration: 1000, StagingOutcome: "success",
	}
	recordStagingObservation(database, job, status)
	recordStagingObservation(database, job, status)
	estimate, err := transferbw.ComputeBandwidth(t.Context(), database, transferbw.R2Endpoint().Key(), transferbw.OnPremEndpoint(job.Host).Key())
	if err != nil {
		t.Fatal(err)
	}
	if estimate == nil || estimate.ObservationCount != 1 || estimate.EMABytesPerSec != 2048 {
		t.Fatalf("successful staging observation = %+v, want one 2048 B/s sample", estimate)
	}
}
