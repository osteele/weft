package ops

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/telemetryarchive"
)

type sourceReceiptStore struct {
	fakeInventoryQueueStore
	beforeGet func(string)
}

func (s *sourceReceiptStore) GetObject(_ context.Context, key string) ([]byte, error) {
	if s.beforeGet != nil {
		s.beforeGet(key)
	}
	data, ok := s.objects[key]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return data, nil
}

func inventorySourceFixture(t *testing.T) (*sql.DB, *db.Job, *sourceReceiptStore) {
	t.Helper()
	database := db.SetupTestDB(t)
	id, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "source receipt")
	if err != nil {
		t.Fatal(err)
	}
	meta := &db.JobMetadata{
		Source:     &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Hash: strings.Repeat("a", 64)}},
		Attributes: map[string]string{"client": "preserved"},
	}
	if err := db.SetJobMetadata(database, id, meta); err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, id); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE job_id = ?`, time.Now().Add(-time.Minute).Unix(), id); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	// Source evidence is in the receiver's .meta record, not completion JSON.
	const token = "cccccccccccccccccccccccccccccccc"
	prefix := r2keys.JobAttemptResultsPrefix(id, *job.LatestRunID)
	store := &sourceReceiptStore{fakeInventoryQueueStore: fakeInventoryQueueStore{objects: map[string][]byte{
		prefix + fmt.Sprintf("%d.meta", id): fmt.Appendf(nil,
			"completion_token=%s\njob_id=%d\nsource_dispatch_mode=pinned_inventory_manifest\nsource_identity_kind=%s\nsource_dispatched_sha256=%s\nsource_verified_sha256=%s\nsource_verification=verified\nsource_verified_at=%d\nsource_root_count=1\nagent_version=source-fixture-agent\n",
			token, id, db.SourceIdentityManifestV2, meta.Source.Pin.Hash, meta.Source.Pin.Hash, time.Now().Unix()),
		prefix + fmt.Sprintf("%d.completion.json", id): fmt.Appendf(nil,
			`{"run_id":%d,"completion_token":"%s","exit_code":0,"start_time":%d,"end_time":%d}`,
			*job.LatestRunID, token, job.StartTime, job.StartTime+1),
	}}}
	return database, job, store
}

func attemptSourceObservation(t *testing.T, database *sql.DB, jobID, runID int64) *db.JobSourceExecutionMetadata {
	t.Helper()
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	for _, attempt := range attempts {
		if attempt.ID == runID {
			if attempt.Metadata == nil || attempt.Metadata.Source == nil {
				return nil
			}
			return attempt.Metadata.Source.Execution
		}
	}
	t.Fatalf("physical attempt %d not found", runID)
	return nil
}

func TestR2SourceReceiptUsesProducerCaptureAndPreservesMetadata(t *testing.T) {
	database, job, store := inventorySourceFixture(t)
	runID := *job.LatestRunID
	if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = json_set(job_metadata, '$.future_field', 'retained') WHERE id = ?`, runID); err != nil {
		t.Fatal(err)
	}
	if _, err := syncJobStatusFromR2WithClient(context.Background(), store, database, job); err != nil {
		t.Fatal(err)
	}
	observed := attemptSourceObservation(t, database, job.ID, runID)
	if observed == nil || observed.Verification != db.SourceVerificationVerified || observed.SubmittedSHA256 != job.Metadata.Source.Pin.Hash || observed.VerifiedSHA256 != job.Metadata.Source.Pin.Hash || observed.AgentVersion != "source-fixture-agent" || observed.RootCount != 1 {
		t.Fatalf("source observation = %+v", observed)
	}
	completed, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if completed.Status != db.StatusCompleted || completed.ExitCode == nil || *completed.ExitCode != 0 || completed.Metadata.Attributes["client"] != "preserved" || completed.Metadata.Source.Pin.Hash != job.Metadata.Source.Pin.Hash {
		t.Fatalf("completion or immutable metadata changed: %+v", completed)
	}
	var retained string
	if err := database.QueryRow(`SELECT json_extract(job_metadata, '$.future_field') FROM job_attempts WHERE id = ?`, runID).Scan(&retained); err != nil || retained != "retained" {
		t.Fatalf("unknown metadata field = %q, error %v", retained, err)
	}
	if changed, err := SyncAttemptSourceReceipt(context.Background(), store, database, job.ID, runID); err != nil || changed {
		t.Fatalf("identical receipt changed state: changed=%v error=%v", changed, err)
	}
}

func TestR2SourceReceiptArrivesAfterSettledPublicationAndKeepsIdleHostSelected(t *testing.T) {
	database, job, store := inventorySourceFixture(t)
	runID := *job.LatestRunID
	key := r2keys.JobAttemptResultsPrefix(job.ID, runID) + fmt.Sprintf("%d.meta", job.ID)
	meta := store.objects[key]
	delete(store.objects, key)
	if _, err := syncJobStatusFromR2WithClient(context.Background(), store, database, job); err != nil {
		t.Fatal(err)
	}
	// Settle runtime independently so the delayed source receipt is the
	// remaining refresh reason after publication and telemetry settle.
	if _, err := db.RecordAttemptRuntimeObservation(context.Background(), database, job.ID, runID, db.AttemptRuntimeObservation{
		SchemaVersion: db.AttemptRuntimeSchemaVersion,
		Host:          "source-fixture-worker",
		StartTime:     job.StartTime,
		EndTime:       job.StartTime + 1,
	}); err != nil {
		t.Fatal(err)
	}
	if got := attemptSourceObservation(t, database, job.ID, runID); got != nil {
		t.Fatalf("missing receipt invented source evidence: %+v", got)
	}
	ready := fmt.Appendf(nil, `{"sequence":1,"observed_at_unix":%d,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"}}`, time.Now().Unix())
	if _, err := db.IngestAttemptPublicationReport(database, ready, job.ID, runID); err != nil {
		t.Fatal(err)
	}
	oldConfig, oldStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = oldConfig, oldStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{"host-alpha": {QueueTransport: queueTransportR2Pull}}}, nil
	}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	// Settle telemetry independently so this scenario isolates source-receipt
	// liveness rather than leaving another legitimate refresh reason.
	useTelemetryStore(t, telemetryarchive.NewMemoryStore())
	if err := syncInventoryRawTelemetryWithClient(context.Background(), inventoryBundle(job.ID, runID), database, job); err != nil {
		t.Fatal(err)
	}
	hosts, err := HostsWithSettlingPublication(context.Background(), database, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(hosts, "host-alpha") {
		t.Fatalf("idle host with only a missing source receipt was omitted: %v", hosts)
	}
	store.objects[key] = meta
	// Execution/publication were handled already; source refresh must be independent.
	if updates := syncSettlingInventoryPublications(context.Background(), database, "host-alpha", map[int64]bool{job.ID: true}, time.Now()); updates != 1 {
		t.Fatalf("delayed source updates = %d, want 1", updates)
	}
	if got := attemptSourceObservation(t, database, job.ID, runID); got == nil || got.Verification != db.SourceVerificationVerified {
		t.Fatalf("late producer receipt not imported: %+v", got)
	}
	hosts, err = HostsWithSettlingPublication(context.Background(), database, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if slices.Contains(hosts, "host-alpha") {
		t.Fatalf("settled source/publication kept idle host eligible for refresh: %v", hosts)
	}
}

func TestR2SourceReceiptRetryDuringReadTargetsOnlyItsPhysicalAttempt(t *testing.T) {
	database, job, store := inventorySourceFixture(t)
	oldRun := *job.LatestRunID
	if err := db.RecordCompletionByID(database, job.ID, 0, job.StartTime+1); err != nil {
		t.Fatal(err)
	}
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
		if err := db.SetJobMetadata(database, job.ID, &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Hash: strings.Repeat("b", 64)}}, Attributes: map[string]string{"client": "new attempt"}}); err != nil {
			t.Fatal(err)
		}
	}
	if changed, err := SyncAttemptSourceReceipt(context.Background(), store, database, job.ID, oldRun); err != nil || !changed {
		t.Fatalf("old receipt import: changed=%v error=%v", changed, err)
	}
	if newRun == 0 || newRun == oldRun {
		t.Fatal("retry did not create a distinct physical attempt")
	}
	old := attemptSourceObservation(t, database, job.ID, oldRun)
	if old == nil || old.Verification != db.SourceVerificationVerified || old.SubmittedSHA256 != strings.Repeat("a", 64) {
		t.Fatalf("old receipt used a newer submitted pin: %+v", old)
	}
	current, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if *current.LatestRunID != newRun || current.Status != db.StatusQueued || current.Metadata.Source.Execution != nil || current.Metadata.Source.Pin.Hash != strings.Repeat("b", 64) || current.Metadata.Attributes["client"] != "new attempt" {
		t.Fatalf("late receipt changed the newer attempt: %+v", current)
	}
}

func TestR2SourceReceiptRejectsCaptureAndSchemaConflicts(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(*db.Job, map[string][]byte)
	}{
		{"job", func(job *db.Job, objects map[string][]byte) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = []byte(strings.Replace(string(objects[key]), fmt.Sprintf("job_id=%d\n", job.ID), "job_id=999999\n", 1))
		}},
		{"run", func(job *db.Job, objects map[string][]byte) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.completion.json", job.ID)
			objects[key] = []byte(strings.Replace(string(objects[key]),
				fmt.Sprintf(`"run_id":%d,`, *job.LatestRunID),
				fmt.Sprintf(`"run_id":%d,`, *job.LatestRunID+1), 1))
		}},
		{"token", func(job *db.Job, objects map[string][]byte) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = []byte(strings.Replace(string(objects[key]), "completion_token=", "completion_token=foreign-", 1))
		}},
		{"duplicate", func(job *db.Job, objects map[string][]byte) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = append(objects[key], []byte("source_verification=verified\n")...)
		}},
		{"invalid count", func(job *db.Job, objects map[string][]byte) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = []byte(strings.Replace(string(objects[key]), "source_root_count=1", "source_root_count=unknown", 1))
		}},
		{"contradictory verification", func(job *db.Job, objects map[string][]byte) {
			key := r2keys.JobAttemptResultsPrefix(job.ID, *job.LatestRunID) + fmt.Sprintf("%d.meta", job.ID)
			objects[key] = []byte(strings.Replace(string(objects[key]),
				"source_verified_sha256="+job.Metadata.Source.Pin.Hash,
				"source_verified_sha256="+strings.Repeat("b", 64), 1))
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			database, job, store := inventorySourceFixture(t)
			test.mutate(job, store.objects)
			if _, err := SyncAttemptSourceReceipt(context.Background(), store, database, job.ID, *job.LatestRunID); err == nil {
				t.Fatal("conflicting source receipt was accepted")
			}
			if got := attemptSourceObservation(t, database, job.ID, *job.LatestRunID); got != nil {
				t.Fatalf("refused source receipt stamped metadata: %+v", got)
			}
		})
	}
}
