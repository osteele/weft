package ops

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2resolve"
)

func setupR2QueueNeeds(t *testing.T) (*sql.DB, *fakeInventoryQueueStore, func([]string, ...int)) {
	t.Helper()
	database := db.SetupTestDB(t)
	oldLoad, oldStore, oldSSH := loadQueueConfig, newInventoryQueueStore, appendQueueCommandSSH
	oldExists, oldRuns, oldList := r2resolve.ObjectExistsFunc, r2resolve.ListRunIDsFunc, r2resolve.ListObjectsFunc
	oldReportFetch := getAttemptPublicationReport
	t.Cleanup(func() {
		loadQueueConfig, newInventoryQueueStore, appendQueueCommandSSH = oldLoad, oldStore, oldSSH
		r2resolve.ObjectExistsFunc, r2resolve.ListRunIDsFunc, r2resolve.ListObjectsFunc = oldExists, oldRuns, oldList
		getAttemptPublicationReport = oldReportFetch
	})
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{
			"host-alpha": {QueueTransport: queueTransportR2Pull},
		}}, nil
	}
	store := &fakeInventoryQueueStore{objects: map[string][]byte{}}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	appendQueueCommandSSH = func(string, opsqueue.QueueCommand, opsqueue.AppendCommandOptions) error {
		t.Fatal("R2-pull queue attempted SSH publication")
		return nil
	}
	mockSSHFunc(t, func(string, string) (string, string, int) {
		t.Fatal("R2-pull dispatch attempted SSH")
		return "", "", 1
	})
	r2resolve.ObjectExistsFunc = func(_ context.Context, _ r2resolve.Store, key string) (bool, error) {
		_, exists := store.objects[key]
		return exists, nil
	}
	r2resolve.ListObjectsFunc = func(_ context.Context, _ r2resolve.Lister, prefix string) ([]r2.ObjectInfo, error) {
		var objects []r2.ObjectInfo
		for key := range store.objects {
			if strings.HasPrefix(key, prefix) {
				objects = append(objects, r2.ObjectInfo{Key: key})
			}
		}
		return objects, nil
	}
	r2resolve.ListRunIDsFunc = func(context.Context, r2resolve.Lister, int64) ([]int64, error) {
		return nil, nil
	}
	// No publication report on R2 unless a test publishes one: the resolver
	// then falls back to the stored row, matching pre-refresh behavior.
	getAttemptPublicationReport = func(context.Context, *r2.Client, string) ([]byte, error) {
		return nil, nil
	}
	// artifactNeedVersion defaults to a current agent. A caller passing an
	// explicit version models an agent that has not been redeployed, which the
	// capability string alone cannot distinguish from a current one.
	publishState := func(capabilities []string, artifactNeedVersion ...int) {
		t.Helper()
		version := opsqueue.ArtifactNeedVersionProducerArtifacts
		if len(artifactNeedVersion) > 0 {
			version = artifactNeedVersion[0]
		}
		key, err := inventoryqueue.StateKey("host-alpha")
		if err != nil {
			t.Fatal(err)
		}
		data, err := json.Marshal(inventoryqueue.State{
			Version: inventoryqueue.Version, Host: "host-alpha", UpdatedAt: time.Now(),
			Runner: opsqueue.RunnerState{
				QueueProtocolVersion: opsqueue.QueueProtocolVersion,
				Capabilities:         capabilities,
				ArtifactNeedVersion:  version,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		store.objects[key] = data
	}
	publishState([]string{opsqueue.CapabilityArtifactNeedV1})
	return database, store, publishState
}

func recordR2NeedsConsumer(t *testing.T, database *sql.DB, needs []string) *db.Job {
	t.Helper()
	return recordNeedsConsumerWithPin(t, database, needs, "host-alpha")
}

// recordPinnedSSHNeedsConsumer records a consumer on the default SSH
// transport whose submit-time source closure is pinned — the wj16867 shape:
// the agent materializes the closure into a per-job runtime root instead of
// the host's shared tree.
func recordPinnedSSHNeedsConsumer(t *testing.T, database *sql.DB, needs []string) *db.Job {
	t.Helper()
	return recordNeedsConsumerWithPin(t, database, needs, "host-alpha")
}

func recordNeedsConsumerWithPin(t *testing.T, database *sql.DB, needs []string, host string) *db.Job {
	t.Helper()
	id, err := RecordQueuedJob(database, QueueJobParams{
		Host: host, WorkingDir: "/tmp/consumer", Command: "cat outputs/result.bin", Needs: needs,
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{
			Hash:  strings.Repeat("a", 64),
			Roots: []db.JobSourcePinRootMetadata{{MountBasename: "consumer", Hash: strings.Repeat("b", 64), R2Key: "sources/root.tar.gz"}},
		}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobBackend(database, id, db.BackendQueueRunner); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func TestQueueJobToRemoteRequiresPinnedHFReadiness(t *testing.T) {
	for _, available := range []bool{false, true} {
		t.Run(fmt.Sprintf("cached=%t", available), func(t *testing.T) {
			database, store, _ := setupR2QueueNeeds(t)
			job := recordR2NeedsConsumer(t, database, nil)
			const revision = "cccccccccccccccccccccccccccccccccccccccc"
			const assetID = "org/model@" + revision + "/config.json"
			const cachePath = "/fixture/hub/models--org--model/snapshots/" + revision + "/config.json"
			job.Inputs = []string{"hf-file:" + assetID}
			mockQueueSourceSync(t, "")
			mockSSHFunc(t, func(host, command string) (string, string, int) {
				if host != job.Host {
					t.Fatalf("unexpected input-preparation host %q", host)
				}
				switch {
				case strings.Contains(command, `print("ABSENT -")`):
					if available {
						return "PRESENT 42 " + cachePath + "\n", "", 0
					}
					return "ABSENT -\n", "", 0
				case strings.Contains(command, "df -Pk"):
					return "20971520\n", "", 0
				case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
					return "OK\n", "", 0
				case strings.Contains(command, `if [ -f "$D/status" ]`):
					return "STATUS=1\n---STDERR---\nrequired pinned download unavailable\n", "", 0
				default:
					return "", "", 0
				}
			})
			t.Cleanup(dataloc.SetDetachedPollIntervalForTest(time.Millisecond))

			err := QueueJobToRemote(database, job, time.Second)
			if available && err != nil {
				t.Fatal(err)
			}
			if !available && err == nil {
				t.Fatal("required pinned HF input is absent and acquisition failed, but the job was admitted")
			}
			var queued *opsqueue.CommandJob
			for _, raw := range store.objects {
				var request inventoryqueue.Request
				if err := json.Unmarshal(raw, &request); err != nil {
					t.Fatal(err)
				}
				if request.Command.Job != nil && request.Command.Job.ID == job.ID {
					queued = request.Command.Job
				}
			}
			if !available {
				if queued != nil {
					t.Fatalf("missing required HF input reached the executable queue: %+v", queued)
				}
				return
			}
			if queued == nil || queued.SourceManifest == nil || queued.SourceManifest.SHA256 != job.Metadata.Source.Pin.Hash {
				t.Fatalf("ready input did not retain the original executable source pin: %+v", queued)
			}
			entries, err := dataloc.FindAssetHosts(context.Background(), database, dataloc.DataAsset{Kind: dataloc.AssetHFFile, ID: assetID})
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 1 || entries[0].Host != job.Host || entries[0].Path != cachePath || entries[0].SizeBytes != 42 {
				t.Fatalf("admitted job lacks exact pinned-file readiness on its destination: %+v", entries)
			}
		})
	}
}

func TestQueueDispatchRecordsCurrentAttemptReceipt(t *testing.T) {
	for _, tc := range []struct {
		name   string
		update bool
		fail   bool
	}{
		{name: "remote queue submission"},
		{name: "queued payload update", update: true},
		{name: "failed remote submission", fail: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database, store, _ := setupR2QueueNeeds(t)
			job := recordR2NeedsConsumer(t, database, nil)
			mockQueueSourceSync(t, "")
			if tc.fail {
				store.putError = errors.New("queue transport unavailable")
			}
			var err error
			if tc.update {
				manifest, _, fixtureErr := pinnedQueueSourceManifest(job)
				if fixtureErr != nil {
					t.Fatal(fixtureErr)
				}
				receiver := opsqueue.NewAddCommand(opsqueue.QueueEntry{
					JobID: job.ID, RunID: *job.LatestRunID, Command: job.Command, SourceManifest: manifest,
				}).Job
				stateKey, fixtureErr := inventoryqueue.StateKey(job.Host)
				if fixtureErr != nil {
					t.Fatal(fixtureErr)
				}
				data, fixtureErr := json.Marshal(inventoryqueue.State{
					Version: inventoryqueue.Version, Host: job.Host, UpdatedAt: time.Now(),
					Runner: opsqueue.RunnerState{
						QueueProtocolVersion: opsqueue.QueueProtocolVersion, QueuedUpdateAcknowledgmentVersion: opsqueue.QueueUpdateAcknowledgmentVersionV1, UpdatedAt: time.Now().Unix(), AgentVersion: "fixture-receiver",
						PendingPayloads: map[string]opsqueue.RunnerPayloadState{fmt.Sprint(job.ID): opsqueue.ObserveQueuedPayload(receiver)},
					},
				})
				if fixtureErr != nil {
					t.Fatal(fixtureErr)
				}
				store.objects[stateKey] = data
				err = applyQueueUpdate(database, job, time.Second, 1)
			} else {
				err = QueueJobToRemote(database, job, time.Second)
			}
			if tc.fail {
				if !errors.Is(err, store.putError) {
					t.Fatalf("dispatch error = %v, want transport failure", err)
				}
			} else if err != nil {
				t.Fatal(err)
			}
			job, err = db.GetJobByID(database, job.ID)
			if err != nil {
				t.Fatal(err)
			}
			receipt, err := db.LatestLifecycleEvent(context.Background(), database, db.LifecycleEventFilter{
				JobID: job.ID, KindPrefix: db.EventQueueDispatchOK, Since: time.Unix(db.DispatchRunFloor(job), 0),
			})
			if err != nil {
				t.Fatal(err)
			}
			if (receipt == nil) != tc.fail {
				t.Fatalf("dispatch receipt = %+v, failed transport = %v", receipt, tc.fail)
			}
		})
	}
}

func recordNeedProducerWithoutPublication(t *testing.T, database *sql.DB, host string) (string, string, int64) {
	t.Helper()
	id, err := db.RecordQueued(database, host, "/tmp/producer", "produce", "producer")
	if err != nil {
		t.Fatal(err)
	}
	if host == "" {
		launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.CreateAttempt(database, id, "", &launchID, db.StatusRunning); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, exit_code = 0, end_time = ? WHERE job_id = ?`, db.StatusCompleted, time.Now().Unix(), id); err != nil {
		t.Fatal(err)
	}
	producer, err := db.GetJobByID(database, id)
	if err != nil || producer.LatestRunID == nil {
		t.Fatalf("producer attempt: %+v, %v", producer, err)
	}
	runID := *producer.LatestRunID
	return fmt.Sprintf("outputs/result.bin:%d", id), fmt.Sprintf("jobs/%d/runs/%d/outputs/outputs/result.bin", id, runID), runID
}

func publishNeedProducer(t *testing.T, database *sql.DB, spec, key string, runID int64) {
	t.Helper()
	var jobID int64
	if _, err := fmt.Sscanf(spec, "outputs/result.bin:%d", &jobID); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
		AttemptID: runID, JobID: jobID, Sequence: 1, ObservedAt: now,
		ExecutionState: db.PublicationExecutionComplete, ExecutionCompletedAt: &now,
		RequiredArtifactsState: db.PublicationStateReady, RequiredArtifactsReadyAt: &now,
		DrainState: db.PublicationStateReady, DrainCompletedAt: &now,
		Artifacts: []db.AttemptPublicationArtifact{{
			Name: "result", Path: "outputs/result.bin", State: db.PublicationStateReady,
			ReadyAt: &now, PayloadKey: key,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	store, err := newInventoryQueueStore()
	if err != nil {
		t.Fatal(err)
	}
	store.(*fakeInventoryQueueStore).objects[key] = []byte("published producer bytes")
}

func recordNeedProducer(t *testing.T, database *sql.DB, host string) (string, string) {
	t.Helper()
	spec, key, runID := recordNeedProducerWithoutPublication(t, database, host)
	publishNeedProducer(t, database, spec, key, runID)
	return spec, key
}

func r2QueueAdds(t *testing.T, store *fakeInventoryQueueStore) []opsqueue.CommandJob {
	t.Helper()
	var jobs []opsqueue.CommandJob
	for key, data := range store.objects {
		if !strings.Contains(key, "/inbox/") {
			continue
		}
		var request inventoryqueue.Request
		if err := json.Unmarshal(data, &request); err != nil {
			t.Fatal(err)
		}
		if request.Command.Op == opsqueue.OpAdd && request.Command.Job != nil {
			jobs = append(jobs, *request.Command.Job)
		}
	}
	return jobs
}

func TestEnsureQueuedJobsOnRemotePublicationFailureDoesNotBlockIndependentJob(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	spec, key, _ := recordNeedProducerWithoutPublication(t, database, "")
	// Raw bytes do not replace the missing attempt-owned publication report.
	store.objects[key] = []byte("unattested producer output")
	blocked := recordR2NeedsConsumer(t, database, []string{spec})
	independent := recordR2NeedsConsumer(t, database, nil)
	mockQueueSourceSync(t, "")

	ensured, _, err := ensureQueuedJobsOnRemote(context.Background(), database, independent.Host, time.Second, time.Second, slog.Default())
	if err == nil {
		t.Fatal("missing producer publication was not reported")
	}
	adds := r2QueueAdds(t, store)
	if ensured != 1 || len(adds) != 1 || adds[0].ID != independent.ID {
		t.Fatalf("one blocked dependency prevented independent dispatch or weakened publication authority: ensured=%d queue=%+v error=%v", ensured, adds, err)
	}
	unsynced, err := db.ListUnsyncedQueuedJobs(context.Background(), database, independent.Host)
	if err != nil {
		t.Fatal(err)
	}
	if len(unsynced) != 1 || unsynced[0].ID != blocked.ID {
		t.Fatalf("dispatch bookkeeping lost the blocked job or retained the dispatched one: %+v", unsynced)
	}
}

func TestR2QueueProducerNeedRequiresUniqueReadyBinding(t *testing.T) {
	for _, tc := range []struct {
		name         string
		secondState  string
		keySuffix    string
		unbound      bool
		wantConflict bool
	}{
		{name: "repeated ready payload", secondState: db.PublicationStateReady},
		{name: "different payloads", secondState: db.PublicationStateReady, keySuffix: ".other", wantConflict: true},
		{name: "conflicting readiness", secondState: db.PublicationStatePending, wantConflict: true},
		{name: "unbound declarations", secondState: db.PublicationStateReady, unbound: true, wantConflict: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database, store, _ := setupR2QueueNeeds(t)
			spec, key, runID := recordNeedProducerWithoutPublication(t, database, "")
			var producerID int64
			if _, err := fmt.Sscanf(spec, "outputs/result.bin:%d", &producerID); err != nil {
				t.Fatal(err)
			}
			firstKey, secondKey := key, key+tc.keySuffix
			if tc.unbound {
				firstKey, secondKey = "", ""
			}
			now := time.Now().Unix()
			if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
				AttemptID: runID, JobID: producerID, Sequence: 1, ObservedAt: now,
				ExecutionState: db.PublicationExecutionComplete, RequiredArtifactsState: db.PublicationStateReady, DrainState: db.PublicationStateReady,
				Artifacts: []db.AttemptPublicationArtifact{
					{Name: "first", Path: "outputs/result.bin", State: db.PublicationStateReady, PayloadKey: firstKey},
					{Name: "second", Path: "./outputs/result.bin", State: tc.secondState, PayloadKey: secondKey},
				},
			}); err != nil {
				t.Fatal(err)
			}
			store.objects[key] = []byte("published producer bytes")
			job := recordR2NeedsConsumer(t, database, []string{spec})
			err := AppendJobToQueue(database, job, time.Second)
			adds := r2QueueAdds(t, store)
			if tc.wantConflict {
				if err == nil || len(adds) != 0 {
					t.Fatalf("conflicting publication admitted: error=%v queue=%+v", err, adds)
				}
				return
			}
			want := []opsqueue.ArtifactNeed{{Spec: spec, Path: "outputs/result.bin", R2Key: key}}
			if err != nil || len(adds) != 1 || !reflect.DeepEqual(adds[0].ArtifactNeeds, want) {
				t.Fatalf("ready repeated payload admission: error=%v queue=%+v, want needs=%+v", err, adds, want)
			}
		})
	}
}

func TestR2QueueNeedsRequireCapability(t *testing.T) {
	for _, kind := range []string{"producer", "named"} {
		t.Run(kind, func(t *testing.T) {
			database, store, publishState := setupR2QueueNeeds(t)
			publishState(nil)
			spec := "asset:trace"
			if kind == "producer" {
				spec, _ = recordNeedProducer(t, database, "")
			} else if err := db.UpsertNamedAsset(database, db.NamedAsset{Name: "trace", ContentHash: "hash", ContentType: "file", TargetPath: "data/trace"}); err != nil {
				t.Fatal(err)
			}
			job := recordR2NeedsConsumer(t, database, []string{spec})
			err := AppendJobToQueue(database, job, time.Second)
			if err == nil || !opsqueue.IsMissingRunnerCapabilityBlock(err.Error()) {
				t.Fatalf("want capability refusal, got %v", err)
			}
			if adds := r2QueueAdds(t, store); len(adds) != 0 {
				t.Fatalf("incapable runner received jobs: %+v", adds)
			}
		})
	}
}

// A host that has published nothing readable has said nothing about its
// capabilities. Reporting that as a missing capability names the host as out
// of date and sends the operator to `weft queue update`, which redeploys a
// current agent over a current agent: observed live on studio, where the
// published state carried job-payload-v1 while weft claimed it did not.
// Dispatch still waits; only the reason changes.
func TestR2QueueUnreadableRunnerStateIsUnknownNotMissingCapability(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	stateKey, err := inventoryqueue.StateKey("host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	delete(store.objects, stateKey)
	if err := db.UpsertNamedAsset(database, db.NamedAsset{
		Name: "trace", ContentHash: "hash", ContentType: "file", TargetPath: "data/trace",
	}); err != nil {
		t.Fatal(err)
	}
	job := recordR2NeedsConsumer(t, database, []string{"asset:trace"})
	previousSourceSync := queueSourceSync
	t.Cleanup(func() { queueSourceSync = previousSourceSync })
	queueSourceSync = func(_ *sql.DB, _ *db.Job, _ time.Duration) (string, error) { return "", nil }

	if _, _, err := ensureQueuedJobsOnRemote(context.Background(), database, job.Host, time.Second, time.Second, slog.Default()); err != nil {
		t.Fatalf("ensureQueuedJobsOnRemote: %v", err)
	}

	var detail string
	if err := database.QueryRow(
		`SELECT COALESCE(detail, '') FROM lifecycle_events WHERE job_id = ? AND event_kind = ? ORDER BY id DESC LIMIT 1`,
		job.ID, db.EventQueueDispatchDeferred,
	).Scan(&detail); err != nil {
		t.Fatalf("read deferred dispatch reason: %v", err)
	}
	if opsqueue.IsMissingRunnerCapabilityBlock(detail) {
		t.Fatalf("unobserved runner state was reported as a missing capability: %q", detail)
	}
	if !strings.Contains(detail, "unknown") || !strings.Contains(detail, job.Host) {
		t.Fatalf("deferred reason does not report the host's capabilities as unknown: %q", detail)
	}
	if adds := r2QueueAdds(t, store); len(adds) != 0 {
		t.Fatalf("job dispatched against an unobserved runner: %+v", adds)
	}
}

func TestR2QueueProducerNeedRejectsMismatchedAttemptKey(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	spec, _, runID := recordNeedProducerWithoutPublication(t, database, "")
	var producerID int64
	if _, err := fmt.Sscanf(spec, "outputs/result.bin:%d", &producerID); err != nil {
		t.Fatal(err)
	}
	staleKey := fmt.Sprintf("jobs/%d/runs/%d/outputs/outputs/result.bin", producerID, runID+1)
	publishNeedProducer(t, database, spec, staleKey, runID)
	job := recordR2NeedsConsumer(t, database, []string{spec})

	err := AppendJobToQueue(database, job, time.Second)
	if err == nil || !strings.Contains(err.Error(), "mismatched payload key") {
		t.Fatalf("want attempt-provenance refusal, got %v", err)
	}
	if adds := r2QueueAdds(t, store); len(adds) != 0 {
		t.Fatalf("mismatched attempt published queue entries: %+v", adds)
	}
}

func attemptPublicationReportPayload(payloadKey string) []byte {
	return []byte(fmt.Sprintf(`{"sequence":2,"observed_at_unix":1700000000,`+
		`"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"},`+
		`"artifacts":[{"name":"result","path":"outputs/result.bin","state":"ready",`+
		`"ready_at_unix":1700000000,"payload_key":%q}]}`, payloadKey))
}

func stubAttemptPublicationReport(t *testing.T, jobID, runID int64, report []byte) {
	t.Helper()
	reportKey := r2keys.JobAttemptPublicationReport(jobID, runID)
	getAttemptPublicationReport = func(_ context.Context, _ *r2.Client, gotKey string) ([]byte, error) {
		if gotKey != reportKey {
			t.Errorf("publication report key = %q, want exact-attempt %q", gotKey, reportKey)
			return nil, nil
		}
		return report, nil
	}
}

// A completed producer whose stored publication row is absent or stale must
// still unblock dispatch when the authoritative exact-attempt report on R2
// is published: the resolver fetches and ingests that report instead of
// refusing on the stale row.
func TestR2QueueProducerNeedRefreshesPublicationFromAttemptReport(t *testing.T) {
	for _, stored := range []string{"absent", "pending"} {
		t.Run(stored, func(t *testing.T) {
			database, store, _ := setupR2QueueNeeds(t)
			spec, key, runID := recordNeedProducerWithoutPublication(t, database, "")
			var producerID int64
			if _, err := fmt.Sscanf(spec, "outputs/result.bin:%d", &producerID); err != nil {
				t.Fatal(err)
			}
			if stored == "pending" {
				now := time.Now().Unix()
				if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
					AttemptID: runID, JobID: producerID, Sequence: 1, ObservedAt: now,
					ExecutionState:         db.PublicationExecutionPending,
					RequiredArtifactsState: db.PublicationStatePending,
					DrainState:             db.PublicationStatePending,
					Artifacts: []db.AttemptPublicationArtifact{{
						Name: "result", Path: "outputs/result.bin", State: db.PublicationStatePending,
					}},
				}); err != nil {
					t.Fatal(err)
				}
			}
			stubAttemptPublicationReport(t, producerID, runID, attemptPublicationReportPayload(key))
			store.objects[key] = []byte("published producer bytes")
			job := recordR2NeedsConsumer(t, database, []string{spec})

			if err := AppendJobToQueue(database, job, time.Second); err != nil {
				t.Fatalf("dispatch with published exact-attempt report (%s stored row): %v", stored, err)
			}
			adds := r2QueueAdds(t, store)
			if len(adds) != 1 || len(adds[0].ArtifactNeeds) != 1 || adds[0].ArtifactNeeds[0].R2Key != key {
				t.Fatalf("published attempt report did not dispatch exact key: %+v", adds)
			}
			// The fetched report is ingested, so later passes decide from the
			// stored row without another R2 round-trip.
			state, err := db.GetAttemptPublicationState(database, runID)
			if err != nil {
				t.Fatal(err)
			}
			if state == nil || state.ExecutionState != db.PublicationExecutionComplete ||
				len(state.Artifacts) != 1 || state.Artifacts[0].State != db.PublicationStateReady ||
				state.Artifacts[0].PayloadKey != key {
				t.Fatalf("attempt report not ingested: %+v", state)
			}
		})
	}
}

// The mismatched-key refusal applies to a refreshed report exactly as it
// does to a stored row: bytes left by a different attempt are not
// admissible evidence for this one.
func TestR2QueueProducerNeedRefreshedReportRejectsMismatchedKey(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	spec, _, runID := recordNeedProducerWithoutPublication(t, database, "")
	var producerID int64
	if _, err := fmt.Sscanf(spec, "outputs/result.bin:%d", &producerID); err != nil {
		t.Fatal(err)
	}
	staleKey := fmt.Sprintf("jobs/%d/runs/%d/outputs/outputs/result.bin", producerID, runID+1)
	stubAttemptPublicationReport(t, producerID, runID, attemptPublicationReportPayload(staleKey))
	job := recordR2NeedsConsumer(t, database, []string{spec})

	err := AppendJobToQueue(database, job, time.Second)
	if err == nil || !strings.Contains(err.Error(), "mismatched payload key") {
		t.Fatalf("want attempt-provenance refusal from refreshed report, got %v", err)
	}
	if adds := r2QueueAdds(t, store); len(adds) != 0 {
		t.Fatalf("mismatched attempt published queue entries: %+v", adds)
	}
}

// A ready artifact without a payload key is resolved by probing R2 for the
// exact-attempt object. That probe runs unbounded on context.Background
// before the wb137 review repair; it must carry the same 20s bound as the
// r2resolve object-existence helper.
func TestR2QueueProducerNeedReadyProbeUsesBoundedContext(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	spec, _, runID := recordNeedProducerWithoutPublication(t, database, "")
	var producerID int64
	if _, err := fmt.Sscanf(spec, "outputs/result.bin:%d", &producerID); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
		AttemptID: runID, JobID: producerID, Sequence: 1, ObservedAt: now,
		ExecutionState: db.PublicationExecutionComplete, ExecutionCompletedAt: &now,
		RequiredArtifactsState: db.PublicationStateReady, RequiredArtifactsReadyAt: &now,
		DrainState: db.PublicationStateReady, DrainCompletedAt: &now,
		Artifacts: []db.AttemptPublicationArtifact{{
			Name: "result", Path: "outputs/result.bin", State: db.PublicationStateReady, ReadyAt: &now,
		}},
	}); err != nil {
		t.Fatal(err)
	}
	var probedKey string
	r2resolve.ObjectExistsFunc = func(ctx context.Context, _ r2resolve.Store, key string) (bool, error) {
		deadline, ok := ctx.Deadline()
		if !ok {
			t.Error("object-existence probe ran without a deadline")
		} else if remaining := time.Until(deadline); remaining <= 0 || remaining > producerR2ProbeTimeout {
			t.Errorf("object-existence probe deadline in %v, want within %v", remaining, producerR2ProbeTimeout)
		}
		probedKey = key
		return true, nil
	}
	job := recordR2NeedsConsumer(t, database, []string{spec})

	if err := AppendJobToQueue(database, job, time.Second); err != nil {
		t.Fatalf("dispatch with ready publication needing R2 probe: %v", err)
	}
	adds := r2QueueAdds(t, store)
	if len(adds) != 1 || len(adds[0].ArtifactNeeds) != 1 || adds[0].ArtifactNeeds[0].R2Key != probedKey {
		t.Fatalf("ready probe did not dispatch the probed exact-attempt key: %+v (probed %q)", adds, probedKey)
	}
}

func TestR2QueueNeedsLazyClient(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	if err := db.UpsertNamedAsset(database, db.NamedAsset{Name: "trace", ContentHash: "hash", ContentType: "file", TargetPath: "data/trace"}); err != nil {
		t.Fatal(err)
	}
	for _, needs := range [][]string{nil, {"asset:trace"}} {
		job := recordR2NeedsConsumer(t, database, needs)
		err := appendJobToQueueWithSourceManifest(database, job, time.Second, "", "", nil,
			&opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersion, Capabilities: []string{opsqueue.CapabilityArtifactNeedV1}},
			func() (*r2.Client, error) {
				t.Fatal("job without producer needs initialized R2 resolver client")
				return nil, nil
			})
		if err != nil {
			t.Fatal(err)
		}
	}
	if adds := r2QueueAdds(t, store); len(adds) != 2 {
		t.Fatalf("published %d jobs, want 2", len(adds))
	}
}

func TestR2QueueProducerDispatchWaitsForAttemptPublication(t *testing.T) {
	for _, route := range []string{"host-sync", "reconcile"} {
		t.Run(route, func(t *testing.T) {
			database, store, _ := setupR2QueueNeeds(t)
			spec, key, runID := recordNeedProducerWithoutPublication(t, database, "")
			job := recordR2NeedsConsumer(t, database, []string{spec})
			// Source transfer is independent of artifact resolution.
			oldSource := queueSourceSync
			t.Cleanup(func() { queueSourceSync = oldSource })
			queueSourceSync = func(_ *sql.DB, _ *db.Job, _ time.Duration) (string, error) { return "", nil }
			dispatch := func() error {
				if route == "reconcile" {
					return applyQueueToRemote(database, job, time.Second)
				}
				_, _, err := ensureQueuedJobsOnRemote(context.Background(), database, job.Host, time.Second, time.Second, slog.Default())
				return err
			}

			err := dispatch()
			if err == nil || !strings.Contains(err.Error(), "publication unavailable") ||
				!strings.Contains(err.Error(), "outputs/result.bin") || !strings.Contains(err.Error(), "wj1") {
				t.Fatalf("want producer-specific unavailable-publication error, got %v", err)
			}
			if adds := r2QueueAdds(t, store); len(adds) != 0 {
				t.Fatalf("unpublished artifact published a queue entry: %+v", adds)
			}
			pending, err := db.GetJobByID(database, job.ID)
			if err != nil {
				t.Fatal(err)
			}
			if pending.Status != db.StatusQueued || pending.LastSyncedStatus != "" ||
				pending.FailureReason != "" || pending.ErrorMessage != "" || pending.ExitCode != nil || pending.EndTime != nil {
				t.Fatalf("unavailable publication became terminal or dispatched: %+v", pending)
			}
			if route == "host-sync" {
				var failures int
				if err := database.QueryRow(`SELECT COUNT(*) FROM lifecycle_events WHERE job_id = ? AND event_kind = ?`, job.ID, db.EventQueueDispatchFailed).Scan(&failures); err != nil {
					t.Fatal(err)
				}
				if failures != 1 {
					t.Fatalf("dispatch failures = %d, want one retry/backoff anchor", failures)
				}
			}

			publishNeedProducer(t, database, spec, key, runID)
			if err := dispatch(); err != nil {
				t.Fatalf("dispatch after attempt publication: %v", err)
			}
			adds := r2QueueAdds(t, store)
			if len(adds) != 1 || len(adds[0].ArtifactNeeds) != 1 || adds[0].ArtifactNeeds[0].R2Key != key {
				t.Fatalf("published producer attempt did not dispatch exact key: %+v", adds)
			}
		})
	}
}

// A legacy shared-tree SSH consumer — no source pin, no R2 source key —
// keeps marker-based canonical staging: the bytes land in the shared working
// dir before append, the entry carries no structured ArtifactNeeds, and
// missing producer bytes still block the append. This is the unchanged
// counterpart to the source-isolated delivery tests below.
func TestSSHProducerNeedsStillStageBeforeQueueAppend(t *testing.T) {
	database, _, _ := setupR2QueueNeeds(t)
	loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
	spec, _ := recordNeedProducer(t, database, "")
	id, err := db.RecordQueued(database, "host-alpha", "", "consume", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobNeeds(database, id, []string{spec}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	r2resolve.ObjectExistsFunc = func(context.Context, r2resolve.Store, string) (bool, error) { return false, nil }
	oldProbe := probeRemoteNeedsStateFunc
	t.Cleanup(func() { probeRemoteNeedsStateFunc = oldProbe })
	staged := false
	probeRemoteNeedsStateFunc = func(_ string, needs []pendingNeed, _ time.Duration) (map[needStateKey]remoteNeedState, error) {
		state := make(map[needStateKey]remoteNeedState)
		for _, need := range needs {
			state[need.stateKey()] = remoteNeedState{markerExists: staged, fileSize: -1, stagingSize: -1}
			if staged {
				state[need.stateKey()] = remoteNeedState{markerExists: true, fileSize: 8, stagingSize: -1}
			}
		}
		return state, nil
	}
	var sent *opsqueue.CommandJob
	appendQueueCommandSSH = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
		sent = command.Job
		return nil
	}
	mockSSHFunc(t, func(string, string) (string, string, int) { return currentRunnerStateJSON + "\n", "", 0 })
	if err := applyQueueToRemote(database, job, time.Second); !errors.Is(err, r2resolve.ErrArtifactMissing) {
		t.Fatalf("SSH staging did not block missing producer bytes: %v", err)
	}
	if sent != nil {
		t.Fatal("SSH consumer appended before staging")
	}
	staged = true
	r2resolve.ObjectExistsFunc = func(context.Context, r2resolve.Store, string) (bool, error) { return true, nil }
	if err := applyQueueToRemote(database, job, time.Second); err != nil {
		t.Fatal(err)
	}
	if sent == nil || !reflect.DeepEqual(sent.Needs, []string{spec}) || len(sent.ArtifactNeeds) != 0 {
		t.Fatalf("SSH consumer did not retain marker-based staging: %+v", sent)
	}
}

// sshProducerNeedsRunnerStateJSON models an SSH runner whose agent
// understands structured artifact needs including producer artifacts.
const sshProducerNeedsRunnerStateJSON = `{"agent_version":"test-agent","queue_protocol_version":1,"updated_at":1700000000,"pending":[],"current":null,"capabilities":["artifact-need-v1"],"artifact_need_version":2}`

// A submit-time-pinned SSH consumer executes from a per-job closure the agent
// materializes; no canonical satisfied marker is visible to that runtime. Its
// declared producer need must therefore resolve into a structured
// ArtifactNeed carrying the exact attempt-scoped key, so the agent stages the
// published bytes into the runtime root before the command — the wj16867
// shape, which previously dispatched with the need silently dropped and
// failed on its first read of the missing input.
func TestSSHPinnedProducerNeedDispatchesStructuredArtifactNeed(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
	spec, key := recordNeedProducer(t, database, "")
	job := recordPinnedSSHNeedsConsumer(t, database, []string{spec})
	mockQueueSourceSync(t, "")

	var sent *opsqueue.CommandJob
	appendQueueCommandSSH = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
		sent = command.Job
		return nil
	}
	// Canonical shared-tree pre-staging is not part of pinned delivery, and a
	// failing canonical probe must not gate agent-side materialization.
	oldProbe := probeRemoteNeedsStateFunc
	t.Cleanup(func() { probeRemoteNeedsStateFunc = oldProbe })
	probeRemoteNeedsStateFunc = func(_ string, needs []pendingNeed, _ time.Duration) (map[needStateKey]remoteNeedState, error) {
		t.Errorf("pinned dispatch staged canonical needs %+v", needs)
		return nil, errors.New("canonical probe unavailable")
	}
	mockSSHFunc(t, func(string, string) (string, string, int) {
		return sshProducerNeedsRunnerStateJSON + "\n", "", 0
	})

	if err := applyQueueToRemote(database, job, time.Second); err != nil {
		t.Fatalf("dispatch with ready publication: %v", err)
	}
	if sent == nil {
		t.Fatal("pinned consumer was not appended")
	}
	if sent.SourceManifest == nil {
		t.Fatalf("pinned entry lost its source closure: %+v", sent)
	}
	want := []opsqueue.ArtifactNeed{{Spec: spec, Path: "outputs/result.bin", R2Key: key}}
	if !reflect.DeepEqual(sent.ArtifactNeeds, want) {
		t.Fatalf("pinned entry artifact needs = %+v, want %+v", sent.ArtifactNeeds, want)
	}
	if !reflect.DeepEqual(sent.Needs, []string{spec}) {
		t.Fatalf("pinned entry dropped the declared need: %+v", sent.Needs)
	}
	if adds := r2QueueAdds(t, store); len(adds) != 0 {
		t.Fatalf("SSH transport published to the R2 inbox: %+v", adds)
	}
}

// The pinned runtime cannot fall back to a shared-tree marker, so an
// unavailable producer publication must refuse dispatch exactly as it does
// for R2-pull hosts: nothing is appended and the job keeps waiting on the
// controller instead of executing without its input.
func TestSSHPinnedProducerDispatchWaitsForAttemptPublication(t *testing.T) {
	database, _, _ := setupR2QueueNeeds(t)
	loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
	spec, key, runID := recordNeedProducerWithoutPublication(t, database, "")
	job := recordPinnedSSHNeedsConsumer(t, database, []string{spec})
	mockQueueSourceSync(t, "")

	var sent *opsqueue.CommandJob
	appendQueueCommandSSH = func(_ string, command opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
		sent = command.Job
		return nil
	}
	oldProbe := probeRemoteNeedsStateFunc
	t.Cleanup(func() { probeRemoteNeedsStateFunc = oldProbe })
	probeRemoteNeedsStateFunc = func(_ string, needs []pendingNeed, _ time.Duration) (map[needStateKey]remoteNeedState, error) {
		return nil, errors.New("canonical probe unavailable")
	}
	mockSSHFunc(t, func(string, string) (string, string, int) {
		return sshProducerNeedsRunnerStateJSON + "\n", "", 0
	})

	err := applyQueueToRemote(database, job, time.Second)
	if err == nil || !strings.Contains(err.Error(), "publication unavailable") ||
		!strings.Contains(err.Error(), "outputs/result.bin") {
		t.Fatalf("want producer-specific unavailable-publication error, got %v", err)
	}
	if sent != nil {
		t.Fatalf("unpublished producer appended a pinned entry: %+v", sent)
	}

	publishNeedProducer(t, database, spec, key, runID)
	if err := applyQueueToRemote(database, job, time.Second); err != nil {
		t.Fatalf("dispatch after attempt publication: %v", err)
	}
	if sent == nil || len(sent.ArtifactNeeds) != 1 || sent.ArtifactNeeds[0].R2Key != key {
		t.Fatalf("published producer attempt did not dispatch exact key: %+v", sent)
	}
}

// collectPendingNeeds historically dropped inventory producers for every SSH
// consumer on the co-location assumption that the producer's runner writes
// the shared-tree marker. A source-isolated runtime never sees that marker,
// so a pinned SSH consumer must still receive the portable inventory-produced
// input as a structured need. The legacy shared-tree contract is unchanged.
func TestSSHPinnedConsumerKeepsInventoryProducerNeedPortable(t *testing.T) {
	database, _, _ := setupR2QueueNeeds(t)
	loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
	// Producer assigned to another inventory host: the marker lands there,
	// never on the consumer's host.
	spec, key := recordNeedProducer(t, database, "host-beta")
	job := recordPinnedSSHNeedsConsumer(t, database, []string{spec})

	needs, err := resolveR2QueueNeeds(database, job, defaultR2Client)
	if err != nil {
		t.Fatal(err)
	}
	want := []opsqueue.ArtifactNeed{{Spec: spec, Path: "outputs/result.bin", R2Key: key}}
	if !reflect.DeepEqual(needs, want) {
		t.Fatalf("pinned consumer resolved needs = %+v, want %+v", needs, want)
	}

	legacyID, err := db.RecordQueued(database, "host-alpha", "/tmp/consumer", "cat outputs/result.bin", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobNeeds(database, legacyID, []string{spec}); err != nil {
		t.Fatal(err)
	}
	legacy, err := db.GetJobByID(database, legacyID)
	if err != nil {
		t.Fatal(err)
	}
	pending, err := collectPendingNeeds(database, legacy, false)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("shared-tree consumer no longer relies on producer co-location: %+v", pending)
	}
}

func TestPinnedUnclassifiedSlurmConsumerRequiresCanonicalNeeds(t *testing.T) {
	database, _, _ := setupR2QueueNeeds(t)
	cfg := &config.Config{Hosts: map[string]config.HostConfig{
		"host-alpha": {Backend: db.BackendSlurm},
	}}
	loadQueueConfig = func() (*config.Config, error) { return cfg, nil }
	spec, _ := recordNeedProducer(t, database, "")
	job := recordPinnedSSHNeedsConsumer(t, database, []string{spec})
	if err := db.SetJobBackend(database, job.ID, ""); err != nil {
		t.Fatal(err)
	}
	job.Backend = ""
	probeErr := errors.New("canonical needs unavailable")
	oldProbe := probeRemoteNeedsStateFunc
	t.Cleanup(func() { probeRemoteNeedsStateFunc = oldProbe })
	probeRemoteNeedsStateFunc = func(string, []pendingNeed, time.Duration) (map[needStateKey]remoteNeedState, error) {
		return nil, probeErr
	}

	failed := stageArtifactNeedsForHost(database, "host-alpha", cfg.HostBackend("host-alpha"), []*db.Job{job}, time.Second, defaultR2Client, nil)
	if !errors.Is(failed[job.ID], probeErr) {
		t.Fatalf("Slurm consumer remained dispatchable without its canonical needs: %v", failed[job.ID])
	}
}

// A canonical staging failure blocks shared-tree consumers, not pinned
// queue-runner consumers whose needs are materialized inside their runtime.
func TestStageArtifactNeedsForHostSkipsSourceIsolatedJobs(t *testing.T) {
	database, _, _ := setupR2QueueNeeds(t)
	loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
	pinnedSpec, _ := recordNeedProducer(t, database, "")
	legacySpec, _ := recordNeedProducer(t, database, "")
	pinned := recordPinnedSSHNeedsConsumer(t, database, []string{pinnedSpec})
	legacyID, err := db.RecordQueued(database, "host-alpha", "/tmp/legacy", "cat outputs/result.bin", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobNeeds(database, legacyID, []string{legacySpec}); err != nil {
		t.Fatal(err)
	}
	legacy, err := db.GetJobByID(database, legacyID)
	if err != nil {
		t.Fatal(err)
	}

	oldProbe := probeRemoteNeedsStateFunc
	t.Cleanup(func() { probeRemoteNeedsStateFunc = oldProbe })
	probeErr := errors.New("canonical probe unavailable")
	probeRemoteNeedsStateFunc = func(_ string, _ []pendingNeed, _ time.Duration) (map[needStateKey]remoteNeedState, error) {
		return nil, probeErr
	}
	failed := stageArtifactNeedsForHost(database, "host-alpha", db.BackendQueueRunner, []*db.Job{pinned, legacy}, time.Second, defaultR2Client, nil)
	if _, blocked := failed[pinned.ID]; blocked {
		t.Fatalf("canonical probe failure gated the source-isolated job: %+v", failed)
	}
	if !errors.Is(failed[legacy.ID], probeErr) {
		t.Fatalf("shared-tree job lost its staging failure: %v", failed[legacy.ID])
	}
}

// A queue entry rebuilt outside admission (describe edit, deferred update,
// requeue) must re-resolve the structured needs admission accepted — also for
// pinned SSH jobs, whose runtime is agent-materialized, so a dropped need
// cannot be substituted by a shared-tree marker. Payload parity is covered by
// TestQueueEntryForJobRebuildsStagedInputs; this is the producer-need half.
func TestQueueEntryForJobKeepsProducerNeedsForPinnedSSHJob(t *testing.T) {
	database, _, _ := setupR2QueueNeeds(t)
	loadQueueConfig = func() (*config.Config, error) { return &config.Config{}, nil }
	spec, key := recordNeedProducer(t, database, "")
	job := recordPinnedSSHNeedsConsumer(t, database, []string{spec})

	entry, err := queueEntryForJob(database, job, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	want := []opsqueue.ArtifactNeed{{Spec: spec, Path: "outputs/result.bin", R2Key: key}}
	if !reflect.DeepEqual(entry.ArtifactNeeds, want) {
		t.Fatalf("rebuilt entry artifact needs = %+v, want %+v", entry.ArtifactNeeds, want)
	}
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "outputs"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "outputs", "result.bin"), []byte("published input"), 0o644); err != nil {
		t.Fatal(err)
	}
	run := func(staged string) ([]byte, error) {
		command := exec.Command("sh", "-c", entry.Command)
		command.Dir = dir
		command.Env = append(os.Environ(), "WEFT_ARTIFACT_NEEDS_STAGED="+staged)
		return command.CombinedOutput()
	}
	if output, err := run("0"); err == nil {
		t.Fatalf("unstaged consumer command executed: %q", output)
	}
	if output, err := run("1"); err != nil || string(output) != "published input" {
		t.Fatalf("staged consumer could not read the published input: output=%q error=%v", output, err)
	}
}

// An agent built before producer-artifact support advertises artifact-need-v1
// and handles named assets only. Dispatching a producer need to it passes the
// capability gate and then strands the job on the host, waiting for a marker
// nothing will write — the failure wb137 reported, moved one layer down. The
// version field is what separates the two runners; the capability string
// cannot.
func TestR2QueueProducerNeedsRequireVersion(t *testing.T) {
	for _, tc := range []struct {
		name       string
		version    int
		wantRefuse bool
	}{
		{"agent predating the version field", 0, true},
		{"agent advertising named assets only", opsqueue.ArtifactNeedVersionNamedAssets, true},
		{"redeployed agent", opsqueue.ArtifactNeedVersionProducerArtifacts, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database, store, publishState := setupR2QueueNeeds(t)
			publishState([]string{opsqueue.CapabilityArtifactNeedV1}, tc.version)
			spec, key := recordNeedProducer(t, database, "")
			r2resolve.ObjectExistsFunc = func(_ context.Context, _ r2resolve.Store, candidate string) (bool, error) {
				return candidate == key, nil
			}
			job := recordR2NeedsConsumer(t, database, []string{spec})
			err := AppendJobToQueue(database, job, time.Second)
			adds := r2QueueAdds(t, store)
			if tc.wantRefuse {
				if err == nil || !opsqueue.IsMissingRunnerCapabilityBlock(err.Error()) {
					t.Fatalf("stale runner (version %d): want capability refusal, got %v", tc.version, err)
				}
				if len(adds) != 0 {
					t.Fatalf("stale runner received a producer need it cannot satisfy: %+v", adds)
				}
				return
			}
			if err != nil {
				t.Fatalf("capable runner refused: %v", err)
			}
			if len(adds) != 1 {
				t.Fatalf("capable runner got %d queue adds, want 1", len(adds))
			}
		})
	}
}

// Named assets must keep dispatching to agents that have not been redeployed;
// the version gate applies to the shape they cannot handle, not to all needs.
func TestR2QueueNamedAssetsUnaffectedByVersion(t *testing.T) {
	database, store, publishState := setupR2QueueNeeds(t)
	publishState([]string{opsqueue.CapabilityArtifactNeedV1}, opsqueue.ArtifactNeedVersionNamedAssets)
	if err := db.UpsertNamedAsset(database, db.NamedAsset{Name: "trace", ContentHash: "hash", ContentType: "file", TargetPath: "data/trace"}); err != nil {
		t.Fatal(err)
	}
	job := recordR2NeedsConsumer(t, database, []string{"asset:trace"})
	if err := AppendJobToQueue(database, job, time.Second); err != nil {
		t.Fatalf("named asset refused on a v1 runner: %v", err)
	}
	if adds := r2QueueAdds(t, store); len(adds) != 1 {
		t.Fatalf("got %d queue adds, want 1", len(adds))
	}
}

func TestR2QueueProducerDirectoryExpandsOnlyReadyAuthoritativeAttempt(t *testing.T) {
	for _, tc := range []struct {
		name, readiness, pathPrefix string
	}{
		{name: "ready", readiness: db.PublicationStateReady},
		{name: "pending", readiness: db.PublicationStatePending},
		{name: "failed", readiness: db.PublicationStateFailed},
		{name: "leading slash", readiness: db.PublicationStateReady, pathPrefix: "/"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database, store, _ := setupR2QueueNeeds(t)
			fileSpec, _, runID := recordNeedProducerWithoutPublication(t, database, "")
			var producerID int64
			if _, err := fmt.Sscanf(fileSpec, "outputs/result.bin:%d", &producerID); err != nil {
				t.Fatal(err)
			}
			const directory = "outputs/model"
			spec := fmt.Sprintf("%s%s:%d", tc.pathPrefix, directory, producerID)
			key := r2keys.JobAttemptOutputsPrefix(producerID, runID) + directory
			now := time.Now().Unix()
			if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
				AttemptID: runID, JobID: producerID, Sequence: 1, ObservedAt: now,
				ExecutionState:         db.PublicationExecutionComplete,
				RequiredArtifactsState: db.PublicationStatePending, DrainState: db.PublicationStatePending,
				Artifacts: []db.AttemptPublicationArtifact{{Name: "model", Path: directory, State: tc.readiness, PayloadKey: key}},
			}); err != nil {
				t.Fatal(err)
			}
			store.objects[key+"/weights.bin"] = []byte("weights")
			store.objects[key+"/nested/config.json"] = []byte("{}")
			store.objects[key+"-backup/leak"] = []byte("sibling")
			store.objects[r2keys.JobAttemptOutputsPrefix(producerID, runID+1)+directory+"/other"] = []byte("wrong attempt")
			job := recordR2NeedsConsumer(t, database, []string{spec})
			err := AppendJobToQueue(database, job, time.Second)
			adds := r2QueueAdds(t, store)
			if tc.readiness != db.PublicationStateReady {
				if err == nil || len(adds) != 0 {
					t.Fatalf("unready directory dispatched: %+v, %v", adds, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			want := []opsqueue.ArtifactNeed{
				{Spec: spec, Path: directory + "/nested/config.json", R2Key: key + "/nested/config.json"},
				{Spec: spec, Path: directory + "/weights.bin", R2Key: key + "/weights.bin"},
			}
			if len(adds) != 1 || !reflect.DeepEqual(adds[0].ArtifactNeeds, want) {
				t.Fatalf("directory queue needs = %+v, want %+v", adds, want)
			}
		})
	}
}

func TestR2QueueProducerReadyPublicationWithoutBytesRefusesDispatch(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	spec, key := recordNeedProducer(t, database, "")
	delete(store.objects, key)
	job := recordR2NeedsConsumer(t, database, []string{spec})
	err := AppendJobToQueue(database, job, time.Second)
	if !errors.Is(err, r2resolve.ErrArtifactMissing) || len(r2QueueAdds(t, store)) != 0 {
		t.Fatalf("ready publication without bytes dispatched: %v", err)
	}
}

func TestR2QueueUndeclaredDirectoryWaitsForDrainAndRefreshes(t *testing.T) {
	for _, partial := range []bool{false, true} {
		t.Run(fmt.Sprintf("partial=%t", partial), func(t *testing.T) {
			database, store, _ := setupR2QueueNeeds(t)
			fileSpec, _, runID := recordNeedProducerWithoutPublication(t, database, "")
			var producerID int64
			if _, err := fmt.Sscanf(fileSpec, "outputs/result.bin:%d", &producerID); err != nil {
				t.Fatal(err)
			}
			const directory = "outputs/model"
			spec := fmt.Sprintf("%s:%d", directory, producerID)
			key := r2keys.JobAttemptOutputsPrefix(producerID, runID) + directory
			if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
				AttemptID: runID, JobID: producerID, Sequence: 1, ObservedAt: time.Now().Unix(),
				ExecutionState:         db.PublicationExecutionComplete,
				RequiredArtifactsState: db.PublicationStateReady,
				DrainState:             db.PublicationStatePending,
			}); err != nil {
				t.Fatal(err)
			}
			if partial {
				store.objects[key+"/weights.bin"] = []byte("weights")
			}
			job := recordR2NeedsConsumer(t, database, []string{spec})
			err := AppendJobToQueue(database, job, time.Second)
			if err == nil || errors.Is(err, r2resolve.ErrArtifactMissing) || len(r2QueueAdds(t, store)) != 0 {
				t.Fatalf("pending drain admitted partial data or reported confirmed absence: %v", err)
			}

			stubAttemptPublicationReport(t, producerID, runID, []byte(
				`{"sequence":2,"observed_at_unix":1700000000,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"}}`,
			))
			store.objects[key+"/weights.bin"] = []byte("weights")
			store.objects[key+"/nested/config.json"] = []byte("{}")
			if err := AppendJobToQueue(database, job, time.Second); err != nil {
				t.Fatalf("ready drain did not release the dependency: %v", err)
			}
			adds := r2QueueAdds(t, store)
			want := []opsqueue.ArtifactNeed{
				{Spec: spec, Path: directory + "/nested/config.json", R2Key: key + "/nested/config.json"},
				{Spec: spec, Path: directory + "/weights.bin", R2Key: key + "/weights.bin"},
			}
			if len(adds) != 1 || !reflect.DeepEqual(adds[0].ArtifactNeeds, want) {
				t.Fatalf("drained directory queue needs = %+v, want %+v", adds, want)
			}
		})
	}
}

func TestR2QueueCompletedProducerSnapshotCannotAuthorizeDispatch(t *testing.T) {
	for _, drain := range []string{db.PublicationStateFailed, db.PublicationStatePending, db.PublicationStateUnknown} {
		t.Run(drain, func(t *testing.T) {
			database, store, _ := setupR2QueueNeeds(t)
			spec, key, runID := recordNeedProducerWithoutPublication(t, database, "")
			var producerID int64
			if _, err := fmt.Sscanf(spec, "outputs/result.bin:%d", &producerID); err != nil {
				t.Fatal(err)
			}
			if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
				AttemptID: runID, JobID: producerID, Sequence: 1, ObservedAt: 1,
				ExecutionState:         db.PublicationExecutionComplete,
				RequiredArtifactsState: db.PublicationStateFailed, DrainState: drain,
				Artifacts: []db.AttemptPublicationArtifact{{Name: "unrelated", Path: "outputs/other", State: db.PublicationStateFailed}},
			}); err != nil {
				t.Fatal(err)
			}
			stubAttemptPublicationReport(t, producerID, runID, []byte(fmt.Sprintf(
				`{"sequence":1,"observed_at_unix":1,"facets":{"execution_state":"complete","required_artifacts_state":"failed","drain_state":%q}}`, drain)))
			store.objects[key] = []byte("periodic mid-run snapshot")
			job := recordR2NeedsConsumer(t, database, []string{spec})
			err := AppendJobToQueue(database, job, time.Second)
			if err == nil || errors.Is(err, r2resolve.ErrArtifactMissing) || len(r2QueueAdds(t, store)) != 0 {
				t.Fatalf("periodic snapshot bypassed final-publication dispatch fence: %v", err)
			}
		})
	}
}
