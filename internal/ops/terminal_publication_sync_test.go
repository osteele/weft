package ops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/telemetryarchive"
)

func TestTerminalInventoryPublicationDoesNotDependOnRunnerState(t *testing.T) {
	for _, disableHostTelemetry := range []bool{false, true} {
		t.Run(fmt.Sprintf("no-host-telemetry=%v", disableHostTelemetry), func(t *testing.T) {
			database := db.SetupTestDB(t)
			id, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "finished producer")
			if err != nil {
				t.Fatal(err)
			}
			if disableHostTelemetry {
				if err := db.SetJobTags(database, id, []string{"no-host-telemetry"}); err != nil {
					t.Fatal(err)
				}
			}
			ended := time.Now().Add(-time.Minute).Unix()
			if err := db.RecordCompletionByID(database, id, 0, ended); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if job.Status != db.StatusCompleted || job.LatestRunID == nil {
				t.Fatalf("fixture is not a finished inventory attempt: %+v", job)
			}
			runID := *job.LatestRunID
			before, err := db.ListAttempts(database, id)
			if err != nil {
				t.Fatal(err)
			}
			var unavailable atomic.Bool
			body := fmt.Appendf(nil, `{"sequence":3,"observed_at_unix":%d,"facets":{"execution_state":"complete","execution_completed_at_unix":%d,"required_artifacts_state":"ready","drain_state":"ready"}}`, ended+10, ended)
			path := "/test-bucket/" + r2keys.JobAttemptPublicationReport(id, runID)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, request *http.Request) {
				if request.Method != http.MethodGet || request.URL.Path != path {
					t.Errorf("terminal publication attempted unrelated remote operation: %s %s", request.Method, request.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				if unavailable.Load() {
					w.Header().Set("Content-Type", "application/xml")
					w.WriteHeader(http.StatusNotFound)
					_, _ = fmt.Fprint(w, `<Error><Code>NoSuchKey</Code><Message>not observed</Message></Error>`)
					return
				}
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set("Content-Length", fmt.Sprint(len(body)))
				_, _ = w.Write(body)
			}))
			t.Cleanup(server.Close)
			client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "test", SecretAccessKey: "test"})
			if err != nil {
				t.Fatal(err)
			}
			originalLoad, originalStore := loadQueueConfig, newInventoryQueueStore
			t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = originalLoad, originalStore })
			loadQueueConfig = func() (*config.Config, error) {
				return &config.Config{Hosts: map[string]config.HostConfig{"host-alpha": {QueueTransport: queueTransportR2Pull}}}, nil
			}
			newInventoryQueueStore = func() (inventoryQueueStore, error) { return client, nil }
			opts := SyncOptions{Timeout: 5 * time.Second, SkipSamples: true}
			result, err := SyncJob(database, job, opts)
			if err != nil {
				t.Fatal(err)
			}
			if !result.Updated || result.HostContacted {
				t.Fatalf("publication should advance without claiming live host contact: %+v", result)
			}
			state, err := db.GetAttemptPublicationState(database, runID)
			if err != nil {
				t.Fatal(err)
			}
			if state == nil || state.Sequence != 3 || state.RequiredArtifactsState != db.PublicationStateReady || state.DrainState != db.PublicationStateReady {
				t.Fatalf("finished producer publication did not settle: %+v", state)
			}
			unavailable.Store(true)
			if _, err := SyncJob(database, job, opts); err == nil {
				t.Fatal("missing later observation was silently treated as successful refresh")
			}
			afterState, err := db.GetAttemptPublicationState(database, runID)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(state, afterState) {
				t.Fatalf("failed observation rewrote the established producer report: before=%+v after=%+v", state, afterState)
			}
			after, err := db.ListAttempts(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(before, after) {
				t.Fatalf("publication observation changed physical attempt history: before=%+v after=%+v", before, after)
			}
			current, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if current.Status != job.Status || current.StartTime != job.StartTime || !reflect.DeepEqual(current.EndTime, job.EndTime) || !reflect.DeepEqual(current.ExitCode, job.ExitCode) || !reflect.DeepEqual(current.Metadata, job.Metadata) {
				t.Fatal("publication observation changed execution outcome or source metadata")
			}
		})
	}
}

func TestCanceledTerminalPublicationReadDoesNotIngest(t *testing.T) {
	database := db.SetupTestDB(t)
	id, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "canceled observation")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	getter := mapObjectGetter{r2keys.JobAttemptPublicationReport(id, *job.LatestRunID): []byte(`{"sequence":3,"observed_at_unix":1700000000,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"}}`)}
	if _, err := readInventoryPublicationReport(ctx, getter, database, job); err == nil {
		t.Fatal("canceled observation ingested a producer report")
	}
	state, err := db.GetAttemptPublicationState(database, *job.LatestRunID)
	if err != nil {
		t.Fatal(err)
	}
	if state != nil && state.Sequence != 0 {
		t.Fatalf("canceled observation created publication state: %+v", state)
	}
}

// terminalInventoryStore is the inventory R2 view of one finished attempt.
// Absent objects read as NoSuchKey; failures inject other read errors. The
// terminal observation never writes the runner's queue.
type terminalInventoryStore struct {
	t        *testing.T
	objects  missingHostObjectGetter
	failures map[string]error
	mu       sync.Mutex
	reads    []string
}

func (s *terminalInventoryStore) GetObject(ctx context.Context, key string) ([]byte, error) {
	s.mu.Lock()
	s.reads = append(s.reads, key)
	s.mu.Unlock()
	if err, ok := s.failures[key]; ok {
		return nil, err
	}
	return s.objects.GetObject(ctx, key)
}

func (s *terminalInventoryStore) PutObject(context.Context, string, io.Reader, string) error {
	s.t.Error("terminal inventory observation wrote to the runner queue store")
	return errors.New("unexpected queue write")
}

func (s *terminalInventoryStore) readsUnder(prefix string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	var keys []string
	for _, key := range s.reads {
		if strings.HasPrefix(key, prefix) {
			keys = append(keys, key)
		}
	}
	return keys
}

type terminalInventoryFixture struct {
	database  *sql.DB
	job       *db.Job
	jobID     int64
	runID     int64
	store     *terminalInventoryStore
	telemetry *telemetryarchive.MemoryStore
}

// newTerminalInventoryFixture records a real finished private attempt on an
// R2-pull inventory host whose results bundle carries complete telemetry and
// the runner completion record for exactly that attempt. No publication
// report is published.
func newTerminalInventoryFixture(t *testing.T, tags []string) terminalInventoryFixture {
	t.Helper()
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, runID, _ := inventoryAttempt(t, database, time.Now())
	if len(tags) > 0 {
		if err := db.SetJobTags(database, jobID, tags); err != nil {
			t.Fatal(err)
		}
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if !db.IsTerminalStatus(job.Status) || job.LatestRunID == nil || *job.LatestRunID != runID {
		t.Fatalf("fixture is not a finished exact attempt: %+v", job)
	}
	store := &terminalInventoryStore{t: t, objects: inventoryBundle(jobID, runID), failures: map[string]error{}}
	originalLoad, originalStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = originalLoad, originalStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{"studio": {QueueTransport: queueTransportR2Pull}}}, nil
	}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	telemetry := telemetryarchive.NewMemoryStore()
	useTelemetryStore(t, telemetry)
	return terminalInventoryFixture{database: database, job: job, jobID: jobID, runID: runID, store: store, telemetry: telemetry}
}

// assertCompleteStreamsArchived checks the consumer-visible custody of the
// attempt's timeseries and rich streams: durable receipts whose archived
// bytes are the producer's streams from the exact attempt's bundle.
func (f terminalInventoryFixture) assertCompleteStreamsArchived(t *testing.T) {
	t.Helper()
	for kind, want := range map[string]string{db.TimeseriesRawKind: inventoryTimeseries, db.TelemetryRawKind: inventoryRich} {
		receipt, err := db.GetRawTelemetryObject(f.database, f.runID, kind)
		if err != nil || receipt == nil || !receipt.Durable() {
			t.Fatalf("%s custody after terminal observation = %+v, %v", kind, receipt, err)
		}
		if archived, ok := f.telemetry.Object(receipt.R2Key); !ok || string(archived) != want {
			t.Fatalf("%s archive at %s = %q", kind, receipt.R2Key, archived)
		}
	}
	summary, err := db.GetTimeseriesSummaryByRun(f.database, f.runID)
	if err != nil || summary == nil || summary.SampleCount != 2 {
		t.Fatalf("timeseries summary after terminal observation = %+v, %v", summary, err)
	}
}

// assertNoTelemetryObserved checks that nothing was read, imported or
// published for the attempt's telemetry.
func (f terminalInventoryFixture) assertNoTelemetryObserved(t *testing.T) {
	t.Helper()
	if reads := f.store.readsUnder(r2keys.JobAttemptResultsPrefix(f.jobID, f.runID)); len(reads) != 0 {
		t.Fatalf("ineligible job read its results bundle: %v", reads)
	}
	if reads := f.store.readsUnder(r2keys.JobAttemptLiveHostTelemetry(f.jobID, f.runID)); len(reads) != 0 {
		t.Fatalf("ineligible job read live host telemetry: %v", reads)
	}
	if f.telemetry.Puts != 0 {
		t.Fatalf("ineligible job published %d telemetry objects", f.telemetry.Puts)
	}
	for _, kind := range []string{db.TimeseriesRawKind, db.TelemetryRawKind, db.HostTelemetryRawKind} {
		if receipt, err := db.GetRawTelemetryObject(f.database, f.runID, kind); err != nil || receipt != nil {
			t.Fatalf("ineligible job acquired %s custody: %+v, %v", kind, receipt, err)
		}
	}
	if rows, err := db.GetTimeseriesByRun(f.database, f.runID); err != nil || len(rows) != 0 {
		t.Fatalf("ineligible job imported timeseries rows: %v, %v", rows, err)
	}
	if rows, err := db.GetHostTelemetryByRun(f.database, f.runID); err != nil || len(rows) != 0 {
		t.Fatalf("ineligible job imported host rows: %v, %v", rows, err)
	}
}

// Publication readiness and raw telemetry are independent evidence about a
// finished attempt. A tagged job whose publication report is missing, empty or
// unreadable still has its complete telemetry archived, and the publication
// failure is returned rather than becoming an empty successful refresh.
func TestTerminalInventoryTelemetryDoesNotDependOnPublicationReport(t *testing.T) {
	transport := errors.New("simulated publication transport failure")
	for _, tc := range []struct {
		name    string
		publish func(f terminalInventoryFixture, key string)
		isCause func(error) bool
	}{
		{
			name:    "missing report",
			publish: func(terminalInventoryFixture, string) {},
			isCause: r2.IsNotFound,
		},
		{
			name: "empty report",
			publish: func(f terminalInventoryFixture, key string) {
				f.store.objects.mapObjectGetter[key] = []byte{}
			},
			isCause: func(err error) bool { return err != nil },
		},
		{
			name: "unreadable report",
			publish: func(f terminalInventoryFixture, key string) {
				f.store.failures[key] = transport
			},
			isCause: func(err error) bool { return errors.Is(err, transport) },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTerminalInventoryFixture(t, []string{db.TagBenchmark})
			reportKey := r2keys.JobAttemptPublicationReport(f.jobID, f.runID)
			tc.publish(f, reportKey)
			before, err := db.ListAttempts(f.database, f.jobID)
			if err != nil {
				t.Fatal(err)
			}

			result, err := SyncJob(f.database, f.job, SyncOptions{Timeout: 5 * time.Second, SkipSamples: true})
			if err == nil {
				t.Fatalf("failed publication observation reported success: %+v", result)
			}
			if !tc.isCause(err) {
				t.Fatalf("publication error = %v, want the publication read failure", err)
			}
			if result.Updated || result.HostContacted {
				t.Fatalf("failed publication observation claimed progress: %+v", result)
			}
			if state, err := db.GetAttemptPublicationState(f.database, f.runID); err != nil || state != nil && state.Sequence != 0 {
				t.Fatalf("failed publication observation fabricated readiness: %+v, %v", state, err)
			}
			f.assertCompleteStreamsArchived(t)

			after, err := db.ListAttempts(f.database, f.jobID)
			if err != nil {
				t.Fatal(err)
			}
			// The refresh under test attaches the attempt's telemetry summary
			// (and may attach runtime evidence); everything else in the attempt's
			// history must be unchanged.
			if len(after) != 1 || after[0].Metadata == nil || after[0].Metadata.Telemetry == nil {
				t.Fatalf("telemetry refresh did not record the attempt's telemetry summary: %+v", after)
			}
			if !reflect.DeepEqual(attemptHistoryWithoutEvidence(before), attemptHistoryWithoutEvidence(after)) {
				t.Fatalf("terminal observation changed physical attempt history: before=%+v after=%+v", before, after)
			}
			current, err := db.GetJobByID(f.database, f.jobID)
			if err != nil {
				t.Fatal(err)
			}
			if current.Status != f.job.Status || !reflect.DeepEqual(current.ExitCode, f.job.ExitCode) || !reflect.DeepEqual(current.EndTime, f.job.EndTime) {
				t.Fatalf("terminal observation changed execution outcome: before=%+v after=%+v", f.job, current)
			}

			// The report becomes readable later and is ingested on its own,
			// unaffected by the telemetry that was already archived.
			delete(f.store.failures, reportKey)
			f.store.objects.mapObjectGetter[reportKey] = []byte(`{"sequence":3,"observed_at_unix":1700000000,"facets":{"execution_state":"complete","required_artifacts_state":"ready","drain_state":"ready"}}`)
			result, err = SyncJob(f.database, f.job, SyncOptions{Timeout: 5 * time.Second, SkipSamples: true})
			if err != nil || !result.Updated {
				t.Fatalf("later readable publication = %+v, %v", result, err)
			}
			if state, err := db.GetAttemptPublicationState(f.database, f.runID); err != nil || state == nil || state.Sequence != 3 || state.DrainState != db.PublicationStateReady {
				t.Fatalf("later publication state = %+v, %v", state, err)
			}
			f.assertCompleteStreamsArchived(t)
		})
	}
}

// The existing telemetry eligibility rules hold whether or not the
// publication report is readable: a display refresh (SkipSamples) only
// refreshes benchmark or host-telemetry jobs, no-host-telemetry overrides
// either, and a full sync refreshes every finished attempt.
func TestTerminalInventoryTelemetryEligibilityWithoutPublicationReport(t *testing.T) {
	for _, tc := range []struct {
		name        string
		tags        []string
		skipSamples bool
		eligible    bool
	}{
		{"benchmark display refresh", []string{db.TagBenchmark}, true, true},
		{"host-telemetry display refresh", []string{"host-telemetry"}, true, true},
		{"no-host-telemetry overrides benchmark", []string{db.TagBenchmark, "no-host-telemetry"}, true, false},
		{"no-host-telemetry overrides host-telemetry", []string{"host-telemetry", "no-host-telemetry"}, true, false},
		{"untagged display refresh", nil, true, false},
		{"untagged full sync", nil, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTerminalInventoryFixture(t, tc.tags)
			_, err := SyncJob(f.database, f.job, SyncOptions{Timeout: 5 * time.Second, SkipSamples: tc.skipSamples})
			if !r2.IsNotFound(err) {
				t.Fatalf("missing publication error = %v, want not found", err)
			}
			if tc.eligible {
				f.assertCompleteStreamsArchived(t)
			} else {
				f.assertNoTelemetryObserved(t)
			}
		})
	}
}

// A snapshot that names no attempt cannot bind publication or telemetry to
// one. The observation reports that honestly, without a panic, without
// touching R2, and without attributing the real attempt's bundle to it.
func TestTerminalInventoryObservationWithoutAttemptIdentity(t *testing.T) {
	for _, tc := range []struct {
		name  string
		runID *int64
	}{
		{"nil attempt", nil},
		{"zero attempt", new(int64)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newTerminalInventoryFixture(t, []string{db.TagBenchmark, "host-telemetry"})
			snapshot := *f.job
			snapshot.LatestRunID = tc.runID
			var (
				result SyncResult
				err    error
			)
			func() {
				defer func() {
					if recovered := recover(); recovered != nil {
						t.Fatalf("observation without attempt identity panicked: %v", recovered)
					}
				}()
				result, err = SyncJob(f.database, &snapshot, SyncOptions{Timeout: 5 * time.Second})
			}()
			if err == nil || result.Updated {
				t.Fatalf("observation without attempt identity = %+v, %v; want an error and no update", result, err)
			}
			f.store.mu.Lock()
			reads := slices.Clone(f.store.reads)
			f.store.mu.Unlock()
			if len(reads) != 0 {
				t.Fatalf("observation without attempt identity read R2: %v", reads)
			}
			f.assertNoTelemetryObserved(t)
			if state, err := db.GetAttemptPublicationState(f.database, f.runID); err != nil || state != nil && state.Sequence != 0 {
				t.Fatalf("observation without attempt identity created publication state: %+v, %v", state, err)
			}
		})
	}
}

func attemptHistoryWithoutEvidence(attempts []db.JobAttempt) []db.JobAttempt {
	out := make([]db.JobAttempt, len(attempts))
	for i, attempt := range attempts {
		if attempt.Metadata != nil {
			meta := *attempt.Metadata
			meta.Runtime = nil
			meta.Telemetry = nil
			if reflect.DeepEqual(meta, db.JobMetadata{}) {
				attempt.Metadata = nil
			} else {
				attempt.Metadata = &meta
			}
		}
		out[i] = attempt
	}
	return out
}
