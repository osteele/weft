package telemetryarchive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/timeseriescache"
)

// isolateClientRoots gives the test fresh, empty client data and cache roots.
func isolateClientRoots(t *testing.T) (dataRoot, cacheRoot string) {
	t.Helper()
	dataRoot, cacheRoot = t.TempDir(), t.TempDir()
	t.Setenv("XDG_DATA_HOME", dataRoot)
	t.Setenv("XDG_CACHE_HOME", cacheRoot)
	t.Setenv("HOME", cacheRoot)
	return dataRoot, cacheRoot
}

func runningAttempt(t *testing.T, database *sql.DB) (int64, int64) {
	t.Helper()
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "work", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job run: %+v %v", job, err)
	}
	return jobID, *job.LatestRunID
}

func digestOf(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

// rawBytes reads a raw object's verified stream for assertions and rewinds
// the descriptor, so the object stays usable afterwards. Tests may read small
// fixtures into memory; production paths may not.
func rawBytes(t *testing.T, got *RawObject) []byte {
	t.Helper()
	if got == nil || got.File == nil {
		t.Fatalf("raw object exposes no file: %+v", got)
	}
	data, err := io.ReadAll(got.File)
	if err != nil {
		t.Fatalf("read raw object: %v", err)
	}
	if _, err := got.File.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("rewind raw object: %v", err)
	}
	return data
}

// staticObject serves one body for every key, so receipts can be tested
// against truncated, oversized and mismatching remote objects.
type staticObject struct {
	data   io.Reader
	served *int64
	closed *int
}

func (s staticObject) GetObjectReader(context.Context, string) (io.ReadCloser, error) {
	return readCountingBody{Reader: s.data, served: s.served, closed: s.closed}, nil
}

// readCountingBody counts served bytes and closes, so a test can prove that a
// refusal happens before the whole body is read and that the network body is
// closed on every outcome.
type readCountingBody struct {
	io.Reader
	served *int64
	closed *int
}

func (b readCountingBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if b.served != nil {
		*b.served += int64(n)
	}
	return n, err
}

func (b readCountingBody) Close() error {
	if b.closed != nil {
		*b.closed++
	}
	return nil
}

// emptySpoolRoot redirects spool files into a fresh directory the test can
// prove empty after cleanup paths run.
func emptySpoolRoot(t *testing.T) string {
	t.Helper()
	tmpRoot := t.TempDir()
	t.Setenv("TMPDIR", tmpRoot)
	return tmpRoot
}

func spoolRootEmpty(t *testing.T, tmpRoot string) {
	t.Helper()
	entries, err := os.ReadDir(tmpRoot)
	if err != nil {
		t.Fatalf("read spool root: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("spool files survived cleanup: %v", entries)
	}
}

func richStream(t *testing.T, raw []byte) *RichStream {
	t.Helper()
	stream, err := DecodeRich(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

func timeseriesStream(t *testing.T, raw []byte) *TimeseriesStream {
	t.Helper()
	stream, err := DecodeTimeseries(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

func hostStream(t *testing.T, raw []byte) *HostStream {
	t.Helper()
	stream, err := DecodeHost(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

// observeExit records the exact attempt's process exit, as a status file or
// runner completion record would.
func observeExit(t *testing.T, database *sql.DB, runID int64) {
	t.Helper()
	if _, err := database.Exec(`UPDATE job_attempts SET exit_code = 0 WHERE id = ?`, runID); err != nil {
		t.Fatal(err)
	}
}

// insertLegacyLocalObject reproduces a pre-R2 archive row: a local blob as
// the sole copy and an empty R2 key.
func insertLegacyLocalObject(t *testing.T, database *sql.DB, jobID, runID int64, kind string, raw []byte) string {
	t.Helper()
	stored, size, digest, err := artifacts.CaptureSystemBlob(kind, raw)
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Unix()
	if _, err := database.Exec(`INSERT INTO job_timeseries_raw_objects
		(job_id, attempt_id, kind, r2_key, stored_path, size_bytes, sha256, etag, schema_version, confirmed_at, created_at)
		VALUES (?, ?, ?, '', ?, ?, ?, NULL, 1, ?, ?)`, jobID, runID, kind, stored, size, digest, now, now); err != nil {
		t.Fatal(err)
	}
	return stored
}

func richFixture(t *testing.T, database *sql.DB) (int64, int64, []byte) {
	t.Helper()
	jobID, runID := runningAttempt(t, database)
	samples := []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}, {Ts: 11, ElapsedS: 2, ProcRSSKB: 43}}
	if err := db.InsertTelemetrySamples(database, jobID, samples); err != nil {
		t.Fatal(err)
	}
	raw := []byte("{\"ts\":10,\"elapsed_s\":1,\"proc_rss_kb\":42}\n{\"ts\":11,\"elapsed_s\":2,\"proc_rss_kb\":43}\n")
	return jobID, runID, raw
}

func TestPublishRichBindsReceiptBeforePruningRows(t *testing.T) {
	dataRoot, _ := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()

	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatalf("publish: %v", err)
	}
	key := r2keys.JobAttemptRawTelemetry(jobID, runID)
	if remote, ok := store.Object(key); !ok || !bytes.Equal(remote, raw) {
		t.Fatalf("R2 object at %s = %q, %v", key, remote, ok)
	}
	obj, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || obj == nil || !obj.Durable() || obj.R2Key != key || obj.SHA256 != digestOf(raw) ||
		obj.SizeBytes != int64(len(raw)) || obj.StoredPath != "" || obj.JobID != jobID {
		t.Fatalf("receipt = %+v, %v", obj, err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("rows after durable receipt = %v, %v", rows, err)
	}
	if got, err := db.GetRichTelemetryRollup(database, runID); err != nil || got == nil || got.SampleCount != 2 {
		t.Fatalf("rollup = %+v, %v", got, err)
	}
	if entries, err := os.ReadDir(filepath.Join(dataRoot, "weft")); err == nil && len(entries) > 0 {
		t.Fatalf("publication wrote a client data copy: %v", entries)
	}
}

func TestPublishFailuresLeaveRowsPendingWithoutReceipt(t *testing.T) {
	for name, configure := range map[string]func(*MemoryStore){
		"transport failure":   func(s *MemoryStore) { s.PutErr = ErrSimulatedTransport },
		"unreadable state":    func(s *MemoryStore) { s.HeadErr = ErrSimulatedTransport },
		"corrupted transfer":  func(s *MemoryStore) { s.CorruptOnPut = true },
		"unknown put outcome": func(s *MemoryStore) { s.PutErrAfterStore = ErrSimulatedTransport },
	} {
		t.Run(name, func(t *testing.T) {
			isolateClientRoots(t)
			database := db.SetupTestDB(t)
			jobID, runID, raw := richFixture(t, database)
			store := NewMemoryStore()
			configure(store)

			err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw))
			if !errors.Is(err, ErrPublicationUnverified) {
				t.Fatalf("publish error = %v, want unverified publication", err)
			}
			if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 2 {
				t.Fatalf("last relational copy after failed publication = %v, %v", rows, err)
			}
			if obj, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind); err != nil || obj != nil {
				t.Fatalf("receipt recorded without verified publication: %+v, %v", obj, err)
			}
		})
	}
}

func TestPublishResumesAfterUnknownOutcomeWithoutDuplicateUpload(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	store.PutErrAfterStore = ErrSimulatedTransport
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err == nil {
		t.Fatal("unknown outcome reported success")
	}
	store.PutErrAfterStore = nil
	puts := store.Puts
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatalf("resume after unknown outcome: %v", err)
	}
	if store.Puts != puts {
		t.Fatalf("resume re-uploaded verified bytes: %d puts, want %d", store.Puts, puts)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("rows after resumed publication = %v, %v", rows, err)
	}
}

func TestPublishNeverOverwritesDifferentRemoteBytes(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	key := r2keys.JobAttemptRawTelemetry(jobID, runID)
	other := []byte("{\"ts\":99,\"elapsed_s\":9,\"proc_rss_kb\":1}\n")
	store.Seed(key, other, "")

	err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw))
	if !errors.Is(err, ErrRemoteConflict) {
		t.Fatalf("publish over different bytes = %v, want conflict", err)
	}
	if remote, _ := store.Object(key); !bytes.Equal(remote, other) {
		t.Fatalf("existing remote object was replaced: %q", remote)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("rows after conflict = %v, %v", rows, err)
	}
}

func TestPublishAcceptsExistingIdenticalObjectFromAnotherPartLayout(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	// An ETag from an unknown multipart layout cannot be derived locally, so
	// identity is proven by streaming the existing bytes.
	store.Seed(r2keys.JobAttemptRawTelemetry(jobID, runID), raw, `"0123456789abcdef0123456789abcdef-3"`)
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatalf("publish onto identical existing object: %v", err)
	}
	if store.Puts != 0 || store.Gets != 1 {
		t.Fatalf("puts=%d gets=%d, want no upload and one verifying read", store.Puts, store.Gets)
	}
}

func TestFinalizeRejectsReceiptForAnotherAttempt(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	otherJob, otherRun := runningAttempt(t, database)
	store := NewMemoryStore()
	receipt, err := Publish(context.Background(), store, otherJob, otherRun, db.TelemetryRawKind, bytes.NewReader(raw), Expectation{})
	if err != nil {
		t.Fatal(err)
	}
	if err := FinalizeRich(context.Background(), database, jobID, runID, richStream(t, raw), receipt); !errors.Is(err, db.ErrRawTelemetryIdentityConflict) {
		t.Fatalf("finalize with another attempt's receipt = %v", err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("rows after rejected receipt = %v, %v", rows, err)
	}
}

func TestFinalizeRejectsReceiptForOtherBytes(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	receipt, err := Publish(context.Background(), store, jobID, runID, db.TelemetryRawKind, bytes.NewReader(raw), Expectation{})
	if err != nil {
		t.Fatal(err)
	}
	altered := append([]byte(nil), raw...)
	altered = append(altered, []byte("{\"ts\":12,\"elapsed_s\":3,\"proc_rss_kb\":44}\n")...)
	if err := FinalizeRich(context.Background(), database, jobID, runID, richStream(t, altered), receipt); !errors.Is(err, db.ErrRawTelemetryIdentityConflict) {
		t.Fatalf("finalize with a digest-mismatched receipt = %v", err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("rows after digest mismatch = %v, %v", rows, err)
	}
}

// A complete stream with a malformed or truncated record is refused as a
// whole, so no summary of the records that happened to parse can be bound to
// the stream's bytes.
func TestDecodeRefusesMalformedAndTruncatedCompleteStreams(t *testing.T) {
	good := "{\"ts\":10,\"elapsed_s\":1,\"proc_rss_kb\":42}\n"
	for name, raw := range map[string]string{
		"malformed record":              good + "{not-json}\n" + good,
		"truncated final record":        good + "{\"ts\":11,\"elapsed_s\":2,\"proc_rss",
		"non-JSON line between records": good + "warning: sampler restarted\n" + good,
	} {
		t.Run(name, func(t *testing.T) {
			if stream, err := DecodeRich(strings.NewReader(raw)); !errors.Is(err, db.ErrMalformedTelemetryJSONL) {
				t.Fatalf("decode = %+v, %v; want a malformed-stream refusal", stream, err)
			}
		})
	}
}

// Publication uploads only the bytes that were decoded: a source that
// changes after decoding is refused before any upload, and the rows stay.
func TestPublishRefusesSourceChangedAfterDecoding(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	path := filepath.Join(t.TempDir(), "telemetry.jsonl")
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	stream, err := DecodeRich(file)
	if err != nil {
		t.Fatal(err)
	}
	if got := stream.Identity(); got.Size != int64(len(raw)) || got.SHA256 != digestOf(raw) {
		t.Fatalf("decoded identity = %+v, want the file's bytes", got)
	}
	// The producer appends after the decode; the open handle sees it.
	appended := append(append([]byte(nil), raw...), "{\"ts\":12,\"elapsed_s\":3,\"proc_rss_kb\":44}\n"...)
	if err := os.WriteFile(path, appended, 0o600); err != nil {
		t.Fatal(err)
	}
	store := NewMemoryStore()
	if err := PublishRich(context.Background(), database, store, jobID, runID, stream); !errors.Is(err, ErrSourceMismatch) {
		t.Fatalf("publish of a changed source = %v, want source mismatch", err)
	}
	if store.Puts != 0 {
		t.Fatal("bytes other than the decoded ones were uploaded")
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("rows after refused publication = %v, %v", rows, err)
	}
	if obj, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind); err != nil || obj != nil {
		t.Fatalf("receipt after refused publication = %+v, %v", obj, err)
	}
}

func TestPublishTimeseriesBindsReceiptAndRetainsSummary(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID := runningAttempt(t, database)
	samples := []db.TimeseriesSample{{Ts: 10, CPUPct: 25, RSSKB: 100}, {Ts: 11, CPUPct: 30, RSSKB: 120}}
	if err := db.InsertTimeseries(database, jobID, samples); err != nil {
		t.Fatal(err)
	}
	raw := []byte("{\"ts\":10,\"cpu_pct\":25,\"rss_kb\":100}\n{\"ts\":11,\"cpu_pct\":30,\"rss_kb\":120}\n")
	store := NewMemoryStore()
	if err := PublishTimeseries(context.Background(), database, store, jobID, runID, timeseriesStream(t, raw), ""); err != nil {
		t.Fatal(err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("timeseries rows = %v, %v", rows, err)
	}
	summary, err := db.GetTimeseriesSummaryByRun(database, runID)
	if err != nil || summary == nil || summary.SampleCount != 2 || summary.PeakRSSKB != 120 {
		t.Fatalf("summary = %+v, %v", summary, err)
	}
	if remote, ok := store.Object(r2keys.JobAttemptRawTimeseries(jobID, runID)); !ok || !bytes.Equal(remote, raw) {
		t.Fatalf("timeseries R2 object = %q", remote)
	}
}

func hostFixture(t *testing.T, database *sql.DB) (int64, int64, []byte) {
	t.Helper()
	jobID, runID := runningAttempt(t, database)
	zero := uint64(0)
	load := float64(0)
	samples := []hosttelemetry.Sample{
		{Version: hosttelemetry.Version, Ts: 10, TsUnixNano: 10_000_000_000, ElapsedS: 0, ElapsedClock: "monotonic", CollectionDurationS: .01,
			Host:         hosttelemetry.HostObservation{Load1: &load, CPUPSI: &hosttelemetry.Pressure{SomeTotalUS: &zero}},
			Observations: []hosttelemetry.Observation{{Source: "procfs", Scope: "host", Status: "observed"}}},
		{Version: hosttelemetry.Version, Ts: 12, TsUnixNano: 12_000_000_000, ElapsedS: 2, ElapsedClock: "monotonic", CollectionDurationS: .01,
			Observations: []hosttelemetry.Observation{{Source: "cgroup", Scope: "job", Status: "unavailable", Error: "permission denied"}}},
	}
	if err := db.InsertHostTelemetrySamples(database, jobID, runID, samples); err != nil {
		t.Fatal(err)
	}
	raw, err := EncodeHost(samples)
	if err != nil {
		t.Fatal(err)
	}
	return jobID, runID, raw
}

func TestFinalizeHostRecordsVerifiedReceiptAndRetainsCoverage(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := hostFixture(t, database)
	store := NewMemoryStore()
	stream := hostStream(t, raw)
	receipt, err := PublishHost(context.Background(), store, jobID, runID, stream)
	if err != nil {
		t.Fatal(err)
	}
	if err := FinalizeHost(context.Background(), database, jobID, runID, stream, receipt); err != nil {
		t.Fatalf("finalize host telemetry: %v", err)
	}
	if rows, err := db.GetHostTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("raw rows = %v, %v", rows, err)
	}
	rollup, err := db.GetHostTelemetryRollup(database, runID)
	if err != nil || rollup == nil || rollup.SampleCount != 2 || rollup.ElapsedMaxS-rollup.ElapsedMinS != 2 {
		t.Fatalf("host rollup = %+v, %v", rollup, err)
	}
	if rollup.ObservationStatuses["cgroup/job/unavailable"] != 1 || len(rollup.ObservationErrors) != 1 {
		t.Fatalf("host errors were not retained: %+v", rollup)
	}
	got, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.HostTelemetryRawKind)
	if err != nil || !bytes.Equal(rawBytes(t, got), raw) || !got.DigestVerified {
		t.Fatalf("host raw read = %+v, %v", got, err)
	}
	if err := got.Close(); err != nil {
		t.Fatalf("close host raw read: %v", err)
	}
	// A retry with the identical complete stream is idempotent.
	if err := FinalizeHost(context.Background(), database, jobID, runID, hostStream(t, raw), receipt); err != nil {
		t.Fatalf("idempotent host retry: %v", err)
	}
}

func TestFinalizeHostRejectsMalformedAndWrongAttemptArchive(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := hostFixture(t, database)
	store := NewMemoryStore()
	if stream, err := DecodeHost(strings.NewReader("{bad}\n")); err == nil {
		t.Fatalf("malformed host telemetry decoded as %+v", stream)
	}
	stream := hostStream(t, raw)
	receipt, err := PublishHost(context.Background(), store, jobID, runID, stream)
	if err != nil {
		t.Fatal(err)
	}
	if err := FinalizeHost(context.Background(), database, jobID+1, runID, stream, receipt); err == nil {
		t.Fatal("wrong owning job archive succeeded")
	}
	rows, err := db.GetHostTelemetryByRun(database, runID)
	if err != nil || len(rows) != 2 {
		t.Fatalf("host rows after rejected archives = %v, %v", rows, err)
	}
}

func TestReadRawRefetchesFromR2AfterCacheEvictionWithoutDataRoot(t *testing.T) {
	_, cacheRoot := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatal(err)
	}
	open := func() (ObjectReader, error) { return store, nil }

	first, err := ReadRaw(context.Background(), database, open, jobID, runID, db.TelemetryRawKind)
	if err != nil || first.Source != SourceR2 || !bytes.Equal(rawBytes(t, first), raw) || first.CacheErr != nil {
		t.Fatalf("first read = %+v, %v", first, err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first read: %v", err)
	}
	cached, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) {
		t.Fatal("cache hit opened R2")
		return nil, nil
	}, jobID, runID, db.TelemetryRawKind)
	if err != nil || cached.Source != SourceCache || !bytes.Equal(rawBytes(t, cached), raw) {
		t.Fatalf("cached read = %+v, %v", cached, err)
	}
	// The cache hit is a stable descriptor: evicting the entry's name cannot
	// revoke it, so verified bytes stay readable without R2 credentials.
	// (Windows cannot delete an open file, so only unix proves the eviction.)
	if runtime.GOOS != "windows" {
		if err := os.RemoveAll(cacheRoot); err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(rawBytes(t, cached), raw) {
			t.Fatal("cache-hit descriptor did not survive eviction of its name")
		}
	}
	if err := cached.Close(); err != nil {
		t.Fatalf("close cached read: %v", err)
	}
	// The OS evicts the cache; R2 remains the source of truth.
	if err := os.RemoveAll(cacheRoot); err != nil {
		t.Fatal(err)
	}
	gets := store.Gets
	refetched, err := ReadRaw(context.Background(), database, open, jobID, runID, db.TelemetryRawKind)
	if err != nil || refetched.Source != SourceR2 || !bytes.Equal(rawBytes(t, refetched), raw) || store.Gets != gets+1 {
		t.Fatalf("read after eviction = %+v, %v (gets %d -> %d)", refetched, err, gets, store.Gets)
	}
	if refetched.Object.AttemptID != runID || refetched.Object.JobID != jobID || refetched.Object.SHA256 != digestOf(raw) {
		t.Fatalf("read lost run identity: %+v", refetched.Object)
	}
	if err := refetched.Close(); err != nil {
		t.Fatalf("close refetched read: %v", err)
	}
}

func TestReadRawReportsDigestMismatchAndMissingObject(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatal(err)
	}
	open := func() (ObjectReader, error) { return store, nil }
	key := r2keys.JobAttemptRawTelemetry(jobID, runID)

	store.Corrupt(key)
	if got, err := ReadRaw(context.Background(), database, open, jobID, runID, db.TelemetryRawKind); err == nil {
		t.Fatalf("corrupted object was served: %+v", got)
	}
	if got, err := ReadRaw(context.Background(), database, open, jobID, runID, db.TelemetryRawKind); err == nil || got != nil {
		t.Fatalf("corrupted bytes were cached: %+v, %v", got, err)
	}

	missing := NewMemoryStore()
	if got, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return missing, nil }, jobID, runID, db.TelemetryRawKind); err == nil {
		t.Fatalf("missing R2 object read as %+v", got)
	}
	if _, err := ReadRaw(context.Background(), database, open, jobID, runID+1000, db.TelemetryRawKind); !errors.Is(err, ErrNoRawObject) {
		t.Fatalf("unregistered attempt = %v, want ErrNoRawObject", err)
	}
	if _, err := ReadRaw(context.Background(), database, open, jobID+1, runID, db.TelemetryRawKind); !errors.Is(err, db.ErrRawTelemetryIdentityConflict) {
		t.Fatalf("other job's attempt = %v, want identity conflict", err)
	}
}

func TestReadRawRefusesTruncatedAndOversizedBodiesBeforeExposure(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	tmpRoot := emptySpoolRoot(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatal(err)
	}

	var served int64
	var closed int
	truncated := staticObject{data: bytes.NewReader(raw[:len(raw)-2]), closed: &closed}
	if got, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return truncated, nil }, jobID, runID, db.TelemetryRawKind); err == nil || got != nil {
		t.Fatalf("truncated object was served: %+v, %v", got, err)
	} else if !strings.Contains(err.Error(), "R2 returned") || !strings.Contains(err.Error(), "receipt records") {
		t.Fatalf("truncated object error = %v", err)
	}

	// An oversized body is cut off one byte past the recorded size instead of
	// being read unbounded, and is refused before any byte is exposed.
	oversized := staticObject{data: &oversizedBody{body: raw}, served: &served, closed: &closed}
	if got, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return oversized, nil }, jobID, runID, db.TelemetryRawKind); err == nil || got != nil {
		t.Fatalf("oversized object was served: %+v, %v", got, err)
	}
	if served != int64(len(raw))+1 {
		t.Fatalf("oversized body served %d bytes, want exactly one byte past the recorded %d", served, len(raw))
	}
	if closed != 2 {
		t.Fatalf("network bodies closed %d times, want 2", closed)
	}
	spoolRootEmpty(t, tmpRoot)
}

// oversizedBody serves the receipted bytes plus more, as a corrupt or
// miskeyed R2 object would.
type oversizedBody struct {
	body []byte
	done bool
}

func (b *oversizedBody) Read(p []byte) (int, error) {
	if b.done {
		return 0, io.EOF
	}
	b.done = true
	return copy(p, append(append([]byte(nil), b.body...), []byte("{\"ts\":99}\n")...)), nil
}

func TestReadRawCleansUpWhenTheClientCancels(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	tmpRoot := emptySpoolRoot(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	var closed int
	body := staticObject{data: bytes.NewReader(raw), closed: &closed}
	got, err := ReadRaw(ctx, database, func() (ObjectReader, error) { return body, nil }, jobID, runID, db.TelemetryRawKind)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled read = %+v, %v; want context.Canceled", got, err)
	}
	if got != nil {
		t.Fatalf("canceled read exposed %+v", got)
	}
	if closed != 1 {
		t.Fatalf("network body closed %d times, want 1", closed)
	}
	spoolRootEmpty(t, tmpRoot)
}

func TestReadRawCloseRemovesSpoolButKeepsCacheEntry(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	tmpRoot := emptySpoolRoot(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatal(err)
	}
	entry := timeseriescache.Entry{JobID: jobID, RunID: runID, Kind: db.TelemetryRawKind, SHA256: digestOf(raw), Size: int64(len(raw))}

	got, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TelemetryRawKind)
	if err != nil || got.Source != SourceR2 || got.CacheErr != nil {
		t.Fatalf("first read = %+v, %v", got, err)
	}
	// The owned reader is seekable: a consumer may re-read without a refetch.
	if _, err := got.File.Seek(2, io.SeekStart); err != nil {
		t.Fatalf("seek spool: %v", err)
	}
	// Close ownership: the spool goes away with the descriptor, and a second
	// Close is safe.
	if err := got.Close(); err != nil {
		t.Fatalf("close spooled read: %v", err)
	}
	if err := got.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
	spoolRootEmpty(t, tmpRoot)

	// Closing a cache hit must not evict the shared entry: the next read is
	// still a verified cache hit that needs no R2 credentials.
	cached, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) {
		t.Fatal("cache hit opened R2")
		return nil, nil
	}, jobID, runID, db.TelemetryRawKind)
	if err != nil || cached.Source != SourceCache || !bytes.Equal(rawBytes(t, cached), raw) {
		t.Fatalf("cached read after close = %+v, %v", cached, err)
	}
	if err := cached.Close(); err != nil {
		t.Fatalf("close cached read: %v", err)
	}
	if _, err := os.Stat(timeseriescache.Path(entry)); err != nil {
		t.Fatalf("cache entry did not survive the cache-hit close: %v", err)
	}
}

func TestReadRawReportsFailedCacheFillAndKeepsVerifiedBytesReadable(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatal(err)
	}
	entry := timeseriescache.Entry{JobID: jobID, RunID: runID, Kind: db.TelemetryRawKind, SHA256: digestOf(raw), Size: int64(len(raw))}
	// A cache directory that cannot be created turns every fill into a
	// reported optimization failure.
	cacheDir := filepath.Dir(timeseriescache.Path(entry))
	if err := os.MkdirAll(filepath.Dir(cacheDir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cacheDir, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}

	got, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TelemetryRawKind)
	if err != nil {
		t.Fatalf("fill failure failed the read: %v", err)
	}
	if got.CacheErr == nil {
		t.Fatal("failed cache fill was not reported")
	}
	if got.Source != SourceR2 || !got.DigestVerified || !bytes.Equal(rawBytes(t, got), raw) {
		t.Fatalf("verified bytes unreadable after failed fill: %+v", got)
	}
	if err := got.Close(); err != nil {
		t.Fatalf("close read after failed fill: %v", err)
	}
	if sentinel, err := os.ReadFile(cacheDir); err != nil || string(sentinel) != "not a directory" {
		t.Fatalf("failed cache fill changed the blocking file: %q, %v", sentinel, err)
	}
}

// A legacy receipt that recorded a size but no SHA-256 keeps explicit
// size-only verification: its bytes are served, but never as digest-verified.
func TestReadRawSizeOnlyReceiptStaysSizeOnly(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_timeseries_raw_objects SET sha256 = '' WHERE attempt_id = ?`, runID); err != nil {
		t.Fatal(err)
	}

	got, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TelemetryRawKind)
	if err != nil {
		t.Fatalf("size-only read: %v", err)
	}
	if got.DigestVerified || got.Source != SourceR2 {
		t.Fatalf("size-only receipt = %+v; it must not claim SHA verification", got)
	}
	if !bytes.Equal(rawBytes(t, got), raw) {
		t.Fatal("size-only read returned other bytes")
	}
	if err := got.Close(); err != nil {
		t.Fatalf("close size-only read: %v", err)
	}
	// A size-only receipt is never cached, so the next read refetches.
	changed := bytes.Replace(raw, []byte("42"), []byte("43"), 1)
	if bytes.Equal(changed, raw) {
		t.Fatal("fixture has no sample value to change")
	}
	store.Seed(r2keys.JobAttemptRawTelemetry(jobID, runID), changed, "")
	refetched, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TelemetryRawKind)
	if err != nil {
		t.Fatal(err)
	}
	if refetched.DigestVerified || refetched.Source != SourceR2 || !bytes.Equal(rawBytes(t, refetched), changed) {
		t.Fatal("size-only receipt served a stale cached body or claimed digest verification")
	}
	if err := refetched.Close(); err != nil {
		t.Fatal(err)
	}
}

func TestReadRawRefetchesWhenTheCacheEntryIsCorrupt(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := richFixture(t, database)
	store := NewMemoryStore()
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatal(err)
	}
	got, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TelemetryRawKind)
	if err != nil {
		t.Fatal(err)
	}
	if err := got.Close(); err != nil {
		t.Fatalf("close first read: %v", err)
	}

	// Tamper with the cached file in place, keeping its size: only the digest
	// detects it. The next read discards the entry and refetches from R2.
	entry := timeseriescache.Entry{JobID: jobID, RunID: runID, Kind: db.TelemetryRawKind, SHA256: digestOf(raw), Size: int64(len(raw))}
	path := timeseriescache.Path(entry)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("cache entry after first read: %v", err)
	}
	data[0] ^= 0xff
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	gets := store.Gets
	refetched, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TelemetryRawKind)
	if err != nil || refetched.Source != SourceR2 || store.Gets != gets+1 || !bytes.Equal(rawBytes(t, refetched), raw) {
		t.Fatalf("read after cache corruption = %+v, %v (gets %d -> %d)", refetched, err, gets, store.Gets)
	}
	if err := refetched.Close(); err != nil {
		t.Fatalf("close refetched read: %v", err)
	}
}

// TestReadRawSpoolsGeneratedStreamWithoutMaterializingRecordedSize covers a
// generated multi-megabyte reader end to end and proves the consumer is
// file-backed: reading the verified stream allocates bounded buffers, never
// the recorded size, and the descriptor is seekable without a refetch.
func TestReadRawSpoolsGeneratedStreamWithoutMaterializingRecordedSize(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	tmpRoot := emptySpoolRoot(t)
	jobID, runID := runningAttempt(t, database)
	store := NewMemoryStore()

	const payloadBytes = 16 << 20
	spool, err := os.CreateTemp("", "weft-test-generated-*.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	written, err := io.Copy(spool, &generatedStream{remaining: payloadBytes})
	if err != nil || written != payloadBytes {
		t.Fatalf("generate payload: %d bytes, %v", written, err)
	}
	if _, err := spool.Seek(0, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	receipt, err := Publish(context.Background(), store, jobID, runID, db.TelemetryRawKind, spool, Expectation{})
	spoolName := spool.Name()
	if closeErr := spool.Close(); closeErr != nil {
		t.Fatalf("close generated spool: %v", closeErr)
	}
	if err := os.Remove(spoolName); err != nil {
		t.Fatalf("remove generated spool: %v", err)
	}
	if err != nil {
		t.Fatalf("publish generated payload: %v", err)
	}
	if _, err := db.BindRawTelemetryReceipt(context.Background(), database, receiptObject(receipt, 1)); err != nil {
		t.Fatal(err)
	}

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	var bodyClosed int
	body := staticObject{data: &generatedStream{remaining: payloadBytes}, closed: &bodyClosed}
	got, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return body, nil }, jobID, runID, db.TelemetryRawKind)
	runtime.ReadMemStats(&after)
	if err != nil || got.Source != SourceR2 || !got.DigestVerified || got.CacheErr != nil {
		t.Fatalf("generated read = %+v, %v", got, err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > payloadBytes/4 {
		t.Fatalf("fetching and verifying raw telemetry allocated %d bytes for a %d-byte payload", allocated, int64(payloadBytes))
	}
	if bodyClosed != 1 {
		t.Fatalf("network body closed %d times, want 1", bodyClosed)
	}
	size, statErr := got.File.Seek(0, io.SeekEnd)
	if statErr != nil {
		t.Fatalf("size verified stream: %v", statErr)
	}
	if size != payloadBytes {
		t.Fatalf("verified stream is %d bytes, want the generated %d", size, int64(payloadBytes))
	}
	if _, err := got.File.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("rewind verified stream: %v", err)
	}
	hash := sha256.New()
	streamed, err := io.CopyBuffer(hash, got.File, make([]byte, 64<<10))
	if err != nil || streamed != payloadBytes {
		t.Fatalf("stream verified bytes: %d, %v", streamed, err)
	}
	if hex.EncodeToString(hash.Sum(nil)) != receipt.SHA256 {
		t.Fatal("streamed verified bytes do not match the receipt digest")
	}
	// Seekable without a refetch: read from the middle of the spool. The
	// digest pass above already proved content integrity end to end.
	if _, err := got.File.Seek(payloadBytes/2, io.SeekStart); err != nil {
		t.Fatalf("seek verified stream: %v", err)
	}
	middle := make([]byte, 8)
	if n, err := io.ReadFull(got.File, middle); err != nil || n != 8 {
		t.Fatalf("mid-stream read = %d bytes, %v", n, err)
	}
	if err := got.Close(); err != nil {
		t.Fatalf("close generated read: %v", err)
	}
	spoolRootEmpty(t, tmpRoot)
}

// generatedStream produces deterministic JSONL telemetry lines without ever
// materializing the whole payload.
type generatedStream struct {
	remaining int
	offset    int
}

func (g *generatedStream) Read(p []byte) (int, error) {
	if g.remaining <= 0 {
		return 0, io.EOF
	}
	n := 0
	for n < len(p) && g.remaining > 0 {
		const line = "{\"ts\":1,\"elapsed_s\":1,\"proc_rss_kb\":4096}\n"
		take := min(len(line)-g.offset, len(p)-n, g.remaining)
		copy(p[n:], line[g.offset:g.offset+take])
		g.offset = (g.offset + take) % len(line)
		n += take
		g.remaining -= take
	}
	return n, nil
}

func TestBankLocalObjectPublishesThenReleasesSoleCopy(t *testing.T) {
	dataRoot, cacheRoot := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID := runningAttempt(t, database)
	raw := []byte("{\"ts\":10,\"elapsed_s\":1,\"proc_rss_kb\":42}\n")
	stored := insertLegacyLocalObject(t, database, jobID, runID, db.TelemetryRawKind, raw)
	blob := filepath.Join(dataRoot, "weft", "artifacts", stored)
	if _, err := os.Stat(blob); err != nil {
		t.Fatalf("legacy blob fixture: %v", err)
	}
	legacy, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || legacy == nil || legacy.Durable() {
		t.Fatalf("legacy row = %+v, %v", legacy, err)
	}
	observeExit(t, database, runID)

	store := NewMemoryStore()
	result, err := BankLocalObject(context.Background(), database, store, *legacy)
	if err != nil {
		t.Fatalf("bank: %v", err)
	}
	key, err := db.RawTelemetrySnapshotKey(db.TelemetryRawKind, jobID, runID, digestOf(raw))
	if err != nil {
		t.Fatal(err)
	}
	if remote, ok := store.Object(key); !ok || !bytes.Equal(remote, raw) {
		t.Fatalf("banked bytes = %q", remote)
	}
	if _, exists := store.Object(r2keys.JobAttemptRawTelemetry(jobID, runID)); exists {
		t.Fatal("legacy capture reserved the complete producer stream's key")
	}
	if result.Released != stored || result.Receipt.Key != key || result.Receipt.SHA256 != digestOf(raw) {
		t.Fatalf("bank result = %+v", result)
	}
	if _, err := os.Stat(blob); !os.IsNotExist(err) {
		t.Fatalf("sole copy not released after receipt: %v", err)
	}
	banked, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || banked == nil || !banked.Durable() || banked.Complete() || banked.StoredPath != "" || banked.R2Key != key {
		t.Fatalf("banked row = %+v, %v", banked, err)
	}

	// Recovery needs neither the data root nor the cache.
	if err := os.RemoveAll(dataRoot); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(cacheRoot); err != nil {
		t.Fatal(err)
	}
	got, err := ReadRaw(context.Background(), database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TelemetryRawKind)
	if err != nil || !bytes.Equal(rawBytes(t, got), raw) || got.Source != SourceR2 {
		t.Fatalf("recovered = %+v, %v", got, err)
	}
	if err := got.Close(); err != nil {
		t.Fatalf("close recovered read: %v", err)
	}
}

func TestBankLocalObjectKeepsSoleCopyOnFailureAndResumes(t *testing.T) {
	dataRoot, _ := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID := runningAttempt(t, database)
	raw := []byte("{\"ts\":10,\"cpu_pct\":25}\n")
	stored := insertLegacyLocalObject(t, database, jobID, runID, db.TimeseriesRawKind, raw)
	blob := filepath.Join(dataRoot, "weft", "artifacts", stored)
	legacy, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil || legacy == nil {
		t.Fatal(err)
	}
	observeExit(t, database, runID)

	store := NewMemoryStore()
	store.PutErrAfterStore = ErrSimulatedTransport
	if _, err := BankLocalObject(context.Background(), database, store, *legacy); !errors.Is(err, ErrPublicationUnverified) {
		t.Fatalf("unknown outcome = %v", err)
	}
	if _, err := os.Stat(blob); err != nil {
		t.Fatalf("sole copy removed after unknown outcome: %v", err)
	}
	if row, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil || row.R2Key != "" || row.StoredPath != stored {
		t.Fatalf("row changed after unknown outcome: %+v, %v", row, err)
	}

	store.PutErrAfterStore = nil
	if _, err := BankLocalObject(context.Background(), database, store, *legacy); err != nil {
		t.Fatalf("resumed bank: %v", err)
	}
	if _, err := os.Stat(blob); !os.IsNotExist(err) {
		t.Fatalf("blob after resumed bank: %v", err)
	}
	if row, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil || !row.Durable() {
		t.Fatalf("row after resumed bank: %+v, %v", row, err)
	}
}

func TestBankLocalObjectRefusesTamperedSourceBeforeUpload(t *testing.T) {
	dataRoot, _ := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID := runningAttempt(t, database)
	raw := []byte("{\"ts\":10,\"cpu_pct\":25}\n")
	stored := insertLegacyLocalObject(t, database, jobID, runID, db.TimeseriesRawKind, raw)
	blob := filepath.Join(dataRoot, "weft", "artifacts", stored)
	if err := os.WriteFile(blob, []byte("{\"ts\":10,\"cpu_pct\":99}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	legacy, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil || legacy == nil {
		t.Fatal(err)
	}
	observeExit(t, database, runID)
	store := NewMemoryStore()
	if _, err := BankLocalObject(context.Background(), database, store, *legacy); !errors.Is(err, ErrSourceMismatch) {
		t.Fatalf("tampered source = %v, want source mismatch", err)
	}
	if store.Puts != 0 {
		t.Fatalf("tampered bytes were uploaded")
	}
	if _, err := os.Stat(blob); err != nil {
		t.Fatalf("tampered source removed: %v", err)
	}
}

func TestRelationalSnapshotDoesNotReserveCompleteStreamKey(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, prefix := richFixture(t, database)
	store := NewMemoryStore()
	ctx := context.Background()
	if err := ArchiveRichRows(ctx, database, store, jobID, runID); err != nil {
		t.Fatalf("bank known snapshot bytes: %v", err)
	}
	snapshot, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || snapshot == nil || !snapshot.Durable() || snapshot.Complete() {
		t.Fatalf("snapshot custody = %+v, %v", snapshot, err)
	}
	canonical := r2keys.JobAttemptRawTelemetry(jobID, runID)
	if _, exists := store.Object(canonical); exists {
		t.Fatal("relational prefix reserved the complete producer stream's key")
	}
	got, err := ReadRaw(ctx, database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TelemetryRawKind)
	if err != nil {
		t.Fatal(err)
	}
	// The recoverable snapshot is raw output, but it must not be described as
	// a confirmed complete producer stream.
	if got.Source != SourceR2 || got.Object.Complete() || got.Object.R2Key != snapshot.R2Key {
		t.Fatalf("snapshot provenance = %+v from %s", got.Object, got.Source)
	}
	snapshotData := rawBytes(t, got)
	if samples, err := db.ParseTelemetrySamplesJSONL(bytes.NewReader(snapshotData), 0, db.JSONLComplete); err != nil || len(samples) != 2 || samples[1].ProcRSSKB != 43 {
		t.Fatalf("recoverable snapshot samples = %+v, %v", samples, err)
	}
	if err := got.Close(); err != nil {
		t.Fatalf("close snapshot read: %v", err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("verified snapshot retained covered cache rows: %+v, %v", rows, err)
	}
	observeExit(t, database, runID)
	if err := ArchiveRichRows(ctx, database, store, jobID, runID); err != nil {
		t.Fatalf("repeat snapshot banking: %v", err)
	}
	if repeated, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind); err != nil || repeated == nil || repeated.Complete() || repeated.R2Key != snapshot.R2Key {
		t.Fatalf("an exit alone promoted the snapshot to a complete stream: %+v, %v", repeated, err)
	}
	if err := db.InsertTelemetrySamples(database, jobID, []db.TelemetrySample{{Ts: 12, ElapsedS: 3, ProcRSSKB: 44}}); err != nil {
		t.Fatal(err)
	}
	full := append(prefix, []byte("{\"ts\":12,\"elapsed_s\":3,\"proc_rss_kb\":44}\n")...)
	if err := PublishRich(ctx, database, store, jobID, runID, richStream(t, full)); err != nil {
		t.Fatalf("complete producer stream after an earlier snapshot: %v", err)
	}
	complete, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || complete == nil || !complete.Complete() || complete.R2Key != canonical || complete.SHA256 != digestOf(full) {
		t.Fatalf("complete stream custody = %+v, %v", complete, err)
	}
	if remote, exists := store.Object(canonical); !exists || !bytes.Equal(remote, full) {
		t.Fatalf("complete R2 bytes = %q, %v", remote, exists)
	}
	if remote, exists := store.Object(snapshot.R2Key); !exists || !bytes.Equal(remote, snapshotData) {
		t.Fatalf("earlier snapshot lost after refinement: %q, %v", remote, exists)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("complete coverage did not release relational samples: %+v, %v", rows, err)
	}
	// The same read path now reports complete-stream authority: the canonical
	// key, never the snapshot, satisfies the complete-source predicate.
	refined, err := ReadRaw(ctx, database, func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TelemetryRawKind)
	if err != nil {
		t.Fatal(err)
	}
	if !refined.Object.Complete() || refined.Object.R2Key != canonical || !bytes.Equal(rawBytes(t, refined), full) {
		t.Fatalf("complete provenance = %+v", refined.Object)
	}
	if err := refined.Close(); err != nil {
		t.Fatalf("close refined read: %v", err)
	}
}

// Request-time cancellation cannot prove a full producer read. Known bytes
// remain recoverable from R2 snapshots without sealing later backfill.
func TestCanceledAttemptBanksSnapshotsWithoutClaimingProducerCompletion(t *testing.T) {
	dataRoot, _ := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, _ := richFixture(t, database)
	if err := db.InsertTimeseriesForRun(database, jobID, runID, []db.TimeseriesSample{{Ts: 10, CPUPct: 25}}); err != nil {
		t.Fatal(err)
	}
	legacyRaw := []byte(hostLineForTest(10))
	stored := insertLegacyLocalObject(t, database, jobID, runID, db.HostTelemetryRawKind, legacyRaw)
	blob := filepath.Join(dataRoot, "weft", "artifacts", stored)
	if err := db.CloseAttempt(database, jobID, db.StatusCanceled, nil, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	store := NewMemoryStore()
	bank := map[string]func() error{
		db.TimeseriesRawKind:    func() error { return ArchiveTimeseriesRows(context.Background(), database, store, jobID, runID) },
		db.TelemetryRawKind:     func() error { return ArchiveRichRows(context.Background(), database, store, jobID, runID) },
		db.HostTelemetryRawKind: func() error { return ArchiveHostRows(context.Background(), database, store, jobID, runID) },
	}
	for kind, archive := range bank {
		if err := archive(); err != nil {
			t.Fatalf("%s snapshot banking: %v", kind, err)
		}
		obj, err := db.GetRawTelemetryObject(database, runID, kind)
		if err != nil || obj == nil || !obj.Durable() || obj.Complete() || obj.StoredPath != "" {
			t.Fatalf("%s snapshot custody = %+v, %v", kind, obj, err)
		}
		remote, exists := store.Object(obj.R2Key)
		if !exists || int64(len(remote)) != obj.SizeBytes || digestOf(remote) != obj.SHA256 {
			t.Fatalf("%s snapshot bytes disagree with its receipt", kind)
		}
		canonical, err := db.RawTelemetryKey(kind, jobID, runID)
		if err != nil {
			t.Fatal(err)
		}
		if _, exists := store.Object(canonical); exists {
			t.Fatalf("%s prefix reserved the complete producer stream's key", kind)
		}
		if kind == db.HostTelemetryRawKind && !bytes.Equal(remote, legacyRaw) {
			t.Fatalf("legacy host source changed during offload: %q", remote)
		}
	}
	if _, err := os.Stat(blob); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("verified R2 custody did not release the legacy local blob: %v", err)
	}
	observeExit(t, database, runID)
	for kind, archive := range bank {
		if err := archive(); err != nil {
			t.Fatalf("%s repeat snapshot banking: %v", kind, err)
		}
		if obj, err := db.GetRawTelemetryObject(database, runID, kind); err != nil || obj == nil || !obj.Durable() || obj.Complete() {
			t.Fatalf("%s exit alone sealed the producer stream: %+v, %v", kind, obj, err)
		}
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("verified timeseries snapshot retained cache rows = %v, %v", rows, err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("verified rich snapshot retained cache rows = %v, %v", rows, err)
	}
}

func hostLineForTest(ts int64) string {
	return fmt.Sprintf("{\"version\":1,\"ts\":%d,\"ts_unix_nano\":%d,\"elapsed_s\":1,\"elapsed_clock\":\"monotonic\",\"collection_duration_s\":0.01,\"host\":{},\"cgroup\":{},\"processes\":{},\"observations\":[]}\n", ts, ts*1_000_000_000)
}

func TestArchiveHostRowsEvictsVerifiedSnapshotWithoutSealingProducerStream(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, _ := hostFixture(t, database)
	store := NewMemoryStore()
	if err := ArchiveHostRows(context.Background(), database, store, jobID, runID); err != nil {
		t.Fatalf("bank host snapshot: %v", err)
	}
	if rows, err := db.GetHostTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("verified host snapshot retained cache rows = %v, %v", rows, err)
	}
	if obj, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind); err != nil || obj == nil || !obj.Durable() || obj.Complete() {
		t.Fatalf("host snapshot custody = %+v, %v", obj, err)
	}
}

func TestArchiveRowsRetainsValuesNotCoveredByRecordedStream(t *testing.T) {
	for _, tc := range []struct {
		name   string
		kind   string
		raw    string
		sample db.TelemetrySample
	}{
		{
			name: "timeseries",
			kind: db.TimeseriesRawKind,
			raw:  "{\"ts\":10,\"cpu_pct\":25,\"rss_kb\":42}\n",
		},
		{
			name:   "rich process",
			kind:   db.TelemetryRawKind,
			raw:    "{\"ts\":10,\"proc_rss_kb\":42}\n",
			sample: db.TelemetrySample{Ts: 10, ProcRSSKB: 999},
		},
		{
			name: "rich GPU",
			kind: db.TelemetryRawKind,
			raw:  "{\"ts\":10,\"proc_rss_kb\":42,\"gpus\":[{\"gpu_index\":\"0\",\"gpu_mem_used_mib\":64}]}\n",
			sample: db.TelemetrySample{
				Ts: 10, ProcRSSKB: 42,
				GPUs: []db.TelemetryGPUSample{{GPUIndex: "0", GPUMemUsedMiB: 128}},
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateClientRoots(t)
			database := db.SetupTestDB(t)
			jobID, runID := runningAttempt(t, database)
			if tc.kind == db.TimeseriesRawKind {
				if err := db.InsertTimeseriesForRun(database, jobID, runID,
					[]db.TimeseriesSample{{Ts: 10, CPUPct: 99, RSSKB: 42}}); err != nil {
					t.Fatal(err)
				}
			} else if err := db.InsertTelemetrySamples(database, jobID, []db.TelemetrySample{tc.sample}); err != nil {
				t.Fatal(err)
			}
			observeExit(t, database, runID)
			store := NewMemoryStore()
			receipt, err := Publish(context.Background(), store, jobID, runID, tc.kind, bytes.NewReader([]byte(tc.raw)), Expectation{})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := db.BindRawTelemetryReceipt(context.Background(), database, receiptObject(receipt, 1)); err != nil {
				t.Fatal(err)
			}
			archive := ArchiveRichRows
			if tc.kind == db.TimeseriesRawKind {
				archive = ArchiveTimeseriesRows
			}
			if err := archive(context.Background(), database, store, jobID, runID); !errors.Is(err, ErrRowsNotCovered) {
				t.Fatalf("same timestamp with different measurement: %v; want rows retained", err)
			}
			if tc.kind == db.TimeseriesRawKind {
				rows, err := db.GetTimeseriesByRun(database, runID)
				if err != nil || len(rows) != 1 || rows[0].CPUPct != 99 {
					t.Fatalf("unbanked measurements changed: %+v, %v", rows, err)
				}
			} else {
				rows, err := db.GetTelemetryByRun(database, runID)
				if err != nil || len(rows) != 1 || rows[0].ProcRSSKB != tc.sample.ProcRSSKB {
					t.Fatalf("unbanked process measurements changed: %+v, %v", rows, err)
				}
				if len(tc.sample.GPUs) != 0 && (len(rows[0].GPUs) != 1 || rows[0].GPUs[0].GPUMemUsedMiB != 128) {
					t.Fatalf("unbanked GPU measurements changed: %+v", rows[0].GPUs)
				}
			}
			obj, err := db.GetRawTelemetryObject(database, runID, tc.kind)
			if err != nil || obj == nil || !obj.Complete() || obj.StoredPath != "" || obj.R2Key != receipt.Key {
				t.Fatalf("verified source custody changed without coverage: %+v, %v", obj, err)
			}
			if remote, exists := store.Object(receipt.Key); !exists || string(remote) != tc.raw {
				t.Fatalf("verified source bytes changed without coverage: %q, %v", remote, exists)
			}
		})
	}
}

// A receipt that is genuine for its own bytes does not authorize deleting
// relational values those bytes do not contain.
func TestFinalizeRefusesValidReceiptForDifferentValues(t *testing.T) {
	for _, tc := range []struct {
		name       string
		kind       string
		raw        string
		timeseries []db.TimeseriesSample
		rich       []db.TelemetrySample
	}{
		{
			name:       "timeseries value at same timestamp",
			kind:       db.TimeseriesRawKind,
			raw:        "{\"ts\":10,\"cpu_pct\":25,\"rss_kb\":42}\n",
			timeseries: []db.TimeseriesSample{{Ts: 10, CPUPct: 99, RSSKB: 42}},
		},
		{
			name:       "timeseries row absent from stream",
			kind:       db.TimeseriesRawKind,
			raw:        "{\"ts\":10,\"cpu_pct\":25,\"rss_kb\":42}\n",
			timeseries: []db.TimeseriesSample{{Ts: 10, CPUPct: 25, RSSKB: 42}, {Ts: 11, CPUPct: 30, RSSKB: 43}},
		},
		{
			name: "rich process value",
			kind: db.TelemetryRawKind,
			raw:  "{\"ts\":10,\"proc_rss_kb\":42}\n",
			rich: []db.TelemetrySample{{Ts: 10, ProcRSSKB: 999}},
		},
		{
			name: "rich GPU value",
			kind: db.TelemetryRawKind,
			raw:  "{\"ts\":10,\"proc_rss_kb\":42,\"gpus\":[{\"gpu_index\":\"0\",\"gpu_mem_used_mib\":64}]}\n",
			rich: []db.TelemetrySample{{Ts: 10, ProcRSSKB: 42, GPUs: []db.TelemetryGPUSample{{GPUIndex: "0", GPUMemUsedMiB: 128}}}},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateClientRoots(t)
			database := db.SetupTestDB(t)
			jobID, runID := runningAttempt(t, database)
			if err := db.InsertTimeseriesForRun(database, jobID, runID, tc.timeseries); err != nil {
				t.Fatal(err)
			}
			if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, tc.rich); err != nil {
				t.Fatal(err)
			}
			raw := []byte(tc.raw)
			receipt, err := Publish(context.Background(), NewMemoryStore(), jobID, runID, tc.kind, bytes.NewReader(raw), Expectation{})
			if err != nil {
				t.Fatal(err)
			}
			if tc.kind == db.TimeseriesRawKind {
				err = FinalizeTimeseries(context.Background(), database, jobID, runID, timeseriesStream(t, raw), "multi", receipt)
			} else {
				err = FinalizeRich(context.Background(), database, jobID, runID, richStream(t, raw), receipt)
			}
			if !errors.Is(err, ErrRowsNotCovered) {
				t.Fatalf("finalize with a receipt for other values = %v, want rows retained", err)
			}
			if tc.kind == db.TimeseriesRawKind {
				if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != len(tc.timeseries) || rows[0].CPUPct != tc.timeseries[0].CPUPct {
					t.Fatalf("timeseries values changed = %+v, %v", rows, err)
				}
			} else {
				rows, err := db.GetTelemetryByRun(database, runID)
				if err != nil || len(rows) != 1 || rows[0].ProcRSSKB != tc.rich[0].ProcRSSKB || len(rows[0].GPUs) != len(tc.rich[0].GPUs) {
					t.Fatalf("rich values changed = %+v, %v", rows, err)
				}
			}
			if obj, err := db.GetRawTelemetryObject(database, runID, tc.kind); err != nil || obj != nil {
				t.Fatalf("receipt bound for uncovered values: %+v, %v", obj, err)
			}
		})
	}
}

// Semantically equal values still finalize: GPU row order and nil versus
// empty observation lists are representation, not measurement.
func TestFinalizeRichAcceptsReorderedGPUsAndEmptyObservations(t *testing.T) {
	isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID := runningAttempt(t, database)
	if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, []db.TelemetrySample{{
		Ts: 10, ProcRSSKB: 42,
		GPUs: []db.TelemetryGPUSample{{GPUIndex: "0", GPUMemUsedMiB: 64}, {GPUIndex: "1", GPUMemUsedMiB: 32}},
	}}); err != nil {
		t.Fatal(err)
	}
	raw := []byte("{\"ts\":10,\"proc_rss_kb\":42,\"gpus\":[{\"gpu_index\":\"1\",\"gpu_mem_used_mib\":32,\"gpu_observations\":[]},{\"gpu_index\":\"0\",\"gpu_mem_used_mib\":64}]}\n")
	store := NewMemoryStore()
	if err := PublishRich(context.Background(), database, store, jobID, runID, richStream(t, raw)); err != nil {
		t.Fatalf("publish semantically equal stream: %v", err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("rows after covered finalize = %+v, %v", rows, err)
	}
	if obj, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind); err != nil || obj == nil || !obj.Durable() {
		t.Fatalf("receipt = %+v, %v", obj, err)
	}
	if rollup, err := db.GetRichTelemetryRollup(database, runID); err != nil || rollup == nil || rollup.SampleCount != 1 {
		t.Fatalf("rollup derived from raw = %+v, %v", rollup, err)
	}
}

// finalizeState is everything one finalization unit may change for an
// attempt: raw rows of every kind, retained summaries, and the registry row.
type finalizeState struct {
	Timeseries []db.TimeseriesSample
	Rich       []db.TelemetrySample
	Host       []hosttelemetry.Sample
	Summary    *db.TimeseriesSummary
	Rollup     *db.RichTelemetryRollup
	HostRollup *db.HostTelemetryRollup
	Receipt    *db.RawTelemetryObject
}

func captureFinalizeState(t *testing.T, database *sql.DB, runID int64, kind string) finalizeState {
	t.Helper()
	var s finalizeState
	var err error
	if s.Timeseries, err = db.GetTimeseriesByRun(database, runID); err != nil {
		t.Fatal(err)
	}
	if s.Rich, err = db.GetTelemetryByRun(database, runID); err != nil {
		t.Fatal(err)
	}
	if s.Host, err = db.GetHostTelemetryByRun(database, runID); err != nil {
		t.Fatal(err)
	}
	if s.Summary, err = db.GetTimeseriesSummaryByRun(database, runID); err != nil {
		t.Fatal(err)
	}
	if s.Rollup, err = db.GetRichTelemetryRollup(database, runID); err != nil {
		t.Fatal(err)
	}
	if s.HostRollup, err = db.GetHostTelemetryRollup(database, runID); err != nil {
		t.Fatal(err)
	}
	if s.Receipt, err = db.GetRawTelemetryObject(database, runID, kind); err != nil {
		t.Fatal(err)
	}
	return s
}

const twoTimeseriesSamples = "{\"ts\":10,\"cpu_pct\":25,\"rss_kb\":100}\n{\"ts\":11,\"cpu_pct\":30,\"rss_kb\":120}\n"

func timeseriesFixture(t *testing.T, database *sql.DB) (int64, int64, []byte) {
	t.Helper()
	jobID, runID := runningAttempt(t, database)
	if err := db.InsertTimeseriesForRun(database, jobID, runID, []db.TimeseriesSample{
		{Ts: 10, CPUPct: 25, RSSKB: 100}, {Ts: 11, CPUPct: 30, RSSKB: 120},
	}); err != nil {
		t.Fatal(err)
	}
	return jobID, runID, []byte(twoTimeseriesSamples)
}

// A receipt already recorded for other bytes is immutable. Finalizing other
// bytes that do cover the rows must fail without changing the retained
// summary or rollup, the registry row, a legacy local copy, or any raw row,
// even though the summary write precedes the bind inside the unit.
func TestFinalizeConflictWithRecordedReceiptChangesNothing(t *testing.T) {
	prior := []byte("{\"ts\":1,\"cpu_pct\":1,\"rss_kb\":7}\n")
	for _, tc := range []struct {
		name   string
		kind   string
		legacy bool // the prior bytes are a legacy local copy, not an R2 receipt
	}{
		{name: "timeseries", kind: db.TimeseriesRawKind},
		{name: "timeseries over legacy local copy", kind: db.TimeseriesRawKind, legacy: true},
		{name: "rich", kind: db.TelemetryRawKind},
		{name: "host", kind: db.HostTelemetryRawKind},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dataRoot, _ := isolateClientRoots(t)
			database := db.SetupTestDB(t)
			var (
				jobID, runID int64
				raw          []byte
				schema       = 1
			)
			switch tc.kind {
			case db.TimeseriesRawKind:
				jobID, runID, raw = timeseriesFixture(t, database)
				previous := db.SummarizeTimeseries(jobID, runID, []db.TimeseriesSample{{Ts: 1, CPUPct: 1, RSSKB: 7}})
				if err := db.UpsertTimeseriesSummary(database, previous); err != nil {
					t.Fatal(err)
				}
			case db.TelemetryRawKind:
				jobID, runID, raw = richFixture(t, database)
				previous := db.BuildRichTelemetryRollup(jobID, runID, []db.TelemetrySample{{Ts: 1, ElapsedS: 1, ProcRSSKB: 7}}, 1, nil)
				if err := db.UpsertRichTelemetryRollup(database, previous); err != nil {
					t.Fatal(err)
				}
			case db.HostTelemetryRawKind:
				jobID, runID, raw = hostFixture(t, database)
				schema = hosttelemetry.Version
			}
			var blob string
			if tc.legacy {
				stored := insertLegacyLocalObject(t, database, jobID, runID, tc.kind, prior)
				blob = filepath.Join(dataRoot, "weft", "artifacts", stored)
			} else {
				recorded, err := Publish(context.Background(), NewMemoryStore(), jobID, runID, tc.kind, bytes.NewReader(prior), Expectation{})
				if err != nil {
					t.Fatal(err)
				}
				if _, err := db.BindRawTelemetryReceipt(context.Background(), database, receiptObject(recorded, schema)); err != nil {
					t.Fatal(err)
				}
			}
			// ROLLBACK is defined only with a journal; production databases use WAL.
			db.UseWALWriterForTest(t, database)
			before := captureFinalizeState(t, database, runID, tc.kind)
			if before.Receipt == nil || len(before.Timeseries)+len(before.Rich)+len(before.Host) == 0 {
				t.Fatalf("fixture lacks a recorded object or raw rows: %+v", before)
			}

			receipt, err := Publish(context.Background(), NewMemoryStore(), jobID, runID, tc.kind, bytes.NewReader(raw), Expectation{})
			if err != nil {
				t.Fatal(err)
			}
			switch tc.kind {
			case db.TimeseriesRawKind:
				err = FinalizeTimeseries(context.Background(), database, jobID, runID, timeseriesStream(t, raw), "", receipt)
			case db.TelemetryRawKind:
				err = FinalizeRich(context.Background(), database, jobID, runID, richStream(t, raw), receipt)
			case db.HostTelemetryRawKind:
				err = FinalizeHost(context.Background(), database, jobID, runID, hostStream(t, raw), receipt)
			}
			if !errors.Is(err, db.ErrRawTelemetryIdentityConflict) {
				t.Fatalf("finalize over a recorded receipt for other bytes = %v, want identity conflict", err)
			}
			if after := captureFinalizeState(t, database, runID, tc.kind); !reflect.DeepEqual(before, after) {
				t.Fatalf("a refused finalization changed state:\nbefore %+v\nafter  %+v", before, after)
			}
			if blob != "" {
				if _, err := os.Stat(blob); err != nil {
					t.Fatalf("legacy local copy released by a refused finalization: %v", err)
				}
			}
		})
	}
}

func TestFinalizeReleasesSupersededLegacyBlobWithCommittedUnit(t *testing.T) {
	dataRoot, _ := isolateClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, runID, raw := timeseriesFixture(t, database)
	stored := insertLegacyLocalObject(t, database, jobID, runID, db.TimeseriesRawKind, raw)
	blob := filepath.Join(dataRoot, "weft", "artifacts", stored)
	receipt, err := Publish(context.Background(), NewMemoryStore(), jobID, runID, db.TimeseriesRawKind, bytes.NewReader(raw), Expectation{})
	if err != nil {
		t.Fatal(err)
	}
	if err := FinalizeTimeseries(context.Background(), database, jobID, runID, timeseriesStream(t, raw), "", receipt); err != nil {
		t.Fatalf("finalize over the legacy copy of the same bytes: %v", err)
	}
	if _, err := os.Stat(blob); !os.IsNotExist(err) {
		t.Fatalf("superseded legacy copy after commit: %v", err)
	}
	state := captureFinalizeState(t, database, runID, db.TimeseriesRawKind)
	if state.Receipt == nil || !state.Receipt.Durable() || state.Receipt.StoredPath != "" || state.Receipt.SHA256 != digestOf(raw) {
		t.Fatalf("receipt = %+v", state.Receipt)
	}
	if len(state.Timeseries) != 0 || state.Summary == nil || state.Summary.SampleCount != 2 {
		t.Fatalf("rows %+v, summary %+v", state.Timeseries, state.Summary)
	}
}

// finalizeAgainstHeldWriter holds the real SQLite writer on database in a
// transaction where compete has already written, then runs finalize on an
// independent pool. The first time finalize is refused the writer with
// SQLITE_BUSY, the competing transaction commits (commit) or rolls back, so
// finalize can finish only by rerunning its whole unit after the
// competitor's outcome is visible. If finalize never contends, the writer is
// released after a bound and the test fails instead of hanging.
func finalizeAgainstHeldWriter(t *testing.T, database *sql.DB, compete func(*sql.Tx) error, commit bool, finalize func(*sql.DB) error) error {
	t.Helper()
	db.UseWALWriterForTest(t, database)
	writer, err := database.Begin()
	if err != nil {
		t.Fatalf("hold competing writer: %v", err)
	}
	if err := compete(writer); err != nil {
		_ = writer.Rollback()
		t.Fatalf("competing ingestion write: %v", err)
	}
	var busy atomic.Int64
	var once sync.Once
	settled := make(chan error, 1)
	settle := func() {
		once.Do(func() {
			if commit {
				settled <- writer.Commit()
			} else {
				settled <- writer.Rollback()
			}
		})
	}
	observed := db.OpenSQLiteBusyObserverForTest(t, database, 1, func() {
		busy.Add(1)
		settle()
	})
	done := make(chan error, 1)
	go func() { done <- finalize(observed) }()
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		settle()
		select {
		case err = <-done:
		case <-time.After(10 * time.Second):
		}
		t.Fatalf("finalize did not finish while the writer was held: busy observations=%d err=%v", busy.Load(), err)
	}
	settle()
	if settleErr := <-settled; settleErr != nil {
		t.Fatalf("settle competing writer: %v", settleErr)
	}
	if busy.Load() == 0 {
		t.Fatal("finalize never received a real SQLITE_BUSY; contention was not exercised")
	}
	return err
}

// An ingestion transaction that commits while finalization waits for the
// SQLite writer is seen by the coverage check that authorizes pruning, so its
// uncovered measurement is never destroyed. One that abandons its write lets
// finalization rerun its whole unit and commit.
func TestFinalizeRetriesWholeUnitAroundConcurrentIngestion(t *testing.T) {
	for _, tc := range []struct {
		name             string
		kind             string
		ingestionCommits bool
	}{
		{name: "timeseries ingestion commits", kind: db.TimeseriesRawKind, ingestionCommits: true},
		{name: "timeseries ingestion abandoned", kind: db.TimeseriesRawKind},
		{name: "rich GPU ingestion commits", kind: db.TelemetryRawKind, ingestionCommits: true},
		{name: "rich GPU ingestion abandoned", kind: db.TelemetryRawKind},
	} {
		t.Run(tc.name, func(t *testing.T) {
			isolateClientRoots(t)
			database := db.SetupTestDB(t)
			var (
				jobID, runID int64
				raw          []byte
				compete      func(*sql.Tx) error
			)
			if tc.kind == db.TimeseriesRawKind {
				jobID, runID, raw = timeseriesFixture(t, database)
				// The ingestion INSERT of a late sample the stream lacks.
				compete = func(tx *sql.Tx) error {
					_, err := tx.Exec(`INSERT INTO job_timeseries
						(job_id, ts, cpu_pct, rss_kb, gpu_mib, disk_free_bytes, disk_total_bytes, host_rss_kb, host_mem_total_kb,
						 gpu_util_pct, gpu_mem_used_mib, gpu_mem_total_mib, gpu_temp_c, gpu_clock_mhz, tenant, attempt_id)
						VALUES (?, 12, 35, 130, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, '', ?)`, jobID, runID)
					return err
				}
			} else {
				jobID, runID, raw = richFixture(t, database)
				// A GPU measurement for a process sample the stream covers
				// only without GPUs.
				compete = func(tx *sql.Tx) error {
					_, err := tx.Exec(`INSERT INTO job_telemetry_gpus (job_id, attempt_id, ts, gpu_index, gpu_mem_used_mib)
						VALUES (?, ?, 10, '0', 64)`, jobID, runID)
					return err
				}
			}
			receipt, err := Publish(context.Background(), NewMemoryStore(), jobID, runID, tc.kind, bytes.NewReader(raw), Expectation{})
			if err != nil {
				t.Fatal(err)
			}
			var (
				series *TimeseriesStream
				rich   *RichStream
			)
			if tc.kind == db.TimeseriesRawKind {
				series = timeseriesStream(t, raw)
			} else {
				rich = richStream(t, raw)
			}
			err = finalizeAgainstHeldWriter(t, database, compete, tc.ingestionCommits, func(contended *sql.DB) error {
				if tc.kind == db.TimeseriesRawKind {
					return FinalizeTimeseries(context.Background(), contended, jobID, runID, series, "", receipt)
				}
				return FinalizeRich(context.Background(), contended, jobID, runID, rich, receipt)
			})
			state := captureFinalizeState(t, database, runID, tc.kind)

			if tc.ingestionCommits {
				if !errors.Is(err, ErrRowsNotCovered) {
					t.Fatalf("finalize after an uncovered ingestion commit = %v, want rows retained", err)
				}
				if state.Receipt != nil || state.Summary != nil || state.Rollup != nil {
					t.Fatalf("uncovered rows were finalized: receipt %+v summary %+v rollup %+v", state.Receipt, state.Summary, state.Rollup)
				}
				if tc.kind == db.TimeseriesRawKind {
					if len(state.Timeseries) != 3 || state.Timeseries[2].Ts != 12 || state.Timeseries[2].CPUPct != 35 {
						t.Fatalf("timeseries rows = %+v", state.Timeseries)
					}
				} else if len(state.Rich) != 2 || len(state.Rich[0].GPUs) != 1 || state.Rich[0].GPUs[0].GPUMemUsedMiB != 64 {
					t.Fatalf("rich rows = %+v", state.Rich)
				}
				return
			}

			if err != nil {
				t.Fatalf("finalize after the competing write was abandoned: %v", err)
			}
			if len(state.Timeseries) != 0 || len(state.Rich) != 0 {
				t.Fatalf("rows after finalization: %+v %+v", state.Timeseries, state.Rich)
			}
			if state.Receipt == nil || !state.Receipt.Durable() || state.Receipt.SHA256 != digestOf(raw) {
				t.Fatalf("receipt = %+v", state.Receipt)
			}
			if tc.kind == db.TimeseriesRawKind {
				if state.Summary == nil || state.Summary.SampleCount != 2 {
					t.Fatalf("summary = %+v", state.Summary)
				}
			} else if state.Rollup == nil || state.Rollup.SampleCount != 2 {
				t.Fatalf("rollup = %+v", state.Rollup)
			}
		})
	}
}

func TestReadRawDoesNotUseLegacyBytesAsOutputAuthority(t *testing.T) {
	for _, registered := range []bool{false, true} {
		t.Run(map[bool]string{false: "unpublished", true: "R2 missing"}[registered], func(t *testing.T) {
			dataRoot, _ := isolateClientRoots(t)
			database := db.SetupTestDB(t)
			jobID, runID := runningAttempt(t, database)
			raw := []byte("{\"ts\":10,\"cpu_pct\":25}\n")
			stored := insertLegacyLocalObject(t, database, jobID, runID, db.TimeseriesRawKind, raw)
			if registered {
				if _, err := database.Exec(`UPDATE job_timeseries_raw_objects SET r2_key = ? WHERE attempt_id = ?`,
					r2keys.JobAttemptRawTimeseries(jobID, runID), runID); err != nil {
					t.Fatal(err)
				}
			}
			store := NewMemoryStore()
			got, err := ReadRaw(context.Background(), database,
				func() (ObjectReader, error) { return store, nil }, jobID, runID, db.TimeseriesRawKind)
			if got != nil {
				t.Fatalf("unpublished local bytes were exposed as raw output: %+v", got)
			}
			if registered {
				if !r2.IsNotFound(err) {
					t.Fatalf("missing R2 object error = %v", err)
				}
			} else if !errors.Is(err, db.ErrRawTelemetryReceiptRequired) {
				t.Fatalf("unpublished source error = %v", err)
			}
			retained, err := os.ReadFile(filepath.Join(dataRoot, "weft", "artifacts", stored))
			if err != nil || !bytes.Equal(retained, raw) {
				t.Fatalf("migration source changed before banking: %q, %v", retained, err)
			}
		})
	}
}
