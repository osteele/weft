package cmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/telemetryarchive"
)

// useTelemetryObjectStore routes cmd R2 access to an in-memory store.
func useTelemetryObjectStore(t *testing.T, store telemetryarchive.ObjectStore) {
	t.Helper()
	previous := openTelemetryObjectStore
	openTelemetryObjectStore = func() (telemetryarchive.ObjectStore, error) { return store, nil }
	t.Cleanup(func() { openTelemetryObjectStore = previous })
}

// isolateTelemetryClientRoots gives the test empty data and cache roots and
// returns them.
func isolateTelemetryClientRoots(t *testing.T) (string, string) {
	t.Helper()
	dataRoot, cacheRoot := t.TempDir(), t.TempDir()
	t.Setenv("XDG_DATA_HOME", dataRoot)
	t.Setenv("XDG_CACHE_HOME", cacheRoot)
	t.Setenv("HOME", cacheRoot)
	return dataRoot, cacheRoot
}

// rawObjectBytes reads a raw object's stream for assertions and rewinds the
// descriptor. Tests may read small fixtures into memory.
func rawObjectBytes(t *testing.T, raw *telemetryarchive.RawObject) []byte {
	t.Helper()
	if raw == nil || raw.File == nil {
		t.Fatalf("raw object exposes no stream: %+v", raw)
	}
	data, err := io.ReadAll(raw.File)
	if err != nil {
		t.Fatalf("read raw object: %v", err)
	}
	if _, err := raw.File.Seek(0, io.SeekStart); err != nil {
		t.Fatalf("rewind raw object: %v", err)
	}
	return data
}

// TestBankHistoricalSurvivorThenRecoverThroughR2WithoutClientRoots
// reproduces the audited legacy state (wj5797/run39943 shape): a terminal
// attempt whose rich telemetry exists only as a local content-addressed blob
// registered with an empty R2 key, with its rollup in SQLite and no
// relational rows left.
func TestBankHistoricalSurvivorThenRecoverThroughR2WithoutClientRoots(t *testing.T) {
	dataRoot, cacheRoot := isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host1", "/tmp/project", "python train.py", "survivor")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job = %+v, %v", job, err)
	}
	runID := *job.LatestRunID
	samples := []db.TelemetrySample{
		{Ts: 100, ElapsedS: 0, ProcRSSKB: 1000, GPUs: []db.TelemetryGPUSample{{GPUIndex: "0", GPUName: "H100", GPUMemUsedMiB: 100, GPUUtilPct: float64PtrTelemetry(50)}}},
		{Ts: 101, ElapsedS: 1, ProcRSSKB: 1100, GPUs: []db.TelemetryGPUSample{{GPUIndex: "0", GPUName: "H100", GPUMemUsedMiB: 120, GPUUtilPct: float64PtrTelemetry(70)}}},
	}
	raw, err := telemetryarchive.EncodeRich(samples)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(raw)
	digest := hex.EncodeToString(sum[:])
	if err := db.UpsertRichTelemetryRollup(database, db.BuildRichTelemetryRollup(jobID, runID, samples, 1, []string{"0"})); err != nil {
		t.Fatal(err)
	}
	stored, size, capturedDigest, err := artifacts.CaptureSystemBlob(db.TelemetryRawKind, raw)
	if err != nil || capturedDigest != digest {
		t.Fatalf("capture legacy blob: %v (%s)", err, capturedDigest)
	}
	now := time.Now().Unix()
	if _, err := database.Exec(`INSERT INTO job_timeseries_raw_objects
		(job_id, attempt_id, kind, r2_key, stored_path, size_bytes, sha256, etag, schema_version, confirmed_at, created_at)
		VALUES (?, ?, ?, '', ?, ?, ?, NULL, 1, ?, ?)`, jobID, runID, db.TelemetryRawKind, stored, size, digest, now, now); err != nil {
		t.Fatal(err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, nil, 102); err != nil {
		t.Fatal(err)
	}
	store := telemetryarchive.NewMemoryStore()
	useTelemetryObjectStore(t, store)

	// Before banking, a client without the data root cannot read the sole
	// copy, and says how to bank it rather than reporting empty telemetry.
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	if _, err := collectTelemetryOutputForRun(database, jobID, runID, true); err == nil || !strings.Contains(err.Error(), "archive-telemetry") {
		t.Fatalf("unbanked read from another client = %v, want actionable error", err)
	}
	t.Setenv("XDG_DATA_HOME", dataRoot)

	summary, err := db.SummarizeLocalRawTelemetryObjects(database, runID)
	if err != nil || summary.PendingObjects != 1 || summary.PendingBytes != size {
		t.Fatalf("pending summary = %+v, %v", summary, err)
	}
	local, err := db.ListLocalRawTelemetryObjects(database, runID, 0)
	if err != nil || len(local) != 1 {
		t.Fatalf("local objects = %+v, %v", local, err)
	}

	// The audited attempt ended without an observed exit, so its digest is
	// not evidence that the copy is the complete stream: banking preserves
	// the known bytes at a content-addressed snapshot key and leaves both the
	// complete-stream key and any later producer backfill alone.
	blob := filepath.Join(dataRoot, "weft", "artifacts", stored)

	// A failed upload leaves the sole copy and the row untouched.
	var out bytes.Buffer
	store.PutErr = telemetryarchive.ErrSimulatedTransport
	if err := applyTelemetryBanking(context.Background(), &out, database, store, nil, local); err == nil || !strings.Contains(out.String(), "Pending") {
		t.Fatalf("failed banking = %v, output %q", err, out.String())
	}
	if _, err := os.Stat(blob); err != nil {
		t.Fatalf("sole copy removed after failed upload: %v", err)
	}

	store.PutErr = nil
	out.Reset()
	if err := applyTelemetryBanking(context.Background(), &out, database, store, nil, local); err != nil || !strings.Contains(out.String(), "Banked") {
		t.Fatalf("snapshot banking = %v, output %q", err, out.String())
	}
	if _, err := os.Stat(blob); !os.IsNotExist(err) {
		t.Fatalf("sole copy kept after verified receipt: %v", err)
	}
	snapshotKey, err := db.RawTelemetrySnapshotKey(db.TelemetryRawKind, jobID, runID, digest)
	if err != nil {
		t.Fatal(err)
	}
	if remote, ok := store.Object(snapshotKey); !ok || !bytes.Equal(remote, raw) {
		t.Fatalf("banked snapshot bytes = %q, %v", remote, ok)
	}
	if _, exists := store.Object(r2keys.JobAttemptRawTelemetry(jobID, runID)); exists {
		t.Fatal("legacy capture reserved the complete producer stream's key")
	}
	banked, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || banked == nil || !banked.Durable() || banked.Complete() || banked.StoredPath != "" || banked.R2Key != snapshotKey {
		t.Fatalf("banked row = %+v, %v", banked, err)
	}

	// Repeating the offload is a no-op.
	puts := store.Puts
	out.Reset()
	if err := applyTelemetryBanking(context.Background(), &out, database, store, nil, local); err != nil || store.Puts != puts {
		t.Fatalf("repeated bank = %v, puts %d -> %d", err, puts, store.Puts)
	}

	// Neither the data root nor the cache is needed to recover the samples.
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	if err := os.RemoveAll(cacheRoot); err != nil {
		t.Fatal(err)
	}
	got, err := collectTelemetryOutputForRun(database, jobID, runID, true)
	if err != nil {
		t.Fatalf("recover from R2: %v", err)
	}
	if got.Samples != 2 || got.Summary == nil {
		t.Fatalf("summary not preserved: %+v", got)
	}
	if got.RawSamples == nil || len(*got.RawSamples) != 2 || (*got.RawSamples)[1].ProcRSSKB != 1100 ||
		len((*got.RawSamples)[1].GPUs) != 1 || (*got.RawSamples)[1].GPUs[0].GPUMemUsedMiB != 120 {
		t.Fatalf("recovered samples = %+v", got.RawSamples)
	}
	if len(got.RawObjects) != 1 {
		t.Fatalf("raw provenance = %+v", got.RawObjects)
	}
	provenance := got.RawObjects[0]
	if provenance.AttemptID != runID || provenance.SHA256 != digest || provenance.SizeBytes != int64(len(raw)) ||
		provenance.Source != telemetryarchive.SourceR2 || provenance.R2Key != snapshotKey ||
		provenance.CompleteStream || !provenance.DigestVerified {
		t.Fatalf("raw provenance = %+v; want a recoverable snapshot that does not claim complete-stream authority", provenance)
	}
}

func TestApplyTelemetryBankingPublishesRelationalRowsBeforePruning(t *testing.T) {
	isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host1", "/tmp/project", "python train.py", "rows")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	runID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	timeseriesSamples := []db.TimeseriesSample{{Ts: 5, CPUPct: 10}, {Ts: 6, CPUPct: 20}}
	if err := db.InsertTimeseries(database, jobID, timeseriesSamples); err != nil {
		t.Fatal(err)
	}
	richSamples := []db.TelemetrySample{{Ts: 5, ElapsedS: 0, ProcRSSKB: 7}}
	if err := db.InsertTelemetrySamples(database, jobID, richSamples); err != nil {
		t.Fatal(err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, nil, 7); err != nil {
		t.Fatal(err)
	}
	candidates, err := db.ListTelemetryArchiveCandidatesForAttempt(database, runID, 0)
	if err != nil || len(candidates) != 1 {
		t.Fatalf("candidates = %+v, %v", candidates, err)
	}
	store := telemetryarchive.NewMemoryStore()
	useTelemetryObjectStore(t, store)

	// Unknown R2 custody cannot authorize receipt binding or row eviction.
	var out bytes.Buffer
	store.HeadErr = telemetryarchive.ErrSimulatedTransport
	if err := applyTelemetryBanking(context.Background(), &out, database, store, candidates, nil); err == nil {
		t.Fatal("unknown R2 state reported success")
	}
	for _, kind := range []string{db.TimeseriesRawKind, db.TelemetryRawKind} {
		if obj, err := db.GetRawTelemetryObject(database, runID, kind); err != nil || obj != nil {
			t.Fatalf("unknown %s R2 custody acquired a receipt: %+v, %v", kind, obj, err)
		}
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 2 {
		t.Fatalf("timeseries rows after unknown R2 state = %v, %v", rows, err)
	}
	store.HeadErr = nil

	// Known bytes can leave the relational cache once their R2 snapshots are
	// verified. Snapshot custody leaves complete-stream authority unresolved.
	out.Reset()
	if err := applyTelemetryBanking(context.Background(), &out, database, store, candidates, nil); err != nil {
		t.Fatalf("bank verified snapshots: %v", err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("verified timeseries snapshot retained cache rows = %v, %v", rows, err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("verified rich snapshot retained cache rows = %v, %v", rows, err)
	}
	for _, kind := range []string{db.TimeseriesRawKind, db.TelemetryRawKind} {
		obj, err := db.GetRawTelemetryObject(database, runID, kind)
		if err != nil || obj == nil || !obj.Durable() || obj.Complete() {
			t.Fatalf("%s snapshot custody = %+v, %v", kind, obj, err)
		}
	}
	if _, exists := store.Object(r2keys.JobAttemptRawTimeseries(jobID, runID)); exists {
		t.Fatal("provisional rows reserved the complete timeseries key")
	}
	if _, exists := store.Object(r2keys.JobAttemptRawTelemetry(jobID, runID)); exists {
		t.Fatal("provisional rows reserved the complete resource key")
	}

	// The later complete producer streams are independent of the evicted SQL
	// cache and can replace snapshot custody with canonical stream authority.
	timeseriesRaw, err := telemetryarchive.EncodeTimeseries(timeseriesSamples)
	if err != nil {
		t.Fatal(err)
	}
	timeseriesStream, err := telemetryarchive.DecodeTimeseries(bytes.NewReader(timeseriesRaw))
	if err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.PublishTimeseries(context.Background(), database, store, jobID, runID, timeseriesStream, ""); err != nil {
		t.Fatalf("complete timeseries stream: %v", err)
	}
	richRaw, err := telemetryarchive.EncodeRich(richSamples)
	if err != nil {
		t.Fatal(err)
	}
	completeRich, err := telemetryarchive.DecodeRich(bytes.NewReader(richRaw))
	if err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.PublishRich(context.Background(), database, store, jobID, runID, completeRich); err != nil {
		t.Fatalf("complete rich stream: %v", err)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("timeseries rows after receipt = %v, %v", rows, err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("rich rows after receipt = %v, %v", rows, err)
	}
	raw, source, err := loadRawTimeseries(database, jobID, runID)
	if err != nil || source != telemetryarchive.SourceR2 {
		t.Fatalf("timeseries read from %q, %v", source, err)
	}
	if !raw.Object.Complete() || raw.Object.R2Key != r2keys.JobAttemptRawTimeseries(jobID, runID) {
		t.Fatalf("timeseries provenance = %+v; a complete stream must be the canonical key", raw.Object)
	}
	if samples, err := db.ParseTimeseriesJSONL(raw.File, 0, "", db.JSONLComplete); err != nil || len(samples) != 2 || samples[1].CPUPct != 20 {
		t.Fatalf("recovered timeseries = %+v, %v", samples, err)
	}
	if err := raw.Close(); err != nil {
		t.Fatalf("close timeseries read: %v", err)
	}
}
