package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"os"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
	"github.com/osteele/weft/internal/telemetryarchive"
)

// runningRollforwardJob creates a real running attempt for loader tests.
func runningRollforwardJob(t *testing.T, database *sql.DB) (int64, int64) {
	t.Helper()
	jobID, err := db.RecordQueued(database, "cloud", "/tmp/project", "python train.py", "rollforward")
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
	return jobID, runID
}

func rollforwardHostSample(ts int64) hosttelemetry.Sample {
	return hosttelemetry.Sample{
		Version: hosttelemetry.Version, Ts: ts, TsUnixNano: ts * 1_000_000_000,
		ElapsedS: float64(ts - 10), ElapsedClock: "monotonic", CollectionDurationS: 0.01,
		Observations: []hosttelemetry.Observation{{Source: "procfs", Scope: "host", Status: "observed"}},
	}
}

// TestRawReadersExposeSnapshotPlusUnbankedTail pins the audited read defect:
// a registered snapshot must never hide newer provisional observations. Each
// of the basic, rich and host loaders banks a prefix, ingests a later tail,
// and must then expose the verified union with truthful provisional
// provenance instead of the older snapshot alone.
func TestRawReadersExposeSnapshotPlusUnbankedTail(t *testing.T) {
	_, cacheRoot := isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryObjectStore(t, store)
	ctx := context.Background()

	// Basic timeseries: bank two samples, observe one more.
	tsJob, tsRun := runningRollforwardJob(t, database)
	tsPrefix := []db.TimeseriesSample{{Ts: 10, CPUPct: 25, RSSKB: 100}, {Ts: 11, CPUPct: 30, RSSKB: 120}}
	if err := db.InsertTimeseriesForRun(database, tsJob, tsRun, tsPrefix); err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.ArchiveTimeseriesRows(ctx, database, store, tsJob, tsRun); err != nil {
		t.Fatalf("bank timeseries prefix: %v", err)
	}
	tsSnapshot, err := db.GetRawTelemetryObject(database, tsRun, db.TimeseriesRawKind)
	if err != nil || tsSnapshot == nil || !tsSnapshot.Durable() || tsSnapshot.Complete() {
		t.Fatalf("timeseries prefix custody = %+v, %v", tsSnapshot, err)
	}
	if err := db.InsertTimeseriesForRun(database, tsJob, tsRun, []db.TimeseriesSample{{Ts: 12, CPUPct: 35, RSSKB: 140}}); err != nil {
		t.Fatal(err)
	}
	raw, source, err := loadRawTimeseries(database, tsJob, tsRun)
	if err != nil {
		t.Fatalf("load raw timeseries: %v", err)
	}
	if source != telemetryarchive.SourceUnion {
		t.Fatalf("timeseries read from %q, want the provisional union", source)
	}
	tsWant, err := telemetryarchive.EncodeTimeseries([]db.TimeseriesSample{
		{Ts: 10, CPUPct: 25, RSSKB: 100}, {Ts: 11, CPUPct: 30, RSSKB: 120}, {Ts: 12, CPUPct: 35, RSSKB: 140},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rawObjectBytes(t, raw), tsWant) {
		t.Fatal("timeseries read hid newer samples behind the older snapshot")
	}
	if raw.DigestVerified || raw.Object.R2Key != "" || raw.Object.SHA256 != "" || raw.Object.Complete() {
		t.Fatalf("timeseries merged read claimed the prefix's receipt: %+v", raw.Object)
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	// Rich telemetry: the loader returns prefix plus tail samples, and its
	// provenance reports a provisional merge, not a receipt.
	richJob, richRun := runningRollforwardJob(t, database)
	richPrefix := []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}, {Ts: 11, ElapsedS: 2, ProcRSSKB: 43}}
	if err := db.InsertTelemetrySamplesForRun(database, richJob, richRun, richPrefix); err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.ArchiveRichRows(ctx, database, store, richJob, richRun); err != nil {
		t.Fatalf("bank rich prefix: %v", err)
	}
	if err := db.InsertTelemetrySamplesForRun(database, richJob, richRun, []db.TelemetrySample{{Ts: 12, ElapsedS: 3, ProcRSSKB: 44}}); err != nil {
		t.Fatal(err)
	}
	richSamples, richProvenance, err := loadRawRichTelemetry(database, richJob, richRun, 0)
	if err != nil {
		t.Fatalf("load raw rich telemetry: %v", err)
	}
	if len(richSamples) != 3 || richSamples[0].ProcRSSKB != 42 || richSamples[2].ProcRSSKB != 44 {
		t.Fatalf("rich samples = %+v; want the verified prefix plus the tail", richSamples)
	}
	if richProvenance == nil || richProvenance.Source != telemetryarchive.SourceUnion || richProvenance.CompleteStream ||
		richProvenance.DigestVerified || richProvenance.SizeBytes != 0 || richProvenance.SHA256 != "" || richProvenance.R2Key != "" {
		t.Fatalf("rich provenance = %+v; a merged read must not claim the prefix's receipt", richProvenance)
	}

	// Host observations: tail-only ingestion retains only the observations
	// beyond the rollup, and the loader still exposes the whole known stream.
	hostJob, hostRun := runningRollforwardJob(t, database)
	hostPrefix := []hosttelemetry.Sample{rollforwardHostSample(10), rollforwardHostSample(12)}
	if err := db.InsertHostTelemetrySamples(database, hostJob, hostRun, hostPrefix); err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.ArchiveHostRows(ctx, database, store, hostJob, hostRun); err != nil {
		t.Fatalf("bank host prefix: %v", err)
	}
	if rows, err := db.GetHostTelemetryByRun(database, hostRun); err != nil || len(rows) != 0 {
		t.Fatalf("banked host prefix retained rows = %v, %v", rows, err)
	}
	if err := db.InsertHostTelemetrySamples(database, hostJob, hostRun, []hosttelemetry.Sample{rollforwardHostSample(14)}); err != nil {
		t.Fatal(err)
	}
	hostSamples, hostProvenance, err := loadRawHostTelemetry(database, hostJob, hostRun, 3)
	if err != nil {
		t.Fatalf("load raw host telemetry: %v", err)
	}
	if len(hostSamples) != 3 || hostSamples[0].TsUnixNano != 10_000_000_000 || hostSamples[2].TsUnixNano != 14_000_000_000 {
		t.Fatalf("host samples = %+v; want the verified prefix plus the tail-only checkpoint", hostSamples)
	}
	if hostProvenance == nil || hostProvenance.Source != telemetryarchive.SourceUnion || hostProvenance.CompleteStream {
		t.Fatalf("host provenance = %+v; a merged read must not claim receipt authority", hostProvenance)
	}

	// Rerunning archival extends custody to a different content-addressed
	// snapshot covering N+M, then the same bytes are recovered through the R2
	// interface after the OS body cache is evicted.
	puts := store.Puts
	if err := telemetryarchive.ArchiveTimeseriesRows(ctx, database, store, tsJob, tsRun); err != nil {
		t.Fatalf("roll timeseries snapshot forward: %v", err)
	}
	if store.Puts == puts {
		t.Fatal("roll-forward uploaded nothing")
	}
	rolled, err := db.GetRawTelemetryObject(database, tsRun, db.TimeseriesRawKind)
	if err != nil || rolled == nil || !rolled.Durable() || rolled.Complete() || rolled.R2Key == tsSnapshot.R2Key {
		t.Fatalf("rolled custody = %+v (prefix %s), %v", rolled, tsSnapshot.R2Key, err)
	}
	if rows, err := db.GetTimeseriesByRun(database, tsRun); err != nil || len(rows) != 0 {
		t.Fatalf("rolled snapshot retained covered rows = %v, %v", rows, err)
	}
	if err := os.RemoveAll(cacheRoot); err != nil {
		t.Fatal(err)
	}
	recovered, source, err := loadRawTimeseries(database, tsJob, tsRun)
	if err != nil || source != telemetryarchive.SourceR2 {
		t.Fatalf("recover rolled snapshot from %q: %v", source, err)
	}
	if !bytes.Equal(rawObjectBytes(t, recovered), tsWant) {
		t.Fatal("R2 recovery after eviction returned other bytes")
	}
	if !recovered.DigestVerified || recovered.Object.Complete() {
		t.Fatalf("recovered provenance = %+v", recovered.Object)
	}
	if err := recovered.Close(); err != nil {
		t.Fatal(err)
	}

	// A later real complete producer stream still succeeds and is complete.
	complete, err := telemetryarchive.DecodeTimeseries(bytes.NewReader(tsWant))
	if err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.PublishTimeseries(ctx, database, store, tsJob, tsRun, complete, ""); err != nil {
		t.Fatalf("complete producer stream after roll-forward: %v", err)
	}
	final, err := db.GetRawTelemetryObject(database, tsRun, db.TimeseriesRawKind)
	if err != nil || final == nil || !final.Complete() || final.SHA256 != rolled.SHA256 {
		t.Fatalf("complete custody = %+v, %v", final, err)
	}
	sealed, source, err := loadRawTimeseries(database, tsJob, tsRun)
	if err != nil || !sealed.Object.Complete() || !bytes.Equal(rawObjectBytes(t, sealed), tsWant) {
		t.Fatalf("complete read from %q: %+v, %v", source, sealed, err)
	}
	if err := sealed.Close(); err != nil {
		t.Fatal(err)
	}
}

// Without newer rows, a registered snapshot keeps its plain provenance: the
// read neither merges nor relabels anything.
func TestRawReadersKeepPlainProvenanceWithoutNewRows(t *testing.T) {
	isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryObjectStore(t, store)
	ctx := context.Background()

	jobID, runID := runningRollforwardJob(t, database)
	prefix := []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}, {Ts: 11, ElapsedS: 2, ProcRSSKB: 43}}
	if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, prefix); err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.ArchiveRichRows(ctx, database, store, jobID, runID); err != nil {
		t.Fatalf("bank rich prefix: %v", err)
	}
	snapshot, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || snapshot == nil || !snapshot.Durable() {
		t.Fatalf("prefix custody = %+v, %v", snapshot, err)
	}
	samples, provenance, err := loadRawRichTelemetry(database, jobID, runID, 0)
	if err != nil {
		t.Fatalf("load raw rich telemetry: %v", err)
	}
	if len(samples) != 2 {
		t.Fatalf("samples = %+v", samples)
	}
	if provenance == nil || (provenance.Source != telemetryarchive.SourceR2 && provenance.Source != telemetryarchive.SourceCache) ||
		!provenance.DigestVerified || provenance.CompleteStream || provenance.SizeBytes != snapshot.SizeBytes ||
		provenance.SHA256 != snapshot.SHA256 || provenance.R2Key != snapshot.R2Key {
		t.Fatalf("plain provenance = %+v, want the recorded snapshot's receipt unchanged", provenance)
	}
}

// A conflicting overlap refuses the read instead of exposing either side.
func TestRawReadersRefuseConflictingSnapshotOverlap(t *testing.T) {
	isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryObjectStore(t, store)
	ctx := context.Background()

	jobID, runID := runningRollforwardJob(t, database)
	prefix := []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}}
	if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, prefix); err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.ArchiveRichRows(ctx, database, store, jobID, runID); err != nil {
		t.Fatalf("bank rich prefix: %v", err)
	}
	snapshot, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || snapshot == nil {
		t.Fatalf("prefix custody = %+v, %v", snapshot, err)
	}
	if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 999}}); err != nil {
		t.Fatal(err)
	}
	samples, provenance, err := loadRawRichTelemetry(database, jobID, runID, 0)
	if !errors.Is(err, telemetryarchive.ErrRowsNotCovered) || samples != nil || provenance != nil {
		t.Fatalf("conflicting read = %+v, %+v, %v; want refusal", samples, provenance, err)
	}
	after, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil || after == nil || after.R2Key != snapshot.R2Key || after.SHA256 != snapshot.SHA256 {
		t.Fatalf("conflicting read moved custody: %+v -> %+v, %v", snapshot, after, err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 1 || rows[0].ProcRSSKB != 999 {
		t.Fatalf("conflicting row changed: %+v, %v", rows, err)
	}
}
