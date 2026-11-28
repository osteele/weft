package cmd

import (
	"bytes"
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/telemetryarchive"
)

type telemetryKindFailureStore struct {
	*telemetryarchive.MemoryStore
	failPrefix string
}

func (s telemetryKindFailureStore) PutObjectConditional(ctx context.Context, key string, body io.Reader, contentType, ifMatch, ifNoneMatch string) (string, error) {
	if strings.HasPrefix(key, s.failPrefix) {
		return "", telemetryarchive.ErrSimulatedTransport
	}
	return s.MemoryStore.PutObjectConditional(ctx, key, body, contentType, ifMatch, ifNoneMatch)
}

func TestArchiveTelemetryEvictsVerifiedHostSnapshotWithoutSealingProducerStream(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "work", "provisional stream")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	runID := *job.LatestRunID
	sample := hosttelemetry.Sample{Version: 1, AttemptID: runID, Ts: 1700000000, TsUnixNano: 1700000000000000000, ElapsedS: 1, ElapsedClock: "monotonic", Observations: []hosttelemetry.Observation{}}
	if err := db.InsertHostTelemetrySamples(database, jobID, runID, []hosttelemetry.Sample{sample}); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordCompletionByID(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	candidate := db.TelemetryArchiveCandidate{JobID: jobID, AttemptID: runID, AttemptStatus: db.StatusCompleted, HostSamples: 1}
	store := telemetryarchive.NewMemoryStore()
	if err := archiveTelemetryCandidate(context.Background(), database, store, candidate); err != nil {
		t.Fatalf("bank host snapshot: %v", err)
	}
	rows, err := db.GetHostTelemetryByRun(database, runID)
	if err != nil || len(rows) != 0 {
		t.Fatalf("verified host snapshot retained cache rows = %v, %v", rows, err)
	}
	receipt, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind)
	if err != nil || receipt == nil || !receipt.Durable() || receipt.Complete() {
		t.Fatalf("checkpoint did not retain provisional R2 custody = %+v, %v", receipt, err)
	}
	raw, found := store.Object(receipt.R2Key)
	if !found {
		t.Fatal("checkpoint receipt has no recoverable R2 snapshot")
	}
	recovered, err := hosttelemetry.ParseJSONL(bytes.NewReader(raw))
	if err != nil || len(recovered) != 1 || recovered[0].TsUnixNano != sample.TsUnixNano || recovered[0].AttemptID != runID {
		t.Fatalf("recoverable host snapshot = %+v, %v", recovered, err)
	}
}

// A transport failure for one kind cannot discard its rows or stop the other
// kinds from banking recoverable snapshots. None claims complete-stream proof.
func TestApplyTelemetryBankingPreservesFailedKindAndEvictsVerifiedKinds(t *testing.T) {
	isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "work", "mixed outcomes")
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
	if err := db.InsertTimeseries(database, jobID, []db.TimeseriesSample{{Ts: 5, CPUPct: 10}}); err != nil {
		t.Fatal(err)
	}
	if err := db.InsertTelemetrySamples(database, jobID, []db.TelemetrySample{{Ts: 5, ProcRSSKB: 7}}); err != nil {
		t.Fatal(err)
	}
	sample := hosttelemetry.Sample{Version: 1, AttemptID: runID, Ts: 1700000000, TsUnixNano: 1700000000000000000, ElapsedS: 1, ElapsedClock: "monotonic", Observations: []hosttelemetry.Observation{}}
	if err := db.InsertHostTelemetrySamples(database, jobID, runID, []hosttelemetry.Sample{sample}); err != nil {
		t.Fatal(err)
	}
	// Terminal bookkeeping permits archival, but does not prove producer EOF.
	exitCode := 0
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exitCode, 7); err != nil {
		t.Fatal(err)
	}
	candidates, err := db.ListTelemetryArchiveCandidatesForAttempt(database, runID, 0)
	if err != nil || len(candidates) != 1 {
		t.Fatalf("candidates = %+v, %v", candidates, err)
	}
	store := telemetryKindFailureStore{
		MemoryStore: telemetryarchive.NewMemoryStore(),
		failPrefix:  r2keys.JobAttemptRawTimeseries(jobID, runID),
	}

	var out bytes.Buffer
	err = applyTelemetryBanking(context.Background(), &out, database, store, candidates, nil)
	if err == nil {
		t.Fatalf("banking reported success with an unpublished kind: %s", out.String())
	}
	if receipt, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind); err != nil || receipt != nil {
		t.Fatalf("failed timeseries acquired custody: %+v, %v", receipt, err)
	}
	for _, kind := range []string{db.TelemetryRawKind, db.HostTelemetryRawKind} {
		receipt, err := db.GetRawTelemetryObject(database, runID, kind)
		if err != nil || receipt == nil || !receipt.Durable() || receipt.Complete() {
			t.Fatalf("healthy %s snapshot custody = %+v, %v", kind, receipt, err)
		}
		if _, found := store.Object(receipt.R2Key); !found {
			t.Fatalf("%s receipt has no recoverable R2 bytes", kind)
		}
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 1 {
		t.Fatalf("pending timeseries rows = %v, %v", rows, err)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("verified rich snapshot retained cache rows = %v, %v", rows, err)
	}
	if rows, err := db.GetHostTelemetryByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("verified host snapshot retained cache rows = %v, %v", rows, err)
	}
}
