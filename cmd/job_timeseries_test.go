package cmd

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/telemetryarchive"
)

func TestLoadRawTimeseriesServesPendingRowsWhenNothingIsPublished(t *testing.T) {
	isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "cloud", "/tmp/project", "python train.py", "train")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning: %v", err)
	}
	runID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.InsertTimeseriesForRun(database, jobID, runID, []db.TimeseriesSample{{
		Ts: 123, CPUPct: 45, RSSKB: 678, Tenant: "single",
	}}); err != nil {
		t.Fatalf("InsertTimeseriesForRun: %v", err)
	}
	oldFetch := fetchR2TimeseriesObjectFunc
	fetchR2TimeseriesObjectFunc = func(string) (*telemetryarchive.RawObject, error) {
		return nil, errors.New("r2 unavailable")
	}
	t.Cleanup(func() { fetchR2TimeseriesObjectFunc = oldFetch })

	raw, source, err := loadRawTimeseries(database, jobID, runID)
	if err != nil {
		t.Fatalf("loadRawTimeseries: %v", err)
	}
	defer raw.Close()
	if source != "db" {
		t.Fatalf("source = %q, want db", source)
	}
	var sample db.TimeseriesSample
	if err := json.Unmarshal(rawObjectBytes(t, raw), &sample); err != nil {
		t.Fatalf("decode pending JSONL: %v", err)
	}
	if sample.Ts != 123 || sample.CPUPct != 45 || sample.RSSKB != 678 || sample.Tenant != "single" {
		t.Fatalf("sample = %+v", sample)
	}
}

func TestLoadRawTimeseriesPreservesRegisteredObjectFailure(t *testing.T) {
	_, cacheRoot := isolateTelemetryClientRoots(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "cloud", "/tmp/project", "python train.py", "train")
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
	samples := []db.TimeseriesSample{{Ts: 1, CPUPct: 5}, {Ts: 2, CPUPct: 6}}
	if err := db.InsertTimeseries(database, jobID, samples); err != nil {
		t.Fatal(err)
	}
	raw := []byte("{\"ts\":1,\"cpu_pct\":5}\n{\"ts\":2,\"cpu_pct\":6}\n")
	store := telemetryarchive.NewMemoryStore()
	stream, err := telemetryarchive.DecodeTimeseries(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.PublishTimeseries(context.Background(), database, store, jobID, runID, stream, ""); err != nil {
		t.Fatal(err)
	}
	useTelemetryObjectStore(t, store)

	first, source, err := loadRawTimeseries(database, jobID, runID)
	if err != nil || source != telemetryarchive.SourceR2 || string(rawObjectBytes(t, first)) != string(raw) {
		t.Fatalf("first read from %q: %v", source, err)
	}
	if err := first.Close(); err != nil {
		t.Fatalf("close first read: %v", err)
	}
	cached, source, err := loadRawTimeseries(database, jobID, runID)
	if err != nil || source != telemetryarchive.SourceCache {
		t.Fatalf("cached read from %q, %v", source, err)
	}
	if err := cached.Close(); err != nil {
		t.Fatalf("close cached read: %v", err)
	}

	// After OS eviction, an R2 outage is reported, not hidden behind other
	// data or an empty result.
	if err := os.RemoveAll(cacheRoot); err != nil {
		t.Fatal(err)
	}
	failing := telemetryarchive.NewMemoryStore()
	failing.GetErr = telemetryarchive.ErrSimulatedTransport
	useTelemetryObjectStore(t, failing)
	if outage, source, err := loadRawTimeseries(database, jobID, runID); !errors.Is(err, telemetryarchive.ErrSimulatedTransport) {
		t.Fatalf("read during R2 outage from %q, %v", source, err)
	} else if outage != nil {
		t.Fatalf("outage read exposed %+v", outage)
	}

	useTelemetryObjectStore(t, store)
	refetched, source, err := loadRawTimeseries(database, jobID, runID)
	if err != nil || source != telemetryarchive.SourceR2 || string(rawObjectBytes(t, refetched)) != string(raw) {
		t.Fatalf("refetch after outage from %q: %v", source, err)
	}
	if err := refetched.Close(); err != nil {
		t.Fatalf("close refetched read: %v", err)
	}
}
