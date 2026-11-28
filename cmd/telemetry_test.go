package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
	"github.com/osteele/weft/internal/telemetryarchive"
)

// publishRichSamplesForTest encodes samples as a producer stream and
// publishes and finalizes exactly those bytes.
func publishRichSamplesForTest(t *testing.T, database *sql.DB, store telemetryarchive.ObjectStore, jobID, runID int64, samples []db.TelemetrySample) {
	t.Helper()
	raw, err := telemetryarchive.EncodeRich(samples)
	if err != nil {
		t.Fatal(err)
	}
	stream, err := telemetryarchive.DecodeRich(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.PublishRich(context.Background(), database, store, jobID, runID, stream); err != nil {
		t.Fatal(err)
	}
}

func TestCollectTelemetryOutputReadsArchivedRollupAndRawObject(t *testing.T) {
	isolateTelemetryClientRoots(t)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryObjectStore(t, store)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host1", "/tmp/project", "python train.py", "test")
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
	samples := []db.TelemetrySample{{
		Ts: 10, ElapsedS: 1, ProcRSSKB: 42,
		GPUs: []db.TelemetryGPUSample{{GPUIndex: "0", GPUUtilPct: float64PtrTelemetry(75)}},
	}}
	if err := db.InsertTelemetrySamples(database, jobID, samples); err != nil {
		t.Fatal(err)
	}
	publishRichSamplesForTest(t, database, store, jobID, runID, samples)

	withoutRaw, err := collectTelemetryOutputForRun(database, jobID, runID, false)
	if err != nil {
		t.Fatal(err)
	}
	if withoutRaw.Samples != 1 || withoutRaw.Summary == nil || withoutRaw.RawSamples != nil {
		t.Fatalf("summary output = %+v", withoutRaw)
	}
	withRaw, err := collectTelemetryOutputForRun(database, jobID, runID, true)
	if err != nil {
		t.Fatal(err)
	}
	if withRaw.RawSamples == nil || len(*withRaw.RawSamples) != 1 || (*withRaw.RawSamples)[0].ProcRSSKB != 42 {
		t.Fatalf("raw output = %+v", withRaw.RawSamples)
	}
	if len(withRaw.RawObjects) != 1 || withRaw.RawObjects[0].Source != telemetryarchive.SourceR2 ||
		withRaw.RawObjects[0].AttemptID != runID || !withRaw.RawObjects[0].CompleteStream {
		t.Fatalf("raw provenance = %+v", withRaw.RawObjects)
	}
}

func TestCollectTelemetryOutputReportsMissingRawObjectInsteadOfEmptySamples(t *testing.T) {
	isolateTelemetryClientRoots(t)
	store := telemetryarchive.NewMemoryStore()
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host1", "/tmp/project", "python train.py", "test")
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
	samples := []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}}
	if err := db.InsertTelemetrySamples(database, jobID, samples); err != nil {
		t.Fatal(err)
	}
	publishRichSamplesForTest(t, database, store, jobID, runID, samples)
	// R2 is reachable but no longer holds the registered object.
	useTelemetryObjectStore(t, telemetryarchive.NewMemoryStore())
	if out, err := collectTelemetryOutputForRun(database, jobID, runID, true); err == nil {
		t.Fatalf("missing raw object read as %+v", out.RawSamples)
	}
	// Summaries do not depend on the raw object.
	if out, err := collectTelemetryOutputForRun(database, jobID, runID, false); err != nil || out.Samples != 1 {
		t.Fatalf("summary without raw = %+v, %v", out, err)
	}
}

func TestCollectTelemetryOutputUsesLatestRun(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "host1", "/tmp/project", "python train.py", "test")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning: %v", err)
	}
	oldAttemptID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID(old): %v", err)
	}

	oldTimeseries := []db.TimeseriesSample{{
		Ts:             1000,
		GPUUtilPct:     95,
		GPUMemUsedMiB:  900,
		GPUMemTotalMiB: 1000,
		GPUTempC:       88,
		GPUClockMHz:    1800,
	}}
	if err := db.InsertTimeseries(database, jobID, oldTimeseries); err != nil {
		t.Fatalf("InsertTimeseries(old): %v", err)
	}
	oldTelemetry := []db.TelemetrySample{{
		Ts:        1000,
		ElapsedS:  0,
		ProcRSSKB: 5000,
		GPUs: []db.TelemetryGPUSample{{
			GPUIndex:      "0",
			GPUName:       "A100",
			GPUMemUsedMiB: 900,
			GPUUtilPct:    float64PtrTelemetry(95),
		}},
	}}
	if err := db.InsertTelemetrySamples(database, jobID, oldTelemetry); err != nil {
		t.Fatalf("InsertTelemetrySamples(old): %v", err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusFailed, nil, 1100); err != nil {
		t.Fatalf("CloseAttempt(old): %v", err)
	}

	newAttemptID, err := db.CreateAttempt(database, jobID, "host1", nil, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning(new): %v", err)
	}

	newTimeseries := []db.TimeseriesSample{{
		Ts:             2000,
		GPUUtilPct:     40,
		GPUMemUsedMiB:  120,
		GPUMemTotalMiB: 1000,
		GPUTempC:       65,
		GPUClockMHz:    1200,
	}}
	if err := db.InsertTimeseries(database, jobID, newTimeseries); err != nil {
		t.Fatalf("InsertTimeseries(new): %v", err)
	}
	newTelemetry := []db.TelemetrySample{
		{
			Ts:        2000,
			ElapsedS:  0,
			ProcRSSKB: 1000,
			GPUs: []db.TelemetryGPUSample{{
				GPUIndex:       "0",
				GPUName:        "H100",
				GPUMemUsedMiB:  120,
				GPUUtilPct:     float64PtrTelemetry(40),
				GPUMemUtilPct:  float64PtrTelemetry(12),
				GPUSMClockMHz:  uint32PtrTelemetry(1200),
				GPUMemClockMHz: uint32PtrTelemetry(1500),
			}},
		},
		{
			Ts:        2001,
			ElapsedS:  1,
			ProcRSSKB: 1100,
			GPUs: []db.TelemetryGPUSample{{
				GPUIndex:       "0",
				GPUName:        "H100",
				GPUMemUsedMiB:  150,
				GPUUtilPct:     float64PtrTelemetry(60),
				GPUMemUtilPct:  float64PtrTelemetry(15),
				GPUSMClockMHz:  uint32PtrTelemetry(1400),
				GPUMemClockMHz: uint32PtrTelemetry(1600),
			}},
		},
	}
	if err := db.InsertTelemetrySamples(database, jobID, newTelemetry); err != nil {
		t.Fatalf("InsertTelemetrySamples(new): %v", err)
	}

	out, err := collectTelemetryOutput(database, jobID)
	if err != nil {
		t.Fatalf("collectTelemetryOutput: %v", err)
	}
	if out.AttemptID != newAttemptID {
		t.Fatalf("AttemptID = %d, want %d", out.AttemptID, newAttemptID)
	}
	if out.TimeMin != 2000 || out.TimeMax != 2001 {
		t.Fatalf("time range = %d..%d, want 2000..2001", out.TimeMin, out.TimeMax)
	}
	if out.GPU == nil {
		t.Fatal("GPU stats = nil, want latest-run stats")
	}
	if out.GPU.MemPeakMiB == nil || *out.GPU.MemPeakMiB != 120 {
		t.Fatalf("GPU.MemPeakMiB = %v, want 120", out.GPU.MemPeakMiB)
	}
	if out.GPU.TempMax == nil || *out.GPU.TempMax != 65 {
		t.Fatalf("GPU.TempMax = %v, want 65", out.GPU.TempMax)
	}
	if out.Summary == nil || len(out.Summary.GPUs) != 1 {
		t.Fatalf("Summary = %+v, want one GPU summary", out.Summary)
	}
	if out.Summary.GPUs[0].GPUPeakMemMiB != 150 {
		t.Fatalf("Summary peak mem = %d, want 150", out.Summary.GPUs[0].GPUPeakMemMiB)
	}
	if got := out.Summary.GPUs[0]; got.GPUSMClockMinMHz == nil || *got.GPUSMClockMinMHz != 1200 || got.GPUMemClockMaxMHz == nil || *got.GPUMemClockMaxMHz != 1600 {
		t.Fatalf("Summary clocks = %+v, want SM min 1200 and memory max 1600", got)
	}
	payload, err := json.Marshal(out)
	if err != nil {
		t.Fatalf("marshal telemetry output: %v", err)
	}
	for _, field := range []string{`"gpu_sm_clock_min_mhz":1200`, `"gpu_mem_clock_max_mhz":1600`} {
		if !strings.Contains(string(payload), field) {
			t.Errorf("JSON output missing %s: %s", field, payload)
		}
	}

	selected, err := collectTelemetryOutputForRun(database, jobID, oldAttemptID, true)
	if err != nil {
		t.Fatalf("collectTelemetryOutputForRun: %v", err)
	}
	if selected.AttemptID != oldAttemptID {
		t.Fatalf("selected AttemptID = %d, want %d", selected.AttemptID, oldAttemptID)
	}
	if selected.RawSamples == nil || len(*selected.RawSamples) != 1 {
		t.Fatalf("selected RawSamples = %+v, want one sample", selected.RawSamples)
	}
	if got := (*selected.RawSamples)[0]; got.Ts != 1000 || len(got.GPUs) != 1 || got.GPUs[0].GPUName != "A100" {
		t.Fatalf("selected raw sample = %+v, want old attempt's A100 sample", got)
	}
	selectedPayload, err := json.Marshal(selected)
	if err != nil {
		t.Fatalf("marshal selected telemetry output: %v", err)
	}
	if !strings.Contains(string(selectedPayload), `"raw_samples":[{"ts":1000`) {
		t.Fatalf("selected JSON missing raw samples: %s", selectedPayload)
	}
}

func TestCollectTelemetryOutputForRunRejectsAnotherJobsAttempt(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "host1", "/tmp/project", "python train.py", "test")
	if err != nil {
		t.Fatalf("RecordQueued(first): %v", err)
	}
	otherJobID, err := db.RecordQueued(database, "host2", "/tmp/project", "python eval.py", "test")
	if err != nil {
		t.Fatalf("RecordQueued(other): %v", err)
	}
	otherRunID, err := db.GetLatestAttemptID(database, otherJobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID(other): %v", err)
	}

	_, err = collectTelemetryOutputForRun(database, jobID, otherRunID, true)
	if err == nil || !strings.Contains(err.Error(), "does not belong") {
		t.Fatalf("error = %v, want attempt ownership error", err)
	}
}

func TestFormatDeviceTelemetryPartsIncludesClockRanges(t *testing.T) {
	parts := formatDeviceTelemetryParts(db.JobTelemetryDeviceSummary{
		GPUSMClockMinMHz:   intPtrTelemetry(1200),
		GPUSMClockMaxMHz:   intPtrTelemetry(1400),
		GPUSMClockMeanMHz:  float64PtrTelemetry(1300),
		GPUMemClockMinMHz:  intPtrTelemetry(1500),
		GPUMemClockMaxMHz:  intPtrTelemetry(1600),
		GPUMemClockMeanMHz: float64PtrTelemetry(1550),
	})
	want := "SM clock 1200–1400 MHz (mean 1300 MHz), memory clock 1500–1600 MHz (mean 1550 MHz)"
	if got := strings.Join(parts, ", "); got != want {
		t.Fatalf("parts = %q, want %q", got, want)
	}
}

func float64PtrTelemetry(value float64) *float64 {
	return &value
}

func intPtrTelemetry(value int) *int {
	return &value
}

func uint32PtrTelemetry(value uint32) *uint32 {
	return &value
}
func TestCollectTelemetryOutputReadsArchivedHostStreamForRequestedAttempt(t *testing.T) {
	isolateTelemetryClientRoots(t)
	store := telemetryarchive.NewMemoryStore()
	useTelemetryObjectStore(t, store)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "work", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	first, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	load := float64(0)
	zero := uint64(0)
	firstSample := hosttelemetry.Sample{
		Version: hosttelemetry.Version, Ts: 101, TsUnixNano: 101_000_000_001, ElapsedS: 0,
		ElapsedClock: "monotonic", CollectionDurationS: .02,
		Host: hosttelemetry.HostObservation{Load1: &load, CPUPSI: &hosttelemetry.Pressure{SomeTotalUS: &zero}},
		Observations: []hosttelemetry.Observation{{Source: "procfs", Scope: "host", Status: "observed"},
			{Source: "cgroup", Scope: "job", Status: "unavailable", Error: "permission denied"}},
	}
	if err := db.InsertHostTelemetrySamples(database, jobID, first, []hosttelemetry.Sample{firstSample}); err != nil {
		t.Fatal(err)
	}
	raw, err := telemetryarchive.EncodeHost([]hosttelemetry.Sample{firstSample})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusFailed, nil, 102); err != nil {
		t.Fatal(err)
	}
	stream, err := telemetryarchive.DecodeHost(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := telemetryarchive.PublishHost(context.Background(), store, jobID, first, stream)
	if err != nil {
		t.Fatal(err)
	}
	if err := telemetryarchive.FinalizeHost(context.Background(), database, jobID, first, stream, receipt); err != nil {
		t.Fatal(err)
	}
	second, err := db.CreateAttempt(database, jobID, "host-alpha", nil, db.StatusRunning)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	secondSample := firstSample
	secondSample.Ts, secondSample.TsUnixNano, secondSample.ElapsedS = 201, 201_000_000_001, 3
	otherLoad := float64(9)
	secondSample.Host.Load1 = &otherLoad
	if err := db.InsertHostTelemetrySamples(database, jobID, second, []hosttelemetry.Sample{secondSample}); err != nil {
		t.Fatal(err)
	}

	out, err := collectTelemetryOutputForRun(database, jobID, first, true)
	if err != nil {
		t.Fatal(err)
	}
	host := out.HostTelemetry
	if host == nil || !host.Observed || host.SampleCount != 1 || host.TimeMin == nil || *host.TimeMin != 101 ||
		host.CoverageS == nil || *host.CoverageS != 0 || host.RawSamples == nil || len(*host.RawSamples) != 1 {
		t.Fatalf("host telemetry output = %+v", host)
	}
	got := (*host.RawSamples)[0]
	if got.TsUnixNano != firstSample.TsUnixNano || got.Host.Load1 == nil || *got.Host.Load1 != 0 ||
		got.Host.CPUPSI == nil || got.Host.CPUPSI.SomeTotalUS == nil || *got.Host.CPUPSI.SomeTotalUS != 0 {
		t.Fatalf("archived measured-zero sample = %+v", got)
	}
	if len(host.ObservationErrors) != 1 || host.ObservationErrors[0].Error != "permission denied" {
		t.Fatalf("collection errors = %+v", host.ObservationErrors)
	}
	payload, err := json.Marshal(out)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(payload), `"host_telemetry":{"version":1,"status":"observed","observed":true`) ||
		!strings.Contains(string(payload), `"raw_samples":[{"version":1`) {
		t.Fatalf("host telemetry JSON missing additive stream: %s", payload)
	}
}

func TestCollectTelemetryOutputMarksMissingHostObservationsUnknown(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "work", "test")
	if err != nil {
		t.Fatal(err)
	}
	out, err := collectTelemetryOutputForRun(database, jobID, 0, true)
	if err != nil {
		t.Fatal(err)
	}
	if out.HostTelemetry == nil || out.HostTelemetry.Status != "not_observed" || out.HostTelemetry.Observed ||
		out.HostTelemetry.SampleCount != 0 || out.HostTelemetry.TimeMin != nil ||
		out.HostTelemetry.RawSamples == nil || len(*out.HostTelemetry.RawSamples) != 0 {
		t.Fatalf("missing host observations were not represented as unknown: %+v", out.HostTelemetry)
	}
}
