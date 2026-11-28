package db

import (
	"testing"

	"github.com/osteele/weft/internal/hosttelemetry"
)

func TestInsertAndSummarizeTelemetry(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueued(database, "host1", "/tmp/project", "python train.py", "test")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning: %v", err)
	}
	meta := &JobMetadata{
		Resource: &ResourceUsage{GPUDevices: "0,1"},
	}
	if err := SetJobMetadata(database, jobID, meta); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if err := RecordCompletionByID(database, jobID, 0, job.StartTime+2); err != nil {
		t.Fatalf("RecordCompletionByID: %v", err)
	}

	samples := []TelemetrySample{
		{
			Ts:           1000,
			ElapsedS:     0,
			ProcCPUUserS: 0.4,
			ProcCPUSysS:  0.1,
			ProcRSSKB:    1000,
			GPUs: []TelemetryGPUSample{
				{
					GPUIndex:       "0",
					GPUName:        "A100",
					GPUMemUsedMiB:  100,
					GPUUtilPct:     telemetryFloat64Ptr(50),
					GPUMemUtilPct:  telemetryFloat64Ptr(25),
					GPUSMClockMHz:  telemetryUint32Ptr(1200),
					GPUMemClockMHz: telemetryUint32Ptr(1500),
				},
			},
		},
		{
			Ts:           1001,
			ElapsedS:     1,
			ProcCPUUserS: 0.8,
			ProcCPUSysS:  0.2,
			ProcRSSKB:    2000,
			GPUs: []TelemetryGPUSample{
				{
					GPUIndex:       "0",
					GPUName:        "A100",
					GPUMemUsedMiB:  120,
					GPUUtilPct:     telemetryFloat64Ptr(100),
					GPUMemUtilPct:  telemetryFloat64Ptr(50),
					GPUSMClockMHz:  telemetryUint32Ptr(1400),
					GPUMemClockMHz: telemetryUint32Ptr(1600),
				},
				{
					GPUIndex:      "1",
					GPUName:       "A100",
					GPUMemUsedMiB: 80,
					GPUSMClockMHz: telemetryUint32Ptr(1000),
				},
			},
		},
	}
	if err := InsertTelemetrySamples(database, jobID, samples); err != nil {
		t.Fatalf("InsertTelemetrySamples: %v", err)
	}
	if err := RefreshJobTelemetrySummary(database, jobID); err != nil {
		t.Fatalf("RefreshJobTelemetrySummary: %v", err)
	}

	updated, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID updated: %v", err)
	}
	if updated.Metadata == nil || updated.Metadata.Telemetry == nil {
		t.Fatalf("expected telemetry summary in metadata, got %+v", updated.Metadata)
	}
	summary := updated.Metadata.Telemetry
	if summary.CPUCoreSeconds != 1.0 {
		t.Fatalf("cpu_core_seconds = %v, want 1.0", summary.CPUCoreSeconds)
	}
	if summary.MeanCPUCores != 0.5 {
		t.Fatalf("mean_cpu_cores = %v, want 0.5", summary.MeanCPUCores)
	}
	if summary.MaxRSSKB != 2000 {
		t.Fatalf("max_rss_kb = %d, want 2000", summary.MaxRSSKB)
	}
	if len(summary.AssignedGPUIndices) != 2 || summary.AssignedGPUIndices[0] != "0" || summary.AssignedGPUIndices[1] != "1" {
		t.Fatalf("assigned_gpu_indices = %v", summary.AssignedGPUIndices)
	}
	if len(summary.GPUs) != 2 {
		t.Fatalf("gpu summary count = %d, want 2", len(summary.GPUs))
	}
	if got := summary.GPUs[0]; got.GPUSMClockMinMHz == nil || *got.GPUSMClockMinMHz != 1200 ||
		got.GPUSMClockMaxMHz == nil || *got.GPUSMClockMaxMHz != 1400 ||
		got.GPUSMClockMeanMHz == nil || *got.GPUSMClockMeanMHz != 1300 {
		t.Fatalf("GPU 0 SM clock summary = %+v, want 1200/1400/1300", got)
	}
	if got := summary.GPUs[0]; got.GPUMemClockMinMHz == nil || *got.GPUMemClockMinMHz != 1500 ||
		got.GPUMemClockMaxMHz == nil || *got.GPUMemClockMaxMHz != 1600 ||
		got.GPUMemClockMeanMHz == nil || *got.GPUMemClockMeanMHz != 1550 {
		t.Fatalf("GPU 0 memory clock summary = %+v, want 1500/1600/1550", got)
	}
	if got := summary.GPUs[1]; got.GPUSMClockMinMHz == nil || *got.GPUSMClockMinMHz != 1000 || got.GPUMemClockMaxMHz != nil {
		t.Fatalf("GPU 1 partial clock summary = %+v, want SM=1000 and absent memory clock", got)
	}

	got, err := GetTelemetryByRun(database, *updated.LatestRunID)
	if err != nil {
		t.Fatalf("GetTelemetryByRun: %v", err)
	}
	if len(got) != 2 || len(got[1].GPUs) != 2 {
		t.Fatalf("telemetry rows = %+v", got)
	}
}

func telemetryFloat64Ptr(value float64) *float64 {
	return &value
}

// Every sample's GPU rows must survive the join, not just the last one's.
// The GPU rows are attached to the sample slice after it is fully built, so a
// join that holds pointers taken during the build attaches rows to backing
// arrays that append has already discarded, and the earlier samples come back
// with no GPUs at all.
func TestGetTelemetryByRunAttachesGPUsToEverySample(t *testing.T) {
	database := SetupTestDB(t)

	jobID, err := RecordQueued(database, "host1", "/tmp/project", "python train.py", "test")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning: %v", err)
	}

	// Enough samples that the slice reallocates several times while growing.
	const sampleCount = 8
	var samples []TelemetrySample
	for i := range sampleCount {
		samples = append(samples, TelemetrySample{
			Ts:       int64(1000 + i),
			ElapsedS: float64(i),
			GPUs: []TelemetryGPUSample{{
				GPUIndex:      "0",
				GPUName:       "A100",
				GPUMemUsedMiB: 100 + i,
				GPUUtilPct:    telemetryFloat64Ptr(float64(i)),
				GPUSMClockMHz: telemetryUint32Ptr(uint32(1200 + i)),
			}},
		})
	}
	if err := InsertTelemetrySamples(database, jobID, samples); err != nil {
		t.Fatalf("InsertTelemetrySamples: %v", err)
	}

	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LatestRunID == nil {
		t.Fatal("LatestRunID = nil, want a run")
	}
	got, err := GetTelemetryByRun(database, *job.LatestRunID)
	if err != nil {
		t.Fatalf("GetTelemetryByRun: %v", err)
	}
	if len(got) != sampleCount {
		t.Fatalf("samples = %d, want %d", len(got), sampleCount)
	}
	for i, s := range got {
		if len(s.GPUs) != 1 {
			t.Errorf("sample %d (ts=%d): GPUs = %d, want 1", i, s.Ts, len(s.GPUs))
			continue
		}
		if s.GPUs[0].GPUSMClockMHz == nil {
			t.Errorf("sample %d (ts=%d): clock absent", i, s.Ts)
		}
	}
}

func telemetryUint32Ptr(value uint32) *uint32 {
	return &value
}
func TestGPUThrottleReasonMaskPreservesMeasuredZeroAndBits(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp", "work", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	zero, highBit, maxUint := uint64(0), uint64(1)<<63, ^uint64(0)
	anchor := int64(1720000000000000000)
	samples := []TelemetrySample{
		{Ts: 1, GPUs: []TelemetryGPUSample{{GPUIndex: "0", GPUThrottleReasonsActive: &zero}}},
		{Ts: 2, GPUs: []TelemetryGPUSample{{GPUIndex: "0", GPUThrottleReasonsActive: &highBit,
			GPUECCCorrected: &maxUint, GPUECCUncorrected: &zero, GPUPCIeReplayCounter: &maxUint,
			GPUXidErrorsObserved: &zero, GPULastXid: &maxUint, GPUXidObservedSinceNano: &anchor,
			GPUObservations: []hosttelemetry.Observation{{Source: "nvml", Scope: "device", Status: "unsupported", Error: "not supported"}}}}},
	}
	if err := InsertTelemetrySamples(database, jobID, samples); err != nil {
		t.Fatal(err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job attempt: %+v, %v", job, err)
	}
	got, err := GetTelemetryByRun(database, *job.LatestRunID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].GPUs[0].GPUThrottleReasonsActive == nil || *got[0].GPUs[0].GPUThrottleReasonsActive != 0 {
		t.Fatalf("measured zero mask was lost: %+v", got)
	}
	if got[1].GPUs[0].GPUThrottleReasonsActive == nil || *got[1].GPUs[0].GPUThrottleReasonsActive != highBit {
		t.Fatalf("high mask bits were lost: %+v", got[1].GPUs[0])
	}
	gotGPU := got[1].GPUs[0]
	if gotGPU.GPUECCCorrected == nil || *gotGPU.GPUECCCorrected != maxUint ||
		gotGPU.GPUECCUncorrected == nil || *gotGPU.GPUECCUncorrected != 0 ||
		gotGPU.GPUPCIeReplayCounter == nil || *gotGPU.GPUPCIeReplayCounter != maxUint ||
		gotGPU.GPUXidErrorsObserved == nil || *gotGPU.GPUXidErrorsObserved != 0 ||
		gotGPU.GPULastXid == nil || *gotGPU.GPULastXid != maxUint ||
		gotGPU.GPUXidObservedSinceNano == nil || *gotGPU.GPUXidObservedSinceNano != anchor ||
		len(gotGPU.GPUObservations) != 1 || gotGPU.GPUObservations[0].Status != "unsupported" {
		t.Fatalf("GPU hardware observation fields did not round trip: %+v", gotGPU)
	}
}
func TestHostTelemetryAttemptScopedNanosecondIdempotencyAndOwnership(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp", "work", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	first, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	sample := hostDBSample(1_000_000_001, 1, 0)
	if err := InsertHostTelemetrySamples(database, jobID, first, []hosttelemetry.Sample{sample}); err != nil {
		t.Fatal(err)
	}
	changedDuplicate := hostDBSample(1_000_000_001, 9, 0)
	if err := InsertHostTelemetrySamples(database, jobID, first, []hosttelemetry.Sample{changedDuplicate}); err != nil {
		t.Fatal(err)
	}
	second, err := CreateAttempt(database, jobID, "host-alpha", nil, StatusRunning)
	if err != nil {
		t.Fatal(err)
	}
	wrongAttempt := hostDBSample(2_000_000_001, 3, 0)
	wrongAttempt.AttemptID = first
	if err := InsertHostTelemetrySamples(database, jobID, second, []hosttelemetry.Sample{wrongAttempt}); err == nil {
		t.Fatal("accepted a prior attempt's raw stream under the retry")
	}
	if err := InsertHostTelemetrySamples(database, jobID, second, []hosttelemetry.Sample{hostDBSample(1_000_000_001, 2, 0)}); err != nil {
		t.Fatal(err)
	}
	gotFirst, err := GetHostTelemetryByRun(database, first)
	if err != nil {
		t.Fatal(err)
	}
	gotSecond, err := GetHostTelemetryByRun(database, second)
	if err != nil {
		t.Fatal(err)
	}
	if len(gotFirst) != 1 || gotFirst[0].Host.Load1 == nil || *gotFirst[0].Host.Load1 != 1 {
		t.Fatalf("duplicate timestamp replaced first attempt sample: %+v", gotFirst)
	}
	if len(gotSecond) != 1 || gotSecond[0].Host.Load1 == nil || *gotSecond[0].Host.Load1 != 2 {
		t.Fatalf("retry shared samples with prior attempt: %+v", gotSecond)
	}
	if err := InsertHostTelemetrySamples(database, jobID+1, first, []hosttelemetry.Sample{sample}); err == nil {
		t.Fatal("accepted a sample under the wrong job owner")
	}
}
func TestHostTelemetryTerminalRowsRemainArchiveCandidatesUntilFinalized(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp", "work", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	runID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	sample := hostDBSample(2_000_000_000, 0, 0)
	if err := InsertHostTelemetrySamples(database, jobID, runID, []hosttelemetry.Sample{sample}); err != nil {
		t.Fatal(err)
	}
	if err := CloseAttempt(database, jobID, StatusCompleted, nil, 3); err != nil {
		t.Fatal(err)
	}
	candidates, err := ListTelemetryArchiveCandidates(database, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(candidates) != 1 || candidates[0].HostSamples != 1 {
		t.Fatalf("terminal host-only candidate = %+v", candidates)
	}
	present, err := AttemptHasRawTelemetryRows(database, runID)
	if err != nil || !present {
		t.Fatalf("host raw row presence = %v, %v", present, err)
	}
}

func hostDBSample(nano int64, load float64, pressure uint64) hosttelemetry.Sample {
	return hosttelemetry.Sample{
		Version: hosttelemetry.Version, Ts: nano / 1_000_000_000, TsUnixNano: nano,
		ElapsedS: float64(nano) / 1e9, ElapsedClock: "monotonic", CollectionDurationS: 0.01,
		Host:         hosttelemetry.HostObservation{Load1: &load, CPUPSI: &hosttelemetry.Pressure{SomeTotalUS: &pressure}},
		Observations: []hosttelemetry.Observation{{Source: "procfs", Scope: "host", Status: "observed"}},
	}
}

func TestInsertTelemetryFailureRollsBackSamples(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp", "work", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec("DROP TABLE job_telemetry_gpus"); err != nil {
		t.Fatal(err)
	}
	err = InsertTelemetrySamples(database, jobID, []TelemetrySample{{Ts: 1, GPUs: []TelemetryGPUSample{{GPUIndex: "0"}}}})
	if err == nil {
		t.Fatal("GPU storage failure was not returned")
	}
	var samples int
	if err := database.QueryRow("SELECT COUNT(*) FROM job_telemetry_samples WHERE job_id = ?", jobID).Scan(&samples); err != nil {
		t.Fatal(err)
	}
	if samples != 0 {
		t.Fatalf("GPU storage failure left %d partially committed samples", samples)
	}
}
