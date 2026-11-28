package db

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/hosttelemetry"
)

// TelemetrySample represents one raw telemetry sample for a job run.
type TelemetrySample struct {
	JobRunID         *int64               `json:"-"`
	Ts               int64                `json:"ts"`
	ElapsedS         float64              `json:"elapsed_s,omitempty"`
	ProcCPUUserS     float64              `json:"proc_cpu_user_s,omitempty"`
	ProcCPUSysS      float64              `json:"proc_cpu_sys_s,omitempty"`
	ProcRSSKB        int64                `json:"proc_rss_kb,omitempty"`
	HostCPUUtilPct   *float64             `json:"host_cpu_util_pct,omitempty"`
	ProcDiskReadBPS  *float64             `json:"proc_disk_read_bps,omitempty"`
	ProcDiskWriteBPS *float64             `json:"proc_disk_write_bps,omitempty"`
	ProcNetRxBPS     *float64             `json:"proc_net_rx_bps,omitempty"`
	ProcNetTxBPS     *float64             `json:"proc_net_tx_bps,omitempty"`
	GPUs             []TelemetryGPUSample `json:"gpus,omitempty"`
}

// TelemetryGPUSample represents one GPU's telemetry at a timestamp.
type TelemetryGPUSample struct {
	GPUIndex                 string                      `json:"gpu_index"`
	GPUName                  string                      `json:"gpu_name,omitempty"`
	GPUMemUsedMiB            int                         `json:"gpu_mem_used_mib,omitempty"`
	GPUUtilPct               *float64                    `json:"gpu_util_pct,omitempty"`
	GPUMemUtilPct            *float64                    `json:"gpu_mem_util_pct,omitempty"`
	GPUPowerW                *float64                    `json:"gpu_power_w,omitempty"`
	GPUPCIeTxMiBS            *float64                    `json:"gpu_pcie_tx_mib_s,omitempty"`
	GPUPCIeRxMiBS            *float64                    `json:"gpu_pcie_rx_mib_s,omitempty"`
	GPUSMClockMHz            *uint32                     `json:"gpu_sm_clock_mhz,omitempty"`
	GPUMemClockMHz           *uint32                     `json:"gpu_mem_clock_mhz,omitempty"`
	GPUThrottleReasonsActive *uint64                     `json:"gpu_throttle_reasons_active,omitempty"`
	GPUECCCorrected          *uint64                     `json:"gpu_ecc_corrected_volatile,omitempty"`
	GPUECCUncorrected        *uint64                     `json:"gpu_ecc_uncorrected_volatile,omitempty"`
	GPUPCIeReplayCounter     *uint64                     `json:"gpu_pcie_replay_counter,omitempty"`
	GPUXidErrorsObserved     *uint64                     `json:"gpu_xid_errors_observed,omitempty"`
	GPULastXid               *uint64                     `json:"gpu_last_xid,omitempty"`
	GPUXidObservedSinceNano  *int64                      `json:"gpu_xid_observed_since_unix_nano,omitempty"`
	GPUObservations          []hosttelemetry.Observation `json:"gpu_observations,omitempty"`
}

// RichTelemetryRollup is the compact per-attempt representation retained in
// SQLite after the raw telemetry stream has moved to durable object storage.
type RichTelemetryRollup struct {
	JobID       int64
	AttemptID   int64
	SampleCount int
	TSMin       int64
	TSMax       int64
	Summary     *JobTelemetrySummary
	GPUStats    *GPUTelemetryStats
}

// BuildRichTelemetryRollup derives every value needed by ordinary telemetry
// and job-info reads, so those surfaces do not need the raw stream.
func BuildRichTelemetryRollup(jobID, attemptID int64, samples []TelemetrySample, wallDuration float64, assignedGPUIndices []string) *RichTelemetryRollup {
	if len(samples) == 0 {
		return nil
	}
	ordered := append([]TelemetrySample(nil), samples...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i].Ts < ordered[j].Ts })
	return &RichTelemetryRollup{
		JobID:       jobID,
		AttemptID:   attemptID,
		SampleCount: len(ordered),
		TSMin:       ordered[0].Ts,
		TSMax:       ordered[len(ordered)-1].Ts,
		Summary:     SummarizeTelemetry(ordered, wallDuration, assignedGPUIndices),
		GPUStats:    ComputeGPUTelemetryStatsFromGPUSamples(ordered),
	}
}

// BuildRichTelemetryRollupForJob resolves attempt-scoped duration and device
// assignments before deriving a rollup. Historical attempts must not inherit a
// later retry's wall-clock bounds. Pass a *sql.Tx to resolve them from the
// same transaction that stores the rollup.
func BuildRichTelemetryRollupForJob(database dbExecer, jobID, attemptID int64, samples []TelemetrySample) (*RichTelemetryRollup, error) {
	job, err := scanJob(database.QueryRow(fmt.Sprintf(`SELECT %s FROM job_status WHERE id = ?`, jobSelectColumns), jobID))
	if err != nil {
		return nil, err
	}
	if job == nil {
		return nil, fmt.Errorf("job %d not found", jobID)
	}
	// Only the job's own, non-abandoned attempt supplies wall-clock bounds.
	var wallDuration float64
	var startTime, endTime sql.NullInt64
	err = database.QueryRow(`SELECT start_time, end_time FROM job_attempts
		WHERE id = ? AND job_id = ? AND abandoned_at IS NULL`, attemptID, jobID).Scan(&startTime, &endTime)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return nil, fmt.Errorf("resolve attempt %d bounds: %w", attemptID, err)
	}
	if startTime.Valid && endTime.Valid && endTime.Int64 > startTime.Int64 {
		wallDuration = float64(endTime.Int64 - startTime.Int64)
	}
	var assigned []string
	if job.Metadata != nil && job.Metadata.Resource != nil {
		assigned = splitCSVStrings(job.Metadata.Resource.GPUDevices)
	}
	return BuildRichTelemetryRollup(jobID, attemptID, samples, wallDuration, assigned), nil
}

// UpsertRichTelemetryRollup stores the per-attempt rollup. It is a single
// statement; pass a *sql.Tx to make it part of a larger unit.
func UpsertRichTelemetryRollup(database dbExecer, rollup *RichTelemetryRollup) error {
	if rollup == nil || rollup.AttemptID == 0 || rollup.Summary == nil {
		return nil
	}
	summaryJSON, err := json.Marshal(rollup.Summary)
	if err != nil {
		return fmt.Errorf("encode rich telemetry summary: %w", err)
	}
	var gpuJSON interface{}
	if rollup.GPUStats != nil {
		data, err := json.Marshal(rollup.GPUStats)
		if err != nil {
			return fmt.Errorf("encode rich GPU telemetry summary: %w", err)
		}
		gpuJSON = string(data)
	}
	_, err = database.Exec(`
		INSERT INTO job_telemetry_summaries (
			job_id, attempt_id, sample_count, ts_min, ts_max,
			summary_json, gpu_stats_json, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(attempt_id) DO UPDATE SET
			job_id = excluded.job_id,
			sample_count = excluded.sample_count,
			ts_min = excluded.ts_min,
			ts_max = excluded.ts_max,
			summary_json = excluded.summary_json,
			gpu_stats_json = excluded.gpu_stats_json,
			updated_at = excluded.updated_at`,
		rollup.JobID, rollup.AttemptID, rollup.SampleCount, rollup.TSMin, rollup.TSMax,
		string(summaryJSON), gpuJSON, time.Now().Unix())
	if err != nil {
		return fmt.Errorf("upsert rich telemetry summary: %w", err)
	}
	return nil
}

func GetRichTelemetryRollup(database *sql.DB, attemptID int64) (*RichTelemetryRollup, error) {
	row := database.QueryRow(`
		SELECT job_id, attempt_id, sample_count, ts_min, ts_max,
		       summary_json, gpu_stats_json
		  FROM job_telemetry_summaries
		 WHERE attempt_id = ?`, attemptID)
	var rollup RichTelemetryRollup
	var summaryJSON string
	var gpuJSON sql.NullString
	if err := row.Scan(&rollup.JobID, &rollup.AttemptID, &rollup.SampleCount,
		&rollup.TSMin, &rollup.TSMax, &summaryJSON, &gpuJSON); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get rich telemetry summary: %w", err)
	}
	if err := json.Unmarshal([]byte(summaryJSON), &rollup.Summary); err != nil {
		return nil, fmt.Errorf("decode rich telemetry summary: %w", err)
	}
	if gpuJSON.Valid && strings.TrimSpace(gpuJSON.String) != "" {
		if err := json.Unmarshal([]byte(gpuJSON.String), &rollup.GPUStats); err != nil {
			return nil, fmt.Errorf("decode rich GPU telemetry summary: %w", err)
		}
	}
	return &rollup, nil
}

// InsertTelemetrySamples bulk-inserts telemetry for a job's latest run.
func InsertTelemetrySamples(database *sql.DB, jobID int64, samples []TelemetrySample) error {
	if len(samples) == 0 {
		return nil
	}
	runID, err := latestRunIDForJob(database, jobID)
	if err != nil {
		return fmt.Errorf("resolve latest run: %w", err)
	}
	if runID == nil {
		return nil
	}
	return InsertTelemetrySamplesForRun(database, jobID, *runID, samples)
}

// InsertTelemetrySamplesForRun bulk-inserts telemetry for one exact attempt.
// Samples already stored for the attempt at the same timestamp are kept.
func InsertTelemetrySamplesForRun(database *sql.DB, jobID, runID int64, samples []TelemetrySample) error {
	if len(samples) == 0 {
		return nil
	}
	tx, err := database.Begin()
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	sampleStmt, err := tx.Prepare(`
		INSERT OR IGNORE INTO job_telemetry_samples (
			job_id, attempt_id, ts, elapsed_s, proc_cpu_user_s, proc_cpu_sys_s, proc_rss_kb,
			host_cpu_util_pct, proc_disk_read_bps, proc_disk_write_bps, proc_net_rx_bps, proc_net_tx_bps
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return fmt.Errorf("prepare sample insert: %w", err)
	}
	defer sampleStmt.Close()

	gpuStmt, err := tx.Prepare(`
		INSERT OR IGNORE INTO job_telemetry_gpus (
			job_id, attempt_id, ts, gpu_index, gpu_name, gpu_mem_used_mib, gpu_util_pct,
			gpu_mem_util_pct, gpu_power_w, gpu_pcie_tx_mib_s, gpu_pcie_rx_mib_s,
			gpu_sm_clock_mhz, gpu_mem_clock_mhz, gpu_throttle_reasons_active,
			gpu_ecc_corrected_volatile, gpu_ecc_uncorrected_volatile, gpu_pcie_replay_counter,
			gpu_xid_errors_observed, gpu_last_xid, gpu_xid_observed_since_unix_nano, gpu_observations_json
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
	`)
	if err != nil {
		return fmt.Errorf("prepare gpu insert: %w", err)
	}
	defer gpuStmt.Close()

	for _, sample := range samples {
		if _, err := sampleStmt.Exec(
			jobID, runID, sample.Ts, sample.ElapsedS, sample.ProcCPUUserS, sample.ProcCPUSysS, sample.ProcRSSKB,
			nullableFloatPtr(sample.HostCPUUtilPct), nullableFloatPtr(sample.ProcDiskReadBPS), nullableFloatPtr(sample.ProcDiskWriteBPS),
			nullableFloatPtr(sample.ProcNetRxBPS), nullableFloatPtr(sample.ProcNetTxBPS),
		); err != nil {
			return fmt.Errorf("insert telemetry sample: %w", err)
		}
		for _, gpu := range sample.GPUs {
			observationsJSON, err := marshalGPUObservations(gpu.GPUObservations)
			if err != nil {
				return err
			}
			if _, err := gpuStmt.Exec(
				jobID, runID, sample.Ts, gpu.GPUIndex, nullIfEmpty(gpu.GPUName), gpu.GPUMemUsedMiB,
				nullableFloatPtr(gpu.GPUUtilPct), nullableFloatPtr(gpu.GPUMemUtilPct), nullableFloatPtr(gpu.GPUPowerW),
				nullableFloatPtr(gpu.GPUPCIeTxMiBS), nullableFloatPtr(gpu.GPUPCIeRxMiBS), nullUint32(gpu.GPUSMClockMHz),
				nullUint32(gpu.GPUMemClockMHz), nullableUint64Text(gpu.GPUThrottleReasonsActive),
				nullableUint64Text(gpu.GPUECCCorrected), nullableUint64Text(gpu.GPUECCUncorrected),
				nullableUint64Text(gpu.GPUPCIeReplayCounter), nullableUint64Text(gpu.GPUXidErrorsObserved),
				nullableUint64Text(gpu.GPULastXid), nullableInt64(gpu.GPUXidObservedSinceNano), observationsJSON,
			); err != nil {
				return fmt.Errorf("insert telemetry gpu sample: %w", err)
			}
		}
	}

	return tx.Commit()
}

// GetTelemetryByRun reads all raw telemetry for a run, ordered by time. Pass
// a *sql.Tx to read inside a write transaction; the process-sample result set
// is closed before the GPU query runs on the same connection.
func GetTelemetryByRun(database dbQuerier, runID int64) ([]TelemetrySample, error) {
	samples, err := queryTelemetrySamples(database, runID)
	if err != nil {
		return nil, err
	}
	if err := attachTelemetryGPUs(database, runID, samples); err != nil {
		return nil, err
	}
	return samples, nil
}

func queryTelemetrySamples(database dbQuerier, runID int64) ([]TelemetrySample, error) {
	rows, err := database.Query(`
		SELECT attempt_id, ts, elapsed_s, proc_cpu_user_s, proc_cpu_sys_s, proc_rss_kb,
		       host_cpu_util_pct, proc_disk_read_bps, proc_disk_write_bps, proc_net_rx_bps, proc_net_tx_bps
		FROM job_telemetry_samples
		WHERE attempt_id = ?
		ORDER BY ts ASC
	`, runID)
	if err != nil {
		return nil, fmt.Errorf("query telemetry samples: %w", err)
	}
	defer rows.Close()

	var samples []TelemetrySample
	for rows.Next() {
		var (
			s                TelemetrySample
			jobRunID         sql.NullInt64
			hostCPUUtilPct   sql.NullFloat64
			procDiskReadBPS  sql.NullFloat64
			procDiskWriteBPS sql.NullFloat64
			procNetRxBPS     sql.NullFloat64
			procNetTxBPS     sql.NullFloat64
		)
		if err := rows.Scan(
			&jobRunID, &s.Ts, &s.ElapsedS, &s.ProcCPUUserS, &s.ProcCPUSysS, &s.ProcRSSKB,
			&hostCPUUtilPct, &procDiskReadBPS, &procDiskWriteBPS, &procNetRxBPS, &procNetTxBPS,
		); err != nil {
			return nil, fmt.Errorf("scan telemetry sample: %w", err)
		}
		if jobRunID.Valid {
			s.JobRunID = &jobRunID.Int64
		}
		s.HostCPUUtilPct = floatPtrFromNull(hostCPUUtilPct)
		s.ProcDiskReadBPS = floatPtrFromNull(procDiskReadBPS)
		s.ProcDiskWriteBPS = floatPtrFromNull(procDiskWriteBPS)
		s.ProcNetRxBPS = floatPtrFromNull(procNetRxBPS)
		s.ProcNetTxBPS = floatPtrFromNull(procNetTxBPS)
		samples = append(samples, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return samples, nil
}

// attachTelemetryGPUs appends each stored GPU row to the process sample with
// its timestamp. GPU rows without a process sample are not reported.
func attachTelemetryGPUs(database dbQuerier, runID int64, samples []TelemetrySample) error {
	// Indexed by position, not by pointer, so the lookup stays valid however
	// samples was grown.
	byTS := make(map[int64]int, len(samples))
	for i := range samples {
		byTS[samples[i].Ts] = i
	}
	gpuRows, err := database.Query(`
		SELECT ts, gpu_index, gpu_name, gpu_mem_used_mib, gpu_util_pct, gpu_mem_util_pct,
		       gpu_power_w, gpu_pcie_tx_mib_s, gpu_pcie_rx_mib_s, gpu_sm_clock_mhz,
		       gpu_mem_clock_mhz, gpu_throttle_reasons_active, gpu_ecc_corrected_volatile,
		       gpu_ecc_uncorrected_volatile, gpu_pcie_replay_counter, gpu_xid_errors_observed,
		       gpu_last_xid, gpu_xid_observed_since_unix_nano, gpu_observations_json
		FROM job_telemetry_gpus
		WHERE attempt_id = ?
		ORDER BY ts ASC, gpu_index ASC
	`, runID)
	if err != nil {
		return fmt.Errorf("query telemetry gpus: %w", err)
	}
	defer gpuRows.Close()

	for gpuRows.Next() {
		var (
			ts                  int64
			gpu                 TelemetryGPUSample
			gpuName             sql.NullString
			gpuUtilPct          sql.NullFloat64
			gpuMemUtilPct       sql.NullFloat64
			gpuPowerW           sql.NullFloat64
			gpuPCIeTxMiBS       sql.NullFloat64
			gpuPCIeRxMiBS       sql.NullFloat64
			gpuSMClockMHz       sql.NullInt64
			gpuMemClockMHz      sql.NullInt64
			gpuThrottleReason   sql.NullString
			gpuECCCorrected     sql.NullString
			gpuECCUncorrected   sql.NullString
			gpuPCIeReplay       sql.NullString
			gpuXidErrors        sql.NullString
			gpuLastXid          sql.NullString
			gpuXidObservedSince sql.NullInt64
			gpuObservationsJSON sql.NullString
		)
		if err := gpuRows.Scan(
			&ts, &gpu.GPUIndex, &gpuName, &gpu.GPUMemUsedMiB, &gpuUtilPct, &gpuMemUtilPct,
			&gpuPowerW, &gpuPCIeTxMiBS, &gpuPCIeRxMiBS, &gpuSMClockMHz, &gpuMemClockMHz,
			&gpuThrottleReason, &gpuECCCorrected, &gpuECCUncorrected, &gpuPCIeReplay, &gpuXidErrors,
			&gpuLastXid, &gpuXidObservedSince, &gpuObservationsJSON,
		); err != nil {
			return fmt.Errorf("scan telemetry gpu: %w", err)
		}
		if gpuName.Valid {
			gpu.GPUName = gpuName.String
		}
		gpu.GPUUtilPct = floatPtrFromNull(gpuUtilPct)
		gpu.GPUMemUtilPct = floatPtrFromNull(gpuMemUtilPct)
		gpu.GPUPowerW = floatPtrFromNull(gpuPowerW)
		gpu.GPUPCIeTxMiBS = floatPtrFromNull(gpuPCIeTxMiBS)
		gpu.GPUPCIeRxMiBS = floatPtrFromNull(gpuPCIeRxMiBS)
		gpu.GPUSMClockMHz = uint32PtrFromNull(gpuSMClockMHz)
		gpu.GPUMemClockMHz = uint32PtrFromNull(gpuMemClockMHz)
		if gpu.GPUThrottleReasonsActive, err = uint64TextPtrFromNull(gpuThrottleReason); err != nil {
			return fmt.Errorf("decode GPU throttle mask: %w", err)
		}
		if gpu.GPUECCCorrected, err = uint64TextPtrFromNull(gpuECCCorrected); err != nil {
			return fmt.Errorf("decode GPU corrected ECC count: %w", err)
		}
		if gpu.GPUECCUncorrected, err = uint64TextPtrFromNull(gpuECCUncorrected); err != nil {
			return fmt.Errorf("decode GPU uncorrected ECC count: %w", err)
		}
		if gpu.GPUPCIeReplayCounter, err = uint64TextPtrFromNull(gpuPCIeReplay); err != nil {
			return fmt.Errorf("decode GPU PCIe replay count: %w", err)
		}
		if gpu.GPUXidErrorsObserved, err = uint64TextPtrFromNull(gpuXidErrors); err != nil {
			return fmt.Errorf("decode GPU Xid error count: %w", err)
		}
		if gpu.GPULastXid, err = uint64TextPtrFromNull(gpuLastXid); err != nil {
			return fmt.Errorf("decode GPU last Xid: %w", err)
		}
		gpu.GPUXidObservedSinceNano = int64PtrFromNull(gpuXidObservedSince)
		if gpuObservationsJSON.Valid {
			if err := json.Unmarshal([]byte(gpuObservationsJSON.String), &gpu.GPUObservations); err != nil {
				return fmt.Errorf("decode GPU observation diagnostics: %w", err)
			}
		}
		if idx, ok := byTS[ts]; ok {
			sample := &samples[idx]
			sample.GPUs = append(sample.GPUs, gpu)
		}
	}
	return gpuRows.Err()
}

// GetTelemetryLastTS returns the latest telemetry timestamp for a job's latest run.
func GetTelemetryLastTS(database *sql.DB, jobID int64) (int64, error) {
	runID, err := latestRunIDForJob(database, jobID)
	if err != nil {
		return 0, fmt.Errorf("resolve latest run: %w", err)
	}
	if runID == nil {
		return 0, nil
	}
	var ts sql.NullInt64
	if err := database.QueryRow(`SELECT MAX(ts) FROM job_telemetry_samples WHERE attempt_id = ?`, *runID).Scan(&ts); err != nil {
		return 0, fmt.Errorf("query max telemetry ts: %w", err)
	}
	if ts.Valid {
		return ts.Int64, nil
	}
	return 0, nil
}

// RefreshJobTelemetrySummary recomputes the derived telemetry summary for the latest run.
func RefreshJobTelemetrySummary(database *sql.DB, jobID int64) error {
	job, err := GetJobByID(database, jobID)
	if err != nil || job == nil || job.LatestRunID == nil {
		return err
	}

	samples, err := GetTelemetryByRun(database, *job.LatestRunID)
	if err != nil || len(samples) == 0 {
		return err
	}

	rollup, err := BuildRichTelemetryRollupForJob(database, jobID, *job.LatestRunID, samples)
	if err != nil {
		return err
	}
	if rollup == nil {
		return nil
	}
	if err := UpsertRichTelemetryRollup(database, rollup); err != nil {
		return err
	}

	meta := job.Metadata
	if meta == nil {
		meta = &JobMetadata{}
	}
	meta.Telemetry = rollup.Summary
	return SetJobMetadata(database, jobID, meta)
}

// SummarizeTelemetry converts raw samples into a compact per-run summary.
func SummarizeTelemetry(samples []TelemetrySample, wallDuration float64, assignedGPUIndices []string) *JobTelemetrySummary {
	if len(samples) == 0 {
		return nil
	}

	sort.Slice(samples, func(i, j int) bool { return samples[i].Ts < samples[j].Ts })
	summary := &JobTelemetrySummary{
		WallDurationS:      wallDuration,
		AssignedGPUIndices: append([]string(nil), assignedGPUIndices...),
	}

	if wallDuration <= 0 {
		if lastElapsed := samples[len(samples)-1].ElapsedS; lastElapsed > 0 {
			summary.WallDurationS = lastElapsed
		}
	}

	last := samples[len(samples)-1]
	summary.ProcCPUUserSFinal = last.ProcCPUUserS
	summary.ProcCPUSysSFinal = last.ProcCPUSysS
	summary.CPUCoreSeconds = last.ProcCPUUserS + last.ProcCPUSysS
	if summary.WallDurationS > 0 {
		summary.MeanCPUCores = summary.CPUCoreSeconds / summary.WallDurationS
	}

	defaultDelta := sampleInterval(samples, summary.WallDurationS)
	deviceAgg := make(map[string]*telemetryDeviceAccumulator)
	seenGPUIndices := make(map[string]struct{})
	for i, sample := range samples {
		if sample.ProcRSSKB > summary.MaxRSSKB {
			summary.MaxRSSKB = sample.ProcRSSKB
		}
		duration := defaultDelta
		if i < len(samples)-1 {
			delta := samples[i+1].ElapsedS - sample.ElapsedS
			if delta > 0 {
				duration = delta
			}
		}
		for _, gpu := range sample.GPUs {
			seenGPUIndices[gpu.GPUIndex] = struct{}{}
			acc := deviceAgg[gpu.GPUIndex]
			if acc == nil {
				acc = &telemetryDeviceAccumulator{name: gpu.GPUName}
				deviceAgg[gpu.GPUIndex] = acc
			}
			if gpu.GPUName != "" {
				acc.name = gpu.GPUName
			}
			if gpu.GPUMemUsedMiB > acc.peakMemMiB {
				acc.peakMemMiB = gpu.GPUMemUsedMiB
			}
			acc.totalDuration += duration
			if gpu.GPUUtilPct != nil {
				acc.utilWeighted += *gpu.GPUUtilPct * duration
				if *gpu.GPUUtilPct > 0 {
					acc.activeSeconds += duration
				}
			}
			if gpu.GPUMemUtilPct != nil {
				acc.memUtilWeighted += *gpu.GPUMemUtilPct * duration
				acc.hasMemUtil = true
				if *gpu.GPUMemUtilPct > 0 && gpu.GPUUtilPct == nil {
					acc.activeSeconds += duration
				}
			}
			if gpu.GPUSMClockMHz != nil {
				acc.smClock.add(float64(*gpu.GPUSMClockMHz))
			}
			if gpu.GPUMemClockMHz != nil {
				acc.memClock.add(float64(*gpu.GPUMemClockMHz))
			}
		}
	}

	if len(summary.AssignedGPUIndices) == 0 {
		for index := range seenGPUIndices {
			summary.AssignedGPUIndices = append(summary.AssignedGPUIndices, index)
		}
		sort.Strings(summary.AssignedGPUIndices)
	}

	for index, acc := range deviceAgg {
		deviceSummary := JobTelemetryDeviceSummary{
			GPUIndex:           index,
			GPUName:            acc.name,
			GPUActiveSeconds:   acc.activeSeconds,
			GPUPeakMemMiB:      acc.peakMemMiB,
			GPUSMClockMinMHz:   acc.smClock.minInt(),
			GPUSMClockMaxMHz:   acc.smClock.maxInt(),
			GPUSMClockMeanMHz:  acc.smClock.mean(),
			GPUMemClockMinMHz:  acc.memClock.minInt(),
			GPUMemClockMaxMHz:  acc.memClock.maxInt(),
			GPUMemClockMeanMHz: acc.memClock.mean(),
		}
		if acc.totalDuration > 0 {
			value := acc.utilWeighted / acc.totalDuration
			deviceSummary.GPUMeanUtilPct = &value
			if acc.hasMemUtil {
				memValue := acc.memUtilWeighted / acc.totalDuration
				deviceSummary.GPUMeanMemUtilPct = &memValue
			}
		}
		summary.GPUs = append(summary.GPUs, deviceSummary)
	}
	sort.Slice(summary.GPUs, func(i, j int) bool {
		return summary.GPUs[i].GPUIndex < summary.GPUs[j].GPUIndex
	})

	return summary
}

type telemetryDeviceAccumulator struct {
	name            string
	totalDuration   float64
	activeSeconds   float64
	utilWeighted    float64
	memUtilWeighted float64
	hasMemUtil      bool
	peakMemMiB      int
	smClock         running
	memClock        running
}

func sampleInterval(samples []TelemetrySample, wallDuration float64) float64 {
	if len(samples) > 1 {
		last := samples[len(samples)-1].ElapsedS - samples[len(samples)-2].ElapsedS
		if last > 0 {
			return last
		}
	}
	if wallDuration > 0 {
		return wallDuration
	}
	return 1
}

func splitCSVStrings(value string) []string {
	parts := strings.Split(value, ",")
	var result []string
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

// ParseTelemetrySamplesJSONL reads newline-delimited JSON telemetry records
// from r in one streaming pass, keeping samples newer than lastTS. A
// malformed record fails the whole read (see JSONLMode for the one
// in-progress tail a checkpoint may carry); it is never skipped.
func ParseTelemetrySamplesJSONL(r io.Reader, lastTS int64, mode JSONLMode) ([]TelemetrySample, error) {
	return decodeTelemetryJSONL(r, mode, func(sample *TelemetrySample) bool {
		return sample.Ts > lastTS
	})
}

func nullableFloatPtr(value *float64) any {
	if value == nil {
		return nil
	}
	return *value
}

func nullUint32(value *uint32) any {
	if value == nil {
		return nil
	}
	return *value
}

func floatPtrFromNull(value sql.NullFloat64) *float64 {
	if !value.Valid {
		return nil
	}
	v := value.Float64
	return &v
}

func uint32PtrFromNull(value sql.NullInt64) *uint32 {
	if !value.Valid {
		return nil
	}
	v := uint32(value.Int64)
	return &v
}
func nullableUint64Text(value *uint64) any {
	if value == nil {
		return nil
	}
	return strconv.FormatUint(*value, 10)
}

func uint64TextPtrFromNull(value sql.NullString) (*uint64, error) {
	if !value.Valid {
		return nil, nil
	}
	n, err := strconv.ParseUint(value.String, 10, 64)
	if err != nil {
		return nil, err
	}
	return &n, nil
}

func int64PtrFromNull(value sql.NullInt64) *int64 {
	if !value.Valid {
		return nil
	}
	n := value.Int64
	return &n
}

func marshalGPUObservations(observations []hosttelemetry.Observation) (any, error) {
	if len(observations) == 0 {
		return nil, nil
	}
	raw, err := json.Marshal(observations)
	if err != nil {
		return nil, fmt.Errorf("encode GPU observation diagnostics: %w", err)
	}
	return string(raw), nil
}
