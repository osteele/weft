package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"math"
	"strings"
	"time"

	"github.com/osteele/weft/internal/dataplane"
)

// TimeseriesSample represents a single telemetry sample for a job.
type TimeseriesSample struct {
	JobRunID       *int64 `json:"-"`
	Ts             int64  `json:"ts"`
	CPUPct         int    `json:"cpu_pct"`
	RSSKB          int64  `json:"rss_kb"`
	GPUMiB         int    `json:"gpu_mib,omitempty"`
	DiskFreeBytes  int64  `json:"disk_free_bytes,omitempty"`
	DiskTotalBytes int64  `json:"disk_total_bytes,omitempty"`
	HostRSSKB      int64  `json:"host_rss_kb,omitempty"`
	HostMemTotalKB int64  `json:"host_mem_total_kb,omitempty"`
	GPUUtilPct     int    `json:"gpu_util_pct,omitempty"`
	GPUMemUsedMiB  int    `json:"gpu_mem_used_mib,omitempty"`
	GPUMemTotalMiB int    `json:"gpu_mem_total_mib,omitempty"`
	GPUTempC       int    `json:"gpu_temp_c,omitempty"`
	GPUClockMHz    int    `json:"gpu_clock_mhz,omitempty"`
	Tenant         string `json:"tenant,omitempty"`
}

const (
	TimeseriesRawKind = "timeseries"
	TelemetryRawKind  = "telemetry"
)

// TimeseriesSummary holds derived values for one job attempt. It is small
// enough to keep in SQLite even when raw samples live in R2/cache.
type TimeseriesSummary struct {
	JobID              int64   `json:"job_id"`
	AttemptID          int64   `json:"attempt_id"`
	SampleCount        int     `json:"sample_count"`
	TSMin              int64   `json:"ts_min"`
	TSMax              int64   `json:"ts_max"`
	PeakDiskUsedBytes  int64   `json:"peak_disk_used_bytes"`
	LastDiskTotalBytes int64   `json:"last_disk_total_bytes"`
	PeakRSSKB          int64   `json:"peak_rss_kb"`
	PeakGPUMemMiB      int     `json:"peak_gpu_mem_mib"`
	PeakGPUUtilPct     int     `json:"peak_gpu_util_pct"`
	PeakGPUTempC       int     `json:"peak_gpu_temp_c"`
	MeanGPUUtilPct     float64 `json:"mean_gpu_util_pct"`
	MeanGPUTempC       float64 `json:"mean_gpu_temp_c"`
	Tenant             string  `json:"tenant,omitempty"`
}

// RawTelemetryObject is the registry row for one attempt's raw per-sample
// stream. A row is durable only when it binds the exact bytes (size and
// SHA-256) to an R2 key: R2 is the authoritative copy and any client file is a
// disposable cache. StoredPath is set only on legacy rows written before R2
// publication was required; it names a local blob under the artifact data
// root that must be banked to R2 before it can be released. A legacy row with
// an empty R2Key is pending publication, not evidence that R2 lacks the bytes.
type RawTelemetryObject struct {
	JobID         int64
	AttemptID     int64
	Kind          string
	R2Key         string
	StoredPath    string
	SizeBytes     int64
	SHA256        string
	ETag          string
	SchemaVersion int
	ConfirmedAt   int64
	CreatedAt     int64
}

// ErrRawTelemetryReceiptRequired marks an attempt to record or prune raw
// telemetry without a verified R2 receipt. Local writes and unknown upload
// outcomes never satisfy it.
var ErrRawTelemetryReceiptRequired = errors.New("raw telemetry requires a verified R2 receipt")

// ErrRawTelemetryIdentityConflict marks an attempt to bind an attempt/kind to
// bytes other than the ones already recorded for it.
var ErrRawTelemetryIdentityConflict = errors.New("raw telemetry receipt conflicts with the recorded object")

// RawTelemetryKey returns the immutable attempt-scoped R2 key that owns one
// raw telemetry kind. Run identity is part of the key, so the only key a
// receipt may bind for a job/attempt/kind is this one.
func RawTelemetryKey(kind string, jobID, runID int64) (string, error) {
	if jobID <= 0 || runID <= 0 {
		return "", fmt.Errorf("raw telemetry key requires a job and attempt, got job %d attempt %d", jobID, runID)
	}
	switch kind {
	case TimeseriesRawKind:
		return dataplane.JobAttemptRawTimeseries(jobID, runID), nil
	case TelemetryRawKind:
		return dataplane.JobAttemptRawTelemetry(jobID, runID), nil
	case HostTelemetryRawKind:
		return dataplane.JobAttemptRawHostTelemetry(jobID, runID), nil
	default:
		return "", fmt.Errorf("unknown raw telemetry kind %q", kind)
	}
}

// RawTelemetrySnapshotKey identifies immutable known bytes without claiming
// that they are the producer's complete stream. A later complete stream uses
// RawTelemetryKey and cannot collide with this content-addressed snapshot.
func RawTelemetrySnapshotKey(kind string, jobID, runID int64, digest string) (string, error) {
	if !validRawTelemetryDigest(digest) {
		return "", fmt.Errorf("raw telemetry snapshot requires a lower-case SHA-256")
	}
	key, err := RawTelemetryKey(kind, jobID, runID)
	if err != nil {
		return "", err
	}
	return key + ".snapshots/" + digest, nil
}

// Durable reports whether exact bytes are bound to this attempt's complete
// stream key or a content-addressed snapshot key. A durable snapshot is not
// evidence that the producer's complete stream has been captured.
func (o RawTelemetryObject) Durable() bool {
	if o.SizeBytes <= 0 || !validRawTelemetryDigest(o.SHA256) {
		return false
	}
	key, err := RawTelemetryKey(o.Kind, o.JobID, o.AttemptID)
	return err == nil && (o.R2Key == key || o.R2Key == key+".snapshots/"+o.SHA256)
}

// Complete is the authority used to stop producer backfill. Local legacy
// blobs and durable snapshots preserve known bytes but do not establish EOF.
func (o RawTelemetryObject) Complete() bool {
	if !o.Durable() {
		return false
	}
	key, err := RawTelemetryKey(o.Kind, o.JobID, o.AttemptID)
	return err == nil && o.R2Key == key
}

// RawTelemetryCompleteSQL is Complete with positive attempt-ownership evidence.
// Snapshot receipts deliberately remain eligible for producer backfill.
const RawTelemetryCompleteSQL = `(` + rawTelemetryIdentitySQL +
	` AND job_timeseries_raw_objects.r2_key = ` + rawTelemetryCanonicalKeySQL + `)`

// rawTelemetryDurableSQL is Durable with positive attempt-ownership evidence.
// The Go/SQL contract regression evaluates both key forms in SQLite.
const rawTelemetryDurableSQL = `(` + rawTelemetryIdentitySQL +
	` AND (job_timeseries_raw_objects.r2_key = ` + rawTelemetryCanonicalKeySQL +
	` OR job_timeseries_raw_objects.r2_key = ` + rawTelemetryCanonicalKeySQL +
	` || '.snapshots/' || job_timeseries_raw_objects.sha256))`

const rawTelemetryIdentitySQL = `(typeof(job_timeseries_raw_objects.job_id) = 'integer'` +
	` AND job_timeseries_raw_objects.job_id > 0` +
	` AND typeof(job_timeseries_raw_objects.attempt_id) = 'integer'` +
	` AND job_timeseries_raw_objects.attempt_id > 0` +
	` AND typeof(job_timeseries_raw_objects.size_bytes) = 'integer'` +
	` AND job_timeseries_raw_objects.size_bytes > 0` +
	` AND job_timeseries_raw_objects.sha256 IS NOT NULL` +
	` AND length(job_timeseries_raw_objects.sha256) = 64` +
	` AND job_timeseries_raw_objects.sha256 NOT GLOB '*[^0-9a-f]*'` +
	` AND EXISTS (SELECT 1 FROM job_attempts receipt_owner` +
	` WHERE receipt_owner.id = job_timeseries_raw_objects.attempt_id` +
	` AND receipt_owner.job_id = job_timeseries_raw_objects.job_id))`

const rawTelemetryCanonicalKeySQL = `(CASE job_timeseries_raw_objects.kind` +
	` WHEN '` + TimeseriesRawKind + `' THEN 'jobs/' || job_timeseries_raw_objects.job_id` +
	` || '/runs/' || job_timeseries_raw_objects.attempt_id || '/telemetry/timeseries.jsonl'` +
	` WHEN '` + TelemetryRawKind + `' THEN 'jobs/' || job_timeseries_raw_objects.job_id` +
	` || '/runs/' || job_timeseries_raw_objects.attempt_id || '/telemetry/resource.jsonl'` +
	` WHEN '` + HostTelemetryRawKind + `' THEN 'jobs/' || job_timeseries_raw_objects.job_id` +
	` || '/runs/' || job_timeseries_raw_objects.attempt_id || '/raw-host-telemetry.jsonl'` +
	` END)`

func validRawTelemetryDigest(digest string) bool {
	if len(digest) != 64 {
		return false
	}
	for _, r := range digest {
		if (r < '0' || r > '9') && (r < 'a' || r > 'f') {
			return false
		}
	}
	return true
}

// ParseTimeseriesJSONL reads raw JSONL samples from r in one streaming pass,
// keeping samples after minTS. Tenant, when non-empty, overrides file content.
// A malformed record fails the whole read (see JSONLMode for the one
// in-progress tail a checkpoint may carry); it is never skipped.
func ParseTimeseriesJSONL(r io.Reader, minTS int64, tenant string, mode JSONLMode) ([]TimeseriesSample, error) {
	return decodeTelemetryJSONL(r, mode, func(s *TimeseriesSample) bool {
		if s.Ts <= minTS {
			return false
		}
		if tenant != "" {
			s.Tenant = tenant
		}
		return true
	})
}

// InsertTimeseries bulk-inserts time series samples for a job.
// Existing samples (same job_id + ts) are silently skipped.
func InsertTimeseries(database *sql.DB, jobID int64, samples []TimeseriesSample) error {
	if len(samples) == 0 {
		return nil
	}
	runID, err := latestRunIDForJob(database, jobID)
	if err != nil {
		return fmt.Errorf("resolve latest run: %w", err)
	}
	return insertTimeseriesForRun(database, jobID, runID, samples)
}

// InsertTimeseriesForRun bulk-inserts time series samples for a specific
// execution attempt. Existing samples (same job_id + ts) are silently skipped.
func InsertTimeseriesForRun(database *sql.DB, jobID, runID int64, samples []TimeseriesSample) error {
	if len(samples) == 0 {
		return nil
	}
	return insertTimeseriesForRun(database, jobID, &runID, samples)
}

func insertTimeseriesForRun(database *sql.DB, jobID int64, runID *int64, samples []TimeseriesSample) error {
	return RetryOnDatabaseLocked(context.Background(), "insert timeseries", func() error {
		return insertTimeseriesForRunOnce(database, jobID, runID, samples)
	})
}

func insertTimeseriesForRunOnce(database *sql.DB, jobID int64, runID *int64, samples []TimeseriesSample) error {
	tx, err := database.Begin()
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer tx.Rollback()

	// Build batch insert with OR IGNORE for idempotency
	const batchSize = 100
	for i := 0; i < len(samples); i += batchSize {
		end := i + batchSize
		if end > len(samples) {
			end = len(samples)
		}
		batch := samples[i:end]

		var placeholders []string
		var args []any
		for _, s := range batch {
			s.JobRunID = runID
			placeholders = append(placeholders, "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)")
			args = append(args, jobID, s.Ts, s.CPUPct, s.RSSKB, s.GPUMiB,
				s.DiskFreeBytes, s.DiskTotalBytes, s.HostRSSKB, s.HostMemTotalKB,
				s.GPUUtilPct, s.GPUMemUsedMiB, s.GPUMemTotalMiB, s.GPUTempC, s.GPUClockMHz, s.Tenant, s.JobRunID)
		}

		query := `INSERT OR IGNORE INTO job_timeseries
			(job_id, ts, cpu_pct, rss_kb, gpu_mib, disk_free_bytes, disk_total_bytes, host_rss_kb, host_mem_total_kb, gpu_util_pct, gpu_mem_used_mib, gpu_mem_total_mib, gpu_temp_c, gpu_clock_mhz, tenant, attempt_id)
			VALUES ` + strings.Join(placeholders, ", ")

		if _, err := tx.Exec(query, args...); err != nil {
			return fmt.Errorf("insert timeseries batch: %w", err)
		}
	}

	return tx.Commit()
}

// SummarizeTimeseries computes the small retained summary for raw samples.
func SummarizeTimeseries(jobID, attemptID int64, samples []TimeseriesSample) *TimeseriesSummary {
	if len(samples) == 0 {
		return nil
	}
	summary := &TimeseriesSummary{
		JobID:     jobID,
		AttemptID: attemptID,
		TSMin:     math.MaxInt64,
	}
	var utilSum, tempSum float64
	var utilCount, tempCount int
	for _, s := range samples {
		summary.SampleCount++
		if s.Ts < summary.TSMin {
			summary.TSMin = s.Ts
		}
		if s.Ts > summary.TSMax {
			summary.TSMax = s.Ts
			summary.LastDiskTotalBytes = s.DiskTotalBytes
		}
		if s.DiskTotalBytes > 0 && s.DiskFreeBytes >= 0 && s.DiskTotalBytes >= s.DiskFreeBytes {
			used := s.DiskTotalBytes - s.DiskFreeBytes
			if used > summary.PeakDiskUsedBytes {
				summary.PeakDiskUsedBytes = used
			}
		}
		if s.RSSKB > summary.PeakRSSKB {
			summary.PeakRSSKB = s.RSSKB
		}
		if s.GPUMemUsedMiB > summary.PeakGPUMemMiB {
			summary.PeakGPUMemMiB = s.GPUMemUsedMiB
		}
		if s.GPUUtilPct > summary.PeakGPUUtilPct {
			summary.PeakGPUUtilPct = s.GPUUtilPct
		}
		if s.GPUTempC > summary.PeakGPUTempC {
			summary.PeakGPUTempC = s.GPUTempC
		}
		if s.GPUUtilPct > 0 {
			utilSum += float64(s.GPUUtilPct)
			utilCount++
		}
		if s.GPUTempC > 0 {
			tempSum += float64(s.GPUTempC)
			tempCount++
		}
		if summary.Tenant == "" && s.Tenant != "" {
			summary.Tenant = s.Tenant
		}
	}
	if utilCount > 0 {
		summary.MeanGPUUtilPct = math.Round(utilSum/float64(utilCount)*10) / 10
	}
	if tempCount > 0 {
		summary.MeanGPUTempC = math.Round(tempSum/float64(tempCount)*10) / 10
	}
	if summary.TSMin == math.MaxInt64 {
		summary.TSMin = 0
	}
	return summary
}

// UpsertTimeseriesSummary stores the retained summary for one attempt. It is
// a single statement; pass a *sql.Tx to make it part of a larger unit.
func UpsertTimeseriesSummary(database dbExecer, summary *TimeseriesSummary) error {
	if summary == nil || summary.AttemptID == 0 {
		return nil
	}
	_, err := database.Exec(`
		INSERT INTO job_timeseries_summaries (
			job_id, attempt_id, sample_count, ts_min, ts_max,
			peak_disk_used_bytes, last_disk_total_bytes, peak_rss_kb,
			peak_gpu_mem_mib, peak_gpu_util_pct, peak_gpu_temp_c,
			mean_gpu_util_pct, mean_gpu_temp_c, tenant, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(attempt_id) DO UPDATE SET
			job_id = excluded.job_id,
			sample_count = excluded.sample_count,
			ts_min = excluded.ts_min,
			ts_max = excluded.ts_max,
			peak_disk_used_bytes = excluded.peak_disk_used_bytes,
			last_disk_total_bytes = excluded.last_disk_total_bytes,
			peak_rss_kb = excluded.peak_rss_kb,
			peak_gpu_mem_mib = excluded.peak_gpu_mem_mib,
			peak_gpu_util_pct = excluded.peak_gpu_util_pct,
			peak_gpu_temp_c = excluded.peak_gpu_temp_c,
			mean_gpu_util_pct = excluded.mean_gpu_util_pct,
			mean_gpu_temp_c = excluded.mean_gpu_temp_c,
			tenant = excluded.tenant,
			updated_at = excluded.updated_at`,
		summary.JobID, summary.AttemptID, summary.SampleCount, summary.TSMin, summary.TSMax,
		summary.PeakDiskUsedBytes, summary.LastDiskTotalBytes, summary.PeakRSSKB,
		summary.PeakGPUMemMiB, summary.PeakGPUUtilPct, summary.PeakGPUTempC,
		summary.MeanGPUUtilPct, summary.MeanGPUTempC, nullString(summary.Tenant), time.Now().Unix(),
	)
	if err != nil {
		return fmt.Errorf("upsert timeseries summary: %w", err)
	}
	return nil
}

// GetTimeseriesSummaryByRun returns the retained summary for one attempt.
func GetTimeseriesSummaryByRun(database *sql.DB, runID int64) (*TimeseriesSummary, error) {
	row := database.QueryRow(`
		SELECT job_id, attempt_id, sample_count, ts_min, ts_max,
		       peak_disk_used_bytes, last_disk_total_bytes, peak_rss_kb,
		       peak_gpu_mem_mib, peak_gpu_util_pct, peak_gpu_temp_c,
		       mean_gpu_util_pct, mean_gpu_temp_c, tenant
		  FROM job_timeseries_summaries
		 WHERE attempt_id = ?`, runID)
	var s TimeseriesSummary
	var tenant sql.NullString
	if err := row.Scan(&s.JobID, &s.AttemptID, &s.SampleCount, &s.TSMin, &s.TSMax,
		&s.PeakDiskUsedBytes, &s.LastDiskTotalBytes, &s.PeakRSSKB,
		&s.PeakGPUMemMiB, &s.PeakGPUUtilPct, &s.PeakGPUTempC,
		&s.MeanGPUUtilPct, &s.MeanGPUTempC, &tenant); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, fmt.Errorf("get timeseries summary: %w", err)
	}
	if tenant.Valid {
		s.Tenant = tenant.String
	}
	return &s, nil
}

// RefreshTimeseriesSummaryFromRows recomputes the summary from raw rows still
// present in SQLite. It is useful while an attempt is running or before raw
// rows are pruned after durable object confirmation.
func RefreshTimeseriesSummaryFromRows(database *sql.DB, jobID, runID int64) error {
	samples, err := GetTimeseriesByRun(database, runID)
	if err != nil {
		return err
	}
	return UpsertTimeseriesSummary(database, SummarizeTimeseries(jobID, runID, samples))
}

// GetRawTelemetryObject returns the registry row for one attempt's raw
// stream, or nil when none is recorded. Callers decide durability with
// RawTelemetryObject.Durable; a returned row is not itself proof of custody.
func GetRawTelemetryObject(database dbExecer, runID int64, kind string) (*RawTelemetryObject, error) {
	if kind == "" {
		kind = TimeseriesRawKind
	}
	row := database.QueryRow(`
		SELECT job_id, attempt_id, kind, r2_key, stored_path, size_bytes, sha256,
		       etag, schema_version, confirmed_at, created_at
		  FROM job_timeseries_raw_objects
		 WHERE attempt_id = ? AND kind = ?`, runID, kind)
	obj, err := scanRawTelemetryObject(row)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("get raw telemetry object: %w", err)
	}
	return &obj, nil
}

func nullString(s string) sql.NullString {
	return sql.NullString{String: s, Valid: s != ""}
}

// GetTimeseries reads all time series samples for a job, ordered by timestamp.
func GetTimeseries(database *sql.DB, jobID int64) ([]TimeseriesSample, error) {
	return getTimeseriesWhere(database, `WHERE job_id = ? ORDER BY ts`, jobID)
}

// GetTimeseriesByRun reads all time series samples for a specific execution
// attempt, ordered by timestamp. Pass a *sql.Tx to read inside a write
// transaction.
func GetTimeseriesByRun(database dbQuerier, runID int64) ([]TimeseriesSample, error) {
	return getTimeseriesWhere(database, `WHERE attempt_id = ? ORDER BY ts`, runID)
}

func getTimeseriesWhere(database dbQuerier, where string, args ...any) ([]TimeseriesSample, error) {
	rows, err := database.Query(`
		SELECT attempt_id, ts, cpu_pct, rss_kb, gpu_mib, COALESCE(disk_free_bytes, 0), COALESCE(disk_total_bytes, 0), host_rss_kb, host_mem_total_kb,
		       gpu_util_pct, gpu_mem_used_mib, gpu_mem_total_mib,
		       COALESCE(gpu_temp_c, 0), COALESCE(gpu_clock_mhz, 0), tenant
		FROM job_timeseries
		`+where, args...)
	if err != nil {
		return nil, fmt.Errorf("query timeseries: %w", err)
	}
	defer rows.Close()

	var samples []TimeseriesSample
	for rows.Next() {
		var s TimeseriesSample
		var jobRunID sql.NullInt64
		var tenant sql.NullString
		if err := rows.Scan(&jobRunID, &s.Ts, &s.CPUPct, &s.RSSKB, &s.GPUMiB,
			&s.DiskFreeBytes, &s.DiskTotalBytes, &s.HostRSSKB, &s.HostMemTotalKB, &s.GPUUtilPct, &s.GPUMemUsedMiB, &s.GPUMemTotalMiB,
			&s.GPUTempC, &s.GPUClockMHz, &tenant); err != nil {
			return nil, fmt.Errorf("scan timeseries row: %w", err)
		}
		if jobRunID.Valid {
			s.JobRunID = &jobRunID.Int64
		}
		if tenant.Valid {
			s.Tenant = tenant.String
		}
		samples = append(samples, s)
	}
	return samples, rows.Err()
}

// GetTimeseriesLastTS returns the latest timestamp for a job's timeseries data.
// Returns 0 if no samples exist.
func GetTimeseriesLastTS(database *sql.DB, jobID int64) (int64, error) {
	runID, err := latestRunIDForJob(database, jobID)
	if err != nil {
		return 0, fmt.Errorf("resolve latest run: %w", err)
	}
	return getTimeseriesLastTS(database, jobID, runID)
}

// GetTimeseriesLastTSForRun returns the latest timestamp for one execution
// attempt. Returns 0 if no samples exist.
func GetTimeseriesLastTSForRun(database *sql.DB, jobID, runID int64) (int64, error) {
	return getTimeseriesLastTS(database, jobID, &runID)
}

func getTimeseriesLastTS(database *sql.DB, jobID int64, runID *int64) (int64, error) {
	var ts sql.NullInt64
	query := `SELECT MAX(ts) FROM job_timeseries WHERE job_id = ?`
	args := []any{jobID}
	if runID != nil {
		query += ` AND attempt_id = ?`
		args = append(args, *runID)
	}
	err := database.QueryRow(query, args...).Scan(&ts)
	if err != nil {
		return 0, fmt.Errorf("query max ts: %w", err)
	}
	if ts.Valid {
		return ts.Int64, nil
	}
	return 0, nil
}
