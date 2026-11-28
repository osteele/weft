package ops

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/telemetryarchive"
)

// syncJobStatusFromR2 attempts to sync a job's completion status from R2.
// This is used as a fallback when SSH to an inventory host fails.
// Returns (result, nil) on success, or an error if R2 data is unavailable.
func syncJobStatusFromR2(database *sql.DB, job *db.Job) (SyncResult, error) {
	r2Client, err := newInventoryQueueStore()
	if err != nil {
		return SyncResult{}, err
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return syncJobStatusFromR2WithClient(ctx, r2Client, database, job)
}

func syncJobStatusFromR2WithClient(ctx context.Context, client r2ObjectGetter, database *sql.DB, job *db.Job) (SyncResult, error) {
	if job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return SyncResult{}, fmt.Errorf("job %s has no current attempt for R2 completion sync", ids.FormatJobID(job.ID))
	}
	runID := *job.LatestRunID

	var (
		exitCode       int
		haveExitCode   bool
		startTime      int64
		endTime        int64
		semantic       *db.CompletionSemanticOutcome
		completionData []byte
	)

	completeKey := r2keys.JobAttemptComplete(job.ID, runID)
	markerData, markerErr := client.GetObject(ctx, completeKey)
	if markerErr == nil {
		marker, parseErr := db.ParseJobCompletionMarker(markerData)
		if parseErr != nil {
			return SyncResult{}, fmt.Errorf("parse R2 completion marker for job %s run %d: %w", ids.FormatJobID(job.ID), runID, parseErr)
		}
		if marker.RunID != 0 && marker.RunID != runID {
			return SyncResult{}, fmt.Errorf("R2 completion marker run mismatch for job %s: got %d, want %d", ids.FormatJobID(job.ID), marker.RunID, runID)
		}
		exitCode, haveExitCode, semantic = marker.ExitCode, true, marker.WorkerResult
		startTime, endTime = marker.StartTime, marker.EndTime
	}

	// The exact-attempt completion record independently backfills timing and
	// provides semantic evidence if an older marker did not carry it.
	completionKey := r2keys.JobAttemptResultsPrefix(job.ID, runID) + fmt.Sprintf("%d.completion.json", job.ID)
	if compData, compErr := client.GetObject(ctx, completionKey); compErr == nil {
		completionData = compData
		var record struct {
			RunID        int64                         `json:"run_id"`
			ExitCode     *int                          `json:"exit_code"`
			StartTime    int64                         `json:"start_time"`
			EndTime      int64                         `json:"end_time"`
			WorkerResult *db.CompletionSemanticOutcome `json:"worker_result"`
		}
		if err := json.Unmarshal(compData, &record); err != nil {
			return SyncResult{}, fmt.Errorf("parse R2 completion record for job %s run %d: %w", ids.FormatJobID(job.ID), runID, err)
		}
		if record.RunID != 0 && record.RunID != runID {
			return SyncResult{}, fmt.Errorf("R2 completion record run mismatch for job %s: got %d, want %d", ids.FormatJobID(job.ID), record.RunID, runID)
		}
		if haveExitCode && record.ExitCode != nil && *record.ExitCode != exitCode {
			return SyncResult{}, fmt.Errorf("R2 completion marker exit mismatch for job %s run %d", ids.FormatJobID(job.ID), runID)
		}
		startTime, endTime = record.StartTime, record.EndTime
		if !haveExitCode && record.ExitCode != nil {
			exitCode, haveExitCode = *record.ExitCode, true
		}
		if semantic != nil && record.WorkerResult != nil && *semantic != *record.WorkerResult {
			return SyncResult{}, fmt.Errorf("R2 completion marker semantic outcome mismatch for job %s run %d", ids.FormatJobID(job.ID), runID)
		}
		if semantic == nil {
			semantic = record.WorkerResult
		}
	}

	if !haveExitCode {
		if markerErr != nil {
			return SyncResult{}, fmt.Errorf("read R2 completion for job %s run %d: %w", ids.FormatJobID(job.ID), runID, markerErr)
		}
		return SyncResult{}, fmt.Errorf("R2 completion not found for job %s run %d", ids.FormatJobID(job.ID), runID)
	}

	if err := RecordJobAttemptCompletion(database, job.ID, runID, exitCode, startTime, endTime, semantic); err != nil {
		return SyncResult{}, fmt.Errorf("record R2 completion for job %s run %d: %w", ids.FormatJobID(job.ID), runID, err)
	}
	if completionData != nil {
		// Runtime evidence does not depend on source verification or pinning:
		// a native job with no source block still has a worker host and clock.
		// Failures are diagnosed; they never become a placement or clock
		// fallback.
		if _, err := RecordAttemptRuntimeReceipt(ctx, client, database, job.ID, runID, completionData); err != nil {
			slog.Warn("attempt runtime evidence remains unknown", "job_id", job.ID, "run_id", runID, "error", err)
		}
	}
	if completionData != nil && job.Metadata != nil && job.Metadata.Source != nil && job.Metadata.Source.Pin != nil {
		if _, err := RecordAttemptSourceReceipt(ctx, client, database, job.ID, runID, completionData); err != nil {
			slog.Warn("inventory source receipt remains unknown", "job_id", job.ID, "run_id", runID, "error", err)
		}
	}
	return SyncResult{Updated: true, HostContacted: false}, nil
}

type r2ObjectGetter interface {
	GetObject(context.Context, string) ([]byte, error)
}

// syncInventoryPublicationReports imports attempt-scoped readiness reports for
// R2-pull inventory hosts. These jobs have no rental launch, so the cloud
// result sweep does not select them even though they publish the same report.
func syncInventoryPublicationReports(parent context.Context, database *sql.DB, jobs []*db.Job) int {
	client, err := newInventoryQueueStore()
	if err != nil {
		return 0
	}
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	return syncInventoryPublicationReportsWithClient(ctx, client, database, jobs)
}

// A terminal inventory observation reads the attempt's publication, not the
// runner's current queue. The runner may have aged this attempt out already.
func syncTerminalInventoryPublication(database *sql.DB, job *db.Job, opts SyncOptions) (SyncResult, error) {
	client, err := newInventoryQueueStore()
	if err != nil {
		return SyncResult{}, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), effectiveSyncTimeout(opts.Timeout))
	defer cancel()
	return syncTerminalInventoryPublicationWithClient(ctx, client, database, job, opts)
}

// Publication readiness and raw telemetry are independent evidence about the
// same exact attempt. A missing, empty or unreadable publication report is
// returned as the observation's error, but it does not suppress the eligible
// telemetry refresh, exactly as the batch path never let one gate the other.
// Telemetry failures stay diagnostics and never mask the publication result.
func syncTerminalInventoryPublicationWithClient(ctx context.Context, client r2ObjectGetter, database *sql.DB, job *db.Job, opts SyncOptions) (SyncResult, error) {
	changed, publicationErr := readInventoryPublicationReport(ctx, client, database, job)
	// Without a known attempt there is nothing to bind telemetry to; the
	// publication error already reports that no attempt was observed.
	attemptKnown := job.LatestRunID != nil && *job.LatestRunID > 0
	if attemptKnown && (!opts.SkipSamples || !job.HasTag("no-host-telemetry") &&
		(job.HasTag("benchmark") || job.HasTag("host-telemetry"))) {
		if err := syncInventoryRawTelemetryWithClient(ctx, client, database, job); err != nil {
			slog.Warn("failed to sync inventory raw telemetry", "component", "sync", "job_id", job.ID, "run_id", *job.LatestRunID, "error", err)
		}
	}
	if publicationErr != nil {
		return SyncResult{}, publicationErr
	}
	return SyncResult{Updated: changed}, nil
}

func readInventoryPublicationReport(ctx context.Context, client r2ObjectGetter, database *sql.DB, job *db.Job) (bool, error) {
	if job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return false, fmt.Errorf("job %s has no current attempt for publication sync", ids.FormatJobID(job.ID))
	}
	runID := *job.LatestRunID
	data, err := client.GetObject(ctx, r2keys.JobAttemptPublicationReport(job.ID, runID))
	if err != nil {
		return false, fmt.Errorf("read publication for job %s attempt %d: %w", ids.FormatJobID(job.ID), runID, err)
	}
	if len(data) == 0 {
		return false, fmt.Errorf("empty publication report for job %s attempt %d", ids.FormatJobID(job.ID), runID)
	}
	if err := ctx.Err(); err != nil {
		return false, err
	}
	return db.IngestAttemptPublicationReport(database, data, job.ID, runID)
}

func syncInventoryPublicationReportsWithClient(ctx context.Context, client r2ObjectGetter, database *sql.DB, jobs []*db.Job) int {
	updated := 0
	// Publication readiness has priority over optional historical streams.
	for _, job := range jobs {
		if ctx.Err() != nil {
			return updated
		}
		if job == nil || job.LatestRunID == nil || *job.LatestRunID <= 0 {
			continue
		}
		runID := *job.LatestRunID
		changed, err := readInventoryPublicationReport(ctx, client, database, job)
		if err != nil {
			slog.Debug("failed to ingest inventory publication report", "component", "sync", "job_id", job.ID, "run_id", runID, "error", err)
			continue
		}
		if changed {
			updated++
		}
	}
	for _, job := range jobs {
		if ctx.Err() != nil {
			break
		}
		if job == nil || job.LatestRunID == nil || *job.LatestRunID <= 0 {
			continue
		}
		if err := syncInventoryRawTelemetryWithClient(ctx, client, database, job); err != nil {
			slog.Warn("failed to sync inventory raw telemetry", "component", "sync", "job_id", job.ID, "run_id", *job.LatestRunID, "error", err)
		}
	}
	return updated
}

// syncInventoryRawTelemetryWithClient ingests the basic timeseries, rich
// process/GPU and host-observation streams of one inventory attempt. Streams
// are independent until the shared sync context is canceled.
//
// The attempt is the one the caller observed; if the job has since moved to a
// newer attempt nothing is ingested for either. A complete stream is the
// producer's object in the attempt's own results bundle, accepted only with
// the bundle's runner completion record naming exactly that attempt
// (confirmInventoryAttemptComplete). Terminal logical status is not evidence,
// and live checkpoints stay provisional.
func syncInventoryRawTelemetryWithClient(ctx context.Context, client r2ObjectGetter, database *sql.DB, snapshot *db.Job) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	job, err := db.GetJobByID(database, snapshot.ID)
	if err != nil {
		return err
	}
	if job == nil || job.LatestRunID == nil || snapshot.LatestRunID == nil || *job.LatestRunID != *snapshot.LatestRunID {
		return nil
	}
	runID := *job.LatestRunID
	terminal := db.IsTerminalStatus(job.Status)
	confirm := sync.OnceValue(func() error { return confirmInventoryAttemptComplete(ctx, client, job.ID, runID) })
	var errs []error
	if err := syncInventoryHostTelemetry(ctx, client, database, job, runID, terminal, confirm); err != nil {
		errs = append(errs, fmt.Errorf("host telemetry: %w", err))
	}
	if terminal {
		for _, kind := range []string{db.TimeseriesRawKind, db.TelemetryRawKind} {
			if err := ctx.Err(); err != nil {
				errs = append(errs, err)
				break
			}
			if err := syncInventoryCompleteStream(ctx, client, database, job, runID, kind, confirm); err != nil {
				errs = append(errs, fmt.Errorf("%s telemetry: %w", kind, err))
			}
		}
	}
	return errors.Join(errs...)
}

// inventoryResultStreamKey is the producer's object for one raw stream in the
// attempt's results bundle. Settlement may later delete it, so custody is the
// relayed copy at the attempt's immutable raw key.
func inventoryResultStreamKey(kind string, jobID, runID int64) string {
	name := map[string]string{
		db.TimeseriesRawKind:    "timeseries.jsonl",
		db.TelemetryRawKind:     "telemetry.jsonl",
		db.HostTelemetryRawKind: "host-telemetry.jsonl",
	}[kind]
	return r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.%s", jobID, name)
}

// confirmInventoryAttemptComplete requires the attempt's results bundle to
// carry the runner completion record naming exactly runID with an exit code.
// The runner writes it after the job's process exits and the bundle is a
// snapshot taken afterwards, so it binds the sibling stream objects in the
// same run-scoped prefix to a physically finished attempt. A missing,
// unreadable or contradictory record is unknown, not complete.
func confirmInventoryAttemptComplete(ctx context.Context, client r2ObjectGetter, jobID, runID int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	key := r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.completion.json", jobID)
	data, err := client.GetObject(ctx, key)
	if err != nil {
		if r2.IsNotFound(err) {
			return fmt.Errorf("%w: no completion record at %s", ErrTelemetrySourceUnconfirmed, key)
		}
		return fmt.Errorf("%w: read %s: %v", ErrTelemetrySourceUnconfirmed, key, err)
	}
	recordRunID, exitCode, _, _ := parseCompletionRecord(data)
	if exitCode == nil {
		return fmt.Errorf("%w: completion record at %s has no exit code", ErrTelemetrySourceUnconfirmed, key)
	}
	if recordRunID != runID {
		return fmt.Errorf("%w: completion record at %s names attempt %d, not attempt %d", ErrTelemetrySourceUnconfirmed, key, recordRunID, runID)
	}
	return nil
}

// syncInventoryHostTelemetry archives the confirmed complete host stream, or
// imports the live checkpoint provisionally.
func syncInventoryHostTelemetry(ctx context.Context, client r2ObjectGetter, database *sql.DB, job *db.Job, runID int64, terminal bool, confirm func() error) error {
	receipt, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind)
	if err != nil {
		return err
	}
	if receipt != nil && receipt.Complete() {
		return nil
	}
	var unconfirmed error
	if terminal {
		raw, err := client.GetObject(ctx, inventoryResultStreamKey(db.HostTelemetryRawKind, job.ID, runID))
		switch {
		case err == nil && len(bytes.TrimSpace(raw)) > 0:
			if unconfirmed = confirm(); unconfirmed == nil {
				stream, err := telemetryarchive.DecodeHost(bytes.NewReader(raw))
				if err != nil {
					return fmt.Errorf("completed host telemetry retained in the results bundle: %w", err)
				}
				return importCompleteHostTelemetry(ctx, database, job.ID, runID, stream)
			}
		case err != nil && !r2.IsNotFound(err):
			return fmt.Errorf("read completed host telemetry: %w", err)
		}
	}
	if err := ctx.Err(); err != nil {
		return errors.Join(unconfirmed, err)
	}
	raw, err := client.GetObject(ctx, r2keys.JobAttemptLiveHostTelemetry(job.ID, runID))
	if r2.IsNotFound(err) {
		return unconfirmed
	}
	if err != nil {
		return errors.Join(unconfirmed, fmt.Errorf("read live host telemetry: %w", err))
	}
	samples, err := hosttelemetry.ParseJSONL(bytes.NewReader(raw))
	if err != nil {
		return errors.Join(unconfirmed, fmt.Errorf("parse live host telemetry: %w", err))
	}
	return errors.Join(unconfirmed, importHostSamples(database, job.ID, runID, samples))
}

// syncInventoryCompleteStream archives a terminal attempt's confirmed complete
// timeseries or rich telemetry stream. An unconfirmed stream is neither
// imported nor published, so nothing of unknown provenance enters custody.
// Without R2 the imported rows stay in SQLite, pending.
func syncInventoryCompleteStream(ctx context.Context, client r2ObjectGetter, database *sql.DB, job *db.Job, runID int64, kind string, confirm func() error) error {
	obj, err := db.GetRawTelemetryObject(database, runID, kind)
	if err != nil {
		return err
	}
	if obj != nil && obj.Complete() {
		return nil
	}
	raw, err := client.GetObject(ctx, inventoryResultStreamKey(kind, job.ID, runID))
	if r2.IsNotFound(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read completed stream: %w", err)
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	if err := confirm(); err != nil {
		return err
	}
	if kind == db.TimeseriesRawKind {
		stream, err := telemetryarchive.DecodeTimeseries(bytes.NewReader(raw))
		if err != nil {
			return fmt.Errorf("completed stream retained in the results bundle: %w", err)
		}
		return archiveCompleteTimeseries(ctx, database, job.ID, runID, stream, timeseriesTenant(job))
	}
	stream, err := telemetryarchive.DecodeRich(bytes.NewReader(raw))
	if err != nil {
		return fmt.Errorf("completed stream retained in the results bundle: %w", err)
	}
	return archiveCompleteRichTelemetry(ctx, database, job.ID, runID, stream)
}

// parseCompletionRecord extracts run_id, exit_code, start_time, and end_time from a
// runner completion record (<id>.completion.json). Missing or malformed
// fields yield zeros or nil exit_code.
func parseCompletionRecord(data []byte) (runID int64, exitCode *int, startTime, endTime int64) {
	var rec struct {
		RunID     int64 `json:"run_id"`
		ExitCode  *int  `json:"exit_code"`
		StartTime int64 `json:"start_time"`
		EndTime   int64 `json:"end_time"`
	}
	if json.Unmarshal(data, &rec) != nil {
		return 0, nil, 0, 0
	}
	return rec.RunID, rec.ExitCode, rec.StartTime, rec.EndTime
}

// parseCompletionRecordTimes extracts run_id, start_time, and end_time from a
// runner completion record (<id>.completion.json). Missing or malformed
// fields yield zeros.
func parseCompletionRecordTimes(data []byte) (runID, startTime, endTime int64) {
	runID, _, startTime, endTime = parseCompletionRecord(data)
	return runID, startTime, endTime
}

// unsettledPublicationWindow bounds how long after its last stored
// observation a finished job's attempt report is still re-read. An agent that
// retains custody of a slow upload keeps retrying within this window; past it,
// the stored state stays as last observed rather than costing an R2 read on
// every sync.
const unsettledPublicationWindow = 7 * 24 * time.Hour

// missingPublicationWindow bounds how long after a finished job ended its
// attempt report is looked for when none was ever stored. It is shorter than
// unsettledPublicationWindow because a job whose agent never publishes a
// report would otherwise cost an R2 read on every sync for the full window.
const missingPublicationWindow = 24 * time.Hour

// maxPendingRawTelemetryJobs bounds how many jobs with pending raw telemetry
// one pass hydrates and reads. Candidates beyond it remain pending.
const maxPendingRawTelemetryJobs = 100

// settlingStageMaxBudget caps the settling refresh within one host sync. The
// refresh is optional history work; it must not consume the time the same pass
// needs to observe status, dispatch queued jobs, and record the sync.
const settlingStageMaxBudget = 10 * time.Second

// settlingStageBudget returns the time the settling refresh may use: at most
// settlingStageMaxBudget and at most a third of what remains of the pass.
func settlingStageBudget(ctx context.Context, now time.Time) time.Duration {
	budget := settlingStageMaxBudget
	if deadline, ok := ctx.Deadline(); ok {
		if third := deadline.Sub(now) / 3; third < budget {
			budget = third
		}
	}
	if budget < 0 {
		return 0
	}
	return budget
}

func publicationRefreshBounds(now time.Time) (unsettledSince, missingSince int64) {
	return now.Add(-unsettledPublicationWindow).Unix(), now.Add(-missingPublicationWindow).Unix()
}

// HostsWithSettlingPublication selects R2-pull hosts with finished attempts
// whose publication, raw telemetry, or execution-source receipt still needs
// observation. These hosts need sync passes even without an active job.
// Independent scans retain confirmed hosts alongside an error when another
// scan fails; callers must not treat that set as exhaustive.
func HostsWithSettlingPublication(ctx context.Context, database *sql.DB, now time.Time) ([]string, error) {
	unsettledSince, missingSince := publicationRefreshBounds(now)
	var errs []error
	hosts, err := db.ListHostsWithUnsettledPublication(ctx, database, unsettledSince, missingSince)
	if err != nil {
		errs = append(errs, err)
	}
	pending, err := listInventoryJobsWithPendingRawTelemetry(ctx, database, "", missingSince)
	if err != nil {
		errs = append(errs, err)
	} else {
		for _, job := range pending {
			if !slices.Contains(hosts, job.Host) {
				hosts = append(hosts, job.Host)
			}
		}
	}
	sources, err := listPendingInventorySources(ctx, database, "", missingSince)
	if err != nil {
		errs = append(errs, err)
	} else {
		for _, source := range sources {
			if !slices.Contains(hosts, source.host) {
				hosts = append(hosts, source.host)
			}
		}
	}
	runtimes, err := listPendingInventoryRuntimes(ctx, database, "", missingSince)
	if err != nil {
		errs = append(errs, err)
	} else {
		for _, runtime := range runtimes {
			if !slices.Contains(hosts, runtime.host) {
				hosts = append(hosts, runtime.host)
			}
		}
	}
	selected := hosts[:0]
	for _, host := range hosts {
		if hostUsesR2Queue(host) {
			selected = append(selected, host)
		}
	}
	return selected, errors.Join(errs...)
}

// syncSettlingInventoryPublications refreshes terminal publication, telemetry,
// source receipts, and runtime evidence independently. Sources and runtime
// follow exact physical attempts; publication jobs already handled this pass
// are skipped.
//
// ctx ends the refresh between its steps and interrupts the unsettled-
// publication scan; anything not refreshed stays pending for a later pass.
func syncSettlingInventoryPublications(ctx context.Context, database *sql.DB, host string, seen map[int64]bool, now time.Time) int {
	sourceUpdates := syncPendingInventorySources(ctx, database, host, now)
	if ctx.Err() != nil {
		return sourceUpdates
	}
	runtimeUpdates := syncPendingInventoryRuntimes(ctx, database, host, now)
	if ctx.Err() != nil {
		return sourceUpdates + runtimeUpdates
	}
	unsettledSince, missingSince := publicationRefreshBounds(now)
	jobs, err := db.ListJobsWithUnsettledPublication(ctx, database, host, unsettledSince, missingSince)
	if err != nil {
		slog.Debug("failed to list jobs with unsettled publication", "component", "sync", "host", host, "error", err)
		return sourceUpdates + runtimeUpdates
	}
	if ctx.Err() != nil {
		return sourceUpdates + runtimeUpdates
	}
	hostJobs, err := listInventoryJobsWithPendingRawTelemetry(ctx, database, host, missingSince)
	if err != nil {
		slog.Warn("failed to list jobs with pending raw telemetry", "component", "sync", "host", host, "error", err)
	} else {
		for _, candidate := range hostJobs {
			if !slices.ContainsFunc(jobs, func(job *db.Job) bool { return job.ID == candidate.ID }) {
				jobs = append(jobs, candidate)
			}
		}
	}
	pending := jobs[:0]
	for _, job := range jobs {
		if !seen[job.ID] {
			pending = append(pending, job)
		}
	}
	if len(pending) == 0 || ctx.Err() != nil {
		return sourceUpdates + runtimeUpdates
	}
	return sourceUpdates + runtimeUpdates + syncInventoryPublicationReportsFunc(ctx, database, pending)
}

var syncInventoryPublicationReportsFunc = syncInventoryPublicationReports

// Include recent completed attempts independently of publication readiness:
// a failed telemetry read must not withhold a successfully observed report.
// Historical collector policy can be unknown: current logical-job tags do
// not prove that an attempt produced no host observations. Keep those streams
// pending until a complete R2 receipt is established. Basic and rich samples
// are expected after process start; relational samples without a receipt also
// keep an attempt pending. Unreadable completion proof is never absence.
//
// Recent raw attempt end times bound candidates through the recent-end index.
// job_status remains authoritative for attempt selection and the time window.
// The owning context bounds both candidate scanning and job hydration.
func listInventoryJobsWithPendingRawTelemetry(ctx context.Context, database *sql.DB, host string, since int64) ([]*db.Job, error) {
	notComplete := `latest_run_id NOT IN (SELECT attempt_id FROM job_timeseries_raw_objects WHERE kind = ? AND ` + db.RawTelemetryCompleteSQL + `)`
	started := `(job_status.start_time IS NOT NULL AND job_status.start_time != 0)`
	rows, err := database.QueryContext(ctx, `SELECT id FROM (
		SELECT id, latest_run_id,
		       `+notComplete+` AS host_pending,
		       (`+started+` OR EXISTS (SELECT 1 FROM job_timeseries WHERE job_timeseries.attempt_id = job_status.latest_run_id))
		         AND `+notComplete+` AS timeseries_pending,
		       (`+started+` OR EXISTS (SELECT 1 FROM job_telemetry_samples WHERE job_telemetry_samples.attempt_id = job_status.latest_run_id))
		         AND `+notComplete+` AS rich_pending
		  FROM job_status
		 WHERE id IN (
			SELECT job_id FROM job_attempts
			WHERE end_time IS NOT NULL AND end_time != 0 AND end_time >= ?
		 )
		   AND effective_target_kind = ? AND tombstoned = 0 AND end_time >= ?
		   AND host != '' AND (? = '' OR host = ?)
		) WHERE host_pending OR timeseries_pending OR rich_pending
		ORDER BY latest_run_id DESC`,
		db.HostTelemetryRawKind, db.TimeseriesRawKind, db.TelemetryRawKind,
		since, string(db.JobTargetInventoryHost), since, host, host)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var candidates []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		candidates = append(candidates, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if err := rows.Close(); err != nil {
		return nil, err
	}
	var pending []*db.Job
	// Start where the previous capped pass stopped, wrapping, so candidates
	// that never settle cannot keep older ones from being read.
	start := pendingRawTelemetryStart(host, len(candidates))
	hydrated := 0
	for i := 0; i < len(candidates) && hydrated < maxPendingRawTelemetryJobs; i++ {
		hydrated++
		job, err := db.GetJobByIDContext(ctx, database, candidates[(start+i)%len(candidates)])
		if err != nil {
			return nil, err
		}
		if job != nil && db.IsTerminalStatus(job.Status) {
			pending = append(pending, job)
		}
	}
	if len(candidates) > 0 {
		setPendingRawTelemetryStart(host, (start+hydrated)%len(candidates))
	}
	return pending, nil
}

var (
	pendingRawTelemetryMu     sync.Mutex
	pendingRawTelemetryCursor = map[string]int{}
)

// pendingRawTelemetryStart returns the candidate index the next capped pass
// begins at for host, kept within n.
func pendingRawTelemetryStart(host string, n int) int {
	pendingRawTelemetryMu.Lock()
	defer pendingRawTelemetryMu.Unlock()
	if n == 0 || pendingRawTelemetryCursor[host] >= n {
		return 0
	}
	return pendingRawTelemetryCursor[host]
}

func setPendingRawTelemetryStart(host string, i int) {
	pendingRawTelemetryMu.Lock()
	defer pendingRawTelemetryMu.Unlock()
	pendingRawTelemetryCursor[host] = i
}
