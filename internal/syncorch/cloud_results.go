package syncorch

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloudsync"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/notify"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/telemetryarchive"
	"github.com/osteele/weft/internal/transferbw"
)

const cloudInstanceOpslogLookback = 7 * 24 * time.Hour

const (
	// opslogSyncTimeout is the overall budget for the opslog sync phase.
	opslogSyncTimeout = 60 * time.Second
	// opslogRequestTimeout caps each individual R2 opslog fetch.
	opslogRequestTimeout = 10 * time.Second
	// syncJobMarkerParallel bounds concurrent R2 object probes and downloads.
	syncJobMarkerParallel = 10
)

// routineCompletionBackfillLookback bounds automatic retries for terminal
// attempts whose authoritative completion metadata has not arrived. Older
// attempts remain eligible for the explicit historical repair sweep.
const routineCompletionBackfillLookback = 24 * time.Hour

type CloudJobResultsOptions struct {
	SyncOpslogs bool
}

// SyncCloudJobResults checks current cloud job attempts for R2 result markers.
// This covers both legacy Vast.ai-backend jobs and campaign-launched
// queue-runner jobs. Historical or orphaned marker recovery belongs to
// SyncCloudJobResultsRepair, not the routine sync path.
func SyncCloudJobResults(parent context.Context, cfg *config.Config, database *sql.DB, verbose bool) int {
	return SyncCloudJobResultsWithOptions(parent, cfg, database, verbose, CloudJobResultsOptions{SyncOpslogs: true})
}

func SyncCloudJobResultsWithOptions(parent context.Context, cfg *config.Config, database *sql.DB, verbose bool, opts CloudJobResultsOptions) int {
	if parent == nil {
		parent = context.Background()
	}
	updated := 0
	if repaired, err := db.ResetJobsOnTerminalLaunches(database); err != nil {
		if verbose {
			fmt.Fprintf(os.Stderr, "Warning: terminal cloud job repair: %v\n", err)
		}
	} else if len(repaired) > 0 {
		updated += len(repaired)
		if verbose {
			fmt.Printf("Repaired %d stale cloud job assignment(s) on terminal instances\n", len(repaired))
		}
	}

	if cfg == nil || cfg.R2Settings().Bucket == "" || cfg.R2Settings().AccessKeyID == "" {
		return updated
	}

	r2Cfg, err := R2Config(cfg)
	if err != nil {
		// A broken reference or unreadable credential source must reach the
		// nonverbose daemon log, not only a verbose terminal: callers reading
		// the returned count otherwise see an ordinary zero.
		slog.Warn("R2 credential resolution failed; results sync disabled this round", "component", "sync", "error", err)
		if verbose {
			fmt.Fprintf(os.Stderr, "Warning: R2 credentials: %v\n", err)
		}
		return updated
	}
	r2Client, err := r2.New(r2Cfg)
	if err != nil {
		slog.Warn("R2 client build failed; results sync disabled this round", "component", "sync", "error", err)
		if verbose {
			fmt.Fprintf(os.Stderr, "Warning: R2 client: %v\n", err)
		}
		return updated
	}

	// Cap this phase at the opslog sync budget, derived from the parent so
	// caller cancellation also propagates here.
	ctx, cancel := context.WithTimeout(parent, opslogSyncTimeout)
	defer cancel()

	updatedInstanceIDs := make(map[int64]struct{})
	currentUpdated, currentInstanceIDs := syncCurrentCloudJobResults(ctx, database, r2Client, verbose)
	updated += currentUpdated
	for instanceID := range currentInstanceIDs {
		updatedInstanceIDs[instanceID] = struct{}{}
	}

	if opts.SyncOpslogs {
		// Use a fresh context for opslog sync — the shared ctx may be nearly
		// expired after job-marker and timeseries syncing consumed most of its budget.
		// Still derived from parent so caller cancellation propagates.
		opslogCtx, opslogCancel := context.WithTimeout(parent, opslogSyncTimeout)
		defer opslogCancel()
		if err := SyncCloudInstanceOpslogs(opslogCtx, r2Client, database, nil, verbose); err != nil && verbose {
			fmt.Fprintf(os.Stderr, "Warning: instance ops log sync failed: %v\n", err)
		}
	}

	for instanceID := range updatedInstanceIDs {
		updateInstanceTerminationReason(database, instanceID)
	}

	// Safety net: finalize jobs stuck "running" on completed launches.
	// Checks R2 for late-arriving .complete markers before marking dead.
	// A missing observer or canceled read preserves unknown outcomes.
	repaired, finalizeErr := campaign.FinalizeStuckJobsWithR2Check(ctx, database, r2Client)
	if finalizeErr != nil {
		slog.Warn("failed to finalize stuck jobs", "component", "sync", "error", finalizeErr)
	}
	for _, jobID := range repaired {
		slog.Info("finalized stuck job on completed launch", "component", "sync", "job_id", jobID)
	}
	updated += len(repaired)

	// Backfill HF download bandwidth observations from historical phase timings.
	// Idempotent — skips datacenters that already have observations.
	BackfillHFDownloadObservations(database)

	return updated
}

func SyncCloudJobResultsRepair(parent context.Context, cfg *config.Config, database *sql.DB, verbose bool) int {
	if parent == nil {
		parent = context.Background()
	}
	if cfg == nil || cfg.R2Settings().Bucket == "" || cfg.R2Settings().AccessKeyID == "" {
		return 0
	}

	r2Client, err := r2NewResolved(cfg)
	if err != nil {
		slog.Warn("R2 credentials unavailable; historical completion repair disabled this round", "component", "sync", "error", err)
		if verbose {
			fmt.Fprintf(os.Stderr, "Warning: %v\n", err)
		}
		return 0
	}

	ctx, cancel := context.WithTimeout(parent, opslogSyncTimeout)
	defer cancel()
	updated, updatedInstanceIDs := syncBroadCloudJobResults(ctx, database, r2Client, verbose)
	for instanceID := range updatedInstanceIDs {
		updateInstanceTerminationReason(database, instanceID)
	}
	BackfillHFDownloadObservations(database)
	return updated
}

func syncBroadCloudJobResults(ctx context.Context, database *sql.DB, r2Client *r2.Client, verbose bool) (int, map[int64]struct{}) {
	updated := 0
	updatedInstanceIDs := make(map[int64]struct{})
	markers, err := r2Client.ListJobMarkers(ctx, "jobs/")
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			slog.Debug("cloud repair sync skipped", "component", "sync", "reason", "R2 storage unreachable")
		} else if verbose {
			slog.Warn("R2 list failed", "component", "sync", "error", err)
		}
		return updated, updatedInstanceIDs
	}

	if verbose && (len(markers.Completed) > 0 || len(markers.Started) > 0) {
		fmt.Printf("Checking %d completed + %d started historical cloud job marker(s)...\n",
			len(markers.Completed), len(markers.Started))
	}

	completedJobIDs := make(map[int64]bool, len(markers.Completed))

	{
		sem := make(chan struct{}, syncJobMarkerParallel)
		var mu sync.Mutex
		var wg sync.WaitGroup

		for _, jobIDStr := range markers.Completed {
			if ctx.Err() != nil {
				break
			}
			jobID, _ := strconv.ParseInt(jobIDStr, 10, 64)
			if jobID == 0 || !markers.HasUnprocessedComplete(jobID) {
				continue
			}

			sem <- struct{}{}
			wg.Add(1)
			go func(jobID int64, jobIDStr string) {
				defer func() { <-sem; wg.Done() }()
				result := syncOneCompletedJobMarker(ctx, database, r2Client, markers, jobID, jobIDStr, verbose)
				if result.completed {
					mu.Lock()
					updated++
					completedJobIDs[jobID] = true
					if result.updatedInstanceID > 0 {
						updatedInstanceIDs[result.updatedInstanceID] = struct{}{}
					}
					mu.Unlock()
				}
			}(jobID, jobIDStr)
		}
		wg.Wait()
	}

	{
		sem := make(chan struct{}, syncJobMarkerParallel)
		var mu sync.Mutex
		var eligibilityWarnings sync.Map
		var wg sync.WaitGroup

		for _, jobIDStr := range markers.Started {
			if ctx.Err() != nil {
				break
			}
			jobID, _ := strconv.ParseInt(jobIDStr, 10, 64)
			if jobID == 0 || completedJobIDs[jobID] {
				continue
			}

			sem <- struct{}{}
			wg.Add(1)
			go func(jobID int64) {
				defer func() { <-sem; wg.Done() }()

				runID, ok, err := JobEligibleForStartedMarker(database, jobID)
				if err != nil {
					if _, loaded := eligibilityWarnings.LoadOrStore(err.Error(), struct{}{}); !loaded {
						slog.Warn("failed to check started-marker eligibility", "component", "sync", "job_id", jobID, "error", err, "note", "further warnings with the same error are suppressed")
					}
					return
				}
				if !ok || !markers.HasStartedMarker(jobID, r2keys.JobAttemptStarted(jobID, runID)) {
					return
				}
				if syncExpectedStartedJobMarker(ctx, database, r2Client, jobID, runID, verbose) {
					mu.Lock()
					updated++
					mu.Unlock()
				}
			}(jobID)
		}
		wg.Wait()
	}

	{
		sem := make(chan struct{}, syncJobMarkerParallel)
		var wg sync.WaitGroup

		for _, jobIDStr := range markers.Started {
			if ctx.Err() != nil {
				break
			}
			jobID, _ := strconv.ParseInt(jobIDStr, 10, 64)
			if jobID == 0 || completedJobIDs[jobID] {
				continue
			}

			sem <- struct{}{}
			wg.Add(1)
			go func(jobID int64) {
				defer func() { <-sem; wg.Done() }()
				if err := syncCloudLiveTimeseries(ctx, r2Client, database, jobID); err != nil && verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s live timeseries sync failed: %v\n", ids.FormatJobID(jobID), err)
				}
				if err := syncCloudLiveTelemetry(ctx, r2Client, database, jobID); err != nil && verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s live telemetry sync failed: %v\n", ids.FormatJobID(jobID), err)
				}
				if err := syncCloudLiveHostTelemetry(ctx, r2Client, database, jobID); err != nil && verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s live host telemetry sync failed: %v\n", ids.FormatJobID(jobID), err)
				}
			}(jobID)
		}
		wg.Wait()
	}

	return updated, updatedInstanceIDs
}

func markStartedJobFromMarker(database *sql.DB, jobID int64, startTimeUnix int64) error {
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		return err
	}
	if startTimeUnix <= 0 {
		return nil
	}
	_, err := database.Exec(
		`UPDATE job_attempts
		 SET start_time = ?
		 WHERE id = (SELECT id FROM job_attempts WHERE job_id = ? AND end_time IS NULL ORDER BY attempt_number DESC LIMIT 1)`,
		startTimeUnix, jobID,
	)
	return err
}

// AllowCompletedMarkerFallback reports whether a sync may use AnyCompletedKey
// to recover when the marker isn't found at the current latest_run_id.
//
// This fires in two cases:
//   - Queued jobs with no launch_id (legacy fallback for orphaned R2 markers).
//   - Terminal jobs that need backfill: cleanupStaleAttempts may have advanced
//     latest_run_id past the run_id where the agent uploaded the marker, so we
//     must look across all run_ids to recover authoritative timestamps.
//   - Non-terminal cloud jobs whose latest attempt drifted past the actual
//     run_id that uploaded completion. This can happen when placement cleanup
//     or move retries created a replacement attempt before R2 completion sync.
func AllowCompletedMarkerFallback(currentStatus string, launchID sql.NullInt64, needsBackfill bool) bool {
	if currentStatus == db.StatusQueued && !launchID.Valid {
		return true
	}
	if db.IsTerminalStatus(currentStatus) && needsBackfill {
		return true
	}
	if launchID.Valid {
		switch currentStatus {
		case db.StatusStarting, db.StatusRunning, db.StatusPaused:
			return true
		}
	}
	return false
}

func completedMarkerFallbackSafe(database *sql.DB, currentStatus string, launchID sql.NullInt64, jobID int64) bool {
	if !launchID.Valid {
		return true
	}
	switch currentStatus {
	case db.StatusRunning, db.StatusStarting:
	default:
		return true
	}
	var phase string
	if err := database.QueryRow(
		`SELECT instance_phase FROM launch_live_state WHERE launch_id = ?`,
		launchID.Int64,
	).Scan(&phase); err != nil {
		return false
	}
	verb, phaseJobID, ok := campaign.ParsePhaseJobID(phase)
	return !(ok && verb == campaign.PhaseRunning && phaseJobID == jobID)
}

type completedMarkerResult struct {
	updatedInstanceID int64
	completed         bool
}

type cloudAttemptSyncCandidate struct {
	JobID        int64
	RunID        int64
	LaunchID     int64
	Status       string
	LaunchStatus string
	// AttemptStatus is the selected attempt's own status. It differs from
	// Status when the job reads terminal by intent (a cancel recorded against
	// a live rental) while its attempt is still open.
	AttemptStatus string
}

// awaitsStartedMarker reports whether the candidate's exact attempt has not
// yet been observed to start. A canceled or killed job whose attempt is still
// queued on its rental qualifies too: the instance may start it anyway, and
// that start is the positive evidence the cancel sweep acts on.
func (c cloudAttemptSyncCandidate) awaitsStartedMarker() bool {
	switch c.Status {
	case db.StatusQueued:
		return true
	case db.StatusCanceled, db.StatusKilled:
		return c.AttemptStatus == db.StatusQueued
	}
	return false
}

func syncCurrentCloudJobResults(ctx context.Context, database *sql.DB, r2Client *r2.Client, verbose bool) (int, map[int64]struct{}) {
	candidates, err := listCloudAttemptSyncCandidates(database, time.Now())
	if err != nil {
		if verbose {
			fmt.Fprintf(os.Stderr, "Warning: list cloud job sync candidates: %v\n", err)
		}
		return 0, nil
	}
	if len(candidates) == 0 {
		return 0, nil
	}
	if verbose {
		fmt.Printf("Checking %d current cloud job attempt(s)...\n", len(candidates))
	}

	sem := make(chan struct{}, syncJobMarkerParallel)
	var mu sync.Mutex
	var wg sync.WaitGroup
	updated := 0
	updatedInstanceIDs := make(map[int64]struct{})

	for _, candidate := range candidates {
		if ctx.Err() != nil {
			break
		}
		if candidate.RunID <= 0 {
			continue
		}
		sem <- struct{}{}
		wg.Add(1)
		go func(candidate cloudAttemptSyncCandidate) {
			defer func() { <-sem; wg.Done() }()

			result := syncExpectedCompletedJobMarker(ctx, database, r2Client, candidate.JobID, candidate.RunID, verbose)
			if result.completed {
				mu.Lock()
				updated++
				if result.updatedInstanceID > 0 {
					updatedInstanceIDs[result.updatedInstanceID] = struct{}{}
				}
				mu.Unlock()
				return
			}

			started := false
			if candidate.awaitsStartedMarker() {
				started = syncExpectedStartedJobMarker(ctx, database, r2Client, candidate.JobID, candidate.RunID, verbose)
				if started {
					mu.Lock()
					updated++
					if candidate.LaunchID > 0 {
						updatedInstanceIDs[candidate.LaunchID] = struct{}{}
					}
					mu.Unlock()
				}
			}
			if started || candidate.Status == db.StatusStarting || candidate.Status == db.StatusRunning || candidate.Status == db.StatusPaused {
				if err := syncCloudLiveTimeseries(ctx, r2Client, database, candidate.JobID); err != nil && verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s live timeseries sync failed: %v\n", ids.FormatJobID(candidate.JobID), err)
				}
				if err := syncCloudLiveTelemetry(ctx, r2Client, database, candidate.JobID); err != nil && verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s live telemetry sync failed: %v\n", ids.FormatJobID(candidate.JobID), err)
				}
				if err := syncCloudLiveHostTelemetry(ctx, r2Client, database, candidate.JobID); err != nil && verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s live host telemetry sync failed: %v\n", ids.FormatJobID(candidate.JobID), err)
				}
			}
		}(candidate)
	}
	wg.Wait()
	return updated, updatedInstanceIDs
}

// SyncTargetedCloudJobResults checks R2 completion markers for a small set of
// user-requested jobs. It intentionally does not contact cloud providers or
// acquire the global cloud reconcile lease; display commands use it to ingest
// already-uploaded completions even while a broader cloud sync is busy.
func SyncTargetedCloudJobResults(parent context.Context, cfg *config.Config, database *sql.DB, jobIDs []int64, verbose bool) int {
	if parent == nil {
		parent = context.Background()
	}
	if cfg == nil || cfg.R2Settings().Bucket == "" || cfg.R2Settings().AccessKeyID == "" {
		return 0
	}
	r2Client, err := r2NewResolved(cfg)
	if err != nil {
		slog.Warn("R2 credentials unavailable; targeted completion check disabled this round", "component", "sync", "error", err)
		if verbose {
			fmt.Fprintf(os.Stderr, "Warning: %v\n", err)
		}
		return 0
	}
	return SyncTargetedCloudJobResultsWithClient(parent, database, r2Client, jobIDs, verbose)
}

// SyncTargetedCloudJobResultsWithClient is the testable core of
// SyncTargetedCloudJobResults.
func SyncTargetedCloudJobResultsWithClient(ctx context.Context, database *sql.DB, r2Client *r2.Client, jobIDs []int64, verbose bool) int {
	if ctx == nil {
		ctx = context.Background()
	}
	if database == nil || r2Client == nil || len(jobIDs) == 0 {
		return 0
	}
	seen := make(map[int64]struct{}, len(jobIDs))
	updated := 0
	updatedInstanceIDs := make(map[int64]struct{})
	for _, jobID := range jobIDs {
		if jobID <= 0 {
			continue
		}
		if _, ok := seen[jobID]; ok {
			continue
		}
		seen[jobID] = struct{}{}
		if ctx.Err() != nil {
			break
		}
		// Publication reports live outside the results prefix and can advance
		// after the completion marker has been processed. Refresh the requested
		// attempt independently of the completion-marker gate so diagnostics do
		// not remain pinned to an earlier pending sequence.
		syncTargetedAttemptPublication(ctx, r2Client, database, jobID)
		markers, err := r2Client.ListJobMarkers(ctx, r2keys.JobPrefix(jobID)+"/")
		if err != nil {
			if verbose {
				fmt.Fprintf(os.Stderr, "Warning: cloud job %s marker scan failed: %v\n", ids.FormatJobID(jobID), err)
			}
			continue
		}
		if !markers.HasUnprocessedComplete(jobID) {
			// Every observed completion is settled. The one exception is the
			// job's own latest attempt when it still owes the facts a user
			// stop could not supply and its exact .complete marker exists:
			// that settlement drained it unread, so it is read again.
			if runID, awaiting, err := db.LatestCloudAttemptAwaitingStopEvidence(database, jobID); err != nil {
				if verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s stop evidence check failed: %v\n", ids.FormatJobID(jobID), err)
				}
			} else if awaiting && markers.HasCompletedMarker(jobID, r2keys.JobAttemptComplete(jobID, runID)) {
				result := syncExpectedCompletedJobMarker(ctx, database, r2Client, jobID, runID, verbose)
				if result.completed {
					updated++
					if result.updatedInstanceID > 0 {
						updatedInstanceIDs[result.updatedInstanceID] = struct{}{}
					}
					continue
				}
			}
			if syncTargetedAttemptSource(ctx, r2Client, database, jobID, verbose) {
				updated++
			}
			continue
		}
		result := syncOneCompletedJobMarker(ctx, database, r2Client, markers, jobID, strconv.FormatInt(jobID, 10), verbose)
		if result.completed {
			updated++
			if result.updatedInstanceID > 0 {
				updatedInstanceIDs[result.updatedInstanceID] = struct{}{}
			}
		}
	}
	for instanceID := range updatedInstanceIDs {
		updateInstanceTerminationReason(database, instanceID)
	}
	return updated
}

func syncTargetedAttemptPublication(ctx context.Context, r2Client *r2.Client, database *sql.DB, jobID int64) {
	var runID sql.NullInt64
	if err := database.QueryRow(
		`SELECT latest_run_id FROM job_status WHERE id = ? AND tombstoned = 0`,
		jobID,
	).Scan(&runID); err != nil || !runID.Valid || runID.Int64 <= 0 {
		return
	}
	campaign.SyncAttemptPublicationReport(ctx, r2Client, database, jobID, runID.Int64)
}

func syncTargetedAttemptSource(ctx context.Context, r2Client *r2.Client, database *sql.DB, jobID int64, verbose bool) bool {
	var runID sql.NullInt64
	if err := database.QueryRow(
		`SELECT latest_run_id FROM job_status WHERE id = ? AND tombstoned = 0`,
		jobID,
	).Scan(&runID); err != nil || !runID.Valid || runID.Int64 <= 0 {
		return false
	}
	pending, err := campaign.CloudSourceReceiptPending(database, jobID, runID.Int64)
	if err != nil || !pending {
		if err != nil && verbose {
			fmt.Fprintf(os.Stderr, "Warning: cloud job %s source receipt state failed: %v\n", ids.FormatJobID(jobID), err)
		}
		return false
	}
	changed, err := campaign.SyncCloudSourceExecution(ctx, r2Client, database, jobID, runID.Int64, "", time.Time{})
	if err != nil {
		if verbose {
			fmt.Fprintf(os.Stderr, "Warning: cloud job %s source receipt remains pending: %v\n", ids.FormatJobID(jobID), err)
		}
		return false
	}
	return changed
}

// stopEvidencePendingExpr is true (correlated on job_status js) when the
// job's latest attempt still owes the physical facts a user stop could not
// supply — the same predicate as db.CloudAttemptAwaitsStopEvidence: stop
// intent on the job, a rental binding on the attempt, no observed exit, and
// the attempt either still open or closed only by stop/teardown bookkeeping.
// It reads the attempt's own launch_id, because job_status hides the launch of
// an attempt closed with a canceled teardown outcome. It is bounded exactly
// like the rest of the routine set: a live launch at any age, otherwise the
// attempt end, the launch's end/creation, or the stop request inside the
// routine lookback. Older rows are left to the explicit repair and targeted
// syncs. Bind args: 4 live launch statuses, then the cutoff three times.
const stopEvidencePendingExpr = `EXISTS (
	SELECT 1 FROM job_attempts sa
	JOIN jobs sj ON sj.id = sa.job_id
	LEFT JOIN launches sl ON sl.id = sa.launch_id
	WHERE sa.id = js.latest_run_id AND sa.job_id = js.id
	  AND sa.launch_id IS NOT NULL AND sa.abandoned_at IS NULL AND sa.exit_code IS NULL
	  AND (sa.end_time IS NULL OR sa.status IN ('` + db.StatusCanceled + `', '` + db.StatusKilled + `'))
	  AND sj.requested_status IN ('` + db.StatusCanceled + `', '` + db.StatusKilled + `')
	  AND NOT EXISTS (SELECT 1 FROM hedge_attempts sha WHERE sha.attempt_id = sa.id)
	  AND (sl.status IN (?, ?, ?, ?)
	       OR COALESCE(NULLIF(sa.end_time, 0), sl.ended_at, sl.created_at, 0) >= ?
	       OR COALESCE(sj.cancel_requested_at, 0) >= ?
	       OR COALESCE(sj.killed_at, 0) >= ?)
)`

func stopEvidencePendingArgs(cutoff int64) []any {
	return []any{
		db.LaunchStatusLaunching, db.LaunchStatusRunning, db.LaunchStatusPaused, db.LaunchStatusGrace,
		cutoff, cutoff, cutoff,
	}
}

// listCloudAttemptSyncCandidates returns the current cloud job attempts the
// routine results sync must check: live attempts at any age and terminal
// attempts inside the routine completion-backfill lookback.
//
// Open/recent attempts and live/recent launch bindings bound a conservative
// candidate set. The canonical status and COALESCE lookback below decide
// eligibility; a nonauthoritative sibling cannot replace the selected run.
//
// A job the user canceled or killed reads terminal by intent, but its attempt
// may still owe its own start, exit and end: still open on its rental, closed
// by cancel bookkeeping at the request time, or closed by launch teardown.
// Those attempts stay candidates (stopEvidencePendingExpr) until their exit is
// recorded, within the same bounds.
func listCloudAttemptSyncCandidates(database *sql.DB, now time.Time) ([]cloudAttemptSyncCandidate, error) {
	terminalCutoff := now.Add(-routineCompletionBackfillLookback).Unix()
	args := []any{}
	args = append(args, stopEvidencePendingArgs(terminalCutoff)...)
	args = append(args,
		terminalCutoff,
		db.LaunchStatusLaunching, db.LaunchStatusRunning, db.LaunchStatusPaused, db.LaunchStatusGrace, terminalCutoff,
		db.LaunchStatusLaunching, db.LaunchStatusRunning, db.LaunchStatusPaused, db.LaunchStatusGrace, terminalCutoff,
		db.StatusQueued, db.StatusStarting, db.StatusRunning, db.StatusPaused,
		db.StatusCompleted, db.StatusFailed, db.StatusDead, db.StatusKilled,
		terminalCutoff,
		db.StatusCompleted, db.StatusFailed, db.StatusDead, db.StatusKilled, terminalCutoff,
		db.StatusCanceled, db.StatusKilled,
	)
	args = append(args, stopEvidencePendingArgs(terminalCutoff)...)
	rows, err := database.Query(`
		SELECT js.id, COALESCE(js.latest_run_id, 0), js.status, js.launch_id, l.status,
		       js.start_time, js.end_time, js.exit_code, js.last_synced_status,
		       (p.attempt_id IS NULL OR p.required_artifacts_state IN ('pending', 'unknown')
		        OR p.drain_state IN ('pending', 'unknown')),
		       EXISTS (
		         SELECT 1 FROM job_attempts sa
		         WHERE sa.id = js.latest_run_id
		           AND json_extract(sa.job_metadata, '$.source.execution.dispatch_mode') = 'pinned_cloud_manifest'
		           AND COALESCE(json_extract(sa.job_metadata, '$.source.execution.verification'), '') IN ('', 'pending')
		       ),
		       COALESCE((SELECT ca.status FROM job_attempts ca WHERE ca.id = js.latest_run_id), ''),
		       `+stopEvidencePendingExpr+`
		FROM job_status js
		LEFT JOIN launches l ON l.id = js.launch_id
		LEFT JOIN attempt_publication_state p ON p.attempt_id = js.latest_run_id
		WHERE js.id IN (
			-- Live authority: open attempts stay candidates at any age.
			SELECT job_id FROM job_attempts WHERE end_time IS NULL
			UNION
			-- Recent terminal authority: attempts closed inside the routine
			-- backfill lookback.
			SELECT job_id FROM job_attempts
			WHERE end_time IS NOT NULL AND end_time != 0 AND end_time >= ?
			UNION
			-- Launch custody, legacy bindings: attempts still owned by a live
			-- instance, or by an instance ended or created inside the lookback.
			SELECT job_id FROM job_attempts
			WHERE launch_id IN (
				SELECT cl.id FROM launches cl
				WHERE cl.status IN (?, ?, ?, ?)
				   OR COALESCE(cl.ended_at, cl.created_at) >= ?
			)
			UNION
			-- Launch custody, target-backed bindings.
			SELECT job_id FROM job_attempts
			WHERE target_id IN (
				SELECT ct.id FROM execution_targets ct
				WHERE ct.kind = 'rental_instance' AND ct.launch_id IN (
					SELECT cl.id FROM launches cl
					WHERE cl.status IN (?, ?, ?, ?)
					   OR COALESCE(cl.ended_at, cl.created_at) >= ?
				)
			)
		)
		AND js.tombstoned = 0
		  AND (
		    (js.launch_id IS NOT NULL AND (
		      js.status IN (?, ?, ?, ?)
		      OR (
		        js.status IN (?, ?, ?, ?)
		        AND COALESCE(l.ended_at, NULLIF(js.end_time, 0), l.created_at) >= ?
		      )
		    ))
		    OR (js.launch_id IS NULL
		      AND js.status IN (?, ?, ?, ?)
		      AND js.latest_run_id IS NOT NULL
		      AND EXISTS (
		        SELECT 1 FROM job_attempts ja
		        WHERE ja.id = js.latest_run_id AND ja.job_id = js.id
		          AND ja.launch_id IS NULL AND ja.end_time IS NOT NULL
		          AND ja.end_time != 0 AND ja.end_time >= ?
		      ))
		    -- Canceled or killed by intent while the attempt still owes its
		    -- own start/exit/end: open on its rental, or closed only by stop
		    -- or teardown bookkeeping (whose launch the view hides).
		    OR (js.status IN (?, ?) AND `+stopEvidencePendingExpr+`)
		  )
		ORDER BY js.id`,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var candidates []cloudAttemptSyncCandidate
	for rows.Next() {
		var (
			c                       cloudAttemptSyncCandidate
			startTime               sql.NullInt64
			endTime                 sql.NullInt64
			exitCode                sql.NullInt64
			lastSyncedStatus        sql.NullString
			launchID                sql.NullInt64
			launchStatus            sql.NullString
			publicationNeedsRefresh bool
			sourceNeedsRefresh      bool
			stopEvidencePending     bool
		)
		if err := rows.Scan(
			&c.JobID, &c.RunID, &c.Status, &launchID, &launchStatus,
			&startTime, &endTime, &exitCode, &lastSyncedStatus, &publicationNeedsRefresh, &sourceNeedsRefresh,
			&c.AttemptStatus, &stopEvidencePending,
		); err != nil {
			return nil, err
		}
		if launchID.Valid {
			c.LaunchID = launchID.Int64
		}
		if launchStatus.Valid {
			c.LaunchStatus = launchStatus.String
		}
		switch c.Status {
		case db.StatusQueued, db.StatusStarting, db.StatusRunning, db.StatusPaused:
			if db.IsLiveLaunchStatus(c.LaunchStatus) {
				candidates = append(candidates, c)
			}
		case db.StatusCanceled:
			// A canceled job is read only while its attempt still owes the
			// physical facts the cancel could not supply; a recorded exit
			// settles it.
			if stopEvidencePending {
				candidates = append(candidates, c)
			}
		case db.StatusCompleted, db.StatusFailed, db.StatusDead, db.StatusKilled:
			launchlessRecovery := !launchID.Valid && c.RunID > 0
			if stopEvidencePending || sourceNeedsRefresh || publicationNeedsRefresh || cloudAttemptNeedsCompletionBackfill(c.Status, startTime, endTime, exitCode, lastSyncedStatus) || launchlessRecovery {
				candidates = append(candidates, c)
			}
		}
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return candidates, nil
}

func cloudAttemptNeedsCompletionBackfill(jobStatus string, startTime, endTime, exitCode sql.NullInt64, lastSyncedStatus sql.NullString) bool {
	switch jobStatus {
	case db.StatusCompleted, db.StatusFailed, db.StatusDead, db.StatusKilled:
		if !startTime.Valid || !endTime.Valid || !exitCode.Valid {
			return true
		}
		if startTime.Int64 == 0 || endTime.Int64 == 0 {
			return true
		}
		return !lastSyncedStatus.Valid || lastSyncedStatus.String != jobStatus
	default:
		return false
	}
}

func syncExpectedStartedJobMarker(ctx context.Context, database *sql.DB, r2Client *r2.Client, jobID, runID int64, verbose bool) bool {
	data, err := r2Client.GetObject(ctx, r2keys.JobAttemptStarted(jobID, runID))
	if err != nil {
		return false
	}
	startTimeUnix, _ := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err := markStartedJobFromMarker(database, jobID, startTimeUnix); err != nil {
		slog.Warn("failed to update cloud job to running", "component", "sync", "job_id", jobID, "error", err)
		return false
	}
	if verbose {
		fmt.Printf("  cloud job %s: started\n", ids.FormatJobID(jobID))
	}
	return true
}

// processedMarkerWriter is the subset of r2.Client needed to mark a completion
// as processed.
type processedMarkerWriter interface {
	PutMarker(ctx context.Context, key string) error
}

// markRejectedCompletionProcessed delegates to
// campaign.MarkRejectedCompletionProcessed; see there for which rejections
// are permanent and settle the marker. Returns true if the marker was written.
func markRejectedCompletionProcessed(ctx context.Context, w processedMarkerWriter, jobID, runID int64, err error) bool {
	return campaign.MarkRejectedCompletionProcessed(ctx, w, jobID, runID, err)
}

// syncOneCompletedJobMarker processes a single completed-job R2 marker.
func syncOneCompletedJobMarker(
	ctx context.Context,
	database *sql.DB,
	r2Client *r2.Client,
	markers *r2.JobMarkers,
	jobID int64,
	jobIDStr string,
	verbose bool,
) completedMarkerResult {
	// Check current job status directly.
	var currentStatus string
	var latestRunID, launchID sql.NullInt64
	if err := database.QueryRow(
		"SELECT status, latest_run_id, launch_id FROM job_status WHERE id = ? AND tombstoned = 0",
		jobID,
	).Scan(&currentStatus, &latestRunID, &launchID); err != nil {
		// Job is gone from the DB (tombstoned or never existed). Mark every
		// observed .complete marker as processed at its own attempt key so
		// the gate skips this job on future syncs.
		for completeKey := range markers.CompletedKeysForJob(jobID) {
			_ = r2Client.PutMarker(ctx, r2.PairedProcessedKey(completeKey))
		}
		return completedMarkerResult{}
	}
	if latestRunID.Valid {
		campaign.SyncAttemptPublicationReport(ctx, r2Client, database, jobID, latestRunID.Int64)
	}
	if db.IsTerminalStatus(currentStatus) && latestRunID.Valid {
		if err := syncCloudLiveHostTelemetry(ctx, r2Client, database, jobID); err != nil {
			slog.Warn("failed to retrieve terminal live host telemetry",
				"component", "sync", "job_id", jobID, "run_id", latestRunID.Int64, "error", err)
		}
	}

	needsBackfill := false
	if db.IsTerminalStatus(currentStatus) {
		var backfillErr error
		needsBackfill, backfillErr = db.NeedsCloudCompletionBackfill(database, jobID)
		if backfillErr != nil {
			slog.Warn("failed to evaluate cloud completion backfill need", "component", "sync", "job_id", jobID, "error", backfillErr)
			return completedMarkerResult{}
		}
		if !needsBackfill && latestRunID.Valid {
			needsBackfill, backfillErr = campaign.CloudSourceReceiptPending(database, jobID, latestRunID.Int64)
			if backfillErr != nil {
				slog.Warn("failed to evaluate cloud source receipt backfill need", "component", "sync", "job_id", jobID, "run_id", latestRunID.Int64, "error", backfillErr)
				return completedMarkerResult{}
			}
		}
		if !needsBackfill && latestRunID.Valid {
			needsBackfill, backfillErr = attemptTelemetryBackfillPending(database, latestRunID.Int64)
			if backfillErr != nil {
				slog.Warn("failed to evaluate cloud telemetry archival need", "component", "sync", "job_id", jobID, "error", backfillErr)
				return completedMarkerResult{}
			}
		}
		// An accepted launch-less completion (the fenced attribution write
		// raced away after the completion consumed its payload) looks
		// terminal-complete to the checks above while its physical attempt
		// still has no launch. The observed unprocessed marker is positive
		// evidence this attempt produced the completion, so it stays
		// recoverable: one more ingestion pass re-reads the payload for
		// corrections and lets fenced sibling attribution retry. A missing
		// launch is never evidence of another launch — settlement below
		// proceeds without attribution once the payload is confirmed applied.
		if !needsBackfill && latestRunID.Valid {
			launchMissing, missingErr := db.CloudAttemptLaunchAttributionMissing(database, latestRunID.Int64)
			if missingErr != nil {
				slog.Warn("failed to evaluate launch attribution recovery", "component", "sync", "job_id", jobID, "run_id", latestRunID.Int64, "error", missingErr)
				return completedMarkerResult{}
			}
			if launchMissing {
				needsBackfill = true
			}
		}
		if !needsBackfill {
			if latestRunID.Valid {
				deferSettlement, settleErr := shouldDeferCompletionSettlement(database, latestRunID.Int64, launchID)
				if settleErr != nil || deferSettlement {
					slog.Debug("leaving completion unprocessed until publication drain is observed",
						"component", "sync", "job_id", jobID, "run_id", latestRunID.Int64, "error", settleErr)
					return completedMarkerResult{}
				}
			}
			slog.Debug("skipping cloud completion sync for terminal job with complete metadata",
				"component", "sync", "job_id", jobID, "reason", "terminal_complete_skip")
			if latestRunID.Valid {
				settleCompletedAttempt(ctx, r2Client, jobID, latestRunID.Int64, markers.CompletedKeysForJob(jobID))
			} else {
				for completeKey := range markers.CompletedKeysForJob(jobID) {
					_ = r2Client.PutMarker(ctx, r2.PairedProcessedKey(completeKey))
				}
			}
			return completedMarkerResult{}
		}
		slog.Debug("attempting cloud completion backfill for terminal job",
			"component", "sync", "job_id", jobID, "reason", "terminal_incomplete_backfill")
	}

	runID := int64(0)
	if latestRunID.Valid {
		runID = latestRunID.Int64
	}
	if !markers.HasCompletedMarker(jobID, r2keys.JobAttemptComplete(jobID, runID)) {
		if !AllowCompletedMarkerFallback(currentStatus, launchID, needsBackfill) {
			return completedMarkerResult{}
		}
		if altKey, ok := markers.AnyCompletedKey(jobID); ok {
			altRunID := r2keys.ExtractRunID(altKey)
			if altRunID != runID && !completedMarkerFallbackSafe(database, currentStatus, launchID, jobID) {
				return completedMarkerResult{}
			}
			runID = altRunID
		} else {
			return completedMarkerResult{}
		}
	}

	return syncCompletedJobAtRun(ctx, database, r2Client, jobID, jobIDStr, runID, verbose, markers.CompletedKeysForJob(jobID))
}

func syncExpectedCompletedJobMarker(ctx context.Context, database *sql.DB, r2Client *r2.Client, jobID, runID int64, verbose bool) completedMarkerResult {
	if runID <= 0 {
		return completedMarkerResult{}
	}
	return syncCompletedJobAtRun(ctx, database, r2Client, jobID, strconv.FormatInt(jobID, 10), runID, verbose, nil)
}

func syncCompletedJobAtRun(
	ctx context.Context,
	database *sql.DB,
	r2Client *r2.Client,
	jobID int64,
	jobIDStr string,
	runID int64,
	verbose bool,
	observedCompleteKeys map[string]struct{},
) completedMarkerResult {
	campaign.SyncAttemptPublicationReport(ctx, r2Client, database, jobID, runID)
	processed, err := r2Client.ObjectExists(ctx, r2keys.JobAttemptProcessed(jobID, runID))
	if err != nil {
		return completedMarkerResult{}
	}
	if processed {
		// A settlement is a claim the completion was consumed. For an exact
		// attempt that still owes the facts a user stop could not supply (stop
		// intent, rental binding, no recorded exit), that claim is false: it
		// was made while the job read terminal by intent and drained the
		// completion unread (wb303). The .complete marker lives in the
		// control plane and survives settlement, so its own record is read
		// again for this attempt only; nothing else reopens a settled marker.
		awaiting, awaitErr := db.CloudAttemptAwaitsStopEvidence(database, jobID, runID)
		if awaitErr != nil {
			slog.Warn("failed to evaluate stop evidence for settled completion", "component", "sync", "job_id", jobID, "run_id", runID, "error", awaitErr)
			return completedMarkerResult{}
		}
		processed = !awaiting
	}
	if processed {
		pending, pendingErr := campaign.CloudSourceReceiptPending(database, jobID, runID)
		if pendingErr != nil || !pending {
			return completedMarkerResult{}
		}
		changed, sourceErr := campaign.SyncCloudSourceExecution(ctx, r2Client, database, jobID, runID, "", time.Time{})
		if sourceErr != nil {
			slog.Warn("processed completion source receipt remains pending", "component", "sync", "job_id", jobID, "run_id", runID, "error", sourceErr)
			return completedMarkerResult{}
		}
		return completedMarkerResult{completed: changed}
	}

	resultPrefix := r2keys.JobAttemptResultsPrefix(jobID, runID)
	completeKey := r2keys.JobAttemptComplete(jobID, runID)

	var (
		exitCode      *int
		startTimeUnix int64
		endTimeUnix   int64
		failureReason string
		killReason    string
		semantic      *db.CompletionSemanticOutcome
		source        = campaign.SourceResults
		tmpDir        string
		haveDownload  bool
	)

	markerData, markerLastModified, markerErr := r2Client.GetObjectWithMeta(ctx, completeKey)
	if markerErr != nil {
		return completedMarkerResult{}
	}
	marker, markerParseErr := db.ParseJobCompletionMarker(markerData)
	if markerParseErr != nil || (marker.RunID != 0 && marker.RunID != runID) {
		return completedMarkerResult{}
	}
	if err := db.RecordJobRentalReceipt(database, jobID, runID, marker.RentalSpend); err != nil {
		slog.Warn("job rental receipt rejected", "job_id", jobID, "run_id", runID, "error", err)
		return completedMarkerResult{}
	}
	semantic = marker.WorkerResult

	tmpDir, err = os.MkdirTemp("", fmt.Sprintf("weft-cloud-%d-*", jobID))
	if err == nil {
		if err := r2Client.DownloadResults(ctx, resultPrefix, tmpDir); err == nil {
			haveDownload = true
			parsed := db.ParseCloudJobResult(tmpDir, jobIDStr)
			exitCode, startTimeUnix, endTimeUnix = parsed.ExitCode, parsed.StartTimeUnix, parsed.EndTimeUnix
			failureReason, killReason = parsed.FailureReason, parsed.KillReason
			if parsed.RunID != 0 && parsed.RunID != runID ||
				(marker.RunID != 0 && exitCode != nil && *exitCode != marker.ExitCode) ||
				(marker.WorkerResult != nil && parsed.Semantic != nil && *marker.WorkerResult != *parsed.Semantic) {
				os.RemoveAll(tmpDir)
				return completedMarkerResult{}
			}
			if semantic == nil {
				semantic = parsed.Semantic
			}
			if _, ingestErr := db.IngestCloudJobPublicationReport(database, tmpDir, jobIDStr, jobID, runID); ingestErr != nil {
				slog.Warn("failed to ingest completion publication report",
					"component", "sync", "job_id", jobID, "run_id", runID, "error", ingestErr)
			}
		}
	}

	if exitCode == nil {
		code := marker.ExitCode
		exitCode = &code
		startTimeUnix, endTimeUnix = marker.StartTime, marker.EndTime
		source = campaign.SourceMarkerFallback
		failureReason, killReason = marker.FailureReason, marker.KillReason
	}

	if startTimeUnix == 0 {
		if data, err := r2Client.GetObject(ctx, r2keys.JobAttemptStarted(jobID, runID)); err == nil {
			startTimeUnix, _ = strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
		}
	}

	recordResult, err := db.RecordCloudJobCompletionWithTransition(database, jobID, *exitCode, startTimeUnix, endTimeUnix, failureReason, killReason, markerLastModified, runID, semantic)
	if err != nil {
		if markRejectedCompletionProcessed(ctx, r2Client, jobID, runID, err) {
			slog.Debug("marked permanently unrecordable cloud completion processed",
				"component", "sync", "job_id", jobID, "run_id", runID, "error", err)
			os.RemoveAll(tmpDir)
			return completedMarkerResult{}
		}
		if errors.Is(err, db.ErrCloudCompletionChronologyConflict) {
			// The report's positive facts contradict the selected attempt, so
			// nothing was stamped and the attempt-scoped marker is retained:
			// the attempt's own completion may still arrive at this key.
			slog.Debug("cloud completion contradicts selected attempt record; marker retained",
				"component", "sync", "job_id", jobID, "run_id", runID, "error", err)
		} else {
			slog.Warn("failed to update cloud job status", "component", "sync", "job_id", jobID, "error", err)
		}
		os.RemoveAll(tmpDir)
		return completedMarkerResult{}
	}
	updatedInstanceID := recordResult.LaunchID
	if _, sourceErr := campaign.SyncCloudSourceExecution(ctx, r2Client, database, jobID, runID, failureReason, markerLastModified); sourceErr != nil {
		slog.Warn("cloud source receipt remains pending", "component", "sync", "job_id", jobID, "run_id", runID, "error", sourceErr)
	}
	result := completedMarkerResult{updatedInstanceID: updatedInstanceID, completed: true}

	host := ""
	if updatedInstanceID > 0 {
		host = db.LaunchHost(updatedInstanceID)
	}
	if recordResult.StopEvidenceApplied {
		// Synthetic closure was already terminal; retain its physical
		// correction in the audit without firing another terminal hook.
		// Requested user holds remain authoritative.
		oplog.LogJob(oplog.OpJobSync, jobID, host, oplog.WithDetailf(
			"synthetic bookkeeping on run %d replaced by its own completion: start=%d end=%d exit=%d source=%s",
			runID, startTimeUnix, endTimeUnix, *exitCode, source))
	}
	if recordResult.Transitioned {
		if *exitCode == 0 && (semantic == nil || !semantic.Failed()) {
			oplog.LogJob(oplog.OpJobComplete, jobID, host, oplog.WithDetailf("cloud exit=0 source=%s", source))
			notify.JobTerminal(database, jobID, db.StatusCompleted, exitCode)
		} else {
			oplog.LogJob(oplog.OpJobFail, jobID, host, oplog.WithDetailf("cloud exit=%d source=%s", *exitCode, source))
			notify.JobTerminal(database, jobID, db.StatusFailed, exitCode)
		}
	}

	rawRetentionReady := true
	if haveDownload {
		// Each raw stream file is opened and decoded once; exactly the
		// decoded bytes are relayed to the attempt's immutable R2 key, and
		// rows are pruned only with that receipt. A failed relay still
		// imports the decoded samples so they stay relational, and keeps the
		// results bundle (the producer's copy) unsettled so a later pass can
		// retry. A malformed file is neither imported nor relayed.
		timeseriesPath := filepath.Join(tmpDir, fmt.Sprintf("%d.timeseries.jsonl", jobID))
		if info, statErr := os.Stat(timeseriesPath); statErr == nil && info.Size() > 0 {
			preserveErr, importErr := relayCloudTimeseriesFile(ctx, r2Client, database, jobID, runID, timeseriesPath, "single")
			if preserveErr != nil {
				rawRetentionReady = false
				slog.Warn("failed to preserve cloud raw timeseries", "component", "sync", "job_id", jobID, "run_id", runID, "error", preserveErr)
				if verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s raw timeseries retention failed: %v\n", ids.FormatJobID(jobID), preserveErr)
				}
			}
			if importErr != nil {
				rawRetentionReady = false
				slog.Warn("failed to import cloud final timeseries", "component", "sync", "job_id", jobID, "run_id", runID, "error", importErr)
				if verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s final timeseries import failed: %v\n", ids.FormatJobID(jobID), importErr)
				}
			}
		}
		telemetryPath := filepath.Join(tmpDir, fmt.Sprintf("%d.telemetry.jsonl", jobID))
		if info, statErr := os.Stat(telemetryPath); statErr == nil && info.Size() > 0 {
			preserveErr, importErr := relayCloudTelemetryFile(ctx, r2Client, database, jobID, runID, telemetryPath)
			if preserveErr != nil {
				rawRetentionReady = false
				slog.Warn("failed to preserve cloud raw telemetry", "component", "sync", "job_id", jobID, "run_id", runID, "error", preserveErr)
				if verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s raw telemetry retention failed: %v\n", ids.FormatJobID(jobID), preserveErr)
				}
			}
			if importErr != nil {
				rawRetentionReady = false
				slog.Warn("failed to import cloud final telemetry", "component", "sync", "job_id", jobID, "run_id", runID, "error", importErr)
				if verbose {
					fmt.Fprintf(os.Stderr, "Warning: cloud job %s final telemetry import failed: %v\n", ids.FormatJobID(jobID), importErr)
				}
			}
		}
		hostTelemetryPath := filepath.Join(tmpDir, fmt.Sprintf("%d.host-telemetry.jsonl", jobID))
		if info, statErr := os.Stat(hostTelemetryPath); statErr == nil && info.Size() > 0 {
			preserveErr, importErr := relayCloudHostTelemetryFile(ctx, r2Client, database, jobID, runID, hostTelemetryPath)
			if preserveErr != nil {
				rawRetentionReady = false
				slog.Warn("failed to preserve cloud host telemetry", "component", "sync", "job_id", jobID, "run_id", runID, "error", preserveErr)
			}
			if importErr != nil {
				rawRetentionReady = false
				slog.Warn("failed to import cloud host telemetry", "component", "sync", "job_id", jobID, "run_id", runID, "error", importErr)
			}
		}

		if timings := cloudsync.ExtractPhaseTimings(jobID, tmpDir); timings != nil {
			// Phase timings are best-effort telemetry (not job status): the
			// authoritative completion was already recorded above, and these
			// values are re-derived from R2 on a later sync pass, so a dropped
			// write on lock contention is acceptable.
			if err := db.UpsertJobPhaseTimings(database, timings); err != nil {
				slog.Warn("failed to store phase timings", "component", "sync", "job_id", jobID, "error", err)
			}
			if launch, err := db.GetLaunch(database, updatedInstanceID); err == nil && launch != nil {
				recordCloudDownloadObservation(database, launch.Provider, launch.DataCenter, timings)
			}
		}

		cloudsync.WriteVastaiLogsToCacheForRun(jobID, runID, tmpDir)
	}

	if verbose {
		statusLabel := db.StatusCompleted
		if *exitCode != 0 {
			statusLabel = db.StatusFailed
		}
		fmt.Printf("  cloud job %s: %s (exit %d)\n", ids.FormatJobID(jobID), statusLabel, *exitCode)
	}

	if source == campaign.SourceResults {
		deferSettlement, settleErr := shouldDeferCompletionSettlement(database, runID, sql.NullInt64{Int64: updatedInstanceID, Valid: updatedInstanceID > 0})
		if settleErr != nil {
			slog.Warn("failed to evaluate publication drain before completion cleanup",
				"component", "sync", "job_id", jobID, "run_id", runID, "error", settleErr)
			deferSettlement = true
		}
		if !deferSettlement && rawRetentionReady {
			settleCompletedAttempt(ctx, r2Client, jobID, runID, observedCompleteKeys)
		}
	}
	os.RemoveAll(tmpDir)
	return result
}

// attemptTelemetryBackfillPending keeps producer results available while known
// samples lack complete-stream custody. An absent stream is normal for attempts
// that did not collect it; a registered snapshot is positive evidence of work
// still awaiting the producer's complete stream.
func attemptTelemetryBackfillPending(database *sql.DB, runID int64) (bool, error) {
	pending, err := db.AttemptHasRawTelemetryRows(database, runID)
	if err != nil || pending {
		return pending, err
	}
	for _, kind := range [...]string{db.TimeseriesRawKind, db.TelemetryRawKind, db.HostTelemetryRawKind} {
		archive, err := db.GetRawTelemetryObject(database, runID, kind)
		if err != nil {
			return false, fmt.Errorf("read %s archive: %w", kind, err)
		}
		if archive == nil {
			continue
		}
		if !archive.Complete() {
			return true, nil
		}
		if kind == db.HostTelemetryRawKind {
			rollup, err := db.GetHostTelemetryRollup(database, runID)
			if err != nil {
				return false, err
			}
			if rollup == nil {
				return true, nil
			}
		}
	}
	return false, nil
}

func shouldDeferCompletionSettlement(database *sql.DB, runID int64, launchID sql.NullInt64) (bool, error) {
	if pending, err := attemptTelemetryBackfillPending(database, runID); err != nil || pending {
		return true, err
	}
	var drainState string
	err := database.QueryRow(`SELECT drain_state FROM attempt_publication_state WHERE attempt_id = ?`, runID).Scan(&drainState)
	if err == nil {
		return drainState == db.PublicationStatePending, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return true, err
	}
	if !launchID.Valid || launchID.Int64 <= 0 {
		// No publication report and no launch to observe: the attempt row is
		// the only settlement authority. A missing launch is unknown custody,
		// never pending work and never another launch's evidence. Defer only
		// while the attempt's authoritative completion metadata is still
		// incomplete — a corrected payload may still land and must be read
		// before the results prefix is drained. A terminal row with applied
		// metadata is positive evidence the results were consumed, so the
		// marker settles without launch attribution instead of parking
		// forever.
		return attemptCompletionMetadataIncomplete(database, runID)
	}
	launch, err := db.GetLaunch(database, launchID.Int64)
	if err != nil {
		return true, err
	}
	return !launch.IsTerminal(), nil
}

// attemptCompletionMetadataIncomplete reports whether the exact attempt still
// lacks the authoritative completion fields a full ingestion writes. Absent
// rows and unknown evidence stay deferred: settlement requires positive
// evidence, never its absence.
func attemptCompletionMetadataIncomplete(database *sql.DB, runID int64) (bool, error) {
	var (
		status           string
		startTime        sql.NullInt64
		endTime          sql.NullInt64
		exitCode         sql.NullInt64
		lastSyncedStatus sql.NullString
	)
	err := database.QueryRow(
		`SELECT status, start_time, end_time, exit_code, last_synced_status
		 FROM job_attempts WHERE id = ?`, runID,
	).Scan(&status, &startTime, &endTime, &exitCode, &lastSyncedStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return true, nil
	}
	if err != nil {
		return true, err
	}
	if !db.IsTerminalStatus(status) {
		return true, nil
	}
	return cloudAttemptNeedsCompletionBackfill(status, startTime, endTime, exitCode, lastSyncedStatus), nil
}

func settleCompletedAttempt(ctx context.Context, r2Client *r2.Client, jobID, runID int64, observedCompleteKeys map[string]struct{}) {
	_ = r2Client.PutMarker(ctx, r2keys.JobAttemptProcessed(jobID, runID))
	_ = r2Client.DeletePrefix(ctx, r2keys.JobAttemptResultsPrefix(jobID, runID))

	// Also mark any other observed .complete markers for this job as
	// processed. Without this, an older attempt can keep the job in the full
	// sync candidate set after the canonical attempt has settled.
	canonicalProcessed := r2keys.JobAttemptProcessed(jobID, runID)
	for completeKey := range observedCompleteKeys {
		otherProcessed := r2.PairedProcessedKey(completeKey)
		if otherProcessed != canonicalProcessed {
			_ = r2Client.PutMarker(ctx, otherProcessed)
		}
	}
}

// recordCloudDownloadObservation derives effective HF download bandwidth from
// phase timings and records it as a transfer observation. Only records for cold
// starts where significant data was downloaded during setup.
func recordCloudDownloadObservation(database *sql.DB, provider, datacenter string, timings *db.JobPhaseTimings) {
	if timings.HFPrewarmDownloadedBytes != nil && timings.HFPrewarmDurationMS != nil && datacenter != "" &&
		*timings.HFPrewarmDownloadedBytes > 0 && *timings.HFPrewarmDurationMS > 0 {
		src := transferbw.HFEndpoint()
		dst := transferbw.CloudEndpoint(provider, datacenter, "")
		_ = transferbw.RecordObservation(database, src, dst, *timings.HFPrewarmDownloadedBytes,
			time.Duration(*timings.HFPrewarmDurationMS)*time.Millisecond)
		return
	}
	if timings.CacheHFPostBytes == nil || timings.SetupStart == nil || timings.SetupEnd == nil || datacenter == "" {
		return
	}
	preBytes := int64(0)
	if timings.CacheHFBytes != nil {
		preBytes = *timings.CacheHFBytes
	}
	downloaded := *timings.CacheHFPostBytes - preBytes
	setupDuration := *timings.SetupEnd - *timings.SetupStart
	if downloaded <= 0 || setupDuration <= 0 {
		return
	}
	src := transferbw.HFEndpoint()
	dst := transferbw.CloudEndpoint(provider, datacenter, "")
	_ = transferbw.RecordObservation(database, src, dst, downloaded,
		time.Duration(setupDuration)*time.Second)
}

var backfillOnce sync.Once

// backfillHFDownloadObservations populates transfer_observations from historical
// job_phase_timings for cold-start jobs. Runs at most once per process.
func BackfillHFDownloadObservations(database *sql.DB) {
	backfillOnce.Do(func() {
		rows, err := database.Query(`
			SELECT l.provider, l.data_center,
			       (jpt.cache_hf_post_bytes - COALESCE(jpt.cache_hf_bytes, 0)) AS downloaded,
			       (jpt.setup_end - jpt.setup_start) AS setup_sec
			FROM job_phase_timings jpt
			JOIN job_attempts ja ON ja.job_id = jpt.job_id
			JOIN launches l ON ja.launch_id = l.id
			WHERE jpt.setup_start > 0 AND jpt.setup_end > 0
			AND jpt.cache_hf_post_bytes > COALESCE(jpt.cache_hf_bytes, 0)
			AND (jpt.setup_end - jpt.setup_start) > 0
			AND l.data_center != ''
			AND l.provider != ''
			AND ('cloud:' || l.provider || ':' || l.data_center) NOT IN (
				SELECT dest_key FROM transfer_observations WHERE source_key = 'hf'
			)`)
		if err != nil {
			return
		}
		defer rows.Close()

		recorded := 0
		for rows.Next() {
			var provider, datacenter string
			var downloaded, setupSec int64
			if err := rows.Scan(&provider, &datacenter, &downloaded, &setupSec); err != nil {
				continue
			}
			src := transferbw.HFEndpoint()
			dst := transferbw.CloudEndpoint(provider, datacenter, "")
			_ = transferbw.RecordObservation(database, src, dst, downloaded,
				time.Duration(setupSec)*time.Second)
			recorded++
		}
		if recorded > 0 {
			slog.Info("backfilled HF download observations", "component", "sync", "count", recorded)
		}
	})
}

// jobEligibleForStartedMarker returns the current run ID for a queued job that
// is still attached to a live cloud instance. This prevents stale R2 .started
// markers from resurrecting jobs that were already reset from failed instances.
func JobEligibleForStartedMarker(database *sql.DB, jobID int64) (int64, bool, error) {
	var (
		currentStatus   string
		latestRunID     sql.NullInt64
		cloudInstanceID sql.NullInt64
		launchStatus    sql.NullString
	)
	if err := database.QueryRow(
		`SELECT status, latest_run_id, launch_id
		 FROM job_status
		 WHERE id = ? AND tombstoned = 0`,
		jobID,
	).Scan(&currentStatus, &latestRunID, &cloudInstanceID); err != nil {
		if err == sql.ErrNoRows {
			return 0, false, nil
		}
		return 0, false, err
	}
	if currentStatus != db.StatusQueued || !cloudInstanceID.Valid {
		return 0, false, nil
	}
	if err := database.QueryRow(
		`SELECT status FROM launches WHERE id = ?`,
		cloudInstanceID.Int64,
	).Scan(&launchStatus); err != nil {
		if err == sql.ErrNoRows {
			return 0, false, nil
		}
		return 0, false, err
	}
	if campaign.IsInstanceTerminal(launchStatus.String) {
		return 0, false, nil
	}

	runID := int64(0)
	if latestRunID.Valid {
		runID = latestRunID.Int64
	}
	return runID, true, nil
}

func updateInstanceTerminationReason(database *sql.DB, instanceID int64) {
	if err := db.RefineInstanceTerminationReason(database, instanceID); err != nil {
		slog.Warn("failed to refine termination reason", "component", "sync", "instance_id", instanceID, "error", err)
	}
}

func R2Config(cfg *config.Config) (r2.Config, error) {
	resolved, err := cfg.R2Settings().Resolved()
	if err != nil {
		return r2.Config{}, err
	}
	return r2.Config{
		AccountID:       resolved.AccountID,
		AccessKeyID:     resolved.AccessKeyID,
		SecretAccessKey: resolved.SecretAccessKey,
		Bucket:          resolved.Bucket,
	}, nil
}

// r2NewResolved builds the results-bucket client from the configured R2
// settings with secret:NAME references resolved. A reference the store cannot
// serve is an error, never a client built from a literal reference string.
func r2NewResolved(cfg *config.Config) (*r2.Client, error) {
	r2Cfg, err := R2Config(cfg)
	if err != nil {
		return nil, fmt.Errorf("R2 credentials: %w", err)
	}
	client, err := r2.New(r2Cfg)
	if err != nil {
		return nil, fmt.Errorf("R2 client: %w", err)
	}
	return client, nil
}

// syncCloudLiveTimeseries imports live JSONL telemetry from R2 for running or
// unresolved cloud jobs that have .started markers but no .complete marker.
func syncCloudLiveTimeseries(ctx context.Context, r2Client *r2.Client, database *sql.DB, jobID int64) error {
	var status string
	var backend sql.NullString
	var latestRunID sql.NullInt64
	if err := database.QueryRowContext(ctx, "SELECT status, backend, latest_run_id FROM job_status WHERE id = ? AND tombstoned = 0", jobID).Scan(&status, &backend, &latestRunID); err != nil {
		return nil
	}
	if db.IsTerminalStatus(status) {
		return nil
	}

	runID := int64(0)
	if latestRunID.Valid {
		runID = latestRunID.Int64
	}
	data, err := r2Client.GetObject(ctx, r2keys.JobAttemptLiveTimeseries(jobID, runID))
	if err != nil || len(data) == 0 {
		return nil
	}

	lastTS, err := db.GetTimeseriesLastTS(database, jobID)
	if err != nil {
		return fmt.Errorf("get last ts: %w", err)
	}

	tenant := "multi"
	if backend.Valid && backend.String == db.BackendVastai {
		tenant = "single"
	}

	samples, err := db.ParseTimeseriesJSONL(bytes.NewReader(data), lastTS, tenant, db.JSONLCheckpoint)
	if err != nil {
		return fmt.Errorf("parse live timeseries for attempt %d: %w", runID, err)
	}
	if len(samples) == 0 {
		return nil
	}

	if err := db.InsertTimeseries(database, jobID, samples); err != nil {
		return fmt.Errorf("insert timeseries: %w", err)
	}
	if runID > 0 {
		if err := db.RefreshTimeseriesSummaryFromRows(database, jobID, runID); err != nil {
			return fmt.Errorf("refresh timeseries summary: %w", err)
		}
	}
	return nil
}

func syncCloudLiveTelemetry(ctx context.Context, r2Client *r2.Client, database *sql.DB, jobID int64) error {
	var status string
	var latestRunID sql.NullInt64
	if err := database.QueryRowContext(ctx, "SELECT status, latest_run_id FROM job_status WHERE id = ? AND tombstoned = 0", jobID).Scan(&status, &latestRunID); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return fmt.Errorf("read job for live telemetry: %w", err)
	}
	if db.IsTerminalStatus(status) {
		return nil
	}

	if !latestRunID.Valid || latestRunID.Int64 <= 0 {
		return fmt.Errorf("job %d has no exact attempt for live telemetry", jobID)
	}
	runID := latestRunID.Int64
	data, err := r2Client.GetObject(ctx, r2keys.JobAttemptLiveTelemetry(jobID, runID))
	if err != nil {
		if r2.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("read live telemetry for attempt %d: %w", runID, err)
	}
	if len(data) == 0 {
		return nil
	}

	var lastTS sql.NullInt64
	if err := database.QueryRowContext(ctx, `SELECT MAX(ts) FROM job_telemetry_samples WHERE attempt_id = ?`, runID).Scan(&lastTS); err != nil {
		return fmt.Errorf("get attempt telemetry last ts: %w", err)
	}

	samples, err := db.ParseTelemetrySamplesJSONL(bytes.NewReader(data), lastTS.Int64, db.JSONLCheckpoint)
	if err != nil {
		return fmt.Errorf("parse live telemetry for attempt %d: %w", runID, err)
	}
	if len(samples) == 0 {
		return nil
	}

	if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, samples); err != nil {
		return fmt.Errorf("insert telemetry: %w", err)
	}
	return nil
}

// syncCloudLiveHostTelemetry imports provisional attempt-scoped observations.
// Only the completed log bundle establishes complete host-stream custody;
// a live checkpoint can lag the file even after execution becomes terminal.
func syncCloudLiveHostTelemetry(ctx context.Context, r2Client *r2.Client, database *sql.DB, jobID int64) error {
	var latestRunID sql.NullInt64
	if err := database.QueryRowContext(ctx, "SELECT latest_run_id FROM job_status WHERE id = ? AND tombstoned = 0", jobID).Scan(&latestRunID); err != nil {
		return fmt.Errorf("read job for host telemetry: %w", err)
	}
	if !latestRunID.Valid || latestRunID.Int64 <= 0 {
		return nil
	}
	runID := latestRunID.Int64
	archive, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind)
	if err != nil {
		return fmt.Errorf("read host telemetry archive: %w", err)
	}
	if archive != nil && archive.Complete() {
		return nil
	}
	data, err := r2Client.GetObject(ctx, r2keys.JobAttemptLiveHostTelemetry(jobID, runID))
	if err != nil {
		if r2.IsNotFound(err) {
			return nil
		}
		return fmt.Errorf("get live host telemetry: %w", err)
	}
	if len(data) == 0 {
		return nil
	}
	samples, err := hosttelemetry.ParseJSONL(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("parse live host telemetry: %w", err)
	}
	return importCloudHostSamples(database, jobID, runID, samples)
}

// importCloudHostTelemetry imports a decoded host stream's observations. A
// non-nil receipt proves exactly the decoded bytes are durable in R2 and
// finalizes them; a nil receipt leaves the rows provisional.
func importCloudHostTelemetry(database *sql.DB, jobID, runID int64, stream *telemetryarchive.HostStream, receipt *telemetryarchive.Receipt) error {
	if err := importCloudHostSamples(database, jobID, runID, stream.Samples); err != nil {
		return err
	}
	if receipt != nil {
		if err := telemetryarchive.FinalizeHost(context.Background(), database, jobID, runID, stream, *receipt); err != nil {
			return fmt.Errorf("finalize host telemetry: %w", err)
		}
	}
	return nil
}

// importCloudHostSamples imports observations by record count: the stream is
// append-only and wall timestamps can move backwards.
func importCloudHostSamples(database *sql.DB, jobID, runID int64, samples []hosttelemetry.Sample) error {
	rollup, err := db.GetHostTelemetryRollup(database, runID)
	if err != nil {
		return err
	}
	imported := 0
	if rollup != nil {
		imported = rollup.SampleCount
	}
	if imported > len(samples) {
		return fmt.Errorf("host telemetry snapshot regressed from %d to %d records", imported, len(samples))
	}
	if imported < len(samples) {
		if err := db.InsertHostTelemetrySamples(database, jobID, runID, samples[imported:]); err != nil {
			return fmt.Errorf("insert host telemetry: %w", err)
		}
	}
	return nil
}

func SyncCloudInstanceOpslogs(ctx context.Context, r2Client *r2.Client, database *sql.DB, instanceIDs map[int64]struct{}, verbose bool) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if ctx.Err() != nil {
		return nil
	}
	if r2Client == nil || database == nil {
		return nil
	}

	var ids []int64
	if instanceIDs != nil {
		ids = make([]int64, 0, len(instanceIDs))
		for id := range instanceIDs {
			if id > 0 {
				ids = append(ids, id)
			}
		}
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	} else {
		var err error
		ids, err = db.ListLaunchIDsNeedingOpslogSync(database, cloudInstanceOpslogLookback)
		if err != nil {
			return fmt.Errorf("list launches needing opslog sync: %w", err)
		}
	}

	if len(ids) == 0 {
		return nil
	}

	if verbose {
		fmt.Printf("Syncing ops logs for %d instance(s)...\n", len(ids))
	}

	// Bounded parallelism for R2 reads
	const maxParallel = 10
	sem := make(chan struct{}, maxParallel)
	var wg sync.WaitGroup
	var mu sync.Mutex
	var timeoutIDs, errorIDs []int64

dispatch:
	for _, instanceID := range ids {
		select {
		case <-ctx.Done():
			break dispatch
		case sem <- struct{}{}:
		}
		wg.Add(1)
		go func(id int64) {
			defer func() { <-sem; wg.Done() }()

			result, err := syncCloudInstanceOpslog(ctx, r2Client, id)
			switch result {
			case opslogSynced:
				_ = db.MarkOpslogSynced(database, id)
			case opslogNotFound:
				_ = db.MarkOpslogNotFound(database, id)
			case opslogError:
				if ctx.Err() != nil {
					return
				}
				mu.Lock()
				if errors.Is(err, context.DeadlineExceeded) {
					_ = db.MarkOpslogTimeout(database, id)
					timeoutIDs = append(timeoutIDs, id)
				} else {
					errorIDs = append(errorIDs, id)
				}
				mu.Unlock()
			}
		}(instanceID)
	}
	wg.Wait()
	if len(timeoutIDs) > 0 {
		slog.Warn("opslog sync timed out", "component", "sync", "count", len(timeoutIDs), "instances", timeoutIDs)
	}
	if len(errorIDs) > 0 {
		slog.Warn("opslog sync errors", "component", "sync", "count", len(errorIDs), "instances", errorIDs)
	}
	return nil
}

// opslogResult describes the outcome of a single opslog sync attempt.
type opslogResult int

const (
	opslogSynced   opslogResult = iota // successfully fetched and cached
	opslogNotFound                     // R2 key does not exist
	opslogError                        // transient error (timeout, network)
)

// relayCloudHostTelemetryFile opens the completed host stream from the
// producer's results bundle, decodes it once, relays exactly the decoded
// bytes, and imports the decoded observations. Without a receipt the rows
// stay provisional.
func relayCloudHostTelemetryFile(ctx context.Context, r2Client *r2.Client, database *sql.DB, jobID, runID int64, path string) (preserveErr, importErr error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	stream, err := telemetryarchive.DecodeHost(file)
	if err != nil {
		return nil, fmt.Errorf("final host telemetry %s retained in the results bundle: %w", path, err)
	}
	receipt, preserveErr := preserveCloudRawTelemetry(ctx, r2Client, jobID, runID, db.HostTelemetryRawKind, stream.Reader(), stream.Identity())
	return preserveErr, importCloudHostTelemetry(database, jobID, runID, stream, receipt)
}

func syncCloudInstanceOpslog(ctx context.Context, r2Client *r2.Client, instanceID int64) (opslogResult, error) {
	if r2Client == nil || instanceID <= 0 {
		return opslogNotFound, nil
	}
	key := r2keys.InstanceOpslog(instanceID)
	cacheSize, _ := oplog.SyncedInstanceLogSize(instanceID)
	if cacheSize > 0 {
		// Incremental: pull only the bytes appended since the last sync.
		// For active rentals the full opslog grows continuously past
		// what fits in the per-fetch budget; the delta is small.
		reqCtx, cancel := context.WithTimeout(ctx, opslogRequestTimeout)
		data, err := r2Client.GetObjectRange(reqCtx, key, cacheSize)
		cancel()
		switch {
		case err == nil:
			if _, appendErr := oplog.AppendSyncedInstanceLog(instanceID, data); appendErr != nil {
				return opslogError, fmt.Errorf("append cached ops log: %w", appendErr)
			}
			return opslogSynced, nil
		case errors.Is(err, r2.ErrRangeNotSatisfiable):
			// 416 happens when offset == size (no new bytes) and when
			// offset > size (server log truncated/rewritten). The
			// no-new-bytes case is the steady state for an active
			// rental and dominates by orders of magnitude — short-
			// circuit it. The truncation case leaves the cache stale
			// until the next non-empty append catches us up; we
			// accept that for the active loop and let the periodic
			// terminal-launch fetch (which always full-GETs) repair
			// stale caches when the launch ends.
			return opslogSynced, nil
		case r2.IsNotFound(err):
			return opslogNotFound, nil
		default:
			return opslogError, fmt.Errorf("get instance ops log range: %w", err)
		}
	}
	reqCtx, cancel := context.WithTimeout(ctx, opslogRequestTimeout)
	defer cancel()
	data, err := r2Client.GetObject(reqCtx, key)
	if err != nil {
		if r2.IsNotFound(err) {
			return opslogNotFound, nil
		}
		return opslogError, fmt.Errorf("get instance ops log: %w", err)
	}
	if len(data) == 0 {
		return opslogNotFound, nil
	}
	if err := oplog.WriteSyncedInstanceLog(instanceID, data); err != nil {
		return opslogError, fmt.Errorf("cache instance ops log: %w", err)
	}
	return opslogSynced, nil
}

// preserveCloudRawTelemetry relays a decoded raw stream from the producer's
// results bundle to the attempt's immutable canonical key, streaming from the
// open downloaded file, and returns the verified receipt. Publish re-verifies
// the file against decoded before uploading, so the receipt describes the
// bytes the samples came from. Without an attempt identity there is no
// canonical key, so the rows are imported without one.
func preserveCloudRawTelemetry(ctx context.Context, r2Client *r2.Client, jobID, runID int64, kind string, src io.ReadSeeker, decoded telemetryarchive.Expectation) (*telemetryarchive.Receipt, error) {
	if runID <= 0 {
		return nil, nil
	}
	if r2Client == nil {
		return nil, telemetryarchive.PendingError(jobID, runID, kind, fmt.Errorf("%w: no R2 client", telemetryarchive.ErrPublicationUnverified))
	}
	receipt, err := telemetryarchive.Publish(ctx, r2Client, jobID, runID, kind, src, decoded)
	if err != nil {
		return nil, telemetryarchive.PendingError(jobID, runID, kind, err)
	}
	return &receipt, nil
}

// samplesAfter returns the samples newer than minTS, sharing the input when
// every sample qualifies.
func samplesAfter[T any](samples []T, minTS int64, ts func(T) int64) []T {
	first := slices.IndexFunc(samples, func(s T) bool { return ts(s) <= minTS })
	if first < 0 {
		return samples
	}
	kept := slices.Clone(samples[:first])
	for _, s := range samples[first+1:] {
		if ts(s) > minTS {
			kept = append(kept, s)
		}
	}
	return kept
}

func timeseriesSampleTS(s db.TimeseriesSample) int64 { return s.Ts }
func richSampleTS(s db.TelemetrySample) int64        { return s.Ts }

// relayCloudTimeseriesFile opens the producer's final timeseries file,
// decodes it once, relays exactly the decoded bytes, and imports the decoded
// samples, finalizing with the receipt when the relay was verified.
func relayCloudTimeseriesFile(ctx context.Context, r2Client *r2.Client, database *sql.DB, jobID, runID int64, path, tenant string) (preserveErr, importErr error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	stream, err := telemetryarchive.DecodeTimeseries(file)
	if err != nil {
		return nil, fmt.Errorf("final timeseries %s retained in the results bundle: %w", path, err)
	}
	receipt, preserveErr := preserveCloudRawTelemetry(ctx, r2Client, jobID, runID, db.TimeseriesRawKind, stream.Reader(), stream.Identity())
	return preserveErr, importCloudTimeseries(database, jobID, runID, stream, tenant, receipt)
}

// importCloudTimeseries imports a decoded final timeseries stream for exactly
// runID. Its own attempt's watermark selects new rows, so a delayed stream
// for a historical attempt neither lands on the current attempt nor loses
// samples to it. A receipt for exactly the decoded bytes finalizes the
// attempt; otherwise rows and the summary remain.
func importCloudTimeseries(database *sql.DB, jobID, runID int64, stream *telemetryarchive.TimeseriesStream, tenant string, receipt *telemetryarchive.Receipt) error {
	if len(stream.Samples) == 0 {
		return nil
	}
	if tenant != "" {
		for i := range stream.Samples {
			stream.Samples[i].Tenant = tenant
		}
	}
	lastTS, err := db.GetTimeseriesLastTSForRun(database, jobID, runID)
	if err != nil {
		return err
	}
	if err := db.InsertTimeseriesForRun(database, jobID, runID, samplesAfter(stream.Samples, lastTS, timeseriesSampleTS)); err != nil {
		return err
	}
	if runID > 0 {
		if receipt != nil {
			return telemetryarchive.FinalizeTimeseries(context.Background(), database, jobID, runID, stream, tenant, *receipt)
		}
		return db.UpsertTimeseriesSummary(database, db.SummarizeTimeseries(jobID, runID, samplesAfter(stream.Samples, 0, timeseriesSampleTS)))
	}
	return nil
}

// relayCloudTelemetryFile is relayCloudTimeseriesFile for rich telemetry.
func relayCloudTelemetryFile(ctx context.Context, r2Client *r2.Client, database *sql.DB, jobID, runID int64, path string) (preserveErr, importErr error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	stream, err := telemetryarchive.DecodeRich(file)
	if err != nil {
		return nil, fmt.Errorf("final telemetry %s retained in the results bundle: %w", path, err)
	}
	receipt, preserveErr := preserveCloudRawTelemetry(ctx, r2Client, jobID, runID, db.TelemetryRawKind, stream.Reader(), stream.Identity())
	return preserveErr, importCloudTelemetry(database, jobID, runID, stream, receipt)
}

// importCloudTelemetry imports a decoded final rich telemetry stream for
// exactly runID. A receipt for exactly the decoded bytes finalizes the
// attempt; otherwise rows remain, with a summary for the latest attempt or a
// rollup for a historical one, so a delayed historical stream never changes
// the current attempt's samples.
func importCloudTelemetry(database *sql.DB, jobID, runID int64, stream *telemetryarchive.RichStream, receipt *telemetryarchive.Receipt) error {
	if len(stream.Samples) == 0 {
		return nil
	}
	if receipt != nil {
		return telemetryarchive.FinalizeRich(context.Background(), database, jobID, runID, stream, *receipt)
	}
	if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, samplesAfter(stream.Samples, 0, richSampleTS)); err != nil {
		return err
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return err
	}
	if job != nil && job.LatestRunID != nil && *job.LatestRunID == runID {
		return db.RefreshJobTelemetrySummary(database, jobID)
	}
	stored, err := db.GetTelemetryByRun(database, runID)
	if err != nil {
		return err
	}
	rollup, err := db.BuildRichTelemetryRollupForJob(database, jobID, runID, stored)
	if err != nil {
		return err
	}
	return db.UpsertRichTelemetryRollup(database, rollup)
}
