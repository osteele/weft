package cmd

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"sort"
	"strings"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/daemonapi"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/explain"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/issuer"
	logutil "github.com/osteele/weft/internal/logging"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/queueblock"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/ssh"
	"github.com/osteele/weft/internal/status"
	"github.com/osteele/weft/internal/syncorch"
	"github.com/spf13/cobra"
)

// Exit codes
const (
	ExitSuccess  = 0
	ExitFailed   = 1
	ExitNotFound = 3
)

var (
	statusSync        bool
	statusNoSync      bool
	statusFast        bool
	statusWait        bool
	statusJSON        bool
	statusWaitTimeout time.Duration
	statusSSHTimeout  time.Duration
)

var syncRentalJobsStatusFunc = syncRentalJobsStatusWithTimeout
var statusSyncHostsFunc = syncStatusHostsWithBounds
var syncJobForStatusWaitFunc = ops.SyncJob

var statusCmd = &cobra.Command{
	Use:   "status [id]...",
	Short: "Check the status of jobs or instances",
	Long: `Check the status of one or more jobs.

Without arguments, shows all active jobs (running, starting, queued)
and recent failures from the last 24 hours.

Job/instance IDs can be specified with prefixes:
  - Job ID: wj42
  - Instance ID: wi42
  - Mixed with inferred type: wj42 43 or wi42 43

Bare numeric IDs are treated as job IDs. Prefix instance IDs with wi.

When targeting jobs, IDs can be specified individually or as ranges:
  - Single ID: 42
  - Single ID (prefixed): wj42
  - Range: 42:47, 42::47, or 42...47 (expands to 42, 43, 44, 45, 46, 47)
  - Range (prefixed): wj42:wj47 or wj42:47
  - List: 42,43,44
  - Mixed: 42 50:52 60,61 (expands to 42, 50, 51, 52, 60, 61)

Duplicate IDs are automatically removed with a warning.

Exit codes:
  0: Status query completed successfully, regardless of job state
  1: Command failed, or --wait observed an unsuccessful job
  3: Requested single job was not found

Without --wait, inspect --json output to determine the job state.

With --wait --json, exactly one final machine-readable document is emitted
when the wait resolves (or times out); wait progress stays on stderr.
Explicit --no-sync stays authoritative with --wait: the wait observes local
state without remote syncs or runner startup.

Examples:
  weft status              # Show all active jobs
  weft status 42
  weft status wj42
  weft status 42:47        # Check jobs 42 through 47
  weft status wj42:wj47    # Check jobs 42 through 47
  weft status 42...47      # Check jobs 42 through 47
  weft status 42,43,44     # Check multiple jobs in one argument
  weft status 42 --fast    # Quick check with 2s timeout
  weft status 42 -t 2m     # Use 2 minute SSH timeout (slow connections)
  weft status 42:47 --wait  # Wait for jobs 42-47 to complete`,
	RunE: runStatus,
}

var runInstanceStatusFromStatusFunc = runInstanceStatus

func init() {
	rootCmd.AddCommand(statusCmd)
	addStatusFlags(statusCmd)
}

func addStatusFlags(cmd *cobra.Command) {
	cmd.Flags().BoolVar(&statusSync, "sync", false, "Perform full sync (30s timeout)")
	cmd.Flags().BoolVar(&statusNoSync, "no-sync", false, "Skip syncing job statuses before checking")
	cmd.Flags().BoolVar(&statusFast, "fast", false, "Use quick 2s timeout (default is 5s)")
	cmd.Flags().BoolVar(&statusWait, "wait", false, "Wait for the job(s) to complete before returning")
	cmd.Flags().BoolVar(&statusJSON, "json", false, "Print machine-readable JSON")
	cmd.Flags().DurationVar(&statusWaitTimeout, "wait-timeout", 0, "Maximum time to wait for completion (0 = no limit)")
	cmd.Flags().DurationVar(&statusWaitTimeout, "timeout", 0, "Alias for --wait-timeout")
	cmd.Flags().MarkHidden("timeout")
	cmd.Flags().DurationVarP(&statusSSHTimeout, "ssh-timeout", "t", 0, "SSH timeout for slow connections (e.g., 2m, 120s)")
}

func runStatus(cmd *cobra.Command, args []string) error {
	if activeEdgeMirror != nil {
		return runJobStatusEdge(cmd, args, activeEdgeMirror)
	}
	if len(args) > 0 && isTopLevelStatusCommand(cmd) {
		kind, err := resolveStatusIDTargetKind(args)
		if err != nil {
			return err
		}
		if kind == idTargetInstance {
			if err := runInstanceStatusFromStatusFunc(cmd, args); err != nil {
				return err
			}
			writeSessionUnprocessedReminderFor(cmd.OutOrStdout())
			return nil
		}
	}

	return runJobStatus(cmd, args)
}

func resolveStatusIDTargetKind(args []string) (idTargetKind, error) {
	kind, err := resolveIDTargetKind(args)
	if err == nil {
		return kind, nil
	}
	if canParseJobIDArgs(args) {
		return idTargetJob, nil
	}
	return kind, err
}

func canParseJobIDArgs(args []string) bool {
	for _, arg := range args {
		if _, err := parseJobIDArg(arg); err != nil {
			return false
		}
	}
	return true
}

func isTopLevelStatusCommand(cmd *cobra.Command) bool {
	return cmd != nil && cmd.Name() == "status" && cmd.Parent() == rootCmd
}

func runJobStatus(cmd *cobra.Command, args []string) error {
	db.MarkCLITiming("status_query", "not_reached")
	db.MarkCLITiming("status_render", "not_reached")
	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	// No args: show all active jobs
	if len(args) == 0 {
		if statusJSON {
			return fmt.Errorf("--json requires at least one job ID; use `weft list --active --format json` for the active-job overview")
		}
		if err := showActiveJobs(database); err != nil {
			return err
		}
		writeSessionUnprocessedReminder(database, cmd.OutOrStdout())
		return nil
	}

	// Parse job IDs (supports ranges, ellipsis, and comma-separated lists).
	jobIDs, err := parseJobIDsInOrder(args)
	if err != nil {
		return err
	}

	// Wait progress is diagnostic output: under --json it must not
	// contaminate the machine-readable stdout stream (wb339).
	progress := cmd.OutOrStdout()
	if statusJSON {
		progress = cmd.ErrOrStderr()
	}
	var tracker *hostConnectionTracker
	if statusWait {
		// An explicit --no-sync stays authoritative with --wait (wb350): the
		// wait then observes local state without remote syncs or runner
		// startup. The default wait keeps its active-refresh semantics.
		if !statusNoSync {
			statusSync = true
		}
		tracker = newHostConnectionTrackerTo(progress)
	}

	// Raise SSH connect timeout for slow connections
	if statusSSHTimeout > 0 {
		ssh.SetMinConnectTimeout(statusSSHTimeout)
	}

	// Collect requested jobs so the cached-first sync policy can decide once.
	prefetchDone := db.BeginCLITiming("status_query", false)
	var jobsForSync []*db.Job
	for _, jobID := range jobIDs {
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job == nil {
			continue
		}
		jobsForSync = append(jobsForSync, job)
	}
	needsSync := liveSyncNeededForJobs(database, jobsForSync, statusSync || statusWait, statusNoSync)
	prefetchDone()

	// Queue-runner startup is only needed when actively progressing work
	// (e.g. --wait); plain read-only status checks should not pay the
	// ssh/rclone-deploy cost. An explicit --no-sync wait observes local
	// state only and must not start runners either.
	startRunners := statusWait && !statusNoSync

	// Sync logic: default bounded quick sync, --fast/--sync/--ssh-timeout tune the bound.
	if needsSync {
		if err := syncExternalStatusJobs(cmd.Context(), database, jobsForSync); err != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "Warning: SkyPilot status refresh failed; showing cached external status: %v\n", err)
		}
		sshTimeout, hostTimeout := statusHostSyncBounds()
		if statusWait {
			hostsToSync := make(map[string]struct{})
			needsRentalSync := false
			var finishedInventoryJobs []*db.Job
			for _, job := range jobsForSync {
				if status.IsTerminal(job.Status) {
					if job.HasInventoryHost() && ops.HostUsesR2Queue(job.Host) {
						finishedInventoryJobs = append(finishedInventoryJobs, job)
					}
					continue
				}
				if job.HasInventoryHost() {
					hostsToSync[job.Host] = struct{}{}
				}
				if job.IsRentalJob() {
					needsRentalSync = true
				}
			}
			hosts := mapKeys(hostsToSync)
			if len(hosts) > 0 {
				completed, unreachable, slow := statusSyncHostsFunc(database, hosts, sshTimeout, hostTimeout, startRunners)
				if !completed {
					if note := buildStaleDataNote(database, unreachable, slow); note != "" {
						fmt.Fprintln(os.Stderr, note)
					}
				}
			}
			if len(finishedInventoryJobs) > 0 {
				outcome := targetedSyncJobs(database, finishedInventoryJobs, sshTimeout, hostTimeout, preDisplayCloudSyncTimeout(statusSync))
				if !outcome.completed() {
					if note := buildTargetedStaleDataNote(database, outcome); note != "" {
						fmt.Fprintln(cmd.ErrOrStderr(), note)
					}
				}
			}
			if needsRentalSync {
				if _, err := syncRentalJobsStatusFunc(database, preDisplayCloudSyncTimeout(statusSync)); err != nil {
					fmt.Fprintf(cmd.ErrOrStderr(), "Warning: rental cloud status sync failed: %v\n", err)
				}
			}
		} else {
			outcome := targetedSyncJobs(database, jobsForSync, sshTimeout, hostTimeout, preDisplayCloudSyncTimeout(statusSync))
			if !outcome.completed() {
				if note := buildTargetedStaleDataNote(database, outcome); note != "" {
					fmt.Fprintln(os.Stderr, note)
				}
			}
		}
	}

	if statusWait {
		db.MarkCLITiming("status_render", "not_measured")
		waitRequests := make([]jobStatusRequest, 0, len(jobIDs))
		waitInputInvalid := false
		for _, jobID := range jobIDs {
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Job %s: %v\n", ids.FormatJobID(jobID), err)
				waitInputInvalid = true
				continue
			}
			if job == nil {
				fmt.Fprintf(os.Stderr, "Job %s not found\n", ids.FormatJobID(jobID))
				waitInputInvalid = true
				continue
			}
			waitRequests = append(waitRequests, jobStatusRequest{ID: jobID, Job: job})
		}
		if len(waitRequests) == 0 {
			return fmt.Errorf("no valid job IDs to wait for")
		}
		results, err := waitForJobsCompletion(cmd.Context(), database, waitRequests, statusWaitTimeout, tracker, progress)
		if err != nil {
			if statusJSON {
				// A timed-out or interrupted observation still owes the
				// consumer one parseable document holding the last observed
				// states; the nonzero outcome below stays truthful and never
				// reports an unobserved job complete (wb339). The wait's
				// deadline has passed, so the document is rendered from local
				// state only: no remote blocked-reason query, and no
				// dependence on the expired or cancelled wait context.
				if jsonErr := writeWaitStatusJSON(context.WithoutCancel(cmd.Context()), database, cmd.OutOrStdout(), waitRequests, results, len(jobIDs) == 1, true); jsonErr != nil {
					return errors.Join(err, jsonErr)
				}
			}
			if errors.Is(err, errWaitTimeout) {
				fmt.Fprintf(os.Stderr, "%v\n", err)
			}
			return err
		}
		allSucceeded := allJobsSucceeded(waitRequests, results)
		if waitInputInvalid {
			allSucceeded = false
		}
		if statusJSON {
			if jsonErr := writeWaitStatusJSON(cmd.Context(), database, cmd.OutOrStdout(), waitRequests, results, len(jobIDs) == 1, false); jsonErr != nil {
				return jsonErr
			}
			if allSucceeded {
				os.Exit(ExitSuccess)
			}
			os.Exit(ExitFailed)
		}
		writeSessionUnprocessedReminder(database, cmd.OutOrStdout())
		if allSucceeded {
			exitCLI(ExitSuccess)
		} else {
			exitCLI(ExitFailed)
		}
	}

	singleJob := len(jobIDs) == 1
	jobs := make([]*db.Job, 0, len(jobIDs))
	for _, jobID := range jobIDs {
		queryDone := db.BeginCLITiming("status_query", false)
		job, err := db.GetJobByID(database, jobID)
		queryDone()
		if err != nil {
			fmt.Fprintf(os.Stderr, "Job %s: %v\n", ids.FormatJobID(jobID), err)
			if singleJob {
				exitCLI(ExitNotFound)
			}
			continue
		}
		if job == nil {
			return fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
		}
		jobs = append(jobs, job)
	}

	hydrateDone := db.BeginCLITiming("status_query", false)
	hydrateErr := hydrateJobsForStatusPresentation(cmd.Context(), database, jobs)
	hydrateDone()
	if hydrateErr != nil {
		return hydrateErr
	}

	views := make([]jobPresentationView, 0, len(jobs))
	printed := 0
	var issuerScope *issuer.Envelope
	if statusJSON {
		issuerScope = observeLedgerIssuer(cmd.Context(), database, "", cmd.ErrOrStderr())
	}
	for _, job := range jobs {
		queryDone := db.BeginCLITiming("status_query", false)
		view, err := buildJobStatusPresentationFromHydratedJob(cmd.Context(), database, job, singleJob)
		queryDone()
		if err != nil {
			return err
		}
		view.Issuer = issuerScope
		views = append(views, view)
		if statusJSON {
			continue
		}
		if printed > 0 {
			fmt.Fprintln(cmd.OutOrStdout(), "---")
		}
		printed++
		renderDone := db.BeginCLITiming("status_render", false)
		renderErr := renderJobPresentation(cmd.OutOrStdout(), cmd.ErrOrStderr(), view)
		renderDone()
		if renderErr != nil {
			return renderErr
		}
	}
	if statusJSON {
		renderDone := db.BeginCLITiming("status_render", false)
		renderErr := writeJobPresentationJSON(cmd.OutOrStdout(), views)
		renderDone()
		if renderErr != nil {
			return renderErr
		}
		return nil
	}

	writeSessionUnprocessedReminder(database, cmd.OutOrStdout())
	return nil
}

var errWaitTimeout = errors.New("wait timeout")

type jobStatusRequest struct {
	ID  int64
	Job *db.Job
}

func waitForJobCompletion(database *sql.DB, jobID int64, timeout time.Duration, tracker *hostConnectionTracker) (*db.Job, error) {
	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	for {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return nil, err
		}
		if job == nil {
			return nil, fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
		}
		if isWaitTerminalStatus(job.Status) {
			return job, nil
		}
		if timeout > 0 && time.Now().After(deadline) {
			return job, fmt.Errorf("%w waiting for job %s", errWaitTimeout, ids.FormatJobID(jobID))
		}

		if shouldAttemptSync(job.Status) {
			if job.IsRentalJob() {
				if _, syncErr := syncRentalJobsStatus(database); syncErr != nil {
					return nil, syncErr
				}
				job, err = db.GetJobByID(database, jobID)
				if err != nil {
					return nil, err
				}
				if job != nil && isWaitTerminalStatus(job.Status) {
					return job, nil
				}
			} else if _, err := ops.SyncJob(database, job, ops.DefaultSyncOptions()); err != nil {
				if ssh.IsConnectionError(err.Error()) {
					if tracker != nil {
						tracker.MarkDown(job.Host)
					}
				} else {
					return nil, err
				}
			} else {
				job, err = db.GetJobByID(database, jobID)
				if err != nil {
					return nil, err
				}
				if tracker != nil && job != nil {
					tracker.MarkUp(job.Host, !isWaitTerminalStatus(job.Status))
				}
				if job != nil && isWaitTerminalStatus(job.Status) {
					return job, nil
				}
			}
		}

		<-ticker.C
	}
}

// waitForJobsCompletion waits until every requested job reaches a
// wait-terminal status. progress receives the human-readable status and
// completion lines: callers pass stdout for interactive waits and stderr for
// --json waits so the machine-readable stream stays pure.
func waitForJobsCompletion(ctx context.Context, database *sql.DB, jobs []jobStatusRequest, timeout time.Duration, tracker *hostConnectionTracker, progress io.Writer) (map[int64]*db.Job, error) {
	final := make(map[int64]*db.Job, len(jobs))
	pending := make(map[int64]struct{})
	order := make([]int64, 0, len(jobs))
	lastReported := make(map[int64]string)

	for _, req := range jobs {
		final[req.ID] = req.Job
		if req.Job == nil {
			fmt.Fprintf(progress, "Job %s not found\n", ids.FormatJobID(req.ID))
			continue
		}
		lastReported[req.ID] = req.Job.Status
		printJobStatusLineTo(progress, ctx, database, req.Job)
		if isWaitTerminalStatus(req.Job.Status) {
			continue
		}
		pending[req.ID] = struct{}{}
		order = append(order, req.ID)
	}

	if len(pending) == 0 {
		return final, nil
	}

	fmt.Fprintf(progress, "Waiting for %d job(s)", len(pending))
	if timeout > 0 {
		fmt.Fprintf(progress, " (timeout: %s)", timeout)
	}
	fmt.Fprintln(progress)

	// The daemon and its polling fallback share one user wait budget.
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, timeout, errWaitTimeout)
		defer cancel()
	}

	hasPendingExternal := false
	for _, req := range jobs {
		if _, ok := pending[req.ID]; ok && req.Job != nil && req.Job.Backend == db.BackendSkyPilot {
			hasPendingExternal = true
			break
		}
	}
	if !hasPendingExternal {
		if usedDaemon, err := waitForJobsCompletionViaDaemon(ctx, database, final, pending, order, lastReported, timeout, progress); usedDaemon {
			return final, err
		}
	}
	return waitForJobsCompletionPolling(ctx, database, final, pending, order, lastReported, timeout, tracker, progress)
}

func waitForJobsCompletionViaDaemon(ctx context.Context, database *sql.DB, final map[int64]*db.Job, pending map[int64]struct{}, order []int64, lastReported map[int64]string, timeout time.Duration, progress io.Writer) (bool, error) {
	if len(order) == 0 {
		return true, nil
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	pendingTimeoutErr := func() error {
		pendingIDs := make([]int64, 0, len(pending))
		for id := range pending {
			pendingIDs = append(pendingIDs, id)
		}
		return fmt.Errorf("%w waiting for jobs: %s", errWaitTimeout, ids.FormatJobIDListCompact(pendingIDs))
	}
	waitContextError := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		// A socket deadline can fire before the context timer is scheduled.
		if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
			return context.DeadlineExceeded
		}
		return nil
	}
	waitError := func(err error) error {
		ctxErr := waitContextError()
		if errors.Is(ctxErr, context.DeadlineExceeded) {
			return pendingTimeoutErr()
		}
		if ctxErr != nil {
			return ctxErr
		}
		return fmt.Errorf("daemon watch: %w", err)
	}
	fallback := func(err error) (bool, error) {
		if waitContextError() != nil {
			return true, waitError(err)
		}
		// This ends daemon observation, so emit at most one fallback warning
		// per wait instead of logging each reconnect attempt.
		slog.Warn("daemon watch unavailable; falling back to status polling", "component", "status", "error", err)
		return false, nil
	}
	paths := daemoncontrol.DefaultPaths()
	if !statusNoSync {
		// Starting the daemon would itself begin progressing work, so an
		// explicit --no-sync wait only dials an already-resident daemon; a
		// missing or refusing endpoint falls through to local polling below.
		if _, _, err := ensureDaemonStartedFunc(paths, 2*time.Second); err != nil {
			return fallback(err)
		}
	}
	watcher, err := dialDaemonSubscribeJobs(ctx, paths.SocketFile, order, timeout, 2*time.Second)
	if err != nil {
		return fallback(err)
	}
	defer func() { watcher.Close() }()

	reportChange := func(job *db.Job) {
		if job == nil {
			return
		}
		if last, ok := lastReported[job.ID]; !ok || last != job.Status {
			lastReported[job.ID] = job.Status
			printJobStatusLineTo(progress, ctx, database, job)
		}
	}

	emptyReconnects := 0
	var recoveryDeadline time.Time
	for len(pending) > 0 {
		event, err := watcher.Next()
		if err != nil {
			if ctx.Err() != nil {
				return true, waitError(err)
			}
			if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) {
				// The stream broke but the wait has not: fall back to remote
				// status sync (skipped under an explicit --no-sync) and
				// database reads rather than failing a healthy wait on an
				// observation problem.
				return fallback(err)
			}
			// Only a fresh snapshot restores low-latency observation.
			if emptyReconnects >= 3 {
				return fallback(err)
			}
			emptyReconnects++
			if recoveryDeadline.IsZero() {
				recoveryDeadline = time.Now().Add(daemoncontrol.RecoveryWindow)
			}
			watcher.Close()
			// A daemon restart drops observation, not the jobs. Retain the
			// pending set and accept the replacement's initial snapshot.
			select {
			case <-ctx.Done():
				return true, waitError(ctx.Err())
			case <-time.After(100 * time.Millisecond):
			}
			replacement, err := recoverDaemonSubscription(ctx, paths, order, recoveryDeadline, emptyReconnects == 1 && !statusNoSync)
			if err != nil {
				// Recovery exhausted while the wait is still live: refresh
				// remote status (skipped under an explicit --no-sync) and poll
				// the database instead of failing observation.
				return fallback(err)
			}
			watcher = replacement
			continue
		}
		switch event.Type {
		case daemonapi.EventSubscriptionSnapshot, daemonapi.EventDone:
			if event.Snapshot == nil {
				continue
			}
			emptyReconnects = 0
			recoveryDeadline = time.Time{}
			for _, snapshot := range event.Snapshot.Jobs {
				if _, ok := pending[snapshot.ID]; !ok {
					continue
				}
				job, err := db.GetJobByID(database, snapshot.ID)
				if err != nil {
					return true, err
				}
				final[snapshot.ID] = job
				if job == nil {
					fmt.Fprintf(progress, "Job %s not found\n", ids.FormatJobID(snapshot.ID))
					delete(pending, snapshot.ID)
					continue
				}
				reportChange(job)
				if isWaitTerminalStatus(job.Status) {
					delete(pending, snapshot.ID)
				}
			}
			if event.Type == daemonapi.EventDone && len(pending) > 0 {
				return true, pendingTimeoutErr()
			}
		case daemonapi.EventError:
			if event.Error == context.DeadlineExceeded.Error() {
				return true, pendingTimeoutErr()
			}
			return fallback(errors.New(event.Error))
		}
	}
	return true, nil
}

func recoverDaemonSubscription(ctx context.Context, paths daemoncontrol.Paths, order []int64, deadline time.Time, allowStart bool) (*daemonapi.Subscription, error) {
	recoveryCtx, cancel := context.WithDeadline(ctx, deadline)
	defer cancel()
	dial := func() (*daemonapi.Subscription, error) {
		if err := recoveryCtx.Err(); err != nil {
			return nil, err
		}
		connectDeadline, _ := recoveryCtx.Deadline()
		timeout := time.Duration(0)
		if waitDeadline, ok := ctx.Deadline(); ok {
			timeout = time.Until(waitDeadline)
		}
		return daemonapi.DialSubscribeJobStatus(ctx, paths.SocketFile, order, timeout, max(time.Until(connectDeadline), time.Nanosecond))
	}
	backoff := 100 * time.Millisecond
	for {
		watcher, err := dial()
		if err == nil {
			return watcher, nil
		}
		// EOF alone says nothing about process liveness. Only an absent or
		// refusing endpoint warrants the non-destructive lifecycle check.
		if allowStart && daemoncontrol.IsConfirmedStaleSocketError(err) {
			allowStart = false
			if err := daemoncontrol.RecoverAbsent(recoveryCtx, paths); err != nil {
				return nil, err
			}
			continue
		}
		var transportErr net.Error
		if !errors.Is(err, io.EOF) && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.As(err, &transportErr) {
			return nil, err
		}
		// Retrying observation needs no authority to mutate process state.
		// This includes connections accepted during the old daemon's exit.
		select {
		case <-recoveryCtx.Done():
			return nil, fmt.Errorf("daemon reconnection: %w; last connection error: %v", recoveryCtx.Err(), err)
		case <-time.After(backoff):
		}
		backoff = min(2*backoff, time.Second)
	}
}

func dialDaemonSubscribeJobs(ctx context.Context, socketPath string, order []int64, timeout time.Duration, wait time.Duration) (*daemonapi.Subscription, error) {
	deadline := time.Now().Add(wait)
	var lastErr error
	for {
		connectTimeout := max(time.Until(deadline), time.Nanosecond)
		watcher, err := daemonapi.DialSubscribeJobStatus(ctx, socketPath, order, timeout, connectTimeout)
		if err == nil {
			return watcher, nil
		}
		lastErr = err
		if wait <= 0 || time.Now().After(deadline) {
			return nil, lastErr
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(100 * time.Millisecond):
		}
	}
}

// waitForJobsCompletionPolling observes pending jobs by polling the local
// database. With the default wait policy it also refreshes remote status
// between reads; with an explicit --no-sync it is strictly local DB/change
// observation within the caller's existing deadline and never progresses
// jobs remotely.
func waitForJobsCompletionPolling(ctx context.Context, database *sql.DB, final map[int64]*db.Job, pending map[int64]struct{}, order []int64, lastReported map[int64]string, timeout time.Duration, tracker *hostConnectionTracker, progress io.Writer) (map[int64]*db.Job, error) {
	remoteSync := !statusNoSync
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeoutCause(ctx, timeout, errWaitTimeout)
		defer cancel()
	}
	waitError := func() error {
		if errors.Is(context.Cause(ctx), errWaitTimeout) {
			pendingIDs := make([]int64, 0, len(pending))
			for id := range pending {
				pendingIDs = append(pendingIDs, id)
			}
			return fmt.Errorf("%w waiting for jobs: %s", errWaitTimeout, ids.FormatJobIDListCompact(pendingIDs))
		}
		return ctx.Err()
	}

	reportChange := func(job *db.Job) {
		if job == nil {
			return
		}
		if last, ok := lastReported[job.ID]; !ok || last != job.Status {
			lastReported[job.ID] = job.Status
			printJobStatusLineTo(progress, ctx, database, job)
		}
	}

	for len(pending) > 0 {
		if ctx.Err() != nil {
			return final, waitError()
		}

		// One SkyPilot queue snapshot refreshes every selected binding. Querying
		// the full external queue once per job multiplies latency and can overrun
		// the caller's wait budget.
		var externalJobs []*db.Job
		for _, id := range order {
			if _, ok := pending[id]; !ok {
				continue
			}
			job, err := db.GetJobByID(database, id)
			if err != nil {
				return final, err
			}
			if job != nil && job.Backend == db.BackendSkyPilot && shouldAttemptSync(job.Status) {
				externalJobs = append(externalJobs, job)
			}
		}
		if len(externalJobs) > 0 && remoteSync {
			_ = syncExternalStatusJobs(ctx, database, externalJobs)
		}

		for _, id := range order {
			if _, ok := pending[id]; !ok {
				continue
			}
			job, err := db.GetJobByID(database, id)
			if err != nil {
				return final, err
			}
			final[id] = job
			if job == nil {
				fmt.Fprintf(progress, "Job %s not found\n", ids.FormatJobID(id))
				delete(pending, id)
				continue
			}
			reportChange(job)
			if isWaitTerminalStatus(job.Status) {
				delete(pending, id)
				continue
			}
			if remoteSync && shouldAttemptSync(job.Status) {
				if job.Backend == db.BackendSkyPilot {
					refreshed, err := db.GetJobByID(database, id)
					if err != nil {
						return final, err
					}
					if refreshed != nil {
						final[id] = refreshed
						job = refreshed
					}
					reportChange(job)
					if job != nil && isWaitTerminalStatus(job.Status) {
						delete(pending, id)
					}
					continue
				}
				if job.IsRentalJob() {
					if _, syncErr := syncRentalJobsStatus(database); syncErr != nil {
						return final, syncErr
					}
					refreshed, err := db.GetJobByID(database, id)
					if err != nil {
						return final, err
					}
					if refreshed != nil {
						final[id] = refreshed
						job = refreshed
					}
					reportChange(job)
					if job != nil && isWaitTerminalStatus(job.Status) {
						delete(pending, id)
					}
					continue
				}
				if _, err := syncJobForStatusWaitFunc(database, job, ops.DefaultSyncOptions()); err != nil {
					if ssh.IsConnectionError(err.Error()) {
						if tracker != nil {
							tracker.MarkDown(job.Host)
						}
					} else {
						return final, err
					}
					continue
				}
				refreshed, err := db.GetJobByID(database, id)
				if err != nil {
					return final, err
				}
				if refreshed != nil {
					final[id] = refreshed
					if tracker != nil {
						tracker.MarkUp(refreshed.Host, !isWaitTerminalStatus(refreshed.Status))
					}
					job = refreshed
				}
				reportChange(job)
				if job != nil && isWaitTerminalStatus(job.Status) {
					delete(pending, id)
				}
			}
		}

		if len(pending) == 0 {
			break
		}

		if ctx.Err() != nil {
			return final, waitError()
		}

		select {
		case <-ctx.Done():
			return final, waitError()
		case <-ticker.C:
		}
	}

	return final, nil
}

func allJobsSucceeded(requests []jobStatusRequest, final map[int64]*db.Job) bool {
	for _, req := range requests {
		job := final[req.ID]
		if job == nil {
			return false
		}
		if job.EffectiveStatus() != db.StatusCompleted {
			return false
		}
		if job.Backend == db.BackendSkyPilot {
			continue
		}
		if job.ExitCode == nil || *job.ExitCode != 0 {
			return false
		}
	}
	return true
}

// writeWaitStatusJSON renders the final --json document for a finished wait
// through the ordinary job presentation path, so `status --wait --json` emits
// the same versioned status views as a plain `status --json`, in requested ID
// order. A timed-out or interrupted wait keeps each job's last observed row:
// waiting alone never marks an unobserved job terminal. localOnly renders
// queue-blocked reasons from recorded state without querying hosts.
func writeWaitStatusJSON(ctx context.Context, database *sql.DB, w io.Writer, requests []jobStatusRequest, results map[int64]*db.Job, statusHints, localOnly bool) error {
	jobs := make([]*db.Job, 0, len(requests))
	for _, req := range requests {
		job := req.Job
		if observed := results[req.ID]; observed != nil {
			job = observed
		}
		if job != nil {
			jobs = append(jobs, job)
		}
	}
	var hydrateErr error
	if localOnly {
		hydrateErr = hydrateJobsForStatusPresentation(ctx, database, jobs, QueueBlockedReasonOptions{NoSync: true})
	} else {
		hydrateErr = hydrateJobsForStatusPresentation(ctx, database, jobs)
	}
	if hydrateErr != nil {
		return hydrateErr
	}
	views := make([]jobPresentationView, 0, len(jobs))
	issuerScope := observeLedgerIssuer(ctx, database, "", os.Stderr)
	for _, job := range jobs {
		view, err := buildJobStatusPresentationFromHydratedJob(ctx, database, job, statusHints)
		if err != nil {
			return err
		}
		view.Issuer = issuerScope
		views = append(views, view)
	}
	return writeJobPresentationJSON(w, views)
}

func syncExternalStatusJobs(ctx context.Context, database *sql.DB, jobs []*db.Job) error {
	var jobIDs []int64
	for _, job := range jobs {
		if job != nil && job.Backend == db.BackendSkyPilot {
			jobIDs = append(jobIDs, job.ID)
		}
	}
	if len(jobIDs) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	_, _, err := skyClient.SyncJobBindingsAmbient(ctx, database, jobIDs)
	return err
}

func mapKeys(m map[string]struct{}) []string {
	if len(m) == 0 {
		return nil
	}
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func statusHostSyncBounds() (time.Duration, time.Duration) {
	sshTimeout := DefaultSyncTimeout
	if statusFast && statusSSHTimeout == 0 {
		sshTimeout = FastSyncTimeout
	}
	if statusSync {
		sshTimeout = NormalSyncTimeout
	}
	if statusSSHTimeout > 0 {
		sshTimeout = statusSSHTimeout
	}

	hostTimeout := FastSyncHostTimeout
	if statusSync {
		hostTimeout = NormalSyncTimeout
	}
	if statusSSHTimeout > hostTimeout {
		hostTimeout = statusSSHTimeout
	}
	return sshTimeout, hostTimeout
}

func syncStatusHostsWithBounds(database *sql.DB, hosts []string, sshTimeout, hostTimeout time.Duration, startQueueRunners bool) (bool, []string, []string) {
	result := syncorch.SyncHosts(database, syncorch.SyncOptions{
		Hosts:            hosts,
		SSHTimeout:       sshTimeout,
		HostTimeout:      hostTimeout,
		StartQueueRunner: startQueueRunners,
		EnsureQueueRunner: func(host string) (bool, error) {
			return ensureQueueRunnerStartedWithDatabase(database, host)
		},
	})
	emitWarnings(result.Warnings)
	return result.Completed, result.Unreachable, result.Slow
}

// staleRunningExitHintAge is how long a job must have been "running" before the
// stale-running advisory fires. It gives a genuine completion write time to
// land before we nudge the user, avoiding a false hint on a job that only just
// exited.
const staleRunningExitHintAge = 60 * time.Second

// maybeWarnStaleRunning prints an advisory note — never a status override — when
// the database shows a job running but its cached log tail already carries a
// runner END/exit marker and the job has been "running" long enough that a
// completion write should already have landed. The database stays the source of
// truth (per the "Database as Source of Truth" convention); this line only
// nudges the user to reconcile.
func maybeWarnStaleRunning(w io.Writer, database *sql.DB, job *db.Job) {
	if job == nil || job.EffectiveStatus() != db.StatusRunning {
		return
	}
	if job.StartTime <= 0 || time.Now().Unix()-job.StartTime < int64(staleRunningExitHintAge.Seconds()) {
		return
	}
	if !cachedLogShowsExitMarker(database, job) {
		return
	}
	fmt.Fprintf(w, "note: this job's log shows it exited; run `weft sync %s` to reconcile.\n", ids.FormatJobID(job.ID))
}

// cachedLogShowsExitMarker reports whether the job's locally cached log tail
// contains a runner END/exit marker for the job's current attempt. It reads
// only the local log cache (no host/R2 round trip), so it is a cheap,
// best-effort signal that stays silent when the log has not been fetched.
func cachedLogShowsExitMarker(database *sql.DB, job *db.Job) bool {
	content, err := readLogicalJobLog(database, job)
	if err != nil || content == "" {
		return false
	}
	return logContentHasExitMarker(content)
}

// logContentHasExitMarker scans a log's tail for the runner footer written at
// job end (e.g. "=== END exit=1 ...").
func logContentHasExitMarker(content string) bool {
	const tailBytes = 8192
	tail := content
	if len(tail) > tailBytes {
		tail = tail[len(tail)-tailBytes:]
	}
	return strings.Contains(tail, "=== END exit=")
}

func isWaitTerminalStatus(status string) bool {
	switch status {
	case db.StatusCompleted, db.StatusDead, db.StatusFailed, db.StatusKilled, db.StatusCanceled, db.StatusSkipped, db.StatusUnresolved:
		return true
	default:
		return false
	}
}

func shouldAttemptSync(status string) bool {
	switch status {
	case db.StatusRunning, db.StatusStarting, db.StatusPaused, db.StatusQueued, db.StatusUnresolved:
		return true
	default:
		return false
	}
}

func preDisplayCloudSyncTimeout(fullSync bool) time.Duration {
	if fullSync {
		return NormalCloudSyncTimeout
	}
	return FastCloudSyncTimeout
}

// syncRentalJobsStatus runs a bounded cloud sync for rental jobs.
func syncRentalJobsStatus(database *sql.DB) (bool, error) {
	return syncRentalJobsStatusFunc(database, FastCloudSyncTimeout)
}

// syncRentalJobsStatusWithTimeout runs a bounded cloud sync for rental jobs.
// Also runs a fast DB-only repair for jobs stuck on completed launches.
// Returns true if the cloud sync completed within the timeout. An R2
// credential that is configured but cannot be resolved is an error, not a
// completed sync with stale data: the caller decides how to surface it.
func syncRentalJobsStatusWithTimeout(database *sql.DB, timeout time.Duration) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cfg, err := config.Load()
	if err != nil {
		return false, fmt.Errorf("load config: %w", err)
	}

	// Recovery requires a configured R2 observer. Missing credentials leave
	// completion evidence unknown instead of authorizing a DB-only death.
	var r2Client *r2.Client
	if cfg.R2Settings().Bucket != "" && cfg.R2Settings().AccessKeyID != "" {
		rc, err := r2Config(cfg)
		if err != nil {
			return false, fmt.Errorf("resolve R2 credentials: %w", err)
		}
		r2Client, _ = r2.New(rc)
	}

	// Finalize stuck jobs, checking R2 for late-arriving .complete markers.
	// Also called from syncCloudJobResults after full cloud sync completes.
	repaired, finalizeErr := campaign.FinalizeStuckJobsWithR2Check(ctx, database, r2Client)
	if finalizeErr != nil {
		logutil.WarnDaemonCoalesced(slog.Default(), logutil.SiteFinalizeStuckJobs, "terminal-reconciliation", "failed to finalize stuck jobs", "component", "sync", "source", "terminal-reconciliation", "error", finalizeErr)
	}
	for _, jobID := range repaired {
		slog.Info("finalized stuck job on completed launch", "component", "sync", "job_id", jobID)
	}
	backfillHFDownloadObservations(database)

	_, completed := syncCloudStateWithTimeout(cfg, database, campaign.NewReconciler(), timeout, false)
	return completed, nil
}

// printJobStatusLineWithContext prints the compact one-line job status plus
// the queued placement context to stdout. ctx is the owning CLI request
// context: the placement lines resolve the job's recorded blocker, which
// re-runs the producer explanation, so the reads observe cancellation.
func printJobStatusLineWithContext(ctx context.Context, database *sql.DB, job *db.Job) {
	printJobStatusLineTo(os.Stdout, ctx, database, job)
}

// printJobStatusLineTo writes the compact one-line job status plus the queued
// placement context to w, so a --wait --json observation can keep human
// progress off the machine-readable stdout stream.
func printJobStatusLineTo(w io.Writer, ctx context.Context, database *sql.DB, job *db.Job) {
	if job == nil {
		return
	}
	line := fmt.Sprintf("Job %s: %s", ids.FormatJobID(job.ID), job.EffectiveStatus())
	if job.Host != "" {
		line = fmt.Sprintf("Job %s (%s): %s", ids.FormatJobID(job.ID), job.Host, job.EffectiveStatus())
	}
	if job.ExitCode != nil {
		line = fmt.Sprintf("%s (exit %d)", line, *job.ExitCode)
	}
	if reason := humanizeFailureReason(job.FailureReason); reason != "" {
		line = fmt.Sprintf("%s — %s", line, reason)
	}
	fmt.Fprintln(w, line)
	if job.EffectiveStatus() == db.StatusQueued || job.EffectiveStatus() == db.StatusPendingPlacement {
		for _, line := range queuedPlacementLines(ctx, database, job) {
			fmt.Fprintf(w, "  %s: %s\n", line.Label, line.Value)
		}
	}
}

func printJobStatus(ctx context.Context, database *sql.DB, job *db.Job, exitOnComplete bool) {
	provenance, _ := loadAttemptDisplayProvenance(database, job)
	printJobStatusWithProvenance(ctx, os.Stdout, database, job, exitOnComplete, provenance)
}

// printJobStatusWithProvenance renders the detailed job status view. ctx is
// the owning CLI request context and is observed by the producer-resolution
// reads behind the explanation and placement lines.
func printJobStatusWithProvenance(ctx context.Context, w io.Writer, database *sql.DB, job *db.Job, exitOnComplete bool, provenance attemptDisplayProvenance) {
	effectiveStatus := job.EffectiveStatus()
	display := queueblock.Display(job, nil)
	x := explain.ForJob(ctx, database, job, time.Now())

	fmt.Fprintf(w, "Job ID:   %s\n", ids.FormatJobID(job.ID))
	fmt.Fprintf(w, "Host:     %s\n", job.TargetDisplay())
	if display.Kind != "" {
		fmt.Fprintf(w, "Status:   %s\n", display.Status)
		fmt.Fprintf(w, "Reason:   %s\n", display.Reason)
	} else {
		fmt.Fprintf(w, "Status:   %s\n", effectiveStatus)
	}
	printStatusAttemptProvenance(w, provenance)
	printPlacementLines(w, queuedPlacementLines(ctx, database, job), 10)
	if explanationHasHighConfidenceBlocker(x) && x.PrimaryReason != display.Reason {
		fmt.Fprintf(w, "%-9s %s\n", explanationBlockerLabel(x)+":", explanationBlockerSummary(x))
	}
	if x.SuggestedAction != "" && x.SuggestedAction != "none" {
		fmt.Fprintf(w, "Explain:  %s\n", x.SuggestedAction)
	}

	if job.EndTime != nil {
		if job.StartTime > 0 {
			duration := *job.EndTime - job.StartTime
			fmt.Fprintf(w, "Duration: %s\n", db.FormatDuration(duration))
		}
	} else if effectiveStatus == db.StatusRunning && job.StartTime > 0 {
		duration := time.Now().Unix() - job.StartTime
		fmt.Fprintf(w, "Running:  %s\n", db.FormatDuration(duration))
	}
	maybeWarnStaleRunning(w, database, job)
	if effectiveStatus == db.StatusKilled {
		fmt.Fprintln(w, "Exit:     killed")
	}
	if effectiveStatus == db.StatusCanceled {
		fmt.Fprintln(w, "Exit:     canceled")
	}

	if job.ExitCode != nil {
		fmt.Fprintf(w, "Exit:     %d\n", *job.ExitCode)
	}
	if reason := humanizeFailureReason(job.FailureReason); reason != "" {
		fmt.Fprintf(w, "Reason:   %s\n", reason)
	}
	if job.FailureReason == "killed_stdout_silence" {
		fmt.Fprintln(w, "Hint:     Emit a periodic progress line so the silence watchdog sees output.")
		fmt.Fprintln(w, "          Weft parses any of these formats and displays the parsed progress:")
		fmt.Fprintln(w, "            Progress: 42%")
		fmt.Fprintln(w, "            Progress: 9/14")
		fmt.Fprintln(w, "            Progress: 9 of 14")
		fmt.Fprintln(w, "          You can also write checkpoints to the job's output dir so the run can be resumed.")
	}

	printJobLocalDiagnostics(w, database, job)

	if explanationHasHighConfidenceBlocker(x) {
		printDiagnoseJobHint(w, "Diagnose", 9, job.ID)
	}
	fmt.Fprintf(w, "Details:  weft info %s  # Show directory, command, env vars\n", ids.FormatJobID(job.ID))

	// Print usage hints
	if exitOnComplete && usageHintsEnabled() {
		fmt.Fprintln(w)
		if launch, ok := latestJobLaunchWithTermination(database, job, db.TerminationReasonDiskFull); ok {
			fmt.Fprintf(w, "Hints:    weft instance disk-report %s  # Show disk-full report\n", ids.FormatInstanceID(launch.ID))
		} else if provenance.currentUnstarted && provenance.latestStarted != nil {
			fmt.Fprintf(w, "Hints:    weft log %s --attempt %d  # View latest started attempt\n",
				ids.FormatJobID(job.ID), provenance.latestStarted.AttemptNumber)
		} else {
			fmt.Fprintf(w, "Hints:    weft log %s        # View job output\n", ids.FormatJobID(job.ID))
		}
		if effectiveStatus == db.StatusRunning || effectiveStatus == db.StatusQueued || effectiveStatus == db.StatusStarting {
			fmt.Fprintf(w, "          weft status %s --wait   # Don't exit until the job completes\n", ids.FormatJobID(job.ID))
		}
	}

}

func latestJobLaunchWithTermination(database *sql.DB, job *db.Job, reason string) (*db.Launch, bool) {
	if database == nil || job == nil || job.LaunchID == nil || !status.IsTerminal(job.Status) {
		return nil, false
	}
	launch, err := db.GetLaunch(database, *job.LaunchID)
	if err != nil || launch == nil {
		return nil, false
	}
	if launch.TerminationReason != reason {
		return nil, false
	}
	return launch, true
}

// showActiveJobs displays all active jobs (running, starting, queued) and recent failures
func showActiveJobs(database *sql.DB) error {
	// Raise SSH connect timeout for slow connections
	if statusSSHTimeout > 0 {
		ssh.SetMinConnectTimeout(statusSSHTimeout)
	}

	// No-arg status is a broad read-only overview. Use cached state by
	// default so it does not fan out to every on-prem host; --sync requests
	// an explicit live refresh.
	if statusSync && !statusNoSync {
		hosts, err := syncorch.DefaultSyncHosts(context.Background(), database)
		if err != nil {
			emitWarnings([]string{fmt.Sprintf("Warning: host discovery incomplete; unobserved hosts remain unknown: %v", err)})
		}
		if len(hosts) > 0 {
			sshTimeout, hostTimeout := statusHostSyncBounds()
			completed, unreachable, slow := statusSyncHostsFunc(database, hosts, sshTimeout, hostTimeout, false)
			if !completed {
				if note := buildStaleDataNote(database, unreachable, slow); note != "" {
					fmt.Fprintln(os.Stderr, note)
				}
			}
		}
	}

	queryDone := db.BeginCLITiming("status_query", false)
	// The running and starting queries select by stored status, but a job's
	// display section is its EffectiveStatus — an unplaced "running" job is
	// really queued. Assign each candidate once, by that single value, so a job
	// cannot be selected under one status and then printed under another.
	runningView, err := db.ListAllRunning(database)
	if err != nil {
		queryDone()
		return fmt.Errorf("list running jobs: %w", err)
	}
	startingView, err := db.ListJobs(database, db.StatusStarting, "", 50, nil, "")
	if err != nil {
		queryDone()
		return fmt.Errorf("list starting jobs: %w", err)
	}
	queued, err := db.ListJobs(database, db.StatusQueued, "", 50, nil, "")
	if err != nil {
		queryDone()
		return fmt.Errorf("list queued jobs: %w", err)
	}
	var running, starting []*db.Job
	for _, job := range append(append([]*db.Job(nil), runningView...), startingView...) {
		switch job.EffectiveStatus() {
		case db.StatusStarting:
			starting = append(starting, job)
		case db.StatusRunning:
			running = append(running, job)
		default:
			queued = append(queued, job)
		}
	}

	// Get recent failed jobs
	failed, err := db.ListRecentFailed(database, 10)
	if err != nil {
		queryDone()
		return fmt.Errorf("list failed jobs: %w", err)
	}

	queryDone()
	renderDone := db.BeginCLITiming("status_render", false)
	if len(running) == 0 && len(starting) == 0 && len(queued) == 0 && len(failed) == 0 {
		fmt.Println("No active jobs")
		renderDone()
		return nil
	}

	printed := false

	// Print running jobs
	if len(running) > 0 {
		fmt.Printf("Running (%d):\n", len(running))
		for _, job := range running {
			printJobSummary(job)
		}
		printed = true
	}

	// Print starting jobs
	if len(starting) > 0 {
		if printed {
			fmt.Println()
		}
		fmt.Printf("Starting (%d):\n", len(starting))
		for _, job := range starting {
			printJobSummary(job)
		}
		printed = true
	}

	// Print queued jobs
	if len(queued) > 0 {
		if printed {
			fmt.Println()
		}
		fmt.Printf("Queued (%d):\n", len(queued))
		for _, job := range queued {
			printJobSummary(job)
		}
		printed = true
	}

	// Print recent failed jobs
	if len(failed) > 0 {
		if printed {
			fmt.Println()
		}
		fmt.Printf("Recent failures (last 24h):\n")
		for _, job := range failed {
			printFailedJobSummary(job)
		}
	}

	renderDone()
	return nil
}

func printJobSummary(job *db.Job) {
	desc := job.EffectiveDescription()
	if desc == "" {
		desc = job.EffectiveCommand()
	}
	if len(desc) > 60 {
		desc = desc[:57] + "..."
	}
	fmt.Printf("  %-8s  %-14s  %s\n", ids.FormatJobID(job.ID), job.HostWithGPU(), desc)
}

func jobsWithEffectiveStatus(jobs []*db.Job, status string) []*db.Job {
	if status == "" {
		return jobs
	}
	filtered := make([]*db.Job, 0, len(jobs))
	for _, job := range jobs {
		if job != nil && job.EffectiveStatus() == status {
			filtered = append(filtered, job)
		}
	}
	return filtered
}

func printFailedJobSummary(job *db.Job) {
	desc := job.EffectiveDescription()
	if desc == "" {
		desc = job.EffectiveCommand()
	}
	if len(desc) > 50 {
		desc = desc[:47] + "..."
	}

	// Format the failure reason
	var reason string
	switch job.Status {
	case db.StatusDead:
		reason = "start-failed"
	case db.StatusFailed:
		reason = "crashed"
	default:
		if job.ExitCode != nil {
			reason = fmt.Sprintf("exit %d", *job.ExitCode)
		} else {
			reason = "failed"
		}
	}

	// Show remediation indicator
	if job.RetryCount > 0 {
		reason += " (retried)"
	} else if job.ErrorDiagnosis != "" {
		reason += " (diagnosed)"
	}

	fmt.Printf("  %-8s  %-10s  %-14s  %s\n", ids.FormatJobID(job.ID), job.TargetDisplay(), reason, desc)
}

// printDiagnosisSummary prints the structured diagnosis for a failed job.
// Resolves via ResolveJobDiagnosis (stored → log-cache fallback) so the
// summary appears regardless of whether the remediation pipeline ran.
func printDiagnosisSummary(database *sql.DB, w io.Writer, job *db.Job) {
	d := ResolveJobDiagnosis(database, job)
	if d == nil {
		return
	}

	fmt.Fprintf(w, "Diagnosis: %s (%s)\n", d.Message, d.Pattern)
	if d.Solution != "" {
		fmt.Fprintf(w, "Solution:  %s\n", d.Solution)
	}
	for _, line := range d.GPUOOMDetailLines() {
		// 11-space hang indent matches the value column of "Diagnosis: ".
		fmt.Fprintf(w, "           %s\n", line)
	}
	if d.Remediable {
		if job.RetryCount > 0 {
			fmt.Fprintf(w, "Remediation: auto-retried (retry #%d)\n", job.RetryCount)
		} else {
			fmt.Fprintf(w, "Remediation: remediable but not retried\n")
		}
	}
	if len(d.MissingAssets) > 0 {
		fmt.Fprintf(w, "Missing:   %s\n", strings.Join(d.MissingAssets, ", "))
	}
}
