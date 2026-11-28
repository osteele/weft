package ops

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/url"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/artifactspec"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/prestage"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2resolve"
	"github.com/osteele/weft/internal/remote"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/util"
	"github.com/osteele/weft/internal/workdir"
)

const minHFInputStageTimeout = 10 * time.Minute

// dispatchEventDedupeWindow is how long a queue.dispatch.{failed,deferred}
// row suppresses an identical follow-up. Two AP-side processes hammering
// the same recurring failure (e.g., SIGKILL'd rsync every 30s) otherwise
// fill lifecycle_events with byte-identical rows; the hydrator already
// collapses them in the display path, but the audit log gets noisy. The
// window must be larger than the typical sync tick (60s) so consecutive
// retries dedupe, and small enough that a fresh recurrence after a
// genuine cleared interval still records.
const dispatchEventDedupeWindow = 5 * time.Minute

// sourceSyncLeaseTTL is longer than the source rsync process timeout. It keeps
// overlapping daemon passes from spawning identical rsyncs when the host-sync
// wrapper has already moved on but the previous sync cleanup is still unwinding.
const sourceSyncLeaseTTL = 2 * time.Minute

// defaultSourceSyncTimeout is the source-sync rsync budget used when a caller
// leaves HostSyncOptions.SourceTimeout unset. Source sync rsyncs the working
// tree over a freshly established SSH connection, so it needs far more than the
// few-second SSH status-probe budget carried by HostSyncOptions.Timeout. A
// status probe timing out is cheap and retried next tick; a source rsync
// SIGKILL'd mid-connect leaves the job blocked indefinitely. Bounded well under
// the SyncModeFull host lease (15m).
const defaultSourceSyncTimeout = 2 * time.Minute

// effectiveSourceSyncTimeout returns the budget for source-tree rsync. Unlike
// the SSH status timeout, it never falls back to HostSyncOptions.Timeout: an
// unset SourceTimeout uses defaultSourceSyncTimeout so a slow-to-connect host
// cannot wedge a queued job behind a connect-time SIGKILL. Callers that need a
// tighter or looser budget set SourceTimeout explicitly.
func effectiveSourceSyncTimeout(opts HostSyncOptions) time.Duration {
	if opts.SourceTimeout > 0 {
		return opts.SourceTimeout
	}
	return defaultSourceSyncTimeout
}

// HostSyncOptions configures a full host sync.
const maxRestartDiscoveryJobsPerPass = 10

type HostSyncOptions struct {
	// Context bounds the whole host sync. When it ends, the sync stops at its
	// next stage boundary or cancelable statement and reports the host's
	// state as unknown; nil means context.Background().
	Context       context.Context
	Timeout       time.Duration
	SourceTimeout time.Duration
	SkipSamples   bool
	NoQueueStart  bool
	// Mode controls which sync work to perform. Zero value uses full behavior.
	Mode SyncMode
	// UseBatchSync uses batched SSH calls for queue-runner jobs (faster for many jobs).
	UseBatchSync bool
	// Logger for sync messages. If nil, uses slog.Default().
	// Use NewQuietSyncLogger() to suppress SSH connection errors.
	Logger *slog.Logger
}

// SyncMode controls which portions of host sync execute.
type SyncMode string

const (
	SyncModeFull   SyncMode = "full"
	SyncModeStatus SyncMode = "status"
	SyncModeRepair SyncMode = "repair"
)

func (o HostSyncOptions) logger() *slog.Logger {
	if o.Logger != nil {
		return o.Logger
	}
	return slog.Default()
}

func (o HostSyncOptions) syncContext() context.Context {
	if o.Context != nil {
		return o.Context
	}
	return context.Background()
}

// hostSyncStopped reports a host sync whose context ended before it
// finished. The host's remaining state is unknown: the error deliberately
// does not read as a connection failure, so callers never infer that the
// host or its runner is down from an interrupted local sync.
func hostSyncStopped(ctx context.Context, host string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("sync of %s stopped before completion; remaining host state unknown: %w", host, err)
	}
	return nil
}

func (o HostSyncOptions) mode() SyncMode {
	if o.Mode == "" {
		return SyncModeFull
	}
	return o.Mode
}

// HostSyncResult contains the outcome of syncing all jobs on a host.
type HostSyncResult struct {
	Updated            int
	HostContacted      bool
	QueueStarted       bool
	QueueDispatchError string
	QueueRunnerError   string
}

// EnsureQueueRunnerFunc is the function signature for starting queue runners.
// Returns (started, error).
type EnsureQueueRunnerFunc func(host string) (bool, error)

// SyncHost performs a full sync of all jobs on a host.
// It syncs active jobs, reconciles pending operations, checks for restarted jobs,
// syncs draft jobs, and optionally ensures the queue runner is started.
func SyncHost(database *sql.DB, host string, opts HostSyncOptions, ensureQueueRunner EnsureQueueRunnerFunc) (HostSyncResult, error) {
	var result HostSyncResult
	syncOpts := SyncOptions{Timeout: opts.Timeout, SkipSamples: opts.SkipSamples}
	syncLog := opts.logger()
	mode := opts.mode()
	seenJobs := make(map[int64]bool)
	timeout := effectiveSyncTimeout(opts.Timeout)
	sourceTimeout := effectiveSourceSyncTimeout(opts)
	ctx := opts.syncContext()
	if err := hostSyncStopped(ctx, host); err != nil {
		return result, err
	}

	// The runner's own liveness publication is observed before any
	// reconciliation stage, so a slow or stalled later stage cannot keep the
	// persisted runner observation from advancing.
	if mode != SyncModeRepair && hostUsesR2Queue(host) {
		observeR2RunnerRuntime(ctx, database, host, syncLog)
		if err := hostSyncStopped(ctx, host); err != nil {
			return result, err
		}
	}

	// Accepted move sources may no longer be visible as active jobs on this
	// host. Drain their intent-owned outbox independently of job reconciliation.
	if mode != SyncModeRepair {
		if err := DeliverMoveInventorySourceStops(database, host, timeout); err != nil {
			syncLog.Warn("move inventory source stop remains outstanding", "host", host, "error", err)
		}
		// Automatic-drain destinations on this host: exact target
		// cancellation after source_won/canceled, exact release after
		// cutover. Automatic sources never enter the manual stop outbox.
		if err := DeliverAutomaticMoveTargetObligations(ctx, database, host, timeout); err != nil {
			syncLog.Warn("automatic move target obligation remains outstanding", "host", host, "error", err)
		}
	}

	// The host's durable admission policy (manual, scheduled or automatic
	// cordon/uncordon) precedes any queued dispatch this pass appends, so the
	// runner applies it before later adds. A cordoned host is delivered to
	// like any other: the delivered cordon is the remote drain fence. Only
	// exact fresh runner evidence acknowledges it.
	if mode != SyncModeRepair {
		if err := DeliverHostAdmission(ctx, database, host, timeout); err != nil {
			syncLog.Warn("host admission policy remains unacknowledged", "host", host, "error", err)
		}
		if err := hostSyncStopped(ctx, host); err != nil {
			return result, err
		}
	}

	queueOpsResult, err := ProcessDeferredQueueOps(database, host, timeout)
	if err != nil {
		// Keep deferred intent and report its queue-stage failure without
		// blocking independent observations of other jobs on this host.
		result.QueueDispatchError = err.Error()
		syncLog.Debug("deferred queue operations remain pending", "host", host, "error", err)
	}
	if queueOpsResult.HostContacted {
		result.HostContacted = true
	}
	if err := hostSyncStopped(ctx, host); err != nil {
		return result, err
	}

	var activeJobs []*db.Job
	// statusComplete stays true only while every active job's status on this
	// host is observed in this sync; repair mode observes none.
	statusComplete := mode != SyncModeRepair
	if mode != SyncModeRepair {
		// Step 1: Sync active jobs
		activeJobs, err = db.ListJobsForReconciliation(ctx, database, host)
		if err != nil {
			if stopped := hostSyncStopped(ctx, host); stopped != nil {
				return result, stopped
			}
			return result, err
		}
		// With no active job there is no status to observe; contact alone
		// (deferred queue operations) is not a status sync.
		if len(activeJobs) == 0 {
			statusComplete = false
		}

		if opts.UseBatchSync {
			// Batch mode: separate queue-runner and tmux jobs.
			// Jobs with PendingStatus need reconciliation, not batch sync,
			// so they go through SyncAndReconcile to apply pending operations.
			var queueRunnerJobs, tmuxJobs []*db.Job
			for _, job := range activeJobs {
				if err := hostSyncStopped(ctx, host); err != nil {
					return result, err
				}
				seenJobs[job.ID] = true
				if job.PendingStatus != nil {
					res, err := syncAndReconcileForHost(database, job, ReconcileOptions{Timeout: syncOpts.Timeout})
					if err != nil {
						statusComplete = false
						syncLog.Debug("failed to reconcile job", "job_id", job.ID, "host", host, "error", err)
						continue
					}
					if res != nil {
						if res.StatusUnobserved {
							statusComplete = false
						}
						if !res.NoRemoteContact {
							result.HostContacted = true
						}
						result.Updated++
					}
				} else if job.UsesQueueRunner() {
					queueRunnerJobs = append(queueRunnerJobs, job)
				} else {
					tmuxJobs = append(tmuxJobs, job)
				}
			}
			if len(queueRunnerJobs) > 0 {
				if err := hostSyncStopped(ctx, host); err != nil {
					return result, err
				}
				updatedCount, observed, err := syncActiveQueueRunnerJobs(database, host, queueRunnerJobs, timeout)
				if !observed {
					statusComplete = false
				}
				if err != nil {
					statusComplete = false
					syncLog.Debug("batch sync failed", "host", host, "error", err)
				} else {
					result.Updated += updatedCount
					result.HostContacted = true
				}
				// Don't fail entire sync for batch error
			}
			for _, job := range tmuxJobs {
				if err := hostSyncStopped(ctx, host); err != nil {
					return result, err
				}
				syncResult, err := SyncJob(database, job, syncOpts)
				if err != nil {
					statusComplete = false
					syncLog.Debug("failed to sync job", "job_id", job.ID, "host", host, "error", err)
					continue
				}
				if syncResult.HostContacted {
					result.HostContacted = true
				} else {
					statusComplete = false
				}
				if syncResult.StatusUnobserved {
					statusComplete = false
				}
				if syncResult.Updated {
					result.Updated++
				}
			}
		} else {
			// Full mode: sync each job individually, using SyncAndReconcile for pending ops
			consecutiveFailures := 0
			for _, job := range activeJobs {
				if err := hostSyncStopped(ctx, host); err != nil {
					return result, err
				}
				seenJobs[job.ID] = true
				if job.PendingStatus != nil {
					res, err := syncAndReconcileForHost(database, job, ReconcileOptions{Timeout: syncOpts.Timeout})
					if err != nil {
						statusComplete = false
						syncLog.Debug("failed to reconcile job", "job_id", job.ID, "host", host, "error", err)
						continue
					}
					if res == nil || res.StatusUnobserved {
						statusComplete = false
					}
					if res == nil || !res.NoRemoteContact {
						result.HostContacted = true
					}
					result.Updated++
					consecutiveFailures = 0
				} else {
					syncResult, err := SyncJob(database, job, syncOpts)
					if err != nil {
						return result, err
					}
					if syncResult.StatusUnobserved {
						statusComplete = false
					}
					if syncResult.HostContacted {
						result.HostContacted = true
						consecutiveFailures = 0
					} else {
						statusComplete = false
						consecutiveFailures++
						// If we've never contacted the host and have consecutive failures,
						// the host is likely unreachable — bail out early
						if !result.HostContacted && consecutiveFailures >= 2 {
							return result, nil
						}
					}
					if syncResult.Updated {
						result.Updated++
					}
				}
			}
		}

		if err := hostSyncStopped(ctx, host); err != nil {
			return result, err
		}
		if hostUsesR2Queue(host) {
			settleCtx, cancelSettle := context.WithTimeout(ctx, settlingStageBudget(ctx, time.Now()))
			result.Updated += syncSettlingInventoryPublications(settleCtx, database, host, seenJobs, time.Now())
			cancelSettle()
			if err := hostSyncStopped(ctx, host); err != nil {
				return result, err
			}
		}

		// Ensure locally-queued jobs exist on the remote queue.
		// This catches jobs that were recorded locally while the host was
		// unreachable, or that the batch status path couldn't detect.
		// Runs regardless of HostContacted so brand-new jobs with no other
		// active jobs on the host can still be pushed.
		if mode == SyncModeFull {
			ensured, contacted, err := ensureQueuedJobsOnRemote(ctx, database, host, timeout, sourceTimeout, syncLog)
			result.Updated += ensured
			if contacted {
				result.HostContacted = true
			}
			if err != nil {
				if !ssh.IsConnectionError(err.Error()) {
					if result.QueueDispatchError == "" {
						result.QueueDispatchError = err.Error()
					} else {
						result.QueueDispatchError += "; " + err.Error()
					}
					syncLog.Debug("failed to dispatch queued jobs", "host", host, "error", err)
				}
			}
		}

		// Step 2: Reconcile jobs with pending operations (kill, cancel, draft→queued, etc.)
		// This runs before the host-contacted guard so that draft→queued transitions
		// (which have no active jobs) can contact the host and proceed.
		if err := hostSyncStopped(ctx, host); err != nil {
			return result, err
		}
		pendingJobs, err := db.ListJobsPendingReconciliation(ctx, database, host)
		if err != nil {
			if stopped := hostSyncStopped(ctx, host); stopped != nil {
				return result, stopped
			}
			return result, err
		}
		for _, job := range pendingJobs {
			if seenJobs[job.ID] {
				continue
			}
			if err := hostSyncStopped(ctx, host); err != nil {
				return result, err
			}
			seenJobs[job.ID] = true
			res, err := syncAndReconcileForHost(database, job, ReconcileOptions{Timeout: syncOpts.Timeout})
			if err != nil {
				syncLog.Debug("failed to reconcile pending job", "job_id", job.ID, "host", host, "error", err)
				continue
			}
			if res != nil {
				if !res.NoRemoteContact {
					result.HostContacted = true
				}
				result.Updated++
			}
		}
	}

	// If the host was never contacted in steps 1-2, skip remaining SSH-dependent steps.
	// This avoids spending minutes timing out on an unreachable host.
	if !result.HostContacted {
		return result, nil
	}
	if err := hostSyncStopped(ctx, host); err != nil {
		return result, err
	}
	// Status freshness describes the completed active-job observation, not
	// whether subsequent maintenance work finishes within this pass.
	recordHostStatusSync(database, host, statusComplete, syncLog)
	// An R2-pull inventory host is contacted through its fresh state object and
	// inbox writes. Everything below this point is optional SSH maintenance
	// (restart discovery, draft cleanup, runner startup, cache scanning), which
	// must not turn successful outbound-only dispatch into an SSH dependency.
	if hostUsesR2Queue(host) {
		if mode == SyncModeFull && !opts.NoQueueStart && ensureQueueRunner != nil {
			started, needed, err := ensureR2RunnerCapabilities(database, host, activeJobs, ensureQueueRunner)
			if err != nil {
				if !ssh.IsConnectionError(err.Error()) {
					result.QueueRunnerError = err.Error()
				}
			} else if needed {
				result.HostContacted = true
				if started {
					result.QueueStarted = true
				}
			}
		}
		recordHostSyncTimes(database, host, statusComplete, syncLog)
		return result, nil
	}

	if mode != SyncModeStatus {
		// Step 3: Check for restarted jobs (failed/dead queue-runner jobs that may be running again)
		lastCheck := db.GetLastRestartCheck(database, host)
		checkTime := time.Now()

		restartedJobs, err := db.ListPotentiallyRestartedJobs(database, host)
		if err != nil {
			return result, err
		}

		// Optimization: filter to jobs with recent activity if we have a last-check time
		if !lastCheck.IsZero() && len(restartedJobs) > 0 {
			sshHost := remote.NewSSHHost(host, timeout)
			recentJobIDs, err := sshHost.GetRecentlyModifiedJobIDs(lastCheck)
			if err == nil {
				recentSet := make(map[int64]bool)
				for _, id := range recentJobIDs {
					recentSet[id] = true
				}
				var filtered []*db.Job
				for _, job := range restartedJobs {
					if err := hostSyncStopped(ctx, host); err != nil {
						return result, err
					}
					if recentSet[job.ID] {
						filtered = append(filtered, job)
					}
				}
				restartedJobs = filtered
			}
		}

		if len(restartedJobs) > maxRestartDiscoveryJobsPerPass {
			restartedJobs = restartedJobs[:maxRestartDiscoveryJobsPerPass]
		}
		if opts.UseBatchSync {
			// Batch mode for restarted jobs
			var restartedQueueJobs []*db.Job
			for _, job := range restartedJobs {
				if err := hostSyncStopped(ctx, host); err != nil {
					return result, err
				}
				if seenJobs[job.ID] {
					continue
				}
				seenJobs[job.ID] = true
				restartedQueueJobs = append(restartedQueueJobs, job)
			}
			if len(restartedQueueJobs) > 0 {
				updatedCount, err := syncRestartedQueueRunnerJobs(database, host, restartedQueueJobs, timeout)
				if err != nil {
					syncLog.Debug("batch sync of restarted jobs failed", "host", host, "error", err)
				} else {
					result.Updated += updatedCount
					result.HostContacted = true
				}
			}
		} else {
			for _, job := range restartedJobs {
				if err := hostSyncStopped(ctx, host); err != nil {
					return result, err
				}
				if seenJobs[job.ID] {
					continue
				}
				seenJobs[job.ID] = true
				syncResult, err := SyncJob(database, job, syncOpts)
				if err != nil {
					syncLog.Debug("failed to sync restarted job", "job_id", job.ID, "host", host, "error", err)
					continue
				}
				if syncResult.HostContacted {
					result.HostContacted = true
				}
				if syncResult.Updated {
					result.Updated++
				}
			}
		}

		// Update last restart check time only if we contacted the host
		if result.HostContacted {
			if err := db.UpdateLastRestartCheck(database, host, checkTime); err != nil {
				syncLog.Debug("failed to update restart check time", "host", host, "error", err)
			}
		}

		// Step 4: Sync draft jobs
		if err := hostSyncStopped(ctx, host); err != nil {
			return result, err
		}
		if mode == SyncModeFull {
			drafts, err := db.ListDraftJobsPendingSync(database, host)
			if err != nil {
				return result, err
			}
			for _, job := range drafts {
				if seenJobs[job.ID] {
					continue
				}
				syncResult, err := SyncDraftJob(database, job, syncOpts)
				if err != nil {
					syncLog.Debug("failed to sync draft job", "job_id", job.ID, "host", host, "error", err)
					continue
				}
				if syncResult.HostContacted {
					result.HostContacted = true
				}
				if syncResult.Updated {
					result.Updated++
				}
			}
		}
		// Step 5: Ensure queue runner is started
		if mode == SyncModeFull && !opts.NoQueueStart && ensureQueueRunner != nil {
			queueRunnerCount := 0
			for _, job := range activeJobs {
				if job.UsesQueueRunner() && (job.Status == db.StatusQueued || job.Status == db.StatusRunning || job.Status == db.StatusStarting || job.Status == db.StatusPaused) {
					queueRunnerCount++
				}
			}
			if queueRunnerCount > 0 {
				started, err := ensureQueueRunner(host)
				if err != nil {
					if !ssh.IsConnectionError(err.Error()) {
						result.QueueRunnerError = err.Error()
					}
				} else {
					result.HostContacted = true
					if started {
						result.QueueStarted = true
					}
				}
			}
		}
	}

	// Step 6: Record host sync time and scan HF caches
	if err := hostSyncStopped(ctx, host); err != nil {
		return result, err
	}
	if result.HostContacted {
		if err := db.RecordHostSync(database, host, time.Now()); err != nil {
			syncLog.Debug("failed to record host contact time", "host", host, "error", err)
		}
		if mode == SyncModeFull {
			scanHFCacheDuringSync(database, host, timeout)
		}
	}

	return result, nil
}

// ensureR2RunnerCapabilities upgrades an R2-pull runner when queued work
// requires an agent-side protocol. Other R2 sync remains outbound-only and
// never acquires an incidental SSH dependency.
func ensureR2RunnerCapabilities(database *sql.DB, host string, activeJobs []*db.Job, ensureQueueRunner EnsureQueueRunnerFunc) (started, needed bool, err error) {
	for _, job := range activeJobs {
		if job == nil || !job.UsesQueueRunner() || job.Status != db.StatusQueued {
			continue
		}
		payloads, listErr := db.ListJobPayloads(context.Background(), database, job.ID)
		if listErr != nil {
			return false, false, listErr
		}
		if len(payloads) == 0 && !hasNamedAssetNeed(job.Needs) {
			continue
		}
		started, err := ensureQueueRunner(host)
		return started, true, err
	}
	return false, false, nil
}

// fetchRemoteRunnerState reads the runner's state.json from the remote
// host. The wrapping shell `if [ -e ] then cat else echo SENTINEL`
// distinguishes a not-yet-started runner from an empty SSH response. The
// former maps to (nil, nil); the latter is an error so callers do not
// redispatch every synced job as missing from runner state.
func fetchRemoteRunnerState(host string, timeout time.Duration) (*opsqueue.RunnerState, error) {
	if hostUsesR2Queue(host) {
		return fetchR2RunnerState(host)
	}
	const noFileSentinel = "__WEFT_NO_STATE_FILE__"
	cmd := fmt.Sprintf(`if [ -e %s ]; then cat %s; else echo %s; fi`,
		opsqueue.StateFilePath(), opsqueue.StateFilePath(), noFileSentinel)
	stdout, _, err := ssh.TryRunWithTimeout(host, cmd, timeout)
	if err != nil {
		return nil, err
	}
	stdout = strings.TrimSpace(stdout)
	if stdout == noFileSentinel {
		return nil, nil
	}
	if stdout == "" {
		return nil, fmt.Errorf("empty runner state response (transient read failure?)")
	}
	var state opsqueue.RunnerState
	if err := json.Unmarshal([]byte(stdout), &state); err != nil {
		return nil, fmt.Errorf("parse runner state: %w", err)
	}
	return &state, nil
}

// pruneStaleRunnerPendings sends cancel ops for entries in state.Pending
// whose DB row says they shouldn't be there: terminal status, retargeted
// to a different host, or absent from the DB entirely. This is the reverse
// half of host_sync reconciliation — the forward half (DB → runner) ensures
// queued work reaches the runner; the reverse half (runner → DB) sweeps the
// runner's local queue of entries the DB has moved past.
//
// Without this, the agent's pending list grows unboundedly over time. A
// queued job that ran, completed, and was post-processed leaves a stale
// entry in `state.Pending` because the runner never received a `cancel` op
// for it — there was no need at the time it transitioned. New arrivals get
// buried behind the accumulated stale entries; the TUI reads the DB and
// shows them at "head of queue" while the agent has them at position N+.
//
// We deliberately leave entries alone when:
//   - The DB row is missing (could be in-flight insertion racing with sync)
//   - The DB row says queued-on-this-host (the runner is right to have it)
//   - The job is currently running or transient-state per its DB attempt
//
// The check is best-effort: a missed prune costs one extra dispatch tick of
// the agent skipping a stale entry. A wrong prune (canceling a job that
// should still run) is more expensive, so we err on the side of leaving
// ambiguous entries in place.
func pruneStaleRunnerPendings(database *sql.DB, host string, state *opsqueue.RunnerState, jobs, syncedJobs []*db.Job, timeout time.Duration, syncLog *slog.Logger) {
	if state == nil || (len(state.Pending) == 0 && len(state.Rejected) == 0) {
		return
	}
	// Build the set of IDs we expect the runner to legitimately hold.
	expected := make(map[int64]struct{}, len(jobs)+len(syncedJobs))
	for _, j := range jobs {
		if j != nil {
			expected[j.ID] = struct{}{}
		}
	}
	for _, j := range syncedJobs {
		if j != nil {
			expected[j.ID] = struct{}{}
		}
	}

	pruned := 0
	for _, pendingID := range state.Pending {
		if _, ok := expected[pendingID]; ok {
			continue
		}
		job, err := db.GetJobByID(database, pendingID)
		if err != nil {
			syncLog.Debug("prune: lookup failed; leaving entry", "host", host, "job_id", pendingID, "error", err)
			continue
		}
		shouldPrune, reason := shouldPruneStalePending(job, host)
		if !shouldPrune {
			continue
		}
		// The held destination of an open automatic handoff is queued on this
		// host while the job's authoritative host is still the source, so it
		// looks stale here. The handoff ledger, not this sweep, cancels it.
		// An unreadable intent is unknown, never permission to cancel.
		intent, intentErr := db.GetOpenMoveIntent(database, pendingID)
		if intentErr != nil {
			syncLog.Debug("prune: move intent lookup failed; leaving entry", "host", host, "job_id", pendingID, "error", intentErr)
			continue
		}
		if intent != nil && intent.CutoverPolicy == db.MoveCutoverAutomaticDrain && intent.TargetHost == host {
			syncLog.Debug("prune: keeping held automatic-handoff destination", "host", host, "job_id", pendingID, "intent_id", intent.ID)
			continue
		}
		if err := removeFromQueueFile(host, pendingID, timeout); err != nil {
			syncLog.Debug("prune: cancel op failed; will retry next sync", "host", host, "job_id", pendingID, "error", err)
			continue
		}
		pruned++
		syncLog.Debug("prune: removed stale runner pending entry", "host", host, "job_id", pendingID, "reason", reason)
	}
	// A staging-timeout rejection is keyed by its attempt run ID. Once the DB
	// has advanced to a different attempt, retire the stale rejection so a
	// later placement on this host cannot be hidden by old runner state.
	for jobIDStr, rejected := range state.Rejected {
		jobID, err := strconv.ParseInt(jobIDStr, 10, 64)
		if err != nil || slices.Contains(state.Pending, jobID) {
			continue
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job == nil {
			continue
		}
		if job.LatestRunID != nil && *job.LatestRunID == rejected.RunID {
			continue
		}
		if err := removeFromQueueFile(host, jobID, timeout); err != nil {
			syncLog.Debug("prune: stale rejection cleanup failed", "host", host, "job_id", jobID, "error", err)
			continue
		}
		pruned++
	}
	if pruned > 0 {
		syncLog.Info("pruned stale runner pending entries", "host", host, "count", pruned)
	}
}

// shouldPruneStalePending classifies whether a runner-pending entry that
// isn't in our expected set should be removed via a cancel op. Returns the
// reason as a short tag for logging.
func shouldPruneStalePending(job *db.Job, host string) (bool, string) {
	if job == nil {
		// No DB row at all — the job was deleted or never tracked. Safe to
		// prune; the runner would fail to start it anyway (no job file).
		return true, "db_row_missing"
	}
	es := job.EffectiveStatus()
	switch es {
	case db.StatusCompleted, db.StatusFailed, db.StatusDead, db.StatusKilled, db.StatusCanceled, db.StatusSkipped:
		// Terminal in the DB's view; the runner has no business
		// trying to start it.
		return true, "db_terminal:" + es
	case db.StatusQueued:
		// DB says queued, but the host target may have moved off this
		// runner. Three cases prune:
		//   - Retargeted to a different inventory host.
		//   - Retargeted to a rental instance (TargetKind becomes
		//     RentalInstance, so HasInventoryHost is false).
		//   - Moved to unplaced (TargetKind becomes Unplaced).
		// Only "still inventory-targeted at THIS host" should keep the
		// runner entry. Positively identifying that case is safer than
		// enumerating the negatives, especially since new target kinds
		// added later would otherwise default to "leave alone" and
		// leak entries again.
		if job.HasInventoryHost() && job.Host == host {
			// Runner is right to have it. (This branch shouldn't fire if
			// the expected set is correct, but defensively skip prune.)
			return false, "db_queued_here"
		}
		return true, "db_queued_on_other_host"
	default:
		// Running, starting, paused, etc. — transient, leave it.
		return false, "db_transient:" + es
	}
}

// isJobInRunnerState reports whether a job ID is present in the runner's live state
// (pending queue, current job, running map, or finished map). A nil state is
// treated as empty.
//
// Finished is included because the laptop's last_synced_status lags the
// runner's terminal state: a job that finished on the runner may still be
// `queued` in the local DB for a short reconciliation window, and re-dispatch
// during that window was previously a no-op (the runner's JobCompleted gate
// silently skipped the add). The archive-on-add fix turned that no-op into a
// real re-run; checking Finished here restores the intended invariant —
// reconcile the DB to completed, do not re-dispatch.
func isJobInRunnerState(jobID int64, state *opsqueue.RunnerState) bool {
	if state == nil {
		return false
	}
	if state.Current != nil && *state.Current == jobID {
		return true
	}
	if slices.Contains(state.Pending, jobID) {
		return true
	}
	jobIDStr := strconv.FormatInt(jobID, 10)
	if _, ok := state.Running[jobIDStr]; ok {
		return true
	}
	if _, ok := state.Rejected[jobIDStr]; ok {
		return true
	}
	_, ok := state.Finished[jobIDStr]
	return ok
}

type remoteJobPayload struct {
	observed bool
	exists   bool
	runID    int64
	runIDOK  bool
	detail   string
}

func fetchRemoteJobPayloads(host string, jobs []*db.Job, state *opsqueue.RunnerState, timeout time.Duration) (map[int64]remoteJobPayload, error) {
	if len(jobs) == 0 {
		return nil, nil
	}
	if hostUsesR2Queue(host) {
		return remoteJobPayloadsFromRunnerState(jobs, state)
	}
	ids := make([]string, 0, len(jobs))
	seen := make(map[int64]struct{}, len(jobs))
	for _, job := range jobs {
		if job == nil {
			continue
		}
		if _, ok := seen[job.ID]; ok {
			continue
		}
		seen[job.ID] = struct{}{}
		ids = append(ids, strconv.FormatInt(job.ID, 10))
	}
	if len(ids) == 0 {
		return nil, nil
	}

	cmd := fmt.Sprintf(`for id in %s; do f=%s/job-${id}.json; if [ -e "$f" ]; then run=$(jq -r '.run_id // 0' "$f" 2>/dev/null || echo INVALID); printf '%%s	%%s\n' "$id" "$run"; else printf '%%s	MISSING\n' "$id"; fi; done`,
		strings.Join(ids, " "), opsqueue.QueueDir)
	stdout, _, err := ssh.TryRunWithTimeout(host, cmd, timeout)
	if err != nil {
		return nil, err
	}

	payloads, parseErr := parseRemoteJobPayloads(stdout, seen)
	return payloads, parseErr
}

func remoteJobPayloadsFromRunnerState(jobs []*db.Job, state *opsqueue.RunnerState) (map[int64]remoteJobPayload, error) {
	payloads := make(map[int64]remoteJobPayload, len(jobs))
	var inventoryErr error
	if state == nil {
		inventoryErr = fmt.Errorf("R2 inventory state does not expose pending payloads")
	} else if !state.PendingPayloadInventoryComplete {
		detail := strings.TrimSpace(state.PendingPayloadInventoryError)
		if detail == "" {
			detail = "R2 inventory state does not expose pending payloads"
		}
		inventoryErr = errors.New(detail)
	}

	var parseErrs []error
	for _, job := range jobs {
		if job == nil {
			continue
		}
		if state == nil {
			payloads[job.ID] = remoteJobPayload{detail: inventoryErr.Error()}
			continue
		}
		observed, ok := state.PendingPayloads[strconv.FormatInt(job.ID, 10)]
		if !ok {
			if state.PendingPayloadInventoryComplete {
				payloads[job.ID] = remoteJobPayload{observed: true}
			} else {
				payloads[job.ID] = remoteJobPayload{detail: inventoryErr.Error()}
			}
			continue
		}
		switch observed.Observation {
		case opsqueue.ObservationPresent:
			payload := remoteJobPayload{observed: true, exists: true, runID: observed.RunID, runIDOK: observed.RunID > 0}
			if !payload.runIDOK {
				payload.detail = "payload run_id is missing"
				parseErrs = append(parseErrs, fmt.Errorf("job %d payload run_id is missing", job.ID))
			}
			payloads[job.ID] = payload
		case opsqueue.ObservationAbsent:
			payloads[job.ID] = remoteJobPayload{observed: true}
		default:
			detail := strings.TrimSpace(observed.Detail)
			if detail == "" {
				detail = "payload observation is unknown"
			}
			payloads[job.ID] = remoteJobPayload{observed: true, exists: true, detail: detail}
			parseErrs = append(parseErrs, fmt.Errorf("job %d: %s", job.ID, detail))
		}
	}
	return payloads, errors.Join(inventoryErr, errors.Join(parseErrs...))
}

// parseRemoteJobPayloads preserves one observation per requested job. A bad
// row makes only that job unknown; it must not erase positive observations for
// independent jobs in the same probe.
func parseRemoteJobPayloads(stdout string, requested map[int64]struct{}) (map[int64]remoteJobPayload, error) {
	payloads := make(map[int64]remoteJobPayload, len(requested))
	for jobID := range requested {
		payloads[jobID] = remoteJobPayload{detail: "probe returned no row"}
	}
	var parseErrs []error
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		if strings.TrimSpace(line) == "" {
			continue
		}
		parts := strings.SplitN(line, "\t", 2)
		if len(parts) != 2 {
			parseErrs = append(parseErrs, fmt.Errorf("parse remote job payload probe line %q", line))
			continue
		}
		jobID, err := strconv.ParseInt(parts[0], 10, 64)
		if err != nil {
			parseErrs = append(parseErrs, fmt.Errorf("parse remote job payload id %q: %w", parts[0], err))
			continue
		}
		if _, ok := requested[jobID]; !ok {
			parseErrs = append(parseErrs, fmt.Errorf("unexpected remote job payload id %d", jobID))
			continue
		}
		if parts[1] == "MISSING" {
			payloads[jobID] = remoteJobPayload{observed: true}
			continue
		}
		runID, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil {
			payloads[jobID] = remoteJobPayload{observed: true, exists: true, detail: "payload run_id is unreadable"}
			parseErrs = append(parseErrs, fmt.Errorf("parse remote job %d payload run_id %q: %w", jobID, parts[1], err))
			continue
		}
		payloads[jobID] = remoteJobPayload{observed: true, exists: true, runID: runID, runIDOK: true}
	}
	return payloads, errors.Join(parseErrs...)
}

func queuedJobMaterializedInRunner(job *db.Job, state *opsqueue.RunnerState, payloads map[int64]remoteJobPayload) bool {
	if job == nil || state == nil {
		return false
	}
	jobIDStr := strconv.FormatInt(job.ID, 10)
	if rejected, ok := state.Rejected[jobIDStr]; ok && job.LatestRunID != nil && rejected.RunID > 0 && rejected.RunID == *job.LatestRunID {
		return true
	}
	if _, ok := state.Finished[jobIDStr]; ok {
		return true
	}
	if running, ok := state.Running[jobIDStr]; ok {
		return runIDsCompatible(job.LatestRunID, running.RunID)
	}
	if state.Current != nil && *state.Current == job.ID {
		return true
	}
	if !slices.Contains(state.Pending, job.ID) {
		return false
	}
	payload, ok := payloads[job.ID]
	if !ok || !payload.observed || !payload.exists || !payload.runIDOK {
		return false
	}
	return runIDsCompatible(job.LatestRunID, payload.runID)
}

func runIDsCompatible(want *int64, got int64) bool {
	return want == nil || *want == 0 || got == 0 || *want == got
}

// redispatchPublicationMissingDetail is the detail recorded when weft resets
// a durable dispatch and re-appends the job. It doubles as the durable marker
// for when weft last re-dispatched a job: the forward reconcile reads it back
// to decide whether a later absence observation could possibly have seen that
// re-dispatch. It is recorded without dedupe for that reason — a collapsed row
// would report a stale re-dispatch instant and re-open the loop this fence
// closes.
const redispatchPublicationMissingDetail = "remote queue publication missing; re-dispatching"

// lastPublicationRedispatchAt returns when weft last reset and re-appended
// this job's dispatch, or the zero time when it never has. Only rows carrying
// redispatchPublicationMissingDetail count; other deferrals (backoff, unknown
// publication, staging failures) are not dispatches.
func lastPublicationRedispatchAt(database *sql.DB, jobID int64) time.Time {
	if database == nil || jobID == 0 {
		return time.Time{}
	}
	events, err := db.ListLifecycleEvents(context.Background(), database, db.LifecycleEventFilter{
		JobID: jobID, Kind: db.EventQueueDispatchDeferred, Limit: 50,
	})
	if err != nil {
		return time.Time{}
	}
	for _, event := range events { // newest first
		if event.Detail == redispatchPublicationMissingDetail {
			return time.Unix(event.OccurredAt, 0)
		}
	}
	return time.Time{}
}

// runnerConsumedRedispatch reports whether the last observed runner snapshot
// positively confirms consumption of the queue commands weft issued up to its
// last re-dispatch of this job. A false result is lack of confirming evidence,
// not proof about the runner's current consumption or progress.
//
// The runner's cursor is the timestamp of the last queue command it applied,
// and every command's timestamp is stamped by this machine when the command is
// created (opsqueue.NewAddCommand), so the comparison is skew-free. A snapshot
// whose cursor has not reached that point cannot confirm that the payload was
// materialized. A missing, empty, or unparseable cursor is likewise unknown.
// Callers retain the durable dispatch until a confirming observation rather
// than resetting and appending again based on unknown evidence.
//
// A job with no prior re-dispatch has nothing to wait on, so the first
// observation of a genuinely absent payload still repairs immediately.
func runnerConsumedRedispatch(state *opsqueue.RunnerState, lastRedispatch time.Time) bool {
	if lastRedispatch.IsZero() {
		return true
	}
	if state == nil {
		return false
	}
	cursor, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(state.Cursor))
	if err != nil {
		return false
	}
	return !cursor.Before(lastRedispatch)
}

// shouldRedispatchSyncedJob decides whether a job whose last_synced_status is
// already "queued" must be reset and re-appended to the remote queue.
//
// Re-dispatch requires a positive per-job observation, never mere absence of
// evidence. A confirmed-missing payload restores the whole dispatch; a valid
// payload whose ID is absent from state repairs lost admission. The runner's
// duplicate-add fences protect a concurrently live or matching terminal run.
//
//   - state.json positively shows the job as Finished/Running/Current, or as
//     Pending with a matching payload run_id → materialized, leave it.
//   - A per-job payload observation of MISSING positively confirms absence and
//     permits re-dispatch. A present but mismatched pending payload is likewise
//     replaced by the intended attempt.
//   - A failed transport, omitted row, malformed row, or R2 snapshot without a
//     payload observation is unknown, never absence. Leave the durable dispatch
//     in place and surface that uncertainty.
//   - A last-observed snapshot whose cursor does not confirm consumption of
//     weft's previous re-dispatch is unknown: it cannot establish whether the
//     current runner has consumed that dispatch. Acting on this lack of evidence
//     by resetting and re-appending could duplicate a dispatch, so the existing
//     durable dispatch is retained pending a confirming observation.
//
// The payload probe is consulted ONLY for the Pending branch. A failed probe
// must never veto the state-only Finished/Running/Current branches: doing so
// re-dispatched completed jobs whenever a single malformed payload line failed
// the whole batch probe (fetchRemoteJobPayloads returns an error for the entire
// batch on one unparseable line).
func shouldRedispatchSyncedJob(job *db.Job, state *opsqueue.RunnerState, payloads map[int64]remoteJobPayload, payloadErr error, lastRedispatch time.Time) bool {
	if job == nil {
		return false
	}
	if queuedJobMaterializedInRunner(job, state, payloads) {
		return false // runner positively holds it
	}
	payload, ok := payloads[job.ID]
	if !ok || !payload.observed {
		// A runner snapshot without a per-job payload observation cannot prove
		// absence. payloadErr is batch diagnostic context only; valid rows from
		// the same probe remain independently actionable.
		return false
	}
	if !runnerConsumedRedispatch(state, lastRedispatch) {
		return false // the last observed cursor does not confirm consumption
	}
	if state != nil && slices.Contains(state.Pending, job.ID) {
		if !payload.exists {
			return true
		}
		return payload.runIDOK && !runIDsCompatible(job.LatestRunID, payload.runID)
	}
	if !payload.exists {
		return true
	}
	return payload.runIDOK
}

func syncedJobPublicationUnknownReason(job *db.Job, state *opsqueue.RunnerState, payloads map[int64]remoteJobPayload, payloadErr error, lastRedispatch time.Time) string {
	if job == nil || queuedJobMaterializedInRunner(job, state, payloads) {
		return ""
	}
	payload, ok := payloads[job.ID]
	if !ok || !payload.observed {
		if payloadErr != nil {
			return "remote queue publication status unknown: " + payloadErr.Error()
		}
		if ok && payload.detail != "" {
			return "remote queue publication status unknown: " + payload.detail
		}
		return "remote queue publication status unknown: no per-job observation"
	}
	if !runnerConsumedRedispatch(state, lastRedispatch) {
		return fmt.Sprintf(
			"remote queue publication status unknown: last observed runner snapshot cursor %s does not confirm consumption of the re-dispatch at %s; runner consumption/progress is unknown, retaining durable dispatch pending a confirming observation",
			runnerCursorDescription(state), lastRedispatch.UTC().Format(time.RFC3339))
	}
	if payload.exists {
		if !payload.runIDOK && payload.detail != "" {
			return "remote queue publication status unknown: " + payload.detail
		}
	}
	return ""
}

func runnerCursorDescription(state *opsqueue.RunnerState) string {
	if state == nil {
		return "unpublished"
	}
	if cursor := strings.TrimSpace(state.Cursor); cursor != "" {
		return cursor
	}
	return "unpublished"
}

// jobExplicitlyPinsInventoryHost reports whether the job must wait while host is
// cordoned instead of being dispatched there: its Host override names host, or
// it carries immutable pool authority and host is its current inventory host.
// Admission clears a pool-intent job's Host override, so the override alone
// would let it be appended to a cordoned host; only the qualified automatic
// relocation may take it elsewhere.
func jobExplicitlyPinsInventoryHost(job *db.Job, host string) bool {
	if job == nil || !job.HasInventoryHost() || job.CLIResourceOverrides == nil {
		return false
	}
	host = strings.TrimSpace(host)
	if job.CLIResourceOverrides.BindsPoolIntent() {
		return strings.TrimSpace(job.Host) == host
	}
	return strings.TrimSpace(job.CLIResourceOverrides.Host) == host
}

// holdPinnedDispatchJobs gates only new/re-dispatched queue writes. Read
// failures are unknown, so explicitly pinned jobs stay queued rather than
// being sent to a host whose cordon state cannot be established.
func holdPinnedDispatchJobs(ctx context.Context, database *sql.DB, host string, jobs []*db.Job, syncLog *slog.Logger) []*db.Job {
	return holdPinnedDispatchJobsWithLookup(ctx, database, host, jobs, syncLog, db.IsInventoryExecutionTargetCordoned)
}

func holdPinnedDispatchJobsWithLookup(
	ctx context.Context,
	database *sql.DB,
	host string,
	jobs []*db.Job,
	syncLog *slog.Logger,
	readCordon func(context.Context, *sql.DB, string) (bool, string, error),
) []*db.Job {
	ready := jobs[:0]
	for _, job := range jobs {
		if err := pinnedDispatchCordonGate(ctx, database, job, syncLog, readCordon); err != nil {
			continue
		}
		ready = append(ready, job)
	}
	return ready
}

// pinnedDispatchCordonGate is the shared admission gate immediately before
// any inventory-host queue append or Slurm submission. It also refreshes the
// visible blocker, clearing only reasons owned by this gate after uncordon.
func pinnedDispatchCordonGate(
	ctx context.Context,
	database *sql.DB,
	job *db.Job,
	syncLog *slog.Logger,
	readCordon func(context.Context, *sql.DB, string) (bool, string, error),
) error {
	if job == nil || !jobExplicitlyPinsInventoryHost(job, job.Host) {
		return nil
	}
	if syncLog == nil {
		syncLog = slog.Default()
	}
	host := strings.TrimSpace(job.Host)
	cordoned, cordonReason, cordonErr := readCordon(ctx, database, host)
	blockReason := ""
	switch {
	case cordonErr != nil:
		blockReason = fmt.Sprintf("held: host %s cordon state unknown", host)
	case cordoned:
		blockReason = fmt.Sprintf("held: host %s cordoned", host)
		if strings.TrimSpace(cordonReason) != "" {
			blockReason += " (" + strings.TrimSpace(cordonReason) + ")"
		}
	}
	if blockReason != "" {
		if err := updatePinnedDispatchBlocker(ctx, database, job.ID, host, blockReason); err != nil {
			syncLog.Warn("failed to record pinned-host dispatch blocker", "job_id", job.ID, "host", host, "error", err)
		}
		if cordonErr != nil {
			syncLog.Warn("pinned-host dispatch held because cordon state is unknown", "host", host, "error", cordonErr)
		}
		return fmt.Errorf("%w: %s", ErrPinnedHostDispatchHeld, blockReason)
	}
	if err := updatePinnedDispatchBlocker(ctx, database, job.ID, host, ""); err != nil {
		syncLog.Warn("failed to clear pinned-host dispatch blocker", "job_id", job.ID, "host", host, "error", err)
	}
	return nil
}

func updatePinnedDispatchBlocker(ctx context.Context, database *sql.DB, jobID int64, host, blocker string) error {
	reasons, err := db.GetJobPlacementReasons(ctx, database, jobID)
	if err != nil {
		return err
	}
	host = strings.TrimSpace(host)
	knownBlocker := "held: host " + host + " cordoned"
	unknownBlocker := "held: host " + host + " cordon state unknown"
	updated := make([]string, 0, len(reasons)+1)
	for _, reason := range reasons {
		if reason != unknownBlocker && reason != knownBlocker && !strings.HasPrefix(reason, knownBlocker+" (") {
			updated = append(updated, reason)
		}
	}
	if blocker != "" {
		updated = append(updated, blocker)
	}
	if slices.Equal(reasons, updated) {
		return nil
	}
	return db.SetJobPlacementReasons(database, jobID, updated)
}

// ensureQueuedJobsOnRemote pushes locally-queued jobs to the remote host.
// It fetches its own job list via ListUnsyncedQueuedJobs, resolves the backend
// once per host, syncs sources (deduplicated by working directory), and appends
// jobs to the remote queue (or submits via sbatch for Slurm hosts).
// Both queued dispatch scans run under ctx, so a host sync whose budget or
// lifetime ends interrupts them instead of holding a pool connection to
// completion.
// Returns (ensured count, host contacted, error).
func ensureQueuedJobsOnRemote(ctx context.Context, database *sql.DB, host string, timeout, sourceTimeout time.Duration, syncLog *slog.Logger) (int, bool, error) {
	jobs, err := db.ListUnsyncedQueuedJobs(ctx, database, host)
	if err != nil {
		return 0, false, err
	}

	// Check jobs that were previously dispatched (last_synced_status='queued') but
	// may be missing from the runner's live state (runner crashed, glibc mismatch, etc.).
	// These are safe to re-dispatch because AppendJobToQueue / AddPending is idempotent.
	syncedJobs, err := db.ListSyncedQueuedJobs(ctx, database, host)
	if err != nil {
		return 0, false, err
	}

	// Fetch the runner state once and reconcile in BOTH directions:
	//   - Forward: DB-queued jobs missing from runner state → re-dispatch.
	//   - Reverse: runner-pending jobs that the DB no longer considers
	//     queued-on-this-host → send cancel ops to prune.
	//
	// The reverse direction is what keeps the agent's local queue from
	// accumulating completed-but-never-canceled entries indefinitely. Old
	// jobs that ran and finished but were never explicitly canceled stay in
	// the agent's `pending` array forever; new arrivals get buried behind
	// them; the TUI (which reads DB-as-truth) shows the new job at the head
	// of the queue while the agent has it at position N+. Reverse-reconcile
	// converges the two views.
	state, stateErr := fetchRemoteRunnerState(host, timeout)
	if stateErr != nil {
		syncLog.Debug("could not read runner state", "host", host, "error", stateErr)
	}
	if stateErr == nil {
		recordHostAgentRuntimeObservation(database, host, state, time.Now())
	}

	// Forward reconcile: re-dispatch syncedJobs the runner positively does
	// not hold. Gated on stateErr (not state) because a read failure is
	// unknown, while the (nil, nil) no-state-file sentinel is a real
	// observation that the runner has not started. Absence is never inferred
	// from the state snapshot alone: shouldRedispatchSyncedJob requires a
	// per-job payload observation, and that observation must come from a
	// runner that has already consumed weft's previous re-dispatch of the
	// job. Everything else is recorded as unknown and left in place.
	var payloads map[int64]remoteJobPayload
	if stateErr == nil && len(syncedJobs) > 0 {
		var payloadErr error
		payloads, payloadErr = fetchRemoteJobPayloads(host, syncedJobs, state, timeout)
		if payloadErr != nil {
			syncLog.Debug("could not read runner job payloads", "host", host, "error", payloadErr)
		}
		for _, job := range syncedJobs {
			if job == nil {
				continue
			}
			// When weft last re-dispatched this job. An observation the
			// runner published before consuming that dispatch describes the
			// queue as it stood beforehand and cannot report on it.
			lastRedispatch := lastPublicationRedispatchAt(database, job.ID)
			if !shouldRedispatchSyncedJob(job, state, payloads, payloadErr, lastRedispatch) {
				if reason := syncedJobPublicationUnknownReason(job, state, payloads, payloadErr, lastRedispatch); reason != "" {
					_, _ = db.InsertLifecycleEventDedup(database, &db.LifecycleEvent{
						EventKind: db.EventQueueDispatchDeferred,
						JobID:     job.ID,
						Detail:    truncateDispatchDetail(reason),
					}, dispatchEventDedupeWindow)
				}
				continue // runner has it, or its publication status is unknown — leave it
			}
			// Runner confirmed the job absent, and it has consumed queue
			// commands through weft's previous re-dispatch, so the absence
			// describes the dispatch weft actually made. Reset so it gets
			// re-dispatched below.
			syncLog.Debug("job missing from runner state, re-dispatching", "job_id", job.ID, "host", host)
			// Recorded without dedupe: this row is the durable re-dispatch
			// instant the fence above reads back, and a collapsed row would
			// report an older one.
			_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind: db.EventQueueDispatchDeferred,
				JobID:     job.ID,
				Detail:    redispatchPublicationMissingDetail,
			})
			if err := db.ResetLastSyncedStatus(database, job.ID); err != nil {
				syncLog.Debug("failed to reset last_synced_status", "job_id", job.ID, "error", err)
				continue
			}
			jobs = append(jobs, job)
		}
	}

	// Reverse reconcile requires the actual pending list, so it stays gated
	// on a non-nil state.
	if state != nil {
		pruneStaleRunnerPendings(database, host, state, jobs, syncedJobs, timeout, syncLog)
	}

	// New dispatches to explicitly pinned inventory hosts honor the persisted
	// cordon. This is deliberately after forward reconciliation: jobs already
	// present in the runner remain untouched, while a confirmed-missing queued
	// job is gated again before it can be appended or submitted.
	jobs = holdPinnedDispatchJobs(ctx, database, host, jobs, syncLog)

	var r2Client *r2.Client
	var r2ClientErr error
	r2ClientLoaded := false
	getR2Client := func() (*r2.Client, error) {
		if r2ClientLoaded {
			return r2Client, r2ClientErr
		}
		r2ClientLoaded = true
		r2Client, r2ClientErr = defaultR2Client()
		if r2ClientErr != nil {
			r2ClientErr = fmt.Errorf("create R2 client for cloud dependencies: %w", r2ClientErr)
			return nil, r2ClientErr
		}
		return r2Client, nil
	}

	var failures []string
	recordFailure := func(jobID int64, stage string, err error) {
		failures = append(failures, fmt.Sprintf("job %s %s: %v", ids.FormatJobID(jobID), stage, err))
		// Unlike recordDeferred (and every other InsertLifecycleEventDedup
		// call site here), this is an unconditional insert: the dispatch
		// backoff gate above anchors its schedule on the most recent
		// EventQueueDispatchFailed row (db.LatestDispatchAttemptRun's
		// OccurredAt). A dedup window on this event would let real attempts
		// happen without ever refreshing that anchor, so an already-elapsed
		// eligibility window would keep re-firing every pass instead of only
		// once per backoff period — the bug this gate exists to fix,
		// reimplemented via a stale "last attempt" timestamp. Once backoff
		// is active, attempts are already >=1 minute apart, so removing the
		// dedup here does not reopen the log-volume problem it existed to
		// solve; it only affects the brief pre-backoff window (age < 5m).
		_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
			EventKind: db.EventQueueDispatchFailed,
			JobID:     jobID,
			Detail:    truncateDispatchDetail(stage + ": " + err.Error()),
		})
	}

	// Stage rental-produced --needs artifacts for every queued job on this host
	// — synced or not — so jobs already sitting in the runner's pending list can
	// have their satisfied markers written without having to be re-dispatched.
	// One SSH probe covers every job's marker/file state; staging then runs
	// only for needs whose marker is missing.
	allQueued := make([]*db.Job, 0, len(syncedJobs)+len(jobs))
	seenStage := make(map[int64]bool)
	for _, job := range append(append([]*db.Job(nil), syncedJobs...), jobs...) {
		if job == nil || seenStage[job.ID] {
			continue
		}
		seenStage[job.ID] = true
		allQueued = append(allQueued, job)
	}

	// Gate dispatch on a per-job backoff before doing any real work for a
	// job whose remote dispatch keeps failing identically: attempting a
	// stuck job every pass (once per daemon tick) is the bug this backoff
	// exists to fix. A deferral is not a failure — it must not go through
	// recordFailure, or it would compound the very run it is backing off
	// from.
	now := time.Now()
	backingOff := make(map[int64]bool)
	for _, job := range allQueued {
		if job == nil {
			continue
		}
		remaining, inBackoff := dispatchBackoffRemaining(database, job, now)
		signalDispatchNotProgressing(database, job, now)
		if !inBackoff {
			continue
		}
		backingOff[job.ID] = true
		_, _ = db.InsertLifecycleEventDedup(database, &db.LifecycleEvent{
			EventKind: db.EventQueueDispatchBackoff,
			JobID:     job.ID,
			Detail:    truncateDispatchDetail(fmt.Sprintf("dispatch backoff: retrying in %s", remaining.Round(time.Second))),
		}, dispatchEventDedupeWindow)
	}
	if len(backingOff) > 0 {
		allQueued = excludeJobsByID(allQueued, backingOff)
		jobs = excludeJobsByID(jobs, backingOff)
	}
	// Resolve the host backend before choosing canonical or per-job runtime
	// delivery. Slurm needs the canonical files even before its backend has
	// been stored on the queued job.
	backendJobs := jobs
	if len(backendJobs) == 0 {
		backendJobs = allQueued
	}
	configured := configuredBackend(host)
	backend := configured
	contacted := stateErr == nil
	if len(backendJobs) > 0 {
		if backend == "" {
			backend = backendJobs[0].Backend
		}
		if backend == "" {
			var err error
			backend, err = probeBackend(host, timeout)
			if err != nil {
				if ssh.IsConnectionError(err.Error()) {
					return 0, false, nil
				}
				return 0, false, err
			}
			contacted = true
		}
	}

	// Explicit source reuse must run from its recorded closure. The backend
	// above may be a row default, so resolve the destination from config or
	// positive probe evidence and hold refused jobs back before any source
	// write, artifact staging, queue append, sbatch, or backend rewrite.
	// They stay queued; the refusal is their recorded dispatch cause.
	if slices.ContainsFunc(jobs, jobReusesRecordedSource) {
		destination, destinationErr := configured, error(nil)
		if destination == "" {
			destination, destinationErr = probeBackendEvidence(host, timeout)
		}
		refused := make(map[int64]bool)
		for _, job := range jobs {
			if !jobReusesRecordedSource(job) {
				continue
			}
			if destinationErr != nil {
				// An unreachable destination is a deferral, not a failure.
				refused[job.ID] = true
				_, _ = db.InsertLifecycleEventDedup(database, &db.LifecycleEvent{
					EventKind: db.EventQueueDispatchDeferred,
					JobID:     job.ID,
					Detail:    truncateDispatchDetail("source reuse destination backend unresolved: " + destinationErr.Error()),
				}, dispatchEventDedupeWindow)
				continue
			}
			err := sourceReuseAdmissionError(job, destination)
			if err == nil && backend != destination {
				// This pass would route by a stored backend that disagrees
				// with the destination (e.g. a Slurm row on a host now
				// showing a queue runner); never reroute through it.
				err = fmt.Errorf("%w: host %s resolves to %s but this dispatch pass routes through %s",
					ErrSourceReuseUnsupported, host, destination, backend)
			}
			if err != nil {
				refused[job.ID] = true
				recordFailure(job.ID, "source reuse refused", err)
			}
		}
		if len(refused) > 0 {
			allQueued = excludeJobsByID(allQueued, refused)
			jobs = excludeJobsByID(jobs, refused)
		}
	}

	stageFailures := make(map[int64]error)
	recordStageFailures := func(failed map[int64]error) {
		for jobID, err := range failed {
			if errors.Is(err, errArtifactNeedsInFlight) {
				continue
			}
			syncLog.Debug("artifact needs staging failed", "job_id", jobID, "host", host, "error", err)
			recordFailure(jobID, "artifact needs staging failed", err)
			oplog.LogJob(oplog.OpJobStartFailed, jobID, host,
				oplog.WithDetail("artifact needs staging failed"),
				oplog.WithError(err),
			)
		}
	}
	if backend != db.BackendSlurm && !hostUsesR2Queue(host) {
		stageFailures = stageArtifactNeedsForHost(database, host, backend, allQueued, timeout, getR2Client, nil)
		recordStageFailures(stageFailures)
	}

	if len(jobs) == 0 {
		if backend == db.BackendSlurm {
			stageFailures = stageArtifactNeedsForHost(database, host, backend, allQueued, timeout, getR2Client, nil)
			recordStageFailures(stageFailures)
		}
		return 0, false, nil
	}

	ensured := 0
	syncedDirs := make(map[string]bool)
	sourceSyncFailedDirs := make(map[string]error)
	sourceSyncDeferredDirs := make(map[string]string)
	sourceSHAByDir := make(map[string]string)
	// allQueued owns an independent slice, so the consumed jobs prefix can
	// hold Slurm submissions without allocating a second dispatch batch.
	slurmReady := jobs[:0]
	var sourceWrites map[string]bool
	var beforeSourceWrite func(string)
	if backend == db.BackendSlurm {
		sourceWrites = make(map[string]bool)
		beforeSourceWrite = func(remotePath string) {
			sourceWrites[path.Clean(workdir.ToTildeRelative(remotePath))] = true
		}
	}
	recordDispatchOK := func(jobID int64) {
		recordQueueDispatchOK(database, jobID)
	}
	recordDeferred := func(jobID int64, stage string, err error) {
		detail := stage
		if err != nil {
			detail = stage + ": " + err.Error()
		}
		_, _ = db.InsertLifecycleEventDedup(database, &db.LifecycleEvent{
			EventKind: db.EventQueueDispatchDeferred,
			JobID:     jobID,
			Detail:    truncateDispatchDetail(detail),
		}, dispatchEventDedupeWindow)
	}
	// A job that reached a terminal status mid-pass is not a dispatch failure
	// and not a deferral: there is nothing left to retry. Recording it keeps
	// the abandoned append visible without feeding the dispatch-failure
	// counters that gate backoff and host cordoning.
	recordSettledDuringDispatch := func(jobID int64, err error) {
		syncLog.Debug("job settled during dispatch; not requeuing", "job_id", jobID, "host", host, "error", err)
		_, _ = db.InsertLifecycleEventDedup(database, &db.LifecycleEvent{
			EventKind: db.EventQueueDispatchSuperseded,
			JobID:     jobID,
			Detail:    truncateDispatchDetail(err.Error()),
		}, dispatchEventDedupeWindow)
	}
	for _, job := range jobs {
		if _, failed := stageFailures[job.ID]; failed {
			continue
		}
		ready, reason, err := cloudDepsReady(database, job)
		if err != nil {
			recordFailure(job.ID, "dependency check failed", err)
			continue
		}
		if !ready {
			syncLog.Debug("cloud dependency not ready; deferring dispatch", "job_id", job.ID, "host", host, "reason", reason)
			continue
		}

		// Explicit host configuration takes precedence over legacy row defaults.
		if job.Backend != backend {
			if err := db.SetJobBackend(database, job.ID, backend); err != nil {
				return ensured, contacted, err
			}
			job.Backend = backend
		}
		if job.Backend != db.BackendSlurm {
			jobPayloads, payloadListErr := queuePayloadsForJob(database, job.ID)
			if payloadListErr != nil {
				recordFailure(job.ID, "payload capability check failed", payloadListErr)
				continue
			}
			if RequiresRunnerStateForPayloadCount(len(jobPayloads)) {
				if unknown := CapabilityUnobservedDetail(host, state); unknown != "" {
					recordDeferred(job.ID, unknown, nil)
					continue
				}
				if !state.Supports(opsqueue.CapabilityJobPayloadV1) {
					recordDeferred(job.ID, capabilityRemedy(host, opsqueue.CapabilityJobPayloadV1), nil)
					continue
				}
			}
		}

		pinnedManifest, hasPinnedSource, pinErr := pinnedQueueSourceManifest(job)
		if pinErr != nil {
			recordFailure(job.ID, "pinned source invalid", pinErr)
			continue
		}

		// Submit-time-pinned jobs always run from their immutable R2 closure.
		// The submitter's working tree may have changed while the job waited
		// for placement, so rsyncing it here would break the receipt's source
		// integrity guarantee.
		usePinnedClosure := hasPinnedSource && backend != db.BackendSlurm
		useR2Source := usePinnedClosure
		sourceR2Key := ""

		// Layer D: R2-isolated source fallback. When a legacy job has previously
		// failed the runner's preflight provenance check (per-job marker
		// from Layer C didn't hold — e.g. because rsync --delete reaped it
		// before our exclude pattern shipped, or because the working dir
		// got nuked), escalate to a content-addressed R2 tarball so the
		// runner can extract byte-identical sources into a per-job dir,
		// bypassing the shared working directory entirely.
		//
		// Two escalation triggers:
		//   (1) source_provenance_mismatch dispatch event — emitted by
		//       the new agent's PREFLIGHT_REJECTED protocol. Has an
		//       expectedSHA encoded in the detail, so we can do the
		//       pin_lost vs. matching-SHA check.
		//   (2) any prior failed attempt — covers legacy pre-fix runners
		//       that recorded provenance failures only via the runner log
		//       and a non-zero exit, with no lifecycle event. No
		//       expectedSHA is recoverable, so we upload the current
		//       laptop SHA and accept that the job may run against newer
		//       sources than originally queued. The alternative is the
		//       job sitting queued forever, which is what happens to
		//       jobs that failed under the pre-92be8b4f1 runner.
		escalateToR2 := func(reasonTag string) {
			localDir := workdir.ResolveLocal(job.WorkingDir)
			r2c, r2Err := getR2Client()
			if r2Err != nil {
				syncLog.Debug("R2 client unavailable; falling back to normal sync", "job_id", job.ID, "error", r2Err)
				return
			}
			uploadCtx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
			key, uploadErr := srcsync.UploadSourceToR2ForInputs(uploadCtx, database, []int64{job.ID}, r2c, localDir, job.Inputs)
			cancel()
			if uploadErr != nil {
				syncLog.Debug("R2 source upload failed; falling back to normal sync", "job_id", job.ID, "error", uploadErr)
				return
			}
			useR2Source = true
			sourceR2Key = key
			syncLog.Info("escalated to R2-isolated source mode",
				"job_id", job.ID, "host", host, "r2_key", key, "reason", reasonTag)
		}
		if !usePinnedClosure && backend != db.BackendSlurm && job.WorkingDir != "" {
			provFails, perr := db.CountJobDispatchFailuresMatching(database, job.ID, "source_provenance_mismatch")
			if perr != nil {
				syncLog.Debug("count prior provenance failures failed", "job_id", job.ID, "error", perr)
			}
			failedAttempts, faerr := db.CountJobFailedAttempts(database, job.ID)
			if faerr != nil {
				syncLog.Debug("count prior failed attempts failed", "job_id", job.ID, "error", faerr)
			}

			// The prov_fails path is preferred when available because it can
			// do the pin_lost vs. matching-SHA check, which produces a
			// richer diagnosis than the legacy fallback. But if its inner
			// branches can't act (expectedSHA missing from the event
			// detail, or local ComputeSourceSHA256 errors), we still want
			// to fall through to legacy escalation when there's evidence
			// of a prior failure — silently wedging is worse than
			// escalating broadly.
			if provFails >= 1 {
				detail, detailErr := db.LatestJobDispatchFailureDetail(database, job.ID, "source_provenance_mismatch")
				if detailErr != nil {
					syncLog.Debug("read prior provenance failure detail failed", "job_id", job.ID, "error", detailErr)
				}
				expectedSHA := extractExpectedSHA(detail)
				if expectedSHA == "" {
					syncLog.Debug("prior provenance failure detail missing expected SHA; falling through to legacy escalation", "job_id", job.ID, "detail", detail)
				} else {
					localDir := workdir.ResolveLocal(job.WorkingDir)
					currentSHA, hashErr := srcsync.ComputeSourceSHA256(context.Background(), database, localDir, job.ID)
					switch {
					case hashErr != nil:
						syncLog.Debug("source SHA recompute failed; falling through to legacy escalation", "job_id", job.ID, "error", hashErr)
					case currentSHA != expectedSHA:
						// Pin lost: the laptop tree has moved past the SHA
						// this job was queued against. We cannot
						// reconstruct the original snapshot. Surface so
						// diagnose tells the user what's actually wrong
						// instead of looping silently.
						reason := fmt.Sprintf("provenance_pin_lost: queued at %s, laptop now %s", shortSHA(expectedSHA), shortSHA(currentSHA))
						recordFailure(job.ID, reason, fmt.Errorf("%s", reason))
						continue
					default:
						// Laptop SHA still matches — upload the original
						// tarball to R2 (content-addressed, idempotent)
						// and switch the queue entry to R2-isolated mode.
						escalateToR2("prior provenance failure")
					}
				}
			}

			// Legacy escalation: prior failed attempt with no
			// source_provenance_mismatch dispatch event we could use.
			// Most likely a pre-PREFLIGHT_REJECTED runner that reported
			// failures only via the runner log and a non-zero exit.
			// Skipped if prov_fails escalation already succeeded — no
			// point uploading twice.
			if !useR2Source && failedAttempts >= 1 {
				escalateToR2("legacy failed attempt")
			}
		}

		if hasNamedAssetNeed(job.Needs) && (hostUsesR2Queue(host) || useR2Source) {
			if unknown := CapabilityUnobservedDetail(host, state); unknown != "" {
				recordDeferred(job.ID, unknown, nil)
				continue
			}
			if !state.Supports(opsqueue.CapabilityArtifactNeedV1) {
				recordDeferred(job.ID, capabilityRemedy(host, opsqueue.CapabilityArtifactNeedV1), nil)
				continue
			}
		}

		// Sync sources, deduplicated by remote path.
		// If sync fails, skip this job — don't queue it with stale code.
		// Skipped entirely when this job is in R2-isolated mode.
		if !useR2Source && job.WorkingDir != "" {
			localDir := workdir.ResolveLocal(job.WorkingDir)
			remoteDir := workdir.ToTildeRelative(job.WorkingDir)
			// Back off when this host's source sync has been timing out: a
			// wedged working-dir mount makes every rsync hang until SIGKILL,
			// so retrying each tick just piles up unkillable rsyncs. Skip the
			// attempt until the streak's backoff elapses.
			if remaining := sourceSyncBackoffRemaining(database, job.Host, time.Now()); remaining > 0 {
				reason := fmt.Sprintf("source sync backing off (%s unresponsive), retry in %s", job.Host, remaining.Round(time.Second))
				sourceSyncDeferredDirs[remoteDir] = reason
				recordDeferred(job.ID, reason, nil)
				continue
			}
			if err := sourceSyncFailedDirs[remoteDir]; err != nil {
				recordFailure(job.ID, "source sync failed", err)
				continue
			}
			if reason := sourceSyncDeferredDirs[remoteDir]; reason != "" {
				recordDeferred(job.ID, reason, fmt.Errorf("%s", reason))
				continue
			}
			if !syncedDirs[remoteDir] {
				sourceSHA256 := ""
				if hash, hashErr := srcsync.ComputeSourceSHA256(context.Background(), database, localDir, job.ID); hashErr != nil {
					syncLog.Debug("source fingerprint unavailable", "job_id", job.ID, "working_dir", job.WorkingDir, "host", job.Host, "error", hashErr)
				} else {
					sourceSHA256 = hash
				}
				leaseScope := sourceSyncLeaseScope(job.Host, remoteDir)
				leaseOwner := sourceSyncLeaseOwner()
				acquired, leaseErr := db.AcquireAutoLease(context.Background(), database, leaseScope, leaseOwner, sourceSyncLeaseTTLFor(sourceTimeout))
				if leaseErr != nil {
					recordFailure(job.ID, "source sync lease failed", leaseErr)
					continue
				}
				if !acquired {
					reason := "source sync already in flight"
					sourceSyncDeferredDirs[remoteDir] = reason
					recordDeferred(job.ID, reason, nil)
					oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
						oplog.WithDetailf("%s: %s", reason, remoteDir),
					)
					continue
				}
				leaseReleased := false
				releaseLease := func() {
					if leaseReleased {
						return
					}
					leaseReleased = true
					_ = db.ReleaseAutoLease(database, leaseScope, leaseOwner)
				}
				if err := srcsync.SyncSourcesToHostWithTimeout(context.Background(), database, job.Host, localDir, remoteDir, job.Inputs, sourceTimeout, beforeSourceWrite, job.ID); err != nil {
					releaseLease()
					if ssh.IsConnectionError(err.Error()) {
						// Host is offline — bail out silently, but
						// record a deferred event so the TUI sees a
						// fresh "waiting on host" reason instead of
						// the last hard failure.
						recordDeferred(job.ID, "source sync deferred (host unreachable)", err)
						return ensured, contacted, nil
					}
					syncLog.Debug("skipping job, source sync failed", "job_id", job.ID, "working_dir", job.WorkingDir, "host", job.Host, "error", err)
					oplog.LogJob(oplog.OpJobStartFailed, job.ID, job.Host,
						oplog.WithDetail("source sync failed"),
						oplog.WithError(err),
					)
					sourceSyncFailedDirs[remoteDir] = err
					recordFailure(job.ID, "source sync failed", err)
					if errors.Is(err, srcsync.ErrSourceSyncTimeout) {
						// Wedge signal: rsync was SIGKILL'd on an
						// unresponsive dir. Extend the host's streak so
						// backoff and (past threshold) auto-cordon kick in.
						recordSourceSyncTimeout(database, job.Host)
					}
					continue
				}
				if err := srcsync.WriteRemoteSourceMarker(job.Host, remoteDir, sourceSHA256, timeout); err != nil {
					releaseLease()
					if ssh.IsConnectionError(err.Error()) {
						return ensured, contacted, nil
					}
					syncLog.Debug("source marker write failed", "job_id", job.ID, "working_dir", job.WorkingDir, "host", job.Host, "error", err)
				} else {
					releaseLease()
				}
				syncedDirs[remoteDir] = true
				sourceSHAByDir[remoteDir] = sourceSHA256
				// Recovery: a clean sync after a timeout streak resets the
				// streak and lifts any wedge auto-cordon. Only emit the ok
				// event when recovering so healthy syncs don't bloat the log.
				if cnt, _, streakErr := db.HostSourceSyncTimeoutStreak(database, job.Host); streakErr == nil && cnt > 0 {
					recordSourceSyncOK(database, job.Host, syncLog)
				}
			}
		}

		// A later source sync can rewrite a sibling root used by an earlier
		// job. Materialize canonical inputs only after every source write.
		if job.Backend == db.BackendSlurm {
			slurmReady = append(slurmReady, job)
			continue
		}

		sourceSHA256 := ""
		if usePinnedClosure {
			sourceSHA256 = pinnedManifest.SHA256
		} else if job.WorkingDir != "" {
			sourceSHA256 = sourceSHAByDir[workdir.ToTildeRelative(job.WorkingDir)]
		}
		if stateErr != nil {
			// The state fetch itself failed. Report the real error: a
			// nil-state protocol message would name a remedy (`weft queue
			// update`) that cannot fix a publish-side or transport failure
			// (wb164).
			recordDeferred(job.ID, "queue runner state unavailable", stateErr)
			continue
		}
		if protocolErr := queueProtocolCompatibilityError(host, state, opsqueue.RequiredQueueProtocolVersion(job.RequestedGPUCapacityGB())); protocolErr != nil {
			recordDeferred(job.ID, protocolErr.Error(), nil)
			continue
		}
		// Stamp the per-job source marker. The runner reads this file (not
		// the rolling .weft-source.sha256) so peer-job syncs to the same
		// working dir won't invalidate this job's preflight provenance
		// check. Best-effort: a write failure here only loses the per-job
		// marker; the runner falls back to the rolling marker, which keeps
		// the legacy behaviour. Skipped in R2-isolated mode (the runner
		// reads from a per-job dir extracted from R2, not the shared dir).
		if !useR2Source && job.WorkingDir != "" && sourceSHA256 != "" {
			remoteDir := workdir.ToTildeRelative(job.WorkingDir)
			if err := srcsync.WriteRemoteSourceMarkerForJob(job.Host, remoteDir, job.ID, sourceSHA256, timeout); err != nil {
				if ssh.IsConnectionError(err.Error()) {
					return ensured, contacted, nil
				}
				syncLog.Debug("per-job source marker write failed", "job_id", job.ID, "working_dir", job.WorkingDir, "host", job.Host, "error", err)
			}
		}
		if err := appendJobToQueueWithSourceManifest(database, job, timeout, sourceSHA256, sourceR2Key, nil, state, getR2Client); err != nil {
			if errors.Is(err, ErrPinnedHostDispatchHeld) {
				continue
			}
			if ssh.IsConnectionError(err.Error()) {
				recordDeferred(job.ID, "queue append deferred (host unreachable)", err)
				return ensured, contacted, nil
			}
			recordFailure(job.ID, "queue append failed", err)
			continue
		}
		contacted = true
		if err := db.ClearPendingAndUpdateStatus(database, job.ID, db.StatusQueued); err != nil {
			if errors.Is(err, db.ErrAttemptAlreadyTerminal) {
				recordSettledDuringDispatch(job.ID, err)
				continue
			}
			return ensured, contacted, err
		}
		if err := db.SetQueuedAtNow(database, job.ID); err != nil {
			return ensured, contacted, err
		}
		recordDispatchOK(job.ID)
		ensured++
	}
	if backend == db.BackendSlurm {
		stageJobs := allQueued[:0]
		clear(seenStage)
		for _, batch := range [][]*db.Job{slurmReady, syncedJobs} {
			for _, job := range batch {
				if job == nil || backingOff[job.ID] || seenStage[job.ID] {
					continue
				}
				seenStage[job.ID] = true
				stageJobs = append(stageJobs, job)
			}
		}
		if len(stageJobs) > 0 {
			stageFailures = stageArtifactNeedsForHost(database, host, backend, stageJobs, timeout, getR2Client, sourceWrites)
			recordStageFailures(stageFailures)
		}
	}
	for _, job := range slurmReady {
		if len(holdPinnedDispatchJobs(ctx, database, host, []*db.Job{job}, syncLog)) == 0 {
			continue
		}
		if _, blocked := stageFailures[job.ID]; blocked {
			continue
		}
		outcome, err := requestJobStatus(database, job, db.StatusQueued, ExecuteOptions{Timeout: timeout})
		if err != nil {
			if errors.Is(err, db.ErrAttemptAlreadyTerminal) {
				recordSettledDuringDispatch(job.ID, err)
				_ = db.ClearPendingStatus(database, job.ID)
				continue
			}
			recordFailure(job.ID, "slurm submission failed", err)
			continue
		}
		if !outcome.hostAvailable {
			return ensured, contacted, nil
		}
		contacted = true
		if outcome.resolved {
			if err := db.ClearPendingAndUpdateStatus(database, job.ID, db.StatusQueued); err != nil {
				if errors.Is(err, db.ErrAttemptAlreadyTerminal) {
					recordSettledDuringDispatch(job.ID, err)
					continue
				}
				return ensured, contacted, err
			}
			if err := db.SetQueuedAtNow(database, job.ID); err != nil {
				return ensured, contacted, err
			}
			recordDispatchOK(job.ID)
			ensured++
		}
	}
	// Past the wedge threshold this auto-cordons the host and unplaces its
	// queued inventory jobs so the autopilot re-places them on a healthy host.
	// Runs each pass that reached here (i.e. the host had queued work): cheap,
	// idempotent, and a no-op below threshold or once the host is auto-cordoned
	// and drained. Unconditional so a host already over threshold but currently
	// in backoff (no fresh attempt this pass) is still cordoned and re-placed.
	maybeHandleSourceSyncWedge(database, host, syncLog)
	if len(failures) > 0 {
		return ensured, contacted, fmt.Errorf("%s", strings.Join(failures, "; "))
	}
	return ensured, contacted, nil
}

func defaultR2Client() (*r2.Client, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, fmt.Errorf("load config for R2: %w", err)
	}
	resolved, err := cfg.R2Settings().Resolved()
	if err != nil {
		return nil, fmt.Errorf("resolve R2 credentials: %w", err)
	}
	return r2.New(r2.Config{
		AccountID:       resolved.AccountID,
		AccessKeyID:     resolved.AccessKeyID,
		SecretAccessKey: resolved.SecretAccessKey,
		Bucket:          resolved.Bucket,
	})
}

// truncateDispatchDetail caps a dispatch failure detail at a length suitable
// for storage and TUI display. rsync errors can be multi-line and very long;
// the first line is usually the actionable summary.
// findExistingScpToRemote returns the PIDs of running scp processes
// whose command line targets the given `<host>:<remotePath>`. Used as a
// belt-and-suspenders before spawning a new staging scp: the per-(host,
// artifact) DB lease catches the same-binary case, but a peer process
// running an older code version can bypass it. Match is intentionally
// narrow (host AND full remote path) to avoid false positives against
// unrelated scp's.
//
// pgrep's command-line match is portable across macOS and Linux. If
// pgrep is unavailable or fails, returns empty — the function falls
// open rather than blocking the staging path.
func findExistingScpToRemote(remoteHost, remotePath string) []int {
	if remoteHost == "" || remotePath == "" {
		return nil
	}
	needle := fmt.Sprintf("scp .*%s:%s", regexp.QuoteMeta(remoteHost), regexp.QuoteMeta(remotePath))
	out, err := exec.Command("pgrep", "-f", needle).Output()
	if err != nil {
		// pgrep returns non-zero when no matches found; that's the
		// happy path. Anything else (binary missing, permission) we
		// treat as "no opinion" and let the caller proceed.
		return nil
	}
	self := os.Getpid()
	var pids []int
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		pid, perr := strconv.Atoi(line)
		if perr != nil {
			continue
		}
		// Don't report our own scp's-in-flight (none of which should
		// match the path of a not-yet-spawned scp anyway, but cheap
		// to filter).
		if pid == self {
			continue
		}
		pids = append(pids, pid)
	}
	return pids
}

func truncateDispatchDetail(s string) string {
	if i := strings.IndexByte(s, '\n'); i >= 0 {
		s = s[:i]
	}
	return util.Truncate(strings.TrimSpace(s), 240)
}

// excludeJobsByID returns jobs with any job whose ID is in exclude removed,
// preserving order. Used to drop dispatch-backoff-deferred jobs from the
// lists ensureQueuedJobsOnRemote otherwise attempts unconditionally.
func excludeJobsByID(jobs []*db.Job, exclude map[int64]bool) []*db.Job {
	if len(exclude) == 0 {
		return jobs
	}
	kept := make([]*db.Job, 0, len(jobs))
	for _, job := range jobs {
		if job != nil && exclude[job.ID] {
			continue
		}
		kept = append(kept, job)
	}
	return kept
}

// shortSHA returns the first 8 hex characters of a SHA, or the full string if
// shorter. Used in human-readable dispatch-failure reasons where the full
// 64-character hash would dominate the message.
func shortSHA(s string) string {
	if len(s) > 8 {
		return s[:8]
	}
	return s
}

// extractExpectedSHA parses the "expected=<hex>" token out of a
// source_provenance_mismatch dispatch detail. Returns "" when the token is
// absent (older formats or truncated details).
func extractExpectedSHA(detail string) string {
	const prefix = "expected="
	i := strings.Index(detail, prefix)
	if i < 0 {
		return ""
	}
	rest := detail[i+len(prefix):]
	end := strings.IndexAny(rest, ", ")
	if end < 0 {
		return strings.TrimSpace(rest)
	}
	return strings.TrimSpace(rest[:end])
}

func cloudDepsReady(database *sql.DB, job *db.Job) (bool, string, error) {
	if job == nil {
		return true, "", nil
	}
	// See note in materializeCloudNeeds: refresh metadata to avoid acting on
	// a stale read that predates the submitter's metadata write.
	if fresh, err := db.GetJobByID(database, job.ID); err == nil && fresh != nil {
		job.Metadata = fresh.Metadata
	}
	if job.Metadata == nil || job.Metadata.Dependencies == nil {
		return true, "", nil
	}
	for _, dep := range job.Metadata.Dependencies.CloudAfter {
		if dep.JobID <= 0 {
			continue
		}
		upstream, err := db.GetJobByID(database, dep.JobID)
		if err != nil {
			return false, "", fmt.Errorf("lookup cloud dependency job %s: %w", ids.FormatJobID(dep.JobID), err)
		}
		if upstream == nil {
			return false, fmt.Sprintf("dependency job %s not found", ids.FormatJobID(dep.JobID)), nil
		}
		if !db.IsTerminalStatus(upstream.Status) {
			return false, fmt.Sprintf("dependency job %s not complete (%s)", ids.FormatJobID(dep.JobID), upstream.Status), nil
		}
		if !dep.AllowFailure && upstream.Status != db.StatusCompleted {
			return false, fmt.Sprintf("dependency job %s did not succeed (%s)", ids.FormatJobID(dep.JobID), upstream.Status), nil
		}
	}
	return true, "", nil
}

type pendingNeed struct {
	spec        string
	path        string
	producerID  int64
	version     int64
	markerName  string
	remotePath  string
	contentType string
	// preResolvedR2Key is set for named-asset needs whose R2 key is known at
	// parse time (assets/<content_hash>). When set, stageMissingNeeds skips
	// producer publication resolution and uses this key directly.
	preResolvedR2Key string
	// Replacement keys are exact-attempt keys, resolved through the same
	// authoritative publication gate as portable needs before any marker reuse.
	publishedR2Key string
	publisherStamp string
}

func (n pendingNeed) isReplacement() bool {
	return n.producerID != 0 && n.producerID != n.version
}

func (n pendingNeed) publicationStamp(key string) string {
	// The exact key includes the physical attempt. Bind the destination too:
	// a version marker in the host-wide log directory is not a tree-wide cache.
	identity, _ := json.Marshal([]any{n.producerID, n.version, n.path, n.remotePath, key})
	return fmt.Sprintf("weft-publisher-v1:%x:%x", sha256.Sum256([]byte(n.remotePath)), sha256.Sum256(identity))
}

type needStateKey struct {
	markerName string
	remotePath string
}

func (n pendingNeed) stateKey() needStateKey {
	return needStateKey{markerName: n.markerName, remotePath: n.remotePath}
}

// collectPendingNeeds parses --needs without SSH or R2 I/O. Portable runtimes
// require published inventory-producer objects. Only non-replacement shared-tree
// consumers can use the original co-located producer runner's satisfied marker.
func collectPendingNeeds(database *sql.DB, job *db.Job, portableRuntime bool) ([]pendingNeed, error) {
	if job == nil || len(job.Needs) == 0 || strings.TrimSpace(job.Host) == "" {
		return nil, nil
	}
	remoteBase := workdir.ToTildeRelative(job.WorkingDir)
	if remoteBase == "" {
		remoteBase = job.WorkingDir
	}
	var pending []pendingNeed
	for _, spec := range job.Needs {
		need, ok, err := resolveNamedAssetNeed(database, spec)
		if err != nil {
			return nil, err
		}
		if ok {
			pending = append(pending, pendingNeed{
				spec:             need.Spec,
				path:             need.Path,
				markerName:       filepath.Base(artifacts.NamedAssetSatisfiedFile("", nameOfAssetNeed(need.Spec))),
				remotePath:       strings.TrimSuffix(remoteBase, "/") + "/" + strings.TrimPrefix(need.Path, "/"),
				contentType:      need.ContentType,
				preResolvedR2Key: need.R2Key,
			})
			continue
		}
		parsed, err := artifactspec.ParseNeedsSpec(spec)
		if err != nil {
			return nil, fmt.Errorf("parse --needs %q: %w", spec, err)
		}
		// The queue-append path is a timeout-bounded dispatch step with no
		// owning request context; Background preserves that boundary instead
		// of inventing a lifecycle around it.
		producer, err := db.ResolveArtifactProducer(context.Background(), database, parsed.Path, parsed.Version)
		if err != nil {
			return nil, fmt.Errorf("lookup producer job %s for %q: %w", ids.FormatJobID(parsed.Version), spec, err)
		}
		if producer == nil {
			return nil, fmt.Errorf("producer job %s for %q not found", ids.FormatJobID(parsed.Version), spec)
		}
		// Per-job runtimes cannot consume another working tree's marker.
		if producer.HasInventoryHost() && !portableRuntime && producer.ID == parsed.Version {
			continue
		}
		pending = append(pending, pendingNeed{
			spec:       spec,
			path:       parsed.Path,
			producerID: producer.ID,
			version:    parsed.Version,
			markerName: fmt.Sprintf("artifact-%d-%s.satisfied", parsed.Version, url.PathEscape(parsed.Path)),
			remotePath: strings.TrimSuffix(remoteBase, "/") + "/" + strings.TrimPrefix(parsed.Path, "/"),
		})
	}
	return pending, nil
}

// jobRunsSourceIsolated identifies materialized delivery known before source
// sync: R2-pull hosts and submitted source pins. Slurm uses the shared tree.
// Legacy R2 escalation is selected during sync, so its earlier canonical
// pre-staging remains unchanged; dispatch resolves its explicit source key.
func jobRunsSourceIsolated(job *db.Job) bool {
	if job == nil || job.UsesSlurm() {
		return false
	}
	return hostUsesR2Queue(job.Host) ||
		job.Metadata != nil && job.Metadata.Source != nil && job.Metadata.Source.Pin != nil
}

// parseAssetNeedSpec returns (name, true) if spec matches "asset:NAME".
func parseAssetNeedSpec(spec string) (string, bool) {
	const prefix = "asset:"
	if !strings.HasPrefix(spec, prefix) {
		return "", false
	}
	return spec[len(prefix):], true
}

func nameOfAssetNeed(spec string) string {
	name, _ := parseAssetNeedSpec(spec)
	return name
}

func resolveNamedAssetNeed(database *sql.DB, spec string) (opsqueue.ArtifactNeed, bool, error) {
	name, ok := parseAssetNeedSpec(spec)
	if !ok {
		return opsqueue.ArtifactNeed{}, false, nil
	}
	asset, err := db.GetNamedAssetByName(context.Background(), database, name)
	if err != nil {
		return opsqueue.ArtifactNeed{}, true, fmt.Errorf("resolve --needs %q: %w", spec, err)
	}
	return opsqueue.ArtifactNeed{
		Spec:        spec,
		Path:        asset.TargetPath,
		R2Key:       r2keys.NamedAsset(asset.ContentHash),
		ContentType: asset.ContentType,
	}, true, nil
}

// resolveR2QueueNeeds resolves every need before publishing a queue entry
// that executes from a source-isolated runtime: an R2-pull transport host, a
// submit-time-pinned source closure, or a legacy R2-isolated tarball.
// Named assets carry their immutable key in the DB. Producer artifacts are
// admitted only from the authoritative completed attempt's publication state;
// object presence alone is not enough evidence because an older attempt may
// have left bytes under the same logical job.
func resolveR2QueueNeeds(database *sql.DB, job *db.Job, getR2Client func() (*r2.Client, error)) ([]opsqueue.ArtifactNeed, error) {
	pending, err := collectPendingNeeds(database, job, true)
	if err != nil {
		return nil, err
	}
	var needs []opsqueue.ArtifactNeed
	for _, n := range pending {
		if n.preResolvedR2Key == "" {
			resolved, err := resolvePublishedProducerNeed(database, n, getR2Client)
			if err != nil {
				return nil, fmt.Errorf("resolve --needs %q: %w", n.spec, err)
			}
			needs = append(needs, resolved...)
			continue
		}
		needs = append(needs, opsqueue.ArtifactNeed{
			Spec: n.spec, Path: n.path, R2Key: n.preResolvedR2Key, ContentType: n.contentType,
		})
	}
	return needs, nil
}

func resolvePublishedProducerNeed(database *sql.DB, need pendingNeed, getR2Client func() (*r2.Client, error)) ([]opsqueue.ArtifactNeed, error) {
	parsed, err := artifactspec.ParseNeedsSpec(need.spec)
	if err != nil {
		return nil, err
	}
	// The queue-append path is a timeout-bounded dispatch step with no owning
	// request context; Background preserves that boundary instead of inventing
	// a lifecycle around it.
	producer, err := db.ResolveArtifactProducer(context.Background(), database, parsed.Path, parsed.Version)
	if err != nil {
		return nil, fmt.Errorf("lookup producer job %s: %w", ids.FormatJobID(need.producerID), err)
	}
	if producer == nil {
		return nil, fmt.Errorf("producer job %s not found", ids.FormatJobID(need.producerID))
	}
	if producer.Status != db.StatusCompleted {
		if db.IsTerminalStatus(producer.Status) {
			return nil, fmt.Errorf(
				"producer job %s publication failed: authoritative attempt ended %s",
				ids.FormatJobID(producer.ID), producer.Status,
			)
		}
		return nil, fmt.Errorf(
			"producer job %s publication pending: authoritative attempt is not complete (%s)",
			ids.FormatJobID(producer.ID), producer.Status,
		)
	}
	if producer.LatestRunID == nil || *producer.LatestRunID <= 0 {
		return nil, fmt.Errorf(
			"producer job %s publication unavailable: completed job has no authoritative attempt",
			ids.FormatJobID(producer.ID),
		)
	}
	runID := *producer.LatestRunID
	publication, err := db.GetAttemptPublicationState(database, runID)
	if err != nil {
		return nil, fmt.Errorf("read producer job %s attempt %d publication: %w", ids.FormatJobID(producer.ID), runID, err)
	}
	// A stored pending/absent row may predate the terminal transition.
	// Refresh only from the authoritative exact-attempt report.
	if !publicationTerminallyDecidesNeed(publication, producer.ID, runID, need.path) {
		if refreshed := refreshAttemptPublicationState(database, getR2Client, producer.ID, runID); refreshed != nil {
			publication = refreshed
		}
	}
	if publication == nil || publication.Sequence <= 0 || publication.AttemptID != runID || publication.JobID != producer.ID {
		return nil, fmt.Errorf(
			"producer job %s attempt %d publication unavailable: no attempt-scoped evidence",
			ids.FormatJobID(producer.ID), runID,
		)
	}
	if publication.ExecutionState != db.PublicationExecutionComplete {
		return nil, fmt.Errorf(
			"producer job %s attempt %d publication unavailable: execution state is %s",
			ids.FormatJobID(producer.ID), runID, publication.ExecutionState,
		)
	}

	matched, err := r2resolve.PublicationArtifact(publication, need.path)
	if err != nil {
		return nil, fmt.Errorf("producer job %s attempt %d: %w", ids.FormatJobID(producer.ID), runID, err)
	}
	if matched != nil {
		switch matched.State {
		case db.PublicationStatePending:
			return nil, fmt.Errorf("producer job %s attempt %d artifact %q publication pending", ids.FormatJobID(producer.ID), runID, need.path)
		case db.PublicationStateFailed:
			return nil, fmt.Errorf("producer job %s attempt %d artifact %q publication failed: %s", ids.FormatJobID(producer.ID), runID, need.path, matched.Detail)
		case db.PublicationStateAbsent:
			return nil, fmt.Errorf("producer job %s attempt %d artifact %q was declared optional and not produced", ids.FormatJobID(producer.ID), runID, need.path)
		case db.PublicationStateReady:
			key := strings.TrimSpace(matched.PayloadKey)
			if key != "" && !publishedKeyBelongsToAttempt(key, producer.ID, runID) {
				return nil, fmt.Errorf(
					"producer job %s attempt %d artifact %q publication has mismatched payload key %q",
					ids.FormatJobID(producer.ID), runID, need.path, key,
				)
			}
			return resolveReadyProducerNeeds(getR2Client, producer.ID, runID, need, key)
		default:
			return nil, fmt.Errorf("producer job %s attempt %d artifact %q publication unavailable", ids.FormatJobID(producer.ID), runID, need.path)
		}
	}

	switch publication.DrainState {
	case db.PublicationStatePending:
		return nil, fmt.Errorf("producer job %s attempt %d artifact publication pending", ids.FormatJobID(producer.ID), runID)
	case db.PublicationStateFailed:
		return nil, fmt.Errorf("producer job %s attempt %d artifact publication failed: %s", ids.FormatJobID(producer.ID), runID, publication.Detail)
	case db.PublicationStateReady:
		return resolveReadyProducerNeeds(getR2Client, producer.ID, runID, need, "")
	default:
		reason := strings.TrimSpace(publication.UnknownReason)
		if reason == "" {
			reason = "no ready publication report was observed"
		}
		return nil, fmt.Errorf(
			"producer job %s attempt %d publication unavailable: %s",
			ids.FormatJobID(producer.ID), runID, reason,
		)
	}
}

// producerR2ProbeTimeout bounds the R2 evidence probes made while resolving
// a producer need: the exact-attempt publication report fetch and the
// ready-artifact object-existence probe. It mirrors the r2resolve
// object-existence policy (objectExistsTimeout).
const producerR2ProbeTimeout = 20 * time.Second

// getAttemptPublicationReport reads the exact-attempt publication report
// from R2. Tests stub it; the default hits the live object store.
var getAttemptPublicationReport = func(ctx context.Context, client *r2.Client, key string) ([]byte, error) {
	return client.GetObject(ctx, key)
}

// publicationTerminallyDecidesNeed reports whether the stored publication
// row settles the wanted artifact as ready or failed. Pending, unknown,
// fenced-out, and absent rows do not: they may predate the producer's
// terminal transition, so the authoritative attempt report gets a chance
// to settle them first.
func publicationTerminallyDecidesNeed(publication *db.AttemptPublicationState, jobID, runID int64, artifactPath string) bool {
	if publication == nil || publication.AttemptID != runID || publication.JobID != jobID {
		return false
	}
	if publication.ExecutionState != db.PublicationExecutionComplete {
		return false
	}
	artifact, err := r2resolve.PublicationArtifact(publication, artifactPath)
	if err != nil {
		return true // Conflicting evidence must not be replaced by an arbitrary report.
	}
	if artifact != nil {
		return artifact.State == db.PublicationStateReady || artifact.State == db.PublicationStateFailed || artifact.State == db.PublicationStateAbsent
	}
	return publication.DrainState == db.PublicationStateReady ||
		publication.DrainState == db.PublicationStateFailed
}

// refreshAttemptPublicationState fetches the authoritative attempt
// publication report for the exact producer attempt, ingests it through
// the DB helpers (mirroring cloudneeds.latestPublicationState), and
// returns the resulting stored row. It returns nil when no usable report
// is available; the caller then decides from the row it already had.
func refreshAttemptPublicationState(database *sql.DB, getR2Client func() (*r2.Client, error), jobID, runID int64) *db.AttemptPublicationState {
	client, err := getR2Client()
	if err != nil || client == nil || !client.IsConfigured() {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), producerR2ProbeTimeout)
	defer cancel()
	data, err := getAttemptPublicationReport(ctx, client, r2keys.JobAttemptPublicationReport(jobID, runID))
	if err != nil || len(data) == 0 {
		return nil
	}
	if _, err := db.IngestAttemptPublicationReport(database, data, jobID, runID); err != nil {
		return nil
	}
	refreshed, err := db.GetAttemptPublicationState(database, runID)
	if err != nil {
		return nil
	}
	return refreshed
}

func resolveReadyProducerNeeds(getR2Client func() (*r2.Client, error), jobID, runID int64, need pendingNeed, payloadKey string) ([]opsqueue.ArtifactNeed, error) {
	client, err := getR2Client()
	if err != nil {
		return nil, err
	}
	if client == nil || !client.IsConfigured() {
		return nil, errors.New("R2 is not configured")
	}
	probeCtx, cancel := context.WithTimeout(context.Background(), producerR2ProbeTimeout)
	defer cancel()
	needs, err := r2resolve.ResolvePublishedNeed(probeCtx, client, jobID, runID, need.spec, need.path, payloadKey)
	if errors.Is(err, r2resolve.ErrArtifactMissing) {
		return nil, fmt.Errorf(
			"producer job %s attempt %d reported artifact %q ready, but its exact-attempt file or directory is unavailable: %w",
			ids.FormatJobID(jobID), runID, need.path, err,
		)
	}
	return needs, err
}

func cleanPublishedArtifactPath(value string) string {
	normalized := strings.TrimPrefix(strings.TrimSpace(strings.ReplaceAll(value, `\`, "/")), "/")
	cleaned := path.Clean(normalized)
	return strings.TrimPrefix(cleaned, "./")
}

func publishedKeyBelongsToAttempt(key string, jobID, runID int64) bool {
	return strings.HasPrefix(key, r2keys.JobAttemptOutputsPrefix(jobID, runID)) ||
		strings.HasPrefix(key, r2keys.JobAttemptArtifactFilesPrefix(jobID, runID))
}

func hasNamedAssetNeed(specs []string) bool {
	for _, spec := range specs {
		if _, ok := parseAssetNeedSpec(spec); ok {
			return true
		}
	}
	return false
}

// stageArtifactNeedsForHost ensures rental-produced --needs artifacts for
// every queued job on the host are present on the host: bytes are scp'd into
// the working dir and a satisfied marker is written under ~/.cache/weft/logs/
// so the queue runner's CheckDependencies passes. Non-replacement on-prem
// producer needs are skipped (their own runner writes the completion marker).
// Replacement publishers use this path regardless of producer host kind.
// Non-Slurm pinned closures and R2-pull jobs use agent-side structured needs
// instead; a canonical-directory probe cannot gate their runtime materialization.
// Slurm uses the canonical working directory even when its source is pinned.
// The backend is selected by the dispatch path, independently of stored job rows.
// Ordinary needs retain marker-first reuse; replacements require an exact
// publication stamp and positively observed matching destination bytes.
//
// All jobs' marker/file presence is probed in a single SSH round-trip,
// regardless of how many jobs or specs there are; the per-job staging loop
// then reuses that state map. Each job's failures are reported via failed,
// without aborting the rest of the pass.
func stageArtifactNeedsForHost(database *sql.DB, host, backend string, jobs []*db.Job, timeout time.Duration, getR2Client func() (*r2.Client, error), sourceWrites map[string]bool) (failed map[int64]error) {
	failed = make(map[int64]error)
	if strings.TrimSpace(host) == "" || len(jobs) == 0 {
		return
	}

	pendingByJob := make(map[int64][]pendingNeed)
	var allPending []pendingNeed
	for _, job := range jobs {
		if backend != db.BackendSlurm && jobRunsSourceIsolated(job) {
			continue
		}
		pending, err := collectPendingNeeds(database, job, false)
		if err != nil {
			failed[job.ID] = err
			continue
		}
		if len(pending) == 0 {
			continue
		}
		// A version marker alone cannot attest a newly selected replacement.
		// Validate its current publication even when bytes are already staged.
		for i := range pending {
			need := &pending[i]
			if !need.isReplacement() {
				continue // Preserve legacy marker-first staging, including unfinished producers.
			}
			resolved, err := resolvePublishedProducerNeed(database, *need, getR2Client)
			if err != nil {
				failed[job.ID] = err
				break
			}
			if len(resolved) != 1 || resolved[0].Path != cleanPublishedArtifactPath(need.path) {
				failed[job.ID] = fmt.Errorf("%q: expanded directory needs require a source-isolated runtime", need.spec)
				break
			}
			need.publishedR2Key = resolved[0].R2Key
			need.publisherStamp = need.publicationStamp(need.publishedR2Key)
		}
		if failed[job.ID] != nil {
			continue
		}
		pendingByJob[job.ID] = pending
		allPending = append(allPending, pending...)
	}
	if len(allPending) == 0 {
		return
	}

	state, err := probeRemoteNeedsStateFunc(host, allPending, timeout)
	if err != nil {
		err = fmt.Errorf("probe remote needs state: %w", err)
		for jobID := range pendingByJob {
			failed[jobID] = err
		}
		return
	}
	if len(sourceWrites) > 0 {
		if state == nil {
			state = make(map[needStateKey]remoteNeedState, len(allPending))
		}
		for _, need := range allPending {
			for remotePath := path.Clean(need.remotePath); ; remotePath = path.Dir(remotePath) {
				if sourceWrites[remotePath] {
					state[need.stateKey()] = remoteNeedState{fileSize: -1, stagingSize: -1}
					break
				}
				if parent := path.Dir(remotePath); parent == remotePath || remotePath == "." {
					break
				}
			}
		}
	}

	for _, job := range jobs {
		pending := pendingByJob[job.ID]
		if len(pending) == 0 {
			continue
		}
		var todo []pendingNeed
		for _, n := range pending {
			ent, observed := state[n.stateKey()]
			ready := observed && ent.markerExists && ent.fileSize >= 0
			if n.isReplacement() {
				ready = ready && ent.publisherStamp == n.publisherStamp
			}
			if !ready && !(ent.materialized && (!n.isReplacement() || ent.publisherStamp == n.publisherStamp)) {
				todo = append(todo, n)
			}
		}
		if len(todo) == 0 {
			continue
		}
		if err := stageMissingNeeds(database, job, todo, state, timeout, getR2Client); err != nil {
			failed[job.ID] = err
		}
	}
	return
}

// needsStageLeaseTTL is the time the per-(host, artifact) DB lease is
// held during a staging transfer. Long enough that a 1 GB artifact at
// ~1 MB/s still fits, short enough that a wedged caller doesn't hold
// the lock forever.
const needsStageLeaseTTL = 15 * time.Minute

var errArtifactNeedsInFlight = errors.New("artifact staging in flight")

func needsStageLeaseScope(host, markerName string) string {
	return fmt.Sprintf("needs-stage:%s:%s", host, markerName)
}

func sourceSyncLeaseScope(host, remoteDir string) string {
	return fmt.Sprintf("source-sync:%s:%s", host, url.PathEscape(remoteDir))
}

func sourceSyncLeaseTTLFor(sourceTimeout time.Duration) time.Duration {
	leaseTTL := sourceSyncLeaseTTL
	if sourceTimeout > 0 && sourceTimeout+time.Minute > leaseTTL {
		leaseTTL = sourceTimeout + time.Minute
	}
	return leaseTTL
}

func sourceSyncLeaseOwner() string {
	host, _ := os.Hostname()
	if host == "" {
		host = "unknown"
	}
	return fmt.Sprintf("%s:pid=%d:%d", host, os.Getpid(), time.Now().UnixNano())
}

func needsStageLeaseOwner() string {
	host, _ := os.Hostname()
	if host == "" {
		host = "unknown"
	}
	return fmt.Sprintf("%s:pid=%d", host, os.Getpid())
}

// stageMissingNeeds executes the R2-download + scp + marker-write for the
// subset of needs whose satisfied marker is not yet on the host. `state`
// covers all of the job's needs and carries the file/staging sizes the probe
// already collected, so the size-match optimization (skip transfer when the
// on-host bytes already match R2) costs no extra SSH round-trips.
//
// Per-need DB lease (`needs-stage:<host>:<markerName>`) prevents duplicate
// concurrent transfers of the same artifact into the same host staging
// destination. The TTL is generous (15m) so slower transfers do not
// accidentally double-spawn after lease expiry.
func stageMissingNeeds(database *sql.DB, job *db.Job, todo []pendingNeed, state map[needStateKey]remoteNeedState, timeout time.Duration, getR2Client func() (*r2.Client, error)) error {
	// Lazy-init the R2 client and tmp dir: only pay the cost when at
	// least one need actually transfers (lease acquired + bytes
	// missing). All-skipped passes — every need locked by a peer
	// process, or every need already on-host — should be free.
	var (
		r2Client    *r2.Client
		tmpDir      string
		tmpDirErr   error
		ensureSetup = func() error {
			if r2Client != nil && tmpDir != "" {
				return nil
			}
			if tmpDirErr != nil {
				return tmpDirErr
			}
			c, err := getR2Client()
			if err != nil {
				return err
			}
			if c == nil || !c.IsConfigured() {
				return fmt.Errorf("R2 is not configured")
			}
			d, err := os.MkdirTemp("", fmt.Sprintf("weft-needs-%d-*", job.ID))
			if err != nil {
				tmpDirErr = fmt.Errorf("create temp dir for needs staging: %w", err)
				return tmpDirErr
			}
			r2Client, tmpDir = c, d
			return nil
		}
	)
	defer func() {
		if tmpDir != "" {
			_ = os.RemoveAll(tmpDir)
		}
	}()

	deferred := false
	oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
		oplog.WithDetailf("artifact needs staging start (%d artifact%s)", len(todo), pluralize(len(todo))))
	for _, n := range todo {
		if ent := state[n.stateKey()]; ent.materialized && (!n.isReplacement() || ent.publisherStamp == n.publisherStamp) {
			continue
		}
		oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
			oplog.WithDetailf("artifact needs staging attempt: %s", n.spec))

		leaseScope := needsStageLeaseScope(job.Host, n.markerName)
		acquired, leaseErr := db.AcquireAutoLease(context.Background(), database, leaseScope, needsStageLeaseOwner(), needsStageLeaseTTL)
		if leaseErr != nil {
			return fmt.Errorf("%q: acquire staging lease: %w", n.spec, leaseErr)
		}
		if !acquired {
			deferred = true
			oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
				oplog.WithDetailf("artifact needs staging skipped (in flight): %s", n.spec))
			_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind: db.EventQueueDispatchDeferred,
				JobID:     job.ID,
				Detail:    truncateDispatchDetail("artifact staging in flight: " + n.spec),
			})
			continue
		}
		needLeaseReleased := false
		releaseLease := func() {
			if needLeaseReleased {
				return
			}
			needLeaseReleased = true
			_ = db.ReleaseAutoLease(database, leaseScope, needsStageLeaseOwner())
		}
		// Defer-and-loop: release on every exit path through the
		// per-need iteration. Inline error returns also release.

		// We have the lease and at least one byte of work to consider —
		// initialize the R2 client and tmp dir on first use.
		if err := ensureSetup(); err != nil {
			releaseLease()
			return fmt.Errorf("%q: %w", n.spec, err)
		}

		var key string
		if n.publishedR2Key != "" {
			key = n.publishedR2Key
		} else if n.preResolvedR2Key != "" {
			key = n.preResolvedR2Key
		} else {
			resolved, err := resolvePublishedProducerNeed(database, n, getR2Client)
			if err != nil {
				releaseLease()
				return fmt.Errorf("%q: %w", n.spec, err)
			}
			if len(resolved) != 1 || resolved[0].Path != cleanPublishedArtifactPath(n.path) {
				releaseLease()
				return fmt.Errorf("%q: expanded directory needs require a source-isolated runtime", n.spec)
			}
			key = resolved[0].R2Key
		}
		stagingPath := n.remotePath + ".weft-staging"
		ent, observed := state[n.stateKey()]
		if !observed || n.isReplacement() {
			// Unstamped bytes (including a complete old staging sibling) cannot
			// attest this publisher/attempt, regardless of byte-count equality.
			ent = remoteNeedState{fileSize: -1, stagingSize: -1}
		}
		if n.isReplacement() {
			n.publisherStamp = n.publicationStamp(key)
		}

		// Preserve the legacy size optimization for non-replacements. It is
		// not publication provenance and must never certify a replacement.
		// The two skip cases (already in place,
		// or staging-file complete) avoid a 500MB re-transfer when a prior
		// sync left bytes on disk.
		mvStaging := false
		needsTransfer := true
		payloadSHA256 := ""
		if ent.fileSize >= 0 || ent.stagingSize >= 0 {
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			expected, err := r2Client.ObjectSize(ctx, key)
			cancel()
			if err != nil {
				releaseLease()
				return fmt.Errorf("get expected size for %q: %w", n.spec, err)
			}
			switch {
			case ent.fileSize == expected:
				needsTransfer = false
			case ent.stagingSize == expected:
				needsTransfer = false
				mvStaging = true
			}
		}

		if needsTransfer {
			// Belt-and-suspenders: even with the lease, an out-of-tree
			// caller (an old binary running concurrently, a manual
			// `weft job sync`, etc.) can bypass our DB lock. If an
			// existing scp is already pushing this exact artifact to
			// the same remote path, skip rather than stomp; concurrent
			// scp's to one destination produce torn writes and (under
			// macOS memory pressure) get OOM-killed.
			if pids := findExistingScpToRemote(job.Host, stagingPath); len(pids) > 0 {
				releaseLease()
				_, _ = db.InsertLifecycleEventDedup(database, &db.LifecycleEvent{
					EventKind: db.EventQueueDispatchDeferred,
					JobID:     job.ID,
					Detail:    truncateDispatchDetail(fmt.Sprintf("artifact staging skipped: peer scp(s) %v already targeting %s", pids, stagingPath)),
				}, dispatchEventDedupeWindow)
				oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
					oplog.WithDetailf("artifact needs staging skipped (peer scp in flight): %s", n.spec))
				deferred = true
				continue
			}
			localPath := filepath.Join(tmpDir, filepath.FromSlash(strings.TrimPrefix(n.path, "/")))
			if n.contentType == "directory" {
				localPath += ".tar.gz"
			}
			if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
				releaseLease()
				return fmt.Errorf("prepare local staging path for %q: %w", n.spec, err)
			}
			if _, err := r2Client.DownloadObjectToFileWithIdleTimeout(context.Background(), key, localPath, 5*time.Minute); err != nil {
				releaseLease()
				return fmt.Errorf("download %s for %q: %w", key, n.spec, err)
			}
			if n.isReplacement() {
				file, err := os.Open(localPath)
				if err != nil {
					releaseLease()
					return fmt.Errorf("open downloaded %q for provenance: %w", n.spec, err)
				}
				digest := sha256.New()
				_, hashErr := io.Copy(digest, file)
				closeErr := file.Close()
				if err := errors.Join(hashErr, closeErr); err != nil {
					releaseLease()
					return fmt.Errorf("hash downloaded %q: %w", n.spec, err)
				}
				payloadSHA256 = fmt.Sprintf("%x", digest.Sum(nil))
			}
			if err := ensureRemoteParentDir(job.Host, n.remotePath, timeout); err != nil {
				releaseLease()
				return fmt.Errorf("create remote dir for %q: %w", n.spec, err)
			}
			// scp to a sibling staging path then mv into place: guards against
			// a killed scp leaving a truncated file at the final path that a
			// future probe would mistake for a complete transfer.
			if err := ssh.CopyTo(localPath, job.Host, stagingPath); err != nil {
				releaseLease()
				return fmt.Errorf("copy %q to %s:%s: %w", n.spec, job.Host, stagingPath, err)
			}
			mvStaging = true
		}
		if n.contentType == "directory" {
			if err := finalizeRemoteDirectoryNeed(job.Host, stagingPath, n.remotePath, n.markerName, timeout); err != nil {
				releaseLease()
				return fmt.Errorf("finalize %q: %w", n.spec, err)
			}
			ent.materialized = true
			state[n.stateKey()] = ent
			releaseLease()
			oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
				oplog.WithDetailf("artifact needs staging success: %s", n.spec))
			continue
		}
		if err := finalizeRemoteNeed(job.Host, mvStaging, stagingPath, n.remotePath, n.markerName, timeout, n.publisherStamp, payloadSHA256); err != nil {
			releaseLease()
			return fmt.Errorf("finalize %q: %w", n.spec, err)
		}
		ent.publisherStamp = n.publisherStamp
		ent.materialized = true
		state[n.stateKey()] = ent
		releaseLease()
		oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
			oplog.WithDetailf("artifact needs staging success: %s", n.spec))
	}
	if deferred {
		return errArtifactNeedsInFlight
	}
	oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
		oplog.WithDetailf("artifact needs staging complete (%d artifact%s)", len(todo), pluralize(len(todo))))
	return nil
}

// finalizeRemoteNeed atomically renames the staging file (if requested) and
// writes the satisfied marker in a single SSH round-trip, halving the per-need
// SSH cost on the cold-transfer path.
func finalizeRemoteNeed(host string, mvStaging bool, stagingPath, remotePath, markerName string, timeout time.Duration, publisherStamp, payloadSHA256 string) error {
	var sb strings.Builder
	if mvStaging {
		sb.WriteString(fmt.Sprintf("mv -f -- %s %s && ", shellQuote(stagingPath), shellQuote(remotePath)))
	}
	if publisherStamp != "" {
		if len(payloadSHA256) != sha256.Size*2 {
			return errors.New("replacement finalization requires a downloaded payload digest")
		}
		// Keep the exit code on line one for native/Slurm marker consumers.
		// Subsequent lines bind publication identity to installed bytes, one
		// per destination. The host/marker lease serializes updates so jobs in
		// different trees do not evict each other's provenance on every pass.
		// Hashing detects same-size source writes even from earlier failed passes.
		stampPrefix := fmt.Sprintf("weft-publisher-v1:%x:", sha256.Sum256([]byte(remotePath)))
		sb.WriteString("{ " + remoteNeedDigestShell + "; ")
		sb.WriteString(fmt.Sprintf(`fp=$(eval echo %s); digest=$(need_digest "$fp") && [ "$digest" = %s ] && mkdir -p ~/.cache/weft/logs && marker=~/.cache/weft/logs/%s && tmp="$marker.tmp.$$" && { printf '0\n'; if [ -f "$marker" ]; then sed %s "$marker"; fi; printf '%%s:%%s\n' %s "$digest"; } > "$tmp" && mv -f -- "$tmp" "$marker"; }`, shellQuote(remotePath), shellQuote(payloadSHA256), shellQuote(markerName), shellQuote("1d; /^"+stampPrefix+"/d"), shellQuote(publisherStamp)))
	} else {
		sb.WriteString(fmt.Sprintf("mkdir -p ~/.cache/weft/logs && printf '0\\n' > ~/.cache/weft/logs/%s", shellQuote(markerName)))
	}
	if _, stderr, err := ssh.RunWithTimeout(host, sb.String(), timeout); err != nil {
		return fmt.Errorf("ssh finalize %s: %s: %w", markerName, stderr, err)
	}
	return nil
}

func finalizeRemoteDirectoryNeed(host string, stagingPath, remotePath, markerName string, timeout time.Duration) error {
	cmd := fmt.Sprintf(
		"mkdir -p -- %s ~/.cache/weft/logs && tar xzf %s -C %s && rm -f -- %s && printf '0\\n' > ~/.cache/weft/logs/%s",
		shellQuote(remotePath),
		shellQuote(stagingPath),
		shellQuote(remotePath),
		shellQuote(stagingPath),
		shellQuote(markerName),
	)
	if _, stderr, err := ssh.RunWithTimeout(host, cmd, timeout); err != nil {
		return fmt.Errorf("ssh finalize directory %s: %s: %w", markerName, stderr, err)
	}
	return nil
}

// remoteNeedState combines a destination's probed state with positive
// materialization during this pass. Probed sizes are -1 when missing.
type remoteNeedState struct {
	markerExists   bool
	fileSize       int64
	stagingSize    int64
	materialized   bool
	publisherStamp string // populated only after matching identity AND destination digest
}

// Hash only replacement destinations, never ordinary marker-first needs. Use
// stdin so the output is independent of filenames (spaces, escapes, etc.).
// Unlike size/mtime, this detects an in-place same-size source overwrite even
// when rsync preserves timestamps. Failure is unknown, never positive evidence.
const remoteNeedDigestShell = `need_digest() { [ -f "$1" ] || return 1; sum=$(sha256sum < "$1" 2>/dev/null || shasum -a 256 < "$1" 2>/dev/null) || return 1; sum=${sum%% *}; [ "${#sum}" -eq 64 ] || return 1; case "$sum" in *[!0-9a-f]*) return 1;; esac; printf '%s' "$sum"; }`

// probeRemoteNeedsStateFunc is the test seam for probeRemoteNeedsState. Tests
// override it to assert call count and shape without parsing shell.
var probeRemoteNeedsStateFunc = probeRemoteNeedsState

// probeRemoteNeedsState reports each need's marker presence and the byte
// sizes of its final-path file and `.weft-staging` sibling, in one SSH
// round-trip. Each row binds its state to the requested destination by index:
//
//	<index>\t<markerName>\t<markerExists 0|1>\t<fileSize|-1>\t<stagingSize|-1>
//
// Replacement rows append a mandatory sixth column: 1 only when the exact
// publication stamp and destination digest match, 0 for absent/stale evidence.
// Unreadable digests are unknown and fail the probe, not a reason to transfer.
// Reporting sizes here preserves the ordinary size-match transfer-skip path.
func probeRemoteNeedsState(host string, needs []pendingNeed, timeout time.Duration) (map[needStateKey]remoteNeedState, error) {
	if len(needs) == 0 {
		return nil, nil
	}
	var sb strings.Builder
	sb.WriteString(`logs=~/.cache/weft/logs; statsz() { stat -f%z "$1" 2>/dev/null || stat -c%s "$1" 2>/dev/null || echo -1; }; `)
	sb.WriteString(remoteNeedDigestShell + "; ")
	for index, n := range needs {
		// eval so a leading "~/" in remotePath expands.
		sb.WriteString(fmt.Sprintf(
			`m=0; marker="$logs"/%s; [ -e "$marker" ] && m=1; fp=$(eval echo %s); fs=-1; [ -e "$fp" ] && fs=$(statsz "$fp"); sp=$(eval echo %s); ss=-1; [ -e "$sp" ] && ss=$(statsz "$sp"); `,
			shellQuote(n.markerName), shellQuote(n.remotePath), shellQuote(n.remotePath+".weft-staging"),
		))
		if n.publisherStamp != "" {
			sb.WriteString(fmt.Sprintf(`p=0; if [ "$m" = 1 ] && [ "$fs" -ge 0 ] && [ "$(head -n 1 "$marker")" = 0 ]; then stamp=$(grep %s "$marker"); case "$stamp" in %s:*) if digest=$(need_digest "$fp"); then [ "$stamp" = %s:"$digest" ] && p=1; else p=unknown; fi;; esac; fi; printf '%%d\t%%s\t%%s\t%%s\t%%s\t%%s\n' %d %s "$m" "$fs" "$ss" "$p"; `,
				shellQuote("^"+n.publisherStamp+":"), shellQuote(n.publisherStamp), shellQuote(n.publisherStamp), index, shellQuote(n.markerName)))
		} else {
			sb.WriteString(fmt.Sprintf(`printf '%%d\t%%s\t%%s\t%%s\t%%s\n' %d %s "$m" "$fs" "$ss"; `, index, shellQuote(n.markerName)))
		}
	}
	sb.WriteString(`exit 0`)
	out, _, err := ssh.RunWithTimeout(host, sb.String(), timeout)
	if err != nil {
		return nil, err
	}
	state := make(map[needStateKey]remoteNeedState, len(needs))
	observed := 0
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		if line == "" {
			continue
		}
		parts := strings.Split(line, "\t")
		if observed >= len(needs) {
			return nil, fmt.Errorf("invalid needs probe row %d", observed)
		}
		columns := 5
		if needs[observed].publisherStamp != "" {
			columns = 6
		}
		if len(parts) != columns {
			return nil, fmt.Errorf("invalid needs probe row %d", observed)
		}
		index, err := strconv.Atoi(parts[0])
		if err != nil || index != observed || parts[1] != needs[index].markerName {
			return nil, fmt.Errorf("needs probe row %d has unknown destination", observed)
		}
		if parts[2] != "0" && parts[2] != "1" {
			return nil, fmt.Errorf("needs probe row %d has unknown marker state", observed)
		}
		fileSize, fileErr := strconv.ParseInt(parts[3], 10, 64)
		stagingSize, stagingErr := strconv.ParseInt(parts[4], 10, 64)
		if fileErr != nil || stagingErr != nil || fileSize < -1 || stagingSize < -1 {
			return nil, fmt.Errorf("needs probe row %d has unknown file sizes", observed)
		}
		stamp := ""
		if columns == 6 {
			if parts[5] != "0" && parts[5] != "1" {
				return nil, fmt.Errorf("needs probe row %d has unknown publisher state", observed)
			}
			if parts[5] == "1" && parts[2] == "1" && fileSize >= 0 {
				stamp = needs[index].publisherStamp
			}
		}
		state[needs[index].stateKey()] = remoteNeedState{
			markerExists: parts[2] == "1", fileSize: fileSize, stagingSize: stagingSize, publisherStamp: stamp,
		}
		observed++
	}
	if observed != len(needs) {
		return nil, fmt.Errorf("incomplete needs probe: received %d of %d destinations", observed, len(needs))
	}
	return state, nil
}

func ensureRemoteParentDir(host, remotePath string, timeout time.Duration) error {
	remoteDir := path.Dir(remotePath)
	if remoteDir == "." || remoteDir == "/" || remoteDir == "" {
		return nil
	}
	// Keep "~" expansion by running mkdir relative to $HOME for tilde paths.
	if strings.HasPrefix(remoteDir, "~/") {
		remoteDir = strings.TrimPrefix(remoteDir, "~/")
	}
	cmd := fmt.Sprintf("mkdir -p %s", shellQuote(remoteDir))
	_, stderr, err := ssh.RunWithTimeout(host, cmd, timeout)
	if err != nil {
		return fmt.Errorf("mkdir remote path: %s: %w", stderr, err)
	}
	return nil
}

func pluralize(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

// ensureHFInputsAvailable stages a job's HF inputs onto host before dispatch.
// Inputs listed in bestEffort were inferred from the command or source rather
// than declared, so the inference can be wrong (an agent harness's
// `--model provider/model` selector has the shape of an HF repo id): a failed
// download of one is returned in skipped and does not block dispatch, the
// same opportunistic contract the cloud agent applies (wb173). Declared inputs
// stay required. Connection errors are returned for either kind, since they
// say the host is unreachable rather than that the input is unstageable.
func ensureHFInputsAvailable(database *sql.DB, host string, inputs, bestEffort []string, timeout time.Duration) (skipped []error, err error) {
	bestEffortSet := make(map[string]bool, len(bestEffort))
	for _, ref := range bestEffort {
		bestEffortSet[ref] = true
	}
	var hfInputs []dataloc.DataAsset
	var hfFileRefs []dataloc.HFFileRef
	optional := make(map[string]bool)
	for _, ref := range inputs {
		asset, ok := dataloc.ParseAssetRef(ref)
		if !ok {
			continue
		}
		if asset.Kind == dataloc.AssetHFFile {
			// Exact pinned file. A malformed ref reaching dispatch means
			// submission validation was bypassed; it must fail loudly, never
			// skip silently and never fall through to a whole-repo download.
			parsed, perr := dataloc.ParseHFFileRef(asset.ID)
			if perr != nil {
				return nil, fmt.Errorf("input %s: %w", ref, perr)
			}
			hfFileRefs = append(hfFileRefs, parsed)
			if bestEffortSet[ref] {
				optional[parsed.ID()] = true
			}
			continue
		}
		if asset.Kind != dataloc.AssetHFModel && asset.Kind != dataloc.AssetHFDataset {
			continue
		}
		if !dataloc.IsHFModelID(asset.ID) {
			slog.Warn("skipping invalid HF input", "ref", ref, "host", host)
			continue
		}
		hfInputs = append(hfInputs, asset)
		if bestEffortSet[ref] {
			optional[asset.String()] = true
		}
	}
	if len(hfInputs) == 0 && len(hfFileRefs) == 0 {
		return nil, nil
	}

	stageTimeout := hfInputStageTimeout(timeout)
	// Refresh target-host cache state first so we do not re-download assets that
	// are already present but missing from the local inventory DB.
	scanHFCacheDuringSync(database, host, stageTimeout)

	plan, err := prestage.BuildPlan(database, host, inventory.HostHFCacheDir(host), inputs)
	if err != nil {
		return nil, err
	}
	if err := prestage.Execute(database, plan, stageTimeout); err != nil {
		// A donor is only an optimization. Its failure says nothing about the
		// target host's availability, so continue to the direct-download rung
		// instead of attributing the donor error to the target and aborting the
		// entire host dispatch pass.
		slog.Warn("HF prestage transfer failed; falling back to target download",
			"host", host, "error", err)
	}
	if len(plan.Transfers) > 0 {
		scanHFCacheDuringSync(database, host, stageTimeout)
	}

	for _, asset := range hfInputs {
		entries, err := dataloc.FindAssetHosts(context.Background(), database, asset)
		if err != nil {
			return skipped, err
		}
		if slices.ContainsFunc(entries, func(e dataloc.HostDataEntry) bool {
			return e.Host == host
		}) {
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), stageTimeout)
		runID, runIDErr := dataloc.NewRemoteRunID()
		if runIDErr != nil {
			cancel()
			return skipped, fmt.Errorf("allocate remote run id for %s on %s: %w", asset, host, runIDErr)
		}
		entry, err := dataloc.DownloadAssetToHost(ctx, host, asset, "main", runID)
		cancel()
		if err != nil {
			if optional[asset.String()] && !ssh.IsConnectionError(err.Error()) {
				skipped = append(skipped, fmt.Errorf("best-effort input %s not staged: %w", asset.String(), err))
				continue
			}
			return skipped, err
		}
		entry.LastSeen = time.Now().UTC().Truncate(time.Second)
		if err := dataloc.RecordAsset(database, entry); err != nil {
			return skipped, err
		}
	}

	for _, ref := range hfFileRefs {
		asset := ref.Asset()
		// A repo-level cache row (hf:whole-repo) or a stale row proves
		// nothing here: readiness for an exact-file input is the verified
		// snapshot file for this exact revision.
		verifyCtx, verifyCancel := context.WithTimeout(context.Background(), stageTimeout)
		presence, verr := dataloc.VerifyHFFileOnHost(verifyCtx, host, ref)
		verifyCancel()
		if verr != nil && ssh.IsConnectionError(verr.Error()) {
			return skipped, fmt.Errorf("verify %s on %s: %w", asset, host, verr)
		}
		if verr == nil && presence.Present {
			// Refresh the locality row from the verified file itself.
			entry := dataloc.HostDataEntry{
				Host:      host,
				Asset:     asset,
				Path:      presence.Path,
				SizeBytes: presence.SizeBytes,
				LastSeen:  time.Now().UTC().Truncate(time.Second),
			}
			if err := dataloc.RecordAsset(database, entry); err != nil {
				return skipped, err
			}
			continue
		}

		ctx, cancel := context.WithTimeout(context.Background(), stageTimeout)
		runID, runIDErr := dataloc.NewRemoteRunID()
		if runIDErr != nil {
			cancel()
			return skipped, fmt.Errorf("allocate remote run id for %s on %s: %w", asset, host, runIDErr)
		}
		entry, err := dataloc.DownloadAssetToHost(ctx, host, asset, "", runID)
		cancel()
		if err != nil {
			if optional[ref.ID()] && !ssh.IsConnectionError(err.Error()) {
				skipped = append(skipped, fmt.Errorf("best-effort input %s not staged: %w", asset.String(), err))
				continue
			}
			return skipped, err
		}
		entry.LastSeen = time.Now().UTC().Truncate(time.Second)
		if err := dataloc.RecordAsset(database, entry); err != nil {
			return skipped, err
		}
	}

	return skipped, nil
}

func hfInputStageTimeout(timeout time.Duration) time.Duration {
	if timeout <= 0 || timeout < minHFInputStageTimeout {
		return minHFInputStageTimeout
	}
	return timeout
}

// scanHFCacheDuringSync scans the remote HF cache and records discovered assets
// with their paths and sizes. Failures are silently ignored to avoid disrupting
// the sync flow.
func scanHFCacheDuringSync(database *sql.DB, host string, timeout time.Duration) {
	ctx := context.Background()
	cancel := func() {}
	if timeout > 0 {
		ctx, cancel = context.WithTimeout(ctx, timeout)
	}
	defer cancel()
	entries, err := dataloc.ScanHFCacheDetailedContext(ctx, host)
	if err != nil {
		return
	}
	now := time.Now()
	for _, entry := range entries {
		entry.LastSeen = now
		_ = dataloc.RecordAsset(database, entry)
	}
}

// capabilityRemedy names the command that resolves a missing runner capability.
//
// The remedy lives under `queue`, while the condition is about the agent, so a
// reader who looks under `weft host` or for `weft agent update` finds nothing.
// Naming the exact command is the difference between a condition an operator
// can clear and one they escalate.
func capabilityRemedy(host, capability string) string {
	return opsqueue.MissingRunnerCapabilityBlockDetail(capability,
		fmt.Sprintf("run `weft queue update %s` to deploy a current agent", host))
}

// CapabilityUnobservedDetail reports that weft could not read the host's
// runner state, and is empty once a state has been observed.
//
// A nil state means the publication was absent, unreadable, or stale — never
// that the runner said anything about its capabilities. Calling that a missing
// capability inverts the evidence: it names the host as out of date and sends
// the operator to `weft queue update`, which deploys a current agent over a
// current agent and changes nothing. Reported live by two projects blocked on
// studio, whose published state carried job-payload-v1 at the moment weft was
// telling them the runner lacked it, and whose `weft queue update studio`
// answered "agent binary already up-to-date".
//
// Dispatch still waits — fail closed on unknown — but the recorded reason says
// which of the two it is.
func CapabilityUnobservedDetail(host string, state *opsqueue.RunnerState) string {
	if state != nil {
		return ""
	}
	return fmt.Sprintf(
		"%s has not published readable runner state; its capabilities are unknown, so dispatch is held until the host publishes again",
		host)
}

// RequiresRunnerStateForPayloadCount reports whether dispatch needs an observed
// runner state before it can process a job's payloads.
func RequiresRunnerStateForPayloadCount(payloadCount int) bool {
	return payloadCount > 0
}

// needsProducerArtifact reports whether any resolved need refers to another
// job's output rather than a named asset. Named assets are satisfiable by every
// runner advertising the artifact-need capability; producer artifacts are not.
func needsProducerArtifact(needs []opsqueue.ArtifactNeed) bool {
	for _, need := range needs {
		if _, ok := parseAssetNeedSpec(need.Spec); !ok {
			return true
		}
	}
	return false
}

// syncAndReconcileForHost reconciles one job with a pending status during
// host sync; tests substitute it.
var syncAndReconcileForHost = SyncAndReconcile
var syncActiveQueueRunnerJobs = batchSyncQueueRunnerJobs
var syncRestartedQueueRunnerJobs = BatchSyncQueueRunnerJobs

// recordHostSyncTimes records host contact and, when every active-job status
// on the host was observed in this sync, the status-sync time that status
// surfaces report as the freshness of those jobs.
func recordHostStatusSync(database *sql.DB, host string, statusComplete bool, syncLog *slog.Logger) {
	if statusComplete {
		if err := db.RecordHostStatusSync(database, host, time.Now()); err != nil {
			syncLog.Warn("failed to record host status sync time", "host", host, "error", err)
		}
	}
}

func recordHostSyncTimes(database *sql.DB, host string, statusComplete bool, syncLog *slog.Logger) {
	if err := db.RecordHostSync(database, host, time.Now()); err != nil {
		syncLog.Debug("failed to record host sync time", "host", host, "error", err)
	}
	recordHostStatusSync(database, host, statusComplete, syncLog)
}
