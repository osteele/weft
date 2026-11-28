package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"
)

// Event kind constants for lifecycle_events table.
// Naming convention: <subsystem>.<action>[.<detail>]
const (
	// Relaunch decisions (from RelaunchOrphanedJobs)
	// EventRelaunchEligible is emitted once per eligible job. JobID is required
	// for new rows; legacy aggregate rows have JobID=0 and JobCount>1.
	EventRelaunchEligible           = "relaunch.eligible"
	EventRelaunchSkippedMaxAttempts = "relaunch.skipped.max_attempts"
	EventRelaunchSkippedNoOffers    = "relaunch.skipped.no_offers"
	EventRelaunchSkippedOfferError  = "relaunch.skipped.offer_error"
	EventRelaunchDiskBump           = "relaunch.disk_bump"
	EventRelaunchLaunchSuccess      = "relaunch.launch_success"
	EventRelaunchLaunchFailed       = "relaunch.launch_failed"
	EventRelaunchSkippedNoClient    = "relaunch.skipped.no_client"
	// EventRelaunchSkippedWaitingOnProducer is emitted when a job's --needs
	// reference a producer that has not yet completed (or is on-prem with no
	// R2 copy). Skipping pre-flight avoids a guaranteed-fail launch attempt
	// against a fresh rental instance whose R2 lookup will 404.
	EventRelaunchSkippedWaitingOnProducer = "relaunch.skipped.waiting_on_producer"
	EventRelaunchSkippedBackoff           = "relaunch.skipped.backoff"
	EventRelaunchPassSummary              = "relaunch.pass_summary"
	EventRelaunchRunawayTripped           = "relaunch.runaway_tripped"
	EventRelaunchRunawayBlocked           = "relaunch.runaway_blocked"
	EventRelaunchRunawayResumed           = "relaunch.runaway_resumed"
	// EventRelaunchAutoProbeLaunched is emitted when the autopilot fires
	// a single probe launch while the runaway breaker is tripped. Detail
	// includes the probe launch_id so the auto-resume check can find it.
	EventRelaunchAutoProbeLaunched = "relaunch.auto_probe_launched"
	// EventRelaunchAutoProbeResumed is emitted when an auto-probe
	// instance completed successfully and the autopilot reset the
	// breaker as a result. Distinguishes auto-resume from manual reset.
	EventRelaunchAutoProbeResumed = "relaunch.auto_probe_resumed"

	// Reuse-path submit outcomes (the autopilot's instance-reuse pass).
	// reuse.submit_failed events form the streak that drives the reuse
	// backoff; reuse.submit_ok resets it. reuse.skipped.backoff records a
	// backoff skip (deduped to one event per (job, streak count)).
	EventReuseSubmitFailed   = "reuse.submit_failed"
	EventReuseSubmitOK       = "reuse.submit_ok"
	EventReuseSkippedBackoff = "reuse.skipped.backoff"

	// Per-host source-sync health. source_sync.timeout events form the streak
	// that drives source-sync backoff and wedged-host auto-cordon;
	// source_sync.ok resets it. These are host-keyed (JobID = 0, Detail =
	// host name), not per-job, because a wedged working-dir mount blocks every
	// job that targets that host. See ops.HostSourceSyncTimeoutStreak callers.
	EventSourceSyncTimeout = "source_sync.timeout"
	EventSourceSyncOK      = "source_sync.ok"
	// EventHostConnectivityStale records, per host (name in Detail), that a
	// pass found the host's runner state unobserved beyond the connectivity
	// cordon bound. Its latest time is the flap clock for the matching release.
	EventHostConnectivityStale = "host.connectivity_stale"

	// EventPlacementIntentPruned records that the autopilot canceled a stale
	// open placement intent (orchestrator died before resolving it). The
	// detail field carries the intent id, originating operation, and the
	// intent's age at prune time so leak patterns are diagnosable.
	EventPlacementIntentPruned = "placement_intent.pruned"

	// EventAutomaticPoolMoveRefused records, per job, that automatic pool
	// relocation was asked to move a queued pool job and was refused before a
	// handoff opened. The relocation pass cools such a job down so a refusing
	// destination is not asked again every pass.
	EventAutomaticPoolMoveRefused = "placement.auto_pool_move_refused"

	// Launch progress (provider-specific bootstrap phases that can otherwise
	// look like an inert launching row).
	EventLaunchAssetStage       = "launch.asset_stage"
	EventLaunchRunpodSSHWaiting = "launch.runpod_ssh_waiting"

	// Relaunch progress (same signal, scoped to the autopilot/relaunch status
	// line which watches relaunch.* events).
	EventRelaunchAssetStage       = "relaunch.asset_stage"
	EventRelaunchRunpodSSHWaiting = "relaunch.runpod_ssh_waiting"

	// Reconciliation actions (from ExecuteAction / reconcileStaleHeartbeat)
	EventReconcileBootstrapTimeout  = "reconcile.bootstrap_timeout"
	EventReconcileGraceExpired      = "reconcile.grace_expired"
	EventReconcileProviderDead      = "reconcile.provider_dead"
	EventReconcileStaleHeartbeat    = "reconcile.stale_heartbeat"
	EventReconcileSelfDestructFail  = "reconcile.self_destruct_failed"
	EventReconcileEmptyStatus       = "reconcile.empty_status_timeout"
	EventReconcileSafetyNetDestroy  = "reconcile.safety_net_destroy"
	EventReconcileDestroyFailed     = "reconcile.destroy_failed"
	EventReconcileOrphanSweep       = "reconcile.orphan_sweep"
	EventReconcileStalePlannedReap  = "reconcile.stale_planned_reap"
	EventReconcileDonorComplete     = "reconcile.donor_complete"
	EventReconcileTerminationIntent = "reconcile.termination_intent"
	EventReconcileBootstrapComplete = "reconcile.bootstrap_complete"
	EventReconcileSetupStall        = "reconcile.setup_stall"
	EventReconcileRunningStall      = "reconcile.running_stall"
	EventReconcileProviderPaused    = "reconcile.provider_paused"
	EventReconcileProviderResumed   = "reconcile.provider_resumed"
	EventReconcileHedgeCull         = "reconcile.hedge_cull"

	// EventGraceCancelAttemptsFailed records a failed control-plane write of
	// cancel-attempts markers. The source agent may still hold the superseded
	// manifest, so this failure needs to be visible outside process logs.
	EventGraceCancelAttemptsFailed = "grace.cancel_attempts_failed"

	// Queue dispatch (host-sync push of queued jobs to remote queue runner).
	// EventQueueDispatchFailed records a per-job failure during
	// ensureQueuedJobsOnRemote (source sync, HF input staging, cloud artifact
	// staging, queue append, slurm submit). The detail field carries a short
	// "<stage>: <truncated err>" string suitable for surfacing as a job's
	// QueueBlockedReason. EventQueueDispatchOK clears prior failures by
	// providing a fresher floor for the hydrator query.
	EventQueueDispatchFailed         = "queue.dispatch.failed"
	EventQueueDispatchOK             = "queue.dispatch.ok"
	EventQueueDispatchNotProgressing = "queue.dispatch.not_progressing"
	// EventQueueDispatchDeferred records a *non-failure* skip during a
	// dispatch attempt — typically an ssh.IsConnectionError from a stage
	// the dispatcher returns early on. Without this, the latest visible
	// dispatch event remains the most recent .failed for hours after a
	// transient host outage masked itself as the active blocker.
	// dispatchBlockedReasonsFromEvents treats a fresher .deferred as
	// superseding an older .failed.
	EventQueueDispatchDeferred = "queue.dispatch.deferred"
	// EventQueueDispatchBackoff is machine-owned retry-cadence bookkeeping,
	// distinct from a genuine deferred dispatch blocker.
	EventQueueDispatchBackoff = "queue.dispatch.backoff"
	// EventQueueDispatchAutoReplanned records an automatic move from an
	// inventory-host queue back to the unplaced pool after sustained dispatch
	// failures made the current target a poor placement.
	EventQueueDispatchAutoReplanned = "queue.dispatch.auto_replanned"
	// EventQueueDispatchSuperseded records that a job settled while the
	// dispatch pass that read it as queued was still running: the append
	// succeeded, but by the time weft went to mark the job queued its latest
	// attempt had already reached a terminal status. Writing queued over that
	// attempt is what produced wj8888 — an attempt whose recorded outcome was
	// erased while its job.terminal event survived, after which the
	// terminal-once index rejected every later completion write. The dispatch
	// is abandoned instead, and this event is what keeps that legible.
	EventQueueDispatchSuperseded = "queue.dispatch.superseded"

	// Queue completion settlement. EventQueueCompletionObserved records the
	// first pass in which weft saw a host's runner report a terminal exit for
	// a job whose row was still non-terminal, carrying the host-reported
	// finish time. Nothing else records when the observation was made, so the
	// gap between this event and the eventual end_time is the only way to
	// attribute settlement latency to a phase after the fact (wb181: 47
	// minutes between a host-side END and the recorded end_time, unpinnable).
	//
	// EventQueueCompletionUnattributable records that the runner reports the
	// job finished while weft cannot tell which attempt ended — an older
	// agent's job-only entry against a job with several live attempts.
	// Settling would risk terminating the wrong attempt, so weft does not;
	// this event is what keeps that refusal legible instead of leaving the
	// job reporting `running` with no trace outside debug logs.
	EventQueueCompletionObserved       = "queue.completion.observed"
	EventQueueCompletionUnattributable = "queue.completion.unattributable"

	// EventCheckpointAutoPublishAttempt records one checkpoint auto-publish
	// attempt. The Detail carries the per-(job, asset) attempt key and JobID
	// the job it gates, so the cooldown can be re-derived from the most recent
	// attempt event. Deriving the gate from this event stream (rather than a
	// process-local map) makes the cooldown shared across runner processes and
	// surviving crashes.
	EventCheckpointAutoPublishAttempt = "checkpoint.auto_publish_attempt"

	// TUI retry outcomes
	EventRetryAutoTriggered   = "retry.auto_triggered"
	EventRetryManualTriggered = "retry.manual_triggered"
	EventRetrySuccess         = "retry.success"
	EventRetryNoOffers        = "retry.no_offers"
	EventRetryExhausted       = "retry.exhausted"
	EventRetryMaxAttempts     = "retry.max_attempts"
	EventRetryError           = "retry.error"
)

// LifecycleEvent records a structured decision or state transition in the
// instance/job lifecycle. Most fields are optional (zero value = omitted).
type LifecycleEvent struct {
	ID            int64
	OccurredAt    int64  // unix timestamp
	EventKind     string // one of the Event* constants
	LaunchID      int64  // 0 = not applicable
	CampaignID    int64  // 0 = not applicable
	JobID         int64  // 0 = not applicable
	GPUSpec       string
	JobCount      int
	Detail        string // short structured note
	ErrorText     string // error message if applicable
	AttemptNumber int    // which relaunch attempt
	MaxAttempts   int    // configured max at decision time
	DiskGB        int    // disk allocation (for disk bump events)
}

// InsertLifecycleEvent writes a lifecycle event to the database.
func InsertLifecycleEvent(database *sql.DB, event *LifecycleEvent) error {
	if database == nil {
		return nil
	}
	occurredAt := event.OccurredAt
	if occurredAt == 0 {
		occurredAt = time.Now().Unix()
	}
	_, err := database.Exec(`
		INSERT INTO lifecycle_events
			(occurred_at, event_kind, launch_id, campaign_id, job_id, gpu_spec,
			 job_count, detail, error_text, attempt_number, max_attempts, disk_gb)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		occurredAt,
		event.EventKind,
		nullIfZero(event.LaunchID),
		nullIfZero(event.CampaignID),
		nullIfZero(event.JobID),
		nullIfEmpty(event.GPUSpec),
		nullIfZero(int64(event.JobCount)),
		nullIfEmpty(event.Detail),
		nullIfEmpty(event.ErrorText),
		nullIfZero(int64(event.AttemptNumber)),
		nullIfZero(int64(event.MaxAttempts)),
		nullIfZero(int64(event.DiskGB)),
	)
	return err
}

// InsertLifecycleEventDedup inserts a lifecycle event unless an event
// with the same (event_kind, job_id, detail) has already been recorded
// within the freshness window. Used by retry-prone dispatch sites
// (recordFailure, recordDeferred) to keep the audit log from filling
// with byte-identical rows when the same failure recurs every tick.
//
// Best-effort: a concurrent caller seeing "no recent row" simultaneously
// can still cause two inserts. The hydrator's latest-wins semantics
// tolerate that — the dedupe is a noise reducer, not a correctness
// requirement. Returns whether the row was inserted (true) or skipped
// as a duplicate (false).
func InsertLifecycleEventDedup(database *sql.DB, event *LifecycleEvent, freshness time.Duration) (bool, error) {
	if database == nil {
		return false, nil
	}
	if freshness <= 0 || event.JobID == 0 {
		return true, InsertLifecycleEvent(database, event)
	}
	cutoff := time.Now().Add(-freshness).Unix()
	var existing string
	err := database.QueryRow(`
		SELECT COALESCE(detail, '')
		FROM lifecycle_events
		WHERE event_kind = ?
		  AND job_id = ?
		  AND occurred_at > ?
		ORDER BY id DESC LIMIT 1`,
		event.EventKind, event.JobID, cutoff,
	).Scan(&existing)
	switch {
	case err == nil:
		if existing == event.Detail {
			return false, nil
		}
	case errors.Is(err, sql.ErrNoRows):
		// No recent same-kind event for this job — proceed to insert.
	default:
		return false, err
	}
	return true, InsertLifecycleEvent(database, event)
}

// LifecycleEventFilter controls which events are returned by ListLifecycleEvents.
type LifecycleEventFilter struct {
	KindPrefix string    // e.g. "relaunch." matches all relaunch events
	Kind       string    // exact match
	LaunchID   int64     // 0 = no filter
	CampaignID int64     // 0 = no filter
	JobID      int64     // 0 = no filter
	Since      time.Time // zero = no lower bound
	ErrorsOnly bool
	Limit      int // 0 = default 200
}

// LatestLifecycleEventID returns the highest lifecycle event id currently in
// the database. It is suitable as a cursor for tailing newly inserted events.
func LatestLifecycleEventID(database *sql.DB) (int64, error) {
	if database == nil {
		return 0, nil
	}
	var id sql.NullInt64
	if err := database.QueryRow(`SELECT MAX(id) FROM lifecycle_events`).Scan(&id); err != nil {
		return 0, err
	}
	if !id.Valid {
		return 0, nil
	}
	return id.Int64, nil
}

// ListLifecycleEventsAfterID returns events with id greater than afterID,
// ordered from oldest to newest. This is the streaming/tailing counterpart to
// ListLifecycleEvents, whose newest-first order is better for inspection UIs.
func ListLifecycleEventsAfterID(database *sql.DB, afterID int64, limit int) ([]LifecycleEvent, error) {
	if database == nil {
		return nil, nil
	}
	if limit <= 0 {
		limit = 200
	}
	rows, err := database.Query(`
		SELECT id, occurred_at, event_kind,
			COALESCE(launch_id, 0), COALESCE(campaign_id, 0), COALESCE(job_id, 0),
			COALESCE(gpu_spec, ''), COALESCE(job_count, 0),
			COALESCE(detail, ''), COALESCE(error_text, ''),
			COALESCE(attempt_number, 0), COALESCE(max_attempts, 0), COALESCE(disk_gb, 0)
		FROM lifecycle_events
		WHERE id > ?
		ORDER BY id ASC
		LIMIT ?`, afterID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	return scanLifecycleEvents(rows)
}

// ListLifecycleEvents returns events matching the filter, ordered by occurred_at
// DESC, id DESC. IDs break same-second ties; imports do not override event time.
// ctx is the owning observation's context (a subscriber, command, or
// reconciliation pass): it governs the query and row iteration, so a canceled
// caller releases its pooled connection instead of finishing an observation
// nobody will read.
func ListLifecycleEvents(ctx context.Context, database *sql.DB, filter LifecycleEventFilter) ([]LifecycleEvent, error) {
	var conditions []string
	var args []any

	if filter.Kind != "" {
		conditions = append(conditions, "event_kind = ?")
		args = append(args, filter.Kind)
	} else if filter.KindPrefix != "" {
		conditions = append(conditions, "event_kind LIKE ?")
		args = append(args, filter.KindPrefix+"%")
	}

	if filter.LaunchID != 0 {
		conditions = append(conditions, "launch_id = ?")
		args = append(args, filter.LaunchID)
	}

	if filter.CampaignID != 0 {
		conditions = append(conditions, "campaign_id = ?")
		args = append(args, filter.CampaignID)
	}
	if filter.JobID != 0 {
		conditions = append(conditions, "job_id = ?")
		args = append(args, filter.JobID)
	}

	if !filter.Since.IsZero() {
		conditions = append(conditions, "occurred_at >= ?")
		args = append(args, filter.Since.Unix())
	}

	if filter.ErrorsOnly {
		conditions = append(conditions, "error_text IS NOT NULL AND error_text != ''")
	}

	where := ""
	if len(conditions) > 0 {
		where = " WHERE " + strings.Join(conditions, " AND ")
	}

	limit := filter.Limit
	if limit <= 0 {
		limit = 200
	}

	query := fmt.Sprintf(`
		SELECT id, occurred_at, event_kind,
			COALESCE(launch_id, 0), COALESCE(campaign_id, 0), COALESCE(job_id, 0),
			COALESCE(gpu_spec, ''), COALESCE(job_count, 0),
			COALESCE(detail, ''), COALESCE(error_text, ''),
			COALESCE(attempt_number, 0), COALESCE(max_attempts, 0), COALESCE(disk_gb, 0)
		FROM lifecycle_events%s
		ORDER BY occurred_at DESC, id DESC
		LIMIT ?`, where)
	args = append(args, limit)

	rows, err := database.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	return scanLifecycleEvents(rows)
}

func scanLifecycleEvents(rows *sql.Rows) ([]LifecycleEvent, error) {
	var events []LifecycleEvent
	for rows.Next() {
		var e LifecycleEvent
		if err := rows.Scan(
			&e.ID, &e.OccurredAt, &e.EventKind,
			&e.LaunchID, &e.CampaignID, &e.JobID,
			&e.GPUSpec, &e.JobCount,
			&e.Detail, &e.ErrorText,
			&e.AttemptNumber, &e.MaxAttempts, &e.DiskGB,
		); err != nil {
			return nil, err
		}
		events = append(events, e)
	}
	return events, rows.Err()
}

// LatestLifecycleEvent returns the most recent event matching the filter, or
// nil if none found. Convenience wrapper over ListLifecycleEvents with
// Limit=1. Intended for "what is the autopilot doing right now?" queries
// where only the most recent event matters.
func LatestLifecycleEvent(ctx context.Context, database *sql.DB, filter LifecycleEventFilter) (*LifecycleEvent, error) {
	filter.Limit = 1
	events, err := ListLifecycleEvents(ctx, database, filter)
	if err != nil || len(events) == 0 {
		return nil, err
	}
	return &events[0], nil
}

// LifecycleEventKindCount holds a count for a single event kind.
type LifecycleEventKindCount struct {
	Kind  string
	Count int
}

// CountJobFailedAttempts counts job_attempts rows that completed with a
// non-zero exit code (or a terminal failure status that isn't a clean cancel).
// Used by the dispatcher as a fallback escalation signal alongside
// CountJobDispatchFailuresMatching: legacy pre-preflight-rejection runners
// reported source-provenance failures only via the runner log + exit code,
// not via the lifecycle_events.queue.dispatch.failed channel. Counting failed
// attempts catches those cases so R2-isolated fallback can still kick in.
func CountJobFailedAttempts(database *sql.DB, jobID int64) (int, error) {
	if database == nil || jobID == 0 {
		return 0, nil
	}
	var n int
	// A completed attempt with NULL exit_code is treated as a failure here
	// on purpose: pre-PREFLIGHT_REJECTED runners that died before writing a
	// status file left exactly that shape (status=completed, exit_code=NULL).
	// Those are the legacy attempts the R2 escalation fallback was added to
	// recover; folding NULL→0 with COALESCE would silently exclude them.
	err := database.QueryRow(`
		SELECT COUNT(*) FROM job_attempts
		WHERE job_id = ?
		  AND end_time IS NOT NULL
		  AND (
		    status IN ('failed','dead')
		    OR (status = 'completed' AND (exit_code IS NULL OR exit_code != 0))
		  )`,
		jobID,
	).Scan(&n)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// CountJobDispatchFailuresMatching counts EventQueueDispatchFailed rows for a
// job whose detail starts with detailPrefix. Used by the dispatcher to decide
// whether to escalate a repeated source-provenance mismatch to an
// R2-isolated fallback (Layer D).
func CountJobDispatchFailuresMatching(database *sql.DB, jobID int64, detailPrefix string) (int, error) {
	if database == nil || jobID == 0 {
		return 0, nil
	}
	var n int
	err := database.QueryRow(`
		SELECT COUNT(*) FROM lifecycle_events
		WHERE job_id = ?
		  AND event_kind = ?
		  AND COALESCE(detail, '') LIKE ?`,
		jobID, EventQueueDispatchFailed, detailPrefix+"%",
	).Scan(&n)
	if err != nil {
		return 0, err
	}
	return n, nil
}

// DispatchRun describes the current run of consecutive dispatch events
// sharing an identical detail for a job, since the most recent
// EventQueueDispatchOK (or floor, whichever is later). Shared by
// internal/explain (diagnose surface) and internal/ops (dispatch backoff
// gate) so this query lives in exactly one place.
type DispatchRun struct {
	FirstEventID    int64 // distinguishes runs even when timestamps share a second
	Kind            string
	Detail          string
	OccurredAt      time.Time // most recent event in the run (attempt clock)
	FirstOccurredAt time.Time // oldest event in the run (run start)
	RetryCount      int
	Backoff         *LifecycleEvent // dated bookkeeping observation, not a live countdown
	LookupError     error           // history unavailable, never confirmed absence
}

// LatestDispatchDisplayRun returns the run used to explain a queued job's
// current dispatch blocker to a human (weft job diagnose / TUI). It treats
// EventQueueDispatchFailed and genuine EventQueueDispatchDeferred rows as
// block events. Automatic cadence bookkeeping has its own event kind and
// cannot mask a cause; a fresher genuine deferral with different detail still
// supersedes a stale failure. Backoff is a historical observation, not proof
// of current retry eligibility. Callers must check LookupError even when !ok.
func LatestDispatchDisplayRun(database *sql.DB, jobID int64, floor int64, now time.Time) (DispatchRun, bool) {
	if database == nil {
		return DispatchRun{LookupError: errors.New("dispatch database unavailable")}, false
	}
	run, ok := latestDispatchRun(context.Background(), database, jobID, floor, now, EventQueueDispatchFailed, EventQueueDispatchDeferred)
	if !ok || run.LookupError != nil {
		return run, ok
	}
	observation := &LifecycleEvent{JobID: jobID, EventKind: EventQueueDispatchBackoff}
	err := database.QueryRow(`
		SELECT b.id, b.occurred_at, COALESCE(b.detail, '') FROM lifecycle_events b
		WHERE b.job_id = ? AND b.event_kind = ? AND (? <= 0 OR b.occurred_at >= ?)
		  AND NOT EXISTS (SELECT 1 FROM lifecycle_events e
		    WHERE e.job_id = b.job_id AND e.event_kind IN (?, ?, ?)
		      AND (? <= 0 OR e.occurred_at >= ?)
		      AND (e.occurred_at > b.occurred_at OR (e.occurred_at = b.occurred_at AND e.id > b.id)))
		ORDER BY b.occurred_at DESC, b.id DESC LIMIT 1`, jobID, EventQueueDispatchBackoff, floor, floor,
		EventQueueDispatchFailed, EventQueueDispatchDeferred, EventQueueDispatchOK, floor, floor).
		Scan(&observation.ID, &observation.OccurredAt, &observation.Detail)
	switch {
	case err == nil:
		observation.Detail = strings.TrimSpace(observation.Detail)
		run.Backoff = observation
	case errors.Is(err, sql.ErrNoRows):
		// No observation newer than the current causal transition.
	default:
		run.LookupError = fmt.Errorf("dispatch backoff history: %w", err)
	}
	return run, ok
}

// LatestDispatchAttemptRun returns the run of consecutive real dispatch
// attempts (EventQueueDispatchFailed only) for a job, ignoring
// EventQueueDispatchDeferred. Used by the dispatch backoff gate.
//
// This must not include deferrals or EventQueueDispatchBackoff: the gate
// emits typed backoff bookkeeping when it skips (legacy rows used Deferred),
// carrying a detail that changes each time. If it were a block candidate here, it
// would become the freshest row on the very next read and mask the real
// failure detail with a one-off, single-occurrence run — collapsing
// FirstOccurredAt back to "just now" on every check and never letting the
// backoff escalate. Restricting to Failed+OK keeps this run anchored to
// real attempts regardless of how the gate's own bookkeeping is recorded.
func LatestDispatchAttemptRun(ctx context.Context, database *sql.DB, jobID int64, floor int64, now time.Time) (DispatchRun, bool) {
	if database == nil {
		return DispatchRun{LookupError: errors.New("dispatch database unavailable")}, false
	}
	run, ok := latestDispatchRun(ctx, database, jobID, floor, now, EventQueueDispatchFailed)
	run.LookupError = withContextCause(ctx, run.LookupError)
	return run, ok
}

// latestDispatchRun computes the run described by DispatchRun. blockKinds
// are the non-OK event kinds considered part of a run; EventQueueDispatchOK
// is always included as the terminator. A run is identified by (job_id,
// detail): a changed detail (or an event kind outside blockKinds) starts a
// new run and closes the old one; EventQueueDispatchOK ends it; floor
// bounds it from below.
func latestDispatchRun(ctx context.Context, database *sql.DB, jobID int64, floor int64, now time.Time, blockKinds ...string) (DispatchRun, bool) {
	kinds := make([]string, 0, len(blockKinds)+1)
	kinds = append(kinds, EventQueueDispatchOK)
	kinds = append(kinds, blockKinds...)
	placeholders := make([]string, len(kinds))
	args := make([]any, 0, len(kinds)+2)
	args = append(args, jobID)
	for i, k := range kinds {
		placeholders[i] = "?"
		args = append(args, k)
	}
	// The floor bounds the run to this queueing of the job. Applying it in SQL
	// rather than only in the scan loop lets idx_le_job_kind_occurred restrict
	// what is examined, not just what is returned: this query moved from the
	// on-demand diagnose path into one that runs per queued job per wake
	// snapshot, where scanning a job's whole dispatch history is the kind of
	// per-pass cost the backoff exists to remove.
	floorClause := ""
	if floor > 0 {
		floorClause = "\n\t\t  AND occurred_at >= ?"
		args = append(args, floor)
	}
	rows, err := database.QueryContext(ctx, fmt.Sprintf(`SELECT id, occurred_at, event_kind, COALESCE(detail, '')
		FROM lifecycle_events
		WHERE job_id = ?
		  AND event_kind IN (%s)%s
		ORDER BY occurred_at DESC, id DESC`, strings.Join(placeholders, ", "), floorClause),
		args...)
	if err != nil {
		return DispatchRun{LookupError: fmt.Errorf("dispatch cause history: %w", err)}, false
	}
	defer rows.Close()

	var run DispatchRun
	var lookupErr error
	closed := false
	var latestOK int64
	for rows.Next() {
		var eventID int64
		var occurredAt int64
		var kind string
		var detail string
		if err := rows.Scan(&eventID, &occurredAt, &kind, &detail); err != nil {
			lookupErr = fmt.Errorf("dispatch cause history: %w", err)
			continue
		}
		if floor > 0 && occurredAt < floor {
			continue
		}
		if kind == EventQueueDispatchOK {
			// The attempt clock always resets at OK. The display clock keeps
			// its legacy exception for runner-side source fetch failures.
			if len(blockKinds) == 1 {
				break
			}
			if latestOK == 0 || occurredAt > latestOK {
				latestOK = occurredAt
			}
			if run.Detail != "" {
				closed = true
			}
			continue
		}
		if closed {
			continue
		}
		detail = strings.TrimSpace(detail)
		if detail == "" {
			continue
		}
		if latestOK > 0 && latestOK >= occurredAt && !dispatchFailurePersistsAfterOK(detail) {
			continue
		}
		if run.Detail == "" {
			run = DispatchRun{
				FirstEventID:    eventID,
				Kind:            kind,
				Detail:          detail,
				OccurredAt:      time.Unix(occurredAt, 0),
				FirstOccurredAt: time.Unix(occurredAt, 0),
				RetryCount:      1,
			}
			continue
		}
		if detail == run.Detail {
			run.FirstEventID = eventID
			run.FirstOccurredAt = time.Unix(occurredAt, 0)
			run.RetryCount++
		} else {
			closed = true
		}
	}
	if err := rows.Err(); err != nil {
		lookupErr = fmt.Errorf("dispatch cause history: %w", err)
	}
	// Preserve the legacy attempt gate's partial-run behavior on read errors.
	// Diagnostics must not treat that partial result as confirmed evidence.
	run.LookupError = lookupErr
	if run.Detail == "" {
		return run, false
	}
	return run, true
}

func dispatchFailurePersistsAfterOK(detail string) bool {
	return strings.TrimSpace(detail) == FailureReasonR2IsolatedSourceFetchFailed
}

// DispatchRunFloor returns the lower time bound (unix seconds) for a job's
// dispatch run: QueuedAt when set, else CreatedAt. queued_at is stamped on a
// fresh attempt and when an unplaced job receives a new inventory placement,
// so retry and replan naturally reset stale dispatch evidence.
func DispatchRunFloor(job *Job) int64 {
	if job == nil {
		return 0
	}
	floor := job.QueuedAt
	if floor <= 0 {
		floor = job.CreatedAt
	}
	return floor
}

// LatestJobDispatchFailureDetail returns the detail string of the most recent
// EventQueueDispatchFailed event for a job whose detail starts with
// detailPrefix. Returns "" with nil error when no matching event exists.
// Used by the dispatcher to extract the expected source SHA from a prior
// provenance failure when deciding whether the laptop tree can still
// reconstruct it.
func LatestJobDispatchFailureDetail(database *sql.DB, jobID int64, detailPrefix string) (string, error) {
	if database == nil || jobID == 0 {
		return "", nil
	}
	var detail sql.NullString
	err := database.QueryRow(`
		SELECT detail FROM lifecycle_events
		WHERE job_id = ?
		  AND event_kind = ?
		  AND COALESCE(detail, '') LIKE ?
		ORDER BY occurred_at DESC, id DESC
		LIMIT 1`,
		jobID, EventQueueDispatchFailed, detailPrefix+"%",
	).Scan(&detail)
	if errors.Is(err, sql.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	return detail.String, nil
}

// CheckpointAutoPublishAttemptedWithinCooldown reports whether a checkpoint
// auto-publish attempt for key was recorded within cooldown before now. The
// cooldown derives from the persisted attempt stream
// (EventCheckpointAutoPublishAttempt; detail = attempt key), so the gate is
// shared across runner processes and a crash does not reset it. Per-pass
// query cost is fine: local SQLite, sub-millisecond.
func CheckpointAutoPublishAttemptedWithinCooldown(database *sql.DB, jobID int64, key string, cooldown time.Duration, now time.Time) (bool, error) {
	if database == nil || jobID == 0 || key == "" || cooldown <= 0 {
		return false, nil
	}
	cutoff := now.Add(-cooldown).Unix()
	var n int
	err := database.QueryRow(`
		SELECT COUNT(*) FROM lifecycle_events
		WHERE event_kind = ?
		  AND job_id = ?
		  AND detail = ?
		  AND occurred_at > ?`,
		EventCheckpointAutoPublishAttempt, jobID, key, cutoff,
	).Scan(&n)
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// ReuseFailureStreak returns the number of reuse.submit_failed events for
// jobID since the most recent reuse.submit_ok (all of them when the job has
// no success on record), and the time of the most recent failure. Drives the
// autopilot's reuse backoff; persisted events make the streak survive
// restarts, mirroring the relaunch path's attempt-row-derived backoff.
func ReuseFailureStreak(database *sql.DB, jobID int64) (count int, lastFailureAt int64, err error) {
	if database == nil || jobID == 0 {
		return 0, 0, nil
	}
	err = database.QueryRow(`
		SELECT COUNT(*), COALESCE(MAX(occurred_at), 0) FROM lifecycle_events
		WHERE job_id = ?
		  AND event_kind = ?
		  AND id > COALESCE((
		      SELECT MAX(id) FROM lifecycle_events
		      WHERE job_id = ? AND event_kind = ?), 0)`,
		jobID, EventReuseSubmitFailed, jobID, EventReuseSubmitOK,
	).Scan(&count, &lastFailureAt)
	return count, lastFailureAt, err
}

// LastHostEventAt returns the time of the most recent host-level event of kind
// for host (name in Detail), or 0 when there is none.
func LastHostEventAt(database *sql.DB, kind, host string) (int64, error) {
	host = strings.TrimSpace(host)
	if database == nil || host == "" {
		return 0, nil
	}
	var at int64
	err := database.QueryRow(`
		SELECT COALESCE(MAX(occurred_at), 0) FROM lifecycle_events
		WHERE event_kind = ? AND detail = ?`, kind, host).Scan(&at)
	return at, err
}

// HostSourceSyncTimeoutStreak returns the number of source_sync.timeout events
// for a host since its most recent source_sync.ok (all of them when the host
// has no success on record), and the time of the most recent timeout. The
// streak drives source-sync backoff and wedged-host auto-cordon. Host-level
// events use JobID = 0 and store the host name in Detail, so the query keys on
// (event_kind, detail) rather than job_id.
func HostSourceSyncTimeoutStreak(database *sql.DB, host string) (count int, lastFailureAt int64, err error) {
	host = strings.TrimSpace(host)
	if database == nil || host == "" {
		return 0, 0, nil
	}
	err = database.QueryRow(`
		SELECT COUNT(*), COALESCE(MAX(occurred_at), 0) FROM lifecycle_events
		WHERE event_kind = ?
		  AND detail = ?
		  AND id > COALESCE((
		      SELECT MAX(id) FROM lifecycle_events
		      WHERE event_kind = ? AND detail = ?), 0)`,
		EventSourceSyncTimeout, host, EventSourceSyncOK, host,
	).Scan(&count, &lastFailureAt)
	return count, lastFailureAt, err
}

// CountActiveSourceSyncTimeoutHosts returns how many distinct hosts currently
// have an unresolved source-sync timeout streak (their most recent source-sync
// event is a timeout, not an OK) whose last timeout occurred at or after
// `since`. When this machine's own network drops, every host's source rsync
// times out within the same window, so a high count across independent hosts
// points at the local observer rather than any one host's filesystem. Wedge
// handling uses this to suspect itself before cordoning + draining a host.
func CountActiveSourceSyncTimeoutHosts(database *sql.DB, since time.Time) (int, error) {
	if database == nil {
		return 0, nil
	}
	var count int
	err := database.QueryRow(`
		SELECT COUNT(*) FROM (
			SELECT t.detail
			FROM (
				SELECT detail, MAX(id) AS max_id, MAX(occurred_at) AS last_at
				FROM lifecycle_events
				WHERE event_kind = ? AND detail != ''
				GROUP BY detail
			) t
			LEFT JOIN (
				SELECT detail, MAX(id) AS max_id
				FROM lifecycle_events
				WHERE event_kind = ? AND detail != ''
				GROUP BY detail
			) o ON o.detail = t.detail
			WHERE t.max_id > COALESCE(o.max_id, 0)
			  AND t.last_at >= ?
		)`,
		EventSourceSyncTimeout, EventSourceSyncOK, since.Unix(),
	).Scan(&count)
	return count, err
}

// CountLifecycleEventsByKind returns event counts grouped by kind, ordered by count descending.
func CountLifecycleEventsByKind(database *sql.DB, filter LifecycleEventFilter) ([]LifecycleEventKindCount, error) {
	var conditions []string
	var args []any

	if filter.Kind != "" {
		conditions = append(conditions, "event_kind = ?")
		args = append(args, filter.Kind)
	} else if filter.KindPrefix != "" {
		conditions = append(conditions, "event_kind LIKE ?")
		args = append(args, filter.KindPrefix+"%")
	}

	if filter.LaunchID != 0 {
		conditions = append(conditions, "launch_id = ?")
		args = append(args, filter.LaunchID)
	}
	if filter.JobID != 0 {
		conditions = append(conditions, "job_id = ?")
		args = append(args, filter.JobID)
	}

	if !filter.Since.IsZero() {
		conditions = append(conditions, "occurred_at >= ?")
		args = append(args, filter.Since.Unix())
	}

	where := ""
	if len(conditions) > 0 {
		where = " WHERE " + strings.Join(conditions, " AND ")
	}

	query := fmt.Sprintf(`
		SELECT event_kind, COUNT(*) as cnt
		FROM lifecycle_events%s
		GROUP BY event_kind
		ORDER BY cnt DESC`, where)

	rows, err := database.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var counts []LifecycleEventKindCount
	for rows.Next() {
		var kc LifecycleEventKindCount
		if err := rows.Scan(&kc.Kind, &kc.Count); err != nil {
			return nil, err
		}
		counts = append(counts, kc)
	}
	return counts, rows.Err()
}

// JobHasEventSince reports whether jobID has an event of kind recorded at or
// after since (Unix seconds).
func JobHasEventSince(database *sql.DB, kind string, jobID, since int64) (bool, error) {
	if database == nil {
		return false, nil
	}
	var n int
	err := database.QueryRow(`
		SELECT COUNT(*) FROM lifecycle_events
		WHERE event_kind = ? AND job_id = ? AND occurred_at >= ?`, kind, jobID, since).Scan(&n)
	return n > 0, err
}

// JobIDsWithRecentEvent returns the jobs that have an event of kind at or
// after since.
func JobIDsWithRecentEvent(database *sql.DB, kind string, since time.Time) (map[int64]struct{}, error) {
	out := map[int64]struct{}{}
	if database == nil {
		return out, nil
	}
	rows, err := database.Query(`
		SELECT DISTINCT job_id FROM lifecycle_events
		WHERE event_kind = ? AND job_id IS NOT NULL AND occurred_at >= ?`, kind, since.Unix())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out[id] = struct{}{}
	}
	return out, rows.Err()
}
