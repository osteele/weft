package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// KillOrCancelCloudJob handles kill/cancel for cloud jobs.
// Returns (message, nil) when handled, ("", nil) when not a cloud job.
//
// The request is user intent and is recorded on the job, where it is
// authoritative for status (job_status reads requested canceled/killed). It is
// not a physical observation, so it never closes, stamps, or re-statuses an
// attempt an instance may hold: only a truly undispatched attempt (no rental
// binding, no observed start) closes locally, through the fenced
// db.CloseUndispatchedAttemptForStop. Every other attempt keeps its observed
// facts and stays open for its own start, exit and completion reports, the
// kill marker, or the teardown record. A missing launch row, a terminal
// launch, or a failure to read the launch is never treated as proof the
// attempt did not run (wb303).
//
// Because the request writes no attempt status, it also emits no attempt
// job.terminal lifecycle event: that event — and its hooks — fire once, when
// the attempt's physical end is actually recorded.
func KillOrCancelCloudJob(database *sql.DB, jobID int64, targetStatus string, attribution ops.StopAttribution) (string, error) {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return "", fmt.Errorf("get job: %w", err)
	}
	if job == nil {
		return "", fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	if job.Backend == db.BackendSkyPilot {
		return "", nil
	}
	if targetStatus != db.StatusKilled && targetStatus != db.StatusCanceled {
		return "", fmt.Errorf("unsupported stop status %q for job %s", targetStatus, ids.FormatJobID(jobID))
	}
	// A settled worker result is not new stop intent. Canceled and killed
	// requests can still owe physical completion evidence, so they remain
	// eligible for stop signalling.
	switch status := job.EffectiveStatus(); status {
	case db.StatusCompleted, db.StatusFailed:
		return "", fmt.Errorf("job %s is %s; no stop request recorded", ids.FormatJobID(jobID), status)
	}
	custody, err := db.StopCustodyForJob(database, jobID)
	if err != nil {
		return "", err
	}
	// A recorded rental association — on the job view or on any open
	// attempt — still owns stop intent after the target becomes ineligible
	// for placement. External executors remain separate.
	if !job.IsLaunchJob() && job.LaunchID == nil && custody.LaunchID == 0 {
		return "", nil
	}

	actor := strings.TrimSpace(attribution.Actor)
	if actor == "" {
		actor = "weft"
	}
	requestedAt := attribution.RequestedAt
	if requestedAt.IsZero() {
		requestedAt = time.Now()
	}
	if err := db.RecordStopIntent(database, jobID, targetStatus, actor, attribution.Reason, requestedAt.Unix()); err != nil {
		if targetStatus == db.StatusKilled {
			return "", fmt.Errorf("record kill intent: %w", err)
		}
		return "", fmt.Errorf("set requested status: %w", err)
	}

	if !custody.MayHaveExecuted() {
		closeErr := db.CloseUndispatchedAttemptForStop(database, jobID, targetStatus)
		switch {
		case closeErr == nil:
			if job.LaunchID == nil {
				return fmt.Sprintf("Job %s %s (was awaiting rental instance)", ids.FormatJobID(jobID), targetStatus), nil
			}
		case errors.Is(closeErr, db.ErrStopNotUndispatched):
			if custody, err = db.StopCustodyForJob(database, jobID); err != nil {
				return "", err
			}
		default:
			return "", closeErr
		}
	}

	launchID := custody.LaunchID
	if launchID == 0 && job.LaunchID != nil {
		launchID = *job.LaunchID
	}
	if launchID == 0 {
		// Observed start with no recorded instance: no agent to signal and
		// no observation of its end. The intent stands and the attempt stays
		// open for whatever observes it next.
		return fmt.Sprintf("Job %s %s recorded; its attempt was observed starting with no rental instance recorded, so it stays open until its own exit is observed",
			ids.FormatJobID(jobID), targetStatus), nil
	}

	inst, err := db.GetLaunch(database, launchID)
	if err != nil {
		// Intent is already durable. Failing to observe the launch says
		// nothing about the attempt, so nothing physical is written.
		return "", fmt.Errorf("job %s %s recorded, but rental instance %s could not be read: %w",
			ids.FormatJobID(jobID), targetStatus, ids.FormatInstanceID(launchID), err)
	}
	if inst == nil {
		return fmt.Sprintf("Job %s %s recorded; rental instance %s is not recorded locally — whether the attempt ran and when it stopped are known only from its own reports",
			ids.FormatJobID(jobID), targetStatus, ids.FormatInstanceID(launchID)), nil
	}
	if campaign.IsInstanceTerminal(inst.Status) {
		return fmt.Sprintf("Job %s %s recorded (cloud instance already terminated); the attempt keeps its observed facts until its completion report or teardown record closes it",
			ids.FormatJobID(jobID), targetStatus), nil
	}

	empty, emptyErr := CancelLaunchIfNoActiveJobs(database, inst.ID)
	if empty.Requested {
		// The launch-level destroy intent supersedes the per-job signal. Record
		// it before any network call so an empty launch cannot be held open by
		// an unavailable R2 control channel.
		if empty.Destroyed {
			return fmt.Sprintf("Job %s %s; rental instance %s had no remaining work and was terminated",
				ids.FormatJobID(jobID), targetStatus, ids.FormatInstanceID(inst.ID)), emptyErr
		}
		return fmt.Sprintf("Job %s %s; rental instance %s has no remaining work and termination is pending provider identity",
			ids.FormatJobID(jobID), targetStatus, ids.FormatInstanceID(inst.ID)), emptyErr
	}
	message, signalErr := signalCloudJobKillForControl(context.Background(), jobID, inst.ID, targetStatus)
	return message, errors.Join(signalErr, emptyErr)
}

var signalCloudJobKillForControl = SignalCloudJobKill

// SignalCloudJobKill writes the durable per-job kill marker the agent polls.
//
// This is the one channel that reaches a running agent: the agent reads R2
// rather than the database, so a local status write alone never stops work
// already dispatched. Reissuing an unresolved canceled/killed request through
// the job-level stop route also reaches this channel. Neither route treats
// stop intent as an observation that the physical attempt ended.
//
// Recording the job's intent belongs to the caller, so a caller that must not
// escalate until the marker is known to be written can order the two itself.
func SignalCloudJobKill(ctx context.Context, jobID, launchID int64, targetStatus string) (string, error) {
	cfg, _ := config.Load()
	r2Client, err := BuildR2Client(cfg)
	if err != nil {
		return "", fmt.Errorf("R2 client: %w", err)
	}
	if r2Client == nil {
		return "", fmt.Errorf("R2 client is not configured")
	}

	if err := writeCloudJobKillSignals(ctx, r2Client, jobID, launchID); err != nil {
		return "", fmt.Errorf("write kill signal to R2: %w", err)
	}
	return fmt.Sprintf("Job %s %s on rental instance (kill signal sent)", ids.FormatJobID(jobID), targetStatus), nil
}

type killSignalObjectPutter interface {
	PutObject(context.Context, string, io.Reader, string) error
}

func writeCloudJobKillSignals(ctx context.Context, r2Client killSignalObjectPutter, jobID, launchID int64) error {
	body := fmt.Sprintf("%d", jobID)
	if err := r2Client.PutObject(ctx, r2keys.InstanceKillJobRequest(launchID, jobID), strings.NewReader(body), "text/plain"); err != nil {
		return err
	}
	// Compatibility for agents launched before per-job keys were introduced.
	// This mailbox can still be overwritten, so new agents treat it only as a
	// fallback; failure here does not invalidate the durable per-job request.
	_ = r2Client.PutObject(ctx, r2keys.InstanceKillJob(launchID), strings.NewReader(body), "text/plain")
	return nil
}

var _ killSignalObjectPutter = (*r2.Client)(nil)

// KillOrCancelJob routes cloud jobs through cloud control and non-cloud jobs through ops.
func KillOrCancelJob(database *sql.DB, jobID int64, targetStatus string, mode ops.TimeoutMode, attribution ops.StopAttribution) (ops.Result, error) {
	if msg, err := KillOrCancelCloudJob(database, jobID, targetStatus, attribution); err != nil {
		return ops.Result{}, err
	} else if msg != "" {
		return ops.Result{Success: true, JobID: jobID, Message: msg}, nil
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return ops.Result{}, fmt.Errorf("get job: %w", err)
	}
	if job == nil {
		return ops.Result{}, fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	if job.Backend == db.BackendSkyPilot {
		return ops.Result{}, fmt.Errorf("job %s is owned by SkyPilot; use an external-executor cancel path", ids.FormatJobID(jobID))
	}

	opts := ops.OptionsForMode(mode)
	opts.StopAttribution = attribution
	switch job.EffectiveStatus() {
	case db.StatusQueued:
		if targetStatus == db.StatusKilled {
			return ops.KillQueuedJob(database, job, opts)
		}
		return ops.CancelQueuedJob(database, job, opts)
	case db.StatusDraft:
		if err := db.SetRequestedStatus(database, job.ID, db.StatusCanceled); err != nil {
			return ops.Result{}, fmt.Errorf("set requested status: %w", err)
		}
		if err := db.ClearPendingAndUpdateStatus(database, job.ID, db.StatusCanceled); err != nil {
			return ops.Result{}, fmt.Errorf("update canceled status: %w", err)
		}
		return ops.Result{
			Success: true,
			JobID:   job.ID,
			Message: fmt.Sprintf("Job %s canceled", ids.FormatJobID(job.ID)),
		}, nil
	case db.StatusRunning, db.StatusStarting, db.StatusPaused:
		return ops.StopJob(database, job, targetStatus, opts)
	default:
		return ops.Result{}, fmt.Errorf("job %s is %s; nothing to kill", ids.FormatJobID(job.ID), job.EffectiveStatus())
	}
}

// signalCloudJobKillFunc is the sweep's seam over the R2 kill marker, so the
// selection, ordering and reporting logic is testable without cloud
// credentials. It deliberately covers only the marker write: the intent
// escalation that makes the sweep idempotent stays in production code, where a
// test can observe it.
var signalCloudJobKillFunc = SignalCloudJobKill

// cancelSweepSignalTimeout bounds one kill-marker write. The sweep runs inside
// every autopilot pass, and the AWS SDK's default dial timeout and retries
// would otherwise let a single unreachable instance stall the pass for over a
// minute, serially, for every runner sharing the pass.
const cancelSweepSignalTimeout = 15 * time.Second

// StopJobsStartedAfterCancel terminates work that began after its job's cancel
// was requested, and reports how many it signalled.
//
// A cancel writes local state; it cannot recall a launch already dispatched,
// because the job travels in the instance payload and the agent never
// re-reads cancellation. So the cancel's effect has to be completed later,
// when the start becomes observable. Detection is db.JobsStartedAfterCancel,
// which requires a recorded cancel time strictly before an observed start —
// terminating on anything weaker would kill live work on absent evidence.
//
// Errors stopping one job do not abort the sweep: each is independent, and a
// job that cannot be reached now is retried on the next pass rather than
// blocking the others. That retry is why the intent is escalated only once the
// marker is written: escalating first drops the job out of
// db.JobsStartedAfterCancel whether or not the kill ever landed, abandoning a
// cancel the user asked for on nothing more than a timed-out write. The retry
// is bounded without needing a counter, because selection ends as soon as the
// attempt reaches a terminal status.
//
// A start without recorded rental identity cannot receive a marker here.
// The sweep retains cancel intent and the attempt's physical observations,
// reporting unknown stop delivery rather than declaring the execution ended.
//
// The count is what was signalled. A job that could not be reached is reported
// rather than counted, because a sweep that counted attempts would report
// success for work still running.
func StopJobsStartedAfterCancel(database *sql.DB) (int, error) {
	starts, err := db.JobsStartedAfterCancel(database)
	if err != nil {
		return 0, fmt.Errorf("find jobs started after cancel: %w", err)
	}
	stopped := 0
	var failures []error
	for _, start := range starts {
		oplog.LogJob(oplog.OpJobKill, start.JobID, "", oplog.WithDetailf(
			"started %s after cancel requested %s; stopping work the user canceled",
			start.StartedAt.Format(time.RFC3339), start.CancelRequestedAt.Format(time.RFC3339)))
		if start.LaunchID == nil {
			failures = append(failures, fmt.Errorf("job %s started after cancel without recorded rental identity; stop delivery is unconfirmed and physical execution remains open", ids.FormatJobID(start.JobID)))
			continue
		}
		ctx, cancel := context.WithTimeout(context.Background(), cancelSweepSignalTimeout)
		_, signalErr := signalCloudJobKillFunc(ctx, start.JobID, *start.LaunchID, db.StatusKilled)
		cancel()
		if signalErr != nil {
			failures = append(failures, fmt.Errorf("job %s: %w", ids.FormatJobID(start.JobID), signalErr))
			continue
		}
		if err := db.SetRequestedStatus(database, start.JobID, db.StatusKilled); err != nil {
			failures = append(failures, fmt.Errorf("job %s: record killed intent: %w", ids.FormatJobID(start.JobID), err))
			continue
		}
		stopped++
	}
	return stopped, errors.Join(failures...)
}
