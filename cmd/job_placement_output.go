package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"time"

	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/explain"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/queueblock"
)

type jobPlacementLine struct {
	Label string
	Value string
}

func queuedPlacementLines(ctx context.Context, database *sql.DB, job *db.Job) []jobPlacementLine {
	if job == nil {
		return nil
	}
	status := job.EffectiveStatus()
	if status != db.StatusQueued && status != db.StatusPendingPlacement {
		return nil
	}

	lines := []jobPlacementLine{{Label: "Placement", Value: placementSummary(job)}}
	if job.StartTime == 0 {
		if reason := queueReasonSummary(ctx, database, job); reason != "" {
			lines = append(lines, jobPlacementLine{Label: "Queue reason", Value: reason})
		}
	}
	lines = append(lines, queuedExpectationLines(ctx, database, job)...)
	return lines
}

func placementSummary(job *db.Job) string {
	switch job.TargetKind() {
	case db.JobTargetExternal:
		return "external executor"
	case db.JobTargetUnplaced:
		return "unplaced, awaiting assignment"
	case db.JobTargetRentalInstance:
		return "assigned to " + job.TargetDisplay()
	case db.JobTargetInventoryHost:
		return "assigned to " + job.TargetDisplay()
	default:
		return job.TargetDisplay()
	}
}

func queueReasonSummary(ctx context.Context, database *sql.DB, job *db.Job) string {
	unknown := unpublishedQueueReason(database, job, time.Now())
	// Another job's running status does not prove this job is waiting behind
	// it. Only a reason or explanation recorded for this job can establish its blocker.
	if database != nil {
		switch job.TargetKind() {
		case db.JobTargetInventoryHost, db.JobTargetRentalInstance:
			if blocker := recordedBlocker(ctx, database, job); blocker != "" {
				if unknown != "" {
					return fmt.Sprintf("%s (%s)", blocker, unknown)
				}
				return blocker
			}
		}
		if unknown != "" {
			return unknown
		}
	}
	switch job.TargetKind() {
	case db.JobTargetExternal:
		return "waiting for external executor status"
	case db.JobTargetUnplaced:
		if result := blockreason.Resolve(job, blockreason.Options{Compact: true}); result.Blocked {
			reason := blockreason.DisplayReasonForKind(result.Kind, result.Reason)
			return fmt.Sprintf("%s: %s - see weft diagnose job %s", result.Kind, reason, ids.FormatJobID(job.ID))
		}
		return "awaiting assignment"
	case db.JobTargetInventoryHost:
		if reason := queueBlockedReasonSummary(job); reason != "" {
			return reason
		}
		if job.LastSyncedStatus != db.StatusQueued {
			// The explanation normally reports a confirmed cordon as this job's
			// recorded blocker above; this covers an explanation that could not
			// (unreadable dispatch history), so a cordon never reads as a
			// dispatch delay. An unknown or unreadable cordon state keeps the
			// daemon text and asserts nothing about the cordon.
			if hold, ok, err := explain.InventoryCordonHoldForJob(ctx, database, job, time.Now()); err == nil && ok {
				return queueblock.KindWaiting + ": " + hold.Summary(time.Now())
			}
			status, err := daemoncontrol.CurrentStatus(daemoncontrol.DefaultPaths())
			if err != nil {
				return "waiting for daemon dispatch; daemon status unavailable"
			}
			switch {
			case status.Live:
				return "waiting for daemon dispatch"
			case status.Stale:
				return "waiting for daemon dispatch; daemon stale"
			default:
				return "waiting for daemon dispatch; daemon stopped"
			}
		}
		return "waiting for assigned target to start the job"
	case db.JobTargetRentalInstance:
		return "waiting for assigned target to start the job"
	default:
		return ""
	}
}

func queueBlockedReasonSummary(job *db.Job) string {
	if job == nil {
		return ""
	}
	display := queueblock.Display(job, nil)
	if display.Kind != "" && display.Reason != "" {
		return display.Kind + ": " + display.Reason
	}
	return ""
}

// unpublishedQueueReason reports that an inventory host's queue is unobserved,
// and is empty whenever weft has a fresh publication to reason from.
//
// A missing or stale publication cannot establish a queue position; other
// jobs' rows are not per-job admission evidence. This reports unknown only
// when this job is already on the host's queue. A job still awaiting dispatch
// keeps the actionable dispatch-side reason below.
func unpublishedQueueReason(database *sql.DB, job *db.Job, now time.Time) string {
	age, ok := queuedJobPublicationAge(database, job, now)
	if !ok {
		return ""
	}
	if age < 0 {
		return fmt.Sprintf(
			"%s last published runner state at a future timestamp; queue position and progress on it are unknown",
			job.Host)
	}
	if age <= hostAgentRuntimeFreshness {
		return ""
	}
	return fmt.Sprintf(
		"%s last published runner state %s ago; queue position and progress on it are unknown",
		job.Host, formatAgentObservationAge(age))
}

// queuedJobPublicationAge returns the age of the runner state last published
// by the host whose queue job is on. ok is false when the job is not on an
// inventory host's queue or weft has never observed that host's runner.
func queuedJobPublicationAge(database *sql.DB, job *db.Job, now time.Time) (time.Duration, bool) {
	if database == nil || job == nil || job.TargetKind() != db.JobTargetInventoryHost || job.Host == "" {
		return 0, false
	}
	if job.LastSyncedStatus != db.StatusQueued {
		return 0, false
	}
	states, err := db.ListHostAgentStates(database)
	if err != nil {
		return 0, false
	}
	for _, state := range states {
		if state.Host != job.Host {
			continue
		}
		if state.RunningObservedAt <= 0 {
			return 0, false
		}
		return now.Sub(time.Unix(state.RunningObservedAt, 0)), true
	}
	return 0, false
}

func queuedExpectationLines(ctx context.Context, database *sql.DB, job *db.Job) []jobPlacementLine {
	if job == nil {
		return nil
	}
	lines := []jobPlacementLine{}
	if waiting := queuedWaitingDuration(job, time.Now()); waiting != "" {
		lines = append(lines, jobPlacementLine{Label: "Waiting", Value: waiting})
	}
	lines = append(lines, jobPlacementLine{Label: "Normal range", Value: normalQueueRange(job)})
	lines = append(lines, jobPlacementLine{Label: "Action", Value: queuedAction(ctx, database, job)})
	return lines
}

func queuedWaitingDuration(job *db.Job, now time.Time) string {
	if job == nil {
		return ""
	}
	since := job.QueuedAt
	if since <= 0 {
		since = job.CreatedAt
	}
	if since <= 0 {
		return ""
	}
	elapsed := now.Unix() - since
	if elapsed <= 0 {
		return ""
	}
	return db.FormatDuration(elapsed)
}

func normalQueueRange(job *db.Job) string {
	if job == nil {
		return "placement and dispatch can take minutes; status will update when the target changes"
	}
	switch job.TargetKind() {
	case db.JobTargetRentalInstance:
		return "new rental startup commonly takes 5-40m after assignment; Weft may replace failed launches"
	case db.JobTargetInventoryHost:
		return "inventory dispatch usually starts within one daemon sync after the target is free"
	case db.JobTargetExternal:
		return "external executors report asynchronously; watch job status rather than local processes"
	case db.JobTargetUnplaced:
		if job.UsesRentalPlacement() || job.ProviderName() != "" {
			return "rental placement commonly takes 5-40m and may retry 1-6 provider offers or launches"
		}
		return "autopilot placement can take minutes; rental fallback may retry offers or launches"
	default:
		return "placement and dispatch can take minutes; status will update when the target changes"
	}
}

// recordedBlocker returns a blocking reason recorded for the job itself,
// including the host-reported queue block or a high-confidence explanation.
// ctx is the owning CLI request context: the explanation resolves producer
// declarations on the ledger and must stop when the request is canceled.
func recordedBlocker(ctx context.Context, database *sql.DB, job *db.Job) string {
	if display := queueblock.Display(job, nil); display.Kind != "" && display.Reason != "" {
		return display.Kind + ": " + display.Reason
	}
	if x := explain.ForJob(ctx, database, job, time.Now()); explanationHasHighConfidenceBlocker(x) {
		return explanationBlockerSummary(x)
	}
	return ""
}

// queuedAction uses this job's recorded blocker and the queue publication's
// freshness only; peer job status is not evidence of this job's admission.
func queuedAction(ctx context.Context, database *sql.DB, job *db.Job) string {
	if job == nil {
		return "wait; keep monitoring at the job level"
	}
	if job.TargetKind() == db.JobTargetUnplaced {
		if result := blockreason.Resolve(job, blockreason.Options{Compact: true}); result.Blocked {
			return "inspect blocker with weft diagnose job " + ids.FormatJobID(job.ID)
		}
		return "wait; autopilot owns placement, monitor with weft status " + ids.FormatJobID(job.ID) + " --wait"
	}
	monitor := "monitor with weft status " + ids.FormatJobID(job.ID) + " --wait"
	if blocker := recordedBlocker(ctx, database, job); blocker != "" {
		if unknown := unpublishedQueueReason(database, job, time.Now()); unknown != "" {
			return "wait; " + blocker + " (" + unknown + "), " + monitor
		}
		return "wait; " + blocker + ", " + monitor
	}
	if unknown := unpublishedQueueReason(database, job, time.Now()); unknown != "" {
		return "wait; " + unknown + ", " + monitor
	}
	return "wait; no manual retry or kill indicated, " + monitor
}

func printPlacementLines(w io.Writer, lines []jobPlacementLine, labelWidth int) {
	for _, line := range lines {
		fmt.Fprintf(w, "%-*s %s\n", labelWidth, line.Label+":", line.Value)
	}
}
