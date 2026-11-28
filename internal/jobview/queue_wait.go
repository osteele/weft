package jobview

import (
	"strings"

	"github.com/osteele/weft/internal/db"
)

// QueueWait names what a job that has not started is waiting for, derived
// from the job's recorded state. Status surfaces use it to separate the
// "queued" count into its causes; it is empty for jobs not waiting to start.
type QueueWait string

const (
	// QueueWaitUnplaced: no target is assigned yet; placement owns the job.
	QueueWaitUnplaced QueueWait = "unplaced"
	// QueueWaitTargetGated: the assigned target reported a gate holding the
	// job (for example an inventory host's CPU or memory gate).
	QueueWaitTargetGated QueueWait = "target_gated"
	// QueueWaitAwaitingDispatch: assigned to an inventory host, but the
	// daemon has not yet observed the job in that host's queue.
	QueueWaitAwaitingDispatch QueueWait = "awaiting_dispatch"
	// QueueWaitAwaitingStart: the assigned target holds the job and has not
	// reported it started. Whether it has started since is as fresh as that
	// target's last sync.
	QueueWaitAwaitingStart QueueWait = "awaiting_start"
	// QueueWaitExternal: an external executor owns the job's status.
	QueueWaitExternal QueueWait = "external"
)

// QueueWaitFor classifies a queued or pending-placement job. The gate reason
// is the job's recorded queue_blocked_reason, the same field status surfaces
// display.
func QueueWaitFor(j *db.Job) QueueWait {
	if j == nil {
		return ""
	}
	switch j.EffectiveStatus() {
	case db.StatusQueued, db.StatusPendingPlacement:
	default:
		return ""
	}
	switch j.TargetKind() {
	case db.JobTargetUnplaced:
		return QueueWaitUnplaced
	case db.JobTargetExternal:
		return QueueWaitExternal
	case db.JobTargetInventoryHost:
		if strings.TrimSpace(j.QueueBlockedReason) != "" {
			return QueueWaitTargetGated
		}
		if j.LastSyncedStatus != db.StatusQueued {
			return QueueWaitAwaitingDispatch
		}
		return QueueWaitAwaitingStart
	case db.JobTargetRentalInstance:
		if strings.TrimSpace(j.QueueBlockedReason) != "" {
			return QueueWaitTargetGated
		}
		return QueueWaitAwaitingStart
	default:
		return ""
	}
}
