package campaign

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
)

// Ordinary reuse submissions are asynchronous: the jobs request is bound to
// its claimed attempts in the database (db.OpAwaitReuseJobsAck) before it is
// published, and the receiver's decision is reconciled here on every
// reconcile pass. The evidence rules are deliberately asymmetric:
//
//   - an exact positive acknowledgment, or a recorded command start, settles
//     the binding with the claims untouched;
//   - an exact negative acknowledgment permits rolling back only
//     never-started claims;
//   - everything else (missing, unreadable, unrelated or timed-out
//     acknowledgments) is unknown and changes nothing, so a late receiver
//     decision can never race a relaunch into duplicate execution.
var (
	newGraceRequestID    = controlplane.NewGraceRequestID
	putGraceJobPayload   = controlplane.PutGraceJobPayload
	checkGraceCommandAck = controlplane.CheckGraceCommandAck
)

type reuseReceipt int

const (
	reuseReceiptUnknown reuseReceipt = iota
	reuseReceiptAccepted
	reuseReceiptRejected
)

func (r reuseReceipt) String() string {
	switch r {
	case reuseReceiptAccepted:
		return "accepted"
	case reuseReceiptRejected:
		return "rejected"
	default:
		return "unknown"
	}
}

// ReconcilePendingReuseJobsRequests settles every bound ordinary reuse
// request for which the receiver has produced decisive evidence. It covers
// running, grace and already-terminal launches, so a rejection observed after
// the destination ended is still applied.
func ReconcilePendingReuseJobsRequests(ctx context.Context, database *sql.DB, store controlplane.GraceStore) {
	if database == nil || store == nil {
		return
	}
	pending, err := db.ListPendingReuseJobsRequests(database)
	if err != nil {
		slog.Warn("list pending reuse jobs requests", "component", "reuse", "error", err)
	}
	launches := map[int64]*db.Launch{}
	for _, req := range pending {
		if ctx.Err() != nil {
			return
		}
		launch, ok := launches[req.LaunchID]
		if !ok {
			launch, err = db.GetLaunch(database, req.LaunchID)
			if err != nil {
				slog.Warn("load launch for pending reuse request", "component", "reuse",
					"instance", req.LaunchID, "request_id", req.RequestID, "error", err)
				continue
			}
			launches[req.LaunchID] = launch
		}
		reconcilePendingReuseJobsRequest(ctx, database, store, launch, req)
	}
}

// reconcilePendingReuseJobsRequest applies the receiver evidence for one
// bound request and reports which decision, if any, it applied.
func reconcilePendingReuseJobsRequest(ctx context.Context, database *sql.DB, store controlplane.GraceStore, launch *db.Launch, req db.PendingReuseJobsRequest) reuseReceipt {
	if launch == nil {
		return reuseReceiptUnknown
	}
	ack, found, err := checkGraceCommandAck(ctx, store, req.LaunchID, req.RequestID)
	if err != nil {
		slog.Warn("read reuse jobs request ack; receipt remains unknown", "component", "reuse",
			"instance", req.LaunchID, "request_id", req.RequestID, "error", err)
		return reuseReceiptUnknown
	}
	if found {
		return applyReuseJobsAck(database, req, ack, true)
	}

	started, err := db.ReuseClaimsStarted(database, req.Claims)
	if err != nil {
		slog.Warn("read reuse claim start evidence", "component", "reuse",
			"instance", req.LaunchID, "request_id", req.RequestID, "error", err)
		return reuseReceiptUnknown
	}
	if started {
		// Execution started, so the receiver admitted the request even though
		// its acknowledgment is gone.
		if err := db.ResolvePendingReuseJobsRequest(database, req.LaunchID, req.RequestID); err != nil {
			slog.Warn("resolve started reuse request", "component", "reuse",
				"instance", req.LaunchID, "request_id", req.RequestID, "error", err)
			return reuseReceiptAccepted
		}
		recordReuseAdmitted(database, req)
		return reuseReceiptAccepted
	}

	// Launch status and request-object presence do not prove that the agent
	// stopped or did not read the request. Preserve both the binding and
	// claims until the receiver decides or command-start evidence arrives.
	return reuseReceiptUnknown
}

// applyReuseJobsAck applies an acknowledgment that names exactly req. A
// rejection rolls back never-started claims; recordEvents controls whether a
// requeue also appends reuse.submit_failed (the synchronous submit path
// reports its own failure to the caller instead).
func applyReuseJobsAck(database *sql.DB, req db.PendingReuseJobsRequest, ack *controlplane.GraceCommandAck, recordEvents bool) reuseReceipt {
	if !controlplane.ValidJobsAck(ack, req.RequestID) {
		slog.Warn("ignore acknowledgment that does not identify the reuse jobs request", "component", "reuse",
			"instance", req.LaunchID, "request_id", req.RequestID, "ack_request_id", ackRequestID(ack), "kind", ackKind(ack))
		return reuseReceiptUnknown
	}
	outcome := reuseReceiptAccepted
	if !ack.Accepted {
		message := strings.TrimSpace(ack.Message)
		if message == "" {
			message = "receiver rejected jobs request"
		}
		reason := fmt.Sprintf("instance %s rejected jobs request %s: %s",
			ids.FormatInstanceID(req.LaunchID), req.RequestID, message)
		if !rollbackRejectedReuseRequest(database, req, reason, recordEvents) {
			// Keep both the binding and the acknowledgment for the next pass.
			return reuseReceiptUnknown
		}
		outcome = reuseReceiptRejected
	}
	if err := db.ResolvePendingReuseJobsRequest(database, req.LaunchID, req.RequestID); err != nil {
		slog.Warn("resolve acknowledged reuse request", "component", "reuse",
			"instance", req.LaunchID, "request_id", req.RequestID, "error", err)
		return outcome
	}
	if outcome == reuseReceiptAccepted && recordEvents {
		recordReuseAdmitted(database, req)
	}
	return outcome
}

// rollbackRejectedReuseRequest returns true once every claim has been
// settled. A requeued claim records one reuse.submit_failed event so the
// existing reuse backoff applies to repeated destination rejections.
func rollbackRejectedReuseRequest(database *sql.DB, req db.PendingReuseJobsRequest, reason string, recordEvents bool) bool {
	ok := true
	for _, claim := range req.Claims {
		outcome, err := db.RollbackRejectedReuseClaim(database, req.LaunchID, claim, reason)
		if err == nil && (outcome == db.ReuseRollbackRequeued || outcome == db.ReuseRollbackNeutralized) {
			err = db.CloseJobRentalAdmissionReuseRejected(database, claim.JobID, claim.AttemptID, req.RequestID)
		}
		if err != nil {
			ok = false
			slog.Warn("roll back and settle rejected reuse claim", "component", "reuse",
				"instance", req.LaunchID, "request_id", req.RequestID, "job_id", claim.JobID, "attempt_id", claim.AttemptID, "error", err)
			continue
		}
		slog.Info("reuse jobs request rejected by destination", "component", "reuse",
			"instance", req.LaunchID, "request_id", req.RequestID, "job_id", claim.JobID,
			"attempt_id", claim.AttemptID, "outcome", string(outcome), "reason", reason)
		if recordEvents && outcome == db.ReuseRollbackRequeued {
			_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind: db.EventReuseSubmitFailed,
				JobID:     claim.JobID,
				LaunchID:  req.LaunchID,
				ErrorText: reason,
			})
		}
	}
	return ok
}

// recordReuseAdmitted closes the reuse failure streak once the destination
// has actually admitted the claims (the autopilot records reuse.submit_ok
// at submit time only for an already confirmed receipt).
func recordReuseAdmitted(database *sql.DB, req db.PendingReuseJobsRequest) {
	for _, claim := range req.Claims {
		_ = db.InsertLifecycleEvent(database, &db.LifecycleEvent{
			EventKind: db.EventReuseSubmitOK,
			JobID:     claim.JobID,
			LaunchID:  req.LaunchID,
		})
	}
}

func ackRequestID(ack *controlplane.GraceCommandAck) string {
	if ack == nil {
		return ""
	}
	return ack.RequestID
}

// awaitReuseReceipt polls for the receiver's decision on a freshly published
// request for at most the configured grace-ack bound. It applies a decisive
// answer through the same reconciler as the asynchronous path and otherwise
// returns unknown, leaving the binding for later reconciliation.
func awaitReuseReceipt(ctx context.Context, database *sql.DB, store controlplane.GraceStore, req db.PendingReuseJobsRequest) reuseReceipt {
	if store == nil {
		return reuseReceiptUnknown
	}
	pollInterval, timeout := controlplane.GraceAckWaitBounds(ctx)
	waitCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(pollInterval)
	defer ticker.Stop()
	for {
		ack, found, err := checkGraceCommandAck(waitCtx, store, req.LaunchID, req.RequestID)
		if err == nil && found {
			return applyReuseJobsAck(database, req, ack, false)
		}
		if err != nil && waitCtx.Err() == nil {
			slog.Debug("poll reuse jobs request ack", "component", "reuse",
				"instance", req.LaunchID, "request_id", req.RequestID, "error", err)
		}
		select {
		case <-waitCtx.Done():
			return reuseReceiptUnknown
		case <-ticker.C:
		}
	}
}
