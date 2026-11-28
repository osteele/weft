package ops

import (
	"fmt"
	"time"
)

// SourceProtocolState is the observed source receiver's queue protocol
// eligibility for exact source fencing. It is checked before destination
// admission and does not reverse destination-first cancellation order.
type SourceProtocolState string

const (
	SourceProtocolUnknown      SourceProtocolState = "unknown"
	SourceProtocolCompatible   SourceProtocolState = "compatible"
	SourceProtocolIncompatible SourceProtocolState = "incompatible"
)

// SourceOwnershipState is what the source reports about the exact job/run.
type SourceOwnershipState string

const (
	// SourceOwnershipUnknown means no usable ownership evidence.
	SourceOwnershipUnknown SourceOwnershipState = "unknown"

	// SourceOwnershipQueued means the exact run is queued and has not started.
	SourceOwnershipQueued SourceOwnershipState = "queued"

	// SourceOwnershipRunning means the exact run has started.
	SourceOwnershipRunning SourceOwnershipState = "running"

	// SourceOwnershipAbsentProven means the exact run is positively proven
	// neither queued nor started on the source.
	SourceOwnershipAbsentProven SourceOwnershipState = "absent_proven"
)

// SourceOwnershipEvidence names where the ownership state came from. Only a
// fresh exact receiver report is evidence; a local queued label or a missing
// remote row is never no-start proof.
type SourceOwnershipEvidence string

const (
	SourceEvidenceNone             SourceOwnershipEvidence = ""
	SourceEvidenceReceiver         SourceOwnershipEvidence = "receiver"
	SourceEvidenceLocalLabel       SourceOwnershipEvidence = "local_label"
	SourceEvidenceMissingRemoteRow SourceOwnershipEvidence = "missing_remote_row"
)

// HandoffAction is the next step of an automatic destination-first handoff.
type HandoffAction string

const (
	// HandoffWait is an operational wait: keep source authority and the
	// held destination queue entry, and observe again.
	HandoffWait HandoffAction = "wait"

	// HandoffSourceWins means the source started before the handoff
	// committed: cancel the destination entry and leave the source running.
	HandoffSourceWins HandoffAction = "source_wins"

	// HandoffAcceptDestination commits authority to the destination after it
	// positively accepted its queue entry while the source had not started.
	HandoffAcceptDestination HandoffAction = "accept_destination"

	// HandoffRetireSource retires the losing source after the handoff
	// committed and the exact receiver fence was observed.
	HandoffRetireSource HandoffAction = "retire_source"
)

// AutomaticHandoffInput is the complete evidence for one automatic handoff
// decision. Receiver fencing and physical process stop are separate
// observations.
type AutomaticHandoffInput struct {
	SourceProtocol    SourceProtocolState
	SourceOwnership   SourceOwnershipState
	OwnershipEvidence SourceOwnershipEvidence

	// SourceAttemptID is the original source attempt (0 when source-free).
	// DestinationAttemptID must be the destination's own, distinct attempt.
	SourceAttemptID      int64
	DestinationAttemptID int64

	// DestinationQueueAccepted is positive destination acceptance of its
	// queue entry. HandoffCommitted is durable resolution of authority to
	// the destination.
	DestinationQueueAccepted bool
	HandoffCommitted         bool

	// ReceiverFenceObserved is the exact receiver's published job/run fence.
	// ProcessStopObserved is independent evidence that the run's processes
	// are physically absent.
	ReceiverFenceObserved bool
	ProcessStopObserved   bool

	// WaitingSince, Now and MaxWait bound an operational wait. Exceeding the
	// bound never turns missing evidence into no-start proof.
	WaitingSince time.Time
	Now          time.Time
	MaxWait      time.Duration
}

// AutomaticHandoffDecision is the outcome of DecideAutomaticHandoff.
type AutomaticHandoffDecision struct {
	Action HandoffAction
	Reason string

	// AwaitProcessStop is set with HandoffRetireSource while physical stop
	// has not been observed: the source occupancy obligation stays open.
	AwaitProcessStop bool

	// WaitBoundExceeded is set with HandoffWait once the wait exceeded
	// MaxWait; the caller surfaces it for operator attention.
	WaitBoundExceeded bool
}

// DecideAutomaticHandoff decides the next step of an automatic,
// destination-first handoff of queued source work. It never authorizes
// killing running source work, never treats unknown or non-receiver evidence
// as no-start proof, and never falls back to an SSH kill for an old or
// unknown source protocol.
func DecideAutomaticHandoff(in AutomaticHandoffInput) AutomaticHandoffDecision {
	switch in.SourceProtocol {
	case SourceProtocolCompatible:
	case SourceProtocolIncompatible:
		return handoffWait(in, "source receiver protocol is too old for exact fencing; operational wait, no SSH kill fallback; source stop status unknown")
	default:
		return handoffWait(in, "source receiver protocol status unknown; operational wait, no SSH kill fallback")
	}
	if in.DestinationAttemptID <= 0 || in.DestinationAttemptID == in.SourceAttemptID {
		return handoffWait(in, "destination attempt identity status unknown: the destination needs its own attempt")
	}

	ownership, ownershipReason := receiverOwnership(in)
	if in.HandoffCommitted {
		switch ownership {
		case SourceOwnershipQueued, SourceOwnershipAbsentProven:
		case SourceOwnershipRunning:
			return handoffWait(in, "source run is running after handoff commit; automatic movement never kills running work; source retirement status unknown")
		default:
			return handoffWait(in, ownershipReason+" after handoff commit")
		}
		if !in.ReceiverFenceObserved {
			return handoffWait(in, "source receiver fence status unknown; retirement requires the exact receiver fence")
		}
		decision := AutomaticHandoffDecision{
			Action:           HandoffRetireSource,
			Reason:           "exact receiver fence observed after handoff commit",
			AwaitProcessStop: !in.ProcessStopObserved,
		}
		if decision.AwaitProcessStop {
			decision.Reason += "; physical process stop status unknown"
		}
		return decision
	}

	switch ownership {
	case SourceOwnershipRunning:
		return AutomaticHandoffDecision{
			Action: HandoffSourceWins,
			Reason: "source started before handoff commit; destination entry canceled, source keeps running",
		}
	case SourceOwnershipQueued, SourceOwnershipAbsentProven:
	default:
		return handoffWait(in, ownershipReason)
	}
	if !in.DestinationQueueAccepted {
		return handoffWait(in, "destination queue acceptance status unknown; source keeps authority")
	}
	return AutomaticHandoffDecision{
		Action: HandoffAcceptDestination,
		Reason: fmt.Sprintf("destination attempt %d accepted its queue entry before the source started", in.DestinationAttemptID),
	}
}

// receiverOwnership returns the ownership state only when it comes from the
// exact receiver; otherwise it returns SourceOwnershipUnknown and a reason
// containing "status unknown".
func receiverOwnership(in AutomaticHandoffInput) (SourceOwnershipState, string) {
	switch in.OwnershipEvidence {
	case SourceEvidenceReceiver:
	case SourceEvidenceLocalLabel:
		return SourceOwnershipUnknown, "a local queued label is not no-start proof; source ownership status unknown"
	case SourceEvidenceMissingRemoteRow:
		return SourceOwnershipUnknown, "a missing remote row is not no-start proof; source ownership status unknown"
	default:
		return SourceOwnershipUnknown, "no receiver evidence; source ownership status unknown"
	}
	switch in.SourceOwnership {
	case SourceOwnershipQueued, SourceOwnershipRunning, SourceOwnershipAbsentProven:
		return in.SourceOwnership, ""
	default:
		return SourceOwnershipUnknown, "source ownership status unknown"
	}
}

func handoffWait(in AutomaticHandoffInput, reason string) AutomaticHandoffDecision {
	decision := AutomaticHandoffDecision{Action: HandoffWait, Reason: reason}
	if in.MaxWait > 0 && !in.WaitingSince.IsZero() && !in.Now.IsZero() && in.Now.Sub(in.WaitingSince) >= in.MaxWait {
		decision.WaitBoundExceeded = true
		decision.Reason += fmt.Sprintf("; wait bound %s exceeded, operator attention required", in.MaxWait)
	}
	return decision
}
