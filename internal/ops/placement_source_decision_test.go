package ops

import (
	"strings"
	"testing"
	"time"
)

// queuedReceiverHandoff is a compatible, receiver-observed queued source with a
// distinct destination attempt that has not yet been accepted.
func queuedReceiverHandoff() AutomaticHandoffInput {
	return AutomaticHandoffInput{
		SourceProtocol:       SourceProtocolCompatible,
		SourceOwnership:      SourceOwnershipQueued,
		OwnershipEvidence:    SourceEvidenceReceiver,
		SourceAttemptID:      10,
		DestinationAttemptID: 11,
	}
}

func TestDecideAutomaticHandoffRules(t *testing.T) {
	now := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	tests := []struct {
		name             string
		edit             func(in *AutomaticHandoffInput)
		want             HandoffAction
		reason           string
		awaitProcessStop bool
		boundExceeded    bool
	}{
		{
			name: "unknown protocol waits",
			edit: func(in *AutomaticHandoffInput) {
				in.SourceProtocol = SourceProtocolUnknown
				in.DestinationQueueAccepted = true
			},
			want:   HandoffWait,
			reason: "protocol status unknown",
		},
		{
			name: "incompatible protocol waits without ssh kill",
			edit: func(in *AutomaticHandoffInput) {
				in.SourceProtocol = SourceProtocolIncompatible
				in.DestinationQueueAccepted = true
			},
			want:   HandoffWait,
			reason: "no SSH kill fallback",
		},
		{
			name: "protocol checked before running source wins",
			edit: func(in *AutomaticHandoffInput) {
				in.SourceProtocol = SourceProtocolUnknown
				in.SourceOwnership = SourceOwnershipRunning
			},
			want:   HandoffWait,
			reason: "protocol status unknown",
		},
		{
			name: "unknown ownership waits",
			edit: func(in *AutomaticHandoffInput) {
				in.SourceOwnership = SourceOwnershipUnknown
				in.DestinationQueueAccepted = true
			},
			want:   HandoffWait,
			reason: "source ownership status unknown",
		},
		{
			name: "local queued label is not no-start proof",
			edit: func(in *AutomaticHandoffInput) {
				in.OwnershipEvidence = SourceEvidenceLocalLabel
				in.DestinationQueueAccepted = true
			},
			want:   HandoffWait,
			reason: "local queued label is not no-start proof",
		},
		{
			name: "missing remote row is not no-start proof",
			edit: func(in *AutomaticHandoffInput) {
				in.SourceOwnership = SourceOwnershipAbsentProven
				in.OwnershipEvidence = SourceEvidenceMissingRemoteRow
				in.DestinationQueueAccepted = true
			},
			want:   HandoffWait,
			reason: "missing remote row is not no-start proof",
		},
		{
			name: "missing evidence origin waits",
			edit: func(in *AutomaticHandoffInput) {
				in.OwnershipEvidence = SourceEvidenceNone
				in.DestinationQueueAccepted = true
			},
			want:   HandoffWait,
			reason: "no receiver evidence",
		},
		{
			name: "destination without own attempt waits",
			edit: func(in *AutomaticHandoffInput) {
				in.DestinationAttemptID = in.SourceAttemptID
				in.DestinationQueueAccepted = true
			},
			want:   HandoffWait,
			reason: "destination attempt identity status unknown",
		},
		{
			name: "destination without attempt waits",
			edit: func(in *AutomaticHandoffInput) {
				in.DestinationAttemptID = 0
				in.DestinationQueueAccepted = true
			},
			want:   HandoffWait,
			reason: "needs its own attempt",
		},
		{
			name: "source preserved until destination accepts",
			edit: func(in *AutomaticHandoffInput) {
				in.DestinationQueueAccepted = false
			},
			want:   HandoffWait,
			reason: "destination queue acceptance status unknown",
		},
		{
			name: "running source before commit wins",
			edit: func(in *AutomaticHandoffInput) {
				in.SourceOwnership = SourceOwnershipRunning
				in.DestinationQueueAccepted = true
			},
			want:   HandoffSourceWins,
			reason: "source keeps running",
		},
		{
			name: "accepted destination with queued source",
			edit: func(in *AutomaticHandoffInput) {
				in.DestinationQueueAccepted = true
			},
			want:   HandoffAcceptDestination,
			reason: "destination attempt 11 accepted",
		},
		{
			name: "accepted destination with absent source",
			edit: func(in *AutomaticHandoffInput) {
				in.SourceOwnership = SourceOwnershipAbsentProven
				in.DestinationQueueAccepted = true
			},
			want:   HandoffAcceptDestination,
			reason: "accepted its queue entry",
		},
		{
			name: "committed without fence waits",
			edit: func(in *AutomaticHandoffInput) {
				in.DestinationQueueAccepted = true
				in.HandoffCommitted = true
				in.ProcessStopObserved = true
			},
			want:   HandoffWait,
			reason: "fence status unknown",
		},
		{
			name: "committed with fence retires and awaits physical stop",
			edit: func(in *AutomaticHandoffInput) {
				in.DestinationQueueAccepted = true
				in.HandoffCommitted = true
				in.ReceiverFenceObserved = true
			},
			want:             HandoffRetireSource,
			reason:           "physical process stop status unknown",
			awaitProcessStop: true,
		},
		{
			name: "committed with fence and stop retires",
			edit: func(in *AutomaticHandoffInput) {
				in.DestinationQueueAccepted = true
				in.HandoffCommitted = true
				in.ReceiverFenceObserved = true
				in.ProcessStopObserved = true
			},
			want:   HandoffRetireSource,
			reason: "exact receiver fence observed",
		},
		{
			name: "running source after commit is never killed",
			edit: func(in *AutomaticHandoffInput) {
				in.SourceOwnership = SourceOwnershipRunning
				in.DestinationQueueAccepted = true
				in.HandoffCommitted = true
				in.ReceiverFenceObserved = true
			},
			want:   HandoffWait,
			reason: "never kills running work",
		},
		{
			name: "unknown ownership after commit waits even with fence",
			edit: func(in *AutomaticHandoffInput) {
				in.OwnershipEvidence = SourceEvidenceLocalLabel
				in.DestinationQueueAccepted = true
				in.HandoffCommitted = true
				in.ReceiverFenceObserved = true
			},
			want:   HandoffWait,
			reason: "source ownership status unknown after handoff commit",
		},
		{
			name: "wait bound is reported but stays a wait",
			edit: func(in *AutomaticHandoffInput) {
				in.SourceOwnership = SourceOwnershipUnknown
				in.DestinationQueueAccepted = true
				in.WaitingSince = now.Add(-2 * time.Hour)
				in.Now = now
				in.MaxWait = time.Hour
			},
			want:          HandoffWait,
			reason:        "wait bound 1h0m0s exceeded",
			boundExceeded: true,
		},
		{
			name: "wait within bound",
			edit: func(in *AutomaticHandoffInput) {
				in.SourceOwnership = SourceOwnershipUnknown
				in.WaitingSince = now.Add(-time.Minute)
				in.Now = now
				in.MaxWait = time.Hour
			},
			want:   HandoffWait,
			reason: "source ownership status unknown",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			in := queuedReceiverHandoff()
			tt.edit(&in)
			got := DecideAutomaticHandoff(in)
			if got.Action != tt.want {
				t.Fatalf("action = %q, want %q (reason %q)", got.Action, tt.want, got.Reason)
			}
			if !strings.Contains(got.Reason, tt.reason) {
				t.Fatalf("reason = %q, want it to mention %q", got.Reason, tt.reason)
			}
			if got.AwaitProcessStop != tt.awaitProcessStop {
				t.Fatalf("await process stop = %v, want %v", got.AwaitProcessStop, tt.awaitProcessStop)
			}
			if got.WaitBoundExceeded != tt.boundExceeded {
				t.Fatalf("wait bound exceeded = %v, want %v", got.WaitBoundExceeded, tt.boundExceeded)
			}
		})
	}
}

// TestDecideAutomaticHandoffInvariants enumerates every evidence combination
// and checks the safety rules hold for each.
func TestDecideAutomaticHandoffInvariants(t *testing.T) {
	protocols := []SourceProtocolState{SourceProtocolUnknown, SourceProtocolCompatible, SourceProtocolIncompatible, ""}
	ownerships := []SourceOwnershipState{SourceOwnershipUnknown, SourceOwnershipQueued, SourceOwnershipRunning, SourceOwnershipAbsentProven, ""}
	evidences := []SourceOwnershipEvidence{SourceEvidenceNone, SourceEvidenceReceiver, SourceEvidenceLocalLabel, SourceEvidenceMissingRemoteRow}
	destinations := []int64{0, 10, 11}
	bools := []bool{false, true}
	checked := 0
	for _, protocol := range protocols {
		for _, ownership := range ownerships {
			for _, evidence := range evidences {
				for _, destination := range destinations {
					for _, accepted := range bools {
						for _, committed := range bools {
							for _, fenced := range bools {
								for _, stopped := range bools {
									in := AutomaticHandoffInput{
										SourceProtocol:           protocol,
										SourceOwnership:          ownership,
										OwnershipEvidence:        evidence,
										SourceAttemptID:          10,
										DestinationAttemptID:     destination,
										DestinationQueueAccepted: accepted,
										HandoffCommitted:         committed,
										ReceiverFenceObserved:    fenced,
										ProcessStopObserved:      stopped,
									}
									checkHandoffInvariants(t, in, DecideAutomaticHandoff(in))
									checked++
								}
							}
						}
					}
				}
			}
		}
	}
	if checked != 4*5*4*3*2*2*2*2 {
		t.Fatalf("checked %d combinations", checked)
	}
}

func checkHandoffInvariants(t *testing.T, in AutomaticHandoffInput, got AutomaticHandoffDecision) {
	t.Helper()
	if got.Reason == "" {
		t.Fatalf("%+v: decision %q has no reason", in, got.Action)
	}
	receiver := in.OwnershipEvidence == SourceEvidenceReceiver
	ownDestination := in.DestinationAttemptID > 0 && in.DestinationAttemptID != in.SourceAttemptID
	if in.SourceProtocol != SourceProtocolCompatible && got.Action != HandoffWait {
		t.Fatalf("%+v: protocol %q produced %q, want wait", in, in.SourceProtocol, got.Action)
	}
	if !receiver && got.Action != HandoffWait {
		t.Fatalf("%+v: non-receiver evidence produced %q", in, got.Action)
	}
	if got.Action == HandoffWait && in.SourceProtocol != SourceProtocolIncompatible && !strings.Contains(got.Reason, "status unknown") {
		t.Fatalf("%+v: wait reason %q lacks status unknown", in, got.Reason)
	}
	switch got.Action {
	case HandoffWait:
	case HandoffSourceWins:
		if in.HandoffCommitted || in.SourceOwnership != SourceOwnershipRunning || !ownDestination {
			t.Fatalf("%+v: source wins without a running source before commit", in)
		}
	case HandoffAcceptDestination:
		if in.HandoffCommitted || !in.DestinationQueueAccepted || !ownDestination {
			t.Fatalf("%+v: destination accepted without positive acceptance or own attempt", in)
		}
		if in.SourceOwnership != SourceOwnershipQueued && in.SourceOwnership != SourceOwnershipAbsentProven {
			t.Fatalf("%+v: destination accepted with source %q", in, in.SourceOwnership)
		}
	case HandoffRetireSource:
		if !in.HandoffCommitted || !in.ReceiverFenceObserved || !ownDestination {
			t.Fatalf("%+v: source retired without commit and exact fence", in)
		}
		if in.SourceOwnership == SourceOwnershipRunning {
			t.Fatalf("%+v: automatic movement retired a running source", in)
		}
		if got.AwaitProcessStop == in.ProcessStopObserved {
			t.Fatalf("%+v: await process stop = %v with stop observed %v", in, got.AwaitProcessStop, in.ProcessStopObserved)
		}
	default:
		t.Fatalf("%+v: unknown action %q", in, got.Action)
	}
}
