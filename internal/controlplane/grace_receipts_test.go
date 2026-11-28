package controlplane

import (
	"context"
	"encoding/json"
	"testing"
)

// A receiver decision remains readable across repeated controller observations
// and retries of local persistence.
func TestCheckGraceCommandAckCanObserveDecisionRepeatedly(t *testing.T) {
	store := &fakeGraceStore{}
	ctx := context.Background()
	data, _ := json.Marshal(GraceCommandAck{RequestID: "r1", Kind: GraceCommandJobs, Accepted: false, Message: "busy"})
	store.objects = map[string][]byte{GraceCommandAckKey(9, "r1"): data}

	for i := 0; i < 2; i++ {
		ack, found, err := CheckGraceCommandAck(ctx, store, 9, "r1")
		if err != nil || !found || !ValidJobsAck(ack, "r1") || ack.Accepted {
			t.Fatalf("observation %d = %+v found=%v err=%v", i, ack, found, err)
		}
	}
	if ValidJobsAck(&GraceCommandAck{RequestID: "r2", Kind: GraceCommandJobs}, "r1") ||
		ValidJobsAck(&GraceCommandAck{RequestID: "r1", Kind: GraceCommandExtend}, "r1") ||
		ValidJobsAck(nil, "r1") {
		t.Fatal("ValidJobsAck accepted an acknowledgment for a different request or kind")
	}
	if _, found, err := CheckGraceCommandAck(ctx, store, 9, "missing"); err != nil || found {
		t.Fatalf("missing ack: found=%v err=%v, want absent without error", found, err)
	}
	store.objects[GraceCommandAckKey(9, "bad")] = []byte("{")
	if _, _, err := CheckGraceCommandAck(ctx, store, 9, "bad"); err == nil {
		t.Fatal("undecodable ack must be an error (unknown), not absence")
	}
}
