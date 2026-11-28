package ops

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/r2"
)

type publishedInboxRequest struct {
	raw     []byte
	request inventoryqueue.Request
}

// newInboxRequests returns the inbox requests published since the keys in
// seen, and adds them to seen.
func newInboxRequests(t *testing.T, store *fakeInventoryQueueStore, seen map[string]bool) []publishedInboxRequest {
	t.Helper()
	var out []publishedInboxRequest
	for key, data := range store.objects {
		if !strings.Contains(key, "/inbox/") || seen[key] {
			continue
		}
		seen[key] = true
		var request inventoryqueue.Request
		if err := json.Unmarshal(data, &request); err != nil {
			t.Fatal(err)
		}
		out = append(out, publishedInboxRequest{raw: data, request: request})
	}
	return out
}

func marshalForComparison(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// The manual dispatch path (QueueJobToRemote -> appendJobToQueueWithSourceManifest,
// which `weft job move` uses for a host destination) still publishes exactly
// NewAddCommand of the admitted entry: no hold, no move intent, the ordinary
// protocol stamp. The automatic destination publishes the same entry held
// for its intent at protocol 7, and never reaches an older receiver.
func TestManualMoveAddIsUnchangedAndOnlyAutomaticTargetsAreHeld(t *testing.T) {
	database, store, _ := setupR2QueueNeeds(t)
	jobID, err := RecordQueuedJob(database, QueueJobParams{Host: "host-alpha", WorkingDir: t.TempDir(), Command: "python train.py"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobBackend(database, jobID, db.BackendQueueRunner); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("load job: %+v, %v", job, err)
	}
	noR2 := func() (*r2.Client, error) { return nil, errors.New("unexpected R2 client") }
	current := &opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersion}
	seen := map[string]bool{}

	if err := appendJobToQueueWithSourceManifest(database, job, time.Second, "", "", nil, current, noR2); err != nil {
		t.Fatalf("manual dispatch: %v", err)
	}
	manual := newInboxRequests(t, store, seen)
	if len(manual) != 1 {
		t.Fatalf("manual dispatch published %d requests, want 1", len(manual))
	}
	for _, field := range []string{"held_for_move_intent_id", "move_intent_id"} {
		if bytes.Contains(manual[0].raw, []byte(field)) {
			t.Fatalf("manual add carries %s: %s", field, manual[0].raw)
		}
	}
	entry, err := admittedQueueEntry(database, job, time.Second, "", "", nil, current, noR2)
	if err != nil {
		t.Fatal(err)
	}
	want, got := opsqueue.NewAddCommand(entry), manual[0].request.Command
	want.Timestamp, got.Timestamp = "", ""
	if wantJSON, gotJSON := marshalForComparison(t, want), marshalForComparison(t, got); !bytes.Equal(wantJSON, gotJSON) {
		t.Fatalf("manual add changed:\n got %s\nwant %s", gotJSON, wantJSON)
	}
	if got.Op != opsqueue.OpAdd || got.ProtocolVersion != opsqueue.RequiredQueueProtocolVersion(job.RequestedGPUCapacityGB()) || got.Job == nil {
		t.Fatalf("manual add = %+v", got)
	}

	// Positive control: the automatic destination is that same entry, held.
	const intentID = int64(41)
	if err := appendHeldMoveTargetToQueue(database, job, time.Second, "", current, noR2, intentID); err != nil {
		t.Fatalf("held dispatch: %v", err)
	}
	held := newInboxRequests(t, store, seen)
	if len(held) != 1 {
		t.Fatalf("held dispatch published %d requests, want 1", len(held))
	}
	heldCmd := held[0].request.Command
	if heldCmd.Op != opsqueue.OpAdd || heldCmd.ProtocolVersion != opsqueue.QueueProtocolVersionMoveHandoff ||
		heldCmd.MoveIntentID != intentID || heldCmd.Job == nil || heldCmd.Job.HeldForMoveIntentID != intentID {
		t.Fatalf("held add = %+v", heldCmd)
	}
	heldJob, manualJob := *heldCmd.Job, *got.Job
	heldJob.HeldForMoveIntentID = 0
	if heldJSON, manualJSON := marshalForComparison(t, heldJob), marshalForComparison(t, manualJob); !bytes.Equal(heldJSON, manualJSON) {
		t.Fatalf("held entry differs from the manual entry beyond the hold:\n held %s\nmanual %s", heldJSON, manualJSON)
	}

	// A receiver older than protocol 7 never sees a held add, and a held
	// dispatch without a move intent publishes nothing.
	older := &opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersionCancelAttempt}
	if err := appendHeldMoveTargetToQueue(database, job, time.Second, "", older, noR2, intentID); err == nil {
		t.Fatal("held add was published to a protocol-6 receiver")
	}
	if err := QueueHeldMoveTargetToRemote(database, job, 0, time.Second); err == nil {
		t.Fatal("held dispatch accepted a missing move intent")
	}
	if extra := newInboxRequests(t, store, seen); len(extra) != 0 {
		t.Fatalf("refused held dispatches published %d requests", len(extra))
	}
}
