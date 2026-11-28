package main

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/controlplane"
)

func checkpointSettlementRecord(t *testing.T, instanceID int64) controlplane.AllocationCheckpoint {
	t.Helper()
	artifactKey, err := controlplane.AllocationCheckpointArtifactKey(instanceID, "hold_settlement")
	if err != nil {
		t.Fatal(err)
	}
	return controlplane.AllocationCheckpoint{
		Schema: controlplane.AllocationCheckpointSchema, ID: "hold_settlement", InstanceID: instanceID,
		ProducerJobID: 91, ProducerRunID: 1, GPUUUIDs: []string{"GPU-settlement"},
		ArtifactSHA256: strings.Repeat("a", 64), ArtifactR2Key: artifactKey,
		SourceSHA256: strings.Repeat("b", 64), CreatedAtUnix: time.Now().Add(-2 * time.Minute).Unix(),
		ExpiresAtUnix: time.Now().Add(time.Minute).Unix(), State: "held",
	}
}

func TestCheckpointSelectedButUnacknowledgedRequestIsRejected(t *testing.T) {
	store := installFakeGraceStore(t)
	checkpoint := checkpointSettlementRecord(t, 9731)
	// Selection precedes artifact preparation; it is not an acknowledgment.
	checkpoint.State = "continued"
	checkpoint.ConsumerJobID, checkpoint.ConsumerRunID = 92, 2
	checkpoint.DecisionRequestID = "selected"
	prefix, err := controlplane.AllocationCheckpointRequestsPrefix(checkpoint.InstanceID, checkpoint.ID)
	if err != nil {
		t.Fatal(err)
	}
	store.objects[prefix+"selected.json"] = `{"request_id":"selected"}`
	if count, err := rejectCheckpointRequests("bucket", checkpoint, "artifact preparation failed"); err != nil || count != 1 {
		t.Fatalf("selected request not settled: count=%d err=%v", count, err)
	}
	for _, key := range []string{
		"allocation-checkpoints/9731/hold_settlement/acks/selected.json",
		controlplane.GraceCommandAckKey(checkpoint.InstanceID, "selected"),
	} {
		var ack controlplane.GraceCommandAck
		if err := json.Unmarshal([]byte(store.objects[key]), &ack); err != nil {
			t.Fatal(err)
		}
		if ack.Accepted || ack.RequestID != "selected" {
			t.Fatalf("unexpected selected request acknowledgment: %+v", ack)
		}
	}
}

// These admission tests do not publish best-effort phase markers. Hold the
// existing writer gate and supersede queued writes before releasing it.
func fenceCheckpointPhaseWrites(t *testing.T) {
	t.Helper()
	phaseWriteSerial.Lock()
	t.Cleanup(func() {
		phaseWriteGeneration.Add(1)
		phaseWriteSerial.Unlock()
	})
}

func TestCheckpointExpirySettlesEveryUndecidedRequest(t *testing.T) {
	store := installFakeGraceStore(t)
	fenceCheckpointPhaseWrites(t)
	checkpoint := checkpointSettlementRecord(t, 9732)
	checkpoint.ExpiresAtUnix = time.Now().Add(-time.Minute).Unix()
	prefix, err := controlplane.AllocationCheckpointRequestsPrefix(checkpoint.InstanceID, checkpoint.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, requestID := range []string{"first", "second"} {
		store.objects[prefix+requestID+".json"] = `{"request_id":"` + requestID + `"}`
	}
	jobs, err := awaitAllocationCheckpoint(checkpoint, nil, jobSequenceConfig{
		InstanceID: checkpoint.InstanceID, R2Bucket: "bucket",
		StartTime: time.Now().Add(-2 * time.Minute), MaxTime: time.Hour,
	})
	if err != nil || len(jobs) != 0 {
		t.Fatalf("expired checkpoint result: jobs=%v err=%v", jobs, err)
	}
	for _, requestID := range []string{"first", "second"} {
		ack, exists := store.ack(t, checkpoint.InstanceID, requestID)
		if !exists || ack.Accepted || ack.RequestID != requestID {
			t.Fatalf("expired request %s not rejected: %+v", requestID, ack)
		}
	}
}

func TestCheckpointTeardownDiscoversNestedRecordsWithNativeRclone(t *testing.T) {
	if testing.Short() {
		t.Skip("native rclone filesystem integration")
	}
	if _, err := exec.LookPath("rclone"); err != nil {
		t.Skip("rclone is not installed")
	}
	resetGraceJobDecisions(t)
	root := t.TempDir()
	configPath := filepath.Join(root, "rclone.conf")
	storeRoot := filepath.Join(root, "store")
	if err := os.Mkdir(storeRoot, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(configPath, []byte("[r2]\ntype = alias\nremote = "+storeRoot+"\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("RCLONE_CONFIG", configPath)
	checkpoint := checkpointSettlementRecord(t, 9733)
	checkpoint.State = "expired"
	statusKey, err := controlplane.AllocationCheckpointKey(checkpoint.InstanceID, checkpoint.ID)
	if err != nil {
		t.Fatal(err)
	}
	requestKey, err := controlplane.AllocationCheckpointDecisionKey(checkpoint.InstanceID, checkpoint.ID, "native_loser")
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	for key, data := range map[string][]byte{statusKey: body, requestKey: []byte(`{"request_id":"native_loser"}`)} {
		filename := filepath.Join(storeRoot, "bucket", filepath.FromSlash(key))
		if err := os.MkdirAll(filepath.Dir(filename), 0700); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filename, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	if count := rejectUnadmittedJobRequests("bucket", checkpoint.InstanceID, "native teardown"); count != 1 {
		t.Fatalf("nested checkpoint request was not discovered: rejected=%d", count)
	}
	checkpointAck, err := controlplane.AllocationCheckpointAckKey(checkpoint.InstanceID, checkpoint.ID, "native_loser")
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{checkpointAck, controlplane.GraceCommandAckKey(checkpoint.InstanceID, "native_loser")} {
		body, err := os.ReadFile(filepath.Join(storeRoot, "bucket", filepath.FromSlash(key)))
		if err != nil {
			t.Fatal(err)
		}
		var ack controlplane.GraceCommandAck
		if err := json.Unmarshal(body, &ack); err != nil {
			t.Fatal(err)
		}
		if ack.Accepted || ack.RequestID != "native_loser" {
			t.Fatalf("native teardown acknowledgment: %+v", ack)
		}
	}
}

func TestCheckpointDenySettlesOtherRequests(t *testing.T) {
	store := installFakeGraceStore(t)
	fenceCheckpointPhaseWrites(t)
	checkpoint := checkpointSettlementRecord(t, 9734)
	prefix, err := controlplane.AllocationCheckpointRequestsPrefix(checkpoint.InstanceID, checkpoint.ID)
	if err != nil {
		t.Fatal(err)
	}
	decision := controlplane.AllocationCheckpointDecision{
		Schema: controlplane.AllocationCheckpointDecisionSchema, RequestID: "a_deny",
		CheckpointID: checkpoint.ID, ArtifactSHA256: checkpoint.ArtifactSHA256,
		GPUUUIDs: checkpoint.GPUUUIDs, Action: "deny",
	}
	body, err := json.Marshal(decision)
	if err != nil {
		t.Fatal(err)
	}
	store.objects[prefix+"a_deny.json"] = string(body)
	store.objects[prefix+"z_loser.json"] = `{"request_id":"z_loser"}`
	jobs, err := awaitAllocationCheckpoint(checkpoint, nil, jobSequenceConfig{
		InstanceID: checkpoint.InstanceID, R2Bucket: "bucket",
		StartTime: time.Now(), MaxTime: time.Hour,
	})
	if err != nil || len(jobs) != 0 {
		t.Fatalf("denied checkpoint result: jobs=%v err=%v", jobs, err)
	}
	denial, exists := store.ack(t, checkpoint.InstanceID, decision.RequestID)
	if !exists || !denial.Accepted {
		t.Fatalf("explicit denial was not acknowledged: %+v", denial)
	}
	loser, exists := store.ack(t, checkpoint.InstanceID, "z_loser")
	if !exists || loser.Accepted {
		t.Fatalf("losing request was not rejected: %+v", loser)
	}
}

func TestCheckpointSettlementPreservesUnknownDecisionsAndContinuesOtherRequests(t *testing.T) {
	for _, failure := range []string{"malformed", "transport"} {
		t.Run(failure, func(t *testing.T) {
			store := installFakeGraceStore(t)
			checkpoint := checkpointSettlementRecord(t, 9735)
			prefix, err := controlplane.AllocationCheckpointRequestsPrefix(checkpoint.InstanceID, checkpoint.ID)
			if err != nil {
				t.Fatal(err)
			}
			unknownKey, err := controlplane.AllocationCheckpointAckKey(checkpoint.InstanceID, checkpoint.ID, "a_unknown")
			if err != nil {
				t.Fatal(err)
			}
			store.objects[prefix+"a_unknown.json"] = `{"request_id":"a_unknown"}`
			store.objects[prefix+"z_undecided.json"] = `{"request_id":"z_undecided"}`
			store.objects[unknownKey] = "unreadable evidence"
			if failure == "transport" {
				store.failGet = func(key string) bool { return key == unknownKey }
			}
			count, err := rejectCheckpointRequests("bucket", checkpoint, "teardown")
			if err == nil || count != 1 {
				t.Fatalf("independent settlement result: count=%d err=%v", count, err)
			}
			if store.objects[unknownKey] != "unreadable evidence" {
				t.Fatal("unknown checkpoint decision was overwritten")
			}
			if _, exists := store.objects[controlplane.GraceCommandAckKey(checkpoint.InstanceID, "a_unknown")]; exists {
				t.Fatal("unknown decision manufactured a command acknowledgment")
			}
			ack, exists := store.ack(t, checkpoint.InstanceID, "z_undecided")
			if !exists || ack.Accepted {
				t.Fatalf("independent undecided request was not rejected: %+v", ack)
			}
		})
	}
}

func TestCheckpointPublishedAdmissionWithoutAcknowledgmentsRetainsCustody(t *testing.T) {
	store := installFakeGraceStore(t)
	checkpoint := checkpointSettlementRecord(t, 9736)
	checkpoint.State = "continued"
	checkpoint.ConsumerJobID, checkpoint.ConsumerRunID = 92, 2
	checkpoint.DecisionRequestID = "published"
	statusKey, err := controlplane.AllocationCheckpointKey(checkpoint.InstanceID, checkpoint.ID)
	if err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(checkpoint)
	if err != nil {
		t.Fatal(err)
	}
	store.objects[statusKey] = string(body)
	prefix, err := controlplane.AllocationCheckpointRequestsPrefix(checkpoint.InstanceID, checkpoint.ID)
	if err != nil {
		t.Fatal(err)
	}
	store.objects[prefix+"published.json"] = `{"request_id":"published"}`
	if count, err := rejectCheckpointRequests("bucket", checkpoint, "teardown"); count != 0 || err == nil {
		t.Fatalf("published admission lost custody: rejected=%d err=%v", count, err)
	}
	if _, exists := store.objects[controlplane.GraceCommandAckKey(checkpoint.InstanceID, "published")]; exists {
		t.Fatal("published admission was replaced by a synthetic rejection")
	}
	if store.objects[statusKey] != string(body) {
		t.Fatal("published checkpoint was changed")
	}
}
