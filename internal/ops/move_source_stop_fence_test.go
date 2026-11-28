package ops

import (
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestMoveSourceStopR2RequiresExactReceiverFenceAndRunnerQuiescence(t *testing.T) {
	originalConfig, originalStore, originalSSH := loadQueueConfig, newInventoryQueueStore, appendQueueCommandSSH
	t.Cleanup(func() {
		loadQueueConfig, newInventoryQueueStore, appendQueueCommandSSH = originalConfig, originalStore, originalSSH
	})
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{"host-alpha": {QueueTransport: queueTransportR2Pull}}}, nil
	}
	store := &fakeInventoryQueueStore{objects: map[string][]byte{}}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	appendQueueCommandSSH = func(string, opsqueue.QueueCommand, opsqueue.AppendCommandOptions) error {
		t.Fatal("configured R2 host must not receive an SSH stop")
		return nil
	}
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "true", "source")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("source attempt: %+v, %v", job, err)
	}
	sourceRun := *job.LatestRunID
	intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{JobID: jobID, TargetKind: db.MoveTargetExisting, TargetHost: "host-beta"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateMoveTargetAttempt(database, intent.ID, jobID, "host-beta", nil, db.StatusQueued); err != nil {
		t.Fatal(err)
	}
	if err := db.ConfirmMoveTargetAccepted(database, intent.ID, "accepted"); err != nil {
		t.Fatal(err)
	}
	stateKey, err := inventoryqueue.StateKey("host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	publishState := func(state opsqueue.RunnerState) {
		t.Helper()
		state.UpdatedAt = time.Now().Unix()
		bytes, err := json.Marshal(inventoryqueue.State{Version: inventoryqueue.Version, Host: "host-alpha", UpdatedAt: time.Now(), Runner: state})
		if err != nil {
			t.Fatal(err)
		}
		store.objects[stateKey] = bytes
	}
	publishState(opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersionCancelAttempt - 1})
	if err := DeliverMoveInventorySourceStops(database, "host-alpha", time.Second); err == nil {
		t.Fatal("old receiver accepted versioned exact stop")
	}
	if len(store.objects) != 1 {
		t.Fatal("protocol gate published an unsupported command")
	}
	publishState(opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersionCancelAttempt,
		Pending: []int64{jobID}, PendingRuns: map[string]int64{fmt.Sprint(jobID): sourceRun}})
	store.putError = fmt.Errorf("temporary publish failure")
	if err := DeliverMoveInventorySourceStops(database, "host-alpha", time.Second); err == nil {
		t.Fatal("transport failure swallowed")
	}
	store.putError = nil
	if err := DeliverMoveInventorySourceStops(database, "host-alpha", time.Second); err != nil {
		t.Fatal(err)
	}
	pending, err := db.ListPendingMoveInventorySourceStops(database, "host-alpha")
	if err != nil || len(pending) != 1 || pending[0].PublishedAt == nil || pending[0].FenceObservedAt != nil {
		t.Fatalf("publication was mistaken for application: %+v, %v", pending, err)
	}
	reopened, err := db.OpenForReading()
	if err != nil {
		t.Fatal(err)
	}
	persisted, readErr := db.ListPendingMoveInventorySourceStops(reopened, "host-alpha")
	_ = reopened.Close()
	if readErr != nil || len(persisted) != 1 || persisted[0].RunID != sourceRun || persisted[0].FenceObservedAt != nil {
		t.Fatalf("fresh DB handle lost unacknowledged stop: %+v, %v", persisted, readErr)
	}
	var exactRequests int
	for key, data := range store.objects {
		if key == stateKey {
			continue
		}
		var request inventoryqueue.Request
		if err := json.Unmarshal(data, &request); err != nil {
			t.Fatal(err)
		}
		if request.Command.Op != opsqueue.OpCancelAttempt || request.Command.JobID != jobID || request.Command.RunID != sourceRun {
			t.Fatalf("wrong source stop published: %+v", request.Command)
		}
		exactRequests++
	}
	if exactRequests != 1 {
		t.Fatalf("exact requests=%d, want one", exactRequests)
	}
	publishState(opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersionCancelAttempt,
		CanceledAttempts: map[string]opsqueue.RunnerCanceledAttempt{fmt.Sprint(sourceRun): {JobID: jobID + 1, RunID: sourceRun}},
		Running:          map[string]opsqueue.RunnerJobState{fmt.Sprint(jobID): {RunID: sourceRun}}})
	if err := DeliverMoveInventorySourceStops(database, "host-alpha", time.Second); err != nil {
		t.Fatal(err)
	}
	pending, _ = db.ListPendingMoveInventorySourceStops(database, "host-alpha")
	if len(pending) != 1 || pending[0].FenceObservedAt != nil {
		t.Fatalf("wrong job binding acknowledged source: %+v", pending)
	}
	publishState(opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersionCancelAttempt,
		CanceledAttempts: map[string]opsqueue.RunnerCanceledAttempt{fmt.Sprint(sourceRun): {JobID: jobID, RunID: sourceRun}},
		Running:          map[string]opsqueue.RunnerJobState{fmt.Sprint(jobID): {RunID: sourceRun}}})
	if err := DeliverMoveInventorySourceStops(database, "host-alpha", time.Second); err != nil {
		t.Fatal(err)
	}
	pending, _ = db.ListPendingMoveInventorySourceStops(database, "host-alpha")
	if len(pending) != 1 || pending[0].FenceObservedAt == nil || pending[0].RunningAbsentAt != nil {
		t.Fatalf("running source treated as physically stopped: %+v", pending)
	}
	publishState(opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersionCancelAttempt,
		CanceledAttempts: map[string]opsqueue.RunnerCanceledAttempt{fmt.Sprint(sourceRun): {JobID: jobID, RunID: sourceRun}}})
	if err := DeliverMoveInventorySourceStops(database, "host-alpha", time.Second); err != nil {
		t.Fatal(err)
	}
	pending, err = db.ListPendingMoveInventorySourceStops(database, "host-alpha")
	if err != nil || len(pending) != 0 {
		t.Fatalf("exact fenced source remains retryable after quiescence: %+v, %v", pending, err)
	}
}
