package ops

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/ssh"
)

// stallingInventoryStore serves the published runner state but stalls every
// queue publication until released, like an R2 write that never answers.
type stallingInventoryStore struct {
	state      *fakeInventoryQueueStore
	putEntered chan struct{}
	release    chan struct{}
	enterOnce  sync.Once
}

func (s *stallingInventoryStore) GetObject(ctx context.Context, key string) ([]byte, error) {
	return s.state.GetObject(ctx, key)
}

func (s *stallingInventoryStore) PutObject(context.Context, string, io.Reader, string) error {
	s.enterOnce.Do(func() { close(s.putEntered) })
	<-s.release
	return errors.New("injected stalled inventory publication")
}

// Runner liveness is persisted before later host-sync stages complete.
// Cancellation stops remaining reconciliation without discarding a positive
// observation or treating the host as unreachable.
func TestSyncHostRecordsRunnerObservationBeforeStalledStage(t *testing.T) {
	const host = "host-alpha"
	database := db.SetupTestDB(t)

	originalLoad, originalStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = originalLoad, originalStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{
			host: {QueueTransport: queueTransportR2Pull},
		}}, nil
	}
	mockSSHFunc(t, func(string, string) (string, string, int) {
		return "", "R2-pull host sync must not use SSH", 1
	})

	// A cleanup intent for a job that moved off this host is the first
	// stage of host sync, ahead of any dispatch reconciliation.
	jobID, err := db.RecordQueued(database, "host-beta", t.TempDir(), "true", "moved job")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.AddDeferredOperation(database, host, db.OpRemoveQueued, jobID, ""); err != nil {
		t.Fatal(err)
	}

	stateKey, err := inventoryqueue.StateKey(host)
	if err != nil {
		t.Fatal(err)
	}
	updatedAt := time.Now().Add(-2 * time.Second).Truncate(time.Second)
	encoded, err := json.Marshal(inventoryqueue.State{
		Version: inventoryqueue.Version, Host: host, UpdatedAt: updatedAt,
		AgentVersion: "agent-live",
		Runner:       opsqueue.RunnerState{QueueProtocolVersion: opsqueue.QueueProtocolVersion},
	})
	if err != nil {
		t.Fatal(err)
	}
	store := &stallingInventoryStore{
		state:      &fakeInventoryQueueStore{objects: map[string][]byte{stateKey: encoded}},
		putEntered: make(chan struct{}),
		release:    make(chan struct{}),
	}
	var releaseOnce sync.Once
	releaseStall := func() { releaseOnce.Do(func() { close(store.release) }) }
	t.Cleanup(releaseStall)
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	type outcome struct {
		result HostSyncResult
		err    error
	}
	done := make(chan outcome, 1)
	go func() {
		result, err := SyncHost(database, host, HostSyncOptions{
			Context: ctx, Mode: SyncModeFull, UseBatchSync: true, SkipSamples: true, Timeout: time.Second,
		}, nil)
		done <- outcome{result: result, err: err}
	}()

	select {
	case <-store.putEntered:
	case out := <-done:
		t.Fatalf("host sync returned before reaching the stalled stage: %+v, %v", out.result, out.err)
	case <-time.After(10 * time.Second):
		t.Fatal("host sync never reached the stalled queue publication")
	}

	// The stage is still stalled: the runner observation must already exist.
	state, err := db.GetHostAgentState(t.Context(), database, host)
	if err != nil {
		t.Fatal(err)
	}
	if state == nil || state.RunningObservedAt != updatedAt.Unix() || state.RunningVersion != "agent-live" {
		t.Fatalf("runner observation while a later stage is stalled = %+v, want running_observed_at=%d from the published state", state, updatedAt.Unix())
	}

	cancel()
	releaseStall()
	var out outcome
	select {
	case out = <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("host sync ignored cancellation after its stalled stage returned")
	}
	if out.err == nil || !errors.Is(out.err, context.Canceled) {
		t.Fatalf("canceled host sync err = %v, want an unknown-state cancellation", out.err)
	}
	if ssh.IsConnectionError(out.err.Error()) {
		t.Fatalf("canceled host sync reads as a connection failure: %v", out.err)
	}
	// Stopping did not erase the positive observation already recorded.
	state, err = db.GetHostAgentState(t.Context(), database, host)
	if err != nil || state == nil || state.RunningObservedAt != updatedAt.Unix() {
		t.Fatalf("runner observation after canceled sync = %+v, %v", state, err)
	}
}
