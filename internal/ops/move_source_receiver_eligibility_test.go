package ops

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestRequireMoveSourceReceiverProtocol(t *testing.T) {
	originalConfig, originalStore := loadQueueConfig, newInventoryQueueStore
	t.Cleanup(func() { loadQueueConfig, newInventoryQueueStore = originalConfig, originalStore })
	loadQueueConfig = func() (*config.Config, error) {
		return &config.Config{Hosts: map[string]config.HostConfig{"source-host": {QueueTransport: queueTransportR2Pull}}}, nil
	}
	store := &fakeInventoryQueueStore{objects: map[string][]byte{}}
	newInventoryQueueStore = func() (inventoryQueueStore, error) { return store, nil }
	stateKey, err := inventoryqueue.StateKey("source-host")
	if err != nil {
		t.Fatal(err)
	}
	publish := func(version int, updatedAt time.Time) {
		t.Helper()
		state, err := json.Marshal(inventoryqueue.State{
			Version: inventoryqueue.Version, Host: "source-host", UpdatedAt: updatedAt,
			Runner: opsqueue.RunnerState{QueueProtocolVersion: version, UpdatedAt: updatedAt.Unix()},
		})
		if err != nil {
			t.Fatal(err)
		}
		store.objects[stateKey] = state
	}
	t.Run("protocol five refused", func(t *testing.T) {
		publish(opsqueue.QueueProtocolVersionCancelAttempt-1, time.Now())
		if err := RequireMoveSourceReceiverProtocol("source-host", time.Second); err == nil {
			t.Fatal("protocol-five source receiver was eligible")
		}
	})
	t.Run("protocol six accepted", func(t *testing.T) {
		publish(opsqueue.QueueProtocolVersionCancelAttempt, time.Now())
		if err := RequireMoveSourceReceiverProtocol("source-host", time.Second); err != nil {
			t.Fatalf("protocol-six source receiver refused: %v", err)
		}
	})
	t.Run("unknown state refused", func(t *testing.T) {
		delete(store.objects, stateKey)
		if err := RequireMoveSourceReceiverProtocol("source-host", time.Second); err == nil {
			t.Fatal("unobserved source receiver was eligible")
		}
	})
	t.Run("stale receiver refused", func(t *testing.T) {
		publish(opsqueue.QueueProtocolVersionCancelAttempt, time.Now().Add(-2*inventoryStateMaxAge))
		if err := RequireMoveSourceReceiverProtocol("source-host", time.Second); err == nil {
			t.Fatal("stale protocol-six observation admitted a move")
		}
	})
	t.Run("malformed state refused", func(t *testing.T) {
		store.objects[stateKey] = []byte(`{"version":`)
		if err := RequireMoveSourceReceiverProtocol("source-host", time.Second); err == nil {
			t.Fatal("malformed source observation admitted a move")
		}
	})
}
