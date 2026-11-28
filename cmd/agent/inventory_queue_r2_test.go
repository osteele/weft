package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestInventoryQueueR2BridgeAppendsAcknowledgesAndPublishesState(t *testing.T) {
	dir := t.TempDir()
	now := time.Date(2026, 8, 23, 12, 0, 0, 0, time.UTC)
	request := inventoryqueue.Request{
		Version: inventoryqueue.Version, RequestID: "request-1", Host: "studio", CreatedAt: now,
		Command: opsqueue.NewPriorityCommand(42),
	}
	requestData, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	requestKey, _ := inventoryqueue.RequestKey("studio", "request-1")
	ackKey, _ := inventoryqueue.AckKey("studio", "request-1")
	objects := map[string]string{requestKey: string(requestData)}
	deleted := map[string]bool{}
	var lifecycle []string
	bridge := &inventoryQueueR2Bridge{
		bucket: "bucket", host: "studio",
		commandsFile: filepath.Join(dir, opsqueue.CommandsFileName()),
		stateFile:    filepath.Join(dir, opsqueue.StateFileName()),
		agentVersion: "test-version", now: func() time.Time { return now },
		get: func(_, key string) (string, error) { return objects[key], nil },
		put: func(_, key, data string) error {
			objects[key] = data
			if key == ackKey {
				lifecycle = append(lifecycle, "write ack")
			}
			return nil
		},
		list: func(_, _ string) ([]string, error) { return []string{"request-1.json"}, nil },
		delete: func(_, key string) error {
			if key == requestKey {
				lifecycle = append(lifecycle, "delete request")
			} else if key == ackKey {
				lifecycle = append(lifecycle, "delete ack")
			}
			delete(objects, key)
			deleted[key] = true
			return nil
		},
	}
	if err := bridge.publishState(); err != nil {
		t.Fatal(err)
	}
	if err := bridge.consumeInbox(); err != nil {
		t.Fatal(err)
	}
	commands, err := os.ReadFile(bridge.commandsFile)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(commands), `"op":"priority"`) || strings.Count(string(commands), `"op":"priority"`) != 1 || !strings.Contains(string(commands), `"job_id":42`) {
		t.Fatalf("unexpected command log: %s", commands)
	}
	if objects[ackKey] != "" || !deleted[ackKey] {
		t.Fatal("ack was not deleted after request deletion")
	}
	if !deleted[requestKey] {
		t.Fatal("request was not deleted after acknowledgement")
	}
	if got, want := strings.Join(lifecycle, ","), "write ack,delete request,delete ack"; got != want {
		t.Fatalf("request lifecycle = %q, want %q", got, want)
	}
	stateKey, _ := inventoryqueue.StateKey("studio")
	var state inventoryqueue.State
	if err := json.Unmarshal([]byte(objects[stateKey]), &state); err != nil {
		t.Fatal(err)
	}
	if state.Host != "studio" || state.AgentVersion != "test-version" || !state.UpdatedAt.Equal(now) {
		t.Fatalf("unexpected published state: %+v", state)
	}
}

func TestInventoryQueueR2BridgeDoesNotAppendAnAcknowledgedRequestAgain(t *testing.T) {
	dir := t.TempDir()
	request := inventoryqueue.Request{Version: inventoryqueue.Version, RequestID: "request-1", Host: "studio", Command: opsqueue.NewCancelCommand(42)}
	requestData, _ := json.Marshal(request)
	requestKey, _ := inventoryqueue.RequestKey("studio", "request-1")
	ackKey, _ := inventoryqueue.AckKey("studio", "request-1")
	ackData, _ := json.Marshal(inventoryqueue.Ack{Version: inventoryqueue.Version, RequestID: "request-1", Host: "studio", ProcessedAt: time.Now()})
	objects := map[string]string{requestKey: string(requestData), ackKey: string(ackData)}
	deleted := map[string]bool{}
	bridge := &inventoryQueueR2Bridge{
		bucket: "bucket", host: "studio", commandsFile: filepath.Join(dir, opsqueue.CommandsFileName()),
		stateFile: filepath.Join(dir, opsqueue.StateFileName()), now: time.Now,
		get:    func(_, key string) (string, error) { return objects[key], nil },
		put:    func(_, key, data string) error { objects[key] = data; return nil },
		list:   func(_, _ string) ([]string, error) { return []string{"request-1.json"}, nil },
		delete: func(_, key string) error { delete(objects, key); deleted[key] = true; return nil },
	}
	if err := bridge.consumeInbox(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(bridge.commandsFile); !os.IsNotExist(err) {
		t.Fatalf("acknowledged request was appended again: stat error %v", err)
	}
	if !deleted[requestKey] || !deleted[ackKey] {
		t.Fatalf("deleted request=%v ack=%v, want both deleted", deleted[requestKey], deleted[ackKey])
	}
}

func TestInventoryQueueR2BridgeProcessesInboxWhenStatePublishFails(t *testing.T) {
	dir := t.TempDir()
	request := inventoryqueue.Request{Version: inventoryqueue.Version, RequestID: "request-1", Host: "studio", Command: opsqueue.NewCancelCommand(42)}
	requestData, _ := json.Marshal(request)
	requestKey, _ := inventoryqueue.RequestKey("studio", "request-1")
	stateKey, _ := inventoryqueue.StateKey("studio")
	objects := map[string]string{requestKey: string(requestData)}
	bridge := &inventoryQueueR2Bridge{
		bucket: "bucket", host: "studio", commandsFile: filepath.Join(dir, opsqueue.CommandsFileName()),
		stateFile: filepath.Join(dir, opsqueue.StateFileName()), now: time.Now,
		get: func(_, key string) (string, error) { return objects[key], nil },
		put: func(_, key, data string) error {
			if key == stateKey {
				return os.ErrPermission
			}
			objects[key] = data
			return nil
		},
		list:   func(_, _ string) ([]string, error) { return []string{"request-1.json"}, nil },
		delete: func(_, key string) error { delete(objects, key); return nil },
	}
	if err := bridge.publishState(); err == nil {
		t.Fatal("publishState() succeeded, want injected state publication failure")
	}
	if err := bridge.consumeInbox(); err != nil {
		t.Fatalf("consumeInbox() after state failure: %v", err)
	}
	commands, err := os.ReadFile(bridge.commandsFile)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(commands), `"op":"cancel"`) {
		t.Fatalf("inbox request was not processed after state failure: %s", commands)
	}
}

func TestInventoryQueueR2BridgeAckDeleteFailureDoesNotReappend(t *testing.T) {
	dir := t.TempDir()
	request := inventoryqueue.Request{Version: inventoryqueue.Version, RequestID: "request-1", Host: "studio", Command: opsqueue.NewCancelCommand(42)}
	requestData, err := json.Marshal(request)
	if err != nil {
		t.Fatal(err)
	}
	requestKey, _ := inventoryqueue.RequestKey("studio", "request-1")
	ackKey, _ := inventoryqueue.AckKey("studio", "request-1")
	objects := map[string]string{requestKey: string(requestData)}
	requestListed := true
	bridge := &inventoryQueueR2Bridge{
		bucket: "bucket", host: "studio", commandsFile: filepath.Join(dir, opsqueue.CommandsFileName()),
		stateFile: filepath.Join(dir, opsqueue.StateFileName()), now: time.Now,
		get: func(_, key string) (string, error) { return objects[key], nil },
		put: func(_, key, data string) error { objects[key] = data; return nil },
		list: func(_, _ string) ([]string, error) {
			if requestListed {
				return []string{"request-1.json"}, nil
			}
			return nil, nil
		},
		delete: func(_, key string) error {
			if key == ackKey {
				return os.ErrPermission
			}
			delete(objects, key)
			if key == requestKey {
				requestListed = false
			}
			return nil
		},
	}
	if err := bridge.consumeInbox(); err == nil || !strings.Contains(err.Error(), "delete ack") {
		t.Fatalf("first consumeInbox() error = %v, want ack deletion error", err)
	}
	if objects[requestKey] != "" {
		t.Fatal("request remains after successful request deletion")
	}
	if err := bridge.consumeInbox(); err != nil {
		t.Fatalf("second consumeInbox(): %v", err)
	}
	commands, err := os.ReadFile(bridge.commandsFile)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(commands), `"op":"cancel"`); got != 1 {
		t.Fatalf("cancel command count = %d, want 1; commands: %s", got, commands)
	}
}

func TestInventoryQueueR2BridgePublishesWorkerEvidence(t *testing.T) {
	root := t.TempDir()
	queueDir := filepath.Join(root, "queue")
	if err := os.MkdirAll(queueDir, 0755); err != nil {
		t.Fatal(err)
	}
	state := opsqueue.RunnerState{Pending: []int64{43}, Running: map[string]opsqueue.RunnerJobState{"42": {RunID: 1042, StartedAt: 1_700_000_000}}}
	encoded, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	stateFile := filepath.Join(queueDir, opsqueue.StateFileName())
	if err := os.WriteFile(stateFile, encoded, 0644); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(opsqueue.CommandJob{ID: 43, RunID: 1043, Cmd: "true"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(queueDir, "job-43.json"), payload, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(queueDir, "job-44.json"), []byte("{invalid"), 0644); err != nil {
		t.Fatal(err)
	}
	objects := map[string]string{}
	bridge := &inventoryQueueR2Bridge{bucket: "bucket", host: "studio", stateFile: stateFile, now: time.Now, put: func(_, key, data string) error { objects[key] = data; return nil }}
	if err := bridge.publishState(); err != nil {
		t.Fatal(err)
	}
	stateKey, _ := inventoryqueue.StateKey("studio")
	var published inventoryqueue.State
	if err := json.Unmarshal([]byte(objects[stateKey]), &published); err != nil {
		t.Fatal(err)
	}
	running := published.Runner.Running["42"]
	if running.StatusFile != opsqueue.ObservationAbsent || running.Process != opsqueue.ObservationAbsent {
		t.Fatalf("published evidence = status %q process %q, want both absent", running.StatusFile, running.Process)
	}
	if !published.Runner.PendingPayloadInventoryComplete || published.Runner.PendingPayloadInventoryError != "" {
		t.Fatalf("payload inventory completeness = %v error %q", published.Runner.PendingPayloadInventoryComplete, published.Runner.PendingPayloadInventoryError)
	}
	payloadState, ok := published.Runner.PendingPayloads["43"]
	if !ok || payloadState.Observation != opsqueue.ObservationPresent || payloadState.RunID != 1043 {
		t.Fatalf("published job 43 payload = %+v, present=%v", payloadState, ok)
	}
	broken := published.Runner.PendingPayloads["44"]
	if broken.Observation != opsqueue.ObservationUnknown || broken.Detail == "" {
		t.Fatalf("published broken payload = %+v, want diagnostic unknown", broken)
	}
	if _, ok := published.Runner.PendingPayloads["45"]; ok {
		t.Fatal("payload inventory fabricated an absent entry")
	}
}

func TestObservePendingPayloadInventoryReportsDirectoryFailure(t *testing.T) {
	payloads, complete, detail := observePendingPayloadInventory(filepath.Join(t.TempDir(), "missing"))
	if complete || payloads != nil || detail == "" {
		t.Fatalf("payload inventory = %+v complete=%v detail=%q, want incomplete diagnostic", payloads, complete, detail)
	}
}

func TestInventoryQueueR2RuntimePublishesWhileInboxIsBlocked(t *testing.T) {
	stateKey, _ := inventoryqueue.StateKey("studio")
	entered := make(chan struct{}, 1)
	release := make(chan struct{})
	published := make(chan struct{}, 8)
	bridge := &inventoryQueueR2Bridge{
		bucket: "bucket", host: "studio", stateFile: filepath.Join(t.TempDir(), opsqueue.StateFileName()), now: time.Now,
		put: func(_, key, _ string) error {
			if key == stateKey {
				select {
				case published <- struct{}{}:
				default:
				}
			}
			return nil
		},
		list: func(_, _ string) ([]string, error) {
			select {
			case entered <- struct{}{}:
			default:
			}
			<-release
			return nil, nil
		},
	}
	stop := make(chan struct{})
	done := bridge.startLoops(stop, 10*time.Millisecond, func(string, error) {})
	t.Cleanup(func() {
		close(stop)
		close(release)
		waitInventorySignal(t, done, "both runtime loops to stop")
	})
	waitInventorySignal(t, entered, "inbox list to start")
	waitInventorySignal(t, published, "first state publication")
	waitInventorySignal(t, published, "another heartbeat while inbox remains blocked")
}

func TestInventoryQueueR2RuntimeInboxProgressesWhenPublicationFails(t *testing.T) {
	stateKey, _ := inventoryqueue.StateKey("studio")
	inboxed := make(chan struct{}, 1)
	bridge := &inventoryQueueR2Bridge{
		bucket: "bucket", host: "studio", stateFile: filepath.Join(t.TempDir(), opsqueue.StateFileName()), now: time.Now,
		put: func(_, key, _ string) error {
			if key == stateKey {
				return os.ErrPermission
			}
			return nil
		},
		list: func(_, _ string) ([]string, error) {
			select {
			case inboxed <- struct{}{}:
			default:
			}
			return nil, nil
		},
	}
	stop := make(chan struct{})
	done := bridge.startLoops(stop, 10*time.Millisecond, func(string, error) {})
	t.Cleanup(func() {
		close(stop)
		waitInventorySignal(t, done, "both runtime loops to stop")
	})
	waitInventorySignal(t, inboxed, "inbox progress despite publication failure")
}

func waitInventorySignal[T any](t *testing.T, ch <-chan T, what string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}
