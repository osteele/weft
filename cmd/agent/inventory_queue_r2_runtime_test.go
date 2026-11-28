package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventoryqueue"
	"github.com/osteele/weft/internal/opsqueue"
)

// bridgeRuntimeFixture lays out the on-host queue and logs directories the way
// the R2 bridge finds them, writes a runner state with running and finished
// entries, and gives each entry the .meta sidecar its worker would have
// written. Job 44's sidecar belongs to a superseded attempt and job 45 has no
// sidecar at all, so absence and staleness stay distinguishable from evidence.
func bridgeRuntimeFixture(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	queueDir := filepath.Join(home, ".cache", "weft", "queue")
	logDir := filepath.Join(home, ".cache", "weft", "logs")
	for _, dir := range []string{queueDir, logDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	current := int64(42)
	state := opsqueue.RunnerState{
		Current: &current,
		Running: map[string]opsqueue.RunnerJobState{
			"42": {RunID: 1042, StartedAt: 1700000000},
			"44": {RunID: 1044, StartedAt: 1700000000},
			"45": {RunID: 1045, StartedAt: 1700000000},
			"47": {RunID: 1047, StartedAt: 1700000000},
		},
		Finished: map[string]opsqueue.RunnerFinishedState{
			"46": {RunID: 1046, ExitCode: 0, FinishedAt: 1700000500},
		},
	}
	data, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(queueDir, opsqueue.StateFileName()), data, 0o644); err != nil {
		t.Fatal(err)
	}
	writeBridgeSidecar := func(jobID string, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(logDir, jobID+".meta"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	writeBridgeSidecar("42", "completion_token=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\njob_id=42\nrun_id=1042\nworking_dir=/private/attempt\nstart_time=1700000100\nhost=worker-actual\n")
	writeBridgeSidecar("44", "completion_token=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\njob_id=44\nrun_id=999\nworking_dir=/private/attempt\nstart_time=1700000100\nhost=worker-impostor\n")
	writeBridgeSidecar("46", "completion_token=aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\njob_id=46\nrun_id=1046\nworking_dir=/private/attempt\nstart_time=1700000200\nhost=worker-actual\n")
	// 47: a malformed record (duplicate host) must publish no runtime block.
	writeBridgeSidecar("47", "job_id=47\nrun_id=1047\nstart_time=1700000100\nhost=worker-a\nhost=worker-b\n")
	return home
}

func bridgeRuntimePublisher(t *testing.T, home string) map[string]string {
	t.Helper()
	objects := map[string]string{}
	queueDir := filepath.Join(home, ".cache", "weft", "queue")
	bridge := &inventoryQueueR2Bridge{
		bucket: "bucket", host: "studio",
		commandsFile: filepath.Join(queueDir, opsqueue.CommandsFileName()),
		stateFile:    filepath.Join(queueDir, opsqueue.StateFileName()),
		agentVersion: "bridge-test", now: time.Now,
		get:    func(_, _ string) (string, error) { return "", nil },
		put:    func(_, key, data string) error { objects[key] = data; return nil },
		list:   func(_, _ string) ([]string, error) { return nil, nil },
		delete: func(_, _ string) error { return nil },
	}
	if err := bridge.publishState(); err != nil {
		t.Fatal(err)
	}
	return objects
}

// TestInventoryQueueR2BridgePublishesWorkerRuntimeEvidence: the bridge embeds
// the worker's own versioned runtime evidence from the exact attempt's sidecar
// into the running and finished entries it publishes, and publishes no block
// when the sidecar is missing, stale, or malformed — absence stays unknown
// instead of falling back to the requested placement or a runner clock.
func TestInventoryQueueR2BridgePublishesWorkerRuntimeEvidence(t *testing.T) {
	home := bridgeRuntimeFixture(t)
	objects := bridgeRuntimePublisher(t, home)
	stateKey, err := inventoryqueue.StateKey("studio")
	if err != nil {
		t.Fatal(err)
	}
	var envelope inventoryqueue.State
	if err := json.Unmarshal([]byte(objects[stateKey]), &envelope); err != nil {
		t.Fatal(err)
	}
	if got := envelope.Runner.Running["42"].Runtime; got == nil ||
		got.SchemaVersion != db.AttemptRuntimeSchemaVersion || got.Host != "worker-actual" || got.StartTime != 1700000100 {
		t.Fatalf("running runtime block = %+v, want the worker's own evidence for run 1042", got)
	}
	if got := envelope.Runner.Running["44"].Runtime; got != nil {
		t.Fatalf("stale sidecar attested run 1044: %+v", got)
	}
	if got := envelope.Runner.Running["45"].Runtime; got != nil {
		t.Fatalf("missing sidecar invented runtime evidence: %+v", got)
	}
	if got := envelope.Runner.Running["47"].Runtime; got != nil {
		t.Fatalf("malformed sidecar published runtime evidence: %+v", got)
	}
	if got := envelope.Runner.Finished["46"].Runtime; got == nil ||
		got.SchemaVersion != db.AttemptRuntimeSchemaVersion || got.Host != "worker-actual" || got.StartTime != 1700000200 {
		t.Fatalf("finished runtime block = %+v, want the finished attempt's own evidence", got)
	}
}
