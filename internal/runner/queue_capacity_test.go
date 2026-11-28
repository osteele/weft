package runner

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/opsqueue"
)

func TestDuplicateQueueDispatchPreservesCapacityUntilExplicitClear(t *testing.T) {
	dir := t.TempDir()
	commands := filepath.Join(dir, "commands")
	state := NewState()
	processor := NewCommandProcessor(commands, dir, t.TempDir())
	appendAndProcess := func(command any) {
		t.Helper()
		file, err := os.OpenFile(commands, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		encodeErr := json.NewEncoder(file).Encode(command)
		closeErr := file.Close()
		if encodeErr != nil {
			t.Fatal(encodeErr)
		}
		if closeErr != nil {
			t.Fatal(closeErr)
		}
		if _, err := processor.ProcessCommands(state); err != nil {
			t.Fatal(err)
		}
	}
	assertAdmission := func(want bool) {
		t.Helper()
		data, err := os.ReadFile(filepath.Join(dir, "job-7.json"))
		if err != nil {
			t.Fatal(err)
		}
		var job opsqueue.CommandJob
		if err := json.Unmarshal(data, &job); err != nil {
			t.Fatal(err)
		}
		inventory := &GPUInventory{
			Devices:           []GPUInfo{{Index: "0", Name: "NVIDIA sample", TotalMemGB: 16}},
			DeviceMemSnapshot: map[string]DeviceMemInfo{"0": {TotalMiB: 16384}},
		}
		ok, _, reason := inventory.CanStartGPUJobWithReason(state, &RunnerJob{ID: 7, Data: &job})
		if ok != want {
			t.Fatalf("16 GiB device admission=%v, want %v; persisted job=%s reason=%s", ok, want, data, reason)
		}
	}
	reservation := 10
	appendAndProcess(opsqueue.NewAddCommand(opsqueue.QueueEntry{JobID: 7, Command: "echo offline", GPUClass: "nvidia", GPUCapacityGB: 24, GPUMemGB: &reservation}))
	assertAdmission(false)
	// A v1 duplicate cannot express the independent floor and must preserve it.
	appendAndProcess(json.RawMessage(`{"protocol_version":1,"op":"add","job":{"id":7,"cmd":"echo offline"}}`))
	assertAdmission(false)
	// An explicit zero from a capable sender clears the floor, retaining the reservation.
	appendAndProcess(json.RawMessage(`{"protocol_version":2,"op":"add","job":{"id":7,"cmd":"echo offline","gpu_capacity_gb":0}}`))
	assertAdmission(true)
}
