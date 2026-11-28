package runner

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/opsqueue"
)

func TestCancelAttemptDurableBeforeAddAndSuccessor(t *testing.T) {
	dir := t.TempDir()
	commands := filepath.Join(dir, opsqueue.CommandsFileName())
	cp := NewCommandProcessor(commands, dir, "")
	state := NewState()
	cancel := opsqueue.NewCancelAttemptCommand(41, 501)
	if err := opsqueue.AppendCommandLocal(commands, cancel); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	restored, err := LoadState(filepath.Join(dir, opsqueue.StateFileName()))
	if err != nil {
		t.Fatal(err)
	}
	if !restored.AttemptCanceled(41, 501) || restored.AttemptCanceled(42, 501) {
		t.Fatalf("incorrect durable binding: %+v", restored.CanceledAttempts)
	}
	for _, cmd := range []opsqueue.QueueCommand{
		{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 41, RunID: 501, Cmd: "exit 99"}},
		{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 41, RunID: 502, Cmd: "exit 0"}},
		{Op: opsqueue.OpAdd, Job: &opsqueue.CommandJob{ID: 41, RunID: 501, Cmd: "exit 99"}},
		cancel,
	} {
		if err := opsqueue.AppendCommandLocal(commands, cmd); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := cp.ProcessCommands(restored); err != nil {
		t.Fatal(err)
	}
	descriptor, err := ReadJobFile(dir, 41)
	if err != nil || descriptor.RunID != 502 || descriptor.Cmd != "exit 0" {
		t.Fatalf("successor descriptor: %+v, %v", descriptor, err)
	}
	if !restored.IsPending(41) || restored.PendingRuns["41"] != 502 {
		t.Fatalf("successor withdrawn: %+v", restored.PendingRuns)
	}
}

func TestCancelAttemptRequiresProtocolSix(t *testing.T) {
	dir := t.TempDir()
	commands := filepath.Join(dir, opsqueue.CommandsFileName())
	state := NewState()
	cmd := opsqueue.NewCancelAttemptCommand(8, 9)
	cmd.ProtocolVersion = 5
	if err := opsqueue.AppendCommandLocal(commands, cmd); err != nil {
		t.Fatal(err)
	}
	if _, err := NewCommandProcessor(commands, dir, "").ProcessCommands(state); err == nil {
		t.Fatal("legacy exact cancellation was accepted")
	}
	if state.CursorLine != 0 || len(state.CanceledAttempts) != 0 {
		t.Fatal("invalid protocol mutated state")
	}
}

func TestCancelAttemptPreparingAndMalformedHold(t *testing.T) {
	dir := t.TempDir()
	commands := filepath.Join(dir, opsqueue.CommandsFileName())
	cp := NewCommandProcessor(commands, dir, "")
	state := NewState()
	state.AddPending(71)
	state.PendingRuns = map[string]int64{"71": 801}
	state.Preparing["71"] = PreparingJobState{RunID: 801, Token: 9, Phase: PreparationPhaseReady}
	if err := persistJobFile(filepath.Join(dir, "job-71.json"), &opsqueue.CommandJob{ID: 71, RunID: 801, Cmd: "exit 1"}); err != nil {
		t.Fatal(err)
	}
	if err := opsqueue.AppendCommandLocal(commands, opsqueue.NewCancelAttemptCommand(71, 800)); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if !state.IsPending(71) || state.Preparing["71"].RunID != 801 {
		t.Fatal("old run withdrew newer preparation")
	}
	if err := opsqueue.AppendCommandLocal(commands, opsqueue.NewCancelAttemptCommand(71, 801)); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if state.IsPending(71) || len(state.Preparing) != 0 {
		t.Fatal("matching preparation not withdrawn")
	}
	if _, err := os.Stat(filepath.Join(dir, "job-71.json")); !os.IsNotExist(err) {
		t.Fatalf("descriptor still present: %v", err)
	}
	malformed := opsqueue.NewCancelAttemptCommand(71, 0)
	if err := opsqueue.AppendCommandLocal(commands, malformed); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.ProcessCommands(state); err == nil || state.CursorLine != 2 || state.AttemptCanceled(71, 0) {
		t.Fatal("malformed exact cancel not held")
	}
}
