package runner

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

func TestProcessCommands_Add(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	// Write an add command
	cmd := opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 42, Cmd: "echo hello", Dir: "/tmp"},
	}
	appendCmd(t, cmdFile, cmd)

	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}
	if result.StopRequested {
		t.Error("expected no stop")
	}

	if len(state.Pending) != 1 || state.Pending[0] != 42 {
		t.Errorf("expected pending=[42], got %v", state.Pending)
	}
	if state.CursorLine != 1 {
		t.Errorf("expected cursor_line=1, got %d", state.CursorLine)
	}

	// Verify job file was written
	jobData, err := ReadJobFile(dir, 42)
	if err != nil {
		t.Fatal(err)
	}
	if jobData.Cmd != "echo hello" {
		t.Errorf("expected cmd='echo hello', got %q", jobData.Cmd)
	}
}

func TestProcessCommands_AddPreservesSourceSHAOnDuplicate(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 42, Cmd: "echo one", SourceSHA: "abc123"},
	})
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:01Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 42, Cmd: "echo two"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}

	jobData, err := ReadJobFile(dir, 42)
	if err != nil {
		t.Fatal(err)
	}
	if jobData.SourceSHA != "abc123" {
		t.Fatalf("SourceSHA = %q, want abc123", jobData.SourceSHA)
	}
}

func TestProcessCommands_AddCanClearTagsOnDuplicate(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 42, Cmd: "echo one", Tags: []string{"benchmark-isolation"}},
	})
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:01Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 42, Cmd: "echo two"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}

	jobData, err := ReadJobFile(dir, 42)
	if err != nil {
		t.Fatal(err)
	}
	if len(jobData.Tags) != 0 {
		t.Fatalf("Tags = %v, want empty", jobData.Tags)
	}
}

func TestProcessCommands_AddSkipsPendingWhenJobFileWriteFails(t *testing.T) {
	rootDir := t.TempDir()
	cmdFile := filepath.Join(rootDir, "default.commands")
	queueDir := filepath.Join(rootDir, "missing", "queue")
	state := NewState()

	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 42, Cmd: "echo hello", Dir: "/tmp"},
	})

	cp := NewCommandProcessor(cmdFile, queueDir, queueDir)
	if _, err := cp.ProcessCommands(state); err == nil {
		t.Fatal("job-file write failure was silently accepted")
	}

	if len(state.Pending) != 0 || state.CursorLine != 0 {
		t.Fatalf("failed write consumed work: cursor=%d pending=%v", state.CursorLine, state.Pending)
	}
	if err := os.MkdirAll(queueDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if !state.IsPending(42) || state.CursorLine != 1 {
		t.Fatalf("valid retry did not admit retained work: cursor=%d pending=%v", state.CursorLine, state.Pending)
	}
}

func TestProcessCommands_Priority(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()
	state.AddPending(1)
	state.AddPending(2)
	state.AddPending(3)

	cmd := opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:01Z",
		Op:        opsqueue.OpPriority,
		JobID:     3,
	}
	appendCmd(t, cmdFile, cmd)

	cp := NewCommandProcessor(cmdFile, dir, dir)
	_, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}

	if len(state.Pending) != 3 || state.Pending[0] != 3 {
		t.Errorf("expected pending=[3,1,2], got %v", state.Pending)
	}
}

func TestProcessCommands_Cancel(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()
	state.AddPending(1)
	state.AddPending(2)

	cmd := opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:01Z",
		Op:        opsqueue.OpCancel,
		JobID:     1,
	}
	appendCmd(t, cmdFile, cmd)

	cp := NewCommandProcessor(cmdFile, dir, dir)
	_, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}

	if len(state.Pending) != 1 || state.Pending[0] != 2 {
		t.Errorf("expected pending=[2], got %v", state.Pending)
	}
}

func TestProcessCommands_Stop(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	cmd := opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:01Z",
		Op:        opsqueue.OpStop,
	}
	appendCmd(t, cmdFile, cmd)

	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}

	if !result.StopRequested {
		t.Error("expected stop requested")
	}
	if !state.StopRequested {
		t.Error("expected state.StopRequested")
	}
}

func TestProcessCommands_StopCancelledByAdd(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	// Stop then add — the add should cancel the stop
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:01Z",
		Op:        opsqueue.OpStop,
	})
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:02Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 99, Cmd: "echo work"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	_, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}

	if state.StopRequested {
		t.Error("expected stop to be cancelled by add")
	}
}

func TestProcessCommands_SkipsAlreadyProcessed(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:01Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 1, Cmd: "echo first"},
	})
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:02Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 2, Cmd: "echo second"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)

	// First pass: processes both
	_, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != 2 {
		t.Fatalf("expected 2 pending, got %d", len(state.Pending))
	}

	// Add a third command
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:03Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 3, Cmd: "echo third"},
	})

	// Second pass: only processes the new one
	_, err = cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != 3 {
		t.Errorf("expected 3 pending, got %d", len(state.Pending))
	}
}

func TestProcessCommands_MissingFile(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "nonexistent.commands")
	state := NewState()

	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}
	if result.StopRequested || result.RestartRequested {
		t.Error("expected no-op for missing file")
	}
}

// A command this agent cannot interpret must stay ahead of the durable cursor:
// an add from a newer client is replayed once the runner is upgraded, never
// dropped.
func TestProcessCommands_HoldsFutureProtocolCommandForReplay(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		ProtocolVersion: opsqueue.QueueProtocolVersion + 1,
		Timestamp:       "2024-01-01T00:00:00Z",
		Op:              opsqueue.OpAdd,
		Job:             &opsqueue.CommandJob{ID: 42, Cmd: "echo hello"},
	})
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		ProtocolVersion: opsqueue.QueueProtocolVersion,
		Timestamp:       "2024-01-01T00:00:01Z",
		Op:              opsqueue.OpStop,
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err == nil || !strings.Contains(err.Error(), "requires protocol") {
		t.Fatalf("error = %v, want unsupported protocol", err)
	}
	if state.CursorLine != 0 || result.StopRequested || len(state.Pending) != 0 {
		t.Fatalf("cursor=%d stop=%v pending=%v, want the add held at cursor 0 for replay", state.CursorLine, result.StopRequested, state.Pending)
	}
}

func TestProcessCommands_HoldsUnknownOperationForReplay(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		ProtocolVersion: opsqueue.QueueProtocolVersion,
		Timestamp:       "2024-01-01T00:00:00Z",
		Op:              "future-operation",
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	_, err := cp.ProcessCommands(state)
	if err == nil || !strings.Contains(err.Error(), "unsupported queue command operation") {
		t.Fatalf("error = %v, want unsupported operation", err)
	}
	if state.CursorLine != 0 {
		t.Fatalf("CursorLine = %d, want 0 so a compatible agent can replay it", state.CursorLine)
	}
}

// A held command must not block the restart that delivers an upgraded agent:
// the restart is taken out of order with the cursor still held, and it is
// taken once, so a still-incompatible agent does not restart in a loop.
func TestProcessCommands_HeldCommandStillTakesLaterRestartOnce(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		ProtocolVersion: opsqueue.QueueProtocolVersion + 1,
		Timestamp:       "2024-01-01T00:00:00Z",
		Op:              opsqueue.OpAdd,
		Job:             &opsqueue.CommandJob{ID: 42, Cmd: "echo hello"},
	})
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		ProtocolVersion: opsqueue.QueueProtocolVersion,
		Timestamp:       "2024-01-01T00:00:01Z",
		Op:              opsqueue.OpStop,
	})
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		ProtocolVersion: 1,
		Timestamp:       "2024-01-01T00:00:02Z",
		Op:              opsqueue.OpRestart,
		Env:             []string{"WEFT_TEST=1"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err == nil || !strings.Contains(err.Error(), "requires protocol") {
		t.Fatalf("error = %v, want the held command reported", err)
	}
	if !result.RestartRequested || len(result.RestartEnv) != 1 {
		t.Fatalf("restart=%v env=%v, want the later restart taken", result.RestartRequested, result.RestartEnv)
	}
	if state.CursorLine != 0 || result.StopRequested || len(state.Pending) != 0 {
		t.Fatalf("cursor=%d stop=%v pending=%v, want everything from the held add kept for replay", state.CursorLine, result.StopRequested, state.Pending)
	}
	if state.RestartHonoredLine != 3 {
		t.Fatalf("RestartHonoredLine = %d, want 3", state.RestartHonoredLine)
	}

	// The same agent after re-exec: still held, and the restart is not repeated.
	result, err = cp.ProcessCommands(state)
	if err == nil || result.RestartRequested {
		t.Fatalf("restart=%v err=%v, want the held command reported and no second restart", result.RestartRequested, err)
	}
}

// After an upgrade replays the held commands, the restart already taken out of
// order is passed over rather than taken again.
func TestProcessCommands_ReplayPassesOverHonoredRestart(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()
	state.RestartHonoredLine = 3
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		ProtocolVersion: opsqueue.QueueProtocolVersion,
		Timestamp:       "2024-01-01T00:00:00Z",
		Op:              opsqueue.OpAdd,
		Job:             &opsqueue.CommandJob{ID: 42, Cmd: "echo hello"},
	})
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		ProtocolVersion: opsqueue.QueueProtocolVersion,
		Timestamp:       "2024-01-01T00:00:01Z",
		Op:              opsqueue.OpStop,
	})
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		ProtocolVersion: 1,
		Timestamp:       "2024-01-01T00:00:02Z",
		Op:              opsqueue.OpRestart,
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}
	if result.RestartRequested || !result.StopRequested || state.CursorLine != 3 || len(state.Pending) != 1 {
		t.Fatalf("restart=%v stop=%v cursor=%d pending=%v, want replayed add and stop, restart passed over", result.RestartRequested, result.StopRequested, state.CursorLine, state.Pending)
	}
}

func TestProcessCommands_AcceptsLegacyUnversionedCommand(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: 42, Cmd: "echo hello"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if len(state.Pending) != 1 || state.Pending[0] != 42 {
		t.Fatalf("Pending = %v, want [42]", state.Pending)
	}
}

func TestProcessCommands_RestartCarriesEnv(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpRestart,
		Env:       []string{"WEFT_BENCHMARK_CPU=15", "WEFT_BENCHMARK_RAM=35"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}
	if !result.RestartRequested {
		t.Fatal("RestartRequested = false, want true")
	}
	if !slices.Equal(result.RestartEnv, []string{"WEFT_BENCHMARK_CPU=15", "WEFT_BENCHMARK_RAM=35"}) {
		t.Fatalf("RestartEnv = %#v", result.RestartEnv)
	}
	if state.CursorLine != 1 {
		t.Fatalf("CursorLine = %d, want 1", state.CursorLine)
	}
}

func intPtr(n int) *int { return &n }

// assertResourceFields checks all GPU and artifact fields on a CommandJob.
func assertResourceFields(t *testing.T, got *opsqueue.CommandJob, gpu, gpuClass string, gpuMem int, outputDirs, produces, needs []string) {
	t.Helper()
	if got.GPU != gpu {
		t.Errorf("GPU: got %q, want %q", got.GPU, gpu)
	}
	if got.GPUClass != gpuClass {
		t.Errorf("GPUClass: got %q, want %q", got.GPUClass, gpuClass)
	}
	if got.GPUMem == nil || *got.GPUMem != gpuMem {
		t.Errorf("GPUMem: got %v, want %d", got.GPUMem, gpuMem)
	}
	if !slices.Equal(got.OutputDirs, outputDirs) {
		t.Errorf("OutputDirs: got %v, want %v", got.OutputDirs, outputDirs)
	}
	if !slices.Equal(got.Produces, produces) {
		t.Errorf("Produces: got %v, want %v", got.Produces, produces)
	}
	if !slices.Equal(got.Needs, needs) {
		t.Errorf("Needs: got %v, want %v", got.Needs, needs)
	}
}

func TestWriteJobFileMergesGPUFields(t *testing.T) {
	dir := t.TempDir()

	// First write: all GPU fields populated
	job1 := &opsqueue.CommandJob{
		ID:         50,
		Cmd:        "python train.py",
		GPU:        "2",
		GPUClass:   "a100",
		GPUMem:     intPtr(80),
		OutputDirs: []string{"out/"},
		Produces:   []string{"model.pt"},
		Needs:      []string{"data.csv:1"},
		ArtifactNeeds: []opsqueue.ArtifactNeed{{
			Spec: "asset:data", Path: "data.csv", R2Key: "assets/hash",
		}},
	}
	if err := writeJobFile(dir, job1); err != nil {
		t.Fatalf("first writeJobFile: %v", err)
	}

	// Second write: empty GPU fields (simulating duplicate add without resource data)
	job2 := &opsqueue.CommandJob{
		ID:  50,
		Cmd: "python train.py",
	}
	if err := writeJobFile(dir, job2); err != nil {
		t.Fatalf("second writeJobFile: %v", err)
	}

	// Read back and verify GPU fields were preserved from first write
	got, err := ReadJobFile(dir, 50)
	if err != nil {
		t.Fatalf("ReadJobFile: %v", err)
	}
	assertResourceFields(t, got, "2", "a100", 80, []string{"out/"}, []string{"model.pt"}, []string{"data.csv:1"})
	if len(got.ArtifactNeeds) != 1 || got.ArtifactNeeds[0].Spec != "asset:data" {
		t.Fatalf("ArtifactNeeds = %#v, want preserved asset:data", got.ArtifactNeeds)
	}
}

func TestWriteJobFileNewDataTakesPrecedence(t *testing.T) {
	dir := t.TempDir()

	// First write
	job1 := &opsqueue.CommandJob{
		ID:       50,
		Cmd:      "python train.py",
		GPU:      "2",
		GPUClass: "a100",
		GPUMem:   intPtr(80),
	}
	if err := writeJobFile(dir, job1); err != nil {
		t.Fatalf("first writeJobFile: %v", err)
	}

	// Second write with different GPU fields — new non-empty data wins
	job2 := &opsqueue.CommandJob{
		ID:       50,
		Cmd:      "python train.py",
		GPU:      "3",
		GPUClass: "h100",
		GPUMem:   intPtr(40),
	}
	if err := writeJobFile(dir, job2); err != nil {
		t.Fatalf("second writeJobFile: %v", err)
	}

	got, err := ReadJobFile(dir, 50)
	if err != nil {
		t.Fatalf("ReadJobFile: %v", err)
	}
	if got.GPU != "3" {
		t.Errorf("GPU: got %q, want %q", got.GPU, "3")
	}
	if got.GPUClass != "h100" {
		t.Errorf("GPUClass: got %q, want %q", got.GPUClass, "h100")
	}
	if got.GPUMem == nil || *got.GPUMem != 40 {
		t.Errorf("GPUMem: got %v, want 40", got.GPUMem)
	}
}

func TestProcessCommands_AddWithGPUFields(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	cmd := opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job: &opsqueue.CommandJob{
			ID:         50,
			Cmd:        "python train.py",
			GPU:        "1",
			GPUClass:   "a100",
			GPUMem:     intPtr(80),
			OutputDirs: []string{"out/"},
			Produces:   []string{"model.pt"},
			Needs:      []string{"data.csv:1"},
		},
	}
	appendCmd(t, cmdFile, cmd)

	cp := NewCommandProcessor(cmdFile, dir, dir)
	_, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}

	got, err := ReadJobFile(dir, 50)
	if err != nil {
		t.Fatalf("ReadJobFile: %v", err)
	}
	assertResourceFields(t, got, "1", "a100", 80, []string{"out/"}, []string{"model.pt"}, []string{"data.csv:1"})
}

func TestProcessCommands_AddHandlesLongJSONLine(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	largeDesc := strings.Repeat("x", 256*1024)
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job: &opsqueue.CommandJob{
			ID:   77,
			Cmd:  "echo huge",
			Desc: largeDesc,
		},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatalf("ProcessCommands: %v", err)
	}

	if len(state.Pending) != 1 || state.Pending[0] != 77 {
		t.Fatalf("pending = %v, want [77]", state.Pending)
	}

	jobData, err := ReadJobFile(dir, 77)
	if err != nil {
		t.Fatalf("ReadJobFile: %v", err)
	}
	if jobData.Desc != largeDesc {
		t.Fatalf("job description length = %d, want %d", len(jobData.Desc), len(largeDesc))
	}
}

// TestProcessCommands_Add_ArchivesPriorArtifacts verifies the regression
// that wedged wj2301 on cool30: a leftover primary <id>.status file from a
// prior on-host attempt used to make JobCompleted() return true for the next
// add, so the runner silently dropped the re-added job. (paths.Status is
// written by the wrapper-exit trap, StartProcess failure, waitForJob,
// dep-failed skip, and orphan recovery — NOT by rejectPreflight, which
// writes only failure_reason and preflight_rejected.) The OpAdd handler
// must now archive any prior artifacts so JobCompleted is false when
// startJob runs.
func TestProcessCommands_Add_ArchivesPriorArtifacts(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	// Stage a leftover primary status file from a previous attempt — e.g.
	// the wrapper's signal-trap write at the end of a killed attempt, or
	// the dep-failed skip path in startJob.
	const jobID int64 = 4242
	priorStatus := filepath.Join(dir, "4242.status")
	if err := os.WriteFile(priorStatus, []byte("1\n"), 0644); err != nil {
		t.Fatalf("seed prior status: %v", err)
	}
	priorLog := filepath.Join(dir, "4242.log")
	if err := os.WriteFile(priorLog, []byte("prior attempt log\n"), 0644); err != nil {
		t.Fatalf("seed prior log: %v", err)
	}

	// Sanity: before the add op, JobCompleted is true.
	if !JobCompleted(dir, jobID) {
		t.Fatalf("precondition: expected JobCompleted=true with seeded status file")
	}

	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: jobID, Cmd: "echo hi", Dir: "/tmp"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatalf("ProcessCommands: %v", err)
	}

	if !slices.Contains(state.Pending, jobID) {
		t.Fatalf("expected job %d in pending, got %v", jobID, state.Pending)
	}

	// Primary status must have been archived (so startJob's JobCompleted
	// check no longer fires) and the archived copy must still exist.
	if JobCompleted(dir, jobID) {
		t.Fatalf("expected JobCompleted=false after OpAdd archived prior status")
	}
	if _, err := os.Stat(priorStatus); !os.IsNotExist(err) {
		t.Fatalf("expected primary status file to be removed, stat err=%v", err)
	}
	matches, err := filepath.Glob(filepath.Join(dir, "4242-*.status"))
	if err != nil {
		t.Fatalf("glob archived status: %v", err)
	}
	if len(matches) == 0 {
		t.Fatalf("expected an archived <id>-<seq>.status file under %s", dir)
	}
}

func TestProcessCommands_Add_IgnoresSameRunTerminalDuplicate(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	const jobID int64 = 4242
	const runID int64 = 99
	priorStatus := filepath.Join(dir, "4242.status")
	if err := os.WriteFile(priorStatus, []byte("0\n"), 0644); err != nil {
		t.Fatalf("seed prior status: %v", err)
	}
	data, err := json.Marshal(CompletionRecord{RunID: runID, ExitCode: 0, EndTime: 1_700_000_000})
	if err != nil {
		t.Fatalf("marshal completion: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "4242.completion.json"), data, 0644); err != nil {
		t.Fatalf("seed completion: %v", err)
	}
	state.AddPending(jobID)
	state.PendingRuns = map[string]int64{strconv.FormatInt(jobID, 10): runID}

	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: jobID, RunID: runID, Cmd: "echo dup", Dir: "/tmp"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatalf("ProcessCommands: %v", err)
	}
	if len(result.RecoveredCompletions) != 1 || !result.RecoveredCompletions[0].SkipOutputs {
		t.Fatalf("duplicate without an attempt start must skip output recovery: %+v", result.RecoveredCompletions)
	}

	if slices.Contains(state.Pending, jobID) {
		t.Fatalf("same-run terminal duplicate should not remain pending, got %v", state.Pending)
	}
	if !JobCompleted(dir, jobID) {
		t.Fatalf("same-run duplicate must keep primary status available for sync")
	}
	matches, err := filepath.Glob(filepath.Join(dir, "4242-*.status"))
	if err != nil {
		t.Fatalf("glob archived status: %v", err)
	}
	if len(matches) != 0 {
		t.Fatalf("same-run duplicate should not archive status, got %v", matches)
	}
}

func TestProcessCommands_FailedTerminalDuplicateRetainsDeclaredArtifacts(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()
	const jobID, runID = int64(4243), int64(100)
	paths := NewJobPaths(dir, jobID)
	if err := os.WriteFile(paths.Status, []byte("1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := WriteCompletionRecord(paths, ExitInfo{ExitCode: 1}, RunningJobState{RunID: runID}, "", "", 1, 2, nil); err != nil {
		t.Fatal(err)
	}
	manifestPath := ExpandTilde(artifacts.RemoteManifestPath(jobID))
	if err := os.MkdirAll(filepath.Dir(manifestPath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(manifestPath, []byte("byproduct.txt\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Op:  opsqueue.OpAdd,
		Job: &opsqueue.CommandJob{ID: jobID, RunID: runID, Produces: []string{"result.json"}},
	})
	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.RecoveredCompletions) != 1 || result.RecoveredCompletions[0].ExitCode != 1 || slices.Contains(state.Pending, jobID) {
		t.Fatalf("duplicate failed attempt changed lifecycle: %+v, pending=%v", result, state.Pending)
	}
	manifest, err := artifacts.ReadManifestFile(manifestPath, jobID)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{"result.json", "byproduct.txt"} {
		if !slices.ContainsFunc(manifest.Artifacts, func(a artifacts.ArtifactSpec) bool { return a.Path == path }) {
			t.Fatalf("duplicate dispatch lost %s: %+v", path, manifest)
		}
	}
}

// Re-observing an old completion preserves its execution timestamp while
// retaining the terminal entry long enough for the submitter to reconcile.
func TestProcessCommands_Add_SameRunDuplicateWithoutStatusKeepsFinishedEntry(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	const jobID int64 = 4242
	const runID int64 = 99
	endTime := time.Now().Add(-48 * time.Hour).Unix()
	data, err := json.Marshal(CompletionRecord{RunID: runID, ExitCode: 3, StartTime: endTime - 60, EndTime: endTime})
	if err != nil {
		t.Fatalf("marshal completion: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "4242.completion.json"), data, 0644); err != nil {
		t.Fatalf("seed completion: %v", err)
	}
	state.AddPending(jobID)
	state.PendingRuns = map[string]int64{strconv.FormatInt(jobID, 10): runID}

	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: jobID, RunID: runID, Cmd: "echo dup", Dir: "/tmp"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatalf("ProcessCommands: %v", err)
	}
	if len(result.RecoveredCompletions) != 1 {
		t.Fatalf("recovered completions = %+v", result.RecoveredCompletions)
	}
	capture := result.RecoveredCompletions[0]
	if capture.SkipOutputs || !capture.OutputWindowEnd.Equal(time.Unix(endTime, 0).Add(artifacts.AttemptOutputEndSlack)) {
		t.Fatalf("status-less duplicate did not preserve completion output cutoff: %+v", capture)
	}

	if slices.Contains(state.Pending, jobID) {
		t.Fatalf("same-run terminal duplicate should not remain pending, got %v", state.Pending)
	}
	if _, err := os.Stat(filepath.Join(dir, "job-4242.json")); !os.IsNotExist(err) {
		t.Fatalf("duplicate add must not rewrite the job file, stat err=%v", err)
	}
	finished, ok := state.Finished[strconv.FormatInt(jobID, 10)]
	if !ok {
		t.Fatal("drop left no Finished entry; submitter would see confirmed absence and re-dispatch forever")
	}
	if finished.ExitCode != 3 || finished.FinishedAt != endTime || finished.RunID != runID {
		t.Fatalf("Finished = %+v, want exact-run completion %d", finished, runID)
	}

	// The entry must be durable: a zero FinishedAt is pruned on the next
	// save, resurrecting the ghost after one state write.
	statePath := filepath.Join(dir, "state.json")
	if err := state.Save(statePath); err != nil {
		t.Fatalf("save state: %v", err)
	}
	reloaded, err := LoadState(statePath)
	if err != nil {
		t.Fatalf("load state: %v", err)
	}
	if _, ok := reloaded.Finished[strconv.FormatInt(jobID, 10)]; !ok {
		t.Fatal("Finished entry did not survive a state save/load round trip")
	}
}

func TestProcessCommands_Add_ArchivesPriorArtifactsForNewRun(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	const jobID int64 = 4242
	priorStatus := filepath.Join(dir, "4242.status")
	if err := os.WriteFile(priorStatus, []byte("0\n"), 0644); err != nil {
		t.Fatalf("seed prior status: %v", err)
	}
	data, err := json.Marshal(CompletionRecord{RunID: 98, ExitCode: 0, EndTime: 1_700_000_000})
	if err != nil {
		t.Fatalf("marshal completion: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "4242.completion.json"), data, 0644); err != nil {
		t.Fatalf("seed completion: %v", err)
	}

	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: jobID, RunID: 99, Cmd: "echo retry", Dir: "/tmp"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatalf("ProcessCommands: %v", err)
	}

	if !slices.Contains(state.Pending, jobID) {
		t.Fatalf("new run should be queued, got %v", state.Pending)
	}
	if JobCompleted(dir, jobID) {
		t.Fatalf("new run should archive primary status so startJob can run")
	}
}

// TestProcessCommands_Add_SkipsArchiveForLiveJob verifies that a duplicate
// OpAdd for a job currently in state.Running does not rename the live
// attempt's in-flight artifacts (.heartbeat, .timeseries.jsonl, .pid, …).
// Duplicate OpAdds are legitimate (host_sync forward reconcile, retry
// retries) — mergeResourceFields in writeJobFile already handles them.
func TestProcessCommands_Add_SkipsArchiveForLiveJob(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()

	const jobID int64 = 7777
	// Seed in-flight heartbeat as if the job were currently running.
	liveHeartbeat := filepath.Join(dir, "7777.heartbeat")
	if err := os.WriteFile(liveHeartbeat, []byte("alive\n"), 0644); err != nil {
		t.Fatalf("seed heartbeat: %v", err)
	}
	state.AddRunning("7777", RunningJobState{})

	appendCmd(t, cmdFile, opsqueue.QueueCommand{
		Timestamp: "2024-01-01T00:00:00Z",
		Op:        opsqueue.OpAdd,
		Job:       &opsqueue.CommandJob{ID: jobID, Cmd: "echo dup", Dir: "/tmp"},
	})

	cp := NewCommandProcessor(cmdFile, dir, dir)
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatalf("ProcessCommands: %v", err)
	}

	if _, err := os.Stat(liveHeartbeat); err != nil {
		t.Fatalf("live heartbeat must not be archived while job is running: %v", err)
	}
	archived, _ := filepath.Glob(filepath.Join(dir, "7777-*.heartbeat"))
	if len(archived) != 0 {
		t.Fatalf("expected no archived heartbeat for live job, got %v", archived)
	}
	if slices.Contains(state.Pending, jobID) {
		t.Fatalf("duplicate add must not enqueue a second copy of live job %d: %v", jobID, state.Pending)
	}
}

func appendCmd(t *testing.T, path string, cmd opsqueue.QueueCommand) {
	t.Helper()
	data, err := json.Marshal(cmd)
	if err != nil {
		t.Fatal(err)
	}
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	f.Write(append(data, '\n'))
}

func TestQueuedUpdateRequiresTheSameStillPendingAttempt(t *testing.T) {
	for _, tc := range []struct {
		name        string
		state       string
		runID       int64
		updateID    int64
		sourceSHA   string
		unversioned bool
		wantUpdate  bool
	}{
		{name: "queued", state: "pending", runID: 99, updateID: 6, wantUpdate: true},
		{name: "running", state: "running", runID: 99, updateID: 6},
		{name: "preparing", state: "preparing", runID: 99, updateID: 6},
		{name: "finished", state: "finished", runID: 99, updateID: 6},
		{name: "wrong attempt", state: "pending", runID: 100, updateID: 6},
		{name: "source rebind", state: "pending", runID: 99, updateID: 6, sourceSHA: "different-source"},
		{name: "stale update", state: "pending", runID: 99, updateID: 4},
		{name: "unversioned update", state: "pending", runID: 99, updateID: 6, unversioned: true},
		{name: "unbound update", state: "pending", runID: 99},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			state := NewState()
			switch tc.state {
			case "pending":
				state.AddPending(42)
			case "preparing":
				state.AddPending(42)
				state.Preparing["42"] = PreparingJobState{RunID: 99, Token: 1}
			case "running":
				state.AddRunning("42", RunningJobState{RunID: 99, StartedAt: 1})
			case "finished":
				state.Finished["42"] = FinishedJobState{RunID: 99, ExitCode: 0, FinishedAt: 2}
			}
			cpu := 5
			original := &opsqueue.CommandJob{
				ID: 42, RunID: 99, UpdateID: 5, Cmd: "printf old",
				Tags: []string{db.TagBenchmark}, SourceSHA: "recorded-legacy-source",
				SourceR2Key: "sources/recorded.tar.gz",
				CPU:         &cpu,
			}
			if err := writeJobFile(dir, original); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(dir, "job-42.json")
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			pending := slices.Clone(state.Pending)
			cp := NewCommandProcessor(filepath.Join(dir, "default.commands"), dir, dir)
			command := opsqueue.NewUpdateCommand(opsqueue.QueueEntry{
				JobID: 42, RunID: tc.runID, Command: "printf new", SourceSHA256: tc.sourceSHA,
			}, tc.updateID)
			if tc.unversioned {
				command.ProtocolVersion = 0
			}
			appendCmd(t, cp.commandsFile, command)
			if _, err := cp.ProcessCommands(state); err != nil {
				t.Fatal(err)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(state.Pending, pending) {
				t.Fatalf("update changed admission membership: %v -> %v", pending, state.Pending)
			}
			if tc.name == "preparing" {
				rejection, ok := state.RefusedUpdates["6"]
				if !ok || rejection.JobID != 42 || rejection.RunID != 99 || rejection.UpdateID != 6 || !strings.Contains(rejection.Reason, "preparing") {
					t.Fatalf("preparing update refusal was not recorded with exact identity: %+v", rejection)
				}
			}
			if tc.name == "queued" {
				ack, ok := state.AppliedUpdates["6"]
				if !ok || ack.JobID != 42 || ack.RunID != 99 || ack.UpdateID != 6 {
					t.Fatalf("applied update was not acknowledged with exact identity: %+v", ack)
				}
			}
			if !tc.wantUpdate {
				if !bytes.Equal(before, after) {
					t.Fatalf("ineligible update changed an attempt descriptor: %s -> %s", before, after)
				}
				return
			}
			current, err := ReadJobFile(dir, 42)
			if err != nil {
				t.Fatal(err)
			}
			if current.RunID != 99 || current.UpdateID != 6 || current.Cmd != "printf new" || len(current.Tags) != 0 || current.CPU != nil {
				t.Fatalf("queued update did not change only the admitted attempt: %+v", current)
			}
		})
	}
}

func TestQueuedUpdateCannotBeUndoneByDelayedCommands(t *testing.T) {
	dir := t.TempDir()
	state := NewState()
	state.AddPending(42)
	initial := &opsqueue.CommandJob{ID: 42, RunID: 99, Cmd: "original", Tags: []string{db.TagBenchmark}}
	if err := writeJobFile(dir, initial); err != nil {
		t.Fatal(err)
	}
	cp := NewCommandProcessor(filepath.Join(dir, "default.commands"), dir, dir)
	appendCmd(t, cp.commandsFile, opsqueue.NewUpdateCommand(opsqueue.QueueEntry{
		JobID: 42, RunID: 99, Command: "new desired command",
	}, 20))
	appendCmd(t, cp.commandsFile, opsqueue.NewUpdateCommand(opsqueue.QueueEntry{
		JobID: 42, RunID: 99, Command: "stale command", Tags: []string{db.TagBenchmark},
	}, 10))
	appendCmd(t, cp.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: initial})
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	current, err := ReadJobFile(dir, 42)
	if err != nil {
		t.Fatal(err)
	}
	if current.UpdateID != 20 || current.Cmd != "new desired command" || len(current.Tags) != 0 ||
		!slices.Equal(state.Pending, []int64{42}) {
		t.Fatalf("delayed publication rolled back desired state or duplicated work: %+v pending=%v", current, state.Pending)
	}
}

func TestQueuedTagRefreshStillRequiresPinnedSourceMaterialization(t *testing.T) {
	r, _ := initTestRunner(t)
	r.cpuConfig.HostLoadCeiling = 0
	r.gpuInv = &GPUInventory{}
	dir := t.TempDir()
	cpu := 1
	initial := &opsqueue.CommandJob{
		ID: 42, RunID: 99, Dir: dir, Cmd: "touch must-not-run", CPU: &cpu,
		Tags:           []string{db.TagBenchmark},
		SourceManifest: &opsqueue.SourceManifest{SHA256: strings.Repeat("a", 64)},
	}
	if err := writeJobFile(r.queueDir, initial); err != nil {
		t.Fatal(err)
	}
	r.state.AddPending(42)
	cp := NewCommandProcessor(filepath.Join(r.queueDir, "default.commands"), r.queueDir, r.logDir)
	appendCmd(t, cp.commandsFile, opsqueue.NewUpdateCommand(opsqueue.QueueEntry{
		JobID: 42, RunID: 99, WorkingDir: dir, Command: initial.Cmd, CPUAllotment: &cpu,
	}, 1))
	if _, err := cp.ProcessCommands(r.state); err != nil {
		t.Fatal(err)
	}
	r.tryStartNextJob()
	rejection, ok := r.state.Rejected["42"]
	if !ok || rejection.RunID != 99 || rejection.FailureReason != db.FailureReasonPinnedSourceUnavailable {
		t.Fatalf("tag refresh bypassed pinned-source admission: %+v", rejection)
	}
	if _, err := os.Stat(filepath.Join(dir, "must-not-run")); !os.IsNotExist(err) {
		t.Fatalf("mutable checkout command executed despite unavailable pin: %v", err)
	}
}

func TestProcessCommands_TargetedStopIgnoresDifferentRunnerPID(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()
	command := opsqueue.NewStopCommandForRunnerPID(os.Getpid() + 1)
	appendCmd(t, cmdFile, command)
	result, err := NewCommandProcessor(cmdFile, dir, dir).ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}
	if result.StopRequested || state.StopRequested {
		t.Fatal("stop for another runner PID was applied")
	}
}

func TestProcessCommands_HandoverStopPreservesPending(t *testing.T) {
	dir := t.TempDir()
	cmdFile := filepath.Join(dir, "default.commands")
	state := NewState()
	state.AddPending(42)
	appendCmd(t, cmdFile, opsqueue.NewHandoverStopCommandForRunnerPID(os.Getpid()))
	cp := NewCommandProcessor(cmdFile, dir, dir)
	result, err := cp.ProcessCommands(state)
	if err != nil {
		t.Fatal(err)
	}
	if !result.HandoverStopRequested || !state.IsHandoverStopRequested() {
		t.Fatalf("result=%+v handover=%v", result, state.IsHandoverStopRequested())
	}
	if state.PendingEmpty() || len(state.PendingSnapshot()) != 1 || state.PendingSnapshot()[0] != 42 {
		t.Fatalf("pending jobs changed: %v", state.PendingSnapshot())
	}
}
