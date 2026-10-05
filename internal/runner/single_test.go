package runner

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
)

func TestRunSingleJob_EchoHello(t *testing.T) {
	logDir := t.TempDir()

	cfg := SingleJobConfig{
		JobID:          42,
		Job:            opsqueue.CommandJob{Cmd: "echo hello"},
		LogDir:         logDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		logData, _ := os.ReadFile(NewJobPaths(logDir, 51).Log)
		t.Fatalf("RunSingleJob: %v\nlog:\n%s", err, logData)
	}
	if ei.ExitCode != 0 {
		t.Errorf("exit code = %d, want 0", ei.ExitCode)
	}

	// Check that key files were written
	paths := NewJobPaths(logDir, 42)

	for _, check := range []struct {
		name string
		path string
	}{
		{"log", paths.Log},
		{"status", paths.Status},
		{"meta", paths.Meta},
		{"completion", paths.Completion},
		{"phases", paths.Phases},
	} {
		if _, err := os.Stat(check.path); err != nil {
			t.Errorf("%s file not found: %s", check.name, check.path)
		}
	}

	// Verify status file contains exit code 0
	code, ok := ReadStatusFile(paths.Status)
	if !ok {
		t.Fatal("could not read status file")
	}
	if code != 0 {
		t.Errorf("status file exit code = %d, want 0", code)
	}

	// Verify log contains "hello"
	logData, err := os.ReadFile(paths.Log)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	if got := string(logData); !strings.Contains(got, "hello") {
		t.Errorf("log does not contain 'hello': %s", got)
	}
}

func TestRunSingleJob_TorchPreflightTimeoutWritesTerminalStatus(t *testing.T) {
	installBenchmarkGPUFixture(t, "idle")
	logDir := t.TempDir()
	workingDir := t.TempDir()
	if err := os.WriteFile(
		filepath.Join(workingDir, "pyproject.toml"),
		[]byte("[project]\nname = \"preflight-timeout\"\nversion = \"0.1.0\"\ndependencies = [\"torch\"]\n"),
		0o644,
	); err != nil {
		t.Fatal(err)
	}

	fakeBin := t.TempDir()
	fakeBash := filepath.Join(fakeBin, "bash")
	script := "#!/bin/sh\nprintf '%s\\n' '" + torchPreflightPythonStartedMarker + "' '" + torchPreflightTorchImportedMarker + "'\nexec sleep 10\n"
	if err := os.WriteFile(fakeBash, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeBin+string(os.PathListSeparator)+os.Getenv("PATH"))

	const jobID = 420
	ei, err := RunSingleJob(SingleJobConfig{
		JobID:          jobID,
		Job:            opsqueue.CommandJob{Cmd: "python train.py", GPU: "0"},
		LogDir:         logDir,
		WorkingDir:     workingDir,
		SampleInterval: 10 * time.Millisecond,
		SetupTimeout:   100 * time.Millisecond,
		SetupPrewarmed: true,
		SkipProbes:     true,
	})
	if err == nil {
		t.Fatal("RunSingleJob returned nil error after torch preflight timeout")
	}
	if ei.ExitCode != ExitCodeSetupTimeout {
		t.Fatalf("exit code = %d, want %d", ei.ExitCode, ExitCodeSetupTimeout)
	}

	paths := NewJobPaths(logDir, jobID)
	code, ok := ReadStatusFile(paths.Status)
	if !ok {
		t.Fatal("torch preflight timeout did not write the terminal status file")
	}
	if code != ExitCodeSetupTimeout {
		t.Fatalf("status exit code = %d, want %d", code, ExitCodeSetupTimeout)
	}
	if _, statErr := os.Stat(paths.Completion); statErr != nil {
		t.Fatalf("completion record missing after torch preflight timeout: %v", statErr)
	}
}

func TestRunSingleJob_DefaultTMPDIR(t *testing.T) {
	logDir := t.TempDir()
	workingDir := t.TempDir()
	t.Setenv("TMPDIR", "")

	cfg := SingleJobConfig{
		JobID:          43,
		Job:            opsqueue.CommandJob{Cmd: `test -d "$TMPDIR" && case "$TMPDIR" in */output/tmp) echo "$TMPDIR";; *) exit 2;; esac`},
		LogDir:         logDir,
		WorkingDir:     workingDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		paths := NewJobPaths(logDir, 43)
		log, _ := os.ReadFile(paths.Log)
		t.Fatalf("exit code = %d, want 0\n%s", ei.ExitCode, log)
	}
}

func TestRunSingleJob_ExplicitTMPDIRWins(t *testing.T) {
	logDir := t.TempDir()
	workingDir := t.TempDir()
	explicit := filepath.Join(workingDir, "explicit-tmp")
	if err := os.MkdirAll(explicit, 0o755); err != nil {
		t.Fatalf("mkdir explicit tmp: %v", err)
	}
	t.Setenv("TMPDIR", "")

	cfg := SingleJobConfig{
		JobID:          44,
		Job:            opsqueue.CommandJob{Cmd: `test -d "$TMPDIR" && case "$TMPDIR" in */explicit-tmp) echo "$TMPDIR";; *) exit 2;; esac`, Env: []string{"TMPDIR=" + explicit}},
		LogDir:         logDir,
		WorkingDir:     workingDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", ei.ExitCode)
	}
}

func TestRunSingleJob_AppendsPrewarmLogWithoutSkippingSetup(t *testing.T) {
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "pyproject.toml"), []byte("[project]\nname='p'\nversion='0.1.0'\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}
	venvDir := filepath.Join(workDir, ".venv")
	if err := os.MkdirAll(venvDir, 0o755); err != nil {
		t.Fatalf("mkdir .venv: %v", err)
	}
	if err := os.WriteFile(filepath.Join(venvDir, "pyvenv.cfg"), []byte("home = test\n"), 0o644); err != nil {
		t.Fatalf("write pyvenv.cfg: %v", err)
	}
	prewarmLog := filepath.Join(t.TempDir(), "prewarm.log")
	if err := os.WriteFile(prewarmLog, []byte("Downloading HF model: example/model\n"), 0o644); err != nil {
		t.Fatalf("write prewarm log: %v", err)
	}

	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "uv"), []byte("#!/bin/sh\necho fake uv sync\nexit 0\n"), 0o755); err != nil {
		t.Fatalf("write fake uv: %v", err)
	}
	cfg := SingleJobConfig{
		JobID:      43,
		Job:        opsqueue.CommandJob{Cmd: "echo run", Env: []string{"PATH=" + binDir + ":" + os.Getenv("PATH")}},
		WorkingDir: workDir,
		LogDir:     t.TempDir(),
		// Generous because this shells out: the setup step forks a shell and
		// runs the fake uv script above. Under `just check` the whole suite
		// competes for CPU, and 1s was close enough to process-spawn latency
		// that this test failed roughly one run in two — always with
		// "setup command timed out after 1s", never with a wrong result. The
		// timeout is here to catch a hang, not to assert a latency budget.
		SetupTimeout:    30 * time.Second,
		SetupPrewarmLog: prewarmLog,
		SkipProbes:      true,
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", ei.ExitCode)
	}
	data, err := os.ReadFile(NewJobPaths(cfg.LogDir, 43).Log)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	log := string(data)
	if !strings.Contains(log, "Downloading HF model: example/model") {
		t.Fatalf("log missing prewarm content: %s", log)
	}
	if !strings.Contains(log, "uv sync") {
		t.Fatalf("log missing setup command output/header: %s", log)
	}
}

func TestRunSingleJob_SkipsProjectSetupForDirectPEP723Script(t *testing.T) {
	workDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(workDir, "pyproject.toml"), []byte("[project]\nname='p'\nversion='0.1.0'\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "uv.lock"), []byte("version = 1\nrevision = 3\nrequires-python = '>=3.11'\n"), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "script.py"), []byte("# /// script\n# dependencies = []\n# ///\n"), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	binDir := filepath.Join(t.TempDir(), "bin")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatalf("mkdir bin: %v", err)
	}
	if err := os.WriteFile(filepath.Join(binDir, "uv"), []byte("#!/bin/sh\necho \"$*\" >> \"$UV_CALLS\"\n[ \"$1\" = run ] || exit 91\necho script ran\n"), 0o755); err != nil {
		t.Fatalf("write fake uv: %v", err)
	}
	callsPath := filepath.Join(t.TempDir(), "uv-calls")
	logDir := t.TempDir()
	cfg := SingleJobConfig{
		JobID:      45,
		Job:        opsqueue.CommandJob{Cmd: "uv run script.py", Env: []string{"PATH=" + binDir + ":" + os.Getenv("PATH"), "UV_CALLS=" + callsPath}},
		WorkingDir: workDir,
		LogDir:     logDir,
		SkipProbes: true,
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", ei.ExitCode)
	}
	calls, err := os.ReadFile(callsPath)
	if err != nil {
		t.Fatalf("read uv calls: %v", err)
	}
	if got := strings.TrimSpace(string(calls)); got != "run script.py" {
		t.Fatalf("uv calls = %q, want only the script invocation", got)
	}
	logData, err := os.ReadFile(NewJobPaths(logDir, 45).Log)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	log := string(logData)
	if !strings.Contains(log, "skipping project uv sync: direct uv run selects PEP 723 script environment for script.py") {
		t.Fatalf("log missing setup skip reason: %s", log)
	}
	if strings.Contains(log, "setup command: uv sync") {
		t.Fatalf("project setup ran before script: %s", log)
	}
}

func TestWriteCompletionRecordIncludesFinalRSS(t *testing.T) {
	logDir := t.TempDir()
	paths := NewJobPaths(logDir, 77)
	err := WriteCompletionRecord(paths, ExitInfo{ExitCode: 0}, RunningJobState{
		FinalRSSKB:    12345,
		PeakRSSFromTS: 20000,
		DiskPath:      "/runtime/jobs/77/source/project",
	}, "", "", 100, 130, nil)
	if err != nil {
		t.Fatalf("WriteCompletionRecord: %v", err)
	}
	data, err := os.ReadFile(paths.Completion)
	if err != nil {
		t.Fatalf("read completion: %v", err)
	}
	var rec CompletionRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		t.Fatalf("unmarshal completion: %v", err)
	}
	if rec.FinalRSSKB != 12345 {
		t.Fatalf("final_rss_kb = %d, want 12345", rec.FinalRSSKB)
	}
	if rec.RuntimeWorkingDir != "/runtime/jobs/77/source/project" {
		t.Fatalf("runtime_working_dir = %q, want attempt directory", rec.RuntimeWorkingDir)
	}
}

func TestRunSingleJob_FailingCommand(t *testing.T) {
	logDir := t.TempDir()

	cfg := SingleJobConfig{
		JobID:          99,
		Job:            opsqueue.CommandJob{Cmd: "exit 42"},
		LogDir:         logDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 42 {
		t.Errorf("exit code = %d, want 42", ei.ExitCode)
	}

	// Check failure reason file exists
	paths := NewJobPaths(logDir, 99)
	reason := ReadFailureReasonFile(paths.FailureReason)
	if reason == "" {
		t.Error("expected failure reason to be written")
	}
}

func TestRunSingleJob_RunTimeoutClassifiedAsRunTimeout(t *testing.T) {
	// FR2: a run-phase MaxTime overrun forces exit 124, but it must be labeled
	// run_timeout, not setup_timeout (which shares exit code 124).
	logDir := t.TempDir()

	cfg := SingleJobConfig{
		JobID:          77,
		Job:            opsqueue.CommandJob{Cmd: "sleep 30"},
		LogDir:         logDir,
		MaxTime:        200 * time.Millisecond,
		SampleInterval: 50 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 124 {
		t.Errorf("exit code = %d, want 124 (timed out)", ei.ExitCode)
	}

	reason := ReadFailureReasonFile(NewJobPaths(logDir, 77).FailureReason)
	if reason != FailureReasonRunTimeout {
		t.Fatalf("failure reason = %q, want %q (run-phase timeout must not be setup_timeout)", reason, FailureReasonRunTimeout)
	}
}

func TestRunSingleJob_WorkingDir(t *testing.T) {
	logDir := t.TempDir()
	workDir := t.TempDir()

	// Create a file in the work dir to verify we're in the right place
	os.WriteFile(filepath.Join(workDir, "marker.txt"), []byte("found"), 0644)

	cfg := SingleJobConfig{
		JobID:          7,
		Job:            opsqueue.CommandJob{Cmd: "cat marker.txt"},
		LogDir:         logDir,
		WorkingDir:     workDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Errorf("exit code = %d, want 0", ei.ExitCode)
	}

	logData, _ := os.ReadFile(NewJobPaths(logDir, 7).Log)
	if !strings.Contains(string(logData), "found") {
		t.Error("expected 'found' in log output")
	}
}

func TestRunSingleJob_OnPhase(t *testing.T) {
	logDir := t.TempDir()

	var phases []string
	cfg := SingleJobConfig{
		JobID:          50,
		Job:            opsqueue.CommandJob{Cmd: "echo phase-test"},
		LogDir:         logDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
		OnPhase: func(phase string) {
			phases = append(phases, phase)
		},
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Errorf("exit code = %d, want 0", ei.ExitCode)
	}

	if len(phases) < 2 {
		t.Fatalf("expected at least 2 phase callbacks, got %d: %v", len(phases), phases)
	}
	if phases[0] != "setup" {
		t.Errorf("first phase = %q, want %q", phases[0], "setup")
	}
	if phases[1] != "running" {
		t.Errorf("second phase = %q, want %q", phases[1], "running")
	}
}

func TestRunSingleJob_DirenvEnvAppliedAndJobEnvOverrides(t *testing.T) {
	skipSlowInShort(t)
	logDir := t.TempDir()
	workDir := t.TempDir()

	if err := os.WriteFile(filepath.Join(workDir, ".envrc"), []byte("export FOO=from_direnv\n"), 0o644); err != nil {
		t.Fatalf("write .envrc: %v", err)
	}
	originalResolveDirenvEnv := resolveDirenvEnv
	resolveDirenvEnv = func(string, []string, string, time.Duration) ([]string, ExitInfo, error) {
		return []string{"FOO=from_direnv"}, ExitInfo{}, nil
	}
	t.Cleanup(func() { resolveDirenvEnv = originalResolveDirenvEnv })

	cfg := SingleJobConfig{
		JobID: 51,
		Job: opsqueue.CommandJob{
			Cmd: `printf '%s\n' "$FOO"`,
			Env: []string{"FOO=from_job"},
		},
		LogDir:         logDir,
		WorkingDir:     workDir,
		SampleInterval: 100 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", ei.ExitCode)
	}

	logData, err := os.ReadFile(NewJobPaths(logDir, 51).Log)
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	if !strings.Contains(string(logData), "from_job") {
		t.Fatalf("expected log to contain overridden direnv value, got %s", logData)
	}
}

func TestRunSingleJob_WallTimeStopsRunAndMarksCommandStart(t *testing.T) {
	skipSlowInShort(t)
	logDir := t.TempDir()
	// The wall budget counts setup, so it must comfortably exceed setup on a
	// loaded machine (a 100 ms budget expired before the command started),
	// while the command must outlast it by far: the property is that a
	// deadline reached during the command stops it, not how fast.
	cfg := SingleJobConfig{
		JobID: 52,
		Job: opsqueue.CommandJob{
			Cmd: "sleep 600",
		},
		LogDir:         logDir,
		WorkingDir:     t.TempDir(),
		SampleInterval: 20 * time.Millisecond,
		WallTime:       5 * time.Second,
		SkipProbes:     true,
	}

	started := time.Now()
	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if elapsed := time.Since(started); elapsed >= 300*time.Second {
		t.Fatalf("wall deadline took %v; the command ran to completion instead of being stopped", elapsed)
	}
	if ei.ExitCode != 124 {
		t.Fatalf("exit code = %d, want 124", ei.ExitCode)
	}
	paths := NewJobPaths(logDir, cfg.JobID)
	if reason := ReadFailureReasonFile(paths.FailureReason); reason != FailureReasonWallTimeout {
		t.Fatalf("failure reason = %q, want %q", reason, FailureReasonWallTimeout)
	}
	logData, readErr := os.ReadFile(paths.Log)
	if readErr != nil {
		t.Fatalf("read log: %v", readErr)
	}
	if !strings.Contains(string(logData), "weft: command starting\n") {
		t.Fatalf("log lacks command-start marker:\n%s", logData)
	}
}

func TestRunSingleJob_CommandStartMarkerPrecedesOutput(t *testing.T) {
	logDir := t.TempDir()
	cfg := SingleJobConfig{
		JobID: 53,
		Job: opsqueue.CommandJob{
			Cmd: "printf 'USER_OUTPUT\\n'",
		},
		LogDir:         logDir,
		WorkingDir:     t.TempDir(),
		SampleInterval: 20 * time.Millisecond,
		SkipProbes:     true,
	}

	ei, err := RunSingleJob(cfg)
	if err != nil {
		t.Fatalf("RunSingleJob: %v", err)
	}
	if ei.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", ei.ExitCode)
	}
	logData, readErr := os.ReadFile(NewJobPaths(logDir, cfg.JobID).Log)
	if readErr != nil {
		t.Fatalf("read log: %v", readErr)
	}
	logText := string(logData)
	marker := strings.Index(logText, "weft: command starting\n")
	output := strings.LastIndex(logText, "USER_OUTPUT\n")
	if marker < 0 || output < 0 || marker >= output {
		t.Fatalf("command-start marker does not precede command output:\n%s", logText)
	}
}

func TestRunSingleJob_EmptyCommand(t *testing.T) {
	logDir := t.TempDir()

	cfg := SingleJobConfig{
		JobID:      1,
		Job:        opsqueue.CommandJob{},
		LogDir:     logDir,
		SkipProbes: true,
	}

	ei, err := RunSingleJob(cfg)
	if err == nil {
		t.Fatal("expected error for empty command")
	}
	if ei.ExitCode != 1 {
		t.Errorf("exit code = %d, want 1", ei.ExitCode)
	}
}
