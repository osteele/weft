package runner

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
)

// TestPreflightEnv_InheritsHomeFromOsEnviron is a regression test for the
// 2026-05-28 incident in which cloud jobs failed with `uv: command not found`.
// runTorchPreflight invoked `uv run --no-sync …` via `bash -lc` but assigned
// cmd.Env = envVars without merging os.Environ. The job's constructed envVars
// does not carry HOME, so the login shell could not source ~/.profile (the
// snippet that adds ~/.local/bin to PATH), and `uv` — installed at
// $HOME/.local/bin/uv on the cloud pytorch image — was unreachable, even
// though uv was on disk. See `weft: torch preflight: uv run --no-sync …` →
// exit 127 in the cloud logs for wj2221–wj2232 on wi3238/wi3244/wi3245.
//
// preflightEnv must merge os.Environ() in so HOME reaches the login shell.
func TestPreflightEnv_InheritsHomeFromOsEnviron(t *testing.T) {
	t.Setenv("HOME", "/regression/home")
	// envVars omits HOME, simulating the cloud-job env (dotenv + job.Env +
	// artifact env). Without merging os.Environ in, bash -lc cannot resolve
	// ~/.profile and `uv` at $HOME/.local/bin/uv becomes unreachable.
	got := preflightEnv([]string{"WEFT_JOB_ID=42"})
	assertEnvVar(t, got, "HOME", "/regression/home")
	assertEnvVar(t, got, "WEFT_JOB_ID", "42")
}

// TestPreflightEnv_JobEnvOverridesParent ensures that explicit job-level env
// (the overlay) still wins over the parent process env, matching the
// last-writer-wins contract mergeEnvVars documents.
func TestPreflightEnv_JobEnvOverridesParent(t *testing.T) {
	t.Setenv("HF_HOME", "/parent/hf")
	assertEnvVar(t, preflightEnv([]string{"HF_HOME=/workspace/.cache/huggingface"}),
		"HF_HOME", "/workspace/.cache/huggingface")
}

func TestTorchPreflightCommandRequiresWorkingCUDA(t *testing.T) {
	if strings.Contains(torchPreflightPythonCode, "torch.cuda.init() if torch.cuda.is_available() else None") {
		t.Fatal("preflight must not skip CUDA initialization when torch reports CUDA unavailable")
	}
	for _, want := range []string{
		torchPreflightPythonStartedMarker,
		torchPreflightTorchImportedMarker,
		"not torch.cuda.is_available()",
		"torch.cuda.init()",
		"torch.zeros(1, device='cuda')",
		"torch.cuda.synchronize()",
	} {
		if !strings.Contains(torchPreflightPythonCode, want) {
			t.Fatalf("preflight code %q missing %q", torchPreflightPythonCode, want)
		}
	}
}

func TestTorchPreflightFailureStage(t *testing.T) {
	tests := []struct {
		name   string
		output string
		want   TorchPreflightFailureStage
	}{
		{
			name:   "resolver fails before Python starts",
			output: "error: no solution found when resolving dependencies",
			want:   TorchPreflightFailureEnvironment,
		},
		{
			name:   "resolver quotes command containing markers",
			output: "failed to run python -c \"print('" + torchPreflightPythonStartedMarker + "')\"",
			want:   TorchPreflightFailureEnvironment,
		},
		{
			name:   "torch import fails",
			output: torchPreflightPythonStartedMarker + "\nModuleNotFoundError: No module named 'torch'",
			want:   TorchPreflightFailureTorchImport,
		},
		{
			name: "CUDA probe fails after torch import",
			output: torchPreflightPythonStartedMarker + "\n" +
				torchPreflightTorchImportedMarker + "\ntorch.cuda.is_available() is false",
			want: TorchPreflightFailureCUDA,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := torchPreflightFailureStage(tt.output); got != tt.want {
				t.Fatalf("torchPreflightFailureStage(%q) = %q, want %q", tt.output, got, tt.want)
			}
		})
	}
}

func TestRunTorchPreflightTimeoutFailsClosedAtObservedStage(t *testing.T) {
	dir := t.TempDir()
	logDir := t.TempDir()
	fakeBin := t.TempDir()
	fakeBash := filepath.Join(fakeBin, "bash")
	script := "#!/bin/sh\nprintf '%s\\n' '" + torchPreflightPythonStartedMarker + "' '" + torchPreflightTorchImportedMarker + "'\nexec sleep 10\n"
	if err := os.WriteFile(fakeBash, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", fakeBin+string(os.PathListSeparator)+os.Getenv("PATH"))

	ei, stage, err := runTorchPreflight(42, dir, "python train.py", nil, NewJobPaths(logDir, 42), 2*time.Second)
	if err == nil {
		t.Fatal("runTorchPreflight returned nil error after timeout")
	}
	if ei.ExitCode != 124 {
		t.Fatalf("exit code = %d, want 124", ei.ExitCode)
	}
	logData, readErr := os.ReadFile(NewJobPaths(logDir, 42).Log)
	if readErr != nil {
		t.Fatal(readErr)
	}
	logText := string(logData)
	if stage != TorchPreflightFailureCUDA {
		t.Fatalf("stage = %q, want %q; log = %q", stage, TorchPreflightFailureCUDA, logText)
	}
	reason, infra := db.ClassifyInfraFailure(torchPreflightFailurePhase(stage), ei.ExitCode, logText)
	if !infra || reason != db.FailureReasonInfraTorchPreflightFailed {
		t.Fatalf("classification = (%q, %t), want (%q, true)", reason, infra, db.FailureReasonInfraTorchPreflightFailed)
	}
	if !strings.Contains(logText, "torch preflight timed out during cuda stage") {
		t.Fatalf("log = %q, want CUDA-stage timeout", logText)
	}
	if strings.Contains(logText, "continuing") {
		t.Fatalf("log = %q, timeout must fail closed", logText)
	}
}

func TestTorchPreflightDeadlineUsesSetupBudgetForScriptEnvironment(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "train.py"), `# /// script
# dependencies = ["torch>=2.2,<2.7", "transformers>=4.44"]
# ///
import torch
`)

	if got := torchPreflightDeadline(dir, "uv run train.py", time.Hour); got != time.Hour {
		t.Fatalf("torchPreflightDeadline() = %s, want setup budget %s", got, time.Hour)
	}
	if got := torchPreflightDeadline(dir, "uv run train.py", 0); got != inventory.DefaultSetupTimeout {
		t.Fatalf("torchPreflightDeadline() = %s, want default setup budget %s", got, inventory.DefaultSetupTimeout)
	}
}

func TestTorchPreflightDeadlineCapsPreparedEnvironmentProbe(t *testing.T) {
	dir := t.TempDir()
	if got := torchPreflightDeadline(dir, "python train.py", time.Hour); got != torchPreflightTimeout {
		t.Fatalf("torchPreflightDeadline() = %s, want probe budget %s", got, torchPreflightTimeout)
	}
	if got := torchPreflightDeadline(dir, "python train.py", 2*time.Second); got != 2*time.Second {
		t.Fatalf("torchPreflightDeadline() = %s, want tighter setup budget %s", got, 2*time.Second)
	}
}

func TestTorchPreflightFailurePhase(t *testing.T) {
	tests := map[TorchPreflightFailureStage]db.FailurePhase{
		TorchPreflightFailureEnvironment: db.PhaseTorchPreflightEnvironment,
		TorchPreflightFailureTorchImport: db.PhaseTorchPreflightImport,
		TorchPreflightFailureCUDA:        db.PhaseTorchPreflightCUDA,
	}
	for stage, want := range tests {
		if got := torchPreflightFailurePhase(stage); got != want {
			t.Fatalf("torchPreflightFailurePhase(%q) = %q, want %q", stage, got, want)
		}
	}
}

func TestTorchPreflightCommandUsesUVRunWithLock(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(""), 0o644); err != nil {
		t.Fatal(err)
	}
	got := torchPreflightShellCommand(dir, "uv run train.py")
	if !strings.HasPrefix(got, "uv run --no-sync python -c ") {
		t.Fatalf("command = %q, want uv-managed python", got)
	}
}

func TestTorchPreflightCommandFallsBackToPython3WithoutLock(t *testing.T) {
	got := torchPreflightShellCommand(t.TempDir(), "python train.py")
	for _, want := range []string{"command -v python3", "python3 -c", "neither python nor python3"} {
		if !strings.Contains(got, want) {
			t.Fatalf("command = %q, missing %q", got, want)
		}
	}
	if strings.HasPrefix(got, "python -c ") {
		t.Fatalf("command = %q, want interpreter fallback instead of bare python", got)
	}
}

func TestTorchPreflightCommandUsesScriptDependencies(t *testing.T) {
	dir := t.TempDir()
	script := `# /// script
# dependencies = ["torch>=2.2", "transformers>=4.44"]
# ///
import torch
`
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	got := torchPreflightShellCommand(dir, "uv run train.py")
	for _, want := range []string{
		"uv run --isolated",
		"--with 'torch>=2.2'",
		"--with 'transformers>=4.44'",
		"python -c",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("command = %q, missing %q", got, want)
		}
	}
	if strings.Contains(got, "--no-sync") {
		t.Fatalf("command = %q, script preflight must not use project --no-sync", got)
	}
}

func TestShouldRunTorchPreflightSkipsProjectTorchForScriptImage(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "pyproject.toml"), `[project]
dependencies = ["torch==2.6.0"]
`)
	writeFile(t, filepath.Join(dir, "profile_sglang.py"), `# /// script
# [tool.weft]
# image = "lmsysorg/sglang:dev-cu13"
# gpu-arch-max = "any"
# ///
print("sglang runtime owns torch")
`)

	meta, err := dataloc.ScanScriptMeta(dir, "uv run profile_sglang.py")
	if err != nil {
		t.Fatal(err)
	}
	if shouldRunTorchPreflight(dir, "uv run profile_sglang.py", meta) {
		t.Fatal("shouldRunTorchPreflight = true, want false for script image runtime")
	}
}

func TestShouldRunTorchPreflightSkipsProjectTorchForProjectRuntimeImage(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "pyproject.toml"), `[project]
dependencies = ["torch==2.6.0"]
`)
	writeFile(t, filepath.Join(dir, ".weft.toml"), `[cloud]
image = "sglang:dev-cu13"
`)
	writeFile(t, filepath.Join(dir, "profile_sglang.py"), `print("sglang runtime owns torch")
`)

	meta, err := dataloc.ScanScriptMeta(dir, "uv run profile_sglang.py")
	if err != nil {
		t.Fatal(err)
	}
	if shouldRunTorchPreflight(dir, "uv run profile_sglang.py", meta) {
		t.Fatal("shouldRunTorchPreflight = true, want false for project runtime image")
	}
}

func TestShouldRunTorchPreflightSkipsProjectTorchForIsolatedScript(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "pyproject.toml"), `[project]
dependencies = ["torch==2.6.0"]
`)
	writeFile(t, filepath.Join(dir, "train.py"), `# /// script
# [tool.weft]
# isolated = true
# ///
print("isolated runtime")
`)

	meta, err := dataloc.ScanScriptMeta(dir, "uv run train.py")
	if err != nil {
		t.Fatal(err)
	}
	if shouldRunTorchPreflight(dir, "uv run train.py", meta) {
		t.Fatal("shouldRunTorchPreflight = true, want false for isolated script runtime")
	}
}

func TestShouldRunTorchPreflightRunsForScriptTorchDependencies(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "train.py"), `# /// script
# dependencies = ["torch>=2.2"]
# [tool.weft]
# image = "pytorch/pytorch:2.6.0-cuda12.4-cudnn9-runtime"
# ///
import torch
`)

	meta, err := dataloc.ScanScriptMeta(dir, "uv run train.py")
	if err != nil {
		t.Fatal(err)
	}
	if !shouldRunTorchPreflight(dir, "uv run train.py", meta) {
		t.Fatal("shouldRunTorchPreflight = false, want true for script torch dependencies")
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestTorchPreflightCommandBindsScriptRequiresPython(t *testing.T) {
	dir := t.TempDir()
	script := `# /// script
# requires-python = ">=3.11,<3.14"
# dependencies = ["torch>=2.2,<2.7"]
# ///
import torch
`
	writeFile(t, filepath.Join(dir, "screen.py"), script)
	got := torchPreflightShellCommand(dir, "uv run screen.py")
	// Without the bound, uv resolves against the image default interpreter;
	// on an image defaulting to 3.14 that leaves torch<2.7 with no wheel.
	if !strings.Contains(got, `--python '>=3.11,<3.14'`) {
		t.Fatalf("command = %q, want the script requires-python bound", got)
	}
	if !strings.Contains(got, "--with 'torch>=2.2,<2.7'") {
		t.Fatalf("command = %q, want the script dependencies preserved", got)
	}
}

func TestTorchPreflightCommandOmitsPythonWithoutRequiresPython(t *testing.T) {
	dir := t.TempDir()
	script := `# /// script
# dependencies = ["torch>=2.2"]
# ///
import torch
`
	writeFile(t, filepath.Join(dir, "train.py"), script)
	got := torchPreflightShellCommand(dir, "uv run train.py")
	if strings.Contains(got, "--python") {
		t.Fatalf("command = %q, want no interpreter request when the script declares no bound", got)
	}
}

// A direct `uv run script.py` runs in the script's environment, so setup skips
// the project sync (decision 0023). The preflight must not then probe the
// project environment nothing populated — with --no-sync it would import from
// an empty venv and fail by construction, killing a job whose real environment
// is fine.
func TestShouldRunTorchPreflight_SkipsProjectEnvForDirectUVRunScript(t *testing.T) {
	dir := t.TempDir()
	// A project that declares torch: this is what makes JobUsesTorch true and
	// previously dragged the preflight into the project environment.
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"),
		[]byte("[project]\nname = \"p\"\ndependencies = [\"torch>=2.6,<2.7\"]\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(""), 0o644); err != nil {
		t.Fatal(err)
	}
	// An orchestrator script that declares no dependencies of its own.
	script := "orchestrate.py"
	if err := os.WriteFile(filepath.Join(dir, script),
		[]byte("# /// script\n# dependencies = []\n# ///\nprint('hi')\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	if got := dataloc.DirectUVRunPEP723Script(dir, "uv run "+script); got == "" {
		t.Fatalf("fixture does not read as a direct uv run of a PEP 723 script")
	}
	if shouldRunTorchPreflight(dir, "uv run "+script, nil) {
		t.Error("preflight ran for a command whose environment is the script env, not the project env")
	}

	// A command that is NOT script-owned still gets the preflight from the
	// project's torch declaration — the guard must not disable it wholesale.
	if !shouldRunTorchPreflight(dir, "python train.py", nil) {
		t.Error("preflight skipped for a project-env command that declares torch")
	}
}

// TestRunTorchPreflightFindsUVWhenLoginProfileRebuildsPath is a regression
// test for wb209: runpod/base's login profile rebuilds PATH without
// ~/.local/bin, where the rental bootstrap installs uv and which it puts on
// the agent's PATH, so the preflight's `bash -lc` failed with
// `uv: command not found` (exit 127) although the job command, which runs
// under `bash -c` with that PATH, could find uv.
func TestRunTorchPreflightFindsUVWhenLoginProfileRebuildsPath(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	writeLoginProfileResettingPath(t, home)
	localBin := filepath.Join(home, ".local", "bin")
	writeExecutable(t, filepath.Join(localBin, "uv"), "#!/bin/sh\necho 'weft: torch preflight ok'\n")
	t.Setenv("PATH", localBin+string(os.PathListSeparator)+os.Getenv("PATH"))
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte("version = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	logDir := t.TempDir()

	_, stage, err := runTorchPreflight(42, dir, "python train.py", nil, NewJobPaths(logDir, 42), 30*time.Second)
	if err != nil {
		logData, _ := os.ReadFile(NewJobPaths(logDir, 42).Log)
		t.Fatalf("runTorchPreflight: %v (stage %q); log:\n%s", err, stage, logData)
	}
}

// TestRunTorchPreflightProbesTheJobsPython: the preflight stands in for the
// job, so it must select the python the job's PATH selects, not one from a
// tool directory the job never sees.
func TestRunTorchPreflightProbesTheJobsPython(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	writeLoginProfileResettingPath(t, home)
	jobBin := t.TempDir()
	for _, name := range []string{"python", "python3"} {
		writeExecutable(t, filepath.Join(jobBin, name), "#!/bin/sh\necho 'weft: torch preflight ok'\n")
		writeExecutable(t, filepath.Join(home, ".local", "share", "mise", "installs", "python", "latest", "bin", name),
			"#!/bin/sh\necho 'not the job python' >&2\nexit 3\n")
	}
	t.Setenv("PATH", jobBin+string(os.PathListSeparator)+os.Getenv("PATH"))
	logDir := t.TempDir()

	_, stage, err := runTorchPreflight(42, t.TempDir(), "python train.py", nil, NewJobPaths(logDir, 42), 30*time.Second)
	if err != nil {
		logData, _ := os.ReadFile(NewJobPaths(logDir, 42).Log)
		t.Fatalf("runTorchPreflight: %v (stage %q); log:\n%s", err, stage, logData)
	}
}

func writeLoginProfileResettingPath(t *testing.T, home string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(home, ".bash_profile"), []byte("PATH=/usr/bin:/bin\nexport PATH\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func writeExecutable(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o755); err != nil {
		t.Fatal(err)
	}
}
