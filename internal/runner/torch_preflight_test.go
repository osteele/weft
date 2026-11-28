package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/sysload"
)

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

func TestTorchPreflightTimeoutClassificationRequiresRunnerDeadline(t *testing.T) {
	tests := []struct {
		name  string
		stage TorchPreflightFailureStage
		err   error
		want  string
		infra bool
	}{
		{"positive environment deadline", TorchPreflightFailureEnvironment, context.DeadlineExceeded, db.FailureReasonInfraTorchEnvironmentTimeout, true},
		{"dependency resolution error", TorchPreflightFailureEnvironment, errors.New("resolver rejected dependency"), db.FailureReasonTorchPreflightEnvironmentFailed, false},
		{"environment exit 124 alone", TorchPreflightFailureEnvironment, errors.New("child exited 124"), db.FailureReasonTorchPreflightEnvironmentFailed, false},
		{"torch import deadline", TorchPreflightFailureTorchImport, context.DeadlineExceeded, db.FailureReasonTorchPreflightImportFailed, false},
		{"CUDA deadline", TorchPreflightFailureCUDA, context.DeadlineExceeded, db.FailureReasonInfraTorchPreflightFailed, true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reason, infra := classifyTorchPreflightFailure(tt.stage, 124, tt.err)
			if reason != tt.want || infra != tt.infra {
				t.Fatalf("classification = (%q, %t), want (%q, %t)", reason, infra, tt.want, tt.infra)
			}
		})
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
	// The default probe budget stretches with load, so it is checked against
	// its bounds, not an exact value that only holds on an idle host.
	if got := torchPreflightDeadline(dir, "python train.py", time.Hour); got < torchPreflightTimeout || got > torchPreflightTimeout*sysload.MaxBudgetFactor {
		t.Fatalf("torchPreflightDeadline() = %s, want probe budget within [%s, %s]", got, torchPreflightTimeout, torchPreflightTimeout*sysload.MaxBudgetFactor)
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
	if ShouldRunTorchPreflight(dir, "uv run profile_sglang.py", meta, "", nil) {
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
	if ShouldRunTorchPreflight(dir, "uv run profile_sglang.py", meta, "", nil) {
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
	if ShouldRunTorchPreflight(dir, "uv run train.py", meta, "", nil) {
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
	if !ShouldRunTorchPreflight(dir, "uv run train.py", meta, "", nil) {
		t.Fatal("shouldRunTorchPreflight = false, want true for script torch dependencies")
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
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
	if ShouldRunTorchPreflight(dir, "uv run "+script, nil, "", nil) {
		t.Error("preflight ran for a command whose environment is the script env, not the project env")
	}

	// A command that is NOT script-owned still gets the preflight from the
	// project's torch declaration — the guard must not disable it wholesale.
	if !ShouldRunTorchPreflight(dir, "python train.py", nil, "", nil) {
		t.Error("preflight skipped for a project-env command that declares torch")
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

// Inherited SSH markers make noninteractive Bash read the account's bashrc.
// Interpreter fixtures must resolve their controlled tools without that file.
func disableInheritedSSHShellStartup(t *testing.T) {
	t.Helper()
	for _, name := range [...]string{"SSH_CLIENT", "SSH2_CLIENT", "SSH_CONNECTION", "SSH_TTY"} {
		t.Setenv(name, "")
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTorchPreflightScriptEnvironmentRedirection(t *testing.T) {
	dir := t.TempDir()
	writeFile(t, filepath.Join(dir, "pyproject.toml"), "[project]\nname = 'p'\ndependencies = ['torch==2.6.0']\n")
	for _, tc := range []struct {
		name, metadata string
		env            []string
		want           bool
	}{
		{"isolated", "# [tool.weft]\n# isolated = true\n", nil, false},
		{"metadata", "# [tool.weft]\n# isolated = true\n# [tool.weft.env]\n# PYTHONPATH = '/project'\n", nil, true},
		{"persisted", "# [tool.weft]\n# isolated = true\n", []string{"PYTHONPATH=/project"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writeFile(t, filepath.Join(dir, "train.py"), "# /// script\n# dependencies = []\n"+tc.metadata+"# ///\n")
			meta, err := dataloc.ScanScriptMeta(dir, "uv run train.py")
			if err != nil {
				t.Fatal(err)
			}
			if got := ShouldRunTorchPreflight(dir, "uv run train.py", meta, "none", tc.env); got != tc.want {
				t.Fatalf("preflight = %v, want %v", got, tc.want)
			}
		})
	}
}
