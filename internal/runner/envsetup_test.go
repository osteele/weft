package runner

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
)

func TestDetectSetupCommand(t *testing.T) {
	tests := []struct {
		name  string
		setup func(dir string)
		want  string
	}{
		{
			name:  "empty directory",
			setup: func(dir string) {},
			want:  "",
		},
		{
			name: "uv: pyproject.toml + .venv",
			setup: func(dir string) {
				os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\n"), 0644)
				os.MkdirAll(filepath.Join(dir, ".venv"), 0755)
			},
			want: "uv sync",
		},
		{
			name: "uv: pyproject.toml + uv.lock (no .venv)",
			setup: func(dir string) {
				os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\n"), 0644)
				os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(""), 0644)
			},
			want: "uv sync",
		},
		{
			name: "pyproject.toml alone is not detected",
			setup: func(dir string) {
				os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\n"), 0644)
			},
			want: "",
		},
		{
			name: "pixi.toml",
			setup: func(dir string) {
				os.WriteFile(filepath.Join(dir, "pixi.toml"), []byte(""), 0644)
			},
			want: "pixi install",
		},
		{
			name: "pixi.lock only",
			setup: func(dir string) {
				os.WriteFile(filepath.Join(dir, "pixi.lock"), []byte(""), 0644)
			},
			want: "pixi install",
		},
		{
			name: "environment.yml",
			setup: func(dir string) {
				os.WriteFile(filepath.Join(dir, "environment.yml"), []byte(""), 0644)
			},
			want: "conda env update",
		},
		{
			name: ".envrc",
			setup: func(dir string) {
				os.WriteFile(filepath.Join(dir, ".envrc"), []byte(""), 0644)
			},
			want: `direnv allow && eval "$(direnv export bash)"`,
		},
		{
			name: "uv takes priority over pixi",
			setup: func(dir string) {
				os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\n"), 0644)
				os.MkdirAll(filepath.Join(dir, ".venv"), 0755)
				os.WriteFile(filepath.Join(dir, "pixi.toml"), []byte(""), 0644)
			},
			want: "uv sync",
		},
		{
			name: "pixi takes priority over conda",
			setup: func(dir string) {
				os.WriteFile(filepath.Join(dir, "pixi.toml"), []byte(""), 0644)
				os.WriteFile(filepath.Join(dir, "environment.yml"), []byte(""), 0644)
			},
			want: "pixi install",
		},
		{
			name: "conda takes priority over direnv",
			setup: func(dir string) {
				os.WriteFile(filepath.Join(dir, "environment.yml"), []byte(""), 0644)
				os.WriteFile(filepath.Join(dir, ".envrc"), []byte(""), 0644)
			},
			want: "conda env update",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			tt.setup(dir)
			got := DetectSetupCommand(dir)
			if got != tt.want {
				t.Errorf("DetectSetupCommand() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRunSetupCommand_Timeout(t *testing.T) {
	dir := t.TempDir()
	logDir := t.TempDir()
	paths := NewJobPaths(logDir, 999)

	start := time.Now()
	ei, err := RunSetupCommand("sleep 300", 999, dir, nil, paths, 1*time.Second, "sleep 300")
	elapsed := time.Since(start)

	if err == nil {
		t.Fatal("expected error from timed-out setup command")
	}
	if ei.ExitCode != 124 {
		t.Fatalf("exit code = %d, want 124 (timeout convention)", ei.ExitCode)
	}
	if elapsed > 15*time.Second {
		t.Fatalf("setup should have been killed quickly, took %s", elapsed)
	}
}

func TestPyprojectDependsOnTorch(t *testing.T) {
	dir := t.TempDir()
	pyproject := filepath.Join(dir, "pyproject.toml")
	if err := os.WriteFile(pyproject, []byte("[project]\ndependencies = [\"torch>=2.6\"]\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}

	got, err := pyprojectDependsOnTorch(pyproject)
	if err != nil {
		t.Fatalf("pyprojectDependsOnTorch() error = %v", err)
	}
	if !got {
		t.Fatal("pyprojectDependsOnTorch() = false, want true")
	}
}

func TestPyprojectDependsOnTorch_FalseWhenMissing(t *testing.T) {
	dir := t.TempDir()
	pyproject := filepath.Join(dir, "pyproject.toml")
	if err := os.WriteFile(pyproject, []byte("[project]\ndependencies = [\"numpy>=1.0\"]\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}

	got, err := pyprojectDependsOnTorch(pyproject)
	if err != nil {
		t.Fatalf("pyprojectDependsOnTorch() error = %v", err)
	}
	if got {
		t.Fatal("pyprojectDependsOnTorch() = true, want false")
	}
}

func TestSetupSkipReason(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "train.py")
	if err := os.WriteFile(script, []byte("# /// script\n# dependencies = []\n# ///\n"), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	isolated := &dataloc.ScriptMeta{Isolated: true}
	notIsolated := &dataloc.ScriptMeta{GPU: "nvidia"}

	tests := []struct {
		name     string
		setupCmd string
		command  string
		meta     *dataloc.ScriptMeta
		wantSkip bool
	}{
		{"uv sync + isolated", "uv sync", "python train.py", isolated, true},
		{"uv sync + inferred PEP 723", "uv sync", "uv run train.py", notIsolated, true},
		{"uv sync + PEP 723 through Python", "uv sync", "uv run python train.py", notIsolated, false},
		{"uv sync + nil meta", "uv sync", "python train.py", nil, false},
		{"pixi install + isolated", "pixi install", "python train.py", isolated, false},
		{"empty setup + isolated", "", "python train.py", isolated, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := SetupSkipReason(tt.setupCmd, dir, tt.command, tt.meta)
			if (got != "") != tt.wantSkip {
				t.Errorf("reason = %q, wantSkip %v", got, tt.wantSkip)
			}
		})
	}
}

func TestUVRunEnvAdditions_EmptyWhenNoSystemTorch(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\ndependencies = [\"numpy>=1.0\"]\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}

	got, note, err := uvRunEnvAdditions(context.Background(), dir, "uv sync", nil, "python train.py")
	if err != nil {
		t.Fatalf("uvRunEnvAdditions() error = %v", err)
	}
	if len(got) != 0 || note != "" {
		t.Fatalf("got %v (%q), want empty", got, note)
	}
}

func TestUVRunEnvAdditions_EmptyWhenSetupNotUVSync(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\ndependencies = [\"torch>=2.6\"]\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}

	// Non-uv setup (e.g. pixi, conda) leaves UV_NO_SYNC unset because the
	// project venv is not managed by uv.
	got, _, err := uvRunEnvAdditions(context.Background(), dir, "pixi install", nil, "python train.py")
	if err != nil {
		t.Fatalf("uvRunEnvAdditions() error = %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("got %v, want empty", got)
	}
}

// writeTorchPyproject writes a minimal torch-using pyproject.toml.
func writeResolvedTorchLock(t *testing.T, dir string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte("[[package]]\nname = \"torch\"\nversion = \"2.6.0\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func writeTorchPyproject(t *testing.T, dir string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\ndependencies = [\"torch>=2.6\"]\n"), 0o644); err != nil {
		t.Fatalf("write pyproject: %v", err)
	}
}

// setSystemPython selects the real interpreter behind python3, including a
// version-manager shim. Returns the interpreter path used for the test.
func setSystemPython(t *testing.T) string {
	t.Helper()
	pythonPath, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not available")
	}
	out, err := exec.Command(pythonPath, "-I", "-c", "import sys; print(sys.executable)").Output()
	if err != nil {
		t.Fatalf("resolve test interpreter %s: %v", pythonPath, err)
	}
	pythonPath = strings.TrimSpace(string(out))
	if pythonPath == "" {
		t.Fatal("python3 returned an empty executable path")
	}
	prev := uvSystemPythonPath
	uvSystemPythonPath = pythonPath
	t.Cleanup(func() { uvSystemPythonPath = prev })
	return pythonPath
}

func setSystemPythonWithTorchVersion(t *testing.T, torchVersion string) string {
	t.Helper()
	real, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 not available")
	}
	resolved, err := exec.Command(real, "-I", "-c", "import sys; print(sys.executable)").Output()
	if err != nil {
		t.Fatalf("resolve Python: %v", err)
	}
	real = strings.TrimSpace(string(resolved))
	wrapper := filepath.Join(t.TempDir(), "system-python")
	script := `#!/bin/sh
if [ "${1-}" = -I ] && [ "${2-}" = -c ]; then printf '3.11\n%s\n%s\n' "$(dirname "$REAL_PYTHON")" "$TORCH_VERSION"; else exec "$REAL_PYTHON" "$@"; fi
`
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("REAL_PYTHON", real)
	t.Setenv("TORCH_VERSION", torchVersion)
	prev := uvSystemPythonPath
	uvSystemPythonPath = wrapper
	t.Cleanup(func() { uvSystemPythonPath = prev })
	return wrapper
}

func TestPrepareUVSyncEnvironmentExplicitUVPythonRemovesSystemVenv(t *testing.T) {
	setSystemPythonWithTorchVersion(t, "2.6.0")
	dir := t.TempDir()
	writeTorchPyproject(t, dir)
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte("[[package]]\nname = \"torch\"\nversion = \"2.6.0\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	venv := filepath.Join(dir, ".venv")
	if err := os.MkdirAll(venv, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(venv, "pyvenv.cfg"), []byte("home = /opt/conda/bin\ninclude-system-site-packages = true\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(venv, "sentinel"), []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}
	plan, err := prepareUVSyncEnvironment(context.Background(), dir, "uv sync", []string{"UV_PYTHON=3.11"}, "", "python train.py")
	if err != nil {
		t.Fatal(err)
	}
	if plan.command != "uv sync" || plan.note == "" {
		t.Fatalf("explicit UV_PYTHON did not decline shortcut: cmd=%q reason=%q", plan.command, plan.note)
	}
	if _, err := os.Stat(venv); !os.IsNotExist(err) {
		t.Fatalf("stale system-site venv remains: %v", err)
	}
}

func TestPrepareUVSyncEnvironmentDeclinesUnsafeCommand(t *testing.T) {
	setSystemPythonWithTorchVersion(t, "2.6.0")
	dir := t.TempDir()
	writeTorchPyproject(t, dir)
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte("[[package]]\nname = \"torch\"\nversion = \"2.6.0\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	for _, command := range []string{"env -u UV_NO_SYNC uv run --locked train.py", "UV_NO_SYNC=0 uv run train.py", "uv run 'unterminated"} {
		plan, err := prepareUVSyncEnvironment(context.Background(), dir, "uv sync", nil, "", command)
		if err != nil {
			t.Fatal(err)
		}
		if plan.command != "uv sync" || plan.note == "" {
			t.Fatalf("command %q selected shortcut: cmd=%q reason=%q", command, plan.command, plan.note)
		}
	}
}

func TestSystemTorchVersionsMatch(t *testing.T) {
	tests := []struct {
		lock, image string
		want        bool
	}{
		{"2.7.0+cu128", "2.7.0+cu128", true},
		{"2.7.0", "2.7.1", false},
		{"2.7.0", "unknown", false},
		{"2.7.0", "", false},
		{"", "2.7.0", false},
	}
	for _, tt := range tests {
		if got := systemTorchVersionsMatch(tt.lock, tt.image); got != tt.want {
			t.Errorf("systemTorchVersionsMatch(%q,%q)=%v want %v", tt.lock, tt.image, got, tt.want)
		}
	}
}

func TestRemoveSystemSitePackagesVenvOnFallback(t *testing.T) {
	dir := t.TempDir()
	venv := filepath.Join(dir, ".venv")
	if err := os.MkdirAll(venv, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := "home = /opt/conda/bin\ninclude-system-site-packages = true\n"
	if err := os.WriteFile(filepath.Join(venv, "pyvenv.cfg"), []byte(cfg), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(venv, "stale"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := removeSystemSitePackagesVenv(dir); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(venv); !os.IsNotExist(err) {
		t.Fatalf("system-site venv remains: %v", err)
	}
}

// probedVenvHome returns the pyvenv.cfg home the selected system interpreter
// records for venvs it creates.
func probedVenvHome(t *testing.T) string {
	t.Helper()
	_, home, _, err := systemPythonProbe(context.Background())
	if err != nil {
		t.Fatalf("probe test interpreter: %v", err)
	}
	return home
}

func TestEnsureSystemSitePackagesVenv_RebuildsWhenSystemSitePackagesFalse(t *testing.T) {
	skipSlowInShort(t)
	pythonPath := setSystemPython(t)
	dir := t.TempDir()
	venvDir := filepath.Join(dir, ".venv")
	if err := os.MkdirAll(venvDir, 0o755); err != nil {
		t.Fatalf("mkdir .venv: %v", err)
	}
	// Pre-existing venv with the wrong flag — simulates the broken state
	// the user's `uv sync` leaves behind on a .python-version mismatch.
	cfg := "home = " + filepath.Dir(pythonPath) + "\ninclude-system-site-packages = false\nversion = 3.11.12\n"
	if err := os.WriteFile(filepath.Join(venvDir, "pyvenv.cfg"), []byte(cfg), 0o644); err != nil {
		t.Fatalf("write pyvenv.cfg: %v", err)
	}
	// Sentinel file inside the venv: should be gone after rebuild.
	sentinel := filepath.Join(venvDir, "sentinel")
	if err := os.WriteFile(sentinel, []byte("stale"), 0o644); err != nil {
		t.Fatalf("write sentinel: %v", err)
	}

	if err := ensureSystemSitePackagesVenv(context.Background(), dir, probedVenvHome(t), ""); err != nil {
		t.Fatalf("ensureSystemSitePackagesVenv: %v", err)
	}
	if _, err := os.Stat(sentinel); !os.IsNotExist(err) {
		t.Fatalf("expected sentinel to be removed during rebuild, got err=%v", err)
	}
	got, err := os.ReadFile(filepath.Join(venvDir, "pyvenv.cfg"))
	if err != nil {
		t.Fatalf("read rebuilt pyvenv.cfg: %v", err)
	}
	if !strings.Contains(string(got), "include-system-site-packages = true") {
		t.Fatalf("rebuilt venv missing include-system-site-packages=true, got:\n%s", got)
	}
}

func TestRunSetupCommandWithProgressRemovesSystemVenvOnPreflightError(t *testing.T) {
	setSystemPythonWithTorchVersion(t, "2.6.0")
	dir := t.TempDir()
	pyproject := "[project]\ndependencies = ['torch']\nrequires-python = \"unterminated\n"
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(pyproject), 0o644); err != nil {
		t.Fatal(err)
	}
	venv := filepath.Join(dir, ".venv")
	if err := os.MkdirAll(venv, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(venv, "pyvenv.cfg"), []byte("home = /opt/conda/bin\ninclude-system-site-packages = true\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	paths := JobPaths{Log: filepath.Join(dir, "setup.log")}
	// The malformed requires-python value makes preflight fail and the real
	// uv sync fail too; the invariant under test is that cleanup precedes it.
	_, _ = RunSetupCommandWithProgress(context.Background(), "uv sync", 1, dir, nil, paths, time.Second, 0, nil, nil, "python train.py")
	if _, err := os.Stat(venv); !os.IsNotExist(err) {
		t.Fatalf("system-site venv remained after preflight error: %v", err)
	}
}

func TestRunSetupCommandWithProgressWritesStatusWhenVenvCleanupFails(t *testing.T) {
	setSystemPythonWithTorchVersion(t, "2.6.0")
	dir := t.TempDir()
	pyproject := "[project]\ndependencies = ['torch']\nrequires-python = \"unterminated\n"
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(pyproject), 0o644); err != nil {
		t.Fatal(err)
	}
	venv := filepath.Join(dir, ".venv")
	if err := os.MkdirAll(venv, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(venv, "pyvenv.cfg"), []byte("home = /opt/conda/bin\ninclude-system-site-packages = true\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(venv, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(venv, 0o700)
	paths := JobPaths{Log: filepath.Join(t.TempDir(), "setup.log"), Status: filepath.Join(t.TempDir(), "job.status")}
	ei, err := RunSetupCommandWithProgress(context.Background(), "uv sync", 1, dir, nil, paths, time.Second, 0, nil, nil, "python train.py")
	if err == nil || ei.ExitCode != 1 {
		t.Fatalf("RunSetupCommandWithProgress = (%+v, %v), want exit 1 and cleanup error", ei, err)
	}
	status, err := os.ReadFile(paths.Status)
	if err != nil || strings.TrimSpace(string(status)) != "1" {
		t.Fatalf("setup status = %q, %v; want exit code 1", status, err)
	}
}

func TestEnsureSystemSitePackagesVenv_RebuildsWhenHomeMismatches(t *testing.T) {
	skipSlowInShort(t)
	pythonPath := setSystemPython(t)
	dir := t.TempDir()
	venvDir := filepath.Join(dir, ".venv")
	if err := os.MkdirAll(venvDir, 0o755); err != nil {
		t.Fatalf("mkdir .venv: %v", err)
	}
	// system-site-packages is true, but home points elsewhere (simulates
	// uv recreating the venv on a different Python interpreter).
	cfg := "home = /some/other/python/bin\ninclude-system-site-packages = true\nversion = 3.13.13\n"
	if err := os.WriteFile(filepath.Join(venvDir, "pyvenv.cfg"), []byte(cfg), 0o644); err != nil {
		t.Fatalf("write pyvenv.cfg: %v", err)
	}

	probedHome := probedVenvHome(t)
	if err := ensureSystemSitePackagesVenv(context.Background(), dir, probedHome, ""); err != nil {
		t.Fatalf("ensureSystemSitePackagesVenv: %v", err)
	}
	got, err := os.ReadFile(filepath.Join(venvDir, "pyvenv.cfg"))
	if err != nil {
		t.Fatalf("read rebuilt pyvenv.cfg: %v", err)
	}
	// `python -m venv` records the interpreter's resolved directory, which
	// differs from filepath.Dir(pythonPath) when python3 on PATH is a symlink
	// or a version-manager shim (wb169). Accept either, as the contract does.
	acceptedHomes := []string{filepath.Dir(pythonPath)}
	if _, probedHome, _, err := systemPythonProbe(context.Background()); err == nil && probedHome != "" {
		acceptedHomes = append(acceptedHomes, probedHome)
	}
	var rebuiltHome string
	for _, line := range strings.Split(string(got), "\n") {
		if key, value, ok := strings.Cut(line, "="); ok && strings.TrimSpace(key) == "home" {
			rebuiltHome = strings.TrimSpace(value)
		}
	}
	if !slices.Contains(acceptedHomes, rebuiltHome) {
		t.Fatalf("rebuilt venv home = %q, want one of %q; pyvenv.cfg:\n%s", rebuiltHome, acceptedHomes, got)
	}
}

func TestVenvMatchesSystemContract_AcceptsAdditionalAcceptedHome(t *testing.T) {
	// Regression: when uvSystemPythonPath is a symlink, `python -m venv`
	// writes the resolved interpreter directory into pyvenv.cfg `home`,
	// which need not equal filepath.Dir(uvSystemPythonPath). The contract
	// check must accept the probed canonical home as an additional match.
	dir := t.TempDir()
	venvDir := filepath.Join(dir, ".venv")
	if err := os.MkdirAll(venvDir, 0o755); err != nil {
		t.Fatalf("mkdir .venv: %v", err)
	}
	cfg := "home = /opt/conda/envs/base/bin\ninclude-system-site-packages = true\nversion = 3.11.12\n"
	if err := os.WriteFile(filepath.Join(venvDir, "pyvenv.cfg"), []byte(cfg), 0o644); err != nil {
		t.Fatalf("write pyvenv.cfg: %v", err)
	}
	// Lexical home /opt/conda/bin would NOT match; the probed home
	// /opt/conda/envs/base/bin must rescue the comparison.
	if !venvMatchesSystemContract(venvDir, "/opt/conda/bin/python", "/opt/conda/envs/base/bin") {
		t.Fatal("expected probed home to satisfy the contract")
	}
	if venvMatchesSystemContract(venvDir, "/opt/conda/bin/python") {
		t.Fatal("expected lexical-only check to fail without probed home")
	}
}

func TestEnsureSystemSitePackagesVenv_KeepsValidVenv(t *testing.T) {
	pythonPath := setSystemPython(t)
	dir := t.TempDir()
	venvDir := filepath.Join(dir, ".venv")
	if err := os.MkdirAll(venvDir, 0o755); err != nil {
		t.Fatalf("mkdir .venv: %v", err)
	}
	cfg := "home = " + filepath.Dir(pythonPath) + "\ninclude-system-site-packages = true\nversion = 3.11.12\n"
	if err := os.WriteFile(filepath.Join(venvDir, "pyvenv.cfg"), []byte(cfg), 0o644); err != nil {
		t.Fatalf("write pyvenv.cfg: %v", err)
	}
	// Sentinel file inside the venv: should survive an unchanged call.
	sentinel := filepath.Join(venvDir, "sentinel")
	if err := os.WriteFile(sentinel, []byte("keep"), 0o644); err != nil {
		t.Fatalf("write sentinel: %v", err)
	}

	if err := ensureSystemSitePackagesVenv(context.Background(), dir, probedVenvHome(t), ""); err != nil {
		t.Fatalf("ensureSystemSitePackagesVenv: %v", err)
	}
	if _, err := os.Stat(sentinel); err != nil {
		t.Fatalf("expected sentinel to survive (contract was honored), got err=%v", err)
	}
}

func TestSystemTorchDecisionDeclinesOnPythonVersionMismatch(t *testing.T) {
	t.Setenv("UV_PYTHON", "")
	setSystemPython(t)
	dir := t.TempDir()
	writeTorchPyproject(t, dir)
	// 99.99 will never match any real Python install.
	if err := os.WriteFile(filepath.Join(dir, ".python-version"), []byte("99.99\n"), 0o644); err != nil {
		t.Fatalf("write .python-version: %v", err)
	}

	decision, err := decideSystemTorch(context.Background(), dir, "python train.py", nil)
	if err != nil {
		t.Fatalf("decideSystemTorch: %v", err)
	}
	if decision.candidate {
		t.Fatalf("expected shortcut to be declined, got use=true")
	}
	if !strings.Contains(decision.reason, "99.99") {
		t.Fatalf("expected reason to cite mismatched version, got: %q", decision.reason)
	}

	// Setup receives the same decision: the submitted `uv sync`, no
	// UV_PYTHON override, and no shortcut for the workload to rely on.
	plan, err := prepareUVSyncEnvironment(context.Background(), dir, "uv sync", []string{"A=1"}, "", "python train.py")
	if err != nil {
		t.Fatalf("prepareUVSyncEnvironment: %v", err)
	}
	if plan.command != "uv sync" || plan.marker != nil {
		t.Fatalf("declined shortcut planned %q (marker %v)", plan.command, plan.marker)
	}
	for _, v := range plan.env {
		if strings.HasPrefix(v, "UV_PYTHON=") {
			t.Fatalf("expected no UV_PYTHON override on fallback, got: %v", plan.env)
		}
	}
	if plan.note != decision.reason {
		t.Fatalf("reason mismatch: setup noted %q, decision returned %q", plan.note, decision.reason)
	}
}

func TestSystemTorchShortcutDeclinesWithoutInterpreterEvidence(t *testing.T) {
	old := uvSystemPythonPath
	uvSystemPythonPath = filepath.Join(t.TempDir(), "missing-python")
	t.Cleanup(func() { uvSystemPythonPath = old })
	dir := t.TempDir()
	writeTorchPyproject(t, dir)
	decision, err := decideSystemTorch(context.Background(), dir, "python train.py", nil)
	if err != nil {
		t.Fatal(err)
	}
	if decision.candidate {
		t.Fatal("shortcut selected without a probed interpreter")
	}
}

func TestPythonVersionRequest_HandlesVariousFormats(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    string
	}{
		{"bare major.minor", "3.13\n", "3.13"},
		{"bare major.minor.patch", "3.13.1\n", "3.13.1"},
		{"cpython implementation", "cpython@3.13\n", "3.13"},
		{"cpython dash form", "cpython-3.13\n", "3.13"},
		{"pypy implementation preserved", "pypy@3.10\n", "pypy:3.10"},
		{"pypy dash form preserved", "pypy-3.10\n", "pypy:3.10"},
		// Regression: dotted prefixes are versions, not implementations.
		// Earlier code used strconv.Atoi to decide impl-vs-version and
		// misread "3.13" as an impl name, suppressing the version match.
		{"version suffix rejected", "3.13-rc1\n", "unverified"},
		{"version patch suffix rejected", "3.13.5-foo\n", "unverified"},
		{"prerelease rc rejected", "3.13rc1\n", "unverified"},
		{"prerelease alpha rejected", "3.13.0a3\n", "unverified"},
		{"dev suffix rejected", "3.13.dev0\n", "unverified"},
		{"leading blank lines", "\n\n3.12\n", "3.12"},
		{"comment lines skipped", "# pin\n3.11\n", "3.11"},
		{"junk first line unverified", "latest\n3.13\n", "unverified"},
		{"junk only file unverified", "latest\nbroken\n", "unverified"},
		{"only one component", "3\n", "unverified"},
		{"empty file", "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			if tt.content != "" || tt.name == "empty file" {
				if err := os.WriteFile(filepath.Join(dir, ".python-version"), []byte(tt.content), 0o644); err != nil {
					t.Fatalf("write: %v", err)
				}
			}
			if got := pythonVersionRequest(dir); got != tt.want {
				t.Fatalf("got %q, want %q", got, tt.want)
			}
		})
	}

	// Missing file → "" (no error).
	t.Run("missing file", func(t *testing.T) {
		if got := pythonVersionRequest(t.TempDir()); got != "" {
			t.Fatalf("expected empty for missing file, got %q", got)
		}
	})
}

func TestResolveDirenvEnvHonorsTimeout(t *testing.T) {
	binDir := t.TempDir()
	fakeDirenv := filepath.Join(binDir, "direnv")
	if err := os.WriteFile(fakeDirenv, []byte("#!/bin/sh\nsleep 2\n"), 0o755); err != nil {
		t.Fatalf("write fake direnv: %v", err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))

	started := time.Now()
	_, ei, err := ResolveDirenvEnv(t.TempDir(), nil, filepath.Join(t.TempDir(), "job.log"), 100*time.Millisecond)
	if err == nil {
		t.Fatal("ResolveDirenvEnv unexpectedly succeeded")
	}
	if elapsed := time.Since(started); elapsed >= time.Second {
		t.Fatalf("direnv timeout took %v, want less than 1s", elapsed)
	}
	if ei.ExitCode != 124 {
		t.Fatalf("exit code = %d, want 124", ei.ExitCode)
	}
}
