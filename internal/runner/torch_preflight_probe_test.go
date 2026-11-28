package runner

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/commandintent"
)

// Exercise uv itself. A local wheel avoids downloading the large torch runtime;
// its CUDA-unavailable result must still reach the runner's CUDA failure stage.
func TestTorchPreflightUsesFrozenScriptEnvironment(t *testing.T) {
	uv, err := exec.LookPath("uv")
	if err != nil {
		t.Skip("uv is required for script-environment integration")
	}
	probeCtx, probeCancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer probeCancel()
	findPython := exec.CommandContext(probeCtx, uv, "python", "find", "3.11", "--offline")
	findPython.Dir = t.TempDir()
	findPython.Env = mergeEnvVars(os.Environ(), []string{"UV_PYTHON_DOWNLOADS=never"})
	if output, err := findPython.CombinedOutput(); err != nil {
		if exit, ok := err.(*exec.ExitError); ok && exit.ExitCode() == 2 {
			t.Skipf("CPython 3.11 is unavailable to uv offline: %s", output)
		}
		t.Fatalf("locate fixture interpreter: %v\n%s", err, output)
	}
	dir := t.TempDir()
	write := func(name, body string) {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write("pyproject.toml", "[project]\nname = 'hostile-parent'\nversion = '0.0.0'\nrequires-python = '==3.99'\ndependencies = ['nonexistent-parent-dependency']\n")
	write("uv.lock", "invalid parent lock that a script-owned environment must not read\n")
	write("vendor/torch/pyproject.toml", `[build-system]
requires = []
build-backend = "backend"
backend-path = ["."]
[project]
name = "torch"
version = "2.6.0"
requires-python = ">=3.11"
`)
	write("vendor/torch/backend.py", `import os, zipfile

def build_wheel(wheel_directory, config_settings=None, metadata_directory=None):
    name = "torch-2.6.0-py3-none-any.whl"
    with zipfile.ZipFile(os.path.join(wheel_directory, name), "w") as wheel:
        wheel.writestr("torch/__init__.py", "import sys\nfrom types import SimpleNamespace\nassert sys.version_info[:2] == (3, 11), sys.version\ncuda = SimpleNamespace(is_available=lambda: False)\n")
        wheel.writestr("torch-2.6.0.dist-info/METADATA", "Metadata-Version: 2.3\nName: torch\nVersion: 2.6.0\nRequires-Python: >=3.11\n")
        wheel.writestr("torch-2.6.0.dist-info/WHEEL", "Wheel-Version: 1.0\nGenerator: weft-fixture\nRoot-Is-Purelib: true\nTag: py3-none-any\n")
        wheel.writestr("torch-2.6.0.dist-info/RECORD", "")
    return name
`)
	write("scripts/experiment.py", `# /// script
# requires-python = ">=3.11"
# dependencies = ["torch==2.6.0"]
# [tool.uv.sources]
# torch = { path = "../vendor/torch" }
# ///
from pathlib import Path
Path("experiment-ran").touch()
raise RuntimeError("the experiment body must not run during preflight")
`)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	lock := exec.CommandContext(ctx, uv, "lock", "--script", "scripts/experiment.py", "--python", "3.11", "--offline")
	lock.Dir = dir
	lock.Env = mergeEnvVars(os.Environ(), []string{"UV_PYTHON_DOWNLOADS=never"})
	if output, err := lock.CombinedOutput(); err != nil {
		t.Fatalf("create real uv script lock: %v\n%s", err, output)
	}
	lockPath := filepath.Join(dir, "scripts/experiment.py.lock")
	originalLock, err := os.ReadFile(lockPath)
	if err != nil {
		t.Fatal(err)
	}
	command := shellQuote(uv) + " run --no-project --frozen --python 3.11 scripts/experiment.py --python 3.99"
	t.Setenv("PROBE_PYTHON", "3.11")
	commands := []struct {
		name    string
		command string
	}{
		{"direct-frozen", command},
		{"explicit-script", shellQuote(uv) + " run --no-project --python 3.11 --script scripts/experiment.py --phase smoke"},
		{"locked-environment-prefix", "UV_PYTHON=3.11 " + shellQuote(uv) + " run --locked --script scripts/experiment.py --phase smoke"},
		{"expanded-wrapper-environment", `env UV_PYTHON="$PROBE_PYTHON" ` + command},
		{"isolated-frozen-script", shellQuote(uv) + " run --isolated --frozen --python 3.11 --script scripts/experiment.py --phase smoke"},
		{"rental-capacity-guard", commandintent.RentalGPUCapacityGuard + command},
		{"inventory-staging-and-capacity-guards", commandintent.InventoryArtifactNeedsGuard + commandintent.InventoryPayloadGuard + commandintent.InventoryGPUCapacityGuard + command},
	}
	for _, invocation := range commands {
		t.Run(invocation.name, func(t *testing.T) {
			paths := NewJobPaths(t.TempDir(), 264)
			info, stage, err := runTorchPreflight(264, dir, invocation.command, []string{"UV_OFFLINE=1", "UV_PYTHON_DOWNLOADS=never"}, paths, time.Minute)
			if err == nil || stage != TorchPreflightFailureCUDA || info.ExitCode == 0 {
				log, _ := os.ReadFile(paths.Log)
				t.Fatalf("expected local script wheel under Python 3.11 to reach CUDA refusal: info=%+v stage=%s err=%v\n%s", info, stage, err, log)
			}
			if _, err := os.Stat(filepath.Join(dir, "experiment-ran")); !os.IsNotExist(err) {
				t.Fatalf("experiment body ran: %v", err)
			}
			if after, err := os.ReadFile(lockPath); err != nil || !bytes.Equal(after, originalLock) {
				t.Fatalf("original script lock changed: %v", err)
			}
			probes, err := filepath.Glob(filepath.Join(dir, "scripts", ".weft-torch-probe-*"))
			if err != nil || len(probes) != 0 {
				t.Fatalf("probe files survived: %v, %v", probes, err)
			}
		})
	}

	// An unreadable lock must fail before Python, not silently resolve another
	// environment and turn a setup error into a CUDA/hardware diagnosis.
	if err := os.WriteFile(lockPath, []byte("invalid = ["), 0o600); err != nil {
		t.Fatal(err)
	}
	paths := NewJobPaths(t.TempDir(), 265)
	_, stage, err := runTorchPreflight(265, dir, command, []string{"UV_OFFLINE=1", "UV_PYTHON_DOWNLOADS=never"}, paths, time.Minute)
	if err == nil || stage != TorchPreflightFailureEnvironment {
		t.Fatalf("corrupt lock: stage=%s err=%v", stage, err)
	}
	log, err := os.ReadFile(paths.Log)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(log), torchPreflightPythonStartedMarker) {
		t.Fatalf("Python started with a corrupt frozen lock: %s", log)
	}
}
