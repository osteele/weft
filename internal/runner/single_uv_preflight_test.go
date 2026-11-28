package runner

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/dataloc"
)

// The child executes the real preflight snippet. Ambient Python is deliberately
// broken; uv selects a different interpreter and a minimal importable torch.
func TestUVToolPreflightExecutesInUVEnvironment(t *testing.T) {
	disableInheritedSSHShellStartup(t)
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	dir, bin, pkg := t.TempDir(), t.TempDir(), t.TempDir()
	writeFile(t, filepath.Join(pkg, "torch.py"), `class CUDA:
 def is_available(self): return True
 def init(self): pass
 def synchronize(self): pass
cuda = CUDA()
class Tensor:
 def sum(self): return self
 def item(self): return 0
def zeros(*args, **kwargs): return Tensor()
`)
	writeExecutable(t, filepath.Join(bin, "python"), "#!/bin/sh\necho ambient >&2\nexit 99\n")
	writeExecutable(t, filepath.Join(bin, "uv"), `#!/bin/sh
[ "$1" = run ] || exit 40
shift
while [ "$1" != python ]; do
 case "$1" in --locked) shift ;; *) exit 41 ;; esac
done
shift
export PYTHONPATH="$FAKE_TORCH"
exec "$REAL_PYTHON" "$@"
`)
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("REAL_PYTHON", python)
	t.Setenv("FAKE_TORCH", pkg)
	for _, command := range []string{"uv run pytest", "uv run torchrun train.py", "uv run -m pytest", "uv run --module pytest", "env -u UV_NO_SYNC uv run --locked pytest"} {
		t.Run(command, func(t *testing.T) {
			paths := NewJobPaths(t.TempDir(), 1)
			ei, stage, err := runTorchPreflight(1, dir, command, nil, paths, 0)
			log, _ := os.ReadFile(paths.Log)
			if err != nil || ei.ExitCode != 0 || stage != "" || !strings.Contains(string(log), "weft: torch preflight ok") {
				t.Fatalf("exit=%+v stage=%s err=%v log=%s", ei, stage, err, log)
			}
		})
	}
	t.Run("isolated interpreter flags", func(t *testing.T) {
		paths := NewJobPaths(t.TempDir(), 1)
		ei, stage, err := runTorchPreflight(1, dir, "uv run python -I -S train.py", nil, paths, 0)
		if err == nil || ei.ExitCode == 0 || stage != TorchPreflightFailureTorchImport {
			t.Fatalf("isolated interpreter imported redirected torch: exit=%+v stage=%s err=%v", ei, stage, err)
		}
	})
	paths := NewJobPaths(t.TempDir(), 2)
	if _, _, err := runTorchPreflight(2, dir, `uv run --python "$(echo python)" pytest`, nil, paths, 0); err == nil {
		t.Fatal("dynamic interpreter scope accepted")
	}
}

func TestRedirectedScriptPreflightRunsChildInScriptEnvironment(t *testing.T) {
	disableInheritedSSHShellStartup(t)
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	dir, bin, pkg := t.TempDir(), t.TempDir(), t.TempDir()
	writeFile(t, filepath.Join(dir, "pyproject.toml"), "[project]\nname = 'p'\ndependencies = ['torch==2.6.0']\n")
	writeFile(t, filepath.Join(dir, "train.py"), "# /// script\n# dependencies = []\n# [tool.weft]\n# isolated = true\n# ///\n")
	writeFile(t, filepath.Join(pkg, "torch.py"), "class C:\n def is_available(self): return False\ncuda = C()\n")
	writeExecutable(t, filepath.Join(bin, "uv"), "#!/bin/sh\nshift\nexec \"$REAL_PYTHON\" \"$@\"\n")
	t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("REAL_PYTHON", python)
	env := []string{"PYTHONPATH=" + pkg}
	meta, err := dataloc.ScanScriptMeta(dir, "uv run train.py")
	if err != nil {
		t.Fatal(err)
	}
	if !ShouldRunTorchPreflight(dir, "uv run train.py", meta, "none", env) {
		t.Fatal("redirected torch not probed")
	}
	paths := NewJobPaths(t.TempDir(), 3)
	ei, stage, err := runTorchPreflight(3, dir, "uv run train.py", env, paths, 0)
	log, _ := os.ReadFile(paths.Log)
	if err == nil || ei.ExitCode == 0 || stage != TorchPreflightFailureCUDA || !strings.Contains(string(log), torchPreflightTorchImportedMarker) {
		t.Fatalf("exit=%+v stage=%s err=%v log=%s", ei, stage, err, log)
	}
}
