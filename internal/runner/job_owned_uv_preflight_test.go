package runner

import (
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestJobOwnedUVPreflightSynchronizesLockedEnvironment(t *testing.T) {
	disableInheritedSSHShellStartup(t)
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	for _, tc := range []struct {
		name           string
		delay          time.Duration
		explicitNoSync bool
	}{
		{name: "locked synchronization"},
		{name: "preparation exceeds probe budget", delay: torchPreflightTimeout + time.Second},
		{name: "explicit no-sync fails closed", explicitNoSync: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.delay > 0 && testing.Short() {
				t.Skip("environment preparation deliberately exceeds the probe-only timeout")
			}
			dir, bin, pkg := t.TempDir(), t.TempDir(), t.TempDir()
			writeFile(t, filepath.Join(dir, "pyproject.toml"), "[project]\nname = 'job-owned'\ndependencies = ['torch==2.10.0']\n")
			writeFile(t, filepath.Join(dir, "uv.lock"), "version = 1\n")
			writeFile(t, filepath.Join(dir, "diagnostic.py"), "import torch\nassert torch.__version__ == '2.10.0'\nassert torch.cuda.is_available()\nprint('locked workload verified')\n")
			writeFile(t, filepath.Join(pkg, "torch.py"), `__version__ = '2.10.0'
class CUDA:
 def is_available(self): return True
 def init(self): pass
 def synchronize(self): pass
cuda = CUDA()
class Tensor:
 def sum(self): return self
 def item(self): return 0
def zeros(*args, **kwargs): return Tensor()
`)
			writeExecutable(t, filepath.Join(bin, "uv"), `#!/bin/sh
set -eu
[ "$1" = run ] || exit 40
shift
no_sync=${UV_NO_SYNC:-0}
while [ "$1" != python ]; do
 case "$1" in --locked) ;; --no-sync) no_sync=1 ;; *) exit 41 ;; esac
 shift
done
shift
if [ "$no_sync" != 1 ] && [ ! -f "$UV_PREPARED" ]; then
 sleep "$UV_SETUP_DELAY"
 : > "$UV_PREPARED"
fi
if [ -f "$UV_PREPARED" ]; then
 export PYTHONPATH="$FAKE_TORCH"
 exec "$REAL_PYTHON" "$@"
fi
exec "$REAL_PYTHON" -I -S "$@"
`)
			t.Setenv("PATH", bin+string(os.PathListSeparator)+os.Getenv("PATH"))
			t.Setenv("REAL_PYTHON", python)
			t.Setenv("FAKE_TORCH", pkg)
			t.Setenv("UV_PREPARED", filepath.Join(dir, "prepared"))
			t.Setenv("UV_SETUP_DELAY", fmt.Sprint(tc.delay.Seconds()))
			command := "env -u UV_NO_SYNC uv run --locked python diagnostic.py"
			if tc.explicitNoSync {
				command = "uv run --no-sync python diagnostic.py"
			}
			env := []string{"UV_NO_SYNC=1"}
			paths := NewJobPaths(t.TempDir(), 1)
			ei, stage, err := runTorchPreflight(1, dir, command, env, paths, torchPreflightTimeout+20*time.Second)
			if tc.explicitNoSync {
				if err == nil || ei.ExitCode == 0 || stage != TorchPreflightFailureTorchImport {
					t.Fatalf("unprepared no-sync environment bypassed import gate: exit=%+v stage=%s err=%v", ei, stage, err)
				}
				return
			}
			if err != nil || ei.ExitCode != 0 || stage != "" {
				t.Fatalf("job-owned synchronization failed: exit=%+v stage=%s err=%v", ei, stage, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), torchPreflightTimeout)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", "-c", command)
			cmd.Dir = dir
			cmd.Env = mergeEnvVars(os.Environ(), env)
			output, err := cmd.CombinedOutput()
			if err != nil || !strings.Contains(string(output), "locked workload verified") {
				t.Fatalf("workload did not consume the prepared locked environment: %v, %s", err, output)
			}
		})
	}
}
