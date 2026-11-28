package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

func TestUVPreparationHonorsCancellationAndLiveFunding(t *testing.T) {
	for _, funding := range []bool{false, true} {
		t.Run(fmt.Sprintf("funding=%t", funding), func(t *testing.T) {
			work, bin, logs := t.TempDir(), t.TempDir(), t.TempDir()
			for _, name := range []string{"UV_PYTHON", "UV_PROJECT_ENVIRONMENT", "VIRTUAL_ENV", "PYTHONHOME", "PYTHONPATH"} {
				t.Setenv(name, "")
				if err := os.Unsetenv(name); err != nil {
					t.Fatal(err)
				}
			}
			ready := filepath.Join(work, "probe-ready")
			python := filepath.Join(bin, "python")
			script := "#!/bin/sh\ntrap 'exit 0' TERM\nprintf ready > " + shellQuote(ready) + "\nwhile :; do sleep 0.05; done\n"
			if err := os.WriteFile(python, []byte(script), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(bin, "uv"), []byte("#!/bin/sh\ntouch full-sync-ran\n"), 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(work, "pyproject.toml"), []byte("[project]\nname='owned-uv-preparation'\nversion='0.1.0'\ndependencies=['torch==2.6.0']\n"), 0600); err != nil {
				t.Fatal(err)
			}
			venv := filepath.Join(work, ".venv")
			if err := os.Mkdir(venv, 0700); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(venv, "pyvenv.cfg"), []byte("home = /fixture\ninclude-system-site-packages = true\n"), 0600); err != nil {
				t.Fatal(err)
			}
			previousPython := uvSystemPythonPath
			uvSystemPythonPath = python
			t.Cleanup(func() { uvSystemPythonPath = previousPython })
			ctx, cancel := context.WithCancel(context.Background())
			var funded atomic.Int64
			funded.Store(time.Now().Add(time.Hour).UnixNano())
			var deadline func() time.Time
			if funding {
				deadline = func() time.Time { return time.Unix(0, funded.Load()) }
			}
			type result struct {
				exit ExitInfo
				err  error
			}
			done := make(chan result, 1)
			joined := false
			t.Cleanup(func() {
				cancel()
				if !joined {
					select {
					case <-done:
					case <-time.After(DefaultKillGrace + 5*time.Second):
						t.Error("UV preparation did not join")
					}
				}
			})
			go func() {
				exit, err := RunSetupCommandWithProgress(ctx, "uv sync", 721, work, []string{"PATH=" + bin + ":/usr/bin:/bin"}, NewJobPaths(logs, 721), time.Minute, 0, nil, deadline, "uv run python workload.py")
				done <- result{exit, err}
			}()
			until := time.Now().Add(5 * time.Second)
			for {
				if _, err := os.Stat(ready); err == nil {
					break
				} else if !os.IsNotExist(err) {
					t.Fatal(err)
				}
				select {
				case got := <-done:
					joined = true
					log, _ := os.ReadFile(NewJobPaths(logs, 721).Log)
					t.Fatalf("UV phase exited before entering its blocking probe: %+v %v\n%s", got.exit, got.err, log)
				default:
				}
				if time.Now().After(until) {
					t.Fatal("UV preparation did not enter its blocking probe")
				}
				time.Sleep(10 * time.Millisecond)
			}
			wantCode, wantErr := 143, error(context.Canceled)
			if funding {
				funded.Store(time.Now().Add(-time.Second).UnixNano())
				wantCode, wantErr = 124, ErrJobSpendAllowanceExpired
			} else {
				cancel()
			}
			select {
			case got := <-done:
				joined = true
				if got.exit.ExitCode != wantCode || !errors.Is(got.err, wantErr) {
					t.Fatalf("interrupted UV preparation: %+v %v; want %d %v", got.exit, got.err, wantCode, wantErr)
				}
			case <-time.After(DefaultKillGrace + 5*time.Second):
				t.Fatal("UV preparation escaped its owned phase context")
			}
			if _, err := os.Stat(filepath.Join(work, "full-sync-ran")); !os.IsNotExist(err) {
				t.Fatalf("full sync followed cancellation: %v", err)
			}
			if _, err := os.Stat(filepath.Join(venv, "pyvenv.cfg")); err != nil {
				t.Fatalf("cancellation destroyed the existing environment: %v", err)
			}
		})
	}
}
