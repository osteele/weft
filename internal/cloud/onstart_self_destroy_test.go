package cloud

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// selfDestroyFunc extracts the _weft_self_destroy function from
// DefaultOnStartCmd so tests can execute it with stubbed provider
// credentials and a stub curl/wget on PATH.
func selfDestroyFunc(t *testing.T) string {
	t.Helper()
	start := strings.Index(DefaultOnStartCmd, "_weft_self_destroy() {")
	if start < 0 {
		t.Fatal("_weft_self_destroy not defined in DefaultOnStartCmd")
	}
	rest := DefaultOnStartCmd[start:]
	end := strings.Index(rest, "\n}\n")
	if end < 0 {
		t.Fatal("could not find end of _weft_self_destroy")
	}
	return rest[:end+3]
}

func TestDefaultOnStartCmdSyntax(t *testing.T) {
	for name, script := range map[string]string{
		"default":  DefaultOnStartCmd,
		"r2":       R2BootstrapOnStartCmd("campaigns/1/bootstrap.sh"),
		"template": R2BootstrapTemplateStartCmd(),
	} {
		path := filepath.Join(t.TempDir(), "onstart.sh")
		if err := os.WriteFile(path, []byte(script), 0o600); err != nil {
			t.Fatalf("%s: write script: %v", name, err)
		}
		out, err := exec.Command("bash", "-n", path).CombinedOutput()
		if err != nil {
			t.Fatalf("%s: bash -n: %v\n%s", name, err, out)
		}
	}
}

func TestSelfDestroyCalledOnlyOnRcloneMissingPath(t *testing.T) {
	// Exactly one definition and one call site.
	if n := strings.Count(DefaultOnStartCmd, "_weft_self_destroy"); n != 2 {
		t.Fatalf("_weft_self_destroy appears %d times, want 2 (definition + call):\n%s", n, DefaultOnStartCmd)
	}
	callLine := "command -v rclone >/dev/null || { _weft_stage rclone-missing-exit; _weft_self_destroy;"
	if !strings.Contains(DefaultOnStartCmd, callLine) {
		t.Errorf("self-destroy is not wired to the rclone-missing exit path:\n%s", DefaultOnStartCmd)
	}
}

// runSelfDestroy executes the extracted _weft_self_destroy with the given
// environment and a stub curl (and wget) on PATH that appends its argv to the
// returned log file. Returns the stub's recorded invocations.
func runSelfDestroy(t *testing.T, env []string) string {
	t.Helper()
	dir := t.TempDir()
	logPath := filepath.Join(dir, "calls.log")
	stub := "#!/bin/bash\nprintf '%s\\n' \"$*\" >> \"" + logPath + "\"\n"
	for _, tool := range []string{"curl", "wget"} {
		if err := os.WriteFile(filepath.Join(dir, tool), []byte(stub), 0o700); err != nil {
			t.Fatalf("write stub %s: %v", tool, err)
		}
	}
	script := selfDestroyFunc(t) + "\n_weft_self_destroy\n"
	scriptPath := filepath.Join(dir, "run.sh")
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf("write script: %v", err)
	}
	cmd := exec.Command("bash", scriptPath)
	cmd.Env = append([]string{"PATH=" + dir}, env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("run self-destroy: %v\n%s", err, out)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		if os.IsNotExist(err) {
			return ""
		}
		t.Fatalf("read stub log: %v", err)
	}
	return string(data)
}

func TestSelfDestroyVastaiCredentials(t *testing.T) {
	calls := runSelfDestroy(t, []string{
		"CONTAINER_API_KEY=vast-key",
		"CONTAINER_ID=4242",
	})
	want := "-fsS -m 20 -X DELETE -H Authorization: Bearer vast-key https://console.vast.ai/api/v0/instances/4242/"
	if !strings.Contains(calls, want) {
		t.Errorf("vastai destroy call = %q, want substring %q", calls, want)
	}
	if strings.Contains(calls, "runpod.io") {
		t.Errorf("vastai credentials must not call the RunPod API: %q", calls)
	}
}

func TestSelfDestroyRunpodCredentials(t *testing.T) {
	calls := runSelfDestroy(t, []string{
		"RUNPOD_API_KEY=runpod-key",
		"RUNPOD_POD_ID=pod-99",
	})
	want := "-fsS -m 20 -X DELETE -H Authorization: Bearer runpod-key https://api.runpod.io/v2/pods/pod-99"
	if !strings.Contains(calls, want) {
		t.Errorf("runpod destroy call = %q, want substring %q", calls, want)
	}
	if strings.Contains(calls, "vast.ai") {
		t.Errorf("runpod credentials must not call the Vast.ai API: %q", calls)
	}
}

func TestSelfDestroyNoCredentials(t *testing.T) {
	if calls := runSelfDestroy(t, nil); calls != "" {
		t.Errorf("self-destroy with no provider credentials made API calls: %q", calls)
	}
}

func TestSelfDestroyWgetFallback(t *testing.T) {
	// curl absent from PATH (only the wget stub is installed).
	dir := t.TempDir()
	logPath := filepath.Join(dir, "calls.log")
	stub := "#!/bin/bash\nprintf '%s\\n' \"$*\" >> \"" + logPath + "\"\n"
	if err := os.WriteFile(filepath.Join(dir, "wget"), []byte(stub), 0o700); err != nil {
		t.Fatalf("write wget stub: %v", err)
	}
	script := selfDestroyFunc(t) + "\n_weft_self_destroy\n"
	scriptPath := filepath.Join(dir, "run.sh")
	if err := os.WriteFile(scriptPath, []byte(script), 0o600); err != nil {
		t.Fatalf("write script: %v", err)
	}
	cmd := exec.Command("bash", scriptPath)
	cmd.Env = []string{"PATH=" + dir, "CONTAINER_API_KEY=vast-key", "CONTAINER_ID=4242"}
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("run self-destroy: %v\n%s", err, out)
	}
	data, err := os.ReadFile(logPath)
	if err != nil {
		t.Fatalf("wget fallback made no call: %v", err)
	}
	if !strings.Contains(string(data), "https://console.vast.ai/api/v0/instances/4242/") {
		t.Errorf("wget fallback call = %q, want the vastai destroy URL", data)
	}
}

// Execute the generated shell, not a copied retry implementation. All external
// calls are deterministic fakes; no provider credentials or network are used.
func TestR2BootstrapOnStartBehavior(t *testing.T) {
	for _, mode := range []string{"success", "retry", "failure", "timeout", "empty", "config-failure"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			bin := filepath.Join(dir, "bin")
			if err := os.Mkdir(bin, 0o700); err != nil {
				t.Fatal(err)
			}
			for _, tool := range []string{"bash", "date", "mkdir", "cat", "mktemp", "seq", "rm"} {
				path, err := exec.LookPath(tool)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(path, filepath.Join(bin, tool)); err != nil {
					t.Fatal(err)
				}
			}
			stubs := map[string]string{
				"gcc":   "#!/bin/bash\nexit 0\n",
				"unzip": "#!/bin/bash\nexit 0\n",
				"uv":    "#!/bin/bash\nexit 0\n",
				"sleep": "#!/bin/bash\nexit 0\n",
				"curl":  "#!/bin/bash\nprintf '%s\\n' \"$*\" >> \"$CALLS\"\n",
				"timeout": `#!/bin/bash
printf 'timeout %s\n' "$*" >> "$CALLS"
[[ "$1" = --kill-after=5s && "$2" = 25s ]] || exit 99
shift 2
if [ "$MODE" = timeout ]; then exit 124; fi
exec "$@"
`,
				"rclone": `#!/bin/bash
printf 'rclone %s\n' "$*" >> "$CALLS"
if [ "$MODE" = failure ]; then
  echo 'echo PARTIAL_MUST_NOT_EXECUTE'
  echo 'injected R2 denied' >&2
  exit 9
fi
if [ "$MODE" = empty ]; then exit 0; fi
if [ "$MODE" = retry ] && [ ! -e "$RETRIED" ]; then
  echo 'echo PARTIAL_MUST_NOT_EXECUTE'
  echo first > "$RETRIED"
  exit 9
fi
printf '%s\n' 'echo BOOTSTRAP_EXECUTED' 'exit 7'
`,
			}
			if mode == "config-failure" {
				if err := os.Remove(filepath.Join(bin, "mkdir")); err != nil {
					t.Fatal(err)
				}
				stubs["mkdir"] = "#!/bin/bash\nexit 1\n"
			}
			for tool, contents := range stubs {
				if err := os.WriteFile(filepath.Join(bin, tool), []byte(contents), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", "-c", R2BootstrapOnStartCmd("bootstrap/42.sh"))
			cmd.Env = []string{
				"PATH=" + bin, "HOME=" + dir, "TMPDIR=" + dir,
				"MODE=" + mode, "CALLS=" + filepath.Join(dir, "calls"),
				"RETRIED=" + filepath.Join(dir, "retried"),
				"WEFT_STAGE_URL=https://invalid.test/stage", "WEFT_PROBE_URL=https://invalid.test/probe",
				"CONTAINER_API_KEY=instance-key", "CONTAINER_ID=42", "R2_BUCKET=test",
			}
			out, err := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatalf("generated script did not finish: %v\n%s", ctx.Err(), out)
			}
			data, readErr := os.ReadFile(filepath.Join(dir, "calls"))
			if readErr != nil {
				t.Fatal(readErr)
			}
			calls := string(data)
			if strings.Contains(string(out), "PARTIAL_MUST_NOT_EXECUTE") {
				t.Fatalf("executed a failed partial download: %s", out)
			}
			if mode == "success" || mode == "retry" {
				exitErr, ok := err.(*exec.ExitError)
				if !ok || exitErr.ExitCode() != 7 || !strings.Contains(string(out), "BOOTSTRAP_EXECUTED") {
					t.Fatalf("bootstrap result not propagated: %v\n%s", err, out)
				}
				wantAttempts := 1
				if mode == "retry" {
					wantAttempts = 2
				}
				if n := strings.Count(calls, "timeout --kill-after=5s 25s rclone"); n != wantAttempts {
					t.Fatalf("fetch attempts = %d, want %d: %s", n, wantAttempts, calls)
				}
				if strings.Contains(calls, "-X DELETE") || !strings.Contains(calls, "bootstrap-executing") {
					t.Fatalf("wrong successful handoff: %s", calls)
				}
				return
			}
			if err == nil || strings.Contains(string(out), "BOOTSTRAP_EXECUTED") {
				t.Fatalf("failed bootstrap unexpectedly ran: %v\n%s", err, out)
			}
			wantStage := "bootstrap-missing-exit"
			wantAttempts := 10
			if mode == "config-failure" {
				wantStage = "bootstrap-config-failed"
				wantAttempts = 0
			}
			if !strings.Contains(calls, wantStage) || !strings.Contains(calls, "-X DELETE") {
				t.Fatalf("missing terminal evidence or self-destruct: %s", calls)
			}
			if n := strings.Count(calls, "timeout --kill-after=5s 25s rclone"); n != wantAttempts {
				t.Fatalf("fetch attempts = %d, want %d", n, wantAttempts)
			}
			if mode == "failure" && !strings.Contains(string(out), "injected R2 denied") {
				t.Fatalf("lost fetch stderr: %s", out)
			}
			if mode == "timeout" && !strings.Contains(string(out), "exit 124") {
				t.Fatalf("lost timeout evidence: %s", out)
			}
		})
	}
}
