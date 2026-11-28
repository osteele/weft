package campaign

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

// bootstrap_trace_test.go executes the generated bootstrap script (minus the
// instance-filesystem setup prefix) with the trace environment injected, and
// validates the emitted trace with the contract parser.

// bootstrapTraceHarness runs the generated bootstrap from the stage helper
// onward — the instance-filesystem prefix (cache dirs under /workspace) is
// instance setup, not startup-chain logic, and is not writable in tests.
func bootstrapTraceHarness(t *testing.T, manifest BootstrapManifest) string {
	t.Helper()
	full := GenerateBootstrapScript(manifest)
	assertBashSyntax(t, full)
	start := strings.Index(full, "_weft_mark_stage() {")
	if start < 0 {
		t.Fatalf("generated bootstrap missing stage helper:\n%s", full)
	}
	return "set -euo pipefail\n" + strings.ReplaceAll(full[start:], "/usr/local/bin/weft-agent", `"$TEST_AGENT_BIN"`)
}

func bootstrapTraceStubs(t *testing.T, dir string) (bin string) {
	t.Helper()
	bin = filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, tool := range []string{"bash", "date", "mkdir", "cat", "mktemp", "seq", "rm", "chmod", "wc", "head", "tail", "mv", "nohup", "tee"} {
		path, err := exec.LookPath(tool)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(path, filepath.Join(bin, tool)); err != nil {
			t.Fatal(err)
		}
	}
	stubs := map[string]string{
		"sleep": "#!/bin/bash\nexit 0\n",
		"curl":  "#!/bin/bash\nprintf 'curl %s\\n' \"$*\" >> \"$CALLS\"\n",
		"timeout": `#!/bin/bash
if [ "${1#--}" != "$1" ]; then shift 2; fi
exec "$@"
`,
		"weft-agent": "#!/bin/bash\nexit 0\n",
		"rclone": `#!/bin/bash
printf 'rclone %s\n' "$*" >> "$CALLS"
case "$1" in
  cat) echo "$ACCEPTANCE";;
  copyto)
    if [ "$MODE" = agent-fail ]; then
      echo 'rclone: 403 Forbidden: AccessDenied' >&2
      exit 5
    fi
    exit 0;;
  rcat)
    cat >/dev/null 2>&1
    if [ "$MODE" = marker-fail ]; then echo '403 AccessDenied' >&2; exit 4; fi
    exit 0;;
  *) exit 0;;
esac
`,
	}
	for tool, contents := range stubs {
		if err := os.WriteFile(filepath.Join(bin, tool), []byte(contents), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	return bin
}

func TestBootstrapStartupTraceBehavior(t *testing.T) {
	for _, mode := range []string{"success", "agent-fail", "admission-mismatch", "marker-fail", "clock-regression", "clock-regression-rejected"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			bin := bootstrapTraceStubs(t, dir)
			if mode == "clock-regression" || mode == "clock-regression-rejected" {
				// Backward wall clock: +%s alternates epoch 200 (start
				// reads) and epoch 150 (end reads) so the admission elapsed
				// subtraction goes negative; UTC event calls get a valid
				// fixed RFC3339 timestamp. The bash-internal SECONDS
				// admission deadline is untouched.
				if err := os.Remove(filepath.Join(bin, "date")); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(bin, "date"), []byte(`#!/bin/bash
for a in "$@"; do
  if [ "$a" = "+%s" ]; then
    if [ -f "$DATE_ALT" ]; then
      rm -f "$DATE_ALT"
      printf '150\n'
    else
      : > "$DATE_ALT"
      printf '200\n'
    fi
    exit 0
  fi
done
printf '2024-01-01T00:00:00Z\n'
`), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			traceFile := filepath.Join(dir, "trace.jsonl")
			calls := filepath.Join(dir, "calls")
			manifest := BootstrapManifest{
				AgentR2Key:        "agent/test",
				DBInstanceID:      42,
				AdmissionProvider: cloud.ProviderVastai,
				SelfDestructCmd:   `echo destroy >> "$CALLS"`,
			}
			acceptance := "vastai:runtime-id"
			if mode == "admission-mismatch" || mode == "clock-regression-rejected" {
				acceptance = "vastai:someone-else"
			}
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", "-c", bootstrapTraceHarness(t, manifest))
			cmd.Env = []string{
				"PATH=" + bin, "HOME=" + dir, "TMPDIR=" + dir,
				"TEST_AGENT_BIN=" + filepath.Join(bin, "weft-agent"),
				"R2_BUCKET=test", "CONTAINER_ID=runtime-id",
				"MODE=" + mode, "CALLS=" + calls, "ACCEPTANCE=" + acceptance,
				"WEFT_TRACE_LAUNCH_ID=42", "WEFT_TRACE_PROVIDER=vastai",
				"WEFT_TRACE_ID=TIDB42", "WEFT_TRACE_FILE=" + traceFile,
				"WEFT_TRACE_URL=https://trace.test/put",
			}
			if mode == "clock-regression" || mode == "clock-regression-rejected" {
				cmd.Env = append(cmd.Env, "DATE_ALT="+filepath.Join(dir, "date-alt"))
			}
			out, err := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatalf("bootstrap did not finish: %v\n%s", ctx.Err(), out)
			}
			traceData, readErr := os.ReadFile(traceFile)
			if readErr != nil {
				t.Fatalf("no trace written: %v\n%s", readErr, out)
			}
			trace, parseErr := cloud.ParseStartupTrace(traceData)
			if parseErr != nil {
				t.Fatalf("generated trace does not parse: %v\n%s", parseErr, traceData)
			}
			if idErr := cloud.ValidateStartupTraceIdentity(trace, 42, "vastai", "runtime-id"); idErr != nil {
				t.Fatalf("trace identity: %v", idErr)
			}
			find := func(step, state string) *cloud.StartupTraceEvent {
				for i := range trace.Events {
					if trace.Events[i].Step == step && trace.Events[i].State == state {
						return &trace.Events[i]
					}
				}
				return nil
			}
			callsData, _ := os.ReadFile(calls)
			callsText := string(callsData)
			if !strings.Contains(callsText, "--data-binary @"+traceFile) {
				t.Fatalf("no trace upload issued:\n%s", callsText)
			}
			switch mode {
			case "success", "marker-fail":
				if err != nil {
					t.Fatalf("bootstrap failed: %v\n%s", err, out)
				}
				if mode == "marker-fail" {
					e := find("bootstrap-marker-publish", "end")
					if e == nil || e.ExitCode == nil || *e.ExitCode != 4 || e.Failure != "auth" {
						t.Fatalf("marker publication failure not diagnosed: %+v", e)
					}
				}
				if e := find("admission-wait", "end"); e == nil || e.ExitCode == nil || *e.ExitCode != 0 {
					t.Fatalf("admission-wait end missing: %+v", e)
				}
				if e := find("agent-install", "end"); e == nil || e.ExitCode == nil || *e.ExitCode != 0 {
					t.Fatalf("agent-install end missing: %+v", e)
				}
				if find("agent-start", "start") == nil || find("agent-start", "end") == nil {
					t.Fatalf("agent-start checkpoints missing:\n%s", traceData)
				}
				if strings.Contains(callsText, "destroy") {
					t.Fatalf("success path self-destructed:\n%s", callsText)
				}
				// The agent-start terminal flush ran exactly once.
				if _, statErr := os.Stat(traceFile + ".termflushed"); statErr != nil {
					t.Fatalf("terminal flush marker missing: %v", statErr)
				}
			case "agent-fail":
				exitErr, ok := err.(*exec.ExitError)
				if !ok || exitErr.ExitCode() != 5 {
					t.Fatalf("agent install exit not propagated: %v\n%s", err, out)
				}
				e := find("agent-install", "end")
				if e == nil || e.ExitCode == nil || *e.ExitCode != 5 || e.Failure != "auth" || !e.StderrOmitted {
					t.Fatalf("agent-install failure misrecorded: %+v", e)
				}
				if !strings.Contains(string(out), "AccessDenied") {
					t.Fatalf("provider stderr fallback lost install stderr:\n%s", out)
				}
				if !strings.Contains(callsText, "destroy") {
					t.Fatalf("ERR trap did not self-destruct:\n%s", callsText)
				}
				// Terminal flush is issued before self-destruction.
				lastTrace := strings.LastIndex(callsText, "--data-binary @"+traceFile)
				destroy := strings.Index(callsText, "destroy")
				if lastTrace < 0 || destroy < 0 || lastTrace > destroy {
					t.Fatalf("trace flush not ordered before self-destruction:\n%s", callsText)
				}
			case "admission-mismatch":
				exitErr, ok := err.(*exec.ExitError)
				if !ok || exitErr.ExitCode() != 1 {
					t.Fatalf("admission failure exit: %v\n%s", err, out)
				}
				e := find("admission-wait", "end")
				if e == nil || e.ExitCode == nil || *e.ExitCode != 1 || e.Failure != "auth" {
					t.Fatalf("admission failure misrecorded: %+v", e)
				}
				if find("agent-install", "start") != nil {
					t.Fatalf("work started despite admission failure:\n%s", traceData)
				}
				if !strings.Contains(callsText, "destroy") {
					t.Fatalf("rejected instance escaped cleanup:\n%s", callsText)
				}
			case "clock-regression":
				if err != nil {
					t.Fatalf("accepted admission did not survive a backward clock: %v\n%s", err, out)
				}
				e := find("admission-wait", "end")
				if e == nil || e.ExitCode == nil || *e.ExitCode != 0 {
					t.Fatalf("admission-wait end missing under a backward clock: %+v", e)
				}
				if e.ElapsedS != nil {
					t.Fatalf("admission-wait end must omit elapsed_s when the clock regresses: %+v", e)
				}
				if a := find("agent-install", "end"); a == nil || a.ExitCode == nil || *a.ExitCode != 0 {
					t.Fatalf("agent progression broke under a backward clock: %+v", a)
				}
				if strings.Contains(callsText, "destroy") {
					t.Fatalf("accepted admission self-destructed under a backward clock:\n%s", callsText)
				}
				if _, statErr := os.Stat(traceFile + ".termflushed"); statErr != nil {
					t.Fatalf("terminal flush marker missing under a backward clock: %v", statErr)
				}
			case "clock-regression-rejected":
				exitErr, ok := err.(*exec.ExitError)
				if !ok || exitErr.ExitCode() != 1 {
					t.Fatalf("rejected admission exit under a backward clock: %v\n%s", err, out)
				}
				e := find("admission-wait", "end")
				if e == nil || e.ExitCode == nil || *e.ExitCode != 1 || e.Failure != "auth" {
					t.Fatalf("rejected admission misrecorded under a backward clock: %+v", e)
				}
				if e.ElapsedS != nil {
					t.Fatalf("rejected admission end must omit elapsed_s when the clock regresses: %+v", e)
				}
				if find("agent-install", "start") != nil {
					t.Fatalf("work started despite rejected admission:\n%s", traceData)
				}
				if !strings.Contains(callsText, "destroy") {
					t.Fatalf("rejected instance escaped cleanup under a backward clock:\n%s", callsText)
				}
			}
		})
	}
}

func TestBootstrapForegroundAgentOwnsProcessAndExitStatus(t *testing.T) {
	dir := t.TempDir()
	bin := bootstrapTraceStubs(t, dir)
	agentPID := filepath.Join(dir, "agent.pid")
	agent := `#!/bin/bash
if [ "$1" != run-instance ]; then exit 64; fi
printf '%s\n' "$$" > "$AGENT_PID"
exit 37
`
	if err := os.WriteFile(filepath.Join(bin, "weft-agent"), []byte(agent), 0o700); err != nil {
		t.Fatal(err)
	}
	manifest := BootstrapManifest{
		AgentR2Key:        "agent/test",
		DBInstanceID:      42,
		AdmissionProvider: cloud.ProviderVastai,
		AgentForeground:   true,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", bootstrapTraceHarness(t, manifest))
	cmd.Env = []string{
		"PATH=" + bin, "HOME=" + dir, "TMPDIR=" + dir,
		"TEST_AGENT_BIN=" + filepath.Join(bin, "weft-agent"),
		"AGENT_PID=" + agentPID, "R2_BUCKET=test",
		"CONTAINER_ID=runtime-id", "MODE=success",
		"CALLS=" + filepath.Join(dir, "calls"), "ACCEPTANCE=vastai:runtime-id",
		"WEFT_TRACE_LAUNCH_ID=42", "WEFT_TRACE_PROVIDER=vastai",
		"WEFT_TRACE_ID=foreground42", "WEFT_TRACE_FILE=" + filepath.Join(dir, "trace.jsonl"),
	}
	output, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("bootstrap exceeded its bound: %v\n%s", ctx.Err(), output)
	}
	var exit *exec.ExitError
	if !errors.As(err, &exit) || exit.ExitCode() != 37 {
		t.Fatalf("bootstrap did not propagate the foreground agent's exit: %v\n%s", err, output)
	}
	body, err := os.ReadFile(agentPID)
	if err != nil {
		t.Fatalf("agent did not report its process identity: %v\n%s", err, output)
	}
	if strings.TrimSpace(string(body)) != strconv.Itoa(cmd.Process.Pid) {
		t.Fatalf("foreground agent PID %q differs from bootstrap PID %d", body, cmd.Process.Pid)
	}
}
