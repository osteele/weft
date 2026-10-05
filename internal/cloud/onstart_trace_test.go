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

// onstart_trace_test.go executes the generated R2BootstrapOnStartCmd with
// the trace environment injected, proving the emitted trace parses under
// the weft-startup-trace/v1 contract and that failure paths flush the
// terminal record before self-destruction.

func TestR2BootstrapOnStartTraceBehavior(t *testing.T) {
	for _, mode := range []string{"success", "failure", "capture-unavailable", "clock-regression"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			bin := filepath.Join(dir, "bin")
			if err := os.Mkdir(bin, 0o700); err != nil {
				t.Fatal(err)
			}
			for _, tool := range []string{"bash", "date", "mkdir", "cat", "mktemp", "seq", "rm", "chmod", "wc", "head", "tail", "mv", "tee"} {
				if mode == "capture-unavailable" && tool == "tee" {
					continue
				}
				if mode == "clock-regression" && tool == "date" {
					continue
				}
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
				"curl":  "#!/bin/bash\nprintf 'curl %s\\n' \"$*\" >> \"$CALLS\"\n",
				"timeout": `#!/bin/bash
printf 'timeout %s\n' "$*" >> "$CALLS"
case "$1" in
  --signal=KILL) shift 2; exec "$@";;
  --kill-after=5s)
    [ "$2" = 25s ] || exit 99
    shift 2
    exec "$@";;
  *) exit 99;;
esac
`,
				"rclone": `#!/bin/bash
printf 'rclone %s\n' "$*" >> "$CALLS"
if [ "$MODE" = failure ]; then
  echo 'echo PARTIAL_MUST_NOT_EXECUTE'
  echo 'injected R2 denied' >&2
  exit 9
fi
printf '%s\n' 'printf "BOOTSTRAP_UMASK="; umask' 'echo BOOTSTRAP_EXECUTED' 'exit 7'
`,
			}
			if mode == "clock-regression" {
				// Backward wall clock: +%s alternates epoch 200 (start
				// reads) and epoch 150 (end reads) so every elapsed
				// subtraction goes negative; UTC event calls get a valid
				// fixed RFC3339 timestamp.
				stubs["date"] = `#!/bin/bash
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
`
			}
			for tool, contents := range stubs {
				if err := os.WriteFile(filepath.Join(bin, tool), []byte(contents), 0o700); err != nil {
					t.Fatal(err)
				}
			}
			traceFile := filepath.Join(dir, "trace.jsonl")
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", "-c", "umask 0022\n"+R2BootstrapOnStartCmd("bootstrap/42.sh"))
			cmd.Env = []string{
				"PATH=" + bin, "HOME=" + dir, "TMPDIR=" + dir,
				"MODE=" + mode, "CALLS=" + filepath.Join(dir, "calls"),
				"WEFT_STAGE_URL=https://invalid.test/stage", "WEFT_PROBE_URL=https://invalid.test/probe",
				"CONTAINER_API_KEY=instance-key", "CONTAINER_ID=42", "R2_BUCKET=test",
				"WEFT_TRACE_LAUNCH_ID=42", "WEFT_TRACE_PROVIDER=vastai",
				"WEFT_TRACE_ID=TID42", "WEFT_TRACE_FILE=" + traceFile,
				"WEFT_TRACE_URL=https://trace.test/put",
			}
			if mode == "clock-regression" {
				cmd.Env = append(cmd.Env, "DATE_ALT="+filepath.Join(dir, "date-alt"))
			}
			out, err := cmd.CombinedOutput()
			if ctx.Err() != nil {
				t.Fatalf("generated script did not finish: %v\n%s", ctx.Err(), out)
			}
			callsData, readErr := os.ReadFile(filepath.Join(dir, "calls"))
			if readErr != nil {
				t.Fatal(readErr)
			}
			calls := string(callsData)
			traceData, readErr := os.ReadFile(traceFile)
			if readErr != nil {
				t.Fatalf("no trace written: %v\n%s", readErr, out)
			}
			// The emitted trace must parse under the contract and carry the
			// attempt identity.
			trace, parseErr := ParseStartupTrace(traceData)
			if parseErr != nil {
				t.Fatalf("generated trace does not parse: %v\n%s", parseErr, traceData)
			}
			if idErr := ValidateStartupTraceIdentity(trace, 42, "vastai", "42"); idErr != nil {
				t.Fatalf("generated trace identity: %v", idErr)
			}
			if trace.Header.TraceID != "TID42" {
				t.Fatalf("trace_id = %q, want TID42", trace.Header.TraceID)
			}
			steps := map[string]string{}
			for _, e := range trace.Events {
				steps[e.Step+"/"+e.State] = e.Step
			}
			for _, want := range []string{
				"bootstrap-config/start", "bootstrap-config/end",
				"bootstrap-fetch/start", "bootstrap-fetch/end",
			} {
				if _, ok := steps[want]; !ok {
					t.Fatalf("trace missing %s:\n%s", want, traceData)
				}
			}
			// Trace uploads are dedicated HTTP PUTs, never rclone.
			if !strings.Contains(calls, "--data-binary @"+traceFile) {
				t.Fatalf("no trace PUT issued:\n%s", calls)
			}
			if strings.Contains(calls, "rclone rcat") && strings.Contains(calls, "startup-trace") {
				t.Fatalf("trace upload used rclone:\n%s", calls)
			}
			if mode != "failure" {
				if !strings.Contains(string(out), "BOOTSTRAP_UMASK=0022") {
					t.Fatalf("rclone configuration changed the bootstrap's permissions: %s", out)
				}
				config, statErr := os.Stat(filepath.Join(dir, ".config", "rclone", "rclone.conf"))
				if statErr != nil {
					t.Fatal(statErr)
				}
				if config.Mode().Perm() != 0o600 {
					t.Fatalf("rclone credentials mode = %o, want 600", config.Mode().Perm())
				}
				if steps["bootstrap-exec/start"] == "" || steps["bootstrap-exec/end"] == "" {
					t.Fatalf("bootstrap execution checkpoints missing:\n%s", traceData)
				}
				exitErr, ok := err.(*exec.ExitError)
				if !ok || exitErr.ExitCode() != 7 || !strings.Contains(string(out), "BOOTSTRAP_EXECUTED") {
					t.Fatalf("bootstrap result not propagated: %v\n%s", err, out)
				}
				var execEnd *StartupTraceEvent
				for i := range trace.Events {
					if trace.Events[i].Step == "bootstrap-exec" && trace.Events[i].State == "end" {
						execEnd = &trace.Events[i]
					}
				}
				if execEnd == nil || execEnd.ExitCode == nil || *execEnd.ExitCode != 7 {
					t.Fatalf("bootstrap-exec end lost the exit code: %+v", execEnd)
				}
				if mode == "clock-regression" {
					if execEnd.ElapsedS != nil {
						t.Fatalf("backward clock must omit elapsed_s on the bootstrap-exec end event: %+v", execEnd)
					}
				}
				if strings.Contains(calls, "-X DELETE") {
					t.Fatalf("success path must not self-destruct:\n%s", calls)
				}
				// bootstrap exits 7 here, so the terminal flush ran.
				if _, statErr := os.Stat(traceFile + ".termflushed"); statErr != nil {
					t.Fatalf("terminal flush marker missing on nonzero bootstrap exit: %v", statErr)
				}
				return
			}
			// failure mode
			if err == nil || strings.Contains(string(out), "BOOTSTRAP_EXECUTED") {
				t.Fatalf("failed bootstrap unexpectedly ran: %v\n%s", err, out)
			}
			if !strings.Contains(string(out), "injected R2 denied") {
				t.Fatalf("provider stderr fallback lost fetch stderr:\n%s", out)
			}
			fetchEnds := 0
			for _, e := range trace.Events {
				if e.Step == "bootstrap-fetch" && e.State == "end" {
					fetchEnds++
					if e.ExitCode == nil || *e.ExitCode != 9 || e.Failure != "other" || !e.StderrOmitted {
						t.Fatalf("fetch failure event misrecorded: %+v", e)
					}
				}
			}
			if fetchEnds != 10 {
				t.Fatalf("fetch end events = %d, want 10", fetchEnds)
			}
			if !strings.Contains(calls, "-X DELETE") {
				t.Fatalf("self-destruct missing on failure:\n%s", calls)
			}
			// The terminal trace flush must be issued BEFORE self-destruction.
			lastTrace := strings.LastIndex(calls, "--data-binary @"+traceFile)
			destroy := strings.Index(calls, "-X DELETE")
			if lastTrace < 0 || destroy < 0 || lastTrace > destroy {
				t.Fatalf("trace flush not ordered before self-destruction:\n%s", calls)
			}
		})
	}
}
