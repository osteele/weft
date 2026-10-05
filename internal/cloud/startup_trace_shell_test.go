package cloud

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// startup_trace_shell_test.go executes the generated trace shell helpers
// against a local HTTP fixture — not string assertions. The fixture records
// every PUT body; stub commands provide deterministic outcomes.

type recordedTracePut struct {
	body string
}

type traceHTTPFixture struct {
	mu       sync.Mutex
	puts     []recordedTracePut
	fail     bool
	gateOn   string
	gateFile string
	server   *httptest.Server
}

func newTraceHTTPFixture(t *testing.T) *traceHTTPFixture {
	t.Helper()
	f := &traceHTTPFixture{}
	f.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		defer f.mu.Unlock()
		if f.fail {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		f.puts = append(f.puts, recordedTracePut{body: string(body)})
		if f.gateOn != "" && f.gateFile != "" && strings.Contains(string(body), f.gateOn) {
			_ = os.WriteFile(f.gateFile, []byte("open"), 0o600)
		}
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(f.server.Close)
	return f
}

func (f *traceHTTPFixture) bodies() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]string, len(f.puts))
	for i, p := range f.puts {
		out[i] = p.body
	}
	return out
}

func (f *traceHTTPFixture) lastBody() string {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.puts) == 0 {
		return ""
	}
	return f.puts[len(f.puts)-1].body
}

// traceShellEnv builds a hermetic PATH and trace environment. Real core
// tools are symlinked; timeout is a passthrough stub (macOS lacks coreutils
// timeout); extra stubs are per-test.
func traceShellEnv(t *testing.T, fixture *traceHTTPFixture) (bin string, env []string, traceFile string) {
	t.Helper()
	dir := t.TempDir()
	bin = filepath.Join(dir, "bin")
	if err := os.Mkdir(bin, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, tool := range []string{"bash", "date", "mkdir", "cat", "mktemp", "seq", "rm", "chmod", "wc", "head", "tail", "mv", "curl", "sleep", "tee"} {
		path, err := exec.LookPath(tool)
		if err != nil {
			t.Fatalf("required tool %s not found: %v", tool, err)
		}
		if err := os.Symlink(path, filepath.Join(bin, tool)); err != nil {
			t.Fatal(err)
		}
	}
	writeTraceStub(t, bin, "timeout", `#!/bin/bash
if [ "${1#--}" != "$1" ]; then shift 2; fi
exec "$@"
`)
	traceFile = filepath.Join(dir, "trace.jsonl")
	env = []string{
		"PATH=" + bin,
		"TMPDIR=" + dir,
		"HOME=" + dir,
		"WEFT_TRACE_LAUNCH_ID=42",
		"WEFT_TRACE_PROVIDER=vastai",
		"WEFT_TRACE_ID=TESTTRACE01",
		"WEFT_TRACE_FILE=" + traceFile,
		"CONTAINER_ID=inst-77",
		"WEFT_TRACE_URL=" + fixture.server.URL + "/trace",
	}
	return bin, env, traceFile
}

func writeTraceStub(t *testing.T, bin, name, body string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(bin, name), []byte(body), 0o700); err != nil {
		t.Fatal(err)
	}
}

func runTraceScript(t *testing.T, env []string, script string) (string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "bash", "-c", script)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		t.Fatalf("trace script did not finish: %v\n%s", ctx.Err(), out)
	}
	return string(out), err
}

func traceHelpersUnderTest() string {
	return StartupTraceShellHelpers() + "\n_weft_trace_init\n"
}

// The start checkpoint must reach the sink BEFORE a deliberately blocked
// command can complete: the command's gate is opened only by the fixture
// observing the start event.
func TestStartupTraceStartCheckpointArrivesBeforeBlockedCommand(t *testing.T) {
	fixture := newTraceHTTPFixture(t)
	bin, env, traceFile := traceShellEnv(t, fixture)
	gateFile := filepath.Join(t.TempDir(), "gate")
	fixture.gateOn = `"step":"gated-step","state":"start"`
	fixture.gateFile = gateFile
	writeTraceStub(t, bin, "gatewait", `#!/bin/bash
for i in $(seq 1 100); do
  [ -f "$GATE_FILE" ] && exit 0
  sleep 0.05
done
echo 'gate never opened' >&2
exit 9
`)
	env = append(env, "GATE_FILE="+gateFile)
	out, err := runTraceScript(t, env, traceHelpersUnderTest()+`_weft_trace_run gated-step - gatewait`)
	if err != nil {
		t.Fatalf("blocked command never observed its start checkpoint: %v\n%s", err, out)
	}
	last := fixture.lastBody()
	for _, want := range []string{`"step":"gated-step","state":"start"`, `"step":"gated-step","state":"end"`, `"exit":0`} {
		if !strings.Contains(last, want) {
			t.Fatalf("final upload missing %s:\n%s", want, last)
		}
	}
	// The local trace file is restrictive: owned by the startup user, 0600.
	info, statErr := os.Stat(traceFile)
	if statErr != nil {
		t.Fatal(statErr)
	}
	if perm := info.Mode().Perm(); perm&0o077 != 0 {
		t.Fatalf("trace file mode = %o, must not grant group/other access", perm)
	}
}

// On failure the terminal flush must deliver the end record with the exit
// code, derived category, and stderr_omitted marker.
func TestStartupTraceTerminalRecordArrives(t *testing.T) {
	fixture := newTraceHTTPFixture(t)
	bin, env, _ := traceShellEnv(t, fixture)
	writeTraceStub(t, bin, "failer", `#!/bin/bash
echo 'Error: 404 NoSuchKey: The specified key does not exist.' >&2
exit 3
`)
	out, err := runTraceScript(t, env, traceHelpersUnderTest()+`_weft_trace_run fetch-step 2 failer
rc=$?
_weft_trace_flush terminal
exit $rc
`)
	exitErr, ok := err.(*exec.ExitError)
	if !ok || exitErr.ExitCode() != 3 {
		t.Fatalf("wrapped command exit not propagated: %v\n%s", err, out)
	}
	last := fixture.lastBody()
	for _, want := range []string{
		`"step":"fetch-step","state":"end"`, `"retry":2`, `"exit":3`,
		`"failure":"not-found"`, `"stderr_omitted":true`,
	} {
		if !strings.Contains(last, want) {
			t.Fatalf("terminal record missing %s:\n%s", want, last)
		}
	}
	// The bounded capture is replayed to the script's stderr: the provider's
	// own log collection keeps its fallback.
	if !strings.Contains(out, "NoSuchKey") {
		t.Fatalf("provider stderr fallback lost:\n%s", out)
	}
}

// A failed sink and local file errors must never change the startup result.
func TestStartupTraceFailuresNeverChangeStartupResult(t *testing.T) {
	t.Run("sink-down", func(t *testing.T) {
		fixture := newTraceHTTPFixture(t)
		fixture.fail = true
		bin, env, _ := traceShellEnv(t, fixture)
		writeTraceStub(t, bin, "okcmd", "#!/bin/bash\nexit 0\n")
		writeTraceStub(t, bin, "badcmd", "#!/bin/bash\nexit 7\n")
		out, err := runTraceScript(t, env, traceHelpersUnderTest()+`_weft_trace_run ok-step - okcmd
a=$?
_weft_trace_run bad-step - badcmd
b=$?
_weft_trace_flush terminal
printf 'results:%d,%d\n' "$a" "$b"
`)
		if err != nil || !strings.Contains(out, "results:0,7") {
			t.Fatalf("failed sink changed startup results: %v\n%s", err, out)
		}
	})
	t.Run("local-file-unwritable", func(t *testing.T) {
		fixture := newTraceHTTPFixture(t)
		bin, env, _ := traceShellEnv(t, fixture)
		writeTraceStub(t, bin, "okcmd", "#!/bin/bash\nexit 0\n")
		writeTraceStub(t, bin, "badcmd", "#!/bin/bash\nexit 7\n")
		for i, kv := range env {
			if strings.HasPrefix(kv, "WEFT_TRACE_FILE=") {
				env[i] = "WEFT_TRACE_FILE=" + filepath.Join(t.TempDir(), "missing", "trace.jsonl")
			}
		}
		out, err := runTraceScript(t, env, traceHelpersUnderTest()+`_weft_trace_run ok-step - okcmd
a=$?
_weft_trace_run bad-step - badcmd
b=$?
printf 'results:%d,%d\n' "$a" "$b"
`)
		if err != nil || !strings.Contains(out, "results:0,7") {
			t.Fatalf("local file errors changed startup results: %v\n%s", err, out)
		}
		if !strings.Contains(out, "local-only") && !strings.Contains(out, "event dropped") {
			t.Fatalf("local file failure not surfaced on stderr:\n%s", out)
		}
	})
}

// The cumulative diagnostics budget is tracked in a file shared across the
// parent shell and the child bootstrap — a child shell must not reset it.
func TestStartupTraceBudgetCannotResetInChildBootstrap(t *testing.T) {
	fixture := newTraceHTTPFixture(t)
	bin, env, traceFile := traceShellEnv(t, fixture)
	writeTraceStub(t, bin, "okcmd", "#!/bin/bash\nexit 0\n")
	env = append(env, "WEFT_TRACE_BUDGET_S=1")
	childPath := filepath.Join(t.TempDir(), "child.sh")
	child := "#!/bin/bash\n" + StartupTraceShellHelpers() + "\n_weft_trace_run child-step - okcmd\n"
	if err := os.WriteFile(childPath, []byte(child), 0o700); err != nil {
		t.Fatal(err)
	}
	out, err := runTraceScript(t, env, traceHelpersUnderTest()+`_weft_trace_run parent-step - okcmd
bash "`+childPath+`"
`)
	if err != nil {
		t.Fatalf("budget-limited run failed: %v\n%s", err, out)
	}
	bodies := fixture.bodies()
	if len(bodies) != 1 {
		t.Fatalf("uploads = %d, want exactly 1 (budget spent by the parent binds the child): %v", len(bodies), bodies)
	}
	if !strings.Contains(bodies[0], `"step":"parent-step","state":"start"`) {
		t.Fatalf("the one admitted upload is not the parent's start checkpoint:\n%s", bodies[0])
	}
	if !strings.Contains(out, "budget spent") {
		t.Fatalf("budget exhaustion not surfaced visibly:\n%s", out)
	}
	// Local recording continues after uploads stop.
	data, readErr := os.ReadFile(traceFile)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !strings.Contains(string(data), `"step":"child-step","state":"end"`) {
		t.Fatalf("local trace lost child events after budget exhaustion:\n%s", data)
	}
}

// Secret-bearing command stderr must never appear in the retained trace or
// any upload — only the derived category and stderr_omitted marker.
func TestStartupTraceNeverPersistsCommandStderr(t *testing.T) {
	fixture := newTraceHTTPFixture(t)
	bin, env, traceFile := traceShellEnv(t, fixture)
	writeTraceStub(t, bin, "secrecy", `#!/bin/bash
echo 'fatal: could not fetch https://user:AKIA-SECRET-TOKEN@example.com/repo' >&2
exit 1
`)
	out, err := runTraceScript(t, env, traceHelpersUnderTest()+`_weft_trace_run fetch-step - secrecy
rc=$?
_weft_trace_flush terminal
exit $rc
`)
	exitErr, ok := err.(*exec.ExitError)
	if !ok || exitErr.ExitCode() != 1 {
		t.Fatalf("wrapped command exit not propagated: %v\n%s", err, out)
	}
	local, readErr := os.ReadFile(traceFile)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if strings.Contains(string(local), "AKIA-SECRET-TOKEN") {
		t.Fatalf("secret persisted in the local trace:\n%s", local)
	}
	for _, body := range fixture.bodies() {
		if strings.Contains(body, "AKIA-SECRET-TOKEN") {
			t.Fatalf("secret uploaded in the trace:\n%s", body)
		}
	}
	last := fixture.lastBody()
	if !strings.Contains(last, `"stderr_omitted":true`) || !strings.Contains(last, `"failure":"other"`) {
		t.Fatalf("omission not recorded in the end event:\n%s", last)
	}
	// The provider-side fallback still receives the bounded replay.
	if !strings.Contains(out, "AKIA-SECRET-TOKEN") {
		t.Fatalf("provider stderr fallback lost the failure output:\n%s", out)
	}
}

// An identity string that cannot be safely JSON-encoded disables the trace
// entirely (fail closed) without affecting the wrapped command.
func TestStartupTraceFailsClosedOnUnencodableIdentity(t *testing.T) {
	fixture := newTraceHTTPFixture(t)
	bin, env, traceFile := traceShellEnv(t, fixture)
	writeTraceStub(t, bin, "okcmd", "#!/bin/bash\nexit 0\n")
	for i, kv := range env {
		if strings.HasPrefix(kv, "WEFT_TRACE_PROVIDER=") {
			env[i] = `WEFT_TRACE_PROVIDER=vastai"$(evil)`
		}
	}
	out, err := runTraceScript(t, env, traceHelpersUnderTest()+`_weft_trace_run some-step - okcmd
exit $?
`)
	if err != nil {
		t.Fatalf("unencodable identity changed command results: %v\n%s", err, out)
	}
	if _, statErr := os.Stat(traceFile); !os.IsNotExist(statErr) {
		t.Fatalf("trace file created despite unencodable identity")
	}
	if len(fixture.bodies()) != 0 {
		t.Fatalf("upload attempted despite unencodable identity: %v", fixture.bodies())
	}
	if strings.Contains(out, "weft-trace:") {
		t.Fatalf("provider-output mirror emitted malformed identity:\n%s", out)
	}
}

func TestStartupTraceBoundsStderrAndPreservesStdout(t *testing.T) {
	fixture := newTraceHTTPFixture(t)
	bin, env, _ := traceShellEnv(t, fixture)
	writeTraceStub(t, bin, "verbose", `#!/bin/bash
for i in $(seq 1 1000); do printf 'unretained diagnostic output\n' >&2; done
for f in "$TMPDIR"/weft-trace-stderr.*; do
  [ "$(wc -c < "$f")" -le 4096 ] || exit 99
done
printf 'payload\n'
exit 7
`)
	stdout := filepath.Join(t.TempDir(), "stdout")
	env = append(env, "COMMAND_STDOUT="+stdout)
	out, err := runTraceScript(t, env, traceHelpersUnderTest()+`_weft_trace_run verbose-step - verbose > "$COMMAND_STDOUT"
rc=$?
_weft_trace_flush terminal
exit $rc
`)
	exitErr, ok := err.(*exec.ExitError)
	if !ok || exitErr.ExitCode() != 7 {
		t.Fatalf("stderr capture exceeded its bound or changed exit status: %v\n%s", err, out)
	}
	data, err := os.ReadFile(stdout)
	if err != nil || string(data) != "payload\n" {
		t.Fatalf("command stdout was changed: %q, %v", data, err)
	}
	if strings.Contains(fixture.lastBody(), "unretained diagnostic output") {
		t.Fatal("raw stderr reached the durable trace")
	}
}

func TestStartupTraceBudgetPersistenceFailureSkipsUploads(t *testing.T) {
	fixture := newTraceHTTPFixture(t)
	bin, env, traceFile := traceShellEnv(t, fixture)
	writeTraceStub(t, bin, "okcmd", "#!/bin/bash\nexit 0\n")
	if err := os.Mkdir(traceFile+".budget", 0o700); err != nil {
		t.Fatal(err)
	}
	out, err := runTraceScript(t, env, traceHelpersUnderTest()+`_weft_trace_run first-step - okcmd
_weft_trace_run second-step - okcmd
`)
	if err != nil {
		t.Fatalf("budget failure changed startup result: %v\n%s", err, out)
	}
	if bodies := fixture.bodies(); len(bodies) != 0 {
		t.Fatalf("uploads ran without a durable shared budget: %v", bodies)
	}
}

// A wall clock that moves backwards between the start and end reads makes
// elapsed unknown: the end checkpoint must stay parseable with elapsed_s
// omitted (never a negative or fabricated value) while its step, state, exit
// code, and the wrapped command's own result remain correct.
func TestStartupTraceBackwardClockOmitsElapsed(t *testing.T) {
	fixture := newTraceHTTPFixture(t)
	bin, env, _ := traceShellEnv(t, fixture)
	// The fake clock reads epoch 200 before the wrapped command and 150
	// after it, so the elapsed subtraction goes negative; UTC event calls
	// get a valid fixed RFC3339 timestamp.
	if err := os.Remove(filepath.Join(bin, "date")); err != nil {
		t.Fatal(err)
	}
	writeTraceStub(t, bin, "date", `#!/bin/bash
for a in "$@"; do
  if [ "$a" = "+%s" ]; then
    if [ -f "$DATE_MARK" ]; then
      rm -f "$DATE_MARK"
      printf '150\n'
    else
      : > "$DATE_MARK"
      printf '200\n'
    fi
    exit 0
  fi
done
printf '2024-01-01T00:00:00Z\n'
`)
	writeTraceStub(t, bin, "okcmd", "#!/bin/bash\nprintf 'wrapped-ok\\n'\n")
	env = append(env, "DATE_MARK="+filepath.Join(filepath.Dir(bin), "date.mark"))
	out, err := runTraceScript(t, env, traceHelpersUnderTest()+`_weft_trace_run clock-step - okcmd
rc=$?
printf 'rc=%d\n' "$rc"
`)
	if err != nil || !strings.Contains(out, "rc=0") || !strings.Contains(out, "wrapped-ok") {
		t.Fatalf("backward clock changed the wrapped command result: %v\n%s", err, out)
	}
	trace, parseErr := ParseStartupTrace([]byte(fixture.lastBody()))
	if parseErr != nil {
		t.Fatalf("end checkpoint unparseable after the backward clock: %v\n%s", parseErr, fixture.lastBody())
	}
	var start, end *StartupTraceEvent
	for i := range trace.Events {
		if trace.Events[i].Step != "clock-step" {
			continue
		}
		switch trace.Events[i].State {
		case StartupTraceStateStart:
			start = &trace.Events[i]
		case StartupTraceStateEnd:
			end = &trace.Events[i]
		}
	}
	if start == nil || end == nil {
		t.Fatalf("clock-step checkpoints missing:\n%s", fixture.lastBody())
	}
	if end.ExitCode == nil || *end.ExitCode != 0 {
		t.Fatalf("clock-step end lost the wrapped command's exit code: %+v", end)
	}
	if end.ElapsedS != nil {
		t.Fatalf("backward clock must omit elapsed_s, recorded %d", *end.ElapsedS)
	}
}
