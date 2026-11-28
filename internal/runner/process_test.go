package runner

import (
	"bufio"
	"context"
	"errors"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"
)

// assertEnvVar checks that result contains exactly one entry for key with the given value.
func assertEnvVar(t *testing.T, result []string, key, wantVal string) {
	t.Helper()
	prefix := key + "="
	count := 0
	var gotVal string
	for _, ev := range result {
		if strings.HasPrefix(ev, prefix) {
			count++
			gotVal = strings.TrimPrefix(ev, prefix)
		}
	}
	if count != 1 {
		t.Errorf("expected exactly 1 %s, got %d", key, count)
	}
	if gotVal != wantVal {
		t.Errorf("expected %s=%s, got %s=%s", key, wantVal, key, gotVal)
	}
}

func TestMergeEnvVars_LastWriterWins(t *testing.T) {
	base := []string{
		"HOME=/home/user",
		"PATH=/usr/bin",
		"CUDA_VISIBLE_DEVICES=0,1,2,3,4,5,6,7,8,9",
	}
	overlay := []string{
		"MY_VAR=hello",
		"CUDA_VISIBLE_DEVICES=0",
	}

	result := mergeEnvVars(base, overlay)

	assertEnvVar(t, result, "CUDA_VISIBLE_DEVICES", "0")
	assertEnvVar(t, result, "HOME", "/home/user")
	assertEnvVar(t, result, "PATH", "/usr/bin")
	assertEnvVar(t, result, "MY_VAR", "hello")
}

func TestMergeEnvVars_OverlayDuplicates(t *testing.T) {
	// When overlay itself has duplicates, last one wins
	base := []string{"A=1"}
	overlay := []string{
		"CUDA_VISIBLE_DEVICES=7", // from dotenv
		"B=2",
		"CUDA_VISIBLE_DEVICES=0", // from GPU class resolution
	}

	result := mergeEnvVars(base, overlay)

	assertEnvVar(t, result, "CUDA_VISIBLE_DEVICES", "0")
}

func TestMergeEnvVars_NoOverlap(t *testing.T) {
	base := []string{"A=1", "B=2"}
	overlay := []string{"C=3", "D=4"}

	result := mergeEnvVars(base, overlay)
	if len(result) != 4 {
		t.Errorf("expected 4 vars, got %d: %v", len(result), result)
	}
}

func TestMergeEnvVars_EmptyOverlay(t *testing.T) {
	base := []string{"A=1", "B=2"}
	result := mergeEnvVars(base, nil)
	if len(result) != 2 {
		t.Errorf("expected 2 vars, got %d", len(result))
	}
}

func TestReadPIDFileDetailedDistinguishesMissingFromInvalid(t *testing.T) {
	dir := t.TempDir()

	if pid, ok, err := ReadPIDFileDetailed(filepath.Join(dir, "missing.pid")); err != nil || ok || pid != 0 {
		t.Fatalf("missing pid = (%d, %v, %v), want confirmed absent", pid, ok, err)
	}

	invalid := filepath.Join(dir, "invalid.pid")
	if err := os.WriteFile(invalid, []byte("not-a-pid\n"), 0o644); err != nil {
		t.Fatalf("write invalid pid: %v", err)
	}
	if pid, ok, err := ReadPIDFileDetailed(invalid); err == nil || ok || pid != 0 {
		t.Fatalf("invalid pid = (%d, %v, %v), want unknown error", pid, ok, err)
	}
}

func TestReadPIDFileDetailedReadsLastPIDLine(t *testing.T) {
	path := filepath.Join(t.TempDir(), "job.pid")
	if err := os.WriteFile(path, []byte("111\n222\n"), 0o644); err != nil {
		t.Fatalf("write pid: %v", err)
	}
	pid, ok, err := ReadPIDFileDetailed(path)
	if err != nil {
		t.Fatalf("ReadPIDFileDetailed: %v", err)
	}
	if !ok || pid != 222 {
		t.Fatalf("pid = (%d, %v), want (222, true)", pid, ok)
	}
}

func TestWrapCommandWithExitCapturePreservesShellBoundaries(t *testing.T) {
	for _, tc := range []struct {
		name    string
		command string
		exit    int
	}{
		{name: "single line", command: `printf 'payload\n'`},
		{name: "trailing newline", command: "printf 'payload\\n'\n"},
		{name: "trailing semicolon", command: `printf 'payload\n';`},
		{name: "trailing comment", command: `printf 'payload\n' # user comment`},
		{name: "here document", command: "cat <<'DATA'\npayload\nDATA"},
		{name: "nonzero multiline", command: "printf 'payload\\n'\nfalse\n", exit: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statusFile := filepath.Join(t.TempDir(), "command.status")
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			cmd := exec.CommandContext(ctx, "bash", "-c", WrapCommandWithExitCapture(tc.command, statusFile))
			output, err := cmd.CombinedOutput()
			if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != tc.exit {
				t.Fatalf("wrapped command exit: %v, want %d; output: %s", err, tc.exit, output)
			}
			if !strings.HasPrefix(string(output), "payload\n") {
				t.Fatalf("user command output lost: %s", output)
			}
			status, err := os.ReadFile(statusFile)
			if err != nil {
				t.Fatalf("read recorded exit: %v; output: %s", err, output)
			}
			if got := strings.TrimSpace(string(status)); got != strconv.Itoa(tc.exit) {
				t.Fatalf("recorded exit = %q, want %d", got, tc.exit)
			}
		})
	}
}

func TestWrapCommandWithExitCaptureSignalOutcomes(t *testing.T) {
	// Exercise the wrapper without user startup files or their signal/exit hooks.
	t.Setenv("BASH_ENV", "")
	for _, tc := range []struct {
		name    string
		command string
		exit    string
	}{
		{name: "terminated child", command: `bash -c 'printf "ready\n"; exec sleep 30'`, exit: "143"},
		{name: "graceful child", command: `bash -c 'trap "exit 0" TERM; sleep 30 & printf "ready\n"; wait'`, exit: "0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			statusFile := filepath.Join(t.TempDir(), "command.status")
			cmd := exec.Command("bash", "-c", WrapCommandWithExitCapture(tc.command, statusFile))
			cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
			stdout, err := cmd.StdoutPipe()
			if err != nil {
				t.Fatal(err)
			}
			defer stdout.Close()
			if err := cmd.Start(); err != nil {
				t.Fatalf("start wrapper: %v", err)
			}
			done := make(chan struct{})
			go func() {
				_ = cmd.Wait()
				close(done)
			}()
			t.Cleanup(func() {
				select {
				case <-done:
				default:
					_ = syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
					<-done
				}
			})
			// The foreground child announces readiness after the wrapper's
			// traps and, for graceful exit, its own handler are installed.
			ready := make(chan string, 1)
			go func() {
				line, err := bufio.NewReader(stdout).ReadString('\n')
				if err != nil {
					ready <- err.Error()
					return
				}
				ready <- line
			}()
			select {
			case line := <-ready:
				if line != "ready\n" {
					t.Fatalf("foreground child readiness: %q", line)
				}
			case <-time.After(10 * time.Second):
				t.Fatal("foreground child did not become ready")
			}
			if err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM); err != nil {
				t.Fatalf("kill -TERM: %v", err)
			}
			select {
			case <-done:
			case <-time.After(10 * time.Second):
				t.Fatal("wrapper did not exit after SIGTERM")
			}
			status, err := os.ReadFile(statusFile)
			if err != nil {
				t.Fatalf("read recorded exit: %v", err)
			}
			if got := strings.TrimSpace(string(status)); got != tc.exit {
				t.Fatalf("recorded exit = %q, want %s", got, tc.exit)
			}
			if got := cmd.ProcessState.ExitCode(); strconv.Itoa(got) != tc.exit {
				t.Fatalf("wrapper exit = %d, want %s", got, tc.exit)
			}
		})
	}
}

func TestRunnerPaneHangupDoesNotSignalJobProcessGroup(t *testing.T) {
	const childEnv = "_WEFT_TEST_RUNNER_PANE_CHILD"
	if os.Getenv(childEnv) == "1" {
		bash, err := exec.LookPath("bash")
		if err != nil {
			t.Fatal(err)
		}
		// exec resets caught signals to default. signal.Reset would restore
		// the detached runner's inherited SIG_IGN instead.
		signal.Notify(make(chan os.Signal, 1), syscall.SIGHUP)
		t.Fatalf("exec pane fixture: %v", syscall.Exec(bash, []string{bash, "-c", "trap 'exit 0' HUP; printf 'ready\\n'; while :; do sleep 0.01; done"}, os.Environ()))
	}
	logPath := filepath.Join(t.TempDir(), "job.log")
	pane := exec.Command(os.Args[0], "-test.run=^TestRunnerPaneHangupDoesNotSignalJobProcessGroup$")
	pane.Env = append(os.Environ(), childEnv+"=1")
	stdout, err := pane.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	pane.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := pane.Start(); err != nil {
		t.Fatal(err)
	}
	ready := make(chan string, 1)
	go func() {
		line, err := bufio.NewReader(stdout).ReadString('\n')
		if err != nil {
			ready <- err.Error()
			return
		}
		ready <- line
	}()
	panePID := pane.Process.Pid
	job, err := startProcess("sleep 30", "", nil, logPath, "")
	if err != nil {
		_ = pane.Process.Kill()
		_ = pane.Wait()
		t.Fatal(err)
	}
	jobWaited := false
	t.Cleanup(func() {
		if !jobWaited {
			KillProcessGroup(job.PGID)
			_ = job.Wait()
		}
		if pane.ProcessState == nil {
			_ = pane.Process.Kill()
			_ = pane.Wait()
		}
	})
	if job.PGID == panePID {
		t.Fatalf("job wrapper shares pane process group %d", panePID)
	}
	if got, err := syscall.Getpgid(job.PID); err != nil || got != job.PGID || got == panePID {
		t.Fatalf("job pgid=%d err=%v; want independent group %d, distinct from pane %d", got, err, job.PID, panePID)
	}
	select {
	case line := <-ready:
		if line != "ready\n" {
			t.Fatalf("pane readiness: %q", line)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("pane did not install its HUP trap")
	}
	if err := syscall.Kill(-panePID, syscall.SIGHUP); err != nil {
		t.Fatal(err)
	}
	paneDone := make(chan error, 1)
	go func() { paneDone <- pane.Wait() }()
	select {
	case <-paneDone:
	case <-time.After(time.Second):
		t.Fatal("pane process group did not exit after SIGHUP")
	}
	if !CheckProcessGroupAlive(job.PGID) {
		t.Fatal("pane-group SIGHUP also stopped the independent job wrapper")
	}
	KillProcessGroup(job.PGID)
	_ = job.Wait()
	jobWaited = true
}

func TestStartProcessWithLimitsPreservesProcessGroupAndExitCode(t *testing.T) {
	dir := t.TempDir()
	argsFile := filepath.Join(dir, "args")
	wrapper := filepath.Join(dir, "with-limits")
	script := "#!/bin/sh\nprintf '%s\\n' \"$@\" > \"" + argsFile + "\"\n[ \"$1\" = --foreground ] || exit 91\nshift\n[ \"$1\" = --quiet ] || exit 92\nshift\n[ \"$1\" = -- ] || exit 93\nshift\nexec \"$@\"\n"
	if err := os.WriteFile(wrapper, []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	proc, err := startProcessWithLimits("exit 37", dir, nil, filepath.Join(dir, "job.log"), wrapper)
	if err != nil {
		t.Fatalf("startProcessWithLimits: %v", err)
	}
	if proc.PID != proc.PGID {
		t.Fatalf("PID=%d, PGID=%d; want process-group leader", proc.PID, proc.PGID)
	}
	err = proc.Wait()
	var exitErr *exec.ExitError
	if !errors.As(err, &exitErr) || exitErr.ExitCode() != 37 {
		t.Fatalf("Wait() = %v, want exit code 37", err)
	}
	args, err := os.ReadFile(argsFile)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(args), "--background") || strings.Contains(string(args), "--no-background") {
		t.Fatalf("wrapper overrode host priority policy: %s", args)
	}
	if !strings.Contains(string(args), "--foreground\n--quiet\n--\nbash\n-c\nexit 37\n") {
		t.Fatalf("unexpected wrapper arguments: %q", args)
	}
}

func TestMergeEnvVars_ExpandsLeadingTildeValues(t *testing.T) {
	base := []string{"HOME=/home/tester"}
	overlay := []string{
		"WEFT_ARTIFACT_MANIFEST=~/.cache/weft/artifacts/12.json",
		"KEEP_LITERAL=~artifact",
		"HOME=/srv/runner",
		"RJ_ARTIFACT_MANIFEST=~/artifacts/12.json",
	}

	result := mergeEnvVars(base, overlay)

	assertEnvVar(t, result, "HOME", "/srv/runner")
	assertEnvVar(t, result, "WEFT_ARTIFACT_MANIFEST", "/srv/runner/.cache/weft/artifacts/12.json")
	assertEnvVar(t, result, "RJ_ARTIFACT_MANIFEST", "/srv/runner/artifacts/12.json")
	assertEnvVar(t, result, "KEEP_LITERAL", "~artifact")
}

// TestKillProcessGroupWithGrace_AllowsSigtermHandlerToRun locks in the
// graceful-escalation contract that user-initiated kills (e.g. the cloud
// agent's kill poller) rely on: the SIGTERM lands immediately, but SIGKILL is
// deferred for the grace window, so a process that traps SIGTERM gets to
// flush state (and the bash exit-capture trap gets to record the exit)
// before being force-killed.
func TestKillProcessGroupWithGrace_AllowsSigtermHandlerToRun(t *testing.T) {
	dir := t.TempDir()
	ready := filepath.Join(dir, "ready")
	marker := filepath.Join(dir, "flushed")
	logFile := filepath.Join(dir, "out.log")

	cmd := "trap 'echo done > " + marker + "; exit 143' TERM; " +
		"echo ready > " + ready + "; sleep 30 & wait"
	proc, err := StartProcess(cmd, dir, nil, logFile)
	if err != nil {
		t.Fatalf("StartProcess: %v", err)
	}

	// Wait for the trap to be installed before signaling.
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, statErr := os.Stat(ready); statErr == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("process never wrote readiness marker")
		}
		time.Sleep(10 * time.Millisecond)
	}

	paths := NewJobPaths(dir, 990)
	KillProcessGroupWithGrace(proc.PGID, 5*time.Second, paths, "test-reason")

	waited := make(chan error, 1)
	go func() { waited <- proc.Wait() }()
	select {
	case <-waited:
	case <-time.After(4 * time.Second):
		t.Fatal("process did not exit from its SIGTERM trap within the grace window")
	}

	if _, statErr := os.Stat(marker); statErr != nil {
		t.Fatalf("SIGTERM handler never ran (no flush marker): %v", statErr)
	}
	if got := ReadKillReasonFile(paths.KillReason); got != "test-reason" {
		t.Fatalf("kill reason = %q, want %q", got, "test-reason")
	}
}

// wb308: the default scratch must be short enough for AF_UNIX sockets,
// private, unique per execution, and released; an explicit TMPDIR must be
// honored untouched.

func TestEnsureWritableTMPDIR_RespectsExplicitTMPDIR(t *testing.T) {
	owned := filepath.Join(t.TempDir(), "user-owned")
	if err := os.MkdirAll(owned, 0o755); err != nil {
		t.Fatal(err)
	}
	env := []string{"A=1", "TMPDIR=" + owned, "B=2"}

	got, release, err := ensureWritableTMPDIR(env, 55390)
	if err != nil {
		t.Fatalf("ensureWritableTMPDIR: %v", err)
	}
	if !slices.Equal(got, env) {
		t.Errorf("env changed for an explicit TMPDIR: %v", got)
	}
	release() // must be a no-op for a user-owned directory
	info, err := os.Stat(owned)
	if err != nil {
		t.Fatalf("user-owned TMPDIR removed by release: %v", err)
	}
	if got := info.Mode().Perm(); got != 0o755 {
		t.Errorf("user-owned TMPDIR mode = %o, want untouched 755", got)
	}
}

func TestEnsureWritableTMPDIR_CreatesShortPrivateUniqueScratch(t *testing.T) {
	t.Setenv("TMPDIR", "")

	first, releaseFirst, err := ensureWritableTMPDIR(nil, 55390)
	if err != nil {
		t.Fatalf("first ensureWritableTMPDIR: %v", err)
	}
	firstDir := envValue(first, "TMPDIR")
	if firstDir == "" {
		t.Fatal("no TMPDIR appended")
	}
	info, err := os.Stat(firstDir)
	if err != nil {
		t.Fatalf("scratch not created: %v", err)
	}
	if !info.IsDir() {
		t.Errorf("scratch %s is not a directory", firstDir)
	}
	if got := info.Mode().Perm(); got != 0o700 {
		t.Errorf("scratch mode = %o, want owner-only 700", got)
	}

	// Repeated executions of the same logical job get fresh scratch, never a
	// job-ID-only reuse.
	second, releaseSecond, err := ensureWritableTMPDIR(nil, 55390)
	if err != nil {
		t.Fatalf("second ensureWritableTMPDIR: %v", err)
	}
	secondDir := envValue(second, "TMPDIR")
	if secondDir == "" || secondDir == firstDir {
		t.Fatalf("second execution reused scratch %q", secondDir)
	}

	releaseFirst()
	releaseSecond()
	for _, dir := range []string{firstDir, secondDir} {
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Errorf("scratch %q survived release: %v", dir, err)
		}
	}
	// Releasing is idempotent.
	releaseFirst()
}

func TestEnsureWritableTMPDIR_KeepsDefaultShortUnderLongTempRoot(t *testing.T) {
	longBase := filepath.Join(t.TempDir(), strings.Repeat("nested-attempt-segment/", 8))
	if err := os.MkdirAll(longBase, 0o755); err != nil {
		t.Fatal(err)
	}
	if len(longBase) <= maxJobScratchBaseLen {
		t.Fatalf("test setup: base %q (%d bytes) does not exercise the length guard (%d)",
			longBase, len(longBase), maxJobScratchBaseLen)
	}
	t.Setenv("TMPDIR", longBase)

	// A maximal job ID must not change the outcome.
	env, release, err := ensureWritableTMPDIR(nil, math.MaxInt64)
	if err != nil {
		t.Fatalf("ensureWritableTMPDIR: %v", err)
	}
	defer release()
	tmpdir := envValue(env, "TMPDIR")
	if strings.HasPrefix(tmpdir, longBase) {
		t.Fatalf("default scratch %q inherited the long temp root; sockets beneath it would overflow the AF_UNIX limit", tmpdir)
	}
	if len(tmpdir)+1+36 > unixSocketPathLimit {
		t.Errorf("default TMPDIR %q (%d bytes) leaves no room for a UUID socket within %d bytes",
			tmpdir, len(tmpdir), unixSocketPathLimit)
	}
	if _, err := os.Stat(tmpdir); err != nil {
		t.Fatalf("scratch not created: %v", err)
	}
}
