package ssh

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// newLocalSession creates a session using local bash (no SSH needed).
func newLocalSession() (*Session, error) {
	cmd := exec.Command("bash", "-s")
	stdinPipe, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdoutPipe, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderrPipe, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}
	if err := cmd.Start(); err != nil {
		return nil, err
	}
	return &Session{
		host:   "local",
		cmd:    cmd,
		stdin:  stdinPipe,
		stdout: bufio.NewReader(stdoutPipe),
		stderr: bufio.NewReader(stderrPipe),
		alive:  true,
	}, nil
}

func TestSessionExecuteSimple(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}
	defer sess.close()

	stdout, stderr, err := sess.execute("echo hello", 5*time.Second)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if got := strings.TrimSpace(stdout); got != "hello" {
		t.Errorf("stdout = %q, want %q", got, "hello")
	}
	if stderr != "" {
		t.Errorf("stderr = %q, want empty", stderr)
	}
}

func TestSessionExecuteShellBoundaries(t *testing.T) {
	cases := []struct {
		name    string
		command string
		want    string
	}{
		{"heredoc", "cat <<'CACHE_EOF'\nexact cached file\nCACHE_EOF", "exact cached file\n"},
		{"trailing comment", "printf 'exact cached file\\n' # cache probe", "exact cached file\n"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			sess, err := newLocalSession()
			if err != nil {
				t.Fatal(err)
			}
			defer sess.close()
			stdout, stderr, err := sess.execute(tc.command, 5*time.Second)
			if err != nil || stdout != tc.want || stderr != "" {
				t.Fatalf("shell command output=%q stderr=%q error=%v, want %q", stdout, stderr, err, tc.want)
			}
			stdout, stderr, err = sess.execute("printf 'next command\\n'", 5*time.Second)
			if err != nil || stdout != "next command\n" || stderr != "" {
				t.Fatalf("reused shell output=%q stderr=%q error=%v", stdout, stderr, err)
			}
		})
	}
}

func TestSessionExecuteExitCode(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}
	defer sess.close()

	_, _, err = sess.execute("exit 42", 5*time.Second)
	var exitErr *commandError
	if !errors.As(err, &exitErr) || exitErr.exitCode != 42 {
		t.Fatalf("exit error = %v, want commandError with exit code 42", err)
	}
}

func TestSessionExecuteStderr(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}
	defer sess.close()

	stdout, stderr, err := sess.execute("echo out; echo err >&2", 5*time.Second)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if got := strings.TrimSpace(stdout); got != "out" {
		t.Errorf("stdout = %q, want %q", got, "out")
	}
	if got := strings.TrimSpace(stderr); got != "err" {
		t.Errorf("stderr = %q, want %q", got, "err")
	}
}

// Output without a trailing newline (printf '%s' "$HOME") shares a line with
// the wrapper's markers. The exact bytes must come back, the exit status must
// survive, and the session must stay usable for the next command.
func TestSessionExecuteUnterminatedOutput(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}
	defer sess.close()

	stdout, stderr, err := sess.execute(`printf '%s' /Users/agent; printf '%s' oops >&2`, 5*time.Second)
	if err != nil || stdout != "/Users/agent" || stderr != "oops" {
		t.Fatalf("stdout=%q stderr=%q err=%v, want exact unterminated output", stdout, stderr, err)
	}
	_, _, err = sess.execute(`printf '%s' partial; exit 7`, 5*time.Second)
	var exitErr *commandError
	if !errors.As(err, &exitErr) || exitErr.exitCode != 7 {
		t.Fatalf("exit error = %v, want exit code 7 after unterminated output", err)
	}
	stdout, _, err = sess.execute("echo next", 5*time.Second)
	if err != nil || stdout != "next\n" {
		t.Fatalf("next command stdout=%q err=%v", stdout, err)
	}
}

func TestSessionMultipleCommands(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}
	defer sess.close()

	for i := range 5 {
		stdout, _, err := sess.execute(fmt.Sprintf("echo %d", i), 5*time.Second)
		if err != nil {
			t.Fatalf("execute #%d: %v", i, err)
		}
		if got := strings.TrimSpace(stdout); got != fmt.Sprintf("%d", i) {
			t.Errorf("execute #%d: stdout = %q, want %q", i, got, fmt.Sprintf("%d", i))
		}
	}
}

func TestSessionPing(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}
	defer sess.close()

	if !sess.ping() {
		t.Error("ping should succeed on live session")
	}
}

func TestSessionPingDeadSession(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}

	// Kill the process
	sess.cmd.Process.Kill()
	sess.cmd.Wait()
	// Give pipes a moment to close
	time.Sleep(50 * time.Millisecond)
	sess.alive = true // force ping to try

	if sess.ping() {
		t.Error("ping should fail on dead session")
	}
}

func TestSessionClose(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}

	sess.close()
	if sess.alive {
		t.Error("session should not be alive after close")
	}
}

func TestSessionExecuteTimeout(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}

	_, _, err = sess.execute("sleep 60", 200*time.Millisecond)
	if err == nil {
		t.Fatal("expected timeout error")
	}
	if !errors.Is(err, ErrCommandTimeout) {
		t.Errorf("error = %q, want ErrCommandTimeout", err)
	}
}

func TestKillAndWaitReapsProcess(t *testing.T) {
	cmd := exec.Command("bash", "-c", "sleep 30")
	if err := cmd.Start(); err != nil {
		t.Fatalf("start: %v", err)
	}

	killAndWait(cmd)

	if cmd.ProcessState == nil {
		t.Fatal("expected process state after killAndWait")
	}
}

func TestSessionExecuteMultilineOutput(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}
	defer sess.close()

	stdout, _, err := sess.execute("echo -e 'line1\\nline2\\nline3'", 5*time.Second)
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	if len(lines) != 3 {
		t.Errorf("got %d lines, want 3: %v", len(lines), lines)
	}
}

func TestSessionPoolNew(t *testing.T) {
	pool := NewSessionPool(2, 8)
	defer pool.Close()

	if pool.size != 2 {
		t.Errorf("pool size = %d, want 2", pool.size)
	}
}

func TestHostPoolNewSessionHonorsShortDeadline(t *testing.T) {
	// Model a silent transport without loading ambient shell startup files.
	cleanup := SetExecCommand(func(_ string, _ ...string) *exec.Cmd {
		return exec.Command("sleep", "10")
	})
	t.Cleanup(cleanup)

	hp := &hostPool{host: "slow-host"}
	started := time.Now()
	_, err := hp.newSessionWithDeadline(time.Now().Add(80 * time.Millisecond))
	elapsed := time.Since(started)

	if err == nil {
		t.Fatal("expected timeout error")
	}
	if elapsed >= time.Second {
		t.Fatalf("newSessionWithDeadline took %s, want short deadline", elapsed)
	}
}

// Verify WriteString to a closed stdin returns error
func TestSessionWriteAfterClose(t *testing.T) {
	sess, err := newLocalSession()
	if err != nil {
		t.Fatalf("newLocalSession: %v", err)
	}
	sess.close()

	_, writeErr := io.WriteString(sess.stdin, "echo test\n")
	if writeErr == nil {
		t.Error("expected error writing to closed session")
	}
}

func TestReadyTimeoutForConnectUsesFloor(t *testing.T) {
	if got := readyTimeoutForConnect(10); got != 45*time.Second {
		t.Fatalf("readyTimeoutForConnect(10) = %s, want 45s", got)
	}
}

func TestReadyTimeoutForConnectHonorsLongConnectTimeout(t *testing.T) {
	if got := readyTimeoutForConnect(60); got != 65*time.Second {
		t.Fatalf("readyTimeoutForConnect(60) = %s, want 65s", got)
	}
}
