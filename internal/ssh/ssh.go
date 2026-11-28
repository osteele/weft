package ssh

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/osteele/weft/internal/retry"
	"github.com/osteele/weft/internal/sshaudit"
)

var (
	// debugSSH enables verbose logging of SSH commands and timing
	debugSSH = os.Getenv("WEFT_DEBUG_SSH") != ""

	// sshCallCount tracks total SSH calls for debugging
	sshCallCount atomic.Int64
)

// sshCommand creates an exec.Cmd for SSH to the given host.
// Used by RunInteractive, RunStreaming, and RunWithContext which need
// direct process control. Pool-based callers use Execute instead.
func sshCommand(host string, remoteCmd string, extraArgs ...string) *exec.Cmd {
	args := append([]string{}, extraArgs...)
	args = append(args, identityArgs(host)...)
	args = append(args, hostTarget(host), remoteCmd)
	return exec.Command("ssh", args...)
}

// Command returns an *exec.Cmd for an interactive or streaming SSH call to
// host, with the per-host user override and identity flags applied (the same
// hosts.<name>.ssh_user / ssh_identity_file resolution used by the pool).
// Use this instead of exec.Command("ssh", host, ...) for callers that need
// direct process control (setting Stdout/Stderr, killing on completion) and
// therefore can't go through RunStreaming; the bare host name bypasses the
// override and lets ssh fall back to ~/.ssh/config.
func Command(host string, remoteCmd string, extraArgs ...string) *exec.Cmd {
	args := BatchModeArgs(time.Duration(defaultConnTimeout) * time.Second)
	args = append(args, extraArgs...)
	sshaudit.Log(sshaudit.KindCommand, hostTarget(host), time.Duration(defaultConnTimeout)*time.Second)
	return sshCommand(host, remoteCmd, args...)
}

// scpCommand creates an exec.Cmd for SCP. Identity flags are injected
// up-front so per-host weft auth applies; per-call -q comes after.
// scp targets are file paths (host:path), constructed by callers, so
// hostTarget is not applied here — callers wanting user@host:path
// must build that themselves (see pool's session-bound code).
func scpCommand(host string, args ...string) *exec.Cmd {
	fullArgs := []string{"-q"}
	fullArgs = append(fullArgs, BatchModeArgs(time.Duration(defaultConnTimeout)*time.Second)...)
	fullArgs = append(fullArgs, identityArgs(host)...)
	fullArgs = append(fullArgs, args...)
	return exec.Command("scp", fullArgs...)
}

// RunnerFunc is the type for SSH command execution functions.
// It takes host and command, returns stdout, stderr, and error.
type RunnerFunc func(host, command string) (string, string, error)

// runnerWithTimeout is called by RunWithTimeout when not mocked.
// When mocked, the timeout is handled by the mock itself.
var runnerWithTimeout func(host, command string, timeout time.Duration) (string, string, error)

// runner is the function used for SSH command execution.
// Tests can replace this with SetRunner to avoid process spawning.
var runner RunnerFunc = defaultRunner

// SetRunner allows tests to replace the SSH runner function.
// This is the preferred way to mock SSH in tests - no process spawning overhead.
// Returns a cleanup function that restores the original.
func SetRunner(fn RunnerFunc) func() {
	original := runner
	origTimeout := runnerWithTimeout
	runner = fn
	// Also set the timeout version to use the same mock (timeout is ignored in mock)
	runnerWithTimeout = func(host, command string, _ time.Duration) (string, string, error) {
		return fn(host, command)
	}
	return func() {
		runner = original
		runnerWithTimeout = origTimeout
	}
}

// defaultRunner executes SSH commands using the session pool.
func defaultRunner(host, command string) (string, string, error) {
	return getDefaultPool().Execute(host, command, 30*time.Second)
}

// execCommand is the function used to create exec.Cmd objects.
// Deprecated: Use SetRunner instead for simpler mocking.
var execCommand = exec.Command

// SetExecCommand allows tests to replace the exec.Command function.
// Deprecated: Use SetRunner instead - it's simpler and doesn't spawn processes.
// Returns a cleanup function that restores the original.
func SetExecCommand(fn func(name string, arg ...string) *exec.Cmd) func() {
	original := execCommand
	execCommand = fn
	return func() { execCommand = original }
}

const (
	// MaxRetries is the number of connection retry attempts
	MaxRetries = 5
	// RetryDelay is the delay between retries
	RetryDelay = 30 * time.Second
	// remoteLogDir is where wrapper metadata is stored on the host
	remoteLogDir = "~/.cache/weft/logs"
)

// connectionErrorPattern matches SSH connection errors that should trigger retry
var connectionErrorPattern = regexp.MustCompile(`(?i)(connection timed out|connection to \S+ timed out|operation timed out|no route to host|host is unreachable|connection refused|connection closed|network is unreachable|could not resolve hostname|name or service not known|is offline|ssh connection to \S+ failed: EOF|read stdout: EOF|read stderr: EOF|write command: broken pipe)`)

// IsConnectionError checks if the error output indicates a connection failure
func IsConnectionError(output string) bool {
	return connectionErrorPattern.MatchString(output)
}

// FriendlyError returns a user-friendly error message for SSH failures
// It hides implementation details like "create log dir" and shows clearer messages
func FriendlyError(host, stderr string, err error) string {
	combined := stderr
	if err != nil {
		combined += " " + err.Error()
	}

	// Check for connection errors
	if IsConnectionError(combined) {
		return fmt.Sprintf("SSH connection to %s failed", host)
	}

	// Check for exit status 255 which typically means SSH connection failed
	if strings.Contains(combined, "exit status 255") {
		return fmt.Sprintf("SSH connection to %s failed", host)
	}

	// Check for permission denied
	if strings.Contains(strings.ToLower(combined), "permission denied") {
		return fmt.Sprintf("SSH permission denied on %s", host)
	}

	// Check for host key verification
	if strings.Contains(strings.ToLower(combined), "host key verification") {
		return fmt.Sprintf("SSH host key verification failed for %s", host)
	}

	// Default: return a generic SSH error with host
	if stderr != "" {
		return fmt.Sprintf("SSH error on %s: %s", host, strings.TrimSpace(stderr))
	}
	if err != nil {
		return fmt.Sprintf("SSH error on %s: %s", host, err.Error())
	}
	return fmt.Sprintf("SSH error on %s", host)
}

// EscapeForSingleQuotes escapes a string for embedding in single quotes
// by replacing ' with '\” (end quote, escaped quote, start quote)
func EscapeForSingleQuotes(s string) string {
	return strings.ReplaceAll(s, "'", `'\''`)
}

// Run executes an SSH command and returns stdout, stderr, and error
func Run(host string, command string) (string, string, error) {
	sshaudit.Log(sshaudit.KindCommand, hostTarget(host), 0)
	return runner(host, command)
}

// RunWithStdin executes an SSH command with data piped to stdin.
// Returns stdout, stderr, and error.
func RunWithStdin(host, command, stdin string) (string, string, error) {
	sshaudit.Log(sshaudit.KindCommand, hostTarget(host), time.Duration(defaultConnTimeout)*time.Second)
	cmd := sshCommand(host, command, BatchModeArgs(time.Duration(defaultConnTimeout)*time.Second)...)
	cmd.Stdin = strings.NewReader(stdin)
	var stdoutBuf, stderrBuf bytes.Buffer
	cmd.Stdout = &stdoutBuf
	cmd.Stderr = &stderrBuf
	err := cmd.Run()
	return stdoutBuf.String(), stderrBuf.String(), err
}

// RunWithContext executes an SSH command with context cancellation support.
// When the context is cancelled, the command returns context.Canceled.
func RunWithContext(ctx context.Context, host string, command string) (string, string, error) {
	// Derive a timeout from the context deadline so the pool call
	// doesn't outlive the context.
	timeout := 30 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
		if timeout <= 0 {
			return "", "", context.DeadlineExceeded
		}
	}
	sshaudit.Log(sshaudit.KindCommand, hostTarget(host), timeout)

	if runnerWithTimeout != nil {
		stdout, stderr, err := runnerWithTimeout(host, command, timeout)
		if ctx.Err() != nil {
			return stdout, stderr, ctx.Err()
		}
		return stdout, stderr, err
	}

	type result struct {
		stdout, stderr string
		err            error
	}
	ch := make(chan result, 1)
	go func() {
		stdout, stderr, err := getDefaultPool().Execute(host, command, timeout)
		ch <- result{stdout, stderr, err}
	}()
	select {
	case r := <-ch:
		if ctx.Err() != nil {
			return r.stdout, r.stderr, ctx.Err()
		}
		return r.stdout, r.stderr, r.err
	case <-ctx.Done():
		// The goroutine will finish when its timeout expires (bounded).
		return "", "", ctx.Err()
	}
}

// TryRunWithTimeout is like RunWithTimeout but returns ErrPoolBusy immediately
// if all pool slots for the host are occupied. Use for periodic/best-effort fetches.
func TryRunWithTimeout(host string, command string, timeout time.Duration) (string, string, error) {
	sshaudit.Log(sshaudit.KindCommand, hostTarget(host), timeout)
	if runnerWithTimeout != nil {
		return runnerWithTimeout(host, command, timeout)
	}
	return getDefaultPool().TryExecute(host, command, timeout)
}

// TryRunWithContext is like RunWithContext but returns ErrPoolBusy immediately
// if all pool slots for the host are occupied.
func TryRunWithContext(ctx context.Context, host string, command string) (string, string, error) {
	timeout := 30 * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
		if timeout <= 0 {
			return "", "", context.DeadlineExceeded
		}
	}
	sshaudit.Log(sshaudit.KindCommand, hostTarget(host), timeout)

	if runnerWithTimeout != nil {
		stdout, stderr, err := runnerWithTimeout(host, command, timeout)
		if ctx.Err() != nil {
			return stdout, stderr, ctx.Err()
		}
		return stdout, stderr, err
	}

	type result struct {
		stdout, stderr string
		err            error
	}
	ch := make(chan result, 1)
	go func() {
		stdout, stderr, err := getDefaultPool().TryExecute(host, command, timeout)
		ch <- result{stdout, stderr, err}
	}()
	select {
	case r := <-ch:
		if ctx.Err() != nil {
			return r.stdout, r.stderr, ctx.Err()
		}
		return r.stdout, r.stderr, r.err
	case <-ctx.Done():
		return "", "", ctx.Err()
	}
}

// RunWithTimeout executes an SSH command with a timeout and connection options
// to prevent hanging on unreachable hosts or password prompts
func RunWithTimeout(host string, command string, timeout time.Duration) (string, string, error) {
	sshaudit.Log(sshaudit.KindCommand, hostTarget(host), timeout)
	// If a mock is set via SetRunner, use it (timeout is handled by the mock wrapper)
	if runnerWithTimeout != nil {
		return runnerWithTimeout(host, command, timeout)
	}
	return defaultRunWithTimeout(host, command, timeout)
}

// defaultRunWithTimeout is the real implementation with timeout handling via the pool.
func defaultRunWithTimeout(host string, command string, timeout time.Duration) (string, string, error) {
	callNum := sshCallCount.Add(1)
	start := time.Now()

	cmdPreview := command
	if len(cmdPreview) > 80 {
		cmdPreview = cmdPreview[:80] + "..."
	}

	if debugSSH {
		slog.Debug("SSH command start", "component", "ssh", "call_num", callNum, "host", host, "timeout", timeout, "cmd", cmdPreview)
	}

	stdout, stderr, err := getDefaultPool().Execute(host, command, timeout)

	if debugSSH {
		elapsed := time.Since(start)
		outPreview := stdout
		if len(outPreview) > 50 {
			outPreview = outPreview[:50] + "..."
		}
		outPreview = strings.ReplaceAll(outPreview, "\n", "\\n")
		if err != nil {
			slog.Debug("SSH command done", "component", "ssh", "call_num", callNum, "elapsed", elapsed, "error", err, "out", outPreview)
		} else {
			slog.Debug("SSH command done", "component", "ssh", "call_num", callNum, "elapsed", elapsed, "out", outPreview)
		}
	}

	return stdout, stderr, err
}

// RunWithRetry executes an SSH command with retry logic for connection failures
func RunWithRetry(host string, command string) (string, string, error) {
	return RunWithRetryVerbose(host, command, true)
}

// RunWithRetryQuiet executes an SSH command with retry logic but no stderr output
func RunWithRetryQuiet(host string, command string) (string, string, error) {
	return RunWithRetryVerbose(host, command, false)
}

// RunWithRetryVerbose executes an SSH command with retry logic for connection failures
func RunWithRetryVerbose(host string, command string, verbose bool) (string, string, error) {
	var stdout, stderr string
	err := connectionRetry(func() error {
		var e error
		stdout, stderr, e = Run(host, command)
		return e
	}, func() string { return stdout + stderr }, "Connection", verbose)
	return stdout, stderr, err
}

// RunInteractive runs an SSH command that may require terminal interaction
func RunInteractive(host string, command string) error {
	sshaudit.Log(sshaudit.KindInteractive, hostTarget(host), 0)
	cmd := sshCommand(host, command, "-t")
	cmd.Stdin = os.Stdin
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

// RunStreaming runs an SSH command and streams output to the provided writers
func RunStreaming(host string, command string, stdout, stderr io.Writer) error {
	sshaudit.Log(sshaudit.KindStreaming, hostTarget(host), time.Duration(defaultConnTimeout)*time.Second)
	cmd := sshCommand(host, command, BatchModeArgs(time.Duration(defaultConnTimeout)*time.Second)...)
	cmd.Stdout = stdout
	cmd.Stderr = stderr
	return cmd.Run()
}

// StreamWithContext runs command on host and streams its stdout to stdout
// without buffering it. The ssh process is killed when ctx ends, so the call
// is bounded by the caller's context. A runner installed with SetRunner is
// honored (its stdout is written to stdout), so tests spawn no process.
func StreamWithContext(ctx context.Context, host, command string, stdout io.Writer) error {
	timeout := time.Duration(defaultConnTimeout) * time.Second
	if deadline, ok := ctx.Deadline(); ok {
		timeout = time.Until(deadline)
		if timeout <= 0 {
			return context.DeadlineExceeded
		}
	}
	sshaudit.Log(sshaudit.KindStreaming, hostTarget(host), timeout)
	if runnerWithTimeout != nil {
		out, stderr, err := runnerWithTimeout(host, command, timeout)
		if err != nil {
			return fmt.Errorf("%w: %s", err, FriendlyError(host, stderr, err))
		}
		if _, err := io.WriteString(stdout, out); err != nil {
			return err
		}
		return ctx.Err()
	}
	cmd := sshCommand(host, command, BatchModeArgs(time.Duration(defaultConnTimeout)*time.Second)...)
	var stderr cappedBuffer
	cmd.Stdout = stdout
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("%w: %s", err, FriendlyError(host, stderr.String(), err))
		}
		return nil
	case <-ctx.Done():
		_ = cmd.Process.Kill()
		<-done
		return ctx.Err()
	}
}

// cappedBuffer keeps the first few KiB of diagnostic output.
type cappedBuffer struct{ bytes.Buffer }

func (c *cappedBuffer) Write(p []byte) (int, error) {
	if room := 4096 - c.Len(); room > 0 {
		c.Buffer.Write(p[:min(room, len(p))])
	}
	return len(p), nil
}

// CopyTo copies a local file to a remote host using scp (single attempt, no retries).
func CopyTo(localPath, host, remotePath string) error {
	sshaudit.Log(sshaudit.KindSCP, hostTarget(host), time.Duration(defaultConnTimeout)*time.Second)
	cmd := scpCommand(host, localPath, scpTarget(host, remotePath))
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("scp: %s: %w", strings.TrimSpace(stderr.String()), err)
	}
	return nil
}

// CopyToWithRetryVerbose copies a local file to a remote host with retry logic
func CopyToWithRetryVerbose(localPath, host, remotePath string, verbose bool) error {
	var lastStderr string
	return connectionRetry(func() error {
		sshaudit.Log(sshaudit.KindSCP, hostTarget(host), time.Duration(defaultConnTimeout)*time.Second)
		cmd := scpCommand(host, localPath, scpTarget(host, remotePath))
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		err := cmd.Run()
		lastStderr = stderr.String()
		return err
	}, func() string { return lastStderr }, "SCP", verbose)
}

// CopyFrom copies a remote file to a local path using scp.
func CopyFrom(remotePath, host, localPath string) error {
	return CopyFromWithRetryVerbose(remotePath, host, localPath, true)
}

// CopyFromWithRetry copies a remote file to a local path with retry logic.
func CopyFromWithRetry(remotePath, host, localPath string) error {
	return CopyFromWithRetryVerbose(remotePath, host, localPath, true)
}

// CopyFromWithRetryVerbose copies a remote file to a local path with retry logic.
func CopyFromWithRetryVerbose(remotePath, host, localPath string, verbose bool) error {
	var lastStderr string
	return connectionRetry(func() error {
		sshaudit.Log(sshaudit.KindSCP, hostTarget(host), time.Duration(defaultConnTimeout)*time.Second)
		cmd := scpCommand(host, scpTarget(host, remotePath), localPath)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		err := cmd.Run()
		lastStderr = stderr.String()
		return err
	}, func() string { return lastStderr }, "SCP", verbose)
}

func scpTarget(host, remotePath string) string {
	return fmt.Sprintf("%s:%s", hostTarget(host), remotePath)
}

// connectionRetry runs op with retry logic, retrying only on SSH connection errors.
// getOutput returns the combined output to check for connection errors.
// label is used in log messages (e.g. "Connection", "SCP").
func connectionRetry(op func() error, getOutput func() string, label string, verbose bool) error {
	err := retry.Do(context.Background(), retry.FixedAttempts(MaxRetries, RetryDelay), op,
		retry.WithRetryIf(func(err error) bool {
			return IsConnectionError(getOutput())
		}),
		retry.WithOnRetry(func(attempt int, err error, delay time.Duration) {
			if verbose {
				fmt.Fprintf(os.Stderr, "%s failed (attempt %d/%d): %s\n", label, attempt, MaxRetries, strings.TrimSpace(getOutput()))
				fmt.Fprintf(os.Stderr, "Retrying in %v...\n", delay)
			}
		}),
	)
	if err != nil && IsConnectionError(getOutput()) {
		return fmt.Errorf("%s failed after %d attempts: %s: %w", strings.ToLower(label), MaxRetries, strings.TrimSpace(getOutput()), err)
	}
	if err != nil {
		if output := strings.TrimSpace(getOutput()); output != "" {
			return fmt.Errorf("%s failed: %s: %w", strings.ToLower(label), output, err)
		}
	}
	return err
}

// TmuxSessionExists checks if a tmux session exists on the remote host (with retry)
func TmuxSessionExists(host, sessionName string) (bool, error) {
	stdout, _, err := RunWithRetryQuiet(host, TmuxCommand(fmt.Sprintf("has-session -t '%s' 2>&1 && echo YES || echo NO", sessionName)))
	if err != nil {
		// The remote command always exits 0 (the || echo NO arm), so a
		// non-nil error is an SSH transport failure, never a session
		// answer. Report it: swallowing it renders a probe failure as
		// "no session" (wb164).
		return false, err
	}
	// Check last line for YES/NO
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	lastLine := ""
	if len(lines) > 0 {
		lastLine = strings.TrimSpace(lines[len(lines)-1])
	}
	return lastLine == "YES", nil
}

func quickCommandTimeout(timeout time.Duration) time.Duration {
	if timeout <= 0 {
		return 5 * time.Second
	}
	return timeout
}

// TmuxSessionExistsQuick checks if a tmux session exists without retrying (for sync)
func TmuxSessionExistsQuick(host, sessionName string) (bool, error) {
	return TmuxSessionExistsQuickTimeout(host, sessionName, 0)
}

// TmuxSessionExistsQuickTimeout checks if a tmux session exists with a timeout.
func TmuxSessionExistsQuickTimeout(host, sessionName string, timeout time.Duration) (bool, error) {
	timeout = quickCommandTimeout(timeout)
	stdout, stderr, err := RunWithTimeout(host, TmuxCommand(fmt.Sprintf("has-session -t '%s' 2>&1 && echo YES || echo NO", sessionName)), timeout)
	if err != nil {
		// Check if it's a connection error
		if IsConnectionError(stdout + stderr) {
			return false, fmt.Errorf("connection error: %s", strings.TrimSpace(stdout+stderr))
		}
		// Any SSH error means we couldn't determine status - return error
		return false, err
	}
	// Check last line for YES/NO
	lines := strings.Split(strings.TrimSpace(stdout), "\n")
	lastLine := ""
	if len(lines) > 0 {
		lastLine = strings.TrimSpace(lines[len(lines)-1])
	}
	return lastLine == "YES", nil
}

// ReadRemoteFileQuick reads a file from a remote host without retrying (for sync)
// Note: path is not quoted to allow tilde expansion
func ReadRemoteFileQuick(host, path string) (string, error) {
	return ReadRemoteFileQuickTimeout(host, path, 0)
}

// ReadRemoteFileQuickTimeout reads a file with timeout handling.
func ReadRemoteFileQuickTimeout(host, path string, timeout time.Duration) (string, error) {
	timeout = quickCommandTimeout(timeout)
	stdout, stderr, err := RunWithTimeout(host, fmt.Sprintf("cat %s 2>/dev/null || true", path), timeout)
	if err != nil {
		if IsConnectionError(stdout + stderr) {
			return "", fmt.Errorf("connection error: %s", strings.TrimSpace(stdout+stderr))
		}
		return "", err
	}
	return strings.TrimSpace(stdout), nil
}

// ReadRemoteFileWithMtime reads a file and returns its content and modification time.
// Returns (content, mtime, error). If the file doesn't exist, returns ("", 0, nil).
func ReadRemoteFileWithMtime(host, path string, timeout time.Duration) (string, int64, error) {
	timeout = quickCommandTimeout(timeout)
	// Get both content and mtime in one command
	// stat -c %Y gives mtime as unix timestamp on Linux, stat -f %m on macOS
	cmd := fmt.Sprintf(`if [ -f %s ]; then cat %s; echo '|MTIME|'; stat -c %%Y %s 2>/dev/null || stat -f %%m %s 2>/dev/null; fi`, path, path, path, path)
	stdout, stderr, err := RunWithTimeout(host, cmd, timeout)
	if err != nil {
		if IsConnectionError(stdout + stderr) {
			return "", 0, fmt.Errorf("connection error: %s", strings.TrimSpace(stdout+stderr))
		}
		return "", 0, err
	}

	output := strings.TrimSpace(stdout)
	if output == "" {
		return "", 0, nil // File doesn't exist
	}

	// Parse "content|MTIME|mtime" format
	parts := strings.Split(output, "|MTIME|")
	if len(parts) != 2 {
		// Fallback: return content only
		return output, 0, nil
	}

	content := strings.TrimSpace(parts[0])
	var mtime int64
	if mtimeStr := strings.TrimSpace(parts[1]); mtimeStr != "" {
		mtime, _ = strconv.ParseInt(mtimeStr, 10, 64)
	}

	return content, mtime, nil
}

// TmuxCommand prefixes tmux invocations with common package-manager paths.
// Non-login service accounts on macOS often get only /usr/bin:/bin:/usr/sbin:/sbin.
func TmuxCommand(args string) string {
	return "PATH=/opt/homebrew/bin:/usr/local/bin:$PATH tmux " + args
}

// TmuxListSessions lists all tmux sessions on a remote host
func TmuxListSessions(host string) ([]string, error) {
	stdout, _, err := Run(host, TmuxCommand("list-sessions -F '#{session_name}' 2>/dev/null || true"))
	if err != nil {
		return nil, err
	}

	var sessions []string
	for _, line := range strings.Split(strings.TrimSpace(stdout), "\n") {
		if line != "" {
			sessions = append(sessions, line)
		}
	}
	return sessions, nil
}

// TmuxKillSession kills a tmux session on a remote host
func TmuxKillSession(host, sessionName string) error {
	_, _, err := Run(host, TmuxCommand(fmt.Sprintf("kill-session -t '%s'", sessionName)))
	return err
}

// TmuxCapturePaneOutput captures the last N lines from a tmux pane
func TmuxCapturePaneOutput(host, sessionName string, lines int) (string, error) {
	stdout, _, err := Run(host, TmuxCommand(fmt.Sprintf("capture-pane -t '%s' -p", sessionName))+" | tail -"+strconv.Itoa(lines))
	return stdout, err
}

// ReadRemoteFile reads a file from a remote host
// Note: path is not quoted to allow tilde expansion
func ReadRemoteFile(host, path string) (string, error) {
	stdout, _, err := Run(host, fmt.Sprintf("cat %s 2>/dev/null || true", path))
	return strings.TrimSpace(stdout), err
}

// RemoteFileExists checks if a file exists on a remote host
// Note: path is not quoted to allow tilde expansion
func RemoteFileExists(host, path string) (bool, error) {
	return RemoteFileExistsWithTimeout(host, path, 0)
}

// RemoteFileExistsWithTimeout checks if a file exists on a remote host with a specified timeout.
// A zero timeout uses the default.
func RemoteFileExistsWithTimeout(host, path string, timeout time.Duration) (bool, error) {
	cmd := fmt.Sprintf("test -f %s && echo EXISTS || echo NOTEXISTS", path)
	var stdout string
	var err error
	if timeout > 0 {
		stdout, _, err = RunWithTimeout(host, cmd, timeout)
	} else {
		stdout, _, err = Run(host, cmd)
	}
	if err != nil {
		return false, err
	}
	// "NOTEXISTS" contains "EXISTS"; the marker must match exactly.
	return strings.TrimSpace(stdout) == "EXISTS", nil
}

// GetTmuxPanePID gets the PID of the process running in a tmux pane
func GetTmuxPanePID(host, sessionName string) (string, error) {
	stdout, _, err := Run(host, TmuxCommand(fmt.Sprintf("list-panes -t '%s' -F '#{pane_pid}' 2>/dev/null", sessionName))+" | head -1")
	return strings.TrimSpace(stdout), err
}

// HasChildProcesses checks if a process has child processes
func HasChildProcesses(host, pid string) (bool, error) {
	if pid == "" {
		return false, nil
	}
	stdout, _, err := Run(host, fmt.Sprintf("pgrep -P %s >/dev/null 2>&1 && echo YES || echo NO", pid))
	if err != nil {
		return false, err
	}
	return strings.Contains(stdout, "YES"), nil
}

// ProcessStats holds process statistics
type ProcessStats struct {
	PID       string
	Running   bool
	CPUUser   string  // User CPU time (e.g., "1h23m45s")
	CPUSys    string  // System CPU time
	CPUPct    float64 // CPU utilization % (requires delta calculation)
	MemoryRSS string  // Resident memory (e.g., "1.2GB")
	MemoryPct string  // Memory percentage
	Threads   int     // Thread count
	GPUs      []ProcessGPU
	Error     string
	// Raw values for CPU% calculation (used by caller to track deltas)
	CPUUserTicks int64 // Raw user CPU ticks
	CPUSysTicks  int64 // Raw system CPU ticks
	Timestamp    int64 // Unix timestamp of measurement
}

// ProcessGPU holds GPU usage for a process
type ProcessGPU struct {
	Index       int
	MemUsed     string // e.g., "1234MiB"
	Utilization int    // GPU utilization % (0-100)
}

// TopProcess represents a CPU-heavy process on the host
type TopProcess struct {
	User    string
	PID     int
	CPU     float64
	Command string
	JobID   int64
}

// buildProcessStatsCommand returns the shell command to fetch process stats.
func buildProcessStatsCommand(pidFile string) string {
	return fmt.Sprintf(`
		PID=$(cat %s 2>/dev/null)
		if [ -z "$PID" ]; then
			echo "PID:NOTFOUND"
			exit 0
		fi
		echo "PID:$PID"
		echo "TIMESTAMP:$(date +%%s)"

		# Check if process is running
		if ! kill -0 $PID 2>/dev/null; then
			echo "RUNNING:NO"
			exit 0
		fi
		echo "RUNNING:YES"

		# Get CPU times from /proc/PID/stat (fields 14=utime, 15=stime in clock ticks)
		if [ -f /proc/$PID/stat ]; then
			STAT=$(cat /proc/$PID/stat 2>/dev/null)
			UTIME=$(echo "$STAT" | awk '{print $14}')
			STIME=$(echo "$STAT" | awk '{print $15}')
			CLK_TCK=$(getconf CLK_TCK 2>/dev/null || echo 100)
			if [ -n "$UTIME" ] && [ -n "$STIME" ]; then
				UTIME_SEC=$((UTIME / CLK_TCK))
				STIME_SEC=$((STIME / CLK_TCK))
				echo "CPU_USER:$UTIME_SEC"
				echo "CPU_SYS:$STIME_SEC"
				echo "CPU_USER_TICKS:$UTIME"
				echo "CPU_SYS_TICKS:$STIME"
				echo "CLK_TCK:$CLK_TCK"
			fi
		fi

		# Get memory and thread count from /proc/PID/status
		if [ -f /proc/$PID/status ]; then
			RSS_KB=$(grep VmRSS /proc/$PID/status 2>/dev/null | awk '{print $2}')
			if [ -n "$RSS_KB" ]; then
				echo "MEM_RSS_KB:$RSS_KB"
			fi
			THREADS=$(grep Threads /proc/$PID/status 2>/dev/null | awk '{print $2}')
			if [ -n "$THREADS" ]; then
				echo "THREADS:$THREADS"
			fi
		fi

		# Get total memory for percentage calculation
		MEM_TOTAL_KB=$(grep MemTotal /proc/meminfo 2>/dev/null | awk '{print $2}')
		if [ -n "$MEM_TOTAL_KB" ]; then
			echo "MEM_TOTAL_KB:$MEM_TOTAL_KB"
		fi

		# Get GPU utilization (per-GPU)
		nvidia-smi --query-gpu=index,utilization.gpu --format=csv,noheader,nounits 2>/dev/null | while read line; do
			GPU_IDX=$(echo "$line" | cut -d',' -f1 | tr -d ' ')
			GPU_UTIL=$(echo "$line" | cut -d',' -f2 | tr -d ' ')
			echo "GPU_UTIL:$GPU_IDX:$GPU_UTIL"
		done

		# Get GPU memory usage from process (if available)
		nvidia-smi --query-compute-apps=pid,gpu_uuid,used_memory --format=csv,noheader,nounits 2>/dev/null | while read line; do
			APP_PID=$(echo "$line" | cut -d',' -f1 | tr -d ' ')
			if [ "$APP_PID" = "$PID" ]; then
				GPU_UUID=$(echo "$line" | cut -d',' -f2 | tr -d ' ')
				GPU_MEM=$(echo "$line" | cut -d',' -f3 | tr -d ' ')
				# Get GPU index from UUID
				GPU_IDX=$(nvidia-smi --query-gpu=index,uuid --format=csv,noheader 2>/dev/null | grep "$GPU_UUID" | cut -d',' -f1 | tr -d ' ')
				echo "GPU_MEM:$GPU_IDX:${GPU_MEM}MiB"
			fi
		done
	`, pidFile)
}

// GetProcessStats fetches process statistics from a remote host
// The pidFile should contain the PID to query
func GetProcessStats(host, pidFile string) (*ProcessStats, error) {
	cmd := buildProcessStatsCommand(pidFile)
	stdout, _, err := RunWithTimeout(host, cmd, 15*time.Second)
	if err != nil {
		return &ProcessStats{Error: err.Error()}, err
	}

	return parseProcessStats(stdout), nil
}

// TryGetProcessStats is like GetProcessStats but returns ErrPoolBusy if
// all pool slots are occupied. Use for periodic/best-effort fetches.
func TryGetProcessStats(host, pidFile string) (*ProcessStats, error) {
	cmd := buildProcessStatsCommand(pidFile)
	stdout, _, err := TryRunWithTimeout(host, cmd, 15*time.Second)
	if err != nil {
		return &ProcessStats{Error: err.Error()}, err
	}
	return parseProcessStats(stdout), nil
}

// GetTopProcesses returns the highest CPU consumers on a host along with job IDs if available.
func GetTopProcesses(host string, limit int) ([]TopProcess, error) {
	if limit <= 0 {
		limit = 15
	}

	cmd := fmt.Sprintf(`
LOG_DIR=%s
LIMIT=%d
echo "__PIDMAP__"
if ls "$LOG_DIR"/*.pid >/dev/null 2>&1; then
	for file in "$LOG_DIR"/*.pid; do
		job=$(basename "$file")
		job=${job%%-*}
		pid=$(cat "$file" 2>/dev/null)
		if [ -n "$pid" ]; then
			echo "$pid|$job"
		fi
	done
fi
echo "__TOP__"
if [ "$(uname)" = "Darwin" ]; then
	ps -Ao user=,pid=,%%cpu=,command= -r | head -n $LIMIT
else
	ps -eo user=,pid=,%%cpu=,command= --sort=-%%cpu | head -n $LIMIT
fi
`, remoteLogDir, limit)

	stdout, stderr, err := RunWithTimeout(host, cmd, 15*time.Second)
	if err != nil {
		return nil, fmt.Errorf("%s", FriendlyError(host, stderr, err))
	}

	processes, parseErr := parseTopProcesses(stdout, limit)
	if parseErr != nil {
		return nil, parseErr
	}
	return processes, nil
}

// parseProcessStats parses the output of the process stats command
func parseProcessStats(output string) *ProcessStats {
	stats := &ProcessStats{}
	gpuUtils := make(map[int]int)  // GPU index -> utilization
	gpuMem := make(map[int]string) // GPU index -> memory used

	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}

		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			continue
		}

		key := parts[0]
		value := strings.TrimSpace(parts[1])

		switch key {
		case "PID":
			if value == "NOTFOUND" {
				stats.Error = "PID file not found"
				return stats
			}
			stats.PID = value
		case "TIMESTAMP":
			fmt.Sscanf(value, "%d", &stats.Timestamp)
		case "RUNNING":
			stats.Running = value == "YES"
		case "CPU_USER":
			stats.CPUUser = formatDuration(value)
		case "CPU_SYS":
			stats.CPUSys = formatDuration(value)
		case "CPU_USER_TICKS":
			fmt.Sscanf(value, "%d", &stats.CPUUserTicks)
		case "CPU_SYS_TICKS":
			fmt.Sscanf(value, "%d", &stats.CPUSysTicks)
		case "MEM_RSS_KB":
			stats.MemoryRSS = formatMemoryKB(value)
		case "MEM_TOTAL_KB":
			// Calculate percentage if we have RSS
			if stats.MemoryRSS != "" {
				stats.MemoryPct = calculateMemoryPct(output)
			}
		case "THREADS":
			fmt.Sscanf(value, "%d", &stats.Threads)
		case "GPU_UTIL":
			// Format: GPU_UTIL:index:utilization
			gpuParts := strings.SplitN(value, ":", 2)
			if len(gpuParts) == 2 {
				idx := 0
				util := 0
				fmt.Sscanf(gpuParts[0], "%d", &idx)
				fmt.Sscanf(gpuParts[1], "%d", &util)
				gpuUtils[idx] = util
			}
		case "GPU_MEM":
			// Format: GPU_MEM:index:memory
			gpuParts := strings.SplitN(value, ":", 2)
			if len(gpuParts) == 2 {
				idx := 0
				fmt.Sscanf(gpuParts[0], "%d", &idx)
				gpuMem[idx] = gpuParts[1]
			}
		}
	}

	// Combine GPU utilization and memory into GPU structs
	// Only add GPUs that have memory usage from our process
	for idx, mem := range gpuMem {
		gpu := ProcessGPU{
			Index:       idx,
			MemUsed:     mem,
			Utilization: gpuUtils[idx], // Will be 0 if not found
		}
		stats.GPUs = append(stats.GPUs, gpu)
	}

	return stats
}

func parseTopProcesses(output string, limit int) ([]TopProcess, error) {
	const (
		pidMarker = "__PIDMAP__"
		topMarker = "__TOP__"
	)

	pidToJob := make(map[string]int64)
	section := ""
	var processes []TopProcess
	sawTopSection := false
	lines := strings.Split(output, "\n")

	for _, raw := range lines {
		line := strings.TrimSpace(raw)
		if line == "" {
			continue
		}

		switch line {
		case pidMarker:
			section = pidMarker
			continue
		case topMarker:
			section = topMarker
			sawTopSection = true
			continue
		}

		if section == pidMarker {
			parts := strings.SplitN(line, "|", 2)
			if len(parts) != 2 {
				continue
			}
			if jobID, err := strconv.ParseInt(parts[1], 10, 64); err == nil {
				pidToJob[parts[0]] = jobID
			}
			continue
		}

		if section != topMarker {
			continue
		}

		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}

		pidVal, err := strconv.Atoi(fields[1])
		if err != nil {
			continue
		}
		cpuVal, err := strconv.ParseFloat(fields[2], 64)
		if err != nil {
			continue
		}
		cmd := ""
		if len(fields) > 3 {
			cmd = strings.Join(fields[3:], " ")
		}

		proc := TopProcess{
			User:    fields[0],
			PID:     pidVal,
			CPU:     cpuVal,
			Command: cmd,
		}
		if jobID, ok := pidToJob[fields[1]]; ok {
			proc.JobID = jobID
		}
		processes = append(processes, proc)
		if limit > 0 && len(processes) >= limit {
			break
		}
	}

	if !sawTopSection {
		return nil, fmt.Errorf("unexpected top output")
	}
	return processes, nil
}

// formatDuration converts seconds to a human-readable duration
func formatDuration(seconds string) string {
	var sec int
	if _, err := fmt.Sscanf(seconds, "%d", &sec); err != nil {
		return seconds
	}

	if sec < 60 {
		return fmt.Sprintf("%ds", sec)
	} else if sec < 3600 {
		return fmt.Sprintf("%dm%ds", sec/60, sec%60)
	} else {
		h := sec / 3600
		m := (sec % 3600) / 60
		s := sec % 60
		return fmt.Sprintf("%dh%dm%ds", h, m, s)
	}
}

// formatMemoryKB converts kB to human-readable format
func formatMemoryKB(kb string) string {
	var kbVal int
	if _, err := fmt.Sscanf(kb, "%d", &kbVal); err != nil {
		return kb + " kB"
	}

	if kbVal < 1024 {
		return fmt.Sprintf("%d kB", kbVal)
	} else if kbVal < 1024*1024 {
		return fmt.Sprintf("%.1f MB", float64(kbVal)/1024)
	} else {
		return fmt.Sprintf("%.1f GB", float64(kbVal)/(1024*1024))
	}
}

// calculateMemoryPct calculates memory percentage from the output
func calculateMemoryPct(output string) string {
	var rssKB, totalKB int

	for _, line := range strings.Split(output, "\n") {
		line = strings.TrimSpace(line)
		if strings.HasPrefix(line, "MEM_RSS_KB:") {
			fmt.Sscanf(strings.TrimPrefix(line, "MEM_RSS_KB:"), "%d", &rssKB)
		} else if strings.HasPrefix(line, "MEM_TOTAL_KB:") {
			fmt.Sscanf(strings.TrimPrefix(line, "MEM_TOTAL_KB:"), "%d", &totalKB)
		}
	}

	if totalKB > 0 {
		pct := float64(rssKB) * 100 / float64(totalKB)
		return fmt.Sprintf("%.1f%%", pct)
	}
	return ""
}

// JobPIDInfo holds job ID and PID file path for GPU mapping
type JobPIDInfo struct {
	JobID   int64
	PIDFile string
}

// JobGPUMapping holds the result of GPU job mapping
type JobGPUMapping struct {
	JobID    int64
	GPUIndex int
	MemMiB   int
}

// GetJobGPUMappings runs the GPU job mapping script and returns the results
// It takes a list of jobs with their PID files and returns which GPUs each job is using
func GetJobGPUMappings(host string, script []byte, jobs []JobPIDInfo) ([]JobGPUMapping, error) {
	if len(jobs) == 0 {
		return nil, nil
	}

	// Build arguments: "job_id:pid_file" pairs
	var args []string
	for _, job := range jobs {
		args = append(args, fmt.Sprintf("%d:%s", job.JobID, job.PIDFile))
	}

	// Write script to remote and execute with arguments
	remoteScript := "/tmp/weft-gpu-mapping.sh"
	writeCmd := fmt.Sprintf("cat > '%s' << 'SCRIPT_EOF'\n%s\nSCRIPT_EOF && chmod +x '%s'",
		remoteScript, string(script), remoteScript)

	if _, _, err := RunWithTimeout(host, writeCmd, 10*time.Second); err != nil {
		return nil, fmt.Errorf("write script: %w", err)
	}

	// Run the script with job arguments
	runCmd := fmt.Sprintf("'%s' %s", remoteScript, strings.Join(args, " "))
	stdout, _, err := RunWithTimeout(host, runCmd, 15*time.Second)
	if err != nil {
		// Script might fail if no GPUs or no nvidia-smi, that's okay
		return nil, nil
	}

	// Parse output: JOB_GPU:job_id:gpu_index:mem_mib
	var mappings []JobGPUMapping
	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "JOB_GPU:") {
			continue
		}

		parts := strings.Split(strings.TrimPrefix(line, "JOB_GPU:"), ":")
		if len(parts) != 3 {
			continue
		}

		var jobID int64
		var gpuIdx, memMiB int
		fmt.Sscanf(parts[0], "%d", &jobID)
		fmt.Sscanf(parts[1], "%d", &gpuIdx)
		fmt.Sscanf(parts[2], "%d", &memMiB)

		mappings = append(mappings, JobGPUMapping{
			JobID:    jobID,
			GPUIndex: gpuIdx,
			MemMiB:   memMiB,
		})
	}

	return mappings, nil
}
