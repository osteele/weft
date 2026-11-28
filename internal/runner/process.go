package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

// Process tracks a running job process.
type Process struct {
	cmd       *exec.Cmd
	PID       int
	PGID      int
	inherited bool

	// waitOwned remains true from registration through waiter finalization.
	// Recovery must not Wait4 or finalize while that goroutine owns the child.
	waitOwned       atomic.Bool
	cancelRequested atomic.Bool
	signalMu        sync.Mutex
	stopOnce        sync.Once

	groupObserver func(int) processGroupObservation
}

// StartProcess starts a job command as a new process group.
// The command runs as `bash -c '<command>'` with stdout/stderr going to logFile.
// Environment variables and working directory are applied.
func StartProcess(command, workingDir string, envVars []string, logFile string) (*Process, error) {
	return startProcess(command, workingDir, envVars, logFile, "")
}

// startProcessWithLimits starts a job under with-limits while preserving the
// process-group contract used by PID/PGID recovery and group-wide signaling.
func startProcessWithLimits(command, workingDir string, envVars []string, logFile, withLimitsPath string) (*Process, error) {
	return startProcess(command, workingDir, envVars, logFile, withLimitsPath)
}

func startProcess(command, workingDir string, envVars []string, logFile, withLimitsPath string) (*Process, error) {
	logF, err := os.OpenFile(logFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("open log file: %w", err)
	}

	var cmd *exec.Cmd
	if withLimitsPath != "" {
		// --foreground keeps the monitored child in this process group. The
		// with-limits process remains the direct child and group leader, so
		// PID==PGID and PPID remains the runner for adoption after restart.
		cmd = exec.Command(withLimitsPath, "--foreground", "--quiet", "--", "bash", "-c", command)
	} else {
		cmd = exec.Command("bash", "-c", command)
	}
	cmd.Stdout = logF
	cmd.Stderr = logF
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}

	if workingDir != "" {
		// Expand ~ to home directory
		if strings.HasPrefix(workingDir, "~/") {
			home, _ := os.UserHomeDir()
			workingDir = home + workingDir[1:]
		} else if workingDir == "~" {
			home, _ := os.UserHomeDir()
			workingDir = home
		}
		// exec reports a missing Dir as the shell binary being missing
		// ("fork/exec /bin/bash: no such file or directory"), which points
		// the reader at the wrong file.
		if info, err := os.Stat(workingDir); err != nil {
			logF.Close()
			return nil, fmt.Errorf("working directory %s: %w", workingDir, err)
		} else if !info.IsDir() {
			logF.Close()
			return nil, fmt.Errorf("working directory %s is not a directory", workingDir)
		}
		cmd.Dir = workingDir
	}

	// Build environment: start with current env, then overlay job env.
	// Later entries override earlier ones with the same key (last-writer-wins),
	// which is critical for CUDA_VISIBLE_DEVICES set by GPU class resolution.
	cmd.Env = mergeEnvVars(os.Environ(), envVars)

	if err := cmd.Start(); err != nil {
		logF.Close()
		return nil, fmt.Errorf("start process: %w", err)
	}

	// Close the log file in the parent - the child has its own fd
	logF.Close()

	return newOwnedProcess(cmd), nil
}

func newOwnedProcess(cmd *exec.Cmd) *Process {
	pid := cmd.Process.Pid
	process := &Process{cmd: cmd, PID: pid, PGID: pid}
	process.waitOwned.Store(true)
	return process
}

// mergeEnvVars combines base and overlay env vars with last-writer-wins semantics.
// If the same key appears in both base and overlay (or multiple times in overlay),
// the last occurrence wins. This ensures that e.g. CUDA_VISIBLE_DEVICES from GPU
// class resolution overrides any earlier value from dotenv or the parent process.
func mergeEnvVars(base, overlay []string) []string {
	// Track key positions for deduplication
	keyIndex := make(map[string]int, len(base)+len(overlay))
	result := make([]string, 0, len(base)+len(overlay))

	addVar := func(ev string) {
		key, _, _ := strings.Cut(ev, "=")
		if idx, exists := keyIndex[key]; exists {
			// Replace existing entry in-place
			result[idx] = ev
		} else {
			keyIndex[key] = len(result)
			result = append(result, ev)
		}
	}

	for _, ev := range base {
		addVar(ev)
	}
	for _, ev := range overlay {
		addVar(ev)
	}

	homeDir := envValue(result, "HOME")
	if homeDir == "" {
		homeDir, _ = os.UserHomeDir()
	}
	for i, ev := range result {
		result[i] = expandLeadingTildeEnvValue(ev, homeDir)
	}

	return result
}

// AF_UNIX socket paths permit 103 bytes on macOS and 107 on Linux. Use the
// portable lower bound, leaving room for a 36-byte UUID socket basename
// even with a maximal int64 job ID.
const unixSocketPathLimit = 103

// Scratch directories are named "weft-job-<jobID>-<random>". The longest
// possible leaf is one joining slash, the 9-byte prefix, a 19-digit job ID,
// the separator dash, and a conservative 20-digit random-suffix reservation.
const jobScratchLeafMaxLen = 1 + len("weft-job-") + 19 + 1 + 20

// The shortest socket name worth guaranteeing room for is a 36-character
// UUID-like basename plus its joining slash.
const jobScratchChildNameLen = 36 + 1

// maxJobScratchBaseLen is the longest inherited temp root still reused as the
// base for default scratch directories; a deeper root could not host a
// default UUID-named socket within the kernel limit.
const maxJobScratchBaseLen = unixSocketPathLimit - jobScratchLeafMaxLen - jobScratchChildNameLen

// jobScratchBase picks the base directory for default per-execution scratch.
// The process's own temp root is reused when it is short enough to keep the
// AF_UNIX budget above intact; otherwise the short system root "/tmp" is
// used. Blindly inheriting a long base — a deeply nested attempt workdir,
// say — would push every socket a job binds past the kernel limit no matter
// how the scratch leaf is named, so a long base is deliberately not used.
func jobScratchBase() string {
	if base := os.TempDir(); len(base) <= maxJobScratchBaseLen {
		return base
	}
	return "/tmp"
}

// ensureWritableTMPDIR appends TMPDIR for this execution to envVars unless
// the job environment already defines one. An explicit TMPDIR from dotenv,
// direnv, or the job's own env wins outright and stays a user-owned
// directory: Weft never creates it, chmods it, reuses it, or cleans it.
//
// The default is a private scratch directory created securely with
// owner-only permissions (0700) under a short system temp root, named
// "weft-job-<jobID>-<random>". MkdirTemp's random suffix keeps every physical
// execution isolated — including reruns of the same logical job — instead of
// sharing or reusing a job-ID-only directory, and keeps the literal TMPDIR
// short enough to bind AF_UNIX sockets even from a deeply nested working
// directory. The directory lives outside the working directory, so scratch
// files can never surface as convention outputs.
//
// The returned release function removes only the directory this call created
// and is a no-op when an explicit TMPDIR was honored. Failure to create a
// usable default is returned, never silently swallowed into an unchanged env.
func ensureWritableTMPDIR(envVars []string, jobID int64) ([]string, func(), error) {
	release := func() {}
	for _, variable := range envVars {
		if strings.HasPrefix(variable, "TMPDIR=") {
			return envVars, release, nil
		}
	}
	base := jobScratchBase()
	dir, err := os.MkdirTemp(base, fmt.Sprintf("weft-job-%d-", jobID))
	if err != nil {
		return envVars, release, fmt.Errorf("create private job scratch directory under %s: %w", base, err)
	}
	return append(envVars, "TMPDIR="+dir), func() {
		if err := os.RemoveAll(dir); err != nil {
			slog.Warn("failed to remove private job scratch directory",
				"component", "runner", "job_id", jobID, "path", dir, "error", err)
		}
	}, nil
}

// envValue returns key's value in env. A later entry overrides an earlier
// one, as in mergeEnvVars and in the environment a process receives.
func envValue(env []string, key string) string {
	prefix := key + "="
	for i := len(env) - 1; i >= 0; i-- {
		if strings.HasPrefix(env[i], prefix) {
			return strings.TrimPrefix(env[i], prefix)
		}
	}
	return ""
}

func expandLeadingTildeEnvValue(ev, homeDir string) string {
	if homeDir == "" {
		return ev
	}
	key, value, ok := strings.Cut(ev, "=")
	if !ok {
		return ev
	}
	switch {
	case value == "~":
		return key + "=" + homeDir
	case strings.HasPrefix(value, "~/"):
		return key + "=" + filepath.Join(homeDir, value[2:])
	default:
		return ev
	}
}

// WritePIDFiles writes the PID and PGID files for a job.
func (p *Process) WritePIDFiles(paths JobPaths) error {
	if err := os.WriteFile(paths.PID, []byte(fmt.Sprintf("%d\n", p.PID)), 0644); err != nil {
		return err
	}
	return os.WriteFile(paths.PGID, []byte(fmt.Sprintf("%d\n", p.PGID)), 0644)
}

// Kill sends SIGKILL to the process group.
func (p *Process) Kill() error {
	return p.Signal(syscall.SIGKILL)
}

// Signal sends a signal to the process group.
func (p *Process) Signal(sig syscall.Signal) error {
	p.signalMu.Lock()
	defer p.signalMu.Unlock()
	if !p.waitOwned.Load() || (!p.inherited && (p.cmd == nil || p.cmd.Process == nil)) || p.PID <= 0 || p.PID != p.PGID {
		return os.ErrProcessDone
	}
	return syscall.Kill(-p.PGID, sig)
}

// IsRunning checks if the process is still alive.
func (p *Process) IsRunning() bool {
	return p.waitOwned.Load()
}

// CheckPIDAlive checks if a process with the given PID exists.
func CheckPIDAlive(pid int) bool {
	err := syscall.Kill(pid, 0)
	return err == nil || errors.Is(err, syscall.EPERM)
}

type processGroupObservation uint8

const (
	processGroupUnknown processGroupObservation = iota
	processGroupAbsent
	processGroupPresent
)

// CheckProcessGroupAlive conservatively retains occupancy when the group
// census is unknown. Destructive actions require processGroupPresent instead.
func CheckProcessGroupAlive(pgid int) bool {
	return observeProcessGroup(pgid) != processGroupAbsent
}

func (p *Process) observeGroup() processGroupObservation {
	if p.groupObserver != nil {
		return p.groupObserver(p.PGID)
	}
	return observeProcessGroup(p.PGID)
}

func observeProcessGroup(pgid int) processGroupObservation {
	if pgid <= 0 {
		return processGroupUnknown
	}
	err := syscall.Kill(-pgid, 0)
	if errors.Is(err, syscall.ESRCH) {
		return processGroupAbsent
	}
	if err != nil && !errors.Is(err, syscall.EPERM) {
		return processGroupUnknown
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	out, err := exec.CommandContext(ctx, "ps", "-eo", "pgid=,stat=").Output()
	if err != nil {
		return processGroupUnknown
	}
	found, uncertain := false, false
	for line := range strings.SplitSeq(string(out), "\n") {
		fields := strings.Fields(line)
		if len(fields) == 0 {
			continue
		}
		if len(fields) != 2 {
			uncertain = true
			continue
		}
		group, parseErr := strconv.Atoi(fields[0])
		if parseErr != nil {
			uncertain = true
			continue
		}
		if group != pgid {
			continue
		}
		found = true
		if !strings.Contains(fields[1], "Z") {
			return processGroupPresent
		}
	}
	// A missing group in a successful listing can race the earlier kernel
	// probe. Only a complete zombie-only listing establishes physical exit.
	if !found || uncertain {
		return processGroupUnknown
	}
	return processGroupAbsent
}

// CheckProcessStopped checks if a process is in stopped state (T).
func CheckProcessStopped(pid int) bool {
	state, ok := processStateChar(pid)
	if !ok {
		return false
	}
	return strings.Contains(state, "T")
}

// CheckProcessZombie reports whether a process is in zombie state (Z) —
// it has exited but its parent hasn't waited for it. Zombies still satisfy
// CheckPIDAlive (the kernel keeps a process table entry) so callers that
// distinguish "still doing work" from "gone" must check this separately.
func CheckProcessZombie(pid int) bool {
	state, ok := processStateChar(pid)
	if !ok {
		return false
	}
	return strings.Contains(state, "Z")
}

// zombieProcessGroup binds zombie state and group identity in one observation.
// Darwin getpgid returns ESRCH for zombies, although ps can still identify them.
func zombieProcessGroup(pid int) (int, bool) {
	out, err := exec.Command("ps", "-o", "stat=,pgid=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return 0, false
	}
	fields := strings.Fields(string(out))
	if len(fields) != 2 || !strings.Contains(fields[0], "Z") {
		return 0, false
	}
	pgid, err := strconv.Atoi(fields[1])
	return pgid, err == nil && pgid > 0
}

// processStateChar returns the ps `stat` column for pid, or false if the
// process cannot be queried (e.g. already reaped or insufficient permissions).
func processStateChar(pid int) (string, bool) {
	out, err := exec.Command("ps", "-o", "stat=", "-p", strconv.Itoa(pid)).Output()
	if err != nil {
		return "", false
	}
	return strings.TrimSpace(string(out)), true
}

// reapZombie best-effort wait4s a zombie PID with WNOHANG so the kernel can
// clear its process-table entry. Returns silently when the caller isn't the
// parent (ECHILD) or the wait fails for any other reason — the only goal here
// is housekeeping; the zombie-detection code path has already produced the
// status file and recovery before this is called.
func reapZombie(pid int) {
	if pid <= 0 {
		return
	}
	var ws syscall.WaitStatus
	_, _ = syscall.Wait4(pid, &ws, syscall.WNOHANG, nil)
}

// ReadPIDFile reads a PID from a file.
func ReadPIDFile(path string) (int, bool) {
	pid, ok, _ := ReadPIDFileDetailed(path)
	return pid, ok
}

// ReadPIDFileDetailed reads a PID from a file and distinguishes confirmed
// absence from an unreadable or malformed PID file.
func ReadPIDFileDetailed(path string) (int, bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, false, nil
		}
		return 0, false, err
	}
	// Take last line (some files have multiple lines)
	lines := strings.Split(strings.TrimSpace(string(data)), "\n")
	if len(lines) == 0 {
		return 0, false, fmt.Errorf("empty PID file %s", path)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(lines[len(lines)-1]))
	if err != nil || pid <= 0 {
		return 0, false, fmt.Errorf("invalid PID file %s", path)
	}
	return pid, true, nil
}

// KillProcessGroup sends SIGTERM immediately followed by SIGKILL to a process
// group — there is no grace window, so the processes get no chance to handle
// the SIGTERM (no checkpoint flush, no exit-capture trap). Use this only when
// the group is already dead-in-effect (stopped, orphaned, or zombie cleanup).
// For user-initiated kills and watchdog kills, use KillProcessGroupWithGrace
// so the job can flush state and record its exit.
func KillProcessGroup(pgid int) {
	syscall.Kill(-pgid, syscall.SIGTERM)
	syscall.Kill(-pgid, syscall.SIGKILL)
}

// DefaultKillGrace is the standard window between SIGTERM and SIGKILL for
// KillProcessGroupWithGrace — long enough for a job to flush state and record
// its exit, short enough that kills feel prompt.
const DefaultKillGrace = 10 * time.Second

// postKillDrainGrace bounds polling between finite native census calls while
// the owned leader remains unreaped.
const postKillDrainGrace = 2 * time.Second

// KillProcessGroupWithGrace sends SIGTERM to the process group, then SIGKILL
// after grace elapses. If reason is non-empty, it is written to the
// kill-reason file first so diagnostics can report why the job was killed.
// Callers own their own logging.
func KillProcessGroupWithGrace(pgid int, grace time.Duration, paths JobPaths, reason string) {
	if reason != "" {
		WriteKillReasonFile(paths, reason)
	}
	syscall.Kill(-pgid, syscall.SIGTERM)
	time.AfterFunc(grace, func() {
		syscall.Kill(-pgid, syscall.SIGKILL)
	})
}

// CleanupPIDFiles removes PID, PGID, paused, and heartbeat files for a job.
func CleanupPIDFiles(paths JobPaths) {
	os.Remove(paths.PID)
	os.Remove(paths.PGID)
	os.Remove(paths.Paused)
	os.Remove(paths.Heartbeat)
}

// WrapCommandWithExitCapture wraps a command string so that bash writes the
// exit code to a status file and appends a log footer after the command finishes.
// This ensures exit information is recorded even if the Go runner process dies
// mid-job (e.g., during a runner restart) or the wrapper is killed via SIGTERM.
//
// A SIGTERM/SIGINT trap is installed so `weft kill` (which sends SIGTERM to the
// wrapper before escalating to SIGKILL) still produces a .status file before
// the wrapper exits. Without the trap, a SIGTERM'd wrapper dies without
// writing the status file, the kernel keeps a process-table entry until the
// parent waits, and after the agent re-execs there is no Wait() goroutine —
// leaving the wrapper as a zombie. refreshRunningJobs's zombie path recovers
// from that, but the trap is the primary fix; this is the redundant lower
// layer. SIGKILL cannot be trapped; killQueueRunnerJob writes a synthetic
// status file as a third layer for that case.
//
// StartProcess runs the result as bash -c '<wrapped>', so stdout/stderr go to
// the log file via Go's fd redirection.
func WrapCommandWithExitCapture(command, statusFile string) string {
	// On SIGTERM/SIGINT: write whatever $? is at trap entry. In the common
	// case (no user-installed signal handler), the foreground command also
	// received the signal via the process group and `$?` is the signal-exit
	// code (143 for SIGTERM, 130 for SIGINT). When the user has installed
	// their own handler and chose to exit 0, we honor that — overriding 0→143
	// would silently lose the user's signal that work finished cleanly.
	// If `$?` is empty (no foreground command was running and `$?` got reset
	// — extremely rare), we fall back to the signal's exit code so the
	// status file is never blank.
	// A newline separates user shell text from capture code, including when
	// the command ends in a comment, a separator, or a here-document delimiter.
	return fmt.Sprintf(
		`_weft_status_file=%s; `+
			`_weft_on_signal() { _e=$?; if [ -z "$_e" ]; then _e=$1; fi; `+
			`echo "=== END exit=$_e ($2) $(date) ==="; `+
			`echo "$_e" > "$_weft_status_file"; exit "$_e"; }; `+
			`trap '_weft_on_signal 143 SIGTERM' TERM; `+
			`trap '_weft_on_signal 130 SIGINT' INT; `+
			"%s\nEXIT_CODE=$?; "+
			`echo "=== END exit=$EXIT_CODE $(date) ==="; `+
			`echo "$EXIT_CODE" > "$_weft_status_file"; `+
			`exit "$EXIT_CODE"`,
		statusFile, command)
}

// GetProcessTree returns all PIDs in the process tree rooted at the given PID.
func GetProcessTree(rootPID int) []int {
	pids := []int{rootPID}
	queue := []int{rootPID}

	for len(queue) > 0 {
		parent := queue[0]
		queue = queue[1:]

		out, err := exec.Command("pgrep", "-P", strconv.Itoa(parent)).Output()
		if err != nil {
			continue
		}
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			if line == "" {
				continue
			}
			child, err := strconv.Atoi(line)
			if err == nil {
				pids = append(pids, child)
				queue = append(queue, child)
			}
		}
	}

	return pids
}
