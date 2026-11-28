package queuerunner

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/agentenv"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/ssh"
)

const agentBinaryPath = "$HOME/.cache/weft/bin/weft-agent"

var (
	runLegacyOwnerRemote               = ssh.RunWithTimeout
	listQueueRunnerProcessesFunc       = listQueueRunnerProcesses
	signalQueueRunnerProcessFunc       = signalQueueRunnerProcess
	waitQueueRunnerProcessesFunc       = waitQueueRunnerProcesses
	verifyTmuxQueueRunnerProcessesFunc = verifyTmuxQueueRunnerProcesses
	stopQueueRunnersForBootstrapFunc   = func(host string, check SupervisorCheck, tmuxPresent bool) error {
		r := NewRunner(host)
		if err := r.StopQueueProcessesForHandover(check); err != nil {
			return err
		}
		if tmuxPresent {
			return killLegacyTmuxSessionFunc(host, RunnerSessionName())
		}
		return nil
	}
	appendQueueCommand                = opsqueue.AppendCommand
	queueRunnerStatusForHandoverFunc  = func(r *Runner, timeout time.Duration) (*StatusInfo, error) { return r.Status(timeout) }
	restartQueueRunnerForHandoverFunc = func(r *Runner) error { return r.SendRestartSignal() }
	handoverProtocolSleepFunc         = time.Sleep
	handoverProtocolWaitTimeout       = 30 * time.Second
	handoverProtocolPollInterval      = 500 * time.Millisecond
	killLegacyTmuxSessionFunc         = killTmuxSession
	runTmuxKillRemote                 = ssh.RunWithTimeout
)

// killTmuxSessionCommand ends the session and then reports whether it still
// exists. Kill-session's own status is not the answer: a runner that exits
// normally takes its session with it, so the session may already be gone.
func killTmuxSessionCommand(session string) string {
	quoted := shellQuote(session)
	return ssh.TmuxCommand("kill-session -t "+quoted) + " >/dev/null 2>&1; if " +
		ssh.TmuxCommand("has-session -t "+quoted) + " >/dev/null 2>&1; then echo SESSION:present; else echo SESSION:absent; fi"
}

// killTmuxSession succeeds when the session is confirmed absent afterwards,
// whether this call or the session's own exit removed it.
func killTmuxSession(host, session string) error {
	out, stderr, err := runTmuxKillRemote(host, killTmuxSessionCommand(session), 10*time.Second)
	if err != nil {
		return fmt.Errorf("kill tmux session %s: %s: %w", session, strings.TrimSpace(stderr), err)
	}
	switch {
	case strings.Contains(out, "SESSION:absent"):
		return nil
	case strings.Contains(out, "SESSION:present"):
		return fmt.Errorf("tmux session %s still exists after kill-session", session)
	default:
		return fmt.Errorf("kill tmux session %s: session state unknown: %q", session, strings.TrimSpace(out))
	}
}

// RunnerCommand builds the command to start the Go queue runner.
func RunnerCommand(envPrefix, r2Bucket string, setupTimeout time.Duration) string {
	return RunnerCommandForHost(envPrefix, r2Bucket, "", setupTimeout)
}

// RunnerCommandForHost builds a queue-runner command and enables the
// host-addressed R2 inbox when r2QueueHost is non-empty.
func RunnerCommandForHost(envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration) string {
	cmd := fmt.Sprintf("%s%s %s run-queue", envPrefix, agentenv.ShellPathAssignment(), agentBinaryPath)
	if r2Bucket != "" {
		cmd += fmt.Sprintf(" --r2-bucket=%s", r2Bucket)
	}
	if r2QueueHost != "" {
		cmd += fmt.Sprintf(" --r2-queue-host=%s", r2QueueHost)
	}
	if setupTimeout > 0 {
		cmd += fmt.Sprintf(" --setup-timeout=%s", setupTimeout)
	}
	return cmd
}

// RunnerSessionName returns the tmux session name for the queue runner.
func RunnerSessionName() string {
	return opsqueue.TmuxSessionName()
}

// EnsureRunnerStarted checks the loaded supervisor and runner process before
// starting tmux. A loaded LaunchAgent owns startup regardless of plist freshness.
func EnsureRunnerStarted(host, runnerCmd string) (bool, error) {
	check, probeErr := CheckLaunchAgent(host, runnerCmd)
	if probeErr != nil {
		check.State = "unknown"
	}
	alive := false
	if check.Loaded || probeErr != nil || (check.Supported && check.State == "unknown") {
		var err error
		alive, err = RunnerProcessAlive(host)
		if err != nil {
			return false, fmt.Errorf("check runner process: %w", err)
		}
	}
	if probeErr != nil && !alive {
		return false, fmt.Errorf("no queue runner is running on %s and its LaunchAgent status is unknown; not starting tmux: %w", host, probeErr)
	}
	return EnsureRunnerStartedWithSupervisorCheck(host, runnerCmd, check, alive)
}

// EnsureRunnerStartedWithSupervisorCheck permits tmux fallback only after the
// caller has freshly checked LaunchAgent ownership and runner liveness.
// EnsureLoadedQueueRunnerStarted checks process evidence before starting a
// loaded LaunchAgent; it is used by update to revive a gracefully stopped job.
func EnsureLoadedQueueRunnerStarted(host string, check SupervisorCheck) (bool, error) {
	alive, err := RunnerProcessAlive(host)
	if err != nil {
		return false, fmt.Errorf("check runner process: %w", err)
	}
	return EnsureRunnerStartedWithSupervisorCheck(host, "", check, alive)
}

// EnsureRunnerStartedWithSupervisorCheck starts tmux only with positive
// evidence that no LaunchAgent owns the queue: a supported host whose probe
// is unknown may have a loaded service between runs, and a tmux runner would
// take the lock from it. launchctl reporting the service not loaded, or an
// unavailable GUI domain, is such evidence even when the plist comparison
// left the state unknown.
func EnsureRunnerStartedWithSupervisorCheck(host, runnerCmd string, check SupervisorCheck, runnerAlive bool) (bool, error) {
	if check.Loaded {
		if runnerAlive {
			return false, nil
		}
		return KickstartQueueRunnerSupervisor(host, check)
	}
	if runnerAlive {
		return false, nil
	}
	if LaunchAgentOwnershipUnknown(check) {
		return false, fmt.Errorf("no queue runner is running on %s and its LaunchAgent status is unknown; not starting tmux", host)
	}
	return ensureTmuxRunnerStarted(host, runnerCmd)
}

// LaunchAgentOwnershipUnknown reports a supported host where a loaded
// LaunchAgent can be neither confirmed nor ruled out. launchctl reporting the
// service not loaded, or an unavailable GUI domain, rules it out even when the
// plist comparison left the state unknown.
func LaunchAgentOwnershipUnknown(check SupervisorCheck) bool {
	return check.Supported && !check.Loaded && check.State == "unknown" && !check.NotLoaded && !check.DomainUnavailable
}

func ensureTmuxRunnerStarted(host, runnerCmd string) (bool, error) {
	session := RunnerSessionName()

	exists, err := ssh.TmuxSessionExists(host, session)
	if err != nil {
		return false, fmt.Errorf("check session: %w", err)
	}

	if exists {
		return false, nil
	}

	tmuxCmd := ssh.TmuxCommand(fmt.Sprintf("new-session -d -s '%s' bash -c '%s'", session, ssh.EscapeForSingleQuotes(runnerCmd)))
	if _, stderr, err := ssh.Run(host, tmuxCmd); err != nil {
		if msg := strings.TrimSpace(stderr); msg != "" {
			return false, fmt.Errorf("start queue runner: %s", msg)
		}
		return false, fmt.Errorf("start queue runner: %w", err)
	}

	// Health check: wait briefly and verify the session is still alive.
	time.Sleep(2 * time.Second)
	stillExists, err := ssh.TmuxSessionExists(host, session)
	if err != nil {
		return true, nil
	}
	if !stillExists {
		return false, fmt.Errorf("queue runner on %s crashed immediately after starting - check runner log: ssh %s 'tail -20 ~/.cache/weft/queue/runner-default.log'", host, host)
	}

	return true, nil
}

// runnerProcessAliveCommand verifies a run-queue argv directly, including
// waiters that do not own the lock PID file yet.
func runnerProcessAliveCommand() string {
	return `ps -axo command= 2>/dev/null | awk '($1 == "weft-agent" || $1 ~ /\/weft-agent$/) && $2 == "run-queue" { found=1; exit } END { if (found) print "alive" }'`
}

// RunnerProcessAlive reports any process executing this queue's runner command,
// not only the lock owner; this prevents starting a second supervisor waiter.
func RunnerProcessAlive(host string) (bool, error) {
	processes, err := listQueueRunnerProcessesFunc(host)
	if err != nil {
		return false, err
	}
	return len(processes) != 0, nil
}

// QueueRunnerProcess is a verified run-queue process from the remote process table.
type QueueRunnerProcess struct {
	PID, ParentPID int
	Command        string
}

func IsQueueRunnerCommand(command string) bool {
	fields := strings.Fields(command)
	return len(fields) >= 2 && (fields[0] == "weft-agent" || strings.HasSuffix(fields[0], "/weft-agent")) && fields[1] == "run-queue"
}

func parseQueueRunnerProcesses(output string) []QueueRunnerProcess {
	var processes []QueueRunnerProcess
	for _, line := range strings.Split(output, "\n") {
		fields := strings.Fields(line)
		if len(fields) < 3 {
			continue
		}
		pid, e1 := strconv.Atoi(fields[0])
		parent, e2 := strconv.Atoi(fields[1])
		command := strings.Join(fields[2:], " ")
		if e1 == nil && e2 == nil && pid > 1 && IsQueueRunnerCommand(command) {
			processes = append(processes, QueueRunnerProcess{PID: pid, ParentPID: parent, Command: command})
		}
	}
	return processes
}

func listQueueRunnerProcesses(host string) ([]QueueRunnerProcess, error) {
	out, _, err := ssh.RunWithTimeout(host, `ps -axo pid=,ppid=,command=`, 10*time.Second)
	if err != nil {
		return nil, err
	}
	return parseQueueRunnerProcesses(out), nil
}

func signalQueueRunnerProcess(host string, pid int) error {
	command := `pid=` + strconv.Itoa(pid) + `; case "$pid" in ''|*[!0-9]*) exit 2;; esac; cmd=$(ps -p "$pid" -o command= 2>/dev/null) || exit 0; printf '%s\n' "$cmd" | awk '{if (($1=="weft-agent" || $1 ~ /\/weft-agent$/) && $2=="run-queue") found=1} END{exit !found}' || exit 0; kill -TERM "$pid"`
	_, _, err := ssh.RunWithTimeout(host, command, 10*time.Second)
	return err
}

func waitQueueRunnerProcesses(host string, pids []int) error {
	var checks []string
	for _, pid := range pids {
		if pid > 1 {
			checks = append(checks, strconv.Itoa(pid))
		}
	}
	if len(checks) == 0 {
		return nil
	}
	command := `for i in $(seq 1 600); do alive=0; for pid in ` + strings.Join(checks, " ") + `; do cmd=$(ps -p "$pid" -o command= 2>/dev/null) || continue; printf '%s\n' "$cmd" | awk '{if (($1=="weft-agent" || $1 ~ /\/weft-agent$/) && $2=="run-queue") found=1} END{exit !found}' && alive=1; done; [ "$alive" -eq 0 ] && exit 0; sleep 1; done; echo 'queue runner did not stop within 10 minutes' >&2; exit 1`
	_, stderr, err := ssh.RunWithTimeout(host, command, 11*time.Minute)
	if err != nil {
		return fmt.Errorf("wait for queue runners: %s%w", strings.TrimSpace(stderr), err)
	}
	return nil
}

// verifyTmuxQueueRunnerProcesses confirms every runner descends from the
// active queue tmux pane; a non-launchd parent alone is not ownership evidence.
func verifyTmuxQueueRunnerProcesses(host string, processes []QueueRunnerProcess) error {
	if len(processes) == 0 {
		return nil
	}
	command := tmuxOwnershipCommand(RunnerSessionName(), processes)
	_, stderr, err := ssh.RunWithTimeout(host, command, 10*time.Second)
	if err != nil {
		return fmt.Errorf("verify tmux queue-runner ownership: %s%w", strings.TrimSpace(stderr), err)
	}
	return nil
}

// tmuxOwnershipCommand builds the remote check that every process descends
// from the queue session's pane. The pane lookup uses ssh.TmuxCommand's PATH
// prefix, as the start and kill paths do: non-login macOS service accounts
// lack Homebrew on PATH.
func tmuxOwnershipCommand(session string, processes []QueueRunnerProcess) string {
	pane := shellQuote(session)
	pids := make([]string, 0, len(processes))
	for _, process := range processes {
		pids = append(pids, strconv.Itoa(process.PID))
	}
	return `pane=$(` + ssh.TmuxCommand(`display-message -p -t `+pane+` '#{pane_pid}'`) + ` 2>/dev/null) || exit 1; case "$pane" in ''|*[!0-9]*) exit 1;; esac; for pid in ` + strings.Join(pids, " ") + `; do cur=$pid; found=0; n=0; while [ "$cur" -gt 1 ] && [ "$n" -lt 32 ]; do [ "$cur" = "$pane" ] && found=1 && break; cur=$(ps -p "$cur" -o ppid= 2>/dev/null | tr -d ' '); case "$cur" in ''|*[!0-9]*) break;; esac; n=$((n+1)); done; [ "$found" -eq 1 ] || { echo "unverified tmux ownership for $pid" >&2; exit 1; }; done`
}

// QueueStopResult reports how a stop was decided. SupervisorUnknown is set
// only where a boot supervisor applies (macOS) and its state could not be
// established; Stopped reports whether any runner process was found.
type QueueStopResult struct {
	SupervisorUnknown bool
	Stopped           bool
}

// StopQueueProcesses sends a PID-fenced stop to the lock holder, terminates
// only verified run-queue waiters, and confirms that no runner remains.
func (r *Runner) StopQueueProcesses(check SupervisorCheck) error {
	_, err := r.StopQueueProcessesWithResult(check)
	return err
}

// StopQueueProcessesForHandover leaves pending queue entries for the newly
// bootstrapped runner instead of asking the current runner to drain them.
func (r *Runner) StopQueueProcessesForHandover(check SupervisorCheck) error {
	_, err := r.stopQueueProcesses(check, true)
	return err
}

func (r *Runner) StopQueueProcessesWithResult(check SupervisorCheck) (QueueStopResult, error) {
	return r.stopQueueProcesses(check, false)
}

func (r *Runner) stopQueueProcesses(check SupervisorCheck, handover bool) (QueueStopResult, error) {
	result := QueueStopResult{SupervisorUnknown: check.Supported && check.State == "unknown"}
	processes, err := listQueueRunnerProcessesFunc(r.host)
	if err != nil {
		if result.SupervisorUnknown {
			return result, fmt.Errorf("boot supervisor status unknown; refusing to stop queue runner on %s: inspect processes: %w", r.host, err)
		}
		return result, fmt.Errorf("inspect queue runner processes: %w", err)
	}
	if len(processes) == 0 {
		return result, nil
	}
	result.Stopped = true
	if result.SupervisorUnknown {
		for _, process := range processes {
			if process.ParentPID == 1 {
				return result, fmt.Errorf("boot supervisor status unknown; refusing to stop queue runner on %s: process %d is launchd-parented", r.host, process.PID)
			}
		}
		if err := verifyTmuxQueueRunnerProcessesFunc(r.host, processes); err != nil {
			return result, fmt.Errorf("boot supervisor status unknown; refusing to stop queue runner on %s: %w", r.host, err)
		}
	}
	output, _, err := runLegacyOwnerRemote(r.host, legacyRunnerOwnerCommand(), 10*time.Second)
	if err != nil {
		if result.SupervisorUnknown {
			return result, fmt.Errorf("boot supervisor status unknown; refusing to stop queue runner on %s: inspect lock owner: %w", r.host, err)
		}
		return result, fmt.Errorf("inspect queue runner lock owner: %w", err)
	}
	owner := parseLegacyRunnerOwner(output)
	var holder bool
	var pids, waiters []int
	launchdOwnsLock := check.Supported && check.Loaded && owner.PID > 1 && ((check.ServicePID > 1 && owner.PID == check.ServicePID) || (owner.ParentPID == 1 && owner.TmuxPanePID != owner.PID))
	for _, process := range processes {
		pids = append(pids, process.PID)
		ownerMatches := process.PID == owner.PID && (result.SupervisorUnknown && process.ParentPID == owner.ParentPID || !result.SupervisorUnknown)
		if ownerMatches && (ShouldSignalLegacyRunner(owner) || launchdOwnsLock) {
			holder = true
		} else {
			waiters = append(waiters, process.PID)
		}
	}
	if !holder {
		if result.SupervisorUnknown {
			return result, fmt.Errorf("boot supervisor status unknown; refusing to stop queue runner on %s: cannot verify lock holder", r.host)
		}
		return result, fmt.Errorf("cannot verify queue runner lock holder on %s; refusing to stop unowned processes", r.host)
	}
	if handover {
		if err := ensureHandoverStopProtocol(r); err != nil {
			return result, err
		}
	}
	stopCommand := opsqueue.NewStopCommandForRunnerPID(owner.PID)
	if handover {
		stopCommand = opsqueue.NewHandoverStopCommandForRunnerPID(owner.PID)
	}
	if err := appendQueueCommand(r.host, stopCommand, opsqueue.AppendCommandOptions{}); err != nil {
		return result, err
	}
	for _, pid := range waiters {
		if err := signalQueueRunnerProcessFunc(r.host, pid); err != nil {
			return result, fmt.Errorf("stop queue runner waiter %d: %w", pid, err)
		}
	}
	if err := waitQueueRunnerProcessesFunc(r.host, pids); err != nil {
		return result, err
	}
	remaining, err := listQueueRunnerProcessesFunc(r.host)
	if err != nil {
		return result, fmt.Errorf("verify queue runner stop: %w", err)
	}
	if len(remaining) != 0 {
		return result, fmt.Errorf("queue runner processes remain on %s after stop", r.host)
	}
	return result, nil
}

// LegacyRunnerOwner is the PID-file process and tmux pane used to prove a
// migration stop cannot be consumed by a LaunchAgent-owned runner.
type LegacyRunnerOwner struct{ PID, ParentPID, TmuxPanePID int }

func legacyRunnerOwnerCommand() string {
	pidFile := "$HOME/.cache/weft/queue/" + opsqueue.PidFileName()
	session := shellQuote(RunnerSessionName())
	return `pid=$(cat "` + pidFile + `" 2>/dev/null); case "$pid" in ''|*[!0-9]*) pid=0;; esac; parent=0; if [ "$pid" -gt 1 ] 2>/dev/null && kill -0 "$pid" 2>/dev/null; then parent=$(ps -p "$pid" -o ppid= 2>/dev/null | tr -d ' '); fi; pane=$(` + ssh.TmuxCommand(`display-message -p -t `+session+` '#{pane_pid}'`) + ` 2>/dev/null); case "$parent" in ''|*[!0-9]*) parent=0;; esac; case "$pane" in ''|*[!0-9]*) pane=0;; esac; printf 'RUNNER:%s PARENT:%s PANE:%s\n' "$pid" "$parent" "$pane"`
}

// ShouldSignalLegacyRunner accepts only a live queue-runner PID positively
// associated with the named tmux session or a non-launchd parent.
func ShouldSignalLegacyRunner(owner LegacyRunnerOwner) bool {
	return owner.PID > 1 && (owner.PID == owner.TmuxPanePID || owner.ParentPID > 1)
}

func parseLegacyRunnerOwner(output string) LegacyRunnerOwner {
	var owner LegacyRunnerOwner
	for _, field := range strings.Fields(output) {
		var value int
		switch {
		case strings.HasPrefix(field, "RUNNER:"):
			fmt.Sscanf(strings.TrimPrefix(field, "RUNNER:"), "%d", &value)
			owner.PID = value
		case strings.HasPrefix(field, "PARENT:"):
			fmt.Sscanf(strings.TrimPrefix(field, "PARENT:"), "%d", &value)
			owner.ParentPID = value
		case strings.HasPrefix(field, "PANE:"):
			fmt.Sscanf(strings.TrimPrefix(field, "PANE:"), "%d", &value)
			owner.TmuxPanePID = value
		}
	}
	return owner
}

// Runner models the queue runner on a specific host.
type Runner struct {
	host string
}

// NewRunner creates a runner manager for the given host.
func NewRunner(host string) *Runner {
	return &Runner{host: host}
}

// Host returns the runner host.
func (r *Runner) Host() string { return r.host }

// SessionName returns the tmux session associated with this runner.
func (r *Runner) SessionName() string { return RunnerSessionName() }

// EnsureStarted ensures the runner is active, starting tmux if needed.
func (r *Runner) EnsureStarted(envPrefix, r2Bucket string, setupTimeout time.Duration) (bool, error) {
	return r.EnsureStartedForHost(envPrefix, r2Bucket, "", setupTimeout)

}

// EnsureStartedForHost starts the runner with an optional R2 queue address.
func (r *Runner) EnsureStartedForHost(envPrefix, r2Bucket, r2QueueHost string, setupTimeout time.Duration) (bool, error) {
	runnerCmd := RunnerCommandForHost(envPrefix, r2Bucket, r2QueueHost, setupTimeout)
	return EnsureRunnerStarted(r.host, runnerCmd)
}

// SendStopSignal signals the runner to stop after the current job.
func (r *Runner) SendStopSignal() error {
	cmd := opsqueue.NewStopCommand()
	return opsqueue.AppendCommand(r.host, cmd, opsqueue.AppendCommandOptions{})
}

// SendStopSignalForLegacy appends a PID-fenced stop only after proving that the
// runner process belongs to the legacy tmux session. A LaunchAgent-owned PID is never treated as a tmux runner.
func (r *Runner) SendStopSignalForLegacy() (bool, error) {
	return r.SendStopSignalForLegacyWithSupervisor(SupervisorCheck{})
}

func (r *Runner) SendStopSignalForLegacyWithSupervisor(check SupervisorCheck) (bool, error) {
	output, _, err := runLegacyOwnerRemote(r.host, legacyRunnerOwnerCommand(), 10*time.Second)
	if err != nil {
		return false, fmt.Errorf("inspect legacy queue runner: %w", err)
	}
	owner := parseLegacyRunnerOwner(output)
	if check.ServicePID > 1 && owner.PID == check.ServicePID {
		if err := killLegacyTmuxSessionFunc(r.host, RunnerSessionName()); err != nil {
			return false, err
		}
		return true, nil
	}
	if ShouldSignalLegacyRunner(owner) {
		command := opsqueue.NewStopCommandForRunnerPID(owner.PID)
		if err := appendQueueCommand(r.host, command, opsqueue.AppendCommandOptions{}); err != nil {
			return false, err
		}
		return true, nil
	}
	// If the LaunchAgent already owns the lock, a tmux session may only contain a
	// duplicate waiting on flock. Kill that verified tmux session, never the
	// launchd process or its shared command stream.
	if owner.PID > 1 && owner.ParentPID == 1 && owner.TmuxPanePID > 1 && owner.TmuxPanePID != owner.PID {
		if err := killLegacyTmuxSessionFunc(r.host, RunnerSessionName()); err != nil {
			return false, err
		}
		return true, nil
	}
	return false, nil
}

// ensureHandoverStopProtocol negotiates against the live runner state, not
// the binary deployed on disk. An old runner is restarted in place before it
// can receive the version-5 handover operation.
func ensureHandoverStopProtocol(r *Runner) error {
	status, err := queueRunnerStatusForHandoverFunc(r, 5*time.Second)
	if err != nil {
		return fmt.Errorf("inspect live queue runner protocol before handover: %w", err)
	}
	if status == nil {
		return fmt.Errorf("inspect live queue runner protocol before handover: empty status")
	}
	if status.QueueProtocolVersion >= opsqueue.QueueProtocolVersionHandoverStop {
		return nil
	}
	if err := restartQueueRunnerForHandoverFunc(r); err != nil {
		return fmt.Errorf("restart old queue runner before handover: %w", err)
	}

	deadline := time.Now().Add(handoverProtocolWaitTimeout)
	for {
		remaining := time.Until(deadline)
		if remaining <= 0 {
			break
		}
		wait := handoverProtocolPollInterval
		if wait > remaining {
			wait = remaining
		}
		handoverProtocolSleepFunc(wait)
		status, err = queueRunnerStatusForHandoverFunc(r, 5*time.Second)
		if err == nil && status != nil && status.QueueProtocolVersion >= opsqueue.QueueProtocolVersionHandoverStop {
			return nil
		}
	}
	return fmt.Errorf("live queue runner on %s did not report protocol %d after in-place restart; handover aborted and tmux runner left running", r.host, opsqueue.QueueProtocolVersionHandoverStop)
}

// SendRestartSignal signals the runner to re-exec with the current binary.
func (r *Runner) SendRestartSignal() error {
	return r.SendRestartSignalWithEnv(nil)
}

// SendRestartSignalWithEnv signals the runner to re-exec with environment overrides.
func (r *Runner) SendRestartSignalWithEnv(env []string) error {
	cmd := opsqueue.NewRestartCommandWithEnv(env)
	return opsqueue.AppendCommand(r.host, cmd, opsqueue.AppendCommandOptions{})
}

// WaitForStop waits until the runner's tmux session exits or timeout elapses.
func (r *Runner) WaitForStop(timeout time.Duration) error {
	session := r.SessionName()
	deadline := time.Now().Add(timeout)
	for {
		exists, err := ssh.TmuxSessionExists(r.host, session)
		if err != nil {
			return fmt.Errorf("check queue runner: %w", err)
		}
		if !exists {
			return nil
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("queue runner did not stop within %s", timeout)
		}
		time.Sleep(3 * time.Second)
	}
}

// IsRunning reports whether the runner tmux session exists.
func (r *Runner) IsRunning() (bool, error) {
	return ssh.TmuxSessionExists(r.host, r.SessionName())
}
