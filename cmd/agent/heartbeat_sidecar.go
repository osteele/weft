package main

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode/utf8"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/r2keys"
)

const heartbeatSidecarInterval = 30 * time.Second
const agentDiedDmesgLines = 50

// selfDestructCmdEnv carries the provider destroy command from the agent to
// the sidecar. It must never appear on the sidecar's argv: argv is visible
// in `ps` and the command embeds a provider API key.
const selfDestructCmdEnv = "WEFT_SELF_DESTRUCT_CMD"

// supervisorSettingsEnv carries the supervisor thresholds from the agent to
// the sidecar, same channel and same reason as selfDestructCmdEnv.
const supervisorSettingsEnv = "WEFT_SUPERVISOR_SETTINGS"

// Sidecar restart bounds (ADR 0029): the agent restarts a sidecar that exits
// unexpectedly, at most maxSidecarRestarts times, minSidecarRestartDelay
// apart, so a dead sidecar leaves no unsupervised window and a crash-looping
// one does not spin. Both are vars (not consts) so tests can shorten the
// restart delay without sleeping real seconds.
const maxSidecarRestarts = 3

var (
	minSidecarRestartDelay     = 10 * time.Second
	minSidecarRestartDelayStep = 100 * time.Millisecond
)

type heartbeatSidecarArgs struct {
	R2Bucket   string
	InstanceID int64
	DiskPath   string
	PhaseFile  string
	FatalFile  string
	ParentPID  int
	// AgentStartUnix anchors the Lifetime rule. It is the rental's first
	// agent start, so neither a sidecar restart nor an agent restart after a
	// container pause moves it. Zero falls back to the sidecar's own start.
	AgentStartUnix int64
	// Supervisor is passed to the child through its environment as JSON
	// (supervisorSettingsEnv), never argv and never a log-dir file: argv is
	// visible in `ps`, and the log dir is wiped between jobs.
	Supervisor cloud.SupervisorSettings
	// SelfDestructCmd is passed to the child through its environment, never
	// argv; it is not a flag and parseHeartbeatSidecarArgs never sets it.
	SelfDestructCmd string
	// Identity is the parent's validated snapshot, including explicit unbound.
	Identity terminationIdentity
}

type agentDiedMarker struct {
	Ts        int64  `json:"ts"`
	Phase     string `json:"phase"`
	DmesgTail string `json:"dmesg_tail,omitempty"`
}

type sidecarR2Status struct {
	failuresConsecutive int
	lastError           string
}

func (s *sidecarR2Status) put(bucket, key, content string) error {
	err := r2Put(bucket, key, content)
	if err != nil {
		s.failuresConsecutive++
		s.lastError = err.Error()
		return err
	}
	s.failuresConsecutive = 0
	return nil
}

func (s *sidecarR2Status) clearReportedError() {
	s.lastError = ""
}

func (s sidecarR2Status) apply(sample *HeartbeatSample) {
	sample.R2PutFailuresConsecutive = s.failuresConsecutive
	sample.R2PutLastError = s.lastError
}

// supervisorTickDeps carries the side effects of one sidecar tick so tests
// can drive the loop without R2, processes, or real time. runHeartbeatSidecar
// builds the production values; tests substitute fakes.
type supervisorTickDeps struct {
	parentAlive    func(pid int) bool
	writeAgentDied func()
	emit           func(agentAlive bool, progressAt time.Time)
	fire           func(verdict supervisorVerdict)
	rescue         func()
}

// heartbeatSidecarLoop is the sidecar's tick loop. Firing a rule or running
// the stale-marker rescue latches and CONTINUES: the sidecar keeps emitting
// heartbeats and liveness pings so the instance keeps reporting
// InstanceLastSeen while the agent winds down, and only the latches stop
// repeats. The loop returns only on SIGTERM/SIGINT (the stop channel) —
// never as a consequence of firing or rescuing, because the agent's restart
// loop would relaunch it with cleared latches and it would fire again.
type heartbeatSidecarLoop struct {
	parsed     heartbeatSidecarArgs
	markerPath string
	latchPath  string
	// authorizedEndPath is where the agent publishes its authorized end
	// time. Read on every tick: a grace extension or resubmit rewrites it
	// and the Lifetime bound moves without a sidecar restart.
	authorizedEndPath string
	supervisor        *supervisorState
	progress          *sidecarProgress
	deps              supervisorTickDeps

	agentDiedWritten bool
}

func (l *heartbeatSidecarLoop) tick(now time.Time) {
	alive := l.deps.parentAlive(l.parsed.ParentPID)
	if !alive && !l.agentDiedWritten {
		l.deps.writeAgentDied()
		l.agentDiedWritten = true
	}
	progressAt := l.progress.observe(now)
	l.deps.emit(alive, progressAt)

	// Intentional agent self-destruct: executeSelfDestruct stamps the marker
	// first. The agent owns the termination intent — the sidecar must not
	// overwrite its reason. Only a stale marker (destroy wedged on a dead
	// provider API) earns one rescue re-run, latched so it runs at most once
	// per rental, then the sidecar keeps running.
	present, rescue := observeSelfDestructMarker(l.markerPath, now, &l.supervisor.rescueIssued)
	if present {
		if rescue {
			fmt.Fprintf(os.Stderr, "heartbeat-sidecar: self-destruct marker is stale; re-running destroy command once\n")
			writeSupervisorLatch(l.latchPath, l.supervisor)
			l.deps.rescue()
		}
		return
	}

	publishedEnd, unbounded := readSupervisorAuthorizedEnd(l.authorizedEndPath)
	phase := readLocalPhaseFile(l.parsed.PhaseFile)
	retained := false
	if deadline := l.supervisor.settings.SpeculativeDeadlineUnix; deadline > 0 && now.Unix() >= deadline {
		retained = hedgeRetainedForPhase(l.parsed.R2Bucket, phase, now)
	}
	verdict := evaluateSupervisor(l.supervisor, supervisorObservation{
		phase:         phase,
		agentAlive:    alive,
		progressAt:    progressAt,
		publishedEnd:  publishedEnd,
		unbounded:     unbounded,
		hedgeRetained: retained,
	}, now)
	if verdict.fire {
		writeSupervisorLatch(l.latchPath, l.supervisor)
		l.deps.fire(verdict)
	}
}

func (l *heartbeatSidecarLoop) run(stop <-chan struct{}, ticks <-chan time.Time) {
	for {
		select {
		case <-stop:
			return
		case now := <-ticks:
			l.tick(now)
		}
	}
}

func runHeartbeatSidecar(args []string) {
	parsed, err := parseHeartbeatSidecarArgs(args)
	if err != nil {
		fmt.Fprintf(os.Stderr, "heartbeat-sidecar: %v\n", err)
		os.Exit(2)
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	var r2Status sidecarR2Status

	emit := func(agentAlive bool, progressAt time.Time) {
		// Push the minimal liveness ping FIRST so a hang in sample
		// collection (e.g. nvidia-smi blocked) does not silence the
		// only signal the reconciler trusts. The full heartbeat below
		// is best-effort.
		r2Status.put(parsed.R2Bucket, r2keys.InstanceLastSeen(parsed.InstanceID),
			strconv.FormatInt(time.Now().Unix(), 10))
		phase := readLocalPhaseFile(parsed.PhaseFile)
		sample := collectHeartbeat(phase, parsed.DiskPath)
		if !progressAt.IsZero() {
			lastProgress := progressAt.Unix()
			sample.ProgressAt = &lastProgress
			writeSupervisorProgressAt(lastProgress)
		}
		if parsed.ParentPID > 0 {
			sample = withAgentLiveness(sample, parsed.ParentPID, agentAlive)
		}
		sample.AgentFatal = readLocalTextFile(parsed.FatalFile)
		r2Status.apply(&sample)
		data, err := json.Marshal(sample)
		if err != nil {
			return
		}
		if err := r2Status.put(parsed.R2Bucket, r2keys.InstanceHeartbeat(parsed.InstanceID), string(data)); err == nil {
			r2Status.clearReportedError()
		}
	}

	// WEFT_SELF_DESTRUCT_CMD carries the provider destroy command. It lives in
	// the environment, never argv: argv is visible in `ps` and the command
	// contains a provider API key.
	selfDestructCmd := os.Getenv(selfDestructCmdEnv)
	settings := loadSupervisorSettings()
	anchor := time.Now()
	if parsed.AgentStartUnix > 0 {
		anchor = time.Unix(parsed.AgentStartUnix, 0)
	}
	supervisor := newSupervisorState(settings, anchor)
	// A previous sidecar may have fired or rescued and then crashed. Its
	// latch file outlives the process (and the log dir), so a restarted
	// sidecar inherits the one-shot latches instead of firing a second
	// destroy.
	latch := loadSupervisorLatch(supervisorLatchPath())
	supervisor.fired = latch.Fired
	supervisor.rescueIssued = latch.RescueIssued

	sidecarStart := time.Now()
	loop := &heartbeatSidecarLoop{
		parsed:            parsed,
		markerPath:        selfDestructMarkerPath(),
		latchPath:         supervisorLatchPath(),
		authorizedEndPath: supervisorAuthorizedEndPath,
		supervisor:        supervisor,
		progress:          newSidecarProgress(parsed.PhaseFile, sidecarStart),
		deps: supervisorTickDeps{
			parentAlive:    parentProcessAlive,
			writeAgentDied: func() { writeAgentDiedMarker(parsed, &r2Status) },
			emit:           emit,
			fire:           func(verdict supervisorVerdict) { fireSupervisorVerdict(parsed, selfDestructCmd, verdict) },
			rescue:         func() { reexecuteSelfDestructRescue(parsed, selfDestructCmd) },
		},
	}

	stopCh := make(chan struct{})
	go func() {
		<-stop
		close(stopCh)
	}()
	emit(parentProcessAlive(parsed.ParentPID), sidecarStart)
	ticker := time.NewTicker(heartbeatSidecarInterval)
	defer ticker.Stop()
	loop.run(stopCh, ticker.C)
}

// observeSelfDestructMarker reports the agent's self-destruct marker state.
// present means the agent owns the termination intent and no supervisor rule
// may fire this tick. rescue is true exactly once, when the marker outlived
// supervisorMarkerRescueAge: the destroy command gets a single re-run.
func observeSelfDestructMarker(markerPath string, now time.Time, rescueIssued *bool) (present bool, rescue bool) {
	if markerPath == "" {
		return false, false
	}
	fi, err := os.Stat(markerPath)
	if err != nil {
		return false, false
	}
	if !*rescueIssued && now.Sub(fi.ModTime()) > supervisorMarkerRescueAge {
		*rescueIssued = true
		return true, true
	}
	return true, false
}

// reexecuteSelfDestructRescue runs the destroy command for a stale marker
// without writing a termination intent (the agent's intent already exists).
// Guarded by the caller's rescueIssued flag so it runs at most once.
func reexecuteSelfDestructRescue(parsed heartbeatSidecarArgs, selfDestructCmd string) {
	if selfDestructCmd == "" {
		fmt.Fprintln(os.Stderr, "heartbeat-sidecar: stale self-destruct marker but no self-destruct command; nothing to re-run")
		return
	}
	executeSelfDestruct(parsed.R2Bucket, parsed.InstanceID, selfDestructCmd, nil)
}

// fireSupervisorVerdict writes the termination intent (with a bounded
// diagnostics bundle) and then runs the self-destruct command. Called at
// most once per sidecar lifetime: evaluateSupervisor latches fired.
func fireSupervisorVerdict(parsed heartbeatSidecarArgs, selfDestructCmd string, verdict supervisorVerdict) {
	fmt.Fprintf(os.Stderr, "heartbeat-sidecar: supervisor firing: %s (phase=%s reason=%s)\n",
		verdict.detail, verdict.phase, verdict.reason)
	detail := collectSupervisorDiagnostics(verdict, parsed.DiskPath)
	marker := newFailureTerminationIntent(verdict.phase, verdict.jobID, verdict.reason, detail, time.Now())
	writeTerminationIntent(parsed.R2Bucket, parsed.InstanceID, *marker)
	if selfDestructCmd == "" {
		fmt.Fprintln(os.Stderr, "heartbeat-sidecar: supervisor fired but "+selfDestructCmdEnv+" is empty; intent written, destroy skipped")
		return
	}
	executeSelfDestruct(parsed.R2Bucket, parsed.InstanceID, selfDestructCmd, marker)
}

const supervisorDiagnosticsMaxBytes = 4096

// collectSupervisorDiagnostics assembles the Detail bundle for a supervisor
// kill: the reason, phase, the wrapper log tail, a process list, and disk
// usage. Every command has a 5s timeout (commandOutput) so a hung ps or df
// cannot block the destroy. The bundle is capped at 4 KiB.
func collectSupervisorDiagnostics(verdict supervisorVerdict, diskPath string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "on-instance supervisor: %s (phase=%s", verdict.detail, verdict.phase)
	if verdict.jobID != 0 {
		fmt.Fprintf(&b, " job=%d", verdict.jobID)
	}
	b.WriteString(")\n")
	if tail := readLogLinesTail("/tmp/wrapper.log", 64*1024, 40); tail != "" {
		b.WriteString("\n== tail of /tmp/wrapper.log ==\n")
		b.WriteString(tail)
		b.WriteString("\n")
	}
	if out, err := commandOutput(5*time.Second, "ps", "-eo", "pid,etime,stat,rss,args"); err == nil {
		b.WriteString("\n== ps -eo pid,etime,stat,rss,args ==\n")
		b.WriteString(firstLines(out, 30))
		b.WriteString("\n")
	}
	dfPaths := []string{"/"}
	if diskPath != "" && diskPath != "/" {
		dfPaths = append(dfPaths, diskPath)
	}
	if out, err := commandOutput(5*time.Second, "df", append([]string{"-h"}, dfPaths...)...); err == nil {
		b.WriteString("\n== df -h ==\n")
		b.WriteString(out)
		b.WriteString("\n")
	}
	return capSupervisorDiagnostics(b.String())
}

func capSupervisorDiagnostics(s string) string {
	if len(s) <= supervisorDiagnosticsMaxBytes {
		return s
	}
	const suffix = "\n…[diagnostics truncated]"
	cut := supervisorDiagnosticsMaxBytes - len(suffix)
	truncated := s[:cut]
	// Cut on a rune boundary so a multi-byte ps/df output can't be split.
	for len(truncated) > 0 && !utf8.RuneStart(s[len(truncated)]) {
		truncated = truncated[:len(truncated)-1]
	}
	return truncated + suffix
}

// readLogLinesTail reads at most maxBytes from the end of path and returns
// the last maxLines non-empty lines. Empty string on any error.
func readLogLinesTail(path string, maxBytes int64, maxLines int) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	if int64(len(data)) > maxBytes {
		data = data[len(data)-int(maxBytes):]
	}
	return lastNonEmptyLines(string(data), maxLines)
}

func firstLines(text string, maxLines int) string {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if maxLines > 0 && len(lines) > maxLines {
		lines = lines[:maxLines]
	}
	return strings.Join(lines, "\n")
}

// loadSupervisorSettings reads the supervisor thresholds from the child's
// environment, where the agent placed them as JSON (supervisorSettingsEnv).
// A missing or unparseable value yields the zero value, which
// evaluateSupervisor treats as the documented defaults.
func loadSupervisorSettings() cloud.SupervisorSettings {
	var settings cloud.SupervisorSettings
	data := os.Getenv(supervisorSettingsEnv)
	if data == "" {
		return settings
	}
	_ = json.Unmarshal([]byte(data), &settings)
	return settings
}

// selfDestructMarkerPath is the fixed instance-level marker path, beside the
// /var/run/weft-agent-started sentinel — not in the log dir, which
// cleanLogDir wipes between jobs and which must not take a failed destroy's
// marker (and the sidecar's suppression of its own intent) down with it.
func selfDestructMarkerPath() string {
	return filepath.Join(supervisorMarkerDir, supervisorSelfDestructMarker)
}

// supervisorLatchPath is where a sidecar persists its one-shot latches, in
// supervisorMarkerDir so it survives both process crashes and cleanLogDir.
func supervisorLatchPath() string {
	return filepath.Join(supervisorMarkerDir, supervisorLatchMarker)
}

// supervisorLatch is the persisted form of the supervisor's one-shot
// latches, written when a rule fires or the stale-marker rescue runs so a
// crash-restarted sidecar inherits them.
type supervisorLatch struct {
	Fired        bool `json:"fired,omitempty"`
	RescueIssued bool `json:"rescue_issued,omitempty"`
}

// loadSupervisorLatch reads the latch file. A missing or unparseable file
// yields the zero latch.
func loadSupervisorLatch(path string) supervisorLatch {
	var latch supervisorLatch
	if path == "" {
		return latch
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return latch
	}
	_ = json.Unmarshal(data, &latch)
	return latch
}

// writeSupervisorLatch persists st's one-shot latches so a sidecar restarted
// after a crash does not fire a second destroy or rescue re-run. Best-effort:
// a lost latch at worst re-runs a destroy the previous sidecar already ran.
func writeSupervisorLatch(path string, st *supervisorState) {
	if path == "" {
		return
	}
	data, err := json.Marshal(supervisorLatch{Fired: st.fired, RescueIssued: st.rescueIssued})
	if err != nil {
		return
	}
	_ = os.WriteFile(path, data, 0o644)
}

// writeSupervisorAuthorizedEnd publishes the agent's current authorized end
// time for the sidecar's Lifetime rule. Atomic (temp file + rename) so the
// sidecar's tick never reads a half-written value. Best-effort: a lost
// publication at worst leaves the sidecar on the static fallback bound,
// which is the pre-publication behavior. A zero time publishes nothing.
func writeSupervisorAuthorizedEnd(end time.Time) {
	if end.IsZero() {
		return
	}
	publishSupervisorAuthorizedEnd(strconv.FormatInt(end.Unix(), 10))
}

// supervisorUnboundedEnd is the authorized-end value meaning "no lifetime
// bound right now".
const supervisorUnboundedEnd = "unbounded"

// writeSupervisorUnboundedEnd publishes that the rental currently has no
// authorized end (see supervisorObservation.unbounded).
func writeSupervisorUnboundedEnd() {
	publishSupervisorAuthorizedEnd(supervisorUnboundedEnd)
}

func publishSupervisorAuthorizedEnd(value string) {
	path := supervisorAuthorizedEndPath
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "publish authorized end: %v\n", err)
		return
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(path)+".*")
	if err != nil {
		fmt.Fprintf(os.Stderr, "publish authorized end: %v\n", err)
		return
	}
	_, writeErr := tmp.WriteString(value)
	if closeErr := tmp.Close(); writeErr == nil {
		writeErr = closeErr
	}
	if writeErr == nil {
		writeErr = os.Rename(tmp.Name(), path)
	}
	if writeErr != nil {
		_ = os.Remove(tmp.Name())
		fmt.Fprintf(os.Stderr, "publish authorized end: %v\n", writeErr)
	}
}

// readSupervisorAuthorizedEnd returns the authorized end time the agent
// published, or zero when the file is absent, unreadable, or malformed —
// the caller falls back to MaxLifetimeSeconds. Empty path reads nothing.
func readSupervisorAuthorizedEnd(path string) (end time.Time, unbounded bool) {
	if path == "" {
		return time.Time{}, false
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return time.Time{}, false
	}
	text := strings.TrimSpace(string(data))
	if text == supervisorUnboundedEnd {
		return time.Time{}, true
	}
	sec, err := strconv.ParseInt(text, 10, 64)
	if err != nil || sec <= 0 {
		return time.Time{}, false
	}
	return time.Unix(sec, 0), false
}

func writeAgentDiedMarker(parsed heartbeatSidecarArgs, r2Status *sidecarR2Status) {
	marker := agentDiedMarker{
		Ts:        time.Now().Unix(),
		Phase:     readLocalPhaseFile(parsed.PhaseFile),
		DmesgTail: readDmesgTail(agentDiedDmesgLines),
	}
	data, err := json.Marshal(marker)
	if err != nil {
		return
	}
	r2Status.put(parsed.R2Bucket, r2keys.InstanceAgentDied(parsed.InstanceID), string(data))
}

func readDmesgTail(maxLines int) string {
	out, err := exec.Command("dmesg", "--time-format=iso").Output()
	if err != nil {
		out, err = exec.Command("dmesg").Output()
		if err != nil {
			return ""
		}
	}
	return lastNonEmptyLines(string(out), maxLines)
}

func lastNonEmptyLines(text string, maxLines int) string {
	lines := strings.Split(strings.TrimSpace(text), "\n")
	if maxLines <= 0 || len(lines) == 0 {
		return ""
	}
	if len(lines) > maxLines {
		lines = lines[len(lines)-maxLines:]
	}
	return strings.Join(lines, "\n")
}

func parseHeartbeatSidecarArgs(args []string) (heartbeatSidecarArgs, error) {
	var parsed heartbeatSidecarArgs
	for _, arg := range args {
		switch {
		case strings.HasPrefix(arg, "--r2-bucket="):
			parsed.R2Bucket = arg[len("--r2-bucket="):]
		case strings.HasPrefix(arg, "--instance-id="):
			id, err := strconv.ParseInt(arg[len("--instance-id="):], 10, 64)
			if err != nil {
				return parsed, fmt.Errorf("invalid --instance-id: %w", err)
			}
			parsed.InstanceID = id
		case strings.HasPrefix(arg, "--disk-path="):
			parsed.DiskPath = arg[len("--disk-path="):]
		case strings.HasPrefix(arg, "--phase-file="):
			parsed.PhaseFile = arg[len("--phase-file="):]
		case strings.HasPrefix(arg, "--fatal-file="):
			parsed.FatalFile = arg[len("--fatal-file="):]
		case strings.HasPrefix(arg, "--agent-start-unix="):
			v, err := strconv.ParseInt(arg[len("--agent-start-unix="):], 10, 64)
			if err != nil {
				return parsed, fmt.Errorf("invalid --agent-start-unix: %w", err)
			}
			parsed.AgentStartUnix = v
		case strings.HasPrefix(arg, "--parent-pid="):
			pid, err := strconv.Atoi(arg[len("--parent-pid="):])
			if err != nil {
				return parsed, fmt.Errorf("invalid --parent-pid: %w", err)
			}
			parsed.ParentPID = pid
		default:
			return parsed, fmt.Errorf("unknown flag: %s", arg)
		}
	}
	if parsed.R2Bucket == "" {
		return parsed, fmt.Errorf("required: --r2-bucket")
	}
	if parsed.InstanceID <= 0 {
		return parsed, fmt.Errorf("required: --instance-id")
	}
	if parsed.DiskPath == "" {
		parsed.DiskPath = "/"
	}
	return parsed, nil
}

// heartbeatSidecarCmd builds the sidecar's exec.Cmd. The self-destruct
// command and the supervisor thresholds travel in the environment, never in
// argv (the command holds a provider API key, and argv is visible in `ps`).
func heartbeatSidecarCmd(exe string, args heartbeatSidecarArgs) *exec.Cmd {
	cmd := exec.Command(exe,
		"heartbeat-sidecar",
		"--r2-bucket="+args.R2Bucket,
		fmt.Sprintf("--instance-id=%d", args.InstanceID),
		"--disk-path="+args.DiskPath,
		"--phase-file="+args.PhaseFile,
		"--fatal-file="+args.FatalFile,
		fmt.Sprintf("--parent-pid=%d", args.ParentPID),
		fmt.Sprintf("--agent-start-unix=%d", args.AgentStartUnix),
	)
	cmd.Env = append(os.Environ(), selfDestructCmdEnv+"="+args.SelfDestructCmd)
	if data, err := json.Marshal(args.Identity); err == nil {
		cmd.Env = append(cmd.Env, terminationIdentityEnv+"="+string(data))
	}
	if data, err := json.Marshal(args.Supervisor); err == nil {
		cmd.Env = append(cmd.Env, supervisorSettingsEnv+"="+string(data))
	}
	return cmd
}

// sidecarCmdBuilder builds the sidecar's exec.Cmd. It is a variable so tests
// can substitute a stub executable for the real agent binary.
var sidecarCmdBuilder = heartbeatSidecarCmd

// startHeartbeatSidecarProcess launches the heartbeat sidecar and returns a
// stop function. If the sidecar exits while the agent is still running (i.e.
// not because the returned stop function was called), it is restarted, at
// most maxSidecarRestarts times, minSidecarRestartDelay apart, with each
// restart logged to the ops log.
func startHeartbeatSidecarProcess(r2Bucket string, instanceID int64, diskPath, phaseFile, fatalFile string, settings cloud.SupervisorSettings, selfDestructCmd string, agentStart time.Time) func() {
	exe, err := os.Executable()
	if err != nil {
		fmt.Fprintf(os.Stderr, "start heartbeat sidecar: %v\n", err)
		return func() {}
	}

	args := heartbeatSidecarArgs{
		R2Bucket:        r2Bucket,
		InstanceID:      instanceID,
		DiskPath:        diskPath,
		PhaseFile:       phaseFile,
		FatalFile:       fatalFile,
		ParentPID:       os.Getpid(),
		AgentStartUnix:  agentStart.Unix(),
		Supervisor:      settings,
		SelfDestructCmd: selfDestructCmd,
		Identity:        nativeTerminationIdentity,
	}

	state := newSidecarProcessState()
	fatalAgentGo("heartbeat-sidecar-wait", func() {
		defer state.exit()
		restarts := 0
		for {
			cmd := sidecarCmdBuilder(exe, args)
			cmd.Stdout = os.Stderr
			cmd.Stderr = os.Stderr
			if err := cmd.Start(); err != nil {
				fmt.Fprintf(os.Stderr, "start heartbeat sidecar: %v\n", err)
				return
			}
			if !state.register(cmd) {
				// Stop raced the restart: it already observed a nil current
				// process and is waiting on waitExit. Kill the child we just
				// started so nothing is left running, then release stop.
				_ = cmd.Process.Kill()
				_ = cmd.Wait()
				return
			}
			err := cmd.Wait()
			state.clearCurrent()
			if state.isStopped() {
				return
			}
			if restarts >= maxSidecarRestarts {
				oplog.Log(oplog.OpPhaseTransition,
					oplog.WithDetailf("heartbeat sidecar exited (%v); giving up after %d restarts", err, restarts))
				return
			}
			restarts++
			oplog.Log(oplog.OpPhaseTransition,
				oplog.WithDetailf("heartbeat sidecar exited unexpectedly (%v); restarting (%d/%d) in %s",
					err, restarts, maxSidecarRestarts, minSidecarRestartDelay))
			for waited := time.Duration(0); waited < minSidecarRestartDelay; waited += minSidecarRestartDelayStep {
				if state.isStopped() {
					return
				}
				time.Sleep(minSidecarRestartDelayStep)
			}
		}
	})

	return func() {
		state.markStopped()
		cmd := state.current()
		if cmd == nil || cmd.Process == nil {
			<-state.waitExit()
			return
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		select {
		case <-state.waitExit():
		case <-time.After(2 * time.Second):
			_ = cmd.Process.Kill()
			<-state.waitExit()
		}
	}
}

// sidecarProcessState coordinates the restart loop with the stop function.
// done is closed when the monitor goroutine exits.
type sidecarProcessState struct {
	mu      sync.Mutex
	cmd     *exec.Cmd
	stopped bool
	done    chan struct{}
}

func newSidecarProcessState() *sidecarProcessState {
	return &sidecarProcessState{done: make(chan struct{})}
}

// register records cmd as the current sidecar process, under the same mutex
// stop uses. It returns false when stop was requested first: the caller must
// kill the just-started process and return, so stop — which is waiting on
// waitExit having observed no current process — returns in bounded time in
// every interleaving.
func (s *sidecarProcessState) register(cmd *exec.Cmd) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.stopped {
		return false
	}
	s.cmd = cmd
	return true
}

func (s *sidecarProcessState) clearCurrent() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cmd = nil
}

func (s *sidecarProcessState) current() *exec.Cmd {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cmd
}

func (s *sidecarProcessState) markStopped() {
	s.mu.Lock()
	s.stopped = true
	s.mu.Unlock()
}

func (s *sidecarProcessState) isStopped() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.stopped
}

func (s *sidecarProcessState) waitExit() <-chan struct{} { return s.done }

func (s *sidecarProcessState) exit() { close(s.done) }

func writeLocalPhaseFile(path, phase string) {
	if path == "" {
		return
	}
	_ = os.WriteFile(path, []byte(phase+"\n"), 0o644)
}

func readLocalPhaseFile(path string) string {
	return readLocalTextFile(path)
}

func readLocalTextFile(path string) string {
	if path == "" {
		return ""
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(data))
}

func parentProcessAlive(pid int) bool {
	if pid <= 0 {
		return true
	}
	if os.Getppid() != pid {
		return false
	}
	err := syscall.Kill(pid, 0)
	return err == nil || err == syscall.EPERM
}

// supervisorProgressAtMarker holds the sidecar's latest progress_at (unix
// seconds). The agent's own heartbeat reporter writes the same R2 key as the
// sidecar, and reads this file so both writers carry progress_at; otherwise
// the stored heartbeat alternates between samples with and without it, and the
// reconciler's pre-command rule would act on whichever writer ran last.
const supervisorProgressAtMarker = "weft-supervisor-progress-at"

func supervisorProgressAtPath() string {
	return filepath.Join(supervisorMarkerDir, supervisorProgressAtMarker)
}

func writeSupervisorProgressAt(unix int64) {
	_ = os.WriteFile(supervisorProgressAtPath(), []byte(strconv.FormatInt(unix, 10)), 0o644)
}

// readSupervisorProgressAt returns the sidecar's latest progress_at, or nil
// when there is none to report.
func readSupervisorProgressAt() *int64 {
	data, err := os.ReadFile(supervisorProgressAtPath())
	if err != nil {
		return nil
	}
	v, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
	if err != nil || v <= 0 {
		return nil
	}
	return &v
}
