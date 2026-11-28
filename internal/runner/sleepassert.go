package runner

import (
	"fmt"
	"log/slog"
	"os/exec"
	"sync"
	"syscall"
	"time"
)

// Active native attempts share one platform idle-sleep assertion from setup
// through command completion. Darwin uses an owned caffeinate process tied to
// the runner PID. Each handle belongs to one manager generation, so releases
// from a shut-down incarnation cannot affect a subsequent attempt.

// sleepAssertionStopGrace bounds the wait for the holder to exit after SIGTERM
// and the wait for its reap after SIGKILL. A release therefore never blocks
// longer than twice this bound.
const sleepAssertionStopGrace = 2 * time.Second

// SleepAssertionHelperStart supplies an unstarted, owned assertion-holder
// command. Nil selects /usr/bin/caffeinate on Darwin and no holder elsewhere.
// Install an override before starting runners; do not change it while attempts
// are active.
var SleepAssertionHelperStart func() (*exec.Cmd, error)

// sleepAssertionManager owns the platform sleep assertion shared by every
// active attempt of one runner process.
type sleepAssertionManager struct {
	// refs counts the attempts currently holding the assertion. helper is
	// non-nil while a holder process backs them.
	mu         sync.Mutex
	refs       int
	generation uint64
	helper     *sleepAssertionProcess

	// stopGrace bounds holder termination; zero selects the package default.
	stopGrace time.Duration
}

func newSleepAssertionManager() *sleepAssertionManager {
	if !sleepAssertionSupported && SleepAssertionHelperStart == nil {
		return nil
	}
	return &sleepAssertionManager{stopGrace: sleepAssertionStopGrace}
}

// acquire registers one active attempt and makes sure a live holder backs the
// assertion. The caller owns the returned handle through the attempt's end and
// must release it exactly once. A nil handle means the attempt runs without an
// assertion: either the platform has no mechanism, or starting the holder
// failed. That failure is reported on slog and in the job's log (logPath) —
// protection is never silently claimed.
func (m *sleepAssertionManager) acquire(jobID int64, logPath string) *sleepAssertionHandle {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if !m.ensureHelperLocked(jobID, logPath) {
		return nil
	}
	m.refs++
	return &sleepAssertionHandle{m: m, generation: m.generation}
}

// ensureHelperLocked starts a holder when none is running, replacing a holder
// that was observed to have exited early. Caller holds m.mu.
func (m *sleepAssertionManager) ensureHelperLocked(jobID int64, logPath string) bool {
	if m.helper != nil {
		select {
		case <-m.helper.done:
			slog.Warn("idle-sleep assertion holder exited early; restarting",
				"component", "runner", "job_id", jobID, "error", m.helper.waitErr)
			m.helper = nil
		default:
			return true
		}
	}
	start := SleepAssertionHelperStart
	if start == nil {
		start = prepareSleepAssertionHelper
	}
	cmd, err := start()
	if err == nil {
		err = cmd.Start()
	}
	if err != nil {
		slog.Warn("idle-sleep assertion unavailable; active work may be suspended by host idle sleep",
			"component", "runner", "job_id", jobID, "error", err)
		appendSetupLog(logPath, []byte(fmt.Sprintf("weft: idle-sleep assertion unavailable: %v\n", err)))
		return false
	}
	m.helper = newSleepAssertionProcess(m, cmd)
	appendSetupLog(logPath, []byte(fmt.Sprintf("weft: idle-sleep assertion held (pid %d)\n", cmd.Process.Pid)))
	return true
}

// releaseRef drops a share in its owning generation. The last current share
// stops and reaps the holder with bounded cleanup.
func (m *sleepAssertionManager) releaseRef(generation uint64) {
	m.mu.Lock()
	if generation != m.generation {
		m.mu.Unlock()
		return
	}
	if m.refs > 0 {
		m.refs--
	}
	if m.refs > 0 {
		m.mu.Unlock()
		return
	}
	helper := m.helper
	m.helper = nil
	m.refs = 0
	m.mu.Unlock()
	if helper != nil {
		helper.stop(m.stopGrace)
	}
}

// stopHelper releases the owned process before re-exec while retaining shares
// for a failed exec. A new incarnation reacquires from its persisted running
// state; caffeinate's PID tether alone cannot distinguish an exec.
func (m *sleepAssertionManager) stopHelper() {
	if m == nil {
		return
	}
	m.mu.Lock()
	helper := m.helper
	m.helper = nil
	m.mu.Unlock()
	if helper != nil {
		helper.stop(m.stopGrace)
	}
}

// rearm re-establishes the holder after stopHelper when attempts still hold
// shares (a failed re-exec). Best effort: a failure logs the same diagnostic
// as acquire.
func (m *sleepAssertionManager) rearm() {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.refs <= 0 {
		return
	}
	m.ensureHelperLocked(0, "")
}

// shutdown releases every remaining share and reaps the holder. Runners call
// it on the way out so the assertion never outlives the agent process; the
// darwin holder is additionally pinned to the runner pid, so even a hard kill
// cannot leave it behind.
func (m *sleepAssertionManager) shutdown() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.generation++
	m.refs = 0
	helper := m.helper
	m.helper = nil
	m.mu.Unlock()
	if helper != nil {
		helper.stop(m.stopGrace)
	}
}

// sleepAssertionHandle is one attempt's share of the manager's assertion.
type sleepAssertionHandle struct {
	m          *sleepAssertionManager
	generation uint64
	once       sync.Once
}

// release drops this attempt's share. Nil-safe and idempotent; the last
// release stops and reaps the holder with bounded cleanup.
func (h *sleepAssertionHandle) release() {
	if h == nil {
		return
	}
	h.once.Do(func() { h.m.releaseRef(h.generation) })
}

// sleepAssertionProcess is one owned holder process. The manager keeps the
// exec handle: termination signals exactly this process and reaping happens
// through cmd.Wait() in the reaper goroutine.
type sleepAssertionProcess struct {
	m       *sleepAssertionManager
	cmd     *exec.Cmd
	done    chan struct{} // closed by the reaper goroutine after Wait returns
	waitErr error         // valid once done is closed
}

func newSleepAssertionProcess(m *sleepAssertionManager, cmd *exec.Cmd) *sleepAssertionProcess {
	p := &sleepAssertionProcess{m: m, cmd: cmd, done: make(chan struct{})}
	go func() {
		p.waitErr = cmd.Wait()
		close(p.done)
		p.reportEarlyExit()
	}()
	return p
}

// stop terminates the holder: SIGTERM first, then SIGKILL once the bounded
// grace expires, and always reaps. It returns after the process is gone or
// twice the grace has elapsed; the reaper goroutine finishes the reap
// regardless.
func (p *sleepAssertionProcess) stop(grace time.Duration) {
	if grace <= 0 {
		grace = sleepAssertionStopGrace
	}
	_ = p.cmd.Process.Signal(syscall.SIGTERM)
	select {
	case <-p.done:
		return
	case <-time.After(grace):
	}
	_ = p.cmd.Process.Kill()
	select {
	case <-p.done:
	case <-time.After(grace):
	}
}

// reportEarlyExit warns when the holder died while attempts still hold it, so
// lost protection is never silent. A deliberately stopped holder has already
// been removed from the manager before its Wait returns, so it does not warn.
func (p *sleepAssertionProcess) reportEarlyExit() {
	if p.m == nil {
		return
	}
	p.m.mu.Lock()
	early := p.m.helper == p && p.m.refs > 0
	refs := p.m.refs
	p.m.mu.Unlock()
	if early {
		slog.Warn("idle-sleep assertion holder exited while attempts still hold it; protection is lost until the next acquisition",
			"component", "runner", "held_by", refs, "error", p.waitErr)
	}
}
