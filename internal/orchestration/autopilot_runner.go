package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloudproviders"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/processguard"
	"github.com/osteele/weft/internal/sysload"
	"github.com/osteele/weft/internal/util"
)

// Coarse, observable, externally-controllable layer above the per-scope
// auto_leases. Ensures only one autopilot pass runs at a time across all
// processes sharing a database, and exposes a sticky `paused` flag. See
// specs/campaign-lifecycle.allium § Autopilot singleton state.

const AutopilotPassStaleAfter = 30 * time.Second

// AutopilotPassStaleAfterNow is AutopilotPassStaleAfter stretched by the
// current load. Heartbeats are SQLite writes, which stall behind lock
// contention and CPU starvation, so a fixed bound reads a loaded but live
// runner as stale.
func AutopilotPassStaleAfterNow() time.Duration {
	return sysload.ScaleBudget(AutopilotPassStaleAfter)
}

// autopilotRunnerProcessState reports whether the runner recorded on a stale
// claim is still the same program. A pid that exists but now runs a program
// with a different name was reused after the runner died, so the claim is
// free; a pid whose executable cannot be read stays alive, because failing to
// look is not evidence of death.
func autopilotRunnerProcessState(pid int, recorded db.BinaryIdentity) db.RunnerProcessState {
	if !util.IsProcessAlive(pid) {
		return db.RunnerProcessGone
	}
	if recorded.Path == "" {
		return db.RunnerProcessAlive
	}
	executable, ok := util.ProcessExecutable(pid)
	if !ok {
		return db.RunnerProcessAlive
	}
	if filepath.Base(executable) != filepath.Base(recorded.Path) {
		return db.RunnerProcessGone
	}
	return db.RunnerProcessAlive
}

const autopilotHeartbeatInterval = 5 * time.Second

// Bounds for the runner's reserved-connection lifecycle. Claiming and
// releasing must never wait unbounded on the database, and Release must never
// wait unbounded for the stopped heartbeat goroutine. Heartbeats themselves
// keep retrying through lock contention until Release cancels them, matching
// the previous keep-heartbeating behavior; stop cancellation bounds them.
const (
	autopilotDBOpTimeout       = 5 * time.Second
	autopilotHeartbeatStopWait = 5 * time.Second
)

// Cooldowns between autopilot passes; shared by every runner (TUI and CLI)
// so dispatch policy is defined once.
const (
	AutopilotCooldownProgress = 5 * time.Second
	AutopilotCooldownIdle     = 30 * time.Second
	AutopilotCooldownBlocked  = 30 * time.Second
	AutopilotCooldownError    = 60 * time.Second
	AutopilotCooldownContend  = 15 * time.Second
)

var ErrAutopilotPaused = errors.New("autopilot is paused")
var ErrAutopilotBusy = errors.New("autopilot pass is in progress on another runner")

var ensureCurrentBinary = processguard.EnsureCurrentBinary

type AutopilotRunnerOptions struct {
	// IgnorePaused claims the singleton pass slot even when the sticky
	// autopilot pause flag is set. Use only for explicit manual actions that
	// must avoid racing autopilot without toggling its paused state.
	IgnorePaused bool
}

type AutopilotBusyError struct {
	Existing *db.AutopilotState
}

func (e *AutopilotBusyError) Error() string {
	if e == nil || e.Existing == nil {
		return ErrAutopilotBusy.Error()
	}
	label := e.Existing.ActiveRunnerLabel
	if label == "" {
		label = "another runner"
	}
	elapsed := ""
	if !e.Existing.PassStartedAt.IsZero() {
		elapsed = fmt.Sprintf(" for %s", time.Since(e.Existing.PassStartedAt).Truncate(time.Second))
	}
	host := ""
	if e.Existing.ActiveRunnerHost != "" {
		host = " on " + e.Existing.ActiveRunnerHost
	}
	return fmt.Sprintf("%s%s%s", label, host, elapsed)
}

func (e *AutopilotBusyError) Unwrap() error {
	return ErrAutopilotBusy
}

// AutopilotRunner claims the singleton autopilot pass slot, heartbeats while a
// pass runs, and releases on completion.
//
// Between TryAcquire and Release the runner pins one connection from the
// caller-provided pool (db.ReserveAutopilotConn) and uses it for the claim,
// every heartbeat, and the release. Unrelated reads that occupy the rest of
// the pool therefore cannot stall the liveness writes, and a pass is never
// announced as acquired without that capacity secured.
type AutopilotRunner struct {
	database *sql.DB
	pid      int
	label    string
	host     string
	opts     AutopilotRunnerOptions

	mu        sync.Mutex
	holding   bool
	hbCancel  context.CancelFunc
	doneHB    chan struct{}
	hbConn    *sql.Conn
	hbRestore func() error
	hbErr     error

	// Injectable timing bounds for tests in this package. Set them only
	// between construction and TryAcquire.
	heartbeatInterval time.Duration // tick between heartbeats
	opTimeout         time.Duration // bound for reserve, claim, and release DB waits
	heartbeatStopWait time.Duration // Release's bound waiting for the stopped heartbeat goroutine
}

func NewAutopilotRunner(database *sql.DB, label string) *AutopilotRunner {
	return NewAutopilotRunnerWithOptions(database, label, AutopilotRunnerOptions{})
}

func NewAutopilotRunnerWithOptions(database *sql.DB, label string, opts AutopilotRunnerOptions) *AutopilotRunner {
	host, _ := os.Hostname()
	return &AutopilotRunner{
		database:          database,
		pid:               os.Getpid(),
		label:             label,
		host:              host,
		opts:              opts,
		heartbeatInterval: autopilotHeartbeatInterval,
		opTimeout:         autopilotDBOpTimeout,
		heartbeatStopWait: autopilotHeartbeatStopWait,
	}
}

func (r *AutopilotRunner) opBound() time.Duration {
	if r.opTimeout > 0 {
		return r.opTimeout
	}
	return autopilotDBOpTimeout
}

func (r *AutopilotRunner) stopWaitBound() time.Duration {
	if r.heartbeatStopWait > 0 {
		return r.heartbeatStopWait
	}
	return autopilotHeartbeatStopWait
}

// TryAcquire claims the pass slot. It returns ErrAutopilotPaused,
// ErrAutopilotBusy, or processguard.ErrBinaryChanged without holding the slot.
// On success, the caller MUST call Release.
//
// Before the claim, one pool connection is reserved for the runner's exclusive
// liveness writes. At least one other connection must remain available to the
// pass body. If capacity cannot be secured within opTimeout, or the claim fails,
// the reservation is returned and the slot is not announced as acquired.
func (r *AutopilotRunner) TryAcquire() error {
	if r == nil || r.database == nil {
		return nil
	}
	if err := ensureCurrentBinary(); err != nil {
		return err
	}
	if r.database.Stats().MaxOpenConnections == 1 {
		return errors.New("autopilot requires capacity for both a liveness connection and pass work")
	}
	ctx, cancel := context.WithTimeout(context.Background(), r.opBound())
	defer cancel()
	conn, restoreBusy, err := db.ReserveAutopilotConn(ctx, r.database)
	if err != nil {
		return err
	}
	// Every failure past this point must return the reservation to the pool.
	claimed, paused, existing, err := db.TryClaimAutopilotPassOnConn(
		ctx,
		conn,
		r.pid,
		r.label,
		r.host,
		AutopilotPassStaleAfterNow(),
		processguard.CurrentBinaryIdentity(),
		db.AutopilotClaimOptions{IgnorePaused: r.opts.IgnorePaused, RunnerProcessState: autopilotRunnerProcessState},
	)
	if err != nil || paused || !claimed {
		abandonReservation(conn, restoreBusy)
		switch {
		case err != nil:
			return err
		case paused:
			return ErrAutopilotPaused
		default:
			return &AutopilotBusyError{Existing: existing}
		}
	}

	hbCtx, hbCancel := context.WithCancel(context.Background())
	r.mu.Lock()
	r.holding = true
	r.hbConn = conn
	r.hbRestore = restoreBusy
	r.hbCancel = hbCancel
	r.hbErr = nil
	r.doneHB = make(chan struct{})
	go r.heartbeatLoop(hbCtx, r.doneHB, conn)
	r.mu.Unlock()
	return nil
}

// abandonReservation returns a reserved connection to the pool after a failed
// acquisition. A failed pragma restore marks the connection bad (see
// ReserveAutopilotConn), so only the Close result is worth keeping.
func abandonReservation(conn *sql.Conn, restoreBusy func() error) {
	if restoreBusy != nil {
		_ = restoreBusy()
	}
	_ = conn.Close()
}

func (r *AutopilotRunner) heartbeatLoop(ctx context.Context, done chan<- struct{}, conn *sql.Conn) {
	defer close(done)
	interval := r.heartbeatInterval
	if interval <= 0 {
		interval = autopilotHeartbeatInterval
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		err := db.HeartbeatAutopilotPassOnConn(ctx, conn, r.pid)
		if err != nil {
			// Slot taken or DB error — stop refreshing; Release becomes a
			// no-op on the slot it no longer owns. An error after our own
			// cancellation (including a driver interrupt of the in-flight
			// statement) is a consequence of the stop, not a genuine loss.
			if ctx.Err() == nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				r.mu.Lock()
				r.hbErr = err
				r.mu.Unlock()
			}
			return
		}
	}
}

// Release stops the heartbeat, waits boundedly for it, then clears the slot on
// the reserved connection. The heartbeat is canceled first so no heartbeat can
// follow the release write, and the release UPDATE stays conditioned on our
// pid so a displaced runner never clears another owner's slot. A genuine
// heartbeat loss or error, a release that could not commit within opTimeout,
// or a heartbeat goroutine that misses its stop deadline is propagated rather
// than reported as a clean release.
func (r *AutopilotRunner) Release(duration time.Duration, summary string, passErr error) error {
	if r == nil || r.database == nil {
		return nil
	}
	r.mu.Lock()
	holding := r.holding
	conn := r.hbConn
	restoreBusy := r.hbRestore
	cancelHB := r.hbCancel
	done := r.doneHB
	r.holding = false
	r.hbConn = nil
	r.hbRestore = nil
	r.hbCancel = nil
	r.doneHB = nil
	r.mu.Unlock()
	if !holding {
		return nil
	}

	// Cancel an in-flight heartbeat write or lock wait before clearing the
	// slot. With the busy handler disabled on the reserved connection, a lock
	// wait ends at the current retry boundary.
	if cancelHB != nil {
		cancelHB()
	}
	if done != nil {
		timer := time.NewTimer(r.stopWaitBound())
		select {
		case <-done:
			timer.Stop()
		case <-timer.C:
			// The connection is still in use. Do not wait on its mutex or
			// return it to the pool while a driver operation is outstanding.
			// Dispose of it once the canceled heartbeat actually exits.
			go func() {
				<-done
				abandonReservation(conn, restoreBusy)
			}()
			return errors.New("autopilot heartbeat did not stop before its deadline; pass release unconfirmed")
		}
	}
	r.mu.Lock()
	hbErr := r.hbErr
	r.hbErr = nil
	r.mu.Unlock()

	releaseErr := error(nil)
	if conn != nil {
		ctx, cancelCtx := context.WithTimeout(context.Background(), r.opBound())
		defer cancelCtx()
		releaseErr = db.ReleaseAutopilotPassOnConn(ctx, conn, r.pid, duration, summary, passErr, AutopilotPassErrorKind(passErr))
		if restoreBusy != nil {
			if err := restoreBusy(); err != nil {
				releaseErr = errors.Join(releaseErr, err)
			}
		}
		if err := conn.Close(); err != nil && !errors.Is(err, sql.ErrConnDone) {
			releaseErr = errors.Join(releaseErr, err)
		}
	}
	return errors.Join(releaseErr, hbErr)
}

// RunGroupedAutoPilotPassGated wraps RunGroupedAutoPilotPass with the global
// pause/active-runner gate. On ErrAutopilotPaused or ErrAutopilotBusy the
// inner pass is not run. needs comes from the calling loop: a sustained
// runner passes campaign.ObserveNeeds with the observer it owns (the
// AutopilotRunner built here lives for one pass and cannot own one).
func RunGroupedAutoPilotPassGated(ctx context.Context, database *sql.DB, scopedJobs []*db.Job, label string, needs campaign.NeedsSource) (result *GroupedAutoPilotResult, err error) {
	return RunGroupedAutoPilotPassGatedWithOptions(ctx, database, scopedJobs, label, AutopilotRunnerOptions{}, needs)
}

func RunGroupedAutoPilotPassGatedWithOptions(ctx context.Context, database *sql.DB, scopedJobs []*db.Job, label string, opts AutopilotRunnerOptions, needs campaign.NeedsSource) (result *GroupedAutoPilotResult, err error) {
	runner := NewAutopilotRunnerWithOptions(database, label, opts)
	if err := runner.TryAcquire(); err != nil {
		return nil, err
	}
	started := time.Now()
	defer func() {
		err = errors.Join(err, runner.Release(time.Since(started), summarizeAutoPilotResult(result), err))
	}()

	cfg, cfgErr := config.Load()
	var plannerOptions campaign.PlanOptions
	if cfgErr == nil {
		plannerOptions, err = autoPilotPlannerOptions(ctx, database, cfg, scopedJobs)
		if err != nil {
			return nil, fmt.Errorf("prepare placement offers: %w", err)
		}
	}
	if cfgErr != nil {
		result, err = RunGroupedAutoPilotPass(ctx, database, scopedJobs, needs)
	} else {
		result, err = runGroupedAutoPilotPassWithOptions(ctx, database, scopedJobs, plannerOptions, needs)
	}
	return result, err
}

func summarizeAutoPilotResult(r *GroupedAutoPilotResult) string {
	if r == nil {
		return ""
	}
	return fmt.Sprintf("placed=%d rebalanced=%d reuse_filled=%d launched=%d blocked=%d",
		r.Placed, r.Rebalanced, r.ReuseFilled, r.Launched, AutoPilotBlockedReasonCount(r.BlockedReasons))
}

// IsAutopilotPaused is a single-column read for callers (e.g. watch_tui) that
// don't take the full pass lock but still want to short-circuit when paused.
func IsAutopilotPaused(database *sql.DB) (bool, error) {
	return db.IsAutopilotPaused(database)
}

// AutopilotPassErrorKind classifies the error an autopilot pass returned, so
// displays can distinguish a provider problem from an internal failure
// without parsing the message.
func AutopilotPassErrorKind(err error) string {
	switch {
	case err == nil:
		return ""
	case errors.Is(err, cloudproviders.ErrProvidersUnavailable):
		return db.AutopilotPassErrorProviderUnavailable
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return db.AutopilotPassErrorCanceled
	default:
		return db.AutopilotPassErrorInternal
	}
}
