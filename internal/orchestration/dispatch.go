package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
)

// Autopilot dispatch policy, shared by every runner (headless `weft autopilot
// run`, the daemon, and the TUI). The runners differ in how they wait — a
// blocking loop, a bubbletea tick — but they must agree on *when* another pass
// is worth running, so that decision lives here and only here.
//
// The policy has two halves:
//
//   - ClassifyPass turns a finished pass into an outcome and a cooldown.
//   - TimerRunsPass decides whether the cooldown expiring is by itself a
//     reason to replan, or whether the runner should keep waiting for an
//     observed state change instead.
//
// Replanning unchanged state costs provider API calls and log noise and
// produces the same answer, so the default for a pass that changed nothing is
// to wait for evidence. The exceptions are blockers no local write announces:
// the rental market moving, and a retry backoff elapsing. blockreason.Recheck
// tells the two apart, because they deserve different cadences.
//
// Underneath both halves sits planning liveness: PlanningLiveness holds the
// instant by which the next real planning pass is due, anchored to the last
// one rather than to the start of whichever wait is in progress. Runners that
// wake for other reasons — the daemon's sync cadence — therefore cannot
// postpone planning by waking often.

// PassOutcome is the classification of a finished autopilot pass. The string
// values are also the JSON contract emitted by `weft autopilot run --json`.
type PassOutcome string

const (
	OutcomeProgress PassOutcome = "progress"
	OutcomeIdle     PassOutcome = "idle"
	OutcomeBlocked  PassOutcome = "blocked"
	OutcomeError    PassOutcome = "error"
	OutcomePaused   PassOutcome = "paused"
	OutcomeBusy     PassOutcome = "busy"

	// The blocked refinements carry the typed recheck need ClassifyPass
	// derived from the pass's verdicts, so TimerRunsPass decides the timer
	// without re-parsing reason strings. OutcomeBlocked itself is the
	// fallback when no typed need was computed; its cooldown still varies
	// with the string classification, but the outcome value stays "blocked".
	OutcomeBlockedMarket   PassOutcome = "blocked-market"
	OutcomeBlockedDeadline PassOutcome = "blocked-deadline"
	OutcomeBlockedNone     PassOutcome = "blocked-none"
)

// AutopilotCooldownBackoff is the recheck interval for a pass blocked only on
// retry backoffs. Such a pass is waiting out a local deadline, not watching the
// market, and a recheck that lands before the deadline costs a provider offer
// fetch (the offer snapshot cache is far shorter than this) to re-derive the
// same answer.
//
// It is calibrated against the schedule in internal/retrypolicy, currently
// 15s/30s/60s/2m: long enough that a job cycling through the schedule is
// rechecked a couple of times rather than a dozen, and short enough that it
// never exceeds the longest backoff it is waiting on — a recheck interval above
// that would make every backoff expire into a wait. TestBackoffCooldownFits
// pins that relationship, so lengthening the retry schedule prompts a revisit.
const AutopilotCooldownBackoff = 60 * time.Second

// AutopilotQuietBackstop bounds how long a runner will go without a planning
// pass while its change detection reports nothing actionable. Change detection
// is not provably complete — host inventory lives in YAML outside the
// database, and a missed filesystem event is silent — so a long backstop
// converts any such gap from "stuck forever" into "late by at most this much".
// It is a safety net, not a polling interval; making it short would give back
// the savings it exists to protect.
//
// It is measured from the end of the last planning pass (PlanningLiveness),
// never from the start of the current wait: refresh-only iterations do not
// look at the queue, so they must not restart it.
const AutopilotQuietBackstop = 10 * time.Minute

// PassMode is what one runner iteration did with the planner. The daemon
// alternates between the two; a pass-only runner always plans.
type PassMode string

const (
	// PassPlanning is an iteration that asked the gated planner for a pass.
	// Its outcome decides whether the attempt satisfies the backstop; see
	// PlanningLiveness.Record.
	PassPlanning PassMode = "planning"
	// PassRefreshOnly is an iteration that refreshed state the runner owns —
	// hook delivery, sync — without asking the planner for anything. However
	// often it runs, it is not evidence that anyone looked at the queue, so
	// it never satisfies the backstop.
	PassRefreshOnly PassMode = "refresh"
)

// NextPassMode decides what the iteration a wait released should do. An
// observed change and the planning deadline always plan. A timer wake plans
// only when TimerRunsPass armed the timer for that purpose; otherwise it was
// the runner's own refresh cadence, and replanning unchanged state would cost
// provider calls for the same answer.
func NextPassMode(reason WakeReason, timerRunsPass bool) PassMode {
	if reason == WakeTimer && !timerRunsPass {
		return PassRefreshOnly
	}
	return PassPlanning
}

// PlanningLiveness carries one runner's planning deadline across its
// iterations. The deadline is the last real planning pass plus the backstop;
// it moves only forward, and only when a planning attempt finishes, so any
// number of refresh-only iterations leaves it where it was.
//
// A paused autopilot has no planning deadline. Pausing is explicit user
// intent that no placement happen, so a backstop could only produce a pass
// that finds the pause again — and a deadline already in the past would end
// every wait at once. The runner keeps its paused cadence instead; the first
// planning attempt that finds the autopilot running re-arms the deadline.
type PlanningLiveness struct {
	backstop time.Duration
	anchor   time.Time
	paused   bool
}

// NewPlanningLiveness starts a runner's liveness at start. A runner plans on
// its first iteration, so start only matters if that first attempt is
// somehow skipped. A non-positive backstop disables the deadline, which
// should be reserved for tests.
func NewPlanningLiveness(backstop time.Duration, start time.Time) *PlanningLiveness {
	return &PlanningLiveness{backstop: backstop, anchor: start}
}

// Record notes an iteration that finished at finished.
//
// Only a planning attempt can move the deadline. Every planning outcome except
// paused re-arms it from finished: progress, idle and blocked passes looked at
// the queue; an error pass has its own short retry cooldown; and a busy pass
// found another runner holding the pass slot, which means a planning pass is
// in flight. Re-arming on busy and error is also what keeps a deadline that
// passed during a long or failing attempt from ending every following wait
// immediately.
func (l *PlanningLiveness) Record(mode PassMode, outcome PassOutcome, finished time.Time) {
	if mode != PassPlanning {
		return
	}
	if outcome == OutcomePaused {
		l.paused = true
		return
	}
	l.paused = false
	if finished.After(l.anchor) {
		l.anchor = finished
	}
}

// Deadline is the instant by which the next planning pass is due, for
// InvalidationOptions.PlanningDeadline. It is zero while the autopilot is
// paused or the backstop is disabled.
func (l *PlanningLiveness) Deadline() time.Time {
	if l.backstop <= 0 || l.paused {
		return time.Time{}
	}
	return l.anchor.Add(l.backstop)
}

// Observe bounds a post-pass wake-state read by the earlier of the next
// cadence and the planning deadline. A paused runner still has its cadence
// budget even though placement is disarmed. A failed read leaves the caller's
// previous baseline intact. Non-positive maxWait cuts the read off immediately.
func (l *PlanningLiveness) Observe(ctx context.Context, now time.Time, maxWait time.Duration) (context.Context, context.CancelFunc) {
	deadline := now.Add(maxWait)
	if planning := l.Deadline(); !planning.IsZero() && planning.Before(deadline) {
		deadline = planning
	}
	return context.WithTimeout(ctx, deadline.Sub(now))
}

// ClassifyPass turns a finished pass into its outcome and the cooldown to
// apply before the next one.
//
// When the result carries a settled typed recheck need (result.Recheck), it
// drives both the cooldown and the refined blocked outcome. Otherwise the
// persisted reason strings are classified, preserving the pre-typed behavior.
func ClassifyPass(result *GroupedAutoPilotResult, err error, pausedWait time.Duration) (PassOutcome, time.Duration) {
	switch {
	case errors.Is(err, ErrAutopilotPaused):
		return OutcomePaused, pausedWait
	case errors.Is(err, ErrAutopilotBusy):
		return OutcomeBusy, AutopilotCooldownContend
	case err != nil:
		return OutcomeError, AutopilotCooldownError
	}
	if result == nil {
		return OutcomeIdle, AutopilotCooldownIdle
	}
	if result.Placed > 0 || result.Launched > 0 || result.Rebalanced > 0 || result.OverloadMoved > 0 || result.PoolRelocated > 0 {
		return OutcomeProgress, AutopilotCooldownProgress
	}
	if AutoPilotBlockedReasonCount(result.BlockedReasons) > 0 {
		if need, computed := result.recheckNeed(); computed {
			switch need {
			case blockreason.RecheckDeadline:
				return OutcomeBlockedDeadline, AutopilotCooldownBackoff
			case blockreason.RecheckMarket:
				return OutcomeBlockedMarket, AutopilotCooldownBlocked
			default:
				return OutcomeBlockedNone, AutopilotCooldownBlocked
			}
		}
		// A pass blocked only on retry backoffs is waiting out a local
		// deadline; rechecking it at the market's cadence just burns offer
		// fetches on an answer that cannot have changed yet.
		if blockreason.RecheckFor(result.BlockedReasons) == blockreason.RecheckDeadline {
			return OutcomeBlocked, AutopilotCooldownBackoff
		}
		return OutcomeBlocked, AutopilotCooldownBlocked
	}
	return OutcomeIdle, AutopilotCooldownIdle
}

// TimerRunsPass reports whether the cooldown expiring should itself run
// another pass, given the last pass's outcome and the reasons it blocked on.
//
// Idle passes never re-run on the timer: nothing was actionable, and anything
// that makes work actionable is a database write the runner already wakes on.
// Blocked passes re-run only when at least one blocker needs something no local
// write will announce — a fresh provider query, or a retry backoff elapsing. A
// pass blocked purely on the run-rate budget or on reuse rejections waits for
// the database change that clears it. ClassifyPass sets how long that wait is.
//
// The refined blocked outcomes (OutcomeBlockedMarket, OutcomeBlockedDeadline,
// OutcomeBlockedNone) already carry the typed recheck need; OutcomeBlocked
// falls back to classifying the reason strings.
func TimerRunsPass(outcome PassOutcome, blockedReasons map[int64]string) bool {
	switch outcome {
	case OutcomeBlockedMarket, OutcomeBlockedDeadline:
		return true
	case OutcomeBlockedNone:
		return false
	case OutcomeBlocked:
		return blockreason.RecheckFor(blockedReasons) != blockreason.RecheckNone
	case OutcomeIdle:
		return false
	default:
		// Progress, error, busy, and paused all describe a situation the
		// runner expects to revisit shortly on its own schedule.
		return true
	}
}

// WakeSnapshot is the coarse state an autopilot runner compares across change
// notifications to decide whether anything it cares about actually moved. The
// change source reports that a database file was written, which happens
// constantly for reasons the autopilot has no stake in; this is the filter.
//
// Every field must be something a pass's decisions depend on. A field that no
// decision reads adds spurious wakes; a decision input that is missing here
// makes the runner sleep through the event that would have changed its answer.
type WakeSnapshot struct {
	// LifecycleID is the newest lifecycle event. It covers the broad class of
	// "something happened to a job or instance" without enumerating it.
	LifecycleID int64
	// UnplacedJobs are the jobs awaiting placement — the autopilot's input.
	UnplacedJobs int
	// ActiveJobs are queued or running jobs. A job finishing frees on-prem
	// and rental capacity that a blocked job may be waiting for.
	ActiveJobs int
	// DispatchBackoffJobs is the subset of ActiveJobs that are queued
	// inventory-host jobs currently inside a dispatch backoff window (see
	// ops.CountQueuedDispatchBackoff): dispatch has given up on them for now,
	// so no pass can make progress on them regardless of cadence. Quiet()
	// excludes them from "work in flight" for that reason. The count still
	// changes across passes as jobs enter and leave backoff, and both
	// transitions are worth a wake — entering backoff is new information
	// (dispatch stopped trying), and leaving it makes the job attemptable
	// again — so this field participates in ordinary snapshot-equality wake
	// detection like every other field here. It cannot change on every read
	// with no underlying event: the backoff window's jitter is deterministic
	// per job ID, not recomputed per pass.
	DispatchBackoffJobs int
	// LiveLaunches are instances in a non-terminal state.
	LiveLaunches int
	// OpenPlacementIntents and OpenMoveIntents mark jobs another path owns;
	// the autopilot skips them, so their opening and closing changes its
	// working set.
	OpenPlacementIntents int
	OpenMoveIntents      int
	// RunRateCentsPerHour is the committed spend the run-rate gate compares
	// against the configured target. It is the direct input to the most
	// common non-market blocker, so a launch ending wakes the runner even
	// when no other count moved.
	RunRateCentsPerHour int
	// RentalBudgetHeadroom changes when queued work gains or loses create
	// admission funds, including settlement of an abandoned create.
	RentalBudgetHeadroom [32]byte
}

// ReadWakeSnapshot reads the current wake state under ctx. A zero snapshot
// with a nil error is returned for a nil database.
//
// Every statement runs under ctx, so cancellation ends a wait for a pool
// connection and asks the driver to interrupt an in-flight statement; the
// read also checks ctx between statements. Its job projection retains one
// reserved pool connection through statement cleanup. Bounded job-id ranges
// limit each job_status statement's work and provide cancellation points
// between chunks (db.ReadWakeJobProjection).
// Job counts and queued inventory subjects share one canonical job_status
// pass; launch count and run rate share one launches scan.
//
// On any failure, including cancellation, the result is a zero snapshot and
// a non-nil error: callers keep their previous baseline and apply their
// existing unknown-state fallback. No field is ever reported from a read that
// did not complete.
func ReadWakeSnapshot(ctx context.Context, database *sql.DB) (WakeSnapshot, error) {
	if database == nil {
		return WakeSnapshot{}, nil
	}
	snap, err := readWakeSnapshot(ctx, database)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil && !errors.Is(err, ctxErr) {
			err = errors.Join(err, ctxErr)
		}
		return WakeSnapshot{}, err
	}
	return snap, nil
}

func readWakeSnapshot(ctx context.Context, database *sql.DB) (WakeSnapshot, error) {
	var snap WakeSnapshot
	if err := database.QueryRowContext(ctx, `
		SELECT (SELECT COALESCE(MAX(id), 0) FROM lifecycle_events),
		       (SELECT COUNT(*) FROM placement_intents WHERE state = 'open'),
		       (SELECT COUNT(*) FROM move_intents WHERE state = 'open')`,
	).Scan(&snap.LifecycleID, &snap.OpenPlacementIntents, &snap.OpenMoveIntents); err != nil {
		return WakeSnapshot{}, fmt.Errorf("wake snapshot lifecycle and intents: %w", err)
	}
	jobs, err := db.ReadWakeJobProjection(ctx, database)
	if err != nil {
		return WakeSnapshot{}, fmt.Errorf("wake snapshot jobs: %w", err)
	}
	snap.UnplacedJobs = jobs.UnplacedJobs
	snap.ActiveJobs = jobs.ActiveJobs
	backoff, err := ops.CountQueuedDispatchBackoff(ctx, database, jobs.QueuedInventoryJobs, time.Now())
	if err != nil {
		return WakeSnapshot{}, fmt.Errorf("wake snapshot dispatch backoff: %w", err)
	}
	snap.DispatchBackoffJobs = backoff
	snap.LiveLaunches, snap.RunRateCentsPerHour, err = db.LiveLaunchLoad(ctx, database)
	if err != nil {
		return WakeSnapshot{}, fmt.Errorf("wake snapshot launches: %w", err)
	}
	snap.RentalBudgetHeadroom, err = db.PendingRentalBudgetFingerprint(ctx, database)
	if err != nil {
		return WakeSnapshot{}, fmt.Errorf("wake snapshot rental budget headroom: %w", err)
	}
	return snap, nil
}

// Quiet reports whether there is no work in flight and none waiting. A quiet
// system still needs periodic freshness checks, but far less often than one
// with live instances or queued jobs.
func (s WakeSnapshot) Quiet() bool {
	return s.UnplacedJobs == 0 &&
		s.ActiveJobs-s.DispatchBackoffJobs == 0 &&
		s.LiveLaunches == 0 &&
		s.OpenPlacementIntents == 0 &&
		s.OpenMoveIntents == 0
}

// WakeReason explains why a wait ended.
type WakeReason string

const (
	// WakeAction means observed state changed; the caller should run a pass.
	WakeAction WakeReason = "action"
	// WakeTimer means the caller's wait elapsed. Whether that warrants a pass
	// depends on the caller: a runner that only runs passes asks for this
	// wait only when TimerRunsPass said so, while the daemon also uses timer
	// wakes to refresh sync state without replanning.
	WakeTimer WakeReason = "timer"
	// WakeBackstop means the planning deadline arrived: AutopilotQuietBackstop
	// has elapsed since the last planning pass. The caller should run a pass
	// regardless of its timer policy. It outranks a timer due at the same
	// instant.
	WakeBackstop WakeReason = "backstop"
	// WakeDone means the context was canceled.
	WakeDone WakeReason = "done"
)

// ChangeWaiter observes coarse state-change notifications. *dbwatch.Source
// satisfies it; tests supply a scripted implementation.
type ChangeWaiter interface {
	// Wait blocks until state changed, maxWait elapsed, or ctx was canceled.
	Wait(ctx context.Context, maxWait time.Duration) (bool, error)
}

// InvalidationOptions configures WaitForInvalidation.
type InvalidationOptions struct {
	// Waiter observes change notifications. A nil Waiter degrades to a plain
	// sleep, so a runner with no filesystem watch still makes progress.
	Waiter ChangeWaiter

	// ReadSnapshot reads current wake state. Required when Waiter is set. Its
	// context is the wait's, further bounded by the earliest armed deadline
	// (timer, quiet wait, planning deadline). A read that fails because the
	// wait's context ended ends the wait with WakeDone; one cut off by the
	// bound ends it with the reason of the deadline that cut it, keeping the
	// baseline; any other failure is reported through OnError and ends it
	// with WakeAction. A failed read never replaces the baseline.
	ReadSnapshot func(context.Context) (WakeSnapshot, error)

	// Baseline is the snapshot the wait compares against.
	Baseline WakeSnapshot

	// Wait is the timer-driven pass cooldown. It is armed only when
	// TimerRunsPass is true.
	Wait time.Duration

	// TimerRunsPass mirrors the TimerRunsPass policy for the previous pass.
	TimerRunsPass bool

	// QuietWait, when positive, returns WakeTimer after this long even if
	// TimerRunsPass is false. The daemon uses it to keep its sync cadence
	// while leaving the replan decision to TimerRunsPass; a runner that only
	// runs passes leaves it zero.
	QuietWait time.Duration

	// PlanningDeadline is the instant by which the caller owes a planning
	// pass, normally PlanningLiveness.Deadline(). Reaching it ends the wait
	// with WakeBackstop. It is absolute rather than a duration from the start
	// of this wait because a runner that also wakes on its own cadence waits
	// many times between planning passes, and a per-wait backstop restarts on
	// each of those waits and never fires. Zero disables it, which is right
	// only for waits that never plan (the daemon's host-sync worker), a
	// paused runner, and tests — a planning runner with no deadline depends
	// on change detection being complete.
	PlanningDeadline time.Time

	// Debounce is how long to let further changes accumulate after the first
	// observed one, so a burst of writes produces a single pass.
	Debounce time.Duration

	// OnQuietTimeout, when set, runs on a timer expiry that would otherwise
	// not end the wait. It returns true when it changed observable state
	// (e.g. a cloud sync that updated rows), which ends the wait with
	// WakeAction. The headless runner uses it to refresh cloud state without
	// committing to a replan. Its context carries the same bound as
	// ReadSnapshot's; when that bound ends it, the wait ends with the
	// bounding deadline's reason and the baseline.
	OnQuietTimeout func(context.Context) bool

	// OnError reports a snapshot read failure. The wait treats a failed read
	// as an observed change, since it cannot show that nothing moved.
	OnError func(error)

	// Wake, when set, ends the wait with WakeAction when it receives. The
	// runner passes the Wake channel of the campaign.NeedsObserver it owns:
	// a completed off-pass observation is new planning input that no
	// database write announces. A signal that arrives while no wait is in
	// progress stays buffered for the next one. A nil channel never fires.
	Wake <-chan struct{}

	// Now defaults to time.Now. Tests override it together with a Waiter that
	// advances the same clock.
	Now func() time.Time
}

func (o InvalidationOptions) now() time.Time {
	if o.Now != nil {
		return o.Now()
	}
	return time.Now()
}

func (o InvalidationOptions) reportError(err error) {
	if o.OnError != nil {
		o.OnError(err)
	}
}

// WaitForInvalidation blocks until something warrants another pass, returning
// the snapshot the caller should treat as its new baseline.
//
// A change that leaves the snapshot equal to the baseline is discarded: the
// database was written, but not in a way that changes what a pass would
// decide. This is what keeps an unrelated write burst from replanning.
//
// No observation the wait makes — a snapshot read, a quiet-timeout probe —
// can hold it past its earliest armed deadline: each runs under a context
// bounded by that deadline, so a read stuck behind pool contention cannot
// postpone the planning pass the caller owes.
func WaitForInvalidation(ctx context.Context, opts InvalidationOptions) (WakeSnapshot, WakeReason) {
	if opts.Waiter == nil || opts.ReadSnapshot == nil {
		return sleepForInvalidation(ctx, opts)
	}

	start := opts.now()
	deadlines := waitDeadlines{planning: opts.PlanningDeadline}
	if opts.TimerRunsPass && opts.Wait > 0 {
		deadlines.timer = start.Add(opts.Wait)
	}
	if opts.QuietWait > 0 {
		deadlines.quiet = start.Add(opts.QuietWait)
	}

	var pending *WakeSnapshot
	var debounceDeadline time.Time
	for {
		if ctx.Err() != nil {
			return opts.Baseline, WakeDone
		}
		now := opts.now()
		if reason, due := deadlines.due(now); due {
			return opts.Baseline, reason
		}
		if pending != nil && reached(debounceDeadline, now) {
			return *pending, WakeAction
		}
		if opts.woken() {
			return opts.wakeSnapshot(pending), WakeAction
		}

		nextWait := opts.Wait
		for _, deadline := range []time.Time{deadlines.timer, deadlines.quiet, deadlines.planning} {
			nextWait = earlier(nextWait, deadline, now)
		}
		if pending != nil {
			nextWait = earlier(nextWait, debounceDeadline, now)
		}

		woke, changed, err := opts.waitForChange(ctx, nextWait)
		if ctx.Err() != nil {
			return opts.Baseline, WakeDone
		}
		if woke {
			return opts.wakeSnapshot(pending), WakeAction
		}
		if err != nil {
			// The watch failed, so absence of a notification proves nothing.
			// Fall back to running a pass rather than sleeping on a source
			// that may never report again.
			opts.reportError(err)
			return opts.Baseline, WakeAction
		}

		if changed {
			snap, reason, ok := opts.observe(ctx, deadlines)
			if !ok {
				return opts.Baseline, reason
			}
			if snap != opts.Baseline {
				pendingSnap := snap
				pending = &pendingSnap
				debounceDeadline = opts.now().Add(opts.Debounce)
			} else {
				// A write that changed nothing the autopilot reads. Drop any
				// pending wake with it: the state it described is gone.
				pending = nil
			}
			continue
		}

		// The waiter timed out. Re-check the deadlines at the top of the loop,
		// but first give the caller a chance to refresh external state. The
		// deadline check has to use the post-wait clock: waiting is what moved
		// it, so the reading from the top of the loop is stale by exactly the
		// interval that matters.
		if pending == nil && opts.OnQuietTimeout != nil {
			if _, due := deadlines.due(opts.now()); due {
				continue
			}
			probeCtx, cancel, boundReason := deadlines.bound(ctx, opts.now())
			refreshed := opts.OnQuietTimeout(probeCtx)
			cutOff := probeCtx.Err() != nil
			cancel()
			if ctx.Err() != nil {
				return opts.Baseline, WakeDone
			}
			if cutOff {
				// Whatever the probe changed, the deadline that stopped it is
				// due; the caller re-reads after acting on it.
				return opts.Baseline, boundReason
			}
			if refreshed {
				snap, reason, ok := opts.observe(ctx, deadlines)
				if !ok {
					return opts.Baseline, reason
				}
				return snap, WakeAction
			}
		}
	}
}

// woken consumes a buffered Wake signal without blocking.
func (o InvalidationOptions) woken() bool {
	if o.Wake == nil {
		return false
	}
	select {
	case <-o.Wake:
		return true
	default:
		return false
	}
}

// wakeSnapshot is the snapshot a Wake-ended wait reports: an observed but
// still-debouncing change if there is one, else the baseline.
func (o InvalidationOptions) wakeSnapshot(pending *WakeSnapshot) WakeSnapshot {
	if pending != nil {
		return *pending
	}
	return o.Baseline
}

// waitForChange waits on the change source, cut short by Wake. woke reports
// that Wake ended it; the waiter's result is then irrelevant, since it was
// canceled rather than failed. The watching goroutine is joined before
// return.
func (o InvalidationOptions) waitForChange(ctx context.Context, maxWait time.Duration) (woke, changed bool, err error) {
	if o.Wake == nil {
		changed, err = o.Waiter.Wait(ctx, maxWait)
		return false, changed, err
	}
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := make(chan struct{})
	watched := make(chan bool, 1)
	go func() {
		select {
		case <-o.Wake:
			cancel()
			watched <- true
		case <-stop:
			watched <- false
		}
	}()
	changed, err = o.Waiter.Wait(waitCtx, maxWait)
	close(stop)
	if <-watched {
		return true, false, nil
	}
	return false, changed, err
}

// observe reads wake state under the wait's bound. When ok is false the wait
// must end with reason and keep its baseline: a read that did not complete
// reports no state, never a partial or zero snapshot.
func (o InvalidationOptions) observe(ctx context.Context, deadlines waitDeadlines) (WakeSnapshot, WakeReason, bool) {
	readCtx, cancel, boundReason := deadlines.bound(ctx, o.now())
	defer cancel()
	snap, err := o.ReadSnapshot(readCtx)
	if err == nil {
		return snap, "", true
	}
	switch {
	case ctx.Err() != nil:
		// The read was abandoned, not failed: nothing is unknown to a
		// runner that is shutting down.
		return WakeSnapshot{}, WakeDone, false
	case readCtx.Err() != nil:
		// The wait's own deadline cut the read short. The state is unknown,
		// and the deadline that cut it is due regardless of what the read
		// would have shown.
		return WakeSnapshot{}, boundReason, false
	default:
		// A failed read cannot show that nothing moved.
		o.reportError(err)
		return WakeSnapshot{}, WakeAction, false
	}
}

// waitDeadlines are the instants that end a wait without an observed change.
type waitDeadlines struct {
	planning time.Time
	timer    time.Time
	quiet    time.Time
}

// due reports the reason a wait ends at now, if any. The planning deadline
// outranks the timers: when both are due the caller owes a planning pass, and
// a timer wake the caller treats as refresh-only would only defer it.
func (d waitDeadlines) due(now time.Time) (WakeReason, bool) {
	if reached(d.planning, now) {
		return WakeBackstop, true
	}
	if reached(d.timer, now) || reached(d.quiet, now) {
		return WakeTimer, true
	}
	return "", false
}

// bound limits ctx to the earliest armed deadline, measured on the wait's
// clock, and names the reason the wait ends with if that limit cuts an
// observation short. The planning deadline wins a tie. With nothing armed,
// only ctx bounds the observation.
func (d waitDeadlines) bound(ctx context.Context, now time.Time) (context.Context, context.CancelFunc, WakeReason) {
	var earliest time.Time
	var reason WakeReason
	for _, candidate := range []struct {
		at     time.Time
		reason WakeReason
	}{
		{d.planning, WakeBackstop},
		{d.timer, WakeTimer},
		{d.quiet, WakeTimer},
	} {
		if candidate.at.IsZero() {
			continue
		}
		if earliest.IsZero() || candidate.at.Before(earliest) {
			earliest, reason = candidate.at, candidate.reason
		}
	}
	if earliest.IsZero() {
		bounded, cancel := context.WithCancel(ctx)
		return bounded, cancel, ""
	}
	bounded, cancel := context.WithTimeout(ctx, earliest.Sub(now))
	return bounded, cancel, reason
}

// sleepForInvalidation is the wait without a change source: a plain sleep for
// the cooldown, cut short by the planning deadline so that a runner whose
// watch could not be opened still runs the planning passes it owes.
func sleepForInvalidation(ctx context.Context, opts InvalidationOptions) (WakeSnapshot, WakeReason) {
	if ctx.Err() != nil {
		return opts.Baseline, WakeDone
	}
	if opts.woken() {
		return opts.Baseline, WakeAction
	}
	// One clock reading for both decisions: a deadline that is not yet
	// reached narrows the sleep to a positive duration, never to the zero
	// that means "until canceled".
	now := opts.now()
	if reached(opts.PlanningDeadline, now) {
		return opts.Baseline, WakeBackstop
	}
	done, woke := sleepUntilDoneOrWake(ctx, earlier(opts.Wait, opts.PlanningDeadline, now), opts.Wake)
	if done {
		return opts.Baseline, WakeDone
	}
	if woke {
		return opts.Baseline, WakeAction
	}
	if reached(opts.PlanningDeadline, opts.now()) {
		return opts.Baseline, WakeBackstop
	}
	return opts.Baseline, WakeTimer
}

func reached(deadline, now time.Time) bool {
	return !deadline.IsZero() && !now.Before(deadline)
}

// earlier narrows a wait to a deadline that falls sooner than it.
func earlier(wait time.Duration, deadline, now time.Time) time.Duration {
	if deadline.IsZero() {
		return wait
	}
	remaining := deadline.Sub(now)
	if remaining <= 0 {
		return 0
	}
	if wait <= 0 || remaining < wait {
		return remaining
	}
	return wait
}

// sleepUntilDoneOrWake sleeps for d (until canceled when d is not positive),
// ending early with done when ctx ends or woke when wake receives. A nil
// wake never fires.
func sleepUntilDoneOrWake(ctx context.Context, d time.Duration, wake <-chan struct{}) (done, woke bool) {
	var timeout <-chan time.Time
	if d > 0 {
		t := time.NewTimer(d)
		defer t.Stop()
		timeout = t.C
	}
	select {
	case <-ctx.Done():
		return true, false
	case <-wake:
		return false, true
	case <-timeout:
		return false, false
	}
}
