package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// Defaults for zero-valued cloud.SupervisorSettings fields; they equal the
// reconciler's fallbacks (cloud.SupervisorSettings doc comments, ADR 0029).
const (
	defaultSupervisorSetupStallSeconds = 45 * 60
	defaultSupervisorStagingSeconds    = 60 * 60
	defaultSupervisorStartingSeconds   = 30 * 60
	defaultSupervisorAgentDeadGrace    = 60
	// supervisorSelfDestructMarker names the file executeSelfDestruct writes
	// before running the destroy command. The heartbeat sidecar watches it:
	// a marker means the agent already owns the termination intent and the
	// sidecar must not write a new one.
	supervisorSelfDestructMarker = "weft-self-destruct-started"
	// supervisorLatchMarker names the JSON file a sidecar writes when a rule
	// fires or the stale-marker rescue runs. A sidecar restarted after a
	// crash loads it, so the one-shot latches survive the restart.
	supervisorLatchMarker = "weft-supervisor-latch"
	// supervisorAuthorizedEndMarker names the file the agent writes its
	// current authorized end time to (unix seconds). The heartbeat sidecar
	// reads it on every tick for the Lifetime rule: the agent owns its
	// authorized end, and the rule fires only past it, so a grace extension
	// or a grace resubmit moves the bound instead of getting killed by the
	// static launch value.
	supervisorAuthorizedEndMarker = "weft-supervisor-authorized-end"
	// supervisorMarkerRescueAge is how old the self-destruct marker may get
	// before the sidecar re-runs the destroy command once (the first attempt
	// may have died with a wedged provider API).
	supervisorMarkerRescueAge = 10 * time.Minute
)

// supervisorMarkerDir holds the self-destruct marker and the supervisor
// latch file, beside the /var/run/weft-agent-started sentinel. The log dir is
// wiped between jobs (cleanLogDir), so anything the sidecar must still see
// after a job boundary — a marker left behind by a failed destroy, the
// fire/rescue latches — lives here instead. A variable so tests can point it
// at a temporary directory.
var supervisorMarkerDir = "/var/run"

// supervisorAuthorizedEndPath is the fixed instance-level path of the
// authorized-end marker, beside the other supervisor markers so it survives
// cleanLogDir and agent restarts. A var so tests can redirect it into a
// temp directory.
var supervisorAuthorizedEndPath = filepath.Join(supervisorMarkerDir, supervisorAuthorizedEndMarker)

// supervisorLifetimeTerminationReason is the reason the on-instance
// supervisor's Lifetime rule writes. The bound is the agent's published
// authorized end time — initially the launch's MaxTime plus its grace
// period, rewritten whenever the agent moves it (grace entry, grace
// extension, grace resubmit) — plus the drain allowance
// (cloud.SupervisorDrainAllowanceSeconds), and the agent itself stops
// taking work at MaxTime and caps each job at the remaining budget. So the
// rule can only fire when the agent failed to end the rental on its own: a
// wedged agent, which is an infrastructure failure, and its jobs are
// retryable.
const supervisorLifetimeTerminationReason = db.TerminationReasonInfraFailure

// resetSupervisorAuthorizedEnd publishes the launch's authorized end —
// firstStart + MaxTime + grace — for the sidecar's Lifetime rule. The
// marker lives in /var/run and survives a container restart, and grace
// publishes an end even without a time budget, so every agent start must
// reset the publication to this launch's truth: write the computed end when
// there is a budget, otherwise remove the file (absence falls back to
// MaxLifetimeSeconds, which is 0 without a budget). Without the reset, a
// no-budget rental paused during grace resumes with the old grace end still
// on disk, already past, and the Lifetime rule fires on the first tick.
// Must run before the sidecar starts.
func resetSupervisorAuthorizedEnd(firstStart time.Time, maxTime, gracePeriod time.Duration) {
	if maxTime > 0 {
		writeSupervisorAuthorizedEnd(firstStart.Add(maxTime + gracePeriod))
		return
	}
	if err := os.Remove(supervisorAuthorizedEndPath); err != nil && !os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "reset supervisor authorized end: %v\n", err)
	}
}

// supervisorState holds the anchors the no-progress rules measure against.
// All mutation happens inside evaluateSupervisor so the rules are testable
// without processes, R2, or sleeping.
type supervisorState struct {
	settings     cloud.SupervisorSettings
	startedAt    time.Time // agent start; the Lifetime anchor (never reset)
	lastPhase    string    // phase value observed on the previous tick
	phaseSince   time.Time // when lastPhase was first observed
	agentGone    time.Time // when the agent was first observed gone (zero = alive or never seen gone)
	lastTick     time.Time // previous evaluateSupervisor call, for pause detection
	fired        bool      // a rule has fired; fire at most once
	rescueIssued bool      // stale-marker self-destruct re-run already issued
}

// supervisorObservation is one tick's evidence, all gathered by the caller.
type supervisorObservation struct {
	phase      string
	agentAlive bool
	progressAt time.Time // last byte change measured by the sidecar tick
	// publishedEnd is the authorized end time the agent published to the
	// authorized-end marker, or zero when the file is absent or unreadable
	// (the Lifetime rule then falls back to MaxLifetimeSeconds).
	publishedEnd time.Time
	// unbounded means the agent published that the rental has no authorized
	// end: it is running grace-resubmitted jobs that the agent itself runs
	// without a time cap. Lifetime then does not fire; the stall and
	// liveness rules still do.
	unbounded bool
	// hedgeRetained is positive local evidence that the current job has been
	// adopted as useful work; absent/unknown evidence does not extend startup.
	hedgeRetained bool
}

// supervisorVerdict is the decision for one tick.
type supervisorVerdict struct {
	fire   bool
	reason string // db.TerminationReason*; empty when fire is false
	phase  string // phase the rule fired on
	jobID  int64  // job parsed from a setup:/gpu_warmup: phase, else 0
	detail string // short human-readable reason text
}

// supervisorDefaults returns the effective thresholds: zero fields fall back
// to the defaults documented on cloud.SupervisorSettings.
func supervisorDefaults(s cloud.SupervisorSettings) cloud.SupervisorSettings {
	if s.SetupStallSeconds <= 0 {
		s.SetupStallSeconds = defaultSupervisorSetupStallSeconds
	}
	if s.StagingSeconds <= 0 {
		s.StagingSeconds = defaultSupervisorStagingSeconds
	}
	if s.StartingSeconds <= 0 {
		s.StartingSeconds = defaultSupervisorStartingSeconds
	}
	if s.AgentDeadGraceSeconds <= 0 {
		s.AgentDeadGraceSeconds = defaultSupervisorAgentDeadGrace
	}
	// MaxLifetimeSeconds: 0 stays 0 (no lifetime bound).
	return s
}

// newSupervisorState returns a state anchored at start (the agent's start
// time, which is also the Lifetime anchor).
func newSupervisorState(settings cloud.SupervisorSettings, start time.Time) *supervisorState {
	return &supervisorState{
		settings:   supervisorDefaults(settings),
		startedAt:  start,
		lastPhase:  "",
		phaseSince: start,
		lastTick:   time.Time{},
	}
}

// classifyStallPhase maps a phase string to its stall threshold and job id
// under the effective settings. Only "starting", "staging:<job>",
// "setup:<job>" and "gpu_warmup:<job>" are stall phases — the pre-command
// phases with no other deadline. Staging gets its own threshold because the
// agent's setup clock starts at the .started marker while staging precedes
// it, so one threshold cannot serve both windows. Every other phase the
// agent writes (running:, uploading:, post_job_*, ready_for_next_job, grace,
// handoff, destroying, ready, running_slotted:, disk-full, ...) is governed
// by its own deadline or is terminal, so reporting it unchanged is not a
// stall. A phase that is not a stall phase never fires, even when it has
// been unchanged for ages.
func classifyStallPhase(settings cloud.SupervisorSettings, phase string) (threshold time.Duration, jobID int64, ok bool) {
	var thresholdSeconds int
	switch {
	case phase == "starting":
		thresholdSeconds = settings.StartingSeconds
	case strings.HasPrefix(phase, "staging:"):
		thresholdSeconds = settings.StagingSeconds
		jobID = supervisorJobIDFromPhase(phase)
	case strings.HasPrefix(phase, "setup:"):
		thresholdSeconds = settings.SetupStallSeconds
		jobID = supervisorJobIDFromPhase(phase)
	case strings.HasPrefix(phase, "gpu_warmup:"):
		thresholdSeconds = settings.SetupStallSeconds
		jobID = supervisorJobIDFromPhase(phase)
	default:
		return 0, 0, false
	}
	return time.Duration(thresholdSeconds) * time.Second, jobID, true
}

func locallyRetainedAttempt(attemptID int64) bool {
	if attemptID <= 0 {
		return false
	}
	data, err := os.ReadFile(hedgeRetainedAttemptMarkerPath(attemptID))
	return err == nil && (string(data) == "retained\n" || string(data) == "ordinary\n")
}

// A local retained marker records positive adoption already observed by the
// agent. A later R2 outage cannot revoke that proof; explicit cancellation and
// publication completion clear the hold.
func retainedAttemptAuthorized(bucket string, attemptID int64, now time.Time) bool {
	if locallyRetainedAttempt(attemptID) {
		return true
	}
	if !hedgePublicationGrantActive(bucket, attemptID, now) {
		return false
	}
	_ = os.WriteFile(hedgeRetainedAttemptMarkerPath(attemptID), []byte("retained\n"), 0o600)
	return true
}

func hedgeRetainedForPhase(bucket, phase string, now time.Time) bool {
	jobID := supervisorJobIDFromPhase(phase)
	if jobID > 0 {
		if data, err := os.ReadFile(hedgeActiveAttemptMarkerPath(jobID)); err == nil {
			attemptID, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
			if err == nil && retainedAttemptAuthorized(bucket, attemptID, now) {
				return true
			}
		}
	}

	entries, err := os.ReadDir(supervisorMarkerDir)
	if err != nil {
		return false
	}
	const (
		activePrefix   = "weft-hedge-active-attempt-"
		retainedPrefix = "weft-hedge-retained-attempt-"
	)
	for _, entry := range entries {
		name := entry.Name()
		if entry.IsDir() {
			continue
		}
		if strings.HasPrefix(name, retainedPrefix) {
			attemptID, err := strconv.ParseInt(strings.TrimPrefix(name, retainedPrefix), 10, 64)
			if err == nil && retainedAttemptAuthorized(bucket, attemptID, now) {
				return true
			}
			continue
		}
		if !strings.HasPrefix(name, activePrefix) {
			continue
		}
		data, err := os.ReadFile(filepath.Join(supervisorMarkerDir, name))
		if err != nil {
			continue
		}
		attemptID, err := strconv.ParseInt(strings.TrimSpace(string(data)), 10, 64)
		if err == nil && retainedAttemptAuthorized(bucket, attemptID, now) {
			return true
		}
	}
	return false
}

// evaluateSupervisor applies the RentalSelfSupervision rules for one tick and
// updates the anchors in st. It never runs commands or touches the network;
// the caller acts on verdict.fire. Elapsed time is measured between ticks: a
// gap longer than 3 tick intervals means the container was paused
// (interruptible preemption, account pause), so the stall anchors restart at
// the resume tick. The Lifetime anchor is exempt — a rental paused past its
// lifetime has still exceeded it (campaign-lifecycle.allium §
// RentalSelfSupervision).
func evaluateSupervisor(st *supervisorState, obs supervisorObservation, now time.Time) supervisorVerdict {
	// Financial authorization cannot be disabled with liveness watchdogs.
	if !st.fired && st.settings.InstanceSpendScope == "instance_total" &&
		st.settings.InstanceMaxSpendCents > 0 && st.settings.InstanceSpendDeadlineUnixNano > 0 &&
		now.UnixNano() >= st.settings.InstanceSpendDeadlineUnixNano {
		st.fired = true
		return supervisorVerdict{fire: true, reason: db.TerminationReasonSpendCapReached,
			phase: obs.phase, jobID: supervisorJobIDFromPhase(obs.phase), detail: "independent instance-total spend authorization exhausted"}
	}
	if st.settings.Disabled || st.fired {
		return supervisorVerdict{}
	}

	// Pause detection: reset the stall anchors, keep the lifetime anchor.
	if !st.lastTick.IsZero() && now.Sub(st.lastTick) > 3*heartbeatSidecarInterval {
		st.phaseSince = now
		if !obs.agentAlive {
			st.agentGone = now
		} else {
			st.agentGone = time.Time{}
		}
	}
	st.lastTick = now

	// Phase-change detection: any phase change resets the stall anchor,
	// including into and out of non-stall phases.
	if obs.phase != st.lastPhase {
		st.phaseSince = now
		st.lastPhase = obs.phase
	}

	// AgentDead: agent PID gone continuously for the grace period.
	if obs.agentAlive {
		st.agentGone = time.Time{}
	} else {
		if st.agentGone.IsZero() {
			st.agentGone = now
		}
		if now.Sub(st.agentGone) >= time.Duration(st.settings.AgentDeadGraceSeconds)*time.Second {
			st.fired = true
			return supervisorVerdict{
				fire:   true,
				reason: db.TerminationReasonInfraFailure,
				phase:  obs.phase,
				jobID:  supervisorJobIDFromPhase(obs.phase),
				detail: "agent process gone past grace period",
			}
		}
	}
	// HedgeStartup: bound unadopted speculative work by the cohort deadline.
	// The sidecar can enforce this without controller availability. A
	// retained current job is checked by job-specific local marker, never by
	// readiness or the pre-setup .started marker.
	if deadline := st.settings.SpeculativeDeadlineUnix; deadline > 0 &&
		now.Unix() >= deadline && !obs.hedgeRetained {
		st.fired = true
		return supervisorVerdict{
			fire:   true,
			reason: db.TerminationReasonCompleted,
			phase:  obs.phase,
			jobID:  supervisorJobIDFromPhase(obs.phase),
			detail: "unadopted speculative work exceeded its startup deadline",
		}
	}

	// PhaseStall: starting has no download work; other pre-command phases
	// measure inactivity from the later of phase entry and byte progress.
	if threshold, jobID, ok := classifyStallPhase(st.settings, obs.phase); ok {
		anchor := st.phaseSince
		if obs.phase != "starting" && obs.progressAt.After(anchor) {
			anchor = obs.progressAt
		}
		if now.Sub(anchor) >= threshold {
			st.fired = true
			return supervisorVerdict{
				fire:   true,
				reason: db.TerminationReasonPhaseStall,
				phase:  obs.phase,
				jobID:  jobID,
				detail: "phase unchanged past stall threshold",
			}
		}
	}

	// Lifetime: whole-rental bound. The live bound is the agent's published
	// authorized end plus the drain allowance; without a published end, the
	// launch's static MaxLifetimeSeconds from the agent's first start. Both
	// are wall-clock deadlines: a paused container does not move them.
	if bound, ok := lifetimeFireBound(st, obs); ok && !now.Before(bound) {
		st.fired = true
		return supervisorVerdict{
			fire:   true,
			reason: supervisorLifetimeTerminationReason,
			phase:  obs.phase,
			jobID:  supervisorJobIDFromPhase(obs.phase),
			detail: "rental exceeded max lifetime",
		}
	}

	return supervisorVerdict{}
}

// lifetimeFireBound returns when the Lifetime rule may fire. With a
// published authorized end it is that end plus the drain allowance — the
// same allowance the launcher adds when it computes MaxLifetimeSeconds, so
// the initial publication yields today's bound. Without one it is the
// static MaxLifetimeSeconds measured from the agent's first start. ok is
// false when neither bound applies.
func lifetimeFireBound(st *supervisorState, obs supervisorObservation) (time.Time, bool) {
	if obs.unbounded {
		return time.Time{}, false
	}
	if !obs.publishedEnd.IsZero() {
		return obs.publishedEnd.Add(cloud.SupervisorDrainAllowanceSeconds * time.Second), true
	}
	if st.settings.MaxLifetimeSeconds > 0 {
		return st.startedAt.Add(time.Duration(st.settings.MaxLifetimeSeconds) * time.Second), true
	}
	return time.Time{}, false
}

// supervisorJobIDFromPhase extracts the job id from any "verb:<job>" phase;
// instance-level phases yield 0.
func supervisorJobIDFromPhase(phase string) int64 {
	_, idStr, ok := strings.Cut(phase, ":")
	if !ok {
		return 0
	}
	idStr, _, _ = strings.Cut(idStr, ":")
	id, err := strconv.ParseInt(idStr, 10, 64)
	if err != nil {
		return 0
	}
	return id
}
