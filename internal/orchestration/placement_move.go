package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placementintent"
	"github.com/osteele/weft/internal/r2"
)

// ErrNoPlacementAdmitted reports that no candidate in the job's host placement
// intent passed the placement gate. The job stays on its source; nothing was
// moved. The error text carries each candidate's decision and reasons, and an
// Unknown decision means the wait is operational, not a refusal.
var ErrNoPlacementAdmitted = errors.New("no host in the placement intent was admitted")

// ErrSourceDrainNotAcknowledged reports that the job's source host is not
// cordoned with a positively acknowledged current admission generation, so
// no automatic handoff may open: there is no source-generation authority to
// bind the handoff to.
var ErrSourceDrainNotAcknowledged = errors.New("source host cordon is not positively acknowledged at its current generation")

// Seams overridden only by tests.
var (
	poolMoveExecutor      = openAutomaticPoolHandoff
	poolMoveConstraints   = originalConstraintVerdicts
	sourceAbsenceObserver = ops.ObserveJobAbsentFromSourceRunner
	poolDirectMover       = moveUndispatchedPoolJob
)

// hostConstraintVerdict is one host's verdict on the job's original Weft
// resource, source, capability and budget constraints.
type hostConstraintVerdict struct {
	Decision PlacementDecision
	Reasons  []string
}

// originalConstraintVerdicts evaluates the job's original constraints on every
// inventory host from persisted metrics only (BuildOnPremOptions never runs
// SSH). A host whose state is stale is Unknown, not refused: stale state says
// nothing about whether the constraints hold.
func originalConstraintVerdicts(ctx context.Context, database *sql.DB, cfg *config.Config, job *db.Job) map[string]hostConstraintVerdict {
	options := BuildOnPremOptions(ctx, database, cfg, job)
	verdicts := make(map[string]hostConstraintVerdict, len(options))
	for _, option := range options {
		host := strings.TrimSpace(option.Host)
		switch {
		case option.Eligible:
			verdicts[host] = hostConstraintVerdict{Decision: PlacementAdmit}
		case option.Reason == "host state stale":
			verdicts[host] = hostConstraintVerdict{Decision: PlacementUnknown, Reasons: []string{option.Reason}}
		default:
			verdicts[host] = hostConstraintVerdict{Decision: PlacementRefuse, Reasons: []string{option.Reason}}
		}
	}
	return verdicts
}

// poolMovePolicy builds the gate's policy lookup from persisted state: the
// inventory host's cordon row and the original-constraint verdicts. A host with
// no execution-target row is Known=false: db.IsInventoryExecutionTargetCordoned
// reports such a host as not cordoned, which would turn "never observed" into
// "admissible". The listing is the cached read: db.ListExecutionTargets first
// runs a backfill that writes, and this lookup must only read.
func poolMovePolicy(database *sql.DB, verdicts map[string]hostConstraintVerdict) PlacementPolicyLookup {
	return func(_ context.Context, host string) (PlacementPolicy, error) {
		targets, err := db.ListExecutionTargetsCached(database)
		if err != nil {
			return PlacementPolicy{}, fmt.Errorf("read execution targets: %w", err)
		}
		var target *db.ExecutionTarget
		for _, candidate := range targets {
			if candidate.Kind == db.ExecutionTargetInventoryHost && candidate.Host == host {
				target = candidate
				break
			}
		}
		if target == nil {
			return PlacementPolicy{}, nil
		}
		policy := PlacementPolicy{Known: true, Cordoned: target.Cordoned, CordonReason: target.CordonReason}
		if verdict, ok := verdicts[host]; ok {
			policy.Constraints, policy.ConstraintReasons = verdict.Decision, verdict.Reasons
		} else {
			policy.Constraints = PlacementUnknown
			policy.ConstraintReasons = []string{"host is not in the inventory placement evaluation"}
		}
		return policy, nil
	}
}

// poolMoveRecheck is the destination-admission recheck. Source-generation
// authority is the source host's admission generation read when the move
// began (sourceGeneration): the host must still be cordoned at exactly that
// generation with the receiver's positive acknowledgment. The job's own
// placement (status, host, launch and latest attempt) must also be unchanged.
// Any change, an open move intent, or a cordon now on the destination means
// the qualification no longer describes the job as it is, so the move is
// refused. The consumer's own context currency is established by its
// qualification at this same moment.
func poolMoveRecheck(database *sql.DB, snapshot *db.Job, sourceGeneration int64, policy PlacementPolicyLookup) PlacementRecheck {
	return func(ctx context.Context, _ placementintent.Binding, host string) (PlacementRecheckResult, error) {
		current, err := db.GetJobByID(database, snapshot.ID)
		if err != nil {
			return PlacementRecheckResult{}, fmt.Errorf("re-read job %s: %w", ids.FormatJobID(snapshot.ID), err)
		}
		if current == nil {
			return PlacementRecheckResult{Decision: PlacementRefuse, Reasons: []string{"job no longer exists"}}, nil
		}
		if reason := jobSourceChange(snapshot, current); reason != "" {
			return PlacementRecheckResult{Decision: PlacementRefuse, Reasons: []string{"source generation changed: " + reason}}, nil
		}
		admission, err := db.GetInventoryHostAdmission(ctx, database, snapshot.Host)
		if err != nil {
			return PlacementRecheckResult{}, fmt.Errorf("re-read source host %s admission: %w", snapshot.Host, err)
		}
		if reason := sourceDrainChange(admission, sourceGeneration); reason != "" {
			return PlacementRecheckResult{Decision: PlacementRefuse, Reasons: []string{"source cordon generation changed: " + reason}}, nil
		}
		open, err := db.GetOpenMoveIntent(database, snapshot.ID)
		if err != nil {
			return PlacementRecheckResult{}, fmt.Errorf("read open move intent: %w", err)
		}
		if open != nil {
			return PlacementRecheckResult{Decision: PlacementRefuse, Reasons: []string{"another move intent is already open for this job"}}, nil
		}
		destination, err := policy(ctx, host)
		if err != nil {
			return PlacementRecheckResult{}, err
		}
		switch {
		case !destination.Known:
			return PlacementRecheckResult{Decision: PlacementUnknown, Reasons: []string{"destination cordon state not observed"}}, nil
		case destination.Cordoned:
			return PlacementRecheckResult{Decision: PlacementRefuse, Reasons: []string{"destination " + host + " is cordoned at admission"}}, nil
		}
		return PlacementRecheckResult{Decision: PlacementAdmit}, nil
	}
}

// jobSourceChange names the first difference between two reads of a job's
// source placement, or "" when they match.
func jobSourceChange(before, after *db.Job) string {
	switch {
	case after.Status != before.Status || after.EffectiveStatus() != before.EffectiveStatus():
		return fmt.Sprintf("status %s -> %s", before.EffectiveStatus(), after.EffectiveStatus())
	case after.Host != before.Host:
		return fmt.Sprintf("host %s -> %s", before.Host, after.Host)
	case !sameInt64(after.LaunchID, before.LaunchID):
		return "launch changed"
	case !sameInt64(after.LatestRunID, before.LatestRunID):
		return "latest attempt changed"
	}
	return ""
}

func sameInt64(a, b *int64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// sourceDrainChange names why the source host's admission no longer carries
// the bound cordon generation with a positive receiver acknowledgment, or ""
// when it still does.
func sourceDrainChange(admission *db.InventoryHostAdmission, generation int64) string {
	switch {
	case admission == nil:
		return "no admission policy is recorded"
	case admission.Generation != generation:
		return fmt.Sprintf("generation %d -> %d", generation, admission.Generation)
	case !admission.Cordoned:
		return fmt.Sprintf("generation %d is not a cordon", generation)
	case !admission.RemoteDrainAcknowledged():
		return fmt.Sprintf("cordon generation %d is %s, not acknowledged", generation, admission.Delivery())
	}
	return ""
}

// openAutomaticPoolHandoff opens the automatic-drain handoff for an admitted
// destination: the intent and its ledger record (target_pending, bound to
// the acknowledged source cordon generation and the gate's admission), then
// the hidden queued destination attempt on host. It touches no receiver: the
// held add is published by AdvanceAutomaticMove. A destination attempt that
// cannot be admitted cancels the handoff before anything was published, so
// the source keeps authority.
func openAutomaticPoolHandoff(ctx context.Context, database *sql.DB, job *db.Job, host string, opening db.AutomaticHandoffOpening) (string, error) {
	intent, err := db.CreateMoveIntent(database, db.CreateMoveIntentParams{
		JobID:            job.ID,
		TargetKind:       db.MoveTargetExisting,
		TargetHost:       host,
		CutoverPolicy:    db.MoveCutoverAutomaticDrain,
		AutomaticHandoff: &opening,
	})
	if err != nil {
		return "", fmt.Errorf("open automatic drain move: %w", err)
	}
	if intent.State != db.MoveIntentStateOpen {
		return "", fmt.Errorf("automatic drain move intent %d resolved %s at creation: %s", intent.ID, intent.State, intent.Resolution)
	}
	if _, err := db.CreateMoveTargetAttempt(database, intent.ID, job.ID, host, nil, db.StatusQueued); err != nil {
		bindErr := fmt.Errorf("admit held destination attempt on %s: %w", host, err)
		if errors.Is(err, db.ErrAutomaticMoveSourceWon) {
			return "", bindErr
		}
		handoff, readErr := db.GetAutomaticMoveHandoff(ctx, database, intent.ID)
		if readErr != nil {
			return "", errors.Join(bindErr, readErr)
		}
		if handoff == nil {
			return "", bindErr
		}
		if _, cancelErr := db.CancelAutomaticMoveHandoff(ctx, database, handoff.Binding(), "destination attempt was not admitted: "+err.Error(), time.Now()); cancelErr != nil {
			return "", errors.Join(bindErr, cancelErr)
		}
		return "", bindErr
	}
	oplog.LogJob("move.automatic.opened", job.ID, host,
		oplog.WithDetailf("intent=%d source=%s generation=%d", intent.ID, strings.TrimSpace(job.Host), opening.SourcePolicyGeneration))
	return host, nil
}

// ExecuteAutomaticPoolMove opens an automatic-drain handoff for a queued job
// that carries a host placement intent, toward the first candidate host the
// placement gate admits. It never widens an ordinary --host pin (a job
// without an intent returns ErrPlacementGateNotApplicable) and it opens only
// for a job that is still queued: a started source is left running and the
// call refuses, because automatic movement never stops running work.
//
// The source host must be cordoned with a positively acknowledged current
// admission generation (ErrSourceDrainNotAcknowledged otherwise); that
// generation is recorded in the handoff and rechecked at destination
// admission. Opening touches no receiver: the held destination add, the
// conditional source retirement and the cutover are driven by
// AdvanceAutomaticMove, so the source keeps authority until the destination
// positively holds the job and the source receiver positively retires it.
// Candidates are tried in intent order and the current host is skipped. Only
// gate decisions fall through to the next candidate: a failure to open on an
// admitted host is returned as it is, and the next attempt belongs to the
// caller. r2Client is unused: automatic handoffs travel only over each host's
// configured queue transport.
func ExecuteAutomaticPoolMove(ctx context.Context, database *sql.DB, r2Client *r2.Client, cfg *config.Config, jobID int64) (string, error) {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return "", fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)
	}
	if job == nil {
		return "", fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	var intent *placementintent.Intent
	if job.CLIResourceOverrides != nil {
		intent = job.CLIResourceOverrides.HostPlacementIntent
	}
	if intent == nil {
		return "", fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), ErrPlacementGateNotApplicable)
	}
	// A queued Status with a pending transition (an observed start not yet applied)
	// is a started source; EffectiveStatus honors it.
	if job.Status != db.StatusQueued || job.EffectiveStatus() != db.StatusQueued {
		return "", fmt.Errorf("job %s is %s, not queued: automatic movement does not move or stop a started source", ids.FormatJobID(job.ID), job.EffectiveStatus())
	}
	if open, err := db.GetOpenMoveIntent(database, job.ID); err != nil {
		return "", fmt.Errorf("read open move intent: %w", err)
	} else if open != nil {
		return "", fmt.Errorf("job %s already has an open move intent", ids.FormatJobID(job.ID))
	}
	displayID := ids.FormatJobID(job.ID)
	sourceHost := strings.TrimSpace(job.Host)
	admission, err := db.GetInventoryHostAdmission(ctx, database, sourceHost)
	if err != nil {
		return "", fmt.Errorf("read source host %s admission: %w", sourceHost, err)
	}
	if !admission.RemoteDrainAcknowledged() {
		detail := "no admission policy is recorded"
		if admission != nil {
			detail = fmt.Sprintf("generation %d cordoned=%t delivery=%s", admission.Generation, admission.Cordoned, admission.Delivery())
		}
		return "", fmt.Errorf("job %s on %s: %w: %s", displayID, sourceHost, ErrSourceDrainNotAcknowledged, detail)
	}
	sourceGeneration := admission.Generation

	policy := poolMovePolicy(database, poolMoveConstraints(ctx, database, cfg, job))
	recheck := poolMoveRecheck(database, job, sourceGeneration, policy)

	// A pool job the source runner never received has nothing to retire there:
	// the cordon holds its dispatch, so it exists only in the database. A
	// handoff could never arm (the receiver cannot report a run it does not
	// hold), so such a job is re-placed directly when both hold: no successful
	// queue dispatch was recorded since its current attempt was created
	// (queued_at is that creation time, not a dispatch time), and the source's
	// fresh runner state positively omits it. Anything short of that (a
	// recorded dispatch, a listed entry, an unreadable state, an unreadable
	// event store) keeps the destination-first handoff.
	undispatched := false
	if dispatched, eventErr := db.JobHasEventSince(database, db.EventQueueDispatchOK, job.ID, job.QueuedAt); eventErr == nil && !dispatched {
		absent, absenceErr := sourceAbsenceObserver(sourceHost, job.ID, 10*time.Second)
		undispatched = absenceErr == nil && absent
	}

	var outcomes []string
	for _, host := range intent.Candidates {
		if host == job.Host {
			continue
		}
		now := time.Now()
		result, err := EvaluatePlacementGate(ctx, PlacementGateInput{
			Intent:  intent,
			JobID:   displayID,
			Command: job.Command,
			Host:    host,
			Now:     now,
			Policy:  policy,
			Qualify: DefaultPlacementQualifier,
			Recheck: recheck,
		})
		if err != nil {
			return "", fmt.Errorf("job %s: %w", displayID, err)
		}
		if result.Decision != PlacementAdmit {
			outcomes = append(outcomes, fmt.Sprintf("%s %s: %s", host, result.Decision, strings.Join(result.Reasons, "; ")))
			continue
		}
		qualification, err := automaticMoveQualification(job.ID, sourceHost, host, now, result)
		if err != nil {
			return "", fmt.Errorf("job %s: %w", displayID, err)
		}
		if undispatched {
			if err := poolDirectMover(database, job, host); err != nil {
				return "", fmt.Errorf("re-place undispatched job %s on admitted host %s: %w", displayID, host, err)
			}
			return host, nil
		}
		opening := db.AutomaticHandoffOpening{SourcePolicyGeneration: sourceGeneration, Admission: qualification}
		if _, err := poolMoveExecutor(ctx, database, job, host, opening); err != nil {
			return "", fmt.Errorf("move job %s to admitted host %s: %w", displayID, host, err)
		}
		return host, nil
	}
	if len(outcomes) == 0 {
		outcomes = []string{"no candidate other than the current host"}
	}
	return "", fmt.Errorf("job %s: %w: %s", displayID, ErrNoPlacementAdmitted, strings.Join(outcomes, " | "))
}

// moveUndispatchedPoolJob re-places a queued pool job that never reached its
// source runner onto host, exactly as a manual `weft job move --host` does:
// the destination was admitted by the placement gate and lies in the job's
// original pool.
func moveUndispatchedPoolJob(database *sql.DB, job *db.Job, host string) error {
	var warnings []string
	moved, err := MoveJobsToHost(database, []*db.Job{job}, host, JobMoveCallbacks{
		OnWarning: func(message string) { warnings = append(warnings, message) },
	})
	if err != nil {
		return fmt.Errorf("%w: %s", err, strings.Join(warnings, "; "))
	}
	if moved != 1 {
		return fmt.Errorf("moved %d jobs, want 1: %s", moved, strings.Join(warnings, "; "))
	}
	return nil
}
