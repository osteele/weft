package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/cloudneeds"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/runner"
)

// ClassifyNeedsForLaunch resolves every rental-bound --needs spec to an exact,
// R2-backed CloudNeed from the selected publisher's authoritative physical
// attempt. Producer locality is never a backing: a producer that shares the
// consumer's rental (same live instance or same launch batch) must still
// publish the required artifact before the consumer is admitted, and producer
// files, satisfied markers, an equal source pin, or an instance match are not
// readiness evidence. Inventory producer locality is likewise not delivery.
// Producer state is re-read so retries, replacements and instance churn are
// reflected at admission.
//
// Errors carry the cloudneeds publication sentinels where readiness has been
// classified: pending (producer still executing or publication draining),
// unknown (evidence unavailable), failed and missing (confirmed). A direct
// producer that ended without completing keeps an unclassified error: it is
// not confirmed artifact absence, and the consumer stays waitable.
func ClassifyNeedsForLaunch(
	ctx context.Context,
	database *sql.DB,
	client *r2.Client,
	job *db.Job,
) ([]cloud.CloudNeed, error) {
	if job == nil {
		return nil, fmt.Errorf("job is nil")
	}
	if len(job.Needs) == 0 {
		return nil, nil
	}
	if err := classifyNeedsLocally(ctx, database, job); err != nil {
		return nil, err
	}
	return resolveCloudNeedsFunc(ctx, database, client, append([]string(nil), job.Needs...))
}

// classifyNeedsLocally is the database-only part of ClassifyNeedsForLaunch:
// spec parsing, producer resolution and the direct producer's status gate.
// It never touches R2, so a planning owner can run it inline. A non-nil
// error is never a confirmed publication failure: it is pending, or an
// unclassified wait (a direct producer that ended without completing, a
// producer that cannot be resolved).
func classifyNeedsLocally(ctx context.Context, database *sql.DB, job *db.Job) error {
	for _, spec := range job.Needs {
		parsed, err := runner.ParseNeedsSpec(spec)
		if err != nil {
			return fmt.Errorf("parse --needs %q: %w", spec, err)
		}
		// Named assets are not bound to a producer job: always R2-staged.
		if parsed.IsAsset() {
			continue
		}
		producer, err := db.ResolveArtifactProducer(ctx, database, parsed.Path, parsed.Version)
		if err != nil {
			return fmt.Errorf("lookup producer job %s for %q: %w", ids.FormatJobID(parsed.Version), spec, err)
		}
		if producer == nil {
			return fmt.Errorf("producer job %s for %q not found", ids.FormatJobID(parsed.Version), spec)
		}

		// Replacement identity is resolved through its published attempt by
		// the shared resolver, which classifies its readiness itself.
		if producer.ID != parsed.Version {
			continue
		}

		// Cheap DB-only gate before any R2 probe. A producer that is still
		// queued or executing has nothing authoritative to stage yet, even
		// when it runs on the consumer's rental.
		if status := producer.EffectiveStatus(); status != db.StatusCompleted {
			if db.IsTerminalStatus(status) {
				return fmt.Errorf("producer job %s for %q has not completed (status=%s)",
					ids.FormatJobID(producer.ID), spec, status)
			}
			return fmt.Errorf("%w: producer job %s for %q has not completed (status=%s)",
				cloudneeds.ErrArtifactPublicationPending, ids.FormatJobID(producer.ID), spec, status)
		}
	}
	return nil
}

func confirmedCloudDependencyFailure(err error) bool {
	return errors.Is(err, cloudneeds.ErrArtifactPublicationFailed) ||
		errors.Is(err, cloudneeds.ErrArtifactPublicationMissing)
}

func cloudDependencyDiagnosis(job *db.Job, err error) error {
	if confirmedCloudDependencyFailure(err) {
		return fmt.Errorf("job %s dependency failed: %w; repair or republish the producer artifact, then restart the consumer", ids.FormatJobID(job.ID), err)
	}
	return fmt.Errorf("job %s dependency is not ready: %w", ids.FormatJobID(job.ID), err)
}

// needsAdmission is one job's rental --needs admission decision.
type needsAdmission int

const (
	// needsAdmitted: no --needs, or every need has a verified exact-attempt
	// R2 publication.
	needsAdmitted needsAdmission = iota
	// needsDeferred: a dependency is pending, unknown, or unobservable. The
	// job must not be claimed and nothing about it is written.
	needsDeferred
	// needsFailed: a dependency publication is positively confirmed failed
	// or missing; the consumer alone was failed with dependency_failed.
	needsFailed
	// needsWithdrawn: the job is no longer awaiting admission (terminal,
	// draft, or tombstoned) and simply leaves this placement.
	needsWithdrawn
)

func cloudConsumerWithdrawal(job *db.Job) error {
	status := job.EffectiveStatus()
	if status == db.StatusCanceled || status == db.StatusKilled {
		return fmt.Errorf("job %s is no longer awaiting rental admission (status=%s): %w", ids.FormatJobID(job.ID), status, db.ErrJobCanceled)
	}
	if db.IsTerminalStatus(status) || status == db.StatusDraft || job.Tombstoned {
		return fmt.Errorf("job %s is no longer awaiting rental admission (status=%s)", ids.FormatJobID(job.ID), status)
	}
	return nil
}

// admitJobCloudNeeds decides one job's --needs admission. A non-nil fatal
// error means durable state could not be recorded and the caller must stop.
// For deferred, failed and withdrawn decisions, reason explains why.
func admitJobCloudNeeds(ctx context.Context, database *sql.DB, client *r2.Client, original *db.Job) (decision needsAdmission, reason, fatal error) {
	job, decision, reason, decided := currentNeedsConsumer(database, original)
	if decided {
		return decision, reason, nil
	}
	_, classifyErr := ClassifyNeedsForLaunch(ctx, database, client, job)
	return applyCloudNeedsClassification(database, job, classifyErr)
}

// currentNeedsConsumer re-reads the consumer before any admission decision.
// decided is true when that read alone settles admission (unreadable,
// withdrawn, or no --needs); otherwise job is the current row whose
// dependencies still need classification.
func currentNeedsConsumer(database *sql.DB, original *db.Job) (job *db.Job, decision needsAdmission, reason error, decided bool) {
	job, readErr := db.GetJobByID(database, original.ID)
	if readErr != nil {
		// Unknown durable state never proves readiness.
		return nil, needsDeferred, fmt.Errorf("read job %s before dependency admission: %w", ids.FormatJobID(original.ID), readErr), true
	}
	if job == nil {
		return nil, needsWithdrawn, fmt.Errorf("job %s is no longer available for dependency admission", ids.FormatJobID(original.ID)), true
	}
	if err := cloudConsumerWithdrawal(job); err != nil {
		return job, needsWithdrawn, err, true
	}
	if len(job.Needs) == 0 {
		return job, needsAdmitted, nil, true
	}
	return job, needsDeferred, nil, false
}

// applyCloudNeedsClassification turns one exact classification of job's
// current dependencies into an admission decision. Only a positively
// confirmed failed or missing publication fails the consumer, under the
// existing dependency_failed policy; every other error defers it. Callers
// must pass a classification of job's current generation.
func applyCloudNeedsClassification(database *sql.DB, job *db.Job, classifyErr error) (decision needsAdmission, reason, fatal error) {
	if classifyErr == nil {
		return needsAdmitted, nil, nil
	}
	diagnosis := cloudDependencyDiagnosis(job, classifyErr)
	if confirmedCloudDependencyFailure(classifyErr) {
		if failErr := db.FailCloudDependency(database, job, diagnosis.Error()); failErr != nil {
			return needsFailed, diagnosis, errors.Join(diagnosis, fmt.Errorf("record dependency failure: %w", failErr))
		}
		return needsFailed, diagnosis, nil
	}
	return needsDeferred, diagnosis, nil
}

// preflightCloudNeeds checks every --needs dependency against published R2
// state before a fresh launch allocation or a reuse claim. Jobs whose needs
// are ready are returned in admitted, in input order.
//
// When allowDefer is true the batch is filtered rather than refused: a
// consumer whose dependency is not ready (pending, unknown, or unobservable)
// is returned in deferred, and a consumer whose dependency publication is
// positively confirmed failed or missing is failed alone with
// dependency_failed under the existing failure policy. Neither is claimed by
// this placement, and every other job — the producer itself and healthy
// independent siblings — stays admitted. A deferred consumer receives no
// claim, attempt, placement reason or other consumer-side write: it remains
// unplaced and a later pass admits it only after the producer's exact
// attempt has published the artifact. When nothing in the batch is admitted
// the call returns the confirmed-failure or pending error so the caller
// allocates nothing.
//
// Callers that cannot drop jobs from their batch (moves, hedge cohorts) pass
// false: any unready dependency rejects the batch without allocating a rental
// attempt, and a confirmed failure is still attributed to the consumer.
func preflightCloudNeeds(ctx context.Context, database *sql.DB, client *r2.Client, jobs []*db.Job, allowDefer bool) (admitted, deferred []*db.Job, err error) {
	admitted = make([]*db.Job, 0, len(jobs))
	var refusals, deferrals []error
	for _, original := range jobs {
		if original == nil {
			continue
		}
		decision, reason, fatal := admitJobCloudNeeds(ctx, database, client, original)
		if fatal != nil {
			return nil, nil, fatal
		}
		switch decision {
		case needsAdmitted:
			admitted = append(admitted, original)
			continue
		case needsDeferred:
			if !allowDefer {
				return nil, nil, reason
			}
			slog.Info("deferring consumer until its producer's exact attempt publishes",
				"component", "dependency_admission", "job_id", original.ID, "reason", reason)
			deferred = append(deferred, original)
			deferrals = append(deferrals, reason)
		default:
			if !allowDefer {
				return nil, nil, reason
			}
			refusals = append(refusals, reason)
		}
	}
	if len(admitted) == 0 {
		switch {
		case len(refusals) > 0:
			return nil, deferred, errors.Join(refusals...)
		case len(deferred) > 0:
			return nil, deferred, errors.Join(
				fmt.Errorf("%w: every job in this placement waits for an unpublished producer artifact",
					cloudneeds.ErrArtifactPublicationPending),
				errors.Join(deferrals...))
		}
	}
	return admitted, deferred, nil
}

// FilterRentalNeedsReady partitions rental candidates before any planning
// side effect — reuse submission, runaway-breaker evaluation, eligibility
// events, grouping, disk estimation, offer search, rental ceilings, run-rate
// or cost projection, placement-reason bookkeeping, handoffs. It applies the
// same exact-attempt R2 verification as the launch and reuse preflight:
// only jobs whose every --needs producer has a positively verified
// publication remain in ready. A waiting job is neither claimed nor written
// to the job row; its reason is returned separately for in-memory pass and
// status surfaces. A confirmed publication failure fails only that consumer,
// under the existing failure policy, and it appears in neither list. Inventory-tagged jobs are not rental
// candidates and pass through untouched.
//
// source decides how R2 publication readiness is learned. A sustained
// planning loop passes ObserveNeeds with the NeedsObserver it owns: the R2
// probe runs off the pass, the pass only applies a completed observation of
// the consumer's current dependency generation, and a consumer without one
// waits. A one-shot manual operation may pass AwaitNeeds to classify inline
// under its own context. The zero NeedsSource observes nothing: consumers
// with --needs wait.
func FilterRentalNeedsReady(ctx context.Context, database *sql.DB, client *r2.Client, source NeedsSource, jobs []*db.Job) (ready, waiting []*db.Job, reasons map[int64]string) {
	ready = make([]*db.Job, 0, len(jobs))
	reasons = make(map[int64]string)
	round := source.observer.beginRound()
	defer source.observer.endRound(round)
	for _, job := range jobs {
		if job == nil {
			continue
		}
		if job.HasTag(db.TagInventory) {
			ready = append(ready, job)
			continue
		}
		if database == nil {
			// Publication cannot be verified without durable state.
			waiting = append(waiting, job)
			reasons[job.ID] = "rental needs admission unknown: database unavailable"
			continue
		}
		decision, reason, fatal := source.admit(ctx, database, client, job)
		if fatal != nil {
			// The failure could not be recorded; the consumer must not be
			// planned either way, and a later pass retries.
			slog.Warn("dependency admission could not record its decision",
				"component", "dependency_admission", "job_id", job.ID, "error", fatal)
			waiting = append(waiting, job)
			reasons[job.ID] = fmt.Sprintf("rental needs admission unknown: %v", fatal)
			continue
		}
		switch decision {
		case needsAdmitted:
			ready = append(ready, job)
		case needsDeferred:
			slog.Debug("rental planning skips consumer until its producer publishes",
				"component", "dependency_admission", "job_id", job.ID, "reason", reason)
			waiting = append(waiting, job)
			reasons[job.ID] = fmt.Sprintf("rental needs admission unknown: %v", reason)
		default:
			slog.Info("rental planning drops consumer",
				"component", "dependency_admission", "job_id", job.ID, "reason", reason)
		}
	}
	return ready, waiting, reasons
}
