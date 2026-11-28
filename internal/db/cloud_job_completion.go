package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/status"
)

// recordCloudCompletionLockHook, when non-nil, is consulted at the start of each
// completion write attempt. Tests set it to simulate transient SQLITE_BUSY so the
// retry wrapper can be exercised end-to-end; it is nil in production.
var recordCloudCompletionLockHook func() error

// recordCloudCompletionPreWriteHook, when non-nil, runs after every pre-read
// validation and immediately before the completion UPDATEs, receiving the
// attempt the writes are about to target (the explicit run, or the validated
// authoritative attempt for unscoped reports). Tests use it to interleave a
// concurrent supersede/abandon/force-close into the read-to-write window so the
// write-side fences can be exercised end-to-end; it is nil in production.
var recordCloudCompletionPreWriteHook func(database *sql.DB, jobID, runID int64)

// recordCloudCompletionPostValidationHook, when non-nil, runs immediately after
// an unscoped completion validates its target attempt and before the write path
// uses that attempt's launch identity. Tests use it to interleave a concurrent
// retry into the validation-to-launch window so the launch pinning can be
// exercised end-to-end; it is nil in production.
var recordCloudCompletionPostValidationHook func(database *sql.DB, jobID, runID int64)

var (
	// ErrCloudCompletionAttemptNotFound marks a completion for a run that no longer has a DB attempt row.
	ErrCloudCompletionAttemptNotFound = errors.New("cloud completion attempt not found")
	// ErrCloudCompletionAttemptAbandoned marks a completion for a run that has been removed from job authority.
	ErrCloudCompletionAttemptAbandoned = errors.New("cloud completion attempt abandoned")
	// ErrCloudCompletionChronologyConflict marks a completion whose positive
	// facts contradict the target attempt's own recorded facts: an end before
	// the attempt's recorded start (the signature of predecessor completion
	// data attributed to a later attempt), a start after the attempt's
	// recorded end, a self-contradictory report, or a fact-less status flip
	// against an attempt already decided as superseded. The write is refused
	// in full; the row keeps its status, exit, times, failure, outcome, and
	// launch attribution. This error is deliberately NOT part of
	// IsPermanentCloudCompletionNoop: the selected attempt may not have
	// produced its own completion yet, so attempt-scoped markers must stay
	// available for it (see campaign.MarkRejectedCompletionProcessed for the
	// identity-less-key settlement rule).
	ErrCloudCompletionChronologyConflict = errors.New("cloud completion chronology conflicts with attempt record")
)

// CloudJobCompletionResult describes the DB effects of a cloud completion.
type CloudJobCompletionResult struct {
	LaunchID     int64
	Transitioned bool
	// StopEvidenceApplied reports replacement of synthetic stop/teardown or
	// verified orphan bookkeeping with this exact attempt's physical report.
	// The attempt was already terminal, so this correction fires no duplicate
	// terminal hook and never clears the job's requested pause or stop.
	StopEvidenceApplied bool
}

// IsPermanentCloudCompletionNoop reports whether a completion can never be recorded for its run.
func IsPermanentCloudCompletionNoop(err error) bool {
	return errors.Is(err, ErrCloudCompletionAttemptNotFound) || errors.Is(err, ErrCloudCompletionAttemptAbandoned) || errors.Is(err, ErrHedgeAuthorityLost)
}

// RecordCloudJobCompletion updates the job attempt in the DB with the given
// exit code, times, and failure reason. Returns the cloud instance ID if the
// job was assigned to one.
//
// markerLastModified is the LastModified timestamp of the R2 .complete marker
// (zero time if unavailable). It is used as a fallback for end_time when the
// completion JSON is missing — the marker is uploaded by the agent immediately
// after the job exits, so its LastModified is within ~1s of the true end time.
//
// When neither endTimeUnix nor markerLastModified yields a real timestamp, the
// row is left with NULL end_time and last_synced_status is cleared so that
// NeedsCloudCompletionBackfill keeps returning true and a later sync that
// finds the JSON will overwrite the placeholder values. This avoids silently
// substituting wall-clock sync time as a completion timestamp.
//
// killReason is the kill_reason from the completion record ("" when absent).
// KillReasonUserKill means the non-zero exit was produced by weft's own kill
// signal: the marker confirms the user's stop, so the attempt keeps its
// user-intended killed/canceled status (with metadata backfilled) rather than
// being recorded as failed.
//
// The write is retried on transient SQLITE_BUSY. Under multi-process contention
// (concurrent agents, TUIs, and sync/reconcile passes all writing jobs.db) a
// lock burst must not drop the completion — dropping it leaves a finished job
// stuck in "running" and corrupts the DB, the system's source of truth. The
// body is idempotent on re-entry: a partially-applied completion re-runs as a
// same-status no-op (see checkTransition and the target-state UPDATEs below).
func RecordCloudJobCompletion(database *sql.DB, jobID int64, exitCode int, startTimeUnix, endTimeUnix int64, failureReason, killReason string, markerLastModified time.Time, runID int64, outcomes ...*CompletionSemanticOutcome) (int64, error) {
	result, err := RecordCloudJobCompletionWithTransition(database, jobID, exitCode, startTimeUnix, endTimeUnix, failureReason, killReason, markerLastModified, runID, outcomes...)
	return result.LaunchID, err
}

// RecordCloudJobCompletionWithTransition is like RecordCloudJobCompletion, and
// also reports whether this call moved an attempt into terminal state.
func RecordCloudJobCompletionWithTransition(database *sql.DB, jobID int64, exitCode int, startTimeUnix, endTimeUnix int64, failureReason, killReason string, markerLastModified time.Time, runID int64, outcomes ...*CompletionSemanticOutcome) (CloudJobCompletionResult, error) {
	failureReason = SanitizeFailureReason(failureReason)
	var semantic *CompletionSemanticOutcome
	if len(outcomes) > 0 {
		semantic = outcomes[0]
	}
	return RetryOnDatabaseLockedValue(context.Background(), "record cloud job completion", func() (CloudJobCompletionResult, error) {
		if recordCloudCompletionLockHook != nil {
			if err := recordCloudCompletionLockHook(); err != nil {
				return CloudJobCompletionResult{}, err
			}
		}
		return recordCloudJobCompletion(database, jobID, exitCode, startTimeUnix, endTimeUnix, failureReason, killReason, markerLastModified, runID, semantic)
	})
}

func recordCloudJobCompletion(database *sql.DB, jobID int64, exitCode int, startTimeUnix, endTimeUnix int64, failureReason, killReason string, markerLastModified time.Time, runID int64, semantic *CompletionSemanticOutcome) (CloudJobCompletionResult, error) {
	if semantic != nil && semantic.Failed() {
		failureReason = SanitizeFailureReason(semantic.FailureReason())
	}
	targetStatus := StatusCompleted
	outcome := AttemptOutcomeCompleted
	if exitCode != 0 {
		targetStatus = StatusFailed
		outcome = AttemptOutcomeFailed
		stopIntent, err := requestedStopStatus(database, jobID)
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		cur, err := completionAttemptStatus(database, jobID, runID)
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		switch {
		case killReason == KillReasonUserKill:
			outcome = AttemptOutcomeCancelled
			switch {
			case IsTerminalStatus(cur):
				targetStatus = cur
			case stopIntent != "":
				// A stop recorded as intent left the attempt open; the
				// kill's exit lands under the stop the user asked for.
				targetStatus = stopIntent
			default:
				targetStatus = StatusKilled
			}
		case stopIntent != "" && (cur == StatusCanceled || cur == StatusKilled):
			// Stop or teardown bookkeeping already closed the attempt under
			// the user's stop. Its own interrupted exit is backfilled under
			// that status rather than re-statusing it failed, so a replay of
			// the same report stays a same-status no-op.
			targetStatus = cur
			outcome = AttemptOutcomeCancelled
		}
	}
	if exitCode == 0 && semantic != nil && semantic.Failed() {
		targetStatus = StatusFailed
		outcome = AttemptOutcomeFailed
	}
	if exitCode == 0 && semantic == nil {
		var priorFailure string
		var err error
		if runID > 0 {
			err = database.QueryRow(`SELECT COALESCE(failure_reason, '') FROM job_attempts WHERE id = ? AND job_id = ?`, runID, jobID).Scan(&priorFailure)
		} else {
			err = database.QueryRow(`SELECT COALESCE(failure_reason, '') FROM authoritative_job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`, jobID).Scan(&priorFailure)
		}
		if err != nil && err != sql.ErrNoRows {
			return CloudJobCompletionResult{}, err
		}
		if priorFailure == FailureReasonWorkerHarnessFailed || priorFailure == FailureReasonWorkerResultFailed {
			targetStatus, outcome, failureReason = StatusFailed, AttemptOutcomeFailed, priorFailure
		}
	}
	var cloudInstanceID sql.NullInt64
	var attemptTargetKind JobTargetKind
	// Positive facts of the row the completion will be attributed to, loaded
	// during validation and carried for the write-side mirror checks.
	var storedStart, storedEnd sql.NullInt64
	var storedOutcome sql.NullString
	// authoritativeRunID pins the exact validated row: the unscoped UPDATEs
	// must stamp the row that was validated, never whichever attempt is
	// latest when the UPDATE happens to run (a supersede/retry that lands in
	// the read-to-write window must not redirect the payload).
	authoritativeRunID := int64(0)
	hedgeAttempt := false
	hedgeAuthorized := false
	hedgeStopped := false

	// endTimeUnix == 0 means the completion JSON wasn't ingested. Prefer the
	// marker's LastModified (close to true end time); leave NULL otherwise so
	// the row remains backfill-eligible. effectiveEndTime mirrors endTimeArg
	// as a plain int64 (0 = unknown) for the chronology validation, keeping
	// unknown distinguishable from an observed time.
	var endTimeArg any
	effectiveEndTime := int64(0)
	authoritativeTimes := endTimeUnix != 0
	switch {
	case endTimeUnix != 0:
		endTimeArg = endTimeUnix
		effectiveEndTime = endTimeUnix
	case !markerLastModified.IsZero():
		endTimeArg = markerLastModified.Unix()
		effectiveEndTime = markerLastModified.Unix()
	default:
		endTimeArg = nil
	}

	var startTimeArg any
	if startTimeUnix != 0 {
		startTimeArg = startTimeUnix
	} else {
		startTimeArg = nil
	}

	// last_synced_status: only mark fully synced when we have authoritative
	// times from the completion JSON. On the marker-only path, leave it NULL
	// so backfill stays armed for a later sync that finds the JSON.
	var lastSyncedStatusArg any
	if authoritativeTimes {
		lastSyncedStatusArg = targetStatus
	} else {
		lastSyncedStatusArg = nil
	}

	if runID > 0 {
		var abandonedAt sql.NullInt64
		err := database.QueryRow(
			`SELECT launch_id, abandoned_at, start_time, end_time, cloud_outcome,
			        CASE WHEN launch_id IS NULL THEN COALESCE((SELECT kind FROM execution_targets WHERE id = job_attempts.target_id), '') ELSE '' END
			 FROM job_attempts WHERE id = ? AND job_id = ?`,
			runID, jobID,
		).Scan(&cloudInstanceID, &abandonedAt, &storedStart, &storedEnd, &storedOutcome, &attemptTargetKind)
		if err == sql.ErrNoRows {
			return CloudJobCompletionResult{}, fmt.Errorf("%w: job %d run %d", ErrCloudCompletionAttemptNotFound, jobID, runID)
		}
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		if abandonedAt.Valid {
			return CloudJobCompletionResult{}, fmt.Errorf("%w: job %d run %d", ErrCloudCompletionAttemptAbandoned, jobID, runID)
		}
		authoritativeRunID = runID
		var authorized int
		var requested sql.NullString
		if err := database.QueryRow(`SELECT EXISTS(SELECT 1 FROM hedge_attempts WHERE attempt_id=?),
			EXISTS(SELECT 1 FROM hedge_job_authority WHERE job_id=? AND selected_attempt_id=?),
			(SELECT requested_status FROM jobs WHERE id=?)`, runID, jobID, runID, jobID).Scan(&hedgeAttempt, &authorized, &requested); err != nil {
			return CloudJobCompletionResult{}, err
		}
		hedgeAuthorized = authorized != 0
		hedgeStopped = requested.Valid && (requested.String == StatusCanceled || requested.String == StatusKilled || requested.String == StatusDraft)
	} else {
		hedged, err := IsHedgedJob(database, jobID)
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		if hedged {
			return CloudJobCompletionResult{}, fmt.Errorf("%w: unscoped completion for hedged job %d", ErrHedgeAuthorityLost, jobID)
		}
		// The unscoped report is validated against the exact row it will be
		// attributed to, including that row's positive chronology and decisive
		// outcome. Legacy markers without run identity must not turn "identity
		// absent" into "belongs to whichever attempt is authoritative now".
		// The row's launch_id is loaded in the same read: launch attribution
		// comes from the same validated physical attempt, never from
		// job_status or whichever attempt is latest when the write runs (a
		// retry landing in this window must not lend its launch to a
		// completion it did not produce).
		var fromStatus string
		if err := database.QueryRow(`SELECT id, status, start_time, end_time, cloud_outcome, launch_id,
			CASE WHEN launch_id IS NULL THEN COALESCE((SELECT kind FROM execution_targets WHERE id = job_attempts.target_id), '') ELSE '' END
			FROM job_attempts WHERE id = `+latestAuthoritativeAttemptSubquery,
			jobID).Scan(&authoritativeRunID, &fromStatus, &storedStart, &storedEnd, &storedOutcome, &cloudInstanceID, &attemptTargetKind); err != nil {
			return CloudJobCompletionResult{}, err
		}
		if _, err := status.ValidateTransition(fromStatus, targetStatus, true); err != nil {
			return CloudJobCompletionResult{}, err
		}
		if err := validateCloudCompletionChronology(jobID, authoritativeRunID, storedStart, storedEnd, storedOutcome, startTimeUnix, effectiveEndTime); err != nil {
			return CloudJobCompletionResult{}, err
		}
		if recordCloudCompletionPostValidationHook != nil {
			recordCloudCompletionPostValidationHook(database, jobID, authoritativeRunID)
		}
	}
	// Narrow, evidence-backed correction of stop/teardown bookkeeping. It
	// runs before the general chronology validation because that validation
	// rightly refuses a start after the recorded end — and a request-time end
	// written by cancel bookkeeping is exactly what an in-flight dispatch
	// starts after (wb303). Only the exact run, only rows whose recorded end is
	// provably bookkeeping, and only with the report's own positive
	// chronology; everything else falls through to the general path.
	if runID > 0 && !hedgeAttempt {
		applied, err := applyCompletionOverStopBookkeeping(database, jobID, runID, targetStatus, outcome, exitCode,
			startTimeUnix, effectiveEndTime, lastSyncedStatusArg, failureReason)
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		if applied {
			return CloudJobCompletionResult{LaunchID: cloudInstanceID.Int64, StopEvidenceApplied: true}, nil
		}
	}
	if hedgeAttempt {
		if hedgeStopped {
			return CloudJobCompletionResult{}, fmt.Errorf("%w: user stop requested for hedged job %d", ErrHedgeAuthorityLost, jobID)
		}
	}
	// Run-scoped chronology validation runs after stop-intent resolution (a
	// user-stopped job keeps its permanent refusal) but before every write,
	// including the unselected hedge physical audit: a completion whose
	// positive facts contradict the attempt's recorded chronology must not
	// stamp the row in any capacity. The unscoped path already validated
	// against its pinned row above.
	if runID > 0 {
		if err := validateCloudCompletionChronology(jobID, runID, storedStart, storedEnd, storedOutcome, startTimeUnix, effectiveEndTime); err != nil {
			return CloudJobCompletionResult{}, err
		}
	}
	if hedgeAttempt && !hedgeAuthorized {
		if err := recordHedgePhysicalCompletion(database, jobID, runID, targetStatus, exitCode, startTimeArg, endTimeArg, lastSyncedStatusArg, failureReason, outcome); err != nil {
			return CloudJobCompletionResult{}, err
		}
		return CloudJobCompletionResult{LaunchID: cloudInstanceID.Int64}, fmt.Errorf("%w: job %d run %d", ErrHedgeAuthorityLost, jobID, runID)
	}

	// The unscoped path's launch identity was pinned with its target attempt
	// during validation above. Unlike the historical job_status and
	// latest-authoritative-attempt lookups that used to run here, no later
	// read may replace it: a concurrent retry can advance both of those to a
	// newer attempt, and reporting that attempt's launch for a completion the
	// newer attempt never produced would hand its host observations and
	// settlement to the wrong rental. A launch that is missing on the pinned
	// attempt stays missing — absence is not positive evidence of another
	// launch, and only fenced sibling inference below may fill it.
	// Last fence gate: any test-injected (or future) interleaving hook runs
	// with the pinned target so races can be staged between validation and
	// the UPDATEs below; the UPDATEs re-derive eligibility from the row
	// itself, so a mid-flight supersede/abandon/force-close cannot stamp.
	targetRunID := authoritativeRunID
	if recordCloudCompletionPreWriteHook != nil {
		recordCloudCompletionPreWriteHook(database, jobID, targetRunID)
	}

	transitioned := false
	// consumed records whether any fenced completion UPDATE actually wrote the
	// pinned row during this call. Those UPDATEs' WHERE clauses re-derive
	// pinning, authority, and chronology atomically at the actual write, so a
	// landed write is its own proof and needs no post-hoc re-read (a fresh
	// read could only observe a later, unrelated interleave). Only when every
	// fenced write matched zero rows is the outcome ambiguous — refused vs.
	// already-consistent — and classification requires re-reading the row.
	consumed := false
	if runID > 0 && semantic != nil && semantic.Failed() && exitCode == 0 {
		res, err := database.Exec(
			`UPDATE job_attempts
			    SET status = ?, exit_code = ?, start_time = COALESCE(?, start_time),
			        end_time = COALESCE(?, end_time), last_synced_status = ?,
			        failure_reason = ?, cloud_outcome = ?
			  WHERE id = ? AND job_id = ? AND status = ? AND abandoned_at IS NULL
			    AND (NOT EXISTS (SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id=job_attempts.id)
			         OR EXISTS (SELECT 1 FROM hedge_job_authority hja WHERE hja.job_id=job_attempts.job_id AND hja.selected_attempt_id=job_attempts.id))
			    `+completionChronologyFence+`
			    `+completionSupersededRevivalFence,
			StatusFailed, exitCode, startTimeArg, endTimeArg, lastSyncedStatusArg, failureReason, AttemptOutcomeFailed,
			runID, jobID, StatusCompleted,
			endTimeArg, endTimeArg, startTimeArg, startTimeArg,
			startTimeArg, endTimeArg,
		)
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		transitioned = n > 0
		consumed = n > 0
	}
	// Cloud completion is authoritative for the live owner attempt. Abandoned
	// move attempts are audit rows and must not be revived by late source or
	// destination completion metadata.
	if runID > 0 {
		res, err := database.Exec(
			`UPDATE job_attempts
			 SET status = ?, exit_code = ?, start_time = COALESCE(?, start_time), end_time = COALESCE(?, end_time), last_synced_status = ?,
			     failure_reason = COALESCE(NULLIF(?, ''), failure_reason),
			     cloud_outcome = ?
			 WHERE id = ? AND job_id = ? AND abandoned_at IS NULL
			   AND (NOT EXISTS (SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id=job_attempts.id)
			        OR EXISTS (SELECT 1 FROM hedge_job_authority hja WHERE hja.job_id=job_attempts.job_id AND hja.selected_attempt_id=job_attempts.id))
			   AND (NOT EXISTS (SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id=job_attempts.id)
			        OR NOT EXISTS (SELECT 1 FROM jobs j WHERE j.id=job_attempts.job_id AND j.requested_status IN (?, ?, ?)))
			   AND status NOT IN (?, ?, ?, ?, ?, ?)
			   `+completionChronologyFence+`
			   `+completionSupersededRevivalFence,
			targetStatus, exitCode, startTimeArg, endTimeArg, lastSyncedStatusArg, failureReason, outcome, runID, jobID,
			StatusCanceled, StatusKilled, StatusDraft,
			StatusCompleted, StatusDead, StatusFailed, StatusKilled, StatusCanceled, StatusDraft,
			endTimeArg, endTimeArg, startTimeArg, startTimeArg,
			startTimeArg, endTimeArg,
		)
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		transitioned = transitioned || n > 0
		consumed = consumed || n > 0
		if !transitioned {
			if err := checkTransition(database, jobID, targetStatus, true, status.SourceR2Completion); err != nil {
				return CloudJobCompletionResult{}, err
			}
			res, err := database.Exec(
				`UPDATE job_attempts
				 SET status = ?, exit_code = ?, start_time = COALESCE(?, start_time), end_time = COALESCE(?, end_time), last_synced_status = ?,
				     failure_reason = COALESCE(NULLIF(?, ''), failure_reason),
				     cloud_outcome = ?
				 WHERE id = ? AND job_id = ? AND abandoned_at IS NULL
				   AND (NOT EXISTS (SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id=job_attempts.id)
				        OR EXISTS (SELECT 1 FROM hedge_job_authority hja WHERE hja.job_id=job_attempts.job_id AND hja.selected_attempt_id=job_attempts.id))
				   AND (NOT EXISTS (SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id=job_attempts.id)
				        OR NOT EXISTS (SELECT 1 FROM jobs j WHERE j.id=job_attempts.job_id AND j.requested_status IN (?, ?, ?)))
				   `+completionChronologyFence+`
				   `+completionSupersededRevivalFence,
				targetStatus, exitCode, startTimeArg, endTimeArg, lastSyncedStatusArg, failureReason, outcome, runID, jobID,
				StatusCanceled, StatusKilled, StatusDraft,
				endTimeArg, endTimeArg, startTimeArg, startTimeArg,
				startTimeArg, endTimeArg,
			)
			if err != nil {
				return CloudJobCompletionResult{}, err
			}
			filled, err := res.RowsAffected()
			if err != nil {
				return CloudJobCompletionResult{}, err
			}
			consumed = consumed || filled > 0
			if hedgeAttempt && filled == 0 {
				if err := recordHedgePhysicalCompletion(database, jobID, runID, targetStatus, exitCode, startTimeArg, endTimeArg, lastSyncedStatusArg, failureReason, outcome); err != nil {
					return CloudJobCompletionResult{}, err
				}
				return CloudJobCompletionResult{}, fmt.Errorf("%w: job %d run %d lost authority during completion", ErrHedgeAuthorityLost, jobID, runID)
			}
		}
	} else {
		res, err := database.Exec(
			`UPDATE job_attempts
			 SET status = ?, exit_code = ?, start_time = COALESCE(?, start_time), end_time = COALESCE(?, end_time), last_synced_status = ?,
			     failure_reason = COALESCE(NULLIF(?, ''), failure_reason),
			     cloud_outcome = ?
			 WHERE id = ? AND job_id = ? AND abandoned_at IS NULL
			   AND NOT EXISTS (SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id = job_attempts.id)
			   AND status NOT IN (?, ?, ?, ?, ?, ?)
			   `+completionChronologyFence+`
			   `+completionSupersededRevivalFence,
			targetStatus, exitCode, startTimeArg, endTimeArg, lastSyncedStatusArg, failureReason, outcome,
			authoritativeRunID, jobID,
			StatusCompleted, StatusDead, StatusFailed, StatusKilled, StatusCanceled, StatusDraft,
			endTimeArg, endTimeArg, startTimeArg, startTimeArg,
			startTimeArg, endTimeArg,
		)
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		n, err := res.RowsAffected()
		if err != nil {
			return CloudJobCompletionResult{}, err
		}
		transitioned = n > 0
		consumed = n > 0
		if !transitioned {
			res, err := database.Exec(
				`UPDATE job_attempts
				 SET status = ?, exit_code = ?, start_time = COALESCE(?, start_time), end_time = COALESCE(?, end_time), last_synced_status = ?,
				     failure_reason = COALESCE(NULLIF(?, ''), failure_reason),
				     cloud_outcome = ?
				 WHERE id = ? AND job_id = ? AND abandoned_at IS NULL
				   AND NOT EXISTS (SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id = job_attempts.id)
				   `+completionChronologyFence+`
				   `+completionSupersededRevivalFence,
				targetStatus, exitCode, startTimeArg, endTimeArg, lastSyncedStatusArg, failureReason, outcome,
				authoritativeRunID, jobID,
				endTimeArg, endTimeArg, startTimeArg, startTimeArg,
				startTimeArg, endTimeArg,
			)
			if err != nil {
				return CloudJobCompletionResult{}, err
			}
			filled, err := res.RowsAffected()
			if err != nil {
				return CloudJobCompletionResult{}, err
			}
			consumed = consumed || filled > 0
		}
	}

	// Only an ambiguous outcome needs a fresh read to classify: when every
	// fenced write above matched zero rows, the row could either carry an
	// already-consistent completion (idempotent backfill) or have refused the
	// payload after the pre-read (a concurrent started-marker stamp, supersede,
	// abandon, or force-close). A landed fenced write is its own atomic proof.
	// A refused classification returns here, before the launch inference
	// below, so a refused payload never gains launch/host attribution and is
	// never reported as consumed success to the marker-settlement callers.
	if !consumed {
		if err := recheckCloudCompletionChronology(database, jobID, authoritativeRunID, startTimeUnix, effectiveEndTime); err != nil {
			return CloudJobCompletionResult{}, err
		}
	}

	// A launchless non-inventory attempt may need rental attribution from a
	// sibling launch that ran other jobs from the same original launch.
	// Inventory completions delivered through R2 retain their canonical host
	// target instead. The attribution UPDATE carries the same chronology
	// fence as the completion UPDATEs: it re-derives, atomically at the actual
	// write, that the pinned row is still the validated attempt, still lacks
	// launch attribution, and still fits the payload's positive facts.
	if !cloudInstanceID.Valid && attemptTargetKind != JobTargetInventoryHost {
		inferredID, err := inferSiblingLaunch(database, jobID)
		if err == nil && inferredID > 0 {
			host := LaunchHost(inferredID)
			var res sql.Result
			if runID > 0 {
				res, err = database.Exec(`
					UPDATE job_attempts
					SET launch_id = ?,
					    host = CASE WHEN (host = '' OR host IS NULL) THEN ? ELSE host END
					WHERE id = ? AND job_id = ? AND launch_id IS NULL AND abandoned_at IS NULL
					`+completionChronologyFence,
					inferredID, host, runID, jobID,
					endTimeArg, endTimeArg, startTimeArg, startTimeArg,
				)
			} else {
				res, err = database.Exec(`
					UPDATE job_attempts
					SET launch_id = ?,
					    host = CASE WHEN (host = '' OR host IS NULL) THEN ? ELSE host END
					WHERE id = ? AND job_id = ? AND launch_id IS NULL AND abandoned_at IS NULL
					`+completionChronologyFence,
					inferredID, host, authoritativeRunID, jobID,
					endTimeArg, endTimeArg, startTimeArg, startTimeArg,
				)
			}
			if err != nil {
				return CloudJobCompletionResult{}, fmt.Errorf("set inferred launch_id for job %d: %w", jobID, err)
			}
			attributed, err := res.RowsAffected()
			if err != nil {
				return CloudJobCompletionResult{}, fmt.Errorf("set inferred launch_id for job %d: %w", jobID, err)
			}
			if attributed > 0 {
				return CloudJobCompletionResult{LaunchID: inferredID, Transitioned: transitioned}, nil
			}
			// The fenced attribution matched zero rows: another writer set the
			// launch, or the row's facts changed after classification. When no
			// completion write landed in this call the payload is still
			// unconsumed, so reclassify before reporting success; when a
			// fenced write did land, the payload was consumed at that write
			// and the attribution race is benign — report without claiming
			// the inferred launch.
			if !consumed {
				if err := recheckCloudCompletionChronology(database, jobID, authoritativeRunID, startTimeUnix, effectiveEndTime); err != nil {
					return CloudJobCompletionResult{}, err
				}
			}
		}
	}

	if cloudInstanceID.Valid {
		return CloudJobCompletionResult{LaunchID: cloudInstanceID.Int64, Transitioned: transitioned}, nil
	}
	return CloudJobCompletionResult{Transitioned: transitioned}, nil
}

func completionTimeValue(value any) int64 {
	if timestamp, ok := value.(int64); ok {
		return timestamp
	}
	return 0
}

// recheckCloudCompletionChronology re-reads the pinned attempt to classify an
// ambiguous all-fenced-writes-matched-zero outcome. It mirrors the pre-read
// refusal precedence so classification stays typed:
//
//   - a row that no longer exists keeps the missing-attempt refusal — absent
//     physical identity is not a successful observation, and returning nil
//     here would let a payload that never landed fall through to launch
//     inference and be reported to callers as consumed success;
//   - an abandoned row keeps the abandonment refusal;
//   - a row whose positive facts contradict the report keeps
//     ErrCloudCompletionChronologyConflict rather than being misread as
//     lost authority;
//   - an attempt that lost hedge authority mid-flight (registered as an
//     unselected hedge attempt after the pre-read) keeps the hedge refusal
//     that the fenced UPDATEs just enforced;
//
// and only a row that is present, owned, and consistent means the report was
// already applied (idempotent replay) and the caller may proceed.
func recheckCloudCompletionChronology(database *sql.DB, jobID, runID, startTimeUnix, endTimeUnix int64) error {
	var storedStart, storedEnd, abandonedAt sql.NullInt64
	var storedOutcome sql.NullString
	err := database.QueryRow(`SELECT start_time, end_time, cloud_outcome, abandoned_at FROM job_attempts WHERE id = ? AND job_id = ?`, runID, jobID).Scan(&storedStart, &storedEnd, &storedOutcome, &abandonedAt)
	if err == sql.ErrNoRows {
		return fmt.Errorf("%w: job %d run %d", ErrCloudCompletionAttemptNotFound, jobID, runID)
	}
	if err != nil {
		return err
	}
	if abandonedAt.Valid {
		return fmt.Errorf("%w: job %d run %d", ErrCloudCompletionAttemptAbandoned, jobID, runID)
	}
	if err := validateCloudCompletionChronology(jobID, runID, storedStart, storedEnd, storedOutcome, startTimeUnix, endTimeUnix); err != nil {
		return err
	}
	var unselectedHedge int
	if err := database.QueryRow(`SELECT EXISTS(SELECT 1 FROM hedge_attempts WHERE attempt_id = ?)
		AND NOT EXISTS(SELECT 1 FROM hedge_job_authority WHERE job_id = ? AND selected_attempt_id = ?)`,
		runID, jobID, runID).Scan(&unselectedHedge); err != nil {
		return err
	}
	if unselectedHedge != 0 {
		return fmt.Errorf("%w: job %d run %d lost authority during completion", ErrHedgeAuthorityLost, jobID, runID)
	}
	return nil
}

// completionChronologyFence is the write-side CAS bound mirroring
// validateCloudCompletionChronology inside every completion UPDATE: the
// statement itself re-checks, atomically, that the report's positive terminal
// times still fit between the attempt's recorded start and end. Pre-read
// checks alone are insufficient because a concurrent supersede, started-marker
// stamp, or force-close can change the row's facts between the read and the
// UPDATE. Bind args, in order: endTimeArg, endTimeArg, startTimeArg,
// startTimeArg.
const completionChronologyFence = `AND (? IS NULL OR start_time IS NULL OR start_time = 0 OR start_time <= ?)
			   AND (? IS NULL OR end_time IS NULL OR end_time = 0 OR end_time >= ?)`

// completionSupersededRevivalFence refuses to stamp a completion carrying no
// positive chronology of its own onto an attempt whose decisive outcome is
// already superseded (AttemptOutcomeSuperseded). Such a row was closed by an
// internal decision; a bare status claim would revive it with borrowed
// authority. Reports with consistent evidence still backfill those rows.
// Bind args, in order: startTimeArg, endTimeArg.
const completionSupersededRevivalFence = `AND (COALESCE(cloud_outcome, '') <> '` + AttemptOutcomeSuperseded + `' OR ? IS NOT NULL OR ? IS NOT NULL)`

// validateCloudCompletionChronology rejects a completion whose positive facts
// contradict the selected attempt's own recorded positive facts. Only
// observed values participate: incoming 0 and stored NULL/0 mean "unknown",
// never the epoch, so missing identity or timestamps are not invented into
// facts and unknown stays distinguishable from observed time.
//
//   - A report end before the attempt's recorded start is the signature of
//     predecessor completion data being attributed to a later attempt (the
//     recorded incident: a superseded retry whose row kept its own start while
//     being stamped with the prior successful attempt's earlier end).
//   - A report start after the attempt's recorded end describes a different
//     generation of the job.
//   - A report that ends before it starts contradicts itself.
//   - A fact-less report (no start, no end, not even a marker LastModified)
//     may not flip an attempt already decided as superseded: nothing in it
//     proves attribution, and stamping would revive that attempt.
//
// The returned error wraps ErrCloudCompletionChronologyConflict, which is
// deliberately refusable rather than a permanent noop: the selected attempt
// may still produce its own true completion, so settlement callers keep
// attempt-scoped markers available.
func validateCloudCompletionChronology(jobID, runID int64, storedStart, storedEnd sql.NullInt64, storedOutcome sql.NullString, startTimeUnix, endTimeUnix int64) error {
	if startTimeUnix > 0 && endTimeUnix > 0 && endTimeUnix < startTimeUnix {
		return fmt.Errorf("%w: job %d run %d report ends at %d before it starts at %d",
			ErrCloudCompletionChronologyConflict, jobID, runID, endTimeUnix, startTimeUnix)
	}
	if endTimeUnix > 0 && storedStart.Valid && storedStart.Int64 > 0 && endTimeUnix < storedStart.Int64 {
		return fmt.Errorf("%w: job %d run %d report end %d precedes recorded start %d",
			ErrCloudCompletionChronologyConflict, jobID, runID, endTimeUnix, storedStart.Int64)
	}
	if startTimeUnix > 0 && storedEnd.Valid && storedEnd.Int64 > 0 && startTimeUnix > storedEnd.Int64 {
		return fmt.Errorf("%w: job %d run %d report start %d follows recorded end %d",
			ErrCloudCompletionChronologyConflict, jobID, runID, startTimeUnix, storedEnd.Int64)
	}
	if startTimeUnix <= 0 && endTimeUnix <= 0 && storedOutcome.Valid && storedOutcome.String == AttemptOutcomeSuperseded {
		return fmt.Errorf("%w: job %d run %d fact-less completion cannot revive superseded attempt",
			ErrCloudCompletionChronologyConflict, jobID, runID)
	}
	return nil
}

// requestedStopStatus returns the job's recorded stop intent (canceled or
// killed), or "" when the user has not asked to stop it.
func requestedStopStatus(database *sql.DB, jobID int64) (string, error) {
	var requested sql.NullString
	err := database.QueryRow(`SELECT requested_status FROM jobs WHERE id = ?`, jobID).Scan(&requested)
	if err == sql.ErrNoRows {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read stop intent for job %d: %w", jobID, err)
	}
	if requested.String == StatusCanceled || requested.String == StatusKilled {
		return requested.String, nil
	}
	return "", nil
}

// completionAttemptStatus uses the same row as completion validation: the
// exact run when identified, otherwise the authoritative legacy attempt.
func completionAttemptStatus(database *sql.DB, jobID, runID int64) (string, error) {
	var current string
	var err error
	if runID > 0 {
		err = database.QueryRow(`SELECT status FROM job_attempts WHERE id = ? AND job_id = ?`, runID, jobID).Scan(&current)
	} else {
		err = database.QueryRow(`SELECT status FROM job_attempts WHERE id = `+latestAuthoritativeAttemptSubquery, jobID).Scan(&current)
	}
	if err == sql.ErrNoRows {
		// The canonical validator supplies the existing absence diagnosis.
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("read completion attempt status for job %d run %d: %w", jobID, runID, err)
	}
	return current, nil
}

// stopBookkeepingAttemptFence selects (inside an UPDATE or EXISTS on
// job_attempts) an attempt whose recorded closure is stop/teardown
// bookkeeping rather than an observed physical end:
//
//   - it is a rental attempt (launch_id set), not abandoned and not a hedge
//     attempt (hedges keep their own stop/authority rules);
//   - no exit has been observed, or only a matching marker exit is known
//     while start time and synchronization remain unknown;
//   - its status is canceled or killed and its cloud outcome is either unset
//     (cancel/kill request bookkeeping) or canceled (launch teardown) — never
//     superseded, orphaned, failed or completed, which are other decisions;
//   - the job carries stop intent, and the provenance of the recorded end is
//     known: it is not earlier than the recorded cancel or kill request
//     (bookkeeping is written at or after the request, so an earlier end would
//     be an observation), or, for rows predating request timestamps, the
//     attempt was closed by a canceled teardown.
const stopBookkeepingAttemptFence = `job_attempts.abandoned_at IS NULL
	AND job_attempts.launch_id IS NOT NULL
	AND (job_attempts.exit_code IS NULL OR (
		job_attempts.exit_code = ?
		AND job_attempts.last_synced_status IS NULL
		AND (job_attempts.start_time IS NULL OR job_attempts.start_time = 0)
	))
	AND job_attempts.status IN ('` + StatusCanceled + `', '` + StatusKilled + `')
	AND COALESCE(job_attempts.cloud_outcome, '') IN ('', '` + AttemptOutcomeCancelled + `')
	AND NOT EXISTS (SELECT 1 FROM hedge_attempts sha WHERE sha.attempt_id = job_attempts.id)
	AND EXISTS (
		SELECT 1 FROM jobs sj
		WHERE sj.id = job_attempts.job_id
		  AND sj.requested_status IN ('` + StatusCanceled + `', '` + StatusKilled + `')
		  AND (
		    (COALESCE(sj.cancel_requested_at, 0) > 0
		     AND (job_attempts.end_time IS NULL OR job_attempts.end_time = 0 OR job_attempts.end_time >= sj.cancel_requested_at))
		    OR (COALESCE(sj.cancel_requested_at, 0) = 0
		     AND sj.requested_status = '` + StatusKilled + `' AND COALESCE(sj.killed_at, 0) > 0
		     AND (job_attempts.end_time IS NULL OR job_attempts.end_time = 0 OR job_attempts.end_time >= sj.killed_at))
		    OR (COALESCE(sj.cancel_requested_at, 0) = 0 AND COALESCE(sj.killed_at, 0) = 0
		     AND job_attempts.cloud_outcome = '` + AttemptOutcomeCancelled + `')
		  )
	)`

// A controller orphan closure without a start or exit is not observed worker
// chronology. An exact, fully published completion may replace it; a newer
// attempt, user cancellation, observed exit or incomplete publication may not.
const orphanBookkeepingAttemptFence = `job_attempts.abandoned_at IS NULL
	AND job_attempts.launch_id IS NOT NULL
	AND job_attempts.status = '` + StatusCanceled + `'
	AND job_attempts.cloud_outcome = '` + AttemptOutcomeOrphaned + `'
	AND job_attempts.exit_code IS NULL
	AND (job_attempts.start_time IS NULL OR job_attempts.start_time = 0)
	AND job_attempts.last_synced_status IS NULL
	AND NOT EXISTS (SELECT 1 FROM hedge_attempts h WHERE h.attempt_id = job_attempts.id)
	AND NOT EXISTS (SELECT 1 FROM job_attempts newer WHERE newer.job_id = job_attempts.job_id AND newer.id > job_attempts.id)
	AND EXISTS (
		SELECT 1 FROM jobs j WHERE j.id = job_attempts.job_id
		AND COALESCE(j.requested_status, '') NOT IN ('` + StatusCanceled + `', '` + StatusKilled + `')
		AND COALESCE(j.cancel_requested_at, 0) = 0
	)
	AND EXISTS (
		SELECT 1 FROM attempt_publication_state p WHERE p.attempt_id = job_attempts.id
		AND p.execution_state = 'complete' AND p.required_artifacts_state = 'ready' AND p.drain_state = 'ready'
	)`

// applyCompletionOverStopBookkeeping records an exact attempt's own
// completion over synthetic stop/teardown or fully published orphan closure.
// Requested status, cancel/kill time and attribution remain unchanged and
// authoritative for job intent. The attempt gains its actual start, end and
// exit without treating the controller's bookkeeping clock as worker evidence.
//
// It applies only when all of these hold, and is otherwise a no-op so the
// general writer (and its chronology refusal) decides:
//
//   - the report carries exact run identity (the caller passes runID > 0)
//     and is not a hedge attempt;
//   - the report's own chronology is positive and valid: a start and an end
//     greater than zero, end not before start;
//   - the row matches stopBookkeepingAttemptFence or the fully published,
//     latest, unobserved orphanBookkeepingAttemptFence;
//   - the report does not end before a start already recorded on the row.
//
// The general chronology refusal is not relaxed for any other row. A known
// exit must match the report, and the predicate is re-derived atomically in
// the UPDATE, so a concurrent authoritative completion or supersede makes it
// match nothing.
func applyCompletionOverStopBookkeeping(database *sql.DB, jobID, runID int64, targetStatus, outcome string, exitCode int, startTimeUnix, endTimeUnix int64, lastSyncedStatusArg any, failureReason string) (bool, error) {
	if runID <= 0 || startTimeUnix <= 0 || endTimeUnix <= 0 || endTimeUnix < startTimeUnix {
		return false, nil
	}
	var eligible int
	if err := database.QueryRow(`SELECT EXISTS (
			SELECT 1 FROM job_attempts
			WHERE job_attempts.id = ? AND job_attempts.job_id = ?
			  AND ((`+stopBookkeepingAttemptFence+`) OR (`+orphanBookkeepingAttemptFence+`))
			  AND (job_attempts.start_time IS NULL OR job_attempts.start_time = 0 OR job_attempts.start_time <= ?)
		)`, runID, jobID, exitCode, endTimeUnix).Scan(&eligible); err != nil {
		return false, err
	}
	if eligible == 0 {
		return false, nil
	}
	if recordCloudCompletionPreWriteHook != nil {
		recordCloudCompletionPreWriteHook(database, jobID, runID)
	}
	res, err := database.Exec(`
		UPDATE job_attempts
		   SET status = ?, exit_code = ?, start_time = ?, end_time = ?, last_synced_status = ?,
		       failure_reason = CASE WHEN cloud_outcome = '`+AttemptOutcomeOrphaned+`'
		                             THEN NULLIF(?, '')
		                             ELSE COALESCE(NULLIF(?, ''), failure_reason) END,
		       cloud_outcome = ?
		 WHERE job_attempts.id = ? AND job_attempts.job_id = ?
		   AND ((`+stopBookkeepingAttemptFence+`) OR (`+orphanBookkeepingAttemptFence+`))
		   AND (job_attempts.start_time IS NULL OR job_attempts.start_time = 0 OR job_attempts.start_time <= ?)`,
		targetStatus, exitCode, startTimeUnix, endTimeUnix, lastSyncedStatusArg, failureReason, failureReason, outcome,
		runID, jobID, exitCode, endTimeUnix)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return false, err
	}
	return n > 0, nil
}

// recordHedgePhysicalCompletion keeps an unselected attempt's actual terminal
// report for later cohort adjudication without changing logical authority.
// The same chronology and revival fences apply: an unselected attempt's audit
// row must not be stamped with contradicting or fact-less data either.
func recordHedgePhysicalCompletion(database *sql.DB, jobID, runID int64, targetStatus string, exitCode int, startTimeArg, endTimeArg, lastSyncedStatusArg any, failureReason, outcome string) error {
	res, err := database.Exec(`UPDATE job_attempts
		SET status=?,exit_code=?,start_time=?,end_time=?,last_synced_status=?,
		    failure_reason=COALESCE(NULLIF(?,''),failure_reason),cloud_outcome=?
		WHERE id=? AND job_id=? AND abandoned_at IS NULL
		  AND NOT EXISTS(SELECT 1 FROM jobs WHERE id=? AND requested_status IN (?,?,?))
		  `+completionChronologyFence+`
		  `+completionSupersededRevivalFence,
		targetStatus, exitCode, startTimeArg, endTimeArg, lastSyncedStatusArg, failureReason, outcome,
		runID, jobID, jobID, StatusCanceled, StatusKilled, StatusDraft,
		endTimeArg, endTimeArg, startTimeArg, startTimeArg,
		startTimeArg, endTimeArg)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		if err := recheckCloudCompletionChronology(database, jobID, runID, completionTimeValue(startTimeArg), completionTimeValue(endTimeArg)); err != nil {
			return err
		}
		return ErrHedgeAuthorityLost
	}
	return nil
}

// NeedsCloudCompletionBackfill reports whether the latest attempt for jobID is
// terminal but still missing authoritative cloud completion fields.
//
// This is used to recover from reconcile races where attempts were force-closed
// (for example at grace expiry) before R2 completion metadata was ingested.
//
// A cancel (or a kill escalated from one) is operator intent, not a physical
// outcome: the job reads terminal through jobs.requested_status while the
// cloud attempt either stays open (a cancel recorded against a live rental)
// or was closed by local bookkeeping with no exit code. Neither is evidence
// the attempt never ran, so a cloud attempt in that state with no recorded
// exit still needs its completion read. Callers reach this only for a job
// that reads terminal and, on the sync path, only once a completion marker
// has been observed; reporting false here settled that marker and drained
// its results unread.
func NeedsCloudCompletionBackfill(database *sql.DB, jobID int64) (bool, error) {
	var (
		status           sql.NullString
		exitCode         sql.NullInt64
		startTime        sql.NullInt64
		endTime          sql.NullInt64
		lastSyncedStatus sql.NullString
		launchID         sql.NullInt64
		requestedStatus  string
	)
	// Reads the physical latest attempt (backfill recovery inspects whichever
	// attempt sync last force-closed, including a hidden move-target one).
	err := database.QueryRow(
		`SELECT ja.status, ja.exit_code, ja.start_time, ja.end_time, ja.last_synced_status, ja.launch_id,
		        COALESCE((SELECT j.requested_status FROM jobs j WHERE j.id = ja.job_id), '')
		 FROM job_attempts ja
		 WHERE ja.id = `+latestAttemptSubquery,
		jobID,
	).Scan(&status, &exitCode, &startTime, &endTime, &lastSyncedStatus, &launchID, &requestedStatus)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !status.Valid {
		return false, nil
	}
	// Non-cloud attempts are out of scope for cloud completion backfill.
	if !launchID.Valid {
		return false, nil
	}
	stopIntent := requestedStatus == StatusCanceled || requestedStatus == StatusKilled
	if !IsTerminalStatus(status.String) {
		// The job reads terminal by stop intent alone while its cloud
		// attempt has not yet reported an exit.
		return stopIntent && !exitCode.Valid, nil
	}

	switch status.String {
	case StatusCompleted, StatusFailed, StatusDead, StatusKilled, StatusCanceled:
		if !endTime.Valid || !startTime.Valid || !exitCode.Valid {
			return true, nil
		}
		// Treat 0 as "unknown" symmetrically with NULL: an authoritative
		// completion JSON always carries non-zero start_time, so a stored 0
		// indicates the marker-only fallback path and remains eligible for
		// backfill.
		if startTime.Int64 == 0 || endTime.Int64 == 0 {
			return true, nil
		}
		// last_synced_status should reflect the terminal state once cloud
		// completion data was applied.
		if !lastSyncedStatus.Valid || lastSyncedStatus.String != status.String {
			return true, nil
		}
	}
	return false, nil
}

// CloudAttemptLaunchAttributionMissing reports whether the exact physical
// attempt still has no launch attribution.
//
// Sync recovery consults it only after an unprocessed completion marker for
// the attempt was observed: the marker is positive evidence that this attempt
// produced a completion, so a terminal row with a NULL launch is the accepted
// launch-less completion whose fenced attribution write raced away. Staying
// recoverable lets a later pass re-read the payload for corrections and retry
// fenced sibling attribution. A missing launch is never positive evidence of
// another launch — callers must settle without attribution rather than
// substitute a related launch — so this is bounded by marker custody, not by
// retries against invented identity.
func CloudAttemptLaunchAttributionMissing(database *sql.DB, attemptID int64) (bool, error) {
	var launchID sql.NullInt64
	err := database.QueryRow(`SELECT launch_id FROM job_attempts WHERE id = ?`, attemptID).Scan(&launchID)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return !launchID.Valid, nil
}

// PoisonedCloudAttempt identifies a terminal cloud attempt whose start_time
// is 0 — the signature of an earlier marker-only sync that fabricated end_time
// = wall-clock time instead of using the agent's authoritative completion JSON.
type PoisonedCloudAttempt struct {
	JobID     int64
	AttemptID int64
}

// FindPoisonedCloudCompletions returns the latest attempt for every terminal
// cloud job whose start_time is 0 and end_time is set. These rows need
// last_synced_status cleared so a later sync can rewrite the timestamps from
// R2 (NeedsCloudCompletionBackfill already treats start_time=0 as needing
// backfill, but the cleared last_synced_status documents the intent).
func FindPoisonedCloudCompletions(database *sql.DB) ([]PoisonedCloudAttempt, error) {
	rows, err := database.Query(`
		SELECT ja.job_id, ja.id
		FROM job_attempts ja
		WHERE ja.id = (SELECT MAX(ja2.id) FROM job_attempts ja2 WHERE ja2.job_id = ja.job_id)
		  AND ja.launch_id IS NOT NULL
		  AND ja.status IN (?, ?, ?, ?)
		  AND ja.start_time = 0
		  AND ja.end_time IS NOT NULL`,
		StatusCompleted, StatusFailed, StatusDead, StatusKilled,
	)
	if err != nil {
		return nil, fmt.Errorf("query poisoned cloud completions: %w", err)
	}
	defer rows.Close()

	var out []PoisonedCloudAttempt
	for rows.Next() {
		var p PoisonedCloudAttempt
		if err := rows.Scan(&p.JobID, &p.AttemptID); err != nil {
			return nil, err
		}
		out = append(out, p)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

// RearmPoisonedCloudCompletions clears last_synced_status on every row matched
// by FindPoisonedCloudCompletions in a single statement. Returns rows affected.
func RearmPoisonedCloudCompletions(database *sql.DB) (int64, error) {
	res, err := database.Exec(`
		UPDATE job_attempts
		SET last_synced_status = NULL
		WHERE id IN (
			SELECT ja.id FROM job_attempts ja
			WHERE ja.id = (SELECT MAX(ja2.id) FROM job_attempts ja2 WHERE ja2.job_id = ja.job_id)
			  AND ja.launch_id IS NOT NULL
			  AND ja.status IN (?, ?, ?, ?)
			  AND ja.start_time = 0
			  AND ja.end_time IS NOT NULL
		)`,
		StatusCompleted, StatusFailed, StatusDead, StatusKilled,
	)
	if err != nil {
		return 0, fmt.Errorf("rearm poisoned cloud completions: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

// StuckJob represents an active job attempt on a completed launch.
type StuckJob struct {
	JobID     int64
	AttemptID int64
}

// FindStuckJobsOnCompletedLaunches returns active attempts and fully published
// synthetic orphan closures on completed launches for exact-attempt recovery.
func FindStuckJobsOnCompletedLaunches(ctx context.Context, database *sql.DB) ([]StuckJob, error) {
	rows, err := database.QueryContext(ctx, `
		SELECT job_attempts.job_id, job_attempts.id
		FROM job_attempts
		JOIN launches l ON job_attempts.launch_id = l.id
		WHERE l.status = ?
		AND (job_attempts.status IN (?, ?, ?) OR (`+orphanBookkeepingAttemptFence+`))
		AND job_attempts.id = (SELECT MAX(ja2.id) FROM job_attempts ja2 WHERE ja2.job_id = job_attempts.job_id)`,
		LaunchStatusCompleted,
		StatusStarting, StatusRunning, StatusPaused,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var stuck []StuckJob
	for rows.Next() {
		var s StuckJob
		if err := rows.Scan(&s.JobID, &s.AttemptID); err != nil {
			return nil, err
		}
		stuck = append(stuck, s)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return stuck, nil
}

// MarkStuckJobDead closes an active orphan attempt on a completed launch after
// exact completion absence or authoritative permanent rejection is confirmed.
// Only an active physical attempt can change here. A concurrently verified
// completion or already terminal orphan remains untouched and reports no update.
func MarkStuckJobDead(ctx context.Context, database *sql.DB, attemptID int64) (bool, error) {
	result, err := database.ExecContext(ctx,
		`UPDATE job_attempts
		 SET status = ?, end_time = COALESCE(end_time, ?),
		     failure_reason = ?,
		     cloud_outcome = ?
		 WHERE id = ?
		   AND status IN (?, ?, ?)`,
		StatusDead, time.Now().Unix(), FailureReasonR2ResultsNotSynced, AttemptOutcomeOrphaned, attemptID,
		StatusStarting, StatusRunning, StatusPaused,
	)
	if err != nil {
		return false, err
	}
	changed, err := result.RowsAffected()
	return changed > 0, err
}
