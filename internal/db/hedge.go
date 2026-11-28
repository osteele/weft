package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"time"
)

var ErrHedgeAuthorityLost = errors.New("hedge attempt is not the selected logical-job authority")

const HedgeExecutionLiveFreshness = 45 * time.Second

var ErrHedgeCohortClosed = errors.New("hedge cohort is not accepting attempts")

type HedgeAttempt struct {
	AttemptID                    int64
	JobID                        int64
	LaunchID                     int64
	CohortID                     int64
	Status                       string
	ExitCode                     *int64
	EndTime                      *int64
	ExecutionStartedAt           *int64
	LastObservedLiveAt           *int64
	CancelRequestedAt            *int64
	CancelDeliveredAt            *int64
	AbandonedAt                  *int64
	LaunchStatus                 string
	LaunchTerminationRequestedAt *int64
}

type HedgeCancellation struct {
	AttemptID int64
	JobID     int64
	LaunchID  int64
}

type HedgeDecision struct {
	CohortID           int64
	Authorities        map[int64]int64
	AuthorityEpochs    map[int64]int64
	CancelAttempts     []HedgeCancellation
	RedundantLaunchIDs []int64
	DeadlineExpired    bool
}

// RegisterHedgeCohort durably reserves every physical launch slot before provider
// creation. A failed provider create consumes its slot; callers must not reuse it.
func RegisterHedgeCohort(database *sql.DB, cohortID int64, launchIDs []int64, maxAttempts int, deadline time.Time) error {
	return ReserveHedgeCohort(database, cohortID, launchIDs, maxAttempts, deadline)
}

func ReserveHedgeCohort(database *sql.DB, cohortID int64, launchIDs []int64, maxAttempts int, deadline time.Time) error {
	return RetryOnDatabaseLocked(context.Background(), "reserve hedge cohort", func() error {
		return reserveHedgeCohortOnce(database, cohortID, launchIDs, maxAttempts, deadline)
	})
}

func reserveHedgeCohortOnce(database *sql.DB, cohortID int64, launchIDs []int64, maxAttempts int, deadline time.Time) error {
	if cohortID <= 0 || maxAttempts < 2 || maxAttempts > 3 || len(launchIDs) < 2 || len(launchIDs) > maxAttempts || deadline.IsZero() {
		return fmt.Errorf("invalid hedge cohort reservation")
	}
	seen := map[int64]bool{}
	for _, id := range launchIDs {
		if id <= 0 || seen[id] {
			return fmt.Errorf("invalid or duplicate hedge launch id %d", id)
		}
		seen[id] = true
	}
	tx, err := database.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.Exec(`INSERT OR IGNORE INTO hedge_cohorts(cohort_id,max_attempts,deadline_unix,created_at) VALUES(?,?,?,?)`, cohortID, maxAttempts, deadline.Unix(), time.Now().Unix()); err != nil {
		return fmt.Errorf("reserve hedge cohort %d: %w", cohortID, err)
	}
	var storedMax int
	var storedDeadline int64
	if err := tx.QueryRow(`SELECT max_attempts,deadline_unix FROM hedge_cohorts WHERE cohort_id=?`, cohortID).Scan(&storedMax, &storedDeadline); err != nil {
		return err
	}
	if storedMax != maxAttempts || storedDeadline != deadline.Unix() {
		return fmt.Errorf("hedge cohort %d already exists with different limits", cohortID)
	}
	for _, launchID := range launchIDs {
		if _, err := tx.Exec(`INSERT OR IGNORE INTO hedge_cohort_launches(cohort_id,launch_id) VALUES(?,?)`, cohortID, launchID); err != nil {
			return fmt.Errorf("reserve hedge launch %d: %w", launchID, err)
		}
	}
	var storedLaunches int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM hedge_cohort_launches WHERE cohort_id=?`, cohortID).Scan(&storedLaunches); err != nil {
		return err
	}
	if storedLaunches != len(launchIDs) {
		return fmt.Errorf("hedge cohort %d already has a different reserved launch set", cohortID)
	}
	return tx.Commit()
}

type HedgeCohort struct {
	ID          int64
	MaxAttempts int
	Deadline    time.Time
	CreatedAt   time.Time
	LaunchIDs   []int64
}

// GetHedgeCohort returns the persisted startup deadline and reserved physical
// slots so campaign restarts never reset either budget.
func GetHedgeCohort(database *sql.DB, cohortID int64) (*HedgeCohort, error) {
	var cohort HedgeCohort
	var deadline, created int64
	if err := database.QueryRow(`SELECT cohort_id,max_attempts,deadline_unix,created_at FROM hedge_cohorts WHERE cohort_id=?`, cohortID).Scan(&cohort.ID, &cohort.MaxAttempts, &deadline, &created); err != nil {
		return nil, err
	}
	cohort.Deadline = time.Unix(deadline, 0)
	cohort.CreatedAt = time.Unix(created, 0)
	rows, err := database.Query(`SELECT launch_id FROM hedge_cohort_launches WHERE cohort_id=? ORDER BY launch_id`, cohortID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var launchID int64
		if err := rows.Scan(&launchID); err != nil {
			return nil, err
		}
		cohort.LaunchIDs = append(cohort.LaunchIDs, launchID)
	}
	return &cohort, rows.Err()
}

func enqueueHedgeJobCancellations(execer dbExecer, jobID, now int64) error {
	_, err := execer.Exec(`UPDATE hedge_attempts SET cancel_requested_at=COALESCE(cancel_requested_at,?)
		WHERE attempt_id IN (SELECT id FROM job_attempts WHERE job_id=? AND end_time IS NULL)`, now, jobID)
	return err
}

// CreateHedgeAttempt creates a second live attempt without closing or mutating
// the logical job's current attempt. Authority is explicitly initialized once;
// execution evidence, not attempt_number, may later select a sibling.
func CreateHedgeAttempt(database *sql.DB, jobID, launchID, cohortID int64) (int64, error) {
	return RetryOnDatabaseLockedValue(context.Background(), "create hedge attempt", func() (int64, error) {
		return createHedgeAttemptOnce(database, jobID, launchID, cohortID)
	})
}

func createHedgeAttemptOnce(database *sql.DB, jobID, launchID, cohortID int64) (int64, error) {
	tx, err := database.Begin()
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	var deadline int64
	var maxAttempts int
	if err := tx.QueryRow(`SELECT deadline_unix,max_attempts FROM hedge_cohorts WHERE cohort_id=?`, cohortID).Scan(&deadline, &maxAttempts); err != nil {
		return 0, err
	}
	if time.Now().Unix() >= deadline {
		return 0, ErrHedgeCohortClosed
	}
	var existingAttempt int64
	err = tx.QueryRow(`SELECT ha.attempt_id FROM hedge_attempts ha
		JOIN job_attempts ja ON ja.id=ha.attempt_id
		WHERE ha.cohort_id=? AND ha.launch_id=? AND ja.job_id=?`, cohortID, launchID, jobID).Scan(&existingAttempt)
	if err == nil {
		if err := tx.Commit(); err != nil {
			return 0, err
		}
		return existingAttempt, nil
	}
	if err != sql.ErrNoRows {
		return 0, err
	}
	var already int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM hedge_attempts ha JOIN job_attempts ja ON ja.id=ha.attempt_id WHERE ha.cohort_id=? AND ja.job_id=?`, cohortID, jobID).Scan(&already); err != nil {
		return 0, err
	}

	if already >= maxAttempts {
		return 0, ErrHedgeCohortClosed
	}
	var currentStatus, requested string
	if err := tx.QueryRow(`SELECT status,COALESCE((SELECT requested_status FROM jobs WHERE id=?),'') FROM job_status WHERE id=?`, jobID, jobID).Scan(&currentStatus, &requested); err != nil {
		return 0, err
	}
	if IsTerminalStatus(currentStatus) || requested == StatusCanceled || requested == StatusKilled || requested == StatusDraft {
		return 0, ErrHedgeCohortClosed
	}
	// Hedge siblings hold their machine for the job's group.
	if err := assertDistinctGroupSatisfied(tx, jobID, launchID); err != nil {
		return 0, err
	}
	if err := ensureRentalExecutionTarget(tx, launchID); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`UPDATE job_attempts SET status=?,end_time=?,cloud_outcome=?
		WHERE job_id=? AND end_time IS NULL AND launch_id IS NULL AND move_intent_id IS NULL
		  AND NOT EXISTS(SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id=job_attempts.id)`,
		StatusCanceled, time.Now().Unix(), AttemptOutcomeSuperseded, jobID); err != nil {
		return 0, err
	}
	var targetID int64
	if err := tx.QueryRow(`SELECT id FROM execution_targets WHERE kind='rental_instance' AND launch_id=?`, launchID).Scan(&targetID); err != nil {
		return 0, err
	}
	var queuedAt int64
	if err := tx.QueryRow(`SELECT COALESCE(queued_at,strftime('%s','now')) FROM job_status WHERE id=?`, jobID).Scan(&queuedAt); err != nil {
		return 0, err
	}
	res, err := tx.Exec(`INSERT INTO job_attempts(job_id,attempt_number,host,launch_id,target_id,status,queued_at) VALUES(?,COALESCE((SELECT MAX(attempt_number) FROM job_attempts WHERE job_id=?),0)+1,?,?,?,'queued',?)`, jobID, jobID, LaunchHost(launchID), launchID, targetID, queuedAt)
	if err != nil {
		return 0, fmt.Errorf("insert hedge attempt: %w", err)
	}
	attemptID, err := res.LastInsertId()
	if err != nil {
		return 0, err
	}
	if err := carryForwardPersistentMetadata(tx, jobID, attemptID); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`INSERT INTO hedge_attempts(attempt_id,cohort_id,launch_id) VALUES(?,?,?)`, attemptID, cohortID, launchID); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`UPDATE hedge_attempts SET cancel_requested_at=COALESCE(cancel_requested_at,?)
		WHERE cohort_id!=? AND attempt_id IN (SELECT id FROM job_attempts WHERE job_id=? AND end_time IS NULL)`, time.Now().Unix(), cohortID, jobID); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`DELETE FROM hedge_job_authority WHERE job_id=? AND cohort_id!=?`, jobID, cohortID); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(`INSERT OR IGNORE INTO hedge_job_authority(job_id,cohort_id,selected_attempt_id,decided_at,reason) VALUES(?,?,?,?,'initial candidate')`, jobID, cohortID, attemptID, time.Now().Unix()); err != nil {
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return attemptID, nil
}

func preserveHedgeSiblingOnLaunchFailureTx(tx *sql.Tx, jobID, failedLaunchID, now int64, outcome string) (bool, error) {
	var selectedAttemptID sql.NullInt64
	err := tx.QueryRow(`SELECT hja.selected_attempt_id
		FROM hedge_job_authority hja JOIN hedge_attempts ha ON ha.attempt_id=hja.selected_attempt_id
		WHERE hja.job_id=? AND ha.launch_id=?`, jobID, failedLaunchID).Scan(&selectedAttemptID)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var survivorID int64
	var freshLive int
	err = tx.QueryRow(`SELECT ha.attempt_id,
		CASE WHEN ha.execution_live_at BETWEEN ? AND ? THEN 1 ELSE 0 END
		FROM hedge_attempts ha
		JOIN job_attempts ja ON ja.id=ha.attempt_id
		JOIN launches l ON l.id=ha.launch_id
		WHERE ja.job_id=? AND ha.launch_id!=? AND ha.cohort_id=(SELECT cohort_id FROM hedge_attempts WHERE attempt_id=?)
		  AND ja.end_time IS NULL AND ja.abandoned_at IS NULL AND ha.cancel_requested_at IS NULL
		  AND ja.status NOT IN (?, ?, ?, ?, ?, ?)
		  AND l.status NOT IN (?, ?, ?) AND l.termination_requested_at IS NULL
		ORDER BY CASE WHEN ha.execution_live_at BETWEEN ? AND ? THEN 0 ELSE 1 END,
		         ha.execution_live_at DESC,ha.attempt_id ASC LIMIT 1`,
		now-int64(HedgeExecutionLiveFreshness/time.Second), now,
		jobID, failedLaunchID, selectedAttemptID.Int64,
		StatusCompleted, StatusDead, StatusFailed, StatusKilled, StatusCanceled, StatusDraft,
		LaunchStatusCompleted, LaunchStatusFailed, LaunchStatusCancelled,
		now-int64(HedgeExecutionLiveFreshness/time.Second), now).Scan(&survivorID, &freshLive)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	status := StatusCanceled
	if outcome == AttemptOutcomeFailed || outcome == AttemptOutcomeOrphaned {
		status = StatusDead
	}
	if _, err := tx.Exec(`UPDATE job_attempts SET status=?,cloud_outcome=?,end_time=COALESCE(end_time,?),pending_status=NULL
		WHERE id=? AND end_time IS NULL`, status, outcome, now, selectedAttemptID.Int64); err != nil {
		return false, err
	}
	reason := "selected launch failed; sibling retained without fresh execution"
	if freshLive != 0 {
		reason = "selected launch failed; fresh live sibling retained"
	}
	if _, err := tx.Exec(`UPDATE hedge_job_authority SET selected_attempt_id=?,decided_at=?,authority_epoch=authority_epoch+1,reason=?
		WHERE job_id=? AND selected_attempt_id=?`, survivorID, now, reason, jobID, selectedAttemptID.Int64); err != nil {
		return false, err
	}
	return true, nil
}

// BuildHedgeAttemptJob returns a private per-launch copy of the logical job,
// using the exact physical attempt's metadata, routing, and status.
func BuildHedgeAttemptJob(database *sql.DB, jobID, attemptID int64) (*Job, error) {
	job, err := GetJobByID(database, jobID)
	if err != nil || job == nil {
		return job, err
	}
	var launchID int64
	var host, status string
	var attemptNo int
	var queued sql.NullInt64
	var metadata sql.NullString
	if err := database.QueryRow(`SELECT ja.launch_id,ja.host,ja.status,ja.attempt_number,ja.queued_at,ja.job_metadata FROM job_attempts ja JOIN hedge_attempts ha ON ha.attempt_id=ja.id WHERE ja.id=? AND ja.job_id=?`, attemptID, jobID).Scan(&launchID, &host, &status, &attemptNo, &queued, &metadata); err != nil {
		return nil, err
	}
	job.Metadata = decodeJobMetadata(metadata)
	job.LaunchID = &launchID
	job.Host = host
	job.Status = status
	job.LatestRunID = &attemptID
	job.DisplayAttemptID = attemptID
	job.DisplayAttemptNumber = attemptNo
	if queued.Valid {
		job.QueuedAt = queued.Int64
	}
	job.StartTime = 0
	job.EndTime = nil
	job.ExitCode = nil
	job.ErrorMessage = ""
	job.FailureReason = ""
	job.LastSyncedStatus = ""
	return job, nil
}

func HedgeAttemptsForCohort(database *sql.DB, cohortID int64) ([]HedgeAttempt, error) {
	rows, err := database.Query(`SELECT ha.attempt_id,ja.job_id,ha.launch_id,ha.cohort_id,ja.status,ja.exit_code,ja.end_time,ha.execution_started_at,ha.execution_live_at,ha.cancel_requested_at,ha.cancel_delivered_at,ja.abandoned_at,l.status,l.termination_requested_at FROM hedge_attempts ha JOIN job_attempts ja ON ja.id=ha.attempt_id JOIN launches l ON l.id=ha.launch_id WHERE ha.cohort_id=? ORDER BY ja.job_id,ha.attempt_id`, cohortID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []HedgeAttempt{}
	for rows.Next() {
		var a HedgeAttempt
		var exitCode, end, start, live, requested, delivered, abandoned, terminationRequested sql.NullInt64
		if err := rows.Scan(&a.AttemptID, &a.JobID, &a.LaunchID, &a.CohortID, &a.Status, &exitCode, &end, &start, &live, &requested, &delivered, &abandoned, &a.LaunchStatus, &terminationRequested); err != nil {
			return nil, err
		}
		a.ExitCode = nullInt64Pointer(exitCode)
		a.EndTime = nullInt64Pointer(end)
		a.ExecutionStartedAt = nullInt64Pointer(start)
		a.LastObservedLiveAt = nullInt64Pointer(live)
		a.CancelRequestedAt = nullInt64Pointer(requested)
		a.CancelDeliveredAt = nullInt64Pointer(delivered)
		a.AbandonedAt = nullInt64Pointer(abandoned)
		a.LaunchTerminationRequestedAt = nullInt64Pointer(terminationRequested)
		out = append(out, a)
	}
	return out, rows.Err()
}

func nullInt64Pointer(value sql.NullInt64) *int64 {
	if !value.Valid {
		return nil
	}
	return &value.Int64
}

func RecordHedgeExecutionStarted(database *sql.DB, attemptID int64, at time.Time) error {
	return RetryOnDatabaseLocked(context.Background(), "record hedge command execution", func() error {
		return recordHedgeExecutionEvidenceOnce(database, attemptID, at)
	})
}

// RecordHedgeExecutionObservedLive records a fresh observation of the actual
// user process. Unlike execution_started_at, this timestamp is refreshed while
// that process is alive and is required before cancelling a sibling.
func RecordHedgeExecutionObservedLive(database *sql.DB, attemptID int64, observedAt time.Time) error {
	return RetryOnDatabaseLocked(context.Background(), "record live hedge command", func() error {
		return recordHedgeExecutionEvidenceOnce(database, attemptID, observedAt)
	})
}

func recordHedgeExecutionEvidenceOnce(database *sql.DB, attemptID int64, at time.Time) error {
	if attemptID <= 0 || at.IsZero() {
		return fmt.Errorf("invalid hedge execution evidence")
	}
	stamp := at.Unix()
	res, err := database.Exec(`UPDATE hedge_attempts
		SET execution_started_at=COALESCE(execution_started_at,?),
		    execution_live_at=CASE WHEN execution_live_at IS NULL OR execution_live_at<? THEN ? ELSE execution_live_at END
		WHERE attempt_id=?
		  AND cancel_requested_at IS NULL
		  AND EXISTS(
		    SELECT 1 FROM job_attempts ja JOIN launches l ON l.id=hedge_attempts.launch_id
		    WHERE ja.id=hedge_attempts.attempt_id AND ja.end_time IS NULL AND ja.abandoned_at IS NULL
		      AND ja.status NOT IN (?, ?, ?, ?, ?, ?)
		      AND l.status NOT IN (?, ?, ?) AND l.termination_requested_at IS NULL
		  )`,
		stamp, stamp, stamp, attemptID,
		StatusCompleted, StatusDead, StatusFailed, StatusKilled, StatusCanceled, StatusDraft,
		LaunchStatusCompleted, LaunchStatusFailed, LaunchStatusCancelled,
	)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return ErrHedgeAuthorityLost
	}
	return nil
}

func IsHedgeAttemptAuthorized(database *sql.DB, attemptID int64) (bool, error) {
	var ok int
	err := database.QueryRow(`SELECT EXISTS(SELECT 1 FROM hedge_attempts ha JOIN hedge_job_authority hja ON hja.job_id=(SELECT job_id FROM job_attempts WHERE id=ha.attempt_id) AND hja.selected_attempt_id=ha.attempt_id WHERE ha.attempt_id=?)`, attemptID).Scan(&ok)
	return ok != 0, err
}

// ReconcileHedgeCohort serializes selection and cancellation with one SQLite
// write transaction. Unknown sibling state is never cancelled; a dead winner
// transfers authority only to a positively execution-proven live survivor.
func ReconcileHedgeCohort(database *sql.DB, cohortID int64, now time.Time) (HedgeDecision, error) {
	return RetryOnDatabaseLockedValue(context.Background(), "reconcile hedge cohort", func() (HedgeDecision, error) {
		return reconcileHedgeCohortOnce(database, cohortID, now)
	})
}

func reconcileHedgeCohortOnce(database *sql.DB, cohortID int64, now time.Time) (HedgeDecision, error) {
	decision := HedgeDecision{CohortID: cohortID, Authorities: map[int64]int64{}, AuthorityEpochs: map[int64]int64{}}
	tx, err := database.Begin()
	if err != nil {
		return decision, err
	}
	defer tx.Rollback()
	stamp := now.Unix()
	var deadline int64
	if err := tx.QueryRow(`SELECT deadline_unix FROM hedge_cohorts WHERE cohort_id=?`, cohortID).Scan(&deadline); err != nil {
		return decision, err
	}
	expired := stamp >= deadline
	decision.DeadlineExpired = expired
	if expired {
		// An explicit speculative lease expiry authorizes stopping even an
		// unobservable rental. Previously adopted work retains its normal bounds.
		if _, err := tx.Exec(`UPDATE hedge_attempts SET cancel_requested_at=COALESCE(cancel_requested_at,?)
			WHERE cohort_id=? AND adopted_at IS NULL AND attempt_id IN
			(SELECT id FROM job_attempts WHERE end_time IS NULL)`, stamp, cohortID); err != nil {
			return decision, err
		}
	}

	rows, err := tx.Query(`SELECT ha.attempt_id,ja.job_id,ha.launch_id,ja.status,ja.exit_code,ja.end_time,ha.execution_started_at,ha.execution_live_at,ha.cancel_requested_at,ja.abandoned_at,l.status,l.termination_requested_at FROM hedge_attempts ha JOIN job_attempts ja ON ja.id=ha.attempt_id JOIN launches l ON l.id=ha.launch_id WHERE ha.cohort_id=? ORDER BY ja.job_id,ha.attempt_id`, cohortID)
	if err != nil {
		return decision, err
	}
	type item struct {
		id, job, launch                                      int64
		status, launchStatus                                 string
		exit, end, start, live, cancel, abandoned, terminate sql.NullInt64
	}
	groups := map[int64][]item{}
	for rows.Next() {
		var x item
		if err := rows.Scan(&x.id, &x.job, &x.launch, &x.status, &x.exit, &x.end, &x.start, &x.live, &x.cancel, &x.abandoned, &x.launchStatus, &x.terminate); err != nil {
			rows.Close()
			return decision, err
		}
		groups[x.job] = append(groups[x.job], x)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return decision, err
	}
	if err := rows.Close(); err != nil {
		return decision, err
	}
	for jobID, items := range groups {
		var requested sql.NullString
		if err := tx.QueryRow(`SELECT requested_status FROM jobs WHERE id=?`, jobID).Scan(&requested); err != nil {
			return decision, err
		}
		if requested.Valid && (requested.String == StatusCanceled || requested.String == StatusKilled || requested.String == StatusDraft) {
			if _, err := tx.Exec(`UPDATE hedge_attempts SET cancel_requested_at=COALESCE(cancel_requested_at,?) WHERE cohort_id=? AND attempt_id IN (SELECT id FROM job_attempts WHERE job_id=? AND end_time IS NULL)`, stamp, cohortID, jobID); err != nil {
				return decision, err
			}
			continue
		}
		var newerAttempt int
		if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM job_attempts ja WHERE ja.job_id=?
			AND ja.id>(SELECT COALESCE(MAX(hja.id),0) FROM hedge_attempts ha JOIN job_attempts hja ON hja.id=ha.attempt_id WHERE ha.cohort_id=? AND hja.job_id=?))`,
			jobID, cohortID, jobID).Scan(&newerAttempt); err != nil {
			return decision, err
		}
		if newerAttempt != 0 {
			if _, err := tx.Exec(`UPDATE hedge_attempts SET cancel_requested_at=COALESCE(cancel_requested_at,?) WHERE cohort_id=? AND attempt_id IN (SELECT id FROM job_attempts WHERE job_id=? AND end_time IS NULL)`, stamp, cohortID, jobID); err != nil {
				return decision, err
			}
			continue
		}
		var selected sql.NullInt64
		err := tx.QueryRow(`SELECT selected_attempt_id FROM hedge_job_authority WHERE job_id=? AND cohort_id=?`, jobID, cohortID).Scan(&selected)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return decision, err
		}
		isFreshLive := func(x item) bool {
			if !x.live.Valid || x.end.Valid || x.abandoned.Valid || x.cancel.Valid || x.terminate.Valid || IsTerminalStatus(x.status) {
				return false
			}
			if x.launchStatus == LaunchStatusCompleted || x.launchStatus == LaunchStatusFailed || x.launchStatus == LaunchStatusCancelled {
				return false
			}
			age := stamp - x.live.Int64
			return age >= 0 && age <= int64(HedgeExecutionLiveFreshness/time.Second)
		}
		isEligibleCompleted := func(x item) bool {
			return x.status == StatusCompleted && x.end.Valid && (!x.exit.Valid || x.exit.Int64 == 0) && !x.cancel.Valid && !x.abandoned.Valid
		}
		selectedSticky := false
		selectedCompleted := false
		if selected.Valid {
			for _, x := range items {
				if x.id == selected.Int64 {
					selectedCompleted = isEligibleCompleted(x)
					selectedSticky = isFreshLive(x) || selectedCompleted
					break
				}
			}
		}
		choose := int64(0)
		reason := ""
		if selectedCompleted {
			choose = selected.Int64
			reason = "completed result"
		} else if !selectedSticky {
			for _, x := range items {
				if isEligibleCompleted(x) {
					choose = x.id
					reason = "completed result"
					break
				}
			}
		}
		if choose == 0 && selected.Valid {
			for _, x := range items {
				if x.id == selected.Int64 && (x.end.Valid || x.abandoned.Valid ||
					x.cancel.Valid || x.terminate.Valid ||
					x.launchStatus == LaunchStatusFailed || x.launchStatus == LaunchStatusCancelled) {
					selected = sql.NullInt64{}
					break
				}
			}
		}
		if choose == 0 {
			selectedHasFreshLive := false
			if selected.Valid {
				for _, x := range items {
					if x.id == selected.Int64 && isFreshLive(x) {
						selectedHasFreshLive = true
						break
					}
				}
			}
			if !selectedHasFreshLive {
				for _, x := range items {
					if isFreshLive(x) {
						choose = x.id
						reason = "fresh execution observation"
						break
					}
				}
			}
		}
		if choose == 0 && selected.Valid {
			choose = selected.Int64
		}
		if choose == 0 {
			// Reserve an initial authority without treating it as live evidence.
			for _, x := range items {
				if !x.end.Valid && !x.abandoned.Valid && !x.cancel.Valid && !x.terminate.Valid &&
					x.launchStatus != LaunchStatusCompleted && x.launchStatus != LaunchStatusFailed &&
					x.launchStatus != LaunchStatusCancelled {
					choose = x.id
					reason = "initial candidate"
					break
				}
			}
		}
		if choose == 0 {
			continue
		}
		if _, err := tx.Exec(`INSERT INTO hedge_job_authority(job_id,cohort_id,selected_attempt_id,decided_at,authority_epoch,reason) VALUES(?,?,?,?,1,?) ON CONFLICT(job_id) DO UPDATE SET selected_attempt_id=excluded.selected_attempt_id,decided_at=excluded.decided_at,authority_epoch=hedge_job_authority.authority_epoch+1,reason=excluded.reason WHERE hedge_job_authority.cohort_id=excluded.cohort_id AND hedge_job_authority.selected_attempt_id!=excluded.selected_attempt_id`, jobID, cohortID, choose, stamp, reason); err != nil {
			return decision, err
		}
		decision.Authorities[jobID] = choose
		var epoch int64
		if err := tx.QueryRow(`SELECT authority_epoch FROM hedge_job_authority WHERE job_id=? AND cohort_id=?`, jobID, cohortID).Scan(&epoch); err != nil {
			return decision, err
		}
		decision.AuthorityEpochs[jobID] = epoch
		winnerLive := false
		winnerCompleted := false
		for _, x := range items {
			if x.id == choose {
				winnerLive = isFreshLive(x)
				winnerCompleted = isEligibleCompleted(x)
				break
			}
		}
		if winnerLive || winnerCompleted {
			if _, err := tx.Exec(`UPDATE hedge_attempts SET adopted_at=COALESCE(adopted_at,?) WHERE attempt_id=?`, stamp, choose); err != nil {
				return decision, err
			}
			for _, x := range items {
				if x.id == choose || x.end.Valid {
					continue
				}
				if _, err := tx.Exec(`UPDATE hedge_attempts SET cancel_requested_at=COALESCE(cancel_requested_at,?) WHERE attempt_id=? AND cancel_requested_at IS NULL`, stamp, x.id); err != nil {
					return decision, err
				}
			}
		}
	}
	// Build durable output and only mark launches redundant when no job authority or unstarted candidate remains.
	cancels, err := queryHedgeCancellations(tx, cohortID)
	if err != nil {
		return decision, err
	}
	decision.CancelAttempts = cancels
	launchRows, err := tx.Query(`SELECT launch_id FROM hedge_cohort_launches WHERE cohort_id=? ORDER BY launch_id`, cohortID)
	if err != nil {
		return decision, err
	}
	var launchIDs []int64
	for launchRows.Next() {
		var id int64
		if err := launchRows.Scan(&id); err != nil {
			launchRows.Close()
			return decision, err
		}
		launchIDs = append(launchIDs, id)
	}
	if err := launchRows.Err(); err != nil {
		launchRows.Close()
		return decision, err
	}
	if err := launchRows.Close(); err != nil {
		return decision, err
	}
	for _, launchID := range launchIDs {
		var attempted, open, pending, useful int
		if err := tx.QueryRow(`SELECT
			EXISTS(SELECT 1 FROM hedge_attempts WHERE cohort_id=? AND launch_id=?),
			EXISTS(SELECT 1 FROM job_attempts WHERE launch_id=? AND end_time IS NULL AND abandoned_at IS NULL),
			EXISTS(SELECT 1 FROM hedge_attempts WHERE cohort_id=? AND launch_id=? AND cancel_requested_at IS NOT NULL AND cancel_delivered_at IS NULL),
			EXISTS(SELECT 1 FROM job_attempts ja WHERE ja.launch_id=? AND ja.abandoned_at IS NULL
				AND (NOT EXISTS(SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id=ja.id)
					OR EXISTS(SELECT 1 FROM hedge_attempts ha JOIN hedge_job_authority hja ON hja.selected_attempt_id=ha.attempt_id
						WHERE ha.attempt_id=ja.id AND ha.adopted_at IS NOT NULL AND ha.cancel_requested_at IS NULL)))`,
			cohortID, launchID, launchID, cohortID, launchID, launchID).Scan(&attempted, &open, &pending, &useful); err != nil {
			return decision, err
		}
		if attempted != 0 && useful == 0 && ((open == 0 && pending == 0) || expired) {
			decision.RedundantLaunchIDs = append(decision.RedundantLaunchIDs, launchID)
		}
	}
	if err := tx.Commit(); err != nil {
		return HedgeDecision{}, err
	}
	sort.Slice(decision.RedundantLaunchIDs, func(i, j int) bool { return decision.RedundantLaunchIDs[i] < decision.RedundantLaunchIDs[j] })
	return decision, nil
}

func queryHedgeCancellations(q interface {
	Query(string, ...any) (*sql.Rows, error)
}, cohortID int64) ([]HedgeCancellation, error) {
	rows, err := q.Query(`SELECT ha.attempt_id,ja.job_id,ha.launch_id FROM hedge_attempts ha JOIN job_attempts ja ON ja.id=ha.attempt_id WHERE ha.cohort_id=? AND ha.cancel_requested_at IS NOT NULL AND ha.cancel_delivered_at IS NULL ORDER BY ha.attempt_id`, cohortID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []HedgeCancellation
	for rows.Next() {
		var c HedgeCancellation
		if err := rows.Scan(&c.AttemptID, &c.JobID, &c.LaunchID); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
func PendingHedgeCancellations(database *sql.DB, cohortID int64) ([]HedgeCancellation, error) {
	return queryHedgeCancellations(database, cohortID)
}
func AckHedgeCancellation(database *sql.DB, attemptID int64) error {
	_, err := database.Exec(`UPDATE hedge_attempts SET cancel_delivered_at=COALESCE(cancel_delivered_at,?) WHERE attempt_id=? AND cancel_requested_at IS NOT NULL`, time.Now().Unix(), attemptID)
	return err
}

// IsHedgedJob reports whether this logical job has any persisted hedge attempt,
// including completed cohorts, so consumers can distinguish forensic history
// from the selected logical result.
func IsHedgedJob(database *sql.DB, jobID int64) (bool, error) {
	var exists int
	err := database.QueryRow(`SELECT EXISTS(
		SELECT 1 FROM hedge_attempts ha
		JOIN job_attempts ja ON ja.id=ha.attempt_id
		WHERE ja.job_id=?)`, jobID).Scan(&exists)
	return exists != 0, err
}

// IsHedgedLaunch reports whether a physical rental occupies a reserved cohort
// slot, including slots whose provider create or bootstrap failed.
func IsHedgedLaunch(database *sql.DB, launchID int64) (bool, error) {
	var exists int
	err := database.QueryRow(`SELECT EXISTS(
		SELECT 1 FROM hedge_cohort_launches WHERE launch_id=?)`, launchID).Scan(&exists)
	return exists != 0, err
}
