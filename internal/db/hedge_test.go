package db

import (
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"
)

type hedgeFixture struct {
	db       *sql.DB
	jobID    int64
	cohortID int64
	launches []int64
	attempts []int64
}

func newHedgeFixture(t *testing.T, launchCount, maxAttempts int) hedgeFixture {
	t.Helper()
	database := setupTestDB(t)
	launches := make([]int64, launchCount)
	for i := range launches {
		id, err := CreateLaunch(database, &Launch{Status: LaunchStatusPlanned, Provider: "vastai", GPUSpec: "RTX_4090"})
		if err != nil {
			t.Fatalf("create launch: %v", err)
		}
		launches[i] = id
	}
	jobID := int64(90001)
	insertTestJob(t, database, jobID, "python train.py", "/tmp", StatusQueued)
	cohortID := launches[0]
	if err := RegisterHedgeCohort(database, cohortID, launches, maxAttempts, time.Now().Add(time.Hour)); err != nil {
		t.Fatalf("register cohort: %v", err)
	}
	attempts := make([]int64, launchCount)
	for i, launchID := range launches {
		id, err := CreateHedgeAttempt(database, jobID, launchID, cohortID)
		if err != nil {
			t.Fatalf("create hedge attempt %d: %v", i, err)
		}
		attempts[i] = id
	}
	return hedgeFixture{db: database, jobID: jobID, cohortID: cohortID, launches: launches, attempts: attempts}
}

func TestHedgeAuthorityUsesExecutionEvidenceAndFencesLateCompletion(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	before, err := GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if before.LatestRunID == nil || *before.LatestRunID != f.attempts[0] {
		t.Fatalf("initial explicit authority = %v, want attempt %d", before.LatestRunID, f.attempts[0])
	}
	if err := RecordHedgeExecutionStarted(f.db, f.attempts[1], time.Now()); err != nil {
		t.Fatalf("record execution evidence: %v", err)
	}
	decision, err := ReconcileHedgeCohort(f.db, f.cohortID, time.Now())
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if decision.Authorities[f.jobID] != f.attempts[1] {
		t.Fatalf("authority = %d, want proven attempt %d", decision.Authorities[f.jobID], f.attempts[1])
	}
	if len(decision.CancelAttempts) != 1 || decision.CancelAttempts[0].AttemptID != f.attempts[0] {
		t.Fatalf("cancellation outbox = %+v, want loser attempt %d", decision.CancelAttempts, f.attempts[0])
	}
	again, err := PendingHedgeCancellations(f.db, f.cohortID)
	if err != nil {
		t.Fatal(err)
	}
	if len(again) != 1 || again[0].AttemptID != f.attempts[0] {
		t.Fatalf("pending cancellation not durable: %+v", again)
	}
	if err := AckHedgeCancellation(f.db, f.attempts[0]); err != nil {
		t.Fatal(err)
	}
	pending, err := PendingHedgeCancellations(f.db, f.cohortID)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("acked cancellation remains pending: %+v", pending)
	}
	_, err = RecordCloudJobCompletionWithTransition(f.db, f.jobID, 0, 10, 20, "", "", time.Time{}, f.attempts[0])
	if !errors.Is(err, ErrHedgeAuthorityLost) {
		t.Fatalf("late loser completion error = %v, want ErrHedgeAuthorityLost", err)
	}
	job, err := GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil || *job.LatestRunID != f.attempts[1] {
		t.Fatalf("late loser changed selected result: latest_run_id=%v", job.LatestRunID)
	}
}

func TestHedgeJobOnlyCompletionCannotStampEitherSibling(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	now := time.Now().Truncate(time.Second)
	if err := RecordHedgeExecutionStarted(f.db, f.attempts[0], now); err != nil {
		t.Fatal(err)
	}
	if _, err := ReconcileHedgeCohort(f.db, f.cohortID, now); err != nil {
		t.Fatal(err)
	}
	if err := RecordCompletionByID(f.db, f.jobID, 0, now.Add(time.Second).Unix()); !errors.Is(err, ErrCompletionAttemptNotCurrent) {
		t.Fatalf("unscoped completion = %v, want missing attempt authority", err)
	}
	var completed int
	if err := f.db.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ? AND status = ?`, f.jobID, StatusCompleted).Scan(&completed); err != nil {
		t.Fatal(err)
	}
	if completed != 0 {
		t.Fatalf("unscoped completion stamped %d physical attempts", completed)
	}
	if _, err := RecordCloudJobCompletionWithTransition(f.db, f.jobID, 0, now.Unix(), now.Add(time.Second).Unix(), "", "", time.Time{}, f.attempts[0]); err != nil {
		t.Fatalf("exact selected attempt completion: %v", err)
	}
	job, err := GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != StatusCompleted || job.LatestRunID == nil || *job.LatestRunID != f.attempts[0] {
		t.Fatalf("exact completion lost selected result: status=%s run=%v", job.Status, job.LatestRunID)
	}
}

func TestHedgePrestartAndUnknownEvidenceNeverCancelSiblings(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	decision, err := ReconcileHedgeCohort(f.db, f.cohortID, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.CancelAttempts) != 0 {
		t.Fatalf("pre-start reconciliation canceled attempts: %+v", decision.CancelAttempts)
	}
	pending, err := PendingHedgeCancellations(f.db, f.cohortID)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 0 {
		t.Fatalf("unknown startup state entered cancellation outbox: %+v", pending)
	}
	for _, attempt := range f.attempts {
		var canceled int
		if err := f.db.QueryRow(`SELECT cancel_requested_at IS NOT NULL FROM hedge_attempts WHERE attempt_id=?`, attempt).Scan(&canceled); err != nil {
			t.Fatal(err)
		}
		if canceled != 0 {
			t.Fatalf("attempt %d was canceled without command-running evidence", attempt)
		}
	}
}

func TestHedgeStaleExecutionStartDoesNotCancelWarmingSibling(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	now := time.Now().Truncate(time.Second)
	staleStart := now.Add(-2 * HedgeExecutionLiveFreshness)
	if err := RecordHedgeExecutionStarted(f.db, f.attempts[0], staleStart); err != nil {
		t.Fatalf("record initial execution: %v", err)
	}
	decision, err := ReconcileHedgeCohort(f.db, f.cohortID, now)
	if err != nil {
		t.Fatalf("reconcile stale observation: %v", err)
	}
	if decision.Authorities[f.jobID] != f.attempts[0] {
		t.Fatalf("stale authority = %d, want retained selected attempt %d", decision.Authorities[f.jobID], f.attempts[0])
	}
	if len(decision.CancelAttempts) != 0 {
		t.Fatalf("stale process observation canceled warming sibling: %+v", decision.CancelAttempts)
	}
	if err := RecordHedgeExecutionObservedLive(f.db, f.attempts[0], now); err != nil {
		t.Fatalf("record fresh process observation: %v", err)
	}
	decision, err = ReconcileHedgeCohort(f.db, f.cohortID, now)
	if err != nil {
		t.Fatalf("reconcile fresh observation: %v", err)
	}
	if len(decision.CancelAttempts) != 1 || decision.CancelAttempts[0].AttemptID != f.attempts[1] {
		t.Fatalf("fresh winner cancellation = %+v, want warming attempt %d", decision.CancelAttempts, f.attempts[1])
	}
}

func TestHedgeCannotPromoteCancelledOrTerminalLaunchAttempts(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	now := time.Now()
	if _, err := f.db.Exec(`UPDATE hedge_attempts SET cancel_requested_at=? WHERE attempt_id=?`, now.Unix()-1, f.attempts[0]); err != nil {
		t.Fatal(err)
	}
	if err := RecordHedgeExecutionObservedLive(f.db, f.attempts[0], now); !errors.Is(err, ErrHedgeAuthorityLost) {
		t.Fatalf("cancelled attempt liveness error = %v, want ErrHedgeAuthorityLost", err)
	}
	if err := RecordHedgeExecutionObservedLive(f.db, f.attempts[1], now); err != nil {
		t.Fatalf("record eligible sibling liveness: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE launches SET status=? WHERE id=?`, LaunchStatusFailed, f.launches[0]); err != nil {
		t.Fatal(err)
	}
	decision, err := ReconcileHedgeCohort(f.db, f.cohortID, now)
	if err != nil {
		t.Fatal(err)
	}
	if decision.Authorities[f.jobID] != f.attempts[1] {
		t.Fatalf("authority = %d, want eligible attempt %d", decision.Authorities[f.jobID], f.attempts[1])
	}
}

func TestHedgeWinnerFailureRetainsFreshSiblingAndConcurrentReconcileIsSingleAuthority(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	const reconcilers = 6
	var wg sync.WaitGroup
	errs := make(chan error, reconcilers)
	for range reconcilers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := ReconcileHedgeCohort(f.db, f.cohortID, time.Now())
			if err != nil {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("concurrent reconcile: %v", err)
	}
	if _, err := f.db.Exec(`UPDATE job_attempts SET status='failed',exit_code=1,end_time=? WHERE id=?`, time.Now().Unix(), f.attempts[0]); err != nil {
		t.Fatal(err)
	}
	if err := RecordHedgeExecutionObservedLive(f.db, f.attempts[1], time.Now()); err != nil {
		t.Fatalf("record live sibling: %v", err)
	}
	decision, err := ReconcileHedgeCohort(f.db, f.cohortID, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if decision.Authorities[f.jobID] != f.attempts[1] {
		t.Fatalf("failed winner did not retain fresh sibling: authority=%d want %d", decision.Authorities[f.jobID], f.attempts[1])
	}
	job, err := GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil || *job.LatestRunID != f.attempts[1] {
		t.Fatalf("logical status authority = %v, want sibling %d", job.LatestRunID, f.attempts[1])
	}
}

func TestHedgeFastLoserCompletionIsRetainedButNotPromotedUntilReconcile(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	_, err := RecordCloudJobCompletionWithTransition(f.db, f.jobID, 0, 10, 20, "", "", time.Time{}, f.attempts[1])
	if !errors.Is(err, ErrHedgeAuthorityLost) {
		t.Fatalf("unselected completion error = %v, want ErrHedgeAuthorityLost", err)
	}
	var status string
	if err := f.db.QueryRow(`SELECT status FROM job_attempts WHERE id=?`, f.attempts[1]).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != StatusCompleted {
		t.Fatalf("physical completed attempt status = %q, want %q", status, StatusCompleted)
	}
	job, err := GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil || *job.LatestRunID != f.attempts[0] {
		t.Fatalf("unselected completion changed logical authority: latest=%v", job.LatestRunID)
	}
	if _, err := f.db.Exec(`UPDATE launches SET status=? WHERE id=?`, LaunchStatusCompleted, f.launches[1]); err != nil {
		t.Fatal(err)
	}
	decision, err := ReconcileHedgeCohort(f.db, f.cohortID, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if decision.Authorities[f.jobID] != f.attempts[1] {
		t.Fatalf("successful physical completion not selected: authority=%d want %d", decision.Authorities[f.jobID], f.attempts[1])
	}
	job, err = GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != StatusCompleted {
		t.Fatalf("adjudicated logical job status = %q, want %q", job.Status, StatusCompleted)
	}
}

func TestHedgeCompletionDoesNotPromoteFailureOrResurrectUserStop(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	_, err := RecordCloudJobCompletionWithTransition(f.db, f.jobID, 1, 10, 20, "failed", "", time.Time{}, f.attempts[1])
	if !errors.Is(err, ErrHedgeAuthorityLost) {
		t.Fatalf("unselected failure error = %v, want ErrHedgeAuthorityLost", err)
	}
	decision, err := ReconcileHedgeCohort(f.db, f.cohortID, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if decision.Authorities[f.jobID] != f.attempts[0] {
		t.Fatalf("failed historical attempt was promoted: authority=%d want %d", decision.Authorities[f.jobID], f.attempts[0])
	}
	if _, err := f.db.Exec(`UPDATE jobs SET requested_status=? WHERE id=?`, StatusCanceled, f.jobID); err != nil {
		t.Fatal(err)
	}
	_, err = RecordCloudJobCompletionWithTransition(f.db, f.jobID, 0, 10, 30, "", "", time.Time{}, f.attempts[0])
	if !errors.Is(err, ErrHedgeAuthorityLost) {
		t.Fatalf("completion after user stop error = %v, want ErrHedgeAuthorityLost", err)
	}
	var status string
	if err := f.db.QueryRow(`SELECT status FROM job_attempts WHERE id=?`, f.attempts[0]).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status == StatusCompleted {
		t.Fatal("hedged completion resurrected a user-canceled job")
	}
	if _, err := RecordCloudJobCompletionWithTransition(f.db, f.jobID, 0, 10, 30, "", "", time.Time{}, 0); !errors.Is(err, ErrHedgeAuthorityLost) {
		t.Fatalf("unscoped hedged completion error = %v, want ErrHedgeAuthorityLost", err)
	}
}

func TestHedgeCompletionRacingRetryStaysAttemptScoped(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	previousHook := recordCloudCompletionLockHook
	entered := make(chan struct{})
	release := make(chan struct{})
	recordCloudCompletionLockHook = func() error {
		close(entered)
		<-release
		return nil
	}
	defer func() { recordCloudCompletionLockHook = previousHook }()
	result := make(chan error, 1)
	go func() {
		_, err := RecordCloudJobCompletionWithTransition(f.db, f.jobID, 0, 10, 20, "", "", time.Time{}, f.attempts[0])
		result <- err
	}()
	<-entered
	retryID, err := CreateAttempt(f.db, f.jobID, "", nil, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-result; !errors.Is(err, ErrHedgeAuthorityLost) {
		t.Fatalf("completion racing retry error = %v, want ErrHedgeAuthorityLost", err)
	}
	job, err := GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil || *job.LatestRunID != retryID {
		t.Fatalf("late completion replaced retry authority: latest=%v want %d", job.LatestRunID, retryID)
	}
}

func TestHedgeCompletionRacingUserStopCannotResurrectJob(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	previousHook := recordCloudCompletionLockHook
	entered := make(chan struct{})
	release := make(chan struct{})
	recordCloudCompletionLockHook = func() error {
		close(entered)
		<-release
		return nil
	}
	defer func() { recordCloudCompletionLockHook = previousHook }()
	result := make(chan error, 1)
	go func() {
		_, err := RecordCloudJobCompletionWithTransition(f.db, f.jobID, 0, 10, 20, "", "", time.Time{}, f.attempts[0])
		result <- err
	}()
	<-entered
	if _, err := f.db.Exec(`UPDATE jobs SET requested_status=? WHERE id=?`, StatusCanceled, f.jobID); err != nil {
		t.Fatal(err)
	}
	close(release)
	if err := <-result; !errors.Is(err, ErrHedgeAuthorityLost) {
		t.Fatalf("completion racing user stop error = %v, want ErrHedgeAuthorityLost", err)
	}
	var status string
	if err := f.db.QueryRow(`SELECT status FROM job_attempts WHERE id=?`, f.attempts[0]).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status == StatusCompleted {
		t.Fatal("completion racing user stop wrote completed attempt status")
	}
}

func TestHedgeAttemptJobCopyKeepsLogicalJobIsolated(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	logical, err := GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	copy, err := BuildHedgeAttemptJob(f.db, f.jobID, f.attempts[1])
	if err != nil {
		t.Fatal(err)
	}
	if copy.LaunchID == nil || *copy.LaunchID != f.launches[1] || copy.LatestRunID == nil || *copy.LatestRunID != f.attempts[1] {
		t.Fatalf("attempt-specific job routing is wrong: %+v", copy)
	}
	if logical.LatestRunID == nil || *logical.LatestRunID != f.attempts[0] {
		t.Fatalf("building sibling job copy mutated logical authority: %+v", logical)
	}
	recovered, err := CreateHedgeAttempt(f.db, f.jobID, f.launches[0], f.cohortID)
	if err != nil || recovered != f.attempts[0] {
		t.Fatalf("reservation recovery changed attempt identity: %d, %v", recovered, err)
	}
	excessLaunch, err := CreateLaunch(f.db, &Launch{Status: LaunchStatusPlanned, Provider: "vastai", GPUSpec: "RTX_4090"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CreateHedgeAttempt(f.db, f.jobID, excessLaunch, f.cohortID); !errors.Is(err, ErrHedgeCohortClosed) {
		t.Fatalf("attempt cap accepted excess physical launch: %v", err)
	}
}

func TestHedgeEventOrderSimulation(t *testing.T) {
	tests := []struct {
		name        string
		firstProof  int
		secondProof int
	}{
		{name: "second candidate wins first", firstProof: 1, secondProof: 0},
		{name: "first candidate wins first", firstProof: 0, secondProof: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newHedgeFixture(t, 2, 2)
			if _, err := ReconcileHedgeCohort(f.db, f.cohortID, time.Now()); err != nil {
				t.Fatal(err)
			}
			if err := RecordHedgeExecutionStarted(f.db, f.attempts[tc.firstProof], time.Now()); err != nil {
				t.Fatal(err)
			}
			first, err := ReconcileHedgeCohort(f.db, f.cohortID, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if first.Authorities[f.jobID] != f.attempts[tc.firstProof] {
				t.Fatalf("first proven authority = %d, want %d", first.Authorities[f.jobID], f.attempts[tc.firstProof])
			}
			if err := RecordHedgeExecutionStarted(f.db, f.attempts[tc.secondProof], time.Now()); err == nil {
				// A selected sibling may still be recorded only if its cancellation
				// has not been requested. Reconciliation already queued cancellation.
				t.Fatal("canceled loser accepted late execution evidence")
			}
			second, err := ReconcileHedgeCohort(f.db, f.cohortID, time.Now())
			if err != nil {
				t.Fatal(err)
			}
			if second.Authorities[f.jobID] != f.attempts[tc.firstProof] {
				t.Fatalf("late loser changed authority to %d", second.Authorities[f.jobID])
			}
		})
	}
}

func TestHedgeOrdinaryRestartSupersedesAndCancelsOldAuthority(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	newAttempt, err := CreateAttempt(f.db, f.jobID, "", nil, StatusQueued)
	if err != nil {
		t.Fatalf("restart attempt: %v", err)
	}
	job, err := GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil || *job.LatestRunID != newAttempt {
		t.Fatalf("restart authority = %v, want new attempt %d", job.LatestRunID, newAttempt)
	}
	pending, err := PendingHedgeCancellations(f.db, f.cohortID)
	if err != nil {
		t.Fatal(err)
	}
	if len(pending) != 2 {
		t.Fatalf("restart cancellation outbox = %+v, want both old attempts", pending)
	}
	_, err = RecordCloudJobCompletionWithTransition(f.db, f.jobID, 0, 10, 20, "", "", time.Time{}, f.attempts[0])
	if !errors.Is(err, ErrHedgeAuthorityLost) {
		t.Fatalf("superseded completion error = %v, want ErrHedgeAuthorityLost", err)
	}
}

func TestHedgeLaunchFailureSelectsOpenSiblingInsteadOfRequeueing(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	if err := RecordHedgeExecutionStarted(f.db, f.attempts[0], time.Now()); err != nil {
		t.Fatal(err)
	}
	if err := RecordHedgeExecutionObservedLive(f.db, f.attempts[1], time.Now()); err != nil {
		t.Fatalf("record fresh sibling: %v", err)
	}
	if _, err := ResetLaunchJobs(f.db, f.launches[0], AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("reset failed launch: %v", err)
	}
	job, err := GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil || *job.LatestRunID != f.attempts[1] {
		t.Fatalf("failed launch reset authority = %v, want surviving sibling %d", job.LatestRunID, f.attempts[1])
	}
	if job.LaunchID == nil || *job.LaunchID != f.launches[1] {
		t.Fatalf("failed launch reset detached viable sibling: launch=%v", job.LaunchID)
	}
}

func TestHedgeLaunchFailureDefersToWarmingSiblingWithoutGrantEvidence(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	if _, err := ResetLaunchJobs(f.db, f.launches[0], AttemptOutcomeOrphaned); err != nil {
		t.Fatalf("reset failed launch: %v", err)
	}
	job, err := GetJobByID(f.db, f.jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil || *job.LatestRunID != f.attempts[1] {
		t.Fatalf("failed launch should retain warming sibling authority: latest=%v want %d", job.LatestRunID, f.attempts[1])
	}
	var end sql.NullInt64
	if err := f.db.QueryRow(`SELECT end_time FROM job_attempts WHERE id=?`, f.attempts[1]).Scan(&end); err != nil {
		t.Fatal(err)
	}
	if end.Valid {
		t.Fatalf("warming sibling was closed after other launch failed: end_time=%d", end.Int64)
	}
	attempts, err := HedgeAttemptsForCohort(f.db, f.cohortID)
	if err != nil {
		t.Fatal(err)
	}
	for _, attempt := range attempts {
		if attempt.AttemptID == f.attempts[1] {
			if attempt.LastObservedLiveAt != nil {
				t.Fatalf("unobserved warming sibling gained liveness evidence: %d", *attempt.LastObservedLiveAt)
			}
			if attempt.CancelRequestedAt != nil {
				t.Fatalf("warming sibling was canceled without fresh winner evidence: %d", *attempt.CancelRequestedAt)
			}
			return
		}
	}
	t.Fatalf("warming sibling %d missing from cohort", f.attempts[1])
}

func TestHedgeDeadlineStopsUnknownRentalsButRetainsAdoptedWork(t *testing.T) {
	for _, adopted := range []bool{false, true} {
		name := "unknown"
		if adopted {
			name = "adopted"
		}
		t.Run(name, func(t *testing.T) {
			f := newHedgeFixture(t, 2, 2)
			if adopted {
				if err := RecordHedgeExecutionStarted(f.db, f.attempts[0], time.Now()); err != nil {
					t.Fatal(err)
				}
				if _, err := ReconcileHedgeCohort(f.db, f.cohortID, time.Now()); err != nil {
					t.Fatal(err)
				}
			}
			cohort, err := GetHedgeCohort(f.db, f.cohortID)
			if err != nil {
				t.Fatal(err)
			}
			decision, err := ReconcileHedgeCohort(f.db, f.cohortID, cohort.Deadline)
			if err != nil {
				t.Fatal(err)
			}
			if !decision.DeadlineExpired {
				t.Fatal("deadline equality must expire the reserved speculative lease")
			}
			want := 2
			if adopted {
				want = 1
			}
			if len(decision.CancelAttempts) != want || len(decision.RedundantLaunchIDs) != want {
				t.Fatalf("deadline stop set: cancellations=%+v launches=%v, want %d", decision.CancelAttempts, decision.RedundantLaunchIDs, want)
			}
			if adopted {
				if decision.CancelAttempts[0].AttemptID == f.attempts[0] || decision.RedundantLaunchIDs[0] == f.launches[0] {
					t.Fatal("stale observations revoked previously adopted productive work")
				}
			}
		})
	}
}

func TestHedgeDeadlineRetainsOrdinaryReuseWork(t *testing.T) {
	f := newHedgeFixture(t, 2, 2)
	ordinaryJob := f.jobID + 1
	insertTestJob(t, f.db, ordinaryJob, "python evaluate.py", "/tmp", StatusQueued)
	if _, err := f.db.Exec(`UPDATE job_attempts SET launch_id=? WHERE job_id=?`, f.launches[0], ordinaryJob); err != nil {
		t.Fatal(err)
	}
	cohort, err := GetHedgeCohort(f.db, f.cohortID)
	if err != nil {
		t.Fatal(err)
	}
	decision, err := ReconcileHedgeCohort(f.db, f.cohortID, cohort.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.RedundantLaunchIDs) != 1 || decision.RedundantLaunchIDs[0] != f.launches[1] {
		t.Fatalf("ordinary reuse work lost its rental: stopped=%v", decision.RedundantLaunchIDs)
	}
	if _, err := f.db.Exec(`UPDATE job_attempts SET end_time=?,status=? WHERE job_id=?`, cohort.Deadline.Unix(), StatusCompleted, ordinaryJob); err != nil {
		t.Fatal(err)
	}
	decision, err = ReconcileHedgeCohort(f.db, f.cohortID, cohort.Deadline)
	if err != nil {
		t.Fatal(err)
	}
	if len(decision.RedundantLaunchIDs) != 1 || decision.RedundantLaunchIDs[0] != f.launches[1] {
		t.Fatalf("command completion prematurely discarded ordinary publication work: %v", decision.RedundantLaunchIDs)
	}
}
