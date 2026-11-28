package db

import (
	"bytes"
	"database/sql"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataplane"
)

// These tests pin the transaction boundary the same-ID donor-source retry
// commits through: the borrower's job row, all physical attempts, and the
// compare-and-set custody baseline are observed as one snapshot, the custody
// compare-and-set refuses any concurrent state change with zero writes, the
// new attempt is created without the retry budget reset that supersedes prior
// cloud attempts, the borrower's cumulative rental cap refuses an exhausted
// retry inside the same transaction, and eligibility follows the physical
// stop-custody rules (decisively closed failures, never-dispatched drafts).

func insertRetrySourceJobRow(t *testing.T, database *sql.DB, requested string) int64 {
	t.Helper()
	res, err := database.Exec(
		`INSERT INTO jobs (working_dir, command, description, tombstoned, requested_status, placement_host)
		 VALUES (?, ?, ?, 0, ?, ?)`,
		"/tmp/worker", "uv run train.py", "donor-source retry", requested, "",
	)
	if err != nil {
		t.Fatal(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// insertRetrySourceAttemptRow inserts one physical attempt. Closed fixtures
// carry an observed start; completed and failed fixtures also carry an exit.
// Bookkeeping closure does not imply an exit. cloud_outcome stays NULL unless
// a case explicitly supplies physical outcome evidence.
func insertRetrySourceAttemptRow(t *testing.T, database *sql.DB, jobID int64, number int, status string, endTime *int64, launchID *int64, host string, meta *JobMetadata) int64 {
	t.Helper()
	var end any
	if endTime != nil {
		end = *endTime
	}
	var launch any
	if launchID != nil {
		launch = *launchID
	}
	var start any
	var exit any
	if endTime != nil {
		start = int64(1100)
		switch status {
		case StatusCompleted:
			exit = 0
		case StatusFailed:
			exit = 1
		}
	}
	var raw any
	if meta != nil {
		encoded, err := encodeJobMetadata(meta)
		if err != nil {
			t.Fatal(err)
		}
		raw = encoded
	}
	res, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, host, launch_id, status, queued_at, start_time, end_time, exit_code, job_metadata)
		 VALUES (?, ?, ?, ?, ?, 1000, ?, ?, ?, ?)`,
		jobID, number, host, launch, status, start, end, exit, raw,
	)
	if err != nil {
		t.Fatal(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func insertRetrySourceRentalTarget(t *testing.T, database *sql.DB, launchID int64) int64 {
	t.Helper()
	now := time.Now().Unix()
	res, err := database.Exec(
		`INSERT INTO execution_targets (kind, host, launch_id, status, created_at, updated_at)
		 VALUES ('rental_instance', ?, ?, 'running', ?, ?)`,
		"rental:88", launchID, now, now,
	)
	if err != nil {
		t.Fatal(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func retrySourceAttemptMetadata() *JobMetadata {
	return &JobMetadata{
		Source: &JobSourceMetadata{
			Hash: "borrower-root-hash",
			Pin: &JobSourcePinMetadata{
				Hash:  "borrower-pin-hash",
				Roots: []JobSourcePinRootMetadata{{Hash: "borrower-root-hash", MountBasename: "project"}},
			},
			Execution: &JobSourceExecutionMetadata{Verification: SourceVerificationVerified, DispatchedSHA256: "borrower-pin-hash"},
		},
		Attributes: map[string]string{"team": "exp-287"},
	}
}

func retrySourceAttemptRawMetadata(t *testing.T, database *sql.DB, attemptID int64) []byte {
	t.Helper()
	var raw []byte
	if err := database.QueryRow(`SELECT COALESCE(job_metadata, '') FROM job_attempts WHERE id = ?`, attemptID).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

func retrySourceAttemptCount(t *testing.T, database *sql.DB, jobID int64) int {
	t.Helper()
	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&count); err != nil {
		t.Fatal(err)
	}
	return count
}

// insertRetrySourceLaunchRow creates a real launch row so attempt launch_id
// references satisfy foreign keys.
func insertRetrySourceLaunchRow(t *testing.T, database *sql.DB) int64 {
	t.Helper()
	res, err := database.Exec(`INSERT INTO launches(status,provider,created_at) VALUES(?,?,?)`, LaunchStatusPlanned, "vastai", time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func observeRetrySourceBorrower(t *testing.T, database *sql.DB, jobID int64) *RetrySourceBorrower {
	t.Helper()
	borrower, err := ObserveRetrySourceBorrower(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	return borrower
}

// A job with no attempts (an unplaced draft) is a valid custody of its own,
// and a missing job is ErrJobNotFound, not a silent empty observation.
func TestRetrySourceCustodyWithoutAttempts(t *testing.T) {
	database := SetupTestDB(t)
	jobID := insertRetrySourceJobRow(t, database, StatusDraft)
	borrower := observeRetrySourceBorrower(t, database, jobID)
	observed := borrower.Custody
	if len(observed.Attempts) != 0 || observed.RequestedStatus != StatusDraft {
		t.Fatalf("empty custody = %+v, want no attempts with the draft request", observed)
	}
	if borrower.Job == nil || borrower.Job.ID != jobID || borrower.Job.EffectiveStatus() != StatusDraft {
		t.Fatalf("observed job = %+v, want the draft borrower %d", borrower.Job, jobID)
	}
	if len(borrower.Attempts) != 0 {
		t.Fatalf("observed attempts = %+v, want none", borrower.Attempts)
	}
	if _, err := ObserveRetrySourceBorrower(database, jobID+4321); !errors.Is(err, ErrJobNotFound) {
		t.Fatalf("missing job custody error = %v, want ErrJobNotFound", err)
	}
}

// The same-ID retry attempt is created without the budget reset: prior cloud
// attempts keep their cloud_outcome, so spend/chain accounting stays
// cumulative, and the new attempt is queued with requested_status cleared of
// any stale user intent.
func TestCreateRetryAttemptNoBudgetResetKeepsCumulativeChain(t *testing.T) {
	database := SetupTestDB(t)
	jobID := insertRetrySourceJobRow(t, database, "")
	launchID := insertRetrySourceLaunchRow(t, database)
	ended := int64(1500)
	meta := retrySourceAttemptMetadata()
	attemptID := insertRetrySourceAttemptRow(t, database, jobID, 3, StatusFailed, &ended, &launchID, "vastai:7799", meta)
	if _, err := database.Exec(`UPDATE job_attempts SET cloud_outcome = ? WHERE id = ?`, AttemptOutcomeFailed, attemptID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET placement_blocked = 'no offers' WHERE id = ?`, jobID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusCanceled, jobID); err != nil {
		t.Fatal(err)
	}
	before := retrySourceAttemptRawMetadata(t, database, attemptID)

	var newID, newNumber int64
	if err := RetryOnDatabaseLocked(t.Context(), "donor-source retry attempt", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		newID, newNumber, err = CreateRetryAttemptNoBudgetResetTx(tx, jobID, "", &launchID)
		if err != nil {
			return err
		}
		return tx.Commit()
	}); err != nil {
		t.Fatal(err)
	}
	if newID == 0 || newID == attemptID || newNumber != 4 {
		t.Fatalf("new attempt = (%d, #%d), want a fresh attempt #4", newID, newNumber)
	}

	var status, pending, synced, outcome string
	var launch sql.NullInt64
	if err := database.QueryRow(
		`SELECT status, COALESCE(pending_status, ''), COALESCE(last_synced_status, ''), COALESCE(cloud_outcome, ''), launch_id
		 FROM job_attempts WHERE id = ?`, newID,
	).Scan(&status, &pending, &synced, &outcome, &launch); err != nil {
		t.Fatal(err)
	}
	if status != StatusQueued || pending != StatusQueued || synced != "" {
		t.Fatalf("new attempt = %s pending=%s synced=%s, want queued with a queued pending intent", status, pending, synced)
	}
	if !launch.Valid || launch.Int64 != launchID {
		t.Fatalf("new attempt launch = %v, want the retained target %d", launch, launchID)
	}

	// Prior attempt untouched: same bytes, same outcome — never superseded.
	if after := retrySourceAttemptRawMetadata(t, database, attemptID); !bytes.Equal(before, after) {
		t.Fatalf("prior attempt metadata rewritten:\n got %s\nwant %s", after, before)
	}
	var priorOutcome string
	if err := database.QueryRow(`SELECT COALESCE(cloud_outcome, '') FROM job_attempts WHERE id = ?`, attemptID).Scan(&priorOutcome); err != nil {
		t.Fatal(err)
	}
	if priorOutcome != AttemptOutcomeFailed {
		t.Fatalf("prior attempt cloud_outcome = %q, want %q (the retry budget reset marks superseded)", priorOutcome, AttemptOutcomeFailed)
	}

	var requested, blocked sql.NullString
	if err := database.QueryRow(`SELECT requested_status, placement_blocked FROM jobs WHERE id = ?`, jobID).Scan(&requested, &blocked); err != nil {
		t.Fatal(err)
	}
	if requested.String != StatusQueued || blocked.Valid {
		t.Fatalf("job row after retry: requested=%q blocked=%v, want queued with the blocker cleared", requested.String, blocked)
	}
}

// A draft with no attempts gets the first queued attempt.
func TestCreateRetryAttemptNoBudgetResetQueuesAttemptlessDraft(t *testing.T) {
	database := SetupTestDB(t)
	jobID := insertRetrySourceJobRow(t, database, StatusDraft)
	var newID, number int64
	if err := RetryOnDatabaseLocked(t.Context(), "donor-source retry attempt", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		newID, number, err = CreateRetryAttemptNoBudgetResetTx(tx, jobID, "", nil)
		if err != nil {
			return err
		}
		return tx.Commit()
	}); err != nil {
		t.Fatal(err)
	}
	if number != 1 {
		t.Fatalf("first draft attempt number = %d, want 1", number)
	}
	var status string
	if err := database.QueryRow(`SELECT status FROM job_attempts WHERE id = ?`, newID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != StatusQueued {
		t.Fatalf("draft attempt status = %q, want queued", status)
	}
}

// The compare-and-set refuses every concurrent custody change with zero
// writes: no attempt row, no metadata rewrite, no half-updated state.
func TestCheckRetrySourceCustodyTxRefusesStaleCustodyWithoutWrites(t *testing.T) {
	t.Run("concurrent requeue", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, "")
		ended := int64(1500)
		attemptID := insertRetrySourceAttemptRow(t, database, jobID, 1, StatusFailed, &ended, nil, "", retrySourceAttemptMetadata())
		before := retrySourceAttemptRawMetadata(t, database, attemptID)

		stale := observeRetrySourceBorrower(t, database, jobID)
		// A concurrent auto-requeue (as the reconciler or autopilot performs)
		// creates a newer attempt before the retry commits.
		if err := RequeueFreshAttemptByID(database, jobID, ""); err != nil {
			t.Fatal(err)
		}

		donorMeta := retrySourceAttemptMetadata()
		donorMeta.Source = &JobSourceMetadata{Hash: "donor-pin-hash", Pin: &JobSourcePinMetadata{Hash: "donor-pin-hash"}}
		err := RetryOnDatabaseLocked(t.Context(), "donor-source retry commit", func() error {
			tx, err := database.Begin()
			if err != nil {
				return err
			}
			defer tx.Rollback()
			if err := CheckRetrySourceCustodyTx(tx, stale.Custody); err != nil {
				return err
			}
			_, _, err = CreateRetryAttemptNoBudgetResetTx(tx, jobID, "", nil)
			if err != nil {
				return err
			}
			return SetJobAttemptMetadata(tx, jobID, 999999, donorMeta)
		})
		if !errors.Is(err, ErrRetrySourceCustodyChanged) {
			t.Fatalf("stale custody commit error = %v, want ErrRetrySourceCustodyChanged", err)
		}
		if got := retrySourceAttemptCount(t, database, jobID); got != 2 {
			t.Fatalf("attempts = %d, want the two from the concurrent requeue only", got)
		}
		if after := retrySourceAttemptRawMetadata(t, database, attemptID); !bytes.Equal(before, after) {
			t.Fatalf("attempt metadata changed by a refused commit:\n got %s\nwant %s", after, before)
		}
		var carried []byte
		if err := database.QueryRow(
			`SELECT COALESCE(job_metadata, '') FROM job_attempts WHERE job_id = ? AND attempt_number = 2`, jobID,
		).Scan(&carried); err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(carried, []byte("donor-pin-hash")) {
			t.Fatalf("refused commit leaked the donor source onto the concurrent attempt: %s", carried)
		}
	})

	// Every admission and inherited-write fact is fenced: a change between the
	// observation and the commit refuses with zero writes.
	for _, tc := range []struct {
		name   string
		mutate func(t *testing.T, database *sql.DB, jobID, attemptID int64)
	}{
		{"attempt status", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE job_attempts SET status = ? WHERE id = ?`, StatusDead, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"requested status", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusCanceled, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"placement blocker", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET placement_blocked = 'no offers' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"attempt host", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE job_attempts SET host = 'host-beta' WHERE id = ?`, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"attempt end", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE job_attempts SET end_time = NULL WHERE id = ?`, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"attempt exit", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE job_attempts SET exit_code = 0 WHERE id = ?`, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"attempt cloud outcome", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE job_attempts SET cloud_outcome = ? WHERE id = ?`, AttemptOutcomeSuperseded, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"attempt rental target", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			launchID := insertRetrySourceLaunchRow(t, database)
			targetID := insertRetrySourceRentalTarget(t, database, launchID)
			if _, err := database.Exec(`UPDATE job_attempts SET target_id = ? WHERE id = ?`, targetID, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"abandoned attempt", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE job_attempts SET abandoned_at = 9 WHERE id = ?`, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower gpu reservation", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET gpu_mem_gb = 8 WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower compute cap", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET max_compute_cap = '9.0' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"attempt source record", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = '{"source":{"hash":"rewritten"}}' WHERE id = ?`, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"attempt queue publication", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE job_attempts SET last_synced_status = ? WHERE id = ?`, StatusQueued, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"attempt pending control", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE job_attempts SET pending_status = ? WHERE id = ?`, StatusKilled, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower project", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET project = 'other-project' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower setup policy", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET setup_policy = 'none' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower authorized targets", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET edge_authorized_targets = '["host-alpha"]' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower runtime diagnosis", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE job_attempts SET error_diagnosis = '{"pattern":"glibcxx_version_not_found","details":{"required_glibcxx":"3.4.31"}}' WHERE id = ?`, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower command", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET command = 'uv run eval.py' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower environment", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET env_vars = '["MODE=hot"]' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower inputs", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET inputs = '["hf:org/dataset"]' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower source record", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET job_metadata = '{"source":{"hash":"rewritten"}}' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower resource intent", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET cli_overrides = '{"max_spend_cents":900}' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"borrower backend", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET backend = ? WHERE id = ?`, BackendSlurm, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"tombstone", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"placement host", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := database.Exec(`UPDATE jobs SET placement_host = 'gpu-lab-05' WHERE id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
		}},
		{"budget rebind", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			if _, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25); err != nil {
				t.Fatal(err)
			}
		}},
		{"attempt identity", func(t *testing.T, database *sql.DB, jobID, attemptID int64) {
			other := insertRetrySourceLaunchRow(t, database)
			if _, err := database.Exec(`UPDATE job_attempts SET launch_id = ? WHERE id = ?`, other, attemptID); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID := insertRetrySourceJobRow(t, database, "")
			ended := int64(1500)
			attemptID := insertRetrySourceAttemptRow(t, database, jobID, 1, StatusFailed, &ended, nil, "", retrySourceAttemptMetadata())

			stale := observeRetrySourceBorrower(t, database, jobID)
			tc.mutate(t, database, jobID, attemptID)
			before := retrySourceAttemptRawMetadata(t, database, attemptID)

			err := RetryOnDatabaseLocked(t.Context(), "donor-source retry commit", func() error {
				tx, err := database.Begin()
				if err != nil {
					return err
				}
				defer tx.Rollback()
				return CheckRetrySourceCustodyTx(tx, stale.Custody)
			})
			if !errors.Is(err, ErrRetrySourceCustodyChanged) {
				t.Fatalf("%s: stale custody commit error = %v, want ErrRetrySourceCustodyChanged", tc.name, err)
			}
			if got := retrySourceAttemptCount(t, database, jobID); got != 1 {
				t.Fatalf("%s: refused commit left %d attempts, want the original one", tc.name, got)
			}
			if after := retrySourceAttemptRawMetadata(t, database, attemptID); !bytes.Equal(before, after) {
				t.Fatalf("%s: refused commit rewrote attempt metadata:\n got %s\nwant %s", tc.name, after, before)
			}
		})
	}
}

func TestRetrySourceCustodyRefusesChangedRentalTarget(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*sql.DB, int64) error
	}{
		{"terminal status", func(database *sql.DB, launchID int64) error {
			_, err := database.Exec(`UPDATE launches SET status = ? WHERE id = ?`, LaunchStatusCompleted, launchID)
			return err
		}},
		{"provider platform", func(database *sql.DB, launchID int64) error {
			_, err := database.Exec(`UPDATE launches SET provider = 'fly' WHERE id = ?`, launchID)
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID := insertRetrySourceJobRow(t, database, "")
			launchID := insertRetrySourceLaunchRow(t, database)
			if _, err := database.Exec(`UPDATE launches SET status = ? WHERE id = ?`, LaunchStatusRunning, launchID); err != nil {
				t.Fatal(err)
			}
			ended := int64(1500)
			insertRetrySourceAttemptRow(t, database, jobID, 1, StatusFailed, &ended, &launchID, "", retrySourceAttemptMetadata())
			borrower := observeRetrySourceBorrower(t, database, jobID)
			if borrower.Launch == nil || borrower.Launch.ID != launchID || borrower.Launch.Status != LaunchStatusRunning {
				t.Fatalf("observed rental fixture: %+v", borrower.Launch)
			}
			if err := tc.mutate(database, launchID); err != nil {
				t.Fatal(err)
			}
			tx, err := database.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			if err := CheckRetrySourceCustodyTx(tx, borrower.Custody); !errors.Is(err, ErrRetrySourceCustodyChanged) {
				t.Fatalf("changed rental was accepted: %v", err)
			}
		})
	}
}

// Eligibility follows the physical stop-custody rules: every non-abandoned
// attempt of a failed borrower must be closed with a decisive physical record,
// and a draft may keep only attempts nothing can still execute or report.
func TestRetrySourceBorrowerEligibility(t *testing.T) {
	insertDecisiveFailure := func(t *testing.T, database *sql.DB, jobID int64, number int) {
		t.Helper()
		ended := int64(1500)
		insertRetrySourceAttemptRow(t, database, jobID, number, StatusFailed, &ended, nil, "", nil)
	}
	expectOK := func(t *testing.T, borrower *RetrySourceBorrower) {
		t.Helper()
		if err := borrower.ValidateDonorSourceRetryEligibility(); err != nil {
			t.Fatalf("eligible borrower refused: %v", err)
		}
	}
	expectRefusal := func(t *testing.T, borrower *RetrySourceBorrower) {
		t.Helper()
		err := borrower.ValidateDonorSourceRetryEligibility()
		if err == nil {
			t.Fatalf("uncertain borrower accepted (%s)", borrower.Custody.Describe())
		}
	}

	t.Run("decisively closed failure retries", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, "")
		insertDecisiveFailure(t, database, jobID, 1)
		expectOK(t, observeRetrySourceBorrower(t, database, jobID))
	})

	t.Run("older bookkeeping-closed attempt refuses even when the latest is decisive", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, "")
		ended := int64(1200)
		// Closed by a requeue: an end timestamp with no exit, terminal status,
		// or detaching outcome — the completion evidence is still owed.
		insertRetrySourceAttemptRow(t, database, jobID, 1, StatusCanceled, &ended, nil, "", nil)
		insertDecisiveFailure(t, database, jobID, 2)
		expectRefusal(t, observeRetrySourceBorrower(t, database, jobID))
	})

	t.Run("older stopped attempt still awaiting completion evidence refuses", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, "")
		ended := int64(1200)
		launchID := insertRetrySourceLaunchRow(t, database)
		// Killed by stop bookkeeping on a rental: wb303 — its own completion
		// record must still be read.
		insertRetrySourceAttemptRow(t, database, jobID, 1, StatusKilled, &ended, &launchID, "vastai:771236", nil)
		insertDecisiveFailure(t, database, jobID, 2)
		expectRefusal(t, observeRetrySourceBorrower(t, database, jobID))
	})

	t.Run("older detaching cloud outcome is decisive", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, "")
		ended := int64(1200)
		launchID := insertRetrySourceLaunchRow(t, database)
		orphaned := insertRetrySourceAttemptRow(t, database, jobID, 1, StatusRunning, &ended, &launchID, "vastai:771237", nil)
		if _, err := database.Exec(`UPDATE job_attempts SET cloud_outcome = ? WHERE id = ?`, AttemptOutcomeOrphaned, orphaned); err != nil {
			t.Fatal(err)
		}
		insertDecisiveFailure(t, database, jobID, 2)
		expectOK(t, observeRetrySourceBorrower(t, database, jobID))
	})

	t.Run("older open attempt refuses", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, "")
		insertRetrySourceAttemptRow(t, database, jobID, 1, StatusQueued, nil, nil, "", nil)
		insertDecisiveFailure(t, database, jobID, 2)
		expectRefusal(t, observeRetrySourceBorrower(t, database, jobID))
	})

	for _, tc := range []struct {
		name    string
		outcome string
		allowed bool
	}{
		{"draft with decisively closed rental history retries", AttemptOutcomeOrphaned, true},
		{"draft with superseded rental history remains uncertain", AttemptOutcomeSuperseded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID := insertRetrySourceJobRow(t, database, StatusDraft)
			launchID := insertRetrySourceLaunchRow(t, database)
			target := insertRetrySourceRentalTarget(t, database, launchID)
			ended := int64(1500)
			attemptID := insertRetrySourceAttemptRow(t, database, jobID, 1, StatusCanceled, &ended, &launchID, "", nil)
			if _, err := database.Exec(`UPDATE job_attempts SET target_id = ?, cloud_outcome = ? WHERE id = ?`, target, tc.outcome, attemptID); err != nil {
				t.Fatal(err)
			}
			borrower := observeRetrySourceBorrower(t, database, jobID)
			if tc.allowed {
				expectOK(t, borrower)
			} else {
				expectRefusal(t, borrower)
			}
		})
	}

	t.Run("undispatched draft attempt retries", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, StatusDraft)
		insertRetrySourceAttemptRow(t, database, jobID, 1, StatusDraft, nil, nil, "gpu-lab-04", nil)
		expectOK(t, observeRetrySourceBorrower(t, database, jobID))
	})

	t.Run("logical draft with a queued inventory attempt refuses", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, StatusDraft)
		insertRetrySourceAttemptRow(t, database, jobID, 1, StatusQueued, nil, nil, "host-alpha", nil)
		expectRefusal(t, observeRetrySourceBorrower(t, database, jobID))
	})

	t.Run("draft with recorded queue publication refuses", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, StatusDraft)
		attemptID := insertRetrySourceAttemptRow(t, database, jobID, 1, StatusDraft, nil, nil, "host-alpha", nil)
		if _, err := database.Exec(`UPDATE job_attempts SET last_synced_status = ? WHERE id = ?`, StatusQueued, attemptID); err != nil {
			t.Fatal(err)
		}
		expectRefusal(t, observeRetrySourceBorrower(t, database, jobID))
	})

	t.Run("draft attempt with launch assignment refuses", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, StatusDraft)
		launchID := insertRetrySourceLaunchRow(t, database)
		insertRetrySourceAttemptRow(t, database, jobID, 1, StatusDraft, nil, &launchID, "", nil)
		expectRefusal(t, observeRetrySourceBorrower(t, database, jobID))
	})

	t.Run("draft attempt with rental execution target refuses", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, StatusDraft)
		launchID := insertRetrySourceLaunchRow(t, database)
		target := insertRetrySourceRentalTarget(t, database, launchID)
		if _, err := database.Exec(
			`INSERT INTO job_attempts (job_id, attempt_number, status, queued_at, target_id) VALUES (?, 1, ?, 1000, ?)`,
			jobID, StatusDraft, target,
		); err != nil {
			t.Fatal(err)
		}
		expectRefusal(t, observeRetrySourceBorrower(t, database, jobID))
	})

	t.Run("draft attempt observed to have started refuses", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, StatusDraft)
		if _, err := database.Exec(
			`INSERT INTO job_attempts (job_id, attempt_number, host, status, queued_at, start_time) VALUES (?, 1, 'gpu-lab-04', ?, 1000, 1200)`,
			jobID, StatusRunning,
		); err != nil {
			t.Fatal(err)
		}
		expectRefusal(t, observeRetrySourceBorrower(t, database, jobID))
	})

	t.Run("claimable borrowers refuse", func(t *testing.T) {
		database := SetupTestDB(t)
		jobID := insertRetrySourceJobRow(t, database, "")
		insertRetrySourceAttemptRow(t, database, jobID, 1, StatusQueued, nil, nil, "", nil)
		expectRefusal(t, observeRetrySourceBorrower(t, database, jobID))
	})
}

// An exhausted cumulative budget refuses inside the transaction; headroom
// passes. The borrower stays bound to the same budget either way.
func TestCheckCumulativeRentalBudgetTx(t *testing.T) {
	database := SetupTestDB(t)
	jobID := insertRetrySourceJobRow(t, database, "")
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	observed := observeRetrySourceBorrower(t, database, jobID)
	if observed.Custody.RentalBudgetID != budget.ID {
		t.Fatalf("observed budget = %d, want binding %d", observed.Custody.RentalBudgetID, budget.ID)
	}

	reserveFully := func() {
		launchID := insertRentalBudgetLaunch(t, database, budget.ID)
		if _, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{
			BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "exhaust",
			Provider: "vastai", Label: "exhaust", ReservationMicros: 100,
		}); err != nil {
			t.Fatal(err)
		}
	}
	reserveFully()

	err = RetryOnDatabaseLocked(t.Context(), "donor-source retry commit", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		if err := CheckRetrySourceCustodyTx(tx, observed.Custody); err != nil {
			return err
		}
		return CheckCumulativeRentalBudgetTx(tx, jobID, observed.Custody.RentalBudgetID)
	})
	if !errors.Is(err, ErrRentalBudgetExceeded) {
		t.Fatalf("exhausted budget error = %v, want ErrRentalBudgetExceeded", err)
	}
	if got := retrySourceAttemptCount(t, database, jobID); got != 0 {
		t.Fatalf("refused retry created %d attempts, want none", got)
	}
	var bound sql.NullInt64
	if err := database.QueryRow(`SELECT rental_budget_id FROM jobs WHERE id = ?`, jobID).Scan(&bound); err != nil {
		t.Fatal(err)
	}
	if !bound.Valid || bound.Int64 != budget.ID {
		t.Fatalf("budget binding changed to %v, want %d", bound, budget.ID)
	}
}

// The metadata written onto the new attempt is the caller's descriptor:
// execution evidence cleared, donor provenance recorded, borrower facts kept.
func TestSetJobAttemptMetadataCarriesDescriptorOnExactAttempt(t *testing.T) {
	database := SetupTestDB(t)
	jobID := insertRetrySourceJobRow(t, database, "")
	ended := int64(1500)
	attemptID := insertRetrySourceAttemptRow(t, database, jobID, 1, StatusFailed, &ended, nil, "", retrySourceAttemptMetadata())

	descriptor := &JobMetadata{
		Attributes: map[string]string{"team": "exp-287"},
		Source: &JobSourceMetadata{
			Hash: "donor-pin-hash",
			Pin: &JobSourcePinMetadata{
				Hash:  "donor-pin-hash",
				Roots: []JobSourcePinRootMetadata{{Hash: "donor-root-hash", MountBasename: "project", R2Key: dataplane.SourceTarballV2("donor-root-hash")}},
			},
			ReusedFrom: &JobSourceReuseMetadata{JobID: 17059, AttemptID: 900, AttemptNumber: 6},
		},
	}
	if err := RetryOnDatabaseLocked(t.Context(), "donor-source retry commit", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		newID, _, err := CreateRetryAttemptNoBudgetResetTx(tx, jobID, "", nil)
		if err != nil {
			return err
		}
		if err := SetJobAttemptMetadata(tx, jobID, newID, descriptor); err != nil {
			return err
		}
		return tx.Commit()
	}); err != nil {
		t.Fatal(err)
	}

	var newRaw []byte
	if err := database.QueryRow(
		`SELECT job_metadata FROM job_attempts WHERE job_id = ? AND attempt_number = 2`, jobID,
	).Scan(&newRaw); err != nil {
		t.Fatal(err)
	}
	var meta JobMetadata
	if err := json.Unmarshal(newRaw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Source == nil || meta.Source.Pin == nil || meta.Source.Pin.Hash != "donor-pin-hash" || len(meta.Source.Pin.Roots) != 1 {
		t.Fatalf("new attempt source = %+v, want the donor closure", meta.Source)
	}
	if meta.Source.Execution != nil {
		t.Fatalf("new attempt inherited execution evidence: %+v", meta.Source.Execution)
	}
	if meta.Source.ReusedFrom == nil || meta.Source.ReusedFrom.JobID != 17059 || meta.Source.ReusedFrom.AttemptNumber != 6 {
		t.Fatalf("reused_from = %+v, want donor job 17059 attempt 6", meta.Source.ReusedFrom)
	}
	if meta.Attributes["team"] != "exp-287" {
		t.Fatalf("borrower attributes lost: %+v", meta.Attributes)
	}
	if after := retrySourceAttemptRawMetadata(t, database, attemptID); !bytes.Contains(after, []byte("borrower-pin-hash")) {
		t.Fatalf("prior attempt lost its own source provenance: %s", after)
	}
}

func ptrInt64(v int64) *int64 { return &v }
