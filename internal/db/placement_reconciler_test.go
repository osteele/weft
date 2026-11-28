package db

import (
	"database/sql"
	"fmt"
	"testing"
	"time"
)

// Intent-reconciliation tests (open MoveIntent / PlacementIntent rows being
// converged by a periodic Go-side pass) were removed alongside the periodic
// reconciler in commit XX. The same convergence is now performed atomically
// by DB triggers in 00004_intent_auto_resolution.sql +
// 00005_intent_auto_resolution_launch_status.sql; their behavior is
// exercised by TestTrigger_AutoConfirmMoveIntentOnAttemptInsert (and
// siblings) in intent_triggers_test.go.

func TestReconcileStaleCloudHostJobs_ReturnsToUnplaced(t *testing.T) {
	database := setupTestDB(t)
	now := time.Unix(50_000, 0)

	terminal, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch terminal: %v", err)
	}
	insertTestJob(t, database, 4106, "python train.py", "/tmp", StatusQueued)
	if _, err := database.Exec(
		`UPDATE job_attempts SET host = ?, launch_id = NULL WHERE job_id = ? AND end_time IS NULL`,
		LaunchHost(terminal), 4106,
	); err != nil {
		t.Fatalf("set stale host: %v", err)
	}

	result, err := ReconcileStaleCloudHostJobs(database, ReconcileStaleCloudHostJobsOptions{Now: now})
	if err != nil {
		t.Fatalf("ReconcileStaleCloudHostJobs: %v", err)
	}
	if result.JobsUpdated != 1 {
		t.Fatalf("JobsUpdated = %d, want 1", result.JobsUpdated)
	}
	job, err := GetJobByID(database, 4106)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Host != "" || job.LaunchID != nil {
		t.Fatalf("job placement = host %q launch %v, want unplaced", job.Host, job.LaunchID)
	}
}

func TestRefreshStalePlacementReasons(t *testing.T) {
	database := setupTestDB(t)

	// Unplaced queued job carrying only a stale rebalance reason (a failed/
	// reverted instance→instance move) — must be superseded.
	staleID, err := RecordQueued(database, "", "/tmp/project", "python a.py", "stale")
	if err != nil {
		t.Fatalf("record stale: %v", err)
	}
	if err := SetJobPlacementReasons(database, staleID, []string{"rebalanced from wi1 → wi2 (cost ratio 1.00)"}); err != nil {
		t.Fatalf("set stale reasons: %v", err)
	}

	// Unplaced queued job with a live block reason plus a stale rebalance
	// reason — the rebalance reason drops, the live reason survives.
	mixedID, err := RecordQueued(database, "", "/tmp/project", "python b.py", "mixed")
	if err != nil {
		t.Fatalf("record mixed: %v", err)
	}
	liveReason := "waiting for producer wj999"
	if err := SetJobPlacementReasons(database, mixedID, []string{liveReason, "rebalanced from wi3 → wi4 (cost ratio 0.90)"}); err != nil {
		t.Fatalf("set mixed reasons: %v", err)
	}

	// Unplaced queued job with only a live block reason — untouched.
	liveID, err := RecordQueued(database, "", "/tmp/project", "python c.py", "live")
	if err != nil {
		t.Fatalf("record live: %v", err)
	}
	if err := SetJobPlacementReasons(database, liveID, []string{"no offers available"}); err != nil {
		t.Fatalf("set live reasons: %v", err)
	}

	res, err := RefreshStalePlacementReasons(database)
	if err != nil {
		t.Fatalf("RefreshStalePlacementReasons: %v", err)
	}
	if res.JobsUpdated != 2 {
		t.Fatalf("JobsUpdated = %d, want 2", res.JobsUpdated)
	}

	reasonsOf := func(id int64) []string {
		job, err := GetJobByID(database, id)
		if err != nil {
			t.Fatalf("get job %d: %v", id, err)
		}
		return job.PlacementReasons
	}

	if got := reasonsOf(staleID); len(got) != 1 || got[0] != queuedAwaitingPlacementReason {
		t.Errorf("stale job reasons = %v, want [%q]", got, queuedAwaitingPlacementReason)
	}
	if got := reasonsOf(mixedID); len(got) != 1 || got[0] != liveReason {
		t.Errorf("mixed job reasons = %v, want [%q]", got, liveReason)
	}
	if got := reasonsOf(liveID); len(got) != 1 || got[0] != "no offers available" {
		t.Errorf("live job reasons = %v, want unchanged", got)
	}
}

func TestRefreshStalePlacementReasonsDoesNotAcquireWriterForNoop(t *testing.T) {
	database := setupTestDB(t)
	database.SetMaxOpenConns(1)
	var mode string
	if err := database.QueryRow("PRAGMA journal_mode=WAL").Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("enable WAL: mode=%q err=%v", mode, err)
	}
	jobID, err := RecordQueued(database, "", "/tmp/placement-refresh", "echo owned-metadata", "test")
	if err != nil {
		t.Fatal(err)
	}
	liveReason := "waiting for producer wj999"
	if err := SetJobPlacementReasons(database, jobID, []string{liveReason}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec("UPDATE jobs SET description = 'committed' WHERE id = ?", jobID); err != nil {
		t.Fatal(err)
	}
	reader, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=query_only(ON)&_pragma=busy_timeout(1)&_txlock=immediate", Path()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	writer, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.Exec("UPDATE jobs SET description = 'uncommitted' WHERE id = ?", jobID); err != nil {
		t.Fatal(err)
	}
	// The connection must reject an immediate writer, rather than silently
	// converting it into a deferred read transaction.
	if probe, err := reader.Begin(); err == nil {
		probe.Rollback()
		t.Fatal("instrument allowed an immediate write transaction")
	} else if !IsDatabaseReadOnly(err) && !IsDatabaseLocked(err) {
		t.Fatalf("unexpected immediate-write refusal: %v", err)
	}

	type outcome struct {
		result RefreshStalePlacementReasonsResult
		err    error
	}
	finished := make(chan outcome, 1)
	go func() {
		result, err := RefreshStalePlacementReasons(reader)
		finished <- outcome{result, err}
	}()
	select {
	case got := <-finished:
		if got.err != nil {
			t.Fatalf("no-op discovery must remain read-only while another writer is held: %v", got.err)
		}
		if got.result.JobsUpdated != 0 {
			t.Fatalf("JobsUpdated = %d, want 0 for a live block reason", got.result.JobsUpdated)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("no-op discovery waited for a competing writer")
	}
	var description string
	var reasons sql.NullString
	if err := reader.QueryRow("SELECT description, placement_reasons FROM jobs WHERE id = ?", jobID).Scan(&description, &reasons); err != nil {
		t.Fatal(err)
	}
	if description != "committed" {
		t.Fatalf("read snapshot exposed uncommitted writer state: %q", description)
	}
	if got := decodeStringSlice(reasons); len(got) != 1 || got[0] != liveReason {
		t.Fatalf("live placement reason changed during no-op refresh: %v", got)
	}
}

func TestRefreshStalePlacementReasonRevalidatesCandidate(t *testing.T) {
	staleReason := "rebalanced from wi1 → wi2 (cost ratio 1.00)"
	liveReason := "waiting for producer wj999"
	tests := []struct {
		name    string
		change  func(*sql.DB, int64) error
		updated bool
		want    []string
	}{
		{
			name: "live reason replaces stale reason",
			change: func(database *sql.DB, jobID int64) error {
				return SetJobPlacementReasons(database, jobID, []string{liveReason})
			},
			want: []string{liveReason},
		},
		{
			name: "new live reason survives stale removal",
			change: func(database *sql.DB, jobID int64) error {
				return SetJobPlacementReasons(database, jobID, []string{liveReason, staleReason})
			},
			updated: true,
			want:    []string{liveReason},
		},
		{
			name: "job becomes canceled",
			change: func(database *sql.DB, jobID int64) error {
				_, err := database.Exec("UPDATE jobs SET requested_status = ? WHERE id = ?", StatusCanceled, jobID)
				return err
			},
			want: []string{staleReason},
		},
		{
			name: "job gains inventory placement",
			change: func(database *sql.DB, jobID int64) error {
				_, err := database.Exec("UPDATE job_attempts SET host = ? WHERE job_id = ? AND end_time IS NULL", "host-alpha", jobID)
				return err
			},
			want: []string{staleReason},
		},
		{
			name: "job gains rental placement",
			change: func(database *sql.DB, jobID int64) error {
				launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
				if err != nil {
					return err
				}
				_, err = database.Exec("UPDATE job_attempts SET launch_id = ? WHERE job_id = ? AND end_time IS NULL", launchID, jobID)
				return err
			},
			want: []string{staleReason},
		},
		{
			name: "job becomes tombstoned",
			change: func(database *sql.DB, jobID int64) error {
				_, err := database.Exec("UPDATE jobs SET tombstoned = 1 WHERE id = ?", jobID)
				return err
			},
			want: []string{staleReason},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			database := setupTestDB(t)
			const jobID int64 = 4107
			insertTestJob(t, database, jobID, "echo owned-metadata", "/tmp/placement-refresh", StatusQueued)
			if err := SetJobPlacementReasons(database, jobID, []string{staleReason}); err != nil {
				t.Fatal(err)
			}
			candidates, err := stalePlacementReasonCandidates(database)
			if err != nil || len(candidates) != 1 || candidates[0] != jobID {
				t.Fatalf("initial stale candidate = %v, err=%v", candidates, err)
			}
			if err := tt.change(database, jobID); err != nil {
				t.Fatal(err)
			}
			updated, err := refreshStalePlacementReason(database, candidates[0])
			if err != nil || updated != tt.updated {
				t.Fatalf("updated=%v, want %v, err=%v", updated, tt.updated, err)
			}
			var stored sql.NullString
			if err := database.QueryRow("SELECT placement_reasons FROM jobs WHERE id = ?", jobID).Scan(&stored); err != nil {
				t.Fatal(err)
			}
			got := decodeStringSlice(stored)
			if len(got) != len(tt.want) {
				t.Fatalf("placement reasons = %v, want %v", got, tt.want)
			}
			for i := range got {
				if got[i] != tt.want[i] {
					t.Fatalf("placement reasons = %v, want %v", got, tt.want)
				}
			}
		})
	}
}

func TestReconcileStaleCloudHostJobsNoopDoesNotAcquireWriter(t *testing.T) {
	database := setupTestDB(t)
	database.SetMaxOpenConns(1)
	var mode string
	if err := database.QueryRow("PRAGMA journal_mode=WAL").Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("enable WAL: mode=%q err=%v", mode, err)
	}
	insertTestJob(t, database, 4120, "echo inventory", "/tmp", StatusQueued)
	if _, err := database.Exec("UPDATE jobs SET description = 'committed' WHERE id = 4120"); err != nil {
		t.Fatal(err)
	}
	reader, err := sql.Open("sqlite", fmt.Sprintf("file:%s?mode=rw&_pragma=busy_timeout(1)&_txlock=immediate", Path()))
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	reader.SetMaxOpenConns(1)
	writer, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Rollback()
	if _, err := writer.Exec("UPDATE jobs SET description = 'uncommitted' WHERE id = 4120"); err != nil {
		t.Fatal(err)
	}
	if probe, err := reader.Begin(); err == nil {
		probe.Rollback()
		t.Fatal("instrument allowed an immediate write transaction while another writer held the lock")
	} else if !IsDatabaseLocked(err) {
		t.Fatalf("instrument must reject a competing immediate writer as busy: %v", err)
	}

	result, err := ReconcileStaleCloudHostJobs(reader, ReconcileStaleCloudHostJobsOptions{})
	if err != nil {
		t.Fatalf("no-op discovery must not reserve the writer: %v", err)
	}
	if result.JobsUpdated != 0 || len(result.Actions) != 0 {
		t.Fatalf("inventory job was reconciled as stale cloud placement: %+v", result)
	}
	var description string
	if err := reader.QueryRow("SELECT description FROM jobs WHERE id = 4120").Scan(&description); err != nil {
		t.Fatal(err)
	}
	if description != "committed" {
		t.Fatalf("discovery exposed uncommitted writer state: %q", description)
	}
}

func TestReconcileStaleCloudHostJobsRevalidatesCandidates(t *testing.T) {
	for _, tc := range []struct {
		name   string
		change func(*sql.DB, int64) error
	}{
		{
			name: "launch becomes live",
			change: func(database *sql.DB, launchID int64) error {
				_, err := database.Exec("UPDATE launches SET status = ? WHERE id = ?", LaunchStatusRunning, launchID)
				return err
			},
		},
		{
			name: "job is canceled",
			change: func(database *sql.DB, _ int64) error {
				_, err := database.Exec("UPDATE jobs SET requested_status = ? WHERE id = 4121", StatusCanceled)
				return err
			},
		},
		{
			name: "job moves to inventory",
			change: func(database *sql.DB, _ int64) error {
				_, err := database.Exec("UPDATE job_attempts SET host = ? WHERE job_id = 4121 AND end_time IS NULL", "host-beta")
				return err
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusFailed, Provider: "vastai"})
			if err != nil {
				t.Fatal(err)
			}
			insertTestJob(t, database, 4121, "echo cloud", "/tmp", StatusQueued)
			if _, err := database.Exec(
				"UPDATE job_attempts SET host = ?, launch_id = NULL WHERE job_id = 4121 AND end_time IS NULL",
				LaunchHost(launchID),
			); err != nil {
				t.Fatal(err)
			}
			jobIDs, err := staleCloudHostJobCandidates(database)
			if err != nil {
				t.Fatal(err)
			}
			if len(jobIDs) != 1 || jobIDs[0] != 4121 {
				t.Fatalf("expected the stale placement to be discovered: %v", jobIDs)
			}
			if err := tc.change(database, launchID); err != nil {
				t.Fatal(err)
			}
			before, err := GetJobByID(database, 4121)
			if err != nil {
				t.Fatal(err)
			}
			tx, err := database.Begin()
			if err != nil {
				t.Fatal(err)
			}
			defer tx.Rollback()
			var result ReconcileStaleCloudHostJobsResult
			if err := reconcileStaleCloudHostJobsTx(tx, time.Now().Unix(), &result, jobIDs); err != nil {
				t.Fatal(err)
			}
			if err := tx.Commit(); err != nil {
				t.Fatal(err)
			}
			after, err := GetJobByID(database, 4121)
			if err != nil {
				t.Fatal(err)
			}
			if result.JobsUpdated != 0 || len(result.Actions) != 0 ||
				after.Host != before.Host || after.Status != before.Status {
				t.Fatalf("changed placement was repaired from stale discovery: result=%+v before=%+v after=%+v", result, before, after)
			}
		})
	}
}
