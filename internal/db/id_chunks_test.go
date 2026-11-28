package db

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"
)

func idList(n int) []any {
	ids := make([]any, n)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	return ids
}

func TestForEachIDBatchCoversEveryIDOnceInOrder(t *testing.T) {
	for _, n := range []int{0, 1, idBatchSize - 1, idBatchSize, idBatchSize + 1, 2 * idBatchSize, 2*idBatchSize + 1, 5000} {
		ids := idList(n)
		var got []any
		batches := 0
		err := forEachIDBatch(ids, func(batch []any) error {
			batches++
			if len(batch) == 0 || len(batch) > idBatchSize {
				t.Errorf("n=%d: batch of %d ids, want 1..%d", n, len(batch), idBatchSize)
			}
			got = append(got, batch...)
			return nil
		})
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if len(got) != n {
			t.Fatalf("n=%d: visited %d ids", n, len(got))
		}
		for i := range got {
			if got[i] != ids[i] {
				t.Fatalf("n=%d: id %d = %v, want %v", n, i, got[i], ids[i])
			}
		}
		if want := (n + idBatchSize - 1) / idBatchSize; batches != want {
			t.Fatalf("n=%d: %d batches, want %d", n, batches, want)
		}
	}
}

func TestForEachIDBatchStopsAtFirstError(t *testing.T) {
	boom := errors.New("boom")
	calls := 0
	err := forEachIDBatch(idList(3*idBatchSize), func([]any) error {
		calls++
		return boom
	})
	if !errors.Is(err, boom) || calls != 1 {
		t.Fatalf("err = %v after %d calls, want boom after 1", err, calls)
	}
}

// seedWideJobTable inserts n jobs with distinguishable project roots,
// submitter sessions and kill attribution.
func seedWideJobTable(t *testing.T, database *sql.DB, n int) {
	t.Helper()
	tx, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	stmt, err := tx.Prepare(`INSERT INTO jobs (id, working_dir, command, description, tombstoned, project_root, submitter_session, kill_actor, kill_reason, killed_at)
		VALUES (?, '/tmp', 'echo', '', 0, ?, ?, ?, ?, ?)`)
	if err != nil {
		t.Fatal(err)
	}
	defer stmt.Close()
	for id := 1; id <= n; id++ {
		if _, err := stmt.Exec(id, fmt.Sprintf("/root/%d", id), fmt.Sprintf("session-%d", id),
			fmt.Sprintf("actor-%d", id), fmt.Sprintf("reason-%d", id), int64(1000+id)); err != nil {
			t.Fatal(err)
		}
	}
	if err := tx.Commit(); err != nil {
		t.Fatal(err)
	}
}

func jobsWithIDs(n int) []*Job {
	jobs := make([]*Job, n)
	for i := range jobs {
		jobs[i] = &Job{ID: int64(i + 1)}
	}
	return jobs
}

// Every populate function must fill jobs on both sides of every batch edge.
func TestPopulateFunctionsFillJobsAcrossBatchBoundaries(t *testing.T) {
	database := setupTestDB(t)
	n := 2*idBatchSize + 7
	seedWideJobTable(t, database, n)
	jobs := jobsWithIDs(n)

	if err := PopulateProjectRoots(database, jobs); err != nil {
		t.Fatal(err)
	}
	if err := PopulateSubmitterSessions(database, jobs); err != nil {
		t.Fatal(err)
	}
	if err := PopulateKillAttributions(database, jobs); err != nil {
		t.Fatal(err)
	}
	if err := PopulateEdgeSubmissionProvenance(database, jobs); err != nil {
		t.Fatal(err)
	}

	for _, i := range []int{0, idBatchSize - 1, idBatchSize, 2*idBatchSize - 1, 2 * idBatchSize, n - 1} {
		job := jobs[i]
		id := i + 1
		if job.ProjectRoot != fmt.Sprintf("/root/%d", id) {
			t.Errorf("job %d ProjectRoot = %q", id, job.ProjectRoot)
		}
		if job.SubmitterSession != fmt.Sprintf("session-%d", id) {
			t.Errorf("job %d SubmitterSession = %q", id, job.SubmitterSession)
		}
		if job.KillActor != fmt.Sprintf("actor-%d", id) || job.KillReason != fmt.Sprintf("reason-%d", id) ||
			job.KilledAt == nil || *job.KilledAt != int64(1000+id) {
			t.Errorf("job %d kill attribution = %q/%q/%v", id, job.KillActor, job.KillReason, job.KilledAt)
		}
	}
}

// wb397: a listing over more rows than SQLite allows bound parameters used to
// fail with "too many SQL variables" as the table grew. Ids with no row are
// not an error; the point is that no single statement binds them all.
func TestPopulateFunctionsAcceptMoreIDsThanSQLiteBindLimit(t *testing.T) {
	database := setupTestDB(t)
	jobs := jobsWithIDs(40000)

	if err := PopulateProjectRoots(database, jobs); err != nil {
		t.Fatalf("PopulateProjectRoots: %v", err)
	}
	if err := PopulateSubmitterSessions(database, jobs); err != nil {
		t.Fatalf("PopulateSubmitterSessions: %v", err)
	}
	if err := PopulateKillAttributions(database, jobs); err != nil {
		t.Fatalf("PopulateKillAttributions: %v", err)
	}
	if err := PopulateEdgeSubmissionProvenance(database, jobs); err != nil {
		t.Fatalf("PopulateEdgeSubmissionProvenance: %v", err)
	}
}
