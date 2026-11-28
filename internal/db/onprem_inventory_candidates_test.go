package db

import "testing"

func TestListActiveOnPremJobsCanonicalCandidateMembership(t *testing.T) {
	database := SetupTestDB(t)
	queued := func(host string) int64 {
		t.Helper()
		id, err := RecordQueued(database, host, t.TempDir(), "true", "inventory candidate")
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	update := func(query string, id int64) {
		t.Helper()
		if _, err := database.Exec(query, id); err != nil {
			t.Fatal(err)
		}
	}
	canonical := queued("host-alpha")
	zeroEnded := queued("host-alpha")
	update(`UPDATE job_attempts SET status = 'running', start_time = 1, end_time = 0
		WHERE job_id = ?`, zeroEnded)
	legacy := queued("host-beta")
	update(`UPDATE job_attempts SET target_id = NULL WHERE job_id = ?`, legacy)
	preflight := queued("host-gamma")
	update(`UPDATE jobs SET requested_status = 'queued' WHERE id = ?`, preflight)
	update(`UPDATE job_attempts SET status = 'failed', start_time = NULL,
		exit_code = NULL, end_time = 1, failure_reason = 'artifact_stage_failed'
		WHERE job_id = ?`, preflight)
	tombstoned := queued("host-alpha")
	update(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, tombstoned)
	abandoned := queued("host-alpha")
	update(`UPDATE job_attempts SET abandoned_at = 1 WHERE job_id = ?`, abandoned)
	moved := queued("host-alpha")
	if err := RecordCompletionByID(database, moved, 0, 1); err != nil {
		t.Fatal(err)
	}
	launchID, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CreateAttempt(database, moved, "", &launchID, StatusQueued); err != nil {
		t.Fatal(err)
	}
	jobs, err := ListActiveOnPremJobs(database)
	if err != nil {
		t.Fatal(err)
	}
	want := []struct {
		id     int64
		host   string
		status string
	}{{zeroEnded, "host-alpha", StatusRunning}, {canonical, "host-alpha", StatusQueued},
		{legacy, "host-beta", StatusQueued}, {preflight, "host-gamma", StatusQueued}}
	if len(jobs) != len(want) {
		t.Fatalf("inventory membership = %+v, want %+v", jobs, want)
	}
	for i, expected := range want {
		if jobs[i].ID != expected.id || jobs[i].Host != expected.host || jobs[i].Status != expected.status {
			t.Fatalf("inventory row %d = %+v, want %+v", i, jobs[i], expected)
		}
	}
}
