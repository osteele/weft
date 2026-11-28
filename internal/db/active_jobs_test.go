package db

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

func TestListActiveJobsCanonicalHostMembership(t *testing.T) {
	database := setupTestDB(t)
	queued := func(host string) int64 {
		t.Helper()
		id, err := RecordQueued(database, host, "/tmp", "true", "capacity reservation")
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	update := func(query string, id int64) {
		t.Helper()
		if _, err := database.ExecContext(t.Context(), query, id); err != nil {
			t.Fatal(err)
		}
	}

	canonical := queued("host-alpha")
	// A historical host must not retain capacity after the next attempt moves.
	moved, _, _ := completeOneAttempt(t, database)
	if _, err := CreateAttempt(database, moved, "host-beta", nil, StatusQueued); err != nil {
		t.Fatal(err)
	}
	olderOpen := queued("host-alpha")
	olderAttempt, err := GetAuthoritativeAttemptID(database, olderOpen)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CreateAttempt(database, olderOpen, "host-beta", nil, StatusQueued); err != nil {
		t.Fatal(err)
	}
	// An older open attempt cannot reserve its former host after authority moves.
	update(`UPDATE job_attempts SET status = 'queued', start_time = NULL,
		end_time = NULL, exit_code = NULL, abandoned_at = NULL WHERE id = ?`, olderAttempt)
	legacy := queued("host-alpha")
	update(`UPDATE job_attempts SET target_id = NULL WHERE job_id = ?`, legacy)
	abandoned := queued("host-alpha")
	update(`UPDATE job_attempts SET abandoned_at = 1 WHERE job_id = ?`, abandoned)
	tombstoned := queued("host-alpha")
	update(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, tombstoned)
	preflight := queued("host-alpha")
	update(`UPDATE jobs SET requested_status = 'queued' WHERE id = ?`, preflight)
	update(`UPDATE job_attempts SET end_time = 1, failure_reason = 'input staging failed' WHERE job_id = ?`, preflight)
	zeroEnd := queued("host-alpha")
	update(`UPDATE job_attempts SET end_time = 0 WHERE job_id = ?`, zeroEnd)
	orphaned := queued("host-alpha")
	update(`UPDATE job_attempts SET end_time = 1, start_time = 1, cloud_outcome = 'orphaned' WHERE job_id = ?`, orphaned)
	completeOneAttempt(t, database)

	for host, want := range map[string][]int64{
		"host-alpha": {canonical, legacy, preflight, zeroEnd},
		"host-beta":  {moved, olderOpen},
	} {
		jobs, err := ListActiveJobs(t.Context(), database, host)
		if err != nil {
			t.Fatal(err)
		}
		var got []int64
		for _, job := range jobs {
			got = append(got, job.ID)
		}
		slices.Sort(got)
		slices.Sort(want)
		if !slices.Equal(got, want) {
			t.Fatalf("active reservations on %s = %v, want %v", host, got, want)
		}
	}
}

func TestListActiveJobsHonorsCallerDeadline(t *testing.T) {
	database := setupTestDB(t)
	database.SetMaxOpenConns(1)
	blocker, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := ListActiveJobs(ctx, database, "host-alpha")
		done <- err
	}()
	received := false
	defer func() {
		blocker.Close()
		if !received {
			select {
			case <-done:
			case <-time.After(5 * time.Second):
				t.Error("active-job reader did not stop after releasing its connection")
			}
		}
	}()
	select {
	case err := <-done:
		received = true
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("blocked active-job query returned %v, want caller deadline", err)
		}
	case <-time.After(5 * time.Second):
		t.Error("active-job query ignored caller deadline")
	}
}
