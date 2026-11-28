package ops

import (
	"database/sql"
	"reflect"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
)

func TestDraftJobTerminalPreservesPhysicalHistory(t *testing.T) {
	for _, tc := range []struct {
		status string
		exit   int
	}{
		{db.StatusFailed, 124},
		{db.StatusCompleted, 0},
		{db.StatusCanceled, 143},
		{db.StatusKilled, 137},
	} {
		t.Run(tc.status, func(t *testing.T) {
			inventory.UseTestHosts(t)
			database := db.SetupTestDB(t)
			jobID, err := db.RecordJobStarting(database, "host-alpha", t.TempDir(), "true", "finished physical attempt")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts
				SET status = ?, queued_at = 90, start_time = 100, end_time = 200, exit_code = ?, failure_reason = 'recorded outcome'
				WHERE job_id = ?`, tc.status, tc.exit, jobID); err != nil {
				t.Fatal(err)
			}
			var requested sql.NullString
			var stopAt sql.NullInt64
			if tc.status == db.StatusCanceled || tc.status == db.StatusKilled {
				requested = sql.NullString{String: tc.status, Valid: true}
				stopAt = sql.NullInt64{Int64: 150, Valid: true}
			}
			if _, err := database.Exec(`UPDATE jobs SET requested_status = ?, cancel_requested_at = ? WHERE id = ?`, requested, stopAt, jobID); err != nil {
				t.Fatal(err)
			}
			before, err := db.ListAttempts(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}

			if _, err := DraftJob(database, job, DefaultOptions()); err != nil {
				t.Fatalf("draft decisively ended job: %v", err)
			}
			job, err = db.GetJobByID(database, jobID)
			if err != nil || job.EffectiveStatus() != db.StatusDraft {
				t.Fatalf("logical job = %+v, error = %v; want draft", job, err)
			}
			after, err := db.ListAttempts(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(after, before) {
				t.Fatalf("draft rewrote physical history:\nbefore: %+v\nafter: %+v", before, after)
			}
			var cancelAt sql.NullInt64
			if err := database.QueryRow(`SELECT cancel_requested_at FROM jobs WHERE id = ?`, jobID).Scan(&cancelAt); err != nil {
				t.Fatal(err)
			}
			if cancelAt != stopAt {
				t.Fatalf("draft changed historical stop attribution: %v", cancelAt)
			}
			if assigned, err := db.AssignJobHost(database, jobID, "host-beta"); err != nil || assigned {
				t.Fatalf("draft job acquired a new host: assigned=%v error=%v", assigned, err)
			}

			if _, err := RequestStatus(database, job, db.StatusQueued, TimeoutNormal); err == nil {
				t.Fatal("queue toggle revived a closed physical attempt instead of requiring explicit retry")
			}
			after, err = db.ListAttempts(database, jobID)
			if err != nil || !reflect.DeepEqual(after, before) {
				t.Fatalf("refused queue toggle changed physical history: attempts=%+v error=%v", after, err)
			}
			job, err = db.GetJobByID(database, jobID)
			if err != nil || job.EffectiveStatus() != db.StatusDraft {
				t.Fatalf("refused queue toggle lost draft intent: job=%+v error=%v", job, err)
			}

			if err := db.RequeueByID(database, jobID); err != nil {
				t.Fatalf("explicit later retry: %v", err)
			}
			job, err = db.GetJobByID(database, jobID)
			if err != nil || job.EffectiveStatus() != db.StatusQueued {
				t.Fatalf("explicit retry job = %+v, error = %v; want queued", job, err)
			}
			retried, err := db.ListAttempts(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if len(retried) != 2 || retried[0].ID == before[0].ID || retried[0].AttemptNumber != before[0].AttemptNumber+1 || retried[0].Status != db.StatusQueued {
				t.Fatalf("explicit retry did not create a fresh queued physical attempt: %+v", retried)
			}
			if !reflect.DeepEqual(retried[1], before[0]) {
				t.Fatalf("explicit retry rewrote the closed physical outcome: before=%+v after=%+v", before[0], retried[1])
			}
		})
	}
}
