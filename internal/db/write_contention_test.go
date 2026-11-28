package db

import (
	"context"
	"database/sql"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// writeAfterSQLiteContention runs write against an independent claimant pool
// while base holds the real SQLite writer. The writer is released only after a
// claimant connection observes SQLITE_BUSY from BEGIN or a write, so success
// depends on production lock recovery. If the write does not finish within the
// bound, the writer is released and the test fails instead of hanging.
func writeAfterSQLiteContention(t *testing.T, base *sql.DB, write func(*sql.DB) error) error {
	t.Helper()
	UseWALWriterForTest(t, base)
	writer, err := base.Begin()
	if err != nil {
		t.Fatalf("hold competing writer: %v", err)
	}
	var busyCount atomic.Int64
	var once sync.Once
	released := make(chan error, 1)
	release := func() { once.Do(func() { released <- writer.Rollback() }) }
	observed := OpenSQLiteBusyObserverForTest(t, base, 1, func() {
		busyCount.Add(1)
		release()
	})
	done := make(chan error, 1)
	go func() { done <- write(observed) }()
	select {
	case err = <-done:
	case <-time.After(10 * time.Second):
		release()
		select {
		case err = <-done:
		case <-time.After(10 * time.Second):
		}
		t.Fatalf("write did not finish while the writer was held: busy observations=%d err=%v", busyCount.Load(), err)
	}
	release()
	if releaseErr := <-released; releaseErr != nil {
		t.Fatalf("release competing writer: %v", releaseErr)
	}
	if busyCount.Load() == 0 {
		t.Fatal("write never received a real SQLITE_BUSY; contention was not exercised")
	}
	return err
}

// TestSetJobMetadataContextWaitsForWriterOnAttemptAndUnplacedJobs pins that the
// contention-tolerant metadata write keeps SetJobMetadata's placement: the
// latest attempt when one exists, the jobs row while the job is unplaced.
func TestSetJobMetadataContextWaitsForWriterOnAttemptAndUnplacedJobs(t *testing.T) {
	for _, tc := range []struct {
		name        string
		withAttempt bool
	}{
		{name: "latest attempt", withAttempt: true},
		{name: "unplaced job", withAttempt: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			var jobID int64 = 4242
			if tc.withAttempt {
				insertTestJob(t, database, jobID, "uv run old.py", "/tmp/sqlite-contention", StatusFailed)
			} else {
				var err error
				jobID, err = RecordQueued(database, "", "/tmp/sqlite-contention", "uv run old.py", "unplaced")
				if err != nil {
					t.Fatal(err)
				}
			}
			var attempts int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
				t.Fatal(err)
			}
			if (attempts > 0) != tc.withAttempt {
				t.Fatalf("fixture has %d attempts, want attempt=%v", attempts, tc.withAttempt)
			}
			want := &JobMetadata{Source: &JobSourceMetadata{Pin: &JobSourcePinMetadata{Hash: "refreshed"}}}
			if err := writeAfterSQLiteContention(t, database, func(contended *sql.DB) error {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				return SetJobMetadataContext(ctx, contended, jobID, want)
			}); err != nil {
				t.Fatalf("store metadata after contention: %v", err)
			}
			var attemptRaw, jobRaw sql.NullString
			if err := database.QueryRow(`
				SELECT
					(SELECT job_metadata FROM job_attempts WHERE job_id = j.id ORDER BY attempt_number DESC LIMIT 1),
					j.job_metadata
				FROM jobs j WHERE j.id = ?`, jobID).Scan(&attemptRaw, &jobRaw); err != nil {
				t.Fatal(err)
			}
			stored, other := attemptRaw, jobRaw
			if !tc.withAttempt {
				stored, other = jobRaw, attemptRaw
			}
			meta := decodeJobMetadata(stored)
			if meta == nil || meta.Source == nil || meta.Source.Pin == nil || meta.Source.Pin.Hash != "refreshed" {
				t.Fatalf("refreshed source not stored on its row: %+v", meta)
			}
			if other.Valid {
				t.Fatalf("metadata also written to the other row: %q", other.String)
			}
		})
	}
}

func TestSetJobMetadataContextReportsUnknownJobWithoutRetry(t *testing.T) {
	database := SetupTestDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := SetJobMetadataContext(ctx, database, 987654, &JobMetadata{Source: &JobSourceMetadata{Hash: "refreshed"}})
	if err == nil || !strings.Contains(err.Error(), "job 987654 not found") || IsDatabaseLocked(err) || ctx.Err() != nil {
		t.Fatalf("unknown job error = %v (ctx err %v), want immediate not-found", err, ctx.Err())
	}
}

func TestCreateCampaignRetriesSQLiteContention(t *testing.T) {
	database := SetupTestDB(t)
	var campaignID int64
	err := writeAfterSQLiteContention(t, database, func(contended *sql.DB) error {
		var err error
		campaignID, err = CreateCampaign(contended, &Campaign{Status: CampaignStatusLaunching})
		return err
	})
	if err != nil {
		t.Fatalf("campaign creation after contention: %v", err)
	}
	var count int
	if err := database.QueryRow("SELECT count(*) FROM campaigns").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 1 {
		t.Fatalf("campaign rows = %d, want exactly one admitted batch", count)
	}
	campaign, err := GetCampaign(database, campaignID)
	if err != nil || campaign == nil || campaign.Status != CampaignStatusLaunching {
		t.Fatalf("returned campaign ID is not the persisted launching batch: campaign=%+v err=%v", campaign, err)
	}
}

func TestSetRequestedStatusRetriesSQLiteContention(t *testing.T) {
	for _, requested := range []string{StatusDraft, StatusCanceled} {
		t.Run(requested, func(t *testing.T) {
			database := SetupTestDB(t)
			jobID, err := RecordQueued(database, "", "/tmp/sqlite-contention", "echo owned-job", "test")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec("UPDATE jobs SET cancel_requested_at = 1 WHERE id = ?", jobID); err != nil {
				t.Fatal(err)
			}
			before := time.Now().Unix()
			if err := writeAfterSQLiteContention(t, database, func(contended *sql.DB) error {
				return SetRequestedStatus(contended, jobID, requested)
			}); err != nil {
				t.Fatalf("request %s after contention: %v", requested, err)
			}
			var status string
			var canceledAt sql.NullInt64
			if err := database.QueryRow("SELECT requested_status, cancel_requested_at FROM jobs WHERE id = ?", jobID).Scan(&status, &canceledAt); err != nil {
				t.Fatal(err)
			}
			if status != requested {
				t.Fatalf("requested status = %q, want %q", status, requested)
			}
			if requested == StatusCanceled {
				if !canceledAt.Valid || canceledAt.Int64 < before || canceledAt.Int64 > time.Now().Unix() {
					t.Fatalf("cancel request has no current cancellation stamp: %+v", canceledAt)
				}
			} else if canceledAt.Valid {
				t.Fatalf("draft retained stale cancellation intent: %+v", canceledAt)
			}
		})
	}
}
