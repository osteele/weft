package explain

import (
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func TestForJobDispatchLookupErrorsRemainUnknown(t *testing.T) {
	for _, stage := range []string{"query", "cause scan", "backoff scan"} {
		t.Run(stage, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "echo work", "")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts SET queued_at = 19000 WHERE job_id = ?`, jobID); err != nil {
				t.Fatal(err)
			}
			for _, event := range []db.LifecycleEvent{
				{JobID: jobID, OccurredAt: 19700, EventKind: db.EventQueueDispatchFailed, Detail: "queue append: permission denied"},
				{JobID: jobID, OccurredAt: 19800, EventKind: db.EventQueueDispatchBackoff, Detail: "dispatch backoff: retrying in 42s"},
			} {
				if err := db.InsertLifecycleEvent(database, &event); err != nil {
					t.Fatal(err)
				}
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			wantProvenance := "dispatch cause history"
			if stage == "query" {
				if err := database.Close(); err != nil {
					t.Fatal(err)
				}
			} else {
				kind := db.EventQueueDispatchFailed
				if stage == "backoff scan" {
					kind = db.EventQueueDispatchBackoff
					wantProvenance = "dispatch backoff history"
				}
				// SQLite permits malformed imported values in this integer column.
				// A scan error is uncertainty, not an absent cause or timer.
				if _, err := database.Exec(`UPDATE lifecycle_events SET occurred_at = 'invalid-clock' WHERE job_id = ? AND event_kind = ?`, jobID, kind); err != nil {
					t.Fatal(err)
				}
			}
			x := ForJob(t.Context(), database, job, time.Unix(20000, 0))
			text := DiagnoseText(x)
			if x.Confidence != "low" || !strings.Contains(x.PrimaryReason, "history is unavailable") || !strings.Contains(text, wantProvenance) {
				t.Fatalf("lookup error was not exposed as unknown: %s", text)
			}
			if x.AutoReplanAllowed || strings.Contains(text, "no dispatch activity recorded") || strings.Contains(text, "retrying in 42s") {
				t.Fatalf("lookup failure asserted absence or a live timer: %s", text)
			}
		})
	}
}
