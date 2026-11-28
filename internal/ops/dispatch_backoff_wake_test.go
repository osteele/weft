package ops

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// The wake snapshot's backoff count and the dispatch gate apply one schedule
// to one run, so they agree on who is backing off. Unlike the gate, the count
// must not read an unavailable history as "not backing off": that would make
// the snapshot report a number the database never showed.
func TestCountQueuedDispatchBackoffAgreesWithGateAndRefusesUnknownHistory(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "host-alpha", t.TempDir(), "python train.py", "queued", "A100")
	if err != nil {
		t.Fatal(err)
	}
	base := time.Unix(1_000_000, 0)
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, base.Unix(), jobID); err != nil {
		t.Fatal(err)
	}
	lastAttempt := base.Add(5*time.Minute + 50*time.Second)
	for _, at := range []time.Time{base, lastAttempt} {
		if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
			OccurredAt: at.Unix(),
			EventKind:  db.EventQueueDispatchFailed,
			JobID:      jobID,
			Detail:     "artifact needs staging failed: boom",
		}); err != nil {
			t.Fatal(err)
		}
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	subjects := []db.DispatchRunSubject{{JobID: jobID, Floor: db.DispatchRunFloor(job)}}

	for _, now := range []time.Time{base.Add(6 * time.Minute), lastAttempt.Add(2 * DispatchBackoffCap)} {
		_, gate := dispatchBackoffRemaining(database, job, now)
		n, err := CountQueuedDispatchBackoff(t.Context(), database, subjects, now)
		if err != nil {
			t.Fatalf("count at %v: %v", now, err)
		}
		if (n == 1) != gate {
			t.Fatalf("at %v: wake count = %d, dispatch gate backing off = %v", now, n, gate)
		}
	}
	if n, err := CountQueuedDispatchBackoff(t.Context(), database, subjects, base.Add(6*time.Minute)); err != nil || n != 1 {
		t.Fatalf("inside the window: count = (%d, %v), want (1, nil)", n, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if n, err := CountQueuedDispatchBackoff(ctx, database, subjects, base.Add(6*time.Minute)); !errors.Is(err, context.Canceled) || n != 0 {
		t.Fatalf("canceled count = (%d, %v), want (0, context.Canceled)", n, err)
	}

	// The fixture is a throwaway database; removing the history table is
	// the most direct way to make every history read fail.
	if _, err := database.Exec(`DROP TABLE lifecycle_events`); err != nil {
		t.Fatal(err)
	}
	if n, err := CountQueuedDispatchBackoff(t.Context(), database, subjects, base.Add(6*time.Minute)); err == nil {
		t.Fatalf("count over unreadable history = (%d, nil), want an error", n)
	}
}
