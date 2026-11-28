package orchestration

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placementintent"
)

// Auto-replan returns a stuck job to the unplaced pool. An explicit --host job
// is placed straight back onto its host because its Host override survives; a
// pool-intent job has none (admission clears it), so ordinary placement would
// send it to any host without qualification. It must stay queued, and when it
// was left because of a sustained dispatch block its placement reason must say
// so; a job that was not blocked must not be told it was.
func TestAutoReplanLeavesPoolIntentJobsQueuedAndExplainsWhy(t *testing.T) {
	tests := []struct {
		name          string
		withIntent    bool
		blocked       bool
		wantReplanned int
		wantHeld      bool
	}{
		{name: "blocked pool intent job stays queued and is explained", withIntent: true, blocked: true, wantReplanned: 0, wantHeld: true},
		{name: "unblocked pool intent job gets no held reason", withIntent: true, blocked: false, wantReplanned: 0, wantHeld: false},
		{name: "blocked job without an intent is replanned", withIntent: false, blocked: true, wantReplanned: 1, wantHeld: false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueuedWithGPU(database, "cool30", t.TempDir(), "python train.py", "blocked job", "A100")
			if err != nil {
				t.Fatalf("RecordQueuedWithGPU: %v", err)
			}
			if tc.withIntent {
				overrides := &db.CLIResourceOverrides{HostPlacementIntent: &placementintent.Intent{Mode: "pool"}}
				if err := db.SetJobCLIResourceOverrides(database, jobID, overrides); err != nil {
					t.Fatalf("SetJobCLIResourceOverrides: %v", err)
				}
			}
			now := time.Now()
			if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, now.Add(-time.Hour).Unix(), jobID); err != nil {
				t.Fatalf("set queued_at: %v", err)
			}
			if tc.blocked {
				for _, at := range []time.Time{now.Add(-20 * time.Minute), now.Add(-12 * time.Minute)} {
					if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
						OccurredAt: at.Unix(),
						EventKind:  db.EventQueueDispatchDeferred,
						JobID:      jobID,
						Detail:     "source sync deferred (host unreachable): ssh timeout",
					}); err != nil {
						t.Fatalf("InsertLifecycleEvent: %v", err)
					}
				}
			}

			originalUnplace := autoReplanUnplaceQueuedJob
			t.Cleanup(func() { autoReplanUnplaceQueuedJob = originalUnplace })
			autoReplanUnplaceQueuedJob = func(database *sql.DB, job *db.Job, _ ops.ExecuteOptions) (ops.Result, error) {
				if err := db.MoveQueuedJobToUnplaced(database, job.ID); err != nil {
					return ops.Result{}, err
				}
				return ops.Result{Success: true, JobID: job.ID}, nil
			}

			// Two passes: a condition observed again must not add a second line.
			total := 0
			for range 2 {
				count, err := autoReplanStuckInventoryJobs(t.Context(), database, nil, nil)
				if err != nil {
					t.Fatalf("autoReplanStuckInventoryJobs: %v", err)
				}
				total += count
			}
			if total != tc.wantReplanned {
				t.Fatalf("replanned = %d, want %d", total, tc.wantReplanned)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID: %v", err)
			}
			wantUnplaced := tc.wantReplanned == 1
			if unplaced := job.TargetKind() == db.JobTargetUnplaced; unplaced != wantUnplaced {
				t.Fatalf("job unplaced = %t, want %t", unplaced, wantUnplaced)
			}
			held := 0
			for _, reason := range job.PlacementReasons {
				if strings.Contains(reason, "a pool-intent job is moved only by the qualified automatic relocation") {
					held++
				}
			}
			wantHeld := 0
			if tc.wantHeld {
				wantHeld = 1
			}
			if held != wantHeld {
				t.Fatalf("held reasons = %d, want %d (reasons: %v)", held, wantHeld, job.PlacementReasons)
			}
		})
	}
}
