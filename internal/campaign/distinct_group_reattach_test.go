package campaign

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/r2"
)

// stubSyncPhase makes SyncInstanceState observe phase from R2 and nothing
// else, and records live-phase stop signals instead of writing to R2.
func stubSyncPhase(t *testing.T, phase string) *[]int64 {
	t.Helper()
	origPhase, origBootstrap, origHB := syncFetchInstancePhase, syncFetchBootstrapStage, syncFetchHeartbeat
	origProgress, origIntent, origKill := syncFetchJobProgress, syncFetchTermIntent, signalLivePhaseJobKill
	t.Cleanup(func() {
		syncFetchInstancePhase, syncFetchBootstrapStage, syncFetchHeartbeat = origPhase, origBootstrap, origHB
		syncFetchJobProgress, syncFetchTermIntent, signalLivePhaseJobKill = origProgress, origIntent, origKill
	})
	syncFetchInstancePhase = func(context.Context, *r2.Client, int64) string { return phase }
	syncFetchBootstrapStage = func(context.Context, *r2.Client, int64) string { return "" }
	syncFetchHeartbeat = func(context.Context, *r2.Client, int64) (*HeartbeatSample, time.Duration) { return nil, 0 }
	syncFetchJobProgress = func(context.Context, *r2.Client, string, []*db.Job) (int64, int, int) { return 0, -1, 0 }
	syncFetchTermIntent = func(context.Context, *r2.Client, int64) (*instanceintent.Marker, error) { return nil, nil }
	var killed []int64
	signalLivePhaseJobKill = func(jobID, _ int64) { killed = append(killed, jobID) }
	return &killed
}

func syncLaunchForTest(t *testing.T, database *sql.DB, launchID int64) {
	t.Helper()
	ci, err := db.GetLaunch(database, launchID)
	if err != nil || ci == nil {
		t.Fatalf("GetLaunch: %+v %v", ci, err)
	}
	jobs, err := db.GetLaunchJobsIncludingAttempts(database, launchID)
	if err != nil {
		t.Fatal(err)
	}
	SyncInstanceState(context.Background(), database, ci, nil, &r2.Client{}, jobs, ComputeJobState(jobs, nil), SyncInstanceStateOpts{})
}

// An agent's phase can name a job whose open attempt is bound elsewhere (or
// nowhere); sync then re-links that attempt to the reporting launch. For a
// grouped job the re-link must respect the group: while another member holds
// the reporting launch's machine, the job is neither attached there nor
// marked active, and the stale agent attempt is told to stop. Without that
// peer, the same phase re-links and activates the job.
func TestLatePhaseReattachmentRespectsDistinctGroup(t *testing.T) {
	for _, peerHoldsMachine := range []bool{true, false} {
		t.Run(fmt.Sprintf("peer holds machine=%t", peerHoldsMachine), func(t *testing.T) {
			database := setupTestDB(t)
			reporting := runningLaunchOn(t, database, "vastai", "machine-1")
			elsewhere := runningLaunchOn(t, database, "vastai", "machine-2")
			jobA := recordGroupedJob(t, database, testDistinctGroup)
			if err := db.SetJobLaunchID(database, jobA.ID, elsewhere.ID); err != nil {
				t.Fatalf("claim A elsewhere: %v", err)
			}
			var jobB *db.Job
			var launchB *db.Launch
			if peerHoldsMachine {
				launchB = runningLaunchOn(t, database, "vastai", "machine-1")
				jobB = recordGroupedJob(t, database, testDistinctGroup)
				if err := db.SetJobLaunchID(database, jobB.ID, launchB.ID); err != nil {
					t.Fatalf("claim B on the reporting launch's machine: %v", err)
				}
			}

			killed := stubSyncPhase(t, fmt.Sprintf("running:%d", jobA.ID))
			syncLaunchForTest(t, database, reporting.ID)

			a, err := db.GetJobByID(database, jobA.ID)
			if err != nil || a == nil {
				t.Fatalf("GetJobByID A: %+v %v", a, err)
			}
			if peerHoldsMachine {
				if a.LaunchID == nil || *a.LaunchID != elsewhere.ID {
					t.Fatalf("A's attempt moved to launch %v beside group member B; want it left on %d", a.LaunchID, elsewhere.ID)
				}
				if a.Status == db.StatusRunning || a.Status == db.StatusStarting {
					t.Fatalf("late phase marked A %s despite the refused reattachment", a.Status)
				}
				if len(*killed) != 1 || (*killed)[0] != jobA.ID {
					t.Fatalf("stale agent attempt stop signals = %v, want [%d]", *killed, jobA.ID)
				}
				b, err := db.GetJobByID(database, jobB.ID)
				if err != nil || b == nil || b.LaunchID == nil || *b.LaunchID != launchB.ID {
					t.Fatalf("group member B lost its placement: %+v %v", b, err)
				}
				return
			}
			if a.LaunchID == nil || *a.LaunchID != reporting.ID {
				t.Fatalf("phase did not re-link A to the reporting launch %d: %v", reporting.ID, a.LaunchID)
			}
			if a.Status != db.StatusRunning {
				t.Fatalf("A status = %s, want running", a.Status)
			}
			if len(*killed) != 0 {
				t.Fatalf("healthy reattachment signalled stops %v", *killed)
			}
		})
	}
}
