package ops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/placementintent"
	"github.com/osteele/weft/internal/r2"
)

// recordPoolIntentDispatchJob queues a job on host whose Host override is
// cleared and whose immutable pool authority is attached, as admission leaves it.
func recordPoolIntentDispatchJob(t *testing.T, database *sql.DB, host string) *db.Job {
	t.Helper()
	jobID := recordDispatchQueuedJob(t, database, host, dispatchProjectDir(t), "echo hello", "pool intent job")
	overrides := &db.CLIResourceOverrides{HostPlacementIntent: &placementintent.Intent{Mode: "pool"}}
	if err := db.SetJobCLIResourceOverrides(database, jobID, overrides); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

// A pool-intent job has no Host override, yet while its host is cordoned it
// must wait there like an explicitly pinned job: dispatching it to a cordoned
// host would admit new work the cordon exists to stop.
func TestAppendJobToQueue_HoldsPoolIntentJobWhileCordoned(t *testing.T) {
	database := db.SetupTestDB(t)
	job := recordPoolIntentDispatchJob(t, database, "test-host")
	if err := db.SetInventoryExecutionTargetCordoned(database, "test-host", true, "planned reboot"); err != nil {
		t.Fatal(err)
	}
	err := appendJobToQueueWithSourceManifest(database, job, time.Second, "", "", nil, nil, func() (*r2.Client, error) {
		return nil, fmt.Errorf("unexpected R2 access")
	})
	if !errors.Is(err, ErrPinnedHostDispatchHeld) {
		t.Fatalf("append error = %v, want pinned dispatch hold", err)
	}
}

func TestHoldPinnedDispatchJobs_PoolIntentFollowsTheCordon(t *testing.T) {
	tests := []struct {
		name      string
		cordoned  bool
		wantReady int
	}{
		{name: "cordoned host holds the pool-intent job", cordoned: true, wantReady: 0},
		{name: "uncordoned host dispatches it", cordoned: false, wantReady: 1},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			job := recordPoolIntentDispatchJob(t, database, "test-host")
			ready := holdPinnedDispatchJobsWithLookup(
				context.Background(), database, "test-host", []*db.Job{job}, slog.Default(),
				func(context.Context, *sql.DB, string) (bool, string, error) {
					return tc.cordoned, "planned reboot", nil
				},
			)
			if len(ready) != tc.wantReady {
				t.Fatalf("dispatch candidates = %d, want %d", len(ready), tc.wantReady)
			}
		})
	}
}
