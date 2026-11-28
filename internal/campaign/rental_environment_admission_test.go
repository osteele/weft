package campaign

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func TestEnvironmentDeadlineBlocksOnlyItsRental(t *testing.T) {
	for _, tc := range []struct {
		reason  string
		blocked bool
	}{
		{db.FailureReasonInfraTorchEnvironmentTimeout, true},
		{db.FailureReasonGPUOOM, false},
		{"exit_124", false},
	} {
		t.Run(tc.reason, func(t *testing.T) {
			database := db.SetupTestDB(t)
			create := func() *db.Launch {
				t.Helper()
				id, err := createReusableTestLaunch(t, database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", MachineID: "same-physical-machine"})
				if err != nil {
					t.Fatal(err)
				}
				launch, err := db.GetLaunch(database, id)
				if err != nil {
					t.Fatal(err)
				}
				return launch
			}
			original := create()
			if _, ok, err := newInstanceCapacityFromDB(t.Context(), database, original, 0); err != nil || !ok {
				t.Fatalf("healthy rental capacity=(%t,%v)", ok, err)
			}
			if ok, reason := instanceAcceptsReuseWithCachedLiveState(database, original, time.Now()); !ok {
				t.Fatalf("healthy rental refused: %s", reason)
			}
			jobID, err := db.RecordQueued(database, "", "/never-executed", "true", "rental setup evidence")
			if err != nil {
				t.Fatal(err)
			}
			attemptID, err := db.CreateAttempt(database, jobID, "", &original.ID, db.StatusFailed)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts SET failure_reason = ? WHERE id = ?`, tc.reason, attemptID); err != nil {
				t.Fatal(err)
			}
			if _, ok, err := newInstanceCapacityFromDB(t.Context(), database, original, 0); err != nil || ok == tc.blocked {
				t.Fatalf("rental capacity after %s=(%t,%v); blocked=%t", tc.reason, ok, err, tc.blocked)
			}
			if ok, reason := instanceAcceptsReuseWithCachedLiveState(database, original, time.Now()); ok == tc.blocked {
				t.Fatalf("final warm-reuse guard after %s=(%t,%q); blocked=%t", tc.reason, ok, reason, tc.blocked)
			}
			fresh := create()
			if _, ok, err := newInstanceCapacityFromDB(t.Context(), database, fresh, 0); err != nil || !ok {
				t.Fatalf("failure contaminated a different rental on the same machine: (%t,%v)", ok, err)
			}
			if ok, reason := instanceAcceptsReuseWithCachedLiveState(database, fresh, time.Now()); !ok {
				t.Fatalf("fresh rental on the same machine refused: %s", reason)
			}
		})
	}
}
