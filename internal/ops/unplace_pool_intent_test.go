package ops

import (
	"errors"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/placementintent"
)

// A pool-intent job has no host pin, so unplacing it would let ordinary
// placement send it to any host without qualification. Unplace refuses it,
// except for a move whose destination was already checked against the pool.
func TestUnplaceQueuedJobRefusesPoolIntentJobsUnlessMovingWithinThePool(t *testing.T) {
	tests := []struct {
		name         string
		withIntent   bool
		withinPool   bool
		wantRefused  bool
		wantUnplaced bool
	}{
		{name: "pool intent job is refused", withIntent: true, withinPool: false, wantRefused: true, wantUnplaced: false},
		{name: "pool intent job moving within its pool is unplaced", withIntent: true, withinPool: true, wantRefused: false, wantUnplaced: true},
		{name: "job without an intent is unplaced", withIntent: false, withinPool: false, wantRefused: false, wantUnplaced: true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			const host = "wedge-host"
			jobID, err := db.RecordQueued(database, host, "/tmp", "echo hi", "queued job")
			if err != nil {
				t.Fatalf("record job: %v", err)
			}
			if tc.withIntent {
				overrides := &db.CLIResourceOverrides{HostPlacementIntent: &placementintent.Intent{Mode: "pool"}}
				if err := db.SetJobCLIResourceOverrides(database, jobID, overrides); err != nil {
					t.Fatalf("attach intent: %v", err)
				}
			}
			mockSSHFunc(t, func(_, _ string) (string, string, int) { return "", "", 0 })
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}

			opts := OptionsForMode(TimeoutFast)
			opts.UnplaceReason = "test re-place"
			opts.UnplaceWithinPoolIntent = tc.withinPool
			_, err = UnplaceQueuedJob(database, job, opts)

			if refused := errors.Is(err, ErrPoolIntentJobBindsPlacement); refused != tc.wantRefused {
				t.Fatalf("refused = %t (error: %v), want %t", refused, err, tc.wantRefused)
			}
			if !tc.wantRefused && err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			after, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if unplaced := !after.HasInventoryHost(); unplaced != tc.wantUnplaced {
				t.Fatalf("job unplaced = %t (host %q), want %t", unplaced, after.Host, tc.wantUnplaced)
			}
			if tc.wantRefused && after.Host != host {
				t.Fatalf("refused unplace still changed the host to %q", after.Host)
			}
		})
	}
}
