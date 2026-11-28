package orchestration

import (
	"slices"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placementintent"
)

// A manual move may relocate a pool-intent job only to a host in its original
// pool. A destination outside the pool is refused and leaves the job where it
// is; a job without an intent moves anywhere as before.
func TestMoveJobsToHostKeepsPoolIntentJobsInsideTheirOriginalPool(t *testing.T) {
	tests := []struct {
		name       string
		withIntent bool
		dest       string
		wantMoved  int
		wantHost   string
		wantWarn   bool
	}{
		{name: "pool job to a candidate host", withIntent: true, dest: "host-beta", wantMoved: 1, wantHost: "host-beta"},
		{name: "pool job to a host outside its pool is refused", withIntent: true, dest: "host-gamma", wantMoved: 0, wantHost: "host-alpha", wantWarn: true},
		{name: "job without an intent moves anywhere", withIntent: false, dest: "host-gamma", wantMoved: 1, wantHost: "host-gamma"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			inventory.UseTestHosts(t)
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "echo move", "move")
			if err != nil {
				t.Fatalf("record job: %v", err)
			}
			if tc.withIntent {
				intent := &placementintent.Intent{Mode: "pool", Candidates: []string{"host-alpha", "host-beta"}}
				if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{HostPlacementIntent: intent}); err != nil {
					t.Fatalf("attach intent: %v", err)
				}
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}

			var warnings []string
			callbacks := JobMoveCallbacks{OnWarning: func(message string) { warnings = append(warnings, message) }}
			moved, err := MoveJobsToHost(database, []*db.Job{job}, tc.dest, callbacks)
			if tc.wantMoved == 0 && err == nil {
				t.Fatal("moving every job failed but no error was returned")
			}
			if tc.wantMoved > 0 && err != nil {
				t.Fatalf("MoveJobsToHost: %v", err)
			}
			if moved != tc.wantMoved {
				t.Fatalf("moved = %d, want %d", moved, tc.wantMoved)
			}
			after, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if after.Host != tc.wantHost {
				t.Fatalf("job host = %q, want %q", after.Host, tc.wantHost)
			}
			warned := slices.ContainsFunc(warnings, func(message string) bool {
				return strings.Contains(message, "original placement pool")
			})
			if warned != tc.wantWarn {
				t.Fatalf("warned about the original pool = %t, want %t (warnings: %v)", warned, tc.wantWarn, warnings)
			}
			if tc.withIntent && (after.CLIResourceOverrides == nil || after.CLIResourceOverrides.HostPlacementIntent == nil) {
				t.Fatal("the move lost the job's immutable pool authority")
			}
		})
	}
}
