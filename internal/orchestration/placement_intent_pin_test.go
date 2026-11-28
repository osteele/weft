package orchestration

import (
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/placementintent"
)

// Admission clears the Host override of a pool-intent job so the initial member
// is not a permanent pin. Overload drain and rental rebalancing must still
// leave such a job alone: only the qualified automatic relocation path may move
// it, and it must never end up less constrained than an explicit --host job.
func TestPoolIntentJobIsPinnedAgainstDrainAndRebalance(t *testing.T) {
	launchID := int64(7)
	tests := []struct {
		name       string
		overrides  *db.CLIResourceOverrides
		wantPinned bool
	}{
		{
			name:       "pool intent with cleared host override",
			overrides:  &db.CLIResourceOverrides{HostPlacementIntent: &placementintent.Intent{Mode: "pool"}},
			wantPinned: true,
		},
		{
			name:       "explicit host override",
			overrides:  &db.CLIResourceOverrides{Host: "cool30"},
			wantPinned: true,
		},
		{
			name:       "no pin and no intent",
			overrides:  &db.CLIResourceOverrides{},
			wantPinned: false,
		},
		{
			name:       "no overrides recorded",
			overrides:  nil,
			wantPinned: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			queued := &db.Job{Host: "cool30", PlacementMeta: &db.PlacementMeta{}, CLIResourceOverrides: tc.overrides}
			if got := jobPinnedToCurrentHost(queued); got != tc.wantPinned {
				t.Fatalf("jobPinnedToCurrentHost = %t, want %t", got, tc.wantPinned)
			}
			rental := &db.Job{ID: 1, LaunchID: &launchID, CLIResourceOverrides: tc.overrides}
			if got := rentalToOnPremCandidate(rental, nil, nil); got != !tc.wantPinned {
				t.Fatalf("rentalToOnPremCandidate = %t, want %t", got, !tc.wantPinned)
			}
		})
	}
}
