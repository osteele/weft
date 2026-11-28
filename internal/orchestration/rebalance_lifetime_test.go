package orchestration

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// RentalLifetimeEndUnix is the controller's declared lifetime anchor shared
// with `weft instance inspect`; the remaining-rental math in rebalance and
// the inspection contract must agree on it.
func TestRentalLifetimeEndUnixAnchorsDeclaredBudget(t *testing.T) {
	providerRunningAt := int64(1_000)
	launchedAt := int64(2_000)

	tests := []struct {
		name      string
		launch    *db.Launch
		wantEnd   int64
		wantKnown bool
	}{
		{
			name:      "measures from provider running when recorded",
			launch:    &db.Launch{MaxTimeSeconds: 600, ProviderRunningAt: &providerRunningAt, LaunchedAt: &launchedAt},
			wantEnd:   1_600,
			wantKnown: true,
		},
		{
			name:      "falls back to launch time",
			launch:    &db.Launch{MaxTimeSeconds: 600, LaunchedAt: &launchedAt},
			wantEnd:   2_600,
			wantKnown: true,
		},
		{
			name:      "no declared bound stays unknown",
			launch:    &db.Launch{ProviderRunningAt: &providerRunningAt},
			wantKnown: false,
		},
		{
			name:      "zero declared bound stays unknown",
			launch:    &db.Launch{MaxTimeSeconds: 0, LaunchedAt: &launchedAt},
			wantKnown: false,
		},
		{
			name:      "no usable anchor stays unknown",
			launch:    &db.Launch{MaxTimeSeconds: 600},
			wantKnown: false,
		},
		{
			name:      "nil launch stays unknown",
			launch:    nil,
			wantKnown: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			end, ok := RentalLifetimeEndUnix(tc.launch)
			if ok != tc.wantKnown {
				t.Fatalf("known = %v, want %v", ok, tc.wantKnown)
			}
			if ok && end != tc.wantEnd {
				t.Fatalf("end = %d, want %d", end, tc.wantEnd)
			}
		})
	}
}

// The exported anchor must keep the rebalance behavior it replaced: an
// unknown or passed bound yields zero remaining seconds.
func TestRemainingRentalSecondsKeepsRebalanceBehavior(t *testing.T) {
	now := time.Now().Unix()
	future := now - 100 // 100s into a 600s budget
	past := now - 700
	// A second may tick between the fixture and the call; allow ±1s.
	if got := remainingRentalSeconds(&db.Launch{MaxTimeSeconds: 600, ProviderRunningAt: &future}); got < 499 || got > 500 {
		t.Fatalf("remaining = %d, want 500 (±1s clock drift)", got)
	}
	if got := remainingRentalSeconds(&db.Launch{MaxTimeSeconds: 600, ProviderRunningAt: &past}); got != 0 {
		t.Fatalf("remaining after the bound = %d, want 0", got)
	}
	if got := remainingRentalSeconds(&db.Launch{}); got != 0 {
		t.Fatalf("remaining without a bound = %d, want 0", got)
	}
}
