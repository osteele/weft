package cmd

import (
	"testing"
	"time"
)

// The daemon's host-sync budgets are idle-machine defaults scaled by load
// (idle × clamp(load₁ ÷ CPUs, 1, 6)); an unreadable load (0) keeps the idle
// budget.
func TestDaemonPrePassBudgetsScaleWithLoad(t *testing.T) {
	cases := []struct {
		name    string
		perCPU  float64
		wantSSH time.Duration
		wantTot time.Duration
	}{
		{"unknown load", 0, FastSyncTimeout, FastSyncHostTimeout},
		{"idle", 0.4, FastSyncTimeout, FastSyncHostTimeout},
		{"one per CPU", 1, FastSyncTimeout, FastSyncHostTimeout},
		{"oversubscribed", 3, 3 * FastSyncTimeout, 3 * FastSyncHostTimeout},
		{"capped", 58.5, 6 * FastSyncTimeout, 6 * FastSyncHostTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := daemonPrePassSSHTimeoutFor(tc.perCPU); got != tc.wantSSH {
				t.Errorf("ssh timeout at %.1f/CPU = %s, want %s", tc.perCPU, got, tc.wantSSH)
			}
			if got := daemonPrePassHostTimeoutFor(tc.perCPU); got != tc.wantTot {
				t.Errorf("host timeout at %.1f/CPU = %s, want %s", tc.perCPU, got, tc.wantTot)
			}
		})
	}
}
