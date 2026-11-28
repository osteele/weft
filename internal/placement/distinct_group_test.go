package placement

import (
	"context"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
)

// Inventory eligibility for `--distinct-group`: a host the scorer would give
// an ungrouped job must refuse a grouped one, because an on-prem host has no
// provider machine identity and unknown is not distinct.
func TestSelectHostFromSnapshot_SkipsDistinctGroupJob(t *testing.T) {
	database := db.SetupTestDB(t)
	hosts := []inventory.HostSpec{{
		Name: "host-alpha",
		GPUs: []inventory.GPUSpec{{Name: "RTX 3090", Class: "3090", Memory: "24GB"}},
	}}
	metrics := map[string]*HostMetrics{"host-alpha": {QueueDepth: 0}}

	ungrouped := &db.Job{ID: 1, GPUClass: "nvidia"}
	host, ok := SelectHostFromSnapshot(context.Background(), database, hosts, metrics, ungrouped, nil, nil)
	if !ok || host != "host-alpha" {
		t.Fatalf("ungrouped job: SelectHostFromSnapshot = (%q, %v), want host-alpha — the host must be otherwise eligible for this test to bind on the group", host, ok)
	}

	grouped := &db.Job{
		ID:                   2,
		GPUClass:             "nvidia",
		CLIResourceOverrides: &db.CLIResourceOverrides{DistinctGroup: " exp596/target-a "},
	}
	if host, ok := SelectHostFromSnapshot(context.Background(), database, hosts, metrics, grouped, nil, nil); ok {
		t.Fatalf("grouped job placed on-prem on %q; no inventory host can be shown distinct", host)
	}
}

// Rental targets are judged by their provider-qualified machine identity:
// known identity passes this predicate (occupancy is checked against the
// ledger elsewhere), missing identity fails closed with a distinct-group
// reason, and ungrouped jobs are unaffected.
func TestEvaluateEligibility_DistinctGroupIdentity(t *testing.T) {
	cases := []struct {
		name     string
		group    string
		key      string
		eligible bool
	}{
		{"ungrouped ignores machine identity", "", "", true},
		{"grouped job accepts an identified machine", "exp596/target-a", "vastai/49863", true},
		{"grouped job refuses an unidentified target", "exp596/target-a", "", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			job := &db.Job{ID: 7}
			if tc.group != "" {
				job.CLIResourceOverrides = &db.CLIResourceOverrides{DistinctGroup: tc.group}
			}
			verdict := EvaluateEligibility(ConstraintsFromJob(job), TargetSpec{Name: "target", MachineKey: tc.key})
			if verdict.Eligible != tc.eligible {
				t.Fatalf("Eligible = %v, want %v (reasons: %v)", verdict.Eligible, tc.eligible, verdict.Messages())
			}
			if !tc.eligible && verdict.Reasons[0].Kind != ReasonDistinctGroup {
				t.Errorf("reason kind = %q, want %q", verdict.Reasons[0].Kind, ReasonDistinctGroup)
			}
		})
	}
}
