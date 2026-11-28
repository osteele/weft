package campaign

import (
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/placement"
)

func TestFilterOffersByHostRAM(t *testing.T) {
	offers := []cloud.Offer{
		{GPUName: "below", RAMGB: 16},  // below floor -> dropped
		{GPUName: "ok", RAMGB: 64},     // meets floor -> kept
		{GPUName: "unknown", RAMGB: 0}, // unknown host RAM (e.g. RunPod) -> kept
	}
	filtered, removed := filterOffersByHostRAM(offers, InstanceGroup{CPUMemGB: 32})
	if removed != 1 {
		t.Errorf("removed = %d, want 1", removed)
	}
	if len(filtered) != 2 {
		t.Fatalf("filtered len = %d, want 2", len(filtered))
	}
	for _, o := range filtered {
		if o.GPUName == "below" {
			t.Errorf("offer below the floor should have been dropped")
		}
	}

	if _, removed := filterOffersByHostRAM(offers, InstanceGroup{}); removed != 0 {
		t.Errorf("no floor: removed = %d, want 0", removed)
	}
}

func TestOfferConstraintsForGroup_HostRAM(t *testing.T) {
	c := offerConstraintsForGroup(InstanceGroup{CPUMemGB: 48}, 0)
	if c.MinHostRAMGB != 48 {
		t.Errorf("MinHostRAMGB = %d, want 48", c.MinHostRAMGB)
	}
}

func TestHostCapacityFloorAcrossPlacementSearchAndReuse(t *testing.T) {
	hostMem, cpuMem := 32, 32
	for _, tc := range []struct {
		name     string
		workload *int
		ramGB    int
		want     bool
	}{
		{name: "capacity exact", ramGB: 32, want: true},
		{name: "capacity insufficient", ramGB: 31, want: false},
		{name: "capacity unknown", ramGB: 0, want: true},
		{name: "workload needs headroom", workload: &cpuMem, ramGB: 32, want: false},
		{name: "workload fits with headroom", workload: &cpuMem, ramGB: 34, want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{
				HostMemGB: &hostMem, CPUMemGB: tc.workload,
			}}
			constraints := placement.ConstraintsFromJob(job)
			eligible := placement.EvaluateEligibility(constraints, placement.TargetSpec{CPUMemGB: tc.ramGB}).Eligible
			if eligible != tc.want {
				t.Fatalf("inventory eligibility = %v, want %v", eligible, tc.want)
			}
			group := InstanceGroup{CPUMemGB: job.RequestedCPUMemGB()}
			offers, _ := filterOffersByHostRAM([]cloud.Offer{{RAMGB: tc.ramGB}}, group)
			if accepted := len(offers) == 1; accepted != tc.want {
				t.Fatalf("offer accepted = %v, want %v", accepted, tc.want)
			}
			reusable, reason := MatchJobToInstance(job, InstanceCapacity{
				Instance:   &db.Launch{GPUClass: "nvidia", GPUMemGB: 80, RAMGB: tc.ramGB},
				DiskFreeGB: 100,
			})
			if reusable != tc.want {
				t.Fatalf("instance reusable = %v, want %v: %s", reusable, tc.want, reason)
			}
		})
	}
}
