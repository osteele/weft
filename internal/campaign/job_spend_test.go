package campaign

import (
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"testing"
	"time"
)

func TestJobSpendPolicyDoesNotBecomeInstanceCap(t *testing.T) {
	cap, timeCap := 100, 3600
	job := &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{MaxSpendCents: &cap, MaxTimeSeconds: &timeCap}}
	for _, instanceCap := range []int{0, 50, 1000} {
		opts, err := applyJobRentalPolicy(LaunchOpts{MaxSpendCents: instanceCap}, []*db.Job{job})
		if err != nil || opts.MaxSpendCents != instanceCap || opts.MaxTimeSeconds != timeCap {
			t.Fatalf("cross-scope policy: %+v %v", opts, err)
		}
	}
	spendOnly := &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{MaxSpendCents: &cap}}
	if ok, reason, _ := matchRentalPolicy(spendOnly, &db.Launch{MaxSpendCents: 1000}); !ok {
		t.Fatal("per-job grant cannot reuse independent cap:", reason)
	}
}

func TestJobSpendIndependentInstanceAndAggregateEnforcement(t *testing.T) {
	now := time.Unix(1800000000, 0)
	start := now.Add(-time.Hour).Unix()
	for _, tc := range []struct {
		name              string
		rate, cap         int
		reserved, metered int64
		want              bool
	}{
		{"legacy hard cap", 200, 100, 0, 0, true},
		{"stricter explicit cap with reservation", 200, 100, 3_000_000, 500_000, true},
		{"aggregate reservation", 0, 0, 1_000_000, 1_000_000, true},
		{"unknown is not zero or exhaustion", 0, 100, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			launch := &db.Launch{ID: 1, Status: db.LaunchStatusRunning, LaunchedAt: &start, MaxSpendCents: tc.cap, CostPerHourCents: tc.rate}
			if tc.reserved > 0 {
				launch.RentalBudgetID = 1
			}
			action := NewReconciler().CheckInstance(CheckInstanceParams{CI: launch, Now: now, RentalBudgetReservationMicros: tc.reserved, RentalBudgetMeteredMicros: tc.metered, ProviderInst: &cloud.Instance{Status: cloud.ProviderStatusRunning}, InstancePhase: "running:1", HeartbeatAge: time.Second, JobState: JobState{HasStartedJob: true}})
			if (action.Kind == ActionSpendCapReached) != tc.want {
				t.Fatalf("action=%+v", action)
			}
			if tc.want && (!action.DestroyProvider || action.ResetJobs) {
				t.Fatalf("budget authority lost: %+v", action)
			}
		})
	}
}

func TestJobSpendInstanceManifestScopeAndUnknownRate(t *testing.T) {
	start := time.Unix(1800000000, 0)
	var s cloud.SupervisorSettings
	if err := bindInstanceSpendDeadline(&s, 100, cloud.Offer{CostPerHour: 3.6}, nil, start); err != nil {
		t.Fatal(err)
	}
	if s.InstanceSpendScope != "instance_total" || s.InstanceSpendDeadlineUnixNano != start.Add(1000*time.Second).UnixNano() {
		t.Fatalf("scope=%+v", s)
	}
	if err := bindInstanceSpendDeadline(&s, 100, cloud.Offer{}, nil, start); err == nil {
		t.Fatal("unknown rate authorized")
	}
}

func TestJobSpendDoesNotRequireMatchingInstanceCeiling(t *testing.T) {
	cap := 200
	job := &db.Job{GPUClass: "nvidia", CLIResourceOverrides: &db.CLIResourceOverrides{MaxSpendCents: &cap}}
	for _, instanceCap := range []int{0, 100, 500} {
		capacity := InstanceCapacity{
			Instance:   &db.Launch{GPUClass: "nvidia", ResolvedGPUName: "RTX 3090", GPUMemGB: 24, NumGPUs: 1, MaxSpendCents: instanceCap},
			DiskFreeGB: 100,
		}
		if ok, reason, code := MatchJobToInstanceDiagnosed(job, capacity); !ok {
			t.Fatalf("independent instance ceiling %d blocked job authorization: %s (%s)", instanceCap, reason, code)
		}
	}
}
