package campaign

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func TestMatchRentalLifetimeRequiresVerifiedRemainingHorizon(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	launch := func(age time.Duration) *db.Launch {
		anchor := now.Add(-age).Unix()
		return &db.Launch{MaxTimeSeconds: 3600, ProviderRunningAt: &anchor}
	}
	wallJob := func(seconds int) *db.Job {
		return &db.Job{Metadata: &db.JobMetadata{WallTimeSeconds: seconds}}
	}
	tests := []struct {
		name     string
		inst     *db.Launch
		job      *db.Job
		wantOK   bool
		wantCode MismatchCode
	}{
		{"equal remaining horizon admits", launch(30 * time.Minute), wallJob(1800), true, ""},
		{"insufficient remaining horizon refuses", launch(30*time.Minute + time.Second), wallJob(1800), false, MismatchTimeCeilingExceeded},
		{"unknown runtime anchor refuses", &db.Launch{MaxTimeSeconds: 3600}, wallJob(600), false, MismatchTimeCeilingUnverifiable},
		{"missing wall-time horizon refuses despite max-time ceiling", launch(10 * time.Minute), &db.Job{CLIResourceOverrides: &db.CLIResourceOverrides{MaxTimeSeconds: intPointer(7200)}}, false, MismatchTimeCeilingUnverifiable},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ok, _, code := matchRentalLifetime(tt.job, tt.inst, now)
			if ok != tt.wantOK || code != tt.wantCode {
				t.Fatalf("result = (%v, %q), want (%v, %q)", ok, code, tt.wantOK, tt.wantCode)
			}
		})
	}
}

func TestMatchRentalLifetimeRejectsInsufficientWindowDespiteLargerJobCeiling(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	anchor := now.Add(-33 * time.Minute).Unix()
	ceiling := 2 * 3600
	job := &db.Job{
		Metadata:             &db.JobMetadata{WallTimeSeconds: 45 * 60},
		CLIResourceOverrides: &db.CLIResourceOverrides{MaxTimeSeconds: &ceiling},
	}
	inst := &db.Launch{MaxTimeSeconds: 3600, ProviderRunningAt: &anchor}
	ok, _, code := matchRentalLifetime(job, inst, now)
	if ok || code != MismatchTimeCeilingExceeded {
		t.Fatalf("27m remaining cannot cover a 45m declared horizon: (%v, %q)", ok, code)
	}
}

func intPointer(v int) *int { return &v }

func TestInstanceAcceptsReuseRejectsUnknownOrExhaustedBoundedRental(t *testing.T) {
	now := time.Now().Unix()
	for _, inst := range []*db.Launch{
		{Status: db.LaunchStatusRunning, MaxTimeSeconds: 3600},
		{Status: db.LaunchStatusRunning, MaxTimeSeconds: 3600, ProviderRunningAt: int64Pointer(now - 3700)},
	} {
		if ok, _ := instanceAcceptsReuse(inst); ok {
			t.Fatalf("admitted bounded rental without valid remaining lifetime: %+v", inst)
		}
	}
}

func int64Pointer(v int64) *int64 { return &v }
