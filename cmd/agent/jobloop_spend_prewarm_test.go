package main

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/jobspend"
)

func TestSetupPrewarmUncappedAccountingStillOverlaps(t *testing.T) {
	currentDir := t.TempDir()
	nextDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(nextDir, "pixi.toml"), []byte("[project]\nname = 'prewarm'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	capMicros := int64(500_000)
	zero, declaredCap := 0, 100
	base := cloud.AgentJob{ID: 42, RunID: 43, Dir: nextDir, Command: "python work.py"}
	for _, tc := range []struct {
		name        string
		grant       *jobspend.Grant
		maxCents    *int
		wallSeconds int
		want        bool
	}{
		{"no grant", nil, nil, 0, true},
		{"uncapped accounting", &jobspend.Grant{Scope: jobspend.Scope, JobID: 42, AttemptID: 43, HourlyRateMicros: 200_000}, nil, 0, true},
		{"explicit cleared cap and uncapped accounting", &jobspend.Grant{Scope: jobspend.Scope, JobID: 42, AttemptID: 43, HourlyRateMicros: 200_000}, &zero, 0, true},
		{"capped grant", &jobspend.Grant{CapMicros: &capMicros}, nil, 0, false},
		{"stricter prior grant despite cleared cap", &jobspend.Grant{CapMicros: &capMicros}, &zero, 0, false},
		{"job cap without grant", nil, &declaredCap, 0, false},
		{"wall time remains exclusive", &jobspend.Grant{Scope: jobspend.Scope, JobID: 42, AttemptID: 43, HourlyRateMicros: 200_000}, nil, 60, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := base
			job.SpendGrant = tc.grant
			job.MaxSpendCents = tc.maxCents
			job.WallTimeSeconds = tc.wallSeconds
			if got := setupPrewarmEligible(currentDir, job, nextDir); got != tc.want {
				t.Fatalf("setup overlap eligible=%v, want %v", got, tc.want)
			}
		})
	}
	job := base
	job.SpendGrant = &jobspend.Grant{Scope: jobspend.Scope, JobID: 42, AttemptID: 43, HourlyRateMicros: 200_000}
	if setupPrewarmEligible(nextDir, job, nextDir) {
		t.Fatal("uncapped accounting bypassed work-directory isolation")
	}
}
