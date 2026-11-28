package orchestration

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/r2"
)

func TestJobPinnedToCurrentHost(t *testing.T) {
	tests := []struct {
		name string
		job  *db.Job
		want bool
	}{
		{
			name: "explicit host override pins matching host",
			job: &db.Job{
				Host:                 "cool30",
				PlacementMeta:        &db.PlacementMeta{},
				CLIResourceOverrides: &db.CLIResourceOverrides{Host: "cool30"},
			},
			want: true,
		},
		{
			name: "auto placed job is movable",
			job:  &db.Job{Host: "cool30", PlacementMeta: &db.PlacementMeta{}},
			want: false,
		},
		{
			name: "legacy host assignment is pinned",
			job:  &db.Job{Host: "cool30"},
			want: true,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := jobPinnedToCurrentHost(tc.job); got != tc.want {
				t.Fatalf("jobPinnedToCurrentHost = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestOverloadRunningEvacuationAllowed(t *testing.T) {
	now := time.Unix(10_000, 0)
	pred := 3600.0
	tests := []struct {
		name string
		job  *db.Job
		want bool
	}{
		{
			name: "early auto placed running job",
			job: &db.Job{
				StartTime:     now.Add(-5 * time.Minute).Unix(),
				PlacementMeta: &db.PlacementMeta{PredictedDurationS: &pred},
			},
			want: true,
		},
		{
			name: "too much elapsed time",
			job: &db.Job{
				StartTime:     now.Add(-20 * time.Minute).Unix(),
				PlacementMeta: &db.PlacementMeta{PredictedDurationS: &pred},
			},
			want: false,
		},
		{
			name: "no placement telemetry",
			job:  &db.Job{StartTime: now.Add(-time.Minute).Unix()},
			want: false,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := overloadRunningEvacuationAllowed(tc.job, now); got != tc.want {
				t.Fatalf("overloadRunningEvacuationAllowed = %t, want %t", got, tc.want)
			}
		})
	}
}

func TestOverloadDrainBuildsNeedSizeClientForInventoryPlacement(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)
	origMetrics, origBuilder := autoPilotCollectOverloadMetrics, autoPilotBuildR2Client
	t.Cleanup(func() { autoPilotCollectOverloadMetrics, autoPilotBuildR2Client = origMetrics, origBuilder })
	if err := db.SetInventoryExecutionTargetCordoned(database, "host-gamma", true, "maintenance"); err != nil {
		t.Fatal(err)
	}
	probedEligibleHost := false
	autoPilotCollectOverloadMetrics = func(_ *sql.DB, hosts []string, _ time.Duration) map[string]*placement.HostMetrics {
		out := make(map[string]*placement.HostMetrics, len(hosts))
		for _, host := range hosts {
			if host == "host-gamma" {
				t.Fatal("cordoned host reached overload metrics collector")
			}
			if host == "host-alpha" {
				probedEligibleHost = true
			}
			out[host] = &placement.HostMetrics{CPUPercent: 99}
		}
		return out
	}
	built := 0
	autoPilotBuildR2Client = func(*config.Config) (*r2.Client, error) { built++; return &r2.Client{}, nil }
	if _, err := drainOverloadedInventoryHosts(context.Background(), database, &config.Config{}, nil, nil); err != nil {
		t.Fatalf("drainOverloadedInventoryHosts: %v", err)
	}
	if built != 1 {
		t.Fatalf("need-size R2 client builds = %d, want 1", built)
	}
	if !probedEligibleHost {
		t.Fatal("non-cordoned host was not probed")
	}
}
