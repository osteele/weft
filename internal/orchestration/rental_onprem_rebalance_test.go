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

func TestRebalanceQueuedRentalJobsToOnPremMovesFasterQueuedJob(t *testing.T) {
	inventory.UseTestHosts(t)
	withDefaultRebalanceDurations(t)
	database := db.SetupTestDB(t)
	if err := db.SetInventoryExecutionTargetCordoned(database, "host-gamma", true, "maintenance"); err != nil {
		t.Fatal(err)
	}
	srcID := createRebalanceLaunch(t, database, "RTX 3080", 10, 16, 1, "")

	running := createQueuedLaunchJob(t, database, srcID, "rtx3090", t.TempDir())
	if err := db.MarkQueuedJobRunning(database, running); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}
	queued := createQueuedLaunchJob(t, database, srcID, "rtx3090", t.TempDir())

	origLoad := autoPilotLoadRentalOnPremHostNames
	origCollect := autoPilotCollectRentalOnPremMetrics
	t.Cleanup(func() {
		autoPilotLoadRentalOnPremHostNames = origLoad
		autoPilotCollectRentalOnPremMetrics = origCollect
	})
	origR2Builder := autoPilotBuildR2Client
	r2Builds := 0
	autoPilotBuildR2Client = func(*config.Config) (*r2.Client, error) { r2Builds++; return &r2.Client{}, nil }
	t.Cleanup(func() { autoPilotBuildR2Client = origR2Builder })
	autoPilotLoadRentalOnPremHostNames = func() ([]string, error) {
		return []string{"host-alpha", "host-beta", "host-gamma"}, nil
	}
	probedEligibleHost := false
	autoPilotCollectRentalOnPremMetrics = func(_ *sql.DB, hosts []string, _ time.Duration) map[string]*placement.HostMetrics {
		for _, host := range hosts {
			if host == "host-gamma" {
				t.Fatal("cordoned host reached rental rebalance metrics collector")
			}
			if host == "host-alpha" {
				probedEligibleHost = true
			}
		}
		return map[string]*placement.HostMetrics{
			"host-alpha": {CPUPercent: 5, GPUPercent: 5},
			"host-beta":  {CPUPercent: 5, GPUPercent: 5},
		}
	}

	moved, err := rebalanceQueuedRentalJobsToOnPrem(context.Background(), database, &config.Config{}, nil, nil)
	if err != nil {
		t.Fatalf("rebalanceQueuedRentalJobsToOnPrem: %v", err)
	}
	if moved != 1 {
		t.Fatalf("moved = %d, want 1", moved)
	}
	if !probedEligibleHost {
		t.Fatal("non-cordoned host was not probed")
	}
	if r2Builds != 1 {
		t.Fatalf("need-size R2 client builds = %d, want 1", r2Builds)
	}
	job, err := db.GetJobByID(database, queued)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Host != "host-beta" {
		t.Fatalf("job host = %q, want host-beta", job.Host)
	}
	if job.LaunchID != nil {
		t.Fatalf("launch id = %v, want nil", *job.LaunchID)
	}
}

func TestRebalanceQueuedRentalJobsToOnPremDryRunLeavesJobOnRental(t *testing.T) {
	inventory.UseTestHosts(t)
	withDefaultRebalanceDurations(t)
	database := db.SetupTestDB(t)
	srcID := createRebalanceLaunch(t, database, "RTX 3080", 10, 16, 1, "")

	running := createQueuedLaunchJob(t, database, srcID, "rtx3090", t.TempDir())
	if err := db.MarkQueuedJobRunning(database, running); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}
	queued := createQueuedLaunchJob(t, database, srcID, "rtx3090", t.TempDir())

	origLoad := autoPilotLoadRentalOnPremHostNames
	origCollect := autoPilotCollectRentalOnPremMetrics
	t.Cleanup(func() {
		autoPilotLoadRentalOnPremHostNames = origLoad
		autoPilotCollectRentalOnPremMetrics = origCollect
	})
	autoPilotLoadRentalOnPremHostNames = func() ([]string, error) {
		return []string{"host-alpha", "host-beta", "host-gamma"}, nil
	}
	autoPilotCollectRentalOnPremMetrics = func(_ *sql.DB, _ []string, _ time.Duration) map[string]*placement.HostMetrics {
		return map[string]*placement.HostMetrics{
			"host-alpha": {CPUPercent: 5, GPUPercent: 5},
			"host-beta":  {CPUPercent: 5, GPUPercent: 5},
			"host-gamma": {CPUPercent: 5, GPUPercent: 5},
		}
	}

	result, err := RebalanceQueuedRentalJobsToOnPrem(context.Background(), database, &config.Config{}, QueueRebalanceOptions{})
	if err != nil {
		t.Fatalf("RebalanceQueuedRentalJobsToOnPrem: %v", err)
	}
	if len(result.Moves) != 1 {
		t.Fatalf("moves = %d, want 1", len(result.Moves))
	}
	move := result.Moves[0]
	if move.JobID != queued {
		t.Fatalf("move job = %d, want %d", move.JobID, queued)
	}
	if move.FromInstanceID != srcID {
		t.Fatalf("from instance = %d, want %d", move.FromInstanceID, srcID)
	}
	if move.ToHost != "host-beta" {
		t.Fatalf("to host = %q, want host-beta", move.ToHost)
	}
	job, err := db.GetJobByID(database, queued)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Host != "" {
		t.Fatalf("job host = %q, want empty", job.Host)
	}
	if job.LaunchID == nil || *job.LaunchID != srcID {
		t.Fatalf("launch id = %v, want %d", job.LaunchID, srcID)
	}
}

func TestRebalanceQueuedRentalJobsToOnPremSkipsRentalTaggedJob(t *testing.T) {
	inventory.UseTestHosts(t)
	withDefaultRebalanceDurations(t)
	database := db.SetupTestDB(t)
	srcID := createRebalanceLaunch(t, database, "RTX 3080", 10, 16, 1, "")

	running := createQueuedLaunchJob(t, database, srcID, "rtx3090", t.TempDir())
	if err := db.MarkQueuedJobRunning(database, running); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}
	queued := createQueuedLaunchJob(t, database, srcID, "rtx3090", t.TempDir())
	if err := db.SetJobTags(database, queued, []string{db.TagRental}); err != nil {
		t.Fatalf("SetJobTags: %v", err)
	}

	origLoad := autoPilotLoadRentalOnPremHostNames
	origCollect := autoPilotCollectRentalOnPremMetrics
	t.Cleanup(func() {
		autoPilotLoadRentalOnPremHostNames = origLoad
		autoPilotCollectRentalOnPremMetrics = origCollect
	})
	autoPilotLoadRentalOnPremHostNames = func() ([]string, error) {
		return []string{"host-alpha", "host-beta", "host-gamma"}, nil
	}
	autoPilotCollectRentalOnPremMetrics = func(_ *sql.DB, _ []string, _ time.Duration) map[string]*placement.HostMetrics {
		return map[string]*placement.HostMetrics{
			"host-beta": {CPUPercent: 5, GPUPercent: 5},
		}
	}

	moved, err := rebalanceQueuedRentalJobsToOnPrem(context.Background(), database, &config.Config{}, nil, nil)
	if err != nil {
		t.Fatalf("rebalanceQueuedRentalJobsToOnPrem: %v", err)
	}
	if moved != 0 {
		t.Fatalf("moved = %d, want 0", moved)
	}
	job, err := db.GetJobByID(database, queued)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LaunchID == nil || *job.LaunchID != srcID {
		t.Fatalf("launch id = %v, want %d", job.LaunchID, srcID)
	}
}
