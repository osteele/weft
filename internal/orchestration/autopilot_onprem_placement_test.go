package orchestration

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placement"
)

// stubOnPremHostMetrics replaces the on-prem pass's bounded metrics
// collection with fixture metrics for the named hosts, so the real scorer
// runs hermetically (hosts without metrics read as unreachable, exactly as a
// failed or timed-out probe does).
func stubOnPremHostMetrics(t *testing.T, hosts ...string) {
	t.Helper()
	origCollect := autoPilotCollectOnPremMetrics
	t.Cleanup(func() { autoPilotCollectOnPremMetrics = origCollect })
	autoPilotCollectOnPremMetrics = func(_ *sql.DB, _ []string, _ time.Duration) map[string]*placement.HostMetrics {
		metrics := make(map[string]*placement.HostMetrics, len(hosts))
		for _, host := range hosts {
			metrics[host] = &placement.HostMetrics{CPUPercent: 1, RAMPercent: 5}
		}
		return metrics
	}
}

func TestPlaceOnPremBeforeRentalSkipsCordonedHostMetrics(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)
	if err := db.SetInventoryExecutionTargetCordoned(database, "host-gamma", true, "maintenance"); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "placement test", "cpu")
	if err != nil {
		t.Fatal(err)
	}
	probedEligibleHost := false
	original := autoPilotCollectOnPremMetrics
	t.Cleanup(func() { autoPilotCollectOnPremMetrics = original })
	autoPilotCollectOnPremMetrics = func(_ *sql.DB, hosts []string, _ time.Duration) map[string]*placement.HostMetrics {
		metrics := make(map[string]*placement.HostMetrics)
		for _, host := range hosts {
			if host == "host-gamma" {
				t.Fatal("cordoned host reached autopilot placement metrics collector")
			}
			if host == "host-alpha" {
				probedEligibleHost = true
			}
			metrics[host] = &placement.HostMetrics{CPUPercent: 1, RAMPercent: 5}
		}
		return metrics
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	placeOnPremBeforeRental(context.Background(), database, nil, nil, []*db.Job{job})
	if !probedEligibleHost {
		t.Fatal("non-cordoned host was not probed")
	}
}

// TestRunGroupedAutoPilotPass_PlacesOrdinaryPlatformJobOnInventoryBeforeRental
// is the loop-level regression for the documented placement order
// (docs/guides/placement.md: inventory hosts, then existing rentals, then new
// rentals). An ordinary untagged hostless CPU job pinned to darwin/arm64 used
// to reach the rental planner without ever considering inventory hosts, so it
// sat unplaced forever: every Linux rental offer is rejected on platform and
// no on-prem assignment happened outside the interactive hostsync worker.
// The pass must assign the eligible inventory host itself and must not submit
// the placed job to rental planning — no TUI worker and no placement tag
// involved.
func TestRunGroupedAutoPilotPass_PlacesOrdinaryPlatformJobOnInventoryBeforeRental(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "ordinary cpu job", "cpu")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{Platform: "darwin/arm64"}); err != nil {
		t.Fatalf("SetJobCLIResourceOverrides: %v", err)
	}

	// All test hosts report metrics, as a live probe cycle would. The Linux
	// hosts have more capacity, so only the platform constraint can route
	// the job to the Darwin host.
	stubOnPremHostMetrics(t, "host-alpha", "host-beta", "host-gamma")

	originalBuildPlan := autoPilotBuildPlan
	originalRelaunch := autoPilotRelaunch
	t.Cleanup(func() {
		autoPilotBuildPlan = originalBuildPlan
		autoPilotRelaunch = originalRelaunch
	})
	var plannerSaw []int64
	autoPilotBuildPlan = func(_ context.Context, _ *sql.DB, _ *config.Config, unplaced []*db.Job, _ []campaign.InstanceCapacity) (campaign.AutoPlacementPlan, error) {
		for _, j := range unplaced {
			plannerSaw = append(plannerSaw, j.ID)
		}
		return campaign.AutoPlacementPlan{BlockedReasons: map[int64]string{}}, nil
	}
	autoPilotRelaunch = func(_ context.Context, _ *sql.DB, _ *config.Config, _ int, _ map[int64]float64, _ []int64, _ string, _ bool, _ bool, _ campaign.NeedsSource) (*campaign.RelaunchResult, error) {
		t.Error("relaunch must not run for a job the on-prem pass already placed")
		return &campaign.RelaunchResult{}, nil
	}

	result, err := runGroupedAutoPilotPassForTest(t, context.Background(), database, nil, withRealOnPremPlacement)
	if err != nil {
		t.Fatalf("RunGroupedAutoPilotPass: %v", err)
	}
	if result.Placed != 1 {
		t.Fatalf("Placed = %d, want 1", result.Placed)
	}
	if len(plannerSaw) != 0 {
		t.Fatalf("rental planner saw %v; a job placed on inventory must not be submitted to rental planning", plannerSaw)
	}
	if reason, blocked := result.BlockedReasons[jobID]; blocked {
		t.Fatalf("placed job carries blocked reason %q, want none", reason)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Host != "host-gamma" {
		t.Fatalf("job host = %q, want host-gamma (the eligible darwin/arm64 inventory host)", job.Host)
	}
	for _, r := range job.PlacementReasons {
		if r == inventoryAwaitingReason {
			t.Fatalf("placed ordinary job should not carry %q: %v", inventoryAwaitingReason, job.PlacementReasons)
		}
	}
}

// Guards autopilot's best-effort schedule loading: an invalid cordon_schedule
// in one host YAML must not abort the pass before rental planning runs.
func TestRunGroupedAutoPilotPassWithInvalidCordonScheduleStillPlans(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "planning despite bad inventory", "A100")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "broken.yaml"), []byte("name: broken\ncordon_schedule:\n  timezone: UTC\n  windows:\n    - days: [wed]\n      start: '9:00'\n      end: '10:00'\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := inventory.LoadHostsFromDir(dir); err == nil {
		t.Fatal("fixture host YAML must be rejected by inventory loading")
	}
	cleanupDir := inventory.SetHostsDir(dir)
	t.Cleanup(cleanupDir)
	originalBuildPlan := autoPilotBuildPlan
	t.Cleanup(func() { autoPilotBuildPlan = originalBuildPlan })
	var plannerSaw []int64
	autoPilotBuildPlan = func(_ context.Context, _ *sql.DB, _ *config.Config, unplaced []*db.Job, _ []campaign.InstanceCapacity) (campaign.AutoPlacementPlan, error) {
		for _, j := range unplaced {
			plannerSaw = append(plannerSaw, j.ID)
		}
		// Block the job so the pass returns without a provider relaunch.
		return campaign.AutoPlacementPlan{BlockedReasons: map[int64]string{jobID: "planner: capacity unavailable"}}, nil
	}
	if _, err := runGroupedAutoPilotPassForTest(t, context.Background(), database, nil); err != nil {
		t.Fatalf("pass with invalid cordon schedule: %v", err)
	}
	if !slices.Contains(plannerSaw, jobID) {
		t.Fatalf("rental planner saw %v; want job %d planned despite the invalid host YAML", plannerSaw, jobID)
	}
}

func TestPlaceOnPremBeforeRental_ColdHostAvailability(t *testing.T) {
	for _, tc := range []struct {
		name      string
		available bool
		canceled  bool
	}{
		{name: "cold healthy host", available: true},
		{name: "unknown host"},
		{name: "canceled pass", available: true, canceled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inventory.UseTestHosts(t)
			database := db.SetupTestDB(t)
			id, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python pilot.py", "desktop pilot", "cpu")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobCLIResourceOverrides(database, id, &db.CLIResourceOverrides{Platform: "darwin/arm64"}); err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if tc.canceled {
				cancel()
			}
			original := autoPilotCollectOnPremMetrics
			t.Cleanup(func() { autoPilotCollectOnPremMetrics = original })
			autoPilotCollectOnPremMetrics = func(_ *sql.DB, _ []string, budget time.Duration) map[string]*placement.HostMetrics {
				if tc.canceled {
					t.Fatal("canceled pass started a host probe")
				}
				if !tc.available {
					return nil
				}
				// Model a cold SSH pool becoming ready before status returns.
				ready := time.NewTimer(6 * time.Second)
				defer ready.Stop()
				deadline := time.NewTimer(budget)
				defer deadline.Stop()
				select {
				case <-ready.C:
					return map[string]*placement.HostMetrics{
						"host-gamma": {CPUPercent: 1, RAMPercent: 5},
					}
				case <-deadline.C:
					return nil
				}
			}
			_, remaining, placed := placeOnPremBeforeRental(ctx, database, &config.Config{}, nil, []*db.Job{job})
			persisted, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if tc.available && !tc.canceled {
				if placed != 1 || len(remaining) != 0 || persisted.Host != "host-gamma" {
					t.Fatalf("healthy cold host not assigned: placed=%d remaining=%d host=%q", placed, len(remaining), persisted.Host)
				}
			} else if placed != 0 || len(remaining) != 1 || remaining[0].ID != id || persisted.Host != "" {
				t.Fatalf("unknown/canceled availability assigned: placed=%d remaining=%v host=%q", placed, remaining, persisted.Host)
			}
		})
	}
}

// Rental-only and provider-pinned jobs belong to the rental planner: the
// on-prem pre-rental pass must leave them unplaced even when an inventory
// host could serve the same GPU class.
func TestRunGroupedAutoPilotPass_RentalAndProviderPinnedJobsNotCapturedOnPrem(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)

	rentalID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "rental-only job", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU rental: %v", err)
	}
	if err := db.SetJobGPUClass(database, rentalID, "A100"); err != nil {
		t.Fatalf("SetJobGPUClass rental: %v", err)
	}
	if err := db.SetJobTags(database, rentalID, []string{db.TagRental}); err != nil {
		t.Fatalf("SetJobTags rental: %v", err)
	}
	providerID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "provider-pinned job", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU provider: %v", err)
	}
	if err := db.SetJobGPUClass(database, providerID, "A100"); err != nil {
		t.Fatalf("SetJobGPUClass provider: %v", err)
	}
	providerTag, err := db.ProviderTag("vastai")
	if err != nil {
		t.Fatalf("ProviderTag: %v", err)
	}
	if err := db.SetJobTags(database, providerID, []string{providerTag}); err != nil {
		t.Fatalf("SetJobTags provider: %v", err)
	}

	// host-alpha serves A100s, so both jobs would be on-prem candidates if
	// the rental/provider exclusion were dropped.
	stubOnPremHostMetrics(t, "host-alpha")

	originalBuildPlan := autoPilotBuildPlan
	originalRelaunch := autoPilotRelaunch
	t.Cleanup(func() {
		autoPilotBuildPlan = originalBuildPlan
		autoPilotRelaunch = originalRelaunch
	})
	var plannerSaw []int64
	const plannerReason = "no rental capacity in fixture"
	autoPilotBuildPlan = func(_ context.Context, _ *sql.DB, _ *config.Config, unplaced []*db.Job, _ []campaign.InstanceCapacity) (campaign.AutoPlacementPlan, error) {
		for _, j := range unplaced {
			plannerSaw = append(plannerSaw, j.ID)
		}
		return campaign.AutoPlacementPlan{BlockedReasons: map[int64]string{
			rentalID: plannerReason, providerID: plannerReason,
		}}, nil
	}
	autoPilotRelaunch = func(_ context.Context, _ *sql.DB, _ *config.Config, _ int, _ map[int64]float64, _ []int64, _ string, _ bool, _ bool, _ campaign.NeedsSource) (*campaign.RelaunchResult, error) {
		return &campaign.RelaunchResult{}, nil
	}

	result, err := runGroupedAutoPilotPassForTest(t, context.Background(), database, nil, withRealOnPremPlacement)
	if err != nil {
		t.Fatalf("RunGroupedAutoPilotPass: %v", err)
	}
	if result.Placed != 0 {
		t.Fatalf("Placed = %d, want 0: rental-only/provider-pinned jobs must stay with the rental planner", result.Placed)
	}
	seen := make(map[int64]bool, len(plannerSaw))
	for _, id := range plannerSaw {
		seen[id] = true
	}
	if len(plannerSaw) != 2 || !seen[rentalID] || !seen[providerID] {
		t.Fatalf("planner saw %v, want both [%d %d]", plannerSaw, rentalID, providerID)
	}
	for _, id := range []int64{rentalID, providerID} {
		if got := result.BlockedReasons[id]; got != plannerReason {
			t.Fatalf("job %d blocker = %q, want rental planner blocker %q", id, got, plannerReason)
		}
		job, err := db.GetJobByID(database, id)
		if err != nil || job == nil {
			t.Fatalf("GetJobByID %d: %v", id, err)
		}
		if job.Host != "" {
			t.Fatalf("job %d captured on-prem as %q, want unplaced", id, job.Host)
		}
	}
}

// Unknown/ineligible/cordoned inventory must leave an ordinary job on the
// safe remainder path: not placed, not marked as inventory-awaiting, and
// handed to the rental planner for its authoritative blocker.
func TestRunGroupedAutoPilotPass_CordonedInventoryLeavesOrdinaryJobForRentalPlanner(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "ordinary cpu job", "cpu")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{Platform: "darwin/arm64"}); err != nil {
		t.Fatalf("SetJobCLIResourceOverrides: %v", err)
	}
	if err := db.SetInventoryExecutionTargetCordoned(database, "host-gamma", true, "driver upgrade"); err != nil {
		t.Fatalf("SetInventoryExecutionTargetCordoned: %v", err)
	}

	stubOnPremHostMetrics(t, "host-gamma")

	originalBuildPlan := autoPilotBuildPlan
	originalRelaunch := autoPilotRelaunch
	t.Cleanup(func() {
		autoPilotBuildPlan = originalBuildPlan
		autoPilotRelaunch = originalRelaunch
	})
	plannerReason := "no offers from providers for darwin/arm64"
	autoPilotBuildPlan = func(_ context.Context, _ *sql.DB, _ *config.Config, unplaced []*db.Job, _ []campaign.InstanceCapacity) (campaign.AutoPlacementPlan, error) {
		if len(unplaced) != 1 || unplaced[0].ID != jobID {
			t.Fatalf("planner unplaced = %v, want [%d]", unplaced, jobID)
		}
		return campaign.AutoPlacementPlan{BlockedReasons: map[int64]string{jobID: plannerReason}}, nil
	}
	autoPilotRelaunch = func(_ context.Context, _ *sql.DB, _ *config.Config, _ int, _ map[int64]float64, _ []int64, _ string, _ bool, _ bool, _ campaign.NeedsSource) (*campaign.RelaunchResult, error) {
		t.Error("relaunch must not bypass the planner's decision for the blocked job")
		return &campaign.RelaunchResult{}, nil
	}

	result, err := runGroupedAutoPilotPassForTest(t, context.Background(), database, nil, withRealOnPremPlacement)
	if err != nil {
		t.Fatalf("RunGroupedAutoPilotPass: %v", err)
	}
	if result.Placed != 0 {
		t.Fatalf("Placed = %d, want 0: a cordoned target is not eligible", result.Placed)
	}
	if got := result.BlockedReasons[jobID]; got != plannerReason {
		t.Fatalf("blocked reason = %q, want %q (the safe remainder path, not the inventory-only blocker)", got, plannerReason)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Host != "" {
		t.Fatalf("job host = %q, want unplaced", job.Host)
	}
}

// The consolidated pass must keep the pre-existing cpu-intensive behavior: a
// cpu-intensive job takes an eligible inventory host before rental planning.
func TestRunGroupedAutoPilotPass_PlacesComputeIntensiveJobOnInventoryBeforeRental(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "cpu-heavy job", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobGPUClass(database, jobID, "A100"); err != nil {
		t.Fatalf("SetJobGPUClass: %v", err)
	}
	if err := db.SetJobTags(database, jobID, []string{db.TagComputeIntensive}); err != nil {
		t.Fatalf("SetJobTags: %v", err)
	}

	stubOnPremHostMetrics(t, "host-alpha")

	originalBuildPlan := autoPilotBuildPlan
	originalRelaunch := autoPilotRelaunch
	t.Cleanup(func() {
		autoPilotBuildPlan = originalBuildPlan
		autoPilotRelaunch = originalRelaunch
	})
	var plannerSaw []int64
	autoPilotBuildPlan = func(_ context.Context, _ *sql.DB, _ *config.Config, unplaced []*db.Job, _ []campaign.InstanceCapacity) (campaign.AutoPlacementPlan, error) {
		for _, j := range unplaced {
			plannerSaw = append(plannerSaw, j.ID)
		}
		return campaign.AutoPlacementPlan{BlockedReasons: map[int64]string{}}, nil
	}
	autoPilotRelaunch = func(_ context.Context, _ *sql.DB, _ *config.Config, _ int, _ map[int64]float64, _ []int64, _ string, _ bool, _ bool, _ campaign.NeedsSource) (*campaign.RelaunchResult, error) {
		return &campaign.RelaunchResult{}, nil
	}

	result, err := runGroupedAutoPilotPassForTest(t, context.Background(), database, nil, withRealOnPremPlacement)
	if err != nil {
		t.Fatalf("RunGroupedAutoPilotPass: %v", err)
	}
	if result.Placed != 1 {
		t.Fatalf("Placed = %d, want 1", result.Placed)
	}
	if len(plannerSaw) != 0 {
		t.Fatalf("rental planner saw %v; placed cpu-intensive job must not reach rental planning", plannerSaw)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Host != "host-alpha" {
		t.Fatalf("job host = %q, want host-alpha", job.Host)
	}
}

func TestRunGroupedAutoPilotPass_DependencyWaitDoesNotClaimInventory(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)
	producerID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "produce", "producer")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ?`, db.StatusRunning, time.Now().Unix(), producerID); err != nil {
		t.Fatal(err)
	}
	childID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "consume", "ordinary descendant", "cpu")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET dep_spec = ? WHERE id = ?`, strconv.FormatInt(producerID, 10), childID); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobCLIResourceOverrides(database, childID, &db.CLIResourceOverrides{Platform: "darwin/arm64"}); err != nil {
		t.Fatal(err)
	}
	stubOnPremHostMetrics(t, "host-gamma")
	originalBuildPlan, originalRelaunch := autoPilotBuildPlan, autoPilotRelaunch
	t.Cleanup(func() {
		autoPilotBuildPlan, autoPilotRelaunch = originalBuildPlan, originalRelaunch
	})
	autoPilotBuildPlan = func(_ context.Context, _ *sql.DB, _ *config.Config, _ []*db.Job, _ []campaign.InstanceCapacity) (campaign.AutoPlacementPlan, error) {
		return campaign.AutoPlacementPlan{BlockedReasons: map[int64]string{childID: "producer still active"}}, nil
	}
	autoPilotRelaunch = func(_ context.Context, _ *sql.DB, _ *config.Config, _ int, _ map[int64]float64, _ []int64, _ string, _ bool, _ bool, _ campaign.NeedsSource) (*campaign.RelaunchResult, error) {
		t.Error("dependency wait must not launch a rental")
		return &campaign.RelaunchResult{}, nil
	}
	result, err := runGroupedAutoPilotPassForTest(t, context.Background(), database, nil, withRealOnPremPlacement)
	if err != nil {
		t.Fatal(err)
	}
	child, err := db.GetJobByID(database, childID)
	if err != nil {
		t.Fatal(err)
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, childID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if result.Placed != 0 || child.Host != "" || child.TargetKind() != db.JobTargetUnplaced || attempts != 0 {
		t.Fatalf("blocked descendant claimed: placed=%d host=%q kind=%s attempts=%d", result.Placed, child.Host, child.TargetKind(), attempts)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, exit_code = 0, end_time = ? WHERE job_id = ?`, db.StatusCompleted, time.Now().Unix(), producerID); err != nil {
		t.Fatal(err)
	}
	result, err = runGroupedAutoPilotPassForTest(t, context.Background(), database, nil, withRealOnPremPlacement)
	if err != nil {
		t.Fatal(err)
	}
	child, err = db.GetJobByID(database, childID)
	if err != nil {
		t.Fatal(err)
	}
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, childID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if result.Placed != 1 || child.Host != "host-gamma" || child.TargetKind() != db.JobTargetInventoryHost || attempts != 1 {
		t.Fatalf("ready descendant not placed: placed=%d host=%q kind=%s attempts=%d", result.Placed, child.Host, child.TargetKind(), attempts)
	}
}
