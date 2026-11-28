package campaign

import (
	"database/sql"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// Selected parallel candidates classify each job by its own offer outcome.
const splitClassificationPinnedMachine = "499991"

// splitClassificationMarketClient serves one RTX 4090 market for any group
// whose constraint names that class, and an empty market for anything else
// (used to keep non-participating groups out of the launch race). Constraints
// are what the planner itself derives per candidate group.
func splitClassificationMarketClient() *cloud.MockClient {
	return &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		SearchOffersFunc: func(c cloud.OfferConstraints) ([]cloud.Offer, error) {
			if !strings.Contains(strings.ToUpper(c.GPUClass), "4090") {
				return nil, nil
			}
			return []cloud.Offer{
				{ProviderID: "a", Provider: cloud.ProviderVastai, MachineID: "140870",
					GPUName: "RTX 4090", GPUMemGB: 24, NumGPUs: 1, CostPerHour: 0.05,
					Reliability: 0.99, DiskSpaceGB: 500, CUDAVersion: 12.8},
				{ProviderID: "b", Provider: cloud.ProviderVastai, MachineID: "414520",
					GPUName: "RTX 4090", GPUMemGB: 24, NumGPUs: 1, CostPerHour: 0.10,
					Reliability: 0.99, DiskSpaceGB: 500, CUDAVersion: 12.8},
			}, nil
		},
	}
}

func recordClassificationJob(t *testing.T, database *sql.DB, gpuClass string) (int64, *db.Job) {
	t.Helper()
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "cloud", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobGPUClass(database, jobID, gpuClass); err != nil {
		t.Fatalf("SetJobGPUClass: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID(%d): %v", jobID, err)
	}
	return jobID, job
}

func pinJobToMachine(t *testing.T, database *sql.DB, jobID int64, machine string) *db.Job {
	t.Helper()
	if _, err := database.Exec(
		`UPDATE jobs SET cli_overrides = ? WHERE id = ?`,
		`{"machine_affinity":["`+machine+`"]}`, jobID,
	); err != nil {
		t.Fatalf("set pin: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID(%d) after setting pin: %v", jobID, err)
	}
	return job
}

func launchJobIDs(plan AutoPlacementPlan) []int64 {
	var ids []int64
	for _, lg := range plan.LaunchGroups {
		ids = append(ids, lg.JobIDs...)
	}
	return ids
}

func assertBlockedWithConcreteError(t *testing.T, plan AutoPlacementPlan, blocked, launched int64) {
	t.Helper()
	reason, ok := plan.BlockedReasons[blocked]
	if !ok {
		t.Fatalf("job %d has no blocked reason; the concrete per-job failure was lost", blocked)
	}
	if !strings.Contains(reason, ErrMachineAffinityUnsatisfied.Error()) {
		t.Fatalf("blocked reason for job %d = %q, want the group's own error %q", blocked, reason, ErrMachineAffinityUnsatisfied.Error())
	}
	if _, ok := plan.BlockedReasons[launched]; ok {
		t.Fatalf("healthy job %d is blocked (%q) while its selected launch proceeds; a healthy launch must not inherit its sibling's blocker", launched, plan.BlockedReasons[launched])
	}
}

// Offer-first ordering must retain the failing sibling's concrete blocker.
func TestAutoPlannerClassifiesSplitCandidateSiblingErrorsOfferFirst(t *testing.T) {
	database := db.SetupTestDB(t)

	healthyID, healthy := recordClassificationJob(t, database, "RTX 4090")
	pinnedID, pinned := recordClassificationJob(t, database, "RTX 4090")
	pinned = pinJobToMachine(t, database, pinnedID, splitClassificationPinnedMachine)

	plan, err := BuildAutoPlacementPlanWithOptions(
		t.Context(), database, nil, []cloud.Client{splitClassificationMarketClient()},
		[]*db.Job{healthy, pinned}, nil, nil, nil, nil, 0, defaultPlanOptions(),
	)
	if err != nil {
		t.Fatalf("BuildAutoPlacementPlanWithOptions: %v", err)
	}

	// The healthy job launches on its own candidate; the pinned sibling is
	// blocked by its own concrete error, not dropped and not merged into the
	// healthy launch.
	if got := launchJobIDs(plan); len(got) != 1 || got[0] != healthyID {
		t.Fatalf("launch job ids = %v, want [%d]", got, healthyID)
	}
	assertBlockedWithConcreteError(t, plan, pinnedID, healthyID)

	if len(plan.LaunchGroups) != 1 {
		t.Fatalf("launch groups = %+v, want one launchable group", plan.LaunchGroups)
	}
	if plan.LaunchRateCentsPerHour != plan.LaunchGroups[0].CostPerHourCents {
		t.Fatalf("LaunchRateCentsPerHour = %d, want the single launch group's %d cents",
			plan.LaunchRateCentsPerHour, plan.LaunchGroups[0].CostPerHourCents)
	}
}

// Error-first ordering must preserve the healthy sibling's independent launch.
func TestAutoPlannerClassifiesSplitCandidateSiblingErrorsErrorFirst(t *testing.T) {
	database := db.SetupTestDB(t)

	pinnedID, pinned := recordClassificationJob(t, database, "RTX 4090")
	healthyID, healthy := recordClassificationJob(t, database, "RTX 4090")
	pinned = pinJobToMachine(t, database, pinnedID, splitClassificationPinnedMachine)

	plan, err := BuildAutoPlacementPlanWithOptions(
		t.Context(), database, nil, []cloud.Client{splitClassificationMarketClient()},
		[]*db.Job{pinned, healthy}, nil, nil, nil, nil, 0, defaultPlanOptions(),
	)
	if err != nil {
		t.Fatalf("BuildAutoPlacementPlanWithOptions: %v", err)
	}

	if got := launchJobIDs(plan); len(got) != 1 || got[0] != healthyID {
		t.Fatalf("launch job ids = %v, want [%d]", got, healthyID)
	}
	assertBlockedWithConcreteError(t, plan, pinnedID, healthyID)

	if diag := plan.BlockedDiagnoses[healthyID]; diag != nil {
		t.Fatal("healthy launch carries a planner diagnosis; it was never blocked")
	}
}

// Reuse must stay its own classification when a selected candidate holds a
// mixed split: the reused job is neither launched nor blocked, the healthy
// sibling launches, and the failing sibling keeps its concrete error.
func TestAutoPlannerSeparatesReuseFromSplitCandidateMixedOutcomes(t *testing.T) {
	database := db.SetupTestDB(t)

	// Recorded first so its ID sorts first; it groups alone (different GPU
	// class) and faces an empty market, so the grace instance is the only
	// placement — mirroring the cheap-grace reuse fixture.
	reuseID, reuse := recordClassificationJob(t, database, "A100")
	healthyID, healthy := recordClassificationJob(t, database, "RTX 4090")
	pinnedID, pinned := recordClassificationJob(t, database, "RTX 4090")
	pinned = pinJobToMachine(t, database, pinnedID, splitClassificationPinnedMachine)

	reusable := []InstanceCapacity{{
		Instance: &db.Launch{
			ID:                 7,
			Status:             db.LaunchStatusGrace,
			Provider:           "vastai",
			ProviderInstanceID: "reuse-7",
			GPUClass:           "A100",
			ResolvedGPUName:    "A100",
			GPUMemGB:           80,
			CostPerHourCents:   20,
			DLPerf:             20,
		},
		DiskFreeGB: 100,
	}}

	plan, err := BuildAutoPlacementPlanWithOptions(
		t.Context(), database, nil, []cloud.Client{splitClassificationMarketClient()},
		[]*db.Job{reuse, healthy, pinned}, reusable, nil, nil, nil, 0, defaultPlanOptions(),
	)
	if err != nil {
		t.Fatalf("BuildAutoPlacementPlanWithOptions: %v", err)
	}

	if len(plan.ReuseAssignments) != 1 || plan.ReuseAssignments[0].Job == nil || plan.ReuseAssignments[0].Job.ID != reuseID {
		t.Fatalf("reuse assignments = %+v, want exactly job %d on the grace instance (reuse path did not engage)", plan.ReuseAssignments, reuseID)
	}
	if got := launchJobIDs(plan); len(got) != 1 || got[0] != healthyID {
		t.Fatalf("launch job ids = %v, want [%d]", got, healthyID)
	}
	assertBlockedWithConcreteError(t, plan, pinnedID, healthyID)

	for _, surface := range []string{"blocked", "launched"} {
		var ids []int64
		if surface == "blocked" {
			for id := range plan.BlockedReasons {
				ids = append(ids, id)
			}
		} else {
			ids = launchJobIDs(plan)
		}
		for _, id := range ids {
			if id == reuseID {
				t.Fatalf("reused job %d wrongly appears as %s", reuseID, surface)
			}
		}
	}
}
