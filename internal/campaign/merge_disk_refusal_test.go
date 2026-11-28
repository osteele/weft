package campaign

import (
	"context"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// Consumer-level regression for merged-candidate disk sizing: the planner's
// merged candidate must never admit a zero or under-floor disk requirement
// just because the disk estimator failed for it.
//
// The estimator here is the real GroupDiskEstimator over a real temporary
// database whose job_status observed-input history is malformed for exactly
// one command signature. The command-scoped malformed-history refusal makes
// every estimate containing that signature fail; the merger must refuse that
// candidate, hand back the original groups with the disk they were prepared
// with, and surface the error — while an unaffected signature in the same
// pass still merges at the estimator's real output.
func TestMergeCompatibleGroupsWithDisk_RefusesMergeWhenMatchingHistoryMalformed(t *testing.T) {
	database := db.SetupTestDB(t)
	const project = "merge-refuse-proj"
	const healthyCommand = "python train.py --model small"
	const malformedCommand = "python eval.py --model other"

	healthyA := seedSessionJob(t, database, project, healthyCommand)
	healthyB := seedSessionJob(t, database, project, healthyCommand)
	malformedA := seedSessionJob(t, database, project, malformedCommand)
	malformedB := seedSessionJob(t, database, project, malformedCommand)
	seedNamedAssetSize(t, database, "required-model", 40_000_000_000)
	seedNamedAssetSize(t, database, "control-model", 60_000_000_000)
	seedObservedInputs(t, database, healthyA, []string{"asset:required-model"})
	seedObservedInputs(t, database, healthyB, []string{"asset:required-model"})
	seedObservedInputs(t, database, malformedA, []string{"asset:control-model"})
	seedObservedInputs(t, database, malformedB, []string{"asset:control-model"})

	job := func(id int64, command string) *db.Job {
		return &db.Job{ID: id, Project: project, Command: command}
	}
	// The two pairs are mutually incompatible (NVIDIA vs H100), so the merger
	// forms exactly two candidate slots and a failure in one cannot hide the
	// other's outcome.
	groups := []InstanceGroup{
		{GPUClass: "NVIDIA", GPUMemGB: 40, DiskGB: 50, Jobs: []*db.Job{job(healthyA, healthyCommand)}},
		{GPUClass: "NVIDIA", GPUMemGB: 40, DiskGB: 60, Jobs: []*db.Job{job(healthyB, healthyCommand)}},
		{GPUClass: "H100", GPUMemGB: 80, DiskGB: 70, Jobs: []*db.Job{job(malformedA, malformedCommand)}},
		{GPUClass: "H100", GPUMemGB: 80, DiskGB: 80, Jobs: []*db.Job{job(malformedB, malformedCommand)}},
	}
	estimator := GroupDiskEstimator(context.Background(), database)

	// Both independent signatures produce valid merged candidates before the
	// matching history is corrupted.
	merged, err := MergeCompatibleGroupsWithDisk(groups, estimator)
	if err != nil {
		t.Fatalf("control merge with intact history returned error: %v", err)
	}
	if len(merged) != 2 {
		t.Fatalf("control merge produced %d groups, want 2 merged groups", len(merged))
	}
	healthyDisk := 0
	for _, group := range merged {
		if group.GPUClass == "NVIDIA" {
			healthyDisk = group.DiskGB
		}
	}
	for _, g := range merged {
		if len(g.Jobs) != 2 {
			t.Fatalf("control merged group %+v has %d jobs, want 2", g, len(g.Jobs))
		}
	}

	// Corrupt only the matching signature's history, exactly as a truncated
	// observed_inputs write would.
	if _, err := database.Exec(
		`UPDATE job_attempts SET observed_inputs = '{malformed' WHERE job_id IN (?, ?)`,
		malformedA, malformedB,
	); err != nil {
		t.Fatalf("corrupt matching observed inputs: %v", err)
	}

	merged, err = MergeCompatibleGroupsWithDisk(groups, estimator)
	if err == nil {
		t.Fatalf("merge over malformed matching history returned (%+v, nil error), want the estimator error", merged)
	}
	if len(merged) != 3 {
		t.Fatalf("refused merge produced %d groups, want 3 (healthy merge + both original H100 groups)", len(merged))
	}

	// The healthy slot still merges at its real estimate; its outcome is
	// unaffected by the unrelated estimation failure.
	var healthy *InstanceGroup
	var restored []*InstanceGroup
	for i := range merged {
		switch merged[i].GPUClass {
		case "NVIDIA":
			if healthy != nil {
				t.Fatalf("healthy slot produced two groups: %+v", merged)
			}
			healthy = &merged[i]
		case "H100":
			restored = append(restored, &merged[i])
		default:
			t.Fatalf("unexpected group %+v", merged[i])
		}
	}
	if healthy == nil || len(healthy.Jobs) != 2 || healthy.DiskGB != healthyDisk {
		t.Fatalf("healthy merged group = %+v, want its unchanged qualified disk %dGB and 2 jobs", healthy, healthyDisk)
	}
	if len(restored) != 2 {
		t.Fatalf("refused merge produced %d H100 groups, want both originals restored", len(restored))
	}
	floors := map[int64]int{malformedA: 70, malformedB: 80}
	for _, g := range restored {
		if len(g.Jobs) != 1 {
			t.Fatalf("restored group %+v has %d jobs, want its original single job", g, len(g.Jobs))
		}
		want, ok := floors[g.Jobs[0].ID]
		if !ok {
			t.Fatalf("restored group %+v carries unexpected job %d", g, g.Jobs[0].ID)
		}
		if g.DiskGB != want {
			// A zero here would be the discarded estimate leaking through; a
			// lower value would be the sources' max masquerading as a merged
			// floor. Either way the original floor was not preserved.
			t.Fatalf("restored group for job %d has DiskGB = %d, want its original floor %d", g.Jobs[0].ID, g.DiskGB, want)
		}
	}
	for _, g := range merged {
		if g.DiskGB <= 0 {
			t.Fatalf("admitted group %+v has non-positive DiskGB %d", g, g.DiskGB)
		}
	}
}

// The session-backed estimator keeps the same guarantee: the error-aware
// callback propagates the malformed-history failure, so a refused merge
// preserves the original groups instead of a zero floor.
func TestDiskEstimationSession_MergeRefusedOnMalformedMatchingHistory(t *testing.T) {
	database := db.SetupTestDB(t)
	const project = "session-merge-refuse-proj"
	const command = "python train.py --model small"

	jobA := seedSessionJob(t, database, project, command)
	jobB := seedSessionJob(t, database, project, command)
	seedNamedAssetSize(t, database, "required-model", 40_000_000_000)
	seedObservedInputs(t, database, jobA, []string{"asset:required-model"})
	seedObservedInputs(t, database, jobB, []string{"asset:required-model"})
	if _, err := database.Exec(
		`UPDATE job_attempts SET observed_inputs = '{malformed' WHERE job_id IN (?, ?)`,
		jobA, jobB,
	); err != nil {
		t.Fatalf("corrupt observed inputs: %v", err)
	}

	groups := []InstanceGroup{
		{GPUClass: "NVIDIA", GPUMemGB: 40, DiskGB: 55, Jobs: []*db.Job{{ID: jobA, Project: project, Command: command}}},
		{GPUClass: "NVIDIA", GPUMemGB: 40, DiskGB: 65, Jobs: []*db.Job{{ID: jobB, Project: project, Command: command}}},
	}
	session := NewDiskEstimationSession(context.Background(), database, nil)
	merged, err := MergeCompatibleGroupsWithDisk(groups, session.DiskEstimator())
	if err == nil {
		t.Fatalf("merge over malformed matching history returned (%+v, nil error), want the estimator error", merged)
	}
	if len(merged) != 2 {
		t.Fatalf("refused merge produced %d groups, want both originals restored", len(merged))
	}
	for _, g := range merged {
		if len(g.Jobs) != 1 {
			t.Fatalf("restored group %+v has %d jobs, want its original single job", g, len(g.Jobs))
		}
		want := map[int64]int{jobA: 55, jobB: 65}[g.Jobs[0].ID]
		if g.DiskGB != want {
			t.Fatalf("restored group for job %d has DiskGB = %d, want its original floor %d", g.Jobs[0].ID, g.DiskGB, want)
		}
	}
	healthyID := seedSessionJob(t, database, "healthy-after-refusal", command)
	seedObservedInputs(t, database, healthyID, []string{"asset:required-model"})
	healthy := InstanceGroup{Jobs: []*db.Job{{ID: healthyID, Project: "healthy-after-refusal", Command: command}}}
	qualified, _, err := EstimateGroupDisk(context.Background(), healthy, database, nil)
	if err != nil {
		t.Fatalf("qualify independent healthy group: %v", err)
	}
	diskGB, _, err := session.EstimateGroupDisk(healthy)
	if err != nil || diskGB != qualified {
		t.Fatalf("candidate refusal changed independent estimate: disk=%d err=%v, want %dGB", diskGB, err, qualified)
	}
}
