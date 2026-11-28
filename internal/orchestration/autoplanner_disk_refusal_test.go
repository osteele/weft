package orchestration

import (
	"context"
	"errors"
	"testing"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
)

func TestOfferSnapshotCandidateRefusalPreservesHealthyShapes(t *testing.T) {
	database := db.SetupTestDB(t)
	var groups []campaign.InstanceGroup
	var badIDs []int64
	var healthyIDs []int64
	for _, gpu := range []string{"H100", "H100", "A40", "A40"} {
		command := "python healthy.py"
		if gpu == "H100" {
			command = "python malformed.py"
		}
		id, err := db.RecordQueued(database, "", t.TempDir(), command, "candidate disk refusal")
		if err != nil {
			t.Fatal(err)
		}
		if err := db.SetJobProject(database, id, "candidate-refusal"); err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`INSERT INTO job_attempts (job_id, attempt_number, status, end_time, observed_inputs)
			VALUES (?, 1, 'completed', strftime('%s','now'), '[]')`, id); err != nil {
			t.Fatal(err)
		}
		job, err := db.GetJobByID(database, id)
		if err != nil {
			t.Fatal(err)
		}
		job.GPUClass = gpu
		job.GPUMemGB = testIntPtr(24)
		groups = append(groups, campaign.InstanceGroup{GPUClass: gpu, GPUMemGB: 24, Jobs: []*db.Job{job}})
		if gpu == "H100" {
			badIDs = append(badIDs, id)
		} else {
			healthyIDs = append(healthyIDs, id)
		}
	}
	qualified, err := campaign.NewDiskEstimationSession(t.Context(), database, nil).EstimateGroupDisks(groups)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET observed_inputs = '{malformed' WHERE job_id IN (?, ?)`, badIDs[0], badIDs[1]); err != nil {
		t.Fatal(err)
	}
	result, err := uniqueAutoPilotOfferSnapshotGroups(t.Context(), campaign.NewDiskEstimationSession(t.Context(), database, nil), qualified, 0.95)
	if err != nil {
		t.Fatalf("candidate-local history error blocked independent offer discovery: %v", err)
	}
	keys := groupOfferKeySet(result, 0.95)
	for key := range groupOfferKeySet(qualified, 0.95) {
		if _, ok := keys[key]; !ok {
			t.Fatalf("independently qualified source floor/shape lost: %q", key)
		}
	}
	healthyPacked := false
	for _, group := range result {
		if len(group.Jobs) != 2 {
			continue
		}
		first, second := group.Jobs[0].ID, group.Jobs[1].ID
		if first == badIDs[0] || first == badIDs[1] || second == badIDs[0] || second == badIDs[1] {
			t.Fatalf("unqualified malformed-history combination survived refusal: %+v", group)
		}
		if group.NumGPUs == 2 && group.SlotGPUs &&
			((first == healthyIDs[0] && second == healthyIDs[1]) || (first == healthyIDs[1] && second == healthyIDs[0])) {
			healthyPacked = true
		}
	}
	if !healthyPacked {
		t.Fatal("candidate-local history failure prevented the healthy two-GPU shape")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	result, err = uniqueAutoPilotOfferSnapshotGroups(ctx, campaign.NewDiskEstimationSession(ctx, database, nil), qualified, 0.95)
	if !errors.Is(err, context.Canceled) || result != nil {
		t.Fatalf("canceled shared preparation admitted candidates: groups=%+v err=%v", result, err)
	}
}
