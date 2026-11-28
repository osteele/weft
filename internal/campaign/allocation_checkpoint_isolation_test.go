package campaign

import (
	"testing"

	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
)

func TestAllocationCheckpointProducerHasIsolatedLaunchGroup(t *testing.T) {
	producer := &db.Job{ID: 1, Status: db.StatusQueued, GPUClass: "3090", Metadata: &db.JobMetadata{AllocationCheckpoint: &dataplane.AllocationCheckpointSpec{ArtifactPath: "state.bin", HoldSeconds: 60}}}
	ordinary := &db.Job{ID: 2, Status: db.StatusQueued, GPUClass: "3090"}
	groups := GroupByAffinity([]*db.Job{producer, ordinary}, nil)
	if len(groups) != 2 {
		t.Fatalf("expected separate producer and ordinary groups, got %d: %+v", len(groups), groups)
	}
	for _, group := range groups {
		if len(group.Jobs) != 1 {
			t.Fatalf("checkpoint producer was grouped with another job: %+v", group.Jobs)
		}
	}
	merged := MergeCompatibleGroups(groups)
	if len(merged) != 2 {
		t.Fatalf("compatible-group merge joined isolated producer: %+v", merged)
	}
}

func TestAllocationCheckpointMainCannotPoisonOrdinaryLaunchGroup(t *testing.T) {
	main := &db.Job{ID: 1, Status: db.StatusQueued, GPUClass: "3090", Metadata: &db.JobMetadata{
		CheckpointRequirement: &dataplane.CheckpointRequirement{InstanceID: 731, ID: "hold_01"},
	}}
	ordinary := &db.Job{ID: 2, Status: db.StatusQueued, GPUClass: "3090"}
	groups := GroupByAffinity([]*db.Job{main, ordinary}, nil)
	merged := MergeCompatibleGroups(groups)
	if len(merged) != 2 {
		t.Fatalf("bound main poisoned an ordinary launch group: %+v", merged)
	}
	for _, group := range merged {
		if len(group.Jobs) != 1 {
			t.Fatalf("bound main was merged with unrelated work: %+v", group.Jobs)
		}
	}
	if groupCanUseGPUSlots(InstanceGroup{NumGPUs: 1, Jobs: []*db.Job{main, ordinary}}) {
		t.Fatal("bound main was admitted to ordinary GPU slot packing")
	}
}

func TestAllocationCheckpointProducerRejectedByOrdinarySourceReuse(t *testing.T) {
	job := &db.Job{ID: 17, WorkingDir: t.TempDir()}
	if err := validateJobSourceForCheckpoint(job, nil); err != nil {
		t.Fatalf("ordinary source fixture is not reusable: %v", err)
	}
	job.Metadata = &db.JobMetadata{AllocationCheckpoint: &dataplane.AllocationCheckpointSpec{ArtifactPath: "state.bin", HoldSeconds: 60}}
	if err := validateJobSourceForCheckpoint(job, nil); err == nil {
		t.Fatal("ordinary reuse accepted checkpoint producer")
	}
}
