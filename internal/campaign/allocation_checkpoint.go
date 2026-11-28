package campaign

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
)

// SubmitAllocationCheckpointJob uses the ordinary source, dependency, capacity,
// claim and receipt gates, but only the checkpoint-owning agent can admit it.
// It does not change a rental's financial scope or original lifetime.
func SubmitAllocationCheckpointJob(ctx context.Context, database *sql.DB, client *r2.Client, instanceID int64, id, artifactSHA256 string, job *db.Job) (SubmitResult, error) {
	var result SubmitResult
	if client == nil || database == nil || job == nil {
		return result, fmt.Errorf("checkpoint continuation requires the native database, object store and draft job")
	}
	checkpoint, err := controlplane.GetAllocationCheckpoint(ctx, client, instanceID, id)
	if err != nil {
		return result, err
	}
	if checkpoint.State != "held" || checkpoint.ArtifactSHA256 != artifactSHA256 || time.Now().Unix() < checkpoint.CreatedAtUnix || time.Now().Unix() >= checkpoint.ExpiresAtUnix {
		return result, fmt.Errorf("checkpoint is not an unexpired hold for the caller's frozen artifact digest")
	}
	producer, err := db.GetJobByID(database, checkpoint.ProducerJobID)
	if err != nil {
		return result, err
	}
	if producer == nil || producer.EffectiveStatus() != db.StatusCompleted || producer.LatestRunID == nil || *producer.LatestRunID != checkpoint.ProducerRunID || producer.Metadata == nil || producer.Metadata.Source == nil || producer.Metadata.Source.Pin == nil || producer.Metadata.Source.Pin.Hash != checkpoint.SourceSHA256 {
		return result, fmt.Errorf("producer completion and source are not confirmed for the checkpoint's exact attempt")
	}
	fresh, err := db.GetJobByID(database, job.ID)
	if err != nil {
		return result, err
	}
	if fresh == nil || fresh.Status != db.StatusDraft || fresh.LaunchID != nil || fresh.ID == checkpoint.ProducerJobID {
		return result, fmt.Errorf("checkpoint main must be a distinct, unclaimed native draft")
	}
	if fresh.Metadata == nil || fresh.Metadata.Source == nil || fresh.Metadata.Source.Pin == nil || fresh.Metadata.Source.Pin.Hash == "" || fresh.Metadata.AllocationCheckpoint != nil {
		return result, fmt.Errorf("checkpoint main requires its own frozen native source and cannot create another checkpoint")
	}
	if !db.HasBenchmarkTag(fresh.Tags) || !db.HasRentalTag(fresh.Tags) {
		return result, fmt.Errorf("checkpoint main requires benchmark and rental tags")
	}
	requirement := dataplane.CheckpointRequirement{InstanceID: instanceID, ID: id, ArtifactSHA256: artifactSHA256}
	if err := db.BindDraftCheckpointRequirement(ctx, database, fresh.ID, requirement); err != nil {
		return result, err
	}
	fresh.Metadata.CheckpointRequirement = &requirement
	err = submitJobsToInstanceImpl(ctx, database, client, instanceID, []*db.Job{fresh}, false, &result, &checkpoint)
	return result, err
}
