package campaign

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	weftsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/workdir"
)

// ValidateJobSourceForCloud checks — without claiming or uploading anything —
// that the job's source tree (plus declared local: inputs) can be shipped to
// a cloud instance. It must run BEFORE a job is claimed onto a launch: a
// deterministic rejection (no local source, source over the size cap) that
// surfaces only after the claim costs an attempt row per retry and, with no
// backoff, produced the wj2812 churn of hundreds of fabricated attempts.
// Over-limit sources return an error wrapping sync.ErrSourceTooLarge.
func validateJobSourceForCheckpoint(job *db.Job, checkpoint *controlplane.AllocationCheckpoint) error {
	if job.Metadata != nil && job.Metadata.AllocationCheckpoint != nil {
		return fmt.Errorf("job %s is an allocation checkpoint producer and cannot be admitted through ordinary instance reuse", ids.FormatJobID(job.ID))
	}
	if job.Metadata != nil && job.Metadata.CheckpointRequirement != nil {
		required := job.Metadata.CheckpointRequirement
		if err := required.Validate(); err != nil {
			return err
		}
		if checkpoint == nil || required.InstanceID != checkpoint.InstanceID || required.ID != checkpoint.ID || required.ArtifactSHA256 != checkpoint.ArtifactSHA256 {
			return fmt.Errorf("job %s requires its exact allocation checkpoint; ordinary placement is forbidden", ids.FormatJobID(job.ID))
		}
	}
	return nil
}

func ValidateJobSourceForCloud(ctx context.Context, database *sql.DB, job *db.Job) error {
	return validateJobSourceForCloudCheckpoint(ctx, database, job, nil)
}

func validateJobSourceForCloudCheckpoint(ctx context.Context, database *sql.DB, job *db.Job, checkpoint *controlplane.AllocationCheckpoint) error {
	if err := validateJobSourceForCheckpoint(job, checkpoint); err != nil {
		return err
	}

	sourceDir := workdir.ResolveLocal(sourceWorkingDirForJob(job))
	if sourceDir == "" || workdir.IsContainerPath(sourceDir) {
		return fmt.Errorf("job %s has no local source directory (working_dir=%q)",
			ids.FormatJobID(job.ID), sourceWorkingDirForJob(job))
	}
	total, overlays, err := weftsync.EstimateCloudSourceTarballBytesWithInputs(ctx, database, sourceDir, job.Inputs, []int64{job.ID})
	if err != nil {
		return fmt.Errorf("estimate source size for job %s: %w", ids.FormatJobID(job.ID), err)
	}
	if total > weftsync.MaxSourceTarballBytes {
		return fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), weftsync.SourceSizeLimitError(total, overlays))
	}
	return nil
}
