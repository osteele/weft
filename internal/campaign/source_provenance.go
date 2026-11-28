package campaign

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/r2"
)

func persistCloudSourceDispatch(database *sql.DB, job *db.Job, agentVersion string) error {
	if job == nil || job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil {
		return nil
	}
	if job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return fmt.Errorf("source dispatch for job %d has no physical attempt", job.ID)
	}
	pin := job.Metadata.Source.Pin
	job.Metadata.Source.Execution = &db.JobSourceExecutionMetadata{
		SubmittedIdentityKind: db.SourceIdentityManifestV2,
		SubmittedSHA256:       pin.Hash,
		DispatchMode:          "pinned_cloud_manifest",
		IdentityKind:          db.SourceIdentityManifestV2,
		DispatchedSHA256:      pin.Hash,
		Verification:          db.SourceVerificationPending,
		AgentVersion:          agentVersion,
		RootCount:             len(pin.Roots),
	}
	return db.SetJobAttemptMetadata(database, job.ID, *job.LatestRunID, job.Metadata)
}

// CloudSourceReceiptPending reports whether this exact cloud attempt still
// needs its worker-owned source observation. Legacy attempts without the
// structured dispatch record are not reclassified by completion sync.
func CloudSourceReceiptPending(database *sql.DB, jobID, attemptID int64) (bool, error) {
	var verification string
	err := database.QueryRow(`SELECT COALESCE(json_extract(job_metadata, '$.source.execution.verification'), '')
		FROM job_attempts
		WHERE job_id = ? AND id = ?
		  AND json_extract(job_metadata, '$.source.execution.dispatch_mode') = 'pinned_cloud_manifest'`,
		jobID, attemptID).Scan(&verification)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return verification == "" || verification == db.SourceVerificationPending, nil
}

// SyncCloudSourceExecution records only positive, token-bound native receipt
// evidence. An explicit source-restore failure is negative evidence; ordinary
// completion, exit zero, and uploaded artifacts are not source evidence.
func SyncCloudSourceExecution(ctx context.Context, client *r2.Client, database *sql.DB, jobID, attemptID int64, failureReason string, observedAt time.Time) (bool, error) {
	if failureReason != db.FailureReasonSourceRestoreFailed {
		pending, err := CloudSourceReceiptPending(database, jobID, attemptID)
		if err != nil {
			return false, fmt.Errorf("read cloud source receipt state: %w", err)
		}
		if !pending {
			return false, nil
		}
		return ops.SyncAttemptSourceReceipt(ctx, client, database, jobID, attemptID)
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		return false, fmt.Errorf("load attempts for source restore failure: %w", err)
	}
	for _, attempt := range attempts {
		if attempt.ID != attemptID || attempt.Metadata == nil || attempt.Metadata.Source == nil || attempt.Metadata.Source.Execution == nil {
			continue
		}
		execution := *attempt.Metadata.Source.Execution
		if execution.DispatchMode != "pinned_cloud_manifest" {
			return false, nil
		}
		execution.VerifiedSHA256 = ""
		execution.Verification = db.SourceVerificationObjectsUnavailable
		if !observedAt.IsZero() {
			execution.VerifiedAt = observedAt.Unix()
		}
		return db.RecordAttemptSourceExecution(ctx, database, jobID, attemptID, execution)
	}
	return false, fmt.Errorf("source restore failure attempt metadata unavailable for job %d attempt %d", jobID, attemptID)
}
