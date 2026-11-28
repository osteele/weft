package campaign

import (
	"database/sql"
	"fmt"
	"strings"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/vastai"
)

// PriorAttempt captures (attempt_id, launch_id) of the source attempt that
// a move intent will supersede. Used by callers to write a cancel marker to
// the source launch's R2 grace bucket so the source agent drops the
// superseded attempt instead of running it.
type PriorAttempt struct {
	AttemptID int64
	LaunchID  int64
}

func priorAttemptFromMoveIntent(intent *db.MoveIntent) PriorAttempt {
	prev := PriorAttempt{}
	if intent == nil {
		return prev
	}
	if intent.SourceAttemptID != nil {
		prev.AttemptID = *intent.SourceAttemptID
	}
	if intent.SourceLaunchID != nil {
		prev.LaunchID = *intent.SourceLaunchID
	}
	return prev
}

func claimJobForLaunch(database *sql.DB, jobID, instanceID int64) (*db.Job, error) {
	return claimJobForLaunchWithOpts(database, jobID, instanceID, false, 0)
}

// claimJobForLaunchTransfer is the move-path counterpart: the source's
// prior claim is superseded rather than rejected with ErrJobAlreadyClaimed.
// Only callers operating under an open MoveIntent should use this.
func claimJobForLaunchTransfer(database *sql.DB, jobID, instanceID int64) (*db.Job, error) {
	return claimJobForLaunchWithOpts(database, jobID, instanceID, true, 0)
}

func claimJobForLaunchWithOpts(database *sql.DB, jobID, instanceID int64, transfer bool, retryTimeAttemptID int64) (*db.Job, error) {
	var err error
	if retryTimeAttemptID > 0 {
		if transfer {
			return nil, fmt.Errorf("retry-time authorization cannot transfer an active attempt")
		}
		err = db.ClaimJobWithRetryTimeAuthorization(database, jobID, instanceID, retryTimeAttemptID)
	} else if transfer {
		err = db.TransferJobLaunchID(database, jobID, instanceID)
	} else {
		err = db.SetJobLaunchID(database, jobID, instanceID)
	}
	if err != nil {
		return nil, fmt.Errorf("set launch_id for job %s: %w", ids.FormatJobID(jobID), err)
	}
	updatedJob, err := db.GetJobByID(database, jobID)
	if err != nil {
		return nil, fmt.Errorf("refresh job %s after cloud assignment: %w", ids.FormatJobID(jobID), err)
	}
	if updatedJob == nil {
		return nil, fmt.Errorf("refresh job %s after cloud assignment: job not found", ids.FormatJobID(jobID))
	}
	if updatedJob.LaunchID == nil || *updatedJob.LaunchID != instanceID {
		return nil, fmt.Errorf("job %s launch_id mismatch after claim: got %v, want %d", ids.FormatJobID(jobID), updatedJob.LaunchID, instanceID)
	}
	if updatedJob.LatestRunID == nil || *updatedJob.LatestRunID <= 0 {
		return nil, fmt.Errorf("job %s has invalid latest_run_id after claim: %v", ids.FormatJobID(jobID), updatedJob.LatestRunID)
	}
	return updatedJob, nil
}
func validateOfferSatisfiesLaunchJobs(group InstanceGroup, offer cloud.Offer) error {
	stats := OfferFilterStats{RawCount: 1}
	filtered, ok := applyEligibilityFilters(group, []cloud.Offer{offer}, &stats, nil, 0)
	if !ok || len(filtered) == 0 {
		constraints := FormatOfferConstraints(offerConstraintsForGroup(group, 0))
		return fmt.Errorf("offer %s does not satisfy launch group %s: %s", offer.Key(), group.GPUSpec(), stats.NoOffersDetail(constraints))
	}
	target := TargetSpecFromOffer(offer)
	for _, job := range group.Jobs {
		if job == nil {
			continue
		}
		if job.Metadata != nil && job.Metadata.CheckpointRequirement != nil {
			return fmt.Errorf("job %s requires exact allocation checkpoint admission, not a new rental", ids.FormatJobID(job.ID))
		}
		c := placement.ConstraintsFromJob(job)
		if c.GPUMemGB > 0 {
			c.GPUMemGB = vastai.StoredMemFloorGB(c.GPUClass, c.GPUMemGB)
		}
		// Offer targets do not carry host RAM, platform, runtime facts, or
		// capabilities. Check only GPU/provider/machine axes observable here.
		constraints := placement.Constraints{
			GPUClass: c.GPUClass, Provider: c.Provider, NumGPUs: c.NumGPUs,
			GPUCapacityGB: c.GPUCapacityGB, GPUMemGB: c.GPUMemGB, GPUMemMaxGB: c.GPUMemMaxGB,
			MaxComputeCap: c.MaxComputeCap, MinComputeCap: c.MinComputeCap,
			MachineAffinity: c.MachineAffinity,
		}
		verdict := placement.EvaluateEligibility(constraints, target)
		if verdict.Eligible {
			continue
		}
		reasons := verdict.Messages()
		reason := "placement compatibility mismatch"
		if len(reasons) > 0 {
			reason = strings.Join(reasons, "; ")
		}
		return fmt.Errorf("offer %s (%s %.0fGB) cannot run job %s: %s", offer.Key(), offer.GPUName, offer.GPUMemGB, ids.FormatJobID(job.ID), reason)
	}
	return nil
}
