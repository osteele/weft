package cmd

import (
	"context"
	"database/sql"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/orchestration"
)

// attemptRelaunchOrphanedJobs resets jobs on terminal cloud instances and
// launches replacement instances for scoped unplaced cloud jobs. extraAttempts
// raises the max attempt threshold (used for manual retries to allow more tries).
// ctx is the owning request context; the relaunch's disk estimation honors its
// cancellation. It is a one-shot manual operation, so it classifies rental
// --needs readiness inline (campaign.AwaitNeeds).
func attemptRelaunchOrphanedJobs(
	ctx context.Context,
	database *sql.DB,
	cfg *config.Config,
	extraAttempts int,
	retryBudgetMultiplierByFailedInstance map[int64]float64,
	scopeJobIDs []int64,
	scopeProject string,
	restrictToReset bool,
	includeFreshUnplaced bool,
) (*campaign.RelaunchResult, error) {
	return orchestration.RelaunchOrphanedJobs(
		ctx,
		database,
		cfg,
		extraAttempts,
		retryBudgetMultiplierByFailedInstance,
		scopeJobIDs,
		scopeProject,
		restrictToReset,
		includeFreshUnplaced,
		campaign.AwaitNeeds(),
	)
}
