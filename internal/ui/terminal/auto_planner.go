package terminal

import (
	"context"
	"database/sql"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

func buildAutoPlacementPlan(
	ctx context.Context,
	database *sql.DB,
	cfg *config.Config,
	jobs []*db.Job,
	reusable []campaign.InstanceCapacity,
) (campaign.AutoPlacementPlan, error) {
	if cfg == nil {
		var err error
		cfg, err = config.Load()
		if err != nil {
			return campaign.AutoPlacementPlan{}, err
		}
	}
	clients, err := buildCloudClients(cfg)
	if err != nil {
		// Planner can still make reuse decisions without cloud offers.
		clients = nil
	}
	predCfg := buildPredictorConfig(cfg)
	overheadModel := buildOverheadModel(database)
	survivalModel := buildSurvivalModel(database)
	return campaign.BuildAutoPlacementPlan(
		ctx,
		database,
		cfg,
		clients,
		jobs,
		reusable,
		&predCfg,
		overheadModel,
		survivalModel,
		0,
	)
}
