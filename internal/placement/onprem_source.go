package placement

import (
	"context"
	"database/sql"
	"errors"

	"github.com/osteele/weft/internal/r2"
)

// OnPremSource implements CandidateSource for on-prem inventory hosts.
// When Metrics is set, those pre-collected metrics are used instead of
// probing hosts via SSH, avoiding redundant network calls when placing
// multiple jobs in a single cycle.
type OnPremSource struct {
	Metrics  map[string]*HostMetrics
	R2Client *r2.Client
}

func (s *OnPremSource) Collect(ctx context.Context, db *sql.DB, constraints Constraints, predict JobPredictor) ([]Candidate, error) {
	result, err := placeOnPremWithMetricsAndR2(ctx, db, constraints, predict, s.Metrics, s.R2Client)
	if err != nil {
		if errors.Is(err, ErrNoEligibleHost) || errors.Is(err, ErrNoReachableHost) {
			return nil, nil // no candidates, not an error
		}
		return nil, err
	}
	c := MakeCandidateFromOnPrem(result)
	return []Candidate{c}, nil
}
