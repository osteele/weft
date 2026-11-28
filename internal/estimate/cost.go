package estimate

import (
	"time"

	"github.com/osteele/weft/internal/db"
)

func LaunchCostSoFar(launch *db.Launch, now time.Time) float64 {
	if launch == nil {
		return 0
	}
	if now.IsZero() {
		now = time.Now()
	}
	if launch.LaunchedAt != nil && launch.CostPerHourCents > 0 {
		start := time.Unix(*launch.LaunchedAt, 0)
		end := now
		if launch.EndedAt != nil && *launch.EndedAt > 0 {
			end = time.Unix(*launch.EndedAt, 0)
		}
		if end.Before(start) {
			end = start
		}
		return end.Sub(start).Hours() * (float64(launch.CostPerHourCents) / 100.0)
	}
	if launch.ActualSpendCents > 0 {
		return float64(launch.ActualSpendCents) / 100.0
	}
	return 0
}
