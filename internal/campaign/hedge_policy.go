package campaign

import (
	"math"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/placement"
)

// hedgeGroupEligible requires the submitter's explicit permission to duplicate
// every command. A global spending policy cannot authorize duplicate effects.
func hedgeGroupEligible(group InstanceGroup) bool {
	if len(group.Jobs) == 0 {
		return false
	}
	for _, job := range group.Jobs {
		if job == nil || !job.HasTag("hedge-safe") {
			return false
		}
	}
	return true
}

func hedgeMachineKey(offer cloud.Offer) string {
	machine := strings.TrimSpace(offer.MachineID)
	if offer.Provider == "" || machine == "" {
		return ""
	}
	return string(offer.Provider) + ":" + machine
}

func hedgeOfferEligible(h config.HedgeConfig, offer cloud.Offer) bool {
	h = h.WithDefaults()
	if !h.Enabled || h.Validate() != nil || hedgeMachineKey(offer) == "" || strings.TrimSpace(offer.GPUName) == "" {
		return false
	}
	if offer.CostPerHour <= 0 || math.IsNaN(offer.CostPerHour) || math.IsInf(offer.CostPerHour, 0) || offer.CostPerHour > h.MaxCostPerHour {
		return false
	}
	for _, class := range h.ExcludedGPUClasses {
		if placement.ParseGPUConstraint(class).MatchesGPUFullName(offer.GPUName) {
			return false
		}
	}
	return true
}

// hedgeStartupDeadline authorizes the whole cohort's speculative instance
// time, including the primary. Reserve the offers and this deadline before
// provider create; a failed launch does not replenish its reservation.
func hedgeStartupDeadline(h config.HedgeConfig, offers []cloud.Offer, now time.Time) time.Time {
	h = h.WithDefaults()
	if !h.Enabled || h.Validate() != nil || len(offers) == 0 || len(offers) > h.Count {
		return now
	}
	var hourly float64
	for i, offer := range offers {
		if !hedgeOfferEligible(h, offer) {
			return now
		}
		// At most three candidates: a linear scan avoids allocating a set.
		for _, prior := range offers[:i] {
			if prior.Provider == offer.Provider && strings.TrimSpace(prior.MachineID) == strings.TrimSpace(offer.MachineID) {
				return now
			}
		}
		hourly += offer.CostPerHour
	}
	if math.IsInf(hourly, 0) {
		return now
	}
	window := time.Duration(h.MaxStartupMinutes) * time.Minute
	budgetHours := h.MaxSpeculativeCost / hourly
	if budgetHours < window.Hours() {
		window = time.Duration(budgetHours * float64(time.Hour))
	}
	// Wire deadlines have second resolution. Rounding down keeps the
	// authorization within the budget, including subsecond remainders.
	return now.Add(window).Truncate(time.Second)
}
