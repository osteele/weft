package config

import (
	"testing"
)

func TestHedgeConfigRejectsUnboundedSettings(t *testing.T) {
	for _, tc := range []struct {
		name string
		body string
	}{
		{"one launch", "count = 1"},
		{"excess fanout", "count = 4"},
		{"negative count", "count = -1"},
		{"negative rate", "max_cost_per_hour = -1.0"},
		{"nan rate", "max_cost_per_hour = nan"},
		{"infinite rate", "max_cost_per_hour = inf"},
		{"negative budget", "max_speculative_cost = -1.0"},
		{"nan budget", "max_speculative_cost = nan"},
		{"infinite budget", "max_speculative_cost = inf"},
		{"negative window", "max_startup_minutes = -1"},
		{"overflow window", "max_startup_minutes = 9223372036854775807"},
		{"empty GPU exclusion", "excluded_gpu_classes = [\" \"]"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := loadTOMLConfig(t, "[campaign.hedge]\nenabled = true\n"+tc.body+"\n")
			if err == nil {
				t.Fatal("invalid hedge settings were accepted")
			}
		})
	}
}

func TestHedgeConfigZeroLimitsRemainBounded(t *testing.T) {
	cfg, err := loadTOMLConfig(t, "[campaign.hedge]\nenabled = true\ncount = 0\nmax_cost_per_hour = 0.0\nmax_speculative_cost = 0.0\nmax_startup_minutes = 0\n")
	if err != nil {
		t.Fatal(err)
	}
	h := cfg.Campaign.Hedge.WithDefaults()
	if !h.Enabled || h.Count < 2 || h.Count > 3 || h.MaxCostPerHour <= 0 || h.MaxSpeculativeCost <= 0 || h.MaxStartupMinutes <= 0 {
		t.Fatalf("zero-valued limits created unbounded policy: %+v", h)
	}
}
