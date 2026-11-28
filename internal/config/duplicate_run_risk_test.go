package config

import (
	"os"
	"path/filepath"
	"testing"
)

func TestDuplicateRunRiskPolicy(t *testing.T) {
	for _, tc := range []struct {
		name   string
		value  string
		nilCfg bool
		want   DuplicateRunRisk
	}{
		{name: "unset keeps the existing accept behavior", value: "", want: DuplicateRunRiskAccept},
		{name: "accept", value: "accept", want: DuplicateRunRiskAccept},
		{name: "avoid", value: "avoid", want: DuplicateRunRiskAvoid},
		{name: "case and spacing are ignored", value: "  Avoid ", want: DuplicateRunRiskAvoid},
		{name: "an unrecognized value avoids", value: "sometimes", want: DuplicateRunRiskAvoid},
		{name: "no configuration avoids", nilCfg: true, want: DuplicateRunRiskAvoid},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var cfg *Config
			if !tc.nilCfg {
				cfg = DefaultConfig()
				cfg.Autopilot.DuplicateRunRisk = tc.value
			}
			if got := cfg.DuplicateRunRiskPolicy(); got != tc.want {
				t.Fatalf("DuplicateRunRiskPolicy() = %q, want %q", got, tc.want)
			}
		})
	}
}

// The setting is read from the [autopilot] table of the TOML config file.
func TestLoadReadsDuplicateRunRiskFromTheAutopilotTable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(path, []byte("[autopilot]\nduplicate_run_risk = \"avoid\"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	origPath, origLegacy := configPath, legacyConfigPath
	configPath, legacyConfigPath = path, filepath.Join(t.TempDir(), "config.yaml")
	t.Cleanup(func() { configPath, legacyConfigPath = origPath, origLegacy })

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if got := cfg.DuplicateRunRiskPolicy(); got != DuplicateRunRiskAvoid {
		t.Fatalf("DuplicateRunRiskPolicy() = %q, want avoid", got)
	}
}
