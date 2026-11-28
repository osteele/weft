package config

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

func TestProviderEnabledForDiscoveryLegacyDefault(t *testing.T) {
	cfg := DefaultConfig()
	if !cfg.ProviderEnabledForDiscovery(cloud.ProviderVastai) {
		t.Fatal("Vast.ai should be active when no providers are explicitly configured")
	}
	if cfg.ProviderEnabledForDiscovery(cloud.ProviderRunpod) {
		t.Fatal("RunPod should not be active by default")
	}
}

func TestProviderEnabledForDiscoveryExplicitRunpodDisablesVastaiFallback(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Runpod.Enabled = Bool(true)

	if cfg.ProviderEnabledForDiscovery(cloud.ProviderVastai) {
		t.Fatal("Vast.ai fallback should be disabled once providers are explicit")
	}
	if !cfg.ProviderEnabledForDiscovery(cloud.ProviderRunpod) {
		t.Fatal("RunPod should be active when explicitly enabled")
	}
}

func TestProviderEnabledForDiscoveryExplicitDisableOnlyDisablesAll(t *testing.T) {
	cfg := DefaultConfig()
	cfg.Vastai.Enabled = Bool(false)

	if cfg.ProviderEnabledForDiscovery(cloud.ProviderVastai) {
		t.Fatal("Vast.ai should be disabled when explicitly false")
	}
	if cfg.ProviderEnabledForDiscovery(cloud.ProviderRunpod) {
		t.Fatal("RunPod should remain inactive when unset and providers are explicit")
	}
}

func TestProviderMaxRuntime(t *testing.T) {
	cases := []struct {
		name     string
		cfg      *Config
		provider cloud.Provider
		want     time.Duration
		wantErr  bool
	}{
		{"nil config", nil, cloud.ProviderVastai, 0, false},
		{"unset", &Config{}, cloud.ProviderVastai, 0, false},
		{"vastai", &Config{Vastai: VastaiConfig{MaxRuntime: "4h"}}, cloud.ProviderVastai, 4 * time.Hour, false},
		{"runpod", &Config{Runpod: RunpodConfig{MaxRuntime: "90m"}}, cloud.ProviderRunpod, 90 * time.Minute, false},
		{"provider without setting", &Config{Vastai: VastaiConfig{MaxRuntime: "4h"}}, cloud.ProviderRunpod, 0, false},
		{"blank is unset", &Config{Vastai: VastaiConfig{MaxRuntime: "  "}}, cloud.ProviderVastai, 0, false},
		{"malformed vastai", &Config{Vastai: VastaiConfig{MaxRuntime: "four hours"}}, cloud.ProviderVastai, 0, true},
		{"malformed runpod", &Config{Runpod: RunpodConfig{MaxRuntime: "4"}}, cloud.ProviderRunpod, 0, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.cfg.ProviderMaxRuntime(tc.provider)
			if tc.wantErr {
				if err == nil {
					t.Fatalf("ProviderMaxRuntime(%v) = %v, want error", tc.provider, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("ProviderMaxRuntime(%v): %v", tc.provider, err)
			}
			if got != tc.want {
				t.Errorf("ProviderMaxRuntime(%v) = %v, want %v", tc.provider, got, tc.want)
			}
		})
	}
}
