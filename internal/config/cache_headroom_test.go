package config

import "testing"

func TestArtifactCacheReserveRejectsNegativeAndAllowsOptOut(t *testing.T) {
	value := int64(-1)
	cfg := &Config{}
	cfg.Data.ArtifactCacheMinFreeBytes = &value
	if _, err := cfg.ArtifactCacheMinFreeBytes(); err == nil {
		t.Fatal("negative free-space reserve accepted")
	}
	value = 0
	if got, err := cfg.ArtifactCacheMinFreeBytes(); err != nil || got != 0 {
		t.Fatalf("explicit reserve opt-out refused: %d %v", got, err)
	}
}
