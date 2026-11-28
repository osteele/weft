package logging

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCensusRejectsContradictoryMeasurements(t *testing.T) {
	path := filepath.Join(t.TempDir(), "daemon.log")
	if err := os.WriteFile(path, []byte(`{"time":"2026-11-01T00:00:00Z","level":"WARN","msg":"other warning"}`+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	base, err := ReadCensus(t.Context(), path, 10)
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name   string
		mutate func(*Census)
	}{
		{"counts_disagree", func(c *Census) { c.WarningErrorLines++ }},
		{"unsafe_identity", func(c *Census) { c.Counts[0].Subject = "https://signed.invalid/?token=private" }},
		{"negative_age", func(c *Census) { age := -1.0; c.SourceAgeSeconds = &age }},
		{"incomplete_coverage_claimed_complete", func(c *Census) { c.WindowLines++ }},
		{"unknown_size_claimed_complete", func(c *Census) { c.SourceSize = nil }},
		{"incomplete_without_diagnostic", func(c *Census) { c.Complete = false; c.Diagnostic = "" }},
		{"reversed_observed_times", func(c *Census) { earlier := c.Counts[0].First.Add(-time.Hour); c.Counts[0].Last = &earlier }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			result := base
			result.Counts = append([]CensusCount(nil), base.Counts...)
			tc.mutate(&result)
			if err := result.Validate(); err == nil {
				t.Fatalf("contradictory measurement accepted: %+v", result)
			}
		})
	}
}
