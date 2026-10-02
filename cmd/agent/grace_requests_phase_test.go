package main

import "testing"

func TestGraceSourceUpdateUsesStagingBeforeStarted(t *testing.T) {
	if got := sourceUpdatePhase(42, "sources_extracting:0/1"); got != "staging:42" {
		t.Fatalf("source update phase = %q, want staging:42 before .started", got)
	}
	if got := sourceUpdatePhase(0, "sources_extracting:0/1"); got != "sources_extracting:0/1" {
		t.Fatalf("multi-job source update phase = %q", got)
	}
}
