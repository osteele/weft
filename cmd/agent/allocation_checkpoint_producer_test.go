package main

import (
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
)

func TestAllocationCheckpointProducerUsesCanonicalBenchmarkTags(t *testing.T) {
	cfg := jobSequenceConfig{
		InstanceID: 731,
		R2Bucket:   "checkpoint-test",
		StartTime:  time.Now(),
		MaxTime:    time.Hour,
	}
	for _, tc := range []struct {
		name     string
		tags     []string
		accepted bool
	}{
		{"persisted benchmark", []string{db.TagBenchmark, "rental"}, true},
		{"benchmark alias", []string{"benchmark", "rental"}, true},
		{"ordinary rental", []string{"rental"}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			job := cloud.AgentJob{
				ID:                   91,
				RunID:                1,
				Tags:                 tc.tags,
				SourceManifestSHA256: strings.Repeat("a", 64),
				AllocationCheckpoint: &dataplane.AllocationCheckpointSpec{
					ArtifactPath: "forecast.json",
					HoldSeconds:  60,
				},
			}
			err := validateCheckpointProducer(job, cfg)
			if tc.accepted && err != nil {
				t.Fatalf("source-bound benchmark producer refused: %v", err)
			}
			if !tc.accepted && err == nil {
				t.Fatal("ordinary rental accepted as checkpoint producer")
			}
		})
	}
}
