package cmd

import (
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestCloneJobMetadataIsolatesAttributeEdits(t *testing.T) {
	source := &db.JobMetadata{Attributes: map[string]string{"submitter": "agent-review"}}
	clone := cloneJobMetadata(source)
	clone.Attributes["submitter"] = "mutated"
	if source.Attributes["submitter"] != "agent-review" {
		t.Fatalf("clone shares the attributes map with its source: %v", source.Attributes)
	}
}
