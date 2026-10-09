package cmd

import (
	"reflect"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// A retry rebuilds the fresh attempt's metadata through
// persistentAttemptMetadata; opaque client attributes are submission facts
// and must survive it.
func TestPersistentAttemptMetadataCarriesAttributes(t *testing.T) {
	attributes := map[string]string{"submitter": "agent-review", "model": "gpt-5.2"}
	meta := &db.JobMetadata{
		Attributes: attributes,
		Source:     &db.JobSourceMetadata{Hash: "identity-hash"},
	}
	out := persistentAttemptMetadata(meta)
	if !reflect.DeepEqual(out.Attributes, attributes) {
		t.Fatalf("persistentAttemptMetadata attributes = %v, want %v", out.Attributes, attributes)
	}

	// Attributes alone keep otherwise-empty metadata from collapsing to nil:
	// a job whose only submission facts are its attributes still records them
	// on the retry attempt.
	only := &db.JobMetadata{Attributes: map[string]string{"submitter": "agent-offload"}}
	out = persistentAttemptMetadata(only)
	if out == nil {
		t.Fatal("persistentAttemptMetadata dropped attribute-only metadata")
	}
	if !reflect.DeepEqual(out.Attributes, only.Attributes) {
		t.Fatalf("attributes = %v, want %v", out.Attributes, only.Attributes)
	}

	// cloneJobMetadata deep-copies the map, so editing the clone cannot
	// detach the clone from the stored values.
	source := &db.JobMetadata{Attributes: map[string]string{"submitter": "agent-review"}}
	clone := cloneJobMetadata(source)
	clone.Attributes["submitter"] = "mutated"
	if source.Attributes["submitter"] != "agent-review" {
		t.Fatalf("clone shares the attributes map with its source: %v", source.Attributes)
	}
	if kept := persistentOrNonEmptyJobMetadata(&db.JobMetadata{Attributes: map[string]string{"k": "v"}}); kept == nil || !reflect.DeepEqual(kept.Attributes, map[string]string{"k": "v"}) {
		t.Fatal("persistentOrNonEmptyJobMetadata dropped attributes")
	}
	if dropped := persistentOrNonEmptyJobMetadata(&db.JobMetadata{}); dropped != nil {
		t.Fatalf("empty metadata = %+v, want nil", dropped)
	}
}
