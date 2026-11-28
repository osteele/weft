package narrate

import (
	"bytes"
	"encoding/json"
	"reflect"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/jobview"
)

// The daemon activity view carries the job's opaque client attributes;
// jobs without attributes omit the field.
func TestJobViewCarriesAttributes(t *testing.T) {
	attributes := map[string]string{
		"submitter":        "agent-offload",
		"review_procedure": "approval.v2",
		"model":            "claude-opus-4.6",
	}
	job := &db.Job{
		ID:       77,
		Host:     "studio",
		Project:  "augur",
		Status:   db.StatusQueued,
		Metadata: &db.JobMetadata{Attributes: attributes},
	}

	view := jobToView(t.Context(), nil, job, nil, jobview.PlacementStatus{Bucket: jobview.BucketQueued, DisplayAt: 10}, nil)
	if !reflect.DeepEqual(view.Attributes, attributes) {
		t.Fatalf("view.Attributes = %v, want %v", view.Attributes, attributes)
	}
	raw, err := json.Marshal(view)
	if err != nil {
		t.Fatalf("marshal view: %v", err)
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		t.Fatalf("decode view: %v", err)
	}
	var decoded map[string]string
	if err := json.Unmarshal(fields["attributes"], &decoded); err != nil {
		t.Fatalf("decode attributes: %v", err)
	}
	if !reflect.DeepEqual(decoded, attributes) {
		t.Fatalf("attributes = %v, want %v", decoded, attributes)
	}

	bare := jobToView(t.Context(), nil, &db.Job{ID: 78, Status: db.StatusQueued}, nil, jobview.PlacementStatus{Bucket: jobview.BucketQueued, DisplayAt: 10}, nil)
	if bare.Attributes != nil {
		t.Fatalf("attributes without metadata = %v, want nil", bare.Attributes)
	}
	raw, err = json.Marshal(bare)
	if err != nil {
		t.Fatalf("marshal bare view: %v", err)
	}
	if bytes.Contains(raw, []byte("attributes")) {
		t.Fatalf("view without attributes emitted the field: %s", raw)
	}
}
