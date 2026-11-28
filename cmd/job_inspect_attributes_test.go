package cmd

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// `weft job inspect --json` includes the job's opaque client attributes;
// jobs without attributes omit the field.
func TestJobInspectJSONIncludesAttributes(t *testing.T) {
	database := db.SetupTestDB(t)
	const jobID = int64(1901)
	if _, err := database.Exec(`INSERT INTO jobs (id, command, working_dir, created_at) VALUES (?, 'true', '/tmp', 1)`, jobID); err != nil {
		t.Fatal(err)
	}
	attributes := map[string]string{"submitter": "agent-review", "review_procedure": "approval.v2"}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Attributes: attributes}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}

	rec, err := loadNormalizedJobRecord(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(rec.Attributes, attributes) {
		t.Fatalf("inspect attributes = %v, want %v", rec.Attributes, attributes)
	}
	data, err := json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	got, ok := decoded["attributes"].(map[string]any)
	if !ok {
		t.Fatalf("inspect JSON attributes = %#v, want object", decoded["attributes"])
	}
	if got["submitter"] != "agent-review" {
		t.Fatalf("inspect JSON attributes = %v", got)
	}

	// A job without attributes omits the field entirely.
	const bareID = int64(1902)
	if _, err := database.Exec(`INSERT INTO jobs (id, command, working_dir, created_at) VALUES (?, 'true', '/tmp', 1)`, bareID); err != nil {
		t.Fatal(err)
	}
	rec, err = loadNormalizedJobRecord(database, bareID)
	if err != nil {
		t.Fatal(err)
	}
	if rec.Attributes != nil {
		t.Fatalf("attributes = %v, want nil", rec.Attributes)
	}
	data, err = json.Marshal(rec)
	if err != nil {
		t.Fatal(err)
	}
	var bare map[string]any
	if err := json.Unmarshal(data, &bare); err != nil {
		t.Fatal(err)
	}
	if _, present := bare["attributes"]; present {
		t.Fatalf("inspect JSON emitted empty attributes: %s", data)
	}
}
