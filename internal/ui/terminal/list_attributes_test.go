package terminal

import (
	"bytes"
	"encoding/json"
	"slices"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// Job-list JSON output must carry the opaque client attributes column as a
// JSON object — {} when the job has none — and the default JSON layout must
// include it while the default text table does not.
func TestPrintJobsJSONAttributes(t *testing.T) {
	jobs := []*db.Job{
		{
			ID:       42,
			Status:   db.StatusRunning,
			Metadata: &db.JobMetadata{Attributes: map[string]string{"submitter": "agent-review", "model": "gpt-5.2"}},
		},
		{
			ID:       43,
			Status:   db.StatusQueued,
			Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Hash: "h"}},
		},
		{
			ID: 44,
		},
	}

	cols, err := resolveColumns(nil, defaultJSONColumnKeys)
	if err != nil {
		t.Fatalf("resolveColumns: %v", err)
	}
	var buf bytes.Buffer
	if err := printJobsJSON(&buf, jobs, cols); err != nil {
		t.Fatalf("printJobsJSON: %v", err)
	}

	var records []map[string]any
	if err := json.Unmarshal(buf.Bytes(), &records); err != nil {
		t.Fatalf("invalid JSON output: %v\n%s", err, buf.String())
	}

	first, ok := records[0]["attributes"].(map[string]any)
	if !ok {
		t.Fatalf("attributes = %#v, want object", records[0]["attributes"])
	}
	if len(first) != 2 || first["submitter"] != "agent-review" || first["model"] != "gpt-5.2" {
		t.Fatalf("attributes = %v", first)
	}
	for _, index := range []int{1, 2} {
		empty, ok := records[index]["attributes"].(map[string]any)
		if !ok {
			t.Fatalf("job %d attributes = %#v, want object", jobs[index].ID, records[index]["attributes"])
		}
		if len(empty) != 0 {
			t.Fatalf("job %d attributes = %v, want {}", jobs[index].ID, empty)
		}
	}
}

func TestAttributesColumnDefaults(t *testing.T) {
	if !slices.Contains(defaultJSONColumnKeys, "attributes") {
		t.Fatal("attributes is missing from defaultJSONColumnKeys")
	}
	if slices.Contains(defaultTableColumnKeys, "attributes") {
		t.Fatal("attributes must not join the default text table")
	}
	if slices.Contains(defaultTSVColumnKeys, "attributes") {
		t.Fatal("attributes must not join the default TSV columns")
	}
	cols, err := resolveColumns([]string{"attributes"}, nil)
	if err != nil {
		t.Fatalf("resolveColumns(attributes): %v", err)
	}
	if len(cols) != 1 || cols[0].key != "attributes" {
		t.Fatalf("resolved columns = %+v", cols)
	}
	job := &db.Job{Metadata: &db.JobMetadata{Attributes: map[string]string{"b": "2", "a": "1"}}}
	if got, want := cols[0].value(job), "a=1,b=2"; got != want {
		t.Fatalf("text value = %q, want %q", got, want)
	}
	if got := cols[0].value(&db.Job{}); got != "" {
		t.Fatalf("empty text value = %q, want empty", got)
	}
}

func TestAttributesColumnAvailableForTableOptIn(t *testing.T) {
	// The table presentation resolves its own defs; the attributes column
	// exists so --columns attributes works, without joining the default
	// table layout.
	m := columnDefMap(false)
	if _, ok := m["attributes"]; !ok {
		t.Fatal("attributes column missing from table column defs")
	}
}
