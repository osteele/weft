package cmd

import (
	"bytes"
	"encoding/json"
	"testing"

	"github.com/osteele/weft/internal/db/migrations"
	"github.com/osteele/weft/internal/opsqueue"
)

// The JSON document is what other tools match a build against: it must carry
// the stamped revision verbatim, the binary's compatibility facts, and must
// not claim a clean tree when the build recorded no VCS state.
func TestVersionJSONContract(t *testing.T) {
	for _, tc := range []struct {
		stamp   string
		stamped bool
	}{
		{"e98ef5dccdf3db6937c7cbd4e6e3fac98a7bed51", true},
		{"dev", false},
	} {
		prev := Version
		Version = tc.stamp
		var out bytes.Buffer
		err := writeVersionJSON(&out, currentVersionInfo())
		Version = prev
		if err != nil {
			t.Fatal(err)
		}
		var doc map[string]any
		if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
			t.Fatalf("not JSON: %v\n%s", err, out.String())
		}
		if doc["schema"] != versionJSONSchema || doc["source_revision"] != tc.stamp || doc["stamped"] != tc.stamped {
			t.Fatalf("identity fields = %v", doc)
		}
		if doc["database_schema_target"] != float64(migrations.Target()) || doc["queue_protocol_version"] != float64(opsqueue.QueueProtocolVersion) {
			t.Fatalf("compatibility fields = %v", doc)
		}
		if modified, ok := doc["source_modified"]; ok && modified != true && modified != false {
			t.Fatalf("source_modified must be a boolean when present, got %v", modified)
		}
	}
}
