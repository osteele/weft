package cmd

import (
	"bytes"
	"encoding/json"
	"testing"
)

// The SDK sends `weft run --host-placement-intent` only when `weft version
// --json` advertises this exact capability. The strings are a cross-tool
// contract, so they are pinned literally and not through the Go constant they
// are built from.
func TestVersionJSONAdvertisesHostPlacementIntentCapability(t *testing.T) {
	var out bytes.Buffer
	if err := writeVersionJSON(&out, currentVersionInfo()); err != nil {
		t.Fatal(err)
	}
	var doc struct {
		Schema       string            `json:"schema"`
		Capabilities map[string]string `json:"capabilities"`
	}
	if err := json.Unmarshal(out.Bytes(), &doc); err != nil {
		t.Fatalf("version --json is not valid JSON: %v", err)
	}
	if doc.Schema != "weft.version.v1" {
		t.Fatalf("schema = %q; adding a capability must not change the document version", doc.Schema)
	}
	if got := doc.Capabilities["host_placement_intent"]; got != "weft.host-placement-intent/v1" {
		t.Fatalf("capabilities.host_placement_intent = %q, want weft.host-placement-intent/v1", got)
	}
}
