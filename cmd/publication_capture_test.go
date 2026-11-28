package cmd

import (
	"testing"

	"github.com/osteele/weft/internal/db"
)

// TestMergePublicationCaptureTokens pins the token handoff: supplied external
// original-origin proofs join the native capture references in order without
// changing what the native capture actually established. An empty token is a
// usage error rather than an empty proof, and old packet or root names are
// never silently promoted into evidence.
func TestMergePublicationCaptureTokens(t *testing.T) {
	native := &db.PublicationAdmissionMetadata{
		OriginsKnown: true,
		Captures:     []db.PublicationCaptureRef{{Token: "native-capture"}},
	}
	merged, err := mergePublicationCaptureTokens(native, []string{"external-original"})
	if err != nil {
		t.Fatalf("merge: %v", err)
	}
	if !merged.OriginsKnown {
		t.Fatal("adding external evidence erased complete native provenance")
	}

	// Unknown or mixed completeness stays unknown: tokens supplied without a
	// complete native capture declare origins but must never manufacture an
	// empty known set.
	onlySupplied, err := mergePublicationCaptureTokens(nil, []string{"external-original"})
	if err != nil {
		t.Fatalf("merge without native captures: %v", err)
	}
	if onlySupplied.OriginsKnown {
		t.Fatalf("supplied-only = %+v; declared external origins cannot establish missing native closure coverage", onlySupplied)
	}

	// A native capture that never declared completeness stays unknown even
	// alongside valid external proofs.
	incomplete := &db.PublicationAdmissionMetadata{
		OriginsKnown: false,
		Captures:     []db.PublicationCaptureRef{{Token: "native-capture"}},
	}
	mixed, err := mergePublicationCaptureTokens(incomplete, []string{"external-original"})
	if err != nil {
		t.Fatalf("merge with incomplete native capture: %v", err)
	}
	if mixed.OriginsKnown {
		t.Fatalf("mixed completeness = %+v, must stay unknown", mixed)
	}

	if _, err := mergePublicationCaptureTokens(native, []string{"  "}); err == nil {
		t.Fatal("an empty capture token was accepted")
	}
}
