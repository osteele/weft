package main

import (
	"os"
	"path/filepath"
	"testing"
)

// The real cleanup consumer cannot delete a live physical tree merely because
// publication drained; safe sibling cleanup must still proceed.
func TestPhysicalFenceCampaignCleanupKeepsOnlyUnsafeTree(t *testing.T) {
	base := t.TempDir()
	unsafe := filepath.Join(base, "uncertain")
	safe := filepath.Join(base, "sibling")
	for _, dir := range []string{unsafe, safe} {
		if err := os.MkdirAll(filepath.Join(dir, "project"), 0700); err != nil {
			t.Fatal(err)
		}
	}
	m := &bgWorkManager{attemptRoots: map[string]struct{}{unsafe: {}, safe: {}}, workdirs: map[string]struct{}{filepath.Join(unsafe, "project"): {}, filepath.Join(safe, "project"): {}}}
	m.FencePhysicalAttempt(41, unsafe)
	if !m.PhysicalWorkdirUnsafe(filepath.Join(unsafe, "project")) || m.PhysicalWorkdirUnsafe(filepath.Join(safe, "project")) || !m.PhysicalJobUnsafe(41) || m.PhysicalJobUnsafe(42) {
		t.Fatal("physical fence leaked or missing")
	}
	m.CleanupWorkdirs()
	if _, err := os.Stat(filepath.Join(unsafe, "project")); err != nil {
		t.Fatalf("unsafe tree removed: %v", err)
	}
	if _, err := os.Stat(safe); !os.IsNotExist(err) {
		t.Fatalf("safe sibling not cleaned: %v", err)
	}
}
