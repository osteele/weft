package cmd

import (
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
)

// isolateArtifactStores gives a test private durable-data and output-cache
// roots. Job-output bodies live under XDG_CACHE_HOME, so isolating
// XDG_DATA_HOME alone would let tests share (or touch a real) output cache.
func isolateArtifactStores(t *testing.T) {
	t.Helper()
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
}

// mustArtifactCacheDir returns the central job-output cache root.
func mustArtifactCacheDir(t *testing.T) string {
	t.Helper()
	root, err := artifacts.ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	return root
}

// cachedBodyPath resolves a stored_path binding the way readers do.
func cachedBodyPath(t *testing.T, stored string) string {
	t.Helper()
	path, err := artifacts.LocalCachePathFromStored(stored)
	if err != nil {
		t.Fatal(err)
	}
	return path
}

// legacyOutputPath is a path under the pre-cutover durable data artifact root.
func legacyOutputPath(t *testing.T, parts ...string) string {
	t.Helper()
	root, err := artifacts.LocalArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	return filepath.Join(append([]string{root}, parts...)...)
}
