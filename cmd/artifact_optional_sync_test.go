package cmd

import (
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/r2keys"
)

func optionalSyncFixture(t *testing.T) *strings.Builder {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
	t.Setenv("XDG_DATA_HOME", filepath.Join(home, "data"))
	var warnings strings.Builder
	previous := syncOutputWarnf
	syncOutputWarnf = func(format string, args ...any) { fmt.Fprintf(&warnings, format, args...) }
	t.Cleanup(func() { syncOutputWarnf = previous })
	return &warnings
}

// wb394: an optional declaration the producer never wrote must not be reported
// as a declared artifact that could not be resolved, while the present
// required file is still registered.
func TestCloudArtifactSyncSkipsAbsentOptionalDeclaration(t *testing.T) {
	warnings := optionalSyncFixture(t)
	database, job, runID := setupCompletedCacheJob(t)
	const present, aux = "output/model.txt", "logs/vllm_server.log"
	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(
			`{"artifacts":[{"path":"` + present + `"},{"path":"` + aux + `","optional":true}]}`),
		prefix + present: []byte("weights"),
	}}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)

	if err != nil {
		t.Fatalf("sync failed for an absent optional declaration: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("result = %+v, want the present file registered", result)
	}
	if strings.Contains(warnings.String(), aux) {
		t.Fatalf("absent optional declaration was reported as unresolved: %s", warnings.String())
	}
}

// The same absence on a required declaration is still reported.
func TestCloudArtifactSyncStillReportsAbsentRequiredDeclaration(t *testing.T) {
	warnings := optionalSyncFixture(t)
	database, job, runID := setupCompletedCacheJob(t)
	const present, aux = "output/model.txt", "logs/vllm_server.log"
	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(
			`{"artifacts":[{"path":"` + present + `"},{"path":"` + aux + `"}]}`),
		prefix + present: []byte("weights"),
	}}

	if _, err := syncCloudJobArtifactsWithStore(database, store, job); err != nil {
		t.Fatalf("sync = %v, want a warning only while the other artifact registered", err)
	}
	if !strings.Contains(warnings.String(), aux) {
		t.Fatalf("missing required declaration was not reported; warnings = %q", warnings.String())
	}
}
