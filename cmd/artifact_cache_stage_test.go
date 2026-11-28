package cmd

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
)

// The cutover discards only positive numbered job-output directories under
// the old durable data artifact root, clears the residency bindings they left
// behind, and keeps named stores, unrecognized entries, symlinks, lineage,
// attempt identity, digests, remote locators, and current cache residency.
// Dry runs change nothing; a repeated apply is a no-op.
func TestLegacyNumberedCacheDiscardPreservesNamedStoresAndLineage(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)

	write := func(path, body string) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	const legacyRel = "output/legacy.json"
	legacyBody := `{"cached":"before cutover"}`
	legacyStored := artifacts.LocalAttemptStoredPath(job.ID, runID, legacyRel)
	jobDir := strconv.FormatInt(job.ID, 10)
	write(legacyOutputPath(t, legacyStored), legacyBody)
	write(legacyOutputPath(t, "77", "output", "other.bin"), "another job's legacy body")
	kept := map[string]string{
		legacyOutputPath(t, "payloads", strings.Repeat("a", 64)):                       "submission payload",
		legacyOutputPath(t, "system", "timeseries", "sha256", strings.Repeat("b", 64)): "raw telemetry",
		legacyOutputPath(t, "backups", "weft.db.bak"):                                  "user backup",
		legacyOutputPath(t, "0", "keep"):                                               "not a positive job id",
		legacyOutputPath(t, "007", "keep"):                                             "not a canonical job id",
		legacyOutputPath(t, ".cache-evictions", "staged"):                              "unnumbered quarantine",
	}
	for path, body := range kept {
		write(path, body)
	}
	outside := filepath.Join(t.TempDir(), "outside.txt")
	write(outside, "symlink target outside the store")
	if err := os.Symlink(filepath.Dir(outside), legacyOutputPath(t, "88")); err != nil {
		t.Fatal(err)
	}

	legacyDigest := fmt.Sprintf("%x", sha256.Sum256([]byte(legacyBody)))
	if err := db.UpsertArtifactExact(database, db.Artifact{
		JobID: job.ID, JobRunID: &runID, Path: legacyRel, StoredPath: legacyStored,
		SizeBytes: int64(len(legacyBody)), SHA256: legacyDigest,
	}); err != nil {
		t.Fatal(err)
	}
	legacyKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + legacyRel
	if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
		JobID: job.ID, AttemptID: runID, Path: legacyRel, R2Key: legacyKey, SizeBytes: int64(len(legacyBody)),
	}); err != nil {
		t.Fatal(err)
	}
	currentSource := filepath.Join(t.TempDir(), "current.txt")
	write(currentSource, "captured after cutover")
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, "output/current.txt", currentSource); err != nil {
		t.Fatal(err)
	}
	current, err := db.FindArtifactByRunPath(database, job.ID, &runID, "output/current.txt", "")
	if err != nil || current == nil || current.StoredPath == "" {
		t.Fatalf("current capture: %+v, %v", current, err)
	}

	const roomy = "1000000000"
	out, err := runCachePrune(t, roomy, false)
	if err != nil || !strings.Contains(out, "would discard 2 legacy numbered cache entries") {
		t.Fatalf("dry run: %v\n%s", err, out)
	}
	if _, err := os.Stat(legacyOutputPath(t, legacyStored)); err != nil {
		t.Fatalf("dry run removed a legacy body: %v", err)
	}
	if row, _ := db.FindArtifactByRunPath(database, job.ID, &runID, legacyRel, ""); row == nil || row.StoredPath != legacyStored {
		t.Fatalf("dry run changed residency: %+v", row)
	}

	for pass := 0; pass < 2; pass++ {
		if out, err := runCachePruneApply(t, roomy); err != nil {
			t.Fatalf("apply pass %d: %v\n%s", pass, err, out)
		}
	}
	for _, gone := range []string{jobDir, "77"} {
		if _, err := os.Lstat(legacyOutputPath(t, gone)); !os.IsNotExist(err) {
			t.Fatalf("legacy numbered entry %s survived: %v", gone, err)
		}
	}
	for path, body := range kept {
		if got, err := os.ReadFile(path); err != nil || string(got) != body {
			t.Fatalf("non-cache entry %s changed: %q, %v", path, got, err)
		}
	}
	if info, err := os.Lstat(legacyOutputPath(t, "88")); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("numbered symlink was not left in place: %v", err)
	}
	if got, err := os.ReadFile(outside); err != nil || string(got) != "symlink target outside the store" {
		t.Fatalf("symlink target damaged: %q, %v", got, err)
	}
	row, err := db.FindArtifactByRunPath(database, job.ID, &runID, legacyRel, "")
	if err != nil || row == nil || row.StoredPath != "" || row.SHA256 != legacyDigest || row.SizeBytes != int64(len(legacyBody)) || row.JobRunID == nil || *row.JobRunID != runID {
		t.Fatalf("legacy lineage after discard: %+v, %v", row, err)
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runID, legacyRel)
	if err != nil || locator == nil || locator.R2Key != legacyKey {
		t.Fatalf("legacy remote locator after discard: %+v, %v", locator, err)
	}
	after, err := db.FindArtifactByRunPath(database, job.ID, &runID, "output/current.txt", "")
	if err != nil || after == nil || after.StoredPath != current.StoredPath {
		t.Fatalf("current cache residency was invalidated: %+v, %v", after, err)
	}
	if got, err := os.ReadFile(cachedBodyPath(t, after.StoredPath)); err != nil || string(got) != "captured after cutover" {
		t.Fatalf("current cache body changed: %q, %v", got, err)
	}
}

// Bodies admitted after the cutover land in the cache root, never in the
// durable data root that keeps payloads and system telemetry.
func TestCacheCaptureWritesOnlyUnderCacheRoot(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)
	source := filepath.Join(t.TempDir(), "report.txt")
	if err := os.WriteFile(source, []byte("new capture"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, "output/report.txt", source); err != nil {
		t.Fatal(err)
	}
	stored := artifacts.LocalAttemptStoredPath(job.ID, runID, "output/report.txt")
	if got, err := os.ReadFile(filepath.Join(mustArtifactCacheDir(t), stored)); err != nil || string(got) != "new capture" {
		t.Fatalf("capture missing from cache root: %q, %v", got, err)
	}
	if _, err := os.Lstat(legacyOutputPath(t, strconv.FormatInt(job.ID, 10))); !os.IsNotExist(err) {
		t.Fatalf("capture wrote a numbered entry into the durable data root: %v", err)
	}
}
