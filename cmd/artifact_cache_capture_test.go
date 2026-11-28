package cmd

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

// captureCloudArt builds a resolved cloud artifact whose bytes live in store.
func captureCloudArt(jobID, runID int64, rel string, body []byte) (resolvedArtifact, *fakeCloudArtifactStore) {
	key := r2keys.JobAttemptOutputsPrefix(jobID, runID) + rel
	art := resolvedArtifact{
		RelPath: rel, RunID: &runID, Source: artifactSourceCloud,
		SizeBytes: int64(len(body)), sizeKnown: true,
		cloudFile: &runner.OutputFile{RelPath: rel, R2Key: key, SizeBytes: int64(len(body))},
	}
	return art, &fakeCloudArtifactStore{objects: map[string][]byte{key: body}}
}

// A successful optional capture stages through the cache root's owned
// staging registry, publishes the verified bytes whole at their stored path,
// binds lineage and the remote locator, and leaves the registry empty.
func TestCloudCapturePublishesThroughOwnedStaging(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, 64)
	database, job, runID := setupCompletedCacheJob(t)
	const rel = "output/captured.json"
	body := []byte(`{"captured":true}`)
	art, store := captureCloudArt(job.ID, runID, rel, body)

	dest := filepath.Join(t.TempDir(), "captured.json")
	if err := deliverCloudArtifactAndCache(remoteDeliveryCommand(), database, store, job, art, dest); err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("delivered bytes: %q, %v", got, err)
	}
	stored := artifacts.LocalAttemptStoredPath(job.ID, runID, rel)
	row, err := db.FindArtifactByExactStoredPath(database, job.ID, &runID, stored)
	if err != nil || row == nil || row.StoredPath != stored ||
		row.SHA256 != fmt.Sprintf("%x", sha256.Sum256(body)) || row.SizeBytes != int64(len(body)) {
		t.Fatalf("lineage row = %+v, %v", row, err)
	}
	if got, err := os.ReadFile(filepath.Join(mustArtifactCacheDir(t), stored)); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("cache body: %q, %v", got, err)
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runID, rel)
	if err != nil || locator == nil || locator.R2Key != r2keys.JobAttemptOutputsPrefix(job.ID, runID)+rel {
		t.Fatalf("remote locator = %+v, %v", locator, err)
	}
	staging := filepath.Join(mustArtifactCacheDir(t), "staging")
	if entries, err := os.ReadDir(staging); err == nil && len(entries) != 0 {
		t.Fatalf("successful capture left staging entries: %v", entries)
	}
}

// Write-ahead lineage: when publication cannot complete, the verified bytes
// are still bound to their stored path (row plus remote locator) while
// nothing unregistered lands in the numbered cache tree and the owned stage
// is released. The requested bytes are delivered either way.
func TestCloudCapturePublishFailureLeavesBoundLineage(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, 64)
	database, job, runID := setupCompletedCacheJob(t)
	const rel = "output/write-ahead.json"
	body := []byte(`{"final":true}`)
	art, store := captureCloudArt(job.ID, runID, rel, body)
	stored := artifacts.LocalAttemptStoredPath(job.ID, runID, rel)
	cachePath := filepath.Join(mustArtifactCacheDir(t), stored)
	previous := []byte("previous incremental bytes")
	if err := os.MkdirAll(filepath.Dir(cachePath), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(cachePath, previous, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertArtifactExact(database, db.Artifact{
		JobID: job.ID, JobRunID: &runID, Path: rel, StoredPath: stored,
		SizeBytes: int64(len(previous)), SHA256: fmt.Sprintf("%x", sha256.Sum256(previous)),
	}); err != nil {
		t.Fatal(err)
	}

	publish := publishArtifactCacheTemp
	t.Cleanup(func() { publishArtifactCacheTemp = publish })
	publishArtifactCacheTemp = func(staged, destination string) error {
		if _, err := os.Stat(staged); err != nil {
			t.Errorf("publication ran without staged bytes: %v", err)
		}
		return errors.New("simulated interruption before rename")
	}
	dest := filepath.Join(t.TempDir(), "write-ahead.json")
	if err := deliverCloudArtifactAndCache(remoteDeliveryCommand(), database, store, job, art, dest); err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("delivered bytes: %q, %v", got, err)
	}
	row, err := db.FindArtifactByExactStoredPath(database, job.ID, &runID, stored)
	if err != nil || row == nil || row.StoredPath != stored ||
		row.SHA256 != fmt.Sprintf("%x", sha256.Sum256(body)) || row.SizeBytes != int64(len(body)) {
		t.Fatalf("write-ahead row = %+v, %v", row, err)
	}
	if locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runID, rel); err != nil || locator == nil {
		t.Fatalf("write-ahead locator = %+v, %v", locator, err)
	}
	if _, err := os.Lstat(filepath.Join(mustArtifactCacheDir(t), stored)); !os.IsNotExist(err) {
		t.Fatalf("failed publication materialized a body: %v", err)
	}
	staging := filepath.Join(mustArtifactCacheDir(t), "staging")
	if entries, err := os.ReadDir(staging); err == nil && len(entries) != 0 {
		t.Fatalf("interrupted publication left staging entries: %v", entries)
	}
}

// A capture interrupted hard enough to skip every cleanup leaves exactly the
// documented crash state: leased staging bytes whose owner is gone, and a
// bound row whose body never became resident. Native prune reclaims the
// staged bytes and clears the stale binding while keeping lineage, digest,
// and the exact-attempt locator, and a later delivery recovers and re-binds.
func TestInterruptedCaptureWriteAheadStateRecoversNatively(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)
	const rel = "output/crash.json"
	body := []byte(`{"verified":"final bytes"}`)
	stored := artifacts.LocalAttemptStoredPath(job.ID, runID, rel)
	digest := fmt.Sprintf("%x", sha256.Sum256(body))
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	if err := db.UpsertArtifactExact(database, db.Artifact{
		JobID: job.ID, JobRunID: &runID, Path: rel, StoredPath: stored,
		SizeBytes: int64(len(body)), SHA256: digest,
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
		JobID: job.ID, AttemptID: runID, Path: rel, R2Key: key, SizeBytes: int64(len(body)),
	}); err != nil {
		t.Fatal(err)
	}
	staging := filepath.Join(mustArtifactCacheDir(t), "staging")
	if err := os.MkdirAll(staging, 0o700); err != nil {
		t.Fatal(err)
	}
	stageBody := filepath.Join(staging, "c-abandoned12")
	if err := os.WriteFile(stageBody, body, 0o600); err != nil {
		t.Fatal(err)
	}
	lease := map[string]any{"version": 1, "kind": "cache-capture", "pid": 4242, "host": "gone", "created_unix": time.Now().Add(-time.Hour).Unix()}
	leaseData, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(stageBody+".lease", leaseData, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(stageBody+".lease", time.Now().Add(-time.Hour), time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(mustArtifactCacheDir(t), stored)); !os.IsNotExist(err) {
		t.Fatalf("crash state unexpectedly resident: %v", err)
	}

	out, err := runCachePrune(t, "1000000000", false)
	if err != nil {
		t.Fatalf("dry run: %v\n%s", err, out)
	}
	if _, err := os.Lstat(stageBody); err != nil {
		t.Fatalf("dry run removed a staged capture: %v", err)
	}

	if out, err := runCachePruneApply(t, "1000000000"); err != nil {
		t.Fatalf("apply: %v\n%s", err, out)
	}
	for _, gone := range []string{stageBody, stageBody + ".lease"} {
		if _, err := os.Lstat(gone); !os.IsNotExist(err) {
			t.Fatalf("abandoned stage %s survived: %v", gone, err)
		}
	}
	row, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
	if err != nil || row == nil || row.StoredPath != "" || row.SHA256 != digest || row.SizeBytes != int64(len(body)) {
		t.Fatalf("lineage after recovery = %+v, %v", row, err)
	}
	if locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runID, rel); err != nil || locator == nil || locator.R2Key != key {
		t.Fatalf("locator after recovery = %+v, %v", locator, err)
	}

	art, store := captureCloudArt(job.ID, runID, rel, body)
	dest := filepath.Join(t.TempDir(), "crash.json")
	if err := deliverCloudArtifactAndCache(remoteDeliveryCommand(), database, store, job, art, dest); err != nil {
		t.Fatalf("re-delivery: %v", err)
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("recovered bytes: %q, %v", got, err)
	}
	rebound, err := db.FindArtifactByExactStoredPath(database, job.ID, &runID, stored)
	if err != nil || rebound == nil || rebound.StoredPath != stored || rebound.SHA256 != digest {
		t.Fatalf("re-bound row = %+v, %v", rebound, err)
	}
	if got, err := os.ReadFile(filepath.Join(mustArtifactCacheDir(t), stored)); err != nil || !bytes.Equal(got, body) {
		t.Fatalf("re-published body: %q, %v", got, err)
	}
	if entries, err := os.ReadDir(staging); err != nil || len(entries) != 0 {
		t.Fatalf("staging after re-delivery: %v, %v", entries, err)
	}
}

// Native prune reclaims interrupted captures while it keeps preserving
// unknown content: the legacy anonymous capture temporaries beside final
// cache paths, stray unregistered files in the numbered trees, and a live
// capture's held lease all survive an applied prune.
func TestCachePruneReclaimsAbandonedStageAndKeepsUnknownAndLiveContent(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)
	root := mustArtifactCacheDir(t)

	const keptRel = "output/kept.bin"
	keptBody := []byte("registered resident body")
	stored := artifacts.LocalAttemptStoredPath(job.ID, runID, keptRel)
	resident := filepath.Join(root, stored)
	writeTestFile(t, resident, keptBody)
	if err := db.UpsertArtifactExact(database, db.Artifact{
		JobID: job.ID, JobRunID: &runID, Path: keptRel, StoredPath: stored,
		SizeBytes: int64(len(keptBody)), SHA256: fmt.Sprintf("%x", sha256.Sum256(keptBody)),
	}); err != nil {
		t.Fatal(err)
	}

	// The evidence shape: an anonymous capture temporary stranded beside a
	// final cache path by an interrupted capture of an earlier client.
	legacyTemp := filepath.Join(filepath.Dir(resident), ".weft-publication-source-20261113-boat-r1.json.capture-3733406077")
	writeTestFile(t, legacyTemp, []byte("unregistered interrupted capture"))
	// A stray unregistered file in another job's numbered tree.
	stray := filepath.Join(root, fmt.Sprintf("%d", job.ID+1), "output", "stray.bin")
	writeTestFile(t, stray, []byte("unregistered stray"))

	// A NEW interrupted capture: leased staging bytes whose owner is gone.
	staging := filepath.Join(root, "staging")
	if err := os.MkdirAll(staging, 0o700); err != nil {
		t.Fatal(err)
	}
	stageBody := filepath.Join(staging, "c-deadbeef01")
	writeTestFile(t, stageBody, []byte("interrupted new capture"))
	lease := map[string]any{"version": 1, "kind": "cache-capture", "pid": 4242, "created_unix": time.Now().Add(-time.Hour).Unix()}
	leaseData, err := json.Marshal(lease)
	if err != nil {
		t.Fatal(err)
	}
	writeTestFile(t, stageBody+".lease", leaseData)
	if err := os.Chtimes(stageBody+".lease", time.Now().Add(-time.Hour), time.Now().Add(-time.Hour)); err != nil {
		t.Fatal(err)
	}

	// A live capture holds its lease across the prune.
	live, liveBody, err := beginArtifactCacheStage()
	if err != nil {
		t.Fatal(err)
	}
	defer live.Release()
	if _, err := liveBody.Write([]byte("still streaming")); err != nil {
		t.Fatal(err)
	}
	if err := liveBody.Close(); err != nil {
		t.Fatal(err)
	}

	out, err := runCachePrune(t, "1000000000", false)
	if err != nil {
		t.Fatalf("dry run: %v\n%s", err, out)
	}
	if out, err := runCachePruneApply(t, "1000000000"); err != nil {
		t.Fatalf("apply: %v\n%s", err, out)
	}
	if _, err := os.Lstat(stageBody); !os.IsNotExist(err) {
		t.Fatalf("abandoned stage survived: %v", err)
	}
	if got, err := os.ReadFile(legacyTemp); err != nil || string(got) != "unregistered interrupted capture" {
		t.Fatalf("legacy anonymous capture temporary was removed: %q, %v", got, err)
	}
	if got, err := os.ReadFile(stray); err != nil || string(got) != "unregistered stray" {
		t.Fatalf("unregistered numbered-tree file was removed: %q, %v", got, err)
	}
	if got, err := os.ReadFile(resident); err != nil || !bytes.Equal(got, keptBody) {
		t.Fatalf("resident body disturbed: %q, %v", got, err)
	}
	if row, err := db.FindArtifactByExactStoredPath(database, job.ID, &runID, stored); err != nil || row == nil || row.StoredPath != stored {
		t.Fatalf("resident binding disturbed: %+v, %v", row, err)
	}
	if got, err := os.ReadFile(live.Path); err != nil || string(got) != "still streaming" {
		t.Fatalf("live capture disturbed by prune: %q, %v", got, err)
	}
}
