package cmd

import (
	"bytes"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/spf13/cobra"
)

func writeTestFile(t *testing.T, path string, body []byte) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, body, 0o600); err != nil {
		t.Fatal(err)
	}
}

// On a machine that is both client and producer with the default Linux layout
// (appdirs.CacheDir() == ~/.cache/weft, the parent of the producer namespace),
// clearing the client cache with `artifact cache prune --apply --max-bytes 0`:
//   - removes the client body without any remote call (SSH and R2 would fail),
//   - never touches producer snapshots, manifests, or bodies earlier clients
//     left in the previous OS-cache root (which is the producer namespace here),
//   - keeps payload and system stores,
//   - keeps every lineage row's digest, attempt, and remote locator,
//
// and a later get recovers the exact recorded attempt, not a sibling retry.
func TestClientCachePruneKeepsProducerStorageAndRecoversExactAttempt(t *testing.T) {
	database, job, runID := setupCompletedCacheJob(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_DATA_HOME", filepath.Join(home, ".local", "share"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, ".cache"))
	setCacheConfig(t, -1, -1)

	producerPath := func(jobID, attempt int64, rel string) string {
		return filepath.Join(home, filepath.FromSlash(artifacts.RemoteOutputSnapshotPath(jobID, attempt, rel)[len("~/"):]))
	}
	const capturedRel = "output/result.json"
	capturedBody := []byte(`{"captured":"from the producer snapshot"}`)
	snapshot := producerPath(job.ID, runID, capturedRel)
	writeTestFile(t, snapshot, capturedBody)
	manifest := filepath.Join(home, artifacts.RemoteManifestPath(job.ID)[len("~/"):])
	writeTestFile(t, manifest, []byte(capturedRel+"\n"))
	otherSnapshot := producerPath(job.ID+1000, 1, "output/other.bin")
	writeTestFile(t, otherSnapshot, []byte("another job's completion snapshot"))

	// A client capture made from this machine's own producer snapshot.
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, capturedRel, snapshot); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
		JobID: job.ID, AttemptID: runID, Path: capturedRel, Host: "host-alpha",
		RemotePath: artifacts.RemoteOutputSnapshotPath(job.ID, runID, capturedRel), SizeBytes: int64(len(capturedBody)),
	}); err != nil {
		t.Fatal(err)
	}

	// A binding written by an earlier client, whose body lives in the
	// previous OS-cache root: here that is inside producer storage.
	const movedRel = "output/metrics.json"
	movedBody := []byte(`{"attempt":"recorded"}`)
	movedStored := artifacts.LocalAttemptStoredPath(job.ID, runID, movedRel)
	previousRoot, err := artifacts.PreviousArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	previousBody := filepath.Join(previousRoot, movedStored)
	writeTestFile(t, previousBody, movedBody)
	movedDigest := fmt.Sprintf("%x", sha256.Sum256(movedBody))
	if err := db.UpsertArtifactExact(database, db.Artifact{
		JobID: job.ID, JobRunID: &runID, Path: movedRel, StoredPath: movedStored,
		SizeBytes: int64(len(movedBody)), SHA256: movedDigest,
	}); err != nil {
		t.Fatal(err)
	}
	movedKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + movedRel
	if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
		JobID: job.ID, AttemptID: runID, Path: movedRel, R2Key: movedKey, SizeBytes: int64(len(movedBody)),
	}); err != nil {
		t.Fatal(err)
	}

	payload := legacyOutputPath(t, "payloads", "sha256", "ab", "input.tar")
	telemetry := legacyOutputPath(t, "system", "telemetry", "sha256", "cd", "raw.jsonl")
	legacyNumbered := legacyOutputPath(t, "42", "output", "stale.bin")
	writeTestFile(t, payload, []byte("named payload"))
	writeTestFile(t, telemetry, []byte("sole raw telemetry"))
	writeTestFile(t, legacyNumbered, []byte("pre-cutover client body"))

	unreachable := &remoteCallCountingStore{fakeCloudArtifactStore: &fakeCloudArtifactStore{listErr: errors.New("bucket unreachable")}}
	previousBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return unreachable }
	t.Cleanup(func() { buildArtifactR2Client = previousBuild })

	if out, err := runCachePruneApply(t, "0"); err != nil {
		t.Fatalf("client cache clear: %v (%s)", err, out)
	}
	if unreachable.calls != 0 {
		t.Fatalf("client cache clear made %d remote calls", unreachable.calls)
	}
	if _, err := os.Lstat(installedStorePath(t, job.ID, runID, capturedRel)); !os.IsNotExist(err) {
		t.Fatalf("client body not evicted: %v", err)
	}
	for path, want := range map[string]string{
		snapshot:      string(capturedBody),
		manifest:      capturedRel + "\n",
		otherSnapshot: "another job's completion snapshot",
		previousBody:  string(movedBody),
		payload:       "named payload",
		telemetry:     "sole raw telemetry",
	} {
		if got, err := os.ReadFile(path); err != nil || string(got) != want {
			t.Fatalf("%s changed by client cache maintenance: %q, %v", path, got, err)
		}
	}
	if _, err := os.Lstat(legacyNumbered); !os.IsNotExist(err) {
		t.Fatalf("legacy data-root numbered cache not discarded: %v", err)
	}
	captured, err := db.FindArtifactByRunPath(database, job.ID, &runID, capturedRel, "")
	if err != nil || captured == nil || captured.StoredPath != "" || captured.SHA256 != fmt.Sprintf("%x", sha256.Sum256(capturedBody)) {
		t.Fatalf("captured lineage after clear: %+v, %v", captured, err)
	}
	if locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runID, capturedRel); err != nil || locator == nil ||
		locator.RemotePath != artifacts.RemoteOutputSnapshotPath(job.ID, runID, capturedRel) {
		t.Fatalf("producer locator after clear: %+v, %v", locator, err)
	}
	moved, err := db.FindArtifactByRunPath(database, job.ID, &runID, movedRel, "")
	if err != nil || moved == nil || moved.StoredPath != "" || moved.SHA256 != movedDigest || moved.JobRunID == nil || *moved.JobRunID != runID {
		t.Fatalf("previous-root binding is not a plain miss: %+v, %v", moved, err)
	}

	retry, err := db.CreateAttempt(database, job.ID, "", nil, db.StatusCompleted)
	if err != nil {
		t.Fatal(err)
	}
	buildArtifactR2Client = func() cloudOutputStore {
		return &fakeCloudArtifactStore{objects: map[string][]byte{
			movedKey: movedBody,
			r2keys.JobAttemptOutputsPrefix(job.ID, retry) + movedRel: []byte(`{"attempt":"newer retry"}`),
		}}
	}
	dest := filepath.Join(t.TempDir(), "metrics.json")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })
	if err := deliverArtifactToken(&cobra.Command{}, database, job.ID, job, movedRel, false, false); err != nil {
		t.Fatalf("get after client clear: %v", err)
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, movedBody) {
		t.Fatalf("recovered %q (%v), want the recorded attempt's bytes %q", got, err, movedBody)
	}
	if got, err := os.ReadFile(previousBody); err != nil || !bytes.Equal(got, movedBody) {
		t.Fatalf("recovery touched the previous root: %q, %v", got, err)
	}
}
