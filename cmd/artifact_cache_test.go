package cmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2resolve"
	"github.com/spf13/cobra"
)

// countingCloudArtifactStore records body reads so tests can prove that
// metadata-first registration never transferred bytes.
type countingCloudArtifactStore struct {
	*fakeCloudArtifactStore
	readerCalls int
}

func (s *countingCloudArtifactStore) GetObjectReader(ctx context.Context, key string) (io.ReadCloser, error) {
	s.readerCalls++
	return s.fakeCloudArtifactStore.GetObjectReader(ctx, key)
}

// setupCompletedCacheJob creates a cloud launch job whose attempt is closed,
// without inventing a publication report for the legacy byte-proof tests.
func setupCompletedCacheJob(t *testing.T) (*sql.DB, *db.Job, int64) {
	t.Helper()
	database, job := setupLaunchArtifactJobWithDB(t)
	if err := db.CloseAttempt(database, job.ID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}
	job, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job == nil || job.LatestRunID == nil {
		t.Fatalf("completed job has no attempt: %+v", job)
	}
	if !db.IsTerminalStatus(job.Status) {
		t.Fatalf("job status %q is not terminal after CloseAttempt", job.Status)
	}
	return database, job, *job.LatestRunID
}

// setCacheConfig writes a weft config with explicit cache limits so tests can
// exercise the large/unknown-size boundary without gigabyte bodies. A
// negative value leaves the setting at its default.
func setCacheConfig(t *testing.T, maxBytes, maxEntry int64) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "config", "weft")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	cfg := "[data]\n"
	if maxEntry >= 0 {
		cfg += fmt.Sprintf("artifact_cache_max_entry_bytes = %d\n", maxEntry)
	}
	if maxBytes >= 0 {
		cfg += fmt.Sprintf("artifact_cache_max_bytes = %d\n", maxBytes)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.toml"), []byte(cfg), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("XDG_CONFIG_HOME", filepath.Dir(dir))
	t.Cleanup(config.SetConfigPathsForTesting(filepath.Join(dir, "config.toml"), ""))
}

// runCachePrune uses the real planner against the test's on-disk database.
// apply is deliberately explicit so the default dry-run cannot be confused
// with a mutating invocation.
func runCachePrune(t *testing.T, target string, apply bool) (string, error) {
	t.Helper()
	database, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	var output bytes.Buffer
	command := &cobra.Command{}
	command.SetContext(context.Background())
	command.SetOut(&output)
	command.SetErr(&output)
	value, err := strconv.ParseInt(target, 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	err = pruneArtifactCache(command, database, value, apply, 0)
	return output.String(), err
}
func runCachePruneApply(t *testing.T, target string) (string, error) {
	t.Helper()
	return runCachePrune(t, target, true)
}

func installedStorePath(t *testing.T, jobID, runID int64, relPath string) string {
	t.Helper()
	return filepath.Join(mustArtifactCacheDir(t), artifacts.LocalAttemptStoredPath(jobID, runID, relPath))
}

func TestSyncManifestRegistersLargeOutputsMetadataFirst(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, 1024)
	database, job, runID := setupCompletedCacheJob(t)

	const rel = "output/big/checkpoint.pt"
	body := bytes.Repeat([]byte("k"), 4096)
	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	store := &countingCloudArtifactStore{fakeCloudArtifactStore: &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"path":"` + rel + `"}]}`),
			prefix + rel: body,
		},
	}}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
	}
	if result.Added != 1 || result.Downloaded != 0 {
		t.Fatalf("sync = %+v, want one registration and zero downloads", result)
	}
	if store.readerCalls != 0 {
		t.Fatalf("metadata-first registration read the body %d time(s)", store.readerCalls)
	}

	rows, err := db.ListArtifactsByRun(database, runID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("artifact rows = %+v, %v", rows, err)
	}
	row := rows[0]
	if row.Path != rel {
		t.Fatalf("registered path = %q, want %q", row.Path, rel)
	}
	if row.SizeBytes != int64(len(body)) {
		t.Fatalf("registered size = %d, want %d", row.SizeBytes, len(body))
	}
	if row.SHA256 != "" {
		t.Fatalf("registered digest = %q, want empty (never fabricated)", row.SHA256)
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runID, rel)
	if err != nil || locator == nil {
		t.Fatalf("remote locator = %+v, %v", locator, err)
	}
	if locator.R2Key != prefix+rel {
		t.Fatalf("locator key = %q, want %q", locator.R2Key, prefix+rel)
	}
	if _, err := os.Stat(installedStorePath(t, job.ID, runID, rel)); !os.IsNotExist(err) {
		t.Fatalf("metadata-first registration materialized bytes: %v", err)
	}

	// An explicit get recovers the recorded attempt's exact bytes on demand,
	// without creating a second central cache copy of the large body.
	dest := filepath.Join(t.TempDir(), "checkpoint.pt")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	if err := deliverArtifactToken(&cobra.Command{}, database, job.ID, job, rel, false, false); err != nil {
		t.Fatalf("explicit get after metadata registration: %v", err)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Fatal("on-demand fetch returned different bytes than the registered attempt")
	}
	if _, err := os.Stat(installedStorePath(t, job.ID, runID, rel)); !os.IsNotExist(err) {
		t.Fatalf("explicit large fetch created a second central cache copy: %v", err)
	}
}

func TestSyncBoundarySmallCachedLargeRegistered(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, 1024)
	database, job, runID := setupCompletedCacheJob(t)

	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	store := &countingCloudArtifactStore{fakeCloudArtifactStore: &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"path":"output/summary.json"},{"path":"output/big/state.bin"}]}`),
			prefix + "output/summary.json":                   []byte(`{"ok":true}`),
			prefix + "output/big/state.bin":                  bytes.Repeat([]byte("s"), 4096),
		},
	}}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
	}
	if result.Added != 2 || result.Downloaded != 1 {
		t.Fatalf("sync = %+v, want one download and one metadata registration", result)
	}

	smallPath := installedStorePath(t, job.ID, runID, "output/summary.json")
	info, err := os.Stat(smallPath)
	if err != nil {
		t.Fatalf("small output was not cached: %v", err)
	}
	if info.Size() != int64(len(`{"ok":true}`)) {
		t.Fatalf("cached small output size = %d", info.Size())
	}
	if _, err := os.Stat(installedStorePath(t, job.ID, runID, "output/big/state.bin")); !os.IsNotExist(err) {
		t.Fatal("over-limit output was materialized by automatic sync")
	}
	if store.readerCalls != 1 {
		t.Fatalf("body reads = %d, want exactly the small transfer", store.readerCalls)
	}
}

// A metadata-only sync must still maintain previously registered cache bytes:
// otherwise a full cache cannot make progress until another body is admitted.
func TestSyncMetadataOnlyReclaimsVerifiedResidentCopy(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 1, 0)
	database, job, runID := setupCompletedCacheJob(t)

	const oldRel = "output/old.txt"
	oldBody := []byte("older")
	source := filepath.Join(t.TempDir(), "old.txt")
	if err := os.WriteFile(source, oldBody, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, oldRel, source); err != nil {
		t.Fatal(err)
	}
	oldPath := installedStorePath(t, job.ID, runID, oldRel)
	oldKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + oldRel
	if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
		JobID: job.ID, AttemptID: runID, Path: oldRel, R2Key: oldKey, SizeBytes: int64(len(oldBody)),
	}); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(oldPath); err != nil || !bytes.Equal(got, oldBody) {
		t.Fatalf("old resident fixture: %q, %v", got, err)
	}

	const largeRel = "output/large.bin"
	largeBody := []byte("too large for admission")
	largeKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + largeRel
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"path":"output/large.bin"}]}`),
		oldKey: oldBody, largeKey: largeBody,
	}}
	previous := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = previous })
	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("metadata-only sync: %v", err)
	}
	if result.Added != 1 || result.Downloaded != 0 {
		t.Fatalf("metadata-only sync result: %+v", result)
	}
	row, err := db.FindArtifactByRunPath(database, job.ID, &runID, largeRel, "")
	if err != nil || row == nil || row.SizeBytes != int64(len(largeBody)) || row.StoredPath != "" {
		t.Fatalf("new declaration lineage: %+v, %v", row, err)
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runID, largeRel)
	if err != nil || locator == nil || locator.R2Key != largeKey {
		t.Fatalf("new exact-attempt locator: %+v, %v", locator, err)
	}
	if _, err := os.Stat(installedStorePath(t, job.ID, runID, largeRel)); !os.IsNotExist(err) {
		t.Fatalf("large metadata-only declaration gained cache bytes: %v", err)
	}
	if _, err := os.Stat(oldPath); !os.IsNotExist(err) {
		t.Fatalf("verified old resident bytes were not reclaimed by sync: %v", err)
	}
	oldRow, err := db.FindArtifactByRunPath(database, job.ID, &runID, oldRel, "")
	if err != nil || oldRow == nil || oldRow.SHA256 != fmt.Sprintf("%x", sha256.Sum256(oldBody)) || oldRow.StoredPath != "" {
		t.Fatalf("evicted old lineage: %+v, %v", oldRow, err)
	}
}

func TestSyncUnknownSizeRegistersMetadataOnly(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, 1024)
	database, job, runID := setupCompletedCacheJob(t)

	const rel = "output/unknown-size.bin"
	prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	key := prefix + rel
	store := &countingCloudArtifactStore{fakeCloudArtifactStore: &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"path":"` + rel + `"}]}`),
			key: bytes.Repeat([]byte("u"), 4096),
		},
		listObjectsByPrefix: map[string][]r2.ObjectInfo{
			key: {{Key: key, SizeBytes: -1}},
		},
	}}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
	}
	if result.Added != 1 || result.Downloaded != 0 {
		t.Fatalf("sync = %+v, want metadata-only registration", result)
	}
	if store.readerCalls != 0 {
		t.Fatalf("size-unknown body was read %d time(s)", store.readerCalls)
	}
	rows, err := db.ListArtifactsByRun(database, runID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("artifact rows = %+v, %v", rows, err)
	}
	if rows[0].SizeBytes != -1 {
		t.Fatalf("unknown size recorded as %d, want -1 (never a small/zero-size entry)", rows[0].SizeBytes)
	}
}

func TestPruneLegacyAttemptWithoutPublicationReportEvicted(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)

	body := []byte("historical checkpoint written before publication reports existed")
	digest := fmt.Sprintf("%x", sha256.Sum256(body))
	source := filepath.Join(t.TempDir(), "checkpoint.bin")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, "output/checkpoint.bin", source); err != nil {
		t.Fatal(err)
	}
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/checkpoint.bin"
	store := &fakeCloudArtifactStore{objects: map[string][]byte{key: body}}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	// No publication report was ever observed for this legacy attempt:
	// GetAttemptPublicationState derives an unknown, sequence-less state.
	publication, err := db.GetAttemptPublicationState(database, runID)
	if err != nil {
		t.Fatalf("GetAttemptPublicationState: %v", err)
	}
	if publication == nil || publication.Sequence > 0 {
		t.Fatalf("expected a derived sequence-less report, got %+v", publication)
	}

	out, err := runCachePruneApply(t, "0")
	if err != nil {
		t.Fatalf("verified prune of legacy copy: %v (%s)", err, out)
	}

	local := installedStorePath(t, job.ID, runID, "output/checkpoint.bin")
	if _, err := os.Stat(local); !os.IsNotExist(err) {
		t.Fatalf("verified legacy copy was not evicted: %v", err)
	}
	// Lineage survives byte removal.
	rows, err := db.ListArtifactsByRun(database, runID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("lineage rows after eviction = %+v, %v", rows, err)
	}
	if rows[0].SHA256 != digest {
		t.Fatalf("lineage digest changed during eviction: %q", rows[0].SHA256)
	}
}

// remoteCallCountingStore counts every remote operation. Cache eviction must
// make none: cached client bytes are disposable, so remote state is neither a
// prerequisite nor a reason to keep them.
type remoteCallCountingStore struct {
	*fakeCloudArtifactStore
	calls int
}

func (s *remoteCallCountingStore) ListObjects(ctx context.Context, prefix string) ([]r2.ObjectInfo, error) {
	s.calls++
	return s.fakeCloudArtifactStore.ListObjects(ctx, prefix)
}

func (s *remoteCallCountingStore) ObjectExists(ctx context.Context, key string) (bool, error) {
	s.calls++
	return s.fakeCloudArtifactStore.ObjectExists(ctx, key)
}

func (s *remoteCallCountingStore) ObjectSize(ctx context.Context, key string) (int64, error) {
	s.calls++
	return s.fakeCloudArtifactStore.ObjectSize(ctx, key)
}

func (s *remoteCallCountingStore) DownloadObjectToWriterWithIdleTimeout(ctx context.Context, key string, dst io.Writer, idle time.Duration) (int64, error) {
	s.calls++
	return s.fakeCloudArtifactStore.DownloadObjectToWriterWithIdleTimeout(ctx, key, dst, idle)
}

func (s *remoteCallCountingStore) DownloadObjectToFileWithIdleTimeout(ctx context.Context, key, path string, idle time.Duration) (int64, error) {
	s.calls++
	return s.fakeCloudArtifactStore.DownloadObjectToFileWithIdleTimeout(ctx, key, path, idle)
}

// Eviction depends on no remote evidence: a missing locator, an unreachable
// bucket, a locally changed body, an unsettled publication report, and a
// nonterminal producer are all evicted without a single R2 call, and only
// residency is cleared (lineage, digest, attempt, and locators survive).
func TestPruneEvictsDisposableBodiesWithoutRemoteEvidence(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)
	store := &remoteCallCountingStore{fakeCloudArtifactStore: &fakeCloudArtifactStore{listErr: errors.New("bucket unreachable")}}
	previous := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = previous })

	bodies := map[string][]byte{
		"output/no-locator.txt": []byte("no remote locator was ever recorded"),
		"output/recorded.txt":   []byte("recorded locator, unreachable bucket"),
		"output/changed.txt":    []byte("bytes captured before a local edit"),
	}
	digests := make(map[string]string)
	for rel, body := range bodies {
		source := filepath.Join(t.TempDir(), filepath.Base(rel))
		if err := os.WriteFile(source, body, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
			t.Fatal(err)
		}
		digests[rel] = fmt.Sprintf("%x", sha256.Sum256(body))
	}
	recordedKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/recorded.txt"
	if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
		JobID: job.ID, AttemptID: runID, Path: "output/recorded.txt", R2Key: recordedKey, SizeBytes: int64(len(bodies["output/recorded.txt"])),
	}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(installedStorePath(t, job.ID, runID, "output/changed.txt"), []byte("edited in the cache"), 0o644); err != nil {
		t.Fatal(err)
	}
	sequence := time.Now().Unix()
	if _, err := db.UpsertAttemptPublicationState(database, &db.AttemptPublicationState{
		AttemptID: runID, JobID: job.ID, Sequence: sequence, ObservedAt: sequence,
		ExecutionState:         db.PublicationExecutionPending,
		RequiredArtifactsState: db.PublicationStatePending,
		DrainState:             db.PublicationStatePending,
	}); err != nil {
		t.Fatal(err)
	}
	// A newer running attempt makes the producer nonterminal.
	if _, err := db.CreateAttempt(database, job.ID, "", nil, db.StatusRunning); err != nil {
		t.Fatal(err)
	}

	if out, err := runCachePruneApply(t, "0"); err != nil {
		t.Fatalf("disposable eviction: %v (%s)", err, out)
	}
	if store.calls != 0 {
		t.Fatalf("cache eviction made %d remote calls", store.calls)
	}
	for rel := range bodies {
		if _, err := os.Lstat(installedStorePath(t, job.ID, runID, rel)); !os.IsNotExist(err) {
			t.Fatalf("%s was not evicted: %v", rel, err)
		}
		row, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
		if err != nil || row == nil || row.StoredPath != "" || row.SHA256 != digests[rel] || row.JobRunID == nil || *row.JobRunID != runID {
			t.Fatalf("%s lineage after eviction: %+v, %v", rel, row, err)
		}
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runID, "output/recorded.txt")
	if err != nil || locator == nil || locator.R2Key != recordedKey {
		t.Fatalf("recorded locator lost by eviction: %+v, %v", locator, err)
	}
	if resident, err := db.ArtifactCacheResidentBytes(database); err != nil || resident != 0 {
		t.Fatalf("resident bytes after eviction: %d, %v", resident, err)
	}
}

func TestPruneBudgetEvictsLRUFirstAndReportsRetained(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)

	store := &fakeCloudArtifactStore{objects: map[string][]byte{}}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	install := func(rel, body string) string {
		t.Helper()
		source := filepath.Join(t.TempDir(), strings.ReplaceAll(rel, "/", "_"))
		if err := os.WriteFile(source, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
			t.Fatal(err)
		}
		store.objects[r2keys.JobAttemptOutputsPrefix(job.ID, runID)+rel] = []byte(body)
		return installedStorePath(t, job.ID, runID, rel)
	}
	oldestBody := strings.Repeat("o", 200)
	newestBody := strings.Repeat("n", 200)
	oldest := install("output/old.json", oldestBody)
	newest := install("output/new.json", newestBody)
	if err := db.RecordArtifactCacheAccess(database, fmt.Sprintf("%x", sha256.Sum256([]byte(newestBody))), time.Now().Unix()); err != nil {
		t.Fatal(err)
	}

	// Dry-run previews but does not evict, even over budget.
	if out, err := runCachePrune(t, "200", false); err != nil {
		t.Fatalf("dry-run prune: %v (%s)", err, out)
	}
	for _, p := range []string{oldest, newest} {
		if _, err := os.Stat(p); err != nil {
			t.Fatalf("dry-run evicted %s: %v", p, err)
		}
	}

	out, err := runCachePruneApply(t, "200")
	if err != nil {
		t.Fatalf("apply prune: %v (%s)", err, out)
	}
	if _, err := os.Stat(oldest); !os.IsNotExist(err) {
		t.Fatalf("least-recently-used copy was not evicted: %v", err)
	}
	if _, err := os.Stat(newest); err != nil {
		t.Fatalf("recently used copy was evicted: %v", err)
	}
	// Lineage is never cleared to reclaim bytes.
	rows, err := db.ListArtifactsByRun(database, runID)
	if err != nil || len(rows) != 2 {
		t.Fatalf("lineage rows must survive eviction: %+v, %v", rows, err)
	}
}

func TestPruneConcurrentReplacementRetainsBytes(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)

	body := []byte("state to be replaced concurrently")
	digest := fmt.Sprintf("%x", sha256.Sum256(body))
	source := filepath.Join(t.TempDir(), "state.bin")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, "output/state.bin", source); err != nil {
		t.Fatal(err)
	}
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/state.bin": body,
	}}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	local := installedStorePath(t, job.ID, runID, "output/state.bin")
	files, err := artifactCacheInventory(database)
	if err != nil {
		t.Fatal(err)
	}
	var verified *artifactCacheFile
	for i := range files {
		if files[i].sha == digest {
			verified = &files[i]
		}
	}
	if verified == nil {
		t.Fatalf("planned group missing from inventory: %+v", files)
	}

	// A concurrent writer replaces the file with different content and a new
	// inode before eviction runs. The re-derived current state must refuse.
	replacement := []byte("replacement bytes with different identity")
	replacementPath := filepath.Join(t.TempDir(), "replacement")
	if err := os.WriteFile(replacementPath, replacement, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(replacementPath, local); err != nil {
		t.Fatal(err)
	}
	current, err := artifactCacheInventory(database)
	if err != nil {
		t.Fatal(err)
	}
	now := &artifactCacheFile{}
	for i := range current {
		if current[i].sha == digest && len(current[i].paths) == 1 && current[i].paths[0] == local {
			now = &current[i]
		}
	}
	root := mustArtifactCacheDir(t)
	if _, err := evictArtifactCacheFile(root, database, *verified, *now); err == nil {
		t.Fatal("eviction accepted a concurrently replaced file")
	}
	got, err := os.ReadFile(local)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, replacement) {
		t.Fatal("eviction damaged the concurrently written bytes")
	}
}

func TestPruneRefusesNonRegularCacheEntries(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)

	body := []byte("victim")
	source := filepath.Join(t.TempDir(), "victim.txt")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, "output/victim.txt", source); err != nil {
		t.Fatal(err)
	}
	local := installedStorePath(t, job.ID, runID, "output/victim.txt")
	outside := filepath.Join(t.TempDir(), "outside.txt")
	if err := os.WriteFile(outside, []byte("external bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A path escape via symlink must never be followed for eviction.
	if err := os.Remove(local); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, local); err != nil {
		t.Fatal(err)
	}

	out, err := runCachePruneApply(t, "0")
	if err == nil {
		t.Fatalf("prune did not report the non-regular cache entry: %s", out)
	}
	if _, err := os.Stat(outside); err != nil {
		t.Fatalf("symlink target outside the store was damaged: %v", err)
	}
	if info, err := os.Lstat(local); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("symlinked cache entry changed: %v", err)
	}
}

func TestCacheDirectoryRetentionDoesNotBlockVerifiedFileEviction(t *testing.T) {
	for _, mode := range []string{"manual", "automatic"} {
		t.Run(mode, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			setCacheConfig(t, 1, 0)
			database, job, runID := setupCompletedCacheJob(t)
			const treeRel = "output/tree"
			const leafRel = treeRel + "/leaf.bin"
			const fileRel = "output/separate.bin"
			leafBody, noteBody, fileBody := []byte("sole directory member"), []byte("directory notes"), []byte("verified separate file")
			treeSource := t.TempDir()
			for name, body := range map[string][]byte{"leaf.bin": leafBody, "notes.bin": noteBody} {
				if err := os.WriteFile(filepath.Join(treeSource, name), body, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, treeRel, treeSource); err != nil {
				t.Fatal(err)
			}
			tree, err := db.FindArtifactByRunPath(database, job.ID, &runID, treeRel, "")
			if err != nil {
				t.Fatal(err)
			}
			leafStored := filepath.Join(tree.StoredPath, "leaf.bin")
			if err := db.UpsertArtifactExact(database, db.Artifact{
				JobID: job.ID, JobRunID: &runID, Path: leafRel, StoredPath: leafStored,
				SizeBytes: int64(len(leafBody)), SHA256: fmt.Sprintf("%x", sha256.Sum256(leafBody)),
			}); err != nil {
				t.Fatal(err)
			}
			fileSource := filepath.Join(t.TempDir(), "separate.bin")
			if err := os.WriteFile(fileSource, fileBody, 0o600); err != nil {
				t.Fatal(err)
			}
			if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, fileRel, fileSource); err != nil {
				t.Fatal(err)
			}
			store := &fakeCloudArtifactStore{objects: map[string][]byte{}}
			for rel, body := range map[string][]byte{fileRel: fileBody, leafRel: leafBody} {
				key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
				store.objects[key] = body
				if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
					JobID: job.ID, AttemptID: runID, Path: rel, R2Key: key, SizeBytes: int64(len(body)),
				}); err != nil {
					t.Fatal(err)
				}
			}
			previousBuild, previousJSON := buildArtifactR2Client, artifactCacheJSON
			buildArtifactR2Client = func() cloudOutputStore { return store }
			artifactCacheJSON = true
			t.Cleanup(func() { buildArtifactR2Client, artifactCacheJSON = previousBuild, previousJSON })
			var status bytes.Buffer
			statusCommand := &cobra.Command{}
			statusCommand.SetOut(&status)
			if err := runArtifactCacheStatus(statusCommand, nil); err != nil {
				t.Fatalf("legal directory made status fail: %v", err)
			}
			var observed struct {
				ResidentBytes int64 `json:"resident_bytes"`
			}
			if err := json.Unmarshal(status.Bytes(), &observed); err != nil {
				t.Fatal(err)
			}
			if want := int64(len(leafBody) + len(noteBody) + len(fileBody)); observed.ResidentBytes != want {
				t.Fatalf("mixed directory/file residency = %d, want %d", observed.ResidentBytes, want)
			}
			if mode == "manual" {
				if output, err := runCachePruneApply(t, "0"); err == nil {
					t.Fatalf("protected directory was not reported: %s", output)
				}
			} else {
				_ = enforceArtifactCacheBudget(database)
			}
			if _, err := os.Stat(installedStorePath(t, job.ID, runID, fileRel)); !os.IsNotExist(err) {
				t.Fatalf("unrelated verified file was not evicted: %v", err)
			}
			treePath := installedStorePath(t, job.ID, runID, treeRel)
			for name, body := range map[string][]byte{"leaf.bin": leafBody, "notes.bin": noteBody} {
				if got, err := os.ReadFile(filepath.Join(treePath, name)); err != nil || !bytes.Equal(got, body) {
					t.Fatalf("protected directory member %s changed: %q, %v", name, got, err)
				}
			}
			for rel, wantStored := range map[string]string{treeRel: tree.StoredPath, leafRel: leafStored, fileRel: ""} {
				row, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
				if err != nil || row == nil || row.StoredPath != wantStored || row.JobRunID == nil || *row.JobRunID != runID {
					t.Fatalf("post-prune physical lineage %s: %+v, %v", rel, row, err)
				}
			}
		})
	}
}

func TestGetAfterEvictionRefetchesRecordedAttempt(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)

	// A superseded attempt uploaded different bytes for the same logical path.
	staleRun, err := db.CreateAttempt(database, job.ID, "", nil, db.StatusCompleted)
	if err != nil {
		t.Fatal(err)
	}

	const rel = "output/attempt-sensitive.json"
	winnerBody := []byte(`{"attempt":"recorded"}`)
	staleBody := []byte(`{"attempt":"superseded"}`)
	source := filepath.Join(t.TempDir(), "attempt-sensitive.json")
	if err := os.WriteFile(source, winnerBody, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
		t.Fatal(err)
	}
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel:    winnerBody,
		r2keys.JobAttemptOutputsPrefix(job.ID, staleRun) + rel: staleBody,
	}}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	if out, err := runCachePruneApply(t, "0"); err != nil {
		t.Fatalf("verified eviction before recovery: %v (%s)", err, out)
	}
	local := installedStorePath(t, job.ID, runID, rel)
	if _, err := os.Stat(local); !os.IsNotExist(err) {
		t.Fatalf("eviction did not remove the cached copy: %v", err)
	}

	dest := filepath.Join(t.TempDir(), "recovered.json")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })
	if err := deliverArtifactToken(&cobra.Command{}, database, job.ID, job, rel, false, false); err != nil {
		t.Fatalf("get after eviction: %v", err)
	}
	got, err := os.ReadFile(dest)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, winnerBody) {
		t.Fatalf("cache miss recovered %q, want the recorded attempt's bytes %q", got, winnerBody)
	}
	// The small recovered report is admitted again, so a follow-up get serves
	// from the cache without another transfer.
	if _, err := os.Stat(local); err != nil {
		t.Fatalf("recovered small report was not admitted to the cache: %v", err)
	}
}

func TestAutomaticPruneUsesRegisteredCandidatesWithoutWalkingUnrelatedOutputs(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 1, 1024)
	database, job, runID := setupCompletedCacheJob(t)
	body := []byte("small verified registered output")
	source := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	rel := "output/bounded.txt"
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
		t.Fatal(err)
	}
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{JobID: job.ID, AttemptID: runID, Path: rel, R2Key: key, SizeBytes: int64(len(body))}); err != nil {
		t.Fatal(err)
	}
	unrelated := filepath.Join(mustArtifactCacheDir(t), "999", "output")
	if err := os.MkdirAll(unrelated, 0o755); err != nil {
		t.Fatal(err)
	}
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("outside"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(unrelated, "escape")); err != nil {
		t.Fatal(err)
	}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return &fakeCloudArtifactStore{objects: map[string][]byte{key: body}} }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	command := &cobra.Command{}
	command.SetContext(context.Background())
	command.SetOut(io.Discard)
	command.SetErr(io.Discard)
	if err := pruneArtifactCache(command, database, 0, true, 1); err != nil {
		t.Fatalf("bounded prune inspected unrelated output: %v", err)
	}
	if _, err := os.Stat(installedStorePath(t, job.ID, runID, rel)); !os.IsNotExist(err) {
		t.Fatalf("registered copy not evicted: %v", err)
	}
	if got, err := os.ReadFile(outside); err != nil || string(got) != "outside" {
		t.Fatalf("unrelated path damaged: %q, %v", got, err)
	}
}

func TestPruneSharedStoredFilePreservesBothLogicalReferences(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)
	body := []byte("two aliases, one resident file")
	source := filepath.Join(t.TempDir(), "shared")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	rel := "output/shared.txt"
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
		t.Fatal(err)
	}
	rows, err := db.ListArtifactsByRun(database, runID)
	if err != nil || len(rows) != 1 {
		t.Fatalf("original lineage: %+v, %v", rows, err)
	}
	if err := db.UpsertArtifact(database, db.Artifact{JobID: job.ID, JobRunID: &runID, Name: "alias", Path: rel, StoredPath: rows[0].StoredPath, SizeBytes: int64(len(body)), SHA256: rows[0].SHA256}); err != nil {
		t.Fatal(err)
	}
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return &fakeCloudArtifactStore{objects: map[string][]byte{key: body}} }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	if out, err := runCachePruneApply(t, "0"); err != nil {
		t.Fatalf("shared verified prune: %v (%s)", err, out)
	}
	rows, err = db.ListArtifactsByRun(database, runID)
	if err != nil || len(rows) != 2 {
		t.Fatalf("logical aliases lost: %+v, %v", rows, err)
	}
	for _, row := range rows {
		if row.StoredPath != "" || row.SHA256 == "" || row.Path != rel {
			t.Fatalf("alias lost identity: %+v", row)
		}
	}
	bytes, err := db.ArtifactCacheResidentBytes(database)
	if err != nil || bytes != 0 {
		t.Fatalf("resident bytes after shared eviction: %d, %v", bytes, err)
	}
}

func TestPruneCommandDefaultsToDryRunBeforeApply(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 1, -1)
	database, job, runID := setupCompletedCacheJob(t)
	source := filepath.Join(t.TempDir(), "source")
	body := []byte("dry run must not remove this")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	rel := "output/dry-run.txt"
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
		t.Fatal(err)
	}
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return &fakeCloudArtifactStore{objects: map[string][]byte{key: body}} }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	originalApply := artifactCacheApply
	artifactCacheApply = false
	t.Cleanup(func() { artifactCacheApply = originalApply })
	var output bytes.Buffer
	command := &cobra.Command{}
	command.SetContext(context.Background())
	command.SetOut(&output)
	command.SetErr(&output)
	if err := runArtifactCachePrune(command, nil); err != nil {
		t.Fatalf("default prune: %v (%s)", err, output.String())
	}
	local := installedStorePath(t, job.ID, runID, rel)
	if _, err := os.Stat(local); err != nil {
		t.Fatalf("default prune changed resident bytes: %v", err)
	}
	if out, err := runCachePruneApply(t, "0"); err != nil {
		t.Fatalf("explicit apply: %v (%s)", err, out)
	}
	if _, err := os.Stat(local); !os.IsNotExist(err) {
		t.Fatalf("apply did not evict verified copy: %v", err)
	}
}

// The OS may purge the whole cache directory without telling Weft. A get
// then treats the recorded binding as a miss, clears only residency, and
// recovers the row's exact physical attempt, never a newer retry's bytes.
func TestOSEvictedCacheBodyRecoversExactAttemptNotNewestRetry(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setCacheConfig(t, -1, 0) // deliver on recovery without re-admitting a body
	database, job, runID := setupCompletedCacheJob(t)
	const rel = "output/result.json"
	recordedBody := []byte(`{"attempt":"recorded"}`)
	source := filepath.Join(t.TempDir(), "result.json")
	if err := os.WriteFile(source, recordedBody, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
		t.Fatal(err)
	}
	retry, err := db.CreateAttempt(database, job.ID, "", nil, db.StatusCompleted)
	if err != nil {
		t.Fatal(err)
	}
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel: recordedBody,
		r2keys.JobAttemptOutputsPrefix(job.ID, retry) + rel: []byte(`{"attempt":"newest retry"}`),
	}}
	previous := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = previous })

	if err := os.RemoveAll(mustArtifactCacheDir(t)); err != nil {
		t.Fatal(err)
	}
	dest := filepath.Join(t.TempDir(), "result.json")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })
	if err := deliverArtifactToken(&cobra.Command{}, database, job.ID, job, rel, false, false); err != nil {
		t.Fatalf("get after OS eviction: %v", err)
	}
	if got, err := os.ReadFile(dest); err != nil || !bytes.Equal(got, recordedBody) {
		t.Fatalf("recovered %q (%v), want the recorded attempt's bytes %q", got, err, recordedBody)
	}
	row, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
	if err != nil || row == nil || row.StoredPath != "" || row.SHA256 != fmt.Sprintf("%x", sha256.Sum256(recordedBody)) || row.JobRunID == nil || *row.JobRunID != runID {
		t.Fatalf("lineage after OS-evicted recovery: %+v, %v", row, err)
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runID, rel)
	if err != nil || locator == nil || locator.R2Key != r2keys.JobAttemptOutputsPrefix(job.ID, runID)+rel {
		t.Fatalf("exact-attempt locator after recovery: %+v, %v", locator, err)
	}
}

// When the body is gone and R2 cannot be observed, the result is an error
// carrying the transport cause, not a confirmed absence, and lineage stays.
func TestOSEvictedCacheBodyWithUnreachableR2StaysUnknown(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)
	const rel = "output/metrics.json"
	body := []byte(`{"loss":0.25}`)
	source := filepath.Join(t.TempDir(), "metrics.json")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(installedStorePath(t, job.ID, runID, rel)); err != nil {
		t.Fatal(err)
	}
	store := &fakeCloudArtifactStore{listErr: errors.New("bucket unreachable")}
	previous := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = previous })
	dest := filepath.Join(t.TempDir(), "metrics.json")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })

	err := deliverArtifactToken(&cobra.Command{}, database, job.ID, job, rel, false, false)
	if err == nil {
		t.Fatal("get succeeded without a resident body or a reachable remote")
	}
	if errors.Is(err, r2resolve.ErrArtifactMissing) || strings.Contains(err.Error(), "not found") {
		t.Fatalf("uncertain remote lookup reported as confirmed absence: %v", err)
	}
	if !strings.Contains(err.Error(), "bucket unreachable") {
		t.Fatalf("error lost the remote cause: %v", err)
	}
	if _, statErr := os.Stat(dest); !os.IsNotExist(statErr) {
		t.Fatalf("failed recovery wrote a destination: %v", statErr)
	}
	row, lookupErr := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
	if lookupErr != nil || row == nil || row.SHA256 != fmt.Sprintf("%x", sha256.Sum256(body)) || row.JobRunID == nil || *row.JobRunID != runID {
		t.Fatalf("lineage after unknown recovery: %+v, %v", row, lookupErr)
	}
}

func TestPruneRetainsExternallyHardlinkedResidentInode(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, -1, -1)
	database, job, runID := setupCompletedCacheJob(t)
	body := []byte("hardlinked outside the indexed cache")
	source := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	rel := "output/hardlink.txt"
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
		t.Fatal(err)
	}
	local := installedStorePath(t, job.ID, runID, rel)
	pinned := filepath.Join(t.TempDir(), "pinned")
	if err := os.Link(local, pinned); err != nil {
		t.Fatal(err)
	}
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return &fakeCloudArtifactStore{objects: map[string][]byte{key: body}} }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	if out, err := runCachePruneApply(t, "0"); err == nil {
		t.Fatalf("external hardlink not protected: %s", out)
	}
	for _, path := range []string{local, pinned} {
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, body) {
			t.Fatalf("pinned copy changed: %s: %q, %v", path, got, err)
		}
	}
}

func TestAutomaticPruneDefersWhileCacheReaderHoldsLock(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	setCacheConfig(t, 1, 1024)
	database, job, runID := setupCompletedCacheJob(t)
	body := []byte("reader has this output open")
	source := filepath.Join(t.TempDir(), "source")
	if err := os.WriteFile(source, body, 0o600); err != nil {
		t.Fatal(err)
	}
	rel := "output/locked.txt"
	if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
		t.Fatal(err)
	}
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + rel
	if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{JobID: job.ID, AttemptID: runID, Path: rel, R2Key: key, SizeBytes: int64(len(body))}); err != nil {
		t.Fatal(err)
	}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return &fakeCloudArtifactStore{objects: map[string][]byte{key: body}} }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	local := installedStorePath(t, job.ID, runID, rel)
	err := artifacts.WithCacheLock(false, func(_ string) error {
		command := &cobra.Command{}
		command.SetContext(context.Background())
		command.SetOut(io.Discard)
		command.SetErr(io.Discard)
		if err := pruneArtifactCache(command, database, 0, true, 1); err == nil {
			t.Fatal("automatic eviction did not defer for reader")
		}
		got, err := os.ReadFile(local)
		if err != nil || !bytes.Equal(got, body) {
			t.Fatalf("active reader's bytes changed: %q, %v", got, err)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// Automatic maintenance evicts a large body (no size-based verification
// exemption) and clears an OS-evicted binding, all without touching R2, so a
// purged cache cannot keep DB residency accounting inflated.
func TestAutomaticMaintenanceEvictsAndReconcilesWithoutRemote(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	setCacheConfig(t, 1, 0)
	database, job, runID := setupCompletedCacheJob(t)
	store := &remoteCallCountingStore{fakeCloudArtifactStore: &fakeCloudArtifactStore{listErr: errors.New("bucket unreachable")}}
	previous := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = previous })
	install := func(rel string, body []byte) string {
		t.Helper()
		source := filepath.Join(t.TempDir(), filepath.Base(rel))
		if err := os.WriteFile(source, body, 0o600); err != nil {
			t.Fatal(err)
		}
		if err := artifacts.StoreLocalArtifactForRun(database, job.ID, runID, rel, source); err != nil {
			t.Fatal(err)
		}
		return installedStorePath(t, job.ID, runID, rel)
	}
	large := install("output/large.bin", bytes.Repeat([]byte("L"), 40<<20))
	purged := install("output/purged.txt", []byte("evicted by the OS"))
	if err := os.Remove(purged); err != nil {
		t.Fatal(err)
	}
	if err := enforceArtifactCacheBudget(database); err != nil {
		t.Fatalf("automatic maintenance: %v", err)
	}
	if store.calls != 0 {
		t.Fatalf("automatic maintenance made %d remote calls", store.calls)
	}
	if _, err := os.Lstat(large); !os.IsNotExist(err) {
		t.Fatalf("large disposable body retained: %v", err)
	}
	for _, rel := range []string{"output/large.bin", "output/purged.txt"} {
		row, err := db.FindArtifactByRunPath(database, job.ID, &runID, rel, "")
		if err != nil || row == nil || row.StoredPath != "" || row.SHA256 == "" || row.JobRunID == nil || *row.JobRunID != runID {
			t.Fatalf("%s residency/lineage after maintenance: %+v, %v", rel, row, err)
		}
	}
	if resident, err := db.ArtifactCacheResidentBytes(database); err != nil || resident != 0 {
		t.Fatalf("resident accounting after maintenance: %d, %v", resident, err)
	}
}
