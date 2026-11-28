package artifacts

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func isolateCacheRoot(t *testing.T) string {
	t.Helper()
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	root, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func cacheStagingDirForTest(t *testing.T) string {
	t.Helper()
	dir, err := cacheCaptureStagingDir()
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func newTestCacheStage(t *testing.T, content []byte) *CacheCaptureStage {
	t.Helper()
	stage, err := BeginCacheCaptureStage()
	if err != nil {
		t.Fatalf("begin cache capture stage: %v", err)
	}
	body, err := stage.CreateBodyFile()
	if err != nil {
		t.Fatalf("create stage body: %v", err)
	}
	if _, err := body.Write(content); err != nil {
		t.Fatal(err)
	}
	if err := body.Close(); err != nil {
		t.Fatal(err)
	}
	return stage
}

// simulateCrash drops the stage's lease descriptor without removing any file:
// exactly what the kernel does when the owning process dies.
func (s *CacheCaptureStage) simulateCrash() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.done = true
	if s.lease != nil {
		_ = s.lease.Close()
		s.lease = nil
	}
	if s.root != nil {
		_ = s.root.Close()
		s.root = nil
	}
}

func requireCacheStagingEmpty(t *testing.T) {
	t.Helper()
	entries, err := os.ReadDir(cacheStagingDirForTest(t))
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("staging registry not empty: %v", entries)
	}
}

// The owned stage is created lease-first, so an interrupted capture is always
// a leased, positively owned unit; Release removes every file it created and
// a second Release is a no-op.
func TestCacheCaptureStageLifecycle(t *testing.T) {
	root := isolateCacheRoot(t)
	stage, err := BeginCacheCaptureStage()
	if err != nil {
		t.Fatal(err)
	}
	if info, err := os.Lstat(stage.Path); !os.IsNotExist(err) {
		t.Fatalf("stage body exists before the capture created it: %v %v", info, err)
	}
	leaseInfo, err := os.Lstat(stage.leasePath)
	if err != nil {
		t.Fatalf("stage lease missing: %v", err)
	}
	if !leaseInfo.Mode().IsRegular() {
		t.Fatalf("stage lease is not a regular file: %v", leaseInfo.Mode())
	}
	body, err := stage.CreateBodyFile()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := body.Write([]byte("streamed capture bytes")); err != nil {
		t.Fatal(err)
	}
	if err := body.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(stage.Path); err != nil {
		t.Fatalf("stage body missing: %v", err)
	}
	if err := stage.Release(); err != nil {
		t.Fatalf("release: %v", err)
	}
	if err := stage.Release(); err != nil {
		t.Fatalf("second release: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(root, "staging", stage.ID)); !os.IsNotExist(err) {
		t.Fatalf("released stage body survived: %v", err)
	}
	requireCacheStagingEmpty(t)
}

// A capture that fails before opening its body still releases its container.
func TestCacheCaptureStageReleaseWithoutBody(t *testing.T) {
	root := isolateCacheRoot(t)
	stage, err := BeginCacheCaptureStage()
	if err != nil {
		t.Fatal(err)
	}
	if err := stage.Release(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(filepath.Join(root, "staging", stage.ID)); !os.IsNotExist(err) {
		t.Fatalf("empty capture container survived release: %v", err)
	}
	requireCacheStagingEmpty(t)
}

// A live capture holds its lease, so a sweep retains it untouched even when
// applying.
func TestCacheStagingSweepRetainsLiveStage(t *testing.T) {
	isolateCacheRoot(t)
	stage := newTestCacheStage(t, []byte("in flight"))
	defer stage.Release()
	report, err := CollectCacheCaptureStaging(CacheStagingOptions{Apply: true, Now: time.Now().Add(48 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if report.Stages != 1 || report.LiveStages != 1 || report.AbandonedStages != 0 || report.RemovedStages != 0 {
		t.Fatalf("live stage report = %+v", report)
	}
	if got, err := os.ReadFile(stage.Path); err != nil || string(got) != "in flight" {
		t.Fatalf("live stage disturbed: %q, %v", got, err)
	}
	requireExists(t, stage.leasePath)
}

// An interrupted capture is reclaimed only once its owner is gone (the lease
// locks freely) and the creation grace has passed; the numbered cache tree is
// never involved.
func TestCacheStagingSweepReclaimsAbandonedStageAfterGrace(t *testing.T) {
	isolateCacheRoot(t)
	stage := newTestCacheStage(t, []byte("crashed before publication"))
	leasePath := stage.leasePath
	stage.simulateCrash()

	report, err := CollectCacheCaptureStaging(CacheStagingOptions{Apply: true})
	if err != nil {
		t.Fatal(err)
	}
	if report.GraceStages != 1 || report.AbandonedStages != 0 {
		t.Fatalf("fresh abandoned stage report = %+v", report)
	}
	requireExists(t, stage.Path)

	report, err = CollectCacheCaptureStaging(CacheStagingOptions{Apply: true, Now: time.Now().Add(DefaultCacheStageGrace + time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if report.AbandonedStages != 1 || report.RemovedStages != 1 || report.RemovedBytes != int64(len("crashed before publication")) {
		t.Fatalf("abandoned stage report = %+v", report)
	}
	requireGone(t, stage.Path)
	requireGone(t, leasePath)
	requireCacheStagingEmpty(t)

	// The same pass without apply only counts.
	stage = newTestCacheStage(t, []byte("dry run leftover"))
	defer stage.Release()
	stage.simulateCrash()
	report, err = CollectCacheCaptureStaging(CacheStagingOptions{Now: time.Now().Add(DefaultCacheStageGrace + time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if report.AbandonedStages != 1 || report.RemovedStages != 0 || !report.Complete {
		t.Fatalf("dry run report = %+v", report)
	}
	requireExists(t, stage.Path)
}

// Directory accounting measures its regular files, not the directory's stat size.
func TestCacheStagingSweepDisposesDirectoryStage(t *testing.T) {
	isolateCacheRoot(t)
	stage, err := BeginCacheCaptureStage()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(stage.Path, "nested"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(stage.Path, "nested", "part"), []byte("tree"), 0o600); err != nil {
		t.Fatal(err)
	}
	stage.simulateCrash()
	report, err := CollectCacheCaptureStaging(CacheStagingOptions{Apply: true, Now: time.Now().Add(DefaultCacheStageGrace + time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if report.AbandonedStages != 1 || report.RemovedStages != 1 || !report.Complete || !report.BytesComplete || report.RemovedBytes != int64(len("tree")) {
		t.Fatalf("directory stage report = %+v", report)
	}
	requireGone(t, stage.Path)
	requireCacheStagingEmpty(t)
}

// Unknown staging content stays: unleased bodies, foreign or damaged leases,
// anonymous legacy capture temporaries, and non-regular entries are never
// removed, whatever their age.
func TestCacheStagingSweepRetainsUnknownEntries(t *testing.T) {
	isolateCacheRoot(t)
	staging := cacheStagingDirForTest(t)
	if err := os.MkdirAll(staging, 0o700); err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-72 * time.Hour)
	unknown := map[string]string{
		"c-nolease":     "a body whose lease is gone is not provably ours",
		"weird":         "foreign entry",
		".capture-4711": "anonymous capture temporary from an earlier client",
	}
	for name, body := range unknown {
		path := filepath.Join(staging, name)
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, old, old); err != nil {
			t.Fatal(err)
		}
	}
	// A damaged lease cannot prove custody past the name.
	if err := os.WriteFile(filepath.Join(staging, "c-brokenlease"), []byte("orphaned body"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(staging, "c-brokenlease.lease"), []byte("{not json"), 0o600); err != nil {
		t.Fatal(err)
	}
	// A directory with no lease is unknown custody.
	if err := os.MkdirAll(filepath.Join(staging, "c-dirnolease"), 0o700); err != nil {
		t.Fatal(err)
	}
	report, err := CollectCacheCaptureStaging(CacheStagingOptions{Apply: true, Now: time.Now().Add(48 * time.Hour)})
	if err != nil {
		t.Fatal(err)
	}
	if report.UnknownEntries != 5 || report.RemovedStages != 0 || report.AbandonedStages != 0 || report.Stages != 1 {
		t.Fatalf("unknown entries report = %+v", report)
	}
	for name := range unknown {
		requireExists(t, filepath.Join(staging, name))
	}
	requireExists(t, filepath.Join(staging, "c-brokenlease"))
	requireExists(t, filepath.Join(staging, "c-dirnolease"))
}

// An orphan lease (its body was already published or released) is reclaimed
// like any other stage whose owner exited.
func TestCacheStagingSweepReclaimsOrphanLeaseAfterGrace(t *testing.T) {
	isolateCacheRoot(t)
	stage := newTestCacheStage(t, []byte("already published"))
	leasePath := stage.leasePath
	if err := os.Remove(stage.Path); err != nil {
		t.Fatal(err)
	}
	stage.simulateCrash()
	report, err := CollectCacheCaptureStaging(CacheStagingOptions{Apply: true, Now: time.Now().Add(DefaultCacheStageGrace + time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if report.AbandonedStages != 1 || report.RemovedStages != 1 {
		t.Fatalf("orphan lease report = %+v", report)
	}
	requireGone(t, leasePath)
	requireCacheStagingEmpty(t)
}

// The sync capture path stages through the same registry: a failed capture
// leaves nothing behind, and a successful one binds lineage while the bytes
// are still staging-only, then publishes and cleans up.
func TestStageCacheBodyUsesOwnedStaging(t *testing.T) {
	isolateCacheRoot(t)
	dst := filepath.Join(t.TempDir(), "cache", "9", "output", "body.bin")
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		t.Fatal(err)
	}
	if _, _, err := stageCacheBody(dst, func(stage string) error {
		if err := os.WriteFile(stage, []byte("partial"), 0o600); err != nil {
			return err
		}
		return errors.New("interrupted capture")
	}, nil); err == nil {
		t.Fatal("expected failed capture")
	}
	if _, err := os.Lstat(dst); !os.IsNotExist(err) {
		t.Fatalf("failed capture published a body: %v", err)
	}
	requireCacheStagingEmpty(t)
	boundIdentity := ""
	size, sha, err := stageCacheBody(dst, func(stage string) error {
		return os.WriteFile(stage, []byte("captured body"), 0o600)
	}, func(boundSize int64, boundSHA string) error {
		// Write-ahead: bind runs before any byte is resident at the
		// destination, so an interruption can never strand an unregistered
		// body there.
		if _, err := os.Lstat(dst); !os.IsNotExist(err) {
			t.Fatalf("bind ran after the body became resident: %v", err)
		}
		if boundSize != int64(len("captured body")) || boundSHA == "" {
			t.Fatalf("bind identity = %d %q", boundSize, boundSHA)
		}
		boundIdentity = boundSHA
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if size != int64(len("captured body")) || sha == "" || sha != boundIdentity {
		t.Fatalf("capture identity = %d %q, bound %q", size, sha, boundIdentity)
	}
	if got, err := os.ReadFile(dst); err != nil || string(got) != "captured body" {
		t.Fatalf("published body = %q, %v", got, err)
	}
	requireCacheStagingEmpty(t)
}

func TestCacheStagingRejectsSymlinkNamespace(t *testing.T) {
	isolateCacheRoot(t)
	stage := newTestCacheStage(t, []byte("retained outside redirected namespace"))
	stage.simulateCrash()
	dir := cacheStagingDirForTest(t)
	moved := filepath.Join(t.TempDir(), "moved")
	if err := os.Rename(dir, moved); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(moved, dir); err != nil {
		t.Fatal(err)
	}
	if _, err := BeginCacheCaptureStage(); err == nil {
		t.Fatal("capture accepted a symlink staging namespace")
	}
	report, err := CollectCacheCaptureStaging(CacheStagingOptions{Apply: true, Now: time.Now().Add(DefaultCacheStageGrace + time.Minute)})
	if err == nil || report.Complete {
		t.Fatalf("redirected namespace was accepted: %+v, %v", report, err)
	}
	relative, err := filepath.Rel(dir, stage.Path)
	if err != nil {
		t.Fatal(err)
	}
	body, err := os.ReadFile(filepath.Join(moved, relative))
	if err != nil || string(body) != "retained outside redirected namespace" {
		t.Fatalf("redirected body changed: %q, %v", body, err)
	}
}

func TestDiscardVerifiedCacheBodyPreservesUnknownContent(t *testing.T) {
	root := isolateCacheRoot(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/source", "true", "cache replacement")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job: %+v, %v", job, err)
	}
	source := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(source, []byte("registered"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := StoreLocalArtifactForRun(database, jobID, *job.LatestRunID, "output/body.bin", source); err != nil {
		t.Fatal(err)
	}
	stored := LocalAttemptStoredPath(jobID, *job.LatestRunID, "output/body.bin")
	path := filepath.Join(root, stored)
	if err := os.WriteFile(path, []byte("unrecognized replacement"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := DiscardVerifiedCacheBody(database, jobID, job.LatestRunID, stored); err == nil {
		t.Fatal("discarded bytes that differ from their registry identity")
	}
	if got, err := os.ReadFile(path); err != nil || string(got) != "unrecognized replacement" {
		t.Fatalf("unknown body changed: %q, %v", got, err)
	}
	if err := os.WriteFile(path, []byte("registered"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := DiscardVerifiedCacheBody(database, jobID, job.LatestRunID, stored); err != nil {
		t.Fatal(err)
	}
	requireGone(t, path)
	row, err := db.FindArtifactByRunPath(database, jobID, job.LatestRunID, "output/body.bin", "")
	if err != nil || row == nil || row.SHA256 == "" || row.StoredPath != "" {
		t.Fatalf("discard lost lineage: %+v, %v", row, err)
	}
}

func TestDiscardVerifiedCacheBodyChecksAndClearsSharedBindings(t *testing.T) {
	root := isolateCacheRoot(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/source", "true", "shared cache")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job: %+v, %v", job, err)
	}
	source := filepath.Join(t.TempDir(), "source.bin")
	if err := os.WriteFile(source, []byte("shared body"), 0o600); err != nil {
		t.Fatal(err)
	}
	const rel = "output/body.bin"
	if err := StoreLocalArtifactForRun(database, jobID, *job.LatestRunID, rel, source); err != nil {
		t.Fatal(err)
	}
	row, err := db.FindArtifactByRunPath(database, jobID, job.LatestRunID, rel, "")
	if err != nil {
		t.Fatal(err)
	}
	alias := *row
	alias.Name = "alias"
	alias.SHA256 = "different"
	if err := db.UpsertArtifactExact(database, alias); err != nil {
		t.Fatal(err)
	}
	if err := DiscardVerifiedCacheBody(database, jobID, job.LatestRunID, row.StoredPath); err == nil {
		t.Fatal("discard accepted conflicting identity bindings")
	}
	path := filepath.Join(root, row.StoredPath)
	if got, err := os.ReadFile(path); err != nil || string(got) != "shared body" {
		t.Fatalf("ambiguous body changed: %q, %v", got, err)
	}
	alias.SHA256 = row.SHA256
	if err := db.UpsertArtifactExact(database, alias); err != nil {
		t.Fatal(err)
	}
	if err := DiscardVerifiedCacheBody(database, jobID, job.LatestRunID, row.StoredPath); err != nil {
		t.Fatal(err)
	}
	requireGone(t, path)
	for _, name := range []string{"", "alias"} {
		retained, err := db.FindArtifactByRunPath(database, jobID, job.LatestRunID, rel, name)
		if err != nil || retained.StoredPath != "" || retained.SHA256 != row.SHA256 {
			t.Fatalf("shared binding %q: %+v, %v", name, retained, err)
		}
	}
}

func TestCacheStagingReclaimsInterruptedWriterTemporaries(t *testing.T) {
	isolateCacheRoot(t)
	stage, err := BeginCacheCaptureStage()
	if err != nil {
		t.Fatal(err)
	}
	partial := stage.Path + ".part"
	if err := os.WriteFile(partial, []byte("incomplete download"), 0o600); err != nil {
		t.Fatal(err)
	}
	stage.simulateCrash()
	report, err := CollectCacheCaptureStaging(CacheStagingOptions{Apply: true, Now: time.Now().Add(DefaultCacheStageGrace + time.Minute)})
	if err != nil {
		t.Fatal(err)
	}
	if report.RemovedStages != 1 || report.RemovedBytes != int64(len("incomplete download")) || !report.BytesComplete {
		t.Fatalf("interrupted download cleanup: %+v", report)
	}
	requireGone(t, partial)
	requireCacheStagingEmpty(t)
}

func TestCacheCapturePublishesOnlyItsOwnedBody(t *testing.T) {
	root := isolateCacheRoot(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/source", "true", "capture adoption")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job: %+v, %v", job, err)
	}
	stage := newTestCacheStage(t, []byte("owned capture"))
	defer stage.Release()
	outside := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(outside, []byte("not captured"), 0o600); err != nil {
		t.Fatal(err)
	}
	const rel = "output/captured.bin"
	if err := stage.StoreArtifactForRun(database, jobID, *job.LatestRunID, rel, outside); err == nil {
		t.Fatal("published a source outside the owned stage")
	}
	if err := stage.StoreArtifactForRun(database, jobID, *job.LatestRunID, rel, stage.Path); err != nil {
		t.Fatal(err)
	}
	if err := stage.Release(); err != nil {
		t.Fatal(err)
	}
	row, err := db.FindArtifactByRunPath(database, jobID, job.LatestRunID, rel, "")
	if err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(filepath.Join(root, row.StoredPath)); err != nil || string(got) != "owned capture" {
		t.Fatalf("published capture after release: %q, %v", got, err)
	}
	if err := stage.StoreArtifactForRun(database, jobID, *job.LatestRunID, rel, outside); err == nil {
		t.Fatal("released capture accepted another publication")
	}
	requireCacheStagingEmpty(t)
}
