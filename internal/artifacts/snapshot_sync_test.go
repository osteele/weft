package artifacts

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ssh"
)

func snapshotJob(t *testing.T) (*db.Job, *sql.DB) {
	t.Helper()
	// Output bodies live under XDG_CACHE_HOME; give each test its own cache.
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	if err := dataloc.InitSchema(database); err != nil {
		t.Fatal(err)
	}
	id, err := db.RecordQueued(database, "host-alpha", "/mutable/work", "true", "snapshot")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job = %+v, %v", job, err)
	}
	return job, database
}

func recordSnapshot(t *testing.T, database *sql.DB, job *db.Job, rel, physicalPath string) {
	t.Helper()
	if err := dataloc.RecordAsset(database, dataloc.HostDataEntry{Host: job.Host, Asset: dataloc.DataAsset{Kind: dataloc.AssetJobOutput, ID: fmt.Sprintf("%d/%s", job.ID, rel)}, Path: physicalPath}); err != nil {
		t.Fatal(err)
	}
}

func TestSyncHostSnapshotExactAttemptWithoutManifest(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	job, database := snapshotJob(t)
	run := *job.LatestRunID
	good := RemoteOutputSnapshotPath(job.ID, run, "out/result.bin")
	recordSnapshot(t, database, job, "out/result.bin", good)
	recordSnapshot(t, database, job, "out/old.bin", RemoteOutputSnapshotPath(job.ID, run-1, "out/old.bin"))
	recordSnapshot(t, database, job, "out/mutable.bin", "/mutable/work/out/mutable.bin")
	t.Cleanup(ssh.SetRunner(func(_ string, command string) (string, string, error) {
		if strings.Contains(command, "artifact-custody") {
			return fmt.Sprintf(`{"version":1,"job_id":%d,"run_id":%d,"retained":false}`, job.ID, run), "", nil
		}
		return manifestMissingSentinel, "", nil
	}))
	result, err := SyncJob(database, job, time.Second)
	if err != nil || result.Added != 1 || result.Downloaded != 0 {
		t.Fatalf("sync = %+v, %v", result, err)
	}
	rows, err := db.ListArtifactsByRun(database, run)
	if err != nil || len(rows) != 1 || rows[0].Path != "out/result.bin" || rows[0].StoredPath != "" || rows[0].SizeBytes != -1 {
		t.Fatalf("rows = %+v, %v", rows, err)
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, run, "out/result.bin")
	if err != nil || locator == nil || locator.RemotePath != good {
		t.Fatalf("locator = %+v, %v", locator, err)
	}
}

func TestSyncHostSnapshotDoesNotGuessPhysicalAttempt(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	job, database := snapshotJob(t)
	run := *job.LatestRunID
	recordSnapshot(t, database, job, "out/result", RemoteOutputSnapshotPath(job.ID, run, "out/result"))
	unknown := *job
	unknown.LatestRunID = nil
	t.Cleanup(ssh.SetRunner(func(_ string, command string) (string, string, error) {
		if strings.Contains(command, "artifact-custody") {
			return fmt.Sprintf(`{"version":1,"job_id":%d,"run_id":%d,"retained":false}`, job.ID, run), "", nil
		}
		return manifestMissingSentinel, "", nil
	}))
	result, err := SyncJob(database, &unknown, time.Second)
	if !errors.Is(err, ErrManifestMissing) || result.Added != 0 {
		t.Fatalf("unknown attempt = %+v, %v", result, err)
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, run, "out/result")
	if err != nil || locator != nil {
		t.Fatalf("guessed locator = %+v, %v", locator, err)
	}
}

func TestSyncHostMixedSnapshotAndRetainedSources(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	job, database := snapshotJob(t)
	run := *job.LatestRunID
	const snap = "out/snapshot.bin"
	const native = "out/native.bin"
	want := RemoteOutputSnapshotPath(job.ID, run, snap)
	recordSnapshot(t, database, job, snap, want)
	response := CustodyManifest{Version: 1, JobID: job.ID, RunID: run, Retained: true,
		Manifest: Manifest{JobID: job.ID, ArtifactRoot: "/mutable/work", Artifacts: []ArtifactSpec{{Path: snap}, {Path: native}}},
		Sources:  map[string]string{snap: "/temporary/snapshot", native: "/temporary/native"}}
	data, err := json.Marshal(response)
	if err != nil {
		t.Fatal(err)
	}
	stubSSH(t, string(data), "", nil)
	result, err := SyncJob(database, job, time.Second)
	if err != nil || result.Added != 2 || result.Downloaded != 0 {
		t.Fatalf("sync = %+v, %v", result, err)
	}
	for rel, expected := range map[string]string{snap: want, native: "/temporary/native"} {
		locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, run, rel)
		if err != nil || locator == nil || locator.RemotePath != expected {
			t.Fatalf("%s locator = %+v, %v", rel, locator, err)
		}
	}
}

func TestSyncUnknownProbeStillRegistersExactSnapshot(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	job, database := snapshotJob(t)
	run := *job.LatestRunID
	want := RemoteOutputSnapshotPath(job.ID, run, "result")
	recordSnapshot(t, database, job, "result", want)
	transport := errors.New("probe offline")
	stubSSH(t, "", "", transport)
	result, err := SyncJob(database, job, time.Second)
	if !errors.Is(err, transport) || result.Added != 1 || result.Downloaded != 0 {
		t.Fatalf("sync = %+v, %v", result, err)
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, run, "result")
	if err != nil || locator == nil || locator.RemotePath != want {
		t.Fatalf("locator = %+v, %v", locator, err)
	}
}

func TestStoreRemoteCaptureExcludesEviction(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	job, database := snapshotJob(t)
	copying := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		done <- StoreRemoteArtifact(database, job, "body", "/remote/body", func(_, _, dst string) error {
			close(copying)
			<-release
			return os.WriteFile(dst, []byte("body"), 0o600)
		})
	}()
	<-copying
	acquired, err := WithCacheTryLock(true, func(string) error { return nil })
	close(release)
	if err != nil || acquired {
		t.Fatalf("eviction lock during capture = %v, %v", acquired, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	acquired, err = WithCacheTryLock(true, func(string) error { return nil })
	if err != nil || !acquired {
		t.Fatalf("eviction lock after capture = %v, %v", acquired, err)
	}
}

func TestStoreLocalDirectoryCaptureAndFailedRecapture(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	job, database := snapshotJob(t)
	source := filepath.Join(t.TempDir(), "tree")
	if err := os.MkdirAll(source, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "part"), []byte("tree bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := StoreLocalArtifactForRun(database, job.ID, *job.LatestRunID, "tree", source); err != nil {
		t.Fatal(err)
	}
	root, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	resident := filepath.Join(root, LocalAttemptStoredPath(job.ID, *job.LatestRunID, "tree"))
	before, err := db.ListArtifactsByRun(database, *job.LatestRunID)
	if err != nil || len(before) != 1 || before[0].SizeBytes != int64(len("tree bytes")) {
		t.Fatalf("directory metadata = %+v, %v", before, err)
	}
	if err := os.Remove(filepath.Join(source, "part")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("missing", filepath.Join(source, "unsupported")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := StoreLocalArtifactForRun(database, job.ID, *job.LatestRunID, "tree", source); err == nil {
		t.Fatal("expected failed recapture")
	}
	bytes, err := os.ReadFile(filepath.Join(resident, "part"))
	if err != nil || string(bytes) != "tree bytes" {
		t.Fatalf("resident directory = %q, %v", bytes, err)
	}
	after, err := db.ListArtifactsByRun(database, *job.LatestRunID)
	if err != nil || len(after) != 1 || after[0].SHA256 != before[0].SHA256 {
		t.Fatalf("directory metadata after failure = %+v, %v", after, err)
	}
}

func TestStoreRemoteFailedCopyKeepsPreviousBodyAndMetadata(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	job, database := snapshotJob(t)
	if err := StoreRemoteArtifact(database, job, "out.bin", "/remote/out.bin", func(_, _, dst string) error { return os.WriteFile(dst, []byte("original"), 0o600) }); err != nil {
		t.Fatal(err)
	}
	root, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	body := filepath.Join(root, LocalAttemptStoredPath(job.ID, *job.LatestRunID, "out.bin"))
	before, err := db.ListArtifactsByRun(database, *job.LatestRunID)
	if err != nil {
		t.Fatal(err)
	}
	failed := StoreRemoteArtifact(database, job, "out.bin", "/remote/out.bin", func(_, _, dst string) error {
		if err := os.WriteFile(dst, []byte("partial"), 0o600); err != nil {
			return err
		}
		return errors.New("interrupted")
	})
	if failed == nil {
		t.Fatal("expected failed capture")
	}
	bytes, err := os.ReadFile(body)
	if err != nil || string(bytes) != "original" {
		t.Fatalf("resident body = %q, %v", bytes, err)
	}
	after, err := db.ListArtifactsByRun(database, *job.LatestRunID)
	if err != nil || len(before) != 1 || len(after) != 1 || before[0].SHA256 != after[0].SHA256 {
		t.Fatalf("metadata before=%+v after=%+v err=%v", before, after, err)
	}
}
