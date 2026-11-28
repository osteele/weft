package cmd

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2resolve"
	"github.com/osteele/weft/internal/runner"
	"github.com/spf13/cobra"
)

func TestResolveArtifactOutputPath(t *testing.T) {
	tmp := t.TempDir()
	source := filepath.Join(tmp, "artifact.txt")
	if err := os.WriteFile(source, []byte("data"), 0o644); err != nil {
		t.Fatalf("write source: %v", err)
	}

	dest, err := resolveArtifactOutputPath(source, "")
	if err != nil {
		t.Fatalf("resolve default: %v", err)
	}
	if dest != "artifact.txt" {
		t.Fatalf("expected default basename, got %q", dest)
	}

	dest, err = resolveArtifactOutputPath(source, "-")
	if err != nil {
		t.Fatalf("resolve stdout: %v", err)
	}
	if dest != "-" {
		t.Fatalf("expected '-', got %q", dest)
	}

	dest, err = resolveArtifactOutputPath(source, tmp)
	if err != nil {
		t.Fatalf("resolve dir: %v", err)
	}
	if dest != filepath.Join(tmp, "artifact.txt") {
		t.Fatalf("expected dir join, got %q", dest)
	}

	dest, err = resolveArtifactOutputPath(source, filepath.Join(tmp, "out.txt"))
	if err != nil {
		t.Fatalf("resolve file: %v", err)
	}
	if dest != filepath.Join(tmp, "out.txt") {
		t.Fatalf("expected explicit file, got %q", dest)
	}
}

func TestArtifactAddRejectsExternalJobBeforeRemoteAccess(t *testing.T) {
	database := db.SetupTestDB(t)
	binding, _, err := db.UpsertExternalJobFromObservation(database, db.ExternalJobObservation{
		Executor: db.ExternalExecutorSkyPilot, ExternalJobID: "42",
		RawStatus: "RUNNING", NormalizedStatus: db.StatusRunning, Command: "python train.py",
	})
	if err != nil {
		t.Fatalf("create external job: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("close setup database: %v", err)
	}
	err = runArtifactAdd(&cobra.Command{}, []string{ids.FormatJobID(binding.JobID), "output/model.pt"})
	if err == nil || !strings.Contains(err.Error(), "managed by SkyPilot") {
		t.Fatalf("artifact add error = %v, want external-backend refusal", err)
	}
}

func TestResolveArtifactOutputPathForAllPreservesRelativePath(t *testing.T) {
	dest, err := resolveArtifactOutputPathForAll("output/nested/result.json", "", 1941, 0, false)
	if err != nil {
		t.Fatalf("resolve default: %v", err)
	}
	if dest != filepath.Join("output", "nested", "result.json") {
		t.Fatalf("dest = %q, want preserved relative path", dest)
	}
}

func TestResolveArtifactOutputPathForAllPrefixesMultipleJobs(t *testing.T) {
	dest, err := resolveArtifactOutputPathForAll("output/nested/result.json", "", 1941, 0, true)
	if err != nil {
		t.Fatalf("resolve default: %v", err)
	}
	want := filepath.Join("wj1941", "output", "nested", "result.json")
	if dest != want {
		t.Fatalf("dest = %q, want %q", dest, want)
	}
}

func TestResolveArtifactOutputPathForAllRequiresDirectory(t *testing.T) {
	tmp := t.TempDir()
	file := filepath.Join(tmp, "out.txt")
	if err := os.WriteFile(file, []byte("x"), 0o644); err != nil {
		t.Fatalf("write file: %v", err)
	}
	if _, err := resolveArtifactOutputPathForAll("output/result.json", file, 1941, 0, false); err == nil {
		t.Fatal("expected output file rejection")
	}
	if _, err := resolveArtifactOutputPathForAll("output/result.json", filepath.Join(tmp, "missing"), 1941, 0, false); err == nil {
		t.Fatal("expected missing output directory rejection")
	}
}

func TestCopyToWriter(t *testing.T) {
	tmp := t.TempDir()
	source := filepath.Join(tmp, "artifact.txt")
	want := []byte("artifact contents\n")
	if err := os.WriteFile(source, want, 0o644); err != nil {
		t.Fatalf("write source: %v", err)
	}

	var buf bytes.Buffer
	if err := copyToWriter(source, &buf); err != nil {
		t.Fatalf("copy to writer: %v", err)
	}
	if !bytes.Equal(buf.Bytes(), want) {
		t.Fatalf("unexpected content: %q", buf.Bytes())
	}
}

type gatedCloudArtifactStore struct {
	*fakeCloudArtifactStore
	firstChunkWritten chan struct{}
	continueDownload  chan struct{}
	failAfterChunk    error
}

func (s *gatedCloudArtifactStore) DownloadObjectToWriterWithIdleTimeout(_ context.Context, _ string, dst io.Writer, _ time.Duration) (int64, error) {
	first := []byte("first-")
	n, err := dst.Write(first)
	if err != nil {
		return int64(n), err
	}
	close(s.firstChunkWritten)
	<-s.continueDownload
	if s.failAfterChunk != nil {
		return int64(n), s.failAfterChunk
	}
	rest := []byte("second")
	m, err := dst.Write(rest)
	return int64(n + m), err
}

type fakeCloudArtifactStore struct {
	objects              map[string][]byte
	objectExistsOverride map[string]bool
	objectSizeErr        map[string]error // ObjectSize (HEAD) fails for these keys
	listErr              error            // when set, ListObjects returns this for every prefix
	listErrByPrefix      map[string]error
	listObjectsByPrefix  map[string][]r2.ObjectInfo
	readerErr            map[string]error
	// listDelay stalls ListObjects for the given prefix, so a test can fix
	// the order in which concurrent listings return.
	listDelay map[string]time.Duration
}

func (s *fakeCloudArtifactStore) GetObject(_ context.Context, key string) ([]byte, error) {
	data, ok := s.objects[key]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return append([]byte(nil), data...), nil
}

func (s *fakeCloudArtifactStore) ObjectExists(_ context.Context, key string) (bool, error) {
	if s.objectExistsOverride != nil {
		if exists, ok := s.objectExistsOverride[key]; ok {
			return exists, nil
		}
	}
	_, ok := s.objects[key]
	return ok, nil
}

func (s *fakeCloudArtifactStore) ObjectSize(ctx context.Context, key string) (int64, error) {
	if err := s.objectSizeErr[key]; err != nil {
		return 0, err
	}
	exists, err := s.ObjectExists(ctx, key)
	if err != nil || !exists {
		return -1, err
	}
	return int64(len(s.objects[key])), nil
}

func (s *fakeCloudArtifactStore) GetObjectReader(_ context.Context, key string) (io.ReadCloser, error) {
	if err := s.readerErr[key]; err != nil {
		return nil, err
	}
	data, ok := s.objects[key]
	if !ok {
		return nil, &types.NoSuchKey{}
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

func (s *fakeCloudArtifactStore) ListObjects(_ context.Context, prefix string) ([]r2.ObjectInfo, error) {
	if d, ok := s.listDelay[prefix]; ok {
		time.Sleep(d)
	}
	if s.listErr != nil {
		return nil, s.listErr
	}
	if err := s.listErrByPrefix[prefix]; err != nil {
		return nil, err
	}
	if objects, ok := s.listObjectsByPrefix[prefix]; ok {
		return objects, nil
	}
	var objects []r2.ObjectInfo
	for key, data := range s.objects {
		if len(key) >= len(prefix) && key[:len(prefix)] == prefix {
			objects = append(objects, r2.ObjectInfo{Key: key, SizeBytes: int64(len(data))})
		}
	}
	return objects, nil
}

func (s *fakeCloudArtifactStore) DownloadObjectToWriterWithIdleTimeout(ctx context.Context, key string, dst io.Writer, _ time.Duration) (int64, error) {
	body, err := s.GetObjectReader(ctx, key)
	if err != nil {
		return 0, err
	}
	defer body.Close()
	return io.Copy(dst, body)
}

func (s *fakeCloudArtifactStore) DownloadObjectToFileWithIdleTimeout(ctx context.Context, key string, localPath string, timeout time.Duration) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
		return 0, err
	}
	f, err := os.Create(localPath)
	if err != nil {
		return 0, err
	}
	n, copyErr := s.DownloadObjectToWriterWithIdleTimeout(ctx, key, f, timeout)
	closeErr := f.Close()
	if copyErr != nil {
		_ = os.Remove(localPath)
		return n, copyErr
	}
	if closeErr != nil {
		_ = os.Remove(localPath)
		return n, closeErr
	}
	return n, nil
}

func TestCloudArtifactStdoutStreamsBeforeDownloadCompletes(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database, job := setupLaunchArtifactJobWithDB(t)
	if err := db.CloseAttempt(database, job.ID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	store := &gatedCloudArtifactStore{
		fakeCloudArtifactStore: &fakeCloudArtifactStore{},
		firstChunkWritten:      make(chan struct{}),
		continueDownload:       make(chan struct{}),
	}
	art := resolvedArtifact{RelPath: "output/stream.bin", SizeBytes: 12, sizeKnown: true, Source: artifactSourceCloud, cloudFile: &runner.OutputFile{RelPath: "output/stream.bin", R2Key: "stream-key"}}
	var stdout bytes.Buffer
	command := &cobra.Command{}
	command.SetOut(&stdout)
	done := make(chan error, 1)
	go func() { done <- deliverCloudArtifactAndCache(command, database, store, job, art, "-") }()
	select {
	case <-store.firstChunkWritten:
	case <-time.After(2 * time.Second):
		close(store.continueDownload)
		t.Fatal("download did not write first chunk")
	}
	if got := stdout.String(); got != "first-" {
		close(store.continueDownload)
		t.Fatalf("stdout before transfer completion = %q, want first chunk", got)
	}
	close(store.continueDownload)
	if err := <-done; err != nil {
		t.Fatalf("delivery: %v", err)
	}
	if got := stdout.String(); got != "first-second" {
		t.Fatalf("stdout = %q, want exact complete bytes", got)
	}
	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("cached artifact rows = %d, want 1", len(entries))
	}
	cached, err := os.ReadFile(cachedBodyPath(t, entries[0].StoredPath))
	if err != nil {
		t.Fatal(err)
	}
	if string(cached) != "first-second" {
		t.Fatalf("cache = %q", cached)
	}
	wantHash := fmt.Sprintf("%x", sha256.Sum256(cached))
	if entries[0].SHA256 != wantHash || entries[0].SizeBytes != int64(len(cached)) {
		t.Fatalf("cache metadata size/hash = %d/%s, want %d/%s", entries[0].SizeBytes, entries[0].SHA256, len(cached), wantHash)
	}
}

func TestCloudArtifactFailedStreamDoesNotPublishCache(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database, job := setupLaunchArtifactJobWithDB(t)
	if err := db.CloseAttempt(database, job.ID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	store := &gatedCloudArtifactStore{
		fakeCloudArtifactStore: &fakeCloudArtifactStore{},
		firstChunkWritten:      make(chan struct{}),
		continueDownload:       make(chan struct{}),
		failAfterChunk:         errors.New("interrupted"),
	}
	art := resolvedArtifact{
		RelPath: "output/failed.bin", SizeBytes: 12, sizeKnown: true,
		Source:    artifactSourceCloud,
		cloudFile: &runner.OutputFile{RelPath: "output/failed.bin", R2Key: "failed-key"},
	}
	var stdout bytes.Buffer
	command := &cobra.Command{}
	command.SetOut(&stdout)
	done := make(chan error, 1)
	go func() { done <- deliverCloudArtifactAndCache(command, database, store, job, art, "-") }()
	select {
	case <-store.firstChunkWritten:
	case <-time.After(2 * time.Second):
		close(store.continueDownload)
		t.Fatal("download did not write first chunk")
	}
	if stdout.String() != "first-" {
		close(store.continueDownload)
		t.Fatalf("streamed stdout = %q", stdout.String())
	}
	close(store.continueDownload)
	if err := <-done; err == nil || !strings.Contains(err.Error(), "interrupted") {
		t.Fatalf("delivery error = %v, want interruption", err)
	}
	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("failed download published %d cache rows", len(entries))
	}
	root := mustArtifactCacheDir(t)
	stored := artifacts.LocalAttemptStoredPath(job.ID, *job.LatestRunID, art.RelPath)
	if _, err := os.Stat(filepath.Join(root, stored)); !os.IsNotExist(err) {
		t.Fatalf("partial cache exists or stat failed: %v", err)
	}
}

func TestCloudArtifactCacheWriteFailureDoesNotTruncateStdout(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	database, job := setupLaunchArtifactJobWithDB(t)
	if err := db.CloseAttempt(database, job.ID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	begin := beginArtifactCacheStage
	t.Cleanup(func() { beginArtifactCacheStage = begin })
	beginArtifactCacheStage = func() (*artifacts.CacheCaptureStage, *os.File, error) {
		stage, body, err := begin()
		if err != nil {
			return nil, nil, err
		}
		if err := body.Close(); err != nil {
			return nil, nil, err
		}
		reopened, err := os.Open(stage.Path) // Reads succeed; cache writes fail.
		if err != nil {
			return nil, nil, err
		}
		return stage, reopened, nil
	}
	const content = "first-second"
	store := &fakeCloudArtifactStore{objects: map[string][]byte{"stream-key": []byte(content)}}
	art := resolvedArtifact{
		RelPath: "output/stream.bin", SizeBytes: int64(len(content)), sizeKnown: true,
		Source:    artifactSourceCloud,
		cloudFile: &runner.OutputFile{RelPath: "output/stream.bin", R2Key: "stream-key"},
	}
	var stdout bytes.Buffer
	command := &cobra.Command{}
	command.SetOut(&stdout)
	if err := deliverCloudArtifactAndCache(command, database, store, job, art, "-"); err != nil {
		t.Fatalf("optional cache failure broke download: %v", err)
	}
	if stdout.String() != content {
		t.Fatalf("stdout = %q, want %q", stdout.String(), content)
	}
	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Fatalf("failed cache write published cache rows: %+v", entries)
	}
	root := mustArtifactCacheDir(t)
	stored := artifacts.LocalAttemptStoredPath(job.ID, *job.LatestRunID, art.RelPath)
	if _, err := os.Stat(filepath.Join(root, stored)); !os.IsNotExist(err) {
		t.Fatalf("failed cache write published file: %v", err)
	}
	staging := filepath.Join(root, "staging")
	if leftovers, err := os.ReadDir(staging); err == nil && len(leftovers) > 0 {
		t.Fatalf("failed cache write left staging entries %v", leftovers)
	}
}

func setupLaunchArtifactJobWithDB(t *testing.T) (*sql.DB, *db.Job) {
	t.Helper()
	isolateArtifactStores(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	return database, job
}

func setupLaunchArtifactJob(t *testing.T) *db.Job {
	t.Helper()
	_, job := setupLaunchArtifactJobWithDB(t)
	return job
}

func TestDownloadSingleCloudFileToPath_ArtifactsPathFromConventionOutputs(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	if job.LatestRunID == nil {
		t.Fatal("job missing latest run id")
	}
	runID := *job.LatestRunID
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "artifacts/summary.md": []byte("summary\n"),
		},
	}

	dest := filepath.Join(t.TempDir(), "summary.md")
	if err := downloadSingleCloudFileToPath(&cobra.Command{}, database, store, job, runner.OutputFile{RelPath: "artifacts/summary.md"}, dest, false); err != nil {
		t.Fatalf("downloadSingleCloudFileToPath: %v", err)
	}
	data, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if string(data) != "summary\n" {
		t.Fatalf("downloaded content = %q, want summary", data)
	}
}

func TestDownloadSingleCloudFileToPath_UsesListedR2Key(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	if job.LatestRunID == nil {
		t.Fatal("job missing latest run id")
	}
	runID := *job.LatestRunID
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/summary.md"
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			key: []byte("summary\n"),
		},
		objectExistsOverride: map[string]bool{
			key: false,
		},
	}

	dest := filepath.Join(t.TempDir(), "summary.md")
	if err := downloadSingleCloudFileToPath(&cobra.Command{}, database, store, job, runner.OutputFile{RelPath: "output/summary.md", SizeBytes: 8, R2Key: key}, dest, false); err != nil {
		t.Fatalf("downloadSingleCloudFileToPath: %v", err)
	}
	data, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if string(data) != "summary\n" {
		t.Fatalf("downloaded content = %q, want summary", data)
	}
}

func TestDeliverArtifactToken_BasenameMatchesArtifactsConventionOutput(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	runID := int64(0)
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "artifacts/summary.md": []byte("summary\n"),
		},
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	oldOutput := artifactOutput
	artifactOutput = "-"
	t.Cleanup(func() {
		buildArtifactR2Client = oldBuild
		artifactOutput = oldOutput
	})

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := deliverArtifactToken(cmd, database, job.ID, job, "summary.md", false, false); err != nil {
		t.Fatalf("deliverArtifactToken: %v", err)
	}
	if got := out.String(); got != "summary\n" {
		t.Fatalf("stdout = %q, want summary", got)
	}
}

func TestDeliverArtifactToken_PrefersFinalCloudObjectOverPreEndCache(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	if job.LatestRunID == nil {
		t.Fatal("job missing latest run id")
	}
	runID := *job.LatestRunID

	staleSource := filepath.Join(t.TempDir(), "result.json")
	if err := os.WriteFile(staleSource, []byte(`{"policies":["early"]}`+"\n"), 0o644); err != nil {
		t.Fatalf("write stale source: %v", err)
	}
	if err := artifacts.StoreLocalArtifact(database, job.ID, "output/result.json", staleSource); err != nil {
		t.Fatalf("StoreLocalArtifact: %v", err)
	}
	end := time.Now().Unix()
	if _, err := database.Exec(`UPDATE artifacts SET created_at = ? WHERE job_id = ? AND path = ?`, end-10, job.ID, "output/result.json"); err != nil {
		t.Fatalf("backdate cached artifact: %v", err)
	}
	if err := db.CloseAttempt(database, job.ID, db.StatusCompleted, intPtr(0), end); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}
	job, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/result.json": []byte(`{"policies":["early","final"]}` + "\n"),
		},
	}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	oldOutput := artifactOutput
	artifactOutput = "-"
	t.Cleanup(func() {
		buildArtifactR2Client = oldBuild
		artifactOutput = oldOutput
	})

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := deliverArtifactToken(cmd, database, job.ID, job, "output/result.json", false, false); err != nil {
		t.Fatalf("deliverArtifactToken: %v", err)
	}
	if got := out.String(); got != "{\"policies\":[\"early\",\"final\"]}\n" {
		t.Fatalf("stdout = %q, want final cloud artifact", got)
	}
}

func TestRunArtifactCatFallsBackToCloudOutputPath(t *testing.T) {
	_, job := setupLaunchArtifactJobWithDB(t)
	runID := int64(0)
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/exp049/summary.md": []byte("summary\n"),
		},
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runArtifactCat(cmd, []string{strconv.FormatInt(job.ID, 10), "output/exp049/summary.md"}); err != nil {
		t.Fatalf("runArtifactCat: %v", err)
	}
	if got := out.String(); got != "summary\n" {
		t.Fatalf("stdout = %q, want summary", got)
	}
}

func TestRunArtifactCatResolvesArtifactFileWithOutputPrefix(t *testing.T) {
	_, job := setupLaunchArtifactJobWithDB(t)
	runID := int64(0)
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptArtifactFilesPrefix(job.ID, runID) + "output/exp_037/results.json": []byte(`{"ok":true}` + "\n"),
		},
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runArtifactCat(cmd, []string{strconv.FormatInt(job.ID, 10), "output/exp_037/results.json"}); err != nil {
		t.Fatalf("runArtifactCat: %v", err)
	}
	if got := out.String(); got != "{\"ok\":true}\n" {
		t.Fatalf("stdout = %q, want JSON result", got)
	}
}

func TestRunArtifactCatFallsBackToCloudArtifactsAliasPath(t *testing.T) {
	_, job := setupLaunchArtifactJobWithDB(t)
	runID := int64(0)
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "artifacts/summary.md": []byte("summary\n"),
		},
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runArtifactCat(cmd, []string{strconv.FormatInt(job.ID, 10), "artifacts/summary.md"}); err != nil {
		t.Fatalf("runArtifactCat: %v", err)
	}
	if got := out.String(); got != "summary\n" {
		t.Fatalf("stdout = %q, want summary", got)
	}
}

func TestFetchAllArtifactsDownloadsCachedAndCloudOutputs(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	t.Setenv("HOME", t.TempDir())
	runID := int64(0)
	sourceDir := t.TempDir()
	cachedSource := filepath.Join(sourceDir, "cached.txt")
	if err := os.WriteFile(cachedSource, []byte("cached\n"), 0o644); err != nil {
		t.Fatalf("write cached source: %v", err)
	}
	if err := artifacts.StoreLocalArtifact(database, job.ID, "output/cached.txt", cachedSource); err != nil {
		t.Fatalf("StoreLocalArtifact: %v", err)
	}
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/cached.txt": []byte("cloud duplicate\n"),
			r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/cloud.txt":  []byte("cloud\n"),
		},
	}

	oldBuild := buildArtifactR2Client
	oldOutput := artifactOutput
	oldParallel := artifactParallel
	outputDir := t.TempDir()
	buildArtifactR2Client = func() cloudOutputStore { return store }
	artifactOutput = outputDir
	artifactParallel = 1
	t.Cleanup(func() {
		buildArtifactR2Client = oldBuild
		artifactOutput = oldOutput
		artifactParallel = oldParallel
	})

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := fetchAllArtifactsForJobs(cmd, []int64{job.ID}); err != nil {
		t.Fatalf("fetchAllArtifactsForJobs: %v", err)
	}

	cachedDest := filepath.Join(outputDir, ids.FormatJobID(job.ID), "output", "cached.txt")
	cachedData, err := os.ReadFile(cachedDest)
	if err != nil {
		t.Fatalf("read cached dest: %v", err)
	}
	if string(cachedData) != "cached\n" {
		t.Fatalf("cached dest = %q, want cached content", cachedData)
	}

	cloudDest := filepath.Join(outputDir, ids.FormatJobID(job.ID), "output", "cloud.txt")
	cloudData, err := os.ReadFile(cloudDest)
	if err != nil {
		t.Fatalf("read cloud dest: %v", err)
	}
	if string(cloudData) != "cloud\n" {
		t.Fatalf("cloud dest = %q, want cloud content", cloudData)
	}
}

// stallingCloudStore reports objects as present but fails every transfer,
// simulating a download that stalls past the idle timeout.
type stallingCloudStore struct {
	*fakeCloudArtifactStore
}

func (s *stallingCloudStore) DownloadObjectToWriterWithIdleTimeout(context.Context, string, io.Writer, time.Duration) (int64, error) {
	return 0, errors.New("download stalled: no progress for 2m0s")
}

func (s *stallingCloudStore) DownloadObjectToFileWithIdleTimeout(context.Context, string, string, time.Duration) (int64, error) {
	return 0, errors.New("download stalled: no progress for 2m0s")
}

func TestDeliverArtifactToken_StallErrorIsNotReportedAsNotFound(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	store := &stallingCloudStore{&fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(job.ID, 0) + "output/representations/train.pkl": []byte("payload"),
		},
	}}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	oldOutput := artifactOutput
	artifactOutput = t.TempDir()
	t.Cleanup(func() {
		buildArtifactR2Client = oldBuild
		artifactOutput = oldOutput
	})

	err := deliverArtifactToken(&cobra.Command{}, database, job.ID, job, "output/representations/train.pkl", false, false)
	if err == nil {
		t.Fatal("expected stall error")
	}
	if !strings.Contains(err.Error(), "stalled") {
		t.Fatalf("error = %q, want the stall cause preserved", err)
	}
	if strings.Contains(err.Error(), "not found") {
		t.Fatalf("error = %q, must not be masked as not-found", err)
	}
}

func TestDeliverArtifactToken_FindsSupersededRunArtifact(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	instanceID := *job.LaunchID
	if _, err := db.CreateAttempt(database, job.ID, "vastai:99999", &instanceID, db.StatusQueued); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	job, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LatestRunID == nil || *job.LatestRunID == 0 {
		t.Fatalf("latest_run_id = %v, want non-zero", job.LatestRunID)
	}
	// Upload lives under a run that is neither latest_run_id nor run zero —
	// the superseded-attempt case (latest_run_id moved past the run that ran).
	supersededRun := *job.LatestRunID + 17
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(job.ID, supersededRun) + "output/result.json": []byte("superseded\n"),
		},
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	oldOutput := artifactOutput
	artifactOutput = "-"
	t.Cleanup(func() {
		buildArtifactR2Client = oldBuild
		artifactOutput = oldOutput
	})

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := deliverArtifactToken(cmd, database, job.ID, job, "output/result.json", false, false); err != nil {
		t.Fatalf("deliverArtifactToken: %v", err)
	}
	if got := out.String(); got != "superseded\n" {
		t.Fatalf("stdout = %q, want superseded content", got)
	}
}

func TestRunArtifactCat_InventoryHostJobReadsR2Outputs(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "echo hi", "inventory r2")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(jobID, 0) + "output/metrics.json": []byte("{\"acc\":1}\n"),
		},
	}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runArtifactCat(cmd, []string{strconv.FormatInt(jobID, 10), "output/metrics.json"}); err != nil {
		t.Fatalf("runArtifactCat: %v", err)
	}
	if got := out.String(); got != "{\"acc\":1}\n" {
		t.Fatalf("stdout = %q, want R2 content", got)
	}
}

func TestFetchArtifactForJobs_SyncsOnDemandFromInventoryHost(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "echo hi", "on-demand sync")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return nil }
	oldSync := syncArtifactsForJobFunc
	t.Cleanup(func() {
		buildArtifactR2Client = oldBuild
		syncArtifactsForJobFunc = oldSync
	})
	sourceDir := t.TempDir()
	sourcePath := filepath.Join(sourceDir, "result.json")
	if err := os.WriteFile(sourcePath, []byte("from host\n"), 0o644); err != nil {
		t.Fatalf("write source: %v", err)
	}
	syncCalled := false
	syncArtifactsForJobFunc = func(database *sql.DB, job *db.Job, _ *r2.Client, _ time.Duration) error {
		syncCalled = true
		return artifacts.StoreLocalArtifact(database, job.ID, "output/result.json", sourcePath)
	}

	outDir := t.TempDir()
	oldOutput := artifactOutput
	artifactOutput = filepath.Join(outDir, "result.json")
	t.Cleanup(func() { artifactOutput = oldOutput })

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := fetchArtifactForJobs(cmd, []int64{jobID}, "output/result.json"); err != nil {
		t.Fatalf("fetchArtifactForJobs: %v", err)
	}
	if !syncCalled {
		t.Fatal("expected on-demand sync")
	}
	data, err := os.ReadFile(filepath.Join(outDir, "result.json"))
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if string(data) != "from host\n" {
		t.Fatalf("dest = %q, want host content", data)
	}
}

func TestFetchArtifactForJobs_NotFoundNamesCheckedSources(t *testing.T) {
	db.SetupTestDB(t)
	database, err := db.Open()
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "echo hi", "not found msg")
	database.Close()
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return nil }
	oldSync := syncArtifactsForJobFunc
	syncArtifactsForJobFunc = func(*sql.DB, *db.Job, *r2.Client, time.Duration) error { return nil }
	t.Cleanup(func() {
		buildArtifactR2Client = oldBuild
		syncArtifactsForJobFunc = oldSync
	})

	err = fetchArtifactForJobs(&cobra.Command{}, []int64{jobID}, "output/missing.json")
	if err == nil {
		t.Fatal("expected not-found error")
	}
	if !strings.Contains(err.Error(), "host-alpha") {
		t.Fatalf("error = %q, want the checked host named", err)
	}
}

// TestArtifactListRowsAreRetrievableByCat is the list/get agreement
// regression (bugs wb11, wb16, wb20, wb40): every row `artifact list`
// prints must be retrievable by `artifact cat` using the exact path the
// listing showed, because both sides now consume resolveJobArtifacts.
func TestArtifactListRowsAreRetrievableByCat(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	t.Setenv("HOME", t.TempDir())

	cachedSource := filepath.Join(t.TempDir(), "cached.txt")
	if err := os.WriteFile(cachedSource, []byte("cached\n"), 0o644); err != nil {
		t.Fatalf("write cached source: %v", err)
	}
	if err := artifacts.StoreLocalArtifact(database, job.ID, "output/cached.txt", cachedSource); err != nil {
		t.Fatalf("StoreLocalArtifact: %v", err)
	}
	runID := int64(0)
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/cloud.txt":            []byte("cloud\n"),
			r2keys.JobAttemptArtifactFilesPrefix(job.ID, runID) + "output/produced.bin":   []byte("produced\n"),
			r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "artifacts/literal-alias.txt": []byte("alias\n"),
		},
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	oldListSync := artifactListSync
	artifactListSync = false
	t.Cleanup(func() {
		buildArtifactR2Client = oldBuild
		artifactListSync = oldListSync
	})

	var listOut bytes.Buffer
	listCmd := &cobra.Command{}
	listCmd.SetOut(&listOut)
	if err := runArtifactList(listCmd, []string{strconv.FormatInt(job.ID, 10)}); err != nil {
		t.Fatalf("runArtifactList: %v", err)
	}

	var paths []string
	for _, line := range strings.Split(strings.TrimSpace(listOut.String()), "\n") {
		fields := strings.Split(line, "\t")
		if len(fields) < 2 {
			t.Fatalf("unexpected list line %q", line)
		}
		paths = append(paths, fields[1])
	}
	if len(paths) != 4 {
		t.Fatalf("list rows = %v, want cached + 3 cloud rows", paths)
	}

	for _, path := range paths {
		var catOut bytes.Buffer
		catCmd := &cobra.Command{}
		catCmd.SetOut(&catOut)
		if err := runArtifactCat(catCmd, []string{strconv.FormatInt(job.ID, 10), path}); err != nil {
			t.Fatalf("runArtifactCat(%q): listed row not retrievable: %v", path, err)
		}
		if catOut.Len() == 0 {
			t.Fatalf("runArtifactCat(%q): no content", path)
		}
	}
}

func TestArtifactCatFallsThroughWhenCachedFileMissing(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	t.Setenv("HOME", t.TempDir())

	runID := *job.LatestRunID
	_, err := database.Exec(
		`INSERT INTO artifacts (job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at)
		 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
		job.ID, runID, "result", "output/result.txt",
		filepath.Join(strconv.FormatInt(job.ID, 10), "missing", "result.txt"),
		6, "", time.Now().Unix(),
	)
	if err != nil {
		t.Fatalf("insert missing-cache artifact: %v", err)
	}
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/result.txt"
	store := &fakeCloudArtifactStore{objects: map[string][]byte{key: []byte("exact\n")}}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runArtifactCat(cmd, []string{strconv.FormatInt(job.ID, 10), "output/result.txt"}); err != nil {
		t.Fatalf("runArtifactCat from recorded attempt: %v", err)
	}
	if got := out.String(); got != "exact\n" {
		t.Fatalf("stdout = %q, want exact attempt bytes", got)
	}
}

// TestArtifactListHostRowRetrievableByCat covers the host_data pointer
// source of the shared resolver: a listed pointer row is retrieved through
// the on-demand host sync the row's handle encodes.
func TestArtifactListHostRowRetrievableByCat(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())
	isolateArtifactStores(t)
	if err := dataloc.InitSchema(database); err != nil {
		t.Fatalf("InitSchema: %v", err)
	}
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "echo hi", "host pointer row")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := dataloc.RecordAsset(database, dataloc.HostDataEntry{
		Host: "host-alpha",
		Asset: dataloc.DataAsset{
			Kind: dataloc.AssetJobOutput,
			ID:   fmt.Sprintf("%d/output/result.json", jobID),
		},
		Path:      fmt.Sprintf("~/.cache/weft/artifacts/%d/1/outputs/output/result.json", jobID),
		SizeBytes: 12,
		LastSeen:  time.Now(),
	}); err != nil {
		t.Fatalf("RecordAsset: %v", err)
	}

	sourcePath := filepath.Join(t.TempDir(), "result.json")
	if err := os.WriteFile(sourcePath, []byte("from host\n"), 0o644); err != nil {
		t.Fatalf("write source: %v", err)
	}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return nil }
	oldSync := syncArtifactsForJobFunc
	syncArtifactsForJobFunc = func(database *sql.DB, job *db.Job, _ *r2.Client, _ time.Duration) error {
		return artifacts.StoreLocalArtifact(database, job.ID, "output/result.json", sourcePath)
	}
	oldListSync := artifactListSync
	artifactListSync = false
	t.Cleanup(func() {
		buildArtifactR2Client = oldBuild
		syncArtifactsForJobFunc = oldSync
		artifactListSync = oldListSync
	})

	var listOut bytes.Buffer
	listCmd := &cobra.Command{}
	listCmd.SetOut(&listOut)
	if err := runArtifactList(listCmd, []string{strconv.FormatInt(jobID, 10)}); err != nil {
		t.Fatalf("runArtifactList: %v", err)
	}
	line := strings.TrimSpace(listOut.String())
	fields := strings.Split(line, "\t")
	if len(fields) < 2 || fields[0] != "output" {
		t.Fatalf("list output = %q, want a host pointer row", line)
	}

	var catOut bytes.Buffer
	catCmd := &cobra.Command{}
	catCmd.SetOut(&catOut)
	if err := runArtifactCat(catCmd, []string{strconv.FormatInt(jobID, 10), fields[1]}); err != nil {
		t.Fatalf("runArtifactCat(%q): listed host row not retrievable: %v", fields[1], err)
	}
	if got := catOut.String(); got != "from host\n" {
		t.Fatalf("stdout = %q, want host content", got)
	}
}

func TestListCloudJobOutputFiles_DedupesArtifactSpelling(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	payload := []byte("same payload")
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptOutputsPrefix(job.ID, 0) + "output/train.pkl":       payload,
			r2keys.JobAttemptArtifactFilesPrefix(job.ID, 0) + "output/train.pkl": payload,
		},
	}

	files, err := listCloudJobOutputFiles(database, store, job)
	if err != nil {
		t.Fatalf("listCloudJobOutputFiles: %v", err)
	}
	if len(files) != 1 {
		t.Fatalf("files = %+v, want the legacy dual representation collapsed to one row", files)
	}
	if files[0].RelPath != "output/train.pkl" {
		t.Fatalf("RelPath = %q, want plain spelling preferred", files[0].RelPath)
	}
}

// TestListCloudJobOutputFiles_SurfacesListError guards wb40: an R2 ListObjects
// failure must surface as a non-nil error, distinct from a clean-empty listing.
// Reporting the same empty result for both lets an unreachable R2 masquerade as
// "no cloud artifacts".
func TestListCloudJobOutputFiles_SurfacesListError(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)

	// Clean-empty: no objects, no injected error → empty result, nil error.
	empty := &fakeCloudArtifactStore{objects: map[string][]byte{}}
	files, err := listCloudJobOutputFiles(database, empty, job)
	if err != nil {
		t.Fatalf("clean-empty listing should not error: %v", err)
	}
	if len(files) != 0 {
		t.Fatalf("clean-empty listing should be empty, got %+v", files)
	}

	// List failure: every ListObjects errors → empty result but a non-nil error.
	failing := &fakeCloudArtifactStore{objects: map[string][]byte{}, listErr: fmt.Errorf("R2 timeout")}
	files, err = listCloudJobOutputFiles(database, failing, job)
	if err == nil {
		t.Fatalf("R2 list failure should surface an error, got files=%+v", files)
	}
}

// TestListCloudOutputFilesForRuns_NewestAttemptWins guards wb70. A resumed
// job uploads one object per attempt under the same rel path, each longer
// than the last, so several runs offer that path at different sizes. The
// listings run concurrently; keeping whichever returned first made the
// choice a goroutine race, and `weft artifact get` could hand back an early
// attempt's partial output as the job's result — undetectably, since every
// object is intact and internally consistent. Resolution must follow the
// caller's candidate order (newest attempt first) instead.
func TestListCloudOutputFilesForRuns_NewestAttemptWins(t *testing.T) {
	const jobID = int64(6218)
	latest, stale := int64(40944), int64(40851)
	rel := "outputs/experiments/exp087/full/screen.jsonl"

	latestPrefix := r2keys.JobAttemptOutputsPrefix(jobID, latest)
	stalePrefix := r2keys.JobAttemptOutputsPrefix(jobID, stale)
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			latestPrefix + rel: []byte("1132 rows worth"),
			stalePrefix + rel:  []byte("397 rows"),
		},
		// Hand the stale attempt's listing back first, every time.
		listDelay: map[string]time.Duration{latestPrefix: 30 * time.Millisecond},
	}

	files, err := listCloudOutputFilesForRuns(store, jobID, []int64{latest, stale})
	if err != nil {
		t.Fatalf("list: %v", err)
	}

	var matched []runner.OutputFile
	for _, f := range files {
		if f.RelPath == rel {
			matched = append(matched, f)
		}
	}
	if len(matched) != 1 {
		t.Fatalf("want exactly one row for %s, got %+v", rel, matched)
	}
	if matched[0].R2Key != latestPrefix+rel {
		t.Errorf("R2Key = %q, want the newest attempt's object %q", matched[0].R2Key, latestPrefix+rel)
	}
	if want := int64(len(store.objects[latestPrefix+rel])); matched[0].SizeBytes != want {
		t.Errorf("SizeBytes = %d, want %d (the newest attempt's)", matched[0].SizeBytes, want)
	}
}

func TestSyncCloudJobArtifactsWithStore_DirectoryArtifact(t *testing.T) {
	database := db.SetupTestDB(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	isolateArtifactStores(t)

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	runID := int64(0)
	if job.LatestRunID != nil {
		runID = *job.LatestRunID
	}
	manifestKey := r2keys.JobAttemptArtifactManifest(job.ID, runID)
	filesPrefix := r2keys.JobAttemptArtifactFilesPrefix(job.ID, runID)

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			manifestKey: []byte(`{"artifacts":[{"path":"cache/representations"}]}`),
			filesPrefix + "cache/representations/a.txt":        []byte("alpha"),
			filesPrefix + "cache/representations/nested/b.txt": []byte("beta"),
		},
	}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("added = %d, want 1", result.Added)
	}

	root := mustArtifactCacheDir(t)
	attemptRoot := filepath.Join(root, strconv.FormatInt(job.ID, 10), "attempts", strconv.FormatInt(runID, 10))
	if _, err := os.Stat(filepath.Join(attemptRoot, "cache", "representations")); !os.IsNotExist(err) {
		t.Fatalf("directory must remain metadata-only after sync: %v", err)
	}
	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		t.Fatalf("ListArtifactsByJob: %v", err)
	}
	if len(entries) != 1 || entries[0].Path != "cache/representations" || entries[0].SHA256 != "" {
		t.Fatalf("directory metadata = %+v, want one un-cached declaration", entries)
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })
	oldOutput := artifactOutput
	dest := filepath.Join(t.TempDir(), "representations")
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })
	cmd := &cobra.Command{}
	cmd.SetOut(io.Discard)
	if err := deliverArtifactToken(cmd, database, job.ID, job, "cache/representations", false, false); err != nil {
		t.Fatalf("explicit directory retrieval: %v", err)
	}
	for path, want := range map[string]string{"a.txt": "alpha", "nested/b.txt": "beta"} {
		got, err := os.ReadFile(filepath.Join(dest, path))
		if err != nil || string(got) != want {
			t.Fatalf("retrieved %s = %q, %v; want %q", path, got, err, want)
		}
	}
}

func TestSyncCloudJobArtifacts_PartialFailureFidelity(t *testing.T) {
	for _, failure := range []string{"none", "absent", "list", "download"} {
		t.Run(failure, func(t *testing.T) {
			database, job := setupLaunchArtifactJobWithDB(t)
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			setCacheConfig(t, 0, 16)
			staleRun := *job.LatestRunID
			runID, err := db.CreateAttempt(database, job.ID, "", nil, db.StatusRunning)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.CloseAttempt(database, job.ID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			job, err = db.GetJobByID(database, job.ID)
			if err != nil {
				t.Fatal(err)
			}
			const rel = "output/exp520-rerun/rep10.json"
			prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
			// The main output exceeds the entry limit; smaller siblings can
			// be cached independently while its exact metadata is registered.
			payload := bytes.Repeat([]byte("x"), 32)
			store := &fakeCloudArtifactStore{
				objects: map[string][]byte{
					r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"path":"output/missing/"},{"path":"output/exp520-rerun/rep10.json"},{"path":"output/exp520-rerun/rep10.json.partial"},{"path":"output/exp520-rerun/rep10.vllm_server.log"}]}`),
					prefix + rel:              payload,
					prefix + rel + ".partial": []byte("partial"),
					prefix + "output/exp520-rerun/rep10.vllm_server.log":      []byte("log"),
					r2keys.JobAttemptOutputsPrefix(job.ID, staleRun) + rel:    []byte("stale attempt"),
					r2keys.JobAttemptArtifactFilesPrefix(job.ID, runID) + rel: []byte("legacy fallback"),
				},
			}
			probeErr := errors.New("R2 unavailable")
			switch failure {
			case "absent":
				delete(store.objects, prefix+rel)
				delete(store.objects, r2keys.JobAttemptArtifactFilesPrefix(job.ID, runID)+rel)
			case "list":
				store.listErrByPrefix = map[string]error{prefix + rel: probeErr}
			case "download":
				store.readerErr = map[string]error{prefix + rel + ".partial": probeErr}
			}
			prevWarn := syncOutputWarnf
			var warnings strings.Builder
			syncOutputWarnf = func(format string, args ...any) { fmt.Fprintf(&warnings, format, args...) }
			t.Cleanup(func() { syncOutputWarnf = prevWarn })

			result, syncErr := syncCloudJobArtifactsWithStore(database, store, job)
			if failure == "list" {
				if !errors.Is(syncErr, errCloudArtifactSyncIncomplete) || !errors.Is(syncErr, probeErr) || !strings.Contains(syncErr.Error(), rel) {
					t.Fatalf("error = %v, want incomplete metadata discovery retaining listing cause", syncErr)
				}
			} else if syncErr != nil {
				t.Fatalf("optional cache failure or confirmed absence invalidated metadata: %v", syncErr)
			}
			if failure == "download" && (!strings.Contains(warnings.String(), rel+".partial") || !strings.Contains(warnings.String(), probeErr.Error())) {
				t.Fatalf("missing optional cache warning: %q", warnings.String())
			}
			wantAdded := 3
			if failure == "absent" || failure == "list" {
				wantAdded = 2
			}
			if result.Added != wantAdded || result.Skipped != 4-wantAdded {
				t.Fatalf("result = %+v, want %d metadata rows, %d skipped", result, wantAdded, 4-wantAdded)
			}
			root := mustArtifactCacheDir(t)
			if _, err := os.Stat(filepath.Join(root, artifacts.LocalAttemptStoredPath(job.ID, runID, rel))); !os.IsNotExist(err) {
				t.Fatalf("oversized output must remain metadata-only: %v", err)
			}
			rows, err := db.ListArtifactsByRun(database, runID)
			if err != nil || len(rows) != wantAdded {
				t.Fatalf("current run metadata = %+v, %v", rows, err)
			}
			for _, suffix := range []string{".partial", ".vllm_server.log"} {
				sibling := strings.TrimSuffix(rel, ".json") + suffix
				if suffix == ".partial" {
					sibling = rel + suffix
				}
				_, err := os.Stat(filepath.Join(root, artifacts.LocalAttemptStoredPath(job.ID, runID, sibling)))
				if failure == "download" && suffix == ".partial" {
					if !os.IsNotExist(err) {
						t.Fatalf("failed optional cache write published %s: %v", sibling, err)
					}
				} else if err != nil {
					t.Fatalf("missing admitted sibling %s: %v", sibling, err)
				}
			}
		})
	}
}

func TestRunArtifactSync_ReportsPartialTransferFailure(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	if err := db.SetJobOutputDirs(database, job.ID, []string{"outputs"}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", t.TempDir())
	prevCloud, prevOutputs := syncCloudJobArtifactsFunc, syncJobOutputsFunc
	t.Cleanup(func() { syncCloudJobArtifactsFunc, syncJobOutputsFunc = prevCloud, prevOutputs })
	syncCloudJobArtifactsFunc = func(*sql.DB, *r2.Client, *db.Job) (artifacts.SyncResult, error) {
		return artifacts.SyncResult{Added: 1, Skipped: 9}, fmt.Errorf("%w: output/result.json: R2 unavailable", errCloudArtifactSyncIncomplete)
	}
	syncJobOutputsFunc = func(*sql.DB, *db.Job) (artifacts.SyncResult, error) { return artifacts.SyncResult{Added: 1}, nil }
	c := &cobra.Command{}
	var out bytes.Buffer
	c.SetOut(&out)
	if err := runArtifactSync(c, []string{ids.FormatJobID(job.ID)}); err == nil {
		t.Fatal("successful convention-output sync masked the failed declared payload")
	}
}

func TestSyncArtifactsForPinnedJob_DoesNotReplaceFailedCloudPayload(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "~/code/project", "echo hi", "pinned inventory")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Hash: "manifest-a"}},
	}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	prevCloud := syncCloudJobArtifactsFunc
	prevLocal := syncLocalJobArtifacts
	t.Cleanup(func() {
		syncCloudJobArtifactsFunc = prevCloud
		syncLocalJobArtifacts = prevLocal
	})
	syncCloudJobArtifactsFunc = func(*sql.DB, *r2.Client, *db.Job) (artifacts.SyncResult, error) {
		return artifacts.SyncResult{Added: 1, Skipped: 1}, errCloudArtifactSyncIncomplete
	}
	syncLocalJobArtifacts = func(*sql.DB, *db.Job, time.Duration) (artifacts.SyncResult, error) {
		t.Fatal("host fallback must not replace a failed attempt-scoped cloud payload")
		return artifacts.SyncResult{}, nil
	}
	if err := syncArtifactsForJob(database, job, &r2.Client{}, time.Second); !errors.Is(err, errCloudArtifactSyncIncomplete) {
		t.Fatalf("error = %v, want incomplete cloud sync", err)
	}
}

func TestSyncArtifactsForJobDoesNotReplaceUnknownCustody(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "/project", "echo hi", "retained artifact")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobOutputDirs(database, jobID, []string{"output"}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	previousLocal, previousOutputs := syncLocalJobArtifacts, syncJobOutputsFunc
	t.Cleanup(func() {
		syncLocalJobArtifacts, syncJobOutputsFunc = previousLocal, previousOutputs
	})
	syncLocalJobArtifacts = func(*sql.DB, *db.Job, time.Duration) (artifacts.SyncResult, error) {
		return artifacts.SyncResult{}, fmt.Errorf("%w: incomplete snapshot", artifacts.ErrCustodyUnavailable)
	}
	syncJobOutputsFunc = func(*sql.DB, *db.Job) (artifacts.SyncResult, error) {
		t.Fatal("unknown custody must not serve mutable working-directory outputs")
		return artifacts.SyncResult{}, nil
	}
	if err := syncArtifactsForJob(database, job, nil, time.Second); !errors.Is(err, artifacts.ErrCustodyUnavailable) {
		t.Fatalf("custody error = %v", err)
	}
	var out bytes.Buffer
	command := &cobra.Command{}
	command.SetOut(&out)
	if err := runArtifactSync(command, []string{ids.FormatJobID(jobID)}); err == nil || !strings.Contains(err.Error(), artifacts.ErrCustodyUnavailable.Error()) {
		t.Fatalf("explicit sync custody error = %v", err)
	}
}

func TestSyncCloudJobArtifactsWithStore_ConventionOutputBackingAndLegacyFallback(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	tests := []struct {
		name      string
		objectKey func(jobID, runID int64) string
	}{
		{
			name: "canonical outputs object",
			objectKey: func(jobID, runID int64) string {
				return r2keys.JobAttemptOutputsPrefix(jobID, runID) + "output/model.pt"
			},
		},
		{
			name: "legacy artifact-files object",
			objectKey: func(jobID, runID int64) string {
				return r2keys.JobAttemptArtifactFilesPrefix(jobID, runID) + "output/model.pt"
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			database, job := setupLaunchArtifactJobWithDB(t)
			runID := *job.LatestRunID
			if err := db.CloseAttempt(database, job.ID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
				t.Fatalf("CloseAttempt: %v", err)
			}
			job, err := db.GetJobByID(database, job.ID)
			if err != nil {
				t.Fatalf("GetJobByID: %v", err)
			}
			store := &fakeCloudArtifactStore{objects: map[string][]byte{
				r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"name":"model","path":"output/model.pt"}]}`),
				tc.objectKey(job.ID, runID):                      []byte("weights"),
			}}

			result, err := syncCloudJobArtifactsWithStore(database, store, job)
			if err != nil {
				t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
			}
			if result.Added != 1 {
				t.Fatalf("added = %d, want 1", result.Added)
			}
			entry, err := db.FindArtifactByNameOrPath(database, job.ID, "model")
			if err != nil {
				t.Fatalf("FindArtifactByNameOrPath: %v", err)
			}
			payload, err := os.ReadFile(cachedBodyPath(t, entry.StoredPath))
			if err != nil {
				t.Fatalf("read cached artifact: %v", err)
			}
			if string(payload) != "weights" {
				t.Fatalf("payload = %q, want weights", payload)
			}
		})
	}
}

func TestSyncCloudJobArtifactsWithStore_PreservesAliasesForOneOutputObject(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	database, job := setupLaunchArtifactJobWithDB(t)
	runID := int64(0)
	if job.LatestRunID != nil {
		runID = *job.LatestRunID
	}
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		r2keys.JobAttemptArtifactManifest(job.ID, runID):                  []byte(`{"artifacts":[{"name":"model","path":"output/model.pt"},{"name":"checkpoint","path":"./output/checkpoints/../model.pt"}]}`),
		r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "output/model.pt": []byte("weights"),
	}}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
	}
	if result.Added != 2 {
		t.Fatalf("added = %d, want both logical aliases", result.Added)
	}
	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		t.Fatalf("ListArtifactsByJob: %v", err)
	}
	if len(entries) != 2 {
		t.Fatalf("artifacts = %+v, want two logical aliases", entries)
	}
	names := map[string]bool{}
	for _, entry := range entries {
		names[entry.Name] = true
	}
	if !names["model"] || !names["checkpoint"] {
		t.Fatalf("artifact names = %v, want model and checkpoint", names)
	}
}

func TestSyncArtifactsForJob_UsesCloudSyncForLaunchJobs(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevLocal := syncLocalJobArtifacts
	prevCloud := syncCloudJobArtifactsFunc
	t.Cleanup(func() {
		syncLocalJobArtifacts = prevLocal
		syncCloudJobArtifactsFunc = prevCloud
	})

	localCalled := false
	cloudCalled := false
	syncLocalJobArtifacts = func(*sql.DB, *db.Job, time.Duration) (artifacts.SyncResult, error) {
		localCalled = true
		return artifacts.SyncResult{}, nil
	}
	syncCloudJobArtifactsFunc = func(*sql.DB, *r2.Client, *db.Job) (artifacts.SyncResult, error) {
		cloudCalled = true
		return artifacts.SyncResult{}, nil
	}

	if err := syncArtifactsForJob(database, job, nil, time.Second); err != nil {
		t.Fatalf("syncArtifactsForJob: %v", err)
	}
	if !cloudCalled {
		t.Fatal("expected cloud sync path")
	}
	if localCalled {
		t.Fatal("did not expect local sync path")
	}
}

func TestDownloadCloudArtifact_MissingObjectWrapsSentinel(t *testing.T) {
	store := &fakeCloudArtifactStore{objects: map[string][]byte{}}

	_, _, err := downloadCloudArtifact(store, "jobs/42/runs/7/files/", "output/missing.json", filepath.Join(t.TempDir(), "missing.json"), time.Second)
	if err == nil {
		t.Fatal("err = nil, want missing artifact error")
	}
	if !errors.Is(err, r2resolve.ErrArtifactMissing) {
		t.Fatalf("errors.Is(err, ErrArtifactMissing) = false; err=%v", err)
	}
}

func TestSyncArtifactsForJob_FallsBackToConventionOutputs(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevCloud := syncCloudJobArtifactsFunc
	prevOutputs := syncJobOutputsFunc
	t.Cleanup(func() {
		syncCloudJobArtifactsFunc = prevCloud
		syncJobOutputsFunc = prevOutputs
	})

	outputsCalled := false
	syncCloudJobArtifactsFunc = func(*sql.DB, *r2.Client, *db.Job) (artifacts.SyncResult, error) {
		return artifacts.SyncResult{}, artifacts.ErrManifestMissing
	}
	syncJobOutputsFunc = func(*sql.DB, *db.Job) (artifacts.SyncResult, error) {
		outputsCalled = true
		return artifacts.SyncResult{Added: 2}, nil
	}

	if err := syncArtifactsForJob(database, job, nil, time.Second); err != nil {
		t.Fatalf("syncArtifactsForJob: %v", err)
	}
	if !outputsCalled {
		t.Fatal("expected convention output fallback")
	}
}

func TestPinnedRuntimeArtifactsSurvivePreCommandFailure(t *testing.T) {
	database := db.SetupTestDB(t)
	sharedDir, runtimeDir, logDir := t.TempDir(), t.TempDir(), t.TempDir()
	for dir, body := range map[string]string{sharedDir: "unrelated submitter output", runtimeDir: "exact preparation output"} {
		if err := os.MkdirAll(filepath.Join(dir, "output"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "output", "proof.txt"), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	started := filepath.Join(runtimeDir, "user-command-started")
	command := fmt.Sprintf("touch %q", started)
	jobID, err := db.RecordJobStarting(database, "host-alpha", sharedDir, command, "pre-command refusal")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Hash: "manifest-a"}},
	}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil {
		t.Fatal("starting job has no physical attempt")
	}
	refused := errors.New("command admission refused")
	exit, err := runner.RunSingleJob(context.Background(), runner.SingleJobConfig{
		JobID: jobID,
		Job: opsqueue.CommandJob{
			RunID: *job.LatestRunID, Dir: sharedDir, Cmd: command,
			SetupPolicy: "none",
		},
		LogDir: logDir, WorkingDir: runtimeDir,
		SampleInterval: time.Hour, WallTime: time.Minute, SetupTimeout: time.Minute,
		SkipProbes: true,
		BeforeCommandStart: func() error {
			return refused
		},
	})
	if !errors.Is(err, refused) || exit.ExitCode != 125 {
		t.Fatalf("pre-command refusal: exit=%+v err=%v", exit, err)
	}
	if _, err := os.Stat(started); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("user command must not execute: %v", err)
	}
	previousCompletion := completionRecordFunc
	t.Cleanup(func() { completionRecordFunc = previousCompletion })
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		record, err := runner.ReadCompletionRecord(runner.NewJobPaths(logDir, jobID))
		return &record, err
	}
	artifactJob, available := hostArtifactJob(job)
	if !available {
		t.Fatal("failed preparation lost its attempt-scoped artifact custody")
	}
	body, err := os.ReadFile(filepath.Join(artifactJob.WorkingDir, "output", "proof.txt"))
	if err != nil {
		t.Fatal(err)
	}
	if string(body) != "exact preparation output" {
		t.Fatalf("artifact reader reached another source tree: %q", body)
	}
}

func TestSyncArtifactsForPinnedJobPrefersR2(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "studio", "~/code/project", "echo hi", "pinned inventory")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Hash: "manifest-a"}},
	}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	previousCloud := syncCloudJobArtifactsFunc
	previousLocal := syncLocalJobArtifacts
	t.Cleanup(func() {
		syncCloudJobArtifactsFunc = previousCloud
		syncLocalJobArtifacts = previousLocal
	})

	cloudCalled := false
	syncCloudJobArtifactsFunc = func(*sql.DB, *r2.Client, *db.Job) (artifacts.SyncResult, error) {
		cloudCalled = true
		return artifacts.SyncResult{Added: 1}, nil
	}
	syncLocalJobArtifacts = func(*sql.DB, *db.Job, time.Duration) (artifacts.SyncResult, error) {
		t.Fatal("host fallback must not run when R2 sync succeeds")
		return artifacts.SyncResult{}, nil
	}

	if err := syncArtifactsForJob(database, job, &r2.Client{}, time.Second); err != nil {
		t.Fatalf("syncArtifactsForJob: %v", err)
	}
	if !cloudCalled {
		t.Fatal("expected R2 sync path")
	}
}

func TestSyncJobOutputsCachesDeclaredOutputDirectoryWithoutCompletionRecord(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	outDir := filepath.Join(workDir, "output", "bayes_course")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatalf("mkdir output dir: %v", err)
	}
	outFile := filepath.Join(outDir, "exp_178.json")
	if err := os.WriteFile(outFile, []byte(`{"ok": true}`), 0o644); err != nil {
		t.Fatalf("write output file: %v", err)
	}

	jobID, err := db.RecordQueued(database, "studio", workDir, "python exp.py", "pep output")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.SetJobOutputs(database, jobID, []string{"output/bayes_course/"}); err != nil {
		t.Fatalf("SetJobOutputs: %v", err)
	}
	if err := db.UpdateStartTime(database, jobID, time.Now().Add(-time.Hour).Unix()); err != nil {
		t.Fatalf("UpdateStartTime: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevCompletion := completionRecordFunc
	prevIsLocal := isLocalJobHostFunc
	t.Cleanup(func() {
		completionRecordFunc = prevCompletion
		isLocalJobHostFunc = prevIsLocal
	})
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		return nil, nil
	}
	// Local discovery is only legitimate when the job executed on this
	// machine (spec: Attribution).
	isLocalJobHostFunc = func(string) bool { return true }

	result, err := syncJobOutputs(database, job)
	if err != nil {
		t.Fatalf("syncJobOutputs: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("Added = %d, want 1", result.Added)
	}

	entries, err := db.ListArtifactsByJob(database, jobID)
	if err != nil {
		t.Fatalf("ListArtifactsByJob: %v", err)
	}
	if len(entries) != 1 {
		t.Fatalf("artifact entries = %+v, want one", entries)
	}
	if entries[0].Path != "output/bayes_course/exp_178.json" {
		t.Fatalf("artifact path = %q", entries[0].Path)
	}
}

// syncJobOutputsTestJob creates a queued inventory-host job whose working dir
// resolves locally, returning the refreshed job row.
func syncJobOutputsTestJob(t *testing.T, database *sql.DB, workDir string, startTime int64) *db.Job {
	t.Helper()
	isolateArtifactStores(t)
	jobID, err := db.RecordQueued(database, "studio", workDir, "python exp.py", "output sync")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if startTime != 0 {
		if err := db.UpdateStartTime(database, jobID, startTime); err != nil {
			t.Fatalf("UpdateStartTime: %v", err)
		}
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	return job
}

// stubSyncJobOutputsRemote installs remote-behavior fakes for syncJobOutputs
// tests: the job's host is treated as remote, and unset hooks fail the test
// if reached.
func stubSyncJobOutputsRemote(t *testing.T) {
	t.Helper()
	prevCompletion := completionRecordFunc
	prevDiscover := discoverRemoteJobOutputFilesFunc
	prevIsLocal := isLocalJobHostFunc
	prevSyncBack := syncOutputFilesBackFunc
	prevWarnf := syncOutputWarnf
	prevCloudOutputs := syncCloudJobOutputsFunc
	t.Cleanup(func() {
		completionRecordFunc = prevCompletion
		discoverRemoteJobOutputFilesFunc = prevDiscover
		isLocalJobHostFunc = prevIsLocal
		syncOutputFilesBackFunc = prevSyncBack
		syncOutputWarnf = prevWarnf
		syncCloudJobOutputsFunc = prevCloudOutputs
	})
	isLocalJobHostFunc = func(string) bool { return false }
	syncCloudJobOutputsFunc = func(*sql.DB, *db.Job) (artifacts.SyncResult, error) {
		return artifacts.SyncResult{}, errR2NotConfigured
	}
	discoverRemoteJobOutputFilesFunc = func(job *db.Job, lower, upper time.Time) ([]runner.OutputFile, error) {
		t.Fatal("remote discovery must not run in this scenario")
		return nil, nil
	}
	syncOutputFilesBackFunc = func(host, remoteDir, localDir string, files []string, totalSizeMB, maxMB int) error {
		t.Fatal("SyncOutputFilesBack must not run in this scenario")
		return nil
	}
	syncOutputWarnf = func(string, ...any) {}
}

// TestSyncJobOutputsSkipsDiscoveryWithoutStartTime: a job with no recorded
// start time has no attribution window; discovery must be skipped with a
// warning instead of matching every file in the tree (live incident:
// wj3871–3873 each swept 182 submitter-local files).
func TestSyncJobOutputsSkipsDiscoveryWithoutStartTime(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(workDir, "output"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	// A submitter-local file that a zero-threshold discovery would have swept.
	if err := os.WriteFile(filepath.Join(workDir, "output", "historic.json"), []byte("{}"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	job := syncJobOutputsTestJob(t, database, workDir, 0)
	stubSyncJobOutputsRemote(t)
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) { return nil, nil }
	var warning string
	syncOutputWarnf = func(format string, args ...any) { warning = fmt.Sprintf(format, args...) }

	result, err := syncJobOutputs(database, job)
	if err != nil {
		t.Fatalf("syncJobOutputs: %v", err)
	}
	if result.Added != 0 {
		t.Fatalf("Added = %d, want 0", result.Added)
	}
	if !strings.Contains(warning, "no recorded start time") {
		t.Fatalf("warning = %q, want start-time skip notice", warning)
	}
	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		t.Fatalf("ListArtifactsByJob: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("artifacts = %+v, want none", entries)
	}
}

// TestSyncJobOutputsNeverRegistersSubmitterLocalFiles: files present in the
// submitter's local working tree are not attributable to a remote job without
// remote corroboration (spec: Attribution), even when they fall inside the
// attempt's time window.
func TestSyncJobOutputsNeverRegistersSubmitterLocalFiles(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(workDir, "output"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "output", "local-only.json"), []byte("{}"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	job := syncJobOutputsTestJob(t, database, workDir, time.Now().Add(-time.Hour).Unix())
	stubSyncJobOutputsRemote(t)
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) { return nil, nil }
	// Remote discovery runs (there IS a window) but finds nothing on the host.
	discoverRemoteJobOutputFilesFunc = func(job *db.Job, lower, upper time.Time) ([]runner.OutputFile, error) {
		return nil, nil
	}

	result, err := syncJobOutputs(database, job)
	if err != nil {
		t.Fatalf("syncJobOutputs: %v", err)
	}
	if result.Added != 0 {
		t.Fatalf("Added = %d, want 0 — local files must not be attributed", result.Added)
	}
	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		t.Fatalf("ListArtifactsByJob: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("artifacts = %+v, want none", entries)
	}
}

// TestSyncJobOutputsSyncsCompletionRecordFiles: a completion record with an
// output_files listing drives the existing rsync-back + store path.
func TestSyncJobOutputsSyncsCompletionRecordFiles(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	runtimeDir := "/Users/agent/.cache/weft/jobs/42/source/project"
	job := syncJobOutputsTestJob(t, database, workDir, time.Now().Add(-time.Hour).Unix())
	stubSyncJobOutputsRemote(t)
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		return &runner.CompletionRecord{
			ExitCode:          0,
			RuntimeWorkingDir: runtimeDir,
			OutputFiles:       []runner.OutputFile{{RelPath: "output/result.json", SizeBytes: 2}},
		}, nil
	}
	var syncedPaths []string
	var syncedRemoteDir string
	syncOutputFilesBackFunc = func(host, remoteDir, localDir string, files []string, totalSizeMB, maxMB int) error {
		syncedRemoteDir = remoteDir
		syncedPaths = files
		path := filepath.Join(localDir, "output", "result.json")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		return os.WriteFile(path, []byte("{}"), 0o644)
	}

	result, err := syncJobOutputs(database, job)
	if err != nil {
		t.Fatalf("syncJobOutputs: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("Added = %d, want 1", result.Added)
	}
	if len(syncedPaths) != 1 || syncedPaths[0] != "output/result.json" {
		t.Fatalf("synced paths = %v", syncedPaths)
	}
	if syncedRemoteDir != runtimeDir {
		t.Fatalf("remote dir = %q, want recorded runtime dir %q", syncedRemoteDir, runtimeDir)
	}
	entry, err := db.FindArtifactByNameOrPath(database, job.ID, "output/result.json")
	if err != nil {
		t.Fatalf("FindArtifactByNameOrPath: %v", err)
	}
	if entry.Path != "output/result.json" {
		t.Fatalf("artifact path = %q", entry.Path)
	}
}

func TestSyncJobOutputsPinnedJobRefusesSharedWorkingDirFallback(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	job := syncJobOutputsTestJob(t, database, t.TempDir(), time.Now().Add(-time.Hour).Unix())
	if err := db.SetJobMetadata(database, job.ID, &db.JobMetadata{
		Source: &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Hash: "manifest-a"}},
	}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}
	job, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	stubSyncJobOutputsRemote(t)
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		return &runner.CompletionRecord{
			ExitCode:    0,
			OutputFiles: []runner.OutputFile{{RelPath: "output/result.json", SizeBytes: 2}},
		}, nil
	}
	var warning string
	syncOutputWarnf = func(format string, args ...any) { warning = fmt.Sprintf(format, args...) }

	result, err := syncJobOutputs(database, job)
	if err != nil {
		t.Fatalf("syncJobOutputs: %v", err)
	}
	if result.Added != 0 {
		t.Fatalf("Added = %d, want 0", result.Added)
	}
	if !strings.Contains(warning, "refusing to inspect the shared working directory") {
		t.Fatalf("warning = %q, want safe pinned-source refusal", warning)
	}
}

// TestSyncJobOutputsRemoteDiscoveryFallback: when the completion record lacks
// output_files, outputs are discovered on the execution host within
// [start − 1s, end + 2m] and fetched through the existing sync path.
func TestSyncJobOutputsRemoteDiscoveryFallback(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	runtimeDir := "/Users/agent/.cache/weft/jobs/42/source/project"
	start := time.Now().Add(-time.Hour).Unix()
	end := start + 600
	job := syncJobOutputsTestJob(t, database, workDir, start)
	stubSyncJobOutputsRemote(t)
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		return &runner.CompletionRecord{ExitCode: 0, StartTime: start, EndTime: end, RuntimeWorkingDir: runtimeDir}, nil
	}
	var gotLower, gotUpper time.Time
	discoverRemoteJobOutputFilesFunc = func(job *db.Job, lower, upper time.Time) ([]runner.OutputFile, error) {
		if job.WorkingDir != runtimeDir {
			t.Fatalf("discovery working dir = %q, want %q", job.WorkingDir, runtimeDir)
		}
		gotLower, gotUpper = lower, upper
		return []runner.OutputFile{{RelPath: "output/found.json", SizeBytes: 2}}, nil
	}
	syncOutputFilesBackFunc = func(host, remoteDir, localDir string, files []string, totalSizeMB, maxMB int) error {
		path := filepath.Join(localDir, "output", "found.json")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		if err := os.WriteFile(path, []byte("{}"), 0o644); err != nil {
			return err
		}
		// rsync -a preserves the remote mtime; the synced copy carries the
		// attempt-window timestamp the post-sync filters check.
		written := time.Unix(start+300, 0)
		return os.Chtimes(path, written, written)
	}

	result, err := syncJobOutputs(database, job)
	if err != nil {
		t.Fatalf("syncJobOutputs: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("Added = %d, want 1", result.Added)
	}
	wantLower := time.Unix(start, 0).Add(-time.Second)
	wantUpper := time.Unix(end, 0).Add(2 * time.Minute)
	if !gotLower.Equal(wantLower) {
		t.Fatalf("discovery lower bound = %v, want %v (start − 1s)", gotLower, wantLower)
	}
	if !gotUpper.Equal(wantUpper) {
		t.Fatalf("discovery upper bound = %v, want %v (end + 2m)", gotUpper, wantUpper)
	}
	if _, err := db.FindArtifactByNameOrPath(database, job.ID, "output/found.json"); err != nil {
		t.Fatalf("FindArtifactByNameOrPath: %v", err)
	}
}

func TestSyncJobOutputsCompletionRecordMissingFallsBackToDiscovery(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	start := time.Now().Add(-time.Hour).Unix()
	job := syncJobOutputsTestJob(t, database, workDir, start)
	stubSyncJobOutputsRemote(t)
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		return nil, errCompletionRecordMissing
	}
	discoverRemoteJobOutputFilesFunc = func(job *db.Job, lower, upper time.Time) ([]runner.OutputFile, error) {
		if lower.IsZero() {
			t.Fatal("discovery lower bound is zero; want start-time-bounded discovery")
		}
		return []runner.OutputFile{{RelPath: "output/missing-record-found.json", SizeBytes: 2}}, nil
	}
	syncOutputFilesBackFunc = func(host, remoteDir, localDir string, files []string, totalSizeMB, maxMB int) error {
		path := filepath.Join(localDir, "output", "missing-record-found.json")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		return os.WriteFile(path, []byte("{}"), 0o644)
	}

	result, err := syncJobOutputs(database, job)
	if err != nil {
		t.Fatalf("syncJobOutputs: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("Added = %d, want 1", result.Added)
	}
	if _, err := db.FindArtifactByNameOrPath(database, job.ID, "output/missing-record-found.json"); err != nil {
		t.Fatalf("FindArtifactByNameOrPath: %v", err)
	}
}

func TestSyncJobOutputsCompletionRecordFetchFailureSkipsDiscovery(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	job := syncJobOutputsTestJob(t, database, workDir, time.Now().Add(-time.Hour).Unix())
	stubSyncJobOutputsRemote(t)
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		return nil, errors.New("fetch completion record from cool30: ssh: connect to host cool30 port 22: Operation timed out")
	}
	discovered := false
	discoverRemoteJobOutputFilesFunc = func(job *db.Job, lower, upper time.Time) ([]runner.OutputFile, error) {
		discovered = true
		return []runner.OutputFile{{RelPath: "output/cross-attributed.json", SizeBytes: 2}}, nil
	}
	syncOutputFilesBackFunc = func(host, remoteDir, localDir string, files []string, totalSizeMB, maxMB int) error {
		path := filepath.Join(localDir, "output", "cross-attributed.json")
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			return err
		}
		return os.WriteFile(path, []byte("{}"), 0o644)
	}
	var warning string
	syncOutputWarnf = func(format string, args ...any) { warning = fmt.Sprintf(format, args...) }

	result, err := syncJobOutputs(database, job)
	if err != nil {
		t.Fatalf("syncJobOutputs: %v", err)
	}
	if result.Added != 0 {
		t.Fatalf("Added = %d, want 0; SSH failure must not fall back to discovery", result.Added)
	}
	if discovered {
		t.Fatal("remote discovery ran after completion-record fetch failure")
	}
	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		t.Fatalf("ListArtifactsByJob: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("artifacts = %+v, want none", entries)
	}
	if !strings.Contains(warning, "could not read completion record") || !strings.Contains(warning, "skipping output discovery") {
		t.Fatalf("warning = %q, want completion-record skip notice", warning)
	}
}

// TestSyncJobOutputsBackfillsStartTimeFromCompletionRecord: a completed
// attempt missing start_time in the DB (a completion-sync bug, see
// internal/ops/sync.go) is repaired from the host's completion record, which
// also unblocks time-window discovery.
func TestSyncJobOutputsBackfillsStartTimeFromCompletionRecord(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	start := time.Now().Add(-time.Hour).Unix()
	job := syncJobOutputsTestJob(t, database, workDir, 0)
	stubSyncJobOutputsRemote(t)
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		return &runner.CompletionRecord{ExitCode: 0, StartTime: start}, nil
	}
	discoverCalled := false
	discoverRemoteJobOutputFilesFunc = func(job *db.Job, lower, upper time.Time) ([]runner.OutputFile, error) {
		discoverCalled = true
		return nil, nil
	}

	if _, err := syncJobOutputs(database, job); err != nil {
		t.Fatalf("syncJobOutputs: %v", err)
	}
	if !discoverCalled {
		t.Fatal("expected discovery to run once start_time was backfilled")
	}
	updated, err := db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if updated.StartTime != start {
		t.Fatalf("DB start_time = %d, want %d (backfilled)", updated.StartTime, start)
	}
}

func TestSyncRecordedJobOutputAssetsUsesSnapshotPath(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := dataloc.InitSchema(database); err != nil {
		t.Fatalf("InitSchema: %v", err)
	}

	entry := dataloc.HostDataEntry{
		Host: "studio",
		Asset: dataloc.DataAsset{
			Kind: dataloc.AssetJobOutput,
			ID:   "52/output/result.json",
		},
		Path:     "~/.cache/weft/artifacts/52/9/outputs/output/result.json",
		LastSeen: time.Now(),
	}
	if err := dataloc.RecordAsset(database, entry); err != nil {
		t.Fatalf("RecordAsset: %v", err)
	}

	prev := storeRemoteJobOutputAssetFunc
	t.Cleanup(func() { storeRemoteJobOutputAssetFunc = prev })
	var gotRemotePath string
	storeRemoteJobOutputAssetFunc = func(database *sql.DB, job *db.Job, relPath, remotePath string, _ func(string, string, string) error) error {
		gotRemotePath = remotePath
		return db.UpsertArtifact(database, db.Artifact{
			JobID:      job.ID,
			Path:       relPath,
			StoredPath: filepath.Join("52", relPath),
		})
	}

	job := &db.Job{
		ID:         52,
		Host:       "studio",
		WorkingDir: "/tmp/project",
	}
	result, err := syncRecordedJobOutputAssets(database, job)
	if err != nil {
		t.Fatalf("syncRecordedJobOutputAssets: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("Added = %d, want 1", result.Added)
	}
	if gotRemotePath != "~/.cache/weft/artifacts/52/9/outputs/output/result.json" {
		t.Fatalf("remote path = %q, want snapshot path", gotRemotePath)
	}
	art, err := db.FindArtifactByNameOrPath(database, 52, "output/result.json")
	if err != nil {
		t.Fatalf("FindArtifactByNameOrPath: %v", err)
	}
	if art.Path != "output/result.json" {
		t.Fatalf("artifact path = %q", art.Path)
	}
}

func TestRecordedJobOutputRemotePathResolvesLegacyRelativePath(t *testing.T) {
	job := &db.Job{WorkingDir: "~/project"}
	got := recordedJobOutputRemotePath(job, "output/result.json")
	if got != "~/project/output/result.json" {
		t.Fatalf("remote path = %q", got)
	}
}

func TestSyncArtifactsForJobFallsBackToDeclaredOutputFilesWhenManifestDirectorySyncFails(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	outDir := filepath.Join(workDir, "output", "artifact-smoke")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatalf("mkdir output dir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outDir, "result.json"), []byte(`{"ok": true}`), 0o644); err != nil {
		t.Fatalf("write output file: %v", err)
	}

	jobID, err := db.RecordQueued(database, "studio", workDir, "python artifact_smoke_test.py", "artifact smoke")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.SetJobOutputs(database, jobID, []string{"local:output/artifact-smoke/"}); err != nil {
		t.Fatalf("SetJobOutputs: %v", err)
	}
	if err := db.UpdateStartTime(database, jobID, time.Now().Add(-time.Hour).Unix()); err != nil {
		t.Fatalf("UpdateStartTime: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	prevSync := syncLocalJobArtifacts
	prevCompletion := completionRecordFunc
	prevIsLocal := isLocalJobHostFunc
	t.Cleanup(func() {
		syncLocalJobArtifacts = prevSync
		completionRecordFunc = prevCompletion
		isLocalJobHostFunc = prevIsLocal
	})
	syncLocalJobArtifacts = func(*sql.DB, *db.Job, time.Duration) (artifacts.SyncResult, error) {
		return artifacts.SyncResult{}, errors.New("scp: output/artifact-smoke/: not a regular file")
	}
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		return nil, nil
	}
	isLocalJobHostFunc = func(string) bool { return true }

	if err := syncArtifactsForJob(database, job, nil, time.Second); err != nil {
		t.Fatalf("syncArtifactsForJob: %v", err)
	}

	entry, err := db.FindArtifactByNameOrPath(database, jobID, "output/artifact-smoke/result.json")
	if err != nil {
		t.Fatalf("FindArtifactByNameOrPath: %v", err)
	}
	if entry.Path != "output/artifact-smoke/result.json" {
		t.Fatalf("path = %q, want output/artifact-smoke/result.json", entry.Path)
	}
}

func TestDiscoverLocalJobOutputFilesIncludesProducesWithoutManifest(t *testing.T) {
	workDir := t.TempDir()
	const rel = ".agent-execution/results/detached.json"
	fullPath := filepath.Join(workDir, rel)
	if err := os.MkdirAll(filepath.Dir(fullPath), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(fullPath, []byte(`{"status":"completed"}`), 0644); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	job := &db.Job{Produces: []string{rel + ":8150"}}
	files, err := discoverLocalJobOutputFiles(job, workDir, now.Add(-time.Minute), now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 1 || files[0].RelPath != rel {
		t.Fatalf("discovered outputs = %+v, want %s", files, rel)
	}
	if err := os.Chtimes(fullPath, now.Add(time.Hour), now.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	files, err = discoverLocalJobOutputFiles(job, workDir, now.Add(-time.Minute), now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	if len(files) != 0 {
		t.Fatalf("attributed a post-attempt overwrite: %+v", files)
	}
}

func TestSyncCloudJobArtifactsWithStore_FallsBackToRunZeroManifest(t *testing.T) {
	database := db.SetupTestDB(t)
	home := t.TempDir()
	t.Setenv("HOME", home)

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "vastai:12345", &instanceID, db.StatusQueued); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LatestRunID == nil || *job.LatestRunID == 0 {
		t.Fatalf("latest_run_id = %v, want non-zero", job.LatestRunID)
	}

	manifestKey := r2keys.JobAttemptArtifactManifest(job.ID, 0)
	filesPrefix := r2keys.JobAttemptArtifactFilesPrefix(job.ID, 0)

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			manifestKey:                          []byte(`{"artifacts":[{"path":"results/metrics.json"}]}`),
			filesPrefix + "results/metrics.json": []byte(`{"acc":0.9}`),
		},
	}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("added = %d, want 1", result.Added)
	}

	entry, err := db.FindArtifactByNameOrPath(database, job.ID, "results/metrics.json")
	if err != nil {
		t.Fatalf("FindArtifactByNameOrPath: %v", err)
	}
	if entry.Path != "results/metrics.json" {
		t.Fatalf("path = %q, want results/metrics.json", entry.Path)
	}
}

func TestSyncCloudJobArtifactsWithStore_OutsideConventionOutputDir(t *testing.T) {
	database := db.SetupTestDB(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	isolateArtifactStores(t)

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.SetJobProduces(database, jobID, []string{".agent-execution/results/worker-result.json:worker-result"}); err != nil {
		t.Fatalf("SetJobProduces: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "vastai:12345", &instanceID, db.StatusRunning); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LatestRunID == nil || *job.LatestRunID == 0 {
		t.Fatalf("latest_run_id = %v, want non-zero", job.LatestRunID)
	}
	runID := *job.LatestRunID

	manifestKey := r2keys.JobAttemptArtifactManifest(job.ID, runID)
	const relPath = ".agent-execution/results/worker-result.json"
	outputKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + relPath

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			manifestKey: []byte(`{"artifacts":[{"name":"worker-result","path":"` + relPath + `"}]}`),
			outputKey:   []byte(`{"result":"ok"}`),
		},
	}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("added = %d, want 1", result.Added)
	}

	entry, err := db.FindArtifactByNameOrPath(database, job.ID, relPath)
	if err != nil {
		t.Fatalf("FindArtifactByNameOrPath: %v", err)
	}
	if entry.Path != relPath {
		t.Fatalf("entry.Path = %q, want %q", entry.Path, relPath)
	}
	if entry.Name != "worker-result" {
		t.Fatalf("entry.Name = %q, want worker-result", entry.Name)
	}

	data, err := os.ReadFile(cachedBodyPath(t, entry.StoredPath))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if string(data) != `{"result":"ok"}` {
		t.Fatalf("content = %q, want {\"result\":\"ok\"}", string(data))
	}
}

func TestSyncCloudJobArtifactsWithStore_RecordedAttemptPublicationKey(t *testing.T) {
	database := db.SetupTestDB(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	isolateArtifactStores(t)

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	attemptID, err := db.CreateAttempt(database, jobID, "vastai:12345", &instanceID, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	runID := *job.LatestRunID

	manifestKey := r2keys.JobAttemptArtifactManifest(job.ID, runID)
	const relPath = ".agent-execution/results/worker-result.json"
	customPayloadKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "custom-payloads/worker-result.json"

	_, err = database.Exec(`
		INSERT INTO attempt_publication_artifacts
			(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
		VALUES (?, ?, ?, 'ready', ?, ?, '', 1)`,
		attemptID, "worker-result", relPath, time.Now().Unix(), customPayloadKey)
	if err != nil {
		t.Fatalf("insert attempt_publication_artifacts: %v", err)
	}

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			manifestKey:      []byte(`{"artifacts":[{"name":"worker-result","path":"` + relPath + `"}]}`),
			customPayloadKey: []byte(`{"custom":"payload"}`),
		},
	}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("added = %d, want 1", result.Added)
	}

	entry, err := db.FindArtifactByNameOrPath(database, job.ID, "worker-result")
	if err != nil {
		t.Fatalf("FindArtifactByNameOrPath: %v", err)
	}
	data, err := os.ReadFile(cachedBodyPath(t, entry.StoredPath))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	if string(data) != `{"custom":"payload"}` {
		t.Fatalf("content = %q, want {\"custom\":\"payload\"}", string(data))
	}
}

func TestDeliverArtifactToken_FastPath_DirectCloudArtifactAndCachesLocally(t *testing.T) {
	database := db.SetupTestDB(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	isolateArtifactStores(t)

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	const relPath = ".agent-execution/results/worker-result.json"
	if err := db.SetJobProduces(database, jobID, []string{relPath}); err != nil {
		t.Fatalf("SetJobProduces: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "vastai:12345", &instanceID, db.StatusRunning); err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	runID := *job.LatestRunID

	cloudKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + relPath
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			cloudKey: []byte(`{"worker":"done"}`),
		},
		listErr: errors.New("listings disabled: test must use fast-path ObjectExists probe"),
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	// Verify database initially has NO artifact record for this job
	if _, err := db.FindArtifactByNameOrPath(database, job.ID, relPath); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows before delivery, got %v", err)
	}

	// 1. Stream retrieval (e.g. `weft artifact cat`)
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)

	if err := deliverArtifactToken(cmd, database, job.ID, job, relPath, false, true); err != nil {
		t.Fatalf("deliverArtifactToken stream: %v", err)
	}
	if got := out.String(); got != `{"worker":"done"}` {
		t.Fatalf("stdout = %q, want {\"worker\":\"done\"}", got)
	}

	// Verify that delivery cached it into database and filesystem
	entry, err := db.FindArtifactByNameOrPath(database, job.ID, relPath)
	if err != nil {
		t.Fatalf("FindArtifactByNameOrPath after stream: %v", err)
	}
	if entry.Path != relPath {
		t.Fatalf("entry.Path = %q, want %q", entry.Path, relPath)
	}
	if entry.JobRunID == nil || *entry.JobRunID != runID {
		t.Fatalf("entry.JobRunID = %v, want %d", entry.JobRunID, runID)
	}
	data, err := os.ReadFile(cachedBodyPath(t, entry.StoredPath))
	if err != nil {
		t.Fatalf("ReadFile from local cache: %v", err)
	}
	if string(data) != `{"worker":"done"}` {
		t.Fatalf("cached file content = %q", string(data))
	}

	// Now sever R2 client (simulate offline / R2 unconfigured)
	buildArtifactR2Client = func() cloudOutputStore { return nil }

	// Subsequent retrieval should succeed immediately from local cache!
	out.Reset()
	if err := deliverArtifactToken(cmd, database, job.ID, job, relPath, false, true); err != nil {
		t.Fatalf("deliverArtifactToken from cache: %v", err)
	}
	if got := out.String(); got != `{"worker":"done"}` {
		t.Fatalf("stdout from cache = %q, want {\"worker\":\"done\"}", got)
	}
}

func TestDeliverArtifactToken_FastPath_AttemptPublicationKey(t *testing.T) {
	database := db.SetupTestDB(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	isolateArtifactStores(t)

	// Create Job 1 with an attempt so attempt IDs advance past attempt_numbers (wb139 regression)
	job1ID, err := db.RecordQueued(database, "", "/tmp/project1", "echo job1", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued job1: %v", err)
	}
	instance1ID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch job1: %v", err)
	}
	if err := db.SetJobLaunchID(database, job1ID, instance1ID); err != nil {
		t.Fatalf("SetJobLaunchID job1: %v", err)
	}
	_, err = db.CreateAttempt(database, job1ID, "vastai:11111", &instance1ID, db.StatusCompleted)
	if err != nil {
		t.Fatalf("CreateAttempt job1: %v", err)
	}

	// Create Job 2 whose attempt_number is 1 but attempt ID is 2
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	attemptID, err := db.CreateAttempt(database, jobID, "vastai:12345", &instanceID, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}
	if attemptID == 1 {
		t.Fatalf("expected attemptID > 1 for job 2, got %d", attemptID)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	runID := *job.LatestRunID
	if runID != attemptID {
		t.Fatalf("expected runID == attemptID (%d), got %d", attemptID, runID)
	}

	const relPath = ".agent-execution/results/worker-result.json"
	customKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "custom-out/result.json"

	_, err = database.Exec(`
		INSERT INTO attempt_publication_artifacts
			(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
		VALUES (?, ?, ?, 'ready', ?, ?, '', 1)`,
		attemptID, "worker-result", relPath, time.Now().Unix(), customKey)
	if err != nil {
		t.Fatalf("insert attempt_publication_artifacts: %v", err)
	}

	// Probe recordedAttemptPublicationArtifact directly:
	// A runID query for job 2 using the true attempt id (runID) must succeed and return ja.id.
	directMatch := recordedAttemptPublicationArtifact(database, job.ID, runID, relPath, "worker-result")
	if directMatch.RunID != runID {
		t.Fatalf("directMatch.RunID = %d, want %d (should match ja.id, not attempt_number)", directMatch.RunID, runID)
	}
	// Querying with runID=1 (which is attempt_number, not ja.id for job 2) must NOT match.
	wrongRunMatch := recordedAttemptPublicationArtifact(database, job.ID, 1, relPath, "worker-result")
	if wrongRunMatch.PayloadKey != "" {
		t.Fatalf("wrongRunMatch should not have matched attempt_number 1 when runID is 1 for job 2")
	}

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			customKey: []byte(`{"custom":"fastpath"}`),
		},
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	// Download to destination file (e.g. `weft artifact get`)
	dest := filepath.Join(t.TempDir(), "downloaded-result.json")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)

	if err := deliverArtifactToken(cmd, database, job.ID, job, "worker-result", false, false); err != nil {
		t.Fatalf("deliverArtifactToken: %v", err)
	}
	if !strings.Contains(out.String(), "Wrote ") {
		t.Fatalf("output = %q, want 'Wrote ...'", out.String())
	}

	destData, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest: %v", err)
	}
	if string(destData) != `{"custom":"fastpath"}` {
		t.Fatalf("dest data = %q, want custom fastpath", string(destData))
	}

	// Verify local cache row was added with correct Name, Path, and JobRunID
	entry, err := db.FindArtifactByNameOrPath(database, job.ID, "worker-result")
	if err != nil {
		t.Fatalf("FindArtifactByNameOrPath by name: %v", err)
	}
	if entry.Name != "worker-result" {
		t.Fatalf("entry.Name = %q, want worker-result", entry.Name)
	}
	if entry.Path != relPath {
		t.Fatalf("entry.Path = %q, want %q", entry.Path, relPath)
	}
	if entry.JobRunID == nil || *entry.JobRunID != runID {
		t.Fatalf("entry.JobRunID = %v, want %d", entry.JobRunID, runID)
	}
	// Looking up by true path must also find the row
	if _, err := db.FindArtifactByNameOrPath(database, job.ID, relPath); err != nil {
		t.Fatalf("FindArtifactByNameOrPath by path: %v", err)
	}
	cacheData, err := os.ReadFile(cachedBodyPath(t, entry.StoredPath))
	if err != nil {
		t.Fatalf("read cache: %v", err)
	}
	if string(cacheData) != `{"custom":"fastpath"}` {
		t.Fatalf("cache data = %q", string(cacheData))
	}

	// Verify Job 1 is completely unaffected by Job 2's artifact delivery
	job1Artifacts, err := db.ListArtifactsByJob(database, job1ID)
	if err != nil {
		t.Fatalf("ListArtifactsByJob job1: %v", err)
	}
	if len(job1Artifacts) != 0 {
		t.Fatalf("job 1 artifact list got %d rows, want 0 (cross-job attribution bug)", len(job1Artifacts))
	}
	if _, err := db.FindArtifactByNameOrPath(database, job1ID, "worker-result"); err == nil {
		t.Fatalf("FindArtifactByNameOrPath on job 1 found job 2's artifact")
	}

	// Delivering with default output (no -o flag) must write to filepath.Base(relPath),
	// i.e. "worker-result.json", NOT the token name "worker-result".
	targetDir := t.TempDir()
	origWd, _ := os.Getwd()
	if err := os.Chdir(targetDir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWd) })

	artifactOutput = ""
	out.Reset()
	if err := deliverArtifactToken(cmd, database, job.ID, job, "worker-result", false, false); err != nil {
		t.Fatalf("deliverArtifactToken with default output: %v", err)
	}
	if _, err := os.Stat(filepath.Join(targetDir, "worker-result.json")); err != nil {
		t.Fatalf("expected worker-result.json to be written in targetDir: %v", err)
	}
	if _, err := os.Stat(filepath.Join(targetDir, "worker-result")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("worker-result (without extension) should not have been written")
	}
}

func TestDeliverArtifactToken_LiveJob_DoesNotPoisonCacheWithStaleBytes(t *testing.T) {
	database := db.SetupTestDB(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	isolateArtifactStores(t)

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python train.py", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	// Create running attempt (status=running, end_time=nil)
	attemptID, err := db.CreateAttempt(database, jobID, "vastai:12345", &instanceID, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.EndTime != nil {
		t.Fatalf("expected live job to have EndTime == nil, got %v", *job.EndTime)
	}
	runID := *job.LatestRunID

	const relPath = "checkpoint.pt"
	customKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "custom-out/checkpoint.pt"

	_, err = database.Exec(`
		INSERT INTO attempt_publication_artifacts
			(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
		VALUES (?, ?, ?, 'ready', ?, ?, '', 1)`,
		attemptID, "checkpoint", relPath, time.Now().Unix(), customKey)
	if err != nil {
		t.Fatalf("insert attempt_publication_artifacts: %v", err)
	}

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			customKey: []byte("checkpoint-step-100"),
		},
	}

	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	dest := filepath.Join(t.TempDir(), "checkpoint.pt")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)

	// First delivery: retrieves initial bytes
	if err := deliverArtifactToken(cmd, database, job.ID, job, "checkpoint", false, false); err != nil {
		t.Fatalf("deliverArtifactToken #1: %v", err)
	}
	data1, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest #1: %v", err)
	}
	if string(data1) != "checkpoint-step-100" {
		t.Fatalf("got %q, want checkpoint-step-100", string(data1))
	}

	// Live job must NOT populate the SQLite artifact cache
	if entry, err := db.FindArtifactByNameOrPath(database, job.ID, "checkpoint"); err == nil {
		t.Fatalf("live job should not have populated cache entry in DB: %+v", entry)
	}

	// Update the cloud object with new bytes (as happens during checkpointing in a live job)
	store.objects[customKey] = []byte("checkpoint-step-200")

	// Second delivery: must return the updated cloud bytes, not stale initial bytes
	out.Reset()
	if err := deliverArtifactToken(cmd, database, job.ID, job, "checkpoint", false, false); err != nil {
		t.Fatalf("deliverArtifactToken #2: %v", err)
	}
	data2, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest #2: %v", err)
	}
	if string(data2) != "checkpoint-step-200" {
		t.Fatalf("got %q, want updated bytes checkpoint-step-200 (cache was poisoned)", string(data2))
	}

	// Even if an older cached row exists, live job must bypass it and re-check cloud
	localRoot := mustArtifactCacheDir(t)
	storedPath := artifacts.LocalStoredPath(job.ID, relPath)
	localPath := filepath.Join(localRoot, storedPath)
	_ = os.MkdirAll(filepath.Dir(localPath), 0o755)
	_ = os.WriteFile(localPath, []byte("stale-cached-bytes"), 0o644)
	_ = db.UpsertArtifact(database, db.Artifact{
		JobID:      job.ID,
		JobRunID:   &runID,
		Name:       "checkpoint",
		Path:       relPath,
		StoredPath: storedPath,
		SizeBytes:  int64(len("stale-cached-bytes")),
		SHA256:     "fake",
		CreatedAt:  time.Now().Unix(),
	})

	store.objects[customKey] = []byte("checkpoint-step-300")
	out.Reset()
	if err := deliverArtifactToken(cmd, database, job.ID, job, "checkpoint", false, false); err != nil {
		t.Fatalf("deliverArtifactToken #3: %v", err)
	}
	data3, err := os.ReadFile(dest)
	if err != nil {
		t.Fatalf("read dest #3: %v", err)
	}
	if string(data3) != "checkpoint-step-300" {
		t.Fatalf("got %q, want checkpoint-step-300 (failed to yield stale cached entry)", string(data3))
	}
}

func TestDeliverArtifactToken_UserEditDoesNotCorruptCache(t *testing.T) {
	database := db.SetupTestDB(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	isolateArtifactStores(t)

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	attemptID, err := db.CreateAttempt(database, jobID, "vastai:12345", &instanceID, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	runID := *job.LatestRunID

	const relPath = "model.bin"
	customKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "custom-out/model.bin"
	_, err = database.Exec(`
		INSERT INTO attempt_publication_artifacts
			(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
		VALUES (?, ?, ?, 'ready', ?, ?, '', 1)`,
		attemptID, "model", relPath, time.Now().Unix(), customKey)
	if err != nil {
		t.Fatalf("insert attempt_publication_artifacts: %v", err)
	}

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			customKey: []byte("original-model-weights"),
		},
	}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	dest := filepath.Join(t.TempDir(), "model.bin")
	oldOutput := artifactOutput
	artifactOutput = dest
	t.Cleanup(func() { artifactOutput = oldOutput })

	cmd := &cobra.Command{}
	var out bytes.Buffer
	cmd.SetOut(&out)

	if err := deliverArtifactToken(cmd, database, job.ID, job, "model", false, false); err != nil {
		t.Fatalf("deliverArtifactToken: %v", err)
	}

	entry, err := db.FindArtifactByNameOrPath(database, job.ID, "model")
	if err != nil {
		t.Fatalf("FindArtifactByNameOrPath: %v", err)
	}
	localPath := cachedBodyPath(t, entry.StoredPath)

	// User modifies the delivered file
	if err := os.WriteFile(dest, []byte("tampered-user-edits"), 0o644); err != nil {
		t.Fatalf("write tampered: %v", err)
	}

	// The cached file must remain intact and NOT be hard-linked to dest
	cachedData, err := os.ReadFile(localPath)
	if err != nil {
		t.Fatalf("read cachedData: %v", err)
	}
	if string(cachedData) != "original-model-weights" {
		t.Fatalf("cached file was corrupted by edit to delivered file: got %q, want original-model-weights", string(cachedData))
	}
}

func TestDeliverArtifactToken_CatOverEntryLimit_StreamsDirectly(t *testing.T) {
	database := db.SetupTestDB(t)
	home := t.TempDir()
	t.Setenv("HOME", home)
	isolateArtifactStores(t)
	setCacheConfig(t, 0, 1)

	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	attemptID, err := db.CreateAttempt(database, jobID, "vastai:12345", &instanceID, db.StatusCompleted)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	runID := *job.LatestRunID

	const relPath = "large.bin"
	customKey := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "custom-out/large.bin"
	_, err = database.Exec(`
		INSERT INTO attempt_publication_artifacts
			(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
		VALUES (?, ?, ?, 'ready', ?, ?, '', 1)`,
		attemptID, "large", relPath, time.Now().Unix(), customKey)
	if err != nil {
		t.Fatalf("insert attempt_publication_artifacts: %v", err)
	}

	payload := []byte("large-content-streamed-directly")
	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			customKey: payload,
		},
	}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() { buildArtifactR2Client = oldBuild })

	// Pre-create an existing cached file
	localRoot := mustArtifactCacheDir(t)
	storedPath := artifacts.LocalStoredPath(job.ID, relPath)
	localCachePath := filepath.Join(localRoot, storedPath)
	_ = os.MkdirAll(filepath.Dir(localCachePath), 0o755)
	_ = os.WriteFile(localCachePath, []byte("pre-existing-cache"), 0o644)

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)

	// Stream cat with a known size above the configured entry limit.
	art := resolvedArtifact{
		Name:      "large",
		RelPath:   relPath,
		Source:    artifactSourceCloud,
		SizeBytes: int64(len(payload)),
		sizeKnown: true,
		cloudFile: &runner.OutputFile{
			RelPath:   relPath,
			R2Key:     customKey,
			SizeBytes: int64(len(payload)),
		},
	}
	if err := deliverCloudArtifactAndCache(cmd, database, store, job, art, "-"); err != nil {
		t.Fatalf("deliverCloudArtifactAndCache cat: %v", err)
	}
	if out.String() != string(payload) {
		t.Fatalf("cat stdout = %q, want %q", out.String(), string(payload))
	}

	// Pre-existing cache must NOT have been deleted
	survivedData, err := os.ReadFile(localCachePath)
	if err != nil {
		t.Fatalf("pre-existing cache was deleted by large cat: %v", err)
	}
	if string(survivedData) != "pre-existing-cache" {
		t.Fatalf("pre-existing cache was altered: %q", string(survivedData))
	}
}

// setupCompletedCloudJobAttempt records a terminal cloud job with one
// completed attempt in a private local artifact store, and returns the job
// row and that attempt's id (the run id R2 keys use).
func setupCompletedCloudJobAttempt(t *testing.T, database *sql.DB) (*db.Job, int64) {
	t.Helper()
	isolateArtifactStores(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "echo hi", "cloud")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	attemptID, err := db.CreateAttempt(database, jobID, "vastai:12345", &instanceID, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	if err := db.CloseAttempt(database, jobID, db.StatusCompleted, intPtr(0), time.Now().Unix()); err != nil {
		t.Fatalf("CloseAttempt: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	return job, attemptID
}

// The fast path consumes attempt_publication_artifacts.payload_key under the
// same guards as the producer-need consumer: only a ready row whose key lies
// under the producing attempt's prefixes is used; anything else falls
// through to normal resolution (wb168).
func TestDirectCloudArtifactForToken_UsesOnlyReadyAttemptOwnedPublicationRows(t *testing.T) {
	const relPath = "results/metrics.json"
	cases := []struct {
		name   string
		state  string
		key    func(jobID, runID int64) string
		wantOK bool
	}{
		{
			name:  "ready owned row",
			state: db.PublicationStateReady,
			key: func(jobID, runID int64) string {
				return r2keys.JobAttemptOutputsPrefix(jobID, runID) + "custom/metrics.json"
			},
			wantOK: true,
		},
		{
			name:  "pending owned row",
			state: db.PublicationStatePending,
			key: func(jobID, runID int64) string {
				return r2keys.JobAttemptOutputsPrefix(jobID, runID) + "custom/metrics.json"
			},
		},
		{
			name:  "ready row keyed under another job",
			state: db.PublicationStateReady,
			key: func(jobID, runID int64) string {
				return r2keys.JobAttemptOutputsPrefix(jobID+100, runID) + "custom/metrics.json"
			},
		},
		{
			name:  "ready row keyed outside the attempt's output prefixes",
			state: db.PublicationStateReady,
			key: func(jobID, runID int64) string {
				return fmt.Sprintf("jobs/%d/runs/%d/custom/metrics.json", jobID, runID)
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			t.Setenv("HOME", t.TempDir())
			job, attemptID := setupCompletedCloudJobAttempt(t, database)
			key := tc.key(job.ID, attemptID)
			if _, err := database.Exec(`
				INSERT INTO attempt_publication_artifacts
					(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
				VALUES (?, ?, ?, ?, ?, ?, '', 1)`,
				attemptID, "metrics", relPath, tc.state, time.Now().Unix(), key); err != nil {
				t.Fatalf("insert attempt_publication_artifacts: %v", err)
			}
			payload := []byte(`{"loss":0.1}`)
			store := &fakeCloudArtifactStore{objects: map[string][]byte{key: payload}}

			got, ok := directCloudArtifactForToken(database, store, job, "metrics")
			if ok != tc.wantOK {
				t.Fatalf("fast path used = %v, want %v (row %+v)", ok, tc.wantOK, got)
			}
			if !ok {
				return
			}
			if got.cloudFile.R2Key != key {
				t.Fatalf("R2Key = %q, want %q", got.cloudFile.R2Key, key)
			}
			if !got.sizeKnown || got.SizeBytes != int64(len(payload)) {
				t.Fatalf("size = %d (known %v), want probed size %d", got.SizeBytes, got.sizeKnown, len(payload))
			}
		})
	}
}

// The sync fallback candidate outputs/<path> is derived from the raw
// declaration: an absolute or escaping declaration must not probe
// outputs/<basename> ahead of its artifact-files backing, while a
// workdir-relative declaration outside the output dirs still finds its
// captured outputs/ copy (wb168).
func TestSyncCloudJobArtifactsWithStore_OutputsFallbackOnlyForWorkdirRelativeDeclarations(t *testing.T) {
	cases := []struct {
		name     string
		declared string
		objects  func(outputs, files string) map[string][]byte
		want     string
	}{
		{
			name:     "absolute declaration uses artifact-files backing",
			declared: "/tmp/results.json",
			objects: func(outputs, files string) map[string][]byte {
				return map[string][]byte{
					outputs + "results.json": []byte("unrelated workdir output"),
					files + "results.json":   []byte("declared artifact"),
				}
			},
			want: "declared artifact",
		},
		{
			name:     "escaping declaration uses artifact-files backing",
			declared: "../shared/results.json",
			objects: func(outputs, files string) map[string][]byte {
				return map[string][]byte{
					outputs + "results.json": []byte("unrelated workdir output"),
					files + "results.json":   []byte("declared artifact"),
				}
			},
			want: "declared artifact",
		},
		{
			name:     "relative declaration finds captured outputs copy",
			declared: ".agent-execution/results/results.json",
			objects: func(outputs, _ string) map[string][]byte {
				return map[string][]byte{
					outputs + ".agent-execution/results/results.json": []byte("captured output"),
				}
			},
			want: "captured output",
		},
		{
			name:     "nested output drops output subdir prefix (wb217)",
			declared: "launch_02_exp529pilot/results.json",
			objects: func(outputs, _ string) map[string][]byte {
				return map[string][]byte{
					outputs + "output/exp529_pilot/launch_02_exp529pilot/results.json": []byte("nested rental output"),
				}
			},
			want: "nested rental output",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			t.Setenv("HOME", t.TempDir())
			job, runID := setupCompletedCloudJobAttempt(t, database)
			objects := tc.objects(r2keys.JobAttemptOutputsPrefix(job.ID, runID), r2keys.JobAttemptArtifactFilesPrefix(job.ID, runID))
			objects[r2keys.JobAttemptArtifactManifest(job.ID, runID)] = []byte(`{"artifacts":[{"name":"results","path":"` + tc.declared + `"}]}`)
			store := &fakeCloudArtifactStore{objects: objects}

			if _, err := syncCloudJobArtifactsWithStore(database, store, job); err != nil {
				t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
			}
			entry, err := db.FindArtifactByNameOrPath(database, job.ID, "results")
			if err != nil {
				t.Fatalf("FindArtifactByNameOrPath: %v", err)
			}
			data, err := os.ReadFile(cachedBodyPath(t, entry.StoredPath))
			if err != nil {
				t.Fatalf("ReadFile: %v", err)
			}
			if string(data) != tc.want {
				t.Fatalf("synced content = %q, want %q", data, tc.want)
			}
		})
	}
}

func TestSyncCloudJobArtifacts_NestedRentalOutputDroppedPrefix_wb217(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())
	job, runID := setupCompletedCloudJobAttempt(t, database)
	if err := db.SetJobOutputDirs(database, job.ID, []string{"output/", "outputs/"}); err != nil {
		t.Fatal(err)
	}

	outputsPrefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
	r2Key := outputsPrefix + "output/exp529_pilot/launch_02_exp529pilot/arm_auto_gpt2-xl_results.json"
	payload := []byte(`{"tokens_per_sec": 42.5}`)

	manifestJSON := `{"job_id": ` + fmt.Sprintf("%d", job.ID) + `, "artifact_root": ".", "artifacts": [{"name": "arm_auto_results", "path": "launch_02_exp529pilot/arm_auto_gpt2-xl_results.json"}]}`
	manifestKey := r2keys.JobAttemptArtifactManifest(job.ID, runID)

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			manifestKey: []byte(manifestJSON),
			r2Key:       payload,
		},
	}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore failed: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("result.Added = %d, want 1", result.Added)
	}
	if result.Skipped != 0 {
		t.Fatalf("result.Skipped = %d, want 0", result.Skipped)
	}

	// Verify lookups across query forms
	for _, query := range []string{
		"arm_auto_results",
		"output/exp529_pilot/launch_02_exp529pilot/arm_auto_gpt2-xl_results.json",
		"launch_02_exp529pilot/arm_auto_gpt2-xl_results.json",
		"arm_auto_gpt2-xl_results.json",
	} {
		entry, err := db.FindArtifactByNameOrPath(database, job.ID, query)
		if err != nil {
			t.Fatalf("FindArtifactByNameOrPath(%q): %v", query, err)
		}
		if entry.Path != "output/exp529_pilot/launch_02_exp529pilot/arm_auto_gpt2-xl_results.json" {
			t.Fatalf("query %q: entry.Path = %q, want output/exp529_pilot/...", query, entry.Path)
		}
	}
}

// cacheDirProbeWriter records, at the first byte written to stdout, whether
// any file already exists under the job's cache directory — i.e. whether
// delivery buffered the object to disk before streaming it.
type cacheDirProbeWriter struct {
	dir      string
	buf      bytes.Buffer
	probed   bool
	buffered []string
}

func (w *cacheDirProbeWriter) Write(p []byte) (int, error) {
	if !w.probed {
		w.probed = true
		_ = filepath.WalkDir(w.dir, func(path string, d os.DirEntry, err error) error {
			if err == nil && !d.IsDir() {
				w.buffered = append(w.buffered, path)
			}
			return nil
		})
	}
	return w.buf.Write(p)
}

// `weft artifact cat` buffers through the write-through cache only when the
// object is known to fit under the threshold. An unknown size (here: the
// fast path's HEAD probe fails) and a known size above the threshold both
// stream straight to stdout without creating a cache buffer or row (wb168).
func TestDeliverCloudArtifactAndCache_CatStreamsUnknownOrOversizedObjectsWithoutBuffering(t *testing.T) {
	cases := []struct {
		name string
		art  func(key string, runID int64, payload []byte) (resolvedArtifact, *fakeCloudArtifactStore)
	}{
		{
			name: "unknown size from fast path",
		},
		{
			name: "known size above threshold",
			art: func(key string, runID int64, payload []byte) (resolvedArtifact, *fakeCloudArtifactStore) {
				size := int64(len(payload))
				return resolvedArtifact{
					Name: "large", DisplayPath: "large.bin", RelPath: "large.bin",
					SizeBytes: size, sizeKnown: true, Source: artifactSourceCloud, RunID: &runID,
					cloudFile: &runner.OutputFile{RelPath: "large.bin", R2Key: key, SizeBytes: size},
				}, &fakeCloudArtifactStore{objects: map[string][]byte{key: payload}}
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			t.Setenv("HOME", t.TempDir())
			setCacheConfig(t, 0, 1)
			job, runID := setupCompletedCloudJobAttempt(t, database)
			key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "custom/large.bin"
			payload := []byte("large-object-bytes")

			var art resolvedArtifact
			var store *fakeCloudArtifactStore
			if tc.art != nil {
				art, store = tc.art(key, runID, payload)
			} else {
				if _, err := database.Exec(`
					INSERT INTO attempt_publication_artifacts
						(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
					VALUES (?, 'large', 'large.bin', 'ready', ?, ?, '', 1)`,
					runID, time.Now().Unix(), key); err != nil {
					t.Fatalf("insert attempt_publication_artifacts: %v", err)
				}
				store = &fakeCloudArtifactStore{
					objects:       map[string][]byte{key: payload},
					objectSizeErr: map[string]error{key: errors.New("head timed out")},
				}
				var ok bool
				art, ok = directCloudArtifactForToken(database, store, job, "large")
				if !ok {
					t.Fatal("ready owned publication row with a failed HEAD probe must still resolve")
				}
			}

			localRoot := mustArtifactCacheDir(t)
			out := &cacheDirProbeWriter{dir: filepath.Join(localRoot, strconv.FormatInt(job.ID, 10))}
			cmd := &cobra.Command{}
			cmd.SetOut(out)
			if err := deliverCloudArtifactAndCache(cmd, database, store, job, art, "-"); err != nil {
				t.Fatalf("deliverCloudArtifactAndCache: %v", err)
			}
			if out.buf.String() != string(payload) {
				t.Fatalf("stdout = %q, want %q", out.buf.String(), payload)
			}
			if len(out.buffered) > 0 {
				t.Fatalf("object was buffered to the cache before streaming: %v", out.buffered)
			}
			rows, err := db.ListArtifactsByJob(database, job.ID)
			if err != nil {
				t.Fatalf("ListArtifactsByJob: %v", err)
			}
			if len(rows) != 0 {
				t.Fatalf("streamed object was recorded in the cache: %+v", rows)
			}
		})
	}
}

// A write-through cache fill for a path sync already recorded under its
// manifest name updates that row: one stored file, one row, current size and
// checksum (wb168).
func TestDeliverCloudArtifactAndCache_RefreshReusesSyncedRowForStoredFile(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	job, runID := setupCompletedCloudJobAttempt(t, database)
	const relPath = "output/model.bin"

	localRoot := mustArtifactCacheDir(t)
	storedPath := artifacts.LocalAttemptStoredPath(job.ID, runID, relPath)
	if err := os.MkdirAll(filepath.Dir(filepath.Join(localRoot, storedPath)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(localRoot, storedPath), []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := db.UpsertArtifact(database, db.Artifact{
		JobID: job.ID, JobRunID: &runID, Name: "model", Path: relPath,
		StoredPath: storedPath, SizeBytes: 3, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("old"))),
	}); err != nil {
		t.Fatalf("UpsertArtifact: %v", err)
	}

	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + relPath
	refreshed := []byte("refreshed model weights")
	store := &fakeCloudArtifactStore{objects: map[string][]byte{key: refreshed}}
	// A listing-derived cloud row carries no manifest name.
	art := resolvedArtifact{
		DisplayPath: relPath, RelPath: relPath, SizeBytes: int64(len(refreshed)), sizeKnown: true,
		Source: artifactSourceCloud, RunID: &runID,
		cloudFile: &runner.OutputFile{RelPath: relPath, R2Key: key, SizeBytes: int64(len(refreshed))},
	}
	cmd := &cobra.Command{}
	cmd.SetOut(io.Discard)
	if err := deliverCloudArtifactAndCache(cmd, database, store, job, art, filepath.Join(t.TempDir(), "model.bin")); err != nil {
		t.Fatalf("deliverCloudArtifactAndCache: %v", err)
	}

	rows, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		t.Fatalf("ListArtifactsByJob: %v", err)
	}
	if len(rows) != 1 {
		t.Fatalf("got %d rows for one stored file, want 1: %+v", len(rows), rows)
	}
	row := rows[0]
	wantSHA := fmt.Sprintf("%x", sha256.Sum256(refreshed))
	if row.Name != "model" || row.SizeBytes != int64(len(refreshed)) || row.SHA256 != wantSHA {
		t.Fatalf("row = {Name:%q Size:%d SHA:%q}, want {model %d %s}", row.Name, row.SizeBytes, row.SHA256, len(refreshed), wantSHA)
	}
}

func TestRunArtifactListSync_ReadOnlySyncFailureFallsBackToCachedArtifacts(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp/project", "echo hi", "artifact list", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.UpsertArtifact(database, db.Artifact{
		JobID:      jobID,
		Name:       "model",
		Path:       "output/model.bin",
		StoredPath: "output/model.bin",
		SizeBytes:  1234,
		SHA256:     "abc123",
	}); err != nil {
		t.Fatalf("UpsertArtifact: %v", err)
	}

	prevSync := syncLocalJobArtifacts
	prevListSync := artifactListSync
	t.Cleanup(func() {
		syncLocalJobArtifacts = prevSync
		artifactListSync = prevListSync
	})
	syncLocalJobArtifacts = func(*sql.DB, *db.Job, time.Duration) (artifacts.SyncResult, error) {
		return artifacts.SyncResult{}, errors.New("attempt to write a readonly database (8)")
	}
	artifactListSync = true

	outBuf := &bytes.Buffer{}
	errBuf := &bytes.Buffer{}
	c := &cobra.Command{}
	c.SetOut(outBuf)
	c.SetErr(errBuf)

	if err := runArtifactList(c, []string{strconv.FormatInt(jobID, 10)}); err != nil {
		t.Fatalf("runArtifactList: %v", err)
	}

	if got := outBuf.String(); !strings.Contains(got, "output/model.bin") {
		t.Fatalf("stdout missing cached artifact listing, got:\n%s", got)
	}
	if got := errBuf.String(); !strings.Contains(got, "skipped artifact sync") {
		t.Fatalf("stderr missing readonly sync warning, got:\n%s", got)
	}
}

func TestRunArtifactListQueuedNotStartedShowsPlacementContext(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(instanceID), "/tmp/project", "echo hi", "artifact list", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}

	prevListSync := artifactListSync
	t.Cleanup(func() {
		artifactListSync = prevListSync
	})
	artifactListSync = false

	outBuf := &bytes.Buffer{}
	c := &cobra.Command{}
	c.SetOut(outBuf)

	if err := runArtifactList(c, []string{strconv.FormatInt(jobID, 10)}); err != nil {
		t.Fatalf("runArtifactList: %v", err)
	}

	out := outBuf.String()
	if !strings.Contains(out, "No cached artifacts.") {
		t.Fatalf("missing empty artifact message, got:\n%s", out)
	}
	if !strings.Contains(out, "has not started yet; no artifacts are available") {
		t.Fatalf("missing not-started explanation, got:\n%s", out)
	}
	if !strings.Contains(out, fmt.Sprintf("Placement:   assigned to wi%d", instanceID)) {
		t.Fatalf("missing placement context, got:\n%s", out)
	}
}

func TestRunArtifactListRunningLaunchJobExplainsPendingUpload(t *testing.T) {
	database := db.SetupTestDB(t)
	instanceID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "H200"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(instanceID), "/tmp/project", "echo hi", "artifact list", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}

	prevListSync := artifactListSync
	t.Cleanup(func() {
		artifactListSync = prevListSync
	})
	artifactListSync = false
	store := &fakeCloudArtifactStore{objects: map[string][]byte{}}
	oldBuild := buildArtifactR2Client
	buildArtifactR2Client = func() cloudOutputStore { return store }
	t.Cleanup(func() {
		buildArtifactR2Client = oldBuild
	})

	outBuf := &bytes.Buffer{}
	c := &cobra.Command{}
	c.SetOut(outBuf)

	if err := runArtifactList(c, []string{strconv.FormatInt(jobID, 10)}); err != nil {
		t.Fatalf("runArtifactList: %v", err)
	}

	out := outBuf.String()
	for _, want := range []string{
		"No cached artifacts.",
		"status is running",
		"artifacts are not available yet",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q, got:\n%s", want, out)
		}
	}
}

func TestRunArtifactListOnPremEmptyShowsHostOutputHint(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordJobStarting(database, "cool30", "/mnt/project", "echo hi", "artifact list")
	if err != nil {
		t.Fatalf("RecordJobStarting: %v", err)
	}
	if err := db.UpdateJobRunning(database, jobID); err != nil {
		t.Fatalf("UpdateJobRunning: %v", err)
	}
	if err := db.RecordCompletionByID(database, jobID, 0, time.Now().Unix()); err != nil {
		t.Fatalf("RecordCompletionByID: %v", err)
	}
	if err := db.SetJobOutputDirs(database, jobID, []string{"output/"}); err != nil {
		t.Fatalf("SetJobOutputDirs: %v", err)
	}

	prevListSync := artifactListSync
	t.Cleanup(func() {
		artifactListSync = prevListSync
	})
	artifactListSync = false

	outBuf := &bytes.Buffer{}
	c := &cobra.Command{}
	c.SetOut(outBuf)

	if err := runArtifactList(c, []string{strconv.FormatInt(jobID, 10)}); err != nil {
		t.Fatalf("runArtifactList: %v", err)
	}

	out := outBuf.String()
	for _, want := range []string{
		"No cached artifacts.",
		"cool30:/mnt/project/output/",
		"weft artifact sync " + ids.FormatJobID(jobID),
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("output missing %q, got:\n%s", want, out)
		}
	}
}

func TestArtifactNotFoundMessageForOnPremNamesHostOutputLocations(t *testing.T) {
	job := &db.Job{
		ID:         42,
		Host:       "cool30",
		WorkingDir: "/mnt/project",
		OutputDirs: []string{"output/"},
	}

	got := artifactNotFoundMessage(job, "metrics.json", true, false)
	for _, want := range []string{
		"checked local cache, R2, cool30 via artifact sync",
		"cool30:/mnt/project/output/",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("message missing %q, got %q", want, got)
		}
	}
}

func TestArtifactNotFoundMessagePinnedJobOmitsSharedCheckoutLocations(t *testing.T) {
	job := &db.Job{
		ID:         42,
		Host:       "studio",
		WorkingDir: "~/code/project",
		OutputDirs: []string{"output/"},
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{
			Pin: &db.JobSourcePinMetadata{Hash: "manifest-a"},
		}},
	}

	got := artifactNotFoundMessage(job, "metrics.json", true, false)
	if strings.Contains(got, "studio:~/code/project/output/") {
		t.Fatalf("message guessed shared-checkout path for pinned job: %q", got)
	}
}

// TestArtifactNotFoundMessage_R2ListFailedIsUnknownNotAbsent guards wb40: when
// the R2 listing failed, the not-found message must convey uncertainty ("status
// unknown", "could not be located") rather than a confident "not found", so an
// unreachable R2 is never reported as a confirmed absence.
func TestArtifactNotFoundMessage_R2ListFailedIsUnknownNotAbsent(t *testing.T) {
	job := &db.Job{ID: 7}

	confident := artifactNotFoundMessage(job, "metrics.json", true, false)
	if !strings.Contains(confident, "not found") || strings.Contains(confident, "status unknown") {
		t.Fatalf("confident message should read as not-found: %q", confident)
	}

	unknown := artifactNotFoundMessage(job, "metrics.json", true, true)
	if !strings.Contains(unknown, "status unknown") {
		t.Fatalf("R2-list-failed message should say status unknown: %q", unknown)
	}
	if !strings.Contains(unknown, "could not be located") {
		t.Fatalf("R2-list-failed message should avoid a confident 'not found': %q", unknown)
	}
}

// TestSyncJobOutputsExcludesPostAttemptOverwrites: a completion-record-listed
// file whose synced copy carries an mtime past the attempt's end bound is a
// same-directory successor's overwrite and must not be stored under this job
// (spec: OutputDiscoveryUsesAttemptStartCutoff).
func TestSyncJobOutputsExcludesPostAttemptOverwrites(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	workDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(workDir, "output"), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	start := time.Now().Add(-2 * time.Hour)
	end := time.Now().Add(-time.Hour)

	inWindow := filepath.Join(workDir, "output", "attempt.json")
	if err := os.WriteFile(inWindow, []byte("{}"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}
	within := start.Add(30 * time.Minute)
	if err := os.Chtimes(inWindow, within, within); err != nil {
		t.Fatalf("chtimes: %v", err)
	}
	// Written now — long past end + AttemptOutputEndSlack.
	overwritten := filepath.Join(workDir, "output", "overwritten.json")
	if err := os.WriteFile(overwritten, []byte("{}"), 0o644); err != nil {
		t.Fatalf("write: %v", err)
	}

	job := syncJobOutputsTestJob(t, database, workDir, start.Unix())
	stubSyncJobOutputsRemote(t)
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		return &runner.CompletionRecord{
			StartTime: start.Unix(),
			EndTime:   end.Unix(),
			OutputFiles: []runner.OutputFile{
				{RelPath: "output/attempt.json"},
				{RelPath: "output/overwritten.json"},
			},
		}, nil
	}
	syncOutputFilesBackFunc = func(host, remoteDir, localDir string, files []string, totalSizeMB, maxMB int) error {
		return nil // the files above stand in for the synced copies
	}
	var warning string
	syncOutputWarnf = func(format string, args ...any) { warning = fmt.Sprintf(format, args...) }

	result, err := syncJobOutputs(database, job)
	if err != nil {
		t.Fatalf("syncJobOutputs: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("Added = %d, want only the in-window file", result.Added)
	}
	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		t.Fatalf("ListArtifactsByJob: %v", err)
	}
	if len(entries) != 1 || entries[0].Path != "output/attempt.json" {
		t.Fatalf("artifacts = %+v, want only output/attempt.json", entries)
	}
	if !strings.Contains(warning, "modified after the attempt ended") {
		t.Fatalf("warning = %q, want post-attempt exclusion notice", warning)
	}
}

// TestDedupeResolvedForAll: one row per canonical path, cache > cloud > host,
// except a terminal job's pre-end cache row yields to its same-path cloud row
// (wb57) and same-source rows with differing sizes stay distinct (spec: rule
// ArtifactListGetConsistency).
func TestDedupeResolvedForAll(t *testing.T) {
	endTime := int64(1000)
	terminalJob := &db.Job{ID: 1, EndTime: &endTime}
	cacheRow := func(path string, createdAt int64) resolvedArtifact {
		return resolvedArtifact{
			DisplayPath: path, RelPath: path, SizeBytes: 10,
			Source:     artifactSourceCache,
			cacheEntry: &db.Artifact{Path: path, SizeBytes: 10, CreatedAt: createdAt},
		}
	}
	cloudRow := func(path string, size int64) resolvedArtifact {
		return resolvedArtifact{
			DisplayPath: path, RelPath: path, SizeBytes: size,
			Source:    artifactSourceCloud,
			cloudFile: &runner.OutputFile{RelPath: path, SizeBytes: size},
		}
	}
	hostRow := func(path string) resolvedArtifact {
		return resolvedArtifact{
			DisplayPath: path, RelPath: path, SizeBytes: 10,
			Source:    artifactSourceHost,
			hostEntry: &dataloc.HostDataEntry{Path: path},
		}
	}

	cases := []struct {
		name        string
		job         *db.Job
		rows        []resolvedArtifact
		wantSources []artifactSource
	}{
		{
			name:        "fresh cache beats same-path cloud",
			job:         terminalJob,
			rows:        []resolvedArtifact{cacheRow("output/a", endTime+1), cloudRow("output/a", 10)},
			wantSources: []artifactSource{artifactSourceCache},
		},
		{
			name:        "pre-end cache yields to same-path cloud (wb57)",
			job:         terminalJob,
			rows:        []resolvedArtifact{cacheRow("output/a", endTime-1), cloudRow("output/a", 20)},
			wantSources: []artifactSource{artifactSourceCloud},
		},
		{
			name:        "cache beats host pointer",
			job:         terminalJob,
			rows:        []resolvedArtifact{hostRow("output/a"), cacheRow("output/a", endTime+1)},
			wantSources: []artifactSource{artifactSourceCache},
		},
		{
			name:        "same-source size disagreement keeps both spellings",
			job:         terminalJob,
			rows:        []resolvedArtifact{cloudRow("output/a", 10), cloudRow("artifacts/output/a", 20)},
			wantSources: []artifactSource{artifactSourceCloud, artifactSourceCloud},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := dedupeResolvedForAll(nil, tc.job, tc.rows, 0)
			if len(got) != len(tc.wantSources) {
				t.Fatalf("got %d rows, want %d", len(got), len(tc.wantSources))
			}
			for i, want := range tc.wantSources {
				if got[i].Source != want {
					t.Errorf("row %d source = %s, want %s", i, got[i].Source, want)
				}
			}
		})
	}
}

// TestFetchAllArtifactsDeliversHostPointerRows: get --all must deliver every
// row `artifact list` prints, including host_data pointer records, not only
// the cache and cloud sets (spec: rule ArtifactListGetConsistency).
func TestFetchAllArtifactsDeliversHostPointerRows(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())
	if err := dataloc.InitSchema(database); err != nil {
		t.Fatal(err)
	}

	workDir := t.TempDir()
	job := syncJobOutputsTestJob(t, database, workDir, time.Now().Add(-time.Hour).Unix())
	if !job.HasInventoryHost() {
		t.Fatal("test job must target an inventory host")
	}

	// One cached artifact...
	sourceDir := t.TempDir()
	cachedSource := filepath.Join(sourceDir, "cached.txt")
	if err := os.WriteFile(cachedSource, []byte("cached\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.StoreLocalArtifact(database, job.ID, "output/cached.txt", cachedSource); err != nil {
		t.Fatal(err)
	}
	// ...plus a host_data pointer record with no cached bytes.
	if err := dataloc.RecordAsset(database, dataloc.HostDataEntry{
		Host:      job.Host,
		Asset:     dataloc.DataAsset{Kind: dataloc.AssetJobOutput, ID: fmt.Sprintf("%d/output/host-only.json", job.ID)},
		Path:      "output/host-only.json",
		SizeBytes: 4,
		LastSeen:  time.Now(),
	}); err != nil {
		t.Fatal(err)
	}

	// The on-demand sync materializes the pointer row into the cache.
	prevSync := syncArtifactsForJobFunc
	t.Cleanup(func() { syncArtifactsForJobFunc = prevSync })
	syncArtifactsForJobFunc = func(database *sql.DB, job *db.Job, _ *r2.Client, _ time.Duration) error {
		hostSource := filepath.Join(sourceDir, "host-only.json")
		if err := os.WriteFile(hostSource, []byte("host\n"), 0o644); err != nil {
			return err
		}
		return artifacts.StoreLocalArtifact(database, job.ID, "output/host-only.json", hostSource)
	}

	oldOutput := artifactOutput
	outputDir := t.TempDir()
	artifactOutput = outputDir
	t.Cleanup(func() { artifactOutput = oldOutput })

	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := fetchAllArtifactsForJobs(cmd, []int64{job.ID}); err != nil {
		t.Fatalf("fetchAllArtifactsForJobs: %v", err)
	}

	for name, want := range map[string]string{"cached.txt": "cached\n", "host-only.json": "host\n"} {
		dest := filepath.Join(outputDir, ids.FormatJobID(job.ID), "output", name)
		data, err := os.ReadFile(dest)
		if err != nil {
			t.Fatalf("read %s: %v", dest, err)
		}
		if string(data) != want {
			t.Fatalf("%s = %q, want %q", name, data, want)
		}
	}
}

// TestSyncCloudJobArtifactsStampsProbedRun: bytes fetched from a superseded
// run's R2 prefix are recorded under that run, not the current latest_run_id
// (spec: ArtifactRetrievalCoversAllRuns — retrieval provenance must name the
// run that uploaded the artifact).
func TestSyncCloudJobArtifactsStampsProbedRun(t *testing.T) {
	database, job := setupLaunchArtifactJobWithDB(t)
	t.Setenv("HOME", t.TempDir())

	supersededRun, err := db.CreateAttempt(database, job.ID, "", nil, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	latestRun, err := db.CreateAttempt(database, job.ID, "", nil, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt: %v", err)
	}
	job, err = db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.LatestRunID == nil || *job.LatestRunID != latestRun {
		t.Fatalf("LatestRunID = %v, want %d", job.LatestRunID, latestRun)
	}

	store := &fakeCloudArtifactStore{
		objects: map[string][]byte{
			r2keys.JobAttemptArtifactManifest(job.ID, supersededRun): []byte(
				fmt.Sprintf(`{"job_id": %d, "artifacts": [{"path": "output/model.pt"}]}`, job.ID)),
			r2keys.JobAttemptArtifactFilesPrefix(job.ID, supersededRun) + "output/model.pt": []byte("weights"),
		},
	}

	result, err := syncCloudJobArtifactsWithStore(database, store, job)
	if err != nil {
		t.Fatalf("syncCloudJobArtifactsWithStore: %v", err)
	}
	if result.Added != 1 {
		t.Fatalf("Added = %d, want 1", result.Added)
	}

	supersededRows, err := db.ListArtifactsByRun(database, supersededRun)
	if err != nil {
		t.Fatalf("ListArtifactsByRun(superseded): %v", err)
	}
	if len(supersededRows) != 1 || supersededRows[0].Path != "output/model.pt" {
		t.Fatalf("superseded-run rows = %+v, want the synced artifact", supersededRows)
	}
	latestRows, err := db.ListArtifactsByRun(database, latestRun)
	if err != nil {
		t.Fatalf("ListArtifactsByRun(latest): %v", err)
	}
	if len(latestRows) != 0 {
		t.Fatalf("latest-run rows = %+v, want none — bytes came from the superseded run", latestRows)
	}
}

// TestSyncCloudJobOutputsNotConfiguredSentinel: hosts without R2 config must
// get the errR2NotConfigured sentinel so syncJobOutputs falls back silently.
func TestSyncCloudJobOutputsNotConfiguredSentinel(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())

	job := syncJobOutputsTestJob(t, database, t.TempDir(), 0)
	if _, err := syncCloudJobOutputs(database, job); !errors.Is(err, errR2NotConfigured) {
		t.Fatalf("err = %v, want errR2NotConfigured", err)
	}
}

func TestArtifactSyncRejectsExternalJobsWithoutCollection(t *testing.T) {
	database := db.SetupTestDB(t)
	binding, _, err := db.UpsertExternalJobFromObservation(database, db.ExternalJobObservation{
		Executor: db.ExternalExecutorSkyPilot, ExternalJobID: "42",
		RawStatus: "RUNNING", NormalizedStatus: db.StatusRunning, Command: "python train.py",
	})
	if err != nil {
		t.Fatalf("create external job: %v", err)
	}
	job, err := db.GetJobByID(database, binding.JobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	localCalls := 0
	outstandingCalls := 0
	previousLocal := syncLocalJobArtifacts
	previousOutstanding := syncOutstandingJobArtifacts
	syncLocalJobArtifacts = func(*sql.DB, *db.Job, time.Duration) (artifacts.SyncResult, error) {
		localCalls++
		return artifacts.SyncResult{}, nil
	}
	syncOutstandingJobArtifacts = func(*sql.DB, *db.Job, time.Duration) (artifacts.SyncResult, error) {
		outstandingCalls++
		return artifacts.SyncResult{}, nil
	}
	t.Cleanup(func() {
		syncLocalJobArtifacts = previousLocal
		syncOutstandingJobArtifacts = previousOutstanding
	})
	if err := syncArtifactsForJob(database, job, nil, time.Second); err == nil || !strings.Contains(err.Error(), "managed by SkyPilot") {
		t.Fatalf("syncArtifactsForJob error = %v, want external refusal", err)
	}
	if _, err := resolveJobArtifacts(database, nil, job); err == nil || !strings.Contains(err.Error(), "managed by SkyPilot") {
		t.Fatalf("resolveJobArtifacts error = %v, want external refusal", err)
	}
	if err := deliverArtifactToken(&cobra.Command{}, database, job.ID, job, "output/result.json", false, false); err == nil || !strings.Contains(err.Error(), "managed by SkyPilot") {
		t.Fatalf("deliverArtifactToken error = %v, want external refusal", err)
	}
	cmd := &cobra.Command{}
	cmd.SetOut(io.Discard)
	if err := runArtifactSyncOutstanding(cmd, database); err != nil {
		t.Fatalf("runArtifactSyncOutstanding: %v", err)
	}
	if localCalls != 0 || outstandingCalls != 0 {
		t.Fatalf("collection calls = local %d, outstanding %d; want none", localCalls, outstandingCalls)
	}
}
func TestDirectCloudArtifactForTokenUsesLatestPublicationBeforeOlderReadyRows(t *testing.T) {
	database := db.SetupTestDB(t)
	job, olderRunID := setupCompletedCloudJobAttempt(t, database)
	latestRunID, err := db.CreateAttempt(database, job.ID, "vastai:12346", nil, db.StatusCompleted)
	if err != nil {
		t.Fatalf("create latest attempt: %v", err)
	}
	job, err = db.GetJobByID(database, job.ID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if job.LatestRunID == nil || *job.LatestRunID != latestRunID {
		t.Fatalf("latest run = %v, want %d", job.LatestRunID, latestRunID)
	}

	const relPath = "results/metrics.json"
	olderKey := r2keys.JobAttemptOutputsPrefix(job.ID, olderRunID) + "older/metrics.json"
	latestKey := r2keys.JobAttemptOutputsPrefix(job.ID, latestRunID) + "latest/metrics.json"
	for _, publication := range []struct {
		runID   int64
		key     string
		readyAt int64
	}{
		{olderRunID, olderKey, time.Now().Add(time.Hour).Unix()},
		{latestRunID, latestKey, time.Now().Add(-time.Hour).Unix()},
	} {
		if _, err := database.Exec(`
			INSERT INTO attempt_publication_artifacts
				(attempt_id, name, path, state, ready_at, payload_key, detail, sequence)
			VALUES (?, 'metrics', ?, 'ready', ?, ?, '', 1)`,
			publication.runID, relPath, publication.readyAt, publication.key); err != nil {
			t.Fatalf("insert publication for run %d: %v", publication.runID, err)
		}
	}
	store := &fakeCloudArtifactStore{objects: map[string][]byte{
		olderKey:  []byte("older"),
		latestKey: []byte("latest"),
	}}

	got, ok := directCloudArtifactForToken(database, store, job, "metrics")
	if !ok {
		t.Fatal("latest ready publication was not used")
	}
	if got.RunID == nil || *got.RunID != latestRunID || got.cloudFile.R2Key != latestKey {
		t.Fatalf("selected artifact = run %v key %q, want run %d key %q",
			got.RunID, got.cloudFile.R2Key, latestRunID, latestKey)
	}

	if _, err := database.Exec(`DELETE FROM attempt_publication_artifacts WHERE attempt_id = ?`, latestRunID); err != nil {
		t.Fatalf("remove latest publication: %v", err)
	}
	if _, ok := directCloudArtifactForToken(database, store, job, "metrics"); ok {
		t.Fatal("older ready publication bypassed fallback after latest publication was absent")
	}
}
func TestSyncCloudJobArtifactsRequiresUnambiguousListedPath(t *testing.T) {
	for _, exact := range []bool{false, true} {
		t.Run(fmt.Sprintf("exact_%t", exact), func(t *testing.T) {
			database := db.SetupTestDB(t)
			t.Setenv("HOME", t.TempDir())
			t.Setenv("XDG_DATA_HOME", t.TempDir())
			job, runID := setupCompletedCloudJobAttempt(t, database)
			prefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)
			store := &fakeCloudArtifactStore{objects: map[string][]byte{
				r2keys.JobAttemptArtifactManifest(job.ID, runID): []byte(`{"artifacts":[{"name":"result","path":"z/results.json"}]}`),
				prefix + "output/run-a/z/results.json":           []byte("run a"), prefix + "output/run-b/z/results.json": []byte("run b"),
			}}
			listed := []r2.ObjectInfo{{Key: prefix + "output/run-a/z/results.json"}, {Key: prefix + "output/run-b/z/results.json"}}
			if exact {
				store.objects[prefix+"z/results.json"] = []byte("authoritative")
				listed = append(listed, r2.ObjectInfo{Key: prefix + "z/results.json"})
			}
			store.listObjectsByPrefix = map[string][]r2.ObjectInfo{prefix: listed}
			_, err := syncCloudJobArtifactsWithStore(database, store, job)
			rows, listErr := db.ListArtifactsByRun(database, runID)
			if listErr != nil {
				t.Fatal(listErr)
			}
			if !exact {
				if !errors.Is(err, errCloudArtifactSyncIncomplete) {
					t.Fatalf("ambiguous mapping error=%v", err)
				}
				if len(rows) != 0 {
					t.Fatalf("ambiguous mapping registered artifacts: %+v", rows)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			row, err := db.FindArtifactByRunPath(database, job.ID, &runID, "z/results.json", "result")
			if err != nil {
				t.Fatalf("authoritative named artifact was not registered: %v; rows=%+v", err, rows)
			}
			body, err := os.ReadFile(cachedBodyPath(t, row.StoredPath))
			if err != nil {
				t.Fatal(err)
			}
			if string(body) != "authoritative" {
				t.Fatalf("exact artifact bytes=%q", body)
			}
		})
	}
}
