package cmd

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
	"github.com/spf13/cobra"
)

func makeSealedArtifactDir(t *testing.T) string {
	t.Helper()
	if os.Geteuid() == 0 {
		t.Skip("permission-mode regression is not meaningful when running as root")
	}
	dir := filepath.Join(t.TempDir(), "sealed")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(dir, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(dir, 0o755) })
	return dir
}

func withWorkingDir(t *testing.T, dir string) {
	t.Helper()
	original, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Chdir(dir); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chdir(original); err != nil {
			t.Errorf("restore working directory: %v", err)
		}
	})
}

func TestDirIsWritable(t *testing.T) {
	dir := makeSealedArtifactDir(t)
	if dirIsWritable(dir) {
		t.Fatal("sealed directory reported writable")
	}
	if dirIsWritable(filepath.Join(dir, "missing")) {
		t.Fatal("missing directory reported writable")
	}
	if !dirIsWritable(t.TempDir()) {
		t.Fatal("fresh directory reported unwritable")
	}
}

func TestSealedArtifactDefaultDestinationsUseAttemptCache(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_DATA_HOME", filepath.Join(home, "data"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
	sealed := makeSealedArtifactDir(t)
	withWorkingDir(t, sealed)
	const jobID, runID int64 = 8543, 123456

	cacheRoot, err := attemptArtifactCacheRoot(jobID, runID)
	if err != nil {
		t.Fatal(err)
	}
	single, err := resolveArtifactOutputPathForJob("nested/result.json", "", jobID, runID, false)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(cacheRoot, "result.json"); single != want {
		t.Fatalf("single destination = %q, want %q", single, want)
	}
	multiple, err := resolveArtifactOutputPathForJob("nested/result.json", "", jobID, runID, true)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(cacheRoot, fmt.Sprintf("%d-result.json", jobID)); multiple != want {
		t.Fatalf("multiple destination = %q, want %q", multiple, want)
	}
	all, err := resolveArtifactOutputPathForAll("nested/deeper/result.json", "", jobID, runID, false)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(cacheRoot, "nested", "deeper", "result.json"); all != want {
		t.Fatalf("all destination = %q, want %q", all, want)
	}
	allMultiple, err := resolveArtifactOutputPathForAll("nested/deeper/result.json", "", jobID, runID, true)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(cacheRoot, ids.FormatJobID(jobID), "nested", "deeper", "result.json"); allMultiple != want {
		t.Fatalf("multi-job all destination = %q, want %q", allMultiple, want)
	}
	if got, err := resolveArtifactOutputPathForJob("nested/result.json", "-", jobID, runID, false); err != nil || got != "-" {
		t.Fatalf("stdout destination = %q, %v; want '-'", got, err)
	}
	if got, err := resolveArtifactOutputPathForAll("nested/result.json", "-", jobID, runID, false); err != nil || got != "-" {
		t.Fatalf("all stdout destination = %q, %v; want '-'", got, err)
	}
	explicit, err := resolveArtifactOutputPathForJob("nested/result.json", sealed, jobID, runID, false)
	if err != nil || explicit != filepath.Join(sealed, "result.json") {
		t.Fatalf("sealed explicit single destination = %q, %v", explicit, err)
	}
	explicitAll, err := resolveArtifactOutputPathForAll("nested/result.json", sealed, jobID, runID, false)
	if err != nil || explicitAll != filepath.Join(sealed, "nested", "result.json") {
		t.Fatalf("sealed explicit all destination = %q, %v", explicitAll, err)
	}
	explicitFile := filepath.Join(sealed, "requested.bin")
	if got, err := resolveArtifactOutputPathForJob("nested/result.json", explicitFile, jobID, runID, false); err != nil || got != explicitFile {
		t.Fatalf("sealed explicit file destination = %q, %v", got, err)
	}
}

func TestCloudOutputDownloadFallsBackToAttemptCache(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_DATA_HOME", filepath.Join(home, "data"))
	sealed := makeSealedArtifactDir(t)
	withWorkingDir(t, sealed)

	job := setupLaunchArtifactJob(t)
	runID := artifactRunID(job)
	if runID <= 0 {
		t.Fatal("launch job has no physical run ID")
	}
	key := r2keys.JobAttemptOutputsPrefix(job.ID, runID) + "nested/deeper/result.bin"
	store := &fakeCloudArtifactStore{objects: map[string][]byte{key: []byte("cloud result")}}
	files := []runner.OutputFile{{RelPath: "nested/deeper/result.bin", R2Key: key}}
	cmd := &cobra.Command{}
	cmd.SetOut(&bytes.Buffer{})
	previousOutput, previousParallel := artifactOutput, artifactParallel
	artifactOutput, artifactParallel = "", 1
	t.Cleanup(func() {
		artifactOutput, artifactParallel = previousOutput, previousParallel
	})

	downloaded, err := downloadCloudOutputFiles(cmd, nil, store, job, files, false)
	if err != nil {
		t.Fatalf("downloadCloudOutputFiles: %v", err)
	}
	if downloaded != 1 {
		t.Fatalf("downloaded = %d, want 1", downloaded)
	}
	cacheRoot, err := attemptArtifactCacheRoot(job.ID, runID)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(cacheRoot, "nested", "deeper", "result.bin")
	got, err := os.ReadFile(path)
	if err != nil || string(got) != "cloud result" {
		t.Fatalf("cached cloud output = %q, %v", got, err)
	}
}

func TestArtifactOutputDestinationsPreferWritableAndExplicitRoots(t *testing.T) {
	root := t.TempDir()
	withWorkingDir(t, root)
	const jobID, runID int64 = 8544, 123457

	got, err := resolveArtifactOutputPathForJob("nested/result.json", "", jobID, runID, false)
	if err != nil || got != "result.json" {
		t.Fatalf("writable default destination = %q, %v; want result.json", got, err)
	}

	explicit := filepath.Join(root, "explicit")
	if err := os.Mkdir(explicit, 0o755); err != nil {
		t.Fatal(err)
	}
	got, err = resolveArtifactOutputPathForJob("nested/result.json", explicit, jobID, runID, false)
	if err != nil || got != filepath.Join(explicit, "result.json") {
		t.Fatalf("explicit destination = %q, %v", got, err)
	}
	got, err = resolveArtifactOutputPathForAll("nested/deeper/result.json", explicit, jobID, runID, false)
	if err != nil || got != filepath.Join(explicit, "nested", "deeper", "result.json") {
		t.Fatalf("explicit nested destination = %q, %v", got, err)
	}

	relativeRoot := "relative-output"
	if err := os.Mkdir(relativeRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	got, err = resolveArtifactOutputPathForAll("nested/deeper/result.json", relativeRoot, jobID, runID, false)
	if err != nil || got != filepath.Join(relativeRoot, "nested", "deeper", "result.json") {
		t.Fatalf("relative-root destination = %q, %v", got, err)
	}
}

func TestSyncJobOutputsFallsBackToAttemptCacheAndStoresRunPath(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())
	isolateArtifactStores(t)
	workDir := makeSealedArtifactDir(t)
	jobID, err := db.RecordJobStarting(database, "studio", workDir, "python exp.py", "sealed outputs")
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	runID := artifactRunID(job)
	if runID <= 0 {
		t.Fatal("started job has no physical run ID")
	}

	stubSyncJobOutputsRemote(t)
	completionRecordFunc = func(*db.Job) (*runner.CompletionRecord, error) {
		return &runner.CompletionRecord{
			ExitCode:          0,
			StartTime:         job.StartTime,
			EndTime:           job.StartTime + 3600,
			RuntimeWorkingDir: "/remote/runtime/project",
			OutputFiles:       []runner.OutputFile{{RelPath: "output/result.json", SizeBytes: 2}},
		}, nil
	}
	syncOutputFilesBackFunc = func(_ string, _ string, localDir string, files []string, _, _ int) error {
		if len(files) != 1 || files[0] != "output/result.json" {
			t.Fatalf("remote output list = %v", files)
		}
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
		t.Fatalf("sync result = %+v, want one stored output", result)
	}
	entries, err := db.ListArtifactsByJob(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 {
		t.Fatalf("artifact rows = %+v, want one", entries)
	}
	wantStored := artifacts.LocalAttemptStoredPath(jobID, runID, "output/result.json")
	if entries[0].StoredPath != wantStored {
		t.Fatalf("stored path = %q, want attempt-scoped %q", entries[0].StoredPath, wantStored)
	}
	if entries[0].JobRunID == nil || *entries[0].JobRunID != runID {
		t.Fatalf("stored run ID = %v, want %d", entries[0].JobRunID, runID)
	}
	cached, err := os.ReadFile(cachedBodyPath(t, wantStored))
	if err != nil || string(cached) != "{}" {
		t.Fatalf("attempt cache bytes = %q, %v", cached, err)
	}
}
