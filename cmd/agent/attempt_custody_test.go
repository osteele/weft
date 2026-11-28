package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
)

// Regression coverage for durable attempt-tree cleanup custody and the
// attempt environment guard (wb281). Cleanup intent survives an agent
// restart through the existing publication descriptor; unknown custody
// retains bytes; releasing one attempt never touches another; and every
// mutable environment an attempt can create stays inside its own tree.

func readPublicationDescriptorForTest(t *testing.T, path string) publicationDescriptor {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read publication descriptor %s: %v", path, err)
	}
	var d publicationDescriptor
	if err := json.Unmarshal(data, &d); err != nil {
		t.Fatalf("decode publication descriptor %s: %v", path, err)
	}
	return d
}

func TestAttemptTreeCleanupIntentSurvivesRestart(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	resetSourceUpdateState(t)
	installIsolationPins(t)
	base := t.TempDir()
	producer := isolationAttempt(base, 41, 410)
	retry := isolationAttempt(base, 41, 411) // same logical job, still running
	other := isolationAttempt(base, 42, 420) // equal pin, different job
	for _, job := range []cloud.AgentJob{producer, retry, other} {
		extractAttempt(t, job)
	}
	scope := "instance-9041"
	root := attemptTreeRoot(producer)

	// A reader (for example a command still finishing) holds the
	// producer's tree when its publication commits, so the in-process
	// release is refused.
	releaseReader, err := admitVerifiedSourceMounts("test-bucket", producer.ID, expandedSourceMountsForJob(producer))
	if err != nil {
		t.Fatalf("admit producer reader: %v", err)
	}
	releaseRetry, err := admitVerifiedSourceMounts("test-bucket", retry.ID, expandedSourceMountsForJob(retry))
	if err != nil {
		t.Fatalf("admit running retry: %v", err)
	}
	defer releaseRetry()

	m1 := newBGWorkManagerForScope(nil, false, 1, 4, nil, scope, false)
	m1.stageRunner = func(*queuedPostJobWork) bool { return true }
	if !m1.StartPostJobWork(context.Background(), postJobWork{
		r2Bucket: "test-bucket", jobID: producer.ID, runID: producer.RunID, workDir: producer.Dir, attemptRoot: root,
	}) {
		t.Fatal("producer publication not admitted")
	}
	m1.Barrier()
	m1.Close()
	if _, err := os.Stat(filepath.Join(producer.Dir, "train.py")); err != nil {
		t.Fatalf("tree removed while a reader held it: %v", err)
	}
	descriptorPath := filepath.Join(publicationDescriptorDir(scope), fmt.Sprintf("%d-%d.json", producer.ID, producer.RunID))
	d := readPublicationDescriptorForTest(t, descriptorPath)
	if !d.TreeReleasePending || filepath.Clean(d.AttemptRoot) != root {
		t.Fatalf("durable record = pending %t root %q; want the committed attempt's cleanup intent for %s", d.TreeReleasePending, d.AttemptRoot, root)
	}

	// The agent restarts: the in-memory intent is gone and the reader has
	// exited. The durable record alone recovers exactly this attempt's
	// cleanup, without republishing anything.
	releaseReader()
	m2 := newBGWorkManagerForScope(nil, false, 1, 4, nil, scope, false)
	t.Cleanup(m2.Close)
	m2.stageRunner = func(work *queuedPostJobWork) bool {
		t.Errorf("restart republished committed attempt %d/%d", work.pw.jobID, work.pw.runID)
		return true
	}
	assertAbsent(t, root, "committed attempt tree after restart recovery")
	assertAbsent(t, descriptorPath, "spent cleanup record after the tree was removed")

	// The retry of the same job and the other equal-pin job keep their trees.
	for _, job := range []cloud.AgentJob{retry, other} {
		if got := readIsolationFile(t, filepath.Join(job.Dir, "train.py")); got != "print('pinned')\n" {
			t.Fatalf("job %d run %d tree disturbed by another attempt's cleanup: %q", job.ID, job.RunID, got)
		}
	}
}

func TestRecoveredTreeReleaseWaitsForReaderAndRetainsUnprovableTrees(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	resetSourceUpdateState(t)
	installIsolationPins(t)
	base := t.TempDir()
	held := isolationAttempt(base, 43, 430)
	forgedOwner := isolationAttempt(base, 44, 440)
	extractAttempt(t, held)
	extractAttempt(t, forgedOwner)
	scope := "instance-9043"
	dir := publicationDescriptorDir(scope)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	write := func(name string, d publicationDescriptor) string {
		t.Helper()
		data, err := json.Marshal(d)
		if err != nil {
			t.Fatal(err)
		}
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, data, 0o600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	heldRecord := write("43-430.json", publicationDescriptor{
		Version: publicationDescriptorVersion, Stage: publicationFinalize, JobID: held.ID, RunID: held.RunID,
		WorkDir: held.Dir, AttemptRoot: attemptTreeRoot(held), TreeReleasePending: true,
	})
	// A record that names another attempt's tree cannot prove ownership.
	forgedRecord := write("45-450.json", publicationDescriptor{
		Version: publicationDescriptorVersion, Stage: publicationFinalize, JobID: 45, RunID: 450,
		WorkDir: forgedOwner.Dir, AttemptRoot: attemptTreeRoot(forgedOwner), TreeReleasePending: true,
	})

	// A reader holds the first tree across the restart.
	releaseReader, err := admitVerifiedSourceMounts("test-bucket", held.ID, expandedSourceMountsForJob(held))
	if err != nil {
		t.Fatal(err)
	}
	m := newBGWorkManagerForScope(nil, false, 1, 4, nil, scope, false)
	t.Cleanup(m.Close)
	if _, err := os.Stat(filepath.Join(held.Dir, "train.py")); err != nil {
		t.Fatalf("recovered cleanup removed a tree a reader holds: %v", err)
	}
	if _, err := os.Stat(heldRecord); err != nil {
		t.Fatalf("cleanup record dropped before its tree was removed: %v", err)
	}

	// Once the reader releases, end-of-sequence cleanup spends the record.
	releaseReader()
	m.CleanupWorkdirs()
	assertAbsent(t, attemptTreeRoot(held), "held attempt tree after its reader released")
	assertAbsent(t, heldRecord, "held attempt's cleanup record after removal")

	// The unprovable record retains both the tree and itself.
	if got := readIsolationFile(t, filepath.Join(forgedOwner.Dir, "train.py")); got != "print('pinned')\n" {
		t.Fatalf("tree named by an unprovable record was disturbed: %q", got)
	}
	if _, err := os.Stat(forgedRecord); err != nil {
		t.Fatalf("unprovable cleanup record was discarded: %v", err)
	}
}

// Every attempt runs with its mutable environments inside its own tree: a
// caller override aimed at the donor checkout or another attempt, an
// inherited VIRTUAL_ENV or bootstrap uv cache, a project .env, and a hardlink
// install mode cannot make two attempts of one pin share environment bytes.
func TestAttemptEnvironmentGuardKeepsEnvironmentsInsideTheAttemptTree(t *testing.T) {
	t.Setenv("VIRTUAL_ENV", "/opt/shared-venv")
	t.Setenv("UV_LINK_MODE", "hardlink")
	t.Setenv("UV_CACHE_DIR", cloud.RentalUVCacheDir) // what the bootstrap exports
	base := t.TempDir()
	donorCheckout := filepath.Join(cloud.ProjectRootDir, "project")
	first := isolationAttempt(base, 51, 510)
	first.Command = "python train.py"
	first.Env = []string{"UV_PROJECT_ENVIRONMENT=" + filepath.Join(donorCheckout, ".venv")}
	retry := isolationAttempt(base, 51, 511)
	retry.Command = "python train.py"
	retry.Env = []string{
		"UV_PROJECT_ENVIRONMENT=" + filepath.Join(attemptTreeRoot(first), "project", ".venv"),
		"UV_LINK_MODE=symlink",
	}
	custom := isolationAttempt(base, 52, 520)
	custom.Command = "python train.py"
	custom.Env = []string{"UV_PROJECT_ENVIRONMENT=.venv-custom"}
	script := isolationAttempt(base, 53, 530)
	script.Command = "uv run --with torch train.py"
	// A wrapper whose text names no uv, with a project .env and a caller
	// override that both aim uv at a shared cache.
	wrapped := isolationAttempt(base, 55, 550)
	wrapped.Command = "sh launch.sh"
	wrapped.Env = []string{"UV_CACHE_DIR=" + filepath.Join(base, "shared-uv-cache")}
	if err := os.MkdirAll(wrapped.Dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(wrapped.Dir, ".env"), []byte("UV_CACHE_DIR="+cloud.RentalUVCacheDir+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	cfg := jobSequenceConfig{InstanceID: 1}
	envFor := func(job cloud.AgentJob) []string {
		config := singleJobConfigForAgentJob(job, cfg, job.Dir, time.Hour)
		return append(config.Job.Env, config.EnvironmentOverrides...)
	}
	within := func(job cloud.AgentJob, value string) bool {
		root := attemptTreeRoot(job)
		return value == root || strings.HasPrefix(filepath.Clean(value), root+string(filepath.Separator))
	}

	seen := map[string]int64{}
	for _, job := range []cloud.AgentJob{first, retry} {
		env := envFor(job)
		if got, want := lastEnvValue(env, "UV_PROJECT_ENVIRONMENT"), filepath.Join(job.Dir, ".venv"); got != want {
			t.Fatalf("job %d run %d UV_PROJECT_ENVIRONMENT = %q, want its own %q", job.ID, job.RunID, got, want)
		}
		if got, want := lastEnvValue(env, "VIRTUAL_ENV"), filepath.Join(job.Dir, ".venv"); got != want {
			t.Fatalf("job %d run %d VIRTUAL_ENV = %q, want its own %q", job.ID, job.RunID, got, want)
		}
		if got := lastEnvValue(env, "UV_LINK_MODE"); got != "copy" {
			t.Fatalf("job %d run %d UV_LINK_MODE = %q; installs must be independent copies, not links into the shared cache", job.ID, job.RunID, got)
		}
		// The uv cache is attempt-private for every command, not only for
		// commands whose text selects a cached uv environment: uv keeps
		// script and ephemeral environments inside it.
		for _, key := range []string{"UV_CACHE_DIR", "UV_TOOL_DIR", "CONDA_ENVS_PATH", "RATTLER_CACHE_DIR"} {
			value := lastEnvValue(env, key)
			if !within(job, value) {
				t.Fatalf("job %d run %d %s = %q escapes its attempt tree", job.ID, job.RunID, key, value)
			}
			if prior, shared := seen[key+"\x00"+value]; shared {
				t.Fatalf("%s %q shared by runs %d and %d", key, value, prior, job.RunID)
			}
			seen[key+"\x00"+value] = job.RunID
		}
	}

	// A caller-chosen environment inside the attempt's own tree is honored.
	if got := lastEnvValue(envFor(custom), "UV_PROJECT_ENVIRONMENT"); got != ".venv-custom" {
		t.Fatalf("in-tree override = %q, want the caller's .venv-custom", got)
	}

	// Commands that select a cached uv environment openly, or reach uv
	// through a wrapper while a caller override and the project's .env aim
	// at a shared cache, all get a private cache inside their own tree.
	for _, job := range []cloud.AgentJob{script, wrapped} {
		if got := lastEnvValue(envFor(job), "UV_CACHE_DIR"); !within(job, got) {
			t.Fatalf("job %d (%s) UV_CACHE_DIR = %q, want one inside its attempt tree", job.ID, job.Command, got)
		}
	}
}

func TestAttemptEnvironmentDirIsNotMountable(t *testing.T) {
	if _, err := cloud.AttemptSourceDir(1, 2, cloud.AttemptEnvironmentDirName); err == nil {
		t.Fatal("a source root mounted over the attempt environment directory was accepted")
	}
}
