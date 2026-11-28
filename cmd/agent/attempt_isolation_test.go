package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataplane"
)

// Regression coverage for rental per-attempt isolation (wb281): every
// physical attempt runs in its own exact-attempt tree, so equal-pin jobs and
// a retry of the same logical job never observe each other's environment,
// outputs, staged payloads, or source mutations, and releasing one attempt's
// tree never disturbs another attempt that is still running.

const (
	isolationProjectPin = "sources/project-pin.tar.gz"
	isolationSiblingPin = "sources/sibling-pin.tar.gz"
)

// isolationAttempt builds the agent job a controller payload names for one
// physical attempt: the project and its sibling adjacent inside the
// exact-attempt tree.
func isolationAttempt(base string, jobID, runID int64) cloud.AgentJob {
	root := filepath.Join(base, cloud.AttemptDirName(jobID, runID))
	project := filepath.Join(root, "project")
	return cloud.AgentJob{
		ID:    jobID,
		RunID: runID,
		Dir:   project,
		SourceMounts: []cloud.SourceMount{
			{RemoteDir: project, R2Key: isolationProjectPin, MountBasename: "project"},
			{RemoteDir: filepath.Join(root, "lib"), R2Key: isolationSiblingPin, MountBasename: "lib"},
		},
	}
}

// installIsolationPins publishes the two immutable source objects every
// attempt in these tests extracts.
func installIsolationPins(t *testing.T) {
	t.Helper()
	objectDir := t.TempDir()
	writeSourceTarball(t, objectDir, filepath.Base(isolationProjectPin), map[string]string{
		"pyproject.toml": "[project]\nname = \"project\"\n",
		"train.py":       "print('pinned')\n",
	})
	writeSourceTarball(t, objectDir, filepath.Base(isolationSiblingPin), map[string]string{
		"lib.py": "VALUE = 1\n",
	})
	installFakeRcloneForSourceTarballs(t, objectDir)
}

// extractAttempt applies the attempt's source updates exactly as a reuse
// payload or bootstrap extraction does: one update per mount.
func extractAttempt(t *testing.T, job cloud.AgentJob) {
	t.Helper()
	for _, mount := range job.SourceMounts {
		if err := applySourceUpdate("test-bucket", controlplane.SourceUpdate{RemoteDir: mount.RemoteDir, R2Key: mount.R2Key}); err != nil {
			t.Fatalf("extract %s for job %d run %d: %v", mount.RemoteDir, job.ID, job.RunID, err)
		}
	}
}

func readIsolationFile(t *testing.T, path string) string {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read %s: %v", path, err)
	}
	return string(data)
}

func assertAbsent(t *testing.T, path, why string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s: %s exists (err=%v)", why, path, err)
	}
}

func TestEqualPinJobsAndRetryRunInIsolatedAttemptTrees(t *testing.T) {
	resetSourceUpdateState(t)
	installIsolationPins(t)
	base := t.TempDir()

	first := isolationAttempt(base, 5, 50)
	otherJob := isolationAttempt(base, 6, 60) // equal pin, different job
	retry := isolationAttempt(base, 5, 51)    // same logical job, later physical attempt
	extractAttempt(t, first)

	release, err := admitVerifiedSourceMounts("test-bucket", first.ID, expandedSourceMountsForJob(first))
	if err != nil {
		t.Fatalf("admit first attempt: %v", err)
	}
	defer release()

	// The running attempt sets up its environment, writes ignored outputs,
	// and mutates both its project and sibling sources.
	project := first.SourceMounts[0].RemoteDir
	sibling := first.SourceMounts[1].RemoteDir
	for path, content := range map[string]string{
		filepath.Join(project, ".venv", "pyvenv.cfg"):  "home = /usr\n",
		filepath.Join(project, "outputs", "metrics"):   "loss=0.1\n",
		filepath.Join(project, "train.py"):             "print('mutated')\n",
		filepath.Join(sibling, "lib.py"):               "VALUE = 2\n",
		filepath.Join(project, "data", "cache.ignore"): "ignored\n",
	} {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	for _, next := range []cloud.AgentJob{otherJob, retry} {
		// A reuse request for another attempt is never deferred behind the
		// running attempt: it names a tree nobody holds.
		var updates []controlplane.SourceUpdate
		for _, mount := range next.SourceMounts {
			updates = append(updates, controlplane.SourceUpdate{RemoteDir: mount.RemoteDir, R2Key: mount.R2Key})
		}
		if err := sourceUpdatesBusy(updates); err != nil {
			t.Fatalf("job %d run %d source update deferred by another attempt: %v", next.ID, next.RunID, err)
		}
		extractAttempt(t, next)
		releaseNext, err := admitVerifiedSourceMounts("test-bucket", next.ID, expandedSourceMountsForJob(next))
		if err != nil {
			t.Fatalf("admit job %d run %d while job %d run %d runs: %v", next.ID, next.RunID, first.ID, first.RunID, err)
		}

		nextProject := next.SourceMounts[0].RemoteDir
		nextSibling := next.SourceMounts[1].RemoteDir
		if filepath.Dir(nextSibling) != filepath.Dir(nextProject) {
			t.Fatalf("sibling %s is not adjacent to project %s", nextSibling, nextProject)
		}
		assertAbsent(t, filepath.Join(nextProject, ".venv"), "inherited environment")
		assertAbsent(t, filepath.Join(nextProject, "outputs"), "inherited outputs")
		assertAbsent(t, filepath.Join(nextProject, "data"), "inherited ignored files")
		if got := readIsolationFile(t, filepath.Join(nextProject, "train.py")); got != "print('pinned')\n" {
			t.Fatalf("job %d run %d sees project source %q, want its exact pin", next.ID, next.RunID, got)
		}
		if got := readIsolationFile(t, filepath.Join(nextSibling, "lib.py")); got != "VALUE = 1\n" {
			t.Fatalf("job %d run %d sees sibling source %q, want its exact pin", next.ID, next.RunID, got)
		}
		if registered, ok := sources.lookupSource(nextProject); !ok || registered.r2Key != isolationProjectPin {
			t.Fatalf("registered project source = %#v ok=%v; the immutable key must stay %s", registered, ok, isolationProjectPin)
		}
		releaseNext()
	}

	// The running attempt's own tree is untouched by the others' extraction.
	if got := readIsolationFile(t, filepath.Join(project, "train.py")); got != "print('mutated')\n" {
		t.Fatalf("running attempt's tree was replaced: train.py = %q", got)
	}
	roots := map[string]bool{}
	for _, job := range []cloud.AgentJob{first, otherJob, retry} {
		root := attemptTreeRoot(job)
		if root == "" || roots[root] {
			t.Fatalf("job %d run %d attempt tree %q is missing or shared", job.ID, job.RunID, root)
		}
		roots[root] = true
	}
}

func TestPayloadsAreStagedPerPhysicalAttempt(t *testing.T) {
	base := t.TempDir()
	content := []byte(`{"lr": 0.1}`)
	payload := dataplane.JobPayload{
		Name:      "config.json",
		SizeBytes: int64(len(content)),
		SHA256:    fmt.Sprintf("%x", sha256.Sum256(content)),
		R2Key:     "payloads/config.json",
	}
	previous := copyCloudNeedFromR2Func
	copyCloudNeedFromR2Func = func(_ context.Context, _, key, destination string) error {
		if key != payload.R2Key {
			return fmt.Errorf("unexpected payload key %s", key)
		}
		return os.WriteFile(destination, content, 0o600)
	}
	t.Cleanup(func() { copyCloudNeedFromR2Func = previous })

	first := isolationAttempt(base, 7, 70)
	first.Payloads = []dataplane.JobPayload{payload}
	firstDir, err := stageCloudPayloads(context.Background(), "test-bucket", &first)
	if err != nil {
		t.Fatalf("stage first attempt payloads: %v", err)
	}
	if want := filepath.Join(attemptTreeRoot(first), cloud.AttemptPayloadDirName); firstDir != want {
		t.Fatalf("payload dir = %s, want inside the exact-attempt tree %s", firstDir, want)
	}
	// The first attempt leaves an undeclared file beside its payload.
	if err := os.WriteFile(filepath.Join(firstDir, "scratch.bin"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}

	retry := isolationAttempt(base, 7, 71)
	retry.Payloads = []dataplane.JobPayload{payload}
	retryDir, err := stageCloudPayloads(context.Background(), "test-bucket", &retry)
	if err != nil {
		t.Fatalf("stage retry payloads: %v", err)
	}
	if retryDir == firstDir {
		t.Fatalf("retry reuses the first attempt's payload dir %s", retryDir)
	}
	entries, err := os.ReadDir(retryDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != payload.Name {
		t.Fatalf("retry payload dir holds %v, want only the declared %s", entries, payload.Name)
	}
	if got := readIsolationFile(t, filepath.Join(retryDir, payload.Name)); got != string(content) {
		t.Fatalf("retry payload = %q, want verified %q", got, content)
	}
}

func TestProducerAttemptReleaseLeavesRunningConsumerTreeIntact(t *testing.T) {
	resetSourceUpdateState(t)
	installIsolationPins(t)
	base := t.TempDir()
	producer := isolationAttempt(base, 8, 80)
	consumer := isolationAttempt(base, 9, 90)
	extractAttempt(t, producer)
	extractAttempt(t, consumer)
	producerOutput := filepath.Join(producer.Dir, "outputs", "model.pt")
	consumerOutput := filepath.Join(consumer.Dir, "outputs", "partial.txt")
	for _, path := range []string{producerOutput, consumerOutput} {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("bytes"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	releaseConsumer, err := admitVerifiedSourceMounts("test-bucket", consumer.ID, expandedSourceMountsForJob(consumer))
	if err != nil {
		t.Fatalf("admit consumer: %v", err)
	}
	consumerReleased := false
	defer func() {
		if !consumerReleased {
			releaseConsumer()
		}
	}()

	m := newBGWorkManager([]cloud.AgentJob{producer, consumer}, false)
	t.Cleanup(m.Close)
	published := make(chan string, 1)
	m.stageRunner = func(work *queuedPostJobWork) bool {
		// Publication reads the producer's outputs from its own tree.
		if _, err := os.Stat(producerOutput); err != nil {
			published <- "producer output missing during publication: " + err.Error()
		} else {
			published <- ""
		}
		return true
	}
	if !m.StartPostJobWork(context.Background(), postJobWork{
		jobID: producer.ID, runID: producer.RunID, workDir: producer.Dir, attemptRoot: attemptTreeRoot(producer),
	}) {
		t.Fatal("producer publication not admitted")
	}
	m.Barrier()
	if msg := <-published; msg != "" {
		t.Fatal(msg)
	}

	assertAbsent(t, attemptTreeRoot(producer), "producer attempt tree after its publication finished")
	if _, ok := sources.lookupSource(producer.Dir); ok {
		t.Fatal("removed producer tree is still registered as holding its source")
	}
	if got := readIsolationFile(t, consumerOutput); got != "bytes" {
		t.Fatalf("consumer output = %q after producer cleanup", got)
	}
	if got := readIsolationFile(t, filepath.Join(consumer.SourceMounts[1].RemoteDir, "lib.py")); got != "VALUE = 1\n" {
		t.Fatalf("consumer sibling = %q after producer cleanup", got)
	}

	// End-of-sequence cleanup still refuses a tree its command holds.
	m.CleanupWorkdirs()
	if _, err := os.Stat(consumerOutput); err != nil {
		t.Fatalf("cleanup removed the running consumer's tree: %v", err)
	}
	releaseConsumer()
	consumerReleased = true
	m.CleanupWorkdirs()
	assertAbsent(t, attemptTreeRoot(consumer), "consumer attempt tree after release and cleanup")
}

func TestAttemptTreeKeptWhilePublicationOwnershipUnknown(t *testing.T) {
	resetSourceUpdateState(t)
	installIsolationPins(t)
	base := t.TempDir()
	attempt := isolationAttempt(base, 10, 100)
	extractAttempt(t, attempt)

	m := newBGWorkManager([]cloud.AgentJob{attempt}, false)
	t.Cleanup(m.Close)
	m.stageRunner = func(*queuedPostJobWork) bool { return true }
	m.mu.Lock()
	m.unknownOwnershipFences++ // a durable record that could own any tree
	m.mu.Unlock()

	m.StartPostJobWork(context.Background(), postJobWork{
		jobID: attempt.ID, runID: attempt.RunID, workDir: attempt.Dir, attemptRoot: attemptTreeRoot(attempt),
	})
	m.Barrier()
	m.CleanupWorkdirs()
	if _, err := os.Stat(filepath.Join(attempt.Dir, "train.py")); err != nil {
		t.Fatalf("attempt tree removed while publication ownership is unknown: %v", err)
	}
}

func TestSameJobPublicationGateFencesOnlyTheRetry(t *testing.T) {
	resetSourceUpdateState(t)
	base := t.TempDir()
	prior := isolationAttempt(base, 11, 110)
	retry := isolationAttempt(base, 11, 111)

	m := newBGWorkManager(nil, true)
	t.Cleanup(m.Close)
	unblock := make(chan struct{})
	var once sync.Once
	release := func() { once.Do(func() { close(unblock) }) }
	t.Cleanup(release)
	m.stageRunner = func(work *queuedPostJobWork) bool {
		if work.pw.jobID == prior.ID {
			<-unblock // the prior attempt's publication still reads job-scoped state
		}
		return true
	}
	if !m.StartPostJobWork(context.Background(), postJobWork{jobID: prior.ID, runID: prior.RunID, workDir: prior.Dir}) {
		t.Fatal("prior publication not admitted")
	}

	// The retry's own exact-attempt workdir carries no fence.
	if err := m.WaitForUploadsInWorkdir(retry.Dir); err != nil {
		t.Fatalf("retry workdir fence: %v", err)
	}
	other := make(chan error, 1)
	go func() { other <- m.WaitForJobPublication(12) }()
	select {
	case err := <-other:
		if err != nil {
			t.Fatalf("unrelated job refused: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("unrelated job blocked behind another job's publication")
	}

	gated := make(chan error, 1)
	go func() { gated <- m.WaitForJobPublication(retry.ID) }()
	select {
	case err := <-gated:
		t.Fatalf("retry admitted while the prior attempt's publication reads its job-scoped manifest (err=%v)", err)
	case <-time.After(100 * time.Millisecond):
	}
	release()
	select {
	case err := <-gated:
		if err != nil {
			t.Fatalf("retry refused after prior publication finished: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("retry still gated after prior publication finished")
	}
	m.Barrier()
}

func TestSameJobPublicationGateRefusesUnresolvedCustodyOfThatJob(t *testing.T) {
	m := newBGWorkManager(nil, true)
	t.Cleanup(m.Close)
	parked := &queuedPostJobWork{
		pw:             postJobWork{jobID: 13, runID: 130, workDir: "/nonexistent/job-13-run-130/project"},
		parked:         true,
		retainedReason: "custody copy failed",
	}
	settled := &queuedPostJobWork{
		pw:             postJobWork{jobID: 14, runID: 140, custodyDir: "/nonexistent/custody/14-140"},
		parked:         true,
		custodyDurable: true,
	}
	m.mu.Lock()
	for _, work := range []*queuedPostJobWork{parked, settled} {
		m.known[work.key()] = work
		m.parked[work.key()] = work
	}
	m.mu.Unlock()

	if err := m.WaitForJobPublication(13); !errors.Is(err, errPublicationCustodyUnresolved) {
		t.Fatalf("retry of job with unresolved custody = %v, want bounded custody refusal", err)
	}
	if err := m.WaitForJobPublication(14); err != nil {
		t.Fatalf("retry of job whose custody holds the manifest copy refused: %v", err)
	}
	if err := m.WaitForJobPublication(15); err != nil {
		t.Fatalf("unrelated job refused: %v", err)
	}
}

func TestUnreadableDescriptorFencesItsJobAtSameJobGate(t *testing.T) {
	resetSourceUpdateState(t)
	m := newBGWorkManager(nil, true)
	t.Cleanup(m.Close)
	m.mu.Lock()
	m.fenceUnreadableDescriptorLocked("/descriptors/16-160.json", "/workspace/.weft/attempts/job-16-run-160/project",
		descriptorJobIDHint("16-160.json", ""), errors.New("truncated"))
	m.mu.Unlock()

	if err := m.WaitForJobPublication(16); !errors.Is(err, errPublicationOwnershipUnknown) {
		t.Fatalf("job named by unreadable record = %v, want ownership refusal", err)
	}
	if err := m.WaitForJobPublication(17); err != nil {
		t.Fatalf("unrelated job refused: %v", err)
	}

	for _, tc := range []struct {
		name, workDir string
		want          int64
	}{
		{"21-210.json", "", 21},
		{"corrupt.json", "/workspace/.weft/attempts/job-22-run-220/project", 22},
		{"corrupt.json", "/workspace/project", 0},
		{"21-210-x.json", "", 0},
	} {
		if got := descriptorJobIDHint(tc.name, tc.workDir); got != tc.want {
			t.Errorf("descriptorJobIDHint(%q, %q) = %d, want %d", tc.name, tc.workDir, got, tc.want)
		}
	}
}

func TestSourceFreeExactAttemptAdmission(t *testing.T) {
	resetSourceUpdateState(t)
	t.Run("scratch lifetime", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), cloud.AttemptDirName(81, 810))
		job := cloud.AgentJob{ID: 81, RunID: 810, Dir: filepath.Join(root, "project")}
		release, receipt, err := admitCloudJobSource(job, "")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(release)
		if receipt != nil {
			t.Fatal("source-free command acquired a fabricated source verification receipt")
		}
		if err := os.WriteFile(filepath.Join(job.Dir, "result"), []byte("owned output"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := removeAttemptTree(root); !errors.Is(err, errSourceWorkdirBusy) {
			t.Fatalf("cleanup while command holds scratch = %v", err)
		}
		releasePublication := activeSourceWorkdirs.holdPublication(job.Dir)
		t.Cleanup(releasePublication)
		release()
		if err := removeAttemptTree(root); !errors.Is(err, errSourceWorkdirBusy) {
			t.Fatalf("cleanup while publication holds scratch = %v", err)
		}
		releasePublication()
		if err := removeAttemptTree(root); err != nil {
			t.Fatal(err)
		}
		if _, err := os.Stat(root); !os.IsNotExist(err) {
			t.Fatalf("released scratch tree remains: %v", err)
		}
	})
	t.Run("declared source is not scratch", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), cloud.AttemptDirName(82, 820))
		dir := filepath.Join(root, "project")
		job := cloud.AgentJob{
			ID: 82, RunID: 820, Dir: dir, SourceRootCount: 1,
			SourceMounts: []cloud.SourceMount{{RemoteDir: dir, R2Key: "sources/missing.tar.gz", MountBasename: "project"}},
		}
		release, _, err := admitCloudJobSource(job, "")
		if release != nil {
			release()
		}
		if err == nil {
			t.Fatal("missing declared source was admitted as a source-free command")
		}
		if _, err := os.Stat(dir); !os.IsNotExist(err) {
			t.Fatalf("source refusal created scratch instead of preserving unknown source: %v", err)
		}
	})
}
