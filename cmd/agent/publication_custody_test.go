package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

// These tests drive the real publication stages (runPublicationStage,
// finalizePostJobWork, descriptor recovery) and replace only the network
// edges: the results upload, the per-object artifact upload, and R2 puts.

type retainedUpload struct {
	src, dest, content string
}

type retainedPublicationFakes struct {
	mu           sync.Mutex
	resultsCalls int
	uploads      []retainedUpload
	puts         map[string][]string
	failUploads  atomic.Bool
	failPut      func(key, content string) error
	onUpload     func()
}

func installRetainedPublicationFakes(t *testing.T) *retainedPublicationFakes {
	t.Helper()
	fakeRcloneOK(t)
	f := &retainedPublicationFakes{puts: map[string][]string{}}
	prevResults, prevUpload := uploadJobResultsForAgent, uploadArtifactObject
	prevPut, prevDelete := r2PutForAgent, r2DeleteForAgent
	t.Cleanup(func() {
		uploadJobResultsForAgent, uploadArtifactObject = prevResults, prevUpload
		r2PutForAgent, r2DeleteForAgent = prevPut, prevDelete
	})
	uploadJobResultsForAgent = func(_ string, _, _ int64, _ string) runner.UploadSummary {
		f.mu.Lock()
		f.resultsCalls++
		f.mu.Unlock()
		now := time.Now().Unix()
		return runner.UploadSummary{Status: runner.UploadStatusOK, StartedAtUnix: now, CompletedAtUnix: now}
	}
	uploadArtifactObject = func(_ context.Context, _ string, src, dest, _ string, _, _ int64, _ string, _ int64) error {
		data, _ := os.ReadFile(src)
		f.mu.Lock()
		f.uploads = append(f.uploads, retainedUpload{src: src, dest: dest, content: string(data)})
		hook := f.onUpload
		f.mu.Unlock()
		if hook != nil {
			hook()
		}
		if f.failUploads.Load() {
			return errors.New("stalled: uploaded 0 of 21273029 bytes before the 141s upload ceiling")
		}
		return nil
	}
	r2PutForAgent = func(_, key, content string) error {
		f.mu.Lock()
		fail := f.failPut
		f.mu.Unlock()
		if fail != nil {
			if err := fail(key, content); err != nil {
				return err
			}
		}
		f.mu.Lock()
		f.puts[key] = append(f.puts[key], content)
		f.mu.Unlock()
		return nil
	}
	r2DeleteForAgent = func(_, _ string) error { return nil }
	return f
}

func (f *retainedPublicationFakes) setFailPut(fail func(key, content string) error) {
	f.mu.Lock()
	f.failPut = fail
	f.mu.Unlock()
}

func (f *retainedPublicationFakes) setOnUpload(hook func()) {
	f.mu.Lock()
	f.onUpload = hook
	f.mu.Unlock()
}

func (f *retainedPublicationFakes) uploadsSnapshot() []retainedUpload {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]retainedUpload(nil), f.uploads...)
}

func (f *retainedPublicationFakes) results() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.resultsCalls
}

// putsFor returns every captured R2 put for one key.
func (f *retainedPublicationFakes) putsFor(key string) []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.puts[key]...)
}

// tryLastReport returns the most recent publication report that reached R2,
// or false when none has.
func (f *retainedPublicationFakes) tryLastReport(jobID, runID int64) (runner.PublicationReport, bool) {
	f.mu.Lock()
	puts := append([]string(nil), f.puts[r2keys.JobAttemptPublicationReport(jobID, runID)]...)
	f.mu.Unlock()
	if len(puts) == 0 {
		return runner.PublicationReport{}, false
	}
	var report runner.PublicationReport
	if err := json.Unmarshal([]byte(puts[len(puts)-1]), &report); err != nil {
		return runner.PublicationReport{}, false
	}
	return report, true
}

// lastReport returns the most recent publication report that reached R2.
func (f *retainedPublicationFakes) lastReport(t *testing.T, jobID, runID int64) runner.PublicationReport {
	t.Helper()
	report, ok := f.tryLastReport(jobID, runID)
	if !ok {
		t.Fatalf("no publication report for %d/%d reached R2", jobID, runID)
	}
	return report
}

type retainedAttempt struct {
	jobID, runID int64
	workDir, rel string
	logSnapshot  string
	start, end   time.Time
	outputMtime  time.Time
	pw           postJobWork
}

// newRetainedAttempt lays out one completed attempt that declared rel (a
// Studio worker offload result outside the convention output dirs), with a
// retained completion record in its own log snapshot.
func newRetainedAttempt(t *testing.T, jobID, runID int64, workDir, rel, content string) retainedAttempt {
	t.Helper()
	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	start := end.Add(-time.Hour)
	outputMtime := end.Add(-time.Minute)
	writeRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), content, outputMtime)
	if err := artifacts.WriteManifestFile(runner.ExpandTilde(artifacts.RemoteManifestPath(jobID)), artifacts.Manifest{
		JobID: jobID, Artifacts: []artifacts.ArtifactSpec{{Name: "result", Path: rel}},
	}); err != nil {
		t.Fatal(err)
	}
	outputFiles := []runner.OutputFile{{RelPath: rel, SizeBytes: int64(len(content))}}
	logSnapshot := t.TempDir()
	writeRetainedCompletion(t, logSnapshot, jobID, runID, workDir, start, end, outputFiles)
	return retainedAttempt{
		jobID: jobID, runID: runID, workDir: workDir, rel: rel, logSnapshot: logSnapshot,
		start: start, end: end, outputMtime: outputMtime,
		pw: postJobWork{
			r2Bucket: "bucket", jobID: jobID, runID: runID, workDir: workDir, logSnapshot: logSnapshot,
			outputWindowStartUnix: start.Unix(), outputWindowEndUnix: end.Unix(), outputFiles: outputFiles,
		},
	}
}

func writeRetainedCompletion(t *testing.T, logDir string, jobID, runID int64, workDir string, start, end time.Time, outputFiles []runner.OutputFile) {
	t.Helper()
	data, err := json.Marshal(runner.CompletionRecord{
		RuntimeWorkingDir: workDir, RunID: runID, ExitCode: 0,
		StartTime: start.Unix(), EndTime: end.Unix(), OutputFiles: outputFiles,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(runner.NewJobPaths(logDir, jobID).Completion, data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func writeRetainedFile(t *testing.T, path, content string, mtime time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, mtime, mtime); err != nil {
		t.Fatal(err)
	}
}

func assertRetainedFile(t *testing.T, path, content string, mtime time.Time) {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("retained file %s: %v", path, err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(data) != content {
		t.Fatalf("%s = %q, want %q", path, data, content)
	}
	if !mtime.IsZero() && !info.ModTime().Equal(mtime) {
		t.Fatalf("%s mtime = %v, want preserved %v", path, info.ModTime(), mtime)
	}
}

func tryReadRetainedDescriptor(t *testing.T, scope string, jobID, runID int64) (publicationDescriptor, bool) {
	t.Helper()
	path := filepath.Join(publicationDescriptorDir(scope), fmt.Sprintf("%d-%d.json", jobID, runID))
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return publicationDescriptor{}, false
	}
	if err != nil {
		t.Fatal(err)
	}
	var d publicationDescriptor
	if err := json.Unmarshal(data, &d); err != nil {
		t.Fatalf("decode descriptor %s: %v", path, err)
	}
	return d, true
}

func readRetainedDescriptor(t *testing.T, scope string, jobID, runID int64) publicationDescriptor {
	t.Helper()
	d, ok := tryReadRetainedDescriptor(t, scope, jobID, runID)
	if !ok {
		t.Fatalf("publication descriptor for %d/%d is missing: incomplete publication lost its durable custody", jobID, runID)
	}
	return d
}

func waitForWorkdirRelease(t *testing.T, m *bgWorkManager, workDir string) {
	t.Helper()
	released := make(chan struct{})
	go func() {
		if err := m.WaitForUploadsInWorkdir(workDir); err != nil {
			t.Errorf("same-workdir barrier for %s refused admission instead of releasing: %v", workDir, err)
			return
		}
		close(released)
	}()
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatalf("same-workdir barrier for %s still held by a parked publication", workDir)
	}
}

// waitForRetainedCondition polls cond until it holds or the timeout expires.
// Publication chains run on manager workers, so tests observe readiness with
// bounded polling; a failure times out with a diagnostic instead of leaving a
// blocked waiter or deadlocking the test binary.
func waitForRetainedCondition(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("timed out after %v waiting for %s", timeout, what)
}

func pendingUploadsForWorkdir(m *bgWorkManager, workDir string) int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.pendingUploadsByWorkdir[workDir]
}

func workdirFenceRegistered(m *bgWorkManager, workDir string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, ok := m.pendingUploadsByWorkdir[workDir]
	return ok
}

// assertWorkdirFenceHeld samples the manager's same-workdir pending count for
// a short window and fails as soon as the fence is observed released. Only
// completeUpload can decrement the count, so a fence that is still held stays
// held; the sampling window just rules out a release racing the observation.
func assertWorkdirFenceHeld(t *testing.T, m *bgWorkManager, workDir string, window time.Duration) {
	t.Helper()
	deadline := time.Now().Add(window)
	for {
		if pendingUploadsForWorkdir(m, workDir) <= 0 {
			t.Fatalf("same-workdir fence for %s was released while its parked publication still reads the original bytes", workDir)
		}
		if time.Now().After(deadline) {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
}

func managerRecordedErrorFor(m *bgWorkManager, jobID int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, e := range m.errors {
		if e.JobID == jobID {
			return true
		}
	}
	return false
}

// wb205: a failed upload of an R2-isolated job's declared output must not
// delete the per-job source root. The attempt's bytes move into custody, a
// later attempt may reuse the job-scoped path, and an agent restart retries
// only the failed publication stage from the retained bytes.
func TestRetainedPublication_IsolatedFailureKeepsAttemptBytesAndRestartRetriesPublication(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)
	fakes.failUploads.Store(true)

	const jobID, runID = int64(910957), int64(46333)
	const rel = ".agent-execution/offload/timeout-statistics.json"
	const scope = "test-retained-isolated"
	cleanupDir := filepath.Join(home, ".cache", "weft", "jobs", "910957")
	workDir := filepath.Join(cleanupDir, "source", "studio")
	// The job-scoped root is admitted to this attempt's generation by source
	// preparation, exactly as the runner does before execution.
	var attempt retainedAttempt
	if err := runner.PrepareRuntimeGeneration(jobID, runID, func() error {
		attempt = newRetainedAttempt(t, jobID, runID, workDir, rel, "attempt bytes")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	attempt.pw.cleanupDir = cleanupDir

	state := &publicationState{}
	m1 := newBGWorkManagerForScope(nil, true, 1, 4, state, scope, true)
	m1.StartPostJobWork(context.Background(), attempt.pw)
	m1.Barrier()
	waitForWorkdirRelease(t, m1, workDir)
	m1.Close()

	d := readRetainedDescriptor(t, scope, jobID, runID)
	if d.Stage != publicationRequiredArtifacts || d.CustodyDir == "" || d.CleanupDir != "" {
		t.Fatalf("descriptor = stage %s custody %q cleanup %q; want resume at required_artifact with custody and no job-scoped cleanup root",
			d.Stage, d.CustodyDir, d.CleanupDir)
	}
	if _, err := os.Stat(cleanupDir); !os.IsNotExist(err) {
		t.Fatalf("job-scoped root still present (stat err=%v); retained publication must own attempt-specific bytes", err)
	}
	assertRetainedFile(t, filepath.Join(d.SourceDir, filepath.FromSlash(rel)), "attempt bytes", attempt.outputMtime)
	if _, err := os.Stat(d.LogSnapshot); err != nil {
		t.Fatalf("descriptor log snapshot released while publication is incomplete: %v", err)
	}

	parked := fakes.lastReport(t, jobID, runID)
	if parked.Facets.ExecutionState != runner.ExecutionComplete ||
		parked.Facets.DrainState != runner.PublicationPending || parked.Facets.DrainCompletedAtUnix != nil ||
		parked.Facets.RequiredArtifactsState != runner.PublicationPending {
		t.Fatalf("parked report facets = %+v; want execution complete with pending publication facets", parked.Facets)
	}
	wantKey := r2keys.JobAttemptOutputsPrefix(jobID, runID) + rel
	if len(parked.Artifacts) != 1 || parked.Artifacts[0].State != runner.PublicationPending ||
		parked.Artifacts[0].PayloadKey != wantKey || !strings.Contains(parked.Artifacts[0].Detail, "stalled") {
		t.Fatalf("parked artifacts = %+v; want pending %q carrying the upload error", parked.Artifacts, wantKey)
	}
	if parked.Snapshot.RetainedBytes == nil || *parked.Snapshot.RetainedBytes < int64(len("attempt bytes")) {
		t.Fatalf("parked report retained bytes = %v; retained custody must stay accounted", parked.Snapshot.RetainedBytes)
	}
	if got := state.get().RetainedBytes; got == nil || *got < int64(len("attempt bytes")) {
		t.Fatalf("manager retained bytes = %v; parked custody must stay accounted", got)
	}

	// A later attempt of the same job materializes a new tree at the
	// job-scoped path. Replay must not read it.
	writeRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), "successor bytes", time.Now())

	fakes.failUploads.Store(false)
	before := len(fakes.uploadsSnapshot())
	m2 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m2.Barrier()
	m2.Close()

	uploads := fakes.uploadsSnapshot()[before:]
	if len(uploads) != 1 || uploads[0].dest != wantKey || uploads[0].content != "attempt bytes" {
		t.Fatalf("restart uploads = %+v; want one retry of %q with the attempt's bytes", uploads, wantKey)
	}
	if fakes.results() != 1 {
		t.Fatalf("diagnostic results uploaded %d times; a committed stage must not be transferred again", fakes.results())
	}
	final := fakes.lastReport(t, jobID, runID)
	if final.Facets.DrainState != runner.PublicationReady || final.Facets.RequiredArtifactsState != runner.PublicationReady ||
		final.Sequence <= parked.Sequence {
		t.Fatalf("final report = seq %d %+v; want ready after parked seq %d", final.Sequence, final.Facets, parked.Sequence)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("descriptor survived durable publication")
	}
	if _, err := os.Stat(d.CustodyDir); !os.IsNotExist(err) {
		t.Fatalf("custody survived durable publication (stat err=%v)", err)
	}
	if _, err := os.Stat(d.LogSnapshot); !os.IsNotExist(err) {
		t.Fatalf("descriptor log snapshot survived durable publication (stat err=%v)", err)
	}
	assertRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), "successor bytes", time.Time{})
}

// A shared working directory cannot be moved, so its outputs are copied into
// custody with their mtimes before the barrier is released. Same-attempt
// recovery (retained completion or a duplicate dispatch) requeues the parked
// chain without re-snapshotting logs from the shared log directory.
func TestRetainedPublication_SharedWorkdirSnapshotSurvivesReuseAndSameAttemptRecoveryRetries(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)
	fakes.failUploads.Store(true)

	const jobID, runID = int64(910960), int64(46336)
	const rel = ".agent-execution/offload/route-summary.json"
	const scope = "test-retained-shared"
	workDir := t.TempDir()
	attempt := newRetainedAttempt(t, jobID, runID, workDir, rel, "attempt bytes")
	logDir := t.TempDir()
	logName := fmt.Sprintf("%d.log", jobID)
	writeRetainedFile(t, filepath.Join(logDir, logName), "attempt log\n", time.Now())
	writeRetainedCompletion(t, logDir, jobID, runID, workDir, attempt.start, attempt.end, attempt.pw.outputFiles)

	im := &inventoryPostJobManager{r2Bucket: "bucket", bgm: newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)}
	defer im.bgm.Close()
	capture := runner.PostJobCapture{
		JobID: jobID, RunID: runID, WorkDir: workDir, LogDir: logDir,
		StartTime: attempt.start.Unix(), EndTime: attempt.end.Unix(), OutputFiles: attempt.pw.outputFiles,
	}
	im.StartPostJob(context.Background(), capture)
	im.WaitForAll()
	waitForWorkdirRelease(t, im.bgm, workDir)

	d := readRetainedDescriptor(t, scope, jobID, runID)
	if d.CustodyDir == "" || d.SourceDir == "" || d.WorkDir != workDir {
		t.Fatalf("descriptor = custody %q source %q workdir %q; want copied custody keyed to the original workdir",
			d.CustodyDir, d.SourceDir, d.WorkDir)
	}
	assertRetainedFile(t, filepath.Join(d.SourceDir, filepath.FromSlash(rel)), "attempt bytes", attempt.outputMtime)
	assertRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), "attempt bytes", time.Time{})
	ownedSnapshot := d.LogSnapshot
	if ownedSnapshot == "" {
		t.Fatal("parked descriptor does not name its log snapshot")
	}
	t.Cleanup(func() { _ = os.RemoveAll(ownedSnapshot) })

	// The next job in the shared workdir overwrites the output, and the
	// runner's shared log directory now holds later content for the job ID.
	writeRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), "successor bytes", time.Now())
	writeRetainedFile(t, filepath.Join(logDir, logName), "later attempt log\n", time.Now())

	fakes.failUploads.Store(false)
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	fakes.setOnUpload(func() {
		once.Do(func() {
			close(started)
			<-release
		})
	})
	before := len(fakes.uploadsSnapshot())
	im.StartPostJob(context.Background(), capture)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("same-attempt recovery did not retry the parked publication")
	}
	logData, err := os.ReadFile(filepath.Join(ownedSnapshot, logName))
	if err != nil || string(logData) != "attempt log\n" {
		close(release)
		t.Fatalf("parked chain's log snapshot = %q (err=%v); recovery must not re-snapshot shared logs", logData, err)
	}
	close(release)
	im.WaitForAll()

	uploads := fakes.uploadsSnapshot()[before:]
	wantKey := r2keys.JobAttemptOutputsPrefix(jobID, runID) + rel
	if len(uploads) != 1 || uploads[0].dest != wantKey || uploads[0].content != "attempt bytes" {
		t.Fatalf("recovery uploads = %+v; want one retry of %q with the attempt's bytes", uploads, wantKey)
	}
	final := fakes.lastReport(t, jobID, runID)
	if final.Facets.DrainState != runner.PublicationReady || final.Facets.RequiredArtifactsState != runner.PublicationReady {
		t.Fatalf("final facets = %+v; want ready", final.Facets)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("descriptor survived durable publication")
	}
	if _, err := os.Stat(d.CustodyDir); !os.IsNotExist(err) {
		t.Fatalf("custody survived durable publication (stat err=%v)", err)
	}
	assertRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), "successor bytes", time.Time{})
}

// A lost ready report is an incomplete drain. The chain parks at
// finalization and recovery republishes without transferring payloads again.
func TestRetainedPublication_ReportFailureParksAtFinalizeWithoutRetransfer(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)

	const jobID, runID = int64(910937), int64(46310)
	const rel = ".agent-execution/offload/report-only.json"
	const scope = "test-retained-report"
	attempt := newRetainedAttempt(t, jobID, runID, t.TempDir(), rel, "attempt bytes")
	reportKey := r2keys.JobAttemptPublicationReport(jobID, runID)
	fakes.setFailPut(func(key, content string) error {
		if key == reportKey && strings.Contains(content, `"drain_state":"ready"`) {
			return errors.New("publication report put timed out")
		}
		return nil
	})

	m1 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m1.StartPostJobWork(context.Background(), attempt.pw)
	m1.Barrier()
	m1.Close()

	d := readRetainedDescriptor(t, scope, jobID, runID)
	if d.Stage != publicationFinalize {
		t.Fatalf("descriptor stage = %s; want maintenance (all transfers committed)", d.Stage)
	}
	ownedSnapshot := d.LogSnapshot
	if _, err := os.Stat(ownedSnapshot); err != nil {
		t.Fatalf("descriptor log snapshot released after the ready report failed: %v", err)
	}
	parked := fakes.lastReport(t, jobID, runID)
	if parked.Facets.DrainState != runner.PublicationPending ||
		parked.Facets.RequiredArtifactsState != runner.PublicationReady ||
		!strings.Contains(parked.Facets.Detail, "put timed out") {
		t.Fatalf("parked facets = %+v; want pending drain carrying the report upload error", parked.Facets)
	}
	if len(fakes.uploadsSnapshot()) != 1 {
		t.Fatalf("uploads = %+v; want one committed payload", fakes.uploadsSnapshot())
	}

	fakes.setFailPut(nil)
	m2 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m2.Barrier()
	m2.Close()

	if len(fakes.uploadsSnapshot()) != 1 || fakes.results() != 1 {
		t.Fatalf("recovery transferred committed payloads again: uploads=%d results=%d",
			len(fakes.uploadsSnapshot()), fakes.results())
	}
	final := fakes.lastReport(t, jobID, runID)
	if final.Facets.DrainState != runner.PublicationReady {
		t.Fatalf("final facets = %+v; want ready", final.Facets)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("descriptor survived durable publication")
	}
	if _, err := os.Stat(ownedSnapshot); !os.IsNotExist(err) {
		t.Fatalf("descriptor log snapshot survived durable publication (stat err=%v)", err)
	}
}

// A declaration the attempt never wrote cannot be published by any retry.
// It stays a terminal failure and does not hold bytes for retry.
func TestRetainedPublication_ConfirmedMissingDeclarationStaysTerminal(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)

	const jobID, runID = int64(910953), int64(46320)
	const scope = "test-retained-missing"
	workDir := t.TempDir()
	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	if err := artifacts.WriteManifestFile(runner.ExpandTilde(artifacts.RemoteManifestPath(jobID)), artifacts.Manifest{
		JobID: jobID, Artifacts: []artifacts.ArtifactSpec{{Path: "results/never-written.json"}},
	}); err != nil {
		t.Fatal(err)
	}
	logSnapshot := t.TempDir()
	writeRetainedCompletion(t, logSnapshot, jobID, runID, workDir, end.Add(-time.Hour), end, nil)

	m := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m.StartPostJobWork(context.Background(), postJobWork{
		r2Bucket: "bucket", jobID: jobID, runID: runID, workDir: workDir, logSnapshot: logSnapshot,
		outputWindowStartUnix: end.Add(-time.Hour).Unix(), outputWindowEndUnix: end.Unix(),
	})
	m.Barrier()
	m.Close()

	report := fakes.lastReport(t, jobID, runID)
	if report.Facets.RequiredArtifactsState != runner.PublicationFailed ||
		report.Facets.DrainState != runner.PublicationFailed || report.Facets.DrainCompletedAtUnix == nil {
		t.Fatalf("facets = %+v; want an explicit terminal failure for the confirmed-missing declaration", report.Facets)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("terminal failure parked a retry that can never succeed")
	}
	if _, err := os.Stat(logSnapshot); !os.IsNotExist(err) {
		t.Fatalf("terminal failure retained its log snapshot (stat err=%v)", err)
	}
	if len(fakes.uploadsSnapshot()) != 0 {
		t.Fatalf("uploads = %+v; a missing declaration has no payload", fakes.uploadsSnapshot())
	}
}

// wb205: when the retention copy fails, the parked chain still reads the
// original working directory, so the same-workdir reuse fence must stay held
// while the chain holds no worker, wait-group, or queue slot. Publication for
// unrelated working directories and manager shutdown must still make progress.
// Removing the obstruction and requesting a same-attempt retry publishes the
// original bytes and drops the fence exactly once, at durable publication.
func TestRetainedPublication_CustodyFailureHoldsWorkdirFenceUntilRetry(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)
	fakes.failUploads.Store(true)

	const jobID, runID = int64(910941), int64(46315)
	const rel = ".agent-execution/offload/blocked.json"
	const scope = "test-retained-fence"
	workDir := t.TempDir()
	attempt := newRetainedAttempt(t, jobID, runID, workDir, rel, "attempt bytes")
	descriptorDir := publicationDescriptorDir(scope)
	if err := os.MkdirAll(descriptorDir, 0o755); err != nil {
		t.Fatal(err)
	}
	// A file where the custody directory belongs makes custody unavailable.
	if err := os.WriteFile(filepath.Join(descriptorDir, "retained"), []byte("not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}

	state := &publicationState{}
	m := newBGWorkManagerForScope(nil, true, 1, 4, state, scope, true)
	defer m.Close()
	m.StartPostJobWork(context.Background(), attempt.pw)
	key := publicationKey(jobID, runID)
	waitForRetainedCondition(t, 5*time.Second, "the chain to park", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.parked[key] != nil
	})

	// The failed retention copy leaves the original bytes in place and the
	// fence for their workdir held: a next job in this directory must wait.
	assertWorkdirFenceHeld(t, m, workDir, 300*time.Millisecond)
	m.Barrier() // a parked chain holds no wait-group slot
	m.mu.Lock()
	queued, active, parkedCount := len(m.queue), len(m.active), len(m.parked)
	m.mu.Unlock()
	if queued != 0 || active != 0 || parkedCount != 1 {
		t.Fatalf("parked chain slots: queued=%d active=%d parked=%d; want only the parked entry", queued, active, parkedCount)
	}
	snap := state.get()
	if snap.QueuedItems != 0 || snap.InflightItems != 0 || snap.WorkersBusy != 0 {
		t.Fatalf("publication snapshot = %+v; a parked chain holds no worker or queue slot", snap)
	}
	if snap.RetainedBytes == nil || *snap.RetainedBytes <= 0 {
		t.Fatalf("retained bytes = %v; the parked chain's sources stay accounted", snap.RetainedBytes)
	}

	// Ownership: custody was not established, so the descriptor keeps the
	// chain on its original sources and its own logs.
	d := readRetainedDescriptor(t, scope, jobID, runID)
	if d.CustodyDir != "" || d.SourceDir != "" || d.Stage != publicationRequiredArtifacts {
		t.Fatalf("descriptor = custody %q source %q stage %s; want the original sources still owned at required_artifact",
			d.CustodyDir, d.SourceDir, d.Stage)
	}
	if rec, err := runner.ReadCompletionRecord(runner.NewJobPaths(d.LogSnapshot, jobID)); err != nil || rec.RunID != runID {
		t.Fatalf("descriptor log snapshot %q does not carry this attempt's completion (run %d, err=%v)",
			d.LogSnapshot, rec.RunID, err)
	}
	assertRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), "attempt bytes", attempt.outputMtime)
	parked := fakes.lastReport(t, jobID, runID)
	if parked.Facets.ExecutionState != runner.ExecutionComplete ||
		parked.Facets.DrainState != runner.PublicationPending || parked.Facets.DrainCompletedAtUnix != nil {
		t.Fatalf("parked facets = %+v; want execution complete and a pending drain", parked.Facets)
	}

	// Publication for an unrelated working directory still proceeds while the
	// fence is held.
	fakes.failUploads.Store(false)
	const otherJob, otherRun = int64(910942), int64(46316)
	other := newRetainedAttempt(t, otherJob, otherRun, t.TempDir(), ".agent-execution/offload/unrelated.json", "other bytes")
	if !m.StartPostJobWork(context.Background(), other.pw) {
		t.Fatal("unrelated workdir publication was not admitted while a chain is parked")
	}
	waitForRetainedCondition(t, 5*time.Second, "the unrelated workdir publication to finish", func() bool {
		report, ok := fakes.tryLastReport(otherJob, otherRun)
		return ok && report.Facets.DrainState == runner.PublicationReady
	})
	if pendingUploadsForWorkdir(m, workDir) != 1 {
		t.Fatalf("same-workdir fence count = %d; unrelated progress must not release it", pendingUploadsForWorkdir(m, workDir))
	}
	assertWorkdirFenceHeld(t, m, workDir, 300*time.Millisecond)

	// Shutdown completes while the chain sits parked holding its fence.
	closed := make(chan struct{})
	go func() {
		m.Close()
		close(closed)
	}()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("manager Close did not return while a chain is parked holding its workdir fence")
	}

	// Remove the obstruction and request a same-attempt retry via restart.
	// The fence must not drop until the original bytes are published, and it
	// must drop exactly once: the waiter below observes that single release.
	if err := os.Remove(filepath.Join(descriptorDir, "retained")); err != nil {
		t.Fatal(err)
	}
	before := len(fakes.uploadsSnapshot())
	m2 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	defer m2.Close()
	released := make(chan struct{})
	go func() {
		if err := m2.WaitForUploadsInWorkdir(workDir); err != nil {
			t.Errorf("same-workdir wait after restart refused: %v", err)
			return
		}
		close(released)
	}()
	m2.StartPostJobWork(context.Background(), attempt.pw) // known attempt: requeues the recovered chain
	select {
	case <-released:
	case <-time.After(5 * time.Second):
		t.Fatal("same-workdir fence did not drop after the retry published the original bytes")
	}
	m2.Barrier()
	if workdirFenceRegistered(m2, workDir) {
		t.Fatal("fence entry survived durable publication")
	}

	uploads := fakes.uploadsSnapshot()[before:]
	wantKey := r2keys.JobAttemptOutputsPrefix(jobID, runID) + rel
	if len(uploads) != 1 || uploads[0].dest != wantKey || uploads[0].content != "attempt bytes" {
		t.Fatalf("retry uploads = %+v; want one publish of %q with the original bytes", uploads, wantKey)
	}
	final, ok := fakes.tryLastReport(jobID, runID)
	if !ok || final.Facets.DrainState != runner.PublicationReady || final.Sequence <= parked.Sequence {
		t.Fatalf("final report = %+v (ok=%v); want ready after parked seq %d", final.Facets, ok, parked.Sequence)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("descriptor survived durable publication")
	}
	assertRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), "attempt bytes", attempt.outputMtime)
}

// writeParkedCustodyFixture lays out an attempt whose custody copy cannot be
// taken: a file where <descriptorDir>/retained belongs makes
// retainPublicationSources fail, so the chain parks still reading the
// original bytes with its workdir fence held.
func writeParkedCustodyFixture(t *testing.T, scope string, jobID, runID int64, rel string) retainedAttempt {
	t.Helper()
	attempt := newRetainedAttempt(t, jobID, runID, t.TempDir(), rel, "attempt bytes")
	descriptorDir := publicationDescriptorDir(scope)
	if err := os.MkdirAll(descriptorDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(descriptorDir, "retained"), []byte("not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}
	return attempt
}

// wb205 review: a parked chain whose custody copy failed holds its workdir
// fence with no active worker, so waiting on that workdir must return a
// bounded, operator-actionable refusal — promptly, with the fence,
// descriptor, and original bytes preserved — while an unrelated workdir whose
// ownership is known stays admitted.
func TestRetainedPublication_ParkedCustodyRefusesWorkdirButAdmitsUnrelated(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)
	fakes.failUploads.Store(true)

	const jobID, runID = int64(930011), int64(710011)
	const rel = ".agent-execution/offload/parked-refusal.json"
	const scope = "test-parked-refusal"
	attempt := writeParkedCustodyFixture(t, scope, jobID, runID, rel)

	m := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	defer m.Close()
	m.StartPostJobWork(context.Background(), attempt.pw)
	key := publicationKey(jobID, runID)
	waitForRetainedCondition(t, 5*time.Second, "the chain to park", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.parked[key] != nil
	})

	if err := m.WaitForUploadsInWorkdir(attempt.workDir); !errors.Is(err, errPublicationCustodyUnresolved) {
		t.Fatalf("WaitForUploadsInWorkdir(workDir) = %v; want the parked-custody refusal", err)
	}
	assertWorkdirFenceHeld(t, m, attempt.workDir, 200*time.Millisecond)
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); !ok {
		t.Fatal("the refusal discarded the parked descriptor")
	}
	assertRetainedFile(t, filepath.Join(attempt.workDir, filepath.FromSlash(rel)), "attempt bytes", attempt.outputMtime)

	// An unrelated workdir is admitted: its ownership is known and nothing
	// is in flight there.
	if err := m.WaitForUploadsInWorkdir(t.TempDir()); err != nil {
		t.Fatalf("unrelated workdir refused: %v", err)
	}
}

// wb205 review: a waiter already parked on the workdir when custody fails
// must be woken by the active-to-parked transition and return the refusal,
// not sleep behind a held fence that no active worker will release.
func TestRetainedPublication_WaiterWakesWithRefusalWhenCustodyFails(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)
	fakes.failUploads.Store(true)

	const jobID, runID = int64(930012), int64(710012)
	const rel = ".agent-execution/offload/wake-refusal.json"
	const scope = "test-wake-refusal"
	attempt := writeParkedCustodyFixture(t, scope, jobID, runID, rel)

	m := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	defer m.Close()
	// Keep the waiter parked from before the chain is admitted: the pending
	// count can only reach zero through the refusal path.
	m.registerUpload(attempt.workDir)
	refused := make(chan error, 1)
	go func() { refused <- m.WaitForUploadsInWorkdir(attempt.workDir) }()

	m.StartPostJobWork(context.Background(), attempt.pw)
	key := publicationKey(jobID, runID)
	waitForRetainedCondition(t, 5*time.Second, "the chain to park", func() bool {
		m.mu.Lock()
		defer m.mu.Unlock()
		return m.parked[key] != nil
	})

	select {
	case err := <-refused:
		if !errors.Is(err, errPublicationCustodyUnresolved) {
			t.Fatalf("waiter refusal = %v; want the parked-custody refusal", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("waiter slept through the active-to-parked transition instead of waking with the refusal")
	}
	assertWorkdirFenceHeld(t, m, attempt.workDir, 200*time.Millisecond)
	assertRetainedFile(t, filepath.Join(attempt.workDir, filepath.FromSlash(rel)), "attempt bytes", attempt.outputMtime)
}

// wb205 review: a zero-length (or otherwise unreadable) descriptor without a
// workdir hint fences every workdir. Waiting must return a prompt,
// operator-actionable refusal — including before the empty-workdir early
// success — while the evidence stays in place for an operator. No directory
// is guessed from job or run identifiers, and nothing is deleted or
// quarantined.
func TestRetainedPublication_UnreadableDescriptorRefusesAdmissionAndPreservesEvidence(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	const scope = "test-unreadable-descriptor"
	descriptorDir := publicationDescriptorDir(scope)
	if err := os.MkdirAll(descriptorDir, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(descriptorDir, "4242-7.json")
	if err := os.WriteFile(path, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	m := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	defer m.Close()

	m.mu.Lock()
	fences := m.unknownOwnershipFences
	queued, active, parked := len(m.queue), len(m.active), len(m.parked)
	m.mu.Unlock()
	if fences != 1 {
		t.Fatalf("unknown ownership fences = %d; the unreadable descriptor must fence every workdir", fences)
	}
	if queued != 0 || active != 0 || parked != 0 {
		t.Fatalf("recovery scheduled work from an unreadable descriptor: queued=%d active=%d parked=%d", queued, active, parked)
	}

	// The refusal is prompt, and precedes the empty-workdir early success.
	for _, dir := range []string{t.TempDir(), ""} {
		err := m.WaitForUploadsInWorkdir(dir)
		if !errors.Is(err, errPublicationOwnershipUnknown) {
			t.Fatalf("WaitForUploadsInWorkdir(%q) = %v; want the unknown-ownership refusal", dir, err)
		}
	}

	if _, err := os.Stat(path); err != nil {
		t.Fatalf("unreadable descriptor was removed or quarantined: %v", err)
	}
	m.mu.Lock()
	fences = m.unknownOwnershipFences
	m.mu.Unlock()
	if fences != 1 {
		t.Fatalf("unknown ownership fences = %d after waiting; the fence must stay held", fences)
	}
}

// wb205 review: a truncated descriptor whose work_dir survives the damage
// fences that directory durably. Barrier drains diagnostic errors but not
// the refusal: waiting returns promptly with the descriptor bytes preserved
// and an unrelated workdir admitted, while a hint-less (zero-length)
// descriptor keeps refusing every workdir — including the empty-workdir
// wait — after the same drain.
func TestRetainedPublication_TruncatedDescriptorRefusesNamedWorkdirAfterBarrierDrain(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	const scope = "test-truncated-descriptor"
	descriptorDir := publicationDescriptorDir(scope)
	if err := os.MkdirAll(descriptorDir, 0o755); err != nil {
		t.Fatal(err)
	}
	fencedDir := t.TempDir()
	path := filepath.Join(descriptorDir, "4243-9.json")
	// Truncated mid-write: undecodable as a descriptor, but the work_dir
	// field is intact.
	content := fmt.Sprintf(`{"version":3,"job_id":4243,"run_id":9,"work_dir":%q`, fencedDir)
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}

	m := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m.Barrier() // drains diagnostic errors; the refusal must outlive the drain
	defer m.Close()

	if err := m.WaitForUploadsInWorkdir(fencedDir); !errors.Is(err, errPublicationOwnershipUnknown) {
		t.Fatalf("WaitForUploadsInWorkdir(%q) = %v; want the unreadable-record refusal for the named workdir", fencedDir, err)
	}
	data, err := os.ReadFile(path)
	if err != nil || string(data) != content {
		t.Fatalf("truncated descriptor was altered: data=%q err=%v", data, err)
	}
	if err := m.WaitForUploadsInWorkdir(t.TempDir()); err != nil {
		t.Fatalf("unrelated workdir refused: %v", err)
	}

	// The hint-less case keeps fencing every workdir after the same drain.
	if err := os.WriteFile(filepath.Join(descriptorDir, "4244-9.json"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	m2 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	defer m2.Close()
	m2.Barrier()
	for _, dir := range []string{t.TempDir(), ""} {
		if err := m2.WaitForUploadsInWorkdir(dir); !errors.Is(err, errPublicationOwnershipUnknown) {
			t.Fatalf("WaitForUploadsInWorkdir(%q) after Barrier = %v; want the global unknown-ownership refusal", dir, err)
		}
	}
}

// wb205: custody is immutable bytes for every supported declared source.
// Absolute declarations outside the working directory, absolute declarations
// inside it, and relative declarations under a custom artifact root must all
// be retained, so a replay publishes the original bytes under the original
// per-attempt key even after the original location is changed or deleted.
func TestRetainedPublication_ExternalDeclaredSourcesReplayOriginalBytesUnderOriginalKeys(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)
	fakes.failUploads.Store(true)

	const jobID, runID = int64(910971), int64(46351)
	const scope = "test-retained-external"
	const (
		externalOriginal = "external original bytes"
		insideOriginal   = "inside original bytes"
		customOriginal   = "custom-root original bytes"
	)
	workDir := t.TempDir()
	externalDir := t.TempDir()
	customRoot := t.TempDir()
	externalPath := filepath.Join(externalDir, "external-result.json")
	insidePath := filepath.Join(workDir, "inside-abs.json")
	customRel := "reports/summary.json"
	customPath := filepath.Join(customRoot, filepath.FromSlash(customRel))
	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	start := end.Add(-time.Hour)
	outputMtime := end.Add(-time.Minute)
	writeRetainedFile(t, externalPath, externalOriginal, outputMtime)
	writeRetainedFile(t, insidePath, insideOriginal, outputMtime)
	writeRetainedFile(t, customPath, customOriginal, outputMtime)
	if err := artifacts.WriteManifestFile(runner.ExpandTilde(artifacts.RemoteManifestPath(jobID)), artifacts.Manifest{
		JobID:        jobID,
		ArtifactRoot: customRoot,
		Artifacts: []artifacts.ArtifactSpec{
			{Name: "external", Path: externalPath},
			{Name: "inside", Path: insidePath},
			{Name: "summary", Path: customRel},
		},
	}); err != nil {
		t.Fatal(err)
	}
	logSnapshot := t.TempDir()
	writeRetainedCompletion(t, logSnapshot, jobID, runID, workDir, start, end, nil)

	filesPrefix := r2keys.JobAttemptArtifactFilesPrefix(jobID, runID)
	wantKeys := map[string]string{
		externalOriginal: filesPrefix + artifacts.LocalRelativePath(externalPath),
		insideOriginal:   filesPrefix + artifacts.LocalRelativePath(insidePath),
		customOriginal:   filesPrefix + artifacts.LocalRelativePath(customRel),
	}

	m1 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m1.StartPostJobWork(context.Background(), postJobWork{
		r2Bucket: "bucket", jobID: jobID, runID: runID, workDir: workDir, logSnapshot: logSnapshot,
		outputWindowStartUnix: start.Unix(), outputWindowEndUnix: end.Unix(),
	})
	m1.Barrier()
	m1.Close()

	// Positive control: the failed first pass must actually have read the
	// original bytes from their original locations under the original keys.
	firstPass := fakes.uploadsSnapshot()
	if len(firstPass) != 3 {
		t.Fatalf("first pass uploads = %+v; want each declared source attempted once", firstPass)
	}
	firstPassKeys := map[string]string{}
	for _, up := range firstPass {
		firstPassKeys[up.content] = up.dest
	}
	for content, wantKey := range wantKeys {
		if firstPassKeys[content] != wantKey {
			t.Fatalf("first pass uploaded %q to %q; want the original key %q", content, firstPassKeys[content], wantKey)
		}
	}

	d := readRetainedDescriptor(t, scope, jobID, runID)
	if d.CustodyDir == "" || d.SourceDir == "" {
		t.Fatalf("parked descriptor = custody %q source %q; the failed pass must retain attempt-owned custody of every declared source",
			d.CustodyDir, d.SourceDir)
	}

	// The original locations change and disappear after custody is taken.
	writeRetainedFile(t, externalPath, "external successor bytes", outputMtime)
	writeRetainedFile(t, insidePath, "inside successor bytes", outputMtime)
	if err := os.Remove(customPath); err != nil {
		t.Fatal(err)
	}

	fakes.failUploads.Store(false)
	m2 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m2.Barrier()
	m2.Close()

	retries := fakes.uploadsSnapshot()[len(firstPass):]
	if len(retries) != 3 {
		t.Fatalf("restart uploads = %+v; want one replay per declared source", retries)
	}
	replayed := map[string]string{}
	for _, up := range retries {
		wantKey, original := wantKeys[up.content]
		if !original {
			t.Fatalf("restart uploaded %q to %q; replay must publish the retained originals, not whatever now sits at the original paths", up.content, up.dest)
		}
		if up.dest != wantKey {
			t.Fatalf("restart uploaded %q to %q; want the original key %q", up.content, up.dest, wantKey)
		}
		replayed[up.content] = up.dest
	}
	for content := range wantKeys {
		if _, ok := replayed[content]; !ok {
			t.Fatalf("restart never replayed %q; uploads = %+v", content, retries)
		}
	}
	final := fakes.lastReport(t, jobID, runID)
	if final.Facets.DrainState != runner.PublicationReady || final.Facets.RequiredArtifactsState != runner.PublicationReady {
		t.Fatalf("final facets = %+v; want ready after replaying the retained bytes", final.Facets)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("descriptor survived durable publication")
	}
	if _, err := os.Stat(d.CustodyDir); !os.IsNotExist(err) {
		t.Fatalf("custody survived durable publication (stat err=%v)", err)
	}
}

const preHandoverRel = ".agent-execution/offload/prehandover.json"

type preHandoverFixture struct {
	custody     string
	payloadPath string
}

// writePreHandoverFixture lays out the crash window between a complete
// retained root and the descriptor update that would name it: the descriptor
// on disk still names the original working directory (no custody fields),
// while <descriptorDir>/retained/<job>-<run>/ already holds a complete
// custody tree. A non-nil marker replaces the custody record's bytes.
func writePreHandoverFixture(t *testing.T, scope string, jobID, runID int64,
	rel, retainedContent, workdirContent string,
	mutateRecord func(*publicationCustodyRecord), marker []byte,
) (preHandoverFixture, string) {
	t.Helper()
	workDir := t.TempDir()
	logSnapshot := t.TempDir()
	end := time.Now().Add(-10 * time.Minute).Truncate(time.Second)
	start := end.Add(-time.Hour)
	mtime := end.Add(-time.Minute)
	writeRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), workdirContent, mtime)

	custody := filepath.Join(publicationDescriptorDir(scope), "retained", fmt.Sprintf("%d-%d", jobID, runID))
	tree := filepath.Join(custody, "root", strings.TrimPrefix(workDir, string(filepath.Separator)), filepath.FromSlash(rel))
	writeRetainedFile(t, tree, retainedContent, mtime)
	manifest := artifacts.Manifest{JobID: jobID, Artifacts: []artifacts.ArtifactSpec{{Name: "result", Path: rel}}}
	if err := artifacts.WriteManifestFile(filepath.Join(custody, "manifest.json"), manifest); err != nil {
		t.Fatal(err)
	}
	if err := artifacts.WriteManifestFile(runner.ExpandTilde(artifacts.RemoteManifestPath(jobID)), manifest); err != nil {
		t.Fatal(err)
	}
	outputFiles := []runner.OutputFile{{RelPath: rel, SizeBytes: int64(len(retainedContent))}}
	writeRetainedCompletion(t, logSnapshot, jobID, runID, workDir, start, end, outputFiles)
	if err := os.MkdirAll(filepath.Join(custody, "logs"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeRetainedCompletion(t, filepath.Join(custody, "logs"), jobID, runID, workDir, start, end, outputFiles)
	if marker == nil {
		record := publicationCustodyRecord{
			Version: publicationCustodyVersion, JobID: jobID, RunID: runID,
			WorkDir: workDir, Payload: true, Sources: []string{filepath.Join(workDir, filepath.FromSlash(rel))},
			Manifest: true, Logs: true, OriginalLogSnapshot: logSnapshot, CreatedUnix: time.Now().Unix(),
		}
		if mutateRecord != nil {
			mutateRecord(&record)
		}
		data, err := json.Marshal(record)
		if err != nil {
			t.Fatal(err)
		}
		marker = data
	}
	if err := os.WriteFile(filepath.Join(custody, "custody.json"), marker, 0o600); err != nil {
		t.Fatal(err)
	}

	descriptorDir := publicationDescriptorDir(scope)
	if err := os.MkdirAll(descriptorDir, 0o755); err != nil {
		t.Fatal(err)
	}
	descriptor, err := json.Marshal(publicationDescriptor{
		Version:               publicationDescriptorVersion,
		Stage:                 publicationRequiredArtifacts,
		R2Bucket:              "bucket",
		JobID:                 jobID,
		RunID:                 runID,
		WorkDir:               workDir,
		LogSnapshot:           logSnapshot,
		OutputWindowStartUnix: start.Unix(),
		OutputWindowEndUnix:   end.Unix(),
		OutputFiles:           outputFiles,
		EnqueuedAtUnix:        time.Now().Unix(),
		ResultsUpload:         runner.UploadSummary{Status: runner.UploadStatusOK},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(descriptorDir, fmt.Sprintf("%d-%d.json", jobID, runID)), descriptor, 0o600); err != nil {
		t.Fatal(err)
	}
	return preHandoverFixture{custody: custody, payloadPath: tree},
		r2keys.JobAttemptOutputsPrefix(jobID, runID) + rel
}

// wb205: adoption of crash-time custody is gated on the custody record
// actually naming this attempt. In the interval before a descriptor names
// custody, a complete retained tree with an unreadable, foreign-identity, or
// unknown-version record is unknown ownership: recovery must keep the
// descriptor and the retained bytes, report unknown or an error, and publish
// nothing from the original working directory, whose bytes a successor may
// already have replaced. A complete tree whose record does name this attempt
// is adopted and replayed instead of the successor bytes.
func TestRetainedPublication_PreHandoverCustodyMarkerOwnership(t *testing.T) {
	const jobID, runID = int64(910981), int64(46361)
	const scope = "test-retained-prehandover"
	const rel = preHandoverRel

	rows := []struct {
		name          string
		retainedBytes string
		workdirBytes  string
		mutateRecord  func(*publicationCustodyRecord)
		marker        []byte
		wantAdoption  bool
		wantReplay    string
	}{
		{
			name:          "complete custody with an authentic record is adopted and replayed",
			retainedBytes: "attempt bytes",
			workdirBytes:  "successor bytes",
			wantAdoption:  true,
			wantReplay:    "attempt bytes",
		},
		{
			name:          "unreadable record is unknown ownership and publishes nothing",
			retainedBytes: "attempt bytes",
			workdirBytes:  "successor bytes",
			marker:        []byte("{truncated"),
		},
		{
			name:          "record naming another attempt is unknown ownership and publishes nothing",
			retainedBytes: "foreign attempt bytes",
			workdirBytes:  "successor bytes",
			mutateRecord:  func(rec *publicationCustodyRecord) { rec.RunID = runID + 1 },
		},
		{
			name:          "unknown record version is untrusted and publishes nothing",
			retainedBytes: "untrusted layout bytes",
			workdirBytes:  "attempt bytes",
			mutateRecord:  func(rec *publicationCustodyRecord) { rec.Version = publicationCustodyVersion + 1 },
		},
	}

	for _, row := range rows {
		row := row
		t.Run(row.name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			fakes := installRetainedPublicationFakes(t)
			fix, wantKey := writePreHandoverFixture(t, scope, jobID, runID,
				rel, row.retainedBytes, row.workdirBytes, row.mutateRecord, row.marker)

			before := len(fakes.uploadsSnapshot())
			m := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
			defer m.Close()
			if row.wantAdoption {
				waitForRetainedCondition(t, 5*time.Second, "the adopted chain to replay the retained payload", func() bool {
					return len(fakes.uploadsSnapshot()) > before
				})
			} else {
				waitForRetainedCondition(t, 5*time.Second, "recovery to report the unadoptable custody", func() bool {
					if _, ok := fakes.tryLastReport(jobID, runID); ok {
						return true
					}
					return managerRecordedErrorFor(m, jobID)
				})
			}
			// Barrier logs and clears errors; retain the recovery observation.
			recordedError := managerRecordedErrorFor(m, jobID)
			m.Barrier()

			uploads := fakes.uploadsSnapshot()[before:]
			if row.wantAdoption {
				if len(uploads) != 1 || uploads[0].dest != wantKey || uploads[0].content != row.wantReplay {
					t.Fatalf("recovery uploads = %+v; want one replay of %q under %q instead of the successor bytes at the original workdir",
						uploads, row.wantReplay, wantKey)
				}
				final := fakes.lastReport(t, jobID, runID)
				if final.Facets.DrainState != runner.PublicationReady ||
					final.Facets.RequiredArtifactsState != runner.PublicationReady {
					t.Fatalf("final facets = %+v; want ready after adopting complete custody", final.Facets)
				}
				if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
					t.Fatal("descriptor survived durable publication")
				}
				if _, err := os.Stat(fix.custody); !os.IsNotExist(err) {
					t.Fatalf("custody survived durable publication (stat err=%v)", err)
				}
				return
			}

			// Unknown ownership: no successor or foreign bytes may be
			// published, and the descriptor and retained bytes stay.
			if len(uploads) != 0 {
				t.Fatalf("recovery uploaded %+v; an unadoptable retained tree must not publish the original workdir's or another attempt's bytes", uploads)
			}
			if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); !ok {
				t.Fatal("recovery discarded the pre-handover descriptor instead of retaining it")
			}
			assertRetainedFile(t, fix.payloadPath, row.retainedBytes, time.Time{})
			report, gotReport := fakes.tryLastReport(jobID, runID)
			reportedUnknownOrError := gotReport && (report.Facets.RequiredArtifactsState == runner.PublicationUnknown ||
				report.Facets.RequiredArtifactsState == runner.PublicationFailed ||
				report.Facets.DrainState == runner.PublicationFailed)
			if !reportedUnknownOrError && !recordedError {
				t.Fatalf("recovery neither reported unknown/error (report=%+v, got=%v) nor recorded the unadoptable custody; the attempt must not be left claiming a retryable publication",
					report.Facets, gotReport)
			}
		})
	}
}

// wb205: after a failed publication pass the durable descriptor owns the
// attempt's logs and completion. Clearing the former temporary snapshot and
// replacing the shared runner logs with a successor's files must not change
// what a retry republishes: the original attempt's logs, completion, and
// output are used, and no stage of the attempt retransfers or re-snapshots.
func TestRetainedPublication_DescriptorLogSnapshotSurvivesTempCleanup(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)
	fakes.failUploads.Store(true)

	const jobID, runID = int64(910985), int64(46365)
	const rel = ".agent-execution/offload/log-ownership.json"
	const scope = "test-retained-logs"
	workDir := t.TempDir()
	attempt := newRetainedAttempt(t, jobID, runID, workDir, rel, "attempt bytes")
	logDir := t.TempDir()
	logName := fmt.Sprintf("%d.log", jobID)
	writeRetainedFile(t, filepath.Join(logDir, logName), "attempt log\n", time.Now())
	writeRetainedCompletion(t, logDir, jobID, runID, workDir, attempt.start, attempt.end, attempt.pw.outputFiles)

	im := &inventoryPostJobManager{r2Bucket: "bucket", bgm: newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)}
	defer im.bgm.Close()
	capture := runner.PostJobCapture{
		JobID: jobID, RunID: runID, WorkDir: workDir, LogDir: logDir,
		StartTime: attempt.start.Unix(), EndTime: attempt.end.Unix(), OutputFiles: attempt.pw.outputFiles,
	}
	im.StartPostJob(context.Background(), capture)
	im.WaitForAll()
	waitForWorkdirRelease(t, im.bgm, workDir)

	d := readRetainedDescriptor(t, scope, jobID, runID)
	owned := d.LogSnapshot
	if owned == "" {
		t.Fatal("parked descriptor does not name a log snapshot")
	}
	// The former temporary snapshot is cleared, and the runner's shared log
	// directory moves on to a successor attempt for the same job ID.
	tempSnapshot := filepath.Join(os.TempDir(), fmt.Sprintf("weft-logs-job-%d-%d", jobID, runID))
	if err := os.RemoveAll(tempSnapshot); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = os.RemoveAll(tempSnapshot)
		_ = os.RemoveAll(owned)
	})
	writeRetainedFile(t, filepath.Join(logDir, logName), "successor log\n", time.Now())
	writeRetainedCompletion(t, logDir, jobID, runID, workDir, attempt.start, attempt.end.Add(time.Hour), nil)

	rec, err := runner.ReadCompletionRecord(runner.NewJobPaths(owned, jobID))
	if err != nil || rec.RunID != runID || rec.EndTime != attempt.end.Unix() {
		t.Fatalf("descriptor log snapshot %q does not carry this attempt's completion (run %d end %d, err=%v); log ownership must not depend on the temporary snapshot",
			owned, rec.RunID, rec.EndTime, err)
	}

	completionKey := r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.completion.json", jobID)
	maintenanceKey := r2keys.JobAttemptMaintenance(jobID, runID)
	beforeUploads := len(fakes.uploadsSnapshot())
	beforeCompletions := len(fakes.putsFor(completionKey))
	beforeMaintenance := len(fakes.putsFor(maintenanceKey))

	fakes.failUploads.Store(false)
	m2 := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	m2.Barrier()
	m2.Close()

	uploads := fakes.uploadsSnapshot()[beforeUploads:]
	wantKey := r2keys.JobAttemptOutputsPrefix(jobID, runID) + rel
	if len(uploads) != 1 || uploads[0].dest != wantKey || uploads[0].content != "attempt bytes" {
		t.Fatalf("restart uploads = %+v; want one replay of %q with the attempt's bytes", uploads, wantKey)
	}
	completions := fakes.putsFor(completionKey)[beforeCompletions:]
	if len(completions) == 0 {
		t.Fatal("restart never republished the attempt's completion record from the descriptor's log snapshot")
	}
	var republished runner.CompletionRecord
	if err := json.Unmarshal([]byte(completions[len(completions)-1]), &republished); err != nil {
		t.Fatal(err)
	}
	if republished.EndTime != attempt.end.Unix() || republished.ExitCode != 0 || republished.RunID != runID ||
		len(republished.OutputFiles) != 1 || republished.OutputFiles[0].RelPath != rel {
		t.Fatalf("republished completion = %+v; the original attempt's logs and completion must be used, not the successor's", republished)
	}
	maintenance := fakes.putsFor(maintenanceKey)[beforeMaintenance:]
	if len(maintenance) == 0 {
		t.Fatal("restart never wrote the maintenance report")
	}
	var report maintenanceReport
	if err := json.Unmarshal([]byte(maintenance[len(maintenance)-1]), &report); err != nil {
		t.Fatal(err)
	}
	if report.LogSnapshotBytes <= 0 {
		t.Fatalf("maintenance log_snapshot_bytes = %d; the descriptor's log snapshot must survive temp cleanup", report.LogSnapshotBytes)
	}
	if fakes.results() != 1 {
		t.Fatalf("diagnostic results uploaded %d times; a committed stage must not be retransferred and the command must not run again", fakes.results())
	}
	final := fakes.lastReport(t, jobID, runID)
	if final.Facets.DrainState != runner.PublicationReady || final.Facets.RequiredArtifactsState != runner.PublicationReady {
		t.Fatalf("final facets = %+v; want ready", final.Facets)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("descriptor survived durable publication")
	}
	if _, err := os.Stat(d.CustodyDir); !os.IsNotExist(err) {
		t.Fatalf("custody survived durable publication (stat err=%v)", err)
	}
}

func TestPruneStaleLogSnapshotsKeepsDescriptorOwnedSnapshots(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	descriptorDir := publicationDescriptorDir("test-prune")
	if err := os.MkdirAll(descriptorDir, 0o755); err != nil {
		t.Fatal(err)
	}
	owned := filepath.Join(os.TempDir(), "weft-logs-job-990001-71")
	stale := filepath.Join(os.TempDir(), "weft-logs-job-990002-72")
	unreadableOwned := filepath.Join(os.TempDir(), "weft-logs-job-990003-73")
	old := time.Now().Add(-staleLogSnapshotAge - time.Hour)
	for _, dir := range []string{owned, stale, unreadableOwned} {
		dir := dir
		t.Cleanup(func() { _ = os.RemoveAll(dir) })
		writeRetainedFile(t, filepath.Join(dir, "job.log"), "log", old)
		if err := os.Chtimes(dir, old, old); err != nil {
			t.Fatal(err)
		}
	}
	data, err := json.Marshal(publicationDescriptor{
		Version: publicationDescriptorVersion, JobID: 990001, RunID: 71, LogSnapshot: owned,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(descriptorDir, "990001-71.json"), data, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(descriptorDir, "990003-73.json"), []byte("{truncated"), 0o600); err != nil {
		t.Fatal(err)
	}

	if _, _, err := pruneStaleLogSnapshots("", time.Now()); err != nil {
		t.Fatalf("pruneStaleLogSnapshots: %v", err)
	}
	for _, dir := range []string{owned, unreadableOwned} {
		if _, err := os.Stat(dir); err != nil {
			t.Fatalf("descriptor-owned snapshot %s pruned: %v", dir, err)
		}
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("unowned stale snapshot survived (stat err=%v)", err)
	}
}

// Startup publication recovery is bounded by the runner's recovery budget, so
// a saturated publication queue must refuse its admission instead of holding
// the runner hostage. This drives the real admission boundary: a full
// bgWorkManager, the concrete inventory recovery path under a bounded
// context, ordinary backpressure that keeps blocking, and a later recovery of
// the same retained attempt once capacity frees.
func TestInventoryStartupRecoveryReturnsWhenAdmissionCapacitySaturated(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	fakes := installRetainedPublicationFakes(t)

	// Replace only the recovery probes: no ready drain report fences the
	// retry, and the completion-marker put succeeds immediately. Admission
	// capacity — not transport — is the edge under test.
	prevGet, prevPut := inventoryPublicationGet, inventoryPublicationPut
	t.Cleanup(func() { inventoryPublicationGet, inventoryPublicationPut = prevGet, prevPut })
	inventoryPublicationGet = func(context.Context, string, string) (string, error) { return "", nil }
	inventoryPublicationPut = func(context.Context, string, string, string) error { return nil }

	const scope = "test-startup-admission"
	const jobID, runID = int64(940011), int64(720011)
	const rel = ".agent-execution/offload/startup-recovery.json"

	// The manager's real admission boundary: one worker and a queue capacity
	// of one, so one active chain saturates admission.
	m := newBGWorkManagerForScope(nil, true, 1, 1, nil, scope, true)
	defer m.Close()
	started, release := make(chan struct{}), make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	var once sync.Once
	m.stageRunner = func(*queuedPostJobWork) bool {
		once.Do(func() { close(started) })
		<-release
		return true
	}
	backlog := newRetainedAttempt(t, 940010, 720010, t.TempDir(), rel, "backlog bytes")
	m.StartPostJobWork(context.Background(), backlog.pw)
	<-started

	workDir := t.TempDir()
	attempt := newRetainedAttempt(t, jobID, runID, workDir, rel, "attempt bytes")
	logDir := t.TempDir()
	logName := fmt.Sprintf("%d.log", jobID)
	writeRetainedFile(t, filepath.Join(logDir, logName), "attempt log\n", time.Now())
	writeRetainedCompletion(t, logDir, jobID, runID, workDir, attempt.start, attempt.end, attempt.pw.outputFiles)
	im := &inventoryPostJobManager{r2Bucket: "bucket", bgm: m}
	capture := runner.PostJobCapture{
		JobID: jobID, RunID: runID, WorkDir: workDir, LogDir: logDir,
		ExitCode: 0, StartTime: attempt.start.Unix(), EndTime: attempt.end.Unix(),
		OutputFiles: attempt.pw.outputFiles,
	}

	// Startup recovery runs under a bounded budget while admission is
	// saturated: it must return, refusing admission, with the attempt's
	// evidence intact for a later recovery.
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		recoverInventoryPublication(ctx, "bucket", im, capture)
	}()
	select {
	case <-returned:
	case <-time.After(10 * time.Second):
		close(release)
		t.Fatal("startup publication recovery did not return while admission capacity was saturated")
	}
	cancel()

	// The refused attempt is untracked and unowned, and the newly created,
	// unaccepted log snapshot copy was removed under the existing custody
	// rules.
	key := publicationKey(jobID, runID)
	m.mu.Lock()
	tracked := m.known[key] != nil || m.parked[key] != nil
	queued, active, parked := len(m.queue), len(m.active), len(m.parked)
	m.mu.Unlock()
	if tracked {
		t.Fatal("timed-out startup admission registered a chain for the attempt")
	}
	if queued != 0 || active != 1 || parked != 0 {
		t.Fatalf("manager slots after refusal: queued=%d active=%d parked=%d; the saturating backlog chain must stay intact", queued, active, parked)
	}
	if _, err := os.Stat(filepath.Join(os.TempDir(), fmt.Sprintf("weft-logs-job-%d-%d", jobID, runID))); !os.IsNotExist(err) {
		t.Fatalf("unaccepted log snapshot copy survived a refused admission (stat err=%v)", err)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("timed-out startup admission persisted a descriptor")
	}
	if _, err := os.Stat(m.custodyPathFor(jobID, runID)); !os.IsNotExist(err) {
		t.Fatalf("timed-out startup admission retained custody (stat err=%v)", err)
	}
	if len(fakes.uploadsSnapshot()) != 0 {
		t.Fatalf("uploads = %+v; a refused admission must not transfer bytes", fakes.uploadsSnapshot())
	}
	assertRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), "attempt bytes", attempt.outputMtime)
	if rec, err := runner.ReadCompletionRecord(runner.NewJobPaths(logDir, jobID)); err != nil || rec.RunID != runID {
		t.Fatalf("retained completion disturbed by the refused admission: run %d, err=%v", rec.RunID, err)
	}

	// Ordinary admission keeps its blocking backpressure while capacity is
	// saturated: the bounded refusal must not have relaxed it.
	ordinary := newRetainedAttempt(t, 940012, 720012, t.TempDir(), rel, "ordinary bytes")
	ordinaryAdmitted := make(chan struct{})
	go func() {
		m.StartPostJobWork(context.Background(), ordinary.pw)
		close(ordinaryAdmitted)
	}()
	select {
	case <-ordinaryAdmitted:
		t.Fatal("ordinary admission bypassed saturated capacity after a bounded refusal")
	case <-time.After(150 * time.Millisecond):
	}

	// Free the backlog: the saturated chain completes and ordinary queue work
	// makes progress after the startup recovery budget was exhausted.
	close(release)
	select {
	case <-ordinaryAdmitted:
	case <-time.After(5 * time.Second):
		t.Fatal("ordinary admission did not proceed after capacity freed")
	}
	m.Barrier()

	// The retained attempt stays recoverable: a later recovery publishes it
	// exactly once through the real publication stages.
	m.stageRunner = nil
	recoverInventoryPublication(context.Background(), "bucket", im, capture)
	m.Barrier()
	waitForWorkdirRelease(t, m, workDir)
	uploads := fakes.uploadsSnapshot()
	if len(uploads) != 1 || uploads[0].content != "attempt bytes" {
		t.Fatalf("later recovery uploads = %+v; want exactly one publish of the retained attempt's bytes", uploads)
	}
	report := fakes.lastReport(t, jobID, runID)
	if report.Facets.DrainState != runner.PublicationReady {
		t.Fatalf("later recovery facets = %+v; want ready", report.Facets)
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("descriptor survived durable publication")
	}
}

func TestCanceledPublicationAdmissionPreservesUnownedAttempt(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fakes := installRetainedPublicationFakes(t)
	const scope = "test-canceled-admission"
	const jobID, runID = int64(940021), int64(720021)
	attempt := newRetainedAttempt(t, jobID, runID, t.TempDir(), ".agent-execution/offload/canceled.json", "retained bytes")
	m := newBGWorkManagerForScope(nil, true, 1, 1, nil, scope, true)
	defer m.Close()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if m.StartPostJobWork(ctx, attempt.pw) {
		t.Fatal("canceled caller admitted a publication chain into available capacity")
	}
	if m.tracksPublication(jobID, runID) {
		t.Fatal("canceled admission took ownership of the retained attempt")
	}
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); ok {
		t.Fatal("canceled admission persisted a publication descriptor")
	}
	if len(fakes.uploadsSnapshot()) != 0 {
		t.Fatal("canceled admission published retained bytes")
	}
	assertRetainedFile(t, filepath.Join(attempt.workDir, filepath.FromSlash(attempt.pw.outputFiles[0].RelPath)), "retained bytes", attempt.outputMtime)
}
