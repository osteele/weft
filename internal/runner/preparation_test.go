package runner

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
)

// runAdmissionPasses runs n admission passes on the test goroutine, which
// owns the scheduler state when no main loop is running. Each pass first
// joins every preparation worker through its completion channel, so it
// integrates all finished work deterministically without sleeping.
func runAdmissionPasses(t *testing.T, r *Runner, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		joinPreparationWorkers(t, r)
		r.collectPreparations()
		r.tryStartNextJob()
	}
}

// joinPreparationWorkers waits, bounded, for every current preparation
// worker to return.
func joinPreparationWorkers(t *testing.T, r *Runner) {
	t.Helper()
	timeout := time.After(10 * time.Second)
	for _, p := range r.preparations {
		select {
		case <-p.done:
		case <-timeout:
			t.Fatalf("preparation worker for job %d did not finish", p.jobID)
		}
	}
}

// tickAndJoin runs n full scheduler ticks (commands, collection, supervision,
// admission), each after joining the current preparation workers.
func tickAndJoin(t *testing.T, r *Runner, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		joinPreparationWorkers(t, r)
		if err := r.tick(); err != nil {
			t.Fatal(err)
		}
	}
}

// waitUntil polls a state condition with a bound; it never orders events.
func waitUntil(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// releaser closes ch once, from the test or at cleanup, so a failing test
// never leaves a hook that ignores cancellation blocked forever. Call it
// after cleanupRunnerProcesses so the release runs first.
func releaser(t *testing.T, ch chan struct{}) func() {
	var once sync.Once
	release := func() { once.Do(func() { close(ch) }) }
	t.Cleanup(release)
	return release
}

func awaitSignal(t *testing.T, what string, ch <-chan struct{}) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(15 * time.Second):
		t.Fatalf("timed out waiting for %s", what)
	}
}

// startTestLoop runs the real main loop at a short cadence. The returned
// stop function closes the loop as a signal would and returns its result;
// it is idempotent and also runs at cleanup. Register cleanupRunnerProcesses
// first so the loop stops before processes are reaped.
func startTestLoop(t *testing.T, r *Runner) (stop func() error) {
	t.Helper()
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	r.tickInterval = 10 * time.Millisecond
	loopErr := make(chan error, 1)
	go func() { loopErr <- r.mainLoop() }()
	var once sync.Once
	var result error
	stop = func() error {
		once.Do(func() {
			r.closeStop()
			select {
			case result = <-loopErr:
			case <-time.After(30 * time.Second):
				result = errors.New("main loop did not stop")
			}
		})
		return result
	}
	t.Cleanup(func() {
		if err := stop(); err != nil {
			t.Errorf("main loop: %v", err)
		}
	})
	return stop
}

// attemptRecorder records start hooks and real completion receipts per
// exact job/run.
type attemptRecorder struct {
	mu       sync.Mutex
	starts   map[[2]int64]int
	finishes map[[2]int64][]int
	notify   chan struct{}
}

func recordAttempts(r *Runner) *attemptRecorder {
	rec := &attemptRecorder{
		starts:   make(map[[2]int64]int),
		finishes: make(map[[2]int64][]int),
		notify:   make(chan struct{}, 1),
	}
	r.OnJobStart = func(jobID, runID int64, _ string) func() {
		rec.mu.Lock()
		rec.starts[[2]int64{jobID, runID}]++
		rec.mu.Unlock()
		return nil
	}
	r.OnJobFinish = func(jobID, runID int64, _ string, exitCode int) {
		rec.mu.Lock()
		key := [2]int64{jobID, runID}
		rec.finishes[key] = append(rec.finishes[key], exitCode)
		rec.mu.Unlock()
		select {
		case rec.notify <- struct{}{}:
		default:
		}
	}
	return rec
}

func (a *attemptRecorder) startCount(jobID, runID int64) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.starts[[2]int64{jobID, runID}]
}

func (a *attemptRecorder) jobStarts(jobID int64) int {
	a.mu.Lock()
	defer a.mu.Unlock()
	total := 0
	for key, n := range a.starts {
		if key[0] == jobID {
			total += n
		}
	}
	return total
}

func (a *attemptRecorder) finished(jobID, runID int64) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return len(a.finishes[[2]int64{jobID, runID}]) > 0
}

// awaitFinish waits for the exact attempt's completion receipt (OnJobFinish
// runs after its completion record is written) and requires exit 0.
func (a *attemptRecorder) awaitFinish(t *testing.T, logDir string, jobID, runID int64) {
	t.Helper()
	timeout := time.After(15 * time.Second)
	for {
		a.mu.Lock()
		codes := slices.Clone(a.finishes[[2]int64{jobID, runID}])
		a.mu.Unlock()
		if len(codes) > 0 {
			if len(codes) != 1 || codes[0] != 0 {
				t.Fatalf("job %d run %d completion receipts = %v, want one exit 0", jobID, runID, codes)
			}
			completion, err := ReadCompletionRecord(NewJobPaths(logDir, jobID))
			if err != nil || completion.RunID != runID || completion.ExitCode != 0 {
				t.Fatalf("job %d completion record = %+v, %v; want run %d exit 0", jobID, completion, err, runID)
			}
			return
		}
		select {
		case <-a.notify:
		case <-timeout:
			t.Fatalf("job %d run %d never reported completion", jobID, runID)
		}
	}
}

func newPreparationTestRunner(t *testing.T) (*Runner, *attemptRecorder) {
	t.Helper()
	r, _ := initTestRunner(t)
	r.cpuConfig.HostLoadCeiling = 0
	r.gpuInv = &GPUInventory{}
	cleanupRunnerProcesses(t, r)
	return r, recordAttempts(r)
}

func cpuPercent(n int) *int { return &n }

// The wb329 loop regression: one accepted job's source staging is held on a
// context-aware barrier while the real main loop keeps consuming commands,
// publishing a fresh cursor and the visible preparation, and running an
// unrelated short job to completion. Released, the held job starts exactly
// once for its accepted run.
func TestQueueLoopStaysResponsiveWhileInputsStage(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.PostJobManager = &recoveredCaptureManager{captures: make(chan PostJobCapture, 3)}
	const stagedID, shortID, laterID = int64(9101), int64(9102), int64(9103)
	stagingEntered, releaseStaging := make(chan struct{}), make(chan struct{})
	var stagingCalls atomic.Int32
	r.EnsureSourceFromR2 = func(ctx context.Context, jobID int64, _ string, dir string) error {
		if jobID != stagedID {
			return fmt.Errorf("unexpected source staging for job %d", jobID)
		}
		if stagingCalls.Add(1) == 1 {
			close(stagingEntered)
		}
		select {
		case <-releaseStaging:
		case <-ctx.Done():
			return ctx.Err()
		}
		return os.MkdirAll(dir, 0o755)
	}

	staged := &opsqueue.CommandJob{ID: stagedID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/slow.tar.gz"}
	short := &opsqueue.CommandJob{ID: shortID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10)}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: staged})
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: short})
	startTestLoop(t, r)

	awaitSignal(t, "source staging to begin", stagingEntered)
	rec.awaitFinish(t, r.logDir, shortID, 1)

	// A command queued while the staging hook is still held is consumed and
	// its job runs to completion too.
	later := &opsqueue.CommandJob{ID: laterID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10)}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: later})
	rec.awaitFinish(t, r.logDir, laterID, 1)

	// The published state shows a fresh cursor and the held attempt as
	// visibly pending and staging, with no reservation.
	var published *State
	waitUntil(t, "published cursor and staging state", func() bool {
		s, err := LoadState(r.stateFile)
		if err != nil || s.CursorLine != 3 {
			return false
		}
		published = s
		return true
	})
	if !slices.Contains(published.Pending, stagedID) {
		t.Fatalf("staging job is not visibly pending: %v", published.Pending)
	}
	prep, ok := published.Preparing[strconv.FormatInt(stagedID, 10)]
	if !ok || prep.RunID != 1 || prep.Phase != PreparationPhaseStaging || prep.Token == 0 {
		t.Fatalf("published preparation = %+v (present=%v), want run 1 staging", prep, ok)
	}
	if reason := published.PendingReason(stagedID); reason != preparationPendingReason(prep.Phase) {
		t.Fatalf("published pending reason %q contradicts active preparation phase %q", reason, prep.Phase)
	}
	if _, running := published.Running[strconv.FormatInt(stagedID, 10)]; running {
		t.Fatal("staging reserved execution capacity")
	}
	if stagingCalls.Load() != 1 || rec.jobStarts(stagedID) != 0 {
		t.Fatalf("held job: staging calls %d, starts %d", stagingCalls.Load(), rec.jobStarts(stagedID))
	}
	assertJobNotStarted(t, r.logDir, stagedID)

	close(releaseStaging)
	rec.awaitFinish(t, r.logDir, stagedID, 1)

	// Prove further loop iterations after completion add no second start.
	appendCmd(t, r.commandsFile, opsqueue.NewCancelCommand(999999))
	waitUntil(t, "cursor past the trailing command", func() bool { return r.state.CursorLineValue() == 4 })
	if n := rec.startCount(stagedID, 1); n != 1 {
		t.Fatalf("held job started %d times, want exactly once", n)
	}
	if rec.jobStarts(stagedID) != 1 || stagingCalls.Load() != 1 {
		t.Fatalf("duplicate preparation or execution: starts %d, staging calls %d", rec.jobStarts(stagedID), stagingCalls.Load())
	}
	if _, ok := r.state.PreparingRecord(stagedID); ok {
		t.Fatal("preparation record outlived the start")
	}
}

// A replacement attempt fences the preparing run: its context is cancelled
// with the fence cause, the successor cannot stage while the old worker may
// still write, and the old worker's late success neither starts the
// superseded run nor leaves a rejection.
func TestReplacementFencesLatePreparationAndStartsOnlySuccessor(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const jobID = int64(9201)
	oldEntered, lateReturn := make(chan struct{}), make(chan struct{})
	releaseLate := releaser(t, lateReturn)
	oldCause := make(chan error, 1)
	var calls atomic.Int32
	r.EnsureSourceFromR2 = func(ctx context.Context, _ int64, r2Key, dir string) error {
		if calls.Add(1) == 1 {
			close(oldEntered)
			<-ctx.Done()
			oldCause <- context.Cause(ctx)
			<-lateReturn
			// A late success from the superseded preparation.
			return os.MkdirAll(dir, 0o755)
		}
		if r2Key != "sources/run2.tar.gz" {
			return fmt.Errorf("successor staged %q", r2Key)
		}
		return os.MkdirAll(dir, 0o755)
	}

	first := &opsqueue.CommandJob{ID: jobID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/run1.tar.gz"}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: first})
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, "run 1 staging", oldEntered)

	second := *first
	second.RunID = 2
	second.SourceR2Key = "sources/run2.tar.gz"
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: &second})
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	select {
	case cause := <-oldCause:
		if !errors.Is(cause, errPreparationFenced) {
			t.Fatalf("superseded preparation cancelled with %v", cause)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("replacement did not cancel the superseded preparation")
	}

	// The old worker has not returned: the successor must not stage yet.
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("successor staged while the superseded worker could still write (calls=%d)", calls.Load())
	}
	if _, ok := r.state.PreparingRecord(jobID); ok {
		t.Fatal("fenced preparation kept its durable ownership record")
	}

	releaseLate()
	tickAndJoin(t, r, 4)
	rec.awaitFinish(t, r.logDir, jobID, 2)
	if n := rec.startCount(jobID, 1); n != 0 {
		t.Fatalf("superseded run started %d times", n)
	}
	if n := rec.startCount(jobID, 2); n != 1 {
		t.Fatalf("successor run started %d times, want 1", n)
	}
	if _, rejected := r.state.Rejected[strconv.FormatInt(jobID, 10)]; rejected {
		t.Fatal("late superseded result recorded a rejection")
	}
}

// Cancelling a preparing attempt cancels its transfer, never rejects or
// starts it, and leaves no ownership record.
func TestCancelWhilePreparingNeitherStartsNorRejects(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const jobID = int64(9202)
	entered := make(chan struct{})
	cause := make(chan error, 1)
	r.EnsureSourceFromR2 = func(ctx context.Context, _ int64, _, _ string) error {
		close(entered)
		<-ctx.Done()
		cause <- context.Cause(ctx)
		return fmt.Errorf("download tarball: %w", ctx.Err())
	}
	job := &opsqueue.CommandJob{ID: jobID, RunID: 1, Dir: t.TempDir(), Cmd: "touch must-not-run", CPU: cpuPercent(10), SourceR2Key: "sources/cancelled.tar.gz"}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: job})
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, "staging", entered)

	appendCmd(t, r.commandsFile, opsqueue.NewCancelCommand(jobID))
	// This tick consumes the cancel and fences the preparation; the worker
	// returns only once its context is cancelled.
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	tickAndJoin(t, r, 3)

	select {
	case err := <-cause:
		if !errors.Is(err, errPreparationFenced) {
			t.Fatalf("cancelled preparation cause = %v", err)
		}
	default:
		t.Fatal("cancel did not reach the preparation context")
	}
	if r.state.IsPending(jobID) {
		t.Fatal("cancelled job is still pending")
	}
	if _, ok := r.state.PreparingRecord(jobID); ok {
		t.Fatal("cancelled preparation kept its record")
	}
	if _, rejected := r.state.Rejected[strconv.FormatInt(jobID, 10)]; rejected {
		t.Fatal("cancellation was recorded as a preflight rejection")
	}
	paths := NewJobPaths(r.logDir, jobID)
	for _, path := range []string{paths.PreflightRejected, paths.FailureReason} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			t.Fatalf("cancellation invented failure evidence %s: %v", path, err)
		}
	}
	assertJobNotStarted(t, r.logDir, jobID)
	if rec.jobStarts(jobID) != 0 || len(r.preparations) != 0 {
		t.Fatalf("starts=%d preparations=%d after cancel", rec.jobStarts(jobID), len(r.preparations))
	}
}

func TestReadyResourceBlockedAttemptsDoNotStarveLaterStaging(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	const firstID, secondID, guardID, smallID = int64(9351), int64(9352), int64(9353), int64(9354)
	releaseStaging := make(chan struct{})
	r.EnsureSourceFromR2 = func(ctx context.Context, jobID int64, _ string, dir string) error {
		if jobID == firstID || jobID == secondID {
			select {
			case <-releaseStaging:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return os.MkdirAll(dir, 0o755)
	}
	releaseGuard := filepath.Join(t.TempDir(), "release")
	jobs := []*opsqueue.CommandJob{
		{ID: firstID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(70), SourceR2Key: "sources/first.tar.gz"},
		{ID: secondID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(70), SourceR2Key: "sources/second.tar.gz"},
		{ID: guardID, RunID: 1, Dir: t.TempDir(), CPU: cpuPercent(50), Cmd: fmt.Sprintf("while [ ! -f %q ]; do sleep 0.01; done", releaseGuard)},
		{ID: smallID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/small.tar.gz"},
	}
	for _, job := range jobs {
		if err := writeJobFile(r.queueDir, job); err != nil {
			t.Fatal(err)
		}
		r.state.AddPending(job.ID)
	}
	r.tryStartNextJob()
	if _, ok := r.state.GetRunning(strconv.FormatInt(guardID, 10)); !ok {
		t.Fatal("capacity guard did not start")
	}
	close(releaseStaging)
	runAdmissionPasses(t, r, 3)
	rec.awaitFinish(t, r.logDir, smallID, 1)
	for _, id := range []int64{firstID, secondID} {
		if n := rec.startCount(id, 1); n != 0 {
			t.Fatalf("resource-blocked job %d started %d times", id, n)
		}
	}
	if n := rec.startCount(smallID, 1); n != 1 {
		t.Fatalf("eligible staged job started %d times", n)
	}
}

// Staging reserves no compute: an unrelated eligible job runs on the books
// meanwhile. When the staged attempt becomes ready, admission re-evaluates
// the CPU gate against the actual books and reserves only once it fits.
func TestStagingHoldsNoCapacityAndReadyAdmissionReevaluatesGates(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	const bigID, smallID = int64(9301), int64(9302)
	entered, release := make(chan struct{}), make(chan struct{})
	r.EnsureSourceFromR2 = func(ctx context.Context, _ int64, _ string, dir string) error {
		close(entered)
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		return os.MkdirAll(dir, 0o755)
	}
	smallRelease := filepath.Join(t.TempDir(), "release-small")
	big := &opsqueue.CommandJob{ID: bigID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(70), SourceR2Key: "sources/big.tar.gz"}
	small := &opsqueue.CommandJob{
		ID: smallID, RunID: 1, Dir: t.TempDir(), CPU: cpuPercent(50),
		Cmd: fmt.Sprintf("while [ ! -f %q ]; do sleep 0.01; done", smallRelease),
	}
	for _, job := range []*opsqueue.CommandJob{big, small} {
		if err := writeJobFile(r.queueDir, job); err != nil {
			t.Fatal(err)
		}
		r.state.AddPending(job.ID)
	}

	r.tryStartNextJob()
	awaitSignal(t, "big job staging", entered)
	if _, ok := r.state.GetRunning(strconv.FormatInt(smallID, 10)); !ok {
		t.Fatal("unrelated job did not start while the head staged")
	}
	if _, ok := r.state.GetRunning(strconv.FormatInt(bigID, 10)); ok || r.state.TotalAllotment() != 50 {
		t.Fatalf("staging reserved capacity: total allotment %d", r.state.TotalAllotment())
	}

	close(release)
	runAdmissionPasses(t, r, 1)
	if _, ok := r.state.GetRunning(strconv.FormatInt(bigID, 10)); ok {
		t.Fatal("ready attempt bypassed the CPU gate")
	}
	if prep, ok := r.state.PreparingRecord(bigID); !ok || prep.Phase != PreparationPhaseReady {
		t.Fatalf("ready attempt record = %+v (present=%v)", prep, ok)
	}

	if err := os.WriteFile(smallRelease, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	rec.awaitFinish(t, r.logDir, smallID, 1)
	runAdmissionPasses(t, r, 1)
	rec.awaitFinish(t, r.logDir, bigID, 1)
	if n := rec.startCount(bigID, 1); n != 1 {
		t.Fatalf("big job started %d times", n)
	}
}

// Two attempts that stage into the same working directory never overlap.
func TestStagingExcludesAnotherAttemptFromTheSameWorkdir(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	const firstID, secondID = int64(9401), int64(9402)
	shared := t.TempDir()
	entered, release := make(chan struct{}), make(chan struct{})
	var mu sync.Mutex
	var order []int64
	r.EnsureArtifactNeedsFromR2 = func(ctx context.Context, jobID int64, workDir string, needs []opsqueue.ArtifactNeed) error {
		mu.Lock()
		order = append(order, jobID)
		mu.Unlock()
		if jobID == firstID {
			close(entered)
			select {
			case <-release:
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		target := filepath.Join(workDir, needs[0].Path)
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return err
		}
		return os.WriteFile(target, []byte(strconv.FormatInt(jobID, 10)), 0o644)
	}
	for _, id := range []int64{firstID, secondID} {
		spec := fmt.Sprintf("asset:fixture-%d", id)
		job := &opsqueue.CommandJob{
			ID: id, RunID: 1, Dir: shared, Cmd: "true", CPU: cpuPercent(10),
			Needs:         []string{spec},
			ArtifactNeeds: []opsqueue.ArtifactNeed{{Spec: spec, Path: fmt.Sprintf("inputs/%d.bin", id), R2Key: "assets/sha256/fixture"}},
		}
		if err := writeJobFile(r.queueDir, job); err != nil {
			t.Fatal(err)
		}
		r.state.AddPending(id)
	}

	r.tryStartNextJob()
	awaitSignal(t, "first staging", entered)
	if _, ok := r.state.PreparingRecord(secondID); ok {
		t.Fatal("second attempt began staging into a directory another attempt is staging")
	}

	close(release)
	startTestLoop(t, r)
	rec.awaitFinish(t, r.logDir, firstID, 1)
	rec.awaitFinish(t, r.logDir, secondID, 1)
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(order, []int64{firstID, secondID}) {
		t.Fatalf("staging order = %v", order)
	}
}

// At most maxConcurrentStaging attempts transfer artifact needs at once; a
// freed slot admits the next one.
func TestStagingConcurrencyIsBounded(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	ids := []int64{9501, 9502, 9503}
	entered := make(chan int64, len(ids))
	releases := map[int64]chan struct{}{}
	for _, id := range ids {
		releases[id] = make(chan struct{})
	}
	r.EnsureArtifactNeedsFromR2 = func(ctx context.Context, jobID int64, workDir string, _ []opsqueue.ArtifactNeed) error {
		entered <- jobID
		select {
		case <-releases[jobID]:
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	}
	for _, id := range ids {
		spec := fmt.Sprintf("asset:bounded-%d", id)
		job := &opsqueue.CommandJob{
			ID: id, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10),
			Needs:         []string{spec},
			ArtifactNeeds: []opsqueue.ArtifactNeed{{Spec: spec, Path: "inputs/x.bin", R2Key: "assets/sha256/bounded"}},
		}
		if err := writeJobFile(r.queueDir, job); err != nil {
			t.Fatal(err)
		}
		r.state.AddPending(id)
	}

	r.tryStartNextJob()
	var staging []int64
	for len(staging) < maxConcurrentStaging {
		select {
		case id := <-entered:
			staging = append(staging, id)
		case <-time.After(15 * time.Second):
			t.Fatalf("only %v began staging", staging)
		}
	}
	slices.Sort(staging)
	if !slices.Equal(staging, ids[:2]) {
		t.Fatalf("staging = %v, want the first two in queue order", staging)
	}
	if _, ok := r.state.PreparingRecord(ids[2]); ok {
		t.Fatal("third attempt staged beyond the concurrency bound")
	}

	close(releases[ids[0]])
	select {
	case <-r.preparations[ids[0]].done:
	case <-time.After(15 * time.Second):
		t.Fatal("released preparation did not finish")
	}
	r.collectPreparations()
	r.tryStartNextJob()
	select {
	case id := <-entered:
		if id != ids[2] {
			t.Fatalf("freed slot admitted job %d", id)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("freed staging slot was not reused")
	}
	rec.awaitFinish(t, r.logDir, ids[0], 1)
}

// Bulk artifact staging must not hold back pinned-source jobs: with both
// bulk slots occupied by long transfers, a source-only attempt still begins
// preparing in its own pool.
func TestSourceOnlyPreparationIsNotBlockedByBulkStaging(t *testing.T) {
	r, _ := newPreparationTestRunner(t)
	bulkIDs := []int64{9601, 9602}
	const sourceID = int64(9603)
	bulkEntered := make(chan int64, len(bulkIDs))
	hold := make(chan struct{})
	t.Cleanup(func() { close(hold) })
	r.EnsureArtifactNeedsFromR2 = func(ctx context.Context, jobID int64, _ string, _ []opsqueue.ArtifactNeed) error {
		bulkEntered <- jobID
		select {
		case <-hold:
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	}
	sourceEntered := make(chan int64, 1)
	r.EnsureSourceFromR2 = func(ctx context.Context, jobID int64, _ string, dir string) error {
		sourceEntered <- jobID
		return os.MkdirAll(dir, 0o755)
	}
	for _, id := range bulkIDs {
		spec := fmt.Sprintf("asset:bulk-%d", id)
		job := &opsqueue.CommandJob{
			ID: id, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10),
			Needs:         []string{spec},
			ArtifactNeeds: []opsqueue.ArtifactNeed{{Spec: spec, Path: "inputs/x.bin", R2Key: "assets/sha256/bulk"}},
		}
		if err := writeJobFile(r.queueDir, job); err != nil {
			t.Fatal(err)
		}
		r.state.AddPending(id)
	}
	source := &opsqueue.CommandJob{ID: sourceID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/small.tar.gz"}
	if err := writeJobFile(r.queueDir, source); err != nil {
		t.Fatal(err)
	}
	r.state.AddPending(sourceID)

	r.tryStartNextJob()
	for range bulkIDs {
		select {
		case <-bulkEntered:
		case <-time.After(15 * time.Second):
			t.Fatal("bulk attempts did not begin staging")
		}
	}
	select {
	case id := <-sourceEntered:
		if id != sourceID {
			t.Fatalf("source staging began for job %d", id)
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("source-only attempt was held behind bulk staging; pending reason %q", r.state.PendingReason(sourceID))
	}
}

func TestHandoverClearsPreparationThatFinishesAfterRequest(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const jobID = int64(9691)
	entered, cancelled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	releaseWorker := releaser(t, release)
	r.EnsureSourceFromR2 = func(ctx context.Context, _ int64, _ string, dir string) error {
		close(entered)
		<-ctx.Done()
		close(cancelled)
		<-release
		return os.MkdirAll(dir, 0o755)
	}
	job := &opsqueue.CommandJob{ID: jobID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/handover-late.tar.gz"}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: job})
	r.tickInterval = 5 * time.Millisecond
	done := make(chan error, 1)
	go func() { done <- r.mainLoop() }()
	finished := false
	defer func() {
		releaseWorker()
		if !finished {
			r.closeStop()
			<-done
		}
	}()
	awaitSignal(t, "handover staging", entered)
	appendCmd(t, r.commandsFile, opsqueue.NewHandoverStopCommandForRunnerPID(os.Getpid()))
	awaitSignal(t, "handover cancellation", cancelled)
	releaseWorker()
	select {
	case err := <-done:
		finished = true
		if err != nil {
			t.Fatalf("mainLoop: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handover did not exit after late preparation completion")
	}
	assertHandoverPreparationPending(t, r, rec, jobID)
}

func TestHandoverClearsReadyPreparation(t *testing.T) {
	r, _ := initTestRunner(t)
	rec := recordAttempts(r)
	const jobID = int64(9693)
	r.state.AddPending(jobID)
	job := &opsqueue.CommandJob{ID: jobID, RunID: 1, Dir: t.TempDir(), Cmd: "true"}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	done := make(chan struct{})
	close(done)
	p := &attemptPreparation{jobID: jobID, runID: 1, token: 1, job: job, ctx: ctx, cancel: cancel, done: done, ready: true}
	r.preparations[jobID] = p
	if !r.state.BeginPreparing(jobID, PreparingJobState{RunID: 1, Token: 1, Phase: PreparationPhaseReady}) {
		t.Fatal("failed to record ready preparation")
	}
	if reason := r.preparationFenceReason(p); reason != "" {
		t.Fatalf("unexpected ready preparation fence: %s", reason)
	}
	r.stopPreparationsForHandover()
	assertHandoverPreparationPending(t, r, rec, jobID)
}

func TestHandoverCancelsStagingWithoutChargingAttempt(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const jobID = int64(9692)
	entered, cancelled := make(chan struct{}), make(chan struct{})
	r.EnsureSourceFromR2 = func(ctx context.Context, _ int64, _ string, _ string) error {
		close(entered)
		<-ctx.Done()
		close(cancelled)
		return ctx.Err()
	}
	job := &opsqueue.CommandJob{ID: jobID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/handover-cancel.tar.gz"}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: job})
	r.tickInterval = 5 * time.Millisecond
	done := make(chan error, 1)
	go func() { done <- r.mainLoop() }()
	finished := false
	defer func() {
		if !finished {
			r.closeStop()
			<-done
		}
	}()
	awaitSignal(t, "handover staging", entered)
	appendCmd(t, r.commandsFile, opsqueue.NewHandoverStopCommandForRunnerPID(os.Getpid()))
	awaitSignal(t, "handover cancellation", cancelled)
	select {
	case err := <-done:
		finished = true
		if err != nil {
			t.Fatalf("mainLoop: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("handover did not exit after cancelling staging")
	}
	assertHandoverPreparationPending(t, r, rec, jobID)
}

func assertHandoverPreparationPending(t *testing.T, r *Runner, rec *attemptRecorder, jobID int64) {
	t.Helper()
	if got := r.state.PendingSnapshot(); len(got) != 1 || got[0] != jobID {
		t.Fatalf("pending jobs = %v, want [%d]", got, jobID)
	}
	if got := r.state.PreparingCount(); got != 0 {
		t.Fatalf("preparing count = %d, want 0", got)
	}
	if len(r.preparations) != 0 {
		t.Fatalf("in-memory preparations = %d, want 0", len(r.preparations))
	}
	if got := rec.startCount(jobID, 1); got != 0 {
		t.Fatalf("job starts = %d, want 0", got)
	}
	if _, rejected := r.state.Rejected[strconv.FormatInt(jobID, 10)]; rejected {
		t.Fatal("handover recorded a preparation rejection")
	}
}

// A restart requested while a transfer runs interrupts it, waits for the
// worker before re-exec, and keeps the attempt queued rather than rejected;
// after a failed re-exec the attempt is staged again and starts once.
func TestRestartWaitsForStagingWorkerAndKeepsAttemptQueued(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	originalExec := execRunner
	t.Cleanup(func() { execRunner = originalExec })
	var workerReturned atomic.Bool
	var execCalls atomic.Int32
	execRunner = func(string, []string, []string) error {
		execCalls.Add(1)
		if !workerReturned.Load() {
			t.Error("re-exec while a staging worker could still write")
		}
		return syscall.ENOEXEC
	}
	const jobID = int64(9601)
	entered, allowReturn := make(chan struct{}), make(chan struct{})
	releaseWorker := releaser(t, allowReturn)
	cause := make(chan error, 1)
	var calls atomic.Int32
	r.EnsureSourceFromR2 = func(ctx context.Context, _ int64, _ string, dir string) error {
		if calls.Add(1) == 1 {
			close(entered)
			<-ctx.Done()
			cause <- context.Cause(ctx)
			<-allowReturn
			workerReturned.Store(true)
			return ctx.Err()
		}
		return os.MkdirAll(dir, 0o755)
	}
	job := &opsqueue.CommandJob{ID: jobID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/restart.tar.gz"}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: job})
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	awaitSignal(t, "staging", entered)

	appendCmd(t, r.commandsFile, opsqueue.NewRestartCommand())
	for i := 0; i < 2; i++ {
		if err := r.tick(); err != nil {
			t.Fatal(err)
		}
	}
	select {
	case err := <-cause:
		if !errors.Is(err, errRunnerRestarting) {
			t.Fatalf("restart interrupted staging with %v", err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("restart did not interrupt staging")
	}
	if execCalls.Load() != 0 {
		t.Fatal("restart re-exec'd while the staging worker was still running")
	}

	releaseWorker()
	tickAndJoin(t, r, 3)
	if execCalls.Load() != 1 {
		t.Fatalf("re-exec attempts = %d, want 1 after the worker returned", execCalls.Load())
	}
	rec.awaitFinish(t, r.logDir, jobID, 1)
	if n := rec.startCount(jobID, 1); n != 1 {
		t.Fatalf("restarted attempt started %d times", n)
	}
	if _, rejected := r.state.Rejected[strconv.FormatInt(jobID, 10)]; rejected {
		t.Fatal("restart interruption was recorded as a rejection")
	}
	if _, err := os.Stat(NewJobPaths(r.logDir, jobID).PreflightRejected); !os.IsNotExist(err) {
		t.Fatalf("restart interruption wrote a rejection sentinel: %v", err)
	}
}

// Stopping the real loop joins the cancelled staging worker before it
// returns and persists the attempt as queued without a preparation record.
// The next runner process stages it again and starts it exactly once.
func TestShutdownJoinsStagingWorkerAndSuccessorRestagesOnce(t *testing.T) {
	r, _ := newPreparationTestRunner(t)
	const jobID = int64(9701)
	entered := make(chan struct{})
	cause := make(chan error, 1)
	var returned atomic.Bool
	r.EnsureSourceFromR2 = func(ctx context.Context, _ int64, _, _ string) error {
		close(entered)
		<-ctx.Done()
		cause <- context.Cause(ctx)
		returned.Store(true)
		return ctx.Err()
	}
	job := &opsqueue.CommandJob{ID: jobID, RunID: 1, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/shutdown.tar.gz"}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: job})
	stopLoop := startTestLoop(t, r)
	awaitSignal(t, "staging", entered)

	if err := stopLoop(); err != nil {
		t.Fatal(err)
	}
	if !returned.Load() {
		t.Fatal("main loop returned before its staging worker")
	}
	if err := <-cause; !errors.Is(err, errRunnerStopping) {
		t.Fatalf("shutdown cancelled staging with %v", err)
	}
	persisted, err := LoadState(r.stateFile)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(persisted.Pending, jobID) || len(persisted.Preparing) != 0 || len(persisted.Rejected) != 0 {
		t.Fatalf("persisted pending=%v preparing=%v rejected=%v", persisted.Pending, persisted.Preparing, persisted.Rejected)
	}

	successor := New(Config{QueueDir: r.queueDir, LogDir: r.logDir, WithLimitsEnabled: new(bool)})
	successor.state = persisted
	successor.cpuCount = r.cpuCount
	successor.nowFunc = r.nowFunc
	successor.cpuConfig.HostLoadCeiling = 0
	successor.gpuInv = &GPUInventory{}
	cleanupRunnerProcesses(t, successor)
	rec := recordAttempts(successor)
	successor.EnsureSourceFromR2 = func(_ context.Context, _ int64, _, dir string) error {
		return os.MkdirAll(dir, 0o755)
	}
	runAdmissionPasses(t, successor, 2)
	rec.awaitFinish(t, successor.logDir, jobID, 1)
	if n := rec.jobStarts(jobID); n != 1 {
		t.Fatalf("successor started the attempt %d times", n)
	}
}

// A preparation record left by a crashed runner names a worker that no
// longer exists: the attempt stays pending, is not rejected, and is staged
// again by the next process.
func TestCrashLeftPreparationRecordIsRestagedNotRejected(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	const jobID = int64(9801)
	job := &opsqueue.CommandJob{ID: jobID, RunID: 3, Dir: t.TempDir(), Cmd: "true", CPU: cpuPercent(10), SourceR2Key: "sources/crash.tar.gz"}
	if err := writeJobFile(r.queueDir, job); err != nil {
		t.Fatal(err)
	}
	r.state.AddPending(jobID)
	if !r.state.BeginPreparing(jobID, PreparingJobState{RunID: 3, Token: 77, Phase: PreparationPhaseStaging}) {
		t.Fatal("record setup failed")
	}
	r.saveState()
	loaded, err := LoadState(r.stateFile)
	if err != nil {
		t.Fatal(err)
	}
	if got := loaded.RecoverInterruptedPreparations(); !slices.Equal(got, []int64{jobID}) {
		t.Fatalf("recovered = %v", got)
	}
	if _, ok := loaded.PreparingRecord(jobID); ok || !loaded.IsPending(jobID) {
		t.Fatal("recovery must clear the dead worker's record and keep the attempt pending")
	}
	r.state = loaded
	r.EnsureSourceFromR2 = func(_ context.Context, _ int64, _, dir string) error {
		return os.MkdirAll(dir, 0o755)
	}
	runAdmissionPasses(t, r, 2)
	rec.awaitFinish(t, r.logDir, jobID, 3)
	if len(r.state.Rejected) != 0 {
		t.Fatalf("recovered preparation was rejected: %+v", r.state.Rejected)
	}
}

// Command processing honours preparation ownership: a queued update cannot
// change an attempt whose inputs are being staged, a duplicate dispatch of
// the same attempt keeps the preparation and its queue position, and a
// replacement or cancel withdraws the record that fences the preparer.
func TestCommandsHonourPreparationOwnership(t *testing.T) {
	dir := t.TempDir()
	state := NewState()
	job := &opsqueue.CommandJob{ID: 42, RunID: 7, Dir: dir, Cmd: "echo staged"}
	if err := writeJobFile(dir, job); err != nil {
		t.Fatal(err)
	}
	state.AddPending(42)
	state.AddPending(43)
	if !state.BeginPreparing(42, PreparingJobState{RunID: 7, Token: 11, Phase: PreparationPhaseStaging}) {
		t.Fatal("record setup failed")
	}
	cp := NewCommandProcessor(filepath.Join(dir, "default.commands"), dir, dir)

	appendCmd(t, cp.commandsFile, opsqueue.NewUpdateCommand(opsqueue.QueueEntry{
		JobID: 42, RunID: 7, WorkingDir: dir, Command: "echo replaced",
	}, 1))
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if current, err := ReadJobFile(dir, 42); err != nil || current.Cmd != "echo staged" {
		t.Fatalf("queued update changed a preparing attempt: %+v, %v", current, err)
	}

	appendCmd(t, cp.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: job})
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if rec, ok := state.PreparingRecord(42); !ok || rec.Token != 11 || !slices.Equal(state.PendingSnapshot(), []int64{42, 43}) {
		t.Fatalf("duplicate dispatch disturbed the preparation: record=%+v pending=%v", rec, state.PendingSnapshot())
	}

	replacement := *job
	replacement.RunID = 8
	appendCmd(t, cp.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: &replacement})
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if _, ok := state.PreparingRecord(42); ok {
		t.Fatal("replacement attempt kept the superseded preparation record")
	}

	if !state.BeginPreparing(42, PreparingJobState{RunID: 8, Token: 12, Phase: PreparationPhaseCustody}) {
		t.Fatal("record setup failed")
	}
	appendCmd(t, cp.commandsFile, opsqueue.NewCancelCommand(42))
	if _, err := cp.ProcessCommands(state); err != nil {
		t.Fatal(err)
	}
	if _, ok := state.PreparingRecord(42); ok || state.IsPending(42) {
		t.Fatal("cancel kept the preparation record or the pending entry")
	}
}

func TestQueueSerializesSharedWorkdirSetupWithoutBlockingOtherWorkdirs(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	shared, other, tools := t.TempDir(), t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(shared, "pixi.toml"), []byte("[workspace]\nname = \"setup-ownership\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	script := `#!/bin/sh
set -eu
if ! mkdir .setup-active 2>/dev/null; then
  touch setup-overlapped
  exit 99
fi
trap 'rmdir .setup-active' EXIT
if [ ! -f setup-first-complete ]; then
  touch setup-first-entered
  attempts=0
  while [ ! -f release-setup ]; do
    attempts=$((attempts + 1))
    if [ "$attempts" -ge 600 ]; then exit 98; fi
    sleep 0.05
  done
  touch setup-first-complete
else
  touch setup-second-complete
fi
`
	if err := os.WriteFile(filepath.Join(tools, "pixi"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", tools+string(os.PathListSeparator)+os.Getenv("PATH"))
	const firstID, secondID, otherID = int64(9911), int64(9912), int64(9913)
	first := &opsqueue.CommandJob{ID: firstID, RunID: 1, Dir: shared, Cmd: "test -f setup-first-complete", CPU: cpuPercent(10)}
	second := &opsqueue.CommandJob{ID: secondID, RunID: 1, Dir: shared + string(os.PathSeparator) + ".", Cmd: "test -f setup-second-complete", CPU: cpuPercent(10)}
	unrelated := &opsqueue.CommandJob{ID: otherID, RunID: 1, Dir: other, Cmd: "true", CPU: cpuPercent(10), SetupPolicy: "none"}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: first})
	startTestLoop(t, r)
	releaseSetup := func() {
		if err := os.WriteFile(filepath.Join(shared, "release-setup"), nil, 0o600); err != nil {
			t.Error(err)
		}
	}
	t.Cleanup(releaseSetup)
	waitUntil(t, "first real setup process", func() bool {
		return fileExists(filepath.Join(shared, "setup-first-entered"))
	})
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: second})
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: unrelated})
	rec.awaitFinish(t, r.logDir, otherID, 1)
	if fileExists(filepath.Join(shared, "setup-overlapped")) {
		t.Fatal("shared-workdir setup processes overlapped")
	}
	if !r.state.IsPending(secondID) {
		t.Fatal("same-workdir attempt did not remain queued while setup owned the environment")
	}
	releaseSetup()
	rec.awaitFinish(t, r.logDir, firstID, 1)
	rec.awaitFinish(t, r.logDir, secondID, 1)
}

func TestInputStagingDoesNotConsumeJobWallTime(t *testing.T) {
	r, rec := newPreparationTestRunner(t)
	const jobID = int64(9921)
	marker := filepath.Join(t.TempDir(), "command-ran")
	r.EnsureSourceFromR2 = func(ctx context.Context, _ int64, _, dir string) error {
		select {
		case <-time.After(1200 * time.Millisecond):
		case <-ctx.Done():
			return ctx.Err()
		}
		return os.MkdirAll(dir, 0o755)
	}
	job := &opsqueue.CommandJob{ID: jobID, RunID: 1, Dir: t.TempDir(), Cmd: fmt.Sprintf("printf ran > %q; sleep 0.2", marker), CPU: cpuPercent(10), WallTimeSeconds: 1, SourceR2Key: "sources/slow.tar.gz"}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: job})
	startTestLoop(t, r)
	rec.awaitFinish(t, r.logDir, jobID, 1)
	if !fileExists(marker) {
		t.Fatal("command did not start after input staging")
	}
	if got := ReadFailureReasonFile(NewJobPaths(r.logDir, jobID).FailureReason); got == FailureReasonWallTimeout {
		t.Fatalf("staging consumed the job wall-time budget: failure reason %q", got)
	}
}

func TestInputStagingDeadlineFailsBeforeCommandStarts(t *testing.T) {
	previous := attemptStagingTimeout
	attemptStagingTimeout = 30 * time.Millisecond
	t.Cleanup(func() { attemptStagingTimeout = previous })
	r, _ := newPreparationTestRunner(t)
	r.cmdProc = NewCommandProcessor(r.commandsFile, r.queueDir, r.logDir)
	const jobID = int64(9922)
	marker := filepath.Join(t.TempDir(), "command-ran")
	r.EnsureSourceFromR2 = func(ctx context.Context, _ int64, _, _ string) error {
		select {
		case <-time.After(200 * time.Millisecond):
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	job := &opsqueue.CommandJob{ID: jobID, RunID: 1, Dir: t.TempDir(), Cmd: fmt.Sprintf("touch %q", marker), CPU: cpuPercent(10), SourceR2Key: "sources/never-finishes.tar.gz"}
	appendCmd(t, r.commandsFile, opsqueue.QueueCommand{Op: opsqueue.OpAdd, Job: job})
	if err := r.tick(); err != nil {
		t.Fatal(err)
	}
	joinPreparationWorkers(t, r)
	r.collectPreparations()
	if got := ReadFailureReasonFile(NewJobPaths(r.logDir, jobID).FailureReason); got != db.FailureReasonStagingTimeout {
		t.Fatalf("failure reason = %q, want %q", got, db.FailureReasonStagingTimeout)
	}
	if fileExists(marker) {
		t.Fatal("command started after staging exceeded its deadline")
	}
}

// Isolated-source preparation scopes staged-input identities to its own
// per-job tree: it removes a stale manifest carried in that tree and leaves the
// shared job directory's manifest, which may belong to a concurrent
// shared-tree attempt, untouched.
func TestIsolatedPreparationResetsOnlyItsOwnStagedIdentities(t *testing.T) {
	r, _ := initTestRunner(t)
	shared := t.TempDir()
	sharedManifest := StagedInputIdentitiesPath(shared)
	if err := os.MkdirAll(filepath.Dir(sharedManifest), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(sharedManifest, []byte(`{"output/need.bin":"abc"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	const jobID = int64(9811)
	r.EnsureSourceFromR2 = func(_ context.Context, _ int64, _ string, dir string) error {
		stale := StagedInputIdentitiesPath(dir)
		if err := os.MkdirAll(filepath.Dir(stale), 0o755); err != nil {
			return err
		}
		return os.WriteFile(stale, []byte(`{"stale.bin":"def"}`), 0o600)
	}
	job := &opsqueue.CommandJob{ID: jobID, RunID: 1, Dir: shared, Cmd: "true", SourceR2Key: "sources/isolated.tar.gz"}
	inputs, failure := r.prepareAttemptInputs(context.Background(), jobID, job)
	if failure != nil {
		t.Fatalf("prepare: %+v", failure)
	}
	if inputs.runDir == shared {
		t.Fatalf("isolated job ran in the shared directory %s", shared)
	}
	if _, err := os.Stat(sharedManifest); err != nil {
		t.Fatalf("shared-tree manifest removed by isolated preparation: %v", err)
	}
	if _, err := os.Stat(StagedInputIdentitiesPath(inputs.runDir)); !os.IsNotExist(err) {
		t.Fatalf("stale manifest in isolated tree survived preparation: %v", err)
	}
}
