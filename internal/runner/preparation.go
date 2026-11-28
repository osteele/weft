package runner

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
	srcsync "github.com/osteele/weft/internal/sync"
)

// Input preparation.
//
// Starting an accepted attempt has two slow halves that used to run inside
// the scheduler tick: preparing inputs (waiting for prior publication custody
// of the workdir, materializing the source closure or tarball, staging
// artifact needs and payloads) and launching (environment setup and process
// start). Either could hold the tick for an hour, so commands, supervision and
// admission stopped advancing.
//
// The loop now owns both halves without running them:
//
//   - admitPreparations starts a bounded number of preparation workers for
//     pending attempts. A preparing attempt stays in Pending (with a visible
//     gate reason) and has a durable State.Preparing record naming its exact
//     job, run and token; it reserves no CPU, RAM or GPU capacity.
//   - collectPreparations, at the top of every tick, fences preparations a
//     command cancelled or replaced (cancelling their context) and integrates
//     finished workers: a failure keeps its real reason (rejection, retryable
//     requeue or custody refusal), success marks the attempt ready.
//   - startNextReadyJob re-evaluates every resource and benchmark gate for
//     ready attempts in queue order and reserves capacity atomically on the
//     loop (AdmitRunningAttempt); setup and process start then run on a launch
//     goroutine (runLaunch).
//
// Workers write only their own attemptPreparation (under its mutex) and the
// token-fenced State.Preparing phase; every other state change happens on the
// loop. At most one preparation exists per job ID, including a fenced one
// whose worker is still draining, so a successor attempt never stages while an
// older worker can still write.

const (
	// maxConcurrentStaging bounds active bulk transfer workers (artifact needs
	// or payloads), including fenced workers still draining. Ready attempts
	// hold inputs but no worker: counting them would let capacity waiters
	// prevent an eligible job from staging. Ready input trees have no separate
	// count cap and remain until admission or fencing, so their retained disk
	// footprint grows with the queued inputs.
	maxConcurrentStaging = 2
	// maxConcurrentSourceStaging bounds workers that only materialize a
	// pinned source closure. It is a separate pool so a long bulk transfer
	// (an hour of artifact needs) cannot hold back every pinned-source job.
	maxConcurrentSourceStaging = 4
	// maxConcurrentCustodyWaits bounds attempts with nothing to transfer
	// that are waiting only for prior workdir publication custody.
	maxConcurrentCustodyWaits = 2

	// preparationPhaseDiscard is the in-memory phase of a fenced attempt
	// whose per-job runtime tree is being released.
	preparationPhaseDiscard = "discard"

	stagingInterruptedReason = "staging interrupted; inputs will be staged again"
	stoppedBeforeStartReason = "runner stopped before this attempt started; inputs will be staged again"
	inputsReadyReason        = "inputs staged: waiting for resource admission"
)

var (
	errPreparationFenced = errors.New("preparation fenced: attempt cancelled or replaced")
	errRunnerRestarting  = errors.New("runner restart requested")
	errRunnerStopping    = errors.New("runner stopping")
)

type preparedInputs struct {
	// runDir is the directory the command runs in: the materialized source
	// root for pinned or R2-isolated jobs, otherwise the expanded job.Dir.
	runDir              string
	sourceExecution     *SourceExecutionMetadata
	artifactNeedsStaged bool
	payloadDir          string
	stagedBytes         int64
	needStagingFor      time.Duration
}

// stageFailure is an input-preparation failure that happened before the user
// command; it never becomes an execution outcome.
type stageFailure struct {
	// retryable keeps the accepted attempt pending instead of rejecting it.
	retryable bool
	reason    string
	detail    string
}

type preparationMode int

const (
	// modeStage waits for workdir custody, then stages inputs.
	modeStage preparationMode = iota
	// modeRecheck waits for workdir custody again for an attempt whose
	// inputs are already staged.
	modeRecheck
	// modeDiscard releases a fenced attempt's per-job runtime tree.
	modeDiscard
)

type preparationResult struct {
	custodyErr  error
	interrupted bool
	failure     *stageFailure
	inputs      preparedInputs
	stagedFor   time.Duration
}

// attemptPreparation is the in-memory owner of one attempt's preparation.
type attemptPreparation struct {
	// Immutable after creation.
	jobID     int64
	runID     int64
	token     int64
	job       *opsqueue.CommandJob
	rj        *RunnerJob
	workKey   string
	transfers bool
	// bulk marks transfers of artifact needs or payloads, which take the
	// bulk staging pool; source-only transfers take the source pool.
	bulk   bool
	ctx    context.Context
	cancel context.CancelCauseFunc

	// Owned by the scheduler loop.
	done         <-chan struct{}
	fenced       bool
	ready        bool
	recheck      bool
	discarding   bool
	custodyEpoch uint64
	inputs       preparedInputs
	stagedFor    time.Duration

	// Shared with the current worker.
	mu     sync.Mutex
	phase  string
	result preparationResult
}

func (p *attemptPreparation) workerDone() bool {
	select {
	case <-p.done:
		return true
	default:
		return false
	}
}

func (p *attemptPreparation) currentPhase() string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.phase
}

func (p *attemptPreparation) setPhase(phase string) {
	p.mu.Lock()
	p.phase = phase
	p.mu.Unlock()
}

// enterStaging moves a worker past its custody wait unless the preparation
// was cancelled meanwhile. Check and transition share one critical section,
// so an interrupt that observes the custody phase can rely on the worker
// never starting a transfer.
func (p *attemptPreparation) enterStaging() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.ctx.Err() != nil {
		return false
	}
	p.phase = PreparationPhaseStaging
	return true
}

func (p *attemptPreparation) takeResult() preparationResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	res := p.result
	p.result = preparationResult{}
	return res
}

// jobHasTransfers reports whether starting job copies bytes onto the host.
func jobHasTransfers(job *opsqueue.CommandJob) bool {
	return usesIsolatedSource(job) || len(job.ArtifactNeeds) > 0 || len(job.Payloads) > 0
}

// jobHasBulkTransfers reports whether starting job copies artifact needs or
// payloads, whose size is unbounded. A pinned source closure alone is not
// bulk: it stages in seconds and has its own concurrency pool.
func jobHasBulkTransfers(job *opsqueue.CommandJob) bool {
	return len(job.ArtifactNeeds) > 0 || len(job.Payloads) > 0
}

// needsPreparation reports whether job must pass through a preparation
// worker: it transfers inputs, or prior publication custody of its workdir
// must be awaited.
func (r *Runner) needsPreparation(job *opsqueue.CommandJob) bool {
	return r.PostJobManager != nil || jobHasTransfers(job)
}

// preparationWorkKey names the directory an attempt's staging writes into:
// the job-scoped runtime root for isolated sources, otherwise the shared
// working directory that receives artifact needs.
func preparationWorkKey(job *opsqueue.CommandJob) string {
	if usesIsolatedSource(job) {
		return PerJobRuntimeRoot(job.ID)
	}
	return ExpandTilde(job.Dir)
}

// expandJobDir expands a leading ~ in a job's working directory.
func expandJobDir(dir string) string {
	if len(dir) > 1 && dir[0] == '~' {
		home, _ := os.UserHomeDir()
		return home + dir[1:]
	}
	return dir
}

func preparationPendingReason(phase string) string {
	if phase == PreparationPhaseCustody {
		return "post-job gate: waiting for workdir publication custody before staging"
	}
	return "staging: preparing inputs (source, artifact needs, payloads)"
}

// candidateJob returns the descriptor admission evaluates: the snapshot a
// live preparation was admitted with, otherwise the queue file.
func (r *Runner) candidateJob(jobID int64) (*opsqueue.CommandJob, error) {
	if p := r.preparations[jobID]; p != nil && !p.fenced {
		return p.job, nil
	}
	return ReadJobFile(r.queueDir, jobID)
}

// custodyCurrent reports whether no terminal handoff that could affect p's
// workdir began since p's custody wait started.
func (r *Runner) custodyCurrent(p *attemptPreparation) bool {
	return r.PostJobManager == nil || r.postJobEpoch(p.job) == p.custodyEpoch
}

// readyCandidates returns pending jobs, in queue order, whose inputs are
// ready for resource admission. A job with an unreadable descriptor is
// included so admission records the read error as its gate reason.
func (r *Runner) readyCandidates() []int64 {
	var ready []int64
	for _, jobID := range r.state.PendingSnapshot() {
		if p, ok := r.preparations[jobID]; ok {
			if p.ready && !p.fenced && r.custodyCurrent(p) {
				ready = append(ready, jobID)
			}
			continue
		}
		job, err := ReadJobFile(r.queueDir, jobID)
		if err != nil || !r.needsPreparation(job) {
			ready = append(ready, jobID)
		}
	}
	return ready
}

func (r *Runner) preparationLoad() (bulk, source, custody int) {
	for _, p := range r.preparations {
		if p.ready {
			continue
		}
		switch {
		case p.bulk:
			bulk++
		case p.transfers:
			source++
		default:
			custody++
		}
	}
	return bulk, source, custody
}

// admitPreparations starts preparation workers for pending attempts in
// queue order, within the concurrency bounds. It never waits.
func (r *Runner) admitPreparations() {
	if r.state.IsStopRequested() || r.restartRequested {
		return
	}
	bulk, source, custody := r.preparationLoad()
	changed := false
	for _, jobID := range r.state.PendingSnapshot() {
		if p, exists := r.preparations[jobID]; exists {
			if p.fenced {
				r.state.SetPendingReason(jobID, fmt.Sprintf("staging gate: waiting for the superseded preparation of run %d to stop", p.runID))
				changed = true
			}
			continue
		}
		job, err := ReadJobFile(r.queueDir, jobID)
		if err != nil || !r.needsPreparation(job) {
			continue
		}
		switch r.screenStart(jobID, job) {
		case screenWait:
			// A held move destination waits at the same screen as unmet
			// dependencies; its visible reason names the move hold.
			reason := r.moveHoldGateReason(jobID, job)
			if reason == "" {
				reason = dependencyGateReason
			}
			r.state.SetPendingReason(jobID, reason)
			changed = true
			continue
		case screenClosed:
			changed = true
			continue
		}
		transfers := jobHasTransfers(job)
		isBulk := jobHasBulkTransfers(job)
		if isBulk && bulk >= maxConcurrentStaging {
			r.setPreparationWaitReason(jobID, fmt.Sprintf("staging gate: %d attempts are staging artifact needs or payloads", bulk))
			changed = true
			continue
		}
		if transfers && !isBulk && source >= maxConcurrentSourceStaging {
			r.setPreparationWaitReason(jobID, fmt.Sprintf("staging gate: %d attempts are materializing pinned sources", source))
			changed = true
			continue
		}
		if !transfers && custody >= maxConcurrentCustodyWaits {
			r.setPreparationWaitReason(jobID, fmt.Sprintf("post-job gate: %d attempts are waiting for workdir custody", custody))
			changed = true
			continue
		}
		if reason := r.preparationGateReason(job, transfers); reason != "" {
			r.setPreparationWaitReason(jobID, reason)
			changed = true
			continue
		}
		changed = true
		if !r.beginPreparation(jobID, job, transfers) {
			continue
		}
		switch {
		case isBulk:
			bulk++
		case transfers:
			source++
		default:
			custody++
		}
	}
	if changed {
		r.saveState()
	}
}

// preparationGateReason applies the non-blocking gates for starting a
// preparation. Staging writes into a directory, so it waits while a prior
// terminal attempt there is entering publication, while an exclusive or
// benchmark job runs, and while another attempt stages into the same
// directory. Resource gates are deliberately absent: they are re-evaluated
// when the staged attempt is admitted.
func (r *Runner) preparationGateReason(job *opsqueue.CommandJob, transfers bool) string {
	if r.PostJobManager != nil && r.postJobFinalizationPending(job) {
		return "post-job gate: prior terminal attempt is still entering publication"
	}
	if !transfers {
		return ""
	}
	exclusive, err := AnyRunningExclusive(r.state, r.queueDir)
	if err != nil {
		return "isolation unknown: waiting for running job descriptors"
	}
	if exclusive {
		return "exclusive gate: waiting for another exclusive job to finish before staging inputs"
	}
	key := preparationWorkKey(job)
	for _, other := range r.preparations {
		if other.transfers && other.workKey == key {
			return "staging gate: another attempt is staging inputs in " + key
		}
	}
	return ""
}

// setPreparationWaitReason records why a pending attempt is not yet staging.
// A custody refusal stays the visible reason while its retry waits, so the
// operator-actionable blocker is never replaced by a generic wait.
func (r *Runner) setPreparationWaitReason(jobID int64, reason string) {
	if strings.HasPrefix(r.state.PendingReason(jobID), postJobCustodyGatePrefix) {
		return
	}
	r.state.SetPendingReason(jobID, reason)
}

func (r *Runner) nextPreparationToken() int64 {
	token := time.Now().UnixNano()
	if token <= r.lastPreparationToken {
		token = r.lastPreparationToken + 1
	}
	r.lastPreparationToken = token
	return token
}

// beginPreparation records and starts the preparation of one pending
// attempt. A missing materializer rejects the attempt here, before any
// worker exists.
func (r *Runner) beginPreparation(jobID int64, job *opsqueue.CommandJob, transfers bool) bool {
	paths := NewJobPaths(r.logDir, jobID)
	// Archive previous attempt's artifacts before preflight, exactly as an
	// inline start does, so a rejection lands in a fresh log.
	if err := ArchiveExistingFiles(r.logDir, jobID); err != nil {
		slog.Warn("archive prior attempt artifacts", "component", "runner", "job_id", jobID, "error", err)
	}
	if failure := r.unavailablePreparation(job); failure != nil {
		_ = r.applyStageFailure(job, paths, failure)
		return false
	}
	phase := PreparationPhaseStaging
	if r.PostJobManager != nil {
		phase = PreparationPhaseCustody
	}
	ctx, cancel := context.WithCancelCause(context.Background())
	p := &attemptPreparation{
		jobID:     jobID,
		runID:     job.RunID,
		token:     r.nextPreparationToken(),
		job:       job,
		rj:        &RunnerJob{Data: job, ID: jobID},
		workKey:   preparationWorkKey(job),
		transfers: transfers,
		bulk:      jobHasBulkTransfers(job),
		ctx:       ctx,
		cancel:    cancel,
		phase:     phase,
	}
	// Record the custody epoch before the wait starts: any terminal handoff
	// after this point makes the custody this worker establishes stale.
	p.custodyEpoch = r.postJobEpoch(job)
	if !r.state.BeginPreparing(jobID, PreparingJobState{
		RunID: job.RunID, Token: p.token, Phase: phase, Since: r.now().Unix(), WorkDir: p.workKey,
	}) {
		cancel(nil)
		return false
	}
	r.setPreparationWaitReason(jobID, preparationPendingReason(phase))
	r.preparations[jobID] = p
	oplog.LogJob("job.preparing", jobID, "", oplog.WithDetailf("run_id=%d transfers=%t", job.RunID, transfers))
	r.startPreparationWorker(p, modeStage)
	return true
}

func (r *Runner) startPreparationWorker(p *attemptPreparation, mode preparationMode) {
	done := make(chan struct{})
	p.done = done
	switch mode {
	case modeRecheck:
		p.setPhase(PreparationPhaseCustody)
	case modeDiscard:
		p.setPhase(preparationPhaseDiscard)
	}
	go r.runPreparation(p, done, mode)
}

// wakeScheduler asks the main loop to tick without waiting for its ticker.
func (r *Runner) wakeScheduler() {
	select {
	case r.preparationWake <- struct{}{}:
	default:
	}
}

// runPreparation is one preparation worker. It publishes its result on p
// before closing done and never touches loop-owned state.
func (r *Runner) runPreparation(p *attemptPreparation, done chan<- struct{}, mode preparationMode) {
	var res preparationResult
	defer r.wakeScheduler()
	defer close(done)
	defer func() {
		p.mu.Lock()
		p.result = res
		p.mu.Unlock()
	}()
	if mode == modeDiscard {
		removePerJobSourceDir(p.jobID, p.runID)
		return
	}
	if r.PostJobManager != nil {
		// Custody waits take no context; a cancelled worker blocked here has
		// touched nothing and refuses to stage once the wait returns.
		if err := r.waitForPostJobCustody(p.rj, p.job.Dir); err != nil {
			res.custodyErr = err
			return
		}
	}
	if mode == modeRecheck {
		return
	}
	if !p.enterStaging() {
		res.interrupted = true
		return
	}
	r.state.SetPreparingPhase(p.jobID, p.token, PreparationPhaseStaging, preparationPendingReason(PreparationPhaseStaging))
	started := time.Now()
	res.inputs, res.failure = r.prepareAttemptInputsBounded(p.ctx, p.jobID, p.job)
	res.stagedFor = time.Since(started)
	if p.ctx.Err() != nil {
		// Whatever a cancelled transfer returned — an error or a late
		// success — is not evidence about the attempt's inputs.
		res.interrupted = true
	}
}

// collectPreparations fences withdrawn preparations and integrates finished
// workers. It runs on the loop at the top of every tick.
func (r *Runner) collectPreparations() {
	if len(r.preparations) == 0 {
		return
	}
	changed := false
	for jobID, p := range r.preparations {
		if !p.fenced {
			if reason := r.preparationFenceReason(p); reason != "" {
				r.fencePreparation(p, reason)
				changed = true
			}
		}
		if !p.workerDone() {
			continue
		}
		if p.fenced {
			stagedTree := p.recheck || p.currentPhase() != PreparationPhaseCustody
			if !p.discarding && stagedTree && p.runID > 0 && usesIsolatedSource(p.job) {
				// Release what the fenced attempt staged in its per-job root.
				// The generation fence refuses if a successor owns the root;
				// the entry keeps the job's slot until the release ends.
				p.discarding = true
				r.startPreparationWorker(p, modeDiscard)
				continue
			}
			delete(r.preparations, jobID)
			changed = true
			continue
		}
		if p.ready {
			if r.PostJobManager != nil && !r.restartRequested {
				if epoch := r.postJobEpoch(p.job); epoch != p.custodyEpoch && !r.postJobFinalizationPending(p.job) {
					// A terminal attempt in this workdir was handed to
					// publication after custody was established; wait for
					// it again before the staged attempt may start.
					p.custodyEpoch = epoch
					p.ready = false
					p.recheck = true
					r.state.SetPreparingPhase(jobID, p.token, PreparationPhaseCustody, preparationPendingReason(PreparationPhaseCustody))
					r.startPreparationWorker(p, modeRecheck)
					changed = true
				}
			}
			continue
		}
		changed = true
		r.integratePreparation(p, p.takeResult())
	}
	if changed {
		r.saveState()
	}
}

func (r *Runner) integratePreparation(p *attemptPreparation, res preparationResult) {
	jobID := p.jobID
	paths := NewJobPaths(r.logDir, jobID)
	switch {
	case res.interrupted:
		r.endPreparation(p)
		r.state.SetPendingReason(jobID, stagingInterruptedReason)
		oplog.LogJob("job.preparation_interrupted", jobID, "", oplog.WithDetailf("run_id=%d", p.runID))
	case res.custodyErr != nil:
		r.endPreparation(p)
		r.state.RequeuePendingWithReason(jobID, postJobCustodyGateReason(res.custodyErr))
	case res.failure != nil:
		r.endPreparation(p)
		if r.applyStageFailure(p.job, paths, res.failure, stagingEvidence{bytes: res.inputs.stagedBytes, duration: res.inputs.needStagingFor}) == errRequeue {
			r.state.RequeuePendingWithReason(jobID, retryableStagingReason(res.failure))
		}
	default:
		if !p.recheck {
			if failure := r.commitPreparedInputs(p.job, res.inputs); failure != nil {
				r.endPreparation(p)
				_ = r.applyStageFailure(p.job, paths, failure)
				return
			}
			p.inputs, p.stagedFor = res.inputs, res.stagedFor
			oplog.LogJob("job.inputs_staged", jobID, "", oplog.WithDetailf("run_id=%d staged_for=%s", p.runID, res.stagedFor.Round(time.Millisecond)), oplog.WithDuration(res.stagedFor))
		}
		p.recheck = false
		p.ready = true
		p.setPhase(PreparationPhaseReady)
		r.state.SetPreparingPhase(jobID, p.token, PreparationPhaseReady, inputsReadyReason)
	}
}

// preparationFenceReason reports why p no longer owns its attempt, or "".
// An unreadable descriptor is not evidence of replacement.
func (r *Runner) preparationFenceReason(p *attemptPreparation) string {
	rec, ok := r.state.PreparingRecord(p.jobID)
	if !ok || rec.Token != p.token {
		return "a cancel or replacement command withdrew the preparation"
	}
	if !r.state.IsPending(p.jobID) {
		return "the attempt is no longer queued"
	}
	job, err := ReadJobFile(r.queueDir, p.jobID)
	if err != nil {
		if os.IsNotExist(err) {
			return "the queue descriptor was removed"
		}
		return ""
	}
	if job.RunID != p.runID {
		return fmt.Sprintf("replaced by run %d", job.RunID)
	}
	return ""
}

// fencePreparation cancels p's worker and makes its eventual result void.
// The entry stays until the worker returns, so the job's successor cannot
// stage while the old worker may still write.
func (r *Runner) fencePreparation(p *attemptPreparation, reason string) {
	p.fenced = true
	p.ready = false
	p.cancel(errPreparationFenced)
	r.state.EndPreparing(p.jobID, p.token)
	oplog.LogJob("job.preparation_fenced", p.jobID, "", oplog.WithDetailf("run_id=%d %s", p.runID, reason))
}

func (r *Runner) endPreparation(p *attemptPreparation) {
	if r.preparations[p.jobID] == p {
		delete(r.preparations, p.jobID)
	}
	r.state.EndPreparing(p.jobID, p.token)
	p.cancel(nil)
}

func (r *Runner) dropPreparation(jobID int64) {
	if p := r.preparations[jobID]; p != nil {
		r.endPreparation(p)
	}
}

// interruptPreparations cancels every preparation that may still start or
// continue a transfer. Staged (ready) attempts and custody rechecks have no
// transfer left to cancel.
func (r *Runner) interruptPreparations(cause error) {
	for _, p := range r.preparations {
		if p.fenced || p.ready || p.recheck {
			continue
		}
		p.cancel(cause)
	}
}

// preparationWorkersBusy reports whether a worker may still be writing
// staged inputs or releasing a per-job tree. Callers interrupt preparations
// first, so a worker still in its custody wait can no longer start writing.
func (r *Runner) preparationWorkersBusy() bool {
	for _, p := range r.preparations {
		if p.workerDone() {
			continue
		}
		switch p.currentPhase() {
		case PreparationPhaseStaging, preparationPhaseDiscard:
			return true
		}
	}
	return false
}

// stopAsyncStarts ends the loop's asynchronous start work before the runner
// exits: preparations are cancelled and every worker that may be writing is
// joined (a worker still in a custody wait has written nothing and is left
// behind), launch goroutines are joined so no reserved attempt is left in
// setup, and the attempts stay pending without preparation records.
func (r *Runner) stopAsyncStarts() {
	r.interruptPreparations(errRunnerStopping)
	for _, p := range r.preparations {
		if p.workerDone() {
			continue
		}
		switch p.currentPhase() {
		case PreparationPhaseStaging, preparationPhaseDiscard:
			awaitPreparationWorker(p)
		}
	}
	if r.state != nil {
		for jobID, p := range r.preparations {
			r.state.EndPreparing(jobID, p.token)
			if !p.fenced {
				r.state.SetPendingReason(jobID, stoppedBeforeStartReason)
			}
		}
	}
	clear(r.preparations)
	r.launchWG.Wait()
	if r.state != nil {
		r.saveState()
	}
}

// stopPreparationsForHandover cancels and joins every preparation before
// transferring the pending queue to a successor. Even a ready preparation
// must be cleared: the handover flag prevents it from launching here.
func (r *Runner) stopPreparationsForHandover() {
	for _, p := range r.preparations {
		p.cancel(errRunnerStopping)
	}
	for _, p := range r.preparations {
		if !p.workerDone() {
			awaitPreparationWorker(p)
		}
	}
	for jobID, p := range r.preparations {
		if r.state != nil {
			r.state.EndPreparing(jobID, p.token)
			if !p.fenced {
				r.state.SetPendingReason(jobID, stoppedBeforeStartReason)
			}
		}
		delete(r.preparations, jobID)
	}
	r.launchWG.Wait()
	if r.state != nil {
		r.saveState()
	}
}

// awaitPreparationWorker joins a cancelled worker. The hooks' context
// contract makes this prompt; a hook that ignores cancellation delays exit
// rather than surviving it.
func awaitPreparationWorker(p *attemptPreparation) {
	for {
		select {
		case <-p.done:
			return
		case <-time.After(10 * time.Second):
			slog.Warn("waiting for a cancelled input preparation to return", "component", "runner", "job_id", p.jobID, "run_id", p.runID)
		}
	}
}

// unavailablePreparation rejects an attempt whose inputs this runner has no
// materializer for.
func (r *Runner) unavailablePreparation(job *opsqueue.CommandJob) *stageFailure {
	switch {
	case job.SourceManifest != nil && r.EnsureSourceManifestFromR2 == nil:
		return &stageFailure{
			reason: db.FailureReasonPinnedSourceUnavailable,
			detail: fmt.Sprintf("pinned_source_unavailable: source_manifest=%s but the runner has no manifest materializer", job.SourceManifest.SHA256),
		}
	case job.SourceManifest == nil && job.SourceR2Key != "" && r.EnsureSourceFromR2 == nil:
		return &stageFailure{
			reason: db.FailureReasonR2IsolatedSourceUnavailable,
			detail: fmt.Sprintf("r2_isolated_source_unavailable: SourceR2Key=%s but the runner has no EnsureSourceFromR2 hook", job.SourceR2Key),
		}
	case len(job.ArtifactNeeds) > 0 && r.EnsureArtifactNeedsFromR2 == nil:
		return &stageFailure{
			reason: db.FailureReasonArtifactStageFailed,
			detail: "artifact staging unavailable: runner has no R2 artifact materializer",
		}
	case len(job.Payloads) > 0 && r.EnsurePayloadsFromR2 == nil:
		return &stageFailure{
			reason: db.FailureReasonArtifactStageFailed,
			detail: "payload staging unavailable: runner has no R2 payload materializer",
		}
	}
	return nil
}

func sourceStageFailure(err error, reason, token string) *stageFailure {
	if isRetryablePreflight(err) {
		return &stageFailure{retryable: true, detail: err.Error()}
	}
	return &stageFailure{reason: reason, detail: fmt.Sprintf("%s: %v", token, err)}
}

// prepareAttemptInputsBounded gives all synchronous and worker staging paths the same explicit deadline.
var attemptStagingTimeout = inventory.DefaultStagingTimeout

func (r *Runner) prepareAttemptInputsBounded(ctx context.Context, jobID int64, job *opsqueue.CommandJob) (preparedInputs, *stageFailure) {
	stageCtx, cancel := context.WithTimeout(ctx, attemptStagingTimeout)
	inputs, failure := r.prepareAttemptInputs(stageCtx, jobID, job)
	stageErr := stageCtx.Err()
	cancel()
	if errors.Is(stageErr, context.DeadlineExceeded) && ctx.Err() == nil {
		return inputs, &stageFailure{reason: db.FailureReasonStagingTimeout, detail: fmt.Sprintf("input staging exceeded %s", attemptStagingTimeout)}
	}
	return inputs, failure
}

func stagedArtifactNeedBytes(root string, needs []opsqueue.ArtifactNeed) int64 {
	if root == "" || len(needs) == 0 {
		return 0
	}
	seen := make(map[string]struct{})
	var total int64
	for _, need := range needs {
		rel := filepath.Clean(need.Path)
		if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
			continue
		}
		path := filepath.Join(root, rel)
		_ = filepath.WalkDir(path, func(path string, entry os.DirEntry, err error) error {
			if err != nil {
				return nil
			}
			if entry.IsDir() {
				return nil
			}
			info, err := entry.Info()
			if err != nil || !info.Mode().IsRegular() {
				return nil
			}
			if _, ok := seen[path]; !ok {
				seen[path] = struct{}{}
				total += info.Size()
			}
			return nil
		})
	}
	return total
}

// prepareAttemptInputs materializes one attempt's inputs. Pinned jobs
// materialize and verify their complete submit-time source closure; legacy
// Layer D jobs materialize one content-addressed tarball. Both run from
// per-job directories admitted to this attempt's runtime generation and
// bypass the shared-tree marker. Artifact needs land in the actual runtime
// directory, then payloads in the job's owner-private payload directory. It
// writes nothing outside those destinations; a successful result is committed
// on the loop by commitPreparedInputs.
func (r *Runner) prepareAttemptInputs(ctx context.Context, jobID int64, job *opsqueue.CommandJob) (preparedInputs, *stageFailure) {
	inputs := preparedInputs{runDir: expandJobDir(job.Dir)}
	if failure := r.unavailablePreparation(job); failure != nil {
		return inputs, failure
	}
	switch {
	case job.SourceManifest != nil:
		// The per-job root is admitted to this attempt's generation under the
		// job's generation fence before materialization, so neither an older
		// attempt's cleanup nor another preparation can interleave.
		perJobRoot := perJobSourceDir(jobID)
		manifestDir := ""
		err := PrepareRuntimeGeneration(jobID, job.RunID, func() error {
			var prepareErr error
			manifestDir, prepareErr = r.EnsureSourceManifestFromR2(ctx, jobID, *job.SourceManifest, perJobRoot)
			return prepareErr
		})
		if err != nil {
			return inputs, sourceStageFailure(err, db.FailureReasonPinnedSourceFetchFailed, "pinned_source_fetch_failed")
		}
		inputs.runDir = manifestDir
		inputs.sourceExecution = &SourceExecutionMetadata{
			DispatchMode:     "pinned_inventory_manifest",
			IdentityKind:     "source_manifest_v2",
			DispatchedSHA256: job.SourceManifest.SHA256,
			VerifiedSHA256:   job.SourceManifest.SHA256,
			Verification:     "verified",
			VerifiedAt:       r.now().Unix(),
			AgentVersion:     r.AgentVersion,
			RootCount:        len(job.SourceManifest.Roots),
		}
	case job.SourceR2Key != "":
		perJobDir := perJobSourceDir(jobID)
		err := PrepareRuntimeGeneration(jobID, job.RunID, func() error {
			return r.EnsureSourceFromR2(ctx, jobID, job.SourceR2Key, perJobDir)
		})
		if err != nil {
			return inputs, sourceStageFailure(err, db.FailureReasonR2IsolatedSourceFetchFailed, "r2_isolated_source_fetch_failed")
		}
		inputs.runDir = perJobDir
		inputs.sourceExecution = &SourceExecutionMetadata{
			DispatchMode:     "legacy_r2_tarball",
			IdentityKind:     "canonical_tar_sha256",
			DispatchedSHA256: job.SourceSHA,
			Verification:     "legacy-unverifiable",
			AgentVersion:     r.AgentVersion,
			RootCount:        1,
		}
	case job.SourceSHA != "":
		// Preflight (Layer A+C): per-job source provenance check. Runs
		// before startTime is stamped so a rejection isn't recorded as a
		// 0-second "completed" attempt.
		markerSHA, err := srcsync.ReadSourceMarkerForJob(inputs.runDir, jobID)
		if err != nil {
			return inputs, &stageFailure{
				reason: db.FailureReasonSourceProvenanceMismatch,
				detail: fmt.Sprintf("source_provenance_mismatch: expected=%s, marker unreadable in %s (%v)", job.SourceSHA, inputs.runDir, err),
			}
		}
		if markerSHA != job.SourceSHA {
			return inputs, &stageFailure{
				reason: db.FailureReasonSourceProvenanceMismatch,
				detail: fmt.Sprintf("source_provenance_mismatch: expected=%s, marker=%s", job.SourceSHA, markerSHA),
			}
		}
		inputs.sourceExecution = &SourceExecutionMetadata{
			DispatchMode:     "live_rsync_marker",
			IdentityKind:     "canonical_tar_sha256",
			DispatchedSHA256: job.SourceSHA,
			VerifiedSHA256:   markerSHA,
			Verification:     "verified",
			VerifiedAt:       r.now().Unix(),
			AgentVersion:     r.AgentVersion,
			RootCount:        1,
		}
	}

	// Identities are scoped to this attempt's actual runtime directory, which
	// for isolated sources is the per-job tree just materialized: a shared
	// job.Dir may belong to a concurrent shared-tree job's attempt.
	if err := ResetStagedInputIdentities(inputs.runDir); err != nil {
		return inputs, &stageFailure{reason: db.FailureReasonArtifactStageFailed, detail: fmt.Sprintf("reset staged input identities: %v", err)}
	}

	if len(job.ArtifactNeeds) > 0 {
		started := time.Now()
		err := r.EnsureArtifactNeedsFromR2(ctx, jobID, inputs.runDir, job.ArtifactNeeds)
		inputs.needStagingFor = time.Since(started)
		inputs.stagedBytes = stagedArtifactNeedBytes(inputs.runDir, job.ArtifactNeeds)
		if err != nil {
			return inputs, &stageFailure{reason: db.FailureReasonArtifactStageFailed, detail: fmt.Sprintf("artifact staging failed: %v", err)}
		}
		needPaths := make([]string, 0, len(job.ArtifactNeeds))
		for _, need := range job.ArtifactNeeds {
			needPaths = append(needPaths, need.Path)
		}
		if err := RecordStagedInputPaths(inputs.runDir, needPaths); err != nil {
			return inputs, &stageFailure{reason: db.FailureReasonArtifactStageFailed, detail: fmt.Sprintf("record staged artifact identities: %v", err)}
		}
		inputs.artifactNeedsStaged = true
	}

	if len(job.Payloads) > 0 {
		stagedDir, err := r.EnsurePayloadsFromR2(ctx, jobID, job.Payloads)
		if err != nil {
			return inputs, &stageFailure{reason: db.FailureReasonArtifactStageFailed, detail: fmt.Sprintf("payload staging failed: %v", err)}
		}
		inputs.payloadDir = stagedDir
		if stagedDir != "" {
			if rel, relErr := filepath.Rel(inputs.runDir, stagedDir); relErr == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				if err := RecordStagedInputPaths(inputs.runDir, []string{rel}); err != nil {
					return inputs, &stageFailure{reason: db.FailureReasonArtifactStageFailed, detail: fmt.Sprintf("record staged payload identities: %v", err)}
				}
			}
		}
	}
	return inputs, nil
}

// commitPreparedInputs publishes the host-wide evidence a successful
// preparation implies — the satisfied markers of staged artifact needs. It
// runs on the loop only for an unfenced attempt, so a cancelled or replaced
// preparer can never publish them.
func (r *Runner) commitPreparedInputs(job *opsqueue.CommandJob, inputs preparedInputs) *stageFailure {
	if !inputs.artifactNeedsStaged {
		return nil
	}
	if err := writeArtifactNeedSatisfiedMarkers(r.logDir, job.ArtifactNeeds); err != nil {
		return &stageFailure{reason: db.FailureReasonArtifactStageFailed, detail: fmt.Sprintf("artifact marker write failed: %v", err)}
	}
	return nil
}

// applyStageFailure closes a failed preparation: a retryable failure keeps
// the accepted attempt (errRequeue); any other failure is a preflight
// rejection carrying the real reason, never an execution outcome.
type stagingEvidence struct {
	bytes    int64
	duration time.Duration
}

func (r *Runner) applyStageFailure(job *opsqueue.CommandJob, paths JobPaths, failure *stageFailure, evidence ...stagingEvidence) error {
	if failure.retryable {
		slog.Info("retryable input preparation failure; attempt stays queued",
			"component", "runner", "job_id", job.ID, "run_id", job.RunID, "error", failure.detail)
		return errRequeue
	}
	return r.rejectPreflight(job, paths, failure.reason, failure.detail, evidence...)
}

func retryableStagingReason(failure *stageFailure) string {
	return "staging gate: retrying after a transient preparation failure: " + failure.detail
}
