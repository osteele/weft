package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

const staleLogSnapshotAge = 6 * time.Hour

// bgWorkManager manages background post-job goroutines (uploads) and tracks
// the set of workdirs touched during a campaign for end-of-campaign cleanup.
// It also provides a barrier for benchmark jobs that need a quiescent system.
//
// A rental attempt's exact-attempt tree belongs to that attempt alone, so it
// is released as soon as its publication finishes and no reader holds it
// (releaseAttemptTree). Workdirs outside any attempt tree keep the deferred
// CleanupWorkdirs() removal, so a later job cannot race a per-job cleanup of a
// shared source tree.
type bgWorkManager struct {
	wg                      sync.WaitGroup
	mu                      sync.Mutex
	cond                    *sync.Cond
	uploadCond              *sync.Cond
	errors                  []bgWorkError
	summaries               map[int64]runner.JobCompletionSummary
	workdirs                map[string]struct{} // resolved absolute paths touched this campaign
	pendingUploadsByWorkdir map[string]int
	skipDeletion            bool
	queue                   []*queuedPostJobWork
	active                  map[string]*queuedPostJobWork
	known                   map[string]*queuedPostJobWork
	// parked chains failed a publication pass (or recovered with unknown
	// custody) and await retry. They stay known (so recovery cannot start a
	// duplicate chain) and count toward retained bytes, but hold no worker,
	// queue slot, or wait-group slot. A parked chain still holds its
	// same-workdir fence until complete custody is durably recorded.
	parked map[string]*queuedPostJobWork
	// unknownOwnershipFences counts durable publication records whose
	// workdir could not be determined. Each fences every workdir: unknown
	// ownership never admits same-workdir reuse.
	unknownOwnershipFences int
	// unreadableFences maps a workdir named by a durable publication record
	// that cannot be recovered to the recovery cause. Unlike m.errors, the
	// mapping survives Barrier's diagnostic drain, so admission to that
	// directory stays refused until an operator repairs or reconciles the
	// record; the record itself is never modified, quarantined, or removed.
	unreadableFences map[string]error
	// Physical uncertainty cannot be cleared by publication or reader release.
	physicalFences map[string]struct{}
	physicalJobs   map[int64]struct{}
	withheldJobs   map[int64]struct{}
	// attemptRoots are the exact-attempt trees of rental jobs seen this
	// campaign (attemptTreeRoot). Each is removed as one unit once its
	// readers release it, and at the latest by CleanupWorkdirs.
	attemptRoots map[string]struct{}
	// unreadableJobFences maps the logical job named by an unrecoverable
	// durable publication record to the recovery cause. The runner's
	// artifact manifest is job-scoped, so the same-job publication gate
	// (WaitForJobPublication) refuses that job until an operator acts.
	unreadableJobFences map[int64]error
	// unknownJobFences counts unrecoverable records whose workdir is known
	// but whose job is not; they refuse every job at the same-job gate.
	unknownJobFences int
	// treeReleaseDescriptors maps an exact-attempt tree whose publication
	// committed but whose removal has not yet succeeded to the durable
	// publication descriptor that records that cleanup intent
	// (TreeReleasePending). The descriptor is removed only after the tree
	// is confirmed gone, so a restart recovers exactly this attempt's
	// cleanup and nothing else.
	treeReleaseDescriptors map[string]string
	queueCapacity          int
	workerLimit            int
	maxRetainedBytes       int64
	closed                 bool
	state                  *publicationState
	descriptorDir          string
	stageRunner            func(*queuedPostJobWork) bool
	// Only persistent inventory hosts retain failed publication for replay;
	// rental data cannot survive instance teardown.
	retainIncompletePublication bool
	// sourceHolds pairs every publication fence in pendingUploadsByWorkdir
	// with its source-replacement hold (see registerUploadLocked).
	sourceHolds map[string][]func()
}

const (
	defaultPublicationWorkers       = 1
	defaultPublicationQueueCapacity = 16
)

type publicationStage int

const (
	publicationDiagnostics publicationStage = iota
	publicationRequiredArtifacts
	publicationConventionOutputs
	publicationFinalize
)

func (s publicationStage) String() string {
	switch s {
	case publicationDiagnostics:
		return "diagnostic_results"
	case publicationRequiredArtifacts:
		return "required_artifact"
	case publicationConventionOutputs:
		return "convention_output"
	case publicationFinalize:
		return "maintenance"
	default:
		return "unknown"
	}
}

type queuedPostJobWork struct {
	pw             postJobWork
	stage          publicationStage
	enqueuedAt     time.Time
	startedAt      time.Time
	estimatedBytes *int64
	retainedBytes  *int64
	workdirBytes   *int64
	snapshotBytes  *int64
	resultsUpload  runner.UploadSummary
	artifactResult runner.OutputUploadResult
	outputResult   runner.OutputUploadResult
	report         runner.PublicationReport
	// barrierDir is the workdir registered with the same-workdir barrier, or
	// empty when the chain no longer reads the runtime working directory.
	barrierDir string
	// parked marks a chain whose pass ended without durable publication.
	parked bool
	// custodyDurable reports that pw's custody is complete and recorded
	// durably (a persisted descriptor names it, or its complete custody
	// record was adopted on recovery).
	custodyDurable bool
	// custodyUnknown is set when the attempt's custody state could not be
	// established. Such a chain never publishes from any source: it stays
	// parked behind its original workdir fence and is never persisted over.
	custodyUnknown error
	// descriptorCustody is the custody directory the recovered descriptor
	// named, kept while custody is unknown.
	descriptorCustody string
	// pendingRelease lists original sources handed to custody but not yet
	// released because the descriptor naming custody is not yet durable.
	pendingRelease []string
	// publicationDetail is reported as the facets' detail.
	publicationDetail string
	// retainedReason names the failures that parked the chain.
	retainedReason string
	// cleanupPending marks cleanup-only retry debt after a terminal publication
	// report committed. Only the attempt's runtime generation waits for removal.
	// Recovery resumes at finalization without changing the ready or failed
	// publication state or repeating transfers.
	cleanupPending bool
	// cleanupAttempts counts failed removals of that generation, one per
	// release, restart, or same-attempt recovery; nothing retries on a timer.
	cleanupAttempts int
	// treeReleasePending marks a committed publication whose exact-attempt
	// tree (pw.attemptRoot) still awaits removal. It is persisted before any
	// release is attempted and cleared only by removing the descriptor once
	// the tree is gone.
	treeReleasePending bool
}

func (w *queuedPostJobWork) key() string {
	return publicationKey(w.pw.jobID, w.pw.runID)
}

// publicationSnapshot is embedded in agent heartbeats and maintenance reports.
// Pointer-valued byte fields preserve unknown separately from measured zero.
type publicationSnapshot struct {
	QueuedItems        int    `json:"queued_items"`
	QueuedBytes        *int64 `json:"queued_bytes,omitempty"`
	InflightItems      int    `json:"inflight_items"`
	InflightBytes      *int64 `json:"inflight_bytes,omitempty"`
	OldestQueuedAtUnix int64  `json:"oldest_queued_at_unix,omitempty"`
	RetainedBytes      *int64 `json:"retained_bytes,omitempty"`
	WorkerLimit        int    `json:"worker_limit"`
	WorkersBusy        int    `json:"workers_busy"`
	LastProgressAtUnix int64  `json:"last_progress_at_unix,omitempty"`
}

type publicationState struct {
	mu       sync.RWMutex
	snapshot publicationSnapshot
}

// Version 2 added retained custody (source_dir, custody_dir, manifest_path).
// Version 3 names version-2 custody: a mirror of every logical payload source
// plus durable logs. Version 4 persists exact recovered output cutoffs and
// explicit skip-attribution decisions. Versions 1 through 3 are still
// recovered; older agents reject version 4 rather than replaying it without
// the required output fence. Version 5 adds the cleanup-only retry debt: a
// publication whose transfers all committed but whose per-job runtime
// generation could not yet be removed. The debt never rewinds committed
// readiness; recovery resumes at finalization in cleanup-only mode. Version
// 6 records the rental exact-attempt tree (attempt_root) and its durable
// cleanup intent (tree_release_pending): once a publication commits, only
// that attempt's tree is released, across agent restarts, and the record is
// removed only after the tree is confirmed gone. Older agents reject version
// 6 rather than replaying it without the tree identity.
const publicationDescriptorVersion = 6

type publicationDescriptor struct {
	Version                 int                 `json:"version"`
	Stage                   publicationStage    `json:"stage"`
	R2Bucket                string              `json:"r2_bucket"`
	InstanceID              int64               `json:"instance_id,omitempty"`
	JobID                   int64               `json:"job_id"`
	RunID                   int64               `json:"run_id"`
	ExitCode                int                 `json:"exit_code"`
	WorkDir                 string              `json:"work_dir"`
	LogSnapshot             string              `json:"log_snapshot"`
	DiskPath                string              `json:"disk_path,omitempty"`
	Phase                   string              `json:"phase,omitempty"`
	UploadStartedUnix       int64               `json:"upload_started_unix,omitempty"`
	OutputWindowStartUnix   int64               `json:"output_window_start_unix,omitempty"`
	OutputWindowEndUnix     int64               `json:"output_window_end_unix,omitempty"`
	OutputWindowEndUnixNano int64               `json:"output_window_end_unix_nano,omitempty"`
	SkipOutputs             bool                `json:"skip_outputs,omitempty"`
	OutputDirs              []string            `json:"output_dirs,omitempty"`
	OutputFiles             []runner.OutputFile `json:"output_files,omitempty"`
	CleanupDir              string              `json:"cleanup_dir,omitempty"`
	// CleanupPending records the cleanup-only retry debt: publication
	// committed, and only the attempt's runtime generation remains to remove.
	// RetainedReason names the latest refusal or failure.
	CleanupPending  bool `json:"cleanup_pending,omitempty"`
	CleanupAttempts int  `json:"cleanup_attempts,omitempty"`
	// AttemptRoot is the rental exact-attempt tree the attempt ran in.
	// TreeReleasePending records that publication committed and only the
	// tree's removal remains.
	AttemptRoot        string                    `json:"attempt_root,omitempty"`
	TreeReleasePending bool                      `json:"tree_release_pending,omitempty"`
	SourceDir          string                    `json:"source_dir,omitempty"`
	CustodyDir         string                    `json:"custody_dir,omitempty"`
	ManifestPath       string                    `json:"manifest_path,omitempty"`
	RetainedReason     string                    `json:"retained_reason,omitempty"`
	EnqueuedAtUnix     int64                     `json:"enqueued_at_unix"`
	ResultsUpload      runner.UploadSummary      `json:"results_upload,omitempty"`
	ArtifactResult     runner.OutputUploadResult `json:"artifact_result,omitempty"`
	OutputResult       runner.OutputUploadResult `json:"output_result,omitempty"`
	Report             runner.PublicationReport  `json:"report,omitempty"`
}

func (s *publicationState) set(snapshot publicationSnapshot) {
	if s == nil {
		return
	}
	s.mu.Lock()
	s.snapshot = snapshot
	s.mu.Unlock()
}

func (s *publicationState) get() publicationSnapshot {
	if s == nil {
		return publicationSnapshot{}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot
}

func publicationDescriptorDir(scope string) string {
	if strings.TrimSpace(scope) == "" {
		return ""
	}
	scope = filepath.Base(strings.TrimSpace(scope))
	if scope == "." || scope == string(filepath.Separator) {
		return ""
	}
	root := publicationDescriptorRoot()
	if root == "" {
		return ""
	}
	return filepath.Join(root, scope)
}

func (m *bgWorkManager) descriptorPath(work *queuedPostJobWork) string {
	if m == nil || m.descriptorDir == "" || work == nil {
		return ""
	}
	return filepath.Join(m.descriptorDir, fmt.Sprintf("%d-%d.json", work.pw.jobID, work.pw.runID))
}

func descriptorForWork(work *queuedPostJobWork) publicationDescriptor {
	pw := work.pw
	return publicationDescriptor{
		Version:                 publicationDescriptorVersion,
		Stage:                   work.stage,
		R2Bucket:                pw.r2Bucket,
		InstanceID:              pw.instanceID,
		JobID:                   pw.jobID,
		RunID:                   pw.runID,
		ExitCode:                pw.exitCode,
		WorkDir:                 pw.workDir,
		LogSnapshot:             pw.logSnapshot,
		DiskPath:                pw.diskPath,
		Phase:                   pw.phase,
		UploadStartedUnix:       pw.uploadStartedUnix,
		OutputWindowStartUnix:   pw.outputWindowStartUnix,
		OutputWindowEndUnix:     pw.outputWindowEndUnix,
		OutputWindowEndUnixNano: pw.outputWindowEndUnixNano,
		SkipOutputs:             pw.skipOutputs,
		OutputDirs:              append([]string(nil), pw.outputDirs...),
		OutputFiles:             append([]runner.OutputFile(nil), pw.outputFiles...),
		CleanupDir:              pw.cleanupDir,
		CleanupPending:          work.cleanupPending,
		CleanupAttempts:         work.cleanupAttempts,
		AttemptRoot:             pw.attemptRoot,
		TreeReleasePending:      work.treeReleasePending,
		SourceDir:               pw.sourceDir,
		CustodyDir:              pw.custodyDir,
		ManifestPath:            pw.manifestPath,
		RetainedReason:          work.retainedReason,
		EnqueuedAtUnix:          work.enqueuedAt.Unix(),
		ResultsUpload:           work.resultsUpload,
		ArtifactResult:          work.artifactResult,
		OutputResult:            work.outputResult,
		Report:                  work.report,
	}
}

// workFromDescriptor rebuilds a chain from its durable descriptor. custody is
// the attempt's retained-custody path. Complete custody is adopted whether or
// not the descriptor names it yet (a crash may have interrupted the
// descriptor update after the custody record was published). Custody the
// descriptor names but that is missing or invalid, or a custody directory
// without a valid record, leaves the chain's custody unknown: the caller
// parks it behind its original workdir fence and it never publishes from the
// reusable original. The chain resumes at the earliest stage whose transfer
// did not commit.
func workFromDescriptor(d publicationDescriptor, custody string) *queuedPostJobWork {
	enqueuedAt := time.Unix(d.EnqueuedAtUnix, 0)
	if d.EnqueuedAtUnix <= 0 {
		enqueuedAt = time.Now()
	}
	pw := postJobWork{
		r2Bucket:                d.R2Bucket,
		instanceID:              d.InstanceID,
		jobID:                   d.JobID,
		runID:                   d.RunID,
		exitCode:                d.ExitCode,
		workDir:                 d.WorkDir,
		logSnapshot:             d.LogSnapshot,
		diskPath:                d.DiskPath,
		phase:                   d.Phase,
		uploadStartedUnix:       d.UploadStartedUnix,
		outputWindowStartUnix:   d.OutputWindowStartUnix,
		outputWindowEndUnix:     d.OutputWindowEndUnix,
		outputWindowEndUnixNano: d.OutputWindowEndUnixNano,
		skipOutputs:             d.SkipOutputs,
		outputDirs:              append([]string(nil), d.OutputDirs...),
		outputFiles:             append([]runner.OutputFile(nil), d.OutputFiles...),
		cleanupDir:              d.CleanupDir,
		attemptRoot:             recoveredAttemptRoot(d),
	}
	hydratePostJobAttempt(&pw)
	// Custody paths are re-derived from the validated custody record, never
	// trusted from the descriptor.
	candidate := pw
	adopted, custodyErr := loadPublicationCustody(custody, d.CustodyDir, &candidate)
	if custodyErr == nil && adopted && d.CustodyDir != "" {
		custodyErr = descriptorCustodyConsistent(d, candidate)
	}
	if custodyErr == nil && adopted {
		pw = candidate
		hydratePostJobAttempt(&pw)
	}
	work := &queuedPostJobWork{
		pw:                 pw,
		enqueuedAt:         enqueuedAt,
		resultsUpload:      d.ResultsUpload,
		artifactResult:     d.ArtifactResult,
		outputResult:       d.OutputResult,
		report:             d.Report,
		retainedReason:     d.RetainedReason,
		cleanupPending:     d.CleanupPending,
		cleanupAttempts:    d.CleanupAttempts,
		treeReleasePending: d.TreeReleasePending,
		custodyDurable:     custodyErr == nil && adopted,
	}
	if custodyErr != nil {
		work.custodyUnknown = custodyErr
		work.descriptorCustody = d.CustodyDir
	}
	stage := d.Stage
	if stage < publicationDiagnostics || stage > publicationFinalize {
		stage = publicationDiagnostics
	}
	work.stage = resumePublicationStage(work, stage)
	measurePublicationBytes(work)
	return work
}

// recoveredAttemptRoot returns the exact-attempt tree a durable descriptor
// names, or "" when it names none or a path that is not provably this
// attempt's own tree: an absolute directory whose basename binds the
// descriptor's job and run (cloud.AttemptDirName) and that contains the
// recorded workdir. A tree that cannot be proven is never released.
func recoveredAttemptRoot(d publicationDescriptor) string {
	root := strings.TrimSpace(d.AttemptRoot)
	if root == "" || d.JobID <= 0 || d.RunID <= 0 {
		return ""
	}
	root = filepath.Clean(runner.ExpandTilde(root))
	if !filepath.IsAbs(root) || root == filepath.Dir(root) || filepath.Base(root) != cloud.AttemptDirName(d.JobID, d.RunID) {
		return ""
	}
	if workDir := strings.TrimSpace(d.WorkDir); workDir != "" {
		workDir = filepath.Clean(runner.ExpandTilde(workDir))
		if workDir != root && !pathWithin(root, workDir) {
			return ""
		}
	}
	return root
}

// descriptorCustodyConsistent checks the custody paths a descriptor recorded
// against those derived from the adopted custody record.
func descriptorCustodyConsistent(d publicationDescriptor, pw postJobWork) error {
	if d.SourceDir != "" && filepath.Clean(d.SourceDir) != pw.sourceDir {
		return fmt.Errorf("descriptor source dir %s does not match custody source dir %s", d.SourceDir, pw.sourceDir)
	}
	if d.ManifestPath != "" && filepath.Clean(d.ManifestPath) != pw.manifestPath {
		return fmt.Errorf("descriptor manifest %s does not match custody manifest %s", d.ManifestPath, pw.manifestPath)
	}
	return nil
}

func hydratePostJobAttempt(pw *postJobWork) {
	if pw == nil || pw.logSnapshot == "" || pw.jobID <= 0 {
		return
	}
	rec, err := runner.ReadCompletionRecord(runner.NewJobPaths(pw.logSnapshot, pw.jobID))
	if err != nil || (pw.runID > 0 && rec.RunID > 0 && pw.runID != rec.RunID) {
		return
	}
	if pw.outputWindowEndUnix <= 0 {
		pw.outputWindowEndUnix = rec.EndTime
	}
	if len(pw.outputFiles) == 0 && len(rec.OutputFiles) > 0 {
		pw.outputFiles = append([]runner.OutputFile(nil), rec.OutputFiles...)
	}
	if len(pw.outputDirs) == 0 && len(rec.OutputDirs) > 0 {
		pw.outputDirs = append([]string(nil), rec.OutputDirs...)
	}
	if pw.workDir == "" {
		pw.workDir = rec.RuntimeWorkingDir
	}
}

func (m *bgWorkManager) persistPublicationDescriptorLocked(work *queuedPostJobWork) error {
	path := m.descriptorPath(work)
	if path == "" {
		return nil
	}
	if work.custodyUnknown != nil {
		// The existing descriptor is the only durable evidence of this
		// attempt's ownership; never replace it with a guess.
		return fmt.Errorf("custody unknown; publication descriptor left unchanged: %w", work.custodyUnknown)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(descriptorForWork(work), "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	// Synced and atomically renamed: original sources are released only
	// after the descriptor naming their custody is durable.
	return writeFileAtomic(path, data)
}

func (m *bgWorkManager) removePublicationDescriptorLocked(work *queuedPostJobWork) {
	path := m.descriptorPath(work)
	if path != "" {
		_ = os.Remove(path)
	}
}

func (m *bgWorkManager) recoverPublicationDescriptorsLocked() {
	if m.descriptorDir == "" {
		return
	}
	entries, err := os.ReadDir(m.descriptorDir)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			// Unknown ownership never admits same-workdir reuse.
			m.unknownOwnershipFences++
			m.errors = append(m.errors, bgWorkError{Op: "recover-publication",
				Err: fmt.Errorf("read publication descriptors; fencing every workdir: %w", err)})
		}
		return
	}
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".json") {
			continue
		}
		path := filepath.Join(m.descriptorDir, entry.Name())
		data, readErr := os.ReadFile(path)
		if readErr != nil {
			if confirmedAbsent(readErr) {
				continue // removed since the listing
			}
			m.fenceUnreadableDescriptorLocked(path, "", 0, readErr)
			continue
		}
		var d publicationDescriptor
		if parseErr := json.Unmarshal(data, &d); parseErr != nil || d.Version < 1 || d.Version > publicationDescriptorVersion || d.JobID <= 0 {
			if parseErr == nil {
				parseErr = fmt.Errorf("unsupported publication descriptor version %d", d.Version)
			}
			workDir := d.WorkDir
			if workDir == "" {
				workDir = descriptorWorkDirHint(data)
			}
			jobID := d.JobID
			if jobID <= 0 {
				jobID = descriptorJobIDHint(entry.Name(), workDir)
			}
			m.fenceUnreadableDescriptorLocked(path, workDir, jobID, parseErr)
			continue
		}
		if _, exists := m.known[publicationKey(d.JobID, d.RunID)]; exists {
			continue
		}
		if d.TreeReleasePending {
			// Publication committed before the restart; only this attempt's
			// exact-attempt tree remains to remove. Nothing is republished.
			// A tree the record names but cannot prove stays in place and
			// the record stays for an operator: unknown custody retains
			// bytes.
			root := recoveredAttemptRoot(d)
			if root == "" {
				if strings.TrimSpace(d.AttemptRoot) == "" {
					_ = os.Remove(path)
					continue
				}
				m.errors = append(m.errors, bgWorkError{JobID: d.JobID, Op: "recover-attempt-tree",
					Err: fmt.Errorf("publication descriptor %s names attempt tree %q that is not attempt %d/%d's own tree; retained", path, d.AttemptRoot, d.JobID, d.RunID)})
				continue
			}
			if m.attemptRoots == nil {
				m.attemptRoots = map[string]struct{}{}
			}
			m.attemptRoots[root] = struct{}{}
			if m.treeReleaseDescriptors == nil {
				m.treeReleaseDescriptors = map[string]string{}
			}
			m.treeReleaseDescriptors[root] = path
			continue
		}
		// Parked descriptors are requeued too: a restart is one bounded retry
		// of the unfinished publication, never of the command.
		work := workFromDescriptor(d, m.custodyPathFor(d.JobID, d.RunID))
		m.known[work.key()] = work
		work.barrierDir = publicationFence(work)
		m.registerUploadLocked(work.barrierDir)
		if work.custodyUnknown != nil {
			// Never publish from the reusable original when custody is
			// unknown: park behind the original workdir fence and report.
			work.parked = true
			m.parked[work.key()] = work
			m.errors = append(m.errors, bgWorkError{JobID: d.JobID, Op: "recover-publication-custody", Err: work.custodyUnknown})
			slog.Error("retained publication custody is unknown; chain parked behind its workdir fence",
				"job_id", d.JobID, "run_id", d.RunID, "work_dir", work.pw.workDir, "error", work.custodyUnknown)
			continue
		}
		m.queue = append(m.queue, work)
		m.wg.Add(1)
	}
}

// fenceUnreadableDescriptorLocked records a durable publication record that
// cannot be recovered and fences the workdir it names, or every workdir when
// that is unknown. The record is left in place for an operator.
func (m *bgWorkManager) fenceUnreadableDescriptorLocked(path, workDir string, jobID int64, cause error) {
	workDir = runner.ExpandTilde(strings.TrimSpace(workDir))
	scope := "every workdir"
	if workDir != "" && filepath.IsAbs(workDir) {
		m.registerUploadLocked(workDir)
		if _, exists := m.unreadableFences[workDir]; !exists {
			m.unreadableFences[workDir] = cause
		}
		// A waiter already parked on this directory must wake and observe
		// the refusal instead of sleeping behind a fence no worker will
		// release.
		m.uploadCond.Broadcast()
		scope = workDir
		// The record may own its job's job-scoped artifact manifest: fence
		// that job at the same-job publication gate, or every job when the
		// record no longer names one.
		if jobID > 0 {
			if m.unreadableJobFences == nil {
				m.unreadableJobFences = map[int64]error{}
			}
			if _, exists := m.unreadableJobFences[jobID]; !exists {
				m.unreadableJobFences[jobID] = cause
			}
		} else {
			m.unknownJobFences++
		}
	} else {
		m.unknownOwnershipFences++
	}
	err := fmt.Errorf("publication descriptor %s cannot be recovered; fencing %s: %w", path, scope, cause)
	m.errors = append(m.errors, bgWorkError{JobID: jobID, Op: "recover-publication", Err: err})
	slog.Error("unrecoverable publication descriptor", "path", path, "fence", scope, "error", cause)
}

// descriptorJobIDHint recovers the logical job an unparseable publication
// record belongs to from its file name (<job>-<run>.json, descriptorPath) or,
// failing that, from an exact-attempt workdir it names. Zero means unknown.
func descriptorJobIDHint(name, workDir string) int64 {
	var jobID, runID int64
	if n, err := fmt.Sscanf(strings.TrimSuffix(name, ".json"), "%d-%d", &jobID, &runID); err == nil && n == 2 && jobID > 0 {
		if fmt.Sprintf("%d-%d.json", jobID, runID) == name {
			return jobID
		}
	}
	workDir = strings.TrimSpace(workDir)
	if workDir == "" {
		return 0
	}
	parent := filepath.Base(filepath.Dir(filepath.Clean(runner.ExpandTilde(workDir))))
	jobID, runID = 0, 0
	if n, err := fmt.Sscanf(parent, "job-%d-run-%d", &jobID, &runID); err == nil && n == 2 && jobID > 0 && runID > 0 &&
		parent == cloud.AttemptDirName(jobID, runID) {
		return jobID
	}
	return 0
}

type bgWorkError struct {
	JobID int64
	Op    string
	Err   error
}

// postJobWork describes the background work to do after a job completes.
type postJobWork struct {
	r2Bucket          string
	instanceID        int64
	jobID             int64
	runID             int64
	retainedAttemptID int64
	exitCode          int
	workDir           string // job's working directory (resolved absolute path)
	logSnapshot       string // temp dir containing log snapshot
	diskPath          string
	phase             string
	uploadStartedUnix int64
	// The output window and exact discovered file set fence publication to the
	// completed attempt. A zero bound disables that side of the window.
	outputWindowStartUnix   int64
	outputWindowEndUnix     int64
	outputWindowEndUnixNano int64
	skipOutputs             bool
	// outputDirs carries the job's configured convention output dirs;
	// empty falls back to the defaults (see config.EffectiveOutputDirs).
	outputDirs         []string
	declaredOutputRefs []string
	outputFiles        []runner.OutputFile
	// cleanupDir is the attempt's per-job runtime root, released only after
	// its payload sources are no longer needed: once custody is durable, or
	// after durable publication. Release goes through the job's generation
	// fence and removes the tree only while its generation record still names
	// this attempt (jobID/runID) and the root that attempt's preparation
	// admitted; it is cleared once that generation is confirmed gone.
	cleanupDir string
	// attemptRoot is the rental exact-attempt tree this attempt ran in
	// (attemptTreeRoot), set only by the rental job loop. Once the chain's
	// publication finishes and every reader has released the tree, the
	// manager removes it (releaseAttemptTree); other attempts' trees are
	// never affected.
	attemptRoot string
	// Retained custody (see publication_custody.go). sourceDir is the custody
	// mirror of workDir that convention outputs are read from; sources maps
	// every declared artifact's logical source into custody; custodyDir is
	// removed after durable publication; manifestPath is the attempt's
	// manifest snapshot. workDir stays the original working directory: it
	// is the fence identity and the base of logical sources and payload keys.
	sourceDir    string
	custodyDir   string
	manifestPath string
	sources      *publicationSources
}

type maintenanceReport struct {
	Ts                          int64               `json:"ts"`
	JobID                       int64               `json:"job_id"`
	RunID                       int64               `json:"run_id,omitempty"`
	ExitCode                    int                 `json:"exit_code"`
	Phase                       string              `json:"phase,omitempty"`
	Heartbeat                   HeartbeatSample     `json:"heartbeat"`
	WorkdirBytes                int64               `json:"workdir_bytes,omitempty"`
	LogSnapshotBytes            int64               `json:"log_snapshot_bytes,omitempty"`
	PrunedStaleLogSnapshots     int                 `json:"pruned_stale_log_snapshots,omitempty"`
	PrunedStaleLogSnapshotBytes int64               `json:"pruned_stale_log_snapshot_bytes,omitempty"`
	Publication                 publicationSnapshot `json:"publication"`
}

func newBGWorkManager(jobs []cloud.AgentJob, skipDeletion bool) *bgWorkManager {
	return newBGWorkManagerWithOptions(jobs, skipDeletion, defaultPublicationWorkers, defaultPublicationQueueCapacity, nil)
}

func newBGWorkManagerWithOptions(
	jobs []cloud.AgentJob,
	skipDeletion bool,
	workerLimit int,
	queueCapacity int,
	state *publicationState,
) *bgWorkManager {
	return newBGWorkManagerForScope(jobs, skipDeletion, workerLimit, queueCapacity, state, "", false)
}

// A descriptor scope enables interrupted-stage recovery on either target.
// Retention of failed passes is a separate lifetime policy, not a scope property.
func newBGWorkManagerForScope(
	jobs []cloud.AgentJob,
	skipDeletion bool,
	workerLimit int,
	queueCapacity int,
	state *publicationState,
	scope string,
	retainIncompletePublication bool,
) *bgWorkManager {
	if workerLimit <= 0 {
		workerLimit = defaultPublicationWorkers
	}
	if queueCapacity <= 0 {
		queueCapacity = defaultPublicationQueueCapacity
	}
	if state == nil {
		state = &publicationState{}
	}
	m := &bgWorkManager{
		summaries:               make(map[int64]runner.JobCompletionSummary),
		workdirs:                make(map[string]struct{}),
		pendingUploadsByWorkdir: make(map[string]int),
		unreadableFences:        make(map[string]error),
		active:                  make(map[string]*queuedPostJobWork),
		known:                   make(map[string]*queuedPostJobWork),
		parked:                  make(map[string]*queuedPostJobWork),
		attemptRoots:            make(map[string]struct{}),
		treeReleaseDescriptors:  make(map[string]string),
		unreadableJobFences:     make(map[int64]error),
		skipDeletion:            skipDeletion,
		workerLimit:             workerLimit,
		queueCapacity:           queueCapacity,
		state:                   state,
		descriptorDir:           publicationDescriptorDir(scope),
		// Explicit construction policy, never inferred from the scope.
		retainIncompletePublication: retainIncompletePublication,
	}
	m.cond = sync.NewCond(&m.mu)
	m.uploadCond = sync.NewCond(&m.mu)
	m.trackJobTreesLocked(jobs)
	currentRoots := make(map[string]struct{}, len(m.attemptRoots))
	for root := range m.attemptRoots {
		currentRoots[root] = struct{}{}
	}
	m.recoverPublicationDescriptorsLocked()
	m.updatePublicationStateLocked(time.Time{})
	for i := 0; i < workerLimit; i++ {
		workerID := i
		fatalAgentGo(fmt.Sprintf("publication-worker-%d", workerID), m.runWorker)
	}
	m.releaseRecoveredAttemptTrees(currentRoots)
	return m
}

// releaseRecoveredAttemptTrees retries, once per construction, the removal
// of exact-attempt trees whose publication committed before a restart
// (TreeReleasePending). A tree that belongs to one of this manager's own jobs
// is left to that job's lifecycle; a tree some reader holds, or any tree
// while durable publication ownership is unknown, is retained and retried at
// CleanupWorkdirs or the next restart.
func (m *bgWorkManager) releaseRecoveredAttemptTrees(skip map[string]struct{}) {
	m.mu.Lock()
	roots := make([]string, 0, len(m.treeReleaseDescriptors))
	for root := range m.treeReleaseDescriptors {
		if _, own := skip[root]; !own {
			roots = append(roots, root)
		}
	}
	m.mu.Unlock()
	for _, root := range roots {
		if err := m.releaseAttemptTree(root); err != nil {
			m.recordError(0, "release-recovered-attempt-tree", err)
		}
	}
}

// RegisterNewJobs records workdirs for dynamically submitted jobs so that
// CleanupWorkdirs cleans them up at end of campaign.
func (m *bgWorkManager) RegisterNewJobs(jobs []cloud.AgentJob) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.trackJobTreesLocked(jobs)
}

// trackJobTreesLocked records each job's workdir and, for a rental job, its
// exact-attempt tree. The caller holds m.mu.
func (m *bgWorkManager) trackJobTreesLocked(jobs []cloud.AgentJob) {
	for _, job := range jobs {
		dir := runner.ExpandTilde(job.Dir)
		if dir != "" {
			m.workdirs[dir] = struct{}{}
		}
		if root := attemptTreeRoot(job); root != "" {
			if m.attemptRoots == nil {
				m.attemptRoots = map[string]struct{}{}
			}
			m.attemptRoots[root] = struct{}{}
		}
	}
}

// StartPostJobWork admits one post-job publication chain to the bounded queue.
// A worker executes one stage at a time and requeues the chain at its next
// priority. This lets a later job's diagnostic record run before an earlier
// job's bulk convention output without creating one goroutine per job.
//
// ctx bounds only the wait for admission capacity: when it is done before the
// chain is admitted, StartPostJobWork returns false with no manager state
// changed — the attempt stays untracked and unowned, its original finished
// record, any durable descriptor or custody, and its source cleanup fences
// remain intact for a later recovery. Callers without a deadline pass
// context.Background() and keep the ordinary blocking backpressure.
func (m *bgWorkManager) StartPostJobWork(ctx context.Context, pw postJobWork) bool {
	if ctx.Err() != nil {
		return false
	}
	// Cleanup authority is not captured here: by the time a chain is
	// admitted, a newer attempt may already have re-prepared the job-scoped
	// root. The generation was recorded at source preparation and is
	// re-validated under the generation fence at removal time.
	// The existing chain owns this attempt. A parked one is retried.
	if m.resumeKnownPublication(ctx, pw.jobID, pw.runID) {
		return false
	}
	hydratePostJobAttempt(&pw)
	// A crash may have left this attempt's custody complete but unnamed by any
	// descriptor; publish from it rather than from the reusable original.
	// Custody in any other non-absent state is unknown and authorizes no
	// source at all.
	var custodyErr error
	var supersededLogs []string
	adopted := false
	if pw.custodyDir == "" {
		original := pw.logSnapshot
		adopted, custodyErr = loadPublicationCustody(m.custodyPathFor(pw.jobID, pw.runID), "", &pw)
		if adopted {
			hydratePostJobAttempt(&pw)
			if original != "" && filepath.Clean(original) != filepath.Clean(pw.logSnapshot) {
				// The caller's fresh snapshot is superseded by the custody logs.
				supersededLogs = append(supersededLogs, original)
			}
		}
	}
	estimated, retained, workdirBytes, snapshotBytes := estimatePostJobBytes(pw)
	work := &queuedPostJobWork{
		pw:             pw,
		stage:          publicationDiagnostics,
		enqueuedAt:     time.Now(),
		estimatedBytes: estimated,
		retainedBytes:  retained,
		workdirBytes:   workdirBytes,
		snapshotBytes:  snapshotBytes,
		custodyDurable: adopted,
		custodyUnknown: custodyErr,
		pendingRelease: supersededLogs,
	}

	m.mu.Lock()
	for !m.closed && m.admissionBlockedLocked(work) {
		if !m.condWaitAdmissionLocked(ctx) {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		m.mu.Unlock()
		slog.Warn("publication admission deadline expired; attempt remains retained",
			"job_id", pw.jobID, "run_id", pw.runID, "error", err)
		return false
	}
	if m.closed {
		m.mu.Unlock()
		m.recordError(pw.jobID, "enqueue", errors.New("publication manager is closed"))
		return false
	}
	if _, exists := m.known[work.key()]; exists {
		// Another producer registered this attempt while we waited.
		m.resumeParkedLocked(ctx, work.key())
		m.mu.Unlock()
		return false
	}
	work.barrierDir = publicationFence(work)
	m.registerUploadLocked(work.barrierDir)
	m.known[work.key()] = work
	if custodyErr != nil {
		work.parked = true
		m.parked[work.key()] = work
		m.errors = append(m.errors, bgWorkError{JobID: pw.jobID, Op: "adopt-publication-custody", Err: custodyErr})
		m.updatePublicationStateLocked(time.Time{})
		m.cond.Broadcast()
		// Waiters parked on this workdir must wake and observe the refusal
		// instead of sleeping behind a held fence no worker will release.
		m.uploadCond.Broadcast()
		m.mu.Unlock()
		slog.Error("retained publication custody is unknown; chain parked behind its workdir fence",
			"job_id", pw.jobID, "run_id", pw.runID, "work_dir", pw.workDir, "error", custodyErr)
		return true
	}
	var releaseNow []string
	if err := m.persistPublicationDescriptorLocked(work); err != nil {
		m.errors = append(m.errors, bgWorkError{JobID: pw.jobID, Op: "persist-publication", Err: err})
	} else {
		releaseNow, work.pendingRelease = work.pendingRelease, nil
	}
	m.wg.Add(1)
	m.queue = append(m.queue, work)
	m.updatePublicationStateLocked(time.Time{})
	m.cond.Signal()
	m.mu.Unlock()
	m.releaseOriginalSources(pw, releaseNow)
	return true
}

func (m *bgWorkManager) admissionBlockedLocked(incoming *queuedPostJobWork) bool {
	if len(m.queue)+len(m.active) >= m.queueCapacity {
		return true
	}
	if m.maxRetainedBytes <= 0 || len(m.queue)+len(m.active) == 0 {
		return false
	}
	works := append([]*queuedPostJobWork(nil), m.queue...)
	for _, active := range m.active {
		works = append(works, active)
	}
	for _, parked := range m.parked {
		if parked != incoming {
			works = append(works, parked)
		}
	}
	works = append(works, incoming)
	retained, known := sumRetainedBytes(works)
	// Unknown disk retention cannot authorize admitting more work. Once the
	// current chain drains, a single unknown-size chain is allowed so the
	// queue can make progress rather than deadlock.
	return !known || retained > m.maxRetainedBytes
}

// condWaitAdmissionLocked returns with m.mu held. The cancellation callback
// takes the same mutex, so cancellation cannot race between the predicate
// check and Wait's unlock without waking the waiter.
func (m *bgWorkManager) condWaitAdmissionLocked(ctx context.Context) bool {
	if ctx.Err() != nil {
		return false
	}
	if ctx.Done() == nil {
		m.cond.Wait()
		return true
	}
	stop := context.AfterFunc(ctx, func() {
		m.mu.Lock()
		m.cond.Broadcast()
		m.mu.Unlock()
	})
	m.cond.Wait()
	stop()
	return ctx.Err() == nil
}

func (m *bgWorkManager) runWorker() {
	for {
		m.mu.Lock()
		for len(m.queue) == 0 && !m.closed {
			m.cond.Wait()
		}
		if len(m.queue) == 0 && m.closed {
			m.mu.Unlock()
			return
		}
		idx := nextPublicationWork(m.queue)
		work := m.queue[idx]
		m.queue = append(m.queue[:idx], m.queue[idx+1:]...)
		work.startedAt = time.Now()
		m.active[work.key()] = work
		m.updatePublicationStateLocked(time.Time{})
		m.cond.Broadcast()
		m.mu.Unlock()

		complete := false
		if m.stageRunner != nil {
			complete = m.stageRunner(work)
		} else {
			complete = m.runPublicationStage(work)
		}
		progressAt := time.Now()

		m.mu.Lock()
		delete(m.active, work.key())
		releaseBarrier := ""
		releaseTree := ""
		var releaseSources []string
		if complete {
			// A same-job admission waiter must re-check: this chain may
			// no longer read job-scoped state (WaitForJobPublication).
			m.uploadCond.Broadcast()
			if work.parked {
				// Retained for retry: the descriptor stays, now carrying the
				// sequence of the report published while parking. The chain
				// gives up its worker, queue and wait-group slots, but keeps
				// its workdir fence until complete custody is durable.
				m.parked[work.key()] = work
				// Waiters parked on this workdir must wake and observe the
				// refusal instead of sleeping behind a held fence that no
				// active worker will release.
				m.uploadCond.Broadcast()
				if err := m.persistPublicationDescriptorLocked(work); err != nil {
					m.errors = append(m.errors, bgWorkError{JobID: work.pw.jobID, Op: "persist-publication", Err: err})
				} else if work.pw.custodyDir != "" {
					work.custodyDurable = true
					releaseSources, work.pendingRelease = work.pendingRelease, nil
				}
				if publicationFence(work) == "" {
					releaseBarrier, work.barrierDir = work.barrierDir, ""
				}
			} else {
				delete(m.known, work.key())
				releaseBarrier, work.barrierDir = work.barrierDir, ""
				if root := work.pw.attemptRoot; root != "" && !m.skipDeletion {
					// Publication committed. Record the tree's cleanup
					// intent durably before releasing anything, so a
					// restart between here and the removal recovers
					// exactly this attempt's cleanup; the descriptor is
					// removed only once the tree is confirmed gone
					// (releaseAttemptTree). If the record cannot be
					// written, the prior descriptor stays and a restart
					// replays the committed, idempotent finalization.
					work.treeReleasePending = true
					if err := m.persistPublicationDescriptorLocked(work); err != nil {
						m.errors = append(m.errors, bgWorkError{JobID: work.pw.jobID, Op: "persist-tree-release", Err: err})
					}
					if path := m.descriptorPath(work); path != "" {
						m.treeReleaseDescriptors[root] = path
					}
					releaseTree = root
				} else {
					m.removePublicationDescriptorLocked(work)
				}
			}
		} else {
			work.stage++
			work.enqueuedAt = progressAt
			if err := m.persistPublicationDescriptorLocked(work); err != nil {
				m.errors = append(m.errors, bgWorkError{JobID: work.pw.jobID, Op: "persist-publication", Err: err})
			}
			m.queue = append(m.queue, work)
		}
		m.updatePublicationStateLocked(progressAt)
		m.cond.Broadcast()
		m.mu.Unlock()

		m.releaseOriginalSources(work.pw, releaseSources)
		if complete {
			if work.pw.retainedAttemptID > 0 {
				clearHedgeRetainedAttemptMarker(work.pw.retainedAttemptID)
				clearHedgeJobRetained(work.pw.jobID)
			}
			m.completeUpload(releaseBarrier)
			if releaseTree != "" {
				// Publication no longer reads the tree and its fence is
				// gone. A tree some other reader still holds stays for
				// CleanupWorkdirs.
				if err := m.releaseAttemptTree(releaseTree); err != nil && !errors.Is(err, errSourceWorkdirBusy) {
					m.recordError(work.pw.jobID, "release-attempt-tree", err)
				}
			}
			m.wg.Done()
		}
	}
}

func nextPublicationWork(queue []*queuedPostJobWork) int {
	best := 0
	for i := 1; i < len(queue); i++ {
		if queue[i].stage < queue[best].stage ||
			(queue[i].stage == queue[best].stage && queue[i].enqueuedAt.Before(queue[best].enqueuedAt)) {
			best = i
		}
	}
	return best
}

func (m *bgWorkManager) runPublicationStage(work *queuedPostJobWork) bool {
	pw := work.pw
	// A resumed chain keeps the outcome of every stage whose transfer already
	// committed and transfers only what did not. Publication reads the
	// attempt-owned custody tree and manifest once the chain has retained
	// them (pw.uploadDir, pw.artifactManifestPath).
	switch work.stage {
	case publicationDiagnostics:
		if work.resultsUpload.Status != runner.UploadStatusOK {
			work.resultsUpload = uploadJobResultsForAgent(pw.r2Bucket, pw.jobID, pw.runID, pw.logSnapshot)
			m.mu.Lock()
			consumeEstimatedBytes(work, work.resultsUpload.Bytes)
			m.mu.Unlock()
			if work.resultsUpload.Status != runner.UploadStatusOK {
				m.recordError(pw.jobID, "upload-results", fmt.Errorf("status=%s %s", work.resultsUpload.Status, work.resultsUpload.Error))
			}
		}
		requiredState, readyAt := runner.PublicationPending, time.Time{}
		if work.artifactResult.Status == runner.UploadStatusOK {
			requiredState, readyAt = runner.PublicationReady, time.Now()
		}
		_ = m.publishPublicationReport(work, requiredState, runner.PublicationPending, readyAt)
	case publicationRequiredArtifacts:
		if work.artifactResult.Status != runner.UploadStatusOK {
			// Keys and logical sources come from the original workdir; the
			// bytes come from custody once retained.
			work.artifactResult = uploadArtifactManifestFileFromSources(
				context.Background(), pw.artifactManifestPath(), pw.r2Bucket, pw.jobID, pw.runID, pw.workDir, pw.sourceResolver(),
				pw.outputDirs, pw.outputFiles, pw.outputWindowEndUnix, pw.outputWindowEndUnixNano,
			)
			m.mu.Lock()
			consumeEstimatedBytes(work, work.artifactResult.Bytes)
			m.mu.Unlock()
			if work.artifactResult.Status != runner.UploadStatusOK {
				m.recordError(pw.jobID, "upload-artifacts", fmt.Errorf("status=%s", work.artifactResult.Status))
			}
		}
		_ = m.publishPublicationReport(work, requiredStateFor(work), runner.PublicationPending, time.Now())
	case publicationConventionOutputs:
		if pw.skipOutputs {
			work.outputResult = runner.OutputUploadResult{Status: runner.UploadStatusOK}
		} else if work.outputResult.Status != runner.UploadStatusOK {
			work.outputResult = uploadOutputDirs(
				context.Background(),
				pw.r2Bucket, pw.jobID, pw.runID, pw.uploadDir(),
				pw.outputWindowStartUnix, pw.outputWindowEndUnix, pw.outputWindowEndUnixNano, pw.outputDirs, pw.declaredOutputRefs,
			)
			m.mu.Lock()
			consumeEstimatedBytes(work, work.outputResult.Bytes)
			m.mu.Unlock()
			if work.outputResult.Status != runner.UploadStatusOK {
				m.recordError(pw.jobID, "upload-outputs", fmt.Errorf("status=%s", work.outputResult.Status))
			}
		}
	case publicationFinalize:
		if work.cleanupPending {
			return m.retryCleanupDebt(work)
		}
		m.finalizePostJobWork(work)
		return true
	}
	return false
}

// Callers hold m.mu when work is visible to publication snapshot readers.
func consumeEstimatedBytes(work *queuedPostJobWork, completed int64) {
	if work == nil || work.estimatedBytes == nil || completed <= 0 {
		return
	}
	*work.estimatedBytes = max(0, *work.estimatedBytes-completed)
}

// finalizePostJobWork commits a chain whose transfers, maintenance report,
// completion marker, and ready drain report all succeeded, and only then
// releases its local sources. Any other outcome parks the chain with retained
// custody only when the manager's explicit policy retains incomplete
// publication (plus durable descriptors). Every other construction —
// including rentals, whose descriptors and custody die at self-destruction —
// finalizes the failed pass as a terminal failure and releases its sources,
// so consumers see failed rather than waiting on pending forever.
func (m *bgWorkManager) finalizePostJobWork(work *queuedPostJobWork) {
	pw := work.pw
	uploadResult := work.artifactResult
	mergeUploadResults(&uploadResult, &work.outputResult)
	patchCompletionUpload(pw.logSnapshot, pw.jobID, &uploadResult)
	patchCompletionResultsUpload(pw.logSnapshot, pw.jobID, &work.resultsUpload)
	// retryable is false only when every failure is terminal: a declared
	// artifact confirmed missing or overwritten after the attempt cannot be
	// published by a later pass, so retaining bytes for it would only leak.
	var failures []string
	retryable := false
	if work.resultsUpload.Status != runner.UploadStatusOK {
		failures = append(failures, fmt.Sprintf("diagnostic results upload status=%s", work.resultsUpload.Status))
		retryable = true
	}
	if work.artifactResult.Status != runner.UploadStatusOK {
		failures = append(failures, fmt.Sprintf("required artifact upload status=%s", work.artifactResult.Status))
		retryable = retryable || retryableArtifactFailure(pw, work.artifactResult)
	}
	if work.outputResult.Status != runner.UploadStatusOK {
		failures = append(failures, fmt.Sprintf("convention output upload status=%s", work.outputResult.Status))
		retryable = true
	}

	uploadEndedUnix := uploadResult.CompletedAtUnix
	if work.resultsUpload.CompletedAtUnix > uploadEndedUnix {
		uploadEndedUnix = work.resultsUpload.CompletedAtUnix
	}
	_ = patchPhaseUploadWindow(pw.logSnapshot, pw.jobID, pw.uploadStartedUnix, uploadEndedUnix)

	report, err := collectMaintenanceReportProtecting(pw, m.protectedLogSnapshots())
	report.Publication = m.state.get()
	if err != nil {
		// Host hygiene (pruning other attempts' stale snapshots) is reported
		// but does not hold this attempt's bytes.
		m.recordError(pw.jobID, "collect-maintenance", err)
	}
	if err := uploadMaintenanceReport(pw.r2Bucket, pw.instanceID, report); err != nil {
		m.recordError(pw.jobID, "upload-maintenance", err)
		failures = append(failures, "maintenance report upload: "+err.Error())
		retryable = true
	}
	if report.PrunedStaleLogSnapshots > 0 {
		slog.Debug("pruned stale log snapshots",
			"count", report.PrunedStaleLogSnapshots,
			"bytes", report.PrunedStaleLogSnapshotBytes)
	}

	if err := repairR2Markers(pw); err != nil {
		m.recordError(pw.jobID, "repair-markers", err)
		failures = append(failures, "completion marker: "+err.Error())
		retryable = true
	}
	if len(failures) == 0 {
		work.publicationDetail = ""
		err := m.publishPublicationReport(work, runner.PublicationReady, runner.PublicationReady, time.Now())
		if err == nil || !m.retainsIncompletePublication() {
			// Without the retention policy nothing can retry a lost
			// report; the transfers themselves committed (the error is
			// recorded).
			m.releasePublicationSources(work)
			return
		}
		failures = append(failures, "publication report: "+err.Error())
		retryable = true
	}
	if m.retainsIncompletePublication() && retryable {
		m.parkPublication(work, failures)
		return
	}
	work.publicationDetail = "publication failed: " + strings.Join(failures, "; ")
	_ = m.publishPublicationReport(work, requiredStateFor(work), runner.PublicationFailed, time.Now())
	m.releasePublicationSources(work)
}

// retainsIncompletePublication reports whether a failed publication pass is
// parked with retained custody for a later retry. It requires the explicit
// constructor policy plus a durable descriptor directory: without descriptors
// a parked chain's bytes could not survive the process, and a rental's
// descriptors die with the instance.
func (m *bgWorkManager) retainsIncompletePublication() bool {
	return m.retainIncompletePublication && m.descriptorDir != ""
}

// releasePublicationSources mirrors the final completion record and removes
// the chain's local sources. Callers have either committed durable
// publication or have no durable retry path.
//
// The per-job runtime root is released only through the job's generation
// fence (cleanupRuntimeGeneration). Where retention is enabled, a refused or
// failed removal becomes a cleanup-only debt: the terminal publication report,
// committed transfers, and completion remain unchanged, the chain
// parks with its durable descriptor, and only restart or same-attempt
// recovery retries the removal of that same generation. Without durable
// descriptors the failure is recorded and the remaining sources released.
func (m *bgWorkManager) releasePublicationSources(work *queuedPostJobWork) {
	pw := work.pw
	reuploadCompletion(pw.r2Bucket, pw.jobID, pw.runID, pw.logSnapshot)
	if summary, _ := summarizeJobCompletion(pw.logSnapshot, pw.jobID); summary.JobID != 0 {
		m.recordSummary(summary)
	}
	_ = os.RemoveAll(pw.logSnapshot)
	if err := cleanupRuntimeGeneration(pw); err != nil {
		m.recordError(pw.jobID, "cleanup-runtime-generation", err)
		if m.retainsIncompletePublication() {
			m.deferRuntimeCleanup(work, err)
			return
		}
		slog.Error("per-job runtime generation not removed after publication; no durable retry on this construction",
			"job_id", pw.jobID, "run_id", pw.runID, "root", pw.cleanupDir, "error", err)
	}
	m.finishSourceRelease(work)
}

// cleanupRuntimeGeneration releases the chain's per-job runtime generation
// through the job's generation fence. Nothing to release is success.
func cleanupRuntimeGeneration(pw postJobWork) error {
	if pw.cleanupDir == "" {
		return nil
	}
	return runner.RemoveRuntimeGeneration(filepath.Clean(runner.ExpandTilde(pw.cleanupDir)),
		runner.AttemptOwnership{JobID: pw.jobID, RunID: pw.runID})
}

// deferRuntimeCleanup turns a refused or failed generation removal into the
// chain's cleanup-only debt. Publication already committed and stays as it
// is; the worker persists the debt in the durable descriptor when it parks
// the chain, so a restart retries the removal of the same generation.
func (m *bgWorkManager) deferRuntimeCleanup(work *queuedPostJobWork, cause error) {
	m.mu.Lock()
	work.cleanupPending = true
	work.cleanupAttempts++
	work.retainedReason = fmt.Sprintf("runtime generation cleanup (attempt %d): %v", work.cleanupAttempts, cause)
	work.parked = true
	attempts := work.cleanupAttempts
	m.mu.Unlock()
	slog.Error("publication committed but the attempt's runtime generation was not removed; cleanup-only debt retained for restart or same-attempt recovery",
		"job_id", work.pw.jobID, "run_id", work.pw.runID, "root", work.pw.cleanupDir,
		"cleanup_attempts", attempts, "error", cause)
}

// finishSourceRelease removes original sources whose ownership has been
// handed to custody and the retained-custody tree itself. It is the shared
// tail of the normal release and of a successful cleanup-debt retry.
func (m *bgWorkManager) finishSourceRelease(work *queuedPostJobWork) {
	pw := work.pw
	m.mu.Lock()
	pending := work.pendingRelease
	work.pendingRelease = nil
	m.mu.Unlock()
	if pw.sources != nil && pw.sources.legacyLogSnapshot != "" &&
		filepath.Clean(pw.sources.legacyLogSnapshot) != filepath.Clean(pw.logSnapshot) {
		pending = append(pending, pw.sources.legacyLogSnapshot)
	}
	m.releaseOriginalSources(pw, pending)
	if pw.custodyDir != "" {
		_ = os.RemoveAll(pw.custodyDir)
	}
}

// retryCleanupDebt resumes a chain parked with a cleanup-only obligation.
// Publication already committed: this path never re-uploads a transfer,
// rewrites the completion marker, or republishes the terminal report. A repeated
// failure re-parks the chain with its durable descriptor; each restart or
// same-attempt recovery runs one attempt, never a loop.
func (m *bgWorkManager) retryCleanupDebt(work *queuedPostJobWork) bool {
	if err := cleanupRuntimeGeneration(work.pw); err != nil {
		m.recordError(work.pw.jobID, "cleanup-runtime-generation", err)
		m.deferRuntimeCleanup(work, err)
		return true
	}
	m.mu.Lock()
	work.cleanupPending = false
	work.retainedReason = ""
	m.mu.Unlock()
	m.finishSourceRelease(work)
	return true
}

// publishPublicationReport writes an attempt-scoped readiness record outside
// the bulk results prefix and mirrors it into the completion record. A failed
// observation never becomes evidence that an artifact is absent: callers see
// unknown until a later, positively observed report succeeds.
//
// With the retention policy and durable descriptors a failed transfer is
// retained and retried, so a failed pass is reported as pending with the
// failure in its detail rather than as a terminal failure that no later
// upload could revise. Without the policy the failed state stands: the
// construction can never retry, and consumers must not wait on pending
// forever. The returned error reports whether the record reached R2.
func (m *bgWorkManager) publishPublicationReport(work *queuedPostJobWork, requiredState, drainState string, completedAt time.Time) error {
	if work == nil {
		return nil
	}
	now := time.Now()
	var excludeFromSnapshot, retainInSnapshot *queuedPostJobWork
	switch {
	case drainState == runner.PublicationReady || drainState == runner.PublicationFailed:
		excludeFromSnapshot = work
	case work.parked:
		// The parking chain no longer occupies a worker, but its retained
		// bytes remain on disk.
		excludeFromSnapshot, retainInSnapshot = work, work
	}
	report := runner.PublicationReport{
		Sequence:       work.report.Sequence + 1,
		ObservedAtUnix: now.Unix(),
		Facets: runner.CompletionFacets{
			ExecutionState:         runner.ExecutionComplete,
			RequiredArtifactsState: requiredState,
			DrainState:             drainState,
			Detail:                 work.publicationDetail,
		},
		Snapshot: m.runnerPublicationSnapshotRetaining(now, excludeFromSnapshot, retainInSnapshot),
	}
	if end := completionEndTime(work.pw.logSnapshot, work.pw.jobID); end != nil {
		report.Facets.ExecutionCompletedAtUnix = end
	}
	report.Artifacts, report.Facets.RequiredArtifactsState, report.Facets.UnknownReason = artifactPublicationReport(
		work.pw, work.artifactResult, requiredState, completedAt)
	if m.retainsIncompletePublication() {
		report.Facets.RequiredArtifactsState = deferRetryableArtifactFailures(
			work.pw, report.Artifacts, report.Facets.RequiredArtifactsState)
	}
	if report.Facets.RequiredArtifactsState == runner.PublicationReady &&
		work.report.Facets.RequiredArtifactsState == runner.PublicationReady &&
		work.report.Facets.RequiredArtifactsReadyAt != nil {
		report.Facets.RequiredArtifactsReadyAt = work.report.Facets.RequiredArtifactsReadyAt
	}
	previousReady := make(map[string]*int64, len(work.report.Artifacts))
	for _, artifact := range work.report.Artifacts {
		if artifact.ReadyAt != nil {
			previousReady[artifact.Name+"\x00"+artifact.Path] = artifact.ReadyAt
		}
	}
	for i := range report.Artifacts {
		key := report.Artifacts[i].Name + "\x00" + report.Artifacts[i].Path
		if readyAt := previousReady[key]; readyAt != nil {
			report.Artifacts[i].ReadyAt = readyAt
		}
	}
	if !completedAt.IsZero() {
		t := completedAt.Unix()
		if report.Facets.RequiredArtifactsState == runner.PublicationReady && report.Facets.RequiredArtifactsReadyAt == nil {
			report.Facets.RequiredArtifactsReadyAt = &t
		}
		if drainState == runner.PublicationReady || drainState == runner.PublicationFailed {
			report.Facets.DrainCompletedAtUnix = &t
		}
	}
	work.report = report
	patchCompletionRecord(work.pw.logSnapshot, work.pw.jobID, func(rec *runner.CompletionRecord) {
		rec.Publication = &report
	})
	data, err := json.Marshal(report)
	if err != nil {
		m.recordError(work.pw.jobID, "encode-publication", err)
		return err
	}
	if err := r2PutForAgent(work.pw.r2Bucket, r2keys.JobAttemptPublicationReport(work.pw.jobID, work.pw.runID), string(data)); err != nil {
		m.recordError(work.pw.jobID, "upload-publication", err)
		return err
	}
	return nil
}

func completionEndTime(logDir string, jobID int64) *int64 {
	data, err := os.ReadFile(runner.NewJobPaths(logDir, jobID).Completion)
	if err != nil {
		return nil
	}
	var rec runner.CompletionRecord
	if json.Unmarshal(data, &rec) != nil || rec.EndTime <= 0 {
		return nil
	}
	end := rec.EndTime
	return &end
}

func (m *bgWorkManager) runnerPublicationSnapshot(now time.Time, exclude *queuedPostJobWork) runner.PublicationSnapshot {
	return m.runnerPublicationSnapshotRetaining(now, exclude, nil)
}

// runnerPublicationSnapshotRetaining omits exclude from queue and worker
// counts. Parked chains, and retain, still count toward retained bytes.
// Mutable chain fields are read under the manager lock.
func (m *bgWorkManager) runnerPublicationSnapshotRetaining(now time.Time, exclude, retain *queuedPostJobWork) runner.PublicationSnapshot {
	m.mu.Lock()
	snapshot := m.state.get()
	queuedWorks := m.queue
	activeWorks := make([]*queuedPostJobWork, 0, len(m.active))
	for _, work := range m.active {
		if work != exclude {
			activeWorks = append(activeWorks, work)
		}
	}
	retainedWorks := make([]*queuedPostJobWork, 0, len(m.parked)+1)
	for _, work := range m.parked {
		if work != retain {
			retainedWorks = append(retainedWorks, work)
		}
	}
	if retain != nil {
		retainedWorks = append(retainedWorks, retain)
	}

	queuedItems, inflightItems := len(queuedWorks), len(activeWorks)
	workerLimit, workersBusy := snapshot.WorkerLimit, len(activeWorks)
	result := runner.PublicationSnapshot{
		QueuedItems:   &queuedItems,
		InflightItems: &inflightItems,
		WorkerLimit:   &workerLimit,
		WorkersBusy:   &workersBusy,
	}
	if queuedBytes, known := sumPublicationBytes(queuedWorks); known {
		result.QueuedBytes = &queuedBytes
	}
	if inflightBytes, known := sumPublicationBytes(activeWorks); known {
		result.InflightBytes = &inflightBytes
	}
	allWorks := append(append([]*queuedPostJobWork(nil), queuedWorks...), activeWorks...)
	allWorks = append(allWorks, retainedWorks...)
	if retainedBytes, known := sumRetainedBytes(allWorks); known {
		result.RetainedBytes = &retainedBytes
	}
	m.mu.Unlock()
	if snapshot.OldestQueuedAtUnix > 0 {
		age := now.Sub(time.Unix(snapshot.OldestQueuedAtUnix, 0)).Milliseconds()
		if age < 0 {
			age = 0
		}
		result.OldestQueuedAgeMS = &age
	}
	if snapshot.LastProgressAtUnix > 0 {
		last := snapshot.LastProgressAtUnix
		result.LastProgressAt = &last
	}
	return result
}

func artifactPublicationReport(pw postJobWork, upload runner.OutputUploadResult, requestedState string, completedAt time.Time) ([]runner.ArtifactPublication, string, string) {
	manifest, err := artifacts.ReadManifestFile(pw.artifactManifestPath(), pw.jobID)
	if err != nil {
		return nil, runner.PublicationUnknown, "artifact manifest could not be observed: " + err.Error()
	}
	outcomes := make(map[string][]runner.OutputDirUpload)
	for _, outcome := range upload.Dirs {
		outcomes[outcome.Dir] = append(outcomes[outcome.Dir], outcome)
	}
	artifactsReport := make([]runner.ArtifactPublication, 0, len(manifest.Artifacts))
	overall := requestedState
	for _, spec := range manifest.Artifacts {
		name := strings.TrimSpace(spec.Name)
		if name == "" {
			name = spec.Path
		}
		state := requestedState
		detail := ""
		if requestedState != runner.PublicationPending {
			entries := outcomes[spec.Path]
			if len(entries) == 0 {
				state = runner.PublicationUnknown
				detail = "upload outcome was not observed"
				overall = runner.PublicationUnknown
			} else {
				outcome := entries[0]
				outcomes[spec.Path] = entries[1:]
				switch outcome.Status {
				case runner.UploadStatusOK:
					state = runner.PublicationReady
				case runner.UploadStatusAbsent:
					// An excused optional declaration is reported as absent
					// and leaves the overall state untouched.
					state = runner.PublicationAbsent
					detail = outcome.Error
				default:
					state = runner.PublicationFailed
					detail = outcome.Error
					overall = runner.PublicationFailed
				}
			}
		}
		publication := runner.ArtifactPublication{
			Name: name, Path: spec.Path, State: state, Detail: detail,
			PayloadKey: artifactPayloadKey(pw, manifest, spec.Path),
		}
		if state == runner.PublicationReady && !completedAt.IsZero() {
			t := completedAt.Unix()
			publication.ReadyAt = &t
		}
		artifactsReport = append(artifactsReport, publication)
	}
	if len(manifest.Artifacts) == 0 && requestedState != runner.PublicationPending {
		overall = runner.PublicationReady
	}
	return artifactsReport, overall, ""
}

func artifactPayloadKey(pw postJobWork, manifest artifacts.Manifest, artifactPath string) string {
	// Keys are attributed against the original working directory, never the
	// custody mirror, so retained replay publishes under the same keys.
	if rel, ok := attemptOutputRelPath(manifest, pw.workDir, artifactPath, pw.outputDirs, pw.outputFiles); ok {
		return r2keys.JobAttemptOutputsPrefix(pw.jobID, pw.runID) + rel
	}
	return r2keys.JobAttemptArtifactFilesPrefix(pw.jobID, pw.runID) + filepath.ToSlash(artifacts.LocalRelativePath(artifactPath))
}

func (m *bgWorkManager) updatePublicationStateLocked(progressAt time.Time) {
	snapshot := publicationSnapshot{
		QueuedItems:   len(m.queue),
		InflightItems: len(m.active),
		WorkerLimit:   m.workerLimit,
		WorkersBusy:   len(m.active),
	}
	if !progressAt.IsZero() {
		previous := m.state.get()
		snapshot.LastProgressAtUnix = progressAt.Unix()
		if previous.LastProgressAtUnix > snapshot.LastProgressAtUnix {
			snapshot.LastProgressAtUnix = previous.LastProgressAtUnix
		}
	} else if m.state != nil {
		snapshot.LastProgressAtUnix = m.state.get().LastProgressAtUnix
	}
	queuedBytes, queuedKnown := sumPublicationBytes(m.queue)
	if queuedKnown {
		snapshot.QueuedBytes = &queuedBytes
	}
	activeWorks := make([]*queuedPostJobWork, 0, len(m.active))
	for _, work := range m.active {
		activeWorks = append(activeWorks, work)
	}
	inflightBytes, inflightKnown := sumPublicationBytes(activeWorks)
	if inflightKnown {
		snapshot.InflightBytes = &inflightBytes
	}
	all := append(append([]*queuedPostJobWork(nil), m.queue...), activeWorks...)
	for _, work := range m.parked {
		all = append(all, work)
	}
	retainedBytes, retainedKnown := sumRetainedBytes(all)
	if retainedKnown {
		snapshot.RetainedBytes = &retainedBytes
	}
	for _, work := range m.queue {
		if snapshot.OldestQueuedAtUnix == 0 || work.enqueuedAt.Unix() < snapshot.OldestQueuedAtUnix {
			snapshot.OldestQueuedAtUnix = work.enqueuedAt.Unix()
		}
	}
	m.state.set(snapshot)
}

func sumPublicationBytes(works []*queuedPostJobWork) (int64, bool) {
	var total int64
	for _, work := range works {
		if work.estimatedBytes == nil {
			return 0, false
		}
		total += *work.estimatedBytes
	}
	return total, true
}

func sumRetainedBytes(works []*queuedPostJobWork) (int64, bool) {
	var total int64
	seenWorkdirs := map[string]bool{}
	for _, work := range works {
		if work.workdirBytes == nil || work.snapshotBytes == nil {
			return 0, false
		}
		// Chains sharing a live workdir retain it once; custody is per attempt.
		root := work.pw.retainedRoot()
		if root == "" || !seenWorkdirs[root] {
			total += *work.workdirBytes
			seenWorkdirs[root] = true
		}
		total += *work.snapshotBytes
	}
	return total, true
}

// Barrier blocks until all background work completes, then logs any errors.
func (m *bgWorkManager) Barrier() {
	m.wg.Wait()
	m.mu.Lock()
	errs := m.errors
	m.errors = nil
	m.mu.Unlock()
	for _, e := range errs {
		slog.Warn("background work error", "job_id", e.JobID, "op", e.Op, "error", e.Err)
	}
}

// Close stops idle publication workers. Call only after Barrier when no
// producer can enqueue more work. Benchmark barriers intentionally do not
// close the manager because later jobs reuse it.
func (m *bgWorkManager) Close() {
	m.mu.Lock()
	m.closed = true
	m.cond.Broadcast()
	m.mu.Unlock()
}

// WaitForUploadsInWorkdir blocks until every post-job upload currently in
// flight for workdir has completed, and returns a bounded admission refusal
// when waiting cannot make the workdir progress: a durable publication record
// whose ownership is unknown fences every workdir, a durable record whose
// named workdir is recoverable fences that directory, and a parked chain
// whose custody copy or descriptor persist failed holds its workdir fence
// with no active worker. Every refusal preserves all fences, descriptors,
// and bytes; releasing them is an explicit operator action (repair or
// reconcile the record and restart, or same-attempt recovery), never an
// automatic guess, deletion, or expiry. See rule
// SharedWorkdirUploadBarrierBeforeNextJob in specs/job-lifecycle.allium.
// Rental attempts run in exact-attempt trees, so a later attempt of the same
// logical job is fenced by WaitForJobPublication instead.
//
// Implemented as a mutex-guarded pending-count rather than a sync.WaitGroup:
// registerUpload may run while a waiter is parked (a shared workdir can get
// its next job's upload registered before the previous waiter returns), and
// Add-after-Wait on a WaitGroup is undefined. The count makes registration
// during a wait well-defined: the waiter rechecks the count on every wake.
func (m *bgWorkManager) WaitForUploadsInWorkdir(workdir string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for {
		if err := m.workdirAdmissionRefusalLocked(workdir); err != nil {
			return err
		}
		if workdir == "" || m.pendingUploadsByWorkdir[workdir] == 0 {
			return nil
		}
		m.uploadCond.Wait()
	}
}

var (
	// errPublicationOwnershipUnknown marks a durable publication record
	// that cannot be recovered: its workdir could not be determined (the
	// record fences every workdir, since it might own any shared
	// directory), or the workdir it names is known and stays fenced.
	errPublicationOwnershipUnknown = errors.New("publication ownership is unknown")
	// errPublicationCustodyUnresolved marks a parked chain whose custody
	// copy or descriptor persist failed. It holds its workdir fence with no
	// active worker, so waiting cannot complete it.
	errPublicationCustodyUnresolved = errors.New("retained publication custody is unresolved")
)

// workdirAdmissionRefusalLocked reports why a workdir cannot be admitted even
// after its in-flight uploads finish. The caller holds m.mu.
func (m *bgWorkManager) workdirAdmissionRefusalLocked(workdir string) error {
	if m.unknownOwnershipFences > 0 {
		return fmt.Errorf("%w: %d durable publication record(s) cannot be recovered, fencing every workdir including %q; an operator must repair or reconcile the record and restart the agent",
			errPublicationOwnershipUnknown, m.unknownOwnershipFences, workdir)
	}
	if workdir == "" {
		return nil
	}
	if cause, fenced := m.unreadableFences[workdir]; fenced {
		return fmt.Errorf("%w: the durable publication record fencing %q cannot be recovered (%v); an operator must repair or reconcile the record and restart the agent",
			errPublicationOwnershipUnknown, workdir, cause)
	}
	for _, work := range m.parked {
		if work.barrierDir != workdir {
			continue
		}
		cause := work.retainedReason
		if work.custodyUnknown != nil {
			cause = work.custodyUnknown.Error()
		}
		return fmt.Errorf("%w: attempt %d/%d holds the %s fence with no active worker (%s); repair the cause and recover the same attempt, or restart the agent to requeue the retained publication",
			errPublicationCustodyUnresolved, work.pw.jobID, work.pw.runID, workdir, cause)
	}
	return nil
}

// WaitForJobPublication is the same-job publication gate. The runner keeps
// some publication inputs at job-scoped paths: the artifact manifest
// (artifacts.RemoteManifestPath) and the live <job>.* log files. Rental
// attempts run in exact-attempt trees, so a later physical attempt of the
// same logical job (a retry, move, or reuse onto this instance) no longer
// shares the prior attempt's workdir fence. Before such an attempt is
// admitted, every publication chain of the job must have stopped reading
// job-scoped state: it finished, or its attempt-owned custody (which holds a
// manifest copy) is complete and durable. Unrelated jobs are never blocked.
// Like WaitForUploadsInWorkdir it returns a bounded refusal, preserving every
// fence, record, and byte, when waiting cannot make progress: an
// unrecoverable record that may belong to this job, or a parked chain of this
// job whose custody is not durable.
func (m *bgWorkManager) WaitForJobPublication(jobID int64) error {
	if jobID <= 0 {
		return nil
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for {
		if err := m.jobAdmissionRefusalLocked(jobID); err != nil {
			return err
		}
		if !m.jobPublicationPendingLocked(jobID) {
			return nil
		}
		m.uploadCond.Wait()
	}
}

// publicationReadsJobScopedState reports whether a chain may still read its
// job's job-scoped manifest: it does until attempt-owned custody is complete
// and durably recorded, and always while custody is unknown.
func publicationReadsJobScopedState(work *queuedPostJobWork) bool {
	return work.custodyUnknown != nil || work.pw.custodyDir == "" || !work.custodyDurable
}

// jobPublicationPendingLocked reports an active or queued chain of jobID that
// still reads job-scoped state. The caller holds m.mu.
func (m *bgWorkManager) jobPublicationPendingLocked(jobID int64) bool {
	for _, work := range m.known {
		if work.pw.jobID == jobID && !work.parked && publicationReadsJobScopedState(work) {
			return true
		}
	}
	return false
}

// jobAdmissionRefusalLocked reports why jobID cannot be admitted even after
// its in-flight publication finishes. The caller holds m.mu.
func (m *bgWorkManager) jobAdmissionRefusalLocked(jobID int64) error {
	if m.unknownOwnershipFences > 0 {
		return fmt.Errorf("%w: %d durable publication record(s) cannot be recovered, fencing every job including %d; an operator must repair or reconcile the record and restart the agent",
			errPublicationOwnershipUnknown, m.unknownOwnershipFences, jobID)
	}
	if m.unknownJobFences > 0 {
		return fmt.Errorf("%w: %d durable publication record(s) cannot be recovered and name no job, fencing job-scoped results of every job including %d; an operator must repair or reconcile the record and restart the agent",
			errPublicationOwnershipUnknown, m.unknownJobFences, jobID)
	}
	if cause, fenced := m.unreadableJobFences[jobID]; fenced {
		return fmt.Errorf("%w: the durable publication record of job %d cannot be recovered (%v); an operator must repair or reconcile the record and restart the agent",
			errPublicationOwnershipUnknown, jobID, cause)
	}
	for _, work := range m.parked {
		if work.pw.jobID != jobID || !publicationReadsJobScopedState(work) {
			continue
		}
		cause := work.retainedReason
		if work.custodyUnknown != nil {
			cause = work.custodyUnknown.Error()
		}
		return fmt.Errorf("%w: attempt %d/%d still owns job-scoped publication state with no active worker (%s); repair the cause and recover the same attempt, or restart the agent to requeue the retained publication",
			errPublicationCustodyUnresolved, work.pw.jobID, work.pw.runID, cause)
	}
	return nil
}

// releaseAttemptTree removes one exact-attempt tree once no reader holds it.
// The removal goes through the source replacement gate (removeAttemptTree),
// which refuses while a command, setup prewarm, or publication chain still
// holds any directory inside the tree. Unknown publication ownership is not
// deletion evidence: while any durable record's ownership is unknown, no
// tree is removed. Successful removal drops the tree from campaign cleanup.
func (m *bgWorkManager) releaseAttemptTree(root string) error {
	if root == "" {
		return nil
	}
	m.mu.Lock()
	for dir := range m.physicalFences {
		if dir == root || pathWithin(root, dir) || pathWithin(dir, root) {
			m.mu.Unlock()
			return fmt.Errorf("physical stop unknown: retaining attempt tree %s", root)
		}
	}
	if m.skipDeletion {
		m.mu.Unlock()
		return nil
	}
	if m.unknownOwnershipFences > 0 || m.unknownJobFences > 0 {
		m.mu.Unlock()
		return fmt.Errorf("%w: keeping attempt tree %s while durable publication ownership is unknown", errPublicationOwnershipUnknown, root)
	}
	m.mu.Unlock()
	if err := removeAttemptTree(root); err != nil {
		return err
	}
	m.mu.Lock()
	delete(m.attemptRoots, root)
	for dir := range m.workdirs {
		if dir == root || pathWithin(root, dir) {
			delete(m.workdirs, dir)
		}
	}
	descriptor, pending := m.treeReleaseDescriptors[root]
	delete(m.treeReleaseDescriptors, root)
	m.mu.Unlock()
	if pending && descriptor != "" {
		// The tree is confirmed gone: the durable cleanup intent is spent.
		if err := os.Remove(descriptor); err != nil && !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("attempt tree %s removed but its publication record %s remains: %w", root, descriptor, err)
		}
	}
	return nil
}

func (m *bgWorkManager) registerUpload(workdir string) {
	if workdir == "" {
		return
	}
	m.mu.Lock()
	m.registerUploadLocked(workdir)
	m.mu.Unlock()
}

// registerUploadLocked raises workdir's publication fence. Each fence also
// holds the workdir against source replacement (holdPublication), so a
// newer source for the same directory waits for this publication instead of
// replacing the outputs it is still reading. Lock order: m.mu, then the
// source tracker's gate; the tracker never calls back into the manager.
func (m *bgWorkManager) registerUploadLocked(workdir string) {
	if workdir == "" {
		return
	}
	m.pendingUploadsByWorkdir[workdir]++
	if m.sourceHolds == nil {
		m.sourceHolds = map[string][]func(){}
	}
	m.sourceHolds[workdir] = append(m.sourceHolds[workdir], activeSourceWorkdirs.holdPublication(workdir))
}

func (m *bgWorkManager) completeUpload(workdir string) {
	if workdir == "" {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.pendingUploadsByWorkdir[workdir] <= 0 {
		return
	}
	m.pendingUploadsByWorkdir[workdir]--
	if m.pendingUploadsByWorkdir[workdir] == 0 {
		delete(m.pendingUploadsByWorkdir, workdir)
	}
	if holds := m.sourceHolds[workdir]; len(holds) > 0 {
		release := holds[len(holds)-1]
		if len(holds) == 1 {
			delete(m.sourceHolds, workdir)
		} else {
			m.sourceHolds[workdir] = holds[:len(holds)-1]
		}
		release()
	}
	m.uploadCond.Broadcast()
}

func (m *bgWorkManager) recordError(jobID int64, op string, err error) {
	m.mu.Lock()
	m.errors = append(m.errors, bgWorkError{JobID: jobID, Op: op, Err: err})
	m.mu.Unlock()
}

func (m *bgWorkManager) recordSummary(summary runner.JobCompletionSummary) {
	m.mu.Lock()
	m.summaries[summary.JobID] = summary
	m.mu.Unlock()
}

func (m *bgWorkManager) CompletionSummaries() []runner.JobCompletionSummary {
	m.mu.Lock()
	defer m.mu.Unlock()
	summaries := make([]runner.JobCompletionSummary, 0, len(m.summaries))
	for _, summary := range m.summaries {
		summaries = append(summaries, summary)
	}
	return summaries
}

// CleanupWorkdirs deletes every workdir touched during the campaign. Call
// after Barrier() at end of campaign, when no more jobs will be picked up.
//
// Deferred to campaign end (rather than refcount-driven per-job) because
// checkForNewJobs can hand the agent additional jobs for an already-finished
// workdir; per-job cleanup races with that pickup and produces silent
// missing-source failures.
//
// A rental job's exact-attempt tree is removed as one unit (project, sibling
// mounts, staged payloads), normally as soon as its own publication finishes
// (releaseAttemptTree); this pass removes the trees whose attempts never
// reached publication or whose release was refused while a reader held them.
func (m *bgWorkManager) FencePhysicalAttempt(jobID int64, dir string) {
	if dir != "" {
		dir = filepath.Clean(dir)
	}
	m.mu.Lock()
	if m.physicalFences == nil {
		m.physicalFences = make(map[string]struct{})
	}
	if m.physicalJobs == nil {
		m.physicalJobs = make(map[int64]struct{})
	}
	m.physicalFences[dir] = struct{}{}
	m.physicalJobs[jobID] = struct{}{}
	m.mu.Unlock()
}

func (m *bgWorkManager) WithholdJobCompletion(jobID int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.withheldJobs == nil {
		m.withheldJobs = make(map[int64]struct{})
	}
	m.withheldJobs[jobID] = struct{}{}
}

func (m *bgWorkManager) WithholdUnsafeManifest(manifest *runner.InstanceCompletionManifest) {
	if manifest == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	manifest.Jobs = slices.DeleteFunc(manifest.Jobs, func(summary runner.JobCompletionSummary) bool {
		_, unsafe := m.physicalJobs[summary.JobID]
		_, withheld := m.withheldJobs[summary.JobID]
		if !unsafe && !withheld {
			return false
		}
		slog.Warn("withholding unproven job completion from instance manifest", "component", "agent", "job_id", summary.JobID, "physical_stop_unknown", unsafe, "spend_receipt_unverified", withheld)
		manifest.ExitCode = 1
		return true
	})
}

func (m *bgWorkManager) HasPhysicalFences() bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.physicalFences) != 0
}

func (m *bgWorkManager) PhysicalJobUnsafe(jobID int64) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, unsafe := m.physicalJobs[jobID]
	return unsafe
}

func (m *bgWorkManager) PhysicalWorkdirUnsafe(dir string) bool {
	dir = filepath.Clean(dir)
	m.mu.Lock()
	defer m.mu.Unlock()
	for unsafe := range m.physicalFences {
		if unsafe == "" {
			return true
		}
		if dir == unsafe || pathWithin(unsafe, dir) || pathWithin(dir, unsafe) {
			return true
		}
	}
	return false
}

func (m *bgWorkManager) CleanupWorkdirs() {
	if m.skipDeletion {
		return
	}
	m.mu.Lock()
	roots := make([]string, 0, len(m.attemptRoots))
	for root := range m.attemptRoots {
		unsafe := false
		for dir := range m.physicalFences {
			if dir == root || pathWithin(root, dir) || pathWithin(dir, root) {
				unsafe = true
				break
			}
		}
		if !unsafe {
			roots = append(roots, root)
		}
	}
	dirs := make([]string, 0, len(m.workdirs))
	for d := range m.workdirs {
		unsafe := false
		for dir := range m.physicalFences {
			if dir == d || pathWithin(dir, d) || pathWithin(d, dir) {
				unsafe = true
				break
			}
		}
		if unsafe {
			continue
		}
		inTree := false
		for _, root := range roots {
			if d == root || pathWithin(root, d) {
				inTree = true
				break
			}
		}
		if !inTree {
			dirs = append(dirs, d)
		}
	}
	m.mu.Unlock()

	for _, root := range roots {
		slog.Debug("deleting attempt tree", "path", root)
		if err := m.releaseAttemptTree(root); err != nil {
			m.recordError(0, "delete-attempt-tree", err)
		}
	}
	for _, d := range dirs {
		slog.Debug("deleting workdir", "path", d)
		// Delete under the source gate and forget the registered payload
		// with it: a later same-source request must re-materialize the
		// tree instead of trusting a registry entry for a removed
		// directory, and a tree still admitted or still being published is
		// never deleted from under its user.
		if err := removeSourceWorkdir(d); err != nil {
			m.recordError(0, "delete-workdir", err)
		}
	}
}

// reuploadCompletion reads the patched completion.json from the log snapshot
// and writes it back to R2 so local sync sees the final upload metadata.
func reuploadCompletion(bucket string, jobID, runID int64, snapshotDir string) {
	paths := runner.NewJobPaths(snapshotDir, jobID)
	data, err := os.ReadFile(paths.Completion)
	if err != nil {
		return // no completion record to re-upload
	}
	key := r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.completion.json", jobID)
	r2PutForAgent(bucket, key, string(data))
}

func repairR2Markers(pw postJobWork) error {
	if pw.r2Bucket == "" {
		return nil
	}
	// The marker rewrite is idempotent and reads only the attempt's log
	// snapshot: by drain time cfg.LogDir may already hold a later job's
	// rotated files, and the marker must reflect this attempt's captured
	// completion record, not whatever the live log dir currently contains.
	// The opslog is deliberately not re-uploaded here: it is best-effort
	// diagnostics published inside the bounded post-execution window, and a
	// late re-upload could overwrite the instance opslog key with another
	// job's rotated content.
	if err := writeJobAttemptComplete(pw.r2Bucket, pw.logSnapshot, pw.jobID, pw.runID, pw.exitCode); err != nil {
		return err
	}
	// Optional live-view cleanup belongs to the bounded execution teardown.
	// Retrying it here would make required publication and paid retention
	// wait on diagnostic deletes after that deadline has expired. Retained
	// attempt-scoped views do not replace authoritative completion evidence.
	return nil
}

func collectMaintenanceReport(pw postJobWork) (maintenanceReport, error) {
	return collectMaintenanceReportProtecting(pw, nil)
}

// collectMaintenanceReportProtecting samples the host and prunes stale log
// snapshots other than pw's own, those in protected, and those owned by any
// durable publication descriptor.
func collectMaintenanceReportProtecting(pw postJobWork, protected map[string]bool) (maintenanceReport, error) {
	report := maintenanceReport{
		Ts:        time.Now().Unix(),
		JobID:     pw.jobID,
		RunID:     pw.runID,
		ExitCode:  pw.exitCode,
		Phase:     pw.phase,
		Heartbeat: collectHeartbeat(pw.phase, pw.diskPath),
	}
	if pw.workDir != "" {
		report.WorkdirBytes = measureLocalTree(pw.workDir)
	}
	if pw.logSnapshot != "" {
		report.LogSnapshotBytes = measureLocalTree(pw.logSnapshot)
	}
	keep := map[string]bool{filepath.Clean(pw.logSnapshot): true}
	for path := range protected {
		keep[filepath.Clean(path)] = true
	}
	pruned, bytes, err := pruneStaleLogSnapshotsProtecting(time.Now(), keep)
	report.PrunedStaleLogSnapshots = pruned
	report.PrunedStaleLogSnapshotBytes = bytes
	return report, err
}

func uploadMaintenanceReport(bucket string, instanceID int64, report maintenanceReport) error {
	if bucket == "" {
		return nil
	}
	data, err := json.Marshal(report)
	if err != nil {
		return err
	}
	var errs []error
	if report.JobID > 0 {
		errs = append(errs, r2PutForAgent(bucket, r2keys.JobAttemptMaintenance(report.JobID, report.RunID), string(data)))
	}
	if instanceID > 0 {
		errs = append(errs, r2PutForAgent(bucket, r2keys.InstanceMaintenance(instanceID), string(data)))
	}
	return errors.Join(errs...)
}

func pruneStaleLogSnapshots(current string, now time.Time) (int, int64, error) {
	return pruneStaleLogSnapshotsProtecting(now, map[string]bool{filepath.Clean(current): true})
}

// pruneStaleLogSnapshotsProtecting removes log snapshots older than
// staleLogSnapshotAge except those in protected and those a durable
// publication descriptor owns. A pending or parked chain's snapshot is its
// diagnostic payload; age alone never makes it garbage.
func pruneStaleLogSnapshotsProtecting(now time.Time, protected map[string]bool) (int, int64, error) {
	owned, err := publicationOwnedLogSnapshots()
	if err != nil {
		// Unknown ownership never authorizes deletion.
		return 0, 0, fmt.Errorf("inspect publication descriptors before pruning log snapshots: %w", err)
	}
	entries, err := os.ReadDir(os.TempDir())
	if err != nil {
		return 0, 0, err
	}
	var pruned int
	var bytes int64
	var errs []error
	for _, entry := range entries {
		if !strings.HasPrefix(entry.Name(), "weft-logs-job-") {
			continue
		}
		path := filepath.Join(os.TempDir(), entry.Name())
		if clean := filepath.Clean(path); protected[clean] || owned[clean] {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if now.Sub(info.ModTime()) < staleLogSnapshotAge {
			continue
		}
		size := measureLocalTree(path)
		if err := os.RemoveAll(path); err != nil {
			errs = append(errs, err)
			continue
		}
		pruned++
		bytes += size
	}
	return pruned, bytes, errors.Join(errs...)
}

func measureLocalTree(root string) int64 {
	var bytes int64
	_ = filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		info, statErr := d.Info()
		if statErr != nil {
			return nil
		}
		bytes += info.Size()
		return nil
	})
	return bytes
}

// estimatePostJobBytes returns the unique source bytes intended for
// publication and the local bytes retained until publication completes.
// A nil pointer means a source could not be inspected; measured empty work is
// represented by a non-nil zero. File paths are deduplicated across convention
// outputs and declared artifacts so the estimate cannot double-count wb20's
// overlapping spelling.
func estimatePostJobBytes(pw postJobWork) (estimated, retained, workdirBytes, snapshotBytes *int64) {
	unique := map[string]int64{}
	known := true
	addTree := func(root string, since, until time.Time) {
		if root == "" {
			return
		}
		info, err := os.Stat(root)
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				known = false
			}
			return
		}
		if !info.IsDir() {
			if (since.IsZero() || !info.ModTime().Before(since)) && (until.IsZero() || !info.ModTime().After(until)) {
				unique[filepath.Clean(root)] = info.Size()
			}
			return
		}
		if err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				known = false
				return nil
			}
			if d.IsDir() {
				return nil
			}
			fileInfo, statErr := d.Info()
			if statErr != nil {
				known = false
				return nil
			}
			if (!since.IsZero() && fileInfo.ModTime().Before(since)) || (!until.IsZero() && fileInfo.ModTime().After(until)) {
				return nil
			}
			unique[filepath.Clean(path)] = fileInfo.Size()
			return nil
		}); err != nil {
			known = false
		}
	}

	addTree(pw.logSnapshot, time.Time{}, time.Time{})
	if pw.sources == nil || pw.sources.payload {
		sourceDir := pw.uploadDir()
		if !pw.skipOutputs {
			windowStart := runner.AttemptOutputThreshold(pw.outputWindowStartUnix)
			var windowEnd time.Time
			if pw.outputWindowEndUnixNano > 0 {
				windowEnd = time.Unix(0, pw.outputWindowEndUnixNano)
			} else if pw.outputWindowEndUnix > 0 {
				windowEnd = time.Unix(pw.outputWindowEndUnix, 0).Add(artifacts.AttemptOutputEndSlack)
			}
			// Convention outputs are collected separately so unchanged staged
			// inputs drop out exactly as uploadOutputDirs drops them.
			collected := unique
			unique = map[string]int64{}
			for _, dir := range config.EffectiveOutputDirs(pw.outputDirs) {
				addTree(filepath.Join(sourceDir, filepath.FromSlash(strings.TrimRight(dir, "/"))), windowStart, windowEnd)
			}
			outputs := unique
			unique = collected
			dropUnchangedStagedInputs(sourceDir, outputs, pw.declaredOutputRefs)
			for path, size := range outputs {
				unique[path] = size
			}
		}

		manifest, err := artifacts.ReadManifestFile(pw.artifactManifestPath(), pw.jobID)
		if err != nil && !errors.Is(err, artifacts.ErrManifestMissing) {
			known = false
		} else {
			// Same logical sources and resolution as the uploader.
			for _, spec := range manifest.Artifacts {
				if strings.TrimSpace(spec.Path) == "" {
					continue
				}
				src, resolveErr := pw.resolveArtifactSource(attemptArtifactSource(manifest, pw.workDir, spec.Path))
				if resolveErr != nil {
					known = false
					continue
				}
				addTree(src, time.Time{}, time.Time{})
			}
		}
	}
	if known {
		var total int64
		for _, size := range unique {
			total += size
		}
		estimated = &total
	}

	workdirSize, workdirKnown := measureLocalTreeKnown(pw.retainedRoot())
	snapshotSize, snapshotKnown := measureLocalTreeKnown(pw.logSnapshot)
	if workdirKnown {
		workdirBytes = &workdirSize
	}
	if snapshotKnown {
		snapshotBytes = &snapshotSize
	}
	if workdirKnown && snapshotKnown {
		retainedTotal := workdirSize + snapshotSize
		retained = &retainedTotal
	}
	return estimated, retained, workdirBytes, snapshotBytes
}

// dropUnchangedStagedInputs removes files whose bytes still match their
// staged-input identity under workDir, keeping declared outputs. An unreadable
// identity manifest keeps every file, matching the uploader.
func dropUnchangedStagedInputs(workDir string, files map[string]int64, explicit []string) {
	staged, err := runner.LoadStagedInputIdentities(workDir)
	if err != nil || len(staged) == 0 {
		return
	}
	for path, size := range files {
		rel, err := filepath.Rel(workDir, path)
		if err != nil {
			continue
		}
		kept := runner.FilterStagedInputOutputs(workDir, []runner.OutputFile{{RelPath: filepath.ToSlash(rel), SizeBytes: size}}, staged, explicit)
		if len(kept) == 0 {
			delete(files, path)
		}
	}
}

func measureLocalTreeKnown(root string) (int64, bool) {
	if root == "" {
		return 0, true
	}
	info, err := os.Stat(root)
	if err != nil {
		return 0, errors.Is(err, os.ErrNotExist)
	}
	if !info.IsDir() {
		return info.Size(), true
	}
	var bytes int64
	known := true
	if err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			known = false
			return nil
		}
		if d.IsDir() {
			return nil
		}
		fileInfo, statErr := d.Info()
		if statErr != nil {
			known = false
			return nil
		}
		bytes += fileInfo.Size()
		return nil
	}); err != nil {
		return 0, false
	}
	return bytes, known
}
