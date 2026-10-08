package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path/filepath"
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
// Workdir deletion is deferred until CleanupWorkdirs() so a later job in the
// same campaign cannot race a per-job cleanup for a shared source tree.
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
	queueCapacity    int
	workerLimit      int
	maxRetainedBytes int64
	closed           bool
	state            *publicationState
	descriptorDir    string
	stageRunner      func(*queuedPostJobWork) bool
	// Only persistent inventory hosts retain failed publication for replay;
	// rental data cannot survive instance teardown.
	retainIncompletePublication bool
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
// plus durable logs. Versions 1 and 2 are still recovered; a version-2
// descriptor naming older custody fails closed as unknown custody. Older
// agents reject version 3 rather than replaying it against the original,
// possibly reused, paths.
const publicationDescriptorVersion = 3

type publicationDescriptor struct {
	Version               int                       `json:"version"`
	Stage                 publicationStage          `json:"stage"`
	R2Bucket              string                    `json:"r2_bucket"`
	InstanceID            int64                     `json:"instance_id,omitempty"`
	JobID                 int64                     `json:"job_id"`
	RunID                 int64                     `json:"run_id"`
	ExitCode              int                       `json:"exit_code"`
	WorkDir               string                    `json:"work_dir"`
	LogSnapshot           string                    `json:"log_snapshot"`
	DiskPath              string                    `json:"disk_path,omitempty"`
	Phase                 string                    `json:"phase,omitempty"`
	UploadStartedUnix     int64                     `json:"upload_started_unix,omitempty"`
	OutputWindowStartUnix int64                     `json:"output_window_start_unix,omitempty"`
	OutputWindowEndUnix   int64                     `json:"output_window_end_unix,omitempty"`
	OutputDirs            []string                  `json:"output_dirs,omitempty"`
	OutputFiles           []runner.OutputFile       `json:"output_files,omitempty"`
	CleanupDir            string                    `json:"cleanup_dir,omitempty"`
	SourceDir             string                    `json:"source_dir,omitempty"`
	CustodyDir            string                    `json:"custody_dir,omitempty"`
	ManifestPath          string                    `json:"manifest_path,omitempty"`
	RetainedReason        string                    `json:"retained_reason,omitempty"`
	EnqueuedAtUnix        int64                     `json:"enqueued_at_unix"`
	ResultsUpload         runner.UploadSummary      `json:"results_upload,omitempty"`
	ArtifactResult        runner.OutputUploadResult `json:"artifact_result,omitempty"`
	OutputResult          runner.OutputUploadResult `json:"output_result,omitempty"`
	Report                runner.PublicationReport  `json:"report,omitempty"`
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
		Version:               publicationDescriptorVersion,
		Stage:                 work.stage,
		R2Bucket:              pw.r2Bucket,
		InstanceID:            pw.instanceID,
		JobID:                 pw.jobID,
		RunID:                 pw.runID,
		ExitCode:              pw.exitCode,
		WorkDir:               pw.workDir,
		LogSnapshot:           pw.logSnapshot,
		DiskPath:              pw.diskPath,
		Phase:                 pw.phase,
		UploadStartedUnix:     pw.uploadStartedUnix,
		OutputWindowStartUnix: pw.outputWindowStartUnix,
		OutputWindowEndUnix:   pw.outputWindowEndUnix,
		OutputDirs:            append([]string(nil), pw.outputDirs...),
		OutputFiles:           append([]runner.OutputFile(nil), pw.outputFiles...),
		CleanupDir:            pw.cleanupDir,
		SourceDir:             pw.sourceDir,
		CustodyDir:            pw.custodyDir,
		ManifestPath:          pw.manifestPath,
		RetainedReason:        work.retainedReason,
		EnqueuedAtUnix:        work.enqueuedAt.Unix(),
		ResultsUpload:         work.resultsUpload,
		ArtifactResult:        work.artifactResult,
		OutputResult:          work.outputResult,
		Report:                work.report,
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
		r2Bucket:              d.R2Bucket,
		instanceID:            d.InstanceID,
		jobID:                 d.JobID,
		runID:                 d.RunID,
		exitCode:              d.ExitCode,
		workDir:               d.WorkDir,
		logSnapshot:           d.LogSnapshot,
		diskPath:              d.DiskPath,
		phase:                 d.Phase,
		uploadStartedUnix:     d.UploadStartedUnix,
		outputWindowStartUnix: d.OutputWindowStartUnix,
		outputWindowEndUnix:   d.OutputWindowEndUnix,
		outputDirs:            append([]string(nil), d.OutputDirs...),
		outputFiles:           append([]runner.OutputFile(nil), d.OutputFiles...),
		cleanupDir:            d.CleanupDir,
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
		pw:             pw,
		enqueuedAt:     enqueuedAt,
		resultsUpload:  d.ResultsUpload,
		artifactResult: d.ArtifactResult,
		outputResult:   d.OutputResult,
		report:         d.Report,
		retainedReason: d.RetainedReason,
		custodyDurable: custodyErr == nil && adopted,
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
			m.fenceUnreadableDescriptorLocked(path, workDir, d.JobID, parseErr)
			continue
		}
		if _, exists := m.known[publicationKey(d.JobID, d.RunID)]; exists {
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
	} else {
		m.unknownOwnershipFences++
	}
	err := fmt.Errorf("publication descriptor %s cannot be recovered; fencing %s: %w", path, scope, cause)
	m.errors = append(m.errors, bgWorkError{JobID: jobID, Op: "recover-publication", Err: err})
	slog.Error("unrecoverable publication descriptor", "path", path, "fence", scope, "error", cause)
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
	exitCode          int
	workDir           string // job's working directory (resolved absolute path)
	logSnapshot       string // temp dir containing log snapshot
	diskPath          string
	phase             string
	uploadStartedUnix int64
	// The output window and exact discovered file set fence publication to the
	// completed attempt. A zero bound disables that side of the window.
	outputWindowStartUnix int64
	outputWindowEndUnix   int64
	// outputDirs carries the job's configured convention output dirs;
	// empty falls back to the defaults (see config.EffectiveOutputDirs).
	outputDirs  []string
	outputFiles []runner.OutputFile
	// cleanupDir is owned by the publication chain and removed only after its
	// payload sources are no longer needed. Inventory R2-isolated jobs use this
	// to keep their per-job source tree alive until output upload completes.
	cleanupDir string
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
	for _, job := range jobs {
		dir := runner.ExpandTilde(job.Dir)
		if dir != "" {
			m.workdirs[dir] = struct{}{}
		}
	}
	m.recoverPublicationDescriptorsLocked()
	m.updatePublicationStateLocked(time.Time{})
	for i := 0; i < workerLimit; i++ {
		workerID := i
		fatalAgentGo(fmt.Sprintf("publication-worker-%d", workerID), m.runWorker)
	}
	return m
}

// RegisterNewJobs records workdirs for dynamically submitted jobs so that
// CleanupWorkdirs cleans them up at end of campaign.
func (m *bgWorkManager) RegisterNewJobs(jobs []cloud.AgentJob) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, job := range jobs {
		dir := runner.ExpandTilde(job.Dir)
		if dir != "" {
			m.workdirs[dir] = struct{}{}
		}
	}
}

// StartPostJobWork admits one post-job publication chain to the bounded queue.
// A worker executes one stage at a time and requeues the chain at its next
// priority. This lets a later job's diagnostic record run before an earlier
// job's bulk convention output without creating one goroutine per job.
func (m *bgWorkManager) StartPostJobWork(pw postJobWork) bool {
	// The existing chain owns this attempt. A parked one is retried.
	if m.resumeKnownPublication(pw.jobID, pw.runID) {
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
		m.cond.Wait()
	}
	if m.closed {
		m.mu.Unlock()
		m.recordError(pw.jobID, "enqueue", errors.New("publication manager is closed"))
		return false
	}
	if _, exists := m.known[work.key()]; exists {
		// Another producer registered this attempt while we waited.
		m.resumeParkedLocked(work.key())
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
	m.releaseOriginalSources(pw.jobID, releaseNow)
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
		var releaseSources []string
		if complete {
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
				m.removePublicationDescriptorLocked(work)
				releaseBarrier, work.barrierDir = work.barrierDir, ""
			}
			m.wg.Done()
		} else {
			work.stage++
			work.enqueuedAt = progressAt
			if err := m.persistPublicationDescriptorLocked(work); err != nil {
				m.errors = append(m.errors, bgWorkError{JobID: work.pw.jobID, Op: "persist-publication", Err: err})
			}
			m.queue = append(m.queue, work)
		}
		jobID := work.pw.jobID
		m.updatePublicationStateLocked(progressAt)
		m.cond.Broadcast()
		m.mu.Unlock()

		m.releaseOriginalSources(jobID, releaseSources)
		if complete {
			m.completeUpload(releaseBarrier)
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
				pw.artifactManifestPath(), pw.r2Bucket, pw.jobID, pw.runID, pw.workDir, pw.sourceResolver(),
				pw.outputDirs, pw.outputFiles, pw.outputWindowEndUnix,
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
		if work.outputResult.Status != runner.UploadStatusOK {
			work.outputResult = uploadOutputDirs(
				pw.r2Bucket, pw.jobID, pw.runID, pw.uploadDir(),
				pw.outputWindowStartUnix, pw.outputWindowEndUnix, pw.outputDirs,
			)
			m.mu.Lock()
			consumeEstimatedBytes(work, work.outputResult.Bytes)
			m.mu.Unlock()
			if work.outputResult.Status != runner.UploadStatusOK {
				m.recordError(pw.jobID, "upload-outputs", fmt.Errorf("status=%s", work.outputResult.Status))
			}
		}
	case publicationFinalize:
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
func (m *bgWorkManager) releasePublicationSources(work *queuedPostJobWork) {
	pw := work.pw
	reuploadCompletion(pw.r2Bucket, pw.jobID, pw.runID, pw.logSnapshot)
	if summary, _ := summarizeJobCompletion(pw.logSnapshot, pw.jobID); summary.JobID != 0 {
		m.recordSummary(summary)
	}
	_ = os.RemoveAll(pw.logSnapshot)
	if pw.cleanupDir != "" {
		_ = os.RemoveAll(pw.cleanupDir)
	}
	// Originals handed to custody whose release a failed descriptor write
	// or an interrupted handover deferred. Publication is now durable.
	m.mu.Lock()
	pending := work.pendingRelease
	work.pendingRelease = nil
	m.mu.Unlock()
	if pw.sources != nil && pw.sources.legacyLogSnapshot != "" &&
		filepath.Clean(pw.sources.legacyLogSnapshot) != filepath.Clean(pw.logSnapshot) {
		pending = append(pending, pw.sources.legacyLogSnapshot)
	}
	m.releaseOriginalSources(pw.jobID, pending)
	if pw.custodyDir != "" {
		_ = os.RemoveAll(pw.custodyDir)
	}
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
				if outcome.Status == runner.UploadStatusOK {
					state = runner.PublicationReady
				} else {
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

func (m *bgWorkManager) registerUpload(workdir string) {
	if workdir == "" {
		return
	}
	m.mu.Lock()
	m.registerUploadLocked(workdir)
	m.mu.Unlock()
}

func (m *bgWorkManager) registerUploadLocked(workdir string) {
	if workdir == "" {
		return
	}
	m.pendingUploadsByWorkdir[workdir]++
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
func (m *bgWorkManager) CleanupWorkdirs() {
	if m.skipDeletion {
		return
	}
	m.mu.Lock()
	dirs := make([]string, 0, len(m.workdirs))
	for d := range m.workdirs {
		dirs = append(dirs, d)
	}
	m.mu.Unlock()

	for _, d := range dirs {
		slog.Debug("deleting workdir", "path", d)
		if err := os.RemoveAll(d); err != nil {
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
	// opslogDir is "" by design: the completion-time writeJobAttemptComplete
	// call already uploaded the opslog before this work was enqueued, and by
	// drain time cfg.LogDir may already hold a later job's rotated opslog —
	// re-uploading from there could overwrite the instance opslog key with
	// the wrong job's content. The marker rewrite itself is idempotent.
	if err := writeJobAttemptComplete(pw.r2Bucket, pw.instanceID, "", pw.jobID, pw.runID, pw.exitCode); err != nil {
		return err
	}
	// These keys are opportunistic live views. Earlier completion handling may
	// already have removed them, and rclone deletefile reports a missing object
	// as an error. Their absence is the desired final state; only failure to
	// publish the authoritative completion marker makes the drain fail.
	_ = r2DeleteForAgent(pw.r2Bucket, r2keys.JobAttemptProgress(pw.jobID, pw.runID))
	_ = r2DeleteForAgent(pw.r2Bucket, r2keys.JobAttemptLiveTimeseries(pw.jobID, pw.runID))
	_ = r2DeleteForAgent(pw.r2Bucket, r2keys.JobAttemptLiveTelemetry(pw.jobID, pw.runID))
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
	addTree := func(root string, since time.Time) {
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
			if since.IsZero() || !info.ModTime().Before(since) {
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
			if !since.IsZero() && fileInfo.ModTime().Before(since) {
				return nil
			}
			unique[filepath.Clean(path)] = fileInfo.Size()
			return nil
		}); err != nil {
			known = false
		}
	}

	addTree(pw.logSnapshot, time.Time{})
	// Custody taken after every transfer committed holds no payload.
	if pw.sources == nil || pw.sources.payload {
		sourceDir := pw.uploadDir()
		window := runner.AttemptOutputThreshold(pw.outputWindowStartUnix)
		for _, dir := range config.EffectiveOutputDirs(pw.outputDirs) {
			addTree(filepath.Join(sourceDir, filepath.FromSlash(strings.TrimRight(dir, "/"))), window)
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
				addTree(src, time.Time{})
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
