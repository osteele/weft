package ops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/artifactspec"
	"github.com/osteele/weft/internal/commandintent"
	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/ssh"
)

var ErrPinnedHostDispatchHeld = errors.New("pinned-host dispatch held")

// AppendJobToQueue adds an existing job to the remote queue.
func AppendJobToQueue(database *sql.DB, job *db.Job, timeout time.Duration) error {
	return AppendJobToQueueWithSource(database, job, timeout, "")
}

// AppendJobToQueueWithSource adds an existing job to the remote queue and
// includes an optional source snapshot hash for provenance checks.
func AppendJobToQueueWithSource(database *sql.DB, job *db.Job, timeout time.Duration, sourceSHA256 string) error {
	return AppendJobToQueueWithSourceAndR2(database, job, timeout, sourceSHA256, "")
}

// AppendJobToQueueWithSourceAndR2 adds an existing job to the remote queue
// with an optional source SHA and an optional R2 source-tarball key. When
// sourceR2Key is non-empty, the runner switches to R2-isolated mode for this
// job (Layer D fallback): it downloads the tarball, extracts into a per-job
// dir, and skips the marker check.
func AppendJobToQueueWithSourceAndR2(database *sql.DB, job *db.Job, timeout time.Duration, sourceSHA256, sourceR2Key string) error {
	state, err := fetchRemoteRunnerState(job.Host, timeout)
	if err != nil {
		return fmt.Errorf("read queue runner protocol: %w", err)
	}
	recordHostAgentRuntimeObservation(database, job.Host, state, time.Now())
	return appendJobToQueueWithSourceManifest(database, job, timeout, sourceSHA256, sourceR2Key, nil, state, defaultR2Client)
}

func appendJobToQueueWithSourceManifest(database *sql.DB, job *db.Job, timeout time.Duration, sourceSHA256, sourceR2Key string, sourceManifest *opsqueue.SourceManifest, state *opsqueue.RunnerState, getR2Client func() (*r2.Client, error)) error {
	entry, err := admittedQueueEntry(database, job, timeout, sourceSHA256, sourceR2Key, sourceManifest, state, getR2Client)
	if err != nil {
		return err
	}
	addCmd := opsqueue.NewAddCommand(entry)
	opts := opsqueue.AppendCommandOptions{Timeout: timeout}
	if err := appendQueueCommand(job.Host, addCmd, opts); err != nil {
		return err
	}
	recordQueueDispatchOK(database, job.ID)
	return nil
}

// QueueHeldMoveTargetToRemote dispatches the destination attempt of an
// automatic-drain move to its inventory host as a protocol-7 held add bound
// to moveIntentID: the receiver queue-accepts the exact run but never
// prepares, sets up or executes it until the exact release_move_attempt is
// applied. job must already describe the destination (Host is the target
// host and LatestRunID the exact destination run). Source sync and artifact
// staging follow the ordinary dispatch; the receiver must advertise queue
// protocol 7, and an older or unobserved receiver is refused before any
// command is appended. A nil return means published, never applied: only the
// exact held MoveAdmissions receipt in fresh runner state proves acceptance.
// Manual moves keep dispatching through QueueJobToRemote and NewAddCommand.
func QueueHeldMoveTargetToRemote(database *sql.DB, job *db.Job, moveIntentID int64, timeout time.Duration) error {
	if job == nil || moveIntentID <= 0 {
		return fmt.Errorf("held move target dispatch requires a job and a positive move intent, got intent %d", moveIntentID)
	}
	if strings.TrimSpace(job.Host) == "" || job.UsesSlurm() || job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return fmt.Errorf("held move target dispatch for job %s requires an inventory queue-runner host and an exact destination run", ids.FormatJobID(job.ID))
	}
	sourceSHA256 := ""
	if jobReusesRecordedSource(job) {
		destination, err := resolveSourceReuseDestinationBackend(job.Host, timeout)
		if err != nil {
			return err
		}
		if err := sourceReuseAdmissionError(job, destination); err != nil {
			return err
		}
	} else {
		var err error
		sourceSHA256, err = queueSourceSync(database, job, timeout)
		if err != nil {
			return err
		}
	}
	if !hostUsesR2Queue(job.Host) {
		if failures := stageArtifactNeedsForHost(database, job.Host, db.BackendQueueRunner, []*db.Job{job}, timeout, defaultR2Client, nil); len(failures) > 0 {
			if err := failures[job.ID]; err != nil {
				return fmt.Errorf("stage artifact needs: %w", err)
			}
			return fmt.Errorf("stage artifact needs: unknown failure")
		}
	}
	state, err := fetchRemoteRunnerState(job.Host, timeout)
	if err != nil {
		return fmt.Errorf("read queue runner protocol: %w", err)
	}
	recordHostAgentRuntimeObservation(database, job.Host, state, time.Now())
	return appendHeldMoveTargetToQueue(database, job, timeout, sourceSHA256, state, defaultR2Client, moveIntentID)
}

// appendHeldMoveTargetToQueue appends the held add for an already-synced
// destination. It refuses a receiver below queue protocol 7 before building
// or appending anything, so an older runner never sees a held add.
func appendHeldMoveTargetToQueue(database *sql.DB, job *db.Job, timeout time.Duration, sourceSHA256 string, state *opsqueue.RunnerState, getR2Client func() (*r2.Client, error), moveIntentID int64) error {
	if err := queueProtocolCompatibilityError(job.Host, state, opsqueue.QueueProtocolVersionMoveHandoff); err != nil {
		return err
	}
	entry, err := admittedQueueEntry(database, job, timeout, sourceSHA256, "", nil, state, getR2Client)
	if err != nil {
		return err
	}
	heldCmd := opsqueue.NewHeldMoveTargetAddCommand(entry, moveIntentID)
	if err := appendQueueCommand(job.Host, heldCmd, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
		return err
	}
	recordQueueDispatchOK(database, job.ID)
	return nil
}

// admittedQueueEntry applies every dispatch admission gate (pinned-host
// cordon, receiver protocol and capabilities, HF input readiness) and builds
// the exact queue entry an add publishes. It appends nothing.
func admittedQueueEntry(database *sql.DB, job *db.Job, timeout time.Duration, sourceSHA256, sourceR2Key string, sourceManifest *opsqueue.SourceManifest, state *opsqueue.RunnerState, getR2Client func() (*r2.Client, error)) (opsqueue.QueueEntry, error) {
	if err := pinnedDispatchCordonGate(context.Background(), database, job, slog.Default(), db.IsInventoryExecutionTargetCordoned); err != nil {
		return opsqueue.QueueEntry{}, err
	}
	if err := queueProtocolCompatibilityError(job.Host, state, opsqueue.RequiredQueueProtocolVersion(job.RequestedGPUCapacityGB())); err != nil {
		return opsqueue.QueueEntry{}, err
	}
	resolvedEnv, err := secrets.ResolveEnvVars(job.EnvVars)
	if err != nil {
		return opsqueue.QueueEntry{}, fmt.Errorf("resolve environment for job %s: %w", ids.FormatJobID(job.ID), err)
	}
	pinned, ok, err := pinnedQueueSourceManifest(job)
	if err != nil {
		return opsqueue.QueueEntry{}, err
	}
	if ok {
		sourceManifest = pinned
		sourceSHA256 = pinned.SHA256
		// Older runners ignore source_manifest. Point their already-supported
		// source_r2_key at the closure receipt JSON so they reject extraction
		// instead of silently running an incomplete single-root snapshot.
		sourceR2Key = dataplane.SourceClosureReceiptV2(pinned.SHA256)
	}
	var runID int64
	if job.LatestRunID != nil {
		runID = *job.LatestRunID
	}
	payloads, err := queuePayloadsForJob(database, job.ID)
	if err != nil {
		return opsqueue.QueueEntry{}, fmt.Errorf("list job payloads: %w", err)
	}
	// Every entry that executes from a source-isolated runtime — an R2-pull
	// transport host, a submit-time-pinned source closure, or the legacy
	// R2-isolated tarball fallback — resolves its full declared needs into
	// structured ArtifactNeeds. The runner materializes those exact published
	// objects into the per-job runtime root before setup, and no canonical
	// shared-tree satisfied marker is visible to that runtime. Only genuinely
	// shared-tree SSH execution keeps marker-based canonical staging.
	artifactNeeds := []opsqueue.ArtifactNeed(nil)
	if hostUsesR2Queue(job.Host) || sourceManifest != nil || sourceR2Key != "" {
		artifactNeeds, err = resolveR2QueueNeeds(database, job, getR2Client)
		if err != nil {
			return opsqueue.QueueEntry{}, err
		}
	}
	// state is non-nil here: queueProtocolCompatibilityError above refuses an
	// unpublished state before any capability is consulted, and the caller in
	// host_sync.go reaches this function through that same guard. The
	// unobserved-state case is reported there, not here.
	if len(artifactNeeds) > 0 && !state.Supports(opsqueue.CapabilityArtifactNeedV1) {
		return opsqueue.QueueEntry{}, errors.New(opsqueue.MissingRunnerCapabilityBlockDetail(
			opsqueue.CapabilityArtifactNeedV1,
			"agent update required before dispatch",
		))
	}
	// The capability string predates producer artifacts, so a runner that
	// advertises it may still understand named assets only. Gate the newer
	// shape on the version rather than the string: without this, an agent that
	// has not been redeployed accepts a producer need it cannot satisfy and the
	// job waits on a marker nothing will write.
	if needsProducerArtifact(artifactNeeds) &&
		!state.SupportsArtifactNeedVersion(opsqueue.ArtifactNeedVersionProducerArtifacts) {
		return opsqueue.QueueEntry{}, errors.New(opsqueue.MissingRunnerCapabilityBlockDetail(
			"artifact-need producer artifacts",
			"redeploy the agent on this host: weft deploy-agent",
		))
	}
	// Every executable admission, including explicit moves and pending
	// operations, requires HF readiness on the destination. A source pin
	// identifies source bytes, not the host's model cache.
	skipped, err := ensureHFInputsAvailable(database, job.Host, job.Inputs, job.BestEffortInputs, timeout)
	for _, skip := range skipped {
		slog.Warn("dispatching without best-effort input", "job_id", job.ID, "host", job.Host, "error", skip)
		oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
			oplog.WithDetail("best-effort input not staged; dispatching without it"),
			oplog.WithError(skip),
		)
	}
	if err != nil {
		return opsqueue.QueueEntry{}, fmt.Errorf("prepare HF inputs on %s: %w", job.Host, err)
	}
	// Only a submitted source pin authorizes removing a redundant root cd.
	// Normalize before adding guards; legacy shared-tree commands keep their
	// execution semantics even when their host transports queue entries over R2.
	command := job.Command
	if job.Metadata != nil && job.Metadata.Source != nil && job.Metadata.Source.Pin != nil {
		command = dataloc.StripRedundantSourceRootCd(command, job.WorkingDir)
	}
	command = payloadGuardedCommand(command, payloads)
	command = artifactNeedsGuardedCommand(command, artifactNeeds)
	command = gpuCapacityGuardedCommand(command, job.RequestedGPUCapacityGB())
	entry := opsqueue.QueueEntry{
		JobID:                       job.ID,
		RunID:                       runID,
		WorkingDir:                  job.WorkingDir,
		Command:                     command,
		Description:                 job.Description,
		SourceSHA256:                sourceSHA256,
		SourceR2Key:                 sourceR2Key,
		SourceManifest:              sourceManifest,
		EnvVars:                     resolvedEnv,
		DepSpec:                     job.DepSpec,
		CPUAllotment:                job.CPUAllotment,
		GPU:                         job.GPU,
		GPUClass:                    job.GPUClass,
		GPUCount:                    job.RequestedGPUCount(),
		GPUCapacityGB:               job.RequestedGPUCapacityGB(),
		GPUMemGB:                    job.GPUMemGB,
		Interconnect:                job.RequestedInterconnect(),
		Platform:                    job.RequestedPlatform(),
		CPUCores:                    job.RequestedCPUCores(),
		CPUReserveCores:             job.RequestedCPUReserveCores(),
		RAMReservationKB:            jobRAMReservationKB(job),
		WallTimeSeconds:             int(job.WallTime() / time.Second),
		GPUIdleTimeoutSeconds:       job.GPUIdleTimeoutOverride(),
		StdoutSilenceTimeoutSeconds: job.StdoutSilenceTimeoutOverride(),
		Tags:                        job.Tags,
		OutputDirs:                  job.OutputDirs,
		Outputs:                     job.Outputs,
		Produces:                    job.Produces,
		Needs:                       job.Needs,
		ArtifactNeeds:               artifactNeeds,
		Payloads:                    payloads,
		SetupPolicy:                 job.SetupPolicy,
	}
	return entry, nil
}

func queueProtocolCompatibilityError(host string, state *opsqueue.RunnerState, requiredVersion int) error {
	if state == nil {
		// Reaching here with a nil state (and no fetch error) means the
		// runner has never published state — it may not be started, or it
		// is running without publishing. `weft queue update` cannot fix
		// either (wb164).
		return fmt.Errorf(
			"queue runner on %s has not published state (required protocol=%d); start it with `weft queue start %s` — if it is already running, its state publication is failing (see `weft queue status %s`)",
			host, requiredVersion, host, host)
	}
	if state.QueueProtocolVersion < requiredVersion {
		return fmt.Errorf(
			"queue runner protocol version on %s is %d, older than required version %d; run `weft queue update %s`",
			host, state.QueueProtocolVersion, requiredVersion, host)
	}
	return nil
}

// recordHostAgentRuntimeObservation caches the identity and liveness timestamp
// from the runner's state file. The caller's read time is used only when the
// runner publishes no heartbeat timestamp.
func recordHostAgentRuntimeObservation(database *sql.DB, host string, state *opsqueue.RunnerState, observedAt time.Time) {
	if database == nil || state == nil {
		return
	}
	// state.UpdatedAt is the runner's liveness heartbeat (saved at least
	// every few seconds), so prefer it: an SSH-transport state read carries
	// the runner's own stamp, and both writers of running_observed_at (this
	// recorder and the hostsync worker reading the same state file) then
	// agree on what the column means.
	if state.UpdatedAt > 0 {
		observedAt = time.Unix(state.UpdatedAt, 0)
	}
	if err := db.RecordHostAgentRuntime(
		database, host, state.AgentVersion, state.QueueProtocolVersion, observedAt); err != nil {
		slog.Warn("failed to record host agent runtime observation", "host", host, "error", err)
	}
}

// observeR2RunnerRuntime records the liveness an R2-pull runner publishes in
// its state envelope. Host sync calls it before reconciliation so the
// persisted observation tracks the runner itself rather than how far a slow
// local sync got. An unreadable, absent, or stale envelope records nothing:
// a missing fresh observation leaves the runner's state unknown and is never
// evidence that the runner or host is down.
func observeR2RunnerRuntime(ctx context.Context, database *sql.DB, host string, syncLog *slog.Logger) {
	state, err := fetchR2RunnerStateContext(ctx, host)
	if err != nil {
		syncLog.Debug("runner state unobserved", "host", host, "error", err)
		return
	}
	recordHostAgentRuntimeObservation(database, host, state, time.Now())
}

// gpuCapacityGuardedCommand also protects SSH job-file dispatch, where an
// older runner might ignore unknown JSON fields without reading a command log.
func gpuCapacityGuardedCommand(command string, capacityGB int) string {
	if capacityGB <= 0 {
		return command
	}
	return commandintent.InventoryGPUCapacityGuard + command
}

// payloadGuardedCommand makes a payload-bearing queue entry fail closed on an
// older inventory agent that ignores the payloads JSON field. Current agents
// stage the files and set WEFT_PAYLOAD_DIR before invoking this command.
func payloadGuardedCommand(command string, payloads []opsqueue.Payload) string {
	if len(payloads) == 0 {
		return command
	}
	return commandintent.InventoryPayloadGuard + command
}

// artifactNeedsGuardedCommand makes a structured-needs queue entry fail closed
// on an older inventory agent that ignores artifact_needs. Current agents stage
// the assets into the runtime working directory and set the guard variable.
func artifactNeedsGuardedCommand(command string, needs []opsqueue.ArtifactNeed) string {
	if len(needs) == 0 {
		return command
	}
	return commandintent.InventoryArtifactNeedsGuard + command
}

func queuePayloadsForJob(database *sql.DB, jobID int64) ([]opsqueue.Payload, error) {
	rows, err := db.ListJobPayloads(context.Background(), database, jobID)
	if err != nil {
		return nil, err
	}
	payloads := make([]opsqueue.Payload, 0, len(rows))
	for _, payload := range rows {
		payloads = append(payloads, opsqueue.Payload{Name: payload.Name, SizeBytes: payload.SizeBytes, SHA256: payload.SHA256, R2Key: payload.R2Key})
	}
	return payloads, nil
}

func jobRAMReservationKB(job *db.Job) int64 {
	if job == nil {
		return 0
	}
	reservation := int64(job.RequestedCPUWorkloadMemGB()) * 1024 * 1024
	if job.PlacementMeta != nil && job.PlacementMeta.PredictedRSSUpperKB != nil {
		predicted := int64(*job.PlacementMeta.PredictedRSSUpperKB)
		if predicted > reservation {
			reservation = predicted
		}
	}
	return reservation
}

// pinnedQueueSourceManifest converts durable submit-time metadata into the
// queue protocol without consulting the current working tree.
func pinnedQueueSourceManifest(job *db.Job) (*opsqueue.SourceManifest, bool, error) {
	if job == nil || job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil {
		return nil, false, nil
	}
	pin := job.Metadata.Source.Pin
	if strings.TrimSpace(pin.Hash) == "" {
		return nil, true, fmt.Errorf("job %d pinned source manifest has no hash", job.ID)
	}
	if len(pin.Roots) == 0 {
		return nil, true, fmt.Errorf("job %d pinned source manifest has no roots", job.ID)
	}
	manifest := &opsqueue.SourceManifest{SHA256: pin.Hash, Roots: make([]opsqueue.SourceRoot, 0, len(pin.Roots))}
	for i, root := range pin.Roots {
		if strings.TrimSpace(root.MountBasename) == "" {
			return nil, true, fmt.Errorf("job %d pinned source root %d has no mount basename", job.ID, i)
		}
		if strings.TrimSpace(root.Hash) == "" {
			return nil, true, fmt.Errorf("job %d pinned source root %d has no hash", job.ID, i)
		}
		if strings.TrimSpace(root.R2Key) == "" {
			return nil, true, fmt.Errorf("job %d pinned source root %d has no R2 key", job.ID, i)
		}
		manifest.Roots = append(manifest.Roots, opsqueue.SourceRoot{
			MountBasename: root.MountBasename,
			Hash:          root.Hash,
			R2Key:         root.R2Key,
			Blobs:         append([]dataplane.SourceBlob(nil), root.Blobs...),
		})
	}
	return manifest, true, nil
}

// QueueJobParams contains parameters for queueing a new job
type QueueJobParams struct {
	Host            string
	WorkingDir      string
	Command         string
	Description     string
	Project         string
	EnvVars         []string
	Tags            []string
	GPU             string // Explicit GPU setting; if empty, extracted from EnvVars
	GPUClass        string // GPU class name (e.g., "A100") — resolved to device at runtime
	GPUCount        int    // Exact GPU count requested on this host
	GPUMemGB        *int   // GPU memory reservation in GB per device
	Interconnect    string
	Platform        string
	CPUCores        int
	CPUReserveCores int    // absolute cores; normalized to a percent of the destination host at dispatch
	SetupPolicy     string // "" = auto-detect target setup, "none" = the job owns its environment
	GPUMemMaxGB     *int   // Legacy GPU memory upper metadata; ignored by placement
	DepSpec         string
	CPUAllotment    *int
	OutputDirs      []string // convention-based output directories from .weft.toml
	Inputs          []string // Data asset refs the job reads (e.g., "hf:meta-llama/Llama-3-8B")
	// BestEffortInputs are inputs that came only from source/command auto-detection.
	// Failed cloud prewarm for these refs warns and continues.
	BestEffortInputs []string
	Outputs          []string // Data asset refs the job produces (e.g., "checkpoint:llama-ft-v1")
	Produces         []string // Artifact specs this job produces (e.g., "output/model.pt" or "output/model.pt:100")
	Needs            []string // Artifact specs this job needs (e.g., "output/model.pt:100")
	Disk             *db.JobDiskMetadata
	CLIOverrides     *db.CLIResourceOverrides
	MaxComputeCap    string
	SubmitToken      string
	// Payloads are immutable input artifacts captured before admission. The
	// association rows are inserted in the same transaction as the job.
	Payloads []db.JobPayload
	// SubmitterSession is the opaque agent-session id of the submitter, used
	// to address the completion notification back to the session that asked
	// for the job. Only callers running in the submitting process may set it
	// (see config.Config.SubmitterSession); it is deliberately not read from
	// the environment here, because this function also runs inside long-lived
	// processes that may have inherited an unrelated session's environment.
	SubmitterSession string
	// Attributes is opaque client key/value metadata (`weft run --attr
	// KEY=VALUE`, `weft queue add --attr KEY=VALUE`, or the daemon submit
	// path). Weft stores, filters, and displays attributes and never reads
	// them for behaviour; see db.JobMetadata.Attributes. Set at submission
	// only.
	Attributes map[string]string
	// EdgeProvenance is set only by the authenticated hub inbox poller.
	EdgeProvenance *db.EdgeSubmissionProvenance
	// Publication is the submit-time original-origin admission evidence: the
	// sealed capture references for every source origin this submission
	// reads, including supplemental original-origin external captures. It is
	// carried on the SubmissionIdentity written by the initial jobs INSERT so
	// admission validates and binds the evidence in the same SQLite
	// transaction, and is persisted with the job metadata. A nil value is a
	// legacy/unknown-provenance submission; it is never treated as an empty
	// (unrelated) proof.
	Publication *db.PublicationAdmissionMetadata `json:"publication,omitempty"`
	// Metadata is persisted to job_attempts.job_metadata as part of the same
	// RecordQueuedJob call. Writing metadata inside RecordQueuedJob (rather
	// than the caller doing a follow-up SetJobMetadata) avoids a race where a
	// concurrent sync worker picks up the newly-visible job before CloudNeeds
	// / CloudAfter have been written, silently skipping artifact staging.
	Metadata *db.JobMetadata
}

// RecordQueuedJob records a job in the local database with "queued" status.
// This is DB-only — no SSH or remote operations are performed.
// The job will be pushed to the remote host by SyncHost on the next sync cycle.
func RecordQueuedJob(database *sql.DB, params QueueJobParams) (int64, error) {
	return RecordQueuedJobContext(context.Background(), database, params)
}

// RecordQueuedJobContext records a job like RecordQueuedJob, but honors ctx
// while waiting for the SQLite writer lock.
func RecordQueuedJobContext(ctx context.Context, database *sql.DB, params QueueJobParams) (int64, error) {
	return recordQueuedJob(ctx, database, 0, params, false, false)
}

// RecordDraftJob records a job and all submit metadata atomically in draft status.
func RecordDraftJob(database *sql.DB, params QueueJobParams) (int64, error) {
	return recordQueuedJob(context.Background(), database, 0, params, false, true)
}

// MirrorQueuedJobWithID records or updates a queued job using an explicit ID.
func MirrorQueuedJobWithID(database *sql.DB, jobID int64, params QueueJobParams) error {
	_, err := recordQueuedJob(context.Background(), database, jobID, params, true, false)
	return err
}

func recordQueuedJob(ctx context.Context, database *sql.DB, explicitJobID int64, params QueueJobParams, explicitID, draft bool) (int64, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	platform := params.Platform
	if platform == "" && params.CLIOverrides != nil {
		platform = params.CLIOverrides.Platform
	}
	if platform != "" {
		normalized, err := compat.NormalizePlatform(platform)
		if err != nil {
			return 0, err
		}
		overrides := db.CLIResourceOverrides{}
		if params.CLIOverrides != nil {
			overrides = *params.CLIOverrides
		}
		overrides.Platform = normalized
		params.CLIOverrides = &overrides
	}
	if strings.TrimSpace(params.Host) == "" && strings.TrimSpace(params.WorkingDir) == "" {
		return 0, fmt.Errorf("cloud jobs require a local working directory; run from a configured automap directory or pass --dir")
	}
	if err := artifactspec.ValidateNeedsSpecs(params.Needs); err != nil {
		return 0, fmt.Errorf("needs: %w", err)
	}
	if err := validateNamedAssetRefs(database, params.Inputs, params.Needs); err != nil {
		return 0, err
	}
	if err := dataloc.ValidateExplicitHFInputs(params.Inputs, params.BestEffortInputs); err != nil {
		return 0, fmt.Errorf("inputs: %w", err)
	}
	if err := validateJobPayloads(params.Payloads); err != nil {
		return 0, err
	}

	// Extract GPU from env vars if not explicitly set
	gpu := params.GPU
	if gpu == "" {
		for _, ev := range params.EnvVars {
			if strings.HasPrefix(ev, "CUDA_VISIBLE_DEVICES=") {
				gpu = strings.TrimPrefix(ev, "CUDA_VISIBLE_DEVICES=")
				break
			}
		}
	}

	// Apply default GPU memory reservation when GPU is involved but no explicit reservation.
	gpuMemGB := params.GPUMemGB
	if gpuMemGB == nil && (gpu != "" || params.GPUClass != "") {
		defaultMem := opsqueue.DefaultGPUMemGB
		gpuMemGB = &defaultMem
	}

	project, err := db.NormalizeProjectName(params.Project, params.WorkingDir, params.Command)
	if err != nil {
		return 0, fmt.Errorf("resolve project: %w", err)
	}
	// Attribute validation mirrors the CLI's usage errors so daemon
	// submissions behave identically to `weft run`/`weft queue add`.
	if err := db.ValidateJobAttributes(params.Attributes); err != nil {
		return 0, fmt.Errorf("attributes: %w", err)
	}
	// The per-job duplicate-run-risk is validated the same way, so a daemon
	// or edge submission cannot record a value `weft run` would refuse. A
	// mirror re-records an existing job and keeps whatever it carries.
	if !explicitID && params.Metadata != nil && params.Metadata.DuplicateRunRisk != "" {
		policy, err := db.ParseJobDuplicateRunRisk(string(params.Metadata.DuplicateRunRisk))
		if err != nil {
			return 0, err
		}
		normalized := *params.Metadata
		normalized.DuplicateRunRisk = policy
		params.Metadata = &normalized
	}
	metadata := mergeJobMetadata(params.Metadata, params.Disk, params.BestEffortInputs, params.Attributes)
	submitToken := strings.TrimSpace(params.SubmitToken)
	// Repository discovery can wait on external VCS processes. Resolve it once
	// before writer admission, and reuse the evidence across database retries.
	// The publication admission evidence rides with the identity so the
	// initial jobs INSERT carries it: a later UPDATE would leave the admission
	// unbound to its sealed capture references.
	ident := db.PrepareSubmissionIdentity(params.WorkingDir, db.SubmissionIdentity{
		Project:          project,
		SubmitterSession: params.SubmitterSession,
		Edge:             params.EdgeProvenance,
		Publication:      params.Publication,
	})

	return db.RetryOnDatabaseLockedValue(ctx, "record queued job", func() (int64, error) {
		tx, err := database.BeginTx(ctx, nil)
		if err != nil {
			return 0, err
		}
		committed := false
		defer func() {
			if !committed {
				_ = tx.Rollback()
			}
		}()

		jobID, err := recordQueuedJobTx(tx, explicitJobID, params, explicitID, draft, gpu, gpuMemGB, ident, metadata, submitToken)
		if err != nil {
			return 0, err
		}
		if err := tx.Commit(); err != nil {
			return 0, err
		}
		committed = true
		return jobID, nil
	})
}

func validateNamedAssetRefs(database *sql.DB, inputs, needs []string) error {
	sources := make(map[string]string)
	add := func(name, source string) {
		if strings.TrimSpace(name) != "" {
			if prev, ok := sources[name]; ok && prev != source {
				sources[name] = "inputs/needs"
				return
			}
			sources[name] = source
		}
	}
	for _, input := range inputs {
		asset, ok := dataloc.ParseAssetRef(input)
		if ok && asset.Kind == dataloc.AssetNamed {
			add(asset.ID, "inputs")
		}
	}
	for _, need := range needs {
		spec, err := artifactspec.ParseNeedsSpec(need)
		if err != nil {
			continue
		}
		if spec.IsAsset() {
			add(spec.AssetName, "needs")
		}
	}
	for name, source := range sources {
		if _, err := db.GetNamedAssetByName(context.Background(), database, name); err != nil {
			if errors.Is(err, db.ErrNamedAssetNotFound) {
				hint := fmt.Sprintf("publish it first with `weft data publish <path> --name %s`, or use an existing asset:NAME", name)
				if strings.ContainsAny(name, `/\`) {
					hint = "asset: expects a published asset name, not a file path; publish the file first with `weft data publish <path> --name <name>`, then use asset:<name>"
				}
				return fmt.Errorf("%s: named asset %q not found; %s", source, name, hint)
			}
			return fmt.Errorf("%s: lookup named asset %q: %w", source, name, err)
		}
	}
	return nil
}

func recordQueuedJobTx(tx *sql.Tx, explicitJobID int64, params QueueJobParams, explicitID, draft bool, gpu string, gpuMemGB *int, ident db.PreparedSubmissionIdentity, metadata *db.JobMetadata, submitToken string) (int64, error) {
	if submitToken != "" {
		fenced, err := db.IsSubmitTokenFenced(tx, submitToken)
		if err != nil {
			return 0, fmt.Errorf("check submit token fence: %w", err)
		}
		if fenced {
			return 0, fmt.Errorf("refuse queued job: %w", db.ErrSubmitTokenFenced)
		}
		if jobID, ok, err := db.FindJobIDBySubmitToken(tx, submitToken); err != nil {
			return 0, fmt.Errorf("lookup submit token: %w", err)
		} else if ok {
			if err := requireMatchingPayloads(tx, jobID, params.Payloads); err != nil {
				return 0, err
			}
			return jobID, nil
		}
	}

	// Record job with queued status. Project, project_root, and
	// submitter_session go into the initial INSERT: the attempt created
	// immediately afterwards fires a lifecycle trigger that snapshots those
	// columns, so writing them later in this transaction would leave the
	// queued event with empty routing metadata.
	var jobID int64
	if draft {
		if explicitID {
			return 0, fmt.Errorf("record draft job with explicit ID is not supported")
		}
		var err error
		jobID, err = db.RecordDraftJobWithIdentityTx(tx, params.Host, params.WorkingDir, params.Command, params.Description, gpu, ident)
		if err != nil {
			return 0, fmt.Errorf("record draft job: %w", err)
		}
	} else if explicitID {
		jobID = explicitJobID
		if err := db.RecordQueuedWithIdentityAndIDTx(tx, jobID, params.Host, params.WorkingDir, params.Command, params.Description, gpu, ident); err != nil {
			return 0, fmt.Errorf("record job: %w", err)
		}
	} else {
		var err error
		jobID, err = db.RecordQueuedWithIdentityTx(tx, params.Host, params.WorkingDir, params.Command, params.Description, gpu, ident)
		if err != nil {
			return 0, fmt.Errorf("record job: %w", err)
		}
	}
	if err := db.SetJobEnvVars(tx, jobID, params.EnvVars); err != nil {
		return 0, fmt.Errorf("record env vars: %w", err)
	}
	if len(params.Tags) > 0 {
		if err := db.SetJobTags(tx, jobID, params.Tags); err != nil {
			return 0, fmt.Errorf("record tags: %w", err)
		}
	}
	if err := db.SetJobDepSpec(tx, jobID, params.DepSpec); err != nil {
		return 0, fmt.Errorf("record dependencies: %w", err)
	}
	if params.CPUAllotment != nil {
		if err := db.SetJobCPUAllotment(tx, jobID, params.CPUAllotment); err != nil {
			return 0, fmt.Errorf("record CPU allotment: %w", err)
		}
	}
	if params.CPUReserveCores > 0 {
		reserve := params.CPUReserveCores
		if err := db.SetJobCPUReserveCores(tx, jobID, &reserve); err != nil {
			return 0, fmt.Errorf("record CPU reserve cores: %w", err)
		}
	}
	if params.SetupPolicy != "" {
		if err := db.SetJobSetupPolicy(tx, jobID, params.SetupPolicy); err != nil {
			return 0, fmt.Errorf("record setup policy: %w", err)
		}
	}
	if gpuMemGB != nil {
		if err := db.SetJobGPUMemGB(tx, jobID, gpuMemGB); err != nil {
			return 0, fmt.Errorf("record GPU memory: %w", err)
		}
	}
	if params.GPUMemMaxGB != nil {
		if err := db.SetJobGPUMemMaxGB(tx, jobID, params.GPUMemMaxGB); err != nil {
			return 0, fmt.Errorf("record legacy GPU memory upper metadata: %w", err)
		}
	}
	if params.GPUClass != "" {
		if err := db.SetJobGPUClass(tx, jobID, params.GPUClass); err != nil {
			return 0, fmt.Errorf("record GPU class: %w", err)
		}
	}
	if params.CLIOverrides != nil {
		if err := db.SetJobCLIResourceOverrides(tx, jobID, params.CLIOverrides); err != nil {
			return 0, fmt.Errorf("record CLI resource overrides: %w", err)
		}
	}
	if params.MaxComputeCap != "" {
		if err := db.SetJobMaxComputeCap(tx, jobID, params.MaxComputeCap); err != nil {
			return 0, fmt.Errorf("record max compute cap: %w", err)
		}
	}
	if submitToken != "" {
		if err := db.SetJobSubmitToken(tx, jobID, submitToken); err != nil {
			return 0, fmt.Errorf("record submit token: %w", err)
		}
	}
	if len(params.Inputs) > 0 {
		if err := db.SetJobInputs(tx, jobID, params.Inputs); err != nil {
			return 0, fmt.Errorf("record inputs: %w", err)
		}
	}
	if len(params.Outputs) > 0 {
		if err := db.SetJobOutputs(tx, jobID, params.Outputs); err != nil {
			return 0, fmt.Errorf("record outputs: %w", err)
		}
	}
	if len(params.OutputDirs) > 0 {
		if err := db.SetJobOutputDirs(tx, jobID, params.OutputDirs); err != nil {
			return 0, fmt.Errorf("record output dirs: %w", err)
		}
	}
	if len(params.Produces) > 0 {
		if err := db.SetJobProduces(tx, jobID, params.Produces); err != nil {
			return 0, fmt.Errorf("record produces: %w", err)
		}
	}
	if len(params.Needs) > 0 {
		if err := db.SetJobNeeds(tx, jobID, params.Needs); err != nil {
			return 0, fmt.Errorf("record needs: %w", err)
		}
	}
	if params.Publication != nil {
		// The job metadata snapshot carries the same admission evidence the
		// identity INSERT bound, so every later reader of the job sees the
		// sealed origin proofs it was admitted with. Writing it here keeps
		// evidence and metadata in the same transaction.
		if metadata == nil {
			metadata = &db.JobMetadata{}
		}
		metadata.Publication = params.Publication
	}
	if metadata != nil {
		if err := db.SetJobMetadata(tx, jobID, metadata); err != nil {
			return 0, fmt.Errorf("record job metadata: %w", err)
		}
	}
	for _, payload := range params.Payloads {
		payload.JobID = jobID
		if err := db.InsertJobPayload(tx, payload); err != nil {
			return 0, fmt.Errorf("record payload: %w", err)
		}
	}

	return jobID, nil
}

func validateJobPayloads(payloads []db.JobPayload) error {
	seen := make(map[string]struct{}, len(payloads))
	for _, payload := range payloads {
		if err := artifacts.ValidatePayloadName(payload.Name); err != nil {
			return err
		}
		if payload.StoredPath == "" || payload.SHA256 == "" || payload.R2Key == "" || payload.SizeBytes < 0 {
			return fmt.Errorf("payload %q has incomplete capture metadata", payload.Name)
		}
		if _, ok := seen[payload.Name]; ok {
			return fmt.Errorf("duplicate payload name %q", payload.Name)
		}
		seen[payload.Name] = struct{}{}
	}
	return nil
}

func requireMatchingPayloads(tx *sql.Tx, jobID int64, submitted []db.JobPayload) error {
	existing, err := db.ListJobPayloads(context.Background(), tx, jobID)
	if err != nil {
		return fmt.Errorf("read payloads for idempotent job %d: %w", jobID, err)
	}
	if len(existing) != len(submitted) {
		return fmt.Errorf("idempotency key already belongs to job %d with different payloads", jobID)
	}
	byName := make(map[string]db.JobPayload, len(existing))
	for _, payload := range existing {
		byName[payload.Name] = payload
	}
	for _, payload := range submitted {
		prior, ok := byName[payload.Name]
		if !ok || prior.SizeBytes != payload.SizeBytes || prior.SHA256 != payload.SHA256 {
			return fmt.Errorf("idempotency key already belongs to job %d with different payload %q", jobID, payload.Name)
		}
	}
	return nil
}

func mergeJobMetadata(meta *db.JobMetadata, disk *db.JobDiskMetadata, bestEffortInputs []string, attributes map[string]string) *db.JobMetadata {
	if meta == nil && disk == nil && len(bestEffortInputs) == 0 && len(attributes) == 0 {
		return nil
	}
	if meta == nil {
		meta = &db.JobMetadata{}
	}
	if disk != nil {
		meta.Disk = disk
	}
	if len(bestEffortInputs) > 0 {
		meta.BestEffortInputs = append([]string(nil), bestEffortInputs...)
	}
	if len(attributes) > 0 {
		meta.Attributes = db.CloneJobAttributes(attributes)
	}
	return meta
}

// QueueJob creates a job record and adds it to the remote queue.
func QueueJob(database *sql.DB, params QueueJobParams, opts ExecuteOptions) (Result, error) {
	jobID, err := RecordQueuedJob(database, params)
	if err != nil {
		return Result{}, err
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return Result{}, fmt.Errorf("get job: %w", err)
	}
	return submitRecordedQueuedJob(database, job, opts)
}

// SubmitRecordedQueuedJob submits an already-recorded queued job to its remote backend.
func SubmitRecordedQueuedJob(database *sql.DB, job *db.Job, opts ExecuteOptions) (Result, error) {
	return submitRecordedQueuedJob(database, job, opts)
}

func submitRecordedQueuedJob(database *sql.DB, job *db.Job, opts ExecuteOptions) (Result, error) {
	if job == nil {
		return Result{}, fmt.Errorf("job is nil")
	}
	resolveBackend := ResolveBackend
	if jobReusesRecordedSource(job) {
		// Source reuse needs positive destination evidence, not the
		// ordinary queue-runner fallthrough.
		resolveBackend = resolveSourceReuseDestinationBackend
	}
	backend, err := resolveBackend(job.Host, opts.Timeout)
	if err != nil {
		if ssh.IsConnectionError(err.Error()) {
			return Result{
				Success:  true,
				Deferred: true,
				JobID:    job.ID,
				Message:  fmt.Sprintf("Host %s unreachable, job %s will start on next sync", job.Host, ids.FormatJobID(job.ID)),
			}, nil
		}
		return Result{}, err
	}
	// Refuse before the backend is recorded or any remote work begins.
	if err := sourceReuseAdmissionError(job, backend); err != nil {
		return Result{}, err
	}
	if err := db.SetJobBackend(database, job.ID, backend); err != nil {
		return Result{}, fmt.Errorf("set job backend: %w", err)
	}

	if backend == db.BackendSlurm {
		outcome, err := requestJobStatus(database, job, db.StatusQueued, opts)
		if err != nil {
			return Result{}, err
		}
		if outcome.deferredReason != "" {
			return Result{
				Success:  true,
				Deferred: true,
				JobID:    job.ID,
				Message:  fmt.Sprintf("Job %s dispatch pending: %s", ids.FormatJobID(job.ID), strings.TrimPrefix(outcome.deferredReason, "deferred: ")),
			}, nil
		}
		if !outcome.hostAvailable {
			return Result{
				Success:  true,
				Deferred: true,
				JobID:    job.ID,
				Message:  fmt.Sprintf("Host %s unreachable, job %s will start on next sync", job.Host, ids.FormatJobID(job.ID)),
			}, nil
		}
		if !outcome.resolved {
			return Result{
				Success:  true,
				Deferred: true,
				JobID:    job.ID,
				Message:  fmt.Sprintf("Host %s unreachable, job %s will start on next sync", job.Host, ids.FormatJobID(job.ID)),
			}, nil
		}
		return Result{
			Success: true,
			JobID:   job.ID,
			Message: fmt.Sprintf("Job %s submitted", ids.FormatJobID(job.ID)),
		}, nil
	}

	if err := AppendJobToQueue(database, job, opts.Timeout); err != nil {
		if ssh.IsConnectionError(err.Error()) {
			return Result{
				Success:  true,
				Deferred: true,
				JobID:    job.ID,
				Message:  fmt.Sprintf("Job %s queued locally (will append to queue when host is online)", ids.FormatJobID(job.ID)),
			}, nil
		}
		return Result{}, err
	}
	if err := db.UpdateLastSyncedStatus(database, job.ID, db.StatusQueued); err != nil {
		return Result{}, err
	}
	if err := db.SetQueuedAtNow(database, job.ID); err != nil {
		return Result{}, err
	}

	return Result{
		Success: true,
		JobID:   job.ID,
		Message: fmt.Sprintf("Job %s added to queue", ids.FormatJobID(job.ID)),
	}, nil
}
