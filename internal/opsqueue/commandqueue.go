package opsqueue

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/osteele/weft/internal/ssh"
)

// Command log operations
const (
	OpAdd               = "add"                 // Add a job to the queue
	OpUpdate            = "update"              // Update an existing, still-queued exact attempt
	OpAdoptQueuedUpdate = "adopt_queued_update" // Adopt exact queued metadata while execution remains held
	OpPriority          = "priority"            // Move a job to the front of the queue
	OpCancel            = "cancel"              // Remove a job from the queue
	OpCancelAttempt     = "cancel_attempt"      // Fence one exact physical attempt
	OpHostAdmission     = "host_admission"      // Set independent, durable host admission policy
	OpStop              = "stop"                // Graceful shutdown after draining the queue
	OpHandoverStop      = "handover_stop"       // Exit after active work, preserving pending jobs
	OpRestart           = "restart"             // Re-exec to pick up new script version

	// OpReleaseMoveAttempt lifts only the destination move hold of one exact
	// job/run/move-intent attempt; never cordon, operator stop or a cancel.
	OpReleaseMoveAttempt = "release_move_attempt"
	// OpRetireQueuedMoveSource conditionally retires one exact still-queued
	// source attempt while the receiver holds the expected cordon generation.
	// It never signals, kills or preempts a started attempt.
	OpRetireQueuedMoveSource = "retire_queued_move_source"
)

const CapabilityJobPayloadV1 = "job-payload-v1"
const CapabilityArtifactNeedV1 = "artifact-need-v1"

const QueueUpdateAcknowledgmentVersionV1 = 1

// Artifact-need shapes a runner can satisfy. The capability string says only
// that a runner fetches needs from R2 at all; it cannot distinguish which
// shapes it understands, because it was published before producer artifacts
// were one of them. The version field carries that.
//
// A runner advertising CapabilityArtifactNeedV1 without the field is an agent
// built before producer support and is treated as named-assets-only, which is
// what it is.
const (
	ArtifactNeedVersionNamedAssets       = 1
	ArtifactNeedVersionProducerArtifacts = 2
)

const (
	queueProtocolVersionBase           = 1
	queueProtocolVersionGPUCapacity    = 2
	QueueProtocolVersionQueuedUpdate   = 3
	QueueProtocolVersionQueuedAdoption = 4
	QueueProtocolVersionHandoverStop   = 5
	QueueProtocolVersionCancelAttempt  = 6
	QueueProtocolVersionHostAdmission  = 7
	// QueueProtocolVersionMoveHandoff names the automatic-handoff receiver
	// operations (held move-target adds, release_move_attempt and
	// retire_queued_move_source). They belong to the same unreleased protocol
	// 7 as host admission, not to a later version or a compatibility path.
	QueueProtocolVersionMoveHandoff = QueueProtocolVersionHostAdmission
)

// QueueProtocolVersion is the highest queue command schema this agent
// understands. Version 0 is the legacy unversioned schema.
const QueueProtocolVersion = QueueProtocolVersionHostAdmission

// RequiredQueueProtocolVersion is the minimum receiver schema for these constraints.
// Control operations use the base schema so they can upgrade a base-schema runner.
func RequiredQueueProtocolVersion(gpuCapacityGB int) int {
	if gpuCapacityGB > 0 {
		return queueProtocolVersionGPUCapacity
	}
	return queueProtocolVersionBase
}

const (
	ObservationPresent = "present"
	ObservationAbsent  = "absent"
	ObservationUnknown = "unknown"
)

// CommandJob contains job data for an add command.
type CommandJob struct {
	ID    int64 `json:"id"`
	RunID int64 `json:"run_id,omitempty"`
	// UpdateID is the monotonic local outbox ID. A delayed queued update
	// cannot overwrite a newer update of the same physical attempt.
	UpdateID int64 `json:"update_id,omitempty"`
	// QueuedUpdateHeld prevents preparation and execution until the matching
	// update generation supplies authoritative materialized dependencies.
	QueuedUpdateHeld bool `json:"queued_update_held,omitempty"`
	// HeldForMoveIntentID, when positive, accepts this exact attempt into the
	// queue as an automatic-move destination that must not prepare, set up or
	// execute until a release_move_attempt for exactly this job, run and move
	// intent is durably applied. Only protocol-7 receivers honor it, so a held
	// add is stamped protocol 7 and an older receiver holds its cursor.
	HeldForMoveIntentID int64  `json:"held_for_move_intent_id,omitempty"`
	Dir                 string `json:"dir,omitempty"`
	Cmd                 string `json:"cmd"`
	Desc                string `json:"desc,omitempty"`
	SourceSHA           string `json:"source_sha256,omitempty"`
	// SourceR2Key, when set, tells the runner to skip the per-job marker
	// check and instead download + extract the exact recorded v1 or v2 source
	// key from R2 into a per-job dir. Used by Layer D as a content-fidelity
	// fallback after a per-job marker failure.
	SourceR2Key string `json:"source_r2_key,omitempty"`
	// SourceManifest supersedes SourceR2Key for submit-time-pinned jobs and
	// carries the complete multi-root source closure. SourceR2Key remains set
	// as a fail-closed compatibility guard for older runners.
	SourceManifest   *SourceManifest `json:"source_manifest,omitempty"`
	Env              []string        `json:"env,omitempty"`
	Deps             string          `json:"deps,omitempty"`
	CPU              *int            `json:"cpu,omitempty"`
	GPU              string          `json:"gpu,omitempty"`       // CUDA_VISIBLE_DEVICES value (e.g. "0" or "0,1")
	GPUClass         string          `json:"gpu_class,omitempty"` // GPU class name (e.g. "A100") — resolved to device at runtime
	GPUCount         int             `json:"gpu_count,omitempty"` // Exact GPU count requested on this host
	GPUCapacityGB    *int            `json:"gpu_capacity_gb,omitempty"`
	GPUMem           *int            `json:"gpu_mem,omitempty"` // GPU memory reservation in GB per device
	Interconnect     string          `json:"interconnect,omitempty"`
	Platform         string          `json:"platform,omitempty"`
	CPUCores         int             `json:"cpu_cores,omitempty"`
	CPUReserveCores  int             `json:"cpu_reserve_cores,omitempty"` // absolute per-job CPU reservation in cores, normalized to percent by the runner host
	RAMReservationKB int64           `json:"ram_reservation_kb,omitempty"`
	WallTimeSeconds  int             `json:"wall_time_seconds,omitempty"`
	// GPUIdleTimeoutSeconds and StdoutSilenceTimeoutSeconds carry per-job
	// hang-watchdog overrides. Absent (nil) = agent cost-tier default;
	// non-nil zero = watchdog disabled. Older agents ignore unknown fields.
	GPUIdleTimeoutSeconds       *int           `json:"gpu_idle_timeout_seconds,omitempty"`
	StdoutSilenceTimeoutSeconds *int           `json:"stdout_silence_timeout_seconds,omitempty"`
	Tags                        []string       `json:"tags,omitempty"`
	OutputDirs                  []string       `json:"output_dirs,omitempty"` // convention-based output directories from .weft.toml
	Outputs                     []string       `json:"outputs,omitempty"`     // declared output refs from PEP 723/CLI
	Produces                    []string       `json:"produces,omitempty"`    // artifact specs this job produces
	Needs                       []string       `json:"needs,omitempty"`       // artifact specs this job needs
	ArtifactNeeds               []ArtifactNeed `json:"artifact_needs,omitempty"`
	Payloads                    []Payload      `json:"payloads,omitempty"`
	SetupPolicy                 string         `json:"setup,omitempty"` // "" = auto-detect, "none" = the job owns its environment
}

// QueueCommand represents a command in the append-only command log.
// The CLI appends commands; the queue runner reads and processes them.
type QueueCommand struct {
	ProtocolVersion              int         `json:"protocol_version,omitempty"`
	Timestamp                    string      `json:"ts"`
	Op                           string      `json:"op"`
	JobID                        int64       `json:"job_id,omitempty"` // For priority, cancel ops
	RunID                        int64       `json:"run_id,omitempty"` // For cancel_attempt
	Job                          *CommandJob `json:"job,omitempty"`    // For add op
	Env                          []string    `json:"env,omitempty"`    // For restart ops
	ExpectedSourceManifestSHA256 string      `json:"expected_source_manifest_sha256,omitempty"`
	ExpectedRunnerPID            int         `json:"expected_runner_pid,omitempty"`
	// AdmissionGeneration fences delayed policy updates. It is a positive,
	// monotonically increasing controller-owned generation for this host.
	// For retire_queued_move_source it is the EXPECTED applied source cordon
	// generation, compared at the receiver when the command is applied.
	AdmissionGeneration int64 `json:"admission_generation,omitempty"`
	AdmissionCordoned   bool  `json:"admission_cordoned,omitempty"`
	// MoveIntentID binds release_move_attempt and retire_queued_move_source
	// to one controller move intent in addition to the exact job and run.
	MoveIntentID int64 `json:"move_intent_id,omitempty"`
}

// NewHeldMoveTargetAddCommand accepts one exact destination attempt into the
// queue held for moveIntentID. The receiver persists the hold with its cursor
// and never prepares, sets up or executes the attempt until the exact release
// is applied. The command is stamped protocol 7 so a receiver that predates
// move holds stops at it instead of ignoring the field and running the job.
// Appending it is publication only; acceptance is the exact held
// RunnerState.MoveAdmissions receipt together with the exact pending run.
func NewHeldMoveTargetAddCommand(entry QueueEntry, moveIntentID int64) QueueCommand {
	cmd := NewAddCommand(entry)
	cmd.ProtocolVersion = QueueProtocolVersionMoveHandoff
	cmd.MoveIntentID = moveIntentID
	cmd.Job.HeldForMoveIntentID = moveIntentID
	return cmd
}

// NewReleaseMoveAttemptCommand lifts only the exact destination move hold.
// Appending it is publication only: the release is applied when fresh runner
// state carries the exact released MoveAdmissions record.
func NewReleaseMoveAttemptCommand(jobID, runID, moveIntentID int64) QueueCommand {
	return QueueCommand{
		ProtocolVersion: QueueProtocolVersionMoveHandoff,
		Timestamp:       time.Now().UTC().Format(time.RFC3339Nano),
		Op:              OpReleaseMoveAttempt,
		JobID:           jobID, RunID: runID, MoveIntentID: moveIntentID,
	}
}

// NewRetireQueuedMoveSourceCommand asks the receiver to retire one exact
// still-queued source attempt only while it still holds the cordon at
// admissionGeneration. The receiver's outcome is the exact
// RunnerState.MoveSourceRetirements receipt; appending is not application.
func NewRetireQueuedMoveSourceCommand(jobID, runID, moveIntentID, admissionGeneration int64) QueueCommand {
	return QueueCommand{
		ProtocolVersion:     QueueProtocolVersionMoveHandoff,
		Timestamp:           time.Now().UTC().Format(time.RFC3339Nano),
		Op:                  OpRetireQueuedMoveSource,
		JobID:               jobID,
		RunID:               runID,
		MoveIntentID:        moveIntentID,
		AdmissionGeneration: admissionGeneration,
	}
}

// NewHostAdmissionCommand changes only host admission. It does not stop the
// runner or cancel running jobs. Appending it is not application: callers must
// observe exactly this generation and policy in fresh runner state
// (RunnerState.AdmissionGeneration/AdmissionCordoned) before treating it as
// acknowledged. Re-sending the same generation is idempotent.
func NewHostAdmissionCommand(generation int64, cordoned bool) QueueCommand {
	return QueueCommand{
		ProtocolVersion:     QueueProtocolVersionHostAdmission,
		Timestamp:           time.Now().UTC().Format(time.RFC3339Nano),
		Op:                  OpHostAdmission,
		AdmissionGeneration: generation,
		AdmissionCordoned:   cordoned,
	}
}

// CommandsFileName returns the path to the commands file for a queue.
func CommandsFileName() string {
	return queueName + ".commands"
}

// CommandsFilePath returns the full remote path to the commands file.
func CommandsFilePath() string {
	return fmt.Sprintf("%s/%s", QueueDir, CommandsFileName())
}

// NewAddCommand creates a command to add a job to the queue.
func NewAddCommand(entry QueueEntry) QueueCommand {
	capacityGB := entry.GPUCapacityGB
	return QueueCommand{
		ProtocolVersion: RequiredQueueProtocolVersion(capacityGB),
		Timestamp:       time.Now().UTC().Format(time.RFC3339Nano),
		Op:              OpAdd,
		Job: &CommandJob{
			ID:                          entry.JobID,
			RunID:                       entry.RunID,
			Dir:                         entry.WorkingDir,
			Cmd:                         entry.Command,
			Desc:                        entry.Description,
			SourceSHA:                   entry.SourceSHA256,
			SourceR2Key:                 entry.SourceR2Key,
			SourceManifest:              entry.SourceManifest,
			Env:                         entry.EnvVars,
			Deps:                        entry.DepSpec,
			CPU:                         entry.CPUAllotment,
			GPU:                         entry.GPU,
			GPUClass:                    entry.GPUClass,
			GPUCount:                    entry.GPUCount,
			GPUCapacityGB:               &capacityGB,
			GPUMem:                      entry.GPUMemGB,
			Interconnect:                entry.Interconnect,
			Platform:                    entry.Platform,
			CPUCores:                    entry.CPUCores,
			CPUReserveCores:             entry.CPUReserveCores,
			RAMReservationKB:            entry.RAMReservationKB,
			WallTimeSeconds:             entry.WallTimeSeconds,
			GPUIdleTimeoutSeconds:       entry.GPUIdleTimeoutSeconds,
			StdoutSilenceTimeoutSeconds: entry.StdoutSilenceTimeoutSeconds,
			Tags:                        entry.Tags,
			OutputDirs:                  entry.OutputDirs,
			Outputs:                     entry.Outputs,
			Produces:                    entry.Produces,
			Needs:                       entry.Needs,
			ArtifactNeeds:               entry.ArtifactNeeds,
			Payloads:                    entry.Payloads,
			SetupPolicy:                 entry.SetupPolicy,
		},
	}
}

// NewUpdateCommand changes a queued descriptor without adding work, archiving
// files, or modifying an attempt that has begun execution.
func NewUpdateCommand(entry QueueEntry, updateID int64) QueueCommand {
	cmd := NewAddCommand(entry)
	cmd.Op = OpUpdate
	cmd.ProtocolVersion = QueueProtocolVersionQueuedUpdate
	cmd.Job.UpdateID = updateID
	return cmd
}

// NewPriorityCommand creates a command to move a job to the front of the queue.
func NewPriorityCommand(jobID int64) QueueCommand {
	return QueueCommand{
		ProtocolVersion: queueProtocolVersionBase,
		Timestamp:       time.Now().UTC().Format(time.RFC3339Nano),
		Op:              OpPriority,
		JobID:           jobID,
	}
}

// NewCancelCommand creates a command to remove a job from the queue.
func NewCancelCommand(jobID int64) QueueCommand {
	return QueueCommand{
		ProtocolVersion: queueProtocolVersionBase,
		Timestamp:       time.Now().UTC().Format(time.RFC3339Nano),
		Op:              OpCancel,
		JobID:           jobID,
	}
}

// NewCancelAttemptCommand fences exactly one job/run on a protocol-6 receiver.
// The receiver validates both IDs; constructing a command does not authorize
// invalid identities or a fallback to job-wide cancellation.
func NewCancelAttemptCommand(jobID, runID int64) QueueCommand {
	return QueueCommand{
		ProtocolVersion: QueueProtocolVersionCancelAttempt,
		Timestamp:       time.Now().UTC().Format(time.RFC3339Nano),
		Op:              OpCancelAttempt, JobID: jobID, RunID: runID,
	}
}

// NewStopCommand creates a command for graceful queue runner shutdown.
func NewStopCommand() QueueCommand {
	return QueueCommand{
		ProtocolVersion: queueProtocolVersionBase,
		Timestamp:       time.Now().UTC().Format(time.RFC3339Nano),
		Op:              OpStop,
	}
}

// NewHandoverStopCommandForRunnerPID exits an idle runner without consuming
// pending jobs, and fences the command to the runner selected for handover.
func NewHandoverStopCommandForRunnerPID(pid int) QueueCommand {
	return QueueCommand{
		ProtocolVersion:   QueueProtocolVersionHandoverStop,
		Timestamp:         time.Now().UTC().Format(time.RFC3339Nano),
		Op:                OpHandoverStop,
		ExpectedRunnerPID: pid,
	}
}

// NewStopCommandForRunnerPID limits a graceful stop to one verified legacy runner.
// This prevents a launchd-owned runner from consuming a tmux migration stop after
// the tmux process exits between the ownership probe and command append.
func NewStopCommandForRunnerPID(pid int) QueueCommand {
	cmd := NewStopCommand()
	cmd.ExpectedRunnerPID = pid
	return cmd
}

// NewRestartCommand creates a command for the queue runner to re-exec itself.
func NewRestartCommand() QueueCommand {
	return NewRestartCommandWithEnv(nil)
}

// NewRestartCommandWithEnv creates a restart command with environment overrides.
func NewRestartCommandWithEnv(env []string) QueueCommand {
	return QueueCommand{
		ProtocolVersion: queueProtocolVersionBase,
		Timestamp:       time.Now().UTC().Format(time.RFC3339Nano),
		Op:              OpRestart,
		Env:             env,
	}
}

// AppendCommandOptions configures the command append operation.
type AppendCommandOptions struct {
	Timeout time.Duration
}

// AppendCommand appends a command to the remote queue's command log.
// This is append-only - no locking required.
func AppendCommand(host string, cmd QueueCommand, opts AppendCommandOptions) error {
	// Serialize command to JSON (single line)
	jsonBytes, err := json.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("marshal command: %w", err)
	}
	jsonLine := string(jsonBytes)

	commandsFile := CommandsFilePath()
	appendCmd := buildAppendShellCommand(jsonLine, commandsFile)

	var stdout, stderr string
	if opts.Timeout > 0 {
		stdout, stderr, err = ssh.RunWithTimeout(host, appendCmd, opts.Timeout)
	} else {
		stdout, stderr, err = ssh.Run(host, appendCmd)
	}
	_ = stdout

	if err != nil {
		return &QueueAppendError{Op: "append command", Stderr: stderr, Err: err}
	}

	return nil
}

// buildAppendShellCommand constructs a shell command that appends a JSON line
// to the commands file.
func buildAppendShellCommand(jsonLine, commandsFile string) string {
	escaped := strings.ReplaceAll(jsonLine, "'", `'\''`)
	return fmt.Sprintf(
		`mkdir -p %s && printf '%%s\n' '%s' >> %s`,
		QueueDir,
		escaped,
		commandsFile,
	)
}

// AppendCommandLocal appends a command to a local commands file (for testing).
func AppendCommandLocal(commandsFile string, cmd QueueCommand) error {
	jsonBytes, err := json.Marshal(cmd)
	if err != nil {
		return fmt.Errorf("marshal command: %w", err)
	}

	if err := os.MkdirAll(filepath.Dir(commandsFile), 0755); err != nil {
		return fmt.Errorf("create directory: %w", err)
	}

	f, err := os.OpenFile(commandsFile, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("open commands file: %w", err)
	}
	defer f.Close()

	if _, err := f.Write(append(jsonBytes, '\n')); err != nil {
		return fmt.Errorf("write command: %w", err)
	}

	return nil
}

// RunnerState represents the queue runner's internal state.
type RunnerState struct {
	AgentVersion                      string                                `json:"agent_version,omitempty"`
	QueueProtocolVersion              int                                   `json:"queue_protocol_version,omitempty"`
	QueuedUpdateAcknowledgmentVersion int                                   `json:"queued_update_acknowledgment_version,omitempty"`
	UpdatedAt                         int64                                 `json:"updated_at,omitempty"`
	Capabilities                      []string                              `json:"capabilities,omitempty"`
	ArtifactNeedVersion               int                                   `json:"artifact_need_version,omitempty"`
	Cursor                            string                                `json:"cursor"`
	CursorLine                        int                                   `json:"cursor_line"`
	Pending                           []int64                               `json:"pending"`
	PendingRuns                       map[string]int64                      `json:"pending_runs,omitempty"`
	CanceledAttempts                  map[string]RunnerCanceledAttempt      `json:"canceled_attempts,omitempty"`
	AdmissionGeneration               int64                                 `json:"admission_generation,omitempty"`
	AdmissionCordoned                 bool                                  `json:"admission_cordoned,omitempty"`
	PendingReasons                    map[string]string                     `json:"pending_reasons,omitempty"`
	Preparing                         map[string]RunnerPreparingState       `json:"preparing,omitempty"`
	Current                           *int64                                `json:"current"`
	Running                           map[string]RunnerJobState             `json:"running,omitempty"`
	Finished                          map[string]RunnerFinishedState        `json:"finished,omitempty"`
	Rejected                          map[string]RunnerRejectedState        `json:"rejected,omitempty"`
	RefusedUpdates                    map[string]RunnerUpdateAcknowledgment `json:"refused_updates,omitempty"`
	AppliedUpdates                    map[string]RunnerUpdateAcknowledgment `json:"applied_updates,omitempty"`
	PendingPayloads                   map[string]RunnerPayloadState         `json:"pending_payloads,omitempty"`
	PendingPayloadInventoryComplete   bool                                  `json:"pending_payload_inventory_complete,omitempty"`
	PendingPayloadInventoryError      string                                `json:"pending_payload_inventory_error,omitempty"`
	// MoveAdmissions and MoveSourceRetirements are durable receiver receipts,
	// keyed by decimal run ID like CanceledAttempts. A lookup must match the
	// full identity in the record; a missing or other-identity record is
	// unknown, never released, retired or proof that nothing started.
	MoveAdmissions        map[string]RunnerMoveAdmission        `json:"move_admissions,omitempty"`
	MoveSourceRetirements map[string]RunnerMoveSourceRetirement `json:"move_source_retirements,omitempty"`
}

// MoveAdmissionState is the lifecycle of one destination move hold. The only
// transition is held -> released; nothing returns a released attempt to held
// or erases a hold other than an explicit safe supersession.
type MoveAdmissionState string

const (
	MoveAdmissionHeld     MoveAdmissionState = "held"
	MoveAdmissionReleased MoveAdmissionState = "released"
)

// Valid reports whether s is a state this protocol defines.
func (s MoveAdmissionState) Valid() bool {
	return s == MoveAdmissionHeld || s == MoveAdmissionReleased
}

// RunnerMoveAdmission is the receiver's durable record of one held
// destination attempt, committed with the command cursor that accepted or
// released it.
type RunnerMoveAdmission struct {
	JobID        int64              `json:"job_id"`
	RunID        int64              `json:"run_id"`
	MoveIntentID int64              `json:"move_intent_id"`
	State        MoveAdmissionState `json:"state"`
}

// Matches reports whether the record names exactly this attempt and intent.
func (a RunnerMoveAdmission) Matches(jobID, runID, moveIntentID int64) bool {
	return jobID > 0 && runID > 0 && moveIntentID > 0 &&
		a.JobID == jobID && a.RunID == runID && a.MoveIntentID == moveIntentID
}

// MoveSourceRetirementOutcome is the receiver's answer to one conditional
// queued-source retirement.
type MoveSourceRetirementOutcome string

const (
	// MoveSourceRetired: the exact attempt was still queued and never
	// started, the expected cordon generation was still applied, and the
	// attempt is now fenced by an exact cancel tombstone.
	MoveSourceRetired MoveSourceRetirementOutcome = "retired"
	// MoveSourceStarted: the exact attempt started (running, finished, or
	// positive start evidence). The source is preserved and wins.
	MoveSourceStarted MoveSourceRetirementOutcome = "source_started"
	// MoveSourceAdmissionChanged: the receiver no longer holds exactly the
	// expected cordon generation. Nothing was retired.
	MoveSourceAdmissionChanged MoveSourceRetirementOutcome = "admission_changed"
	// MoveSourceUnknownAttempt: queued, not-started ownership of the exact
	// attempt could not be verified. Nothing was retired or signaled.
	MoveSourceUnknownAttempt MoveSourceRetirementOutcome = "unknown_attempt"
)

// Valid reports whether o is an outcome this protocol defines.
func (o MoveSourceRetirementOutcome) Valid() bool {
	switch o {
	case MoveSourceRetired, MoveSourceStarted, MoveSourceAdmissionChanged, MoveSourceUnknownAttempt:
		return true
	}
	return false
}

// Final reports whether the outcome can never change for the same physical
// attempt: a retired attempt cannot start, and a started attempt cannot
// become unstarted.
func (o MoveSourceRetirementOutcome) Final() bool {
	return o == MoveSourceRetired || o == MoveSourceStarted
}

// RunnerMoveSourceRetirement is the receiver's durable receipt for one
// conditional queued-source retirement, committed with its command cursor.
type RunnerMoveSourceRetirement struct {
	JobID               int64                       `json:"job_id"`
	RunID               int64                       `json:"run_id"`
	MoveIntentID        int64                       `json:"move_intent_id"`
	AdmissionGeneration int64                       `json:"admission_generation"`
	Outcome             MoveSourceRetirementOutcome `json:"outcome"`
	Detail              string                      `json:"detail,omitempty"`
}

// Matches reports whether the receipt names exactly this attempt, intent and
// expected cordon generation.
func (r RunnerMoveSourceRetirement) Matches(jobID, runID, moveIntentID, admissionGeneration int64) bool {
	return jobID > 0 && runID > 0 && moveIntentID > 0 && admissionGeneration > 0 &&
		r.JobID == jobID && r.RunID == runID && r.MoveIntentID == moveIntentID &&
		r.AdmissionGeneration == admissionGeneration
}

// SupportsArtifactNeedVersion reports whether the runner can satisfy artifact
// needs of the given shape version. An agent that advertises the capability but
// predates the version field satisfies version 1 only.
func (s *RunnerState) SupportsArtifactNeedVersion(version int) bool {
	if s == nil || !s.Supports(CapabilityArtifactNeedV1) {
		return false
	}
	advertised := s.ArtifactNeedVersion
	if advertised == 0 {
		advertised = ArtifactNeedVersionNamedAssets
	}
	return advertised >= version
}

func (s *RunnerState) Supports(capability string) bool {
	if s == nil {
		return false
	}
	for _, candidate := range s.Capabilities {
		if candidate == capability {
			return true
		}
	}
	return false
}

// RunnerCanceledAttempt binds a durable execution fence to both identities.
// The map key is the decimal run ID; a conflicting job ID is never widened.
type RunnerCanceledAttempt struct {
	JobID int64 `json:"job_id"`
	RunID int64 `json:"run_id"`
}

// RunnerFinishedState records the runner's terminal entry for a job. The
// laptop needs presence-only awareness so the forward-reconcile path in
// ensureQueuedJobsOnRemote does not re-dispatch jobs the runner has already
// completed (which, after the archive-on-add fix, is no longer a no-op and
// would re-run them).
type RunnerFinishedState struct {
	RunID      int64 `json:"run_id,omitempty"`
	ExitCode   int   `json:"exit_code"`
	FinishedAt int64 `json:"finished_at"`
	// Runtime is the optional, explicitly versioned worker runtime evidence
	// for the exact finished attempt, fenced by RunID (see RunnerJobState).
	Runtime *RunnerJobRuntime `json:"runtime,omitempty"`
}

// RunnerPreparingState identifies an exact attempt whose inputs are being
// prepared while it remains pending on the runner.
type RunnerPreparingState struct {
	RunID int64 `json:"run_id"`
}

// RunnerUpdateAcknowledgment records whether one exact update was refused or applied.
type RunnerUpdateAcknowledgment struct {
	JobID    int64  `json:"job_id"`
	RunID    int64  `json:"run_id"`
	UpdateID int64  `json:"update_id"`
	Reason   string `json:"reason"`
}

// RunnerRejectedState records admission failure, not a process exit.
// RunID fences redispatch and reconciliation to the rejected attempt.
type RunnerRejectedState struct {
	RunID           int64  `json:"run_id"`
	RejectedAt      int64  `json:"rejected_at"`
	FailureReason   string `json:"failure_reason"`
	Detail          string `json:"detail,omitempty"`
	StagingBytes    int64  `json:"staging_bytes,omitempty"`
	StagingDuration int64  `json:"staging_duration_ms,omitempty"`
	StagingOutcome  string `json:"staging_outcome,omitempty"`
}

// RunnerPayloadState is one queue payload file observed while publishing the
// complete inventory. Omission is confirmed absence only when the enclosing
// RunnerState marks the inventory complete.
type RunnerPayloadState struct {
	Observation          string `json:"observation"`
	RunID                int64  `json:"run_id,omitempty"`
	UpdateID             int64  `json:"update_id,omitempty"`
	SourceManifestSHA256 string `json:"source_manifest_sha256,omitempty"`
	CommandSHA256        string `json:"submitted_command_sha256,omitempty"`
	QueuedUpdateHeld     bool   `json:"queued_update_held,omitempty"`
	Detail               string `json:"detail,omitempty"`
}

// RunnerJobRuntime is the explicitly versioned runtime block that the host's
// R2 state publisher embeds in one running or finished runner-state entry. It
// carries the worker's own evidence read from the attempt's .meta sidecar:
// the hostname the worker recorded for itself (its os.Hostname, not the
// requested placement) and the worker's setup clock. The JSON keys match
// db.AttemptRuntimeObservation so a transport block and the stored evidence
// stay the same schema; the schema version field is what makes later shapes
// detectable. It deliberately has no end field: a terminal end clock comes
// only from the producer's completion capture, never from runner
// observations.
type RunnerJobRuntime struct {
	SchemaVersion int    `json:"schema_version"`
	Host          string `json:"host,omitempty"`
	StartTime     int64  `json:"start_time,omitempty"`
}

// RunnerJobState captures per-job runtime state for concurrent execution.
type RunnerJobState struct {
	RunID           int64    `json:"run_id,omitempty"`
	StartedAt       int64    `json:"started_at"`
	WarmupUntil     int64    `json:"warmup_until"`
	LocalAllotment  int      `json:"local_allotment"`
	StagingBytes    int64    `json:"staging_bytes,omitempty"`
	StagingDuration int64    `json:"staging_duration_ms,omitempty"`
	StagingOutcome  string   `json:"staging_outcome,omitempty"`
	Samples         []int    `json:"samples,omitempty"`
	OverCount       int      `json:"over_count"`
	UnderCount      int      `json:"under_count"`
	GPUDevices      []string `json:"gpu_devices,omitempty"`
	GPUMemGB        int      `json:"gpu_mem_gb,omitempty"`
	StatusFile      string   `json:"status_file,omitempty"`
	Process         string   `json:"process,omitempty"`
	// Runtime is the optional, explicitly versioned worker runtime evidence
	// for the exact attempt (see RunnerJobRuntime). Omission is unknown
	// evidence: entries published by agents without the block never fall
	// back to a placement or a controller clock.
	Runtime *RunnerJobRuntime `json:"runtime,omitempty"`
}

// StateFileName returns the filename for the runner state file.
func StateFileName() string {
	return queueName + ".state.json"
}

// StateFilePath returns the full remote path to the state file.
func StateFilePath() string {
	return fmt.Sprintf("%s/%s", QueueDir, StateFileName())
}
