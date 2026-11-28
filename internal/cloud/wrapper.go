package cloud

import (
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/jobspend"
)

// AgentJob describes a job for the campaign manifest, used by weft-agent run-instance.
type AgentJob struct {
	// Presence is preserved: nil is undeclared, zero explicitly clears only the job cap.
	MaxSpendCents *int            `json:"max_spend_cents,omitempty"`
	SpendGrant    *jobspend.Grant `json:"spend_grant,omitempty"`
	// SpendDeadline is local runtime state; never accepted from the controller.
	SpendDeadline int64 `json:"-"`
	ID            int64 `json:"id"`
	RunID         int64 `json:"run_id,omitempty"`
	// AttemptID and CohortID identify an opt-in hedged execution. RunID remains
	// the job-attempt identity for legacy markers and cancellation requests.
	AttemptID   int64 `json:"hedge_attempt_id,omitempty"`
	CohortID    int64 `json:"hedge_cohort_id,omitempty"`
	Speculative bool  `json:"speculative,omitempty"`
	// SpeculativeDeadlineUnix bounds this attempt through setup, command
	// execution, and publication wait unless a durable authority grant adopts
	// it as retained work.
	SpeculativeDeadlineUnix int64                                    `json:"speculative_deadline_unix,omitempty"`
	Command                 string                                   `json:"cmd"`
	Dir                     string                                   `json:"dir,omitempty"`
	SlotGPU                 bool                                     `json:"slot_gpu,omitempty"`
	Tags                    []string                                 `json:"tags,omitempty"`
	Priority                int                                      `json:"priority,omitempty"`
	SpeculativeOrder        int                                      `json:"speculative_order,omitempty"`
	UsesGPU                 bool                                     `json:"uses_gpu,omitempty"`
	GPU                     string                                   `json:"gpu,omitempty"`
	GPUClass                string                                   `json:"gpu_class,omitempty"`
	GPUCount                int                                      `json:"gpu_count,omitempty"`
	GPUCapacityGB           int                                      `json:"gpu_capacity_gb,omitempty"`
	GPUMemGB                int                                      `json:"gpu_mem_gb,omitempty"`
	Interconnect            string                                   `json:"interconnect,omitempty"`
	Platform                string                                   `json:"platform,omitempty"`
	CPUCores                int                                      `json:"cpu_cores,omitempty"`
	SetupPolicy             string                                   `json:"setup,omitempty"` // "" = auto-detect, "none" = the job owns its environment
	WallTimeSeconds         int                                      `json:"wall_time_seconds,omitempty"`
	AllocationCheckpoint    *dataplane.AllocationCheckpointSpec      `json:"allocation_checkpoint,omitempty"`
	CheckpointAdmission     *dataplane.AllocationCheckpointAdmission `json:"checkpoint_admission,omitempty"`
	CheckpointRequirement   *dataplane.CheckpointRequirement         `json:"checkpoint_requirement,omitempty"`
	// GPUIdleTimeoutSeconds and StdoutSilenceTimeoutSeconds are per-job
	// hang-watchdog overrides. nil = the agent picks by host cost tier;
	// non-nil zero = that watchdog is disabled. Older agents ignore unknown
	// fields and keep the cost-tier defaults.
	GPUIdleTimeoutSeconds       *int     `json:"gpu_idle_timeout_seconds,omitempty"`
	StdoutSilenceTimeoutSeconds *int     `json:"stdout_silence_timeout_seconds,omitempty"`
	OutputDirs                  []string `json:"output_dirs,omitempty"`
	Outputs                     []string `json:"outputs,omitempty"`
	Produces                    []string `json:"produces,omitempty"`
	Needs                       []string `json:"needs,omitempty"`
	// Inputs are the declared input refs (e.g. "hf:Qwen/Qwen2.5-7B").
	// Used by the agent to identify which HF cache entries belong to the
	// current workload vs. stale assets from prior reuse.
	Inputs []string `json:"inputs,omitempty"`
	// BestEffortInputs are a subset of Inputs inferred only from source/command
	// auto-detection. The agent stages them opportunistically.
	BestEffortInputs []string               `json:"best_effort_inputs,omitempty"`
	Payloads         []dataplane.JobPayload `json:"payloads,omitempty"`
	// CloudNeeds are the job's only --needs authority: exact R2 keys of the
	// selected producer attempt's positively verified publication. No
	// producer reference, shared launch, or local producer file substitutes
	// for them.
	CloudNeeds []CloudNeed `json:"cloud_needs,omitempty"`
	// RestagedOutputs is true when Weft restored this job's previous attempt
	// outputs from R2 before starting the command on a fresh instance.
	RestagedOutputs bool          `json:"restaged_outputs,omitempty"`
	Env             []string      `json:"env,omitempty"`
	SourceMounts    []SourceMount `json:"source_mounts,omitempty"`
	// SourceManifestSHA256 and SourceRootCount record the submitted immutable
	// manifest whose mounts are positively admitted before native execution.
	// They are evidence inputs, not proof by themselves; the runner receipt is
	// emitted only after admitVerifiedSourceMounts succeeds.
	SourceManifestSHA256 string `json:"source_manifest_sha256,omitempty"`
	SourceRootCount      int    `json:"source_root_count,omitempty"`
}

// SourceMount describes one content-addressed source root mounted on a rental.
type SourceMount struct {
	R2Key         string                 `json:"r2_key"`
	RemoteDir     string                 `json:"remote_dir"`
	LocalDir      string                 `json:"local_dir,omitempty"`
	MountBasename string                 `json:"mount_basename,omitempty"`
	Hash          string                 `json:"hash,omitempty"`
	Blobs         []dataplane.SourceBlob `json:"blobs,omitempty"`
}

// CloudNeed is a resolved artifact dependency for a rental agent job.
type CloudNeed = dataplane.ArtifactNeed

// CampaignManifest is uploaded to R2 by the controller and read by weft-agent run-instance.
type CampaignManifest struct {
	Jobs            []AgentJob `json:"jobs"`
	SelfDestructCmd string     `json:"self_destruct_cmd"`
	// SpeculativeDeadlineUnix is the wall-clock deadline for all unadopted
	// work in this cohort. Per-job values, when present, take precedence.
	SpeculativeDeadlineUnix int64             `json:"speculative_deadline_unix,omitempty"`
	Env                     map[string]string `json:"env,omitempty"`
	SkipWorkdirDeletion     bool              `json:"skip_workdir_deletion,omitempty"`
	GPUWarmup               bool              `json:"gpu_warmup,omitempty"`
	// CostPerHourCents is the whole-instance cost used by the agent to pick
	// hang-watchdog thresholds. Zero = unknown (use conservative thresholds).
	CostPerHourCents int `json:"cost_per_hour_cents,omitempty"`
	// Provider must agree with the bootstrap AdmissionProvider declaration
	// before native teardown can bind runtime identity. Provider and
	// InstanceType are also exposed via WEFT_PROVIDER / WEFT_INSTANCE_TYPE.
	Provider     string `json:"provider,omitempty"`
	InstanceType string `json:"instance_type,omitempty"`
	// RequestedDiskGB is the container disk weft asked the provider to
	// allocate. The agent probes the actual mounted disk at startup and
	// fails fast (infra_failure) if the provider silently delivered
	// substantially less.
	RequestedDiskGB int `json:"requested_disk_gb,omitempty"`
	// RequiredDriverMajor is the minimum NVIDIA driver major version that
	// the wheels installed by this campaign's jobs need at runtime, derived
	// from the placement-time MinDriverVersion. The agent queries
	// nvidia-smi at startup and fails fast as a non-retryable placement
	// defect when the host's driver is below this. Defense in depth: at offer-search time some
	// providers don't expose driver_version (RunPod) so we may have landed
	// on an old-driver host even with the cuda/driver floors applied. Zero
	// means no check (job has no driver floor).
	RequiredDriverMajor int `json:"required_driver_major,omitempty"`
	// Drain holds the upload-drain gate tunables. Zero fields fall back
	// to the r2upload package defaults.
	Drain DrainSettings `json:"drain,omitempty"`
	// Publication bounds deferred post-job work on the agent. Zero fields use
	// the agent defaults.
	Publication PublicationSettings `json:"publication,omitempty"`
	// Supervisor configures the on-instance supervisor (ADR 0029). Zero
	// fields use the agent defaults, which equal the reconciler's.
	Supervisor SupervisorSettings `json:"supervisor,omitempty"`
}

// SupervisorSettings are the thresholds the on-instance supervisor applies
// to the agent's own reported state. They mirror the reconciler's so the two
// adjudicators agree; see campaign-lifecycle.allium § RentalSelfSupervision.
type SupervisorSettings struct {
	// Independent instance-total authorization, measured from before provider
	// dispatch, not agent restart. Legacy absent fields do not loosen DB caps.
	InstanceSpendDeadlineUnixNano int64  `json:"instance_spend_deadline_unix_nano,omitempty"`
	InstanceMaxSpendCents         int    `json:"instance_max_spend_cents,omitempty"`
	InstanceSpendScope            string `json:"instance_spend_scope,omitempty"`
	// Disabled turns every on-instance rule off. The reconciler is then the
	// only adjudicator, as before ADR 0029.
	Disabled bool `json:"disabled,omitempty"`
	// SetupStallSeconds bounds how long the agent may report one pre-command
	// phase (setup:<job> or gpu_warmup:<job>) without changing it. The
	// launcher sends the learned setup-survival terminate threshold when one
	// exists. Zero uses 45 minutes, the reconciler's fallback.
	SetupStallSeconds int `json:"setup_stall_seconds,omitempty"`
	// StagingSeconds bounds how long the agent may report staging:<job> —
	// source recovery and cloud artifact staging before the job's .started
	// marker — without changing it. Input downloads retain rclone's idle I/O
	// and connection timeouts, without an elapsed transfer limit. This is
	// the backstop for a staging step that hangs overall. Zero uses 60 minutes.
	StagingSeconds int `json:"staging_seconds,omitempty"`
	// StartingSeconds bounds how long the agent may report "starting", the
	// phase from process start until it records its first job phase. Zero
	// uses 30 minutes.
	StartingSeconds int `json:"starting_seconds,omitempty"`
	// AgentDeadGraceSeconds is how long the supervisor waits after the agent
	// process disappears before destroying the instance. Zero uses 60s.
	AgentDeadGraceSeconds int `json:"agent_dead_grace_seconds,omitempty"`
	// SpeculativeDeadlineUnix bounds setup, command execution, and publication
	// wait for unadopted work, including when the controller is offline. A
	// locally observed durable authority grant exempts its selected attempt.
	SpeculativeDeadlineUnix int64 `json:"speculative_deadline_unix,omitempty"`
	// MaxLifetimeSeconds bounds the whole rental, measured from agent start.
	// Zero means no lifetime bound. The launcher sets it from the launch's
	// MaxTimeSeconds (which `max_runtime` populates) plus its grace period
	// plus SupervisorDrainAllowanceSeconds. It is the fallback bound: the
	// live bound is the authorized end time the agent publishes beside the
	// supervisor markers, which moves when the agent extends the rental
	// (grace extension, grace resubmit).
	MaxLifetimeSeconds int `json:"max_lifetime_seconds,omitempty"`
}

// SupervisorDrainAllowanceSeconds is the post-budget slack both sides add
// to the rental's lifetime bound: the launcher adds it to MaxTime plus the
// grace period when it computes MaxLifetimeSeconds, and the on-instance
// supervisor fires its Lifetime rule this long after the agent's published
// authorized end. One constant so the two adjudicators cannot disagree.
const SupervisorDrainAllowanceSeconds = 20 * 60

type PublicationSettings struct {
	Workers          int   `json:"workers,omitempty"`
	QueueCapacity    int   `json:"queue_capacity,omitempty"`
	MaxRetainedBytes int64 `json:"max_retained_bytes,omitempty"`
}

// DrainSettings mirrors the user-facing config.CloudDrainConfig in a form
// that travels in the campaign manifest. Seconds-valued ints (rather than
// time.Duration) keep the JSON cleanly readable for humans inspecting the
// manifest in R2.
type DrainSettings struct {
	StallTimeoutSeconds        int   `json:"stall_timeout_seconds,omitempty"`
	InitialStallTimeoutSeconds int   `json:"initial_stall_timeout_seconds,omitempty"`
	HeartbeatTimeoutSeconds    int   `json:"heartbeat_timeout_seconds,omitempty"`
	FloorThroughputBytesPerSec int64 `json:"floor_throughput_bytes_per_sec,omitempty"`
	MaxDrainSeconds            int   `json:"max_drain_seconds,omitempty"`
	BaselineSeconds            int   `json:"baseline_seconds,omitempty"`
	MarkerTimeoutSeconds       int   `json:"marker_timeout_seconds,omitempty"`
	// PaceCheckAfterSeconds: warmup before slow-pace gate activates. Negative
	// disables. Zero → r2upload default.
	PaceCheckAfterSeconds int `json:"pace_check_after_seconds,omitempty"`
	// MinThroughputFraction: required fraction of FloorThroughput (avg over
	// drain lifetime) after warmup. Negative disables. Zero → r2upload default.
	MinThroughputFraction float64 `json:"min_throughput_fraction,omitempty"`
}

// AgentReadyFile is written by the agent once it has loaded its manifest and
// started its supervisor sidecar. The bootstrap shell's ready deadline
// destroys the instance if the file has not appeared (ADR 0029).
const AgentReadyFile = "/var/run/weft-agent-ready"
