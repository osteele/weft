package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/osteele/weft/internal/dataplane"
)

// JobMetadata stores optional derived or cached metadata for a job.
type JobMetadata struct {
	CPU                   *JobCPUStats                        `json:"cpu,omitempty"`
	Resource              *ResourceUsage                      `json:"resource,omitempty"`
	Telemetry             *JobTelemetrySummary                `json:"telemetry,omitempty"`
	Dependencies          *JobDependencyMetadata              `json:"dependencies,omitempty"`
	Disk                  *JobDiskMetadata                    `json:"disk,omitempty"`
	Source                *JobSourceMetadata                  `json:"source,omitempty"`
	Agent                 *JobAgentMetadata                   `json:"agent,omitempty"`
	Reconciliation        *JobReconciliationMetadata          `json:"reconciliation,omitempty"`
	SubmissionNonce       string                              `json:"submission_nonce,omitempty"`
	BestEffortInputs      []string                            `json:"best_effort_inputs,omitempty"`
	WallTimeSeconds       int                                 `json:"wall_time_seconds,omitempty"`
	AllocationCheckpoint  *dataplane.AllocationCheckpointSpec `json:"allocation_checkpoint,omitempty"`
	CheckpointRequirement *dataplane.CheckpointRequirement    `json:"checkpoint_requirement,omitempty"`
	// InputsReplacedByCLI records an explicit --input selection or
	// --clear-inputs edit. Nonempty selections replace script inputs while
	// retaining project declarations. An empty selection suppresses project,
	// script, and inferred inputs across metadata refresh and retries.
	// Absent or false keeps merging current project and script declarations.
	InputsReplacedByCLI bool `json:"inputs_replaced_by_cli,omitempty"`
	// AutoInputsSuppressed prevents source/command inference from adding HF
	// inputs during submission, refresh and retry. Declarations remain required.
	AutoInputsSuppressed bool `json:"auto_inputs_suppressed,omitempty"`
	// GPUIdleTimeoutSeconds and StdoutSilenceTimeoutSeconds are per-job
	// hang-watchdog overrides (from [tool.weft] gpu-idle-timeout /
	// stdout-silence-timeout or the matching weft run flags). nil means the
	// agent picks by host cost tier; a non-nil zero disables that watchdog.
	GPUIdleTimeoutSeconds       *int `json:"gpu_idle_timeout_seconds,omitempty"`
	StdoutSilenceTimeoutSeconds *int `json:"stdout_silence_timeout_seconds,omitempty"`
	// DuplicateRunRisk is the job's own duplicate-run-risk policy (from
	// `weft run --duplicate-run-risk` or [tool.weft] duplicate-run-risk). It
	// overrides the global [autopilot] duplicate_run_risk for this job only;
	// empty means the global setting applies. It is a submission fact and is
	// carried across retry, restart, requeue, and re-placement. Read it with
	// Job.DuplicateRunRiskOverride, which reports an invalid stored value.
	DuplicateRunRisk JobDuplicateRunRisk `json:"duplicate_run_risk,omitempty"`
	// Attributes is opaque client key/value metadata set at submission
	// (`weft run --attr KEY=VALUE`, `weft queue add --attr KEY=VALUE`, or the
	// daemon submission path). Weft stores, filters, and displays attributes
	// and never reads them for behaviour: placement, admission, the runner,
	// remediation, and every scheduler path ignore them. There is no edit
	// path; the map is preserved across retry, restart, requeue, and move.
	Attributes map[string]string `json:"attributes,omitempty"`
	// Runtime is the worker's own physical runtime evidence for this exact
	// attempt (worker hostname and worker-recorded clocks), ingested from the
	// native worker's sidecar and completion record. It is attempt-local:
	// carryForwardPersistentMetadata deliberately starts a retry's evidence
	// empty because a worker observation of one attempt never describes
	// another.
	Runtime *AttemptRuntimeObservation `json:"runtime,omitempty"`
	// Publication is the job's durable publication admission evidence: the
	// source side's complete-provenance declaration (OriginsKnown) and every
	// sealed original-origin capture reference presented at admission. The
	// jobs INSERT itself carries it so the migration-00104 scope boundary
	// can match sealed original roots at admission time, the insertion
	// boundary binds the references in the same SQLite transaction, and
	// generic metadata writes preserve it — it is admission-time custody,
	// never caller-rewritable after the fact.
	Publication *PublicationAdmissionMetadata `json:"publication,omitempty"`
}

// JobReconciliationMetadata records durable evidence about an attempt whose
// remote execution outcome cannot be determined.
type JobReconciliationMetadata struct {
	StatusUnknownSince int64  `json:"status_unknown_since,omitempty"`
	UnresolvedAt       int64  `json:"unresolved_at,omitempty"`
	UnresolvedReason   string `json:"unresolved_reason,omitempty"`
}

// JobAgentMetadata stores durable worker capabilities requested by an
// authenticated automation job.
type JobAgentMetadata struct {
	RequiredCapabilities []string `json:"required_capabilities,omitempty"`
}

// JobSourceMetadata records the ordered source-root identity for a job.
type JobSourceMetadata struct {
	Hash      string                      `json:"hash,omitempty"`
	Roots     []JobSourceRootMetadata     `json:"roots,omitempty"`
	Warnings  []string                    `json:"warnings,omitempty"`
	Pin       *JobSourcePinMetadata       `json:"pin,omitempty"`
	Execution *JobSourceExecutionMetadata `json:"execution,omitempty"`
	// ReusedFrom records the immediate origin of a submitted closure that
	// `weft run --source-of` reused instead of capturing the working tree.
	// Absent for freshly captured closures. Its presence obliges every
	// dispatch transport to execute the recorded pin exactly; transports
	// that can only sync a live tree must refuse the job.
	ReusedFrom *JobSourceReuseMetadata `json:"reused_from,omitempty"`
}

// JobSourceReuseMetadata identifies the job (and, when the closure was taken
// from an attempt's own record, the exact attempt) whose submitted immutable
// source closure a new job reuses. AttemptID and AttemptNumber are zero when
// the closure came from an unplaced job's submission-time record, which is
// the only source identity such a job has.
type JobSourceReuseMetadata struct {
	JobID         int64 `json:"job_id"`
	AttemptID     int64 `json:"attempt_id,omitempty"`
	AttemptNumber int   `json:"attempt_number,omitempty"`
}

const (
	SourceIdentityManifestV2   = "source_manifest_v2"
	SourceIdentityCanonicalTar = "canonical_tar_sha256"

	SourceVerificationPending            = "pending"
	SourceVerificationVerified           = "verified"
	SourceVerificationMismatch           = "mismatch"
	SourceVerificationLegacyUnverifiable = "legacy-unverifiable"
	SourceVerificationObjectsUnavailable = "objects-unavailable"
)

// JobSourceExecutionMetadata records the source identity dispatched for one
// attempt and the worker's observed verification of that identity. Submitted
// and executed hashes are only comparable when their identity kinds match.
type JobSourceExecutionMetadata struct {
	SubmittedIdentityKind string `json:"submitted_identity_kind,omitempty"`
	SubmittedSHA256       string `json:"submitted_sha256,omitempty"`
	DispatchMode          string `json:"dispatch_mode,omitempty"`
	IdentityKind          string `json:"identity_kind,omitempty"`
	DispatchedSHA256      string `json:"dispatched_sha256,omitempty"`
	VerifiedSHA256        string `json:"verified_sha256,omitempty"`
	Verification          string `json:"verification,omitempty"`
	VerifiedAt            int64  `json:"verified_at,omitempty"`
	AgentVersion          string `json:"agent_version,omitempty"`
	RootCount             int    `json:"root_count,omitempty"`
}

// JobSourcePinMetadata is the immutable cloud source manifest captured before
// a job row becomes visible to dispatchers. Its absence identifies jobs that
// predate submit-time source pinning.
type JobSourcePinMetadata struct {
	Hash  string                     `json:"hash,omitempty"`
	Roots []JobSourcePinRootMetadata `json:"roots,omitempty"`
}

// JobSourcePinRootMetadata contains everything cloud dispatch needs without
// consulting the submitter's working tree.
type JobSourcePinRootMetadata struct {
	LocalPath     string                 `json:"local_path,omitempty"`
	MountBasename string                 `json:"mount_basename,omitempty"`
	MountRel      string                 `json:"mount_rel,omitempty"`
	Hash          string                 `json:"hash,omitempty"`
	R2Key         string                 `json:"r2_key,omitempty"`
	SizeBytes     int64                  `json:"size_bytes,omitempty"`
	Blobs         []dataplane.SourceBlob `json:"blobs,omitempty"`
}

// JobSourceRootMetadata records provenance for one synced source root.
type JobSourceRootMetadata struct {
	LocalPath     string                `json:"local_path,omitempty"`
	MountBasename string                `json:"mount_basename,omitempty"`
	MountRel      string                `json:"mount_rel,omitempty"`
	Origins       []string              `json:"origins,omitempty"`
	Hash          string                `json:"hash,omitempty"`
	R2Key         string                `json:"r2_key,omitempty"`
	SizeBytes     int64                 `json:"size_bytes,omitempty"`
	VCS           *JobSourceVCSMetadata `json:"vcs,omitempty"`
}

// JobSourceVCSMetadata records VCS provenance for one source root.
type JobSourceVCSMetadata struct {
	Type     string `json:"type,omitempty"`
	Revision string `json:"revision,omitempty"`
	ChangeID string `json:"change_id,omitempty"`
	Dirty    bool   `json:"dirty,omitempty"`
}

// JobDiskMetadata stores disk requirements for rental placement. DiskGB is a
// total instance disk floor; DiskMaxGB is a total instance disk ceiling;
// RuntimeDiskGB is explicit scratch/cache headroom beyond declared inputs and
// base overhead.
// See campaign-lifecycle.allium FreshRentalDiskEstimate for how the floor and
// the ceiling combine.
type JobDiskMetadata struct {
	DiskGB        int `json:"disk_gb,omitempty"`
	DiskMaxGB     int `json:"disk_max_gb,omitempty"`
	RuntimeDiskGB int `json:"runtime_disk_gb,omitempty"`
	// EstimatedRuntimeDiskGB is kept for compatibility with older job rows.
	EstimatedRuntimeDiskGB int `json:"estimated_runtime_disk_gb,omitempty"`
}

// IsEmpty reports whether no user-declared sizing is present. The derived
// EstimatedRuntimeDiskGB is a cached estimate rather than user intent, so it
// does not count.
func (d *JobDiskMetadata) IsEmpty() bool {
	return d == nil || (d.DiskGB <= 0 && d.DiskMaxGB <= 0 && d.RuntimeDiskGB <= 0)
}

// Equal reports whether two records declare the same sizing. Nil and empty
// records are equivalent.
func (d *JobDiskMetadata) Equal(other *JobDiskMetadata) bool {
	if d.IsEmpty() || other.IsEmpty() {
		return d.IsEmpty() && other.IsEmpty()
	}
	return d.DiskGB == other.DiskGB &&
		d.DiskMaxGB == other.DiskMaxGB &&
		d.RuntimeDiskGB == other.RuntimeDiskGB
}

// JobDependencyMetadata stores dependency semantics that cannot be encoded as
// host-local queue-runner deps (e.g., rental/cloud upstream dependencies).
// CloudAfter is the submit-time --after/--after-any ordering edge; it is not
// an artifact edge. CloudNeeds are --needs specs, which a rental satisfies
// only from exact-attempt R2 publications.
type JobDependencyMetadata struct {
	CloudAfter []JobDependencyRef `json:"cloud_after,omitempty"`
	CloudNeeds []string           `json:"cloud_needs,omitempty"`
}

// JobDependencyRef identifies a dependency on another logical job.
type JobDependencyRef struct {
	JobID        int64 `json:"job_id"`
	AllowFailure bool  `json:"allow_failure,omitempty"`
}

// ResourceUsage stores resource consumption captured when a job completes.
type ResourceUsage struct {
	UserCPUSecs  *float64 `json:"user_cpu_secs,omitempty"`
	SysCPUSecs   *float64 `json:"sys_cpu_secs,omitempty"`
	PeakRSSKB    *int64   `json:"peak_rss_kb,omitempty"`
	MaxGPUMemMiB *int64   `json:"max_gpu_mem_mib,omitempty"`
	GPUDevices   string   `json:"gpu_devices,omitempty"` // assigned CUDA device indices, e.g. "0" or "0,1"
}

// JobCPUStats summarizes CPU samples as percent of total cores.
type JobCPUStats struct {
	Latest  *float64 `json:"latest,omitempty"`
	Max     *float64 `json:"max,omitempty"`
	Mean    *float64 `json:"mean,omitempty"`
	Stddev  *float64 `json:"stddev,omitempty"`
	Samples int      `json:"samples,omitempty"`
}

// JobTelemetrySummary stores derived summary telemetry for a completed job run.
type JobTelemetrySummary struct {
	WallDurationS      float64                     `json:"wall_duration_s,omitempty"`
	ProcCPUUserSFinal  float64                     `json:"proc_cpu_user_s_final,omitempty"`
	ProcCPUSysSFinal   float64                     `json:"proc_cpu_sys_s_final,omitempty"`
	CPUCoreSeconds     float64                     `json:"cpu_core_seconds,omitempty"`
	MeanCPUCores       float64                     `json:"mean_cpu_cores,omitempty"`
	MaxRSSKB           int64                       `json:"max_rss_kb,omitempty"`
	AssignedGPUIndices []string                    `json:"assigned_gpu_indices,omitempty"`
	GPUs               []JobTelemetryDeviceSummary `json:"gpus,omitempty"`
}

// JobTelemetryDeviceSummary stores per-device derived telemetry.
type JobTelemetryDeviceSummary struct {
	GPUIndex           string   `json:"gpu_index"`
	GPUName            string   `json:"gpu_name,omitempty"`
	GPUActiveSeconds   float64  `json:"gpu_active_seconds,omitempty"`
	GPUMeanUtilPct     *float64 `json:"gpu_mean_util_pct,omitempty"`
	GPUMeanMemUtilPct  *float64 `json:"gpu_mean_mem_util_pct,omitempty"`
	GPUPeakMemMiB      int      `json:"gpu_peak_mem_mib,omitempty"`
	GPUSMClockMinMHz   *int     `json:"gpu_sm_clock_min_mhz,omitempty"`
	GPUSMClockMaxMHz   *int     `json:"gpu_sm_clock_max_mhz,omitempty"`
	GPUSMClockMeanMHz  *float64 `json:"gpu_sm_clock_mean_mhz,omitempty"`
	GPUMemClockMinMHz  *int     `json:"gpu_mem_clock_min_mhz,omitempty"`
	GPUMemClockMaxMHz  *int     `json:"gpu_mem_clock_max_mhz,omitempty"`
	GPUMemClockMeanMHz *float64 `json:"gpu_mem_clock_mean_mhz,omitempty"`
}

func decodeJobMetadata(value sql.NullString) *JobMetadata {
	if !value.Valid {
		return nil
	}
	raw := strings.TrimSpace(value.String)
	if raw == "" {
		return nil
	}
	var meta JobMetadata
	if err := json.Unmarshal([]byte(raw), &meta); err != nil {
		return nil
	}
	return &meta
}

func encodeJobMetadata(meta *JobMetadata) (interface{}, error) {
	if meta == nil {
		return nil, nil
	}
	data, err := json.Marshal(meta)
	if err != nil {
		return nil, fmt.Errorf("encode job metadata: %w", err)
	}
	return string(data), nil
}

// RecordAttemptSourceExecution merges a worker observation into its exact
// physical attempt. The submitted identity comes from that attempt's fresh pin;
// unrelated metadata, including fields unknown to this process, is preserved.
func RecordAttemptSourceExecution(ctx context.Context, database *sql.DB, jobID, attemptID int64, observed JobSourceExecutionMetadata) (bool, error) {
	observed.SubmittedIdentityKind = ""
	observed.SubmittedSHA256 = ""
	changed := false
	err := retryWriteTxOnDatabaseLocked(ctx, database, "record attempt source execution", func(tx *sql.Tx) error {
		changed = false
		var pinHash, current sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT
			json_extract(job_metadata, '$.source.pin.hash'),
			json_extract(job_metadata, '$.source.execution')
			FROM job_attempts WHERE job_id = ? AND id = ?`, jobID, attemptID).Scan(&pinHash, &current); err != nil {
			return fmt.Errorf("read source metadata for job %d attempt %d: %w", jobID, attemptID, err)
		}
		execution := observed
		if pinHash.Valid && pinHash.String != "" {
			execution.SubmittedIdentityKind = SourceIdentityManifestV2
			execution.SubmittedSHA256 = pinHash.String
			if execution.IdentityKind == SourceIdentityManifestV2 &&
				(execution.DispatchedSHA256 != pinHash.String ||
					execution.VerifiedSHA256 != "" && execution.VerifiedSHA256 != pinHash.String) {
				execution.Verification = SourceVerificationMismatch
			}
		}
		if current.Valid {
			var previous JobSourceExecutionMetadata
			if err := json.Unmarshal([]byte(current.String), &previous); err != nil {
				return fmt.Errorf("decode source metadata for job %d attempt %d: %w", jobID, attemptID, err)
			}
			if previous == execution {
				return nil
			}
		}
		data, err := json.Marshal(execution)
		if err != nil {
			return err
		}
		if _, err := tx.ExecContext(ctx, `UPDATE job_attempts
			SET job_metadata = json_set(COALESCE(NULLIF(job_metadata, ''), '{}'),
				'$.source', json_set(COALESCE(json_extract(job_metadata, '$.source'), '{}'),
					'$.execution', json(?)))
			WHERE job_id = ? AND id = ?`, string(data), jobID, attemptID); err != nil {
			return err
		}
		changed = true
		return nil
	})
	return changed && err == nil, err
}
