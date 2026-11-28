package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/status"
)

// launchSelectColumns is the column list for SELECT queries on launches.
const launchSelectColumns = `id, campaign_id, status, provider, gpu_spec, gpu_class, gpu_mem_gb,
		max_spend_cents, max_time_seconds, actual_spend_cents,
		created_at, ready_at, launched_at, ended_at,
		bootstrap_deadline_unix, agent_ready_at_unix,
		resolved_gpu_name, cost_per_hour_cents, num_gpus, dl_perf, reliability,
		inet_down_mbps, inet_up_mbps, nvlink_bandwidth, cuda_version,
		cpu_cores_effective, cpu_name, ram_gb,
		provider_instance_id, data_center,
		instance_role, donor_instance_id, seed_download_secs, seed_copy_secs, replaced_instance_id,
		grace_period_seconds, grace_started_at, grace_deadline,
		termination_reason, termination_detail,
		disk_gb, provisioned_inputs,
		termination_requested_at, termination_intent_json,
		results_verified, results_verify_detail,
		machine_id, docker_image,
		provider_running_at,
		instance_type, runpod_cloud_type, max_bid_price_cents, on_demand_ref_cents,
		cordoned, cordon_reason, cordoned_at,
		hedge_cohort_id, first_onstart_probe_seen_unix, driver_version, gpu_probe_json, rental_budget_id`

// Launch status constants (same values used for both Launch and Campaign).
const (
	LaunchStatusPlanned   = "planned"
	LaunchStatusLaunching = "launching"
	LaunchStatusRunning   = "running"
	LaunchStatusPaused    = "paused"
	LaunchStatusGrace     = "grace"
	LaunchStatusCompleted = "completed"
	LaunchStatusFailed    = "failed"
	LaunchStatusCancelled = "canceled"
)

// Termination reason constants for Launch.TerminationReason.
const (
	TerminationReasonCompleted        = "completed"
	TerminationReasonProviderFailure  = "provider_failure"
	TerminationReasonJobFailure       = "job_failure"
	TerminationReasonDiskFull         = "disk_full"
	TerminationReasonInfraFailure     = "infra_failure"
	TerminationReasonBootstrapTimeout = "bootstrap_timeout"
	TerminationReasonCancelled        = "canceled"
	TerminationReasonPhaseStall       = "phase_stall"
	// TerminationReasonSpendCapReached marks an instance stopped because it
	// reached the spend ceiling its jobs declared. Deliberately not retryable
	// and not infrastructure: relaunching would spend past the same ceiling,
	// and the stop is a user policy decision rather than a fault.
	TerminationReasonSpendCapReached = "spend_cap_reached"
	TerminationReasonPreempted       = "preempted"
	TerminationReasonUnknown         = "unknown"
	// TerminationReasonWeftBug labels failures attributable to a
	// weft-side defect rather than the machine, network, or provider.
	// Excluded from the survival model so a class of self-inflicted
	// failures doesn't poison machine-level priors.
	TerminationReasonWeftBug = "weft_bug"
	// TerminationReasonProviderTimeout labels failures where weft's CLI call
	// to the provider exceeded its per-command deadline (cloud.ErrProviderCommandTimeout).
	// These reflect transient provider-API slowness, not a real machine or
	// workload failure, so they are excluded from the clustered-failures
	// signal (see IsTransientInstanceTermination) while remaining visible
	// in the recent-failed-instances table for cost/postmortem accounting.
	TerminationReasonProviderTimeout = "provider_timeout"
	// TerminationReasonOfferUnavailable labels a launch whose provider create
	// failed because every offer tried was gone (sold out between search and
	// create), so no rental ever existed. That is a market race, not an
	// infrastructure fault: it is retryable but deliberately not in
	// InfrastructureTerminationReasons, and its job attempts are recorded
	// cancelled rather than orphaned, so the runaway breaker and the
	// orphan-streak warning do not count it.
	TerminationReasonOfferUnavailable = "offer_unavailable"
	// TerminationReasonUploadStall labels self-destructs triggered by the
	// agent's upload-drain layer when R2 uploads stall repeatedly with no
	// progress, indicating that this instance has lost effective R2
	// connectivity even though SSH/heartbeat may still appear healthy.
	// Retryable: a fresh instance on a different network path usually works.
	TerminationReasonUploadStall = "upload_stall"
	// TerminationReasonAccountCreditExhausted labels failures attributable to
	// the operator's provider account running out of credit — either a
	// CreateInstance call rejected with an explicit "account lacks credit"
	// error, or a running instance destroyed mid-flight when the provider
	// stopped billing. Excluded from the survival model because these
	// failures say nothing about the machine, SKU, or provider region.
	//
	// The runtime-destruction case has no programmatic signal in the
	// provider response (Vast.ai just reports the instance as destroyed),
	// so the only path to this reason today is the operator running
	// `weft instance mark-credit-exhausted` after the fact. The
	// CreateInstance-time path still records `provider_failure` plus a
	// substring-matched detail; wiring that path through this constant
	// requires the call-site survey described in docs/planning/ROADMAP.md
	// § "Structured termination reasons for credit exhaustion".
	TerminationReasonAccountCreditExhausted = "account_credit_exhausted"
	// TerminationReasonInvalidRequest labels failures where the job spec or
	// its declared inputs are internally inconsistent — e.g. a --needs
	// artifact that the producer job did not produce. These are not provider
	// failures and not weft bugs; they should not train the survival model.
	TerminationReasonInvalidRequest = "invalid_request"
)

// IsRetryableTermination reports whether a failed cloud instance should be
// automatically relaunched. Derived from db.ClassifyTermination: the launch
// must have failed, and its disposition must be retry (try again on a fresh
// rental with backoff) or wait (requeue the jobs; the autopilot places them
// on the next market observation). Job-level failures, policy stops (user
// cancellation, spend cap), account credit exhaustion, weft_bug and
// completed instances are not retryable.
func IsRetryableTermination(ci *Launch) bool {
	if ci == nil || ci.Status != LaunchStatusFailed {
		return false
	}
	_, disposition := ClassifyTermination(ci.TerminationReason)
	return disposition == FailureDispositionRetry || disposition == FailureDispositionWait
}

// IsInfrastructureTermination reports whether a failed cloud instance ended
// for an infrastructure-side reason that should NOT count against the
// runaway breaker's orphan-churn or no-progress-chain tallies. Derived from
// db.ClassifyTermination: the reason's attribution must be rental (the
// machine or the provider's delivery of it). Unknown and empty reasons are
// excluded so the breaker still trips on unexplained failures.
func IsInfrastructureTermination(reason string) bool {
	attribution, _ := ClassifyTermination(reason)
	return attribution == FailureAttributionRental
}

// InfrastructureTerminationReasons returns the termination_reason values that
// IsInfrastructureTermination treats as infrastructure-side, suitable for
// constructing SQL `NOT IN (...)` filters with sqlPlaceholders. Computed from
// the ClassifyTermination table in the declaration order of the
// TerminationReason* constants, so the order is stable.
func InfrastructureTerminationReasons() []string {
	var reasons []string
	for _, tc := range terminationClassifications {
		if tc.attribution == FailureAttributionRental {
			reasons = append(reasons, tc.reason)
		}
	}
	return reasons
}

// IsTransientInstanceTermination reports whether a termination reason reflects
// a transient provider-side condition (provider CLI/API timeouts) rather than
// a real machine, network, or workload failure. Such terminations should not
// contribute to the clustered-failures common-factor signal — a slow vast.ai
// API hour does not constitute a "provider outage" worth flagging.
func IsTransientInstanceTermination(reason string) bool {
	return reason == TerminationReasonProviderTimeout
}

// IsNormalInstanceTermination reports whether a termination reason represents a
// normal instance lifecycle outcome rather than an operational failure.
func IsNormalInstanceTermination(reason string) bool {
	switch reason {
	case TerminationReasonCompleted, TerminationReasonJobFailure, TerminationReasonCancelled:
		return true
	default:
		return false
	}
}

// Launch represents a single cloud GPU deployment (e.g. one Vast.ai instance).
type Launch struct {
	ID                 int64
	CampaignID         *int64
	Status             string
	Provider           string
	GPUSpec            string
	GPUClass           string
	GPUMemGB           int
	VastaiInstanceID   string // legacy; use ProviderInstanceID for new code
	ProviderInstanceID string // provider-neutral instance ID
	MaxSpendCents      int
	RentalBudgetID     int64 // Shared budget scope; 0 means this launch is unbudgeted.
	MaxTimeSeconds     int
	ActualSpendCents   int
	CreatedAt          int64
	ReadyAt            *int64 // cloud instance ready (before SSH setup)
	LaunchedAt         *int64
	EndedAt            *int64
	// BootstrapDeadlineUnix is the absolute deadline by which the agent
	// should have come up. Set by LaunchInstance from the configured
	// bootstrap-terminate timeout; backfilled for pre-#4 rows by
	// migration. The reconciler reads it directly to decide whether
	// bootstrap has stalled.
	BootstrapDeadlineUnix *int64
	// AgentReadyAtUnix is set by the live-state sync the first time the
	// agent's bootstrap_stage transitions to "ready" (or, equivalently,
	// the first job starts running). It stays set across restarts and
	// gives the move-to-new "claim after agent ready" path a concrete
	// per-launch signal to consult.
	AgentReadyAtUnix *int64
	// FirstOnStartProbeSeenUnix is set the first time sync observes the
	// instance's OnStart probe key in R2. It is the closest signal we
	// have to "the container actually executed and had network", and
	// the input data to a future per-provider survival fit that will
	// replace the fixed dudVastTimeout. See migration 00009 and the
	// "Open" note in specs/campaign-lifecycle.allium § DudVastDetection.
	FirstOnStartProbeSeenUnix *int64
	DataCenter                string // data center / geolocation of the instance
	InstanceRole              string // "worker" or "donor"
	DonorInstanceID           *int64 // DB ID of the donor instance that seeded this worker (data locality)
	SeedDownloadSecs          *int   // on donor: total download duration (HF + uv)
	SeedCopySecs              *int   // on worker: copy-from-donor duration
	ReplacedInstanceID        *int64 // DB ID of the failed instance this one replaces (relaunch chain)
	// HedgeCohortID, when non-nil, is the launch ID of the primary in a
	// hedged-launch cohort. All members of a cohort (primary + probes)
	// share the same value, which by convention is the primary's own
	// launch_id. Probes have no claimed jobs at launch time. Once any
	// cohort member reaches agent_ready, the others are culled. See
	// campaign-lifecycle.allium § HedgeCohortCull.
	HedgeCohortID *int64

	// Grace period (failure-tolerant rental sessions)
	GracePeriodSeconds int    // configured grace period duration (0 = disabled)
	GraceStartedAt     *int64 // when the grace period started
	GraceDeadline      *int64 // when the grace period expires

	// Termination classification
	TerminationReason      string // "completed", "provider_failure", "job_failure", "disk_full", "infra_failure", "preempted", "canceled"
	TerminationDetail      string // human-readable detail for the termination reason
	TerminationRequestedAt *int64
	TerminationIntent      *instanceintent.Marker

	// Result verification (set by reconciler from R2 completion manifest)
	// nil = not checked (legacy marker), true = all uploads OK, false = uploads partial/failed
	ResultsVerified *bool
	// ResultsVerifyDetail is a reason code explaining a false ResultsVerified:
	// ResultsVerifyDetailUploadsIncomplete or ResultsVerifyDetailManifestMissingJobs.
	// Empty when verified or not yet evaluated.
	ResultsVerifyDetail string

	// Instance capacity (for reuse matching)
	DiskGB            int      // Container disk allocation requested at create (max of createOpts.DiskGB and group estimate); not the host machine's total disk.
	ProvisionedInputs []string // Input refs provisioned at launch (e.g., "hf:meta-llama/Llama-3-8B")

	// Offer metadata (captured at launch)
	ResolvedGPUName  string
	CostPerHourCents int
	NumGPUs          int
	DLPerf           float64
	Reliability      float64
	InetDownMbps     float64
	InetUpMbps       float64
	// NVLinkBandwidth is the provider-measured intra-host NVLink bandwidth.
	// Nil means the provider did not report a measurement; zero is a reported
	// absence and must remain distinct from unknown for topology matching.
	NVLinkBandwidth *float64
	CUDAVersion     float64
	// DriverVersion is the NVIDIA driver version the machine runs, as a dotted
	// string ("550.90.07"). Recorded from the offer at launch (Vast.ai) or the
	// post-create probe (RunPod). Empty means unknown: RunPod offers carry no
	// driver at search, and rows predate the column — reuse then cannot
	// re-check a driver-major floor and falls back to launch-time enforcement.
	DriverVersion string
	// GPUProbe is nil for older instances, not a zero-valued observation.
	GPUProbe *compat.GPUProbe
	CPUCores int
	CPUName  string
	RAMGB    int

	// Provider machine identifier (for reliability tracking)
	MachineID string

	// DockerImage is the Docker image used for this instance (e.g. "nvidia/cuda:12.4.1-runtime-ubuntu22.04").
	DockerImage string

	// ProviderRunningAt is when the cloud provider first reported the instance
	// as "running" (Docker container started, onstart can execute). Bootstrap
	// timeout is measured from this timestamp, not LaunchedAt.
	ProviderRunningAt *int64

	// Rental type and pricing metadata (for preemptible / interruptible
	// instance analysis).
	InstanceType     string // "on-demand" or "interruptible"; empty for pre-migration rows
	RunpodCloudType  string // "community" or "secure"; empty for non-RunPod and pre-migration rows
	MaxBidPriceCents *int   // Bid ceiling paid on interruptible offers; nil for on-demand
	OnDemandRefCents *int   // Cheapest concurrent on-demand $/hr at launch, for the same GPU class; nil if not captured

	// Cordon: when true, autopilot/reuse skips this instance for new job
	// placement. The instance keeps running and its current job continues;
	// only new routing is suppressed. CordonReason is an optional human-
	// readable note. CordonedAt is the unix timestamp the cordon was set.
	Cordoned     bool
	CordonReason string
	CordonedAt   *int64
}

// BootstrapOrigin returns the best timestamp to measure bootstrap elapsed time
// from: ProviderRunningAt if known (when the container started), otherwise
// LaunchedAt (when the instance was created).
func (c *Launch) BootstrapOrigin() *int64 {
	if c.ProviderRunningAt != nil {
		return c.ProviderRunningAt
	}
	return c.LaunchedAt
}

// CordonDetail returns the human-readable detail string shown after the
// "Cordoned:" label in status/watch output. Empty when not cordoned.
func (c *Launch) CordonDetail() string {
	if c == nil || !c.Cordoned {
		return ""
	}
	prefix := "yes"
	if c.CordonReason != "" {
		prefix = c.CordonReason
	}
	return prefix + " (no new jobs will be routed here)"
}

// DisplayGPUSpec returns a human-readable GPU spec string, falling back to
// GPUClass if GPUSpec is empty, and appending the resolved GPU name if known.
func (c *Launch) DisplayGPUSpec() string {
	spec := c.GPUSpec
	if spec == "" {
		spec = c.GPUClass
	}
	if c.ResolvedGPUName != "" {
		return fmt.Sprintf("%s (%s)", c.ResolvedGPUName, spec)
	}
	return spec
}

// DisplayGPUBrief returns a compact, instance-hardware-focused GPU label for
// headings and table columns (for example: "RTX 4090 24GB", "2x A100 80GB").
func (c *Launch) DisplayGPUBrief() string {
	model := c.displayGPUModelName()
	if model == "" {
		return ""
	}
	parts := []string{model}
	if c.GPUMemGB > 0 {
		parts = append(parts, fmt.Sprintf("%dGB", c.GPUMemGB))
	}
	label := strings.Join(parts, " ")
	if c.NumGPUs > 1 {
		return fmt.Sprintf("%dx %s", c.NumGPUs, label)
	}
	return label
}

// DisplayGPUDetails returns a detailed GPU line for instance status blocks
// (for example: "RTX 4090, 24GB per GPU, CUDA 12.4").
func (c *Launch) DisplayGPUDetails() string {
	model := c.displayGPUModelName()
	if model == "" {
		return ""
	}

	details := []string{model}
	if c.GPUMemGB > 0 {
		details = append(details, fmt.Sprintf("%dGB per GPU", c.GPUMemGB))
	}
	if c.NumGPUs > 1 {
		details = append(details, fmt.Sprintf("%dx GPUs", c.NumGPUs))
	}
	if c.CUDAVersion > 0 {
		details = append(details, "CUDA "+strconv.FormatFloat(c.CUDAVersion, 'f', -1, 64))
	}
	return strings.Join(details, ", ")
}

func (c *Launch) displayGPUModelName() string {
	if c == nil {
		return ""
	}
	if c.ResolvedGPUName != "" {
		return c.ResolvedGPUName
	}
	// Legacy rows may encode "Model (constraint text)" in GPUSpec.
	if idx := strings.Index(c.GPUSpec, " ("); idx > 0 {
		return strings.TrimSpace(c.GPUSpec[:idx])
	}
	if c.GPUSpec != "" {
		return c.GPUSpec
	}
	return c.GPUClass
}

// GraceStatusLabel returns a human-readable label for the grace period status.
// Returns empty string if the instance is not in grace status.
func (c *Launch) GraceStatusLabel() string {
	if c.Status != LaunchStatusGrace {
		return ""
	}
	if c.GraceDeadline != nil {
		remaining := time.Until(time.Unix(*c.GraceDeadline, 0)).Truncate(time.Second)
		if remaining < 0 {
			return "grace period — expired"
		}
		return fmt.Sprintf("grace period — %s remaining", remaining)
	}
	return "grace period"
}

// IsTerminal reports whether the instance is in a terminal status.
func (c *Launch) IsTerminal() bool {
	return IsTerminalLaunchStatus(c.Status)
}

// terminalLaunchStatuses is the single source of truth for terminal launch
// statuses. Use IsTerminalLaunchStatus for predicate checks and
// notTerminalLaunchClause for SQL guards.
var terminalLaunchStatuses = []string{
	LaunchStatusCompleted,
	LaunchStatusFailed,
	LaunchStatusCancelled,
}

// IsTerminalLaunchStatus reports whether status is a terminal launch status
// (completed, failed, canceled).
func IsTerminalLaunchStatus(status string) bool {
	for _, s := range terminalLaunchStatuses {
		if s == status {
			return true
		}
	}
	return false
}

// notTerminalLaunchClause returns a SQL fragment `status NOT IN (...)` and its
// bind args, built from terminalLaunchStatuses.
func notTerminalLaunchClause() (string, []any) {
	return "status NOT IN (" + sqlPlaceholders(len(terminalLaunchStatuses)) + ")",
		anySliceArgs(terminalLaunchStatuses)
}

// ErrLaunchTerminal reports that a non-terminal status write was skipped
// because the launch is already in a terminal status. Terminal statuses are
// sticky: late writers (e.g. a launch flow whose final "running" write lands
// after the user terminated the instance) must not revive the row.
var ErrLaunchTerminal = errors.New("launch already in terminal status")

// ErrLaunchNotAcceptingJobs reports that placement raced a launch whose
// provider destruction has already been requested.
var ErrLaunchNotAcceptingJobs = errors.New("launch is not accepting jobs")

// ErrTerminationIntentIdentityConflict means known provider-qualified resource identities disagree.
var ErrTerminationIntentIdentityConflict = errors.New("termination intent names a different provider instance")

// errIfTerminalSkipped classifies a guarded non-terminal status UPDATE that
// matched zero rows. If the row exists and is terminal, the write was
// (correctly) skipped and ErrLaunchTerminal is returned so callers can notice
// the launch already ended. A missing row remains a silent no-op, matching
// the previous unguarded behavior.
func errIfTerminalSkipped(db dbExecer, id int64, res sql.Result) error {
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n > 0 {
		return nil
	}
	var status string
	err = db.QueryRow(`SELECT status FROM launches WHERE id = ?`, id).Scan(&status)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	if IsTerminalLaunchStatus(status) {
		return ErrLaunchTerminal
	}
	return nil
}

// liveLaunchStatuses are launch statuses that still hold (or may still hold) a
// provider instance — not terminal, not destroyed. Used by reconciler queries
// and aggregations that should include in-flight rentals.
var liveLaunchStatuses = []string{
	LaunchStatusRunning,
	LaunchStatusLaunching,
	LaunchStatusPaused,
	LaunchStatusGrace,
}

// IsLiveLaunchStatus reports whether a launch is in one of liveLaunchStatuses.
func IsLiveLaunchStatus(status string) bool {
	for _, s := range liveLaunchStatuses {
		if s == status {
			return true
		}
	}
	return false
}

// isActiveLaunchStatus reports whether a launch status represents an
// actively-progressing instance that should claim its jobs. Unlike
// liveLaunchStatuses this also includes Completed, since a completed launch
// still owns its jobs until they are reconciled.
func isActiveLaunchStatus(status string) bool {
	switch status {
	case LaunchStatusLaunching, LaunchStatusRunning, LaunchStatusPaused, LaunchStatusGrace, LaunchStatusCompleted:
		return true
	default:
		return false
	}
}

func anySliceArgs(values []string) []any {
	args := make([]any, len(values))
	for i, v := range values {
		args[i] = v
	}
	return args
}

func sqlPlaceholders(n int) string {
	if n <= 0 {
		return ""
	}
	out := make([]byte, 0, n*3-1)
	for i := 0; i < n; i++ {
		if i > 0 {
			out = append(out, ',', ' ')
		}
		out = append(out, '?')
	}
	return string(out)
}

// HasActiveTerminationIntent reports whether the instance has a
// TerminationIntent in flight (state open or destroying). Delegates to
// the marker's IsActive predicate, which encapsulates the lifecycle
// state (and the back-compat fallback for markers written before the
// explicit State field existed). See specs/job-move.allium
// "TerminationIntent" — the model is mirrored on Launch via this
// JSON-encoded marker.
func (c *Launch) HasActiveTerminationIntent() bool {
	if c == nil {
		return false
	}
	return c.TerminationIntent.IsActive()
}

// EffectiveProviderID returns ProviderInstanceID, falling back to VastaiInstanceID for legacy records.
func (c *Launch) EffectiveProviderID() string {
	if c.ProviderInstanceID != "" {
		return c.ProviderInstanceID
	}
	if c.TerminationIntent != nil && c.TerminationIntent.ProviderInstanceID != "" {
		return c.TerminationIntent.ProviderInstanceID
	}
	return c.VastaiInstanceID
}

// DisplayTerminationReason returns a human-readable termination description.
// Prefers TerminationDetail (specific context), then falls back to a humanized
// version of TerminationReason. Non-terminal status is not a termination
// reason; callers that need status should render Status separately.
func (c *Launch) DisplayTerminationReason() string {
	if c.TerminationDetail != "" {
		return c.TerminationDetail
	}
	if c.TerminationReason != "" {
		return HumanizeTerminationReason(c.TerminationReason)
	}
	return ""
}

// HumanizeTerminationReason converts a snake_case termination reason enum
// to a human-readable string.
func HumanizeTerminationReason(reason string) string {
	switch reason {
	case TerminationReasonCompleted:
		return "completed"
	case TerminationReasonProviderFailure:
		return "provider-side failure"
	case TerminationReasonJobFailure:
		return "job failure"
	case TerminationReasonDiskFull:
		return "disk full"
	case TerminationReasonInfraFailure:
		return "infrastructure failure"
	case TerminationReasonBootstrapTimeout:
		return "bootstrap timeout"
	case TerminationReasonPhaseStall:
		return "setup phase stalled"
	case TerminationReasonUploadStall:
		return "R2 uploads stalled"
	case TerminationReasonAccountCreditExhausted:
		return "account credit exhausted"
	case TerminationReasonPreempted:
		return "preempted (interruptible lost bid)"
	case TerminationReasonCancelled:
		return "cancelled by user"
	case TerminationReasonUnknown:
		return "unknown failure"
	default:
		return reason
	}
}

// CreateLaunch inserts a new cloud instance record and returns its ID.
func CreateLaunch(db *sql.DB, c *Launch) (int64, error) {
	now := time.Now().Unix()

	var provisionedInputsJSON *string
	if len(c.ProvisionedInputs) > 0 {
		data, _ := json.Marshal(c.ProvisionedInputs)
		s := string(data)
		provisionedInputsJSON = &s
	}

	return RetryOnDatabaseLockedValue(context.Background(), "create launch row", func() (int64, error) {
		var instanceType any
		if c.InstanceType != "" {
			instanceType = c.InstanceType
		}
		var runpodCloudType any
		if c.RunpodCloudType != "" {
			runpodCloudType = c.RunpodCloudType
		}
		var maxBidPriceCents any
		if c.MaxBidPriceCents != nil {
			maxBidPriceCents = *c.MaxBidPriceCents
		}
		var onDemandRefCents any
		if c.OnDemandRefCents != nil {
			onDemandRefCents = *c.OnDemandRefCents
		}
		// Include grace_started_at / grace_deadline in the initial INSERT
		// when set on the struct, so callers that construct a Launch in
		// grace status (typically tests) satisfy the GraceRequiresDeadline
		// invariant enforced by triggers in 00007. When status is grace and
		// neither was set explicitly, default to (now, now + 5min) so the
		// common pattern (test setup) doesn't have to spell them out. The
		// trigger still catches UPDATE leaks on the transition path.
		if c.Status == LaunchStatusGrace {
			if c.GraceStartedAt == nil {
				v := now
				c.GraceStartedAt = &v
			}
			if c.GraceDeadline == nil {
				v := now + 300
				c.GraceDeadline = &v
			}
		}
		result, err := db.Exec(
			`INSERT INTO launches (campaign_id, status, provider, gpu_spec, gpu_class, gpu_mem_gb,
			 max_spend_cents, max_time_seconds, created_at,
			 resolved_gpu_name, cost_per_hour_cents, num_gpus, dl_perf, reliability,
				 inet_down_mbps, inet_up_mbps, nvlink_bandwidth, cuda_version,
			 cpu_cores_effective, cpu_name, ram_gb,
			 disk_gb, provisioned_inputs, machine_id, docker_image,
			 instance_type, runpod_cloud_type, max_bid_price_cents, on_demand_ref_cents,
			 grace_started_at, grace_deadline, driver_version, rental_budget_id)
				 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			c.CampaignID, c.Status, c.Provider, c.GPUSpec, c.GPUClass, c.GPUMemGB,
			c.MaxSpendCents, c.MaxTimeSeconds, now,
			c.ResolvedGPUName, c.CostPerHourCents, c.NumGPUs, c.DLPerf, c.Reliability,
			c.InetDownMbps, c.InetUpMbps, c.NVLinkBandwidth, c.CUDAVersion,
			c.CPUCores, c.CPUName, c.RAMGB,
			c.DiskGB, provisionedInputsJSON, c.MachineID, c.DockerImage,
			instanceType, runpodCloudType, maxBidPriceCents, onDemandRefCents,
			c.GraceStartedAt, c.GraceDeadline, c.DriverVersion, nullZero(c.RentalBudgetID),
		)
		if err != nil {
			return 0, err
		}
		id, err := result.LastInsertId()
		if err != nil {
			return 0, err
		}
		if err := EnsureRentalExecutionTarget(db, id); err != nil {
			return 0, err
		}
		return id, nil
	})
}

// GetLaunch retrieves a cloud instance by ID.
func GetLaunch(db *sql.DB, id int64) (*Launch, error) {
	row := db.QueryRow(
		`SELECT `+launchSelectColumns+` FROM launches WHERE id = ?`, id,
	)
	c, err := scanLaunchFrom(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return c, err
}

// SetLaunchMaxSpendCents durably tightens or sets a launch's per-instance
// spend ceiling. Only positive caps are accepted; callers must not clear an
// existing authorization through this update path.
func SetLaunchMaxSpendCents(database *sql.DB, launchID int64, cents int) error {
	if launchID <= 0 || cents <= 0 {
		return fmt.Errorf("launch id and max spend cap must be positive")
	}
	return RetryOnDatabaseLocked(context.Background(), "set launch max spend cap", func() error {
		result, err := database.Exec(`UPDATE launches SET max_spend_cents=CASE WHEN max_spend_cents>0 THEN MIN(max_spend_cents,?) ELSE ? END WHERE id=?`, cents, cents, launchID)
		if err != nil {
			return err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return sql.ErrNoRows
		}
		return nil
	})
}

// GetLaunchesByIDs returns the launches matching the given IDs as a map
// keyed by launch ID. Non-positive and duplicate IDs are skipped; missing
// rows are omitted from the result. Mirrors the input-handling style of
// GetLaunchLiveStates / GetLaunchStatuses so all three can be called with
// the same launchIDs slice.
func GetLaunchesByIDs(database *sql.DB, ids []int64) (map[int64]*Launch, error) {
	out := make(map[int64]*Launch, len(ids))
	if len(ids) == 0 {
		return out, nil
	}
	seen := make(map[int64]struct{}, len(ids))
	placeholders := make([]string, 0, len(ids))
	args := make([]any, 0, len(ids))
	for _, id := range ids {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		placeholders = append(placeholders, "?")
		args = append(args, id)
	}
	if len(placeholders) == 0 {
		return out, nil
	}
	rows, err := database.Query(
		`SELECT `+launchSelectColumns+` FROM launches WHERE id IN (`+strings.Join(placeholders, ",")+`)`,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		c, err := scanLaunchFrom(rows)
		if err != nil {
			return nil, err
		}
		out[c.ID] = c
	}
	return out, rows.Err()
}

// GetLaunchByProviderID retrieves a launch by its provider instance ID.
// Returns nil, nil if no matching launch is found.
func GetLaunchByProviderID(database *sql.DB, providerID string) (*Launch, error) {
	row := database.QueryRow(
		`SELECT `+launchSelectColumns+` FROM launches WHERE provider_instance_id = ?`, providerID,
	)
	c, err := scanLaunchFrom(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return c, err
}

// ListRecentAbnormalFailedInstances returns failed instances whose ended_at is
// at or after sinceUnix, excluding normal lifecycle outcomes such as user job
// failures. Used by the grouped jobs list TUI to surface recent operational
// failures.
func ListRecentAbnormalFailedInstances(database *sql.DB, sinceUnix int64) ([]*Launch, error) {
	rows, err := database.Query(
		`SELECT `+launchSelectColumns+`
		   FROM launches
		  WHERE status = ?
		    AND ended_at IS NOT NULL
		    AND ended_at >= ?
		    AND (
		      termination_reason IS NULL
		      OR termination_reason = ''
		      OR termination_reason NOT IN (?, ?, ?)
		    )
		  ORDER BY ended_at DESC`,
		LaunchStatusFailed, sinceUnix,
		TerminationReasonCompleted,
		TerminationReasonJobFailure,
		TerminationReasonCancelled,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Launch
	for rows.Next() {
		c, err := scanLaunchFrom(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ImagePrestartFailureChain describes consecutive recent pre-start failures for
// one Docker image. A later terminal row that reached OnStart/agent-ready or
// ended for another reason breaks the chain.
type ImagePrestartFailureChain struct {
	Image       string
	Count       int
	LaunchIDs   []int64
	LatestEnded int64
}

// RecentImagePrestartFailureChain returns a chain only when the most recent
// threshold terminal launches for image are all pre-start infrastructure
// failures. sinceUnix bounds the evidence window; pass 0 for no time bound.
func RecentImagePrestartFailureChain(database *sql.DB, image string, threshold int, sinceUnix int64) (*ImagePrestartFailureChain, error) {
	image = strings.TrimSpace(image)
	if database == nil || image == "" || threshold <= 0 {
		return nil, nil
	}
	rows, err := database.Query(
		`SELECT id, status, COALESCE(termination_reason, ''), COALESCE(termination_detail, ''),
		        COALESCE(agent_ready_at_unix, 0), COALESCE(first_onstart_probe_seen_unix, 0), COALESCE(ended_at, 0)
		   FROM launches
		  WHERE docker_image = ?
		    AND ended_at IS NOT NULL
		    AND (? = 0 OR ended_at >= ?)
		  ORDER BY ended_at DESC, id DESC
		  LIMIT ?`,
		image, sinceUnix, sinceUnix, threshold,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	chain := &ImagePrestartFailureChain{Image: image}
	for rows.Next() {
		var id, agentReady, onStartSeen, endedAt int64
		var status, reason, detail string
		if err := rows.Scan(&id, &status, &reason, &detail, &agentReady, &onStartSeen, &endedAt); err != nil {
			return nil, err
		}
		if !isImagePrestartFailure(status, reason, detail, agentReady, onStartSeen) {
			return nil, nil
		}
		if chain.LatestEnded == 0 {
			chain.LatestEnded = endedAt
		}
		chain.Count++
		chain.LaunchIDs = append(chain.LaunchIDs, id)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if chain.Count < threshold {
		return nil, nil
	}
	return chain, nil
}

func isImagePrestartFailure(status, reason, detail string, agentReady, onStartSeen int64) bool {
	if status != LaunchStatusFailed || reason != TerminationReasonInfraFailure {
		return false
	}
	if agentReady != 0 || onStartSeen != 0 {
		return false
	}
	// Only count failures with positive evidence that the launch reached the
	// container/agent-start phase and the IMAGE (or its embedded agent) failed
	// to come up. Provider-side "never booted" failures — an instance stuck in
	// the provider's loading/boot status, or a provider that made no progress —
	// and unclassified (empty-detail) failures are NOT the image's fault: the
	// container never ran, so the image was never exercised. Attributing a
	// bad-host streak to the image blocks a healthy image for the whole window
	// and wedges every job that uses it (absence-of-evidence: instance-never-
	// booted and unknown are not evidence of an image fault). Blocking an image
	// is a placement-suppressing action, so it must require positive evidence.
	detail = strings.ToLower(strings.TrimSpace(detail))
	return strings.Contains(detail, "no agent activity") ||
		strings.Contains(detail, "launching phase exceeded")
}

// ListRunpodLaunchesMissingProviderMetadata returns RunPod launches whose
// provider pod ID is known but machine/datacenter metadata has not been stored.
func ListRunpodLaunchesMissingProviderMetadata(database *sql.DB) ([]*Launch, error) {
	rows, err := database.Query(
		`SELECT `+launchSelectColumns+`
		   FROM launches
		  WHERE provider = ?
		    AND provider_instance_id != ''
		    AND (
		      COALESCE(machine_id, '') = ''
		      OR COALESCE(data_center, '') = ''
		    )
		  ORDER BY created_at DESC`,
		string(cloud.ProviderRunpod),
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Launch
	for rows.Next() {
		c, err := scanLaunchFrom(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// LaunchSuccessorsRecovered returns the subset of the given failed-launch IDs
// that have a successor launch (replaced_instance_id = id) currently in a
// non-failed live state or already completed. Used to dim recovered failures
// in the grouped jobs list TUI.
func LaunchSuccessorsRecovered(database *sql.DB, failedIDs []int64) (map[int64]bool, error) {
	out := make(map[int64]bool, len(failedIDs))
	if len(failedIDs) == 0 {
		return out, nil
	}
	seen := make(map[int64]struct{}, len(failedIDs))
	args := make([]any, 0, len(failedIDs)+4)
	for _, id := range failedIDs {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		args = append(args, id)
	}
	if len(args) == 0 {
		return out, nil
	}
	idCount := len(args)
	args = append(args,
		LaunchStatusRunning, LaunchStatusCompleted,
		LaunchStatusPaused, LaunchStatusGrace,
	)
	rows, err := database.Query(
		`SELECT DISTINCT replaced_instance_id
		   FROM launches
		  WHERE replaced_instance_id IN (`+sqlPlaceholders(idCount)+`)
		    AND status IN (?, ?, ?, ?)`,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id sql.NullInt64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		if id.Valid {
			out[id.Int64] = true
		}
	}
	return out, rows.Err()
}

// LaunchChainTerminalStatuses walks replaced_instance_id successor links forward
// from each seed launch and returns the status of the chain's terminal (newest)
// launch, keyed by seed launch ID. A seed with no successor maps to its own
// status. Successors always have a higher id than the launch they replace, so
// the walk is acyclic and terminates.
func LaunchChainTerminalStatuses(database *sql.DB, seedIDs []int64) (map[int64]string, error) {
	out := make(map[int64]string, len(seedIDs))
	if len(seedIDs) == 0 {
		return out, nil
	}
	seen := make(map[int64]struct{}, len(seedIDs))
	args := make([]any, 0, len(seedIDs))
	for _, id := range seedIDs {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		args = append(args, id)
	}
	if len(args) == 0 {
		return out, nil
	}
	rows, err := database.Query(
		`WITH RECURSIVE chain(seed, id, status) AS (
		   SELECT id, id, status FROM launches WHERE id IN (`+sqlPlaceholders(len(args))+`)
		   UNION ALL
		   SELECT chain.seed, l.id, l.status
		     FROM launches l JOIN chain ON l.replaced_instance_id = chain.id
		 )
		 SELECT seed, id, status FROM chain`,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	terminalID := make(map[int64]int64, len(args))
	for rows.Next() {
		var (
			seed   int64
			id     int64
			status string
		)
		if err := rows.Scan(&seed, &id, &status); err != nil {
			return nil, err
		}
		// The terminal launch of a chain is the newest (highest id).
		if id >= terminalID[seed] {
			terminalID[seed] = id
			out[seed] = status
		}
	}
	return out, rows.Err()
}

// ProjectsByLaunchIDs returns one project name per launch (the most recent
// non-empty project across the launch's job_attempts). Empty values and
// missing launches are omitted.
func ProjectsByLaunchIDs(database *sql.DB, launchIDs []int64) (map[int64]string, error) {
	out := make(map[int64]string, len(launchIDs))
	if len(launchIDs) == 0 {
		return out, nil
	}
	seen := make(map[int64]struct{}, len(launchIDs))
	args := make([]any, 0, len(launchIDs))
	for _, id := range launchIDs {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		args = append(args, id)
	}
	if len(args) == 0 {
		return out, nil
	}
	rows, err := database.Query(
		`SELECT ja.launch_id, COALESCE(j.project, '')
		   FROM job_attempts ja
		   JOIN jobs j ON j.id = ja.job_id
		  WHERE ja.launch_id IN (`+sqlPlaceholders(len(args))+`)
		  ORDER BY ja.launch_id, ja.id DESC`,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			launchID int64
			project  string
		)
		if err := rows.Scan(&launchID, &project); err != nil {
			return nil, err
		}
		project = strings.TrimSpace(project)
		if project == "" {
			continue
		}
		if _, ok := out[launchID]; ok {
			continue
		}
		out[launchID] = project
	}
	return out, rows.Err()
}

// LaunchJobOutcome summarizes the current state of the job that ran on a
// launch. Status is the job's effective status (from the job_status view, which
// derives it from the latest attempt), used to classify a failed instance's
// series outcome.
type LaunchJobOutcome struct {
	JobID  int64
	Status string
	Host   string
}

// JobOutcomesByLaunchIDs returns the most recent job per launch (highest
// job_attempts id), with that job's current effective status and host. Launches
// with no job_attempts row are omitted — callers treat their absence as a
// "dud": the instance failed before any job ran on it. Status comes from the
// job_status view because the jobs table has no status column; status is
// derived from the latest attempt.
func JobOutcomesByLaunchIDs(database *sql.DB, launchIDs []int64) (map[int64]LaunchJobOutcome, error) {
	out := make(map[int64]LaunchJobOutcome, len(launchIDs))
	if len(launchIDs) == 0 {
		return out, nil
	}
	seen := make(map[int64]struct{}, len(launchIDs))
	args := make([]any, 0, len(launchIDs))
	for _, id := range launchIDs {
		if id <= 0 {
			continue
		}
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		args = append(args, id)
	}
	if len(args) == 0 {
		return out, nil
	}
	rows, err := database.Query(
		`SELECT ja.launch_id, j.id, j.status, COALESCE(j.host, '')
		   FROM job_attempts ja
		   JOIN job_status j ON j.id = ja.job_id
		  WHERE ja.launch_id IN (`+sqlPlaceholders(len(args))+`)
		  ORDER BY ja.launch_id, ja.id DESC`,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var (
			launchID int64
			outcome  LaunchJobOutcome
		)
		if err := rows.Scan(&launchID, &outcome.JobID, &outcome.Status, &outcome.Host); err != nil {
			return nil, err
		}
		if _, ok := out[launchID]; ok {
			continue
		}
		out[launchID] = outcome
	}
	return out, rows.Err()
}

// ListNonTerminalLaunches returns launches whose status is not in the
// terminal set (completed/failed/canceled), ordered by creation time
// descending. Equivalent to filtering ListLaunches by !IsTerminal(), but
// keeps the per-tick read cost bounded as the launches table grows.
// ListStalePlannedLaunches returns launches stuck in 'planned' status
// with no provider instance ID and created at or before cutoff. Used by
// the planned-launch reaper; pushes the filter into SQL so a busy
// reconcile loop doesn't scan every live launch every interval.
func ListStalePlannedLaunches(database *sql.DB, cutoff int64) ([]*Launch, error) {
	rows, err := database.Query(
		`SELECT `+launchSelectColumns+` FROM launches
		 WHERE status = ?
		   AND (provider_instance_id IS NULL OR provider_instance_id = '')
		   AND created_at <= ?
		 ORDER BY created_at ASC`,
		LaunchStatusPlanned, cutoff,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Launch
	for rows.Next() {
		l, err := scanLaunchFrom(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, l)
	}
	return out, rows.Err()
}

func ListNonTerminalLaunches(database *sql.DB) ([]*Launch, error) {
	clause, terminalArgs := notTerminalLaunchClause()
	// Select IDs through the covering status index before hydrating wide rows.
	// A direct NOT IN over this projection scans historical launch bodies,
	// including large input manifests, and monopolizes the shared pool under paging.
	rows, err := database.Query(
		`SELECT `+launchSelectColumns+` FROM launches
		 WHERE id IN (SELECT id FROM launches WHERE `+clause+`)
		 ORDER BY created_at DESC`,
		terminalArgs...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var instances []*Launch
	for rows.Next() {
		c, err := scanLaunchFrom(rows)
		if err != nil {
			return nil, err
		}
		instances = append(instances, c)
	}
	return instances, rows.Err()
}

// ListLaunches returns all cloud instances ordered by creation time descending.
func ListLaunches(db *sql.DB) ([]*Launch, error) {
	rows, err := db.Query(
		`SELECT ` + launchSelectColumns + ` FROM launches ORDER BY created_at DESC`,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var instances []*Launch
	for rows.Next() {
		c, err := scanLaunchFrom(rows)
		if err != nil {
			return nil, err
		}
		instances = append(instances, c)
	}
	return instances, rows.Err()
}

// UpdateLaunchStatus updates a cloud instance's status and optionally sets timestamps.
// For terminal statuses (completed, failed, canceled), an optional terminationReason
// classifies why the instance ended (e.g. "provider_failure", "infra_failure"), and an
// optional terminationDetail provides a human-readable explanation.
func UpdateLaunchStatus(db *sql.DB, id int64, status string, terminationInfo ...string) error {
	return updateLaunchStatusAt(db, id, status, time.Now().Unix(), terminationInfo...)
}

// UpdateLaunchTerminalStatusAt records a terminal launch status at the time
// established by an external lifecycle event, such as a provider-confirmed
// destroy recorded in a termination intent.
func UpdateLaunchTerminalStatusAt(db *sql.DB, id int64, status string, endedAt time.Time, terminationInfo ...string) error {
	if !IsTerminalLaunchStatus(status) {
		return fmt.Errorf("launch status %q is not terminal", status)
	}
	if endedAt.IsZero() {
		return fmt.Errorf("terminal launch status requires an end time")
	}
	return updateLaunchStatusAt(db, id, status, endedAt.Unix(), terminationInfo...)
}

func updateLaunchStatusAt(db *sql.DB, id int64, status string, statusAt int64, terminationInfo ...string) error {
	err := RetryOnDatabaseLocked(context.Background(), "update launch status", func() error {
		return updateLaunchStatusWithExecer(db, id, status, statusAt, terminationInfo...)
	})
	if err != nil {
		return err
	}
	return EnsureRentalExecutionTarget(db, id)
}

// updateLaunchStatusWithExecer is the transaction-compatible implementation
// behind the public launch status writers.
func updateLaunchStatusWithExecer(db dbExecer, id int64, status string, statusAt int64, terminationInfo ...string) error {
	reason := ""
	detail := ""
	if len(terminationInfo) > 0 {
		reason = terminationInfo[0]
	}
	if len(terminationInfo) > 1 {
		detail = terminationInfo[1]
	}
	switch status {
	case LaunchStatusRunning:
		// COALESCE preserves launched_at on resume from paused/grace, so
		// bootstrap-survival metrics anchor to the original launch.
		// Terminal statuses are sticky: a late "running" write (e.g.
		// LaunchInstance finishing after a user terminate) must not
		// revive a row that already ended.
		clause, terminalArgs := notTerminalLaunchClause()
		res, err := db.Exec(`UPDATE launches SET status = ?, launched_at = COALESCE(launched_at, ?) WHERE id = ? AND `+clause,
			append([]any{status, statusAt, id}, terminalArgs...)...)
		if err != nil {
			return err
		}
		return errIfTerminalSkipped(db, id, res)
	case LaunchStatusCompleted, LaunchStatusFailed, LaunchStatusCancelled:
		// Don't overwrite an already-terminal instance that has a SPECIFIC
		// termination reason set (e.g., bootstrap_timeout → job_failure on
		// next pass). 'unknown' is the placeholder set by the auto-derive
		// trigger (00007) when a launch was inserted/transitioned to
		// terminal without a reason — treat it as overridable so callers
		// that DO know the specific reason can still record it.
		final, err := launchHasSpecificTerminalDisposition(db, id)
		if err != nil {
			return err
		}
		if final {
			return nil
		}
		if reason != "" && detail != "" {
			_, err := db.Exec(`UPDATE launches SET status = ?, ended_at = ?, termination_reason = ?, termination_detail = ? WHERE id = ?`, status, statusAt, reason, detail, id)
			return err
		}
		if reason != "" {
			_, err := db.Exec(`UPDATE launches SET status = ?, ended_at = ?, termination_reason = ? WHERE id = ?`, status, statusAt, reason, id)
			return err
		}
		// Caller didn't specify a reason. Mirror the trigger's
		// derivation (00007 launches_terminal_auto_derive_reason*) at the
		// call site so the row's reason matches its status the moment
		// the writer commits, not after a follow-up trigger fires.
		// 'unknown' is the documented sentinel for "writer didn't know"
		// and is treated as overridable by the skip-check above.
		derivedReason := TerminationReasonUnknown
		switch status {
		case LaunchStatusCancelled:
			derivedReason = TerminationReasonCancelled
		case LaunchStatusCompleted:
			derivedReason = TerminationReasonCompleted
		}
		_, err = db.Exec(`UPDATE launches SET status = ?, ended_at = ?, termination_reason = ? WHERE id = ?`, status, statusAt, derivedReason, id)
		return err
	default:
		// Terminal statuses are sticky against non-terminal writes
		// (launching, paused, grace, ...).
		clause, terminalArgs := notTerminalLaunchClause()
		res, err := db.Exec(`UPDATE launches SET status = ? WHERE id = ? AND `+clause,
			append([]any{status, id}, terminalArgs...)...)
		if err != nil {
			return err
		}
		return errIfTerminalSkipped(db, id, res)
	}
}

func launchHasSpecificTerminalDisposition(db dbExecer, id int64) (bool, error) {
	var status, reason string
	err := db.QueryRow(
		`SELECT status, COALESCE(termination_reason, '') FROM launches WHERE id = ?`,
		id,
	).Scan(&status, &reason)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return IsTerminalLaunchStatus(status) && reason != "" && reason != TerminationReasonUnknown, nil
}

// UpdateLaunchDockerImage sets the Docker image used for a launch.
func UpdateLaunchDockerImage(db *sql.DB, id int64, image string) error {
	_, err := db.Exec(`UPDATE launches SET docker_image = ? WHERE id = ?`, image, id)
	return err
}

// UpdateLaunchOnDemandRefCents sets the cheapest-concurrent-on-demand
// counterfactual captured for an interruptible launch.
func UpdateLaunchOnDemandRefCents(db *sql.DB, id int64, cents int) error {
	_, err := db.Exec(`UPDATE launches SET on_demand_ref_cents = ? WHERE id = ?`, cents, id)
	return err
}

// UpdateLaunchMaxBidPriceCents records the current interruptible bid ceiling
// for a launch.
func UpdateLaunchMaxBidPriceCents(db *sql.DB, id int64, cents int) error {
	_, err := db.Exec(`UPDATE launches SET max_bid_price_cents = ? WHERE id = ?`, cents, id)
	return err
}

// Reason codes for Launch.ResultsVerifyDetail, recorded when results_verified
// is set false so the display can distinguish the two failure modes.
const (
	// ResultsVerifyDetailUploadsIncomplete: at least one job in the completion
	// manifest reported a non-"ok" upload status (partial/failed/empty).
	ResultsVerifyDetailUploadsIncomplete = "uploads_incomplete"
	// ResultsVerifyDetailManifestMissingJobs: the completion manifest does not
	// cover every job the launch ran — that job's results may be missing.
	ResultsVerifyDetailManifestMissingJobs = "manifest_missing_jobs"
)

// UpdateLaunchResultsVerified sets the results_verified flag on a cloud
// instance. detail is a reason code (ResultsVerifyDetail*) explaining a false
// verdict; pass "" when verified.
func UpdateLaunchResultsVerified(db *sql.DB, id int64, verified bool, detail string) error {
	_, err := db.Exec(`UPDATE launches SET results_verified = ?, results_verify_detail = ? WHERE id = ?`, verified, detail, id)
	return err
}

// SetLaunchCordoned marks a launch as cordoned (excluded from autopilot reuse).
// reason is optional human-readable detail. Setting cordoned=false clears the
// reason and timestamp. Returns sql.ErrNoRows if id does not exist.
func SetLaunchCordoned(db *sql.DB, id int64, cordoned bool, reason string) error {
	var reasonArg, cordonedAtArg any
	flag := 0
	if cordoned {
		flag = 1
		if reason != "" {
			reasonArg = reason
		}
		cordonedAtArg = time.Now().Unix()
	}
	res, err := db.Exec(
		`UPDATE launches SET cordoned = ?, cordon_reason = ?, cordoned_at = ? WHERE id = ?`,
		flag, reasonArg, cordonedAtArg, id)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return sql.ErrNoRows
	}
	return EnsureRentalExecutionTarget(db, id)
}

// SetLaunchTerminationRequested stamps termination_requested_at for a
// user-initiated terminate (UserTerminatesInstance in
// specs/campaign-lifecycle.allium). It preserves an earlier request time and
// leaves termination_intent_json (managed by the reconciler) untouched.
func SetLaunchTerminationRequested(db *sql.DB, id int64) error {
	_, err := db.Exec(
		`UPDATE launches SET termination_requested_at = COALESCE(termination_requested_at, ?) WHERE id = ?`,
		time.Now().Unix(), id,
	)
	return err
}

// CompareAndSwapLaunchTerminationIntent updates an observed receipt only while
// its exact persisted generation and launch provider identity are unchanged.
func CompareAndSwapLaunchTerminationIntent(database *sql.DB, id int64, expected, marker *instanceintent.Marker, provider, providerID string) (bool, error) {
	if expected == nil || marker == nil {
		return false, errors.New("expected and replacement termination intents are required")
	}
	expectedJSON, err := json.Marshal(expected)
	if err != nil {
		return false, err
	}
	newJSON, err := json.Marshal(marker)
	if err != nil {
		return false, err
	}
	res, err := database.Exec(`UPDATE launches SET termination_intent_json = ? WHERE id = ? AND termination_intent_json = ? AND provider = ? AND COALESCE(NULLIF(provider_instance_id, ''), json_extract(termination_intent_json, '$.provider_instance_id')) = ?`, string(newJSON), id, string(expectedJSON), provider, providerID)
	if err != nil {
		return false, err
	}
	n, err := res.RowsAffected()
	return n == 1, err
}

func UpdateLaunchTerminationIntent(db *sql.DB, id int64, marker *instanceintent.Marker) error {
	if marker == nil {
		_, err := db.Exec(`UPDATE launches SET termination_requested_at = NULL, termination_intent_json = NULL WHERE id = ?`, id)
		return err
	}

	data, err := json.Marshal(marker)
	if err != nil {
		return err
	}
	requestedAt := marker.RequestedAtUnix
	if requestedAt == 0 {
		requestedAt = time.Now().Unix()
	}
	_, err = db.Exec(`UPDATE launches SET termination_requested_at = ?, termination_intent_json = ? WHERE id = ?`,
		requestedAt, string(data), id)
	return err
}

// terminationIntentPhaseRank orders marker lifecycle phases so a merge can
// tell advancement from regression. Succeeded outranks failed: both are
// terminal, but succeeded carries the destroy receipt the local row must
// keep. Only provider-confirmed observations are allowed to move a receipt
// down this ladder in production (CompareAndSwapLaunchTerminationIntent);
// a remote R2 marker may never move it backwards.
func terminationIntentPhaseRank(m *instanceintent.Marker) int {
	if m == nil {
		return -1
	}
	switch m.EffectiveState() {
	case instanceintent.StateSucceeded:
		return 3
	case instanceintent.StateFailed:
		return 2
	case instanceintent.StateDestroying:
		return 1
	default:
		return 0
	}
}

// MergeObservedLaunchTerminationIntent atomically combines an R2 marker with
// the fresh launch row. Missing observation identity preserves the receipt's
// provider binding; positively conflicting identity is refused.
//
// A first agent intent is adopted using the launch's known resource context.
// Subsequent self-destruct progress may advance the same decision, whose
// request time and intent facts stay fixed while the agent retries. Another
// decision may replace an open, unattempted intent, but cannot replace an
// in-flight destroy generation. Persisted destroy timestamps are retained.
//
// The returned receipt reflects the persisted row, including when an
// observation is deferred or refused.
func MergeObservedLaunchTerminationIntent(database *sql.DB, instanceID int64, observed *instanceintent.Marker) (*instanceintent.Marker, bool, error) {
	if observed == nil {
		return nil, false, errors.New("observed termination intent marker is required")
	}
	var (
		receipt *instanceintent.Marker
		applied bool
	)
	err := RetryOnDatabaseLocked(context.Background(), "merge observed launch termination intent", func() error {
		receipt, applied = nil, false
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		launch, err := scanLaunchFrom(tx.QueryRow(`SELECT `+launchSelectColumns+` FROM launches WHERE id = ?`, instanceID))
		if err != nil {
			return err
		}
		merged, apply, err := mergeObservedTerminationIntent(launch, observed)
		if err != nil {
			// The row was read, so the persisted receipt is known even
			// when the observation is refused.
			receipt = launch.TerminationIntent
			return err
		}
		if !apply {
			receipt = launch.TerminationIntent
			return tx.Commit()
		}
		data, err := json.Marshal(merged)
		if err != nil {
			return err
		}
		requestedAt := merged.RequestedAtUnix
		if requestedAt == 0 {
			requestedAt = time.Now().Unix()
		}
		if _, err := tx.Exec(
			`UPDATE launches SET termination_requested_at = COALESCE(termination_requested_at, ?), termination_intent_json = ? WHERE id = ?`,
			requestedAt, string(data), instanceID,
		); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		receipt, applied = merged, true
		return nil
	})
	if err != nil {
		return receipt, false, err
	}
	return receipt, applied, nil
}

// mergeObservedTerminationIntent decides how a marker observed in R2
// combines with the launch's persisted receipt; see
// MergeObservedLaunchTerminationIntent for the authority policy. apply
// reports whether the launch row should be rewritten.
func mergeObservedTerminationIntent(launch *Launch, observed *instanceintent.Marker) (*instanceintent.Marker, bool, error) {
	existing := launch.TerminationIntent
	rowProvider, rowID := launch.Provider, launch.ProviderInstanceID
	// Only positively claimed identity can conflict; an observation
	// omitting a field asserts nothing about it.
	conflictsWith := func(bound, claimed string) bool {
		return bound != "" && claimed != "" && bound != claimed
	}
	if existing == nil {
		if conflictsWith(rowProvider, observed.Provider) || conflictsWith(rowID, observed.ProviderInstanceID) {
			return nil, false, fmt.Errorf("launch %d %w: observed provider=%q id=%q; launch provider=%q id=%q",
				launch.ID, ErrTerminationIntentIdentityConflict,
				observed.Provider, observed.ProviderInstanceID, rowProvider, rowID)
		}
		if IsTerminalLaunchStatus(launch.Status) {
			return nil, false, nil
		}
		merged := *observed
		if merged.Provider == "" {
			merged.Provider = rowProvider
		}
		if merged.ProviderInstanceID == "" {
			merged.ProviderInstanceID = rowID
		}
		return &merged, true, nil
	}
	if conflictsWith(existing.Provider, observed.Provider) ||
		conflictsWith(existing.ProviderInstanceID, observed.ProviderInstanceID) ||
		(existing.Provider == "" && conflictsWith(rowProvider, observed.Provider)) ||
		(existing.ProviderInstanceID == "" && conflictsWith(rowID, observed.ProviderInstanceID)) {
		return nil, false, fmt.Errorf("launch %d %w: observed provider=%q id=%q; receipt provider=%q id=%q; launch provider=%q id=%q",
			launch.ID, ErrTerminationIntentIdentityConflict,
			observed.Provider, observed.ProviderInstanceID,
			existing.Provider, existing.ProviderInstanceID, rowProvider, rowID)
	}
	if terminationIntentPhaseRank(observed) < terminationIntentPhaseRank(existing) {
		// Adopting an open observation over a destroying or succeeded
		// receipt would regress its destroy generation and defeat the
		// custody checks; the receipt stands.
		return nil, false, nil
	}
	sameDecision := observed.RequestedAtUnix > 0 && observed.SameDecision(existing)
	if !sameDecision && (observed.RequestedAtUnix <= existing.RequestedAtUnix ||
		existing.EffectiveState() != instanceintent.StateOpen ||
		existing.DestroyStartedAtUnix != 0 || existing.DestroySucceededAtUnix != 0 ||
		existing.DestroyAttempts != 0 || existing.LastAttemptAtUnix != 0) {
		return nil, false, nil
	}
	merged := *observed
	if merged.Provider == "" {
		merged.Provider = existing.Provider
		if merged.Provider == "" {
			merged.Provider = rowProvider
		}
	}
	if merged.ProviderInstanceID == "" {
		merged.ProviderInstanceID = existing.ProviderInstanceID
		if merged.ProviderInstanceID == "" {
			merged.ProviderInstanceID = rowID
		}
	}
	// A decision's recorded destroy events retain their original timestamps.
	// Retry counts and last-attempt time can advance within that generation.
	if existing.DestroyStartedAtUnix != 0 {
		merged.DestroyStartedAtUnix = existing.DestroyStartedAtUnix
	}
	if existing.DestroySucceededAtUnix != 0 {
		merged.DestroySucceededAtUnix = existing.DestroySucceededAtUnix
	}
	if merged.DestroyAttempts < existing.DestroyAttempts {
		merged.DestroyAttempts = existing.DestroyAttempts
	}
	if merged.LastAttemptAtUnix < existing.LastAttemptAtUnix {
		merged.LastAttemptAtUnix = existing.LastAttemptAtUnix
		if merged.DestroySucceededAtUnix == 0 && merged.State != instanceintent.StateSucceeded {
			merged.LastError = existing.LastError
		}
	}
	if merged.DestroySucceededAtUnix != 0 {
		merged.State = instanceintent.StateSucceeded
	}
	if merged.State == "" {
		merged.State = existing.State
	}
	if sameDecision && merged.Detail == "" {
		merged.Detail = existing.Detail
	}
	if merged == *existing {
		return nil, false, nil
	}
	return &merged, true, nil
}

// SetLaunchReadyAt records when the Vast.ai instance became ready.
func SetLaunchReadyAt(db *sql.DB, id int64) error {
	now := time.Now().Unix()
	_, err := db.Exec(`UPDATE launches SET ready_at = ? WHERE id = ?`, now, id)
	return err
}

// SetLaunchBootstrapDeadline persists the absolute bootstrap deadline.
// Called once at launch time.
func SetLaunchBootstrapDeadline(db *sql.DB, id int64, deadline time.Time) error {
	_, err := db.Exec(`UPDATE launches SET bootstrap_deadline_unix = ? WHERE id = ?`, deadline.Unix(), id)
	return err
}

// SetLaunchAgentReadyAtIfUnset records the first time the agent reports
// ready. Subsequent calls are no-ops (the first transition wins, same
// pattern as SetLaunchProviderRunningAt).
func SetLaunchAgentReadyAtIfUnset(db *sql.DB, id int64, t time.Time) error {
	_, err := db.Exec(
		`UPDATE launches SET agent_ready_at_unix = ? WHERE id = ? AND agent_ready_at_unix IS NULL`,
		t.Unix(), id,
	)
	return err
}

// SetLaunchFirstOnStartProbeSeenIfUnset records the first OnStart-probe
// observation for this launch. Idempotent. See EXP-021.
func SetLaunchFirstOnStartProbeSeenIfUnset(db *sql.DB, id int64, t time.Time) error {
	_, err := db.Exec(
		`UPDATE launches SET first_onstart_probe_seen_unix = ? WHERE id = ? AND first_onstart_probe_seen_unix IS NULL`,
		t.Unix(), id,
	)
	return err
}

// IsAgentReady reports whether the agent on this launch has signaled
// readiness at least once. Used by the move-to-new speculative confirm
// path to decide when it is safe to claim the job onto this instance.
func (c *Launch) IsAgentReady() bool {
	return c != nil && c.AgentReadyAtUnix != nil
}

// InDudDetectionWindow reports whether this launch is in the window where
// the dud-provider watchdog applies: provider reports running, but the
// agent has not yet signaled ready. Used by both sync_state to decide
// which R2 fetches to issue and by instance_check rule 4d to gate firing.
func (c *Launch) InDudDetectionWindow() bool {
	return c != nil &&
		c.Status == LaunchStatusRunning &&
		c.LaunchedAt != nil && *c.LaunchedAt > 0 &&
		c.AgentReadyAtUnix == nil
}

// BootstrapDeadlineExceeded reports whether `now` is past the launch's
// bootstrap deadline. False if the deadline is unset (defensive, but
// after the backfill migration this should not happen for live rows).
func (c *Launch) BootstrapDeadlineExceeded(now time.Time) bool {
	if c == nil || c.BootstrapDeadlineUnix == nil {
		return false
	}
	return now.Unix() > *c.BootstrapDeadlineUnix
}

// SetLaunchProviderRunningAt records when the cloud provider first reported the
// instance as "running". Only writes if not already set (first transition wins).
func SetLaunchProviderRunningAt(db *sql.DB, id int64, t time.Time) error {
	_, err := db.Exec(
		`UPDATE launches SET provider_running_at = ? WHERE id = ? AND provider_running_at IS NULL`,
		t.Unix(), id)
	return err
}

// SetLaunchProviderID sets the provider-neutral instance ID for a cloud instance.
// Also stamps launched_at if it is still null, so that bootstrap-timeout rules
// have an anchor even when the launching goroutine is wedged in a provider-
// specific pre-running step (e.g. RunPod SSH-readiness polling) and the
// instance never reaches status=running.
func SetLaunchProviderID(db *sql.DB, id int64, providerID string) error {
	now := time.Now().Unix()
	_, err := db.Exec(
		`UPDATE launches
		 SET provider_instance_id = ?,
		     launched_at = COALESCE(launched_at, ?)
		 WHERE id = ?`,
		providerID, now, id,
	)
	return err
}

// UpdateLaunchOfferMetadata refreshes the offer-derived fields on a cloud
// instance row before a create-instance retry uses a replacement offer.
// The provider column is also updated so cross-provider replacements
// (e.g. retry pivots from RunPod to Vast.ai when the original provider's
// pool dries up) end up with the correct downstream provider routing.
//
// Every column listed here is overwritten unconditionally, including with the
// zero value. An empty replacement field is a genuine unknown, and retaining
// the previous value would let the failed original offer's facts stand in for
// a different physical machine. This is why the statement deliberately does
// not use the preserve-on-empty CASE guards that UpdateLaunchInstanceMetadata
// applies to provider readback fields, where an omitted field means the live
// instance did not report it.
func UpdateLaunchOfferMetadata(database *sql.DB, id int64, offer cloud.Offer) error {
	_, err := database.Exec(
		`UPDATE launches
		 SET provider = ?,
		     resolved_gpu_name = ?, cost_per_hour_cents = ?, num_gpus = ?, dl_perf = ?, reliability = ?,
		     inet_down_mbps = ?, inet_up_mbps = ?, nvlink_bandwidth = ?, cuda_version = ?,
		     cpu_cores_effective = ?, cpu_name = ?, ram_gb = ?,
		     disk_gb = ?, gpu_mem_gb = ?, driver_version = ?, machine_id = ?
		 WHERE id = ?`,
		string(offer.Provider),
		offer.GPUName,
		int(offer.CostPerHour*100),
		offer.NumGPUs,
		offer.DLPerf,
		offer.Reliability,
		offer.DownloadBandwidth,
		offer.UploadBandwidth,
		offer.NVLinkBandwidth,
		offer.CUDAVersion,
		offer.CPUCores,
		offer.CPUName,
		offer.RAMGB,
		int(offer.DiskSpaceGB),
		int(math.Round(offer.GPUMemGB)),
		offer.DriverVersion,
		offer.MachineID,
		id,
	)
	return err
}

// UpdateLaunchInstanceMetadata refreshes provider readback fields that are not
// always present in the offer row. For RunPod, take a positive running rate
// when available; v2 reports cost=0 after exit, which must not erase the
// recorded hourly rate used for spend estimates.
func UpdateLaunchInstanceMetadata(database *sql.DB, id int64, inst *cloud.Instance) error {
	if inst == nil {
		return nil
	}
	_, err := database.Exec(
		`UPDATE launches
		 SET cpu_cores_effective = CASE WHEN ? > 0 THEN ? ELSE cpu_cores_effective END,
		     cpu_name = CASE WHEN ? != '' THEN ? ELSE cpu_name END,
		     ram_gb = CASE WHEN ? > 0 THEN ? ELSE ram_gb END,
		     disk_gb = CASE WHEN ? > 0 THEN CAST(? AS INTEGER) ELSE disk_gb END,
		     machine_id = CASE WHEN ? != '' THEN ? ELSE machine_id END,
		     data_center = CASE WHEN ? != '' THEN ? ELSE data_center END,
		     cost_per_hour_cents = CASE WHEN ? = 'runpod' AND ? = 'running' AND ? > 0
		         THEN CAST(ROUND(? * 100) AS INTEGER) ELSE cost_per_hour_cents END
		 WHERE id = ?`,
		inst.CPUCores, inst.CPUCores,
		inst.CPUName, inst.CPUName,
		inst.RAMGB, inst.RAMGB,
		inst.DiskGB, inst.DiskGB,
		inst.MachineID, inst.MachineID,
		inst.DataCenter, inst.DataCenter,
		inst.Provider, strings.ToLower(inst.Status), inst.CostPerHour, inst.CostPerHour,
		id,
	)
	return err
}

// SetLaunchVastaiID sets the Vast.ai instance ID for a cloud instance.
// Deprecated: use SetLaunchProviderID instead.
func SetLaunchVastaiID(db *sql.DB, id int64, vastaiID string) error {
	return SetLaunchProviderID(db, id, vastaiID)
}

// SetLaunchDataCenter sets the data center/geolocation for a cloud instance.
func SetLaunchDataCenter(db *sql.DB, id int64, dc string) error {
	_, err := db.Exec(`UPDATE launches SET data_center = ? WHERE id = ?`, dc, id)
	return err
}

// SetLaunchActualSpend updates the actual spend in cents.
func SetLaunchActualSpend(db *sql.DB, id int64, cents int) error {
	_, err := db.Exec(`UPDATE launches SET actual_spend_cents = ? WHERE id = ?`, cents, id)
	return err
}

// RefineInstanceTerminationReason upgrades a generic "job_failure" termination
// reason to a more specific reason inferred from associated job failure reasons.
// Currently upgrades to "disk_full" when any associated job reports it.
func RefineInstanceTerminationReason(database *sql.DB, instanceID int64) error {
	if instanceID <= 0 {
		return nil
	}

	var current sql.NullString
	err := database.QueryRow(`SELECT termination_reason FROM launches WHERE id = ?`, instanceID).Scan(&current)
	if err == sql.ErrNoRows {
		return nil
	}
	if err != nil {
		return err
	}
	if !current.Valid || current.String != TerminationReasonJobFailure {
		return nil
	}

	var hasDiskFull int
	err = database.QueryRow(
		`SELECT EXISTS(
			SELECT 1
			FROM job_attempts ja
			JOIN jobs j ON j.id = ja.job_id
			WHERE j.tombstoned = 0
			  AND ja.failure_reason = ?
			  AND ja.launch_id = ?
		)`,
		TerminationReasonDiskFull, instanceID,
	).Scan(&hasDiskFull)
	if err != nil {
		return err
	}
	if hasDiskFull == 0 {
		return nil
	}

	_, err = database.Exec(
		`UPDATE launches
		 SET termination_reason = ?
		 WHERE id = ? AND termination_reason = ?`,
		TerminationReasonDiskFull, instanceID, TerminationReasonJobFailure,
	)
	return err
}

// CreditSignal classifies the strength of evidence that a launch failed
// because of provider-account credit exhaustion, based on substrings in
// termination_detail.
type CreditSignal int

const (
	// CreditSignalNone — no credit-related substring found. The launch
	// failed for an unrelated reason (dud detection, bootstrap timeout,
	// upload stall, RunPod SSH-key error, etc.) and should not be
	// reclassified as credit-exhausted regardless of how recently it ended.
	CreditSignalNone CreditSignal = iota
	// CreditSignalStrong — detail explicitly names a credit-out condition
	// observed by the runtime classifier (CreateInstance returning an empty
	// response, or an explicit "insufficient balance / credit" error from
	// the provider). Always credit-related; safe to reclassify automatically.
	CreditSignalStrong
	// CreditSignalCluster — generic "provider dead with no completion or
	// intent marker" detail produced by the reconciler when a running
	// instance unexpectedly disappears from the provider. Could be
	// credit-related (rentals destroyed when funds went to zero) or could
	// be ordinary provider-side death. Reclassify only when clustered in
	// time with strong signals.
	CreditSignalCluster
)

// strongCreditDetailPhrases match termination_detail substrings produced
// by the runtime credit-out classifier in internal/vastai/client.go
// isAccountCreditError and the CreateInstance empty-response branch.
//
// Drift warning: keep in sync with isAccountCreditError, with the LIKE
// patterns in internal/bidding/build.go LoadInstanceOutcomes, and with
// the corresponding lines in the campaign-lifecycle spec.
var strongCreditDetailPhrases = []string{
	"provider returned empty response",
	"insufficient balance",
	"insufficient credit",
	"account lacks credit",
	"account credit",
}

// clusterCreditDetailPhrases match termination_detail substrings produced
// when the reconciler observes a running instance disappear. These
// signatures are credit-related only when clustered with strong signals.
var clusterCreditDetailPhrases = []string{
	"provider dead with no completion or intent marker",
}

// ClassifyCreditSignal returns the credit-exhaustion signal strength for
// a launch's termination_detail. Matching is case-insensitive substring
// against the canonical phrase lists.
func ClassifyCreditSignal(detail string) CreditSignal {
	lower := strings.ToLower(detail)
	for _, p := range strongCreditDetailPhrases {
		if strings.Contains(lower, p) {
			return CreditSignalStrong
		}
	}
	for _, p := range clusterCreditDetailPhrases {
		if strings.Contains(lower, p) {
			return CreditSignalCluster
		}
	}
	return CreditSignalNone
}

// IsReclassifyEligibleReason reports whether a launch's current
// termination_reason can be overwritten by ReclassifyLaunchTerminationReason.
// The eligible set is the generic infrastructure/unknown reasons; specific
// reasons (disk_full, job_failure, completed, weft_bug, etc.) are protected
// from manual overwrite so the operator can't accidentally lose more
// specific information.
func IsReclassifyEligibleReason(reason string) bool {
	switch reason {
	case "",
		TerminationReasonProviderFailure,
		TerminationReasonInfraFailure,
		TerminationReasonUnknown:
		return true
	default:
		return false
	}
}

// ListReclassifyEligibleLaunches returns failed/canceled launches whose
// ended_at is at or after sinceUnix and whose current termination_reason is
// eligible for reclassification (see IsReclassifyEligibleReason). Returned
// in reverse-chronological order by ended_at so the CLI preview shows the
// most recent first.
func ListReclassifyEligibleLaunches(database *sql.DB, sinceUnix int64) ([]*Launch, error) {
	rows, err := database.Query(
		`SELECT `+launchSelectColumns+`
		   FROM launches
		  WHERE status IN (?, ?)
		    AND ended_at IS NOT NULL
		    AND ended_at >= ?
		    AND (
		      termination_reason IS NULL
		      OR termination_reason = ''
		      OR termination_reason IN (?, ?, ?)
		    )
		  ORDER BY ended_at DESC, id DESC`,
		LaunchStatusFailed, LaunchStatusCancelled,
		sinceUnix,
		TerminationReasonProviderFailure,
		TerminationReasonInfraFailure,
		TerminationReasonUnknown,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*Launch
	for rows.Next() {
		c, err := scanLaunchFrom(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// ReclassifyLaunchTerminationReason overwrites termination_reason (and
// optionally prepends to termination_detail) on an already-terminal launch.
// Unlike UpdateLaunchStatus, this is allowed to overwrite a non-unknown
// reason, but only when the current reason is in the eligible set (see
// IsReclassifyEligibleReason). It does not touch status, ended_at,
// attempt_outcome, or any other column.
//
// Used by `weft instance mark-credit-exhausted` to retroactively label
// instances destroyed by the provider for non-payment, after the operator
// confirms the incident — there is no programmatic signal that distinguishes
// these from generic provider failures.
//
// Returns sql.ErrNoRows if the launch does not exist. Returns a typed error
// if the launch is not terminal, or if the current termination_reason is
// not eligible for reclassification.
func ReclassifyLaunchTerminationReason(database *sql.DB, launchID int64, newReason, detailPrefix string) error {
	var currentStatus, currentReason, currentDetail string
	err := database.QueryRow(
		`SELECT status, COALESCE(termination_reason, ''), COALESCE(termination_detail, '') FROM launches WHERE id = ?`,
		launchID,
	).Scan(&currentStatus, &currentReason, &currentDetail)
	if err != nil {
		return err
	}
	if currentStatus != LaunchStatusFailed && currentStatus != LaunchStatusCancelled {
		return fmt.Errorf("launch %d has status %q; reclassify is only allowed on failed/canceled launches", launchID, currentStatus)
	}
	if !IsReclassifyEligibleReason(currentReason) {
		return fmt.Errorf("launch %d has termination_reason %q; reclassify is only allowed when the current reason is generic (provider_failure, infra_failure, unknown, or empty)", launchID, currentReason)
	}
	newDetail := currentDetail
	if detailPrefix != "" {
		if currentDetail != "" {
			newDetail = detailPrefix + "; " + currentDetail
		} else {
			newDetail = detailPrefix
		}
	}
	_, err = database.Exec(
		`UPDATE launches SET termination_reason = ?, termination_detail = ? WHERE id = ?`,
		newReason, newDetail, launchID,
	)
	return err
}

// SetLaunchRole sets the instance role ("worker" or "donor").
func SetLaunchRole(db *sql.DB, id int64, role string) error {
	_, err := db.Exec(`UPDATE launches SET instance_role = ? WHERE id = ?`, role, id)
	return err
}

// SetLaunchDonorID sets the DB ID of the donor instance that seeded this worker.
func SetLaunchDonorID(db *sql.DB, id int64, donorID int64) error {
	_, err := db.Exec(`UPDATE launches SET donor_instance_id = ? WHERE id = ?`, donorID, id)
	return err
}

// SetLaunchReplacedID records the DB ID of the failed instance this one replaces (relaunch chain).
func SetLaunchReplacedID(db *sql.DB, id int64, replacedID int64) error {
	_, err := db.Exec(`UPDATE launches SET replaced_instance_id = ? WHERE id = ?`, replacedID, id)
	return err
}

// SetLaunchSeedDownloadSecs records the total download duration on a donor instance.
func SetLaunchSeedDownloadSecs(db *sql.DB, id int64, secs int) error {
	_, err := db.Exec(`UPDATE launches SET seed_download_secs = ? WHERE id = ?`, secs, id)
	return err
}

// SetLaunchSeedCopySecs records the copy-from-donor duration on a worker instance.
func SetLaunchSeedCopySecs(db *sql.DB, id int64, secs int) error {
	_, err := db.Exec(`UPDATE launches SET seed_copy_secs = ? WHERE id = ?`, secs, id)
	return err
}

// LaunchHost returns the synthetic host name for a cloud instance.
// LaunchHost returns the legacy synthetic host name used by older
// records. New code should prefer LaunchID and TargetKind helpers.
func LaunchHost(instanceID int64) string {
	return fmt.Sprintf("vastai:%d", instanceID)
}

// IsLaunchHost reports whether a host string refers to a legacy synthetic
// rental host name (e.g. "vastai:123" or "runpod:456").
func IsLaunchHost(host string) bool {
	_, ok := parseLegacyLaunchHostInstanceID(host)
	return ok
}

func parseLegacyLaunchHostInstanceID(host string) (int64, bool) {
	trimmed := strings.TrimSpace(host)
	for _, prefix := range []string{"vastai:", "runpod:", "rental:"} {
		suffix, ok := strings.CutPrefix(trimmed, prefix)
		if !ok {
			continue
		}
		id, err := ids.ParseInstanceID(suffix)
		if err == nil && id > 0 {
			return id, true
		}
	}
	return 0, false
}

// SetJobLaunchID associates a job with a cloud instance by creating a new
// attempt with launch_id set. The job must have an open queued attempt
// (integrity violation otherwise). The open attempt is closed and a fresh
// attempt is created with the instance assignment. Rejects with
// ErrJobAlreadyClaimed if another active launch already owns the job; use
// TransferJobLaunchID for a deliberate move that supersedes the prior owner.
func SetJobLaunchID(database *sql.DB, jobID, instanceID int64) error {
	return ClaimJobForLaunch(database, jobID, instanceID)
}

// TransferJobLaunchID is like SetJobLaunchID but skips the
// ErrJobAlreadyClaimed guard, allowing a move to supersede an active prior
// owner. Intended only for deliberate moves under an open MoveIntent (see
// specs/job-move.allium); the source attempt is closed and a fresh attempt
// is created on the new instance, just like SetJobLaunchID.
func TransferJobLaunchID(database *sql.DB, jobID, instanceID int64) error {
	return TransferJobToLaunch(database, jobID, instanceID)
}

func setJobLaunchIDOnce(database *sql.DB, jobID, instanceID int64, allowSupersede bool, retryTimeAttemptID int64) error {
	tx, err := database.Begin()
	if err != nil {
		return err
	}
	if retryTimeAttemptID > 0 {
		var authorized bool
		if err := tx.QueryRow(retryTimeAuthorizationQuery, jobID, retryTimeAttemptID).Scan(&authorized); err != nil {
			tx.Rollback()
			return fmt.Errorf("check retry-time authorization: %w", err)
		}
		if !authorized {
			tx.Rollback()
			return fmt.Errorf("job %d retry-time authorization for attempt %d is stale", jobID, retryTimeAttemptID)
		}
	}

	if err := assertMachineAffinitySatisfied(tx, jobID, instanceID); err != nil {
		tx.Rollback()
		return err
	}
	if err := assertDistinctGroupSatisfied(tx, jobID, instanceID); err != nil {
		tx.Rollback()
		return err
	}

	var intentJSON sql.NullString
	if err := tx.QueryRow(`SELECT termination_intent_json FROM launches WHERE id = ?`, instanceID).Scan(&intentJSON); err != nil {
		tx.Rollback()
		return err
	}
	if intentJSON.Valid && strings.TrimSpace(intentJSON.String) != "" {
		var marker instanceintent.Marker
		if err := json.Unmarshal([]byte(intentJSON.String), &marker); err != nil {
			tx.Rollback()
			return fmt.Errorf("decode launch %d termination intent: %w", instanceID, err)
		}
		if marker.IsActive() {
			tx.Rollback()
			return fmt.Errorf("launch %d: %w", instanceID, ErrLaunchNotAcceptingJobs)
		}
	}

	if !allowSupersede {
		// Reject if the job is already claimed by an active launch.
		// Abandoned attempts no longer hold logical ownership, even when their
		// historical launch is still running.
		var currentLaunchID sql.NullInt64
		_ = tx.QueryRow(`
			SELECT launch_id FROM job_attempts
			WHERE job_id = ? AND end_time IS NULL AND abandoned_at IS NULL
			ORDER BY attempt_number DESC LIMIT 1`, jobID,
		).Scan(&currentLaunchID)
		if currentLaunchID.Valid {
			var launchStatus string
			err = tx.QueryRow(`SELECT status FROM launches WHERE id = ?`, currentLaunchID.Int64).Scan(&launchStatus)
			if err == nil && isActiveLaunchStatus(launchStatus) {
				tx.Rollback()
				return fmt.Errorf("job %d: %w", jobID, ErrJobAlreadyClaimed)
			}
		}
	}

	var (
		jobRequestedStatus sql.NullString
		cancelRequestedAt  sql.NullInt64
		derivedStatus      sql.NullString
	)
	if err := tx.QueryRow(`
		SELECT j.requested_status, j.cancel_requested_at, js.status
		FROM jobs j
		JOIN job_status js ON js.id = j.id
		WHERE j.id = ?`, jobID,
	).Scan(&jobRequestedStatus, &cancelRequestedAt, &derivedStatus); err != nil {
		tx.Rollback()
		if errors.Is(err, sql.ErrNoRows) {
			return ErrJobNotFound
		}
		return err
	}
	if jobRequestedStatus.String == StatusCanceled || jobRequestedStatus.String == StatusKilled ||
		derivedStatus.String == StatusCanceled || derivedStatus.String == StatusKilled ||
		(cancelRequestedAt.Valid && cancelRequestedAt.Int64 > 0) {
		tx.Rollback()
		return fmt.Errorf("job %d: %w", jobID, ErrJobCanceled)
	}

	// Capture the latest pre-existing attempt id (if any) so the new
	// attempt can record it as its predecessor — letting runtime-estimation
	// queries follow the relaunch chain across instances.
	var predecessorID sql.NullInt64
	_ = tx.QueryRow(
		`SELECT id FROM job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
		jobID,
	).Scan(&predecessorID)

	// Close any existing open attempt and create the placement attempt.
	now := time.Now().Unix()
	if err := enqueueHedgeJobCancellations(tx, jobID, now); err != nil {
		tx.Rollback()
		return fmt.Errorf("cancel superseded hedge attempts for job %d: %w", jobID, err)
	}
	if err := closeOpenAttempts(tx, jobID, now); err != nil {
		tx.Rollback()
		return err
	}
	newAttemptID, err := createAttemptTx(tx, jobID, "", &instanceID, StatusQueued)
	if err != nil {
		tx.Rollback()
		return err
	}
	if predecessorID.Valid {
		if _, err := tx.Exec(
			`UPDATE job_attempts SET predecessor_attempt_id = ? WHERE id = ?`,
			predecessorID.Int64, newAttemptID,
		); err != nil {
			tx.Rollback()
			return fmt.Errorf("link predecessor attempt %d -> %d: %w", predecessorID.Int64, newAttemptID, err)
		}
	}
	// Claiming a draft is an explicit submission: activate it while preserving
	// terminal cancellation intents checked above.
	if _, err := tx.Exec(
		`UPDATE jobs SET requested_status = NULL WHERE id = ? AND COALESCE(requested_status, '') NOT IN (?, ?)`,
		jobID, StatusCanceled, StatusKilled,
	); err != nil {
		tx.Rollback()
		return err
	}

	if _, err := tx.Exec(`UPDATE jobs SET placement_reasons = NULL WHERE id = ?`, jobID); err != nil {
		tx.Rollback()
		return err
	}
	// Mark any previous cloud attempts as superseded
	if _, err := tx.Exec(
		`UPDATE job_attempts SET cloud_outcome = ?
		 WHERE job_id = ? AND launch_id IS NOT NULL AND end_time IS NOT NULL AND cloud_outcome IS NULL`,
		AttemptOutcomeSuperseded, jobID,
	); err != nil {
		tx.Rollback()
		return fmt.Errorf("mark superseded attempts: %w", err)
	}
	return tx.Commit()
}

// SetJobCampaignIndex sets the 0-based position of a job within its campaign sequence.
func SetJobCampaignIndex(db *sql.DB, jobID int64, index int) error {
	return RetryOnDatabaseLocked(context.Background(), "set job campaign index", func() error {
		_, err := db.Exec(`UPDATE jobs SET campaign_job_index = ? WHERE id = ?`, index, jobID)
		return err
	})
}

// GetLaunchJobs returns all jobs associated with a cloud instance.
func GetLaunchJobs(db *sql.DB, instanceID int64) ([]*Job, error) {
	query := fmt.Sprintf(`SELECT %s FROM job_status WHERE launch_id = ? AND tombstoned = 0 ORDER BY id ASC`, jobSelectColumns)
	return queryJobs(context.Background(), db, query, instanceID)
}

// GetLaunchJobsIncludingAttempts returns jobs currently associated with a
// cloud instance, jobs with an open cloud attempt on that instance, or jobs
// that only have historical cloud attempt records for it. This is useful for
// display purposes: after ResetLaunchJobs clears cloud_instance_id on
// re-queued jobs, those jobs are still visible via the job_cloud_attempts
// table.
//
// Indexed attempt/target associations bound candidates before canonical
// membership and status checks. Migration 90 removes redundant DISTINCT from
// current_memberships so SQLite can push these candidate IDs into that branch.
func GetLaunchJobsIncludingAttempts(database *sql.DB, instanceID int64) ([]*Job, error) {
	// Jobs with a campaign_job_index (the launched jobs) sort by that index;
	// historical-only jobs (no index) follow. Within each group, sort by id.
	// membership_rank is a final tiebreaker so the current row wins over the
	// historical row for the same job when deduplicating below.
	// Keep target IDs in an IN subquery: UNION ordering can otherwise turn
	// their lookup into a scan of every attempt.
	query := fmt.Sprintf(`SELECT %s FROM launch_job_membership
		JOIN jobs edge_job ON edge_job.id = launch_job_membership.id
		WHERE launch_job_membership.membership_launch_id = ?
		  AND launch_job_membership.tombstoned = 0
		  AND launch_job_membership.id IN (
		      SELECT job_id FROM job_attempts WHERE launch_id = ?
		      UNION
		      SELECT job_id FROM job_attempts
		       WHERE target_id IN (
		           SELECT id FROM execution_targets
		            WHERE kind = 'rental_instance' AND launch_id = ?
		       )
		  )
		ORDER BY
			CASE WHEN launch_job_membership.campaign_job_index IS NOT NULL THEN 0 ELSE 1 END ASC,
			launch_job_membership.campaign_job_index ASC,
			launch_job_membership.id ASC,
			launch_job_membership.membership_rank ASC`, qualifiedJobSelectColumnsWithOverrides("launch_job_membership", map[string]string{
		// launch_job_membership does not expose job_status.effective_target_kind;
		// membership rows keep the derived host/launch classification (empty
		// authoritative kind), which is display-only for instance history.
		"effective_target_kind":   "''",
		"edge_authorized_targets": "edge_job.edge_authorized_targets",
		"cpu_reserve_cores":       "edge_job.cpu_reserve_cores",
		"setup_policy":            "edge_job.setup_policy",
		"rental_budget_id":        "edge_job.rental_budget_id",
	}))
	all, err := queryJobs(context.Background(), database, query, instanceID, instanceID, instanceID)
	if err != nil {
		return nil, err
	}
	// Deduplicate: a job can appear as both current and historical membership.
	// Keep the first occurrence (current, rank=0) since we sorted membership_rank ASC.
	seen := make(map[int64]struct{}, len(all))
	result := all[:0]
	for _, job := range all {
		if _, ok := seen[job.ID]; ok {
			continue
		}
		seen[job.ID] = struct{}{}
		result = append(result, job)
	}

	attemptFacts, err := GetLaunchAttemptFacts(database, instanceID)
	if err != nil {
		return nil, fmt.Errorf("get launch attempt facts: %w", err)
	}

	// Patch rows with the timing and exit facts from the attempt that actually
	// ran on this instance. Historical rows otherwise inherit fields from the
	// latest global attempt, which can be a later retry on another instance.
	for _, job := range result {
		fact, ok := attemptFacts[job.ID]
		if !ok {
			continue
		}
		job.StartTime = fact.StartTime
		job.EndTime = fact.EndTime
		job.ExitCode = fact.ExitCode
		attemptID := fact.AttemptID
		job.LatestRunID = &attemptID
		if job.Host == "" && fact.Host != "" {
			job.Host = fact.Host
		}
	}

	// For historical jobs (no longer assigned to this instance), override the
	// display status with the attempt outcome so the UI shows what happened on
	// this instance rather than the job's current global status.
	var historical []*Job
	for _, job := range result {
		if job.LaunchID == nil || *job.LaunchID != instanceID {
			historical = append(historical, job)
		}
	}
	if len(historical) > 0 {
		outcomes, err := GetAttemptOutcomesByLaunch(database, instanceID)
		if err != nil {
			return nil, fmt.Errorf("get attempt outcomes: %w", err)
		}
		for _, job := range historical {
			outcome, ok := outcomes[job.ID]
			if !ok {
				continue
			}
			switch outcome {
			case AttemptOutcomeFailed:
				job.Status = StatusFailed
			case AttemptOutcomeOrphaned:
				// Leave status as-is (queued); AttemptDisplayStatus() uses
				// the attempt outcome for instance-scoped display.
			case AttemptOutcomeCompleted:
				job.Status = StatusCompleted
			case AttemptOutcomeCancelled:
				job.Status = StatusCanceled
			default:
				if fact, ok := attemptFacts[job.ID]; ok {
					job.Status = fact.Status
				}
				// AttemptOutcomeSuperseded: keep current status (moved to another instance)
			}
		}
	}

	return result, nil
}

// ListUnplacedJobs returns jobs that are truly unplaced per the authoritative
// view: effective_target_kind='unplaced' with queued (or pending_placement)
// intent. The view classifies a job whose latest attempt closed with an
// orphaned/canceled cloud outcome as unplaced even while that attempt retains
// its historical host, so the historical host must not be filtered on here —
// doing so stranded such rows between this listing and inventory dispatch.
func ListUnplacedJobs(ctx context.Context, db *sql.DB) ([]*Job, error) {
	// Include both queued and pending_placement statuses: the latter is a
	// transient state the orchestration layer uses to mark jobs being
	// processed by a relaunch pass. Excluding it hides the very jobs the
	// relaunch was invoked for — see internal/orchestration/pending_placement.go.
	query := fmt.Sprintf(`SELECT %s FROM job_status
		WHERE tombstoned = 0
		  AND effective_target_kind = ?
		  AND status IN (?, ?)
		ORDER BY id ASC`, jobSelectColumns)
	return queryJobs(ctx, db, query, string(JobTargetUnplaced), StatusQueued, StatusPendingPlacement)
}

// CountJobsWaitingOnInstances returns the number of queued jobs that are
// assigned to non-terminal rental instances (i.e. the instance is still
// setting up or running but the job hasn't started yet).
func CountJobsWaitingOnInstances(database *sql.DB) (int, error) {
	var count int
	err := database.QueryRow(`
		SELECT COUNT(*) FROM job_status
		WHERE tombstoned = 0
		  AND status = ?
		  AND effective_target_kind = ?`,
		StatusQueued, string(JobTargetRentalInstance),
	).Scan(&count)
	return count, err
}

// AssignJobHost atomically assigns a host to an unplaced queued job.
// Returns true if the job was updated (false if it was already claimed or changed status).
// Uses COALESCE(pending_status, status) so that a failed job with
// pending_status='queued' (retry intent) is eligible for placement.
//
// Eligibility follows the authoritative view: the job must be effectively
// queued AND effective_target_kind must be 'unplaced'. The view keeps a closed
// orphaned/canceled attempt's historical host visible while classifying the
// job as unplaced, so the historical host must not exclude a job here.
//
// When the latest authoritative attempt is closed (queued retry intent over an
// orphaned attempt), mutating it in place would leave the job on a closed,
// still-unplaced attempt forever. Instead the closed attempt is preserved as
// history and the assignment opens exactly one fresh queued attempt on the
// selected host via the same closeAttemptsAndRequeue + createAttemptTx recipe
// ResetJobToUnplacedTx uses; persistent submission metadata (source pin,
// attributes, limits, budgets) is carried forward by createAttemptTx. The
// check/create/update sequence runs in one immediate transaction, so
// concurrent or stale callers serialize on SQLite's writer lock: at most one
// fresh attempt is created and an already-claimed job is never stolen.
func AssignJobHost(database *sql.DB, jobID int64, host string) (bool, error) {
	cordoned, _, err := IsInventoryExecutionTargetCordoned(context.Background(), database, host)
	if err != nil {
		return false, err
	}
	if cordoned {
		return false, nil
	}

	tx, err := database.Begin()
	if err != nil {
		return false, err
	}
	defer tx.Rollback()

	// Eligibility from job_status: effective queued status plus the
	// authoritative unplaced kind. The view's host column intentionally
	// retains a closed attempt's historical host and is deliberately not part
	// of this gate. Requested terminal statuses (cancel/kill/draft) surface
	// through the view's status column and are refused here.
	var effectiveStatus, effectiveKind string
	if err := tx.QueryRow(
		`SELECT COALESCE(pending_status, status), effective_target_kind FROM job_status WHERE id = ? AND tombstoned = 0`, jobID,
	).Scan(&effectiveStatus, &effectiveKind); err != nil {
		return false, err
	}
	if effectiveStatus != StatusQueued || JobTargetKind(effectiveKind) != JobTargetUnplaced {
		return false, nil
	}
	var stagingTimeoutExcluded bool
	if err := tx.QueryRow(`SELECT EXISTS (
		SELECT 1 FROM job_attempts
		WHERE job_id = ? AND host = ? AND failure_reason = ?
		  AND start_time IS NULL AND end_time IS NOT NULL
	)`, jobID, host, FailureReasonStagingTimeout).Scan(&stagingTimeoutExcluded); err != nil {
		return false, err
	}
	if stagingTimeoutExcluded {
		return false, nil
	}

	if err := assertNoMachineAffinityForHost(tx, jobID, host); err != nil {
		return false, err
	}
	if err := assertNoDistinctGroupForHost(tx, jobID, host); err != nil {
		return false, err
	}

	// Decide stamp-vs-create from the latest authoritative attempt (same
	// selection as GetAuthoritativeAttemptID), read inside the transaction.
	var attemptID int64
	var attemptEndTime sql.NullInt64
	var attemptStatus string
	err = tx.QueryRow(
		`SELECT id, end_time, status FROM authoritative_job_attempts WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
		jobID,
	).Scan(&attemptID, &attemptEndTime, &attemptStatus)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		// Unplaced job with no attempt yet: open its first attempt on the host.
		if _, err := createAttemptTx(tx, jobID, host, nil, StatusQueued); err != nil {
			return false, err
		}
	case err != nil:
		return false, err
	case (attemptEndTime.Valid && attemptEndTime.Int64 != 0) || status.IsTerminal(attemptStatus):
		// Queued retry intent over a closed attempt (orphaned/canceled cloud
		// outcome, possibly with a historical host). Keep the closed attempt's
		// outcome and host untouched as history and open one fresh queued
		// attempt on the selected host; the requeue primitive also resolves any
		// open move intent so the job returns to normal placement visibility.
		if err := closeAttemptsAndRequeue(tx, jobID, time.Now().Unix()); err != nil {
			return false, err
		}
		if _, err := createAttemptTx(tx, jobID, host, nil, StatusQueued); err != nil {
			return false, err
		}
	default:
		// Open queued attempt (possibly a hostless pending retry): stamp the
		// selected host onto it. The open/hostless predicates are re-verified
		// under the transaction's write lock.
		targetID, err := ensureExecutionTargetForAttempt(tx, host, nil)
		if err != nil {
			return false, err
		}
		result, err := tx.Exec(
			`UPDATE job_attempts
			    SET host = ?,
			        launch_id = NULL,
			        target_id = ?,
			        queued_at = ?
			 WHERE id = ? AND (end_time IS NULL OR end_time = 0) AND host = ''`,
			host, targetID, time.Now().Unix(), attemptID)
		if err != nil {
			return false, err
		}
		if n, _ := result.RowsAffected(); n == 0 {
			return false, nil
		}
	}
	if _, err := tx.Exec(`UPDATE jobs SET placement_reasons = NULL WHERE id = ?`, jobID); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	return true, nil
}

// ResetLaunchJobs resets non-terminal jobs in a cloud instance back to
// unplaced (queued with empty host) and clears their instance association.
// Records the attempt outcome before resetting. Returns the number of jobs reset.
func ResetLaunchJobs(database *sql.DB, instanceID int64, outcome string) (int64, error) {
	tx, err := database.Begin()
	if err != nil {
		return 0, err
	}
	n, err := resetLaunchJobsTx(tx, instanceID, outcome)
	if err != nil {
		tx.Rollback()
		return 0, err
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return n, nil
}

// LaunchTerminalTransition describes the local state changes caused by one
// confirmed terminal instance transition.
type LaunchTerminalTransition struct {
	Status               string
	EndedAt              time.Time
	TerminationReason    string
	TerminationDetail    string
	ResetJobs            bool
	AttemptOutcome       string
	TerminationRequested bool
	TerminationIntent    *instanceintent.Marker
	// RequireNoCreateAttempt commits the transition only if the launch still
	// has no create attempt, fencing a never-dispatched settlement against a
	// concurrent reservation (which refuses terminal launches).
	RequireNoCreateAttempt bool
}

// ErrCreateAttemptAppeared refuses a transition that required the launch to
// have no create attempt.
var ErrCreateAttemptAppeared = errors.New("a create attempt exists for the launch")

// RecordLaunchDestroyIntent durably records the expected provider destroy
// before the external API call. If the process exits after the provider acts
// but before the terminal transaction commits, reconciliation can use this
// intent plus confirmed provider absence to finish the transition safely.
func RecordLaunchDestroyIntent(database *sql.DB, instanceID int64, status, reason string) (*instanceintent.Marker, error) {
	return RecordLaunchDestroyIntentWithProviderID(database, instanceID, status, reason, "")
}

// RecordEmptyLaunchDestroyIntent records a cancellation intent only when the
// launch still owns at least one job and every currently assigned job is
// terminal. The membership check and intent write share one transaction, so a
// reuse claim cannot turn an observed empty launch back into a busy one between
// those operations.
func RecordEmptyLaunchDestroyIntent(database *sql.DB, instanceID int64, status, reason, detail string) (*instanceintent.Marker, bool, error) {
	return recordLaunchDestroyIntent(database, instanceID, status, reason, detail, "", true)
}

// RecordLaunchDestroyIntentWithProviderID is the recovery form used when a
// provider resource exists but the launch's provider-ID column could not be
// updated. The intent JSON is a separate durable path and carries enough
// identity for reconciliation to retry or confirm the expected destroy.
func RecordLaunchDestroyIntentWithProviderID(database *sql.DB, instanceID int64, status, reason, providerID string) (*instanceintent.Marker, error) {
	marker, _, err := recordLaunchDestroyIntent(database, instanceID, status, reason, "", providerID, false)
	return marker, err
}

func recordLaunchDestroyIntent(database *sql.DB, instanceID int64, status, reason, detail, providerID string, requireAllJobsTerminal bool) (*instanceintent.Marker, bool, error) {
	var recorded *instanceintent.Marker
	var requested bool
	err := RetryOnDatabaseLocked(context.Background(), "record launch destroy intent", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		launch, err := scanLaunchFrom(tx.QueryRow(`SELECT `+launchSelectColumns+` FROM launches WHERE id = ?`, instanceID))
		if err != nil {
			return err
		}
		if IsTerminalLaunchStatus(launch.Status) {
			return ErrLaunchTerminal
		}
		if requireAllJobsTerminal {
			rows, err := tx.Query(`
				SELECT js.status
				FROM job_status js
				JOIN job_attempts ja ON ja.id = js.latest_run_id
				WHERE ja.launch_id = ? AND js.tombstoned = 0`, instanceID)
			if err != nil {
				return err
			}
			jobCount := 0
			allTerminal := true
			for rows.Next() {
				var jobStatus string
				if err := rows.Scan(&jobStatus); err != nil {
					rows.Close()
					return err
				}
				jobCount++
				if !IsTerminalStatus(jobStatus) {
					allTerminal = false
				}
			}
			if err := rows.Close(); err != nil {
				return err
			}
			if err := rows.Err(); err != nil {
				return err
			}
			if jobCount == 0 || !allTerminal {
				return tx.Commit()
			}
		}
		now := time.Now().Unix()
		marker := instanceintent.Marker{}
		if launch.TerminationIntent != nil {
			marker = *launch.TerminationIntent
		}
		storedProviderID := launch.ProviderInstanceID
		persistedID := marker.ProviderInstanceID
		if (marker.Provider != "" && marker.Provider != launch.Provider) ||
			(persistedID != "" && providerID != "" && persistedID != providerID) ||
			(persistedID != "" && storedProviderID != "" && persistedID != storedProviderID) ||
			(providerID != "" && storedProviderID != "" && providerID != storedProviderID) {
			return fmt.Errorf("launch %d %w: intent provider=%q id=%q; launch provider=%q id=%q; requested id=%q",
				instanceID, ErrTerminationIntentIdentityConflict, marker.Provider, persistedID, launch.Provider, storedProviderID, providerID)
		}
		if marker.Provider == "" {
			marker.Provider = launch.Provider
		}
		if marker.ProviderInstanceID == "" {
			if providerID != "" {
				marker.ProviderInstanceID = providerID
			} else {
				marker.ProviderInstanceID = storedProviderID
			}
		}
		marker.TerminalStatus = status
		marker.TerminationReason = reason
		if detail != "" {
			marker.Detail = detail
		}
		marker.State = instanceintent.StateDestroying
		if marker.RequestedAtUnix == 0 {
			marker.RequestedAtUnix = now
		}
		if marker.DestroyStartedAtUnix == 0 {
			marker.DestroyStartedAtUnix = now
		}
		marker.LastAttemptAtUnix = now
		marker.DestroyAttempts++
		marker.LastError = ""
		data, err := json.Marshal(&marker)
		if err != nil {
			return err
		}
		clause, terminalArgs := notTerminalLaunchClause()
		res, err := tx.Exec(
			`UPDATE launches SET termination_requested_at = COALESCE(termination_requested_at, ?), termination_intent_json = ? WHERE id = ? AND `+clause,
			append([]any{marker.RequestedAtUnix, string(data), instanceID}, terminalArgs...)...,
		)
		if err != nil {
			return err
		}
		if err := errIfTerminalSkipped(tx, instanceID, res); err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		recorded = &marker
		requested = true
		return nil
	})
	return recorded, requested, err
}

// ApplyLaunchTerminalTransition commits the launch row, job/attempt state, and
// execution-target projection as one SQLite transaction. Provider destruction
// is external and must complete before callers apply this local transition.
func ApplyLaunchTerminalTransition(database *sql.DB, instanceID int64, transition LaunchTerminalTransition) (int64, error) {
	if !IsTerminalLaunchStatus(transition.Status) {
		return 0, fmt.Errorf("launch status %q is not terminal", transition.Status)
	}
	var resetCount int64
	err := RetryOnDatabaseLocked(context.Background(), "apply launch terminal transition", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()
		final, err := launchHasSpecificTerminalDisposition(tx, instanceID)
		if err != nil {
			return err
		}
		if final {
			return tx.Commit()
		}
		if transition.RequireNoCreateAttempt {
			var attempted bool
			if err := tx.QueryRow(`SELECT EXISTS(SELECT 1 FROM rental_create_attempts WHERE launch_id = ?)`, instanceID).Scan(&attempted); err != nil {
				return err
			}
			if attempted {
				return ErrCreateAttemptAppeared
			}
		}

		statusAt := time.Now().Unix()
		if !transition.EndedAt.IsZero() {
			statusAt = transition.EndedAt.Unix()
		}
		if transition.TerminationRequested {
			if _, err := tx.Exec(
				`UPDATE launches SET termination_requested_at = COALESCE(termination_requested_at, ?) WHERE id = ?`,
				statusAt, instanceID,
			); err != nil {
				return err
			}
		}
		if transition.TerminationIntent != nil {
			current, err := scanLaunchFrom(tx.QueryRow(`SELECT `+launchSelectColumns+` FROM launches WHERE id = ?`, instanceID))
			if err != nil {
				return err
			}
			requested := transition.TerminationIntent
			currentIntent := current.TerminationIntent
			if !currentIntent.SameDecision(requested) ||
				currentIntent.Provider != requested.Provider ||
				currentIntent.ProviderInstanceID != requested.ProviderInstanceID ||
				currentIntent.DestroyAttempts != requested.DestroyAttempts ||
				currentIntent.DestroyStartedAtUnix != requested.DestroyStartedAtUnix ||
				current.Provider != requested.Provider ||
				(current.ProviderInstanceID != requested.ProviderInstanceID && current.EffectiveProviderID() != requested.ProviderInstanceID) {
				return ErrTerminationIntentIdentityConflict
			}
			if requested.Detail == "" && currentIntent.Detail != "" {
				retained := *requested
				retained.Detail = currentIntent.Detail
				requested = &retained
			}
			intentJSON, err := json.Marshal(requested)
			if err != nil {
				return err
			}
			if _, err := tx.Exec(
				`UPDATE launches SET termination_requested_at = COALESCE(termination_requested_at, ?), termination_intent_json = ? WHERE id = ?`,
				transition.TerminationIntent.RequestedAtUnix, string(intentJSON), instanceID,
			); err != nil {
				return err
			}
		}
		if err := updateLaunchStatusWithExecer(
			tx, instanceID, transition.Status, statusAt,
			transition.TerminationReason, transition.TerminationDetail,
		); err != nil {
			return err
		}
		if transition.ResetJobs {
			resetCount, err = resetLaunchJobsTx(tx, instanceID, transition.AttemptOutcome)
			if err != nil {
				return err
			}
		} else if transition.AttemptOutcome != "" {
			if transition.TerminationReason == TerminationReasonSpendCapReached {
				if _, err := tx.Exec(`UPDATE job_attempts SET failure_reason=CASE WHEN start_time IS NULL OR start_time<=0 THEN ? ELSE ? END
     WHERE launch_id=? AND (end_time IS NULL OR end_time=0) AND exit_code IS NULL`,
					FailureReasonRentalBudgetStartUnobserved, FailureReasonRentalSpendCap, instanceID); err != nil {
					return err
				}
				// A queued intent can otherwise hide an unstarted terminal attempt
				// in job_status. Budget closure grants no replay authority. Preserve
				// user holds and jobs whose authoritative attempt is elsewhere.
				if _, err := tx.Exec(`UPDATE jobs SET requested_status=NULL
					WHERE requested_status='queued' AND id IN (
					 SELECT js.id FROM job_status js JOIN job_attempts a ON a.id=js.latest_run_id
					 WHERE a.launch_id=? AND (a.end_time IS NULL OR a.end_time=0)
					 AND a.failure_reason IN (?,?))`, instanceID,
					FailureReasonRentalBudgetStartUnobserved, FailureReasonRentalSpendCap); err != nil {
					return err
				}
			}
			if err := closeLaunchAttemptsTx(tx, instanceID, transition.AttemptOutcome); err != nil {
				return err
			}
		}
		if err := ensureRentalExecutionTarget(tx, instanceID); err != nil {
			return err
		}
		return tx.Commit()
	})
	if err != nil {
		return 0, err
	}
	return resetCount, nil
}

func resetLaunchJobsTx(tx *sql.Tx, instanceID int64, outcome string) (int64, error) {
	ci, err := scanLaunchFrom(tx.QueryRow(`SELECT `+launchSelectColumns+` FROM launches WHERE id = ?`, instanceID))
	if err != nil && err != sql.ErrNoRows {
		return 0, err
	}
	placementReasons := encodeStringSlice(launchResetPlacementReasons(ci, outcome))

	// Filter by both the derived view status AND the raw requested_status:
	// a job with requested_status='canceled' must never be requeued even if
	// the view hasn't yet surfaced 'canceled' (e.g., because the latest
	// attempt is still open). See CancelSurvivesInstanceTermination in
	// specs/job-lifecycle.allium.
	retryInfraFailed := IsRetryableTermination(ci)
	infraReasons := InfraFailureReasons()
	infraReasonPlaceholders := strings.TrimSuffix(strings.Repeat("?,", len(infraReasons)), ",")
	queryArgs := []any{
		instanceID, instanceID, instanceID,
		StatusCompleted, StatusFailed, StatusDead, StatusKilled, StatusCanceled, StatusDraft,
		boolInt(retryInfraFailed), StatusFailed,
	}
	for _, reason := range infraReasons {
		queryArgs = append(queryArgs, reason)
	}
	for _, reason := range infraReasons {
		queryArgs = append(queryArgs, reason)
	}
	queryArgs = append(queryArgs,
		AutoRequeueMaxInfraFailureAttempts,
		StatusCanceled, StatusKilled, StatusDraft,
		instanceID,
	)
	// Use indexed attempt and target associations to bound the authoritative
	// view lookup. Historical associations are only candidates: js.launch_id
	// still determines current ownership.
	// Keep target IDs in an IN subquery: UNION ordering can otherwise turn
	// their lookup into a scan of every attempt.
	jobs, err := queryJobsTx(tx,
		fmt.Sprintf(`SELECT %s
			FROM job_status js
			WHERE js.id IN (
			    SELECT job_id FROM job_attempts WHERE launch_id = ?
			    UNION
			    SELECT job_id FROM job_attempts
			     WHERE target_id IN (
			       SELECT id FROM execution_targets WHERE launch_id = ?
			     )
			  )
			  AND js.launch_id = ?
			  AND (
			    js.status NOT IN (?, ?, ?, ?, ?, ?)
			    OR (
			      ? = 1
			      AND js.status = ?
			      AND COALESCE(js.failure_reason, '') IN (`+infraReasonPlaceholders+`)
			      AND (
			        SELECT COUNT(DISTINCT ja.launch_id)
			          FROM job_attempts ja
			         WHERE ja.job_id = js.id
			           AND ja.launch_id IS NOT NULL
			           AND COALESCE(ja.failure_reason, '') IN (`+infraReasonPlaceholders+`)
			      ) < ?
			    )
			  )
			  AND js.tombstoned = 0
			  AND COALESCE((SELECT requested_status FROM jobs WHERE jobs.id = js.id), '') NOT IN (?, ?, ?)
			  AND COALESCE((SELECT cancel_requested_at FROM jobs WHERE jobs.id = js.id), 0) = 0
			  AND NOT EXISTS (
			      SELECT 1 FROM job_attempts ready_attempt
			      JOIN attempt_publication_state ready_state ON ready_state.attempt_id = ready_attempt.id
			      WHERE ready_attempt.id = js.latest_run_id
			        AND ready_attempt.job_id = js.id
			        AND ready_attempt.launch_id = ?
			        AND ready_attempt.exit_code = 0
			        AND ready_state.execution_state = 'complete'
			        AND ready_state.required_artifacts_state = 'ready'
			        AND ready_state.drain_state = 'ready'
			  )
			ORDER BY js.id ASC`, qualifiedJobSelectColumns("js")),
		queryArgs...,
	)
	if err != nil {
		return 0, err
	}
	now := time.Now().Unix()
	if len(jobs) == 0 {
		if outcome != "" {
			attemptStatus := StatusCanceled
			if outcome == AttemptOutcomeFailed {
				attemptStatus = StatusFailed
			}
			if _, err := tx.Exec(
				`UPDATE job_attempts
				 SET status = ?, cloud_outcome = ?, end_time = COALESCE(NULLIF(end_time, 0), ?), pending_status = NULL
				 WHERE launch_id = ? AND (end_time IS NULL OR end_time = 0)
				   AND id NOT IN (
				     SELECT ja.id FROM job_attempts ja
				     JOIN attempt_publication_state aps ON aps.attempt_id = ja.id
				     WHERE ja.launch_id = ? AND ja.exit_code = 0 AND aps.execution_state = 'complete'
				       AND aps.required_artifacts_state = 'ready' AND aps.drain_state = 'ready'
				   )`,
				attemptStatus, outcome, now, instanceID, instanceID,
			); err != nil {
				return 0, fmt.Errorf("close remaining attempts for launch %d: %w", instanceID, err)
			}
		}
		if err := markCappedTorchPreflightFailuresTx(tx, instanceID); err != nil {
			return 0, err
		}
		return 0, nil
	}

	jobIDs := make([]int64, 0, len(jobs))
	for _, job := range jobs {
		jobIDs = append(jobIDs, job.ID)
	}

	unplacedJobIDs := make([]int64, 0, len(jobIDs))
	restoredJobIDs := make([]int64, 0)
	for _, job := range jobs {
		jobID := job.ID
		preserved, err := preserveHedgeSiblingOnLaunchFailureTx(tx, jobID, instanceID, now, outcome)
		if err != nil {
			return 0, fmt.Errorf("preserve hedge sibling for job %d: %w", jobID, err)
		}
		if preserved {
			continue
		}
		transition, err := handleMoveTargetFailedBeforeStartTx(tx, jobID, instanceID, now, outcome)
		if err != nil {
			return 0, fmt.Errorf("restore failed move target for job %d: %w", jobID, err)
		}
		if transition.Handled {
			restoredJobIDs = append(restoredJobIDs, jobID)
			continue
		}
		if err := closeAttemptsAndRequeueWithOutcome(tx, jobID, now, outcome); err != nil {
			return 0, fmt.Errorf("requeue job %d: %w", jobID, err)
		}
		if retryInfraFailed && job.Status == StatusFailed && IsInfraFailureReason(job.FailureReason) {
			var reqStatus sql.NullString
			var cancelAt sql.NullInt64
			_ = tx.QueryRow(`SELECT requested_status, cancel_requested_at FROM jobs WHERE id = ?`, jobID).Scan(&reqStatus, &cancelAt)
			if reqStatus.String != StatusCanceled && reqStatus.String != StatusKilled && reqStatus.String != StatusDraft && (!cancelAt.Valid || cancelAt.Int64 <= 0) {
				if _, err := createAttemptTx(tx, jobID, "", nil, StatusQueued); err != nil {
					return 0, fmt.Errorf("create retry attempt for infra-failed job %d: %w", jobID, err)
				}
			}
		}
		// Clear start_time on orphaned attempts so the retry budget doesn't
		// charge infrastructure overhead (bootstrap/setup) against the job.
		if outcome == AttemptOutcomeOrphaned {
			if _, err := tx.Exec(
				`UPDATE job_attempts SET start_time = NULL WHERE id = ? AND job_id = ? AND end_time = ? AND cloud_outcome = ?`,
				job.LatestRunID, jobID, now, AttemptOutcomeOrphaned); err != nil {
				return 0, fmt.Errorf("clear start_time for orphaned job %d: %w", jobID, err)
			}
		}
		unplacedJobIDs = append(unplacedJobIDs, jobID)
	}

	// Close any remaining open attempts for this launch that were not requeued
	// (e.g. jobs that were canceled, killed, or already terminal).
	if outcome != "" {
		attemptStatus := StatusCanceled
		if outcome == AttemptOutcomeFailed {
			attemptStatus = StatusFailed
		}
		if _, err := tx.Exec(
			`UPDATE job_attempts
			 SET status = ?, cloud_outcome = ?, end_time = COALESCE(NULLIF(end_time, 0), ?), pending_status = NULL
			 WHERE launch_id = ? AND (end_time IS NULL OR end_time = 0)
			   AND id NOT IN (
			     SELECT ja.id FROM job_attempts ja
			     JOIN attempt_publication_state aps ON aps.attempt_id = ja.id
			     WHERE ja.launch_id = ? AND ja.exit_code = 0 AND aps.execution_state = 'complete'
			       AND aps.required_artifacts_state = 'ready' AND aps.drain_state = 'ready'
			   )`,
			attemptStatus, outcome, now, instanceID, instanceID,
		); err != nil {
			return 0, fmt.Errorf("close remaining attempts for launch %d: %w", instanceID, err)
		}
	}

	var n int64
	if len(unplacedJobIDs) > 0 {
		placementArgs := make([]any, 0, len(unplacedJobIDs)+1)
		placementArgs = append(placementArgs, placementReasons)
		placementPlaceholders := make([]string, 0, len(unplacedJobIDs))
		for _, jobID := range unplacedJobIDs {
			placementArgs = append(placementArgs, jobID)
			placementPlaceholders = append(placementPlaceholders, "?")
		}
		result, err := tx.Exec(
			fmt.Sprintf(`UPDATE jobs SET placement_reasons = ? WHERE id IN (%s)`, strings.Join(placementPlaceholders, ", ")),
			placementArgs...,
		)
		if err != nil {
			return 0, err
		}
		n, err = result.RowsAffected()
		if err != nil {
			return 0, err
		}
	}
	for _, jobID := range restoredJobIDs {
		if _, err := tx.Exec(
			`UPDATE jobs SET placement_reasons = ? WHERE id = ?`,
			encodeStringSlice([]string{fmt.Sprintf("move target instance %d failed before start; job restored to source queue", instanceID)}),
			jobID,
		); err != nil {
			return 0, err
		}
		n++
	}
	if err := markCappedTorchPreflightFailuresTx(tx, instanceID); err != nil {
		return 0, err
	}

	return n, nil
}

const rentalReconciliationQueryBudget = 15 * time.Second

func markCappedTorchPreflightFailuresTx(tx *sql.Tx, instanceID int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), rentalReconciliationQueryBudget)
	defer cancel()
	// Most terminal launches have no capped Torch failures. Resolve canonical
	// state only for physical candidates, not for every historical job.
	rows, err := tx.QueryContext(ctx, `
		WITH candidates AS MATERIALIZED (
			SELECT DISTINCT job_id FROM job_attempts WHERE launch_id = ?
		)
		SELECT c.job_id, COUNT(DISTINCT ja.launch_id)
		FROM candidates c
		CROSS JOIN job_attempts ja ON ja.job_id = c.job_id
		WHERE ja.launch_id IS NOT NULL AND ja.failure_reason = ?
		GROUP BY c.job_id
		HAVING COUNT(DISTINCT ja.launch_id) >= ?`,
		instanceID, FailureReasonInfraTorchPreflightFailed, AutoRequeueMaxInfraFailureAttempts)
	if err != nil {
		return withContextCause(ctx, fmt.Errorf("query capped torch preflight failures: %w", err))
	}
	defer rows.Close()
	capped := map[int64]int{}
	for rows.Next() {
		var jobID int64
		var failedInstances int
		if err := rows.Scan(&jobID, &failedInstances); err != nil {
			return fmt.Errorf("scan capped torch preflight failure: %w", err)
		}
		capped[jobID] = failedInstances
	}
	if err := rows.Err(); err != nil {
		return withContextCause(ctx, fmt.Errorf("iterate capped torch preflight failures: %w", err))
	}
	for jobID, failedInstances := range capped {
		// job_status already selects the authoritative attempt. The physical
		// ID remains stable inside this transaction, including hedge/move rules.
		var attemptID int64
		err := tx.QueryRowContext(ctx, `
			SELECT js.latest_run_id FROM job_status js
			WHERE js.id = ? AND js.status = ? AND js.failure_reason = ?
			  AND EXISTS (
			      SELECT 1 FROM job_attempts latest
			      WHERE latest.id = js.latest_run_id AND latest.launch_id = ?
			  )`,
			jobID, StatusFailed, FailureReasonInfraTorchPreflightFailed, instanceID).Scan(&attemptID)
		if errors.Is(err, sql.ErrNoRows) {
			continue
		}
		if err != nil {
			return withContextCause(ctx, fmt.Errorf("resolve capped torch preflight failure for job %d: %w", jobID, err))
		}
		message := fmt.Sprintf("instance pool has broken CUDA (%d instances failed torch preflight)", failedInstances)
		if _, err := tx.ExecContext(ctx,
			`UPDATE job_attempts SET error_message = ? WHERE id = ? AND job_id = ?`,
			message, attemptID, jobID,
		); err != nil {
			return withContextCause(ctx, fmt.Errorf("annotate capped torch preflight failure for job %d: %w", jobID, err))
		}
	}
	return nil
}

func launchResetPlacementReasons(ci *Launch, outcome string) []string {
	if ci == nil {
		return []string{"returned from cloud instance to unplaced queue"}
	}

	switch ci.Status {
	case LaunchStatusFailed:
		if ci.TerminationReason != "" {
			return []string{fmt.Sprintf("cloud instance %d failed (%s)", ci.ID, ci.TerminationReason)}
		}
		return []string{fmt.Sprintf("cloud instance %d failed", ci.ID)}
	case LaunchStatusCancelled:
		return []string{fmt.Sprintf("cloud instance %d was canceled", ci.ID)}
	default:
		if outcome != "" {
			return []string{fmt.Sprintf("cloud instance %d returned job to queue (%s)", ci.ID, outcome)}
		}
		return []string{fmt.Sprintf("cloud instance %d returned job to queue", ci.ID)}
	}
}

// ResetOrphanedCloudJobs resets non-terminal jobs whose host references a cloud
// instance (host LIKE 'vastai:%') that is either terminal or missing from the DB
// entirely. This catches jobs stranded by stale host fields when cloud_instance_id
// was already cleared — including "running" jobs whose instance died after the
// agent started execution but before the reset could clear them.
func ResetOrphanedCloudJobs(database *sql.DB) (int64, error) {
	tx, err := database.Begin()
	if err != nil {
		return 0, err
	}
	rows, err := tx.Query(`
		SELECT id, host FROM job_status js
		WHERE status IN (?, ?) AND host LIKE 'vastai:%' AND tombstoned = 0
		AND NOT EXISTS (
			SELECT 1 FROM launches ci
			WHERE ci.id = CAST(SUBSTR(js.host, 8) AS INTEGER)
			AND ci.status IN (?, ?, ?, ?, ?)
		)`,
		StatusQueued, StatusRunning,
		LaunchStatusRunning, LaunchStatusLaunching, LaunchStatusPaused, LaunchStatusGrace, LaunchStatusCompleted,
	)
	if err != nil {
		tx.Rollback()
		return 0, err
	}
	defer rows.Close()

	type staleCloudJob struct {
		id   int64
		host string
	}
	var jobs []staleCloudJob
	for rows.Next() {
		var job staleCloudJob
		if err := rows.Scan(&job.id, &job.host); err != nil {
			tx.Rollback()
			return 0, err
		}
		jobs = append(jobs, job)
	}
	if err := rows.Err(); err != nil {
		tx.Rollback()
		return 0, err
	}

	now := time.Now().Unix()
	for _, job := range jobs {
		// Close old attempt and create fresh unplaced one. From-status guard
		// is the driving SELECT (status IN queued/running) plus the open-
		// attempt constraint here; canceled is table-valid from both.
		if _, err := tx.Exec(`
			UPDATE job_attempts SET status = ?, end_time = ?, cloud_outcome = ?
			WHERE job_id = ? AND end_time IS NULL`,
			StatusCanceled, now, AttemptOutcomeOrphaned, job.id,
		); err != nil {
			tx.Rollback()
			return 0, err
		}
		if _, err := createAttemptTx(tx, job.id, "", nil, StatusQueued); err != nil {
			tx.Rollback()
			return 0, err
		}
		// Update spec columns on jobs
		if _, err := tx.Exec(
			`UPDATE jobs SET placement_reasons = ? WHERE id = ?`,
			encodeStringSlice(orphanedCloudPlacementReasons(job.host)), job.id,
		); err != nil {
			tx.Rollback()
			return 0, err
		}
	}
	if err := tx.Commit(); err != nil {
		return 0, err
	}
	return int64(len(jobs)), nil
}

func orphanedCloudPlacementReasons(host string) []string {
	if instanceID := strings.TrimPrefix(host, "vastai:"); instanceID != "" && instanceID != host {
		return []string{fmt.Sprintf("cloud instance %s no longer active; job returned to unplaced queue", instanceID)}
	}
	return []string{"cloud instance no longer active; job returned to unplaced queue"}
}

// GetLaunchJobCounts returns a map from cloud instance ID to job count.
func GetLaunchJobCounts(db *sql.DB) (map[int64]int, error) {
	rows, err := db.Query(`SELECT launch_id, COUNT(*) FROM job_status WHERE launch_id IS NOT NULL AND tombstoned = 0 GROUP BY launch_id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[int64]int)
	for rows.Next() {
		var id int64
		var count int
		if err := rows.Scan(&id, &count); err != nil {
			return nil, err
		}
		counts[id] = count
	}
	return counts, rows.Err()
}

// GetActiveLaunchJobCounts counts canonical non-terminal rental assignments
// only for the supplied instances. Read failures never return usable counts.
func GetActiveLaunchJobCounts(ctx context.Context, database *sql.DB, launchIDs []int64) (map[int64]int, error) {
	if len(launchIDs) == 0 {
		return nil, nil
	}
	ctx, cancel := context.WithTimeout(ctx, rentalReconciliationQueryBudget)
	defer cancel()
	const prefix = `WITH scoped_launches AS MATERIALIZED (
		SELECT id FROM launches WHERE id IN (`
	const suffix = `)
	), candidate_jobs AS MATERIALIZED (
		SELECT ja.job_id
		FROM scoped_launches l
		CROSS JOIN job_attempts ja ON ja.launch_id = l.id
		UNION
		SELECT ja.job_id
		FROM scoped_launches l
		CROSS JOIN execution_targets et ON et.launch_id = l.id AND et.kind = ?
		CROSS JOIN job_attempts ja ON ja.target_id = et.id
	)
	SELECT js.launch_id, COUNT(*)
	FROM candidate_jobs c
	CROSS JOIN job_status js ON js.id = c.job_id
	WHERE js.launch_id IN (SELECT id FROM scoped_launches)
	  AND js.tombstoned = 0
	  AND js.effective_target_kind = ?
	  AND js.status NOT IN (?, ?, ?, ?, ?, ?)
	GROUP BY js.launch_id`
	var query strings.Builder
	query.Grow(len(prefix) + 2*len(launchIDs) + len(suffix))
	query.WriteString(prefix)
	args := make([]any, 0, len(launchIDs)+8)
	for i, launchID := range launchIDs {
		if i > 0 {
			query.WriteByte(',')
		}
		query.WriteByte('?')
		args = append(args, launchID)
	}
	query.WriteString(suffix)
	args = append(args, string(ExecutionTargetRentalInstance), string(JobTargetRentalInstance),
		StatusCompleted, StatusDead, StatusFailed, StatusKilled, StatusCanceled, StatusDraft)
	rows, err := database.QueryContext(ctx, query.String(), args...)
	if err != nil {
		return nil, withContextCause(ctx, fmt.Errorf("active rental job counts: %w", err))
	}
	defer rows.Close()
	counts := make(map[int64]int)
	for rows.Next() {
		var id int64
		var count int
		if err := rows.Scan(&id, &count); err != nil {
			return nil, err
		}
		counts[id] = count
	}
	if err := rows.Err(); err != nil {
		return nil, withContextCause(ctx, fmt.Errorf("active rental job counts: %w", err))
	}
	return counts, nil
}

// GetCampaignInstances returns all cloud instances for a campaign.
func GetCampaignInstances(db *sql.DB, campaignID int64) ([]*Launch, error) {
	rows, err := db.Query(
		`SELECT `+launchSelectColumns+` FROM launches WHERE campaign_id = ? ORDER BY created_at ASC`, campaignID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var instances []*Launch
	for rows.Next() {
		c, err := scanLaunchFrom(rows)
		if err != nil {
			return nil, err
		}
		instances = append(instances, c)
	}
	return instances, rows.Err()
}

// cloudInstanceScanner is implemented by both *sql.Row and *sql.Rows.
type cloudInstanceScanner interface {
	Scan(dest ...any) error
}

func scanLaunchFrom(s cloudInstanceScanner) (*Launch, error) {
	var c Launch
	var campaignID sql.NullInt64
	var gpuSpec, gpuClass sql.NullString
	var gpuMemGB, maxSpend, maxTime, actualSpend sql.NullInt64
	var readyAt, launchedAt, endedAt sql.NullInt64
	var bootstrapDeadline, agentReadyAt sql.NullInt64
	var resolvedGPUName sql.NullString
	var costPerHourCents, numGPUs sql.NullInt64
	var dlPerf, reliability, inetDown, inetUp, nvlinkBandwidth, cudaVersion sql.NullFloat64
	var cpuCores, ramGB sql.NullInt64
	var cpuName sql.NullString
	var providerInstanceID, dataCenter sql.NullString
	var instanceRole sql.NullString
	var donorInstanceID sql.NullInt64
	var seedDownloadSecs, seedCopySecs sql.NullInt64
	var replacedInstanceID sql.NullInt64
	var gracePeriodSeconds sql.NullInt64
	var graceStartedAt, graceDeadline sql.NullInt64
	var terminationReason sql.NullString
	var terminationDetail sql.NullString
	var diskGB sql.NullInt64
	var provisionedInputsJSON sql.NullString
	var terminationRequestedAt sql.NullInt64
	var terminationIntentJSON sql.NullString
	var resultsVerified sql.NullBool
	var resultsVerifyDetail sql.NullString
	var machineID sql.NullString
	var dockerImage sql.NullString
	var providerRunningAt sql.NullInt64
	var instanceType sql.NullString
	var runpodCloudType sql.NullString
	var maxBidPriceCents, onDemandRefCents sql.NullInt64
	var cordoned sql.NullInt64
	var cordonReason sql.NullString
	var cordonedAt sql.NullInt64
	var hedgeCohortID sql.NullInt64
	var firstOnStartProbeSeen sql.NullInt64
	var driverVersion, gpuProbeJSON sql.NullString
	var rentalBudgetID sql.NullInt64

	err := s.Scan(
		&c.ID, &campaignID, &c.Status, &c.Provider, &gpuSpec, &gpuClass, &gpuMemGB,
		&maxSpend, &maxTime, &actualSpend,
		&c.CreatedAt, &readyAt, &launchedAt, &endedAt,
		&bootstrapDeadline, &agentReadyAt,
		&resolvedGPUName, &costPerHourCents, &numGPUs, &dlPerf, &reliability,
		&inetDown, &inetUp, &nvlinkBandwidth, &cudaVersion,
		&cpuCores, &cpuName, &ramGB,
		&providerInstanceID, &dataCenter,
		&instanceRole, &donorInstanceID, &seedDownloadSecs, &seedCopySecs, &replacedInstanceID,
		&gracePeriodSeconds, &graceStartedAt, &graceDeadline,
		&terminationReason, &terminationDetail,
		&diskGB, &provisionedInputsJSON,
		&terminationRequestedAt, &terminationIntentJSON,
		&resultsVerified, &resultsVerifyDetail,
		&machineID, &dockerImage,
		&providerRunningAt,
		&instanceType, &runpodCloudType, &maxBidPriceCents, &onDemandRefCents,
		&cordoned, &cordonReason, &cordonedAt,
		&hedgeCohortID, &firstOnStartProbeSeen, &driverVersion, &gpuProbeJSON, &rentalBudgetID,
	)
	if err != nil {
		return nil, err
	}

	if campaignID.Valid {
		c.CampaignID = &campaignID.Int64
	}
	if gpuSpec.Valid {
		c.GPUSpec = gpuSpec.String
	}
	if gpuClass.Valid {
		c.GPUClass = gpuClass.String
	}
	if gpuMemGB.Valid {
		c.GPUMemGB = int(gpuMemGB.Int64)
	}
	if maxSpend.Valid {
		c.MaxSpendCents = int(maxSpend.Int64)
	}
	if maxTime.Valid {
		c.MaxTimeSeconds = int(maxTime.Int64)
	}
	if actualSpend.Valid {
		c.ActualSpendCents = int(actualSpend.Int64)
	}
	if rentalBudgetID.Valid {
		c.RentalBudgetID = rentalBudgetID.Int64
	}
	if readyAt.Valid {
		c.ReadyAt = &readyAt.Int64
	}
	if launchedAt.Valid {
		c.LaunchedAt = &launchedAt.Int64
	}
	if endedAt.Valid {
		c.EndedAt = &endedAt.Int64
	}
	if bootstrapDeadline.Valid {
		c.BootstrapDeadlineUnix = &bootstrapDeadline.Int64
	}
	if agentReadyAt.Valid {
		c.AgentReadyAtUnix = &agentReadyAt.Int64
	}
	if resolvedGPUName.Valid {
		c.ResolvedGPUName = resolvedGPUName.String
	}
	if costPerHourCents.Valid {
		c.CostPerHourCents = int(costPerHourCents.Int64)
	}
	if numGPUs.Valid {
		c.NumGPUs = int(numGPUs.Int64)
	}
	if dlPerf.Valid {
		c.DLPerf = dlPerf.Float64
	}
	if reliability.Valid {
		c.Reliability = reliability.Float64
	}
	if inetDown.Valid {
		c.InetDownMbps = inetDown.Float64
	}
	if inetUp.Valid {
		c.InetUpMbps = inetUp.Float64
	}
	if nvlinkBandwidth.Valid {
		c.NVLinkBandwidth = &nvlinkBandwidth.Float64
	}
	if cudaVersion.Valid {
		c.CUDAVersion = cudaVersion.Float64
	}
	if driverVersion.Valid {
		c.DriverVersion = driverVersion.String
	}
	if gpuProbeJSON.Valid && gpuProbeJSON.String != "" {
		var probe compat.GPUProbe
		if err := json.Unmarshal([]byte(gpuProbeJSON.String), &probe); err != nil {
			return nil, fmt.Errorf("decode launch GPU probe: %w", err)
		}
		if err := probe.Validate(); err != nil {
			return nil, fmt.Errorf("invalid launch GPU probe: %w", err)
		}
		c.GPUProbe = &probe
	}
	if cpuCores.Valid {
		c.CPUCores = int(cpuCores.Int64)
	}
	if cpuName.Valid {
		c.CPUName = cpuName.String
	}
	if ramGB.Valid {
		c.RAMGB = int(ramGB.Int64)
	}
	if providerInstanceID.Valid {
		c.ProviderInstanceID = providerInstanceID.String
	}
	if dataCenter.Valid {
		c.DataCenter = dataCenter.String
	}
	if instanceRole.Valid {
		c.InstanceRole = instanceRole.String
	}
	if donorInstanceID.Valid {
		c.DonorInstanceID = &donorInstanceID.Int64
	}
	if seedDownloadSecs.Valid {
		v := int(seedDownloadSecs.Int64)
		c.SeedDownloadSecs = &v
	}
	if seedCopySecs.Valid {
		v := int(seedCopySecs.Int64)
		c.SeedCopySecs = &v
	}
	if replacedInstanceID.Valid {
		c.ReplacedInstanceID = &replacedInstanceID.Int64
	}
	if gracePeriodSeconds.Valid {
		c.GracePeriodSeconds = int(gracePeriodSeconds.Int64)
	}
	if graceStartedAt.Valid {
		c.GraceStartedAt = &graceStartedAt.Int64
	}
	if graceDeadline.Valid {
		c.GraceDeadline = &graceDeadline.Int64
	}
	if terminationReason.Valid {
		c.TerminationReason = terminationReason.String
	}
	if terminationDetail.Valid {
		c.TerminationDetail = terminationDetail.String
	}
	if terminationRequestedAt.Valid {
		c.TerminationRequestedAt = &terminationRequestedAt.Int64
	}
	if diskGB.Valid {
		c.DiskGB = int(diskGB.Int64)
	}
	if provisionedInputsJSON.Valid && provisionedInputsJSON.String != "" {
		_ = json.Unmarshal([]byte(provisionedInputsJSON.String), &c.ProvisionedInputs)
	}
	if terminationIntentJSON.Valid && terminationIntentJSON.String != "" {
		var marker instanceintent.Marker
		if json.Unmarshal([]byte(terminationIntentJSON.String), &marker) == nil {
			c.TerminationIntent = &marker
		}
	}
	if resultsVerified.Valid {
		v := resultsVerified.Bool
		c.ResultsVerified = &v
	}
	c.ResultsVerifyDetail = resultsVerifyDetail.String
	if machineID.Valid {
		c.MachineID = machineID.String
	}
	if dockerImage.Valid {
		c.DockerImage = dockerImage.String
	}
	if providerRunningAt.Valid {
		c.ProviderRunningAt = &providerRunningAt.Int64
	}
	if instanceType.Valid {
		c.InstanceType = instanceType.String
	}
	if runpodCloudType.Valid {
		c.RunpodCloudType = runpodCloudType.String
	}
	if maxBidPriceCents.Valid {
		v := int(maxBidPriceCents.Int64)
		c.MaxBidPriceCents = &v
	}
	if onDemandRefCents.Valid {
		v := int(onDemandRefCents.Int64)
		c.OnDemandRefCents = &v
	}
	if cordoned.Valid {
		c.Cordoned = cordoned.Int64 != 0
	}
	if cordonReason.Valid {
		c.CordonReason = cordonReason.String
	}
	if cordonedAt.Valid {
		c.CordonedAt = &cordonedAt.Int64
	}
	if hedgeCohortID.Valid {
		c.HedgeCohortID = &hedgeCohortID.Int64
	}
	if firstOnStartProbeSeen.Valid {
		c.FirstOnStartProbeSeenUnix = &firstOnStartProbeSeen.Int64
	}
	return &c, nil
}

// SetLaunchHedgeCohort sets the hedge_cohort_id of a launch. The
// primary uses its own id as the cohort id; probes share that value.
func SetLaunchHedgeCohort(database *sql.DB, launchID int64, cohortID int64) error {
	_, err := database.Exec(`UPDATE launches SET hedge_cohort_id = ? WHERE id = ?`, cohortID, launchID)
	return err
}

// HedgeCohortHasReadySibling returns true if any launch with the given
// cohort id (other than excludeLaunchID) has a non-NULL agent_ready_at_unix.
func HedgeCohortHasReadySibling(database *sql.DB, cohortID, excludeLaunchID int64) (bool, error) {
	var exists int
	err := database.QueryRow(
		`SELECT EXISTS(SELECT 1 FROM launches WHERE hedge_cohort_id = ? AND id != ? AND agent_ready_at_unix IS NOT NULL)`,
		cohortID, excludeLaunchID,
	).Scan(&exists)
	if err != nil {
		return false, err
	}
	return exists == 1, nil
}

// Job cloud attempt outcome constants.
const (
	AttemptOutcomeCompleted  = "completed"
	AttemptOutcomeFailed     = "failed"
	AttemptOutcomeCancelled  = "canceled"
	AttemptOutcomeOrphaned   = "orphaned"
	AttemptOutcomeSuperseded = "superseded"
	// AttemptOutcomePreempted marks an attempt that was running on an
	// interruptible cloud instance whose pause was not recovered before
	// stale_pause_timeout, triggering a relaunch on a fresh offer. The
	// successor attempt's predecessor_attempt_id points back to this one
	// so runtime-estimation queries can sum durations across the chain.
	AttemptOutcomePreempted = "preempted"
)

// LaunchAttempt records a single association between a job and a cloud instance.
type LaunchAttempt struct {
	ID        int64
	JobID     int64
	LaunchID  int64
	StartedAt int64
	EndedAt   *int64
	Outcome   string // "completed", "failed", "canceled", "orphaned"
	// AbandonedReason is the attempt's abandonment reason, if any (see the
	// AttemptAbandoned* constants).
	AbandonedReason string
}

// LaunchAttemptFact captures the latest attempt facts for a job on a specific
// cloud instance, even if the job has since been retried elsewhere.
type LaunchAttemptFact struct {
	AttemptID    int64
	Status       string
	StartTime    int64
	EndTime      *int64
	ExitCode     *int
	CloudOutcome string
	Host         string
}

// CloseLaunchAttempt sets cloud_outcome on the latest cloud-associated attempt for a job.
func CloseLaunchAttempt(database *sql.DB, jobID int64, outcome string) error {
	_, err := database.Exec(
		`UPDATE job_attempts SET cloud_outcome = ?
		 WHERE id = (
			SELECT id FROM job_attempts
			WHERE job_id = ? AND launch_id IS NOT NULL
			ORDER BY attempt_number DESC LIMIT 1
		 )`,
		outcome, jobID,
	)
	return err
}

// CloseLaunchAttempts sets cloud_outcome on all open attempts associated with
// the given cloud instance. Completed launches are conservative: per-job R2
// completion sync is the only path that can mark an attempt successful, so any
// still-open attempts are returned to the queue as orphaned work.
func CloseLaunchAttempts(database *sql.DB, instanceID int64, outcome string) error {
	tx, err := database.Begin()
	if err != nil {
		return err
	}
	if err := closeLaunchAttemptsTx(tx, instanceID, outcome); err != nil {
		tx.Rollback()
		return err
	}
	return tx.Commit()
}

func closeLaunchAttemptsTx(tx *sql.Tx, instanceID int64, outcome string) error {
	if outcome == AttemptOutcomeCompleted {
		if _, err := tx.Exec(
			`UPDATE job_attempts
			    SET end_time = NULL
			  WHERE launch_id = ?
			    AND end_time = 0
			    AND status NOT IN (?, ?, ?, ?, ?, ?)
			    AND id NOT IN (
			      SELECT ja.id FROM job_attempts ja
			      JOIN attempt_publication_state aps ON aps.attempt_id = ja.id
			      WHERE ja.launch_id = ? AND ja.exit_code = 0 AND aps.execution_state = 'complete'
			        AND aps.required_artifacts_state = 'ready' AND aps.drain_state = 'ready'
			    )`,
			instanceID,
			StatusCompleted, StatusFailed, StatusDead, StatusKilled, StatusCanceled, StatusDraft,
			instanceID,
		); err != nil {
			return err
		}
		_, err := resetLaunchJobsTx(tx, instanceID, AttemptOutcomeOrphaned)
		return err
	}

	// Map cloud outcome to attempt status: "failed" → failed, "completed" → completed,
	// everything else (orphaned, superseded) → canceled.
	attemptStatus := StatusCanceled
	switch outcome {
	case AttemptOutcomeFailed:
		attemptStatus = StatusFailed
	}
	now := time.Now().Unix()
	// No from-status guard by design: launch teardown closes *every* open
	// attempt regardless of status (canceled/failed from queued, starting,
	// running, or paused are all table-valid); the open-attempt constraint
	// is the guard.
	if _, err := tx.Exec(
		`UPDATE job_attempts
		 SET status = ?, cloud_outcome = ?, end_time = COALESCE(NULLIF(end_time, 0), ?), pending_status = NULL
		 WHERE launch_id = ? AND (end_time IS NULL OR end_time = 0)
		   AND id NOT IN (
		     SELECT ja.id FROM job_attempts ja
		     JOIN attempt_publication_state aps ON aps.attempt_id = ja.id
		     WHERE ja.launch_id = ? AND ja.exit_code = 0 AND aps.execution_state = 'complete'
		       AND aps.required_artifacts_state = 'ready' AND aps.drain_state = 'ready'
		   )`,
		attemptStatus, outcome, now, instanceID, instanceID,
	); err != nil {
		return err
	}
	// Convergence: an attempt that was already closed without a decisive
	// record (no exit code, non-terminal status, no detaching cloud_outcome)
	// still derives 'orphaned' in job_status while its launch is
	// failed/canceled, so a close that only touches open attempts leaves the
	// job permanently non-terminal and re-selected by every repair pass.
	// Stamp the launch's disposition onto such attempts when they are still
	// the job's latest authoritative attempt. From-status guard is embedded
	// in attemptClosedWithoutDecisiveRecord (status NOT IN completed/failed
	// and no detaching cloud_outcome).
	_, err := tx.Exec(
		`UPDATE job_attempts
		 SET status = ?, cloud_outcome = ?, pending_status = NULL
		 WHERE launch_id = ?
		   AND `+attemptClosedWithoutDecisiveRecord+`
		   AND id = `+latestAuthoritativeAttemptCorrelatedSubquery+`
		   AND id NOT IN (
		     SELECT ja.id FROM job_attempts ja
		     JOIN attempt_publication_state aps ON aps.attempt_id = ja.id
		     WHERE ja.launch_id = ? AND ja.exit_code = 0 AND aps.execution_state = 'complete'
		       AND aps.required_artifacts_state = 'ready' AND aps.drain_state = 'ready'
		   )`,
		attemptStatus, outcome, instanceID,
		StatusCompleted, StatusFailed,
		AttemptOutcomeOrphaned, AttemptOutcomeCancelled,
		instanceID,
	)
	return err
}

// repairAttemptEndTimeZero fixes attempts where end_time was written as 0
// (meaning "unknown") instead of NULL. This caused CloseLaunchAttempts and
// ComputeJobState to treat the attempt as having a known end time of epoch 0,
// preventing instance cleanup.
func repairAttemptEndTimeZero(database *sql.DB) error {
	_, err := database.Exec(
		`UPDATE job_attempts
		 SET end_time = COALESCE(NULLIF(start_time, 0), queued_at, strftime('%s','now'))
		 WHERE end_time = 0 AND status IN (?, ?, ?)`,
		StatusCompleted, StatusFailed, StatusCanceled,
	)
	return err
}

// repairCompletedCloudAttemptsMissingExitCode fixes synthetic completion rows
// created by CloseLaunchAttempts before it populated exit_code=0. Without this,
// the job_status view derives a terminal cloud attempt as "dead".
func repairCompletedCloudAttemptsMissingExitCode(database *sql.DB) error {
	_, err := database.Exec(
		`UPDATE job_attempts
		 SET exit_code = COALESCE(exit_code, 0),
		     last_synced_status = ?,
		     pending_status = NULL
		 WHERE launch_id IS NOT NULL
		   AND status = ?
		   AND cloud_outcome = ?
		   AND end_time IS NOT NULL
		   AND (exit_code IS NULL OR last_synced_status IS NULL OR last_synced_status != ?)`,
		StatusCompleted,
		StatusCompleted,
		AttemptOutcomeCompleted,
		StatusCompleted,
	)
	return err
}

// CountLaunchAttempts returns the number of cloud-associated attempts for a job.
// Attempts that ended orphaned or canceled before the job started are excluded:
// an instance that failed during provisioning, an offer that sold out before
// create, or a price-authorization hold is not the job's failure and must not
// spend its retry budget.
func CountLaunchAttempts(database *sql.DB, jobID int64) (int, error) {
	var count int
	err := database.QueryRow(
		`SELECT COUNT(*) FROM job_attempts
		 WHERE job_id = ?
		   AND launch_id IS NOT NULL
		   AND COALESCE(cloud_outcome, '') != ?
		   AND NOT (COALESCE(cloud_outcome, '') IN (?, ?) AND start_time IS NULL)`,
		jobID, AttemptOutcomeSuperseded,
		AttemptOutcomeOrphaned, AttemptOutcomeCancelled,
	).Scan(&count)
	return count, err
}

// CountLaunchAttemptsInCampaign returns the number of cloud-associated attempts
// for a job within a specific campaign. This prevents attempts from earlier
// campaigns (e.g. a previous `launch` command) from counting against the retry
// budget of the current campaign.
// Attempts orphaned or canceled before the job started are excluded.
func CountLaunchAttemptsInCampaign(database *sql.DB, jobID int64, campaignID int64) (int, error) {
	var count int
	err := database.QueryRow(
		`SELECT COUNT(*) FROM job_attempts ja
		 JOIN launches l ON l.id = ja.launch_id
		 WHERE ja.job_id = ?
		   AND ja.launch_id IS NOT NULL
		   AND l.campaign_id = ?
		   AND COALESCE(ja.cloud_outcome, '') != ?
		   AND NOT (COALESCE(ja.cloud_outcome, '') IN (?, ?) AND ja.start_time IS NULL)`,
		jobID, campaignID, AttemptOutcomeSuperseded,
		AttemptOutcomeOrphaned, AttemptOutcomeCancelled,
	).Scan(&count)
	return count, err
}

// ConsecutiveInterruptibleOrphans counts, from the job's most recent attempt
// backwards, how many consecutive attempts ran on an interruptible launch and
// ended orphaned or preempted — i.e. the instance was lost out from under the
// job (outbid, watchdog-terminated, provider failure) rather than the job
// itself failing. Counting stops at the first attempt that doesn't match
// (any on-prem attempt, an on-demand launch, a completed/failed/canceled
// outcome, or an attempt still open), so a single successful or on-demand run
// naturally breaks the chain. Superseded attempts are bookkeeping rows, not
// launch results, and are skipped without breaking the chain (mirroring
// CountLaunchAttempts). Used by the bid-loss escalation in
// internal/campaign: after enough consecutive losses the next launch for the
// job's group searches on-demand offers instead of placing another bid.
func ConsecutiveInterruptibleOrphans(database *sql.DB, jobID int64) (int, error) {
	rows, err := database.Query(
		`SELECT COALESCE(ja.cloud_outcome, ''), COALESCE(l.instance_type, '')
		 FROM job_attempts ja
		 LEFT JOIN launches l ON l.id = ja.launch_id
		 WHERE ja.job_id = ?
		 ORDER BY ja.attempt_number DESC, ja.id DESC`,
		jobID,
	)
	if err != nil {
		return 0, err
	}
	defer rows.Close()

	count := 0
	for rows.Next() {
		var outcome, instanceType string
		if err := rows.Scan(&outcome, &instanceType); err != nil {
			return 0, err
		}
		if outcome == AttemptOutcomeSuperseded {
			continue
		}
		if instanceType != cloud.InstanceTypeInterruptible ||
			(outcome != AttemptOutcomeOrphaned && outcome != AttemptOutcomePreempted) {
			break
		}
		count++
	}
	return count, rows.Err()
}

// GetLaunchAttempts returns the cloud attempt history for a job, ordered by start time.
func GetLaunchAttempts(database *sql.DB, jobID int64) ([]LaunchAttempt, error) {
	rows, err := database.Query(
		`SELECT id, job_id, launch_id, COALESCE(queued_at, start_time, 0), end_time, cloud_outcome,
		        COALESCE(abandoned_reason, '')
		 FROM job_attempts
		 WHERE job_id = ?
		   AND launch_id IS NOT NULL
		   AND COALESCE(cloud_outcome, '') != ?
		 ORDER BY attempt_number ASC`,
		jobID, AttemptOutcomeSuperseded,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var attempts []LaunchAttempt
	for rows.Next() {
		var a LaunchAttempt
		var endedAt sql.NullInt64
		var outcome sql.NullString
		if err := rows.Scan(&a.ID, &a.JobID, &a.LaunchID, &a.StartedAt, &endedAt, &outcome, &a.AbandonedReason); err != nil {
			return nil, err
		}
		if endedAt.Valid {
			a.EndedAt = &endedAt.Int64
		}
		if outcome.Valid {
			a.Outcome = outcome.String
		}
		attempts = append(attempts, a)
	}
	return attempts, rows.Err()
}

// GetAttemptOutcomesByLaunch returns the cloud_outcome for each job attempt
// that ran on the given cloud instance. Returns map[jobID]outcome.
func GetAttemptOutcomesByLaunch(database *sql.DB, cloudInstanceID int64) (map[int64]string, error) {
	// Return the outcome of the LATEST attempt on this launch per job. A newer
	// open attempt on the same launch must hide an older closed attempt's
	// outcome — otherwise diagnose reports stale terminal states (e.g.
	// "superseded") for jobs that have an active attempt on the instance.
	rows, err := database.Query(
		`WITH ranked AS (
			SELECT job_id, cloud_outcome,
			       ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY attempt_number DESC, id DESC) AS rn
			FROM job_attempts
			WHERE launch_id = ?
		)
		SELECT job_id, cloud_outcome FROM ranked
		WHERE rn = 1 AND cloud_outcome IS NOT NULL`,
		cloudInstanceID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	outcomes := make(map[int64]string)
	for rows.Next() {
		var jobID int64
		var outcome string
		if err := rows.Scan(&jobID, &outcome); err != nil {
			return nil, err
		}
		outcomes[jobID] = outcome
	}
	return outcomes, rows.Err()
}

// GetLaunchAttemptFacts returns the latest attempt facts for each job that ran
// on the given cloud instance.
func GetLaunchAttemptFacts(database *sql.DB, cloudInstanceID int64) (map[int64]LaunchAttemptFact, error) {
	rows, err := database.Query(
		`WITH ranked_attempts AS (
			SELECT
				ja.job_id,
				ja.id,
				ja.status,
				ja.host,
				ja.start_time,
				ja.end_time,
				ja.exit_code,
				COALESCE(ja.cloud_outcome, '') AS cloud_outcome,
				ROW_NUMBER() OVER (PARTITION BY ja.job_id ORDER BY ja.attempt_number DESC, ja.id DESC) AS rn
			FROM job_attempts ja
			WHERE ja.launch_id = ?
		)
		SELECT job_id, id, status, host, start_time, end_time, exit_code, cloud_outcome
		FROM ranked_attempts
		WHERE rn = 1`,
		cloudInstanceID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	facts := make(map[int64]LaunchAttemptFact)
	for rows.Next() {
		var (
			jobID        int64
			fact         LaunchAttemptFact
			host         sql.NullString
			startTime    sql.NullInt64
			endTime      sql.NullInt64
			exitCode     sql.NullInt64
			cloudOutcome sql.NullString
		)
		if err := rows.Scan(&jobID, &fact.AttemptID, &fact.Status, &host, &startTime, &endTime, &exitCode, &cloudOutcome); err != nil {
			return nil, err
		}
		if host.Valid {
			fact.Host = host.String
		}
		if startTime.Valid {
			fact.StartTime = startTime.Int64
		}
		if endTime.Valid {
			end := endTime.Int64
			fact.EndTime = &end
		}
		if exitCode.Valid {
			code := int(exitCode.Int64)
			fact.ExitCode = &code
		}
		if cloudOutcome.Valid {
			fact.CloudOutcome = cloudOutcome.String
		}
		facts[jobID] = fact
	}
	return facts, rows.Err()
}

// GetLatestAttemptOutcome returns the most recent cloud_outcome for a job.
// Returns empty string if no cloud attempts exist.
func GetLatestAttemptOutcome(database *sql.DB, jobID int64) string {
	var outcome sql.NullString
	err := database.QueryRow(
		`SELECT cloud_outcome FROM job_attempts
		 WHERE job_id = ? AND cloud_outcome IS NOT NULL
		 ORDER BY attempt_number DESC LIMIT 1`,
		jobID,
	).Scan(&outcome)
	if err != nil || !outcome.Valid {
		return ""
	}
	return outcome.String
}

// JobOrphanStreak describes a job whose most recent cloud attempt was
// orphaned and whose overall orphan count meets or exceeds a caller-supplied
// threshold. Used to surface stuck-in-launch-loop jobs that the per-campaign
// runaway breaker doesn't catch (orphans are excluded from the retry budget
// by design, but a long unbroken streak still signals trouble).
type JobOrphanStreak struct {
	JobID       int64
	OrphanCount int
	Description string
	Project     string
}

// JobsWithOrphanStreaks returns currently-active jobs (queued or running)
// whose tail of recent non-superseded cloud attempts is at least `threshold`
// orphans long. Tombstoned and terminal jobs are excluded so historical
// detritus doesn't pollute the warning list.
func JobsWithOrphanStreaks(database *sql.DB, threshold int) ([]JobOrphanStreak, error) {
	if threshold < 1 {
		threshold = 1
	}
	// SQLite-portable consecutive-tail count: rank attempts newest-first,
	// then for each job take the rn of the FIRST non-orphan (or one past the
	// last attempt if all are orphans). The streak length is that rn minus
	// one.
	rows, err := database.Query(
		`WITH ranked AS (
			SELECT job_id, cloud_outcome,
			       ROW_NUMBER() OVER (PARTITION BY job_id ORDER BY attempt_number DESC, id DESC) AS rn
			FROM job_attempts
			WHERE COALESCE(cloud_outcome, '') != ?
		),
		first_non_orphan AS (
			SELECT job_id, MIN(rn) AS rn FROM ranked
			WHERE COALESCE(cloud_outcome, '') != ?
			GROUP BY job_id
		),
		max_rn AS (
			SELECT job_id, MAX(rn) + 1 AS rn FROM ranked GROUP BY job_id
		),
		streaks AS (
			SELECT m.job_id,
			       COALESCE(f.rn, m.rn) - 1 AS streak
			  FROM max_rn m
			  LEFT JOIN first_non_orphan f USING (job_id)
		)
		SELECT j.id,
		       COALESCE(j.description, ''),
		       COALESCE(j.project, ''),
		       s.streak
		  FROM jobs j
		  JOIN streaks s ON s.job_id = j.id
		  JOIN job_status js ON js.id = j.id
		 WHERE COALESCE(j.tombstoned, 0) = 0
		   AND js.status IN (?, ?)
		   AND s.streak >= ?
		 ORDER BY s.streak DESC, j.id ASC`,
		AttemptOutcomeSuperseded,
		AttemptOutcomeOrphaned,
		StatusQueued, StatusRunning,
		threshold,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []JobOrphanStreak
	for rows.Next() {
		var s JobOrphanStreak
		if err := rows.Scan(&s.JobID, &s.Description, &s.Project, &s.OrphanCount); err != nil {
			return nil, err
		}
		out = append(out, s)
	}
	return out, rows.Err()
}

// SetLaunchGracePeriod stores the configured grace period for a cloud instance.
func SetLaunchGracePeriod(db *sql.DB, id int64, seconds int) error {
	_, err := db.Exec(`UPDATE launches SET grace_period_seconds = ? WHERE id = ?`, seconds, id)
	return err
}

// SetLaunchGraceStarted transitions an instance to grace status with a deadline.
// Terminal statuses are sticky: if the instance already ended (e.g. the user
// terminated it), the transition is skipped and ErrLaunchTerminal is returned.
func SetLaunchGraceStarted(db *sql.DB, id int64, deadline int64) error {
	now := time.Now().Unix()
	clause, terminalArgs := notTerminalLaunchClause()
	res, err := db.Exec(
		`UPDATE launches SET status = ?, grace_started_at = ?, grace_deadline = ? WHERE id = ? AND `+clause,
		append([]any{LaunchStatusGrace, now, deadline, id}, terminalArgs...)...,
	)
	if err != nil {
		return err
	}
	return errIfTerminalSkipped(db, id, res)
}

// ExtendLaunchGrace updates the grace deadline for an instance.
func ExtendLaunchGrace(db *sql.DB, id int64, newDeadline int64) error {
	_, err := db.Exec(`UPDATE launches SET grace_deadline = ? WHERE id = ?`, newDeadline, id)
	return err
}

// ClearLaunchGrace transitions an instance from grace back to running,
// clearing the grace fields. This is used when the agent picks up
// resubmitted jobs during grace period.
func ClearLaunchGrace(db *sql.DB, id int64) error {
	_, err := db.Exec(
		`UPDATE launches SET status = ?, grace_started_at = NULL, grace_deadline = NULL WHERE id = ? AND status = ?`,
		LaunchStatusRunning, id, LaunchStatusGrace,
	)
	return err
}

// ListRecentlyTerminalLaunches returns cloud instances that reached a terminal status
// (failed, completed, canceled) within the last `since` duration and have a provider ID.
// Used as a safety net to destroy leaked provider instances.
func ListRecentlyTerminalLaunches(database *sql.DB, since time.Duration) ([]*Launch, error) {
	cutoff := time.Now().Add(-since).Unix()
	rows, err := database.Query(
		`SELECT `+launchSelectColumns+` FROM launches
		 WHERE status IN (?, ?, ?)
		 AND ended_at >= ?
		 AND provider_instance_id != ''
		 ORDER BY ended_at DESC`,
		LaunchStatusFailed, LaunchStatusCompleted, LaunchStatusCancelled,
		cutoff,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var instances []*Launch
	for rows.Next() {
		c, err := scanLaunchFrom(rows)
		if err != nil {
			return nil, err
		}
		instances = append(instances, c)
	}
	return instances, rows.Err()
}

// NormalizeTerminalLaunchJobs repairs unresolved jobs on a terminal cloud
// instance. Failed instances orphan active jobs; canceled instances cancel them.
// Completed instances are left unchanged so result sync can still finalize them.
func NormalizeTerminalLaunchJobs(database *sql.DB, instanceID int64) (int64, error) {
	ci, err := GetLaunch(database, instanceID)
	if err != nil {
		return 0, err
	}
	if ci == nil {
		return 0, nil
	}

	reset, outcome := terminalLaunchJobDisposition(ci)
	if outcome == "" {
		return 0, nil
	}
	if reset {
		return ResetLaunchJobs(database, instanceID, outcome)
	}
	return 0, CloseLaunchAttempts(database, instanceID, outcome)
}

func terminalLaunchJobDisposition(ci *Launch) (reset bool, outcome string) {
	if ci == nil {
		return false, ""
	}

	switch ci.Status {
	case LaunchStatusFailed:
		if IsRetryableTermination(ci) {
			if ci.TerminationReason == TerminationReasonPreempted {
				return true, AttemptOutcomePreempted
			}
			return true, AttemptOutcomeOrphaned
		}
		switch ci.TerminationReason {
		case TerminationReasonCancelled:
			return false, AttemptOutcomeCancelled
		case TerminationReasonCompleted:
			return false, AttemptOutcomeCompleted
		default:
			return false, AttemptOutcomeFailed
		}
	case LaunchStatusCancelled:
		return true, AttemptOutcomeCancelled
	default:
		return false, ""
	}
}

// ResetJobsOnTerminalLaunches finds non-terminal jobs associated with
// failed or canceled cloud instances and resets them to queued/unplaced.
// Completed instances are intentionally skipped until result sync finalizes them.
// This is a DB-only repair pass that doesn't require cloud provider clients.
// Returns a map of jobID → instanceID for each reset job, so callers can
// scope relaunch to only the actually-orphaned jobs and track which instance
// each job came from.
func ResetJobsOnTerminalLaunches(database *sql.DB) (map[int64]int64, error) {
	// Load the terminal launches first (a small, indexed scan), then find
	// their non-terminal jobs in one pass over job_status. Joining the view
	// on its computed launch_id column (`launches JOIN job_status ON
	// js.launch_id = ci.id`) defeats every index, so SQLite re-evaluated the
	// whole view per launch row — minutes per call on a loaded database.
	terminalLaunches := map[int64]*Launch{}
	launchRows, err := database.Query(
		`SELECT id, status, COALESCE(termination_reason, '') FROM launches WHERE status IN (?, ?)`,
		LaunchStatusFailed, LaunchStatusCancelled,
	)
	if err != nil {
		return nil, err
	}
	for launchRows.Next() {
		var id int64
		var status, terminationReason string
		if err := launchRows.Scan(&id, &status, &terminationReason); err != nil {
			launchRows.Close()
			return nil, err
		}
		terminalLaunches[id] = &Launch{ID: id, Status: status, TerminationReason: terminationReason}
	}
	if err := launchRows.Err(); err != nil {
		launchRows.Close()
		return nil, err
	}
	launchRows.Close()
	if len(terminalLaunches) == 0 {
		return map[int64]int64{}, nil
	}

	rows, err := database.Query(`
		SELECT js.id, js.launch_id
		FROM job_status js
		WHERE js.launch_id IN (SELECT id FROM launches WHERE status IN (?, ?))
		AND js.status NOT IN (?, ?, ?, ?, ?, ?)
		AND js.tombstoned = 0`,
		LaunchStatusFailed, LaunchStatusCancelled,
		StatusCompleted, StatusFailed, StatusDead, StatusKilled, StatusCanceled, StatusDraft,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	// Collect job→instance mapping before resetting.
	resetMap := make(map[int64]int64)
	instanceSet := make(map[int64]bool)
	for rows.Next() {
		var jobID, instanceID int64
		if err := rows.Scan(&jobID, &instanceID); err != nil {
			return nil, err
		}
		launch, ok := terminalLaunches[instanceID]
		if !ok {
			continue
		}
		if reset, _ := terminalLaunchJobDisposition(launch); reset {
			resetMap[jobID] = instanceID
		}
		instanceSet[instanceID] = true
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}

	for id := range instanceSet {
		if _, err := NormalizeTerminalLaunchJobs(database, id); err != nil {
			return resetMap, fmt.Errorf("normalize jobs on instance %d: %w", id, err)
		}
	}
	return resetMap, nil
}

// ListRunningLaunches returns all cloud instances in a live (non-terminal)
// state: running, launching, paused, or grace.
func ListRunningLaunches(database *sql.DB) ([]*Launch, error) {
	rows, err := database.Query(
		`SELECT `+launchSelectColumns+` FROM launches WHERE status IN (`+sqlPlaceholders(len(liveLaunchStatuses))+`) ORDER BY created_at DESC`,
		anySliceArgs(liveLaunchStatuses)...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var instances []*Launch
	for rows.Next() {
		c, err := scanLaunchFrom(rows)
		if err != nil {
			return nil, err
		}
		instances = append(instances, c)
	}
	return instances, rows.Err()
}

// CountPausedLaunches returns the number of launches in the paused state.
func CountPausedLaunches(database *sql.DB) (int, error) {
	if database == nil {
		return 0, nil
	}
	var n int
	err := database.QueryRow(`SELECT COUNT(*) FROM launches WHERE status = ?`, LaunchStatusPaused).Scan(&n)
	return n, err
}

// SumActiveLaunchCostPerHourCents returns the aggregate cost_per_hour_cents
// across live cloud launches. Paused instances still accrue storage charges,
// so they are included.
func SumActiveLaunchCostPerHourCents(database *sql.DB) (int, error) {
	if database == nil {
		return 0, nil
	}
	var total int
	err := database.QueryRow(
		`SELECT COALESCE(SUM(COALESCE(cost_per_hour_cents, 0)), 0)
		 FROM launches
		 WHERE status IN (`+sqlPlaceholders(len(liveLaunchStatuses))+`)`,
		anySliceArgs(liveLaunchStatuses)...,
	).Scan(&total)
	if err != nil {
		return 0, err
	}
	return total, nil
}

// LiveLaunchLoad reads the live-launch count and aggregate hourly rate under
// ctx. Both fields share liveLaunchStatuses with the run-rate gate.
func LiveLaunchLoad(ctx context.Context, database *sql.DB) (count int, centsPerHour int, err error) {
	if database == nil {
		return 0, 0, errors.New("live launch load: database unavailable")
	}
	err = database.QueryRowContext(ctx,
		`SELECT COUNT(*), COALESCE(SUM(COALESCE(cost_per_hour_cents, 0)), 0)
		 FROM launches
		 WHERE status IN (`+sqlPlaceholders(len(liveLaunchStatuses))+`)`,
		anySliceArgs(liveLaunchStatuses)...,
	).Scan(&count, &centsPerHour)
	if err != nil {
		return 0, 0, withContextCause(ctx, fmt.Errorf("live launch load: %w", err))
	}
	return count, centsPerHour, nil
}

// LaunchLiveState holds ephemeral R2-sourced state for a running instance,
// cached in the DB so consumers never need to read R2 directly.
type LaunchLiveState struct {
	LaunchID         int64
	InstancePhase    string // e.g. "running:316"
	BootstrapStage   string // e.g. "deps_installed"
	HeartbeatJSON    string // raw JSON HeartbeatSample
	HeartbeatTS      int64  // unix epoch seconds
	JobProgressPct   int    // 0-100, or -1 if unavailable
	JobProgressID    int64
	JobProgressPhase int // 1-based phase number (0 = unknown/single-phase)
	AgentVersion     string
	AgentProtocol    int
	PhaseChangedAt   *int64 // unix epoch when InstancePhase last changed
	// JobProgressChangedAt is when the structured (job, phase, percent)
	// tuple last changed. Repeated publication of the same value preserves it.
	JobProgressChangedAt *int64
	UpdatedAt            int64
}

// UpsertLaunchLiveState writes the latest ephemeral R2 state for an instance.
// PhaseChangedAt is auto-managed: set to now when InstancePhase changes from
// the previously stored value, preserved otherwise. Returns the resolved
// PhaseChangedAt so callers don't need a separate read.
func UpsertLaunchLiveState(database *sql.DB, state LaunchLiveState) (*int64, error) {
	var phaseChangedAt *int64
	err := RetryOnDatabaseLocked(context.Background(), "upsert launch live state", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()

		resolved, err := upsertLaunchLiveState(tx, state, time.Now().Unix())
		if err != nil {
			return err
		}
		if err := tx.Commit(); err != nil {
			return err
		}
		phaseChangedAt = resolved
		return nil
	})
	return phaseChangedAt, err
}

func upsertLaunchLiveState(database dbExecer, state LaunchLiveState, now int64) (*int64, error) {

	// Detect phase change to auto-set PhaseChangedAt.
	var oldPhase, oldBootstrap sql.NullString
	var oldPhaseChangedAt sql.NullInt64
	var oldProgressPct, oldProgressID, oldProgressPhase, oldProgressChangedAt sql.NullInt64
	if state.PhaseChangedAt == nil {
		err := database.QueryRow(`SELECT instance_phase, bootstrap_stage, job_progress_pct,
			job_progress_id, job_progress_phase, job_progress_changed_at, phase_changed_at
			FROM launch_live_state WHERE launch_id = ?`, state.LaunchID).Scan(
			&oldPhase, &oldBootstrap, &oldProgressPct, &oldProgressID,
			&oldProgressPhase, &oldProgressChangedAt, &oldPhaseChangedAt,
		)
		if err != nil && err != sql.ErrNoRows {
			return nil, err
		}
		if state.InstancePhase != oldPhase.String {
			state.PhaseChangedAt = &now
		} else if oldPhaseChangedAt.Valid {
			state.PhaseChangedAt = &oldPhaseChangedAt.Int64
		} else if strings.TrimSpace(state.InstancePhase) != "" {
			// A legacy row may have recorded the phase without its transition
			// time. The current observation is a conservative lower bound: it
			// never overstates phase age, while allowing bounded watchdog action
			// after a full threshold has elapsed from confirmed observation.
			state.PhaseChangedAt = &now
		}
	} else {
		err := database.QueryRow(`SELECT bootstrap_stage, job_progress_pct,
			job_progress_id, job_progress_phase, job_progress_changed_at
			FROM launch_live_state WHERE launch_id = ?`, state.LaunchID).Scan(
			&oldBootstrap, &oldProgressPct, &oldProgressID,
			&oldProgressPhase, &oldProgressChangedAt,
		)
		if err != nil && err != sql.ErrNoRows {
			return nil, err
		}
	}

	if state.JobProgressChangedAt == nil && state.JobProgressID > 0 && state.JobProgressPct < 0 &&
		oldProgressID.Valid && oldProgressID.Int64 == state.JobProgressID && oldProgressPct.Valid {
		// An unavailable R2 read is unknown, not evidence that prior progress
		// disappeared. Preserve the last tuple and its timestamp in the cache;
		// the current SyncedState still carries -1 and suppresses destructive
		// stall decisions until observation resumes.
		state.JobProgressPct = int(oldProgressPct.Int64)
		state.JobProgressPhase = int(oldProgressPhase.Int64)
		if oldProgressChangedAt.Valid {
			state.JobProgressChangedAt = &oldProgressChangedAt.Int64
		}
	} else if state.JobProgressChangedAt == nil && state.JobProgressID > 0 && state.JobProgressPct >= 0 {
		unchanged := oldProgressPct.Valid && oldProgressID.Valid &&
			oldProgressID.Int64 == state.JobProgressID &&
			int(oldProgressPct.Int64) == state.JobProgressPct &&
			int(oldProgressPhase.Int64) == state.JobProgressPhase
		if unchanged && oldProgressChangedAt.Valid {
			state.JobProgressChangedAt = &oldProgressChangedAt.Int64
		} else {
			state.JobProgressChangedAt = &now
		}
	}

	_, err := database.Exec(`INSERT INTO launch_live_state
		(launch_id, instance_phase, bootstrap_stage, heartbeat_json, heartbeat_ts,
		 job_progress_pct, job_progress_id, job_progress_phase, agent_version, phase_changed_at,
		 job_progress_changed_at, updated_at, agent_protocol)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(launch_id) DO UPDATE SET
		 instance_phase=excluded.instance_phase, bootstrap_stage=excluded.bootstrap_stage,
		 heartbeat_json=excluded.heartbeat_json, heartbeat_ts=excluded.heartbeat_ts,
		 job_progress_pct=excluded.job_progress_pct, job_progress_id=excluded.job_progress_id,
		 job_progress_phase=excluded.job_progress_phase,
		 agent_version=excluded.agent_version,
		 phase_changed_at=excluded.phase_changed_at,
		 job_progress_changed_at=excluded.job_progress_changed_at,
		 updated_at=excluded.updated_at,
		 agent_protocol=excluded.agent_protocol`,
		state.LaunchID, state.InstancePhase, state.BootstrapStage,
		state.HeartbeatJSON, state.HeartbeatTS,
		nullableProgressPct(state.JobProgressPct), state.JobProgressID,
		state.JobProgressPhase,
		state.AgentVersion, state.PhaseChangedAt, state.JobProgressChangedAt, now,
		state.AgentProtocol,
	)
	if err != nil {
		return state.PhaseChangedAt, err
	}
	if shouldRecordBootstrapTransition(oldBootstrap, state.BootstrapStage) {
		if err := recordBootstrapTransition(database, state.LaunchID, state.BootstrapStage, now); err != nil {
			return state.PhaseChangedAt, err
		}
	}
	return state.PhaseChangedAt, nil
}

func shouldRecordBootstrapTransition(oldStage sql.NullString, newStage string) bool {
	newStage = strings.TrimSpace(newStage)
	if newStage == "" {
		return false
	}
	return !oldStage.Valid || strings.TrimSpace(oldStage.String) != newStage
}

func recordBootstrapTransition(database dbExecer, launchID int64, stage string, enteredAt int64) error {
	_, err := database.Exec(`
		INSERT OR IGNORE INTO bootstrap_transitions (launch_id, stage, entered_at)
		VALUES (?, ?, ?)`,
		launchID,
		strings.TrimSpace(stage),
		enteredAt,
	)
	return err
}

// SetLaunchLiveInstancePhase records an orchestrator-observed launch phase
// without overwriting R2-sourced bootstrap, heartbeat, or job progress fields.
func SetLaunchLiveInstancePhase(database *sql.DB, launchID int64, phase string) (*int64, error) {
	now := time.Now().Unix()
	phase = strings.TrimSpace(phase)

	var oldPhase sql.NullString
	_ = database.QueryRow(`SELECT instance_phase FROM launch_live_state WHERE launch_id = ?`, launchID).Scan(&oldPhase)
	phaseChangedAt := (*int64)(nil)
	if phase != oldPhase.String {
		phaseChangedAt = &now
	}

	_, err := database.Exec(`
		INSERT INTO launch_live_state
			(launch_id, instance_phase, updated_at, phase_changed_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(launch_id) DO UPDATE SET
			instance_phase=excluded.instance_phase,
			phase_changed_at=COALESCE(excluded.phase_changed_at, launch_live_state.phase_changed_at),
			updated_at=excluded.updated_at`,
		launchID, phase, now, phaseChangedAt,
	)
	if err != nil {
		return phaseChangedAt, err
	}
	return phaseChangedAt, nil
}

// nullableProgressPct returns nil if pct is -1 (unavailable), otherwise the value.
func nullableProgressPct(pct int) any {
	if pct < 0 {
		return nil
	}
	return pct
}

// GetLaunchLiveState returns the cached ephemeral state for an instance, or nil.
func GetLaunchLiveState(database *sql.DB, launchID int64) (*LaunchLiveState, error) {
	row := database.QueryRow(`SELECT launch_id, instance_phase, bootstrap_stage,
		heartbeat_json, heartbeat_ts, job_progress_pct, job_progress_id,
		job_progress_phase, agent_version, phase_changed_at, job_progress_changed_at,
		updated_at, agent_protocol
		FROM launch_live_state WHERE launch_id = ?`, launchID)

	var s LaunchLiveState
	var phase, bootstrap, hbJSON, agentVer sql.NullString
	var hbTS, progressID sql.NullInt64
	var progressPct sql.NullInt64
	var progressPhase sql.NullInt64
	var phaseChangedAt sql.NullInt64
	var progressChangedAt sql.NullInt64

	err := row.Scan(&s.LaunchID, &phase, &bootstrap, &hbJSON, &hbTS,
		&progressPct, &progressID, &progressPhase, &agentVer, &phaseChangedAt,
		&progressChangedAt, &s.UpdatedAt,
		&s.AgentProtocol)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}

	s.InstancePhase = phase.String
	s.BootstrapStage = bootstrap.String
	s.HeartbeatJSON = hbJSON.String
	s.HeartbeatTS = hbTS.Int64
	if progressPct.Valid {
		s.JobProgressPct = int(progressPct.Int64)
	} else {
		s.JobProgressPct = -1
	}
	s.JobProgressID = progressID.Int64
	s.JobProgressPhase = int(progressPhase.Int64)
	s.AgentVersion = agentVer.String
	if phaseChangedAt.Valid {
		s.PhaseChangedAt = &phaseChangedAt.Int64
	}
	if progressChangedAt.Valid {
		s.JobProgressChangedAt = &progressChangedAt.Int64
	}
	return &s, nil
}

// GetLaunchLiveStates returns cached ephemeral state for the specified launch IDs.
func GetLaunchLiveStates(database *sql.DB, launchIDs []int64) (map[int64]*LaunchLiveState, error) {
	result := make(map[int64]*LaunchLiveState, len(launchIDs))
	if len(launchIDs) == 0 {
		return result, nil
	}

	placeholders := make([]string, 0, len(launchIDs))
	args := make([]any, 0, len(launchIDs))
	for _, launchID := range launchIDs {
		if launchID <= 0 {
			continue
		}
		placeholders = append(placeholders, "?")
		args = append(args, launchID)
	}
	if len(placeholders) == 0 {
		return result, nil
	}

	query := `SELECT launch_id, instance_phase, bootstrap_stage,
		heartbeat_json, heartbeat_ts, job_progress_pct, job_progress_id,
		job_progress_phase, agent_version, phase_changed_at, job_progress_changed_at,
		updated_at, agent_protocol
		FROM launch_live_state
		WHERE launch_id IN (` + strings.Join(placeholders, ",") + `)`
	rows, err := database.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var s LaunchLiveState
		var phase, bootstrap, hbJSON, agentVer sql.NullString
		var hbTS, progressID sql.NullInt64
		var progressPct sql.NullInt64
		var progressPhase sql.NullInt64
		var phaseChangedAt sql.NullInt64
		var progressChangedAt sql.NullInt64

		if err := rows.Scan(&s.LaunchID, &phase, &bootstrap, &hbJSON, &hbTS,
			&progressPct, &progressID, &progressPhase, &agentVer, &phaseChangedAt,
			&progressChangedAt, &s.UpdatedAt,
			&s.AgentProtocol); err != nil {
			return nil, err
		}

		s.InstancePhase = phase.String
		s.BootstrapStage = bootstrap.String
		s.HeartbeatJSON = hbJSON.String
		s.HeartbeatTS = hbTS.Int64
		if progressPct.Valid {
			s.JobProgressPct = int(progressPct.Int64)
		} else {
			s.JobProgressPct = -1
		}
		s.JobProgressID = progressID.Int64
		s.JobProgressPhase = int(progressPhase.Int64)
		s.AgentVersion = agentVer.String
		if phaseChangedAt.Valid {
			s.PhaseChangedAt = &phaseChangedAt.Int64
		}
		if progressChangedAt.Valid {
			s.JobProgressChangedAt = &progressChangedAt.Int64
		}
		copyState := s
		result[s.LaunchID] = &copyState
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// GetLaunchStatuses returns launch statuses keyed by launch ID for the supplied
// launch IDs. Missing IDs are omitted from the result map.
func GetLaunchStatuses(database *sql.DB, launchIDs []int64) (map[int64]string, error) {
	result := make(map[int64]string, len(launchIDs))
	if len(launchIDs) == 0 {
		return result, nil
	}

	seen := make(map[int64]struct{}, len(launchIDs))
	placeholders := make([]string, 0, len(launchIDs))
	args := make([]any, 0, len(launchIDs))
	for _, launchID := range launchIDs {
		if launchID <= 0 {
			continue
		}
		if _, ok := seen[launchID]; ok {
			continue
		}
		seen[launchID] = struct{}{}
		placeholders = append(placeholders, "?")
		args = append(args, launchID)
	}
	if len(placeholders) == 0 {
		return result, nil
	}

	rows, err := database.Query(
		`SELECT id, status FROM launches WHERE id IN (`+strings.Join(placeholders, ",")+`)`,
		args...,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	for rows.Next() {
		var launchID int64
		var status string
		if err := rows.Scan(&launchID, &status); err != nil {
			return nil, err
		}
		result[launchID] = strings.TrimSpace(status)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return result, nil
}

// MarkOpslogSynced records a successful opslog fetch for a launch.
func MarkOpslogSynced(database *sql.DB, launchID int64) error {
	_, err := database.Exec(
		`UPDATE launches SET oplog_synced_at = ?, oplog_not_found = 0, oplog_timeout = 0 WHERE id = ?`,
		time.Now().Unix(), launchID)
	return err
}

// MarkOpslogNotFound records that an opslog was not found for a terminal launch.
func MarkOpslogNotFound(database *sql.DB, launchID int64) error {
	_, err := database.Exec(
		`UPDATE launches SET oplog_synced_at = ?, oplog_not_found = 1 WHERE id = ?`,
		time.Now().Unix(), launchID)
	return err
}

// MarkOpslogTimeout records that an opslog fetch timed out for a launch.
func MarkOpslogTimeout(database *sql.DB, launchID int64) error {
	_, err := database.Exec(
		`UPDATE launches SET oplog_synced_at = ?, oplog_timeout = 1 WHERE id = ?`,
		time.Now().Unix(), launchID)
	return err
}

// ListLaunchIDsNeedingOpslogSync returns IDs of launches that need opslog sync.
// Includes running/grace launches and recently-terminal launches, excluding only
// those confirmed not-found at least 10 minutes after termination. Timeout means
// "couldn't look"; keep it retryable with a short backoff from the last attempt.
func ListLaunchIDsNeedingOpslogSync(database *sql.DB, since time.Duration) ([]int64, error) {
	cutoff := time.Now().Add(-since).Unix()
	const safetyBuffer = 600 // 10 minutes
	const timeoutBackoff = 600
	rows, err := database.Query(`
		SELECT id FROM launches
		WHERE provider_instance_id != ''
		AND (
			-- Running/paused/grace instances always need sync
			status IN (?, ?, ?)
			OR (
				-- Recently terminal instances, excluding confirmed not-found.
				status IN (?, ?, ?)
				AND ended_at >= ?
				AND NOT (
					oplog_not_found = 1
					AND oplog_synced_at >= IFNULL(ended_at, 0) + ?
				)
				AND NOT (
					oplog_timeout = 1
					AND IFNULL(ended_at, 0) + ? <= ?
					AND oplog_synced_at >= ?
				)
			)
		)
		ORDER BY id`,
		LaunchStatusRunning, LaunchStatusPaused, LaunchStatusGrace,
		LaunchStatusFailed, LaunchStatusCompleted, LaunchStatusCancelled,
		cutoff, safetyBuffer, safetyBuffer, time.Now().Unix(), time.Now().Unix()-timeoutBackoff)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// UpdateLaunchDriverVersion records the machine's observed NVIDIA driver
// version (dotted string) on the launch row, so reuse admission can re-check
// driver-major floors against it.
func UpdateLaunchDriverVersion(database *sql.DB, launchID int64, version string) error {
	_, err := database.Exec(`UPDATE launches SET driver_version = ? WHERE id = ?`,
		strings.TrimSpace(version), launchID)
	return err
}

// ErrJobPinnedToOtherMachine reports an attempt to bind a pinned job to a
// launch on a different physical machine.
var ErrJobPinnedToOtherMachine = errors.New("job is pinned to a different physical machine")

// assertMachineAffinitySatisfied refuses to bind a pinned job to a launch on
// the wrong machine.
//
// This is a backstop, not the primary mechanism: the ranking and reuse paths
// already filter offers and instances by the pin, so it should never fire. It
// earns its place because a silently-ignored pin is invisible — a pinned job is
// *expected* to sit unplaced, so placing it anyway looks like success, and it
// completes quickly on hardware nobody asked for. Every claim write that binds
// a job to a launch runs this assertion — setJobLaunchIDOnce for ordinary and
// transfer claims, CreateMoveTargetAttempt for move-target claims — so the
// invariant survives an upstream filter that is missing or gets added later.
// Attach writes that record an already-observed binding (for example
// AttachOpenAttemptToLaunch) are not claims and do not re-assert.
//
// Unknown fails closed: a launch whose machine cannot be identified is not
// confirmed to be the pinned one. That follows the repo rule that
// placement/eligibility decisions fail closed on unknown (see CLAUDE.md,
// "Absence of Evidence Is Not Evidence of Absence") — waiting costs a delay,
// guessing costs a measurement attributed to the wrong hardware, which is the
// whole reason to pin a job.
//
// This covers cloud launches; host destinations carry the same backstop via
// assertNoMachineAffinityForHost.
func assertMachineAffinitySatisfied(tx *sql.Tx, jobID, instanceID int64) error {
	pins, err := jobMachineAffinityRefs(tx, jobID)
	if err != nil {
		return err
	}
	if len(pins) == 0 {
		return nil
	}

	var provider, machineID sql.NullString
	if err := tx.QueryRow(`SELECT provider, machine_id FROM launches WHERE id = ?`, instanceID).Scan(&provider, &machineID); err != nil {
		return err
	}
	actual := ProviderMachineKey(provider.String, machineID.String)
	if MachineRefsMatch(pins, actual) {
		return nil
	}
	where := "reports no machine"
	if actual != "" {
		where = "is on " + actual
	}
	return fmt.Errorf("job %d pinned to %s but launch %d %s: %w",
		jobID, strings.Join(pins, ","), instanceID, where, ErrJobPinnedToOtherMachine)
}

// assertNoMachineAffinityForHost refuses to bind a pinned job to a non-launch
// destination: a pin names a provider physical machine, which no on-prem host
// is. It shares the backstop rationale of assertMachineAffinitySatisfied and
// is the single implementation behind AssignJobHost and host-destination
// move-target claims.
func assertNoMachineAffinityForHost(q rowQuerier, jobID int64, host string) error {
	pins, err := jobMachineAffinityRefs(q, jobID)
	if err != nil {
		return err
	}
	if len(pins) > 0 {
		return fmt.Errorf("job %d pinned to %s but host %q has no provider machine identity: %w",
			jobID, strings.Join(pins, ","), host, ErrJobPinnedToOtherMachine)
	}
	return nil
}

type rowQuerier interface {
	QueryRow(query string, args ...any) *sql.Row
}

// jobMachineAffinityRefs loads a job's machine pins from cli_overrides.
// A missing row or absent overrides means no pins.
func jobMachineAffinityRefs(q rowQuerier, jobID int64) ([]string, error) {
	var overridesJSON sql.NullString
	if err := q.QueryRow(`SELECT cli_overrides FROM jobs WHERE id = ?`, jobID).Scan(&overridesJSON); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	if overrides := decodeCLIResourceOverrides(overridesJSON); overrides != nil {
		return overrides.MachineAffinity, nil
	}
	return nil, nil
}
