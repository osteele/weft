package db

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"regexp"
	"sort"
	"strings"
)

// CUDAHardwareFaultPattern matches diagnostic evidence, not bare topic words.
// In particular, Xid requires an NVIDIA report shape so ordinary words such as
// "oxidized" cannot terminate a GPU job.
const CUDAHardwareFaultPattern = `(?is)(?:peer GPU memory|uncorrectable ECC|\bNVLink\b[^\n]*(?:error|fault|failed|failure)|(?:error|fault|failed|failure)[^\n]*\bNVLink\b|\bNVRM:\s*Xid\b|\bXid\b(?:\s*\([^)\n]*\))?\s*[:=]?\s*\d+\b)`

var cudaHardwareFaultRE = regexp.MustCompile(CUDAHardwareFaultPattern)

// FailureModePrediction is a posterior failure probability for one placement
// scope. Probability is a Beta-Binomial posterior mean.
type FailureModePrediction struct {
	Mode        string
	Probability float64
	Failures    int
	Total       int
	Scope       string
}

const (
	failureModePriorAlpha = 1.0
	failureModePriorBeta  = 19.0

	// AutoRequeueMaxInfraFailureAttempts caps automatic retries for terminal
	// infrastructure-classified job failures. Runtime CUDA faults may reflect
	// user kernels that repeatedly trip bad hardware paths, so repeated
	// failures stay failed for diagnosis instead of looping.
	AutoRequeueMaxInfraFailureAttempts = 3

	// Runner-detected forensic reasons live here so lower-level consumers can
	// match them without importing runner and creating a package cycle.
	FailureReasonDiskFull                    = "disk_full"
	FailureReasonOOM                         = "oom"
	FailureReasonGPUOOM                      = "gpu_oom"
	FailureReasonSegfault                    = "segfault"
	FailureReasonAborted                     = "aborted"
	FailureReasonKilledSIGKILL               = "killed_sigkill"
	FailureReasonKilledSIGTERM               = "killed_sigterm"
	FailureReasonGPUIdle                     = "killed_gpu_idle"
	FailureReasonStdoutSilence               = "killed_stdout_silence"
	FailureReasonSetupTimeout                = "setup_timeout"
	FailureReasonRunTimeout                  = "run_timeout"
	FailureReasonWallTimeout                 = "wall_timeout"
	FailureReasonRentalLifetimeTimeout       = "rental_lifetime_timeout"
	FailureReasonJobSpendCap                 = "job_spend_cap_reached"
	FailureReasonJobSpendUnknown             = "job_spend_meter_unknown"
	FailureReasonRentalSpendCap              = "rental_spend_cap_reached"
	FailureReasonRentalBudgetStartUnobserved = "rental_budget_start_unobserved"
	FailureReasonCUDADriverTooOld            = "cuda_driver_too_old"
	FailureReasonError                       = "error"
	FailureReasonPrewarmFailed               = "prewarm_failed"
	FailureReasonArtifactStageFailed         = "artifact_stage_failed"
	FailureReasonR2ResultsNotSynced          = "infra_r2_results_not_synced"
	FailureReasonSourceRestoreFailed         = "source_restore_failed"

	FailureReasonGPUCountPreflightFailed     = "gpu_count_preflight_failed"
	FailureReasonGPUPreflightFailed          = "gpu_preflight_failed"
	FailureReasonPinnedSourceUnavailable     = "pinned_source_unavailable"
	FailureReasonPinnedSourceFetchFailed     = "pinned_source_fetch_failed"
	FailureReasonR2IsolatedSourceUnavailable = "r2_isolated_source_unavailable"
	FailureReasonR2IsolatedSourceFetchFailed = "r2_isolated_source_fetch_failed"
	FailureReasonSourceProvenanceMismatch    = "source_provenance_mismatch"
	FailureReasonCloudAfterFailed            = "cloud_after_failed"
	FailureReasonDependencyFailed            = "dependency_failed"
	FailureReasonWorkerHarnessFailed         = "worker_harness_failed"
	FailureReasonWorkerResultFailed          = "worker_result_failed"

	// FailureReasonInfraPrewarmDownloadFailed marks a weft-owned input staging
	// failure that happened before the user command started. Launch
	// normalization treats this as retryable when the launch itself ends with
	// an infrastructure-side termination reason.
	FailureReasonInfraPrewarmDownloadFailed = "infra_prewarm_download_failed"
	FailureReasonStagingTimeout             = "staging_timeout"

	// FailureReasonInputUnavailable marks a weft-owned input staging failure
	// that is the job's fault, not the rental's: the declared HF model or
	// dataset cannot be had from anywhere (gated, private, renamed, or
	// misspelled), so retrying on a fresh rental fails identically. The HF
	// client signals this with authorization, gated-repo, or not-found
	// errors in the prewarm log (see hfInputUnavailablePhrases). Recorded
	// as job-attributed: the job's retry budget pays, the breaker and the
	// survival model do not. See docs/design/failure-classification.md.
	FailureReasonInputUnavailable = "input_unavailable"

	// FailureReasonInfraCloudArtifactStageFailed marks a weft-owned artifact
	// staging failure that happened before the user command started.
	FailureReasonInfraCloudArtifactStageFailed = "infra_cloud_artifact_stage_failed"

	// FailureReasonInfraCUDAHardwareFault marks CUDA failures that indicate a
	// bad rental GPU/interconnect rather than user code.
	FailureReasonInfraCUDAHardwareFault = "infra_cuda_hardware_fault"

	// FailureReasonInfraTorchPreflightFailed marks a weft-owned torch CUDA
	// preflight failure before the user command started.
	FailureReasonInfraTorchPreflightFailed = "infra_torch_preflight_failed"
	// Positive evidence that admission/placement selected an incompatible host.
	FailureReasonTorchPreflightPlacementDefect = "torch_preflight_placement_defect"

	// Positive pre-command GPU occupancy, not an inference from user OOM.
	FailureReasonInfraGPUOccupied = "infra_gpu_occupied"
	// Admission could not confirm host idleness; this does not condemn hardware.
	FailureReasonBenchmarkNotIdle = "benchmark_not_idle"

	// FailureReasonTorchPreflightEnvironmentFailed marks ordinary failure to
	// start the Python environment. Resolution/interpreter errors remain job-owned.
	FailureReasonTorchPreflightEnvironmentFailed = "torch_preflight_environment_failed"
	// FailureReasonInfraTorchEnvironmentTimeout marks a positively observed
	// runner-owned deadline while preparing the environment. It is not evidence
	// that the GPU or physical machine is defective.
	FailureReasonInfraTorchEnvironmentTimeout = "infra_torch_environment_timeout"

	// FailureReasonTorchPreflightImportFailed marks failure after Python starts
	// but before torch imports. This is a user-environment failure, not evidence
	// that the rental's CUDA hardware is broken.
	FailureReasonTorchPreflightImportFailed = "torch_preflight_import_failed"

	// ExitCodeSetupTimeout is the setup-phase watchdog's exit code, matching
	// timeout(1)'s convention. runner.ExitCodeSetupTimeout aliases this value.
	ExitCodeSetupTimeout = 124
)

var dynamicFailureReasonPattern = regexp.MustCompile(`^(?:exit_-?\d+|signal_[a-z0-9 ]+)$`)

// hfInputUnavailablePhrases match log-tail evidence that the HF client
// rejected the download because the declared repo cannot be had at all:
// authorization failures (a gated or private repo), not-found errors (a
// renamed or misspelled repo), or bad credentials. These fail identically
// on any rental, so the failure is the job's, not the rental's. Matched
// case-insensitively as substrings; every phrase must be an HF-client error
// signature, not a bare transport symptom (connection resets, 5xx and
// timeouts stay infrastructure-side).
var hfInputUnavailablePhrases = []string{
	"401 client error",
	"403 client error",
	"404 client error",
	"repository not found",
	"repositorynotfounderror",
	"gatedrepoerror",
	"cannot access gated repo",
	"invalid username or password",
}

// hfInputUnavailableText reports whether a prewarm log tail carries
// HF-client evidence that the declared input is unavailable everywhere
// (gated, private, renamed, or misspelled).
func hfInputUnavailableText(text string) bool {
	text = strings.ToLower(text)
	for _, phrase := range hfInputUnavailablePhrases {
		if strings.Contains(text, phrase) {
			return true
		}
	}
	return false
}

// IsKnownFailureReason reports whether reason satisfies the closed vocabulary
// in specs/job-lifecycle.allium. Empty means that no failure was classified.
func IsKnownFailureReason(reason string) bool {
	if reason == "" {
		return true
	}
	switch reason {
	case FailureReasonDiskFull,
		FailureReasonOOM,
		FailureReasonGPUOOM,
		FailureReasonSegfault,
		FailureReasonAborted,
		FailureReasonKilledSIGKILL,
		FailureReasonKilledSIGTERM,
		FailureReasonGPUIdle,
		FailureReasonStdoutSilence,
		FailureReasonSetupTimeout,
		FailureReasonRunTimeout,
		FailureReasonWallTimeout,
		FailureReasonRentalLifetimeTimeout,
		FailureReasonJobSpendCap, FailureReasonJobSpendUnknown,
		FailureReasonRentalSpendCap, FailureReasonRentalBudgetStartUnobserved,
		FailureReasonCUDADriverTooOld,
		FailureReasonError,
		FailureReasonPrewarmFailed,
		FailureReasonArtifactStageFailed,
		FailureReasonR2ResultsNotSynced,
		FailureReasonSourceRestoreFailed,
		FailureReasonGPUCountPreflightFailed,
		FailureReasonGPUPreflightFailed,
		FailureReasonPinnedSourceUnavailable,
		FailureReasonPinnedSourceFetchFailed,
		FailureReasonR2IsolatedSourceUnavailable,
		FailureReasonR2IsolatedSourceFetchFailed,
		FailureReasonSourceProvenanceMismatch,
		FailureReasonCloudAfterFailed,
		FailureReasonDependencyFailed,
		FailureReasonWorkerHarnessFailed,
		FailureReasonWorkerResultFailed,
		FailureReasonInfraPrewarmDownloadFailed,
		FailureReasonInputUnavailable,
		FailureReasonInfraCloudArtifactStageFailed,
		FailureReasonInfraCUDAHardwareFault,
		FailureReasonInfraTorchPreflightFailed,
		FailureReasonTorchPreflightPlacementDefect,
		FailureReasonInfraGPUOccupied,
		FailureReasonBenchmarkNotIdle,
		FailureReasonTorchPreflightEnvironmentFailed,
		FailureReasonInfraTorchEnvironmentTimeout,
		FailureReasonTorchPreflightImportFailed,
		FailureReasonStagingTimeout:
		return true
	}
	return dynamicFailureReasonPattern.MatchString(reason)
}

// SanitizeFailureReason confines the wire and storage value to the vocabulary
// specified in specs/job-lifecycle.allium.
func SanitizeFailureReason(reason string) string {
	if IsKnownFailureReason(reason) {
		return reason
	}
	return FailureReasonError
}

var infraFailureReasons = []string{
	FailureReasonGPUCountPreflightFailed,
	FailureReasonInfraPrewarmDownloadFailed,
	FailureReasonGPUCountPreflightFailed,
	FailureReasonInfraCloudArtifactStageFailed,
	FailureReasonInfraCUDAHardwareFault,
	FailureReasonInfraTorchPreflightFailed,
	FailureReasonInfraTorchEnvironmentTimeout,
	FailureReasonInfraGPUOccupied,
}

// FailurePhase identifies where in an attempt's lifecycle a failure was
// observed, for infrastructure-vs-user-code classification.
type FailurePhase string

const (
	// PhasePrewarmDownload is weft-owned input staging — the agent's HF
	// prewarm download script — which runs before the user command.
	PhasePrewarmDownload FailurePhase = "prewarm_download"
	// PhaseCloudArtifactStaging is weft-owned R2 artifact staging before the
	// user command starts.
	PhaseCloudArtifactStaging FailurePhase = "cloud_artifact_staging"
	// PhaseGPUCountPreflight is the agent's pre-spend probe that the
	// instance physically exposes the GPUs the job sequence requests.
	PhaseGPUCountPreflight FailurePhase = "gpu_count_preflight"
	// PhaseTorchPreflightEnvironment selects and starts the Python environment.
	PhaseTorchPreflightEnvironment FailurePhase = "torch_preflight_environment"
	// PhaseTorchPreflightImport imports torch inside the selected environment.
	PhaseTorchPreflightImport FailurePhase = "torch_preflight_import"
	// PhaseTorchPreflightEnvironmentTimeout is selected only when the runner's
	// environment setup context positively expired (not from exit code alone).
	PhaseTorchPreflightEnvironmentTimeout FailurePhase = "torch_preflight_environment_timeout"
	// PhaseTorchPreflightCUDA exercises torch's CUDA runtime and assigned GPU.
	PhaseTorchPreflightCUDA FailurePhase = "torch_preflight_cuda"
	// PhaseSetup is a detected setup command (uv sync, etc.) run by the
	// agent's prewarm before the user command.
	PhaseSetup FailurePhase = "setup"
	// PhaseRuntime is the user command itself.
	PhaseRuntime FailurePhase = "runtime"
)

// ClassifyInfraFailure is the single decision point for whether a failure is
// infrastructure-side (retrying on a fresh instance is likely to succeed)
// rather than attributable to user code. It returns the failure_reason to
// record — empty means the caller keeps its own reason — and whether the
// failure classifies as infrastructure. Agent setup-phase decisions
// (cmd/agent/jobloop.go, cmd/agent/gpu_count_probe.go) and the runner's
// runtime classification (internal/runner/job.go) all funnel through here.
// See specs/job-lifecycle.allium § failure classification.
func ClassifyInfraFailure(phase FailurePhase, exitCode int, logTail string) (reason string, infra bool) {
	switch phase {
	case PhasePrewarmDownload:
		// Weft-owned HF input staging, which runs before the user command —
		// but the deciding question is whether the same failure recurs on
		// any rental (docs/design/failure-classification.md). An
		// authorization, gated-repo, or not-found error from the HF client
		// means the job's declared input cannot be had anywhere: that is
		// the job's fault (stop; the job's retry budget pays, never the
		// breaker or the survival model). A transport, 5xx, or timeout
		// error stays infrastructure-side: the download already survived
		// bounded retries with xet fallback before reaching this
		// classification.
		if hfInputUnavailableText(logTail) {
			return FailureReasonInputUnavailable, false
		}
		return FailureReasonInfraPrewarmDownloadFailed, true
	case PhaseCloudArtifactStaging:
		// Artifact staging is weft-owned and happens before the user
		// command starts, so a fetch/stage failure is infrastructure-side.
		return FailureReasonInfraCloudArtifactStageFailed, true
	case PhaseGPUCountPreflight:
		// The provider allocated fewer GPUs than the offer advertised —
		// nothing the user's code did. Persist the same typed reason used by
		// the runner's admission guard so retrySQL and controller decisions
		// share this infrastructure classification.
		return FailureReasonGPUCountPreflightFailed, true
	case PhaseTorchPreflightEnvironmentTimeout:
		return FailureReasonInfraTorchEnvironmentTimeout, true
	case PhaseTorchPreflightEnvironment:
		return FailureReasonTorchPreflightEnvironmentFailed, false
	case PhaseTorchPreflightImport:
		return FailureReasonTorchPreflightImportFailed, false
	case PhaseTorchPreflightCUDA:
		// Only failures after torch imported are evidence from the CUDA probe.
		return FailureReasonInfraTorchPreflightFailed, true
	case PhaseSetup:
		// Setup timeouts (exit 124) almost always mean rental network
		// throughput, not user error. Other setup failures stay
		// user-attributed.
		return "", exitCode == ExitCodeSetupTimeout
	case PhaseRuntime:
		if CUDAHardwareFaultText(logTail) {
			return FailureReasonInfraCUDAHardwareFault, true
		}
		return "", false
	}
	return "", false
}

// IsInfraFailureReason reports whether a recorded failure_reason marks the
// attempt as an infrastructure-side failure.
func IsInfraFailureReason(reason string) bool {
	for _, infraReason := range infraFailureReasons {
		if reason == infraReason {
			return true
		}
	}
	return false
}

// IsRentalTargetIncompatibleFailureReason reports whether the recorded failure
// is positive evidence that retrying on the same rental target is unsafe. Keep
// this narrower than infrastructure failure: transient staging or network
// failures can succeed on a still-live instance, while these reasons describe
// the instance's driver, advertised GPU inventory, or CUDA device itself.
func IsRentalTargetIncompatibleFailureReason(reason string) bool {
	switch reason {
	case FailureReasonCUDADriverTooOld,
		FailureReasonGPUCountPreflightFailed,
		FailureReasonInfraCUDAHardwareFault,
		FailureReasonInfraTorchPreflightFailed,
		FailureReasonTorchPreflightPlacementDefect,
		FailureReasonInfraGPUOccupied:
		return true
	default:
		return false
	}
}

// InfraFailureReasons returns the failure_reason values that mark an attempt
// as infrastructure-side. Callers that need SQL predicates should build them
// from this list so query behavior stays aligned with IsInfraFailureReason.
func InfraFailureReasons() []string {
	return append([]string(nil), infraFailureReasons...)
}

// PredictFailureModes estimates likely failure modes for a command on a host.
// It uses the most specific historical slice with enough observations, then
// shrinks each mode through a Beta prior so small cells do not dominate.
func PredictFailureModes(ctx context.Context, database *sql.DB, command, host, gpuClass string) ([]FailureModePrediction, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if database == nil {
		return nil, nil
	}
	scopes := []failureModeScope{
		{name: "command+host", command: command, host: host, minTotal: 3},
		{name: "command", command: command, minTotal: 3},
		{name: "host", host: host, minTotal: 5},
		{name: "gpu_class", gpuClass: gpuClass, minTotal: 5},
		{name: "global", minTotal: 10},
	}
	for _, scope := range scopes {
		if strings.TrimSpace(scope.command) == "" && scope.name != "host" && scope.name != "gpu_class" && scope.name != "global" {
			continue
		}
		if strings.TrimSpace(scope.host) == "" && scope.name == "host" {
			continue
		}
		if strings.TrimSpace(scope.gpuClass) == "" && scope.name == "gpu_class" {
			continue
		}
		preds, total, err := queryFailureModeScope(ctx, database, scope)
		if err != nil {
			return nil, err
		}
		if total >= scope.minTotal {
			return preds, nil
		}
	}
	return nil, nil
}

type failureModeScope struct {
	name     string
	command  string
	host     string
	gpuClass string
	minTotal int
}

func queryFailureModeScope(ctx context.Context, database *sql.DB, scope failureModeScope) ([]FailureModePrediction, int, error) {
	const observations = `
		SELECT COALESCE(ja.failure_reason, ''),
		       COALESCE(ja.error_diagnosis, ''),
		       COALESCE(ja.error_message, ''),
		       COALESCE(ja.exit_code, 0)
	`
	// Command-scoped reads walk the covering jobs index before looking up
	// attempts. CROSS JOIN keeps unrelated attempt histories out of that walk.
	const commandHistory = `FROM jobs j CROSS JOIN job_attempts ja ON ja.job_id = j.id`
	// Attempt ownership is enforced by job_attempts.job_id's foreign key.
	// Host/global slices need no job fields or per-attempt job-row reads.
	const attemptHistory = `FROM job_attempts ja`
	const gpuHistory = attemptHistory + ` JOIN jobs j ON j.id = ja.job_id`
	const deliveredGPU = ` LEFT JOIN launches l ON l.id = ja.launch_id`
	const closed = ` WHERE ja.end_time IS NOT NULL`
	const commandFilter = ` AND j.command = ?`
	const hostFilter = ` AND ja.host = ?`
	const gpuFilter = ` AND lower(COALESCE(l.gpu_class, j.gpu_class, '')) = lower(?)`

	hasCommand, hasHost, hasGPU := scope.command != "", scope.host != "", scope.gpuClass != ""
	var args [3]any
	n := 0
	if hasCommand {
		args[n] = scope.command
		n++
	}
	if hasHost {
		args[n] = scope.host
		n++
	}
	if hasGPU {
		args[n] = scope.gpuClass
		n++
	}
	var query string
	switch {
	case hasCommand && hasHost && hasGPU:
		query = observations + commandHistory + deliveredGPU + closed + commandFilter + hostFilter + gpuFilter
	case hasCommand && hasHost:
		query = observations + commandHistory + closed + commandFilter + hostFilter
	case hasCommand && hasGPU:
		query = observations + commandHistory + deliveredGPU + closed + commandFilter + gpuFilter
	case hasCommand:
		query = observations + commandHistory + closed + commandFilter
	case hasHost && hasGPU:
		query = observations + gpuHistory + deliveredGPU + closed + hostFilter + gpuFilter
	case hasHost:
		query = observations + attemptHistory + closed + hostFilter
	case hasGPU:
		query = observations + gpuHistory + deliveredGPU + closed + gpuFilter
	default:
		query = observations + attemptHistory + closed
	}
	rows, err := database.QueryContext(ctx, query, args[:n]...)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()

	total := 0
	failures := make(map[string]int)
	for rows.Next() {
		var failureReason, diagnosis, message string
		var exitCode int
		if err := rows.Scan(&failureReason, &diagnosis, &message, &exitCode); err != nil {
			return nil, 0, err
		}
		total++
		mode := ClassifyFailureMode(failureReason, diagnosis, message, exitCode)
		if mode != "" {
			failures[mode]++
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}

	preds := make([]FailureModePrediction, 0, len(failures))
	for mode, count := range failures {
		p := (failureModePriorAlpha + float64(count)) / (failureModePriorAlpha + failureModePriorBeta + float64(total))
		preds = append(preds, FailureModePrediction{
			Mode:        mode,
			Probability: p,
			Failures:    count,
			Total:       total,
			Scope:       scope.name,
		})
	}
	sort.Slice(preds, func(i, j int) bool {
		if preds[i].Probability != preds[j].Probability {
			return preds[i].Probability > preds[j].Probability
		}
		return preds[i].Mode < preds[j].Mode
	})
	return preds, total, nil
}

// ClassifyFailureMode normalizes stored diagnostics into placement-relevant
// failure modes. It is intentionally conservative: success-like attempts return
// an empty mode and do not contribute failures.
func ClassifyFailureMode(failureReason, diagnosis, message string, exitCode int) string {
	pattern := diagnosisPattern(diagnosis)
	if pattern != "" {
		return normalizeFailureMode(pattern)
	}
	text := strings.ToLower(strings.Join([]string{failureReason, diagnosis, message}, "\n"))
	switch {
	case strings.Contains(text, FailureReasonInfraCUDAHardwareFault) || CUDAHardwareFaultText(text):
		return "cuda_hardware_fault"
	case strings.Contains(text, "cuda") && (strings.Contains(text, "out of memory") || strings.Contains(text, "oom")):
		return "gpu_oom"
	case strings.Contains(text, "out of memory") || strings.Contains(text, "oom killer") || failureReason == "oom":
		return "oom"
	case strings.Contains(text, "cuda error") || strings.Contains(text, "illegal memory access") || strings.Contains(text, "cublas") || strings.Contains(text, "cudnn"):
		return "cuda_fault"
	case strings.Contains(text, "module not found") || strings.Contains(text, "no module named") || strings.Contains(text, "modulenotfounderror"):
		return "module_not_found"
	case strings.Contains(text, "ssh") && (strings.Contains(text, "disconnect") || strings.Contains(text, "connection") || strings.Contains(text, "timeout")):
		return "ssh_disconnect"
	case strings.Contains(text, "disk") && (strings.Contains(text, "full") || strings.Contains(text, "no space left")):
		return "disk_full"
	case exitCode == 137:
		return "oom"
	case strings.TrimSpace(failureReason) != "":
		return normalizeFailureMode(failureReason)
	default:
		return ""
	}
}

// CUDAHardwareFaultText reports whether failure text carries diagnostic
// evidence of a bad rental GPU or interconnect. Bare hardware vocabulary is
// insufficient because logs can contain arbitrary user-program output.
// Shared by ClassifyInfraFailure (runtime phase) and ClassifyFailureMode.
func CUDAHardwareFaultText(text string) bool {
	return cudaHardwareFaultRE.MatchString(text)
}

func diagnosisPattern(diagnosis string) string {
	if strings.TrimSpace(diagnosis) == "" {
		return ""
	}
	var obj struct {
		Pattern string `json:"pattern"`
	}
	if err := json.Unmarshal([]byte(diagnosis), &obj); err != nil {
		return ""
	}
	return obj.Pattern
}

func normalizeFailureMode(raw string) string {
	mode := strings.ToLower(strings.TrimSpace(raw))
	mode = strings.NewReplacer(" ", "_", "-", "_", ".", "_").Replace(mode)
	switch mode {
	case "", "completed", "success", "ok":
		return ""
	case "gpu_out_of_memory", "cuda_oom":
		return "gpu_oom"
	case "module_not_found_error", "no_module_named":
		return "module_not_found"
	case "ssh_timeout", "connection_lost", "connection_reset":
		return "ssh_disconnect"
	default:
		if len(mode) > 64 {
			return fmt.Sprintf("%.64s", mode)
		}
		return mode
	}
}
