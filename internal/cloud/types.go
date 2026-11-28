// Package cloud provides provider-neutral types and interfaces for cloud GPU providers.
package cloud

import (
	"fmt"
	"strings"
	"time"
)

// Provider identifies a cloud GPU provider.
type Provider string

const (
	// DefaultMinReliability is the minimum reliability score for cloud offers.
	DefaultMinReliability = 0.95

	ProviderVastai Provider = "vastai"
	ProviderRunpod Provider = "runpod"
)

// RunPod cloud-type selections.
const (
	RunpodCloudTypeCommunity = "community"
	RunpodCloudTypeSecure    = "secure"
	DefaultRunpodCloudType   = RunpodCloudTypeCommunity
)

// DisplayName returns the human-readable provider name for UI output
// (e.g. "Vast.ai", "RunPod"). Returns "" for unknown providers so callers
// can omit the segment entirely.
func (p Provider) DisplayName() string {
	switch p {
	case ProviderVastai:
		return "Vast.ai"
	case ProviderRunpod:
		return "RunPod"
	default:
		return ""
	}
}

// ShortCode returns a 2-letter tag for compact UI contexts — jobs-list HOST
// column, grouped "launching" row suffix — where naming the provider
// explicitly would blow the column budget. Returns "" for unknown providers
// (callers should fall back to the bare instance id).
func (p Provider) ShortCode() string {
	switch p {
	case ProviderVastai:
		return "va"
	case ProviderRunpod:
		return "rp"
	default:
		return ""
	}
}

// NormalizeRunpodCloudType parses user/config spellings for RunPod cloud
// classes. Empty means the compiled default.
func NormalizeRunpodCloudType(raw string) (string, error) {
	normalized := strings.ToLower(strings.TrimSpace(raw))
	switch normalized {
	case "":
		return DefaultRunpodCloudType, nil
	case RunpodCloudTypeCommunity, "community-cloud":
		return RunpodCloudTypeCommunity, nil
	case RunpodCloudTypeSecure, "secure-cloud":
		return RunpodCloudTypeSecure, nil
	default:
		return "", fmt.Errorf("unknown RunPod cloud type %q (expected community or secure)", raw)
	}
}

// InstanceType describes cloud rental interruption behavior.
const (
	InstanceTypeOnDemand      = "on-demand"
	InstanceTypeInterruptible = "interruptible"
)

// Offer represents a GPU rental offer from any cloud provider.
type Offer struct {
	ProviderID        string   // provider-specific offer ID
	Provider          Provider // which provider
	InstanceType      string   // interruption mode (on-demand, interruptible), when known
	GPUName           string   // e.g., "RTX_4090"
	NumGPUs           int
	GPUMemGB          float64  // per-GPU memory in GB
	CostPerHour       float64  // $/hr for the whole instance
	Reliability       float64  // 0-1
	DLPerf            float64  // deep learning perf score
	DataCenter        string   // e.g., "US-East"
	DatacenterDriver  bool     // provider reports a datacenter/forward-compat driver stack
	CUDAVersion       float64  // max supported CUDA version
	DriverVersion     string   // NVIDIA driver version, dotted string ("550.90.07"); "" = provider does not report it at search
	DiskSpaceGB       float64  // GB available
	CPUCores          int      // effective CPU cores granted
	CPUName           string   // CPU model name
	RAMGB             int      // total system RAM in GB
	DownloadBandwidth float64  // Mbps
	UploadBandwidth   float64  // Mbps
	NVLinkBandwidth   *float64 // GB/s, provider-measured (Vast bw_nvlink); nil = not reported
	Verified          bool
	MachineID         string // provider-specific physical machine identifier
	StockStatus       string // provider-reported stock label when only aggregate stock is exposed
}

// Key returns a provider-qualified identifier for the offer (e.g. "vastai:12345").
func (o Offer) Key() string {
	return string(o.Provider) + ":" + o.ProviderID
}

// ProviderStatus constants represent provider-reported instance states,
// normalized across providers (Vast.ai, RunPod).
const (
	ProviderStatusCreated      = "created"
	ProviderStatusCreating     = "creating" // RunPod initial state
	ProviderStatusLoading      = "loading"
	ProviderStatusRunning      = "running"
	ProviderStatusProvisioning = "provisioning" // RunPod v2: allocating hardware
	ProviderStatusStarting     = "starting"     // RunPod v2: starting container
	ProviderStatusTerminated   = "terminated"   // RunPod v2: permanently deleted
	ProviderStatusExited       = "exited"
	ProviderStatusStopped      = "stopped"
	// ProviderStatusOffline is Vast.ai's status for an interruptible
	// instance that has been preempted but whose data is still preserved
	// and may resume when capacity returns. Treated as pause-tolerant for
	// interruptible launches; terminal otherwise.
	ProviderStatusOffline   = "offline"
	ProviderStatusError     = "error"
	ProviderStatusDestroyed = "destroyed"
	ProviderStatusDead      = "dead"
)

// Instance represents a running cloud instance from any provider.
type Instance struct {
	ProviderID     string // provider-specific instance ID
	Provider       Provider
	Status         string // "running", "loading", "exited", etc.
	IntendedStatus string // provider's intended/target status (e.g., "running", "stopped")
	StatusMsg      string // free-form provider message accompanying Status (e.g., reason for offline/error)
	SSHHost        string
	SSHPort        int
	CostPerHour    float64
	DiskGB         float64
	DataCenter     string
	Label          string // provider-assigned label/name (e.g., "weft/i42")
	CPUCores       int    // effective CPU cores granted
	CPUName        string // CPU model name
	RAMGB          int    // total system RAM in GB
	MachineID      string // provider-specific physical machine identifier
}

// OfferConstraints describes what GPU capabilities a job needs.
//
// The `axis` tag names the ConstraintAxis (or axes) a field constrains, and is
// the source the axis vocabulary is derived from — see constraint_axes.go. A
// field that constrains nothing carries `axis:"-"`. Every exported field needs
// one or the other, so a new constraint cannot enter the struct without
// someone deciding who enforces it.
type OfferConstraints struct {
	GPUClass             string   `axis:"gpu_variant,gpu_sku"` // e.g., "RTX_4090", "A100"
	MinGPUMemGB          int      `axis:"gpu_memory"`          // effective per-GPU memory floor; headroom is already applied
	MaxGPUMemGB          int      `axis:"-"`                   // deprecated; ignored by placement
	MinDiskGB            int      `axis:"disk"`                // minimum disk space
	MinReliability       float64  `axis:"reliability"`         // minimum reliability score (0-1)
	MinDriverVersion     int      `axis:"driver"`              // minimum NVIDIA driver major version (0 = no floor)
	MinCUDAVersion       string   `axis:"cuda"`                // minimum provider CUDA runtime/driver compatibility (e.g. "12.8")
	NumGPUs              int      `axis:"num_gpus"`            // number of GPUs needed (default 1)
	Interconnect         string   `axis:"interconnect"`        // required intra-host interconnect; see placement.InterconnectValues
	Platform             string   `axis:"platform"`            // required delivered workload OS/architecture
	ExcludeGeos          []string `axis:"geo"`                 // two-letter country codes to exclude (e.g., ["CN"])
	MinCPUCoresEffective int      `axis:"cpu_cores"`           // minimum effective CPU cores (e.g., for compute-intensive jobs)
	MinHostRAMGB         int      `axis:"host_ram"`            // minimum host/system RAM in GB (0 = no floor)
	InstanceType         string   `axis:"instance_type"`       // desired rental type ("on-demand" or "interruptible")
	RunpodCloudType      string   `axis:"cloud_type"`          // RunPod cloud type ("community" or "secure")
}

// DefaultExcludeGeos lists countries excluded by default from cloud offers.
// Empty by default; set to e.g. []string{"CN"} to exclude specific regions.
var DefaultExcludeGeos []string

// CreateOpts configures instance creation.
type CreateOpts struct {
	Image            string            // Docker image
	DiskGB           int               // disk space to request
	GPUCount         int               // number of GPUs to request (provider-specific; defaults to 1)
	SSHEnabled       bool              // enable SSH access
	SSHIdentityFile  string            // private key file for non-interactive SSH
	SSHPublicKeyFile string            // public key file to register/attach with providers
	OnStartCmd       string            // command to run on instance start
	EnvVars          map[string]string // environment variables passed via provider's env mechanism
	CapAdd           []string          // provider-specific Linux capabilities (currently used for Vast.ai --cap-add)
	TemplateID       string            // provider template ID for startup-managed images
	Label            string            // instance label/name visible in provider dashboard (e.g., "weft/i42")
	InstanceType     string            // desired rental type ("on-demand" or "interruptible"), when provider supports it
	MaxBidPrice      float64           // max bid/price for interruptible rentals, when provider supports it
	MinCUDAVersion   string            // minimum provider CUDA runtime/driver compatibility (e.g. "12.8")
	RunpodCloudType  string            // RunPod cloud type ("community" or "secure")
	RegistryAuth     *RegistryAuth     // credentials for pulling private images
	RunpodRegistryID string            // resolved RunPod registry auth ID
}

// ImageRequirements describes Docker-image runtime constraints discovered from
// image metadata or declared explicitly by the user.
type ImageRequirements struct {
	MinDriverVersion int
	MinCUDAVersion   string
}

// RegistryAuth holds private Docker registry credentials.
type RegistryAuth struct {
	Host     string
	Username string
	Password string
	Name     string
}

// R2Config holds Cloudflare R2 credentials for instance-side uploads.
//
// AccessKeyID and SecretAccessKey are the launcher's own key. The Rental pair,
// when configured, is the key rental instances receive instead; the Inventory
// pair is the key inventory hosts receive. Scoped pairs keep a compromised
// rental or host from holding the launcher's credential.
type R2Config struct {
	AccountID                string
	AccessKeyID              string
	SecretAccessKey          string
	Bucket                   string
	RentalAccessKeyID        string
	RentalSecretAccessKey    string
	InventoryAccessKeyID     string
	InventorySecretAccessKey string
}

// InstanceCredentials returns the R2 key a rental instance receives: the
// rental key when one is configured, otherwise the launcher's key. A rental
// key with only one half configured is an error rather than a silent fallback
// to the launcher's key.
func (c R2Config) InstanceCredentials() (accessKeyID, secretAccessKey string, err error) {
	switch {
	case c.RentalAccessKeyID != "" && c.RentalSecretAccessKey != "":
		return c.RentalAccessKeyID, c.RentalSecretAccessKey, nil
	case c.RentalAccessKeyID != "" || c.RentalSecretAccessKey != "":
		return "", "", fmt.Errorf("R2 rental credentials are incomplete: set both access_key_id and secret_access_key under [r2.rental]")
	default:
		return c.AccessKeyID, c.SecretAccessKey, nil
	}
}

// InventoryCredentials returns the R2 key inventory hosts receive: the
// inventory key when one is configured, otherwise the launcher's key. An
// inventory key with only one half configured is an error rather than a
// silent fallback to the launcher's key.
func (c R2Config) InventoryCredentials() (accessKeyID, secretAccessKey string, err error) {
	switch {
	case c.InventoryAccessKeyID != "" && c.InventorySecretAccessKey != "":
		return c.InventoryAccessKeyID, c.InventorySecretAccessKey, nil
	case c.InventoryAccessKeyID != "" || c.InventorySecretAccessKey != "":
		return "", "", fmt.Errorf("R2 inventory credentials are incomplete: set both access_key_id and secret_access_key under [r2.inventory]")
	default:
		return c.AccessKeyID, c.SecretAccessKey, nil
	}
}

// ProgressFunc is called at each lifecycle phase to report status.
type ProgressFunc func(phase string)

// DefaultImage is the default Docker image for cloud instances.
const DefaultImage = "nvidia/cuda:12.4.1-runtime-ubuntu22.04"

// DefaultRunpodImage is the default Docker image for RunPod pods.
// It includes RunPod's init/SSH stack used by weft's SSH bootstrap path.
const DefaultRunpodImage = "runpod/base:1.0.2-ubuntu2204"

// The speculative deadline starts before prerequisite installation. Bootstrap
// and the agent take over the same absolute bound after startup admission.
const onStartDeadlineWatchdog = `
if [ -n "${WEFT_SPECULATIVE_DEADLINE_UNIX:-}" ]; then
  _weft_onstart_pid=$$
  rm -f ` + AgentReadyFile + `
  (
    while [ ! -f ` + AgentReadyFile + ` ]; do
      _weft_now=$(date +%s)
      if [ "$_weft_now" -ge "$WEFT_SPECULATIVE_DEADLINE_UNIX" ]; then
        _weft_self_destroy
        kill -TERM "$_weft_onstart_pid"
        exit 0
      fi
      _weft_remaining=$((WEFT_SPECULATIVE_DEADLINE_UNIX - _weft_now))
      [ "$_weft_remaining" -le 5 ] || _weft_remaining=5
      sleep "$_weft_remaining"
    done
  ) </dev/null >/tmp/weft-onstart-deadline.log 2>&1 &
fi
`

// Each step skips if already on PATH, else retries up to 3x with 10s
// backoff. Without retries a single DNS/apt hiccup forfeits the rental:
// the OnStart shell exits non-zero, Vast destroys the container, and
// weft only notices via the empty_status_timeout watchdog (~25min).
//
// Before installing anything, fire a best-effort probe to the presigned
// R2 URL in $WEFT_PROBE_URL. Its presence on R2 proves OnStart actually
// executed and had outbound network — when a launch dies with no other
// R2 markers, this discriminates "OnStart never ran" (provider/host
// issue) from "OnStart ran but rclone/apt failed" (retried below).
//
// rclone is the hard dependency (bootstrap stage markers depend on it).
// The package list must stay in sync with deploy/cloud-base.Dockerfile,
// which pre-bakes the same dependencies so the `command -v` checks
// short-circuit.
//
// Every prerequisite install is also wrapped in the weft-startup-trace/v1
// checkpoint helpers: start before the command, end after, with bounded
// stderr classification on failure. The trace is best-effort and can never
// change the script's control flow or exit statuses.
const DefaultOnStartCmd = startupTraceShellHelpers + `set +e
# Provider OnStart is not a login shell; uv installs into the user's local bin.
export PATH="$HOME/.local/bin:$PATH"
_weft_trace_init
_weft_stage() {
  [ -z "${WEFT_STAGE_URL:-}" ] && return 0
  body="$1 $(date -u +%FT%TZ)"
  (command -v curl >/dev/null && curl -fsS -m 10 -X PUT --data "$body" "${WEFT_STAGE_URL}" >/dev/null 2>&1) || \
    (command -v wget >/dev/null && wget -q --timeout=10 --tries=1 --method=PUT --body-data="$body" -O /dev/null "${WEFT_STAGE_URL}") || true
}
_weft_self_destroy() {
  # Destroy this instance using only the provider-injected instance-scoped
  # credentials (ADR 0029). Called from paths where no agent will ever run;
  # without it the rental bills until the laptop-side reconciler notices.
  if [ -n "${CONTAINER_API_KEY:-}" ] && [ -n "${CONTAINER_ID:-}" ]; then
    (command -v curl >/dev/null && curl -fsS -m 20 -X DELETE -H "Authorization: Bearer $CONTAINER_API_KEY" "https://console.vast.ai/api/v0/instances/$CONTAINER_ID/" >/dev/null 2>&1) || \
      (command -v wget >/dev/null && wget -q --timeout=20 --tries=1 --method=DELETE --header="Authorization: Bearer $CONTAINER_API_KEY" -O /dev/null "https://console.vast.ai/api/v0/instances/$CONTAINER_ID/") || true
  elif [ -n "${RUNPOD_POD_ID:-}" ] && [ -n "${RUNPOD_API_KEY:-}" ]; then
    # REST v2 "Terminate a pod": DELETE /v2/pods/{id} on api.runpod.io (v1 retires 2026-11-15)
    (command -v curl >/dev/null && curl -fsS -m 20 -X DELETE -H "Authorization: Bearer $RUNPOD_API_KEY" "https://api.runpod.io/v2/pods/$RUNPOD_POD_ID" >/dev/null 2>&1) || \
      (command -v wget >/dev/null && wget -q --timeout=20 --tries=1 --method=DELETE --header="Authorization: Bearer $RUNPOD_API_KEY" -O /dev/null "https://api.runpod.io/v2/pods/$RUNPOD_POD_ID") || true
  fi
}
` + onStartDeadlineWatchdog + `
if [ -n "${WEFT_PROBE_URL:-}" ]; then
  probe_body="onstart-started $(date -u +%FT%TZ)"
  (command -v curl >/dev/null && curl -fsS -m 10 -X PUT --data "$probe_body" "${WEFT_PROBE_URL}" >/dev/null 2>&1) || \
    (command -v wget >/dev/null && wget -q --timeout=10 --tries=1 --method=PUT --body-data="$probe_body" -O /dev/null "${WEFT_PROBE_URL}") || true
fi
_weft_stage onstart-started
_weft_apt_install() { apt-get update -qq && apt-get install -y -qq unzip gcc g++ python3-dev curl; }
_weft_uv_install() { curl -fsSL https://astral.sh/uv/install.sh | sh; }
_weft_rclone_install() { curl -fsSL https://rclone.org/install.sh | bash; }
if ! (command -v unzip >/dev/null && command -v gcc >/dev/null && command -v curl >/dev/null); then
  _weft_stage apt-installing
  for i in 1 2 3; do _weft_trace_run apt-install "$i" _weft_apt_install && break; sleep 10; done
  command -v curl >/dev/null && _weft_stage apt-ok || _weft_stage apt-failed
else
  _weft_stage apt-skipped
fi
if ! command -v uv >/dev/null; then
  _weft_stage uv-installing
  for i in 1 2 3; do _weft_trace_run uv-install "$i" _weft_uv_install && break; sleep 10; done
  command -v uv >/dev/null && _weft_stage uv-ok || _weft_stage uv-failed
else
  _weft_stage uv-skipped
fi
if ! command -v rclone >/dev/null; then
  _weft_stage rclone-installing
  for i in 1 2 3; do _weft_trace_run rclone-install "$i" _weft_rclone_install && break; sleep 10; done
  command -v rclone >/dev/null && _weft_stage rclone-ok || _weft_stage rclone-failed
else
  _weft_stage rclone-skipped
fi
command -v rclone >/dev/null || { _weft_stage rclone-missing-exit; _weft_trace_flush terminal; _weft_self_destroy; echo 'rclone install failed after retries' >&2; exit 1; }
_weft_stage onstart-deps-ready`

// R2BootstrapKeyEnvVar is the env var a template-managed startup command reads
// to locate the instance-specific bootstrap script in R2.
const R2BootstrapKeyEnvVar = "WEFT_BOOTSTRAP_KEY"

// OnStartProbeURLEnvVar carries a presigned PUT URL that OnStart hits
// before any setup, to prove the container actually ran OnStart with
// outbound network. The literal name is also embedded in DefaultOnStartCmd.
const OnStartProbeURLEnvVar = "WEFT_PROBE_URL"

// OnStartStageURLEnvVar carries a presigned PUT URL that the OnStart shell
// overwrites at each major step (apt, uv, rclone, deps-ready). The R2
// object becomes a "last successful step" marker: when the chain dies
// silently, R2 shows the last stage that ran instead of just nothing.
// Each successful step writes a new last-write-wins value, so the surviving
// content names the boundary where OnStart stopped.
const OnStartStageURLEnvVar = "WEFT_STAGE_URL"

// SpeculativeDeadlineEnvVar carries the reserved cohort's absolute startup bound.
const SpeculativeDeadlineEnvVar = "WEFT_SPECULATIVE_DEADLINE_UNIX"

// DefaultCreateOpts returns standard instance creation options.
// If image is empty, DefaultImage is used.
func DefaultCreateOpts(image string) CreateOpts {
	if image == "" {
		image = DefaultImage
	}
	return CreateOpts{
		Image:      image,
		DiskGB:     50,
		SSHEnabled: true,
		OnStartCmd: DefaultOnStartCmd,
	}
}

// MbpsToBytesPerSec converts megabits per second to bytes per second.
func MbpsToBytesPerSec(mbps float64) float64 {
	return mbps * 1e6 / 8
}

// DefaultWaitReadyTimeout is the default timeout for waiting for an instance.
const DefaultWaitReadyTimeout = 5 * time.Minute

// R2BootstrapOnStartCmd installs prerequisites, writes the R2 config, then
// fetches the already-published bootstrap script. Each fetch is bounded so
// a stuck transfer cannot strand the rental at onstart-deps-ready.
//
// Bootstrap configuration, every fetch attempt, and the bootstrap execution
// are traced (weft-startup-trace/v1). Failure paths flush the trace before
// self-destruction so the terminal record has the best chance of arriving.
func R2BootstrapOnStartCmd(bootstrapKey string) string {
	return fmt.Sprintf(
		`%s
_weft_bootstrap_fail() {
  _weft_stage "$1"
  echo "$2" >&2
  _weft_trace_flush terminal
  _weft_self_destroy
  exit 1
}
_weft_bootstrap_config() (
  umask 077
  mkdir -p ~/.config/rclone && cat > ~/.config/rclone/rclone.conf << RCLONE_EOF
[r2]
type = s3
provider = Cloudflare
access_key_id = ${R2_ACCESS_KEY_ID}
secret_access_key = ${R2_SECRET_ACCESS_KEY}
endpoint = ${R2_ENDPOINT}
RCLONE_EOF
)
_weft_stage bootstrap-configuring
if ! _weft_trace_run bootstrap-config - _weft_bootstrap_config; then
  _weft_bootstrap_fail bootstrap-config-failed 'could not write rclone configuration'
fi
command -v timeout >/dev/null || _weft_bootstrap_fail bootstrap-fetch-failed 'timeout command unavailable'
bootstrap_file=$(mktemp) || _weft_bootstrap_fail bootstrap-fetch-failed 'could not create bootstrap file'
_weft_stage bootstrap-fetching
rclone_ready=0
for i in $(seq 1 10); do
  _weft_trace_run bootstrap-fetch "$i" timeout --kill-after=5s 25s rclone cat --contimeout 10s --timeout 10s --retries 1 --low-level-retries 1 "r2:${R2_BUCKET}/%s" > "$bootstrap_file"
  fetch_rc=$?
  if [ "$fetch_rc" -eq 0 ] && [ -s "$bootstrap_file" ]; then
    rclone_ready=1
    break
  fi
  if [ "$fetch_rc" -eq 0 ]; then
    echo 'bootstrap script was empty' >&2
  else
    echo "bootstrap fetch attempt $i failed (exit $fetch_rc)" >&2
  fi
  [ "$i" = 10 ] || sleep 5
done
if [ "$rclone_ready" != 1 ]; then
  rm -f "$bootstrap_file"
  _weft_bootstrap_fail bootstrap-missing-exit 'bootstrap script not available after bounded retries'
fi
_weft_stage bootstrap-executing
_weft_trace_event bootstrap-exec start - - - - -
_weft_trace_flush step
bootstrap_start=$(date +%%s 2>/dev/null) || bootstrap_start=0
bash "$bootstrap_file"
bootstrap_status=$?
bootstrap_end=$(date +%%s 2>/dev/null) || bootstrap_end=$bootstrap_start
bootstrap_elapsed=$((bootstrap_end - bootstrap_start))
# A backward wall clock makes elapsed unknown: omit elapsed_s rather than
# record a negative duration.
[ "$bootstrap_elapsed" -ge 0 ] || bootstrap_elapsed=-
_weft_trace_event bootstrap-exec end - "$bootstrap_elapsed" "$bootstrap_status" - -
rm -f "$bootstrap_file"
if [ "$bootstrap_status" -ne 0 ]; then
  _weft_trace_flush terminal
fi
exit "$bootstrap_status"`,
		DefaultOnStartCmd, bootstrapKey,
	)
}

// R2BootstrapTemplateStartCmd returns a startup command suitable for a
// provider template. It expects the bootstrap key in $WEFT_BOOTSTRAP_KEY.
func R2BootstrapTemplateStartCmd() string {
	return R2BootstrapOnStartCmd("${" + R2BootstrapKeyEnvVar + "}")
}
