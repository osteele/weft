// Package placement scores hosts for job placement based on resource
// constraints, data locality, and current utilization.
package placement

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/estimate"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/needsizing"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/transferbw"
	"github.com/osteele/weft/internal/workdir"
)

// ErrNoReachableHost is returned when all eligible hosts are unreachable.
var ErrNoReachableHost = errors.New("no eligible host is reachable")

// ErrNoEligibleHost is returned when no host in the inventory satisfies the job constraints.
var ErrNoEligibleHost = errors.New("no eligible host found")

var loadHosts = inventory.LoadHosts
var collectMetrics = CollectMetrics
var estimateNeedSizes = needsizing.Estimate

const computeIntensiveRentalSpillMargin = 30 * time.Minute

// LoadHostNames returns the names of all inventory hosts.
func LoadHostNames() ([]string, error) {
	hosts, err := loadHosts()
	if err != nil {
		return nil, err
	}
	names := make([]string, len(hosts))
	for i, h := range hosts {
		names[i] = h.Name
	}
	return names, nil
}

// Constraints describes hard requirements for a job placement.
//
// The `enforce` tag names the constraint axis a field carries (or `-` for
// fields that are scoring inputs, shadows, or identifiers rather than hard
// constraints). The axis vocabulary is derived from these tags, and
// campaign's constraintSystemEnforcement table must record who checks each
// axis in each placement system — so a new constraint field cannot be added
// without deciding where it is enforced. See TestConstraintSystemCoverage.
type Constraints struct {
	GPUClass             string   `enforce:"gpu_class"`    // Required GPU class (e.g., "a100"); empty = no preference
	Provider             string   `enforce:"provider"`     // Requested rental provider (e.g., "vastai", "runpod"); empty = any
	NumGPUs              int      `enforce:"num_gpus"`     // Exact number of GPUs requested on one host/rental (0/1 = one)
	GPUCapacityGB        int      `enforce:"gpu_capacity"` // Independent physical per-device floor; never a reservation
	GPUMemGB             int      `enforce:"gpu_memory"`   // Minimum GPU memory in GB; 0 = no minimum
	GPUMemMaxGB          int      `enforce:"-"`            // Upper bound on GPU memory in GB; 0 = no upper bound
	CPUCores             int      `enforce:"cpu_cores"`    // Minimum effective CPU cores/vCPUs
	CPUMemGB             int      `enforce:"host_ram"`     // Minimum host/system RAM in GB (effective, headroom applied); 0 = no minimum
	Interconnect         string   `enforce:"interconnect"` // Requested intra-host interconnect; see InterconnectValues
	Platform             string   `enforce:"platform"`     // Required workload OS/architecture; empty = unconstrained
	Needs                []string `enforce:"-"`            // Published artifact refs staged from R2
	Inputs               []string `enforce:"-"`            // Asset refs the job reads (for locality scoring)
	Command              string   `enforce:"-"`            // For predictor-based scoring; empty = skip
	Project              string   `enforce:"-"`            // For predictor-based scoring; empty = skip
	Tags                 []string `enforce:"-"`            // Driving tags translate into other axes
	RequiredCapabilities []string `enforce:"capability"`
	AuthorizedTargets    []string `enforce:"authorized_target"`
	ExcludedHosts        []string `enforce:"-"`

	// PreferredInstanceIDs is a soft preference toward reusing these specific
	// rental instances. Used to co-locate a consumer on its --needs
	// producer's rental instance so the agent can read outputs from the
	// shared workdir instead of staging from R2. The preference is a
	// tie-breaker / tip: if the preferred instance fails the GPU class /
	// capacity / provider filters, placement falls through to the normal
	// ranking.
	PreferredInstanceIDs []int64 `enforce:"-"`

	// MaxComputeCap is the highest CUDA compute capability the job's
	// installed PyTorch wheel can target ("9.0", "12.0", ...). Empty string
	// disables this filter. Inferred from the project's uv.lock or
	// pyproject.toml via dataloc.ScanTorchPin and TorchMaxComputeCap, or
	// supplied explicitly via [tool.weft] gpu-arch-max.
	MaxComputeCap string `enforce:"arch_cap_max"`

	// MinComputeCap is the lowest CUDA compute capability the job's
	// installed PyTorch wheel can target ("7.5", "8.0", ...). Empty string
	// disables this filter. Inferred from the project's uv.lock or
	// pyproject.toml.
	MinComputeCap string `enforce:"arch_cap_min"`

	// Minimum NVIDIA runtime compatibility required by the job. These are
	// compared against static on-prem host inventory (`cuda_version` and
	// `nvidia_driver`). Empty/zero disables the corresponding filter.
	MinCUDAVersion   string `enforce:"cuda_floor"`
	MinDriverVersion int    `enforce:"driver_floor"`
	// MinDriverVersionDerived is provenance for the CUDACompatibilityChain
	// contract in specs/campaign-lifecycle.allium, not an enforced axis.
	MinDriverVersionDerived bool `enforce:"-"`
	// CUDAFloorExplicit is provenance for the target-compatibility rule in
	// target.go (cudaRuntimeCompatibilityAppliesToTarget), not an enforced
	// axis. It records that the CUDA or driver floor came from
	// --cuda-driver-min / min-driver (.weft.toml, script metadata, or CLI)
	// rather than from dependency pins. On a target confirmed to have no
	// CUDA-capable GPU, an explicit floor still binds a job requesting Apple
	// GPUs, while an inferred one is waived; a job requesting no GPU has
	// its floors waived there either way.
	CUDAFloorExplicit bool `enforce:"-"`

	// Minimum native userland compatibility required by the job. These apply
	// to CPU and GPU jobs because on-prem execution uses the host userland.
	MinGLIBCXXVersion string `enforce:"glibcxx_floor"`
	GLIBCXXOrigin     string `enforce:"-"`

	// VersionRequirements is the unified representation for scalar
	// compatibility floors. Legacy scalar fields above remain synchronized as
	// compatibility shadows during the migration.
	VersionRequirements []compat.Requirement `enforce:"-"`

	// SelfJobID identifies the persisted job these constraints were resolved
	// from (0 = not job-derived). Resource and distinct-group checks exclude
	// the job's own reservation or membership when re-scoring a target.
	SelfJobID int64 `enforce:"-"`

	// MachineAffinity pins the job to specific provider physical machines
	// (refs as stored on CLIResourceOverrides; a bare id means vast.ai).
	// Non-empty pins make every target without a matching machine identity
	// ineligible — including all on-prem hosts, which have none.
	MachineAffinity []string `enforce:"machine_pin"`

	// DistinctGroup is the job's `--distinct-group` key (normalized from
	// CLIResourceOverrides). Jobs sharing a key must run on different
	// provider-qualified physical machines. Eligibility checks the part a
	// target can answer alone — it must have a machine identity, so every
	// on-prem host and unidentified rental is ineligible. Which machines other
	// members hold is ledger state, checked by the planner, the reuse matcher
	// and the claim transaction (db.assertDistinctGroupSatisfied).
	DistinctGroup string `enforce:"distinct_group"`

	// RequiresPinnedSource marks explicit immutable-source reuse
	// (`weft run --source-of`): the job must execute from an already
	// recorded closure, never from a live working tree. Only targets whose
	// execution transport is confirmed to admit a complete pinned manifest
	// are eligible (see sourceClosureViolation); unknown support fails
	// closed. An ordinary fresh-source pin does not set it.
	RequiresPinnedSource bool `enforce:"source_closure"`
}

// ConstraintSource is the normalized input to placement constraint
// resolution. Submit-time code and persisted jobs both adapt into this shape
// so GPU runtime inference and override precedence live in one place.
type ConstraintSource struct {
	GPUClass               string
	Provider               string
	NumGPUs                int
	GPUCapacityGB          int
	GPUMemGB               int
	GPUMemMaxGB            int
	CPUCores               int
	CPUMemGB               int
	HostMemGB              int
	Interconnect           string
	Platform               string
	Needs                  []string
	Inputs                 []string
	Command                string
	EnvVars                []string
	Project                string
	Tags                   []string
	RequiredCapabilities   []string
	AuthorizedTargets      []string
	PreferredInstanceIDs   []int64
	LocalDir               string
	PersistedMaxComputeCap string
	CLIOverrides           *db.CLIResourceOverrides
	ErrorDiagnosis         string
	SelfJobID              int64

	// SetupPolicy is the job's environment-ownership declaration
	// (db.Job.SetupPolicy, `weft run --setup`). "none" declares the command
	// owns its runtime — an installed worker that never imports the target
	// project's environment — so torch-derived GPU-runtime constraints from
	// the inspected project's pin do not bind it unless the command or
	// effective environment may import the project environment.
	SetupPolicy string

	// RequiresPinnedSource is set for explicit immutable-source reuse. The
	// CLI sets it on initial `--source-of` submission; persisted jobs derive
	// it from metadata.source.reused_from (ConstraintSourceFromJob).
	RequiresPinnedSource bool
}

// ResolvedConstraints is the result of resolving a ConstraintSource.
// MaxComputeCapForPersistence is the three-state value that should be stored
// on jobs.max_compute_cap for GPU jobs.
type ResolvedConstraints struct {
	Constraints                 Constraints
	MaxComputeCapForPersistence string
}

// ResolveConstraints resolves placement constraints from normalized
// submit-time or persisted-job inputs. It returns errors for invalid explicit
// runtime floors so submit can fail fast.
func ResolveConstraints(src ConstraintSource) (ResolvedConstraints, error) {
	return resolveConstraints(src, true)
}

func resolveConstraints(src ConstraintSource, failOnRuntimeFloorError bool) (ResolvedConstraints, error) {
	c := Constraints{
		GPUClass:             src.GPUClass,
		Provider:             src.Provider,
		NumGPUs:              src.NumGPUs,
		GPUCapacityGB:        src.GPUCapacityGB,
		GPUMemGB:             src.GPUMemGB,
		GPUMemMaxGB:          src.GPUMemMaxGB,
		CPUCores:             src.CPUCores,
		CPUMemGB:             src.CPUMemGB,
		Interconnect:         src.Interconnect,
		Platform:             src.Platform,
		Needs:                src.Needs,
		Inputs:               src.Inputs,
		Command:              src.Command,
		Project:              src.Project,
		Tags:                 src.Tags,
		RequiredCapabilities: slices.Clone(src.RequiredCapabilities),
		AuthorizedTargets:    slices.Clone(src.AuthorizedTargets),
		PreferredInstanceIDs: src.PreferredInstanceIDs,
		SelfJobID:            src.SelfJobID,
		RequiresPinnedSource: src.RequiresPinnedSource,
	}
	if src.CLIOverrides != nil {
		c.MachineAffinity = slices.Clone(src.CLIOverrides.MachineAffinity)
		c.DistinctGroup = db.NormalizeDistinctGroup(src.CLIOverrides.DistinctGroup)
		if c.Platform == "" {
			c.Platform = src.CLIOverrides.Platform
		}
	}
	if c.Provider == "" {
		if provider, ok := db.RequestedProvider(src.Tags); ok {
			c.Provider = provider
		}
	}
	meta, err := dataloc.ScanScriptMeta(src.LocalDir, src.Command)
	if err != nil {
		if failOnRuntimeFloorError {
			maxCap := strings.TrimSpace(src.PersistedMaxComputeCap)
			if maxCap != MaxComputeCapAny {
				c.MaxComputeCap = maxCap
			}
			return ResolvedConstraints{Constraints: c, MaxComputeCapForPersistence: maxCap}, err
		}
	} else if meta != nil {
		if c.CPUCores == 0 && meta.CPUCores > 0 {
			c.CPUCores = meta.CPUCores
		}
		if c.CPUMemGB == 0 && meta.CPUMemGB > 0 && (src.CLIOverrides == nil || src.CLIOverrides.CPUMemGB == nil) {
			strict := meta.CPUMemStrict != nil && *meta.CPUMemStrict
			c.CPUMemGB = db.EffectiveCPUMemGB(meta.CPUMemGB, strict)
		}
		if src.HostMemGB == 0 && meta.HostMemGB > 0 && (src.CLIOverrides == nil || src.CLIOverrides.HostMemGB == nil) {
			src.HostMemGB = meta.HostMemGB
		}
		if c.GPUMemMaxGB == 0 && meta.GPUMemMaxGB != nil && *meta.GPUMemMaxGB > 0 &&
			(src.CLIOverrides == nil || src.CLIOverrides.GPUMemMaxGB == nil) {
			c.GPUMemMaxGB = *meta.GPUMemMaxGB
		}
		if strings.TrimSpace(c.Interconnect) == "" && strings.TrimSpace(meta.Interconnect) != "" {
			// Script metadata reaches placement without passing the CLI's
			// validation, so it is validated here too. A misspelling must not
			// resolve to an empty requirement: that would drop the constraint
			// the script asked for and place the job on any fabric at all.
			normalized, err := NormalizeInterconnect(meta.Interconnect)
			if err != nil {
				return ResolvedConstraints{Constraints: c}, fmt.Errorf("script metadata: %w", err)
			}
			c.Interconnect = normalized
		}
	}
	if src.CLIOverrides != nil && src.CLIOverrides.GPUCapacityGB != nil {
		c.GPUCapacityGB = max(0, *src.CLIOverrides.GPUCapacityGB)
	}
	if src.CLIOverrides != nil && src.CLIOverrides.HostMemGB != nil {
		src.HostMemGB = *src.CLIOverrides.HostMemGB
	}
	c.CPUMemGB = db.EffectiveHostMemGB(c.CPUMemGB, true, src.HostMemGB)
	if c.Platform != "" {
		normalized, err := compat.NormalizePlatform(c.Platform)
		if err != nil {
			return ResolvedConstraints{Constraints: c}, err
		}
		c.Platform = normalized
	}

	resolved := ResolvedConstraints{Constraints: c}
	// Resolve torch arch/CUDA bounds for any torch project, not only jobs that
	// explicitly request a GPU. A torch script will use CUDA whenever a GPU is
	// present on the worker, so a GPU-agnostic job placed on an arch-incompatible
	// card still hits "no kernel image" — the bounds must filter that worker out.
	//
	// The bounds follow the environment the command can import, not merely the
	// tree the job was submitted from. A job that declares setup
	// policy "none" owns its runtime: weft prepares no project environment, so
	// the inspected project's torch pin is data for it unless a step provably
	// runs project-environment Python anyway (uv run self-syncs the project
	// env; an explicit interpreter may resolve a project venv). PEP 723 script
	// environments are resolved by uv itself and bind either way. Without the
	// declaration an unattributable command keeps the conservative project
	// gate.
	projectEnvImportable := dataloc.ProjectEnvImportable(src.LocalDir, src.Command, src.SetupPolicy, src.EnvVars, meta)
	usesTorch := dataloc.JobUsesTorchForEnvironment(src.LocalDir, src.Command, projectEnvImportable)
	explicitRuntimeBounds := src.PersistedMaxComputeCap != "" || src.CLIOverrides != nil && strings.TrimSpace(src.CLIOverrides.MinCUDAVersion) != ""
	if meta != nil && (meta.GPUArchMax != "" || meta.MinCUDA != "" || meta.MinDriver != "") {
		explicitRuntimeBounds = true
	}
	if c.NeedsGPU() || usesTorch || explicitRuntimeBounds {
		derivedMaxCap := ""
		var capErr error
		if projectEnvImportable {
			derivedMaxCap = ResolveJobMaxComputeCapForPersistence(src.LocalDir, src.Command, src.EnvVars)
			if src.PersistedMaxComputeCap != "" {
				_, capErr = dataloc.ResolveScriptTorchMaxComputeCapForPersistence(src.LocalDir, src.Command)
			}
		} else {
			derivedMaxCap, capErr = dataloc.ResolveScriptTorchMaxComputeCapForPersistence(src.LocalDir, src.Command)
		}
		maxCap := strings.TrimSpace(src.PersistedMaxComputeCap)
		if capErr != nil && failOnRuntimeFloorError {
			if maxCap != MaxComputeCapAny {
				c.MaxComputeCap = maxCap
			}
			return ResolvedConstraints{Constraints: c, MaxComputeCapForPersistence: maxCap}, fmt.Errorf("resolve script architecture bound: %w", capErr)
		}
		if capErr == nil {
			if !projectEnvImportable && maxCap != MaxComputeCapAny {
				// The current command's own declarations replace a cached cap
				// from an environment it cannot import, including with no cap.
				maxCap = derivedMaxCap
			}
			switch {
			case maxCap == "":
				maxCap = derivedMaxCap
			case maxCap != MaxComputeCapAny && derivedMaxCap != "" && derivedMaxCap != MaxComputeCapAny && derivedMaxCap != maxCap:
				maxCap = derivedMaxCap
			}
		}
		resolved.MaxComputeCapForPersistence = maxCap
		if maxCap != "" && maxCap != MaxComputeCapAny {
			c.MaxComputeCap = maxCap
		}
		c.MinComputeCap = scriptTorchMinComputeCap(src.LocalDir, src.Command)
		if projectEnvImportable {
			if projectMin := MinComputeCapForJob(src.LocalDir); CompareComputeCap(projectMin, c.MinComputeCap) > 0 {
				c.MinComputeCap = projectMin
			}
		}
		runtime, rfErr := ResolveEffectiveRuntime(src.LocalDir, src.Command, EffectiveRuntimeOptions{FloorMode: RuntimeFloorFamily, JobSetupPolicy: src.SetupPolicy, EnvVars: src.EnvVars})
		rf := runtime.Floor
		if src.CLIOverrides != nil {
			if err := rf.ApplyCLIOverride(src.CLIOverrides.MinCUDAVersion); err != nil && failOnRuntimeFloorError {
				return resolved, err
			}
		}
		if rfErr != nil && failOnRuntimeFloorError {
			return resolved, fmt.Errorf("resolve CUDA/driver floor: %w", rfErr)
		}
		c.MinCUDAVersion = rf.Req.MinCUDAVersion
		c.MinDriverVersion = rf.Req.MinDriverVersion
		c.CUDAFloorExplicit = rf.CUDAExplicit || rf.DriverExplicit
		c.MinDriverVersionDerived = rf.Req.MinDriverVersion > 0 && rf.Req.MinCUDAVersion != "" && !rf.DriverExplicit
	}
	if floor := ToolchainFloorForJob(src.LocalDir, src.Command); floor.GLIBCXXVersion != "" {
		c.MinGLIBCXXVersion = floor.GLIBCXXVersion
		c.GLIBCXXOrigin = floor.Name
	}
	if observed := observedGLIBCXXFloor(src.ErrorDiagnosis); observed != "" {
		if c.MinGLIBCXXVersion == "" || compareDottedVersion(observed, c.MinGLIBCXXVersion) > 0 {
			c.MinGLIBCXXVersion = observed
			c.GLIBCXXOrigin = "observed failure diagnosis"
		}
	}
	c.VersionRequirements = versionRequirementsFromConstraints(c)
	resolved.Constraints = c
	return resolved, nil
}

// scriptTorchMinComputeCap returns the safe architecture floor for the PEP 723
// torch environments exercised by the command, without consulting the project
// pin. An unresolved script release cannot establish a hard lower bound.
func scriptTorchMinComputeCap(dir, command string) string {
	envs := dataloc.ScanCommandTorchEnvs(dir, command, nil).Scripts
	if len(envs) == 0 {
		return ""
	}
	minCap := ""
	for _, env := range envs {
		if env.Pin == nil {
			continue
		}
		cap := dataloc.TorchMinComputeCap(env.Pin.Version, env.Pin.CudaVariant)
		if CompareComputeCap(cap, minCap) > 0 {
			minCap = cap
		}
	}
	return minCap
}

// ConstraintSourceFromJob adapts a persisted job into the shared constraint
// resolver input.
func ConstraintSourceFromJob(j *db.Job) ConstraintSource {
	src := ConstraintSource{
		GPUClass:               j.GPUClass,
		NumGPUs:                j.RequestedGPUCount(),
		CPUCores:               j.RequestedCPUCores(),
		HostMemGB:              j.RequestedHostMemGB(),
		GPUCapacityGB:          j.RequestedGPUCapacityGB(),
		Interconnect:           j.RequestedInterconnect(),
		Platform:               j.RequestedPlatform(),
		Needs:                  slices.Clone(j.Needs),
		Inputs:                 j.Inputs,
		Command:                j.Command,
		EnvVars:                j.EnvVars,
		Project:                j.Project,
		Tags:                   j.Tags,
		LocalDir:               workdir.ResolveLocal(j.EffectiveWorkingDir()),
		PersistedMaxComputeCap: j.MaxComputeCap,
		SetupPolicy:            j.SetupPolicy,
		CLIOverrides:           j.CLIResourceOverrides,
		ErrorDiagnosis:         j.ErrorDiagnosis,
		SelfJobID:              j.ID,
		AuthorizedTargets:      slices.Clone(j.EdgeAuthorizedTargets),
	}
	if j.CLIResourceOverrides != nil && j.CLIResourceOverrides.CPUMemGB != nil {
		src.CPUMemGB = j.RequestedCPUWorkloadMemGB()
	}
	if j.GPUMemGB != nil {
		src.GPUMemGB = *j.GPUMemGB
	}
	if j.GPUMemMaxGB != nil {
		src.GPUMemMaxGB = *j.GPUMemMaxGB
	}
	if j.Metadata != nil && j.Metadata.Agent != nil {
		src.RequiredCapabilities = slices.Clone(j.Metadata.Agent.RequiredCapabilities)
	}
	// Only recorded explicit reuse activates the closure requirement; a
	// fresh submit-time Pin alone keeps ordinary placement (including Slurm).
	src.RequiresPinnedSource = j.Metadata != nil && j.Metadata.Source != nil && j.Metadata.Source.ReusedFrom != nil
	return src
}

// ResolveConstraintsFromJob resolves Constraints from a db.Job. It is
// best-effort because persisted jobs may contain stale or invalid script
// metadata; those parse failures should not wedge placement display.
func ResolveConstraintsFromJob(j *db.Job) ResolvedConstraints {
	resolved, _ := resolveConstraints(ConstraintSourceFromJob(j), false)
	return resolved
}

// ConstraintsFromJob builds Constraints from a db.Job's fields.
func ConstraintsFromJob(j *db.Job) Constraints {
	return ResolveConstraintsFromJob(j).Constraints
}

func versionRequirementsFromConstraints(c Constraints) []compat.Requirement {
	var reqs []compat.Requirement
	if c.MinDriverVersion > 0 {
		reqs = append(reqs, compat.Requirement{
			Axis:          compat.AxisNVIDIADriver,
			Comparator:    compat.ComparatorVersionMin,
			Value:         strconv.Itoa(c.MinDriverVersion),
			MissingPolicy: compat.MissingFailClosed,
		})
	}
	if c.MinCUDAVersion != "" {
		reqs = append(reqs, compat.Requirement{
			Axis:          compat.AxisCUDA,
			Comparator:    compat.ComparatorVersionMin,
			Value:         c.MinCUDAVersion,
			MissingPolicy: compat.MissingFailClosed,
		})
	}
	if c.MinGLIBCXXVersion != "" {
		reqs = append(reqs, compat.Requirement{
			Axis:          compat.AxisGLIBCXX,
			Comparator:    compat.ComparatorVersionMin,
			Value:         c.MinGLIBCXXVersion,
			Origin:        c.GLIBCXXOrigin,
			MissingPolicy: compat.MissingFailOpen,
		})
	}
	return reqs
}

func VersionRequirementsFromJob(j *db.Job) []compat.Requirement {
	return ConstraintsFromJob(j).VersionRequirements
}

type diagnosisToolchainDetails struct {
	Pattern string `json:"pattern"`
	Details struct {
		RequiredGLIBCXX string `json:"required_glibcxx"`
	} `json:"details"`
}

func observedGLIBCXXFloor(diagnosis string) string {
	if strings.TrimSpace(diagnosis) == "" {
		return ""
	}
	var d diagnosisToolchainDetails
	if err := json.Unmarshal([]byte(diagnosis), &d); err != nil {
		return ""
	}
	if d.Pattern != "glibcxx_version_not_found" {
		return ""
	}
	return strings.TrimSpace(d.Details.RequiredGLIBCXX)
}

// RuntimeFloorForJob resolves the effective CUDA/driver floor for a job,
// applying the persisted CLI --cuda-driver-min override at highest
// precedence (it replaces the inferred/metadata floor and may lower or clear
// it). Parse errors in explicit metadata are logged at submit time; this
// re-derivation must not wedge on one job's bad metadata.
func RuntimeFloorForJob(j *db.Job) RuntimeFloor {
	localDir := workdir.ResolveLocal(j.EffectiveWorkingDir())
	runtime, _ := ResolveEffectiveRuntime(localDir, j.Command, EffectiveRuntimeOptions{FloorMode: RuntimeFloorFamily, JobSetupPolicy: j.SetupPolicy, EnvVars: j.EnvVars})
	rf := runtime.Floor
	if j.CLIResourceOverrides != nil {
		_ = rf.ApplyCLIOverride(j.CLIResourceOverrides.MinCUDAVersion)
	}
	return rf
}

// hostGPUNameSignals concatenates a host's GPU names and classes for the
// interconnect naming predicate.
func hostGPUNameSignals(host inventory.HostSpec) string {
	parts := make([]string, 0, len(host.GPUs)*2)
	for _, gpu := range host.GPUs {
		parts = append(parts, gpu.Name, gpu.Class)
	}
	return strings.Join(parts, " ")
}

// Interconnect requirement values. "nvlink" asks that NVLink be present;
// InterconnectNVLinkUniform asks that every participating GPU reach every
// other over it.
const (
	InterconnectAny           = "any"
	InterconnectPCIe          = "pcie"
	InterconnectNVLink        = "nvlink"
	InterconnectNVLinkUniform = "nvlink-uniform"
)

// NormalizeInterconnect lowercases and validates an interconnect requirement,
// mapping the "none" spelling onto "any". It is the single gate every source
// of the value passes through — CLI flag, queue flag, and script metadata —
// so an unrecognized spelling cannot reach the predicate, where an unknown
// requirement reads as no requirement at all and silently drops the
// constraint the author asked for.
func NormalizeInterconnect(value string) (string, error) {
	v := strings.ToLower(strings.TrimSpace(value))
	switch {
	case v == "":
		return "", nil
	case v == "none":
		return InterconnectAny, nil
	case slices.Contains(InterconnectValues, v):
		return v, nil
	default:
		return "", fmt.Errorf("interconnect must be one of %s", strings.Join(InterconnectValues, ", "))
	}
}

// InterconnectValues lists the accepted requirement values in increasing
// strictness, for flag help and validation errors.
var InterconnectValues = []string{InterconnectAny, InterconnectPCIe, InterconnectNVLink, InterconnectNVLinkUniform}

// hasNVSwitchClassSignal reports whether naming identifies a part whose GPUs
// are connected all-to-all rather than in bridged pairs. SXM parts sit on an
// NVSwitch baseboard, so any subset of them is fully connected; "nvswitch"
// covers a provider that names the fabric directly. loweredName must already
// be lowercased, so the vocabulary is normalized in one place.
//
// This deliberately does NOT accept "nvl". The H100 NVL and H200 NVL are
// bridged pairs, which is precisely the topology uniformity excludes. Nor
// does it accept a bare model name like "B200": those parts are usually
// NVSwitch-based, but the name alone is not evidence, and a placement
// decision on unknown topology has to fail closed. Callers wanting the
// looser guarantee should ask for "nvlink" instead.
func hasNVSwitchClassSignal(loweredName string) bool {
	return strings.Contains(loweredName, "sxm") || strings.Contains(loweredName, "nvswitch")
}

// InterconnectSatisfied reports whether a target's evidence satisfies an
// interconnect requirement. A reported provider measurement is authoritative:
// positive bandwidth means NVLink and zero means no measured NVLink. When the
// measurement is unknown, NVLink presence is inferred from "nvlink"/"sxm"/
// "nvl" tokens in the target's GPU or datacenter naming; a name without those
// tokens reads as PCIe. "nvl" covers the H100 NVL, an NVLink-bridged part —
// note the bridge links card PAIRS, so a >2-GPU nvlink request served by NVL
// cards gets pairwise NVLink only. The offer filter, the reuse matcher, and
// on-prem host scoring all judge targets through this one predicate so they
// cannot drift.
//
// "nvlink" asks only that NVLink be present somewhere among the GPUs.
// "nvlink-uniform" additionally asks that every participating GPU reach every
// other over NVLink, which is what a collective benchmark needs if its
// timings are to be comparable across hosts. numGPUs is how many GPUs the
// request will actually use; it is what separates the two, since a single
// bridge already spans a pair.
func InterconnectSatisfied(req string, deviceSignals []string, nvlinkBandwidth *float64, numGPUs int) bool {
	req = strings.ToLower(strings.TrimSpace(req))
	if req == "" || req == InterconnectAny {
		return true
	}
	names := make([]string, 0, len(deviceSignals))
	for _, signal := range deviceSignals {
		names = append(names, strings.ToLower(signal))
	}
	hasNVLinkSignal := false
	if nvlinkBandwidth != nil {
		hasNVLinkSignal = *nvlinkBandwidth > 0
	} else {
		for _, name := range names {
			if strings.Contains(name, "nvl") || strings.Contains(name, "sxm") {
				hasNVLinkSignal = true
				break
			}
		}
	}
	switch req {
	case InterconnectNVLink:
		return hasNVLinkSignal
	case InterconnectNVLinkUniform:
		// One NVLink connection already spans a pair, so at two GPUs or
		// fewer any NVLink presence is uniform by construction.
		if numGPUs <= 2 {
			return hasNVLinkSignal
		}
		// Past a pair, only an NVSwitch-class part connects every GPU to
		// every other. Measured bandwidth cannot answer this and must not
		// be consulted: a PCIe host with NVLink bridges reports positive
		// bandwidth for its pairs, which is exactly how a 4-GPU request
		// once landed on two bridged pairs and produced collective timings
		// that were not comparable with a single-domain host.
		// Every device the job can be given must be NVSwitch-class. On a
		// host whose GPUs are a mix, one SXM card elsewhere on the box says
		// nothing about the fabric between the GPUs this job would get.
		if len(names) == 0 {
			return false
		}
		for _, name := range names {
			if !hasNVSwitchClassSignal(name) {
				return false
			}
		}
		return true
	case InterconnectPCIe:
		return !hasNVLinkSignal
	}
	return true
}

// NeedsGPU returns true if the constraints require GPU resources.
func (c Constraints) NeedsGPU() bool {
	return c.GPUClass != "" || c.GPUCapacityGB > 0 || c.GPUMemGB > 0 || c.GPUMemMaxGB > 0 || c.NumGPUs > 1
}

// HasGPURuntimeBounds reports whether the constraints carry any GPU-runtime
// compatibility bound that a placement target must satisfy. Beyond an explicit
// GPU request, a torch project resolves arch caps and CUDA floors even for jobs
// that did not request a GPU (see ResolveConstraints): such a job will use any
// GPU present on the worker, so an arch-incompatible card must still filter the
// worker out. Eligibility and routing checks gate on this rather than NeedsGPU.
func (c Constraints) HasGPURuntimeBounds() bool {
	return c.NeedsGPU() || c.MinComputeCap != "" || c.MaxComputeCap != "" ||
		c.MinCUDAVersion != "" || c.MinDriverVersion > 0
}

// HostMetrics holds live utilization data for a host, used for soft scoring.
// All fields are optional; -1 or 0 means "unknown/unavailable".
type HostMetrics struct {
	CPUPercent    int   // 0-100, from load average / core count
	GPUPercent    int   // 0-100, max utilization across GPUs
	RAMPercent    int   // 0-100
	QueueDepth    int   // number of queued (pending) jobs
	FreeRAMKB     int64 // available RAM in KB; 0 = unknown
	FreeGPUMemMiB int64 // available GPU memory in MiB; 0 = unknown

	// Per-GPU free memory in MiB, keyed by device index (e.g. "0", "1").
	// Used for per-device placement scoring when GPUClass constraint is set.
	GPUDeviceFreeMemMiB map[string]int64

	// Number of GPU jobs queued for this host's GPU class.
	// Used for soft penalty to spread load across hosts.
	GPUJobsQueued int
}

// JobPrediction holds predicted resource needs for a job on a specific host.
type JobPrediction struct {
	DurationS      *float64 // predicted wall-clock seconds (nil = unknown)
	DurationSLower *float64 // p10 lower bound
	DurationSUpper *float64 // p90 upper bound
	// Calibration and epistemic metadata describe how much historical support
	// backed the interval. Zero values mean the predictor did not report them.
	DurationEpistemicFactor float64
	DurationNCalibration    int
	DurationOODReasons      []string
	PeakRSSKB               *float64 // predicted peak RSS in KB (nil = unknown)
	MaxGPUMemMiB            *float64 // predicted peak GPU memory in MiB (nil = unknown)
	// Lower bounds (p10) for optimistic estimates
	PeakRSSKBLower    *float64
	MaxGPUMemMiBLower *float64
	// Upper bounds (p90) for hard constraint checking
	PeakRSSKBUpper    *float64
	MaxGPUMemMiBUpper *float64
}

// JobPredictor returns predicted resource needs for a job on a given host.
// Returns nil if prediction is unavailable.
type JobPredictor func(host string) *JobPrediction

// RawPredictionField holds a point estimate with uncertainty bounds.
type RawPredictionField struct {
	Mean            float64
	Lower           float64
	Upper           float64
	EpistemicFactor float64
	NCalibration    int
}

// RawPrediction is a generic prediction result that can be converted to JobPrediction.
type RawPrediction struct {
	DurationS    *RawPredictionField
	PeakRSSKB    *RawPredictionField
	MaxGPUMemMiB *RawPredictionField
	OODReasons   []string
}

// NewJobPredictor builds a JobPredictor from a function that returns raw predictions.
// This avoids duplicating the RawPrediction → JobPrediction mapping at each call site.
func NewJobPredictor(predict func(host string) *RawPrediction) JobPredictor {
	if predict == nil {
		return nil
	}
	return func(host string) *JobPrediction {
		raw := predict(host)
		if raw == nil {
			return nil
		}
		jp := &JobPrediction{}
		if raw.DurationS != nil {
			jp.DurationS = &raw.DurationS.Mean
			jp.DurationSLower = &raw.DurationS.Lower
			jp.DurationSUpper = &raw.DurationS.Upper
			jp.DurationEpistemicFactor = raw.DurationS.EpistemicFactor
			jp.DurationNCalibration = raw.DurationS.NCalibration
			jp.DurationOODReasons = append([]string(nil), raw.OODReasons...)
		}
		if raw.PeakRSSKB != nil {
			jp.PeakRSSKB = &raw.PeakRSSKB.Mean
			jp.PeakRSSKBLower = &raw.PeakRSSKB.Lower
			jp.PeakRSSKBUpper = &raw.PeakRSSKB.Upper
		}
		if raw.MaxGPUMemMiB != nil {
			jp.MaxGPUMemMiB = &raw.MaxGPUMemMiB.Mean
			jp.MaxGPUMemMiBLower = &raw.MaxGPUMemMiB.Lower
			jp.MaxGPUMemMiBUpper = &raw.MaxGPUMemMiB.Upper
		}
		return jp
	}
}

// PlacementResult holds the full output of a placement decision.
type PlacementResult struct {
	Host    string
	Reasons []string
	Scores  []Score
	Metrics map[string]*HostMetrics // nil when no live metrics were collected

	// Completion estimate for the placed host (zero if unavailable).
	CompletionEst estimate.Estimate

	// Spill info: set when on-prem was rejected in favor of rental.
	SpilledToRental bool
	RentalEst       *estimate.Estimate // estimated rental completion time
}

// Score represents the placement score for a single host.
type Score struct {
	Host             string
	Total            float64 // Higher is better
	Eligible         bool    // Passes all hard constraints
	Reasons          []string
	staticPerfDelta  float64 // score delta from cpu_factor/gpu_factor, tracked for reversal
	staticPerfReason string  // the exact reason string added with the delta
	queuePenalty     float64 // score delta from queue depth, tracked for MC reversal
	queueReason      string  // the exact reason string added with the penalty

	// Completion time estimates (zero means unavailable).
	// These decompose estimated time-to-completion into phases.
	QueueDrainEst    estimate.Estimate // time for queued jobs ahead to finish
	TransferEst      estimate.Estimate // data transfer time for missing inputs
	RunEst           estimate.Estimate // job execution time on this host
	CompletionEst    estimate.Estimate // total: queue + transfer + run
	ContentionFactor float64           // multiplier applied to run time (1.0 = no contention)
}

// ScoreHosts evaluates all inventory hosts against the given constraints
// and returns scores sorted best-first. Ineligible hosts are included
// but marked accordingly. Does not consider live utilization.
func ScoreHosts(ctx context.Context, db *sql.DB, constraints Constraints) ([]Score, error) {
	return ScoreHostsWithMetrics(ctx, db, constraints, nil)

}

// ScoreHostsWithMetrics evaluates hosts with optional live utilization data.
// The metrics map is keyed by host name. Nil or missing entries are skipped.
func ScoreHostsWithMetrics(ctx context.Context, db *sql.DB, constraints Constraints, metrics map[string]*HostMetrics) ([]Score, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hosts, err := loadHosts()
	if err != nil {
		return nil, fmt.Errorf("load inventory: %w", err)
	}
	return ScoreHostListWithMetrics(ctx, db, hosts, constraints, metrics)

}

// ScoreHostListWithMetrics evaluates the given hosts with optional live utilization data.
func ScoreHostListWithMetrics(ctx context.Context, db *sql.DB, hosts []inventory.HostSpec, constraints Constraints, metrics map[string]*HostMetrics) ([]Score, error) {
	scores, err := scoreAll(ctx, db, hosts, constraints, metrics)
	if err != nil {
		return nil, err
	}
	sortScores(scores)
	return scores, nil
}

// ScoreHostsWithPredictor evaluates hosts with optional predictor and metrics.
func ScoreHostsWithPredictor(ctx context.Context, db *sql.DB, constraints Constraints, metrics map[string]*HostMetrics, predict JobPredictor) ([]Score, error) {
	return ScoreHostsWithPredictorAndR2(ctx, db, constraints, metrics, predict, nil)
}

// ScoreHostsWithPredictorAndR2 includes need sizing when the caller already
// has the pass's configured R2 client.
func ScoreHostsWithPredictorAndR2(ctx context.Context, db *sql.DB, constraints Constraints, metrics map[string]*HostMetrics, predict JobPredictor, r2Client *r2.Client) ([]Score, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	hosts, err := loadHosts()
	if err != nil {
		return nil, fmt.Errorf("load inventory: %w", err)
	}
	scores, err := scoreAll(ctx, db, hosts, constraints, metrics, r2Client)
	if err != nil {
		return nil, err
	}
	return scoreHostListWithPredictions(ctx, hosts, scores, metrics, predict)
}

func scoreHostListWithPredictions(ctx context.Context, hosts []inventory.HostSpec, scores []Score, metrics map[string]*HostMetrics, predict JobPredictor) ([]Score, error) {
	if predict == nil {
		sortScores(scores)
		return scores, nil
	}
	hostSpecs := make(map[string]inventory.HostSpec, len(hosts))
	for _, h := range hosts {
		hostSpecs[h.Name] = h
	}
	predictions := make(map[string]*JobPrediction)
	for i := range scores {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !scores[i].Eligible {
			continue
		}
		p := predict(scores[i].Host)
		if p == nil {
			continue
		}
		predictions[scores[i].Host] = p
		applyResourceHardConstraints(&scores[i], p, hostSpecs[scores[i].Host])
		if !scores[i].Eligible {
			continue
		}
		var m *HostMetrics
		if metrics != nil {
			m = metrics[scores[i].Host]
		}
		applyResourceSoftConstraints(&scores[i], p, m)
	}
	estimates := SimulateCompletionTimes(scores, predictions, metrics, DefaultMonteCarloConfig())
	if len(estimates) >= 2 {
		ApplyMonteCarloScoring(scores, estimates)
	} else {
		applyDurationScoring(scores, predictions)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	sortScores(scores)
	return scores, nil
}
func firstR2Client(clients []*r2.Client) *r2.Client {
	if len(clients) == 0 {
		return nil
	}
	return clients[0]
}

func ScoreHostListWithPredictorAndR2(ctx context.Context, db *sql.DB, hosts []inventory.HostSpec, constraints Constraints, metrics map[string]*HostMetrics, predict JobPredictor, r2Client *r2.Client) ([]Score, error) {
	scores, err := scoreAll(ctx, db, hosts, constraints, metrics, r2Client)
	if err != nil {
		return nil, err
	}
	return scoreHostListWithPredictions(ctx, hosts, scores, metrics, predict)
}

// ScoreHostListWithPredictor evaluates the given hosts with optional predictor and metrics.
func ScoreHostListWithPredictor(ctx context.Context, db *sql.DB, hosts []inventory.HostSpec, constraints Constraints, metrics map[string]*HostMetrics, predict JobPredictor) ([]Score, error) {
	scores, err := scoreAll(ctx, db, hosts, constraints, metrics)
	if err != nil {
		return nil, err
	}
	return scoreHostListWithPredictions(ctx, hosts, scores, metrics, predict)
}

// scoreAll runs scoreHost for each host. Does not sort.
func scoreAll(ctx context.Context, db *sql.DB, hosts []inventory.HostSpec, constraints Constraints, metrics map[string]*HostMetrics, r2Clients ...*r2.Client) ([]Score, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	cfg, err := config.Load()
	if err != nil {
		cfg = nil
	}
	scores := make([]Score, 0, len(hosts))
	for _, h := range hosts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var m *HostMetrics
		if metrics != nil {
			m = metrics[h.Name]
		}
		scores = append(scores, scoreHost(ctx, db, h, constraints, m, cfg, r2Clients...))
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	return scores, nil

}

// BestHostWithPredictor returns the best eligible host considering predictor and metrics.
func BestHostWithPredictor(ctx context.Context, db *sql.DB, constraints Constraints, metrics map[string]*HostMetrics, predict JobPredictor) (*PlacementResult, error) {
	scores, err := ScoreHostsWithPredictor(ctx, db, constraints, metrics, predict)
	if err != nil {
		return nil, err
	}
	return bestFromScores(scores, constraints, metrics)

}

// BestHost returns the best eligible host, or an error if none qualify.
func BestHost(ctx context.Context, db *sql.DB, constraints Constraints) (*PlacementResult, error) {
	return BestHostWithMetrics(ctx, db, constraints, nil)

}

// BestHostWithMetrics returns the best eligible host considering live metrics.
func BestHostWithMetrics(ctx context.Context, db *sql.DB, constraints Constraints, metrics map[string]*HostMetrics) (*PlacementResult, error) {
	scores, err := ScoreHostsWithMetrics(ctx, db, constraints, metrics)
	if err != nil {
		return nil, err
	}
	return bestFromScores(scores, constraints, metrics)

}

func bestFromScores(scores []Score, constraints Constraints, metrics map[string]*HostMetrics) (*PlacementResult, error) {
	for _, s := range scores {
		if s.Eligible {
			return &PlacementResult{
				Host:          s.Host,
				Reasons:       s.Reasons,
				Scores:        scores,
				Metrics:       metrics,
				CompletionEst: s.CompletionEst,
			}, nil
		}
	}
	return nil, fmt.Errorf("no eligible host found for constraints: %s: %w", DescribeConstraints(constraints), ErrNoEligibleHost)
}

// BestReachableHost returns the best eligible host that is also reachable via SSH.
// It collects live metrics from eligible hosts (which also proves reachability),
// scores them with utilization data, and returns the highest-scored reachable host.
// Returns ErrNoReachableHost if no eligible host responds.
func BestReachableHost(ctx context.Context, db *sql.DB, constraints Constraints, probeTimeout time.Duration) (*PlacementResult, error) {
	return BestReachableHostWithPredictor(ctx, db, constraints, probeTimeout, nil)

}

// BestReachableHostWithPredictor returns the best eligible reachable host using
// live metrics and optional predictor-based resource scoring.
func BestReachableHostWithPredictor(ctx context.Context, db *sql.DB, constraints Constraints, probeTimeout time.Duration, predict JobPredictor) (*PlacementResult, error) {
	return bestReachableHostWithPredictor(ctx, db, constraints, probeTimeout, predict, nil)

}

// bestReachableHostWithPredictor is the internal implementation that accepts
// optional pre-collected metrics to avoid redundant SSH probes when placing
// multiple jobs in a single cycle.
func bestReachableHostWithPredictor(ctx context.Context, db *sql.DB, constraints Constraints, probeTimeout time.Duration, predict JobPredictor, preMetrics map[string]*HostMetrics, r2Clients ...*r2.Client) (*PlacementResult, error) {
	// First pass: static scoring to determine eligible hosts
	hosts, err := loadHosts()
	if err != nil {
		return nil, fmt.Errorf("load inventory: %w", err)
	}
	staticScores, err := scoreAll(ctx, db, hosts, constraints, nil)
	if err != nil {
		return nil, err
	}
	var eligible []string
	for _, s := range staticScores {
		if s.Eligible {
			eligible = append(eligible, s.Host)
		}
	}
	if len(eligible) == 0 {
		return nil, fmt.Errorf("no eligible host found for constraints: %s: %w", DescribeConstraints(constraints), ErrNoEligibleHost)
	}

	// Use pre-collected metrics if available, otherwise probe via SSH.
	var metrics map[string]*HostMetrics
	if preMetrics != nil {
		metrics = make(map[string]*HostMetrics, len(eligible))
		for _, h := range eligible {
			if m, ok := preMetrics[h]; ok {
				metrics[h] = m
			}
		}
	} else {
		metrics = collectMetrics(db, eligible, probeTimeout)
	}
	if len(metrics) == 0 {
		return nil, ErrNoReachableHost
	}

	// Log host metrics to oplog for offline analysis
	for _, host := range eligible {
		if m, ok := metrics[host]; ok {
			oplog.Log(oplog.OpHostMetrics,
				oplog.WithHost(host),
				oplog.WithDetail(FormatHostMetricsDetail(m)))
		}
	}

	reachableHosts := make([]inventory.HostSpec, 0, len(hosts))
	for _, h := range hosts {
		if metrics[h.Name] != nil {
			reachableHosts = append(reachableHosts, h)
		}
	}
	if len(reachableHosts) == 0 {
		return nil, ErrNoReachableHost
	}

	scores, err := ScoreHostListWithPredictorAndR2(ctx, db, reachableHosts, constraints, metrics, predict, firstR2Client(r2Clients))
	if err != nil {
		return nil, err
	}

	for _, s := range scores {
		if s.Eligible && metrics[s.Host] != nil {
			return &PlacementResult{
				Host:          s.Host,
				Reasons:       s.Reasons,
				Scores:        scores,
				Metrics:       metrics,
				CompletionEst: s.CompletionEst,
			}, nil
		}
	}

	return nil, fmt.Errorf("no eligible host found for constraints: %s: %w", DescribeConstraints(constraints), ErrNoEligibleHost)

}

// PlaceOnPrem tries live on-prem placement with contention-aware metrics.
// Returns ErrNoEligibleHost if no inventory host matches.
// Does not compare against rental — use Evaluate for cross-strategy comparison.
func PlaceOnPrem(ctx context.Context, database *sql.DB, constraints Constraints, predict JobPredictor) (*PlacementResult, error) {
	return placeOnPremWithMetrics(ctx, database, constraints, predict, nil)

}

// placeOnPremWithMetrics is like PlaceOnPrem but accepts optional pre-collected
// metrics to avoid redundant SSH probes.
func placeOnPremWithMetricsAndR2(ctx context.Context, database *sql.DB, constraints Constraints, predict JobPredictor, preMetrics map[string]*HostMetrics, r2Client *r2.Client) (*PlacementResult, error) {
	return placeOnPremWithMetrics(ctx, database, constraints, predict, preMetrics, r2Client)
}

func placeOnPremWithMetrics(ctx context.Context, database *sql.DB, constraints Constraints, predict JobPredictor, preMetrics map[string]*HostMetrics, r2Clients ...*r2.Client) (*PlacementResult, error) {
	if db.HasRentalTag(constraints.Tags) || constraints.Provider != "" {
		return nil, ErrNoEligibleHost
	}

	result, err := bestReachableHostWithPredictor(ctx, database, constraints, 5*time.Second, predict, preMetrics, r2Clients...)
	if err == nil {
		return result, nil
	}
	if errors.Is(err, ErrNoReachableHost) {
		return nil, err
	}
	return nil, err

}

func ShouldSpillToRental(onPrem, rental estimate.Estimate, tags []string) bool {
	if onPrem.Mean <= 0 || rental.Mean <= 0 {
		return false
	}
	if hasComputeIntensiveTag(tags) {
		return onPrem.Mean-rental.Mean >= computeIntensiveRentalSpillMargin
	}
	return rental.Mean < onPrem.Mean
}

func scoreHost(ctx context.Context, database *sql.DB, host inventory.HostSpec, c Constraints, metrics *HostMetrics, cfg *config.Config, r2Clients ...*r2.Client) Score {
	s := Score{Host: host.Name, Eligible: true}
	if slices.Contains(c.ExcludedHosts, host.Name) {
		s.Eligible = false
		s.Reasons = append(s.Reasons, "excluded for this job after staging timeout")
		return s
	}
	target := TargetSpecFromHostSpec(host, nil, nil)

	if c.HasGPURuntimeBounds() {
		if reason, incompatible := staticGPUHardBoundsViolation(c, target); incompatible {
			s.Eligible = false
			s.Reasons = append(s.Reasons, reason.Message)
			return s
		}
	}

	busyPenalty := 0.0
	load := AssessHostLoad(ctx, database, host.Name, metrics, DefaultHostLoadOptions())
	if err := ctx.Err(); err != nil {
		s.Eligible = false
		s.Reasons = append(s.Reasons, "host eligibility unknown: "+err.Error())
		return s
	}
	cordoned, cordonReason, err := db.IsInventoryExecutionTargetCordoned(ctx, database, host.Name)
	if err != nil {
		s.Eligible = false
		s.Reasons = append(s.Reasons, "host cordon state unknown: "+err.Error())
		return s
	}
	target.Cordoned = cordoned
	target.CordonReason = cordonReason
	if load.State == HostLoadBusy {
		busyPenalty = 2.0
		if load.Reason != "" {
			s.Reasons = append(s.Reasons, "host busy: "+load.Reason)
		} else {
			s.Reasons = append(s.Reasons, "host busy")
		}
	}

	var gc GPUConstraint
	if c.HasGPURuntimeBounds() {
		gc = ParseGPUConstraint(c.GPUClass)
		target.Reservations = activeGPUReservations(ctx, database, host.Name)
		target.ReservationsKnown = target.Reservations != nil
		target.CapabilityAvailability, target.AgentSlotsRemaining = activeCapabilityAvailability(ctx, database, host, c.SelfJobID)
		target.OptInOnly = cfg != nil && cfg.HostOptInOnly(host.Name)
		target.LoadKnown = hostLoadEvidenceKnown(ctx, database, host.Name, metrics)
		target.LoadState = load.State
		target.LoadReason = load.Reason
		target = withInventoryExecutionBackend(ctx, target, c, database, cfg)
		verdict := EvaluateEligibility(c, target)
		if !verdict.Eligible {
			s.Eligible = false
			s.Reasons = append(s.Reasons, verdict.Messages()...)
			return s
		}
		s.Reasons = append(s.Reasons, hostGPUPassReasons(host, c)...)
		s.Reasons = append(s.Reasons, freeGPUCapacityPassReason(target, c)...)
	} else {
		target.CapabilityAvailability, target.AgentSlotsRemaining = activeCapabilityAvailability(ctx, database, host, c.SelfJobID)
		target.OptInOnly = cfg != nil && cfg.HostOptInOnly(host.Name)
		target.LoadKnown = hostLoadEvidenceKnown(ctx, database, host.Name, metrics)
		target.LoadState = load.State
		target.LoadReason = load.Reason
		target = withInventoryExecutionBackend(ctx, target, c, database, cfg)
		verdict := EvaluateEligibility(c, target)
		if !verdict.Eligible {
			s.Eligible = false
			s.Reasons = append(s.Reasons, verdict.Messages()...)
			return s
		}
	}

	applyHistoricalFailureRisk(ctx, database, &s, host, c)
	if err := ctx.Err(); err != nil {
		s.Eligible = false
		s.Reasons = append(s.Reasons, "host eligibility unknown: "+err.Error())
		return s
	}

	// Hard constraint: benchmark-isolation jobs require an idle host.
	if hasBenchmarkTag(c.Tags) {
		if !db.HasInventoryTag(c.Tags) && cfg != nil && cfg.HostShared(host.Name) {
			s.Eligible = false
			s.Reasons = append(s.Reasons, "shared host excluded for benchmark-isolation auto-placement")
			return s
		}
		reason := benchmarkIdleCheck(database, host.Name, metrics)
		if reason != "" {
			s.Eligible = false
			s.Reasons = append(s.Reasons, reason)
			return s
		}
		s.Reasons = append(s.Reasons, "host idle (benchmark-isolation)")
	}

	if reason := missingNonTransportableInputReason(database, host.Name, c.Inputs); reason != "" {
		s.Eligible = false
		s.Reasons = append(s.Reasons, reason)
		return s
	}

	// --- Time-based scoring ---
	// Compute estimated completion time as: queue drain + data transfer + job run.
	// Score = -completion_time_minutes (lower time = higher score).

	// Transfer time estimate: missing assets and published artifact needs.
	if database != nil && len(c.Inputs) > 0 {
		localCount := 0
		var totalMissingBytes int64
		missingCount := 0
		for _, ref := range c.Inputs {
			asset, ok := dataloc.ParseAssetRef(ref)
			if !ok {
				continue
			}
			entries, err := dataloc.FindAssetHosts(context.Background(), database, asset)
			if err != nil {
				slog.Warn("failed to find asset hosts", "component", "placement", "asset", asset, "error", err)
				continue
			}
			isLocal := false
			for _, e := range entries {
				if e.Host == host.Name {
					isLocal = true
					localCount++
					break
				}
			}
			if !isLocal && len(entries) > 0 {
				var maxSize int64
				for _, e := range entries {
					if e.SizeBytes > maxSize {
						maxSize = e.SizeBytes
					}
				}
				totalMissingBytes += maxSize
				missingCount++
			}
		}
		if localCount > 0 {
			s.Reasons = append(s.Reasons, fmt.Sprintf("%d/%d inputs local", localCount, len(c.Inputs)))
		}

		if totalMissingBytes > 0 {
			staticBW := host.NetworkBWBytesPerSec()
			destKey := transferbw.OnPremEndpoint(host.Name).Key()
			effectiveBW, nObs := transferbw.EffectiveBandwidthToDest(ctx, database, destKey, staticBW)
			if effectiveBW > 0 {
				s.TransferEst = estimate.TransferTime(totalMissingBytes, effectiveBW)
				bwSource := "static"
				if nObs >= transferbw.MinObservations {
					bwSource = fmt.Sprintf("learned, n=%d", nObs)
				}
				s.Reasons = append(s.Reasons, fmt.Sprintf("~%.0fm transfer for %d missing inputs (%s)",
					s.TransferEst.Mean.Minutes(), missingCount, bwSource))
			}
		}
	}
	var needBytes int64
	needKnown := len(c.Needs) == 0
	if len(c.Needs) > 0 {
		var client *r2.Client
		if len(r2Clients) > 0 {
			client = r2Clients[0]
		}
		bytes, unknown := estimateNeedSizes(ctx, database, client, c.Needs)
		needBytes = bytes
		needKnown = unknown == "" && bytes > 0
		if unknown != "" {
			s.Reasons = append(s.Reasons, "need transfer estimate incomplete; unknown size omitted, not measured zero: "+unknown)
		}
	}
	if needBytes > 0 {
		staticBW := host.NetworkBWBytesPerSec()
		destKey := transferbw.OnPremEndpoint(host.Name).Key()
		effectiveBW, nObs := transferbw.EffectiveBandwidthFromSourceToDest(ctx, database, transferbw.R2Endpoint().Key(), destKey, staticBW)
		if effectiveBW > 0 {
			needSeconds := float64(needBytes) / effectiveBW
			if needKnown && nObs >= transferbw.MinObservations && needSeconds > inventory.DefaultStagingTimeout.Seconds()*1.10 {
				s.Eligible = false
				s.Reasons = append(s.Reasons, fmt.Sprintf("known need staging estimate %.0fm exceeds the %.0fm staging timeout with 10%% margin (learned bandwidth, n=%d)", needSeconds/60, inventory.DefaultStagingTimeout.Minutes(), nObs))
				return s
			}
			s.TransferEst = s.TransferEst.Add(estimate.TransferTime(needBytes, effectiveBW))
			bwSource := "static"
			if nObs >= transferbw.MinObservations {
				bwSource = fmt.Sprintf("learned, n=%d", nObs)
			}
			s.Reasons = append(s.Reasons, fmt.Sprintf("~%.0fm transfer for %d need bytes (%s)", needSeconds/60, needBytes, bwSource))
		}
	}

	// Queue drain estimate: how long until queued jobs finish
	if metrics != nil {
		queuedJobs := metrics.GPUJobsQueued
		if queuedJobs == 0 {
			queuedJobs = metrics.QueueDepth
		}
		if queuedJobs > 0 {
			// Default: 30 min per queued job (same as MC default)
			const defaultJobDurationMin = 30.0
			meanMin := float64(queuedJobs) * defaultJobDurationMin
			// Bounds: 0.5x to 1.5x per-job uncertainty compounded across queue
			s.QueueDrainEst = estimate.FromSeconds(
				meanMin*60,
				meanMin*60*0.5,
				meanMin*60*1.5,
			)
			s.queuePenalty = s.QueueDrainEst.Mean.Minutes()
			reason := fmt.Sprintf("%d jobs queued (~%.0fm drain)", queuedJobs, s.QueueDrainEst.Mean.Minutes())
			s.queueReason = reason
			s.Reasons = append(s.Reasons, reason)
		}
	}

	// Run time estimate: default 1hr, refined later by predictor/MC
	const defaultRunMin = 60.0
	s.RunEst = estimate.FromSeconds(defaultRunMin*60, defaultRunMin*60*0.25, defaultRunMin*60*4.0)

	// Contention factor: inflate run time by GPU occupancy
	s.ContentionFactor = ContentionFactor(database, host.Name, metrics)
	if s.ContentionFactor > 1.0 {
		s.RunEst = s.RunEst.Scale(s.ContentionFactor)
		s.Reasons = append(s.Reasons, fmt.Sprintf("%.0f%% contention overhead", (s.ContentionFactor-1.0)*100))
	}

	// Performance factor: scale run time by GPU/CPU performance.
	// Compute-intensive jobs skip this — they get capacity-based scoring later.
	if !hasComputeIntensiveTag(c.Tags) {
		if c.NeedsGPU() {
			perfFactor := host.GPUPerformance()
			if perfFactor > 0 && perfFactor != 1.0 {
				s.RunEst = s.RunEst.Scale(1.0 / perfFactor)
				s.staticPerfDelta = perfFactor
				s.staticPerfReason = fmt.Sprintf("GPU perf %.1fx", perfFactor)
				s.Reasons = append(s.Reasons, s.staticPerfReason)
			}
		} else {
			perfFactor := host.CPUPerformance()
			if perfFactor > 0 && perfFactor != 1.0 {
				s.RunEst = s.RunEst.Scale(1.0 / perfFactor)
				s.staticPerfDelta = perfFactor
				s.staticPerfReason = fmt.Sprintf("CPU perf %.1fx", perfFactor)
				s.Reasons = append(s.Reasons, s.staticPerfReason)
			}
		}
	}

	// Assemble completion estimate and set Total score
	s.CompletionEst = s.QueueDrainEst.Add(s.TransferEst).Add(s.RunEst)
	if s.Eligible {
		s.Total = -s.CompletionEst.Mean.Minutes()
		s.Total -= busyPenalty
		s.Reasons = append(s.Reasons,
			fmt.Sprintf("est. ~%.0fm total (%.0fm queue + %.0fm transfer + %.0fm run)",
				s.CompletionEst.Mean.Minutes(),
				s.QueueDrainEst.Mean.Minutes(),
				s.TransferEst.Mean.Minutes(),
				s.RunEst.Mean.Minutes()))
	}

	// Additive adjustments applied AFTER time-based Total:

	// Per-device GPU memory: penalize hosts where matching GPUs lack free VRAM
	if metrics != nil && c.NeedsGPU() && len(metrics.GPUDeviceFreeMemMiB) > 0 {
		s.applyPerDeviceGPUMemScoring(host, c, metrics.GPUDeviceFreeMemMiB, gc)
	}

	// Compute-intensive: capacity-based bonus
	if hasComputeIntensiveTag(c.Tags) {
		applyComputeIntensiveScoring(&s, host, metrics)
	}

	return s

}

func missingNonTransportableInputReason(database *sql.DB, host string, inputs []string) string {
	if database == nil || len(inputs) == 0 {
		return ""
	}
	for _, ref := range inputs {
		asset, ok := dataloc.ParseAssetRef(ref)
		if !ok || !isNonTransportableInput(asset.Kind) {
			continue
		}
		entries, err := dataloc.FindAssetHosts(context.Background(), database, asset)
		if err != nil {
			slog.Warn("failed to find asset hosts", "component", "placement", "asset", asset, "error", err)
			continue
		}
		if len(entries) == 0 {
			return fmt.Sprintf("missing %s: no host has this non-transportable input", asset.Ref())
		}
		if asset.Kind == dataloc.AssetCheckpoint && checkpointHasPublishedContent(database, entries) {
			continue
		}
		holders := make([]string, 0, len(entries))
		isLocal := false
		for _, e := range entries {
			holders = append(holders, e.Host)
			if e.Host == host {
				isLocal = true
			}
		}
		if isLocal {
			continue
		}
		slices.Sort(holders)
		holders = slices.Compact(holders)
		return fmt.Sprintf("missing %s on this host; present on %s", asset.Ref(), strings.Join(holders, ", "))
	}
	return ""
}

func checkpointHasPublishedContent(database *sql.DB, entries []dataloc.HostDataEntry) bool {
	for _, entry := range entries {
		if entry.ContentHash == "" {
			continue
		}
		if _, err := db.GetNamedAssetByContentHash(database, entry.ContentHash); err == nil {
			return true
		}
	}
	return false
}

func isNonTransportableInput(kind dataloc.AssetKind) bool {
	return kind == dataloc.AssetCheckpoint || kind == dataloc.AssetCorpus
}

// CheckHostConstraints applies shared hard compatibility constraints to a
// single inventory host. Host axes, toolchain floors, and GPU resource floors
// all flow through EvaluateEligibility so pinned-host gates and placement
// scoring enforce the same predicate.
func CheckHostConstraints(host inventory.HostSpec, c Constraints) Verdict {
	return EvaluateEligibility(c, withInventoryExecutionBackend(context.Background(), TargetSpecFromHostSpec(host, nil, nil), c, nil, nil))
}

// CheckHostConstraintsWithActiveJobs also applies configured capability-slot
// limits. It is used by atomic admission paths that must not enqueue work for
// a worker whose authenticated agent pool is already full.
func CheckHostConstraintsWithActiveJobs(ctx context.Context, database *sql.DB, host inventory.HostSpec, c Constraints) Verdict {
	target := TargetSpecFromHostSpec(host, nil, activeGPUReservations(ctx, database, host.Name))
	target.CapabilityAvailability, target.AgentSlotsRemaining = activeCapabilityAvailability(ctx, database, host, c.SelfJobID)
	return EvaluateEligibility(c, withInventoryExecutionBackend(ctx, target, c, database, nil))
}

// CheckHostConstraintsWithActiveJobsChecked applies the same constraints while
// preserving active-job lookup errors for callers that must distinguish an
// unavailable inventory view from an empty one.
func CheckHostConstraintsWithActiveJobsChecked(ctx context.Context, database *sql.DB, host inventory.HostSpec, c Constraints) (Verdict, error) {
	reservations, err := activeGPUReservationsChecked(ctx, database, host.Name)
	if err != nil {
		return Verdict{}, err
	}
	target := TargetSpecFromHostSpec(host, nil, reservations)
	target.CapabilityAvailability, target.AgentSlotsRemaining, err = activeCapabilityAvailabilityChecked(ctx, database, host, c.SelfJobID)
	if err != nil {
		return Verdict{}, err
	}
	return EvaluateEligibility(c, withInventoryExecutionBackend(ctx, target, c, database, nil)), nil
}

// CheckHostCapabilitiesWithActiveJobs applies required-capability matching and
// configured capability-slot limits while preserving active-job lookup errors.
func CheckHostCapabilitiesWithActiveJobs(database *sql.DB, host inventory.HostSpec, required []string, selfJobID int64) (Verdict, error) {
	target := TargetSpecFromHostSpec(host, nil, nil)
	var err error
	target.CapabilityAvailability, target.AgentSlotsRemaining, err = activeCapabilityAvailabilityChecked(context.Background(), database, host, selfJobID)
	if err != nil {
		return Verdict{}, err
	}
	return EvaluateEligibility(Constraints{
		RequiredCapabilities: required,
		SelfJobID:            selfJobID,
	}, target), nil
}

// activeGPUReservations derives the reservation slice consumed by
// EvaluateEligibility. If active-job state cannot be read, placement degrades
// to the historical "all matching GPUs free" approximation.
func activeGPUReservations(ctx context.Context, database *sql.DB, host string) []GPUReservation {
	reservations, err := activeGPUReservationsChecked(ctx, database, host)
	if err != nil {
		// Planning approximation only: an unreadable active-job view (e.g. a
		// partial schema in read-only tooling) degrades to "all matching
		// devices free" rather than blocking placement.
		slog.Debug("free-GPU accounting unavailable; assuming all matching GPUs free",
			"component", "placement", "host", host, "error", err)
		return nil
	}
	return reservations
}

func activeGPUReservationsChecked(ctx context.Context, database *sql.DB, host string) ([]GPUReservation, error) {
	if database == nil {
		return nil, nil
	}
	active, err := db.ListActiveJobs(ctx, database, host)
	if err != nil {
		return nil, fmt.Errorf("list active jobs on %s: %w", host, err)
	}
	return GPUReservationsForJobs(active), nil
}

func activeCapabilityAvailability(ctx context.Context, database *sql.DB, host inventory.HostSpec, selfJobID int64) (map[string]int, *int) {
	available, totalRemaining, err := activeCapabilityAvailabilityChecked(ctx, database, host, selfJobID)
	if err == nil {
		return available, totalRemaining
	}
	for capability := range available {
		available[capability] = 0
	}
	if totalRemaining != nil {
		*totalRemaining = 0
	}
	return available, totalRemaining
}

func activeCapabilityAvailabilityChecked(ctx context.Context, database *sql.DB, host inventory.HostSpec, selfJobID int64) (map[string]int, *int, error) {
	if len(host.AgentConcurrency) == 0 {
		return nil, nil, nil
	}
	available := make(map[string]int, len(host.AgentConcurrency))
	var totalRemaining *int
	for agent, limit := range host.AgentConcurrency {
		if strings.TrimSpace(agent) == "*" {
			remaining := limit
			totalRemaining = &remaining
			continue
		}
		name := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(agent)), "agent:")
		available["agent:"+name] = limit
	}
	if database == nil {
		return available, totalRemaining, nil
	}
	active, err := db.ListActiveJobs(ctx, database, host.Name)
	if err != nil {
		return available, totalRemaining, fmt.Errorf("list active jobs on %s: %w", host.Name, err)
	}
	for _, job := range active {
		if job.ID == selfJobID || (selfJobID > 0 && job.ID > selfJobID) || job.Metadata == nil || job.Metadata.Agent == nil {
			continue
		}
		countedAgent := false
		for _, capability := range job.Metadata.Agent.RequiredCapabilities {
			capability = strings.ToLower(strings.TrimSpace(capability))
			if !countedAgent && strings.HasPrefix(capability, "agent:") && totalRemaining != nil {
				*totalRemaining = *totalRemaining - 1
				countedAgent = true
			}
			if _, limited := available[capability]; limited {
				available[capability]--
			}
		}
	}
	return available, totalRemaining, nil
}

func freeGPUCapacityPassReason(target TargetSpec, c Constraints) []string {
	if !c.NeedsGPU() || !target.ReservationsKnown {
		return nil
	}
	free, matching, reserved := freeMatchingDeviceCount(target, c)
	if reserved == 0 {
		return nil
	}
	required := c.NumGPUs
	if required < 1 {
		required = 1
	}
	if free >= required {
		return []string{fmt.Sprintf("%d of %d matching GPU(s) free", free, matching)}
	}
	return nil
}

func hostGPUPassReasons(host inventory.HostSpec, c Constraints) []string {
	if !c.HasGPURuntimeBounds() || (!c.NeedsGPU() && !hostHasCUDACapableGPU(host)) || len(host.GPUs) == 0 {
		return nil
	}
	gc := ParseGPUConstraint(c.GPUClass)
	required := c.NumGPUs
	if required < 1 {
		required = 1
	}
	matchingDevices := 0
	var firstMatch *inventory.GPUSpec
	for i, gpu := range host.GPUs {
		device := TargetDeviceFromGPU(gpu.Class, gpu.Name, inventory.ParseMemGB(gpu.Memory), gpuDeviceCount(gpu), gpu.Indices)
		device.MemoryMiB = inventory.ParseMemMiB(gpu.Memory)
		if !deviceSatisfiesPerDeviceConstraints(device, gc, c, false, true) {
			continue
		}
		if firstMatch == nil {
			firstMatch = &host.GPUs[i]
		}
		matchingDevices += gpuDeviceCount(gpu)
	}
	if firstMatch == nil || matchingDevices < required {
		return nil
	}
	reasons := []string{fmt.Sprintf("has %s GPU", displayGPUName(*firstMatch))}
	if c.GPUCapacityGB > 0 {
		reasons = append(reasons, fmt.Sprintf("has GPU with >=%dGB physical capacity", c.GPUCapacityGB))
	}
	if c.GPUMemGB > 0 {
		reasons = append(reasons, fmt.Sprintf("has GPU with >=%dGB", c.GPUMemGB))
	}
	if required > 1 {
		reasons = append(reasons, fmt.Sprintf("has %d matching GPUs (need %d)", matchingDevices, required))
	}
	return reasons
}

func hostHasCUDACapableGPU(host inventory.HostSpec) bool {
	if strings.TrimSpace(host.CUDAVersion) != "" || driverMajor(host.NVIDIADriverVersion) > 0 {
		return true
	}
	for _, gpu := range host.GPUs {
		if ComputeCapForGPU(gpu.Class) != "" || ComputeCapForGPU(gpu.Name) != "" {
			return true
		}
		class := strings.ToLower(strings.TrimSpace(gpu.Class))
		name := strings.ToLower(strings.TrimSpace(gpu.Name))
		if strings.Contains(class, "nvidia") || strings.Contains(name, "nvidia") {
			return true
		}
	}
	return false
}

func hostCompatibilityFacts(host inventory.HostSpec) compat.FactSet {
	facts := compat.FactSet{}
	if strings.TrimSpace(host.CUDAVersion) != "" {
		facts[compat.AxisCUDA] = strings.TrimSpace(host.CUDAVersion)
	}
	if driverMajor(host.NVIDIADriverVersion) > 0 {
		facts[compat.AxisNVIDIADriver] = strings.TrimSpace(host.NVIDIADriverVersion)
	}
	if strings.TrimSpace(host.GLIBCXXMaxVersion) != "" {
		facts[compat.AxisGLIBCXX] = strings.TrimSpace(host.GLIBCXXMaxVersion)
	}
	return facts
}

// gpuDeviceCount returns the number of physical devices a GPUSpec covers.
// A hand-edited host YAML may omit indices; a listed spec is at least one
// device (discovery always records indices, so this floor only matters for
// manual records).
func gpuDeviceCount(gpu inventory.GPUSpec) int {
	if n := len(gpu.Indices); n > 0 {
		return n
	}
	return 1
}

func displayGPUName(gpu inventory.GPUSpec) string {
	if gpu.Name != "" {
		return gpu.Name
	}
	if gpu.Class != "" {
		return gpu.Class
	}
	return "matching"
}

func applyHistoricalFailureRisk(ctx context.Context, database *sql.DB, s *Score, host inventory.HostSpec, c Constraints) {
	if database == nil || s == nil || !s.Eligible || strings.TrimSpace(c.Command) == "" {
		return
	}
	gpuClass := c.GPUClass
	if gpuClass == "" && len(host.GPUs) > 0 {
		gpuClass = host.GPUs[0].Class
	}
	predictions, err := db.PredictFailureModes(ctx, database, c.Command, host.Name, gpuClass)
	if err != nil || len(predictions) == 0 {
		return
	}

	const (
		minDisplayProbability = 0.15
		maxFailurePenalty     = 3.0
	)
	totalPenalty := 0.0
	shown := 0
	for _, pred := range predictions {
		if pred.Probability < minDisplayProbability {
			continue
		}
		penalty := math.Min(maxFailurePenalty, pred.Probability*2.0)
		totalPenalty += penalty
		if shown < 2 {
			s.Reasons = append(s.Reasons,
				fmt.Sprintf("historical %s risk %.0f%% (%d/%d %s, -%.1f)",
					pred.Mode, pred.Probability*100, pred.Failures, pred.Total, pred.Scope, penalty))
			shown++
		}
	}
	if totalPenalty == 0 {
		return
	}
	s.Total -= math.Min(maxFailurePenalty, totalPenalty)

}

// applyDurationScoring adds a relative bonus to hosts with duration predictions.
// The fastest host gets +3.0, the slowest gets 0, with linear interpolation.
// When a predictor provides a duration, the static cpu_factor/gpu_factor penalty
// is removed for that host since the predictor subsumes it.
func applyDurationScoring(scores []Score, predictions map[string]*JobPrediction) {
	// Collect hosts with duration predictions
	type hostDuration struct {
		index    int
		duration float64
	}
	var durations []hostDuration
	for i := range scores {
		if !scores[i].Eligible {
			continue
		}
		p := predictions[scores[i].Host]
		if p == nil || p.DurationS == nil {
			continue
		}
		durations = append(durations, hostDuration{index: i, duration: *p.DurationS})
	}

	// Need at least 2 hosts with predictions for relative scoring
	if len(durations) < 2 {
		return
	}

	// Find min/max durations
	minDur, maxDur := durations[0].duration, durations[0].duration
	for _, d := range durations[1:] {
		if d.duration < minDur {
			minDur = d.duration
		}
		if d.duration > maxDur {
			maxDur = d.duration
		}
	}

	spread := maxDur - minDur
	if spread <= 0 {
		return
	}

	const maxBonus = 3.0
	for _, d := range durations {
		// Linear: fastest gets maxBonus, slowest gets 0
		rawBonus := (1.0 - (d.duration-minDur)/spread) * maxBonus

		// Scale bonus by confidence: narrow CI, calibrated support, and
		// in-distribution intervals earn more influence than thin/OOD cells.
		p := predictions[scores[d.index].Host]
		weight := durationPredictionWeight(p, d.duration)
		bonus := rawBonus * weight

		scores[d.index].Total += bonus

		// Remove the static perf scoring since predictor subsumes it
		removeStaticPerfScoring(&scores[d.index])

		durMin := d.duration / 60.0
		if p.DurationSLower != nil && p.DurationSUpper != nil {
			halfSpread := (d.duration - *p.DurationSLower) / 60.0
			scores[d.index].Reasons = append(scores[d.index].Reasons,
				fmt.Sprintf("predicted %.0fm (\u00b1%.0fm, +%.1f%s)", durMin, halfSpread, bonus, durationPredictionReasonSuffix(p, weight)))
		} else {
			scores[d.index].Reasons = append(scores[d.index].Reasons,
				fmt.Sprintf("predicted %.0fm (+%.1f%s)", durMin, bonus, durationPredictionReasonSuffix(p, weight)))
		}
	}
}

func durationPredictionWeight(p *JobPrediction, duration float64) float64 {
	weight := 1.0
	if p == nil {
		return 0
	}
	if p.DurationSLower != nil && p.DurationSUpper != nil && duration > 0 {
		intervalRatio := (*p.DurationSUpper - *p.DurationSLower) / duration
		weight = math.Min(weight, math.Max(0, math.Min(1, 1-0.25*intervalRatio)))
	}
	if p.DurationEpistemicFactor > 1 {
		weight = math.Min(weight, 1/p.DurationEpistemicFactor)
	}
	switch n := p.DurationNCalibration; {
	case n > 0 && n < 10:
		weight = math.Min(weight, 0.35)
	case n > 0 && n < 25:
		weight = math.Min(weight, 0.60)
	case n > 0 && n < 50:
		weight = math.Min(weight, 0.80)
	}
	if len(p.DurationOODReasons) > 0 {
		weight = math.Min(weight, math.Max(0.25, 1-0.15*float64(len(p.DurationOODReasons))))
	}
	return math.Max(0, math.Min(1, weight))
}

func durationPredictionReasonSuffix(p *JobPrediction, weight float64) string {
	if p == nil {
		return ""
	}
	parts := make([]string, 0, 3)
	if p.DurationNCalibration > 0 {
		parts = append(parts, fmt.Sprintf("n=%d", p.DurationNCalibration))
	}
	if p.DurationEpistemicFactor > 1 {
		parts = append(parts, fmt.Sprintf("epistemic %.1fx", p.DurationEpistemicFactor))
	}
	if len(p.DurationOODReasons) > 0 {
		parts = append(parts, "OOD")
	}
	if len(parts) == 0 && weight >= 0.99 {
		return ""
	}
	parts = append(parts, fmt.Sprintf("confidence %.0f%%", weight*100))
	return "; " + strings.Join(parts, ", ")
}

// applyPerfScoring adds a score contribution proportional to the host's
// performance factor. The weight controls how much performance matters
// relative to other scoring factors.
func applyPerfScoring(s *Score, label string, factor float64, weight float64) {
	score := factor * weight
	s.Total += score
	s.staticPerfDelta = score
	if factor != 1.0 {
		reason := fmt.Sprintf("%s perf %.2fx (%+.1f)", label, factor, score)
		s.staticPerfReason = reason
		s.Reasons = append(s.Reasons, reason)
	}
}

// removeStaticPerfScoring reverses the cpu_factor/gpu_factor contribution that
// was applied in scoreHost, since the predictor has better per-host data.
func removeStaticPerfScoring(s *Score) {
	if s.staticPerfDelta == 0 {
		return
	}
	s.Total -= s.staticPerfDelta
	s.staticPerfDelta = 0

	// Remove the stored perf reason from display
	if s.staticPerfReason != "" {
		filtered := s.Reasons[:0]
		for _, r := range s.Reasons {
			if r != s.staticPerfReason {
				filtered = append(filtered, r)
			}
		}
		s.Reasons = filtered
		s.staticPerfReason = ""
	}
}

// applyResourceHardConstraints marks a host ineligible if predicted resource
// usage (95% CI upper bound) exceeds host capacity.
func applyResourceHardConstraints(s *Score, p *JobPrediction, spec inventory.HostSpec) {
	// Check RSS vs total host RAM
	if p.PeakRSSKBUpper != nil {
		hostMemGB := inventory.ParseMemGB(spec.Memory)
		if hostMemGB > 0 {
			hostMemKB := float64(hostMemGB) * 1024 * 1024 // GB to KB
			if *p.PeakRSSKBUpper > hostMemKB {
				s.Eligible = false
				s.Reasons = append(s.Reasons,
					fmt.Sprintf("predicted RSS ~%.0f GiB exceeds %.0f GB RAM",
						*p.PeakRSSKBUpper/(1024*1024), float64(hostMemGB)))
				return
			}
		}
	}

	// Check GPU mem vs largest GPU on host
	if p.MaxGPUMemMiBUpper != nil && len(spec.GPUs) > 0 {
		var maxGPUMemGB int
		for _, gpu := range spec.GPUs {
			if mem := inventory.ParseMemGB(gpu.Memory); mem > maxGPUMemGB {
				maxGPUMemGB = mem
			}
		}
		if maxGPUMemGB > 0 {
			maxGPUMemMiB := float64(maxGPUMemGB) * 1024 // GB to MiB (approx)
			if *p.MaxGPUMemMiBUpper > maxGPUMemMiB {
				s.Eligible = false
				s.Reasons = append(s.Reasons,
					fmt.Sprintf("predicted GPU mem ~%.0f GiB exceeds %d GB GPU",
						*p.MaxGPUMemMiBUpper/1024, maxGPUMemGB))
				return
			}
		}
	}
}

// applyResourceSoftConstraints penalizes hosts where predicted usage is close
// to currently available resources.
func applyResourceSoftConstraints(s *Score, p *JobPrediction, m *HostMetrics) {
	if m == nil {
		return
	}

	// RAM headroom: penalize if predicted RSS > 80% of free RAM
	// Prefer upper bound for conservative estimate; fall back to mean
	rssEstimate := p.PeakRSSKBUpper
	if rssEstimate == nil {
		rssEstimate = p.PeakRSSKB
	}
	if rssEstimate != nil && m.FreeRAMKB > 0 {
		ratio := *rssEstimate / float64(m.FreeRAMKB)
		if ratio > 0.8 {
			penalty := math.Min((ratio-0.8)/0.2*2.0, 2.0)
			s.Total -= penalty
			s.Reasons = append(s.Reasons,
				fmt.Sprintf("tight RAM fit (predicted %.1f GiB, %.1f GiB free)",
					*rssEstimate/(1024*1024), float64(m.FreeRAMKB)/(1024*1024)))
		}
	}

	// GPU memory headroom
	// Prefer upper bound for conservative estimate; fall back to mean
	gpuEstimate := p.MaxGPUMemMiBUpper
	if gpuEstimate == nil {
		gpuEstimate = p.MaxGPUMemMiB
	}
	if gpuEstimate != nil && m.FreeGPUMemMiB > 0 {
		ratio := *gpuEstimate / float64(m.FreeGPUMemMiB)
		if ratio > 0.8 {
			penalty := math.Min((ratio-0.8)/0.2*2.0, 2.0)
			s.Total -= penalty
			s.Reasons = append(s.Reasons,
				fmt.Sprintf("tight GPU mem fit (predicted %.1f GiB, %.1f GiB free)",
					*gpuEstimate/1024, float64(m.FreeGPUMemMiB)/1024))
		}
	}
}

func sortScores(scores []Score) {
	for i := 1; i < len(scores); i++ {
		for j := i; j > 0; j-- {
			if betterThan(scores[j], scores[j-1]) {
				scores[j], scores[j-1] = scores[j-1], scores[j]
			}
		}
	}
}

func betterThan(a, b Score) bool {
	if a.Eligible != b.Eligible {
		return a.Eligible
	}
	return a.Total > b.Total
}

// normalizeGPUClass is a package-local alias for inventory.NormalizeGPUClass.
var normalizeGPUClass = inventory.NormalizeGPUClass

// applyPerDeviceGPUMemScoring penalizes a host based on how many of its
// matching-class GPUs have enough free VRAM for the job.
func (s *Score) applyPerDeviceGPUMemScoring(host inventory.HostSpec, c Constraints, deviceFreeMem map[string]int64, gc GPUConstraint) {

	// Determine required memory in MiB
	var requiredMiB int64
	if c.GPUMemGB > 0 {
		requiredMiB = int64(c.GPUMemGB) * 1024
	}

	// Count matching-class devices and how many have enough free VRAM
	totalMatching := 0
	withEnough := 0
	for _, gpu := range host.GPUs {
		if !gc.MatchesGPU(gpu.Class) {
			continue
		}
		for _, idx := range gpu.Indices {
			totalMatching++
			freeMiB, ok := deviceFreeMem[strconv.Itoa(idx)]
			if !ok {
				// No data for this device — assume it's available
				withEnough++
				continue
			}
			if requiredMiB == 0 || freeMiB >= requiredMiB {
				withEnough++
			}
		}
	}

	if totalMatching == 0 {
		return
	}

	if withEnough == 0 {
		// No matching device has enough VRAM — strong penalty (defeasible)
		s.Total -= 5.0
		s.Reasons = append(s.Reasons,
			fmt.Sprintf("0/%d %ss have enough free VRAM", totalMatching, c.GPUClass))
	} else if withEnough < totalMatching {
		// Some but not all — moderate penalty scaled by fraction unavailable
		fraction := float64(totalMatching-withEnough) / float64(totalMatching)
		penalty := fraction * 3.0
		s.Total -= penalty
		s.Reasons = append(s.Reasons,
			fmt.Sprintf("%d/%d %ss have enough free VRAM", withEnough, totalMatching, c.GPUClass))
	}
}

func DescribeConstraints(c Constraints) string {
	var parts []string
	if c.GPUClass != "" {
		parts = append(parts, "gpu-class="+c.GPUClass)
	}
	if c.Provider != "" {
		parts = append(parts, "provider="+c.Provider)
	}
	if c.GPUCapacityGB > 0 {
		parts = append(parts, fmt.Sprintf("gpu-capacity>=%dGB", c.GPUCapacityGB))
	}
	if c.GPUMemGB > 0 {
		parts = append(parts, fmt.Sprintf("gpu-mem>=%dGB", c.GPUMemGB))
	}
	if c.MinComputeCap != "" {
		parts = append(parts, fmt.Sprintf("compute-cap>=%s", c.MinComputeCap))
	}
	if c.MaxComputeCap != "" {
		parts = append(parts, fmt.Sprintf("compute-cap<=%s", c.MaxComputeCap))
	}
	if c.MinGLIBCXXVersion != "" {
		parts = append(parts, fmt.Sprintf("glibcxx>=%s", c.MinGLIBCXXVersion))
	}
	if len(c.Inputs) > 0 {
		parts = append(parts, fmt.Sprintf("%d inputs", len(c.Inputs)))
	}
	if hasBenchmarkTag(c.Tags) {
		parts = append(parts, db.TagBenchmark)
	}
	if db.HasRentalTag(c.Tags) {
		parts = append(parts, db.TagRental)
	}
	if db.HasInventoryTag(c.Tags) {
		parts = append(parts, db.TagInventory)
	}
	if c.Command != "" {
		cmd := c.Command
		if len(cmd) > 40 {
			cmd = cmd[:37] + "..."
		}
		parts = append(parts, fmt.Sprintf("cmd=%q", cmd))
	}
	if len(parts) == 0 {
		return "none"
	}
	return strings.Join(parts, ", ")
}

// ExplainUnplaced returns compact user-facing reasons for why local placement
// left a job unplaced.
func ExplainUnplaced(ctx context.Context, database *sql.DB, constraints Constraints) ([]string, error) {
	if db.HasRentalTag(constraints.Tags) {
		return []string{"rental-tagged job skips local placement"}, nil
	}
	if constraints.Provider != "" {
		return []string{fmt.Sprintf("provider=%s skips local placement", constraints.Provider)}, nil
	}

	scores, err := ScoreHostsWithMetrics(ctx, database, constraints, nil)
	if err != nil {
		return nil, err
	}

	type reasonGroup struct {
		reason string
		hosts  []string
	}
	reasonHosts := make(map[string][]string)
	for _, score := range scores {
		if score.Eligible {
			continue
		}
		reason := "host did not match constraints"
		if len(score.Reasons) > 0 && score.Reasons[0] != "" {
			reason = score.Reasons[0]
		}
		reasonHosts[reason] = append(reasonHosts[reason], score.Host)
	}

	reasons := []string{fmt.Sprintf("no local host matched %s", DescribeConstraints(constraints))}

	if len(reasonHosts) > 0 {
		groups := make([]reasonGroup, 0, len(reasonHosts))
		for reason, hosts := range reasonHosts {
			slices.Sort(hosts)
			groups = append(groups, reasonGroup{reason: reason, hosts: hosts})
		}
		sort.Slice(groups, func(i, j int) bool {
			if len(groups[i].hosts) != len(groups[j].hosts) {
				return len(groups[i].hosts) > len(groups[j].hosts)
			}
			return groups[i].reason < groups[j].reason
		})
		for i, group := range groups {
			if i >= 2 {
				break
			}
			reasons = append(reasons, fmt.Sprintf("%d host%s: %s", len(group.hosts), pluralSuffix(len(group.hosts)), group.reason))
		}
	}

	if db.HasInventoryTag(constraints.Tags) {
		reasons = append(reasons, "inventory-tagged job will not use rental GPUs")
	}
	return reasons, nil

}

func pluralSuffix(n int) string {
	if n == 1 {
		return ""
	}
	return "s"
}

// FormatPlacementDetail builds a compact detail string for oplog entries.
func FormatPlacementDetail(result *PlacementResult) string {
	if result == nil {
		return ""
	}
	var b strings.Builder
	b.WriteString("selected=")
	b.WriteString(result.Host)

	// Scores
	if len(result.Scores) > 0 {
		b.WriteString(" scores=")
		for i, s := range result.Scores {
			if i > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, "%s:%.1f", s.Host, s.Total)
			if !s.Eligible {
				b.WriteString("(x)")
			}
		}
	}

	// Metrics summary (sorted for deterministic output)
	if len(result.Metrics) > 0 {
		metricHosts := make([]string, 0, len(result.Metrics))
		for host := range result.Metrics {
			metricHosts = append(metricHosts, host)
		}
		sort.Strings(metricHosts)
		b.WriteString(" metrics=")
		for i, host := range metricHosts {
			if i > 0 {
				b.WriteString(",")
			}
			m := result.Metrics[host]
			fmt.Fprintf(&b, "%s:{cpu:%d,gpu:%d,q:%d}", host, m.CPUPercent, m.GPUPercent, m.QueueDepth)
		}
	}

	return b.String()
}

// FormatHostMetricsDetail builds a compact detail string for a single host's metrics oplog entry.
func FormatHostMetricsDetail(m *HostMetrics) string {
	if m == nil {
		return ""
	}
	var b strings.Builder
	fmt.Fprintf(&b, "cpu=%d gpu=%d ram=%d q=%d", m.CPUPercent, m.GPUPercent, m.RAMPercent, m.QueueDepth)
	if len(m.GPUDeviceFreeMemMiB) > 0 {
		indices := make([]string, 0, len(m.GPUDeviceFreeMemMiB))
		for idx := range m.GPUDeviceFreeMemMiB {
			indices = append(indices, idx)
		}
		sort.Strings(indices)
		b.WriteString(" gpu_free=")
		for i, idx := range indices {
			if i > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, "%s:%d", idx, m.GPUDeviceFreeMemMiB[idx])
		}
	}
	return b.String()
}

// FormatScoreRejectionDetail summarizes why on-prem scoring did not produce an
// eligible host. It is intentionally compact for oplog forensics.
func FormatScoreRejectionDetail(scores []Score, limit int) string {
	if len(scores) == 0 {
		return "no host scores"
	}
	if limit <= 0 || limit > len(scores) {
		limit = len(scores)
	}
	var b strings.Builder
	for i := 0; i < limit; i++ {
		if i > 0 {
			b.WriteString("; ")
		}
		score := scores[i]
		b.WriteString(score.Host)
		b.WriteString(": ")
		if score.Eligible {
			b.WriteString("eligible")
			continue
		}
		reason := strings.Join(score.Reasons, ", ")
		if reason == "" {
			reason = "ineligible"
		}
		b.WriteString(reason)
	}
	if len(scores) > limit {
		fmt.Fprintf(&b, "; +%d more", len(scores)-limit)
	}
	return b.String()
}

// DriverMajor returns the major component of a dotted NVIDIA driver version
// ("550.90.07" -> 550), or 0 when the version is empty or unparseable. Callers
// outside placement use it to compare an observed driver against a declared
// floor without reimplementing the parse.
func DriverMajor(version string) int { return driverMajor(version) }

func driverMajor(version string) int {
	version = strings.TrimSpace(version)
	if version == "" {
		return 0
	}
	token := strings.Fields(version)[0]
	major, err := strconv.Atoi(strings.SplitN(token, ".", 2)[0])
	if err != nil || major < 0 {
		return 0
	}
	return major
}

func compareDottedVersion(a, b string) int {
	as := splitVersionInts(a)
	bs := splitVersionInts(b)
	n := len(as)
	if len(bs) > n {
		n = len(bs)
	}
	for i := 0; i < n; i++ {
		ai, bi := 0, 0
		if i < len(as) {
			ai = as[i]
		}
		if i < len(bs) {
			bi = bs[i]
		}
		if ai < bi {
			return -1
		}
		if ai > bi {
			return 1
		}
	}
	return 0
}

func splitVersionInts(version string) []int {
	var out []int
	for _, part := range strings.Split(strings.TrimSpace(version), ".") {
		n, err := strconv.Atoi(part)
		if err != nil {
			break
		}
		out = append(out, n)
	}
	return out
}

// Benchmark idle thresholds — reads the same env vars as runner.DefaultBenchmarkConfig()
// to stay in sync without creating an import cycle.
var (
	benchmarkCPUThreshold = intFromEnvOrDefault("WEFT_BENCHMARK_CPU", 5)
	benchmarkGPUThreshold = intFromEnvOrDefault("WEFT_BENCHMARK_GPU", 5)
	benchmarkRAMThreshold = intFromEnvOrDefault("WEFT_BENCHMARK_RAM", 20)
)

func intFromEnvOrDefault(key string, defaultVal int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return defaultVal
}

// hasBenchmarkTag returns true if tags contain the benchmark-isolation tag.
func hasBenchmarkTag(tags []string) bool {
	return db.HasBenchmarkTag(tags)
}

// hasComputeIntensiveTag returns true if tags contain the cpu-intensive tag
// (including legacy spellings, via canonicalization).
func hasComputeIntensiveTag(tags []string) bool {
	return db.HasCPUIntensiveTag(tags)
}

// applyComputeIntensiveScoring adds a bonus proportional to the host's effective
// free compute capacity: CPUCores × CPUFactor × idle fraction. With live metrics,
// hosts running GPU workloads that consume CPU are naturally penalized. Without
// metrics, raw capacity (cores × factor) is used.
func applyComputeIntensiveScoring(s *Score, host inventory.HostSpec, metrics *HostMetrics) {
	capacity := float64(host.CPUCores) * host.CPUPerformance()
	if metrics != nil && metrics.CPUPercent > 0 {
		idleFraction := 1.0 - float64(metrics.CPUPercent)/100.0
		effective := capacity * idleFraction
		// Normalize: bonus of up to +5 scaled by effective capacity.
		// 100 effective cores = +5, linearly down.
		bonus := math.Min(effective/100.0*5.0, 5.0)
		s.Total += bonus
		s.Reasons = append(s.Reasons,
			fmt.Sprintf("cpu-intensive: %.0f effective cores (%.0f × %.0f%% idle, +%.1f)",
				effective, capacity, idleFraction*100, bonus))
	} else {
		bonus := math.Min(capacity/100.0*5.0, 5.0)
		s.Total += bonus
		s.Reasons = append(s.Reasons,
			fmt.Sprintf("cpu-intensive: %.0f capacity (%.0f cores × %.2fx, +%.1f)",
				capacity, float64(host.CPUCores), host.CPUPerformance(), bonus))
	}
}

func benchmarkIdleCheck(database *sql.DB, host string, metrics *HostMetrics) string {
	if metrics == nil {
		return "no live metrics (benchmark requires idle verification)"
	}

	// Check for active weft jobs on this host
	if database != nil {
		active, err := db.CountQueueRunnerActiveByHost(database, host)
		if err == nil && active > 0 {
			return fmt.Sprintf("%d active weft jobs (benchmark requires idle host)", active)
		}
	}

	if metrics.CPUPercent > benchmarkCPUThreshold {
		return fmt.Sprintf("CPU %d%% > %d%% (benchmark requires idle host)", metrics.CPUPercent, benchmarkCPUThreshold)
	}
	if metrics.GPUPercent > benchmarkGPUThreshold {
		return fmt.Sprintf("GPU %d%% > %d%% (benchmark requires idle host)", metrics.GPUPercent, benchmarkGPUThreshold)
	}
	if metrics.RAMPercent > benchmarkRAMThreshold {
		return fmt.Sprintf("RAM %d%% > %d%% (benchmark requires idle host)", metrics.RAMPercent, benchmarkRAMThreshold)
	}

	return ""
}
