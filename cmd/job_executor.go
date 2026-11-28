package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/runner"
	"github.com/osteele/weft/internal/session"
	"github.com/osteele/weft/internal/workdir"
)

// startJobOptions controls how a job is started immediately on the remote host.
type startJobOptions struct {
	Host        string
	WorkingDir  string
	Command     string
	Description string
	EnvVars     []string
	Tags        []string
	GPUMemGB    *int
	Timeout     string
	OnPrepared  func(info StartJobPreparedInfo)
}

// StartJobPreparedInfo exposes metadata about the job once it has an ID.
type StartJobPreparedInfo struct {
	JobID       int64
	Host        string
	WorkingDir  string
	Command     string
	Description string
}

// startJobResult reports the outcome of the start operation.
type startJobResult struct {
	Info            StartJobPreparedInfo
	DeferredToQueue bool
}

func startJob(database *sql.DB, opts startJobOptions) (*startJobResult, error) {
	if opts.WorkingDir == "" {
		var err error
		opts.WorkingDir, err = session.DefaultWorkingDir()
		if err != nil {
			return nil, fmt.Errorf("get working dir: %w", err)
		}
	}

	// Always queue — the sync worker / queue runner handles actual execution.
	gpu := extractGPUFromEnvVars(opts.EnvVars)
	res, err := queueJob(database, queueJobOptions{
		Host:        opts.Host,
		WorkingDir:  opts.WorkingDir,
		Command:     opts.Command,
		Description: opts.Description,
		EnvVars:     opts.EnvVars,
		Tags:        opts.Tags,
		GPU:         gpu,
		GPUMemGB:    opts.GPUMemGB,
	})
	if err != nil {
		return nil, err
	}

	info := StartJobPreparedInfo{
		JobID:       res.JobID,
		Host:        opts.Host,
		WorkingDir:  opts.WorkingDir,
		Command:     opts.Command,
		Description: opts.Description,
	}

	if opts.OnPrepared != nil {
		opts.OnPrepared(info)
	}

	return &startJobResult{
		Info:            info,
		DeferredToQueue: true,
	}, nil
}

type queueJobResult struct {
	JobID         int64
	Deferred      bool // Always false — kept for callers that check it
	secretImports *secretImportTransaction
}

// queueJobOptions controls adding a job to a remote queue.
type queueJobOptions struct {
	Host             string
	WorkingDir       string
	Command          string
	Description      string
	Project          string
	SubmitterSession string
	EnvVars          []string
	SecretImports    []pendingSecretImport
	Tags             []string
	GPU              string // Explicit GPU setting (extracted from EnvVars or set directly)
	GPUClass         string // GPU class name (e.g., "A100") — resolved to device at runtime
	GPUMemGB         *int   // GPU memory reservation in GB per device
	GPUMemStrict     bool   // Apply exact GPU memory floor when resolving from explicit GPUMemGB.
	GPUMemMaxGB      *int   // Legacy GPU memory upper metadata; ignored by placement
	CPUCores         int
	CPUMemGB         int
	HostMemGB        int
	CPUReserveCores  int
	SetupPolicy      string
	Interconnect     string
	Platform         string
	Dependencies     []queueDependency
	AutoStart        bool
	Inputs           []string // Data asset refs (e.g., "hf:meta-llama/Llama-3-8B")
	BestEffortInputs []string
	Outputs          []string // Data asset refs (e.g., "checkpoint:llama-ft-v1")
	OutputDirs       []string // Convention-based output directories from .weft.toml
	Produces         []string // Artifact specs this job produces
	Needs            []string // Artifact specs this job needs
	Payloads         []db.JobPayload
	CloudAfter       []db.JobDependencyRef
	CloudNeeds       []string
	Disk             *db.JobDiskMetadata
	Source           *db.JobSourceMetadata
	// Publication carries the submit-time sealed capture references for the
	// captured source, so the admission binds the canonical origins in the
	// same transaction that records the job.
	Publication                 *db.PublicationAdmissionMetadata
	Attributes                  map[string]string
	WallTimeSeconds             int
	AllocationCheckpoint        *dataplane.AllocationCheckpointSpec
	GPUIdleTimeoutSeconds       *int
	StdoutSilenceTimeoutSeconds *int
	// InputsReplacedByCLI records the submission's explicit --input
	// replacement of the script's PEP 723 inputs; see db.JobMetadata.
	InputsReplacedByCLI bool
	// AutoInputsSuppressed records the submission's explicit --no-auto-inputs
	// suppression of fresh inference; see db.JobMetadata.
	AutoInputsSuppressed bool
	CLIOverrides         *db.CLIResourceOverrides
	WarningWriter        io.Writer
	MaxComputeCap        string
	// DuplicateRunRisk is the job's own duplicate-run-risk policy. Empty
	// takes the script's [tool.weft] duplicate-run-risk, if any; with
	// neither, the global setting applies. See db.JobMetadata.
	DuplicateRunRisk db.JobDuplicateRunRisk
	// SubmitToken makes the admission participate in the idempotency
	// contract: under the record transaction, a token that already binds a
	// job deduplicates to it and a fenced token is refused, exactly as for
	// direct submissions. Empty (the default) leaves the admission unkeyed.
	SubmitToken string
	// SubmissionNonce identifies this invocation's own record, so a caller
	// can tell a fresh admission from a deduplicated return the way direct
	// submissions do. Empty (the default) records no nonce.
	SubmissionNonce string
}

type queueDependency struct {
	JobID        int64
	AllowFailure bool
}

// resolveGPUMemGB returns the GPU memory reservation based on explicit flag, GPU, and GPU class.
// If gpuMemFlag > 0, use it. If GPU or GPU class is involved but no explicit flag, default to defaultGPUMemGB.
// Returns nil if no GPU involvement.
func resolveGPUMemGB(gpuMemFlag int, gpu string, gpuClass string) *int {
	if gpuMemFlag > 0 {
		return &gpuMemFlag
	}
	if gpu != "" || gpuClass != "" {
		defaultMem := defaultGPUMemGB
		return &defaultMem
	}
	return nil
}

// isNumericGPU returns true if the string looks like a GPU device index (digits and commas only).
func isNumericGPU(s string) bool {
	if s == "" {
		return false
	}
	for _, c := range s {
		if c != ',' && (c < '0' || c > '9') {
			return false
		}
	}
	return true
}

// buildCloudDependencyMetadata returns a JobMetadata carrying CloudAfter /
// CloudNeeds, or nil if both are empty. This helper is used by all submission
// paths so the metadata is persisted atomically as part of RecordQueuedJob —
// a separate SetJobMetadata call after RecordQueuedJob leaves a window in
// which the sync worker can dispatch the job before the metadata is written,
// silently skipping cloud artifact staging.
func buildCloudDependencyMetadata(cloudAfter []db.JobDependencyRef, cloudNeeds []string) *db.JobMetadata {
	if len(cloudAfter) == 0 && len(cloudNeeds) == 0 {
		return nil
	}
	meta := &db.JobMetadata{
		Dependencies: &db.JobDependencyMetadata{},
	}
	if len(cloudAfter) > 0 {
		meta.Dependencies.CloudAfter = append([]db.JobDependencyRef(nil), cloudAfter...)
	}
	if len(cloudNeeds) > 0 {
		meta.Dependencies.CloudNeeds = append([]string(nil), cloudNeeds...)
	}
	return meta
}

// extractGPUFromEnvVars finds and returns the CUDA_VISIBLE_DEVICES value from env vars
func extractGPUFromEnvVars(envVars []string) string {
	for _, ev := range envVars {
		if strings.HasPrefix(ev, "CUDA_VISIBLE_DEVICES=") {
			return strings.TrimPrefix(ev, "CUDA_VISIBLE_DEVICES=")
		}
	}
	return ""
}

// queueJob records a job locally via RecordQueuedJob (DB-only, no SSH).
// The caller is responsible for calling syncHostWithProgress to push to the remote.
// submitterSession returns the agent session id to record on jobs submitted by
// this process, or "" when the caller exported none. Reading the environment is
// only correct here in cmd/, where the process was invoked by the submitter
// itself; see config.Config.SubmitterSession for why a daemon must not.
func submitterSession() string {
	cfg, err := config.Load()
	if err != nil {
		return ""
	}
	return cfg.SubmitterSession()
}

func effectiveSubmitterSession(explicit string) string {
	if explicit = strings.TrimSpace(explicit); explicit != "" {
		return explicit
	}
	return submitterSession()
}

func queueJob(database *sql.DB, opts queueJobOptions) (*queueJobResult, error) {
	gpu := opts.GPU
	if gpu == "" {
		gpu = extractGPUFromEnvVars(opts.EnvVars)
	}
	localDir := workdir.ResolveLocal(opts.WorkingDir)
	cpuCores := opts.CPUCores
	cpuMemGB := opts.CPUMemGB
	hostMemGB := opts.HostMemGB
	interconnect := strings.TrimSpace(opts.Interconnect)
	cliOverrides := opts.CLIOverrides
	if hostMemGB > 0 && (cliOverrides == nil || cliOverrides.HostMemGB == nil) {
		cliOverrides = ensureQueueCLIOverrides(cliOverrides)
		mem := hostMemGB
		cliOverrides.HostMemGB = &mem
	}
	platform := opts.Platform
	if platform == "" && cliOverrides != nil {
		platform = cliOverrides.Platform
	}
	scriptMeta, err := dataloc.ScanScriptMeta(localDir, opts.Command)
	if err != nil {
		return nil, err
	}
	if scriptMeta != nil {
		if cpuCores == 0 && scriptMeta.CPUCores > 0 {
			cpuCores = scriptMeta.CPUCores
			cliOverrides = ensureQueueCLIOverrides(cliOverrides)
			cores := scriptMeta.CPUCores
			cliOverrides.CPUCores = &cores
		}
		cpuMemOverrideSet := cliOverrides != nil && cliOverrides.CPUMemGB != nil
		if cpuMemGB == 0 && !cpuMemOverrideSet && scriptMeta.CPUMemGB > 0 {
			strict := scriptMeta.CPUMemStrict != nil && *scriptMeta.CPUMemStrict
			cpuMemGB = db.EffectiveCPUMemGB(scriptMeta.CPUMemGB, strict)
			cliOverrides = ensureQueueCLIOverrides(cliOverrides)
			mem := scriptMeta.CPUMemGB
			cliOverrides.CPUMemGB = &mem
			if strict {
				cliOverrides.CPUMemStrict = &strict
			}
		}
		hostMemOverrideSet := cliOverrides != nil && cliOverrides.HostMemGB != nil
		if hostMemGB == 0 && !hostMemOverrideSet && scriptMeta.HostMemGB > 0 {
			hostMemGB = scriptMeta.HostMemGB
			cliOverrides = ensureQueueCLIOverrides(cliOverrides)
			mem := hostMemGB
			cliOverrides.HostMemGB = &mem
		}
		if interconnect == "" && scriptMeta.Interconnect != "" {
			normalized, normalizeErr := normalizeInterconnect(scriptMeta.Interconnect)
			if normalizeErr != nil {
				return nil, normalizeErr
			}
			interconnect = normalized
			cliOverrides = ensureQueueCLIOverrides(cliOverrides)
			cliOverrides.Interconnect = interconnect
		}
		if platform == "" {
			platform = scriptMeta.Platform
		}
		if opts.DuplicateRunRisk == "" && scriptMeta.DuplicateRunRisk != "" {
			policy, policyErr := db.ParseJobDuplicateRunRisk(scriptMeta.DuplicateRunRisk)
			if policyErr != nil {
				return nil, fmt.Errorf("script metadata: %w", policyErr)
			}
			opts.DuplicateRunRisk = policy
		}
	}
	if cliOverrides != nil && cliOverrides.GPUMemGB != nil && opts.GPUMemGB == nil {
		opts.GPUMemGB = cliOverrides.GPUMemGB
		if cliOverrides.GPUMemStrict != nil {
			opts.GPUMemStrict = *cliOverrides.GPUMemStrict
		}
	}
	// Explicit CPU intent from the caller or the recorded submission (for
	// example `weft run --gpu cpu --after N`) outranks script GPU defaults.
	callerCPU, err := cpuGPUSelection(opts.GPU, opts.GPUClass)
	if err != nil {
		return nil, err
	}
	cpuOnly := callerCPU || cliOverridesSelectCPU(cliOverrides)
	// Queue submissions use the same script-declared selector and workload
	// reservation as direct submissions. A capacity floor does not replace
	// an independently declared gpu-mem workload reservation.
	if scriptMeta != nil {
		if (opts.GPU == "" || isNumericGPU(opts.GPU)) && opts.GPUClass == "" && !cpuOnly {
			metaCPU, metaErr := scriptMetaCPUSelection(scriptMeta)
			if metaErr != nil {
				return nil, metaErr
			}
			cpuOnly = metaCPU
			if !metaCPU && gpu == "" {
				gpu = scriptMeta.GPU
				if gpu == "" {
					opts.GPUClass = scriptMeta.GPUClass
				}
			}
		}
		if !cpuOnly && opts.GPUMemGB == nil && scriptMeta.GPUMemGB > 0 {
			v := scriptMeta.GPUMemGB
			opts.GPUMemGB = &v
			opts.GPUMemStrict = scriptMeta.GPUMemStrict != nil && *scriptMeta.GPUMemStrict
		}
	}
	if cpuOnly {
		// Canonical no-GPU request before estimation, persistence and placement.
		memGB, memMaxGB := 0, 0
		if opts.GPUMemGB != nil {
			memGB = *opts.GPUMemGB
		}
		if opts.GPUMemMaxGB != nil {
			memMaxGB = *opts.GPUMemMaxGB
		}
		pin := gpu
		if callerCPU {
			pin = extractGPUFromEnvVars(opts.EnvVars)
		}
		if err := validateCPUOnlyRequest(0, memGB, memMaxGB, pin); err != nil {
			return nil, err
		}
		gpu, opts.GPU, opts.GPUClass, opts.GPUMemGB, opts.GPUMemMaxGB = "", "", "", nil, nil
	}
	if gpu != "" && !isNumericGPU(gpu) {
		class, capacity, parseErr := parseGPUFlag(gpu)
		if parseErr != nil {
			return nil, parseErr
		}
		if opts.GPUClass == "" {
			opts.GPUClass = class
		}
		gpu = ""
		if capacity > 0 {
			cliOverrides = ensureQueueCLIOverrides(cliOverrides)
			if opts.GPUMemGB != nil {
				if cliOverrides.GPUCapacityGB == nil {
					cliOverrides.GPUCapacityGB = &capacity
				}
			} else {
				opts.GPUMemGB = &capacity
				opts.GPUMemStrict = true
			}
		}
	}
	platform, err = compat.NormalizePlatform(platform)
	if err != nil {
		return nil, err
	}
	if platform != "" {
		cliOverrides = ensureQueueCLIOverrides(cliOverrides)
		cliOverrides.Platform = platform
	}
	cfg, _ := loadPredictorConfig()
	gpuMemGB, gpuMemMaxGB, _ := resolveEffectiveGPUMemAndCeiling(cfg, opts.GPUMemGB, opts.GPUMemMaxGB, gpu, opts.GPUClass, opts.GPUMemStrict, false, opts.Host, opts.Project, opts.Command, 0)
	if opts.GPUMemMaxGB != nil {
		gpuMemMaxGB = opts.GPUMemMaxGB
	}
	gpuMem := 0
	if gpuMemGB != nil {
		gpuMem = *gpuMemGB
	}
	gpuMemMax := 0
	if gpuMemMaxGB != nil {
		gpuMemMax = *gpuMemMaxGB
	}
	resolvedConstraints, err := placement.ResolveConstraints(placement.ConstraintSource{
		GPUClass:     opts.GPUClass,
		GPUMemGB:     gpuMem,
		GPUMemMaxGB:  gpuMemMax,
		CPUCores:     cpuCores,
		CPUMemGB:     cpuMemGB,
		HostMemGB:    hostMemGB,
		Interconnect: interconnect,
		Platform:     platform,
		Inputs:       opts.Inputs,
		Command:      opts.Command,
		Project:      opts.Project,
		Tags:         opts.Tags,
		LocalDir:     localDir,
		SetupPolicy:  opts.SetupPolicy,
		CLIOverrides: cliOverrides,
	})
	if err != nil {
		return nil, err
	}
	if err := validatePinnedHostQueueGate(opts.Host, resolvedConstraints.Constraints); err != nil {
		return nil, err
	}

	metadata := buildJobExecutorMetadata(opts.CloudAfter, opts.CloudNeeds, opts.Source, opts.WallTimeSeconds, opts.GPUIdleTimeoutSeconds, opts.StdoutSilenceTimeoutSeconds, opts.InputsReplacedByCLI, opts.AutoInputsSuppressed)
	if opts.AllocationCheckpoint != nil {
		if metadata == nil {
			metadata = &db.JobMetadata{}
		}
		spec := *opts.AllocationCheckpoint
		metadata.AllocationCheckpoint = &spec
	}
	if opts.SubmissionNonce != "" {
		if metadata == nil {
			metadata = &db.JobMetadata{}
		}
		metadata.SubmissionNonce = opts.SubmissionNonce
	}
	if opts.DuplicateRunRisk != "" {
		policy, err := db.ParseJobDuplicateRunRisk(string(opts.DuplicateRunRisk))
		if err != nil {
			return nil, err
		}
		if metadata == nil {
			metadata = &db.JobMetadata{}
		}
		metadata.DuplicateRunRisk = policy
	}
	params := ops.QueueJobParams{
		Host:             opts.Host,
		WorkingDir:       opts.WorkingDir,
		Command:          opts.Command,
		Description:      opts.Description,
		Project:          opts.Project,
		EnvVars:          opts.EnvVars,
		Tags:             opts.Tags,
		GPU:              gpu,
		GPUClass:         opts.GPUClass,
		GPUMemGB:         gpuMemGB,
		GPUMemMaxGB:      gpuMemMaxGB,
		Interconnect:     interconnect,
		Platform:         platform,
		CPUCores:         cpuCores,
		CPUReserveCores:  opts.CPUReserveCores,
		SetupPolicy:      opts.SetupPolicy,
		DepSpec:          encodeQueueDependencies(opts.Dependencies),
		Inputs:           opts.Inputs,
		BestEffortInputs: opts.BestEffortInputs,
		Outputs:          opts.Outputs,
		OutputDirs:       opts.OutputDirs,
		Produces:         opts.Produces,
		Needs:            opts.Needs,
		Payloads:         opts.Payloads,
		Attributes:       opts.Attributes,
		Metadata:         metadata,
		Disk:             opts.Disk,
		CLIOverrides:     cliOverrides,
		MaxComputeCap:    opts.MaxComputeCap,
		SubmitToken:      opts.SubmitToken,
		SubmitterSession: effectiveSubmitterSession(opts.SubmitterSession),
		Publication:      opts.Publication,
	}

	var jobID int64
	secretImports, admissionErr := admitWithSecretImports(opts.SecretImports, func() error {
		var recordErr error
		jobID, recordErr = ops.RecordQueuedJob(database, params)
		return recordErr
	})
	if admissionErr != nil {
		return nil, fmt.Errorf("record queued job: %w", admissionErr)
	}
	if opts.WarningWriter != nil && opts.CLIOverrides != nil &&
		strings.TrimSpace(opts.CLIOverrides.Host) != "" &&
		strings.TrimSpace(opts.CLIOverrides.Host) == strings.TrimSpace(opts.Host) {
		cordoned, _, cordonErr := db.IsInventoryExecutionTargetCordoned(context.Background(), database, opts.Host)
		if cordonErr == nil && cordoned {
			_, _ = fmt.Fprintf(opts.WarningWriter, "Job is queued and will wait until host %s is uncordoned.\n", opts.Host)
		}
	}

	return &queueJobResult{
		JobID:         jobID,
		secretImports: secretImports,
	}, nil
}

func buildJobExecutorMetadata(cloudAfter []db.JobDependencyRef, cloudNeeds []string, source *db.JobSourceMetadata, wallTimeSeconds int, gpuIdleTimeoutSeconds, stdoutSilenceTimeoutSeconds *int, inputsReplacedByCLI, autoInputsSuppressed bool) *db.JobMetadata {
	meta := buildCloudDependencyMetadata(cloudAfter, cloudNeeds)
	if meta == nil && source == nil && wallTimeSeconds <= 0 && gpuIdleTimeoutSeconds == nil && stdoutSilenceTimeoutSeconds == nil && !inputsReplacedByCLI && !autoInputsSuppressed {
		return nil
	}
	if meta == nil {
		meta = &db.JobMetadata{}
	}
	meta.Source = source
	meta.WallTimeSeconds = wallTimeSeconds
	meta.GPUIdleTimeoutSeconds = gpuIdleTimeoutSeconds
	meta.StdoutSilenceTimeoutSeconds = stdoutSilenceTimeoutSeconds
	meta.InputsReplacedByCLI = inputsReplacedByCLI
	meta.AutoInputsSuppressed = autoInputsSuppressed
	return meta
}

func ensureQueueCLIOverrides(overrides *db.CLIResourceOverrides) *db.CLIResourceOverrides {
	if overrides != nil {
		return overrides
	}
	return &db.CLIResourceOverrides{}
}

func applyEnvMap(env map[string]string) []string {
	if len(env) == 0 {
		return nil
	}
	keys := make([]string, 0, len(env))
	for k := range env {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	vars := make([]string, 0, len(keys))
	for _, k := range keys {
		vars = append(vars, fmt.Sprintf("%s=%s", k, env[k]))
	}
	return vars
}

// mergeEnvVarsByKey merges two "KEY=value" slices with key-based dedup.
// Values from overlay replace values from base when the key matches.
// New keys from overlay are appended.
func mergeEnvVarsByKey(base, overlay []string) []string {
	if len(overlay) == 0 {
		return base
	}
	if len(base) == 0 {
		return overlay
	}
	result := make([]string, 0, len(base)+len(overlay))
	replaced := make(map[string]bool)
	for _, ov := range overlay {
		k, _, _ := strings.Cut(ov, "=")
		replaced[k] = true
	}
	for _, bv := range base {
		k, _, _ := strings.Cut(bv, "=")
		if !replaced[k] {
			result = append(result, bv)
		}
	}
	result = append(result, overlay...)
	return result
}

func encodeQueueDependencies(deps []queueDependency) string {
	if len(deps) == 0 {
		return ""
	}
	parts := make([]string, 0, len(deps))
	for _, dep := range deps {
		if dep.JobID <= 0 {
			continue
		}
		part := fmt.Sprintf("%d", dep.JobID)
		if dep.AllowFailure {
			part += ":any"
		}
		parts = append(parts, part)
	}
	return strings.Join(parts, ",")
}

func ensureSameHostDependency(database *sql.DB, depID int64, host string) error {
	if depID <= 0 {
		return fmt.Errorf("invalid dependency job ID %d", depID)
	}
	job, err := db.GetJobByID(database, depID)
	if err != nil {
		return fmt.Errorf("lookup dependency job %s: %w", ids.FormatJobID(depID), err)
	}
	if job == nil {
		return fmt.Errorf("dependency job %s not found", ids.FormatJobID(depID))
	}
	if job.IsRentalJob() || strings.TrimSpace(job.Host) == "" {
		return nil
	}
	if job.Host != host {
		return fmt.Errorf("dependency job %s runs on host %s, target on %s: %w", ids.FormatJobID(depID), job.Host, host, errCrossHostDep)
	}
	return nil
}

func resolveDependencyForTarget(database *sql.DB, depID int64, host string, allowFailure bool) (*queueDependency, *db.JobDependencyRef, error) {
	if depID <= 0 {
		return nil, nil, fmt.Errorf("invalid dependency job ID %d", depID)
	}
	job, err := db.GetJobByID(database, depID)
	if err != nil {
		return nil, nil, fmt.Errorf("lookup dependency job %s: %w", ids.FormatJobID(depID), err)
	}
	if job == nil {
		return nil, nil, fmt.Errorf("dependency job %s not found", ids.FormatJobID(depID))
	}
	if job.IsRentalJob() || strings.TrimSpace(job.Host) == "" {
		ref := &db.JobDependencyRef{JobID: depID, AllowFailure: allowFailure}
		return nil, ref, nil
	}
	if strings.TrimSpace(host) != "" && job.Host != host {
		return nil, nil, fmt.Errorf("dependency job %s runs on host %s, target on %s: %w", ids.FormatJobID(depID), job.Host, host, errCrossHostDep)
	}
	return &queueDependency{JobID: depID, AllowFailure: allowFailure}, nil, nil
}

// artifactLocality records which inventory hosts store the producer outputs a
// submission's `--needs` reference. Storage location is a placement preference,
// never an execution target by itself: see artifactLocalityTarget.
type artifactLocality struct {
	// Hosts lists each distinct inventory producer host in first-seen order.
	// It is empty when every producer is rental/unplaced or when rental or
	// provider intent keeps the consumer off inventory hosts.
	Hosts []string
}

// Host returns the single inventory host that stores every inventory-produced
// artifact, or "" when there is none or the producers span several hosts.
func (l artifactLocality) Host() string {
	if len(l.Hosts) != 1 {
		return ""
	}
	return l.Hosts[0]
}

// resolveArtifactNeedsPlacement validates `--needs` specs and reports where
// inventory producers stored them. All specs are returned in a single slice,
// stored on jobs.needs and later resolved at placement/launch time (see
// internal/campaign/needs_classify.go) into exact-attempt R2-backed CloudNeeds
// once the producer's authoritative attempt has published them. Producer
// co-location is never a rental backing.
//
// An explicit (or inherited/positional) host remains a hard constraint: a
// producer stored on a different inventory host is refused. Without one, the
// returned locality is only a preference; it never chooses the execution host
// (wb300). The submission path weighs it with artifactLocalityTarget against
// the consumer's resolved constraints.
//
// Rental/provider tags exclude inventory producer-host affinity without
// changing artifact validation. The submission path separately validates an
// explicit host against that placement intent (FastSubmitOnPremReuse).
func resolveArtifactNeedsPlacement(ctx context.Context, database *sql.DB, needs []string, host string, placementTags []string) (artifactLocality, []string, error) {
	explicitHost := strings.TrimSpace(host)
	// Inventory affinity is meaningless for submissions that rental or
	// provider placement will keep off inventory hosts entirely.
	excludesInventoryPlacement := db.HasRentalTag(placementTags)
	if !excludesInventoryPlacement {
		if _, requested := db.RequestedProvider(placementTags); requested {
			excludesInventoryPlacement = true
		}
	}
	var locality artifactLocality
	seenHosts := make(map[string]bool)
	out := make([]string, 0, len(needs))
	r2Client := buildArtifactR2Client()
	resolutionCache := make(map[int64]jobArtifactResolution)
	jobCache := make(map[string]*db.Job)

	for _, spec := range needs {
		parsed, err := runner.ParseNeedsSpec(spec)
		if err != nil {
			return artifactLocality{}, nil, err
		}

		// Named assets are R2-staged at launch time and do not pin placement
		// to any specific host. Skip the producer-job resolution path.
		if parsed.IsAsset() {
			out = append(out, spec)
			continue
		}

		job := jobCache[spec]
		if job == nil {
			job, err = db.ResolveArtifactProducer(ctx, database, parsed.Path, parsed.Version)
			if err != nil {
				return artifactLocality{}, nil, fmt.Errorf("lookup artifact producer job %s: %w", ids.FormatJobID(parsed.Version), err)
			}
			if job == nil {
				return artifactLocality{}, nil, fmt.Errorf("artifact producer job %s not found", ids.FormatJobID(parsed.Version))
			}
			jobCache[spec] = job
		}

		if err := validateNeedsPath(spec, parsed.Path, job, database, r2Client, resolutionCache); err != nil {
			return artifactLocality{}, nil, err
		}

		// On-prem producer: record where its outputs are stored. SSH queue
		// runners on that host reuse the shared filesystem and producer
		// marker; R2-pull and source-pinned runners resolve the completed
		// attempt's publication into a staged ArtifactNeed at dispatch.
		// Rental and unplaced producers are classified later at launch time.
		// Consumers whose placement intent excludes inventory (rental tag or
		// reserved provider tag) record no locality: no inventory host will
		// be considered for them.
		if !excludesInventoryPlacement && !job.IsRentalJob() && strings.TrimSpace(job.Host) != "" {
			producerHost := strings.TrimSpace(job.Host)
			if explicitHost != "" && producerHost != explicitHost {
				return artifactLocality{}, nil, fmt.Errorf("artifact dependency %q is on host %s, but target host is %s", spec, producerHost, explicitHost)
			}
			if !seenHosts[producerHost] {
				seenHosts[producerHost] = true
				locality.Hosts = append(locality.Hosts, producerHost)
			}
		}
		out = append(out, spec)
	}

	return locality, out, nil
}

func needsContainNamedAsset(needs []string) bool {
	for _, spec := range needs {
		parsed, err := runner.ParseNeedsSpec(spec)
		if err == nil && parsed.IsAsset() {
			return true
		}
	}
	return false
}

func localityRequiresRunnerState(payloadCount int, needs []string, hosts []string, constraints placement.Constraints) bool {
	if ops.RequiresRunnerStateForPayloadCount(payloadCount) {
		return true
	}
	if !needsContainNamedAsset(needs) || len(hosts) != 1 {
		return false
	}
	return ops.HostUsesR2Queue(hosts[0]) || constraints.RequiresPinnedSource
}

// artifactLocalityTarget decides whether an automatic submission (no explicit,
// inherited or positional host) should reuse the single inventory host that
// stores its producer artifacts. The host must pass the full automatic-placement
// scorer, including resource, cordon, opt-in-only, benchmark and input-locality
// gates. Artifact storage cannot impose a host automatic placement would reject.
//
// When no host is returned, the reason explains why and the submission keeps
// ordinary automatic placement: an eligible inventory host chosen by the
// shared scorer, or unplaced for normal rental selection when tags permit.
// Execution then needs portable evidence: source-pinned and rental runtimes
// resolve the producer's completed, published attempt and stay deferred until
// it exists. Rental/provider/inventory tags are left exactly as submitted.
func artifactLocalityTarget(ctx context.Context, database *sql.DB, locality artifactLocality, constraints placement.Constraints, r2Client *r2.Client, requireRunnerState bool) (string, string, error) {
	if len(locality.Hosts) == 0 {
		return "", "", nil
	}
	if len(locality.Hosts) > 1 {
		return "", fmt.Sprintf("artifact producers are stored on several hosts (%s), so none is preferred", strings.Join(locality.Hosts, ", ")), nil
	}
	host := locality.Hosts[0]
	metrics, recent, err := placement.RecentHostMetrics(database, []string{host}, db.HostInfoStaleThreshold)
	if err != nil {
		return "", "", err
	}
	if !recent {
		return "", fmt.Sprintf("artifact producer host %s has no recent host observation; availability unknown, not preferred", host), nil
	}
	if requireRunnerState {
		state, err := db.GetHostAgentState(ctx, database, host)
		if err != nil {
			return "", "", err
		}
		if state == nil || state.RunningObservedAt == 0 {
			return "", fmt.Sprintf("%s has not published readable runner state; its capabilities are unknown, so this host cannot dispatch until it publishes again", host), nil
		}
		observedAge := time.Since(time.Unix(state.RunningObservedAt, 0))
		if observedAge > hostAgentRuntimeFreshness || observedAge < 0 {
			return "", fmt.Sprintf("%s has not published readable runner state; its capabilities are unknown, so this host cannot dispatch until it publishes again", host), nil
		}
	}
	spec := inventory.FindHost(host)
	if spec == nil {
		return "", fmt.Sprintf("artifact producer host %s is not in the host inventory, so it is not preferred", host), nil
	}
	scores, err := placement.ScoreHostListWithPredictorAndR2(ctx, database, []inventory.HostSpec{*spec}, constraints, metrics, nil, r2Client)
	if err != nil {
		return "", "", err
	}
	score := scores[0]
	if !score.Eligible {
		return "", fmt.Sprintf("artifact producer host %s is not eligible for this job (%s), so it is not preferred", host, strings.Join(score.Reasons, "; ")), nil
	}
	return host, "", nil
}

// validateNeedsPath rejects a --needs spec whose path the producer job could
// not plausibly have produced, catching consumer path typos at submit time
// instead of letting them surface as missing-file errors on a rental instance.
//
// It uses the best information available about the producer:
//   - If the producer has completed, the path must match one of its actually
//     recorded output artifacts (from local cache, host pointers, or cloud
//     storage via resolveJobArtifacts).
//   - When cloud artifacts cannot be listed (unconfigured R2 or listing failure)
//     for a completed rental job, it falls back to the declared/conventional
//     check rather than treating the local database record as exhaustive
//     (absence of evidence is not evidence of absence).
//   - Otherwise the path must match a declared --produces path or fall under
//     one of the producer's conventional output directories (output/, outputs/,
//     or custom dirs from .weft.toml).
//
// A producer that declared neither --produces nor any output directory (legacy
// jobs predating the output-dirs column) accepts any path.
func validateNeedsPath(spec, needsPath string, producer *db.Job, database *sql.DB, r2Client cloudOutputStore, resolutionCache map[int64]jobArtifactResolution) error {
	want := normalizeNeedsPath(needsPath)

	if producer.Status == db.StatusCompleted {
		var (
			resolution jobArtifactResolution
			err        error
		)
		if resolutionCache != nil {
			var ok bool
			resolution, ok = resolutionCache[producer.ID]
			if !ok {
				resolution, err = resolveJobArtifacts(database, r2Client, producer)
				if err != nil {
					return fmt.Errorf("look up recorded outputs for producer job %s: %w", ids.FormatJobID(producer.ID), err)
				}
				resolutionCache[producer.ID] = resolution
			}
		} else {
			resolution, err = resolveJobArtifacts(database, r2Client, producer)
			if err != nil {
				return fmt.Errorf("look up recorded outputs for producer job %s: %w", ids.FormatJobID(producer.ID), err)
			}
		}

		for _, row := range resolution.rows {
			if artifactRowMatchesNeeds(row, want) {
				return nil
			}
		}

		if resolution.r2ListErr != nil || (r2Client == nil && producer.IsRentalJob()) {
			if needsPathDeclaredOrConventional(producer, want) {
				return nil
			}
			return fmt.Errorf(
				"--needs %q: producer job %s declares --produces %v and writes outputs to %v, none of which cover %q (typo? add the path to --produces, or correct the --needs path)",
				spec, ids.FormatJobID(producer.ID), producer.Produces, producer.OutputDirs, needsPath,
			)
		}

		if len(resolution.rows) > 0 {
			recorded := make([]string, 0, len(resolution.rows))
			seenRecorded := make(map[string]bool)
			for _, r := range resolution.rows {
				p := r.DisplayPath
				if p == "" {
					p = r.RelPath
				}
				got := normalizeNeedsPath(p)
				if got != "" && !seenRecorded[got] {
					seenRecorded[got] = true
					recorded = append(recorded, got)
				}
			}
			return fmt.Errorf(
				"--needs %q: producer job %s completed and recorded outputs %v, which do not include %q (typo? correct the --needs path)",
				spec, ids.FormatJobID(producer.ID), recorded, needsPath,
			)
		}
		// Completed but no artifacts recorded locally yet (sync lag): fall
		// through to the declared/conventional check rather than reject.
	}

	if needsPathDeclaredOrConventional(producer, want) {
		return nil
	}
	return fmt.Errorf(
		"--needs %q: producer job %s declares --produces %v and writes outputs to %v, none of which cover %q (typo? add the path to --produces, or correct the --needs path)",
		spec, ids.FormatJobID(producer.ID), producer.Produces, producer.OutputDirs, needsPath,
	)
}

func artifactRowMatchesNeeds(row resolvedArtifact, want string) bool {
	want = canonicalArtifactRelPath(want)
	for _, path := range []string{row.DisplayPath, row.RelPath} {
		got := canonicalArtifactRelPath(normalizeNeedsPath(path))
		if got == want || strings.HasPrefix(got, want+"/") {
			return true
		}
	}
	return false
}

// needsPathDeclaredOrConventional reports whether want (a normalized path)
// matches a declared --produces path or falls under a conventional output
// directory of the producer. A producer with neither --produces nor output
// directories matches any path.
func needsPathDeclaredOrConventional(producer *db.Job, want string) bool {
	if len(producer.Produces) == 0 && len(producer.OutputDirs) == 0 {
		return true
	}
	for _, raw := range producer.Produces {
		if got := normalizeNeedsPath(runner.ParseProducesSpec(raw).Path); got != "" && got == want {
			return true
		}
	}
	for _, dir := range producer.OutputDirs {
		d := normalizeNeedsPath(dir)
		if d == "" {
			continue
		}
		if !strings.HasSuffix(d, "/") {
			d += "/"
		}
		if strings.HasPrefix(want, d) {
			return true
		}
	}
	return false
}

// normalizeNeedsPath trims surrounding whitespace and a leading slash so
// artifact paths compare consistently regardless of how they were written.
func normalizeNeedsPath(p string) string {
	return strings.TrimPrefix(strings.TrimSpace(p), "/")
}
