package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"slices"
	"strings"

	"github.com/osteele/weft/internal/artifactspec"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/logcache"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/workdir"
	"github.com/spf13/cobra"
)

var restartCmd = &cobra.Command{
	Use:     "restart [job-id]...",
	Aliases: []string{"retry"},
	Short:   "Restart an unresolved or terminal job",
	Long: `Restart a job by requeuing it with the same ID.

The previous run is archived and the job is reset to queued status.

Examples:
  weft restart 42
  weft retry 42
  weft restart 42 43 44
  weft retry --unplaced
  weft retry 42 --from-scratch
  weft retry 42 --checkpointed`,
	Args: usageArgs(cobra.ArbitraryArgs),
	RunE: runRestart,
}

var (
	restartGPU           string
	restartGPUClass      string
	restartPlatform      string
	restartProvider      string
	restartGPUMem        int
	restartGPUMemMax     int
	restartDiskGB        int
	restartDiskMaxGB     int
	restartRuntimeDiskGB int
	restartMinSurvival   float64
	restartGPUMemStrict  bool
	restartUnplaced      bool
	restartFromScratch   bool
	restartCheckpointed  bool
	restartWait          bool
	restartNoWait        bool
)

// daemonStatusFunc probes the dispatch daemon's liveness/staleness. It is a
// package var so tests can stub it without touching the real daemon.
var daemonStatusFunc = daemoncontrol.CurrentStatus

type restartOverrides struct {
	GPU                 string
	GPUClass            string
	Platform            *string
	Provider            *string
	GPUMemGB            *int
	GPUMemMaxGB         *int
	GPUMemStrict        bool
	GPUMemHardwareFloor bool
	HasAny              bool
	HasGPUMem           bool
	HasGPUMemMax        bool
	HasGPUMemStrict     bool
	HasProvider         bool
	HasDisk             bool
	DiskGB              *int
	HasRuntimeDisk      bool
	RuntimeDiskGB       *int
	HasDiskMax          bool
	DiskMaxGB           *int
	HasMinSurvival      bool
	MinSurvival         float64
	HasMaxSpend         bool
	MaxSpendCents       *int
}

func init() {
	rootCmd.AddCommand(restartCmd)
	addRestartFlags(restartCmd)
}

func runRestart(cmd *cobra.Command, args []string) error {
	return runRestartWithSpendCeiling(cmd, args, nil)
}

func runRestartWithSpendCeiling(cmd *cobra.Command, args []string, spendCeilingCents *int) error {
	overrides, err := parseRestartOverrides(cmd)
	if err != nil {
		return err
	}
	if activeEdgeSubmit != nil {
		if restartUnplaced {
			return fmt.Errorf("--unplaced requires a hub job lookup; name the jobs to restart from an edge")
		}
		if len(args) == 0 {
			return usageErrorf("requires at least one job ID, or use --unplaced")
		}
		return submitEdgeJobControls(cmd, args, edge.ControlRestart, ParseJobIDs)
	}
	if spendCeilingCents != nil {
		ceiling := *spendCeilingCents
		overrides.HasMaxSpend = true
		overrides.MaxSpendCents = &ceiling
		overrides.HasAny = true
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	jobIDs, err := resolveRestartTargetJobIDs(database, args)
	if err != nil {
		return err
	}

	// Sync non-terminal jobs before restarting to get latest cloud status.
	// This contacts hosts/providers and can take several seconds, so surface it
	// rather than letting the CLI sit silent.
	var jobsToSync []*db.Job
	for _, jobID := range jobIDs {
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job == nil {
			continue
		}
		jobsToSync = append(jobsToSync, job)
	}
	if syncCandidates := nonTerminalJobs(jobsToSync); len(syncCandidates) > 0 {
		fmt.Fprintf(os.Stderr, "Refreshing status for %d job(s)…\n", len(syncCandidates))
		quickSyncJobs(database, syncCandidates, FastSyncTimeout, FastCloudSyncTimeout)
	}

	var errors []string
	for _, jobID := range jobIDs {
		oplog.Log(oplog.OpCLICommand, oplog.WithDetail("restart"), oplog.WithJobID(jobID))
		if err := restartJob(database, jobID, overrides); err != nil {
			errors = append(errors, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
		}
	}

	if len(errors) > 0 {
		for _, e := range errors {
			fmt.Fprintln(os.Stderr, e)
		}
		return fmt.Errorf("%d job(s) could not be restarted", len(errors))
	}
	ensureDispatchAfterRestart(os.Stderr)
	return nil
}

// nonTerminalJobs returns the subset of jobs that are not in a terminal status,
// i.e. the ones a pre-restart status sync would actually contact a host or
// provider for.
func nonTerminalJobs(jobs []*db.Job) []*db.Job {
	var out []*db.Job
	for _, job := range jobs {
		if job != nil && !db.IsTerminalStatus(job.Status) {
			out = append(out, job)
		}
	}
	return out
}

// ensureDispatchAfterRestart makes queued work dispatch after a restart without
// silently blocking the CLI. Requeuing has already committed by the time this
// runs, so this step only concerns the dispatch daemon:
//
//   - default (return-fast): a daemon that is already live keeps dispatching
//     queued work, so this only starts a daemon when none is live. A live-but-
//     stale daemon is left in place (it still dispatches) with a one-line hint;
//     the slow restart-onto-current-binary is not performed inline.
//   - --wait: performs the full ensure (which may restart a stale daemon onto
//     the current binary) behind a visible line, so the wait is never silent.
func ensureDispatchAfterRestart(w io.Writer) {
	if restartWait {
		fmt.Fprintln(w, "Ensuring dispatch daemon is current… (use --no-wait to skip)")
		ensureDaemonForWork(w)
		return
	}
	status, err := daemonStatusFunc(daemoncontrol.DefaultPaths())
	if err == nil && status.Live {
		if status.ActiveBinaryStale {
			fmt.Fprintln(w, "note: dispatch daemon is running an older binary; queued work will still dispatch. Run `weft daemon restart` (or retry with --wait) to refresh it.")
		}
		return
	}
	// No live daemon: queued work will not dispatch until one starts.
	fmt.Fprintln(w, "Starting dispatch daemon…")
	ensureDaemonForWork(w)
}

func addRestartFlags(command *cobra.Command) {
	command.Flags().StringVar(&restartGPU, "gpu", "", "GPU constraint override: device index, class, or class>=NGB (e.g., 1, a100, nvidia>=24GB)")
	command.Flags().StringVar(&restartGPUClass, "gpu-class", "", "GPU class or generation override (e.g., a100, ampere, ampere+); '+' means that generation or newer")
	command.Flags().StringVar(&restartPlatform, "platform", "", "Required workload OS/architecture override (empty clears)")
	command.Flags().StringVar(&restartProvider, "provider", "", "Cloud provider override for rental placement (vastai or runpod)")
	command.Flags().IntVar(&restartGPUMem, "gpu-mem", 0, "GPU memory reservation override in GB per device (0 clears)")
	command.Flags().IntVar(&restartGPUMemMax, "gpu-mem-max", 0, "Maximum GPU memory override in GB per device (0 clears)")
	command.Flags().IntVar(&restartDiskGB, "disk", 0, "Rental instance disk floor override in GB (0 clears)")
	command.Flags().IntVar(&restartRuntimeDiskGB, "runtime-disk", 0, "Extra rental scratch/cache disk headroom override in GB (0 clears)")
	command.Flags().IntVar(&restartDiskMaxGB, "disk-max", 0, "Cap the estimated rental disk at this many GB, lowering it below the estimate if needed (0 clears)")
	command.Flags().Float64Var(&restartMinSurvival, "min-survival", 0.4, "Minimum Weft learned end-to-end survival probability (0-1; 0 disables; distinct from provider reliability)")
	command.Flags().BoolVar(&restartGPUMemStrict, "gpu-mem-strict", false, "Use exact gpu-mem matching without default safety headroom")
	command.Flags().BoolVar(&restartUnplaced, "unplaced", false, "Retry all queued unplaced jobs")
	command.Flags().BoolVar(&restartFromScratch, "from-scratch", false, "Force a fresh attempt and ignore checkpoint/resume assumptions")
	command.Flags().BoolVar(&restartCheckpointed, "checkpointed", false, "Retry expecting the command to resume from existing checkpoints")
	command.Flags().BoolVar(&restartWait, "wait", false, "Block until the dispatch daemon is refreshed onto the current binary (shows progress)")
	command.Flags().BoolVar(&restartNoWait, "no-wait", false, "Return immediately after requeuing without refreshing the dispatch daemon (default)")
	command.MarkFlagsMutuallyExclusive("from-scratch", "checkpointed")
	command.MarkFlagsMutuallyExclusive("wait", "no-wait")
}

func resolveRestartTargetJobIDs(database *sql.DB, args []string) ([]int64, error) {
	if restartUnplaced {
		if len(args) > 0 {
			return nil, usageErrorf("cannot combine job IDs with --unplaced")
		}
		jobs, err := db.ListUnplacedJobs(database)
		if err != nil {
			return nil, fmt.Errorf("list unplaced jobs: %w", err)
		}
		jobIDs := make([]int64, 0, len(jobs))
		for _, job := range jobs {
			if job != nil && job.EffectiveStatus() == db.StatusQueued {
				jobIDs = append(jobIDs, job.ID)
			}
		}
		if len(jobIDs) == 0 {
			return nil, fmt.Errorf("no unplaced queued jobs to retry")
		}
		slices.Sort(jobIDs)
		return jobIDs, nil
	}
	if len(args) == 0 {
		return nil, usageErrorf("requires at least one job ID, or use --unplaced")
	}
	return ParseJobIDs(args)
}

func restartPlacementConstraints(job *db.Job, overrides restartOverrides) placement.Constraints {
	constraints := placement.ConstraintsFromJob(job)
	if overrides.Platform != nil {
		constraints.Platform = *overrides.Platform
	}
	return constraints
}

func parseRestartOverrides(cmd *cobra.Command) (restartOverrides, error) {
	var out restartOverrides
	if restartFromScratch && restartCheckpointed {
		return out, fmt.Errorf("--from-scratch and --checkpointed are mutually exclusive")
	}
	gpuValue := restartGPU
	gpuClassValue := restartGPUClass
	hasGPUMem := cmd.Flags().Changed("gpu-mem")
	hasGPUMemMax := cmd.Flags().Changed("gpu-mem-max")
	hasGPUMemStrict := cmd.Flags().Changed("gpu-mem-strict")
	hasProvider := cmd.Flags().Changed("provider")
	hasDisk := cmd.Flags().Changed("disk")
	hasRuntimeDisk := cmd.Flags().Changed("runtime-disk")
	hasDiskMax := cmd.Flags().Changed("disk-max")
	hasMinSurvival := cmd.Flags().Changed("min-survival")
	out.HasGPUMem = hasGPUMem
	out.HasGPUMemMax = hasGPUMemMax
	out.HasGPUMemStrict = hasGPUMemStrict
	out.GPUMemStrict = restartGPUMemStrict
	out.HasProvider = hasProvider
	out.HasDisk = hasDisk
	out.HasRuntimeDisk = hasRuntimeDisk
	out.HasDiskMax = hasDiskMax
	out.HasMinSurvival = hasMinSurvival
	if cmd.Flags().Changed("platform") {
		normalized, err := compat.NormalizePlatform(restartPlatform)
		if err != nil {
			return out, err
		}
		out.Platform = &normalized
	}

	if gpuValue != "" && gpuClassValue != "" {
		return out, fmt.Errorf("--gpu and --gpu-class cannot be used together")
	}
	if gpuValue != "" && !isNumericGPU(gpuValue) {
		parsedClass, parsedMem, err := parseGPUFlag(gpuValue)
		if err != nil {
			return out, fmt.Errorf("--gpu: %w", err)
		}
		gpuClassValue = parsedClass
		if parsedMem > 0 {
			if hasGPUMem {
				return out, fmt.Errorf("--gpu with >=NGB and --gpu-mem cannot be used together")
			}
			restartGPUMem = parsedMem
			hasGPUMem = true
			out.HasGPUMem = true
			out.GPUMemHardwareFloor = true
		}
		gpuValue = ""
	}

	if hasGPUMem {
		mem := restartGPUMem
		if mem > 0 {
			out.GPUMemHardwareFloor = out.GPUMemHardwareFloor || explicitGPUMemHardwareFloor(gpuClassValue, mem)
			effective := applyGPUMemHeadroom(mem, true, out.GPUMemStrict, out.GPUMemHardwareFloor, gpuClassValue)
			out.GPUMemGB = &effective
		} else {
			out.GPUMemGB = nil
		}
	}
	if hasGPUMemMax {
		mem := restartGPUMemMax
		if mem > 0 {
			out.GPUMemMaxGB = &mem
		} else {
			out.GPUMemMaxGB = nil
		}
	}
	if hasProvider {
		normalizedProvider, providerErr := normalizeProviderFlag(restartProvider)
		if providerErr != nil {
			return out, fmt.Errorf("--provider: %w", providerErr)
		}
		out.Provider = &normalizedProvider
	}
	if hasDisk {
		disk := restartDiskGB
		out.DiskGB = &disk
	}
	if hasRuntimeDisk {
		runtimeDisk := restartRuntimeDiskGB
		out.RuntimeDiskGB = &runtimeDisk
	}
	if hasDiskMax {
		diskMax := restartDiskMaxGB
		out.DiskMaxGB = &diskMax
	}
	if hasMinSurvival {
		if restartMinSurvival < 0 || restartMinSurvival > 1 {
			return out, fmt.Errorf("--min-survival must be between 0 and 1")
		}
		out.MinSurvival = restartMinSurvival
	}
	out.GPU = gpuValue
	out.GPUClass = gpuClassValue
	out.HasAny = out.Platform != nil || out.GPU != "" || out.GPUClass != "" || hasGPUMem || hasGPUMemMax || hasGPUMemStrict || hasProvider || hasDisk || hasRuntimeDisk || hasMinSurvival
	return out, nil
}

func applyRestartOverrides(database restartExecer, job *db.Job, overrides restartOverrides) ([]string, error) {
	var strictOverride *bool
	if overrides.HasGPUMemStrict {
		strictOverride = &overrides.GPUMemStrict
	}
	updates, err := applyScriptGPUDefaults(database, job, strictOverride)
	if err != nil {
		return nil, err
	}
	diskUpdates, err := applyScriptDiskDefaults(database, job)
	if err != nil {
		return nil, err
	}
	updates = append(updates, diskUpdates...)

	if !overrides.HasAny {
		return updates, nil
	}
	if overrides.Platform != nil {
		if err := updateJobCLIResourceOverrides(database, job, func(current *db.CLIResourceOverrides) {
			current.Platform = *overrides.Platform
		}); err != nil {
			return nil, fmt.Errorf("update platform: %w", err)
		}
		updates = append(updates, "platform: "+*overrides.Platform)
	}
	if overrides.HasMaxSpend {
		if err := updateJobCLIResourceOverrides(database, job, func(current *db.CLIResourceOverrides) {
			current.MaxSpendCents = cloneIntPtr(overrides.MaxSpendCents)
		}); err != nil {
			return nil, fmt.Errorf("update max-spend override: %w", err)
		}
		updates = append(updates, fmt.Sprintf("max-spend: $%.2f", float64(*overrides.MaxSpendCents)/100))
	}
	if overrides.GPU != "" {
		if err := db.SetJobGPU(database, job.ID, overrides.GPU); err != nil {
			return nil, fmt.Errorf("update gpu: %w", err)
		}
		job.GPU = overrides.GPU
		if job.GPUClass != "" {
			if err := db.SetJobGPUClass(database, job.ID, ""); err != nil {
				return nil, fmt.Errorf("clear gpu-class: %w", err)
			}
			job.GPUClass = ""
		}
		if err := setJobCLIGPUOverride(database, job, overrides.GPU); err != nil {
			return nil, fmt.Errorf("update gpu override: %w", err)
		}
		updates = append(updates, fmt.Sprintf("gpu: %s", overrides.GPU))
	}
	if overrides.GPUClass != "" {
		if err := db.SetJobGPUClass(database, job.ID, overrides.GPUClass); err != nil {
			return nil, fmt.Errorf("update gpu-class: %w", err)
		}
		if job.GPU != "" {
			if err := db.SetJobGPU(database, job.ID, ""); err != nil {
				return nil, fmt.Errorf("clear gpu: %w", err)
			}
			job.GPU = ""
		}
		job.GPUClass = overrides.GPUClass
		if err := setJobCLIGPUClassOverride(database, job, overrides.GPUClass); err != nil {
			return nil, fmt.Errorf("update gpu-class override: %w", err)
		}
		updates = append(updates, fmt.Sprintf("gpu-class: %s", overrides.GPUClass))
	}
	if overrides.HasGPUMem {
		if err := db.SetJobGPUMemGB(database, job.ID, overrides.GPUMemGB); err != nil {
			return nil, fmt.Errorf("update gpu-mem: %w", err)
		}
		job.GPUMemGB = overrides.GPUMemGB
		if err := setJobCLIGPUMemOverride(database, job, overrides.GPUMemGB); err != nil {
			return nil, fmt.Errorf("update gpu-mem override: %w", err)
		}
		if overrides.GPUMemGB == nil {
			updates = append(updates, "gpu-mem: cleared")
		} else {
			updates = append(updates, fmt.Sprintf("gpu-mem: %d GB", *overrides.GPUMemGB))
		}
	}
	if overrides.HasGPUMemMax {
		if err := db.SetJobGPUMemMaxGB(database, job.ID, overrides.GPUMemMaxGB); err != nil {
			return nil, fmt.Errorf("update gpu-mem-max: %w", err)
		}
		job.GPUMemMaxGB = overrides.GPUMemMaxGB
		if err := setJobCLIGPUMemMaxOverride(database, job, overrides.GPUMemMaxGB); err != nil {
			return nil, fmt.Errorf("update gpu-mem-max override: %w", err)
		}
		if overrides.GPUMemMaxGB == nil {
			updates = append(updates, "gpu-mem-max: cleared")
		} else {
			updates = append(updates, fmt.Sprintf("gpu-mem-max: %d GB", *overrides.GPUMemMaxGB))
		}
	}
	if overrides.HasGPUMemStrict && !overrides.HasGPUMem {
		if err := setJobCLIGPUMemStrictOverride(database, job, overrides.GPUMemStrict); err != nil {
			return nil, fmt.Errorf("update gpu-mem-strict override: %w", err)
		}
	}
	if overrides.HasProvider {
		normalizedProvider := ""
		if overrides.Provider != nil {
			normalizedProvider = *overrides.Provider
		}
		if normalizedProvider != "" && job.HasInventoryHost() {
			return nil, fmt.Errorf("--provider=%s cannot be set while job is assigned to inventory host %q; unplace the job first", normalizedProvider, job.Host)
		}
		newTags, providerErr := withProviderTag(job.Tags, normalizedProvider)
		if providerErr != nil {
			return nil, fmt.Errorf("--provider: %w", providerErr)
		}
		if err := db.SetJobTags(database, job.ID, newTags); err != nil {
			return nil, fmt.Errorf("update provider tag: %w", err)
		}
		job.Tags = newTags
		if normalizedProvider == "" {
			updates = append(updates, "provider: cleared")
		} else {
			updates = append(updates, fmt.Sprintf("provider: %s", normalizedProvider))
		}
	}
	if overrides.HasDisk || overrides.HasRuntimeDisk || overrides.HasDiskMax {
		diskGB, diskMaxGB, runtimeDiskGB := currentJobDisk(job)
		if overrides.HasDisk {
			diskGB = *overrides.DiskGB
			if err := setJobCLIDiskOverride(database, job, overrides.DiskGB); err != nil {
				return nil, fmt.Errorf("update disk override: %w", err)
			}
			if diskGB == 0 {
				updates = append(updates, "disk: cleared")
			} else {
				updates = append(updates, fmt.Sprintf("disk: %d GB", diskGB))
			}
		}
		if overrides.HasRuntimeDisk {
			runtimeDiskGB = *overrides.RuntimeDiskGB
			if err := setJobCLIRuntimeDiskOverride(database, job, overrides.RuntimeDiskGB); err != nil {
				return nil, fmt.Errorf("update runtime-disk override: %w", err)
			}
			if runtimeDiskGB == 0 {
				updates = append(updates, "runtime-disk: cleared")
			} else {
				updates = append(updates, fmt.Sprintf("runtime-disk: %d GB", runtimeDiskGB))
			}
		}
		if overrides.HasDiskMax {
			diskMaxGB = *overrides.DiskMaxGB
			if err := setJobCLIDiskMaxOverride(database, job, overrides.DiskMaxGB); err != nil {
				return nil, fmt.Errorf("update disk-max override: %w", err)
			}
			if diskMaxGB == 0 {
				updates = append(updates, "disk-max: cleared")
			} else {
				updates = append(updates, fmt.Sprintf("disk-max: %d GB", diskMaxGB))
			}
		}
		if err := setJobDiskMetadata(database, job, buildDiskMetadata(diskGB, diskMaxGB, runtimeDiskGB)); err != nil {
			return nil, fmt.Errorf("update disk metadata: %w", err)
		}
	}
	if overrides.HasMinSurvival {
		if err := setJobCLIMinSurvivalOverride(database, job, overrides.MinSurvival); err != nil {
			return nil, fmt.Errorf("update min-survival override: %w", err)
		}
		if overrides.MinSurvival == 0 {
			updates = append(updates, "min-survival: disabled")
		} else {
			updates = append(updates, fmt.Sprintf("min-survival: %.0f%%", overrides.MinSurvival*100))
		}
	}
	return updates, nil
}

func applyScriptGPUDefaults(database restartExecer, job *db.Job, strictOverride *bool) ([]string, error) {
	localDir := workdir.ResolveLocal(job.WorkingDir)
	meta, err := dataloc.ScanScriptMeta(localDir, job.Command)
	if err != nil {
		slog.Warn("script metadata error", "error", err)
		return nil, nil
	}
	// When there's no script PEP 723 [tool.weft] block, leave the job's
	// resource fields alone. The script provides no new information to merge,
	// and the existing values may have come from CLI or from a path we can't
	// infer.
	if meta == nil {
		return nil, nil
	}

	metaGPU, metaGPUClass, metaGPUMem, metaMemHardware, err := expandGPUFlag(meta.GPU, meta.GPUClass, meta.GPUMemGB)
	if err != nil {
		return nil, fmt.Errorf("parse script metadata gpu: %w", err)
	}
	metaStrict := false
	metaStrictSet := false
	if meta.GPUMemStrict != nil {
		metaStrict = *meta.GPUMemStrict
		metaStrictSet = true
	}

	cliGPU, cliGPUClass, cliGPUMem := "", "", 0
	cliMemHardware := false
	cliGPUMemSet, cliStrict, cliStrictSet := false, false, false
	if o := job.CLIResourceOverrides; o != nil {
		cliGPU, cliGPUClass = o.GPU, o.GPUClass
		if o.GPUMemGB != nil {
			cliGPUMem = *o.GPUMemGB
			cliGPUMemSet = true
		}
		if o.GPUMemStrict != nil {
			cliStrict = *o.GPUMemStrict
			cliStrictSet = true
		}
		var err error
		cliGPU, cliGPUClass, cliGPUMem, cliMemHardware, err = expandGPUFlag(cliGPU, cliGPUClass, cliGPUMem)
		if err != nil {
			return nil, fmt.Errorf("parse cli gpu override: %w", err)
		}
		if cliGPUMem > 0 {
			cliGPUMemSet = true
		}
	}

	// Precedence: strictOverride (retry-time flag) > CLI intent > script meta.
	effGPU := cliGPU
	if effGPU == "" {
		effGPU = metaGPU
	}
	effGPUClass := cliGPUClass
	// Only fall back to script gpu-class when no CLI intent exists for gpu
	// OR gpu-class — matches cmd/run.go:316-323 submission precedence.
	if effGPUClass == "" && effGPU == "" {
		effGPUClass = metaGPUClass
	}
	effStrict := false
	switch {
	case strictOverride != nil:
		effStrict = *strictOverride
	case cliStrictSet:
		effStrict = cliStrict
	case metaStrictSet:
		effStrict = metaStrict
	}
	effGPUMemRaw := 0
	effMemHardware := false
	if cliGPUMemSet {
		effGPUMemRaw = cliGPUMem
		effMemHardware = cliMemHardware
	} else if metaGPUMem > 0 {
		effGPUMemRaw = metaGPUMem
		effMemHardware = metaMemHardware
	}
	if effGPUMemRaw > 0 {
		effMemHardware = effMemHardware || explicitGPUMemHardwareFloor(effGPUClass, effGPUMemRaw)
	}
	// Validate the resolved class, not each source: a bad SKU in script
	// metadata is not an error when the CLI overrides it.
	if err := validateGPUSKUMemory(effGPUClass); err != nil {
		return nil, err
	}

	var updates []string

	if job.GPU != effGPU {
		if err := db.SetJobGPU(database, job.ID, effGPU); err != nil {
			return nil, fmt.Errorf("update gpu: %w", err)
		}
		job.GPU = effGPU
		if effGPU == "" {
			updates = append(updates, "gpu: cleared")
		} else {
			updates = append(updates, fmt.Sprintf("gpu: %s", effGPU))
		}
	}
	if !strings.EqualFold(job.GPUClass, effGPUClass) {
		if err := db.SetJobGPUClass(database, job.ID, effGPUClass); err != nil {
			return nil, fmt.Errorf("update gpu-class: %w", err)
		}
		job.GPUClass = effGPUClass
		if effGPUClass == "" {
			updates = append(updates, "gpu-class: cleared")
		} else {
			updates = append(updates, fmt.Sprintf("gpu-class: %s", effGPUClass))
		}
	}

	var effMem *int
	if effGPUMemRaw > 0 {
		m := applyGPUMemHeadroom(effGPUMemRaw, true, effStrict, effMemHardware, effGPUClass)
		effMem = &m
	}
	memChanged := (effMem == nil) != (job.GPUMemGB == nil) ||
		(effMem != nil && job.GPUMemGB != nil && *effMem != *job.GPUMemGB)
	if memChanged {
		if err := db.SetJobGPUMemGB(database, job.ID, effMem); err != nil {
			return nil, fmt.Errorf("update gpu-mem: %w", err)
		}
		job.GPUMemGB = effMem
		switch {
		case effMem == nil:
			updates = append(updates, "gpu-mem: cleared")
		case effMemHardware:
			updates = append(updates, fmt.Sprintf("gpu-mem: %d GB (hardware floor)", *effMem))
		case effStrict:
			updates = append(updates, fmt.Sprintf("gpu-mem: %d GB (strict)", *effMem))
		default:
			updates = append(updates, fmt.Sprintf("gpu-mem: %d GB (+%dGB headroom)", *effMem, defaultGPUMemHeadroomGB))
		}
	}

	if len(meta.UvArgs) > 0 {
		rewritten := dataloc.ApplyUvArgs(job.Command, meta.UvArgs)
		if rewritten != job.Command {
			if err := db.SetJobCommand(database, job.ID, rewritten); err != nil {
				return nil, fmt.Errorf("update command from script metadata uv-args: %w", err)
			}
			job.Command = rewritten
			updates = append(updates, fmt.Sprintf("command: %s (from script metadata uv-args)", rewritten))
		}
	}
	if meta.PreInstall != "" && !strings.HasPrefix(job.Command, meta.PreInstall) {
		rewritten := meta.PreInstall + " && " + job.Command
		if err := db.SetJobCommand(database, job.ID, rewritten); err != nil {
			return nil, fmt.Errorf("update command from script metadata pre-install: %w", err)
		}
		job.Command = rewritten
		updates = append(updates, fmt.Sprintf("command: %s (from script metadata pre-install)", rewritten))
	}
	if len(meta.Env) > 0 {
		merged := mergeEnvVarsByKey(job.EnvVars, applyEnvMap(meta.Env))
		if !slices.Equal(merged, job.EnvVars) {
			if err := db.SetJobEnvVars(database, job.ID, merged); err != nil {
				return nil, fmt.Errorf("update env vars from script metadata: %w", err)
			}
			job.EnvVars = merged
			updates = append(updates, fmt.Sprintf("env: %v (from script metadata)", meta.Env))
		}
	}
	return updates, nil
}

func applyScriptDiskDefaults(database restartExecer, job *db.Job) ([]string, error) {
	localDir := workdir.ResolveLocal(job.WorkingDir)
	meta, err := dataloc.ScanScriptMeta(localDir, job.Command)
	if err != nil {
		slog.Warn("script metadata error", "error", err)
		return nil, nil
	}

	diskGB := 0
	diskMaxGB := 0
	runtimeDiskGB := 0
	diskSet := false
	diskMaxSet := false
	runtimeDiskSet := false
	if o := job.CLIResourceOverrides; o != nil {
		if o.DiskGB != nil {
			diskGB = *o.DiskGB
			diskSet = true
		}
		if o.RuntimeDiskGB != nil {
			runtimeDiskGB = *o.RuntimeDiskGB
			runtimeDiskSet = true
		}
		if o.DiskMaxGB != nil {
			diskMaxGB = *o.DiskMaxGB
			diskMaxSet = true
		}
	}
	if !diskSet && meta != nil && meta.DiskGB > 0 {
		diskGB = meta.DiskGB
		diskSet = true
	}
	if !runtimeDiskSet && meta != nil && meta.RuntimeDiskGB > 0 {
		runtimeDiskGB = meta.RuntimeDiskGB
		runtimeDiskSet = true
	}
	if !diskMaxSet && meta != nil && meta.DiskMaxGB > 0 {
		diskMaxGB = meta.DiskMaxGB
		diskMaxSet = true
	}

	newDisk := buildDiskMetadata(diskGB, diskMaxGB, runtimeDiskGB)
	if jobDiskMetadata(job).Equal(newDisk) {
		return nil, nil
	}
	if err := setJobDiskMetadata(database, job, newDisk); err != nil {
		return nil, fmt.Errorf("update disk metadata from script metadata: %w", err)
	}
	var updates []string
	switch {
	case newDisk == nil:
		updates = append(updates, "disk metadata: cleared")
	default:
		if diskSet && diskGB > 0 {
			updates = append(updates, fmt.Sprintf("disk: %d GB", diskGB))
		}
		if diskMaxSet && diskMaxGB > 0 {
			updates = append(updates, fmt.Sprintf("disk-max: %d GB", diskMaxGB))
		}
		if runtimeDiskSet && runtimeDiskGB > 0 {
			updates = append(updates, fmt.Sprintf("runtime-disk: %d GB", runtimeDiskGB))
		}
	}
	return updates, nil
}

func currentJobDisk(job *db.Job) (diskGB, diskMaxGB, runtimeDiskGB int) {
	disk := jobDiskMetadata(job)
	if disk == nil {
		return 0, 0, 0
	}
	return disk.DiskGB, disk.DiskMaxGB, disk.RuntimeDiskGB
}

func jobDiskMetadata(job *db.Job) *db.JobDiskMetadata {
	if job == nil || job.Metadata == nil {
		return nil
	}
	return job.Metadata.Disk
}

func setJobDiskMetadata(database restartExecer, job *db.Job, disk *db.JobDiskMetadata) error {
	meta := cloneJobMetadata(job.Metadata)
	if meta == nil {
		meta = &db.JobMetadata{}
	}
	meta.Disk = disk
	meta = persistentOrNonEmptyJobMetadata(meta)
	if err := db.SetJobMetadata(database, job.ID, meta); err != nil {
		return err
	}
	job.Metadata = meta
	return nil
}

func cloneJobMetadata(source *db.JobMetadata) *db.JobMetadata {
	if source == nil {
		return nil
	}
	clone := *source
	if source.Dependencies != nil {
		deps := *source.Dependencies
		deps.CloudAfter = append([]db.JobDependencyRef(nil), source.Dependencies.CloudAfter...)
		deps.CloudNeeds = append([]string(nil), source.Dependencies.CloudNeeds...)
		clone.Dependencies = &deps
	}
	if source.Disk != nil {
		disk := *source.Disk
		clone.Disk = &disk
	}
	if source.Reconciliation != nil {
		reconciliation := *source.Reconciliation
		clone.Reconciliation = &reconciliation
	}
	clone.Attributes = db.CloneJobAttributes(source.Attributes)
	return &clone
}

func refreshPinnedRetrySource(job *db.Job, workingDir string, inputs []string, command string) (bool, error) {
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil {
		return false, nil
	}
	source, err := pinRunSourceSnapshotFunc(
		context.Background(),
		workdir.ResolveLocal(workingDir),
		inputs,
		[]string{command},
	)
	if err != nil {
		return false, fmt.Errorf("refresh source closure: %w", err)
	}
	meta := cloneJobMetadata(job.Metadata)
	meta.Source = source
	job.Metadata = meta
	return true, nil
}

func retrySourceCommand(job *db.Job) string {
	meta, err := dataloc.ScanScriptMeta(workdir.ResolveLocal(job.WorkingDir), job.Command)
	if err != nil {
		slog.Warn("script metadata error", "error", err)
		return job.Command
	}
	if meta == nil {
		return job.Command
	}
	command := dataloc.ApplyUvArgs(job.Command, meta.UvArgs)
	if meta.PreInstall != "" && !strings.HasPrefix(command, meta.PreInstall) {
		command = meta.PreInstall + " && " + command
	}
	return command
}

type retryProjectSourcePreparation struct {
	workingDir string
	command    string
	inputs     []string
	source     *db.JobSourceMetadata
}

func prepareRetryProjectAndSource(job *db.Job) (*retryProjectSourcePreparation, error) {
	prepared := *job
	prepared.Command = retrySourceCommand(job)
	ops.ApplyProjectDerivedMetadata(&prepared, ops.ComputeProjectDerivedMetadata(&prepared))
	refreshed, err := refreshPinnedRetrySource(&prepared, prepared.WorkingDir, prepared.Inputs, prepared.Command)
	if err != nil {
		return nil, err
	}
	result := &retryProjectSourcePreparation{}
	if refreshed {
		result.workingDir = prepared.WorkingDir
		result.command = prepared.Command
		result.inputs = append([]string(nil), prepared.Inputs...)
		result.source = prepared.Metadata.Source
	}
	return result, nil
}

func persistPreparedRetryProject(tx *sql.Tx, job *db.Job, prepared *retryProjectSourcePreparation) error {
	ops.ApplyProjectDerivedMetadata(job, ops.ComputeProjectDerivedMetadata(job))
	if prepared.source != nil {
		if job.WorkingDir != prepared.workingDir || job.Command != prepared.command || !slices.Equal(job.Inputs, prepared.inputs) {
			return fmt.Errorf("retry source inputs changed while preparing the transaction")
		}
		meta := cloneJobMetadata(job.Metadata)
		if meta == nil {
			meta = &db.JobMetadata{}
		}
		meta.Source = prepared.source
		job.Metadata = meta
	}
	return ops.PersistProjectDerivedMetadata(tx, job)
}

func persistentAttemptMetadata(meta *db.JobMetadata) *db.JobMetadata {
	if meta == nil {
		return nil
	}
	out := &db.JobMetadata{}
	if meta.Dependencies != nil {
		deps := &db.JobDependencyMetadata{}
		deps.CloudAfter = append([]db.JobDependencyRef(nil), meta.Dependencies.CloudAfter...)
		deps.CloudNeeds = append([]string(nil), meta.Dependencies.CloudNeeds...)
		if len(deps.CloudAfter) > 0 || len(deps.CloudNeeds) > 0 {
			out.Dependencies = deps
		}
	}
	if !meta.Disk.IsEmpty() {
		disk := *meta.Disk
		out.Disk = &disk
	}
	if meta.Source != nil {
		source := *meta.Source
		source.Execution = nil
		out.Source = &source
	}
	// Attributes are submission facts, like the constraints above: a retry is
	// the same client submission, so its attributes survive unchanged.
	out.Attributes = db.CloneJobAttributes(meta.Attributes)
	out.WallTimeSeconds = meta.WallTimeSeconds
	if meta.GPUIdleTimeoutSeconds != nil {
		v := *meta.GPUIdleTimeoutSeconds
		out.GPUIdleTimeoutSeconds = &v
	}
	if meta.StdoutSilenceTimeoutSeconds != nil {
		v := *meta.StdoutSilenceTimeoutSeconds
		out.StdoutSilenceTimeoutSeconds = &v
	}
	return persistentOrNonEmptyJobMetadata(out)
}

func persistentOrNonEmptyJobMetadata(meta *db.JobMetadata) *db.JobMetadata {
	if meta == nil {
		return nil
	}
	if meta.CPU == nil && meta.Resource == nil && meta.Telemetry == nil && meta.Dependencies == nil && meta.Disk == nil && meta.Source == nil && meta.Agent == nil && meta.Reconciliation == nil && meta.SubmissionNonce == "" && len(meta.BestEffortInputs) == 0 && len(meta.Attributes) == 0 && meta.WallTimeSeconds == 0 && meta.GPUIdleTimeoutSeconds == nil && meta.StdoutSilenceTimeoutSeconds == nil {
		return nil
	}
	return meta
}

func restartJob(database *sql.DB, jobID int64, overrides restartOverrides) error {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return fmt.Errorf("get job: %w", err)
	}
	if job == nil {
		return db.ErrJobNotFound
	}
	if job.Backend == db.BackendSkyPilot {
		return fmt.Errorf("SkyPilot job %s cannot be restarted by Weft; submit a new external job instead", ids.FormatJobID(jobID))
	}
	if err := artifactspec.ValidateNeedsSpecs(job.Needs); err != nil {
		jobRef := ids.FormatJobID(jobID)
		return fmt.Errorf("job %s has malformed --needs: %w; fix with `weft edit %s --needs ...` or clear with `weft edit %s --clear-needs`", jobRef, err, jobRef, jobRef)
	}
	retryJob := job
	if overrides.Platform != nil {
		prospective := *job
		intent := db.CLIResourceOverrides{}
		if job.CLIResourceOverrides != nil {
			intent = *job.CLIResourceOverrides
		}
		intent.Platform = *overrides.Platform
		prospective.CLIResourceOverrides = &intent
		retryJob = &prospective
	}

	effectiveStatus := job.EffectiveStatus()
	oldStatus := job.Status
	if effectiveStatus == db.StatusQueued {
		if err := validatePinnedHostQueueGate(job.Host, restartPlacementConstraints(job, overrides)); err != nil {
			return err
		}
		queuedEnded := job.EndTime != nil && *job.EndTime > 0
		cloudAttemptCount, err := db.CountLaunchAttempts(database, jobID)
		if err != nil {
			return fmt.Errorf("count cloud attempts: %w", err)
		}
		hasCloudRetryHistory := cloudAttemptCount > 0
		shouldForceFreshAttempt := queuedEnded || hasCloudRetryHistory || restartFromScratch
		retryHost := job.Host
		var retryLaunchID *int64
		if shouldForceFreshAttempt {
			retryHost, retryLaunchID, err = resolveRetryTarget(database, retryJob)
			if err != nil {
				return err
			}
		}
		preparedRetry, err := prepareRetryProjectAndSource(job)
		if err != nil {
			return err
		}

		var updates []string
		if err := withRestartTx(database, func(tx *sql.Tx) error {
			var err error
			updates, err = applyRestartOverrides(tx, job, overrides)
			if err != nil {
				return err
			}
			if err := validatePinnedHostQueueGate(retryHost, placement.ConstraintsFromJob(job)); err != nil {
				return err
			}
			if err := persistPreparedRetryProject(tx, job, preparedRetry); err != nil {
				return err
			}
			if len(updates) > 0 {
				if err := db.SetJobPlacementReasons(tx, job.ID, nil); err != nil {
					return fmt.Errorf("clear stale placement reasons: %w", err)
				}
				job.PlacementReasons = nil
				if err := db.SetJobPlacementBlocked(tx, job.ID, ""); err != nil {
					return fmt.Errorf("clear stale placement blocker: %w", err)
				}
			}
			if !shouldForceFreshAttempt && len(updates) == 0 {
				return nil
			}
			if shouldForceFreshAttempt {
				if job.HasTag(db.ProcessedTag) {
					if err := removeJobTagFromLoaded(tx, job, db.ProcessedTag); err != nil {
						return fmt.Errorf("remove processed tag: %w", err)
					}
				}
				if err := db.RequeueFreshAttemptByTargetTx(tx, jobID, retryHost, retryLaunchID); err != nil {
					return fmt.Errorf("create fresh queued attempt: %w", err)
				}
				if err := db.SetJobMetadata(tx, jobID, persistentAttemptMetadata(job.Metadata)); err != nil {
					return fmt.Errorf("carry retry metadata: %w", err)
				}
			}
			return nil
		}); err != nil {
			return err
		}

		if !shouldForceFreshAttempt && len(updates) == 0 {
			fmt.Printf("Job %s is already queued; metadata refreshed, changed sources will be re-synced on dispatch\n", ids.FormatJobID(jobID))
			tryResumeRunawayBreaker(database, job)
			return nil
		}

		if shouldForceFreshAttempt {
			_ = logcache.Delete(jobID)
			fmt.Printf("Restarted queued job %s (fresh retry attempt)\n", ids.FormatJobID(jobID))
			fmt.Printf("  Retry budget reset\n")
			fmt.Printf("  Source metadata refreshed; changed sources will be re-synced on dispatch\n")
			printRestartModeLine()
			for _, update := range updates {
				fmt.Printf("  %s\n", update)
			}
			tryResumeRunawayBreaker(database, job)
			return nil
		}

		fmt.Printf("Updated queued job %s\n", ids.FormatJobID(jobID))
		for _, update := range updates {
			fmt.Printf("  %s\n", update)
		}
		tryResumeRunawayBreaker(database, job)
		return nil
	}
	if effectiveStatus == db.StatusRunning || effectiveStatus == db.StatusStarting {
		return fmt.Errorf("job is currently %s; kill it first if you want to retry", effectiveStatus)
	}

	if job.Command == "" {
		return fmt.Errorf("job missing command")
	}
	if err := validatePinnedHostQueueGate(job.Host, restartPlacementConstraints(job, overrides)); err != nil {
		return err
	}
	preparedRetry, err := prepareRetryProjectAndSource(job)
	if err != nil {
		return err
	}

	retryHost, retryLaunchID, err := resolveRetryTarget(database, retryJob)
	if err != nil {
		return err
	}

	// Retain a concrete target; otherwise release the old rental assignment.
	if job.IsLaunchJob() {
		var updates []string
		if err := withRestartTx(database, func(tx *sql.Tx) error {
			var err error
			updates, err = applyRestartOverrides(tx, job, overrides)
			if err != nil {
				return err
			}
			if err := validatePinnedHostQueueGate(retryHost, placement.ConstraintsFromJob(job)); err != nil {
				return err
			}
			if err := persistPreparedRetryProject(tx, job, preparedRetry); err != nil {
				return err
			}
			if job.HasTag(db.ProcessedTag) {
				if err := removeJobTagFromLoaded(tx, job, db.ProcessedTag); err != nil {
					return fmt.Errorf("remove processed tag: %w", err)
				}
			}
			if retryHost != "" || retryLaunchID != nil {
				if err := db.RequeueFreshAttemptByTargetTx(tx, jobID, retryHost, retryLaunchID); err != nil {
					return fmt.Errorf("create fresh queued attempt: %w", err)
				}
			} else if err := db.ResetJobToUnplacedTx(tx, jobID, job); err != nil {
				return err
			}
			if err := db.SetJobMetadata(tx, jobID, persistentAttemptMetadata(job.Metadata)); err != nil {
				return fmt.Errorf("carry retry metadata: %w", err)
			}
			return nil
		}); err != nil {
			return err
		}
		_ = logcache.Delete(jobID)
		fmt.Printf("Reset job %s to queued\n", ids.FormatJobID(jobID))
		if note := retryDriverFloorNote(database, job); note != "" {
			fmt.Print(note)
		}
		printRestartModeLine()
		for _, update := range updates {
			fmt.Printf("  %s\n", update)
		}
		tryResumeRunawayBreaker(database, job)
		return nil
	}

	if !job.HasInventoryHost() && retryHost == "" && retryLaunchID == nil {
		// Only jobs without a concrete retry target return to the unplaced
		// pool. A stored host survives even when the latest attempt is unplaced.
		if err := withRestartTx(database, func(tx *sql.Tx) error {
			if _, err := applyRestartOverrides(tx, job, overrides); err != nil {
				return err
			}
			if err := validatePinnedHostQueueGate(retryHost, placement.ConstraintsFromJob(job)); err != nil {
				return err
			}
			if err := persistPreparedRetryProject(tx, job, preparedRetry); err != nil {
				return err
			}
			if job.HasTag(db.ProcessedTag) {
				if err := removeJobTagFromLoaded(tx, job, db.ProcessedTag); err != nil {
					return fmt.Errorf("remove processed tag: %w", err)
				}
			}
			if err := db.ResetJobToUnplacedTx(tx, jobID, job); err != nil {
				return err
			}
			if err := db.SetJobMetadata(tx, jobID, persistentAttemptMetadata(job.Metadata)); err != nil {
				return fmt.Errorf("carry retry metadata: %w", err)
			}
			return nil
		}); err != nil {
			return err
		}
		_ = logcache.Delete(jobID)
		fmt.Printf("Reset job %s to queued (unplaced job)\n", ids.FormatJobID(jobID))
		printRestartModeLine()
		tryResumeRunawayBreaker(database, job)
		return nil
	}

	// Requeue with same ID (archives the previous run)
	if !requeueableStatuses[effectiveStatus] {
		return fmt.Errorf("cannot retry job with status '%s'; only unresolved or terminal jobs can be retried", effectiveStatus)
	}

	if retryHost != "" || retryLaunchID != nil {
		var updates []string
		if err := withRestartTx(database, func(tx *sql.Tx) error {
			var err error
			updates, err = applyRestartOverrides(tx, job, overrides)
			if err != nil {
				return err
			}
			if err := validatePinnedHostQueueGate(retryHost, placement.ConstraintsFromJob(job)); err != nil {
				return err
			}
			if err := persistPreparedRetryProject(tx, job, preparedRetry); err != nil {
				return err
			}
			if job.HasTag(db.ProcessedTag) {
				if err := removeJobTagFromLoaded(tx, job, db.ProcessedTag); err != nil {
					return fmt.Errorf("remove processed tag: %w", err)
				}
			}
			if err := db.RequeueFreshAttemptByTargetTx(tx, jobID, retryHost, retryLaunchID); err != nil {
				return fmt.Errorf("create fresh queued attempt: %w", err)
			}
			if err := db.SetJobMetadata(tx, jobID, persistentAttemptMetadata(job.Metadata)); err != nil {
				return fmt.Errorf("carry retry metadata: %w", err)
			}
			return nil
		}); err != nil {
			return err
		}
		_ = logcache.Delete(jobID)
		fmt.Printf("Restarted job %s on %s\n", ids.FormatJobID(jobID), retryHost)
		fmt.Printf("  Status: %s → queued\n", oldStatus)
		printRestartModeLine()
		for _, update := range updates {
			fmt.Printf("  %s\n", update)
		}
		if job.Description != "" {
			fmt.Printf("  Description: %s\n", job.Description)
		}
		if len(job.EnvVars) > 0 {
			fmt.Printf("  Env vars: %s\n", formatEnvVarsForDisplay(job.EnvVars))
		}
		return nil
	} else {
		var updates []string
		var message string
		if err := withRestartTx(database, func(tx *sql.Tx) error {
			var err error
			updates, err = applyRestartOverrides(tx, job, overrides)
			if err != nil {
				return err
			}
			if err := validatePinnedHostQueueGate(retryHost, placement.ConstraintsFromJob(job)); err != nil {
				return err
			}
			if err := persistPreparedRetryProject(tx, job, preparedRetry); err != nil {
				return err
			}
			if job.HasTag(db.ProcessedTag) {
				if err := removeJobTagFromLoaded(tx, job, db.ProcessedTag); err != nil {
					return fmt.Errorf("remove processed tag: %w", err)
				}
			}
			if err := db.RequeueByIDTx(tx, jobID); err != nil {
				return fmt.Errorf("update status to queued: %w", err)
			}
			if err := db.SetJobMetadata(tx, jobID, persistentAttemptMetadata(job.Metadata)); err != nil {
				return fmt.Errorf("carry retry metadata: %w", err)
			}
			message = fmt.Sprintf("Job %s requeued locally; source sync + dispatch will run on next host sync", ids.FormatJobID(job.ID))
			return nil
		}); err != nil {
			return err
		}
		if message != "" {
			fmt.Println(message)
		}
		_ = logcache.Delete(jobID)
		fmt.Printf("Restarted job %s on %s\n", ids.FormatJobID(jobID), job.Host)
		fmt.Printf("  Status: %s → queued\n", oldStatus)
		printRestartModeLine()
		for _, update := range updates {
			fmt.Printf("  %s\n", update)
		}
		if job.Description != "" {
			fmt.Printf("  Description: %s\n", job.Description)
		}
		if len(job.EnvVars) > 0 {
			fmt.Printf("  Env vars: %s\n", formatEnvVarsForDisplay(job.EnvVars))
		}
		return nil
	}
}

func withRestartTx(database *sql.DB, fn func(*sql.Tx) error) error {
	tx, err := database.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err := fn(tx); err != nil {
		return err
	}
	return tx.Commit()
}

func removeJobTagFromLoaded(database restartExecer, job *db.Job, tag string) error {
	tag = db.CanonicalizeTag(tag)
	if tag == "" {
		return fmt.Errorf("tag cannot be empty")
	}
	if job == nil || len(job.Tags) == 0 {
		return nil
	}
	updated := make([]string, 0, len(job.Tags))
	for _, existing := range job.Tags {
		if existing != tag {
			updated = append(updated, existing)
		}
	}
	if err := db.SetJobTags(database, job.ID, updated); err != nil {
		return err
	}
	job.Tags = updated
	return nil
}

// retryDriverFloorNote warns when re-placement is unlikely to help. A
// driver-incompatibility failure sends the job back to the unplaced pool, and
// placement then selects against the job's driver floor — so if the machine
// that just failed ALREADY met that floor, the replacement is chosen by the
// same criterion that just proved insufficient and can fail identically.
//
// This is the residual of wb94: re-placing beats re-pinning to the machine that
// failed, but it is not a fix when the floor itself is the under-specified
// thing. Weft says so rather than letting the user discover it one rental at a
// time.
//
// Silent unless weft can show the floor was met, and only for the reasons where
// the driver floor is the selection criterion — a broken card
// (infra_cuda_hardware_fault) or a GPU-count shortfall really is fixed by a
// different machine.
func retryDriverFloorNote(database *sql.DB, job *db.Job) string {
	if job == nil {
		return ""
	}
	switch job.FailureReason {
	case db.FailureReasonCUDADriverTooOld, db.FailureReasonInfraTorchPreflightFailed:
	case db.FailureReasonTorchPreflightPlacementDefect:
		// Positive driver/architecture incompatibility calls for a compatible
		// target, not advice that another target meeting the floor cannot help.
		return ""
	default:
		return ""
	}
	machine, ok := driverFloorAlreadySatisfied(database, job)
	if !ok {
		return ""
	}
	return fmt.Sprintf("  note: the previous machine ran %s and already met this job's driver\n"+
		"        floor, so a replacement selected against the same floor can fail the\n"+
		"        same way. Raise the floor, or pin torch to a build the drivers you\n"+
		"        rent can run.\n", machine)
}

func resolveRetryTarget(database *sql.DB, job *db.Job) (string, *int64, error) {
	if job == nil {
		return "", nil, nil
	}
	storedHost, err := retryStoredPlacementHost(database, job.ID)
	if err != nil {
		return "", nil, err
	}
	if storedHost != "" && !db.IsLaunchHost(storedHost) {
		return storedHost, nil, nil
	}
	if job.HasInventoryHost() {
		return job.Host, nil, nil
	}
	if db.IsRentalTargetIncompatibleFailureReason(job.FailureReason) {
		return "", nil, nil
	}
	if job.LaunchID == nil || *job.LaunchID <= 0 {
		return "", nil, nil
	}
	launch, err := db.GetLaunch(database, *job.LaunchID)
	if err != nil {
		return "", nil, fmt.Errorf("get launch %d: %w", *job.LaunchID, err)
	}
	if launch == nil || !db.IsLiveLaunchStatus(launch.Status) {
		return "", nil, nil
	}
	if required := job.RequestedPlatform(); required != "" {
		if result := placement.EvaluateEligibility(placement.Constraints{Platform: required}, campaign.TargetSpecFromCloudInstance(*launch)); !result.Eligible {
			return "", nil, nil
		}
	}
	launchID := *job.LaunchID
	return "", &launchID, nil
}

func retryStoredPlacementHost(database *sql.DB, jobID int64) (string, error) {
	var host sql.NullString
	err := database.QueryRow(`SELECT placement_host FROM jobs WHERE id = ?`, jobID).Scan(&host)
	if err == sql.ErrNoRows {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("get stored placement host for job %d: %w", jobID, err)
	}
	if !host.Valid {
		return "", nil
	}
	return strings.TrimSpace(host.String), nil
}

func printRestartModeLine() {
	switch {
	case restartFromScratch:
		fmt.Printf("  Mode: from scratch\n")
	case restartCheckpointed:
		fmt.Printf("  Mode: checkpointed\n")
	}
}

func tryResumeRunawayBreaker(database *sql.DB, job *db.Job) {
	if resumed, err := campaign.ResumeRunawayBreakerForJob(database, job); err != nil {
		slog.Warn("failed to resume runaway breaker", "error", err)
	} else if resumed {
		fmt.Printf("  Auto-launch resumed (was paused due to repeated failures)\n")
	}
}
