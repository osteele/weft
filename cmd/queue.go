package cmd

import (
	"database/sql"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	hostsyncapp "github.com/osteele/weft/internal/app/hostsync"
	"github.com/osteele/weft/internal/artifactspec"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/logcache"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/queuerunner"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/workdir"
	"github.com/spf13/cobra"
)

var queueCmd = &cobra.Command{
	Use:     "queue",
	Aliases: []string{"queues"},
	Short:   "Manage job queues on remote hosts",
	Long: `Manage job queues on remote hosts.

Jobs can run concurrently when the host's CPU, GPU, exclusivity, and benchmark
gates permit. The queue runner stays active without requiring the local machine
to remain connected.`,
}

var queueAddCmd = &cobra.Command{
	Use:   "add [host] <command>",
	Short: "Add a job to the queue",
	Long: `Add a job to a remote queue for managed execution.

The queue runner considers jobs in FIFO order and can run several jobs when
resource gates permit.

Examples:
  weft queue add cool30 'python train.py --epochs 100'
  weft queue add --host cool30 'python train.py --epochs 100'
  weft queue add -m "Training run 1" cool30 'python train.py'
  weft queue add -e CUDA_VISIBLE_DEVICES=0 cool30 'python train.py'
  weft queue add --after wj42 cool30 'python eval.py'  # Run after job wj42 completes`,
	Args: usageArgs(cobra.RangeArgs(1, 2)),
	RunE: runQueueAdd,
}

var queueStartCmd = &cobra.Command{
	Use:   "start [host]",
	Short: "Start the queue runner on a remote host",
	Long: `Start the queue runner on a remote host.

The queue runner schedules jobs from the queue subject to resource gates.
It continues running even when you disconnect.

This command is idempotent - safe to call multiple times.

Examples:
  weft queue start cool30
  weft queue start --host cool30`,
	Args: usageArgs(cobra.MaximumNArgs(1)),
	RunE: runQueueStart,
}

var queueStopCmd = &cobra.Command{
	Use:   "stop [host]",
	Short: "Stop the queue runner after running jobs finish",
	Long: `Stop the queue runner after all running jobs complete.

This sends a stop signal that prevents new starts. The runner exits gracefully
after every running job finishes.

Examples:
  weft queue stop cool30
  weft queue stop --host cool30`,
	Args: usageArgs(cobra.MaximumNArgs(1)),
	RunE: runQueueStop,
}

var queueListCmd = &cobra.Command{
	Use:   "list [host]",
	Short: "List jobs in the queue",
	Long: `Show jobs waiting in the queue and all currently running jobs.

Examples:
  weft queue list cool30
  weft queue list --host cool30`,
	Args: usageArgs(cobra.MaximumNArgs(1)),
	RunE: runQueueList,
}

var queueStatusCmd = &cobra.Command{
	Use:   "status [host]",
	Short: "Show queue runner status",
	Long: `Show the status of the queue runner on a remote host.

Displays whether the runner is active, current job (if any), and queue depth.

Examples:
  weft queue status cool30
  weft queue status --host cool30`,
	Args: usageArgs(cobra.MaximumNArgs(1)),
	RunE: runQueueStatus,
}

var queueUpdateCmd = &cobra.Command{
	Use:   "update [host]",
	Short: "Update the queue runner agent on one host or across the fleet",
	Long: `Deploy the current queue runner agent on remote hosts.

If the binary changed and the runner is active, it re-execs into the new
version while preserving pending and running job state.

With --all or --hosts, every named host is attempted even if an earlier one
fails, and a per-host summary is printed. A host that could not be reached is
reported separately from one that failed to converge: an unreachable host is an
unobserved host, not a known-stale one.

Examples:
  weft queue update cool30
  weft queue update --host cool30
  weft queue update --all
  weft queue update --hosts cool30,studio`,
	Args: usageArgs(cobra.MaximumNArgs(1)),
	RunE: runQueueUpdate,
}

var (
	queueUpdateAll   bool
	queueUpdateHosts []string
)

var queueRemoveCmd = &cobra.Command{
	Use:   "remove <job-id>...",
	Short: "Remove one or more queued jobs",
	Long: `Remove jobs from the queue before they start.

This removes jobs from both the remote queue file and the local database.
Only works for jobs that haven't started yet (status: queued).

Examples:
  weft queue remove wj123
  weft queue remove wj123 wj124 wj125`,
	Args: usageArgs(cobra.MinimumNArgs(1)),
	RunE: runQueueRemove,
}

var queueFrontCmd = &cobra.Command{
	Use:   "front <job-id>",
	Short: "Move a queued job to the front of the queue",
	Long: `Move a queued job to the front of the queue so it runs next.

The job becomes the next pending candidate. It starts when the runner's
resource gates permit.
Only works for jobs that haven't started yet (status: queued).

Examples:
  weft queue front wj123`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runQueueFront,
}

var editCmd = &cobra.Command{
	Use:   "edit <job-id>",
	Short: "Edit queued, draft, or running job metadata",
	Long: `Edit a job's description, command, directory, environment variables, tags, or dependencies.

For running jobs, only display-only metadata can be changed: the description
(--message) and tags that do not affect scheduling (e.g. 'processed'). Tags that
affect placement or execution (rental, inventory, provider:*, exclusive,
benchmark-isolation, interruptible, cpu-intensive) are frozen while the job runs.

Examples:
  weft edit wj1595 --depends-on wj1599
  weft edit wj1595 --command "python eval.py"
  weft edit wj1595 --env FOO=bar --env BAZ=qux
  weft edit wj1595 --tag benchmark-isolation --tag exp-012
  weft edit wj1595 --input hf:EleutherAI/pythia-160m
  weft edit wj1595 --needs output/run/ckpt.pt:1778`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runEdit,
}

var queueEditCmd = &cobra.Command{
	Use:   "edit <job-id>",
	Short: "Alias for 'weft edit'",
	Long:  "Alias for 'weft edit'. All flags are shared with the top-level command.",
	Args:  usageArgs(cobra.ExactArgs(1)),
	RunE:  runEdit,
}

var (
	queueDir_           string
	queueDescription    string
	queueProject        string
	queuePlatform       string
	queueEnvVars        []string
	queueHFToken        bool
	queueHFTokenFrom    string
	queueSecretVars     []string
	queueDiskGB         int
	queueDiskMaxGB      int
	queueRuntimeDiskGB  int
	queueTags           []string
	queueAttrs          []string
	queueAfter          int64
	queueAfterRaw       string
	queueAfterAny       int64
	queueAfterAnyRaw    string
	queueNoStart        bool
	queueDraft          bool
	queueWait           bool
	queueNoWait         bool
	queueEditDepends    []string
	queueEditDependsAny []string
	queueEditClearDeps  bool
	editMessage         string
	editProject         string
	editCommand         string
	editDirectory       string
	editEnvVars         []string
	editClearEnv        bool
	editTags            []string
	editRemoveTags      []string
	editClearTags       bool
	editStatus          string
	editRetry           bool
	editGPUClass        string
	editPlatform        string
	editGPUMem          int
	editGPUMemMax       int
	editMinSurvival     float64
	editMaxHourlyRate   string
	editMaxSpend        string
	editMaxTime         string
	editWallTime        string
	editGracePeriod     string
	editProvider        string
	editRunpodCloudType string
	editInputs          []string
	editClearInputs     bool
	editNeeds           []string
	editClearNeeds      bool
	queueHost           string // Shared --host flag for queue subcommands
)

// allowedStatusTransitions defines which status transitions are valid for the edit command.
// These are statuses that can be transitioned TO queued.
var requeueableStatuses = map[string]bool{
	db.StatusKilled:     true,
	db.StatusDead:       true,
	db.StatusFailed:     true,
	db.StatusCanceled:   true,
	db.StatusSkipped:    true,
	db.StatusCompleted:  true,
	db.StatusUnresolved: true,
}

// addQueueHostFlag adds the --host flag to a queue subcommand
func addQueueHostFlag(cmd *cobra.Command) {
	cmd.Flags().StringVar(&queueHost, "host", "", "Target host")
}

// resolveQueueHost resolves host from --host flag or positional argument.
// For commands that take host as first positional arg.
// Returns an error if the resolved host is a legacy synthetic rental host.
func resolveQueueHost(args []string) (string, error) {
	var host string
	if queueHost != "" {
		host = queueHost
	} else if len(args) > 0 {
		host = args[0]
	} else {
		return "", fmt.Errorf("host is required (provide as argument or use --host)")
	}
	if db.IsLaunchHost(host) || isInstanceIDArg(host) {
		return "", fmt.Errorf("queue commands are not supported for cloud instances; use 'weft instance status %s' (or 'weft campaign' commands) instead", host)
	}
	return host, nil
}

func init() {
	rootCmd.AddCommand(queueCmd)
	rootCmd.AddCommand(editCmd)
	queueCmd.AddCommand(queueAddCmd)
	queueCmd.AddCommand(queueStartCmd)
	queueCmd.AddCommand(queueStopCmd)
	queueCmd.AddCommand(queueListCmd)
	queueCmd.AddCommand(queueStatusCmd)
	queueCmd.AddCommand(queueUpdateCmd)
	queueCmd.AddCommand(queueRemoveCmd)
	queueCmd.AddCommand(queueFrontCmd)
	queueCmd.AddCommand(queueEditCmd)
	addEditFlags(editCmd)
	addEditFlags(queueEditCmd)

	// Add --host flag to queue subcommands
	addQueueHostFlag(queueAddCmd)
	addQueueHostFlag(queueStartCmd)
	addQueueHostFlag(queueStopCmd)
	addQueueHostFlag(queueListCmd)
	addQueueHostFlag(queueStatusCmd)
	addQueueHostFlag(queueUpdateCmd)
	queueUpdateCmd.Flags().BoolVar(&queueUpdateAll, "all", false, "Converge every inventory host")
	queueUpdateCmd.Flags().StringSliceVar(&queueUpdateHosts, "hosts", nil, "Converge the named hosts (comma-separated)")

	queueAddCmd.Flags().StringVarP(&queueDir_, "directory", "C", "", "Working directory (default: current directory path; alias: --dir)")
	queueAddCmd.Flags().StringVar(&queueProject, "project", "", "Project name (default: repo root name for the working directory)")
	queueAddCmd.Flags().StringVar(&queuePlatform, "platform", "", "Required workload OS/architecture")
	queueAddCmd.Flags().StringVarP(&queueDescription, "message", "m", "", "Description of the job")
	queueAddCmd.Flags().StringVarP(&queueDescription, "description", "d", "", "[deprecated: use -m] Description of the job")
	queueAddCmd.Flags().MarkHidden("description")
	queueAddCmd.Flags().StringSliceVarP(&queueEnvVars, "env", "e", nil, "Environment variable (VAR=value), can be repeated")
	addSecretEnvFlags(queueAddCmd, &queueHFToken, &queueHFTokenFrom, &queueSecretVars)
	queueAddCmd.Flags().IntVar(&queueDiskGB, "disk", 0, "Rental instance disk floor in GB")
	queueAddCmd.Flags().IntVar(&queueRuntimeDiskGB, "runtime-disk", 0, "Extra rental scratch/cache disk headroom in GB")
	queueAddCmd.Flags().IntVar(&queueDiskMaxGB, "disk-max", 0, "Cap the estimated rental disk at this many GB (may lower the request below the estimate)")
	queueAddCmd.Flags().StringSliceVar(&queueTags, "tag", nil, "Tag to attach to the job (can be repeated). Reserved tags: 'exclusive' runs alone; 'benchmark-isolation' waits for system-wide idle; 'rental' skips local placement; 'inventory' blocks rental placement; 'interruptible' allows interruptible cloud placement ('preemptible' is accepted as a synonym)")
	queueAddCmd.Flags().StringArrayVar(&queueAttrs, "attr", nil, "Opaque client attribute KEY=VALUE recorded on the job and never read by weft (repeatable, at most 32; keys match ^[a-z][a-z0-9_.-]{0,63}$, values are 1-256 bytes of UTF-8 without control characters)")
	queueAddCmd.Flags().StringVar(&queueAfterRaw, "after", "", "Start job after another job succeeds (job ID)")
	queueAddCmd.Flags().StringVar(&queueAfterRaw, "depends-on", "", "Alias for --after; start job after another job succeeds (job ID)")
	queueAddCmd.Flags().StringVar(&queueAfterAnyRaw, "after-any", "", "Start job after another job completes, success or failure (job ID)")
	queueAddCmd.Flags().BoolVar(&queueNoStart, "no-start", false, "Don't auto-start the queue runner")
	queueAddCmd.Flags().BoolVar(&queueDraft, "draft", false, "Create the job in draft status without syncing to the remote queue")
	queueAddCmd.Flags().BoolVar(&queueWait, "wait", false, "Wait for job to complete before returning")
	queueAddCmd.Flags().BoolVar(&queueNoWait, "no-wait", false, "Don't wait for job (default behavior, for explicit acknowledgment)")
	addJobAddFlagAliases(queueAddCmd)

}

func runQueueAdd(cmd *cobra.Command, args []string) error {
	var host, command string
	if queueHost != "" {
		// --host flag used, all args are the command
		host = queueHost
		command = strings.Join(args, " ")
	} else if len(args) >= 2 {
		// Positional: first arg is host, rest is command
		host = args[0]
		command = strings.Join(args[1:], " ")
	} else {
		return fmt.Errorf("requires host (via --host or first argument) and command")
	}

	// Validate command against blocked patterns
	cfg, _ := config.Load()
	setUsageHintsFromConfig(cfg)
	if err := cfg.ValidateCommand(command); err != nil {
		return err
	}

	// Resolve working directory (automap from CWD if -C not specified)
	workingDir, err := workdir.ResolveWorkingDir(queueDir_, cmd.ErrOrStderr())
	if err != nil {
		return fmt.Errorf("get working dir: %w", err)
	}

	if queueDir_ != "" {
		maybeWarnHomePrefixedDir(host, workingDir)
	}

	projectName, err := workdir.ResolveProjectName(queueProject, workingDir)
	if err != nil {
		return fmt.Errorf("resolve project: %w", err)
	}

	localDir := workdir.ResolveLocal(workingDir)

	warnPEP723ScriptEnvironmentMismatch(cmd.ErrOrStderr(), localDir, command)

	// Print recommendations for common patterns
	printCommandRecommendations(command, localDir)

	outputDirs := config.ProjectOutputDirs(localDir)

	projectInputs := config.ProjectInputs(localDir)
	scriptMeta, scriptMetaErr := dataloc.ScanScriptMeta(localDir, command)
	if scriptMetaErr != nil {
		return scriptMetaErr
	}
	queueInputs := mergeDedup(projectInputs, scriptMetaInputs(scriptMeta))
	autoDetectedInputs := autoDetectedInputsForCommand(localDir, command, queueInputs)
	queueInputs = mergeDedup(queueInputs, autoDetectedInputs)
	if len(autoDetectedInputs) > 0 {
		fmt.Fprintf(cmd.ErrOrStderr(), "Auto-detected inputs: %s\n", strings.Join(autoDetectedInputs, ", "))
	}
	queueEnvVars, err = applySecretEnv(queueEnvVars, queueInputs, queueHFToken, queueHFTokenFrom, queueSecretVars)
	if err != nil {
		return err
	}
	sourceMeta, err := buildJobSourceMetadata(localDir, queueInputs, []string{command})
	if err != nil {
		return err
	}
	if queueAfter, err = parseOptionalJobIDFlag("after", queueAfterRaw); err != nil {
		return err
	}
	if queueAfterAny, err = parseOptionalJobIDFlag("after-any", queueAfterAnyRaw); err != nil {
		return err
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	if queueAfter > 0 && queueAfterAny > 0 {
		return fmt.Errorf("cannot use both --after/--depends-on and --after-any")
	}
	if queueWait && queueNoWait {
		return fmt.Errorf("--wait and --no-wait cannot be used together")
	}
	if queueWait && queueDraft {
		return fmt.Errorf("--wait cannot be combined with --draft")
	}
	queueAttributes, err := db.ParseJobAttributeMap(queueAttrs)
	if err != nil {
		return usageError{err: err}
	}
	diskMeta := buildDiskMetadata(queueDiskGB, queueDiskMaxGB, queueRuntimeDiskGB)
	cliOverrides := &db.CLIResourceOverrides{}
	if cmd.Flags().Changed("platform") && strings.TrimSpace(queuePlatform) == "" {
		return fmt.Errorf("--platform requires a nonempty OS/architecture")
	}
	queuePlatform, err = compat.NormalizePlatform(queuePlatform)
	if err != nil {
		return err
	}
	if queuePlatform == "" && scriptMeta != nil {
		queuePlatform = scriptMeta.Platform
	}
	cliOverrides.Platform = queuePlatform
	if strings.TrimSpace(host) != "" {
		cliOverrides.Host = strings.TrimSpace(host)
	}
	if cmd.Flags().Changed("disk") {
		disk := queueDiskGB
		cliOverrides.DiskGB = &disk
	}
	if cmd.Flags().Changed("runtime-disk") {
		runtimeDisk := queueRuntimeDiskGB
		cliOverrides.RuntimeDiskGB = &runtimeDisk
	}
	if cmd.Flags().Changed("disk-max") {
		diskMax := queueDiskMaxGB
		cliOverrides.DiskMaxGB = &diskMax
	}
	queueCPUCores := 0
	queueCPUMemGB := 0
	queueInterconnect := ""
	if scriptMeta != nil {
		if scriptMeta.CPUCores > 0 {
			queueCPUCores = scriptMeta.CPUCores
			cores := scriptMeta.CPUCores
			cliOverrides.CPUCores = &cores
		}
		if scriptMeta.CPUMemGB > 0 {
			strict := scriptMeta.CPUMemStrict != nil && *scriptMeta.CPUMemStrict
			queueCPUMemGB = db.EffectiveCPUMemGB(scriptMeta.CPUMemGB, strict)
			mem := scriptMeta.CPUMemGB
			cliOverrides.CPUMemGB = &mem
			if strict {
				cliOverrides.CPUMemStrict = &strict
			}
		}
		if scriptMeta.Interconnect != "" {
			var normalizeErr error
			queueInterconnect, normalizeErr = normalizeInterconnect(scriptMeta.Interconnect)
			if normalizeErr != nil {
				return normalizeErr
			}
			cliOverrides.Interconnect = queueInterconnect
		}
	}

	var deps []queueDependency
	var cloudAfter []db.JobDependencyRef
	if queueAfter > 0 {
		localDep, cloudDep, err := resolveDependencyForTarget(database, queueAfter, host, false)
		if err != nil {
			return err
		}
		if localDep != nil {
			deps = append(deps, *localDep)
		}
		if cloudDep != nil {
			cloudAfter = append(cloudAfter, *cloudDep)
		}
	}
	if queueAfterAny > 0 {
		localDep, cloudDep, err := resolveDependencyForTarget(database, queueAfterAny, host, true)
		if err != nil {
			return err
		}
		if localDep != nil {
			deps = append(deps, *localDep)
		}
		if cloudDep != nil {
			cloudAfter = append(cloudAfter, *cloudDep)
		}
	}

	if queueDraft {
		gpu := extractGPUFromEnvVars(queueEnvVars)
		gpuMemGB, gpuMemMaxGB, _ := resolveEffectiveGPUMemAndCeiling(cfg, nil, nil, gpu, "", false, host, projectName, command, 0)
		depSpec := encodeQueueDependencies(deps)
		jobID, err := db.RecordDraftJob(database, host, workingDir, command, queueDescription, gpu, depSpec)
		if err != nil {
			return fmt.Errorf("record draft job: %w", err)
		}
		backend, err := ops.ResolveBackend(host, 5*time.Second)
		if err != nil {
			return fmt.Errorf("resolve backend: %w", err)
		}
		if err := db.SetJobBackend(database, jobID, backend); err != nil {
			return fmt.Errorf("set job backend: %w", err)
		}
		if err := db.SetJobEnvVars(database, jobID, queueEnvVars); err != nil {
			db.DeleteJob(database, jobID)
			return fmt.Errorf("record draft env vars: %w", err)
		}
		if len(queueTags) > 0 {
			if err := db.SetJobTags(database, jobID, queueTags); err != nil {
				db.DeleteJob(database, jobID)
				return fmt.Errorf("record draft tags: %w", err)
			}
		}
		if gpuMemGB != nil {
			if err := db.SetJobGPUMemGB(database, jobID, gpuMemGB); err != nil {
				db.DeleteJob(database, jobID)
				return fmt.Errorf("record draft GPU memory: %w", err)
			}
		}
		if gpuMemMaxGB != nil {
			if err := db.SetJobGPUMemMaxGB(database, jobID, gpuMemMaxGB); err != nil {
				db.DeleteJob(database, jobID)
				return fmt.Errorf("record draft legacy GPU memory upper metadata: %w", err)
			}
		}
		if projectName != "" {
			if err := db.SetJobProject(database, jobID, projectName); err != nil {
				db.DeleteJob(database, jobID)
				return fmt.Errorf("record draft project: %w", err)
			}
		}
		if len(queueInputs) > 0 {
			if err := db.SetJobInputs(database, jobID, queueInputs); err != nil {
				db.DeleteJob(database, jobID)
				return fmt.Errorf("record draft inputs: %w", err)
			}
		}
		if len(outputDirs) > 0 {
			if err := db.SetJobOutputDirs(database, jobID, outputDirs); err != nil {
				db.DeleteJob(database, jobID)
				return fmt.Errorf("record draft output dirs: %w", err)
			}
		}
		if len(cloudAfter) > 0 || diskMeta != nil || sourceMeta != nil || len(queueAttributes) > 0 {
			meta := &db.JobMetadata{Disk: diskMeta, Source: sourceMeta, Attributes: queueAttributes}
			if len(cloudAfter) > 0 {
				meta.Dependencies = &db.JobDependencyMetadata{
					CloudAfter: append([]db.JobDependencyRef(nil), cloudAfter...),
				}
			}
			if err := db.SetJobMetadata(database, jobID, meta); err != nil {
				db.DeleteJob(database, jobID)
				return fmt.Errorf("record draft metadata: %w", err)
			}
		}
		if !cliOverrides.IsEmpty() {
			if err := db.SetJobCLIResourceOverrides(database, jobID, cliOverrides); err != nil {
				db.DeleteJob(database, jobID)
				return fmt.Errorf("record draft cli overrides: %w", err)
			}
		}
		fmt.Printf("Draft job #%d saved for %s\n\n", jobID, host)
		fmt.Printf("  Working dir: %s\n", workingDir)
		fmt.Printf("  Command: %s\n", command)
		if queueDescription != "" {
			fmt.Printf("  Description: %s\n", queueDescription)
		}
		if len(queueEnvVars) > 0 {
			fmt.Printf("  Env vars: %s\n", formatEnvVarsForDisplay(queueEnvVars))
		}
		printDiskPreview(os.Stdout, diskMeta)
		printSourceRootsPreview(os.Stdout, sourceMeta, remoteSourceRootForPreview(workingDir, host))
		if len(queueTags) > 0 {
			fmt.Printf("  Tags: %s\n", strings.Join(db.DisplayTags(queueTags), ", "))
		}
		if queueAfter > 0 {
			fmt.Printf("  After job: %s (will wait for success when queued)\n", ids.FormatJobID(queueAfter))
		}
		if queueAfterAny > 0 {
			fmt.Printf("  After job: %s (will wait for completion when queued)\n", ids.FormatJobID(queueAfterAny))
		}
		return nil
	}

	result, err := queueJob(database, queueJobOptions{
		Host:         host,
		WorkingDir:   workingDir,
		Command:      command,
		Description:  queueDescription,
		Project:      projectName,
		EnvVars:      queueEnvVars,
		Tags:         queueTags,
		CPUCores:     queueCPUCores,
		CPUMemGB:     queueCPUMemGB,
		Interconnect: queueInterconnect,
		Platform:     queuePlatform,
		Dependencies: deps,
		AutoStart:    !queueNoStart,
		Inputs:       queueInputs,
		OutputDirs:   outputDirs,
		CloudAfter:   cloudAfter,
		Disk:         diskMeta,
		Source:       sourceMeta,
		Attributes:   queueAttributes,
		CLIOverrides: cliOverrides,
	})
	if err != nil {
		return err
	}
	jobID := result.JobID
	if !cliOverrides.IsEmpty() {
		if err := db.SetJobCLIResourceOverrides(database, jobID, cliOverrides); err != nil {
			return fmt.Errorf("record cli overrides: %w", err)
		}
	}

	fmt.Printf("Job %s added to queue on %s\n\n", ids.FormatJobID(jobID), host)
	fmt.Printf("  Working dir: %s\n", workingDir)
	fmt.Printf("  Command: %s\n", command)
	if queueDescription != "" {
		fmt.Printf("  Description: %s\n", queueDescription)
	}
	if len(queueEnvVars) > 0 {
		fmt.Printf("  Env vars: %s\n", formatEnvVarsForDisplay(queueEnvVars))
	}
	printDiskPreview(os.Stdout, diskMeta)
	printSourceRootsPreview(os.Stdout, sourceMeta, remoteSourceRootForPreview(workingDir, host))
	if len(queueTags) > 0 {
		fmt.Printf("  Tags: %s\n", strings.Join(db.DisplayTags(queueTags), ", "))
	}
	if queueAfter > 0 {
		fmt.Printf("  After job: %s (will wait for success)\n", ids.FormatJobID(queueAfter))
	}
	if queueAfterAny > 0 {
		fmt.Printf("  After job: %s (will wait for completion)\n", ids.FormatJobID(queueAfterAny))
	}

	// Handle --wait: block until job completes
	if queueWait {
		return waitForQueuedJobCompletion(database, result.JobID, result.Deferred)
	}

	// Auto-start queue runner unless --no-start is specified
	if result.Deferred {
		fmt.Printf("\nJob saved locally. %s is offline — it will be sent to the remote queue on the next sync.\n", host)
		return nil
	}

	if !queueNoStart {
		backend, err := ops.ResolveBackend(host, 5*time.Second)
		if err == nil && backend == db.BackendSlurm {
			return nil
		}
		_, err = ensureQueueRunnerStarted(host)
		if err != nil {
			fmt.Fprintf(os.Stderr, "\nWarning: failed to start queue runner: %v\n", err)
		}
	}

	return nil
}

// ensureQueueRunnerStarted checks if the queue runner is running and starts it if not.
// It also ensures the agent binary is up-to-date before starting.
// Returns (true, nil) if the runner was started, (false, nil) if already running,
// or (false, error) if starting failed.
// The verified agent version is recorded so `weft host agent-status` reflects
// the deployment; if the state database cannot be opened, the runner is still
// started and the recording is skipped with a warning.
func ensureQueueRunnerStarted(host string) (bool, error) {
	database, err := db.Open()
	if err != nil {
		fmt.Fprintf(os.Stderr, "Warning: cannot open state database to record the %s agent deployment: %v\n", host, err)
		return hostsyncapp.EnsureQueueRunnerStarted(host)
	}
	defer database.Close()
	return hostsyncapp.EnsureQueueRunnerStartedWithDatabase(database, host)
}

func runQueueStart(cmd *cobra.Command, args []string) error {
	host, err := resolveQueueHost(args)
	if err != nil {
		return err
	}

	_, err = ensureQueueRunnerStarted(host)
	return err
}

func runQueueStop(cmd *cobra.Command, args []string) error {
	host, err := resolveQueueHost(args)
	if err != nil {
		return err
	}

	runner := queuerunner.NewRunner(host)
	return runner.SendStopSignal()
}

func runQueueList(cmd *cobra.Command, args []string) error {
	host, err := resolveQueueHost(args)
	if err != nil {
		return err
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	completed, unreachable, slow := performFastSyncForHosts(database, []string{host}, false)
	if !completed {
		if note := buildStaleDataNote(database, unreachable, slow); note != "" {
			fmt.Fprintln(os.Stderr, note)
		}
	}

	// Query jobs from database - this is the source of truth
	// Get queued jobs for this host/queue
	queuedJobs, err := db.ListQueued(database, host)
	if err != nil {
		return fmt.Errorf("list queued jobs: %w", err)
	}

	// Get running jobs for this host (running jobs may have been started from this queue)
	runningJobs, err := db.ListRunning(database, host)
	if err != nil {
		return fmt.Errorf("list running jobs: %w", err)
	}

	// Filter running jobs to only include those from this queue
	var jobs []*db.Job
	for _, job := range runningJobs {
		jobs = append(jobs, job)
	}
	jobs = append(jobs, queuedJobs...)

	if len(jobs) == 0 {
		fmt.Printf("No jobs in queue on %s\n", host)
		return nil
	}

	// Print in tabular format matching `list` command
	w := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "ID\tHOST\tSTATUS\tCOMMAND / DESCRIPTION")

	for _, job := range jobs {
		display := job.Description
		if display == "" {
			display = job.EffectiveCommand()
		}
		if len(display) > 40 {
			display = display[:39] + "…"
		}

		fmt.Fprintf(w, "%s\t%s\t%s\t%s\n",
			ids.FormatJobID(job.ID), host, job.Status, display)
	}

	return w.Flush()
}

func runQueueStatus(cmd *cobra.Command, args []string) error {
	host, err := resolveQueueHost(args)
	if err != nil {
		return err
	}

	runnerSession := opsqueue.TmuxSessionName()

	fmt.Printf("Queue on %s:\n\n", host)

	// The tmux probe is a live SSH fact, but a probe failure is unknown,
	// never STOPPED (wb164).
	exists, err := ssh.TmuxSessionExists(host, runnerSession)
	switch {
	case err != nil:
		fmt.Printf("Runner: unknown (probe failed: %v)\n", err)
	case exists:
		fmt.Println("Runner: ACTIVE")
	default:
		fmt.Println("Runner: STOPPED")
	}

	// The R2 state envelope is the only surface that records which agent
	// build the runner process is executing. Hosts on the SSH transport
	// never publish it, so no agent-version line exists for them. Dispatch
	// gates on the envelope's freshness, so staleness is stated beside the
	// values it qualifies rather than left as a parenthetical (wb164).
	if ops.HostUsesR2Queue(host) {
		view, viewErr := ops.FetchR2StateView(host)
		for _, line := range queueAgentVersionLines(host, runningAgentVersionFromView(view, viewErr), readDeployedAgentVersion(host)) {
			fmt.Println(line)
		}
		if note := publishedStateFreshnessNote(view, viewErr); note != "" {
			fmt.Println(note)
		}
	}
	// Get currently running job and queue depth. These reads ride the same
	// SSH transport as the tmux probe: a transport failure is unknown, never
	// an empty answer (wb164).
	currentFile := opsqueue.CurrentFilePath()
	currentID, _, currentErr := ssh.Run(host, fmt.Sprintf("cat %s 2>/dev/null || true", currentFile))
	currentID = strings.TrimSpace(currentID)

	if currentErr != nil {
		fmt.Printf("Current job: unknown (read failed: %v)\n", currentErr)
	} else if currentID != "" {
		fmt.Printf("Current job: %s\n", currentID)
	} else {
		fmt.Println("Current job: (none)")
	}

	stateFile := opsqueue.StateFilePath()
	countOutput, _, countErr := ssh.Run(host, fmt.Sprintf("jq -r '.pending | length // 0' %s 2>/dev/null || echo 0", stateFile))
	countOutput = strings.TrimSpace(countOutput)
	if countErr != nil {
		fmt.Println("Jobs waiting: unknown (read failed)")
	} else {
		fmt.Printf("Jobs waiting: %s\n", countOutput)
	}

	// Check for stop signal
	stopFile := opsqueue.StopFilePath()
	stopExists, _, _ := ssh.Run(host, fmt.Sprintf("test -f %s && echo yes || echo no", stopFile))
	if strings.TrimSpace(stopExists) == "yes" {
		fmt.Println("\nSTOP signal pending - runner will exit after all running jobs finish")
	}

	return nil
}

// publishedStateFreshnessNote states, beside the values it qualifies, when
// the published state envelope cannot back dispatch decisions. The
// dispatcher gates on this envelope's freshness, so a stale or unreadable
// envelope is a dispatch-relevant fact, not a display nicety.
func publishedStateFreshnessNote(view *ops.R2StateView, err error) string {
	switch {
	case err != nil:
		return fmt.Sprintf("Published state: unreadable (%v); dispatch refuses jobs until the runner publishes again", err)
	case view.Absent:
		return "Published state: none yet; dispatch refuses jobs until the runner publishes (see `weft queue start`)"
	case view.Stale:
		note := "Published state: stale"
		if view.Age > 0 {
			note = fmt.Sprintf("Published state: last published %s ago (stale)", db.FormatDuration(int64(view.Age/time.Second)))
		}
		return note + "; agent fields above come from that snapshot, and dispatch refuses jobs until the runner publishes fresh state"
	default:
		return ""
	}
}

// versionReading is one agent-version observation. The three states are
// distinct: known (a version), confirmed absent (the source exists but
// reports no version), and unknown (the source could not be read).
type versionReading struct {
	version string
	absent  bool
	err     error
	// note qualifies the reading: it explains an absence or ages a known
	// version.
	note string
}

func (r versionReading) known() bool { return r.err == nil && !r.absent }

// describe renders the reading for display. Absence and unreadability must
// stay visibly distinct from a version string; a blank would read as a
// match against any other blank.
func (r versionReading) describe() string {
	switch {
	case r.err != nil:
		return "unknown (" + r.err.Error() + ")"
	case r.absent:
		if r.note != "" {
			return "unknown (" + r.note + ")"
		}
		return "unknown"
	case r.note != "":
		return r.version + " (" + r.note + ")"
	default:
		return r.version
	}
}

// runningAgentVersionFromView reads the version the runner last published
// with its state envelope. Staleness qualifies the reading but does not void
// it: the version names the process that published, and the age says how
// much to trust that the process is still alive.
func runningAgentVersionFromView(view *ops.R2StateView, err error) versionReading {
	if err != nil {
		return versionReading{err: err}
	}
	if view.Absent {
		return versionReading{absent: true, note: "no state published"}
	}
	var note string
	if view.Stale {
		note = "state stale"
		if age := view.Age; age > 0 {
			note = fmt.Sprintf("state published %s ago", db.FormatDuration(int64(age/time.Second)))
		}
	}
	if view.State.AgentVersion == "" {
		return versionReading{absent: true, note: joinNote("not reported by the running agent", note)}
	}
	return versionReading{version: view.State.AgentVersion, note: note}
}

// readDeployedAgentVersion reads the version of the binary installed on the
// host. Reading it requires SSH and fails independently of the running
// version; a failure is unknown, never a mismatch.
func readDeployedAgentVersion(host string) versionReading {
	ver, err := agentdeploy.RemoteAgentVersion(host)
	if err != nil {
		return versionReading{err: err}
	}
	if ver == "" {
		return versionReading{absent: true, note: "not installed"}
	}
	return versionReading{version: ver}
}

func joinNote(note, qualifier string) string {
	if qualifier == "" {
		return note
	}
	return note + "; " + qualifier
}

// queueAgentVersionLines renders the agent-version lines for `weft queue
// status`. The running and deployed readings fail independently: either may
// be unknown without failing the other or the command. A known/known
// disagreement is stated in words so no reader has to compare hashes by eye.
func queueAgentVersionLines(host string, running, deployed versionReading) []string {
	lines := []string{fmt.Sprintf("Agent: running %s, deployed %s", running.describe(), deployed.describe())}
	if running.known() && deployed.known() && running.version != deployed.version {
		lines = append(lines, fmt.Sprintf(
			"MISMATCH: the runner is executing agent %s but the deployed binary is %s; 'weft queue update %s' re-execs the runner on the deployed build",
			running.version, deployed.version, host))
	}
	return lines
}

// queueUpdateOutcome is one host's result in a fleet convergence run.
// unreachable is kept distinct from a convergence failure: not having been
// able to look is not the same as having looked and found the host wrong.
type queueUpdateOutcome struct {
	host        string
	err         error
	unreachable bool
}

func runQueueUpdate(cmd *cobra.Command, args []string) error {
	hosts, err := resolveQueueUpdateHosts(cmd, args)
	if err != nil {
		return err
	}
	if len(hosts) == 1 {
		return updateQueueHost(cmd, hosts[0])
	}

	outcomes := make([]queueUpdateOutcome, 0, len(hosts))
	for _, host := range hosts {
		err := updateQueueHost(cmd, host)
		outcomes = append(outcomes, queueUpdateOutcome{
			host:        host,
			err:         err,
			unreachable: err != nil && ssh.IsConnectionError(err.Error()),
		})
	}
	return reportQueueUpdateOutcomes(cmd.OutOrStdout(), outcomes)
}

// resolveQueueUpdateHosts returns the hosts to converge. --all selects every
// inventory host.
func resolveQueueUpdateHosts(cmd *cobra.Command, args []string) ([]string, error) {
	if queueUpdateAll && len(queueUpdateHosts) > 0 {
		return nil, fmt.Errorf("--all and --hosts are mutually exclusive")
	}
	// --host names one host the same way a positional argument does, so a
	// fleet selector must reject it too. Letting it through would converge
	// the fleet while silently ignoring the host the caller named.
	if (queueUpdateAll || len(queueUpdateHosts) > 0) && (len(args) > 0 || queueHost != "") {
		return nil, fmt.Errorf("a host argument or --host cannot be combined with --all or --hosts")
	}
	if len(queueUpdateHosts) > 0 {
		for _, host := range queueUpdateHosts {
			if inventory.FindHost(host) == nil {
				return nil, fmt.Errorf("host %q is not in the local inventory; run 'weft host discover %s' first", host, host)
			}
		}
		return queueUpdateHosts, nil
	}
	if queueUpdateAll {
		specs, err := inventory.LoadHosts()
		if err != nil {
			return nil, fmt.Errorf("load inventory hosts: %w", err)
		}
		var hosts []string
		for _, spec := range specs {
			hosts = append(hosts, spec.Name)
		}
		if len(hosts) == 0 {
			return nil, fmt.Errorf("no inventory hosts are configured; run 'weft host discover <host>' first")
		}
		return hosts, nil
	}
	host, err := resolveQueueHost(args)
	if err != nil {
		return nil, err
	}
	return []string{host}, nil
}

// reportQueueUpdateOutcomes prints the per-host summary and returns an error
// when any host did not converge.
func reportQueueUpdateOutcomes(out io.Writer, outcomes []queueUpdateOutcome) error {
	var failed, unreachable int
	fmt.Fprintln(out, "\nFleet summary:")
	for _, outcome := range outcomes {
		switch {
		case outcome.err == nil:
			fmt.Fprintf(out, "  %-12s converged\n", outcome.host)
		case outcome.unreachable:
			unreachable++
			fmt.Fprintf(out, "  %-12s unreachable (version on this host remains unobserved): %v\n", outcome.host, outcome.err)
		default:
			failed++
			fmt.Fprintf(out, "  %-12s failed: %v\n", outcome.host, outcome.err)
		}
	}
	if failed == 0 && unreachable == 0 {
		return nil
	}
	return fmt.Errorf("%d of %d hosts did not converge (%d failed, %d unreachable)",
		failed+unreachable, len(outcomes), failed, unreachable)
}

func updateQueueHost(cmd *cobra.Command, host string) error {
	spec := inventory.FindHost(host)
	if spec == nil {
		return fmt.Errorf("host %q is not in the local inventory; run 'weft host discover %s' first", host, host)
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	// Step 1: deploy the latest agent binary if the remote version differs.
	progress := func(phase string) {
		fmt.Fprintf(cmd.ErrOrStderr(), "%s: %s\n", host, phase)
	}
	var indeterminate string
	deployed, err := agentdeploy.EnsureAgentUpToDateWithOptions(host, *spec, agentdeploy.EnsureAgentOptions{
		Output:     cmd.ErrOrStderr(),
		OnProgress: progress,
		OnVerified: func(version string) {
			if err := db.RecordHostAgentDeployment(database, host, version, time.Now()); err != nil {
				fmt.Fprintf(cmd.ErrOrStderr(), "warning: failed to cache verified agent: %v\n", err)
			}
		},
		OnIndeterminate: func(localVersion, remoteVersion string) {
			indeterminate = fmt.Sprintf(
				"this weft could only compute the revision identity %s, which cannot judge the deployed source build %s; "+
					"deploy from a checkout where `go list` runs to change the binary",
				localVersion, remoteVersion)
		},
	})
	if err != nil {
		return fmt.Errorf("deploy agent on %s: %w", host, err)
	}
	switch {
	case deployed:
		fmt.Printf("%s: agent binary updated\n", host)
	case indeterminate != "":
		fmt.Printf("%s: agent binary left in place: %s\n", host, indeterminate)
	default:
		fmt.Printf("%s: agent binary already up-to-date\n", host)
	}

	// Step 2: if the queue runner isn't running, start it. Otherwise send a
	// restart op so the running process re-execs into the new binary. The
	// restart op preserves the tmux session and queue state — pending jobs
	// stay queued, current jobs keep running across the syscall.Exec.
	runner := queuerunner.NewRunner(host)
	restartEnv := spec.Benchmark.EnvVars()
	running, err := runner.IsRunning()
	if err != nil {
		return fmt.Errorf("check queue runner on %s: %w", host, err)
	}
	if !running {
		if _, err := ensureQueueRunnerStarted(host); err != nil {
			return fmt.Errorf("start queue runner on %s: %w", host, err)
		}
		fmt.Printf("%s: queue runner started (was not running)\n", host)
		return nil
	}

	if err := runner.SendRestartSignalWithEnv(restartEnv); err != nil {
		return fmt.Errorf("send restart signal to %s: %w", host, err)
	}
	if deployed {
		fmt.Printf("%s: queue runner restart signaled (picked up new binary/config)\n", host)
	} else {
		fmt.Printf("%s: queue runner restart signaled (picked up config)\n", host)
	}
	return nil
}

func runQueueRemove(cmd *cobra.Command, args []string) error {
	// Open database
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	jobIDs, err := ParseJobIDs(args)
	if err != nil {
		return err
	}

	var errors []string
	for _, jobID := range jobIDs {
		// Get job from database
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			errors = append(errors, fmt.Sprintf("job %s: database error: %v", ids.FormatJobID(jobID), err))
			continue
		}
		if job == nil {
			errors = append(errors, fmt.Sprintf("job %s not found", ids.FormatJobID(jobID)))
			continue
		}

		// Check if job is cancellable (queued)
		effectiveStatus := job.EffectiveStatus()
		if effectiveStatus != db.StatusQueued {
			errors = append(errors, fmt.Sprintf("job %s has status '%s', can only cancel queued jobs", ids.FormatJobID(jobID), effectiveStatus))
			continue
		}

		result, err := ops.CancelQueuedJob(database, job, ops.OptionsForMode(ops.TimeoutNormal))
		if err != nil {
			errors = append(errors, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
			continue
		}
		if !job.HasInventoryHost() {
			if job.IsRentalJob() {
				fmt.Printf("Job %s cancelled (was assigned to %s)\n", ids.FormatJobID(jobID), job.TargetDisplay())
			} else {
				fmt.Printf("Job %s cancelled (was awaiting rental instance)\n", ids.FormatJobID(jobID))
			}
			continue
		}
		if result.Deferred {
			fmt.Printf("Job %s marked for removal on next sync\n", ids.FormatJobID(jobID))
		} else {
			fmt.Printf("Job %s removed from queue on %s\n", ids.FormatJobID(jobID), job.TargetDisplay())
		}
	}

	if len(errors) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errors, "; "))
	}
	return nil
}

func runQueueFront(cmd *cobra.Command, args []string) error {
	jobID, err := resolveJobID(args[0])
	if err != nil {
		return fmt.Errorf("invalid job ID: %s", args[0])
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return fmt.Errorf("get job: %w", err)
	}
	if job == nil {
		return fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	effectiveStatus := job.EffectiveStatus()
	if effectiveStatus != db.StatusQueued {
		return fmt.Errorf("job %s has status '%s', can only move queued jobs", ids.FormatJobID(jobID), effectiveStatus)
	}
	if !job.HasInventoryHost() {
		return fmt.Errorf("job %s is not queued on an inventory host", ids.FormatJobID(jobID))
	}

	result, err := ops.RequestQueuePriority(database, job, ops.DefaultOptions())
	if err != nil {
		return err
	}
	if result.Deferred {
		fmt.Printf("Job %s saved locally. %s is offline — it will move to the front automatically when the host is reachable.\n", ids.FormatJobID(jobID), job.TargetDisplay())
		_ = syncHostAfterQueueChange(database, job.Host)
		return nil
	}
	if result.Moved {
		fmt.Printf("Job %s moved to front of queue on %s\n", ids.FormatJobID(jobID), job.TargetDisplay())
	} else {
		fmt.Printf("Job %s is already at the front of queue on %s\n", ids.FormatJobID(jobID), job.TargetDisplay())
	}
	if syncErr := syncHostAfterQueueChange(database, job.Host); syncErr != nil {
		reportQueueChangeSyncFailure(job.Host, syncErr)
	}
	return nil
}

// editSyncSourcesFunc is the edit path's mutable source push, indirected so
// tests can observe whether an edit attempted one.
var editSyncSourcesFunc = srcsync.SyncSourcesToHostForCommands

// jobSourcePin returns the job's immutable source pin, or nil when the job's
// sources are a mutable working copy.
func jobSourcePin(job *db.Job) *db.JobSourcePinMetadata {
	if job == nil || job.Metadata == nil || job.Metadata.Source == nil {
		return nil
	}
	return job.Metadata.Source.Pin
}

// formatSourcePinSuffix renders the pin's manifest hash for user-facing output,
// and nothing at all when the pin records no hash.
func formatSourcePinSuffix(pin *db.JobSourcePinMetadata) string {
	if pin == nil || pin.Hash == "" {
		return ""
	}
	return " (" + pin.Hash + ")"
}

func runEdit(cmd *cobra.Command, args []string) error {
	return runEditWithSpendCeiling(cmd, args, nil)
}

func runEditWithSpendCeiling(cmd *cobra.Command, args []string, spendCeilingCents *int) error {
	if activeEdgeSubmit != nil {
		return submitEdgeJobControls(cmd, args, edge.ControlEdit, ParseJobIDsForJobCommand)
	}
	jobID, err := resolveJobID(args[0])
	if err != nil {
		return fmt.Errorf("invalid job ID: %s", args[0])
	}
	rentalPolicyFlags, err := parseRentalPolicyFlags(
		cmd, editMaxHourlyRate, editMaxSpend, editMaxTime, editGracePeriod, editMinSurvival,
	)
	if err != nil {
		return err
	}
	wallTimeChanged := cmd.Flags().Changed("wall-time")
	wallTimeSeconds := 0
	if wallTimeChanged {
		parsedWallTime, parseErr := parseDurationCap("wall-time", editWallTime, true)
		if parseErr != nil {
			return parseErr
		}
		if parsedWallTime != nil {
			wallTimeSeconds = *parsedWallTime
		}
	}
	if spendCeilingCents != nil {
		ceiling := *spendCeilingCents
		rentalPolicyFlags.maxSpendCents = &ceiling
	}

	statusChanged := cmd.Flags().Changed("status") || editRetry
	dependsChanged := cmd.Flags().Changed("depends-on") || cmd.Flags().Changed("depends-on-any")
	envChanged := cmd.Flags().Changed("env") || editClearEnv
	tagsChanged := cmd.Flags().Changed("tag") || cmd.Flags().Changed("remove-tag") || editClearTags
	gpuClassChanged := cmd.Flags().Changed("gpu-class")
	gpuMemChanged := cmd.Flags().Changed("gpu-mem")
	gpuMemMaxChanged := cmd.Flags().Changed("gpu-mem-max")
	platformChanged := cmd.Flags().Changed("platform")
	if platformChanged {
		editPlatform, err = compat.NormalizePlatform(editPlatform)
		if err != nil {
			return err
		}
	}
	rentalPolicyChanged := rentalPolicyFlagsChanged(cmd)
	providerChanged := cmd.Flags().Changed("provider")
	runpodCloudTypeChanged := cmd.Flags().Changed("runpod-cloud-type")
	inputsChanged := cmd.Flags().Changed("input") || editClearInputs
	needsChanged := cmd.Flags().Changed("needs") || editClearNeeds
	fieldChanged := cmd.Flags().Changed("message") || cmd.Flags().Changed("project") || cmd.Flags().Changed("command") ||
		cmd.Flags().Changed("directory") || envChanged || dependsChanged || queueEditClearDeps || statusChanged || gpuClassChanged || gpuMemChanged || gpuMemMaxChanged || rentalPolicyChanged || wallTimeChanged || providerChanged || runpodCloudTypeChanged || inputsChanged || needsChanged ||
		tagsChanged || platformChanged
	if !fieldChanged {
		return usageErrorf("no changes specified; use metadata, dependency, resource, rental-policy, or status flags")
	}

	if editClearInputs && cmd.Flags().Changed("input") {
		return fmt.Errorf("%w: cannot combine --input and --clear-inputs", errFlagConflict)
	}
	if editClearNeeds && cmd.Flags().Changed("needs") {
		return fmt.Errorf("%w: cannot combine --needs and --clear-needs", errFlagConflict)
	}
	if queueEditClearDeps && dependsChanged {
		return fmt.Errorf("%w: cannot combine --clear-depends with --depends-on flags", errFlagConflict)
	}
	if editClearEnv && cmd.Flags().Changed("env") {
		return fmt.Errorf("%w: cannot combine --env and --clear-env", errFlagConflict)
	}
	if editClearTags && cmd.Flags().Changed("tag") {
		return fmt.Errorf("%w: cannot combine --tag and --clear-tags", errFlagConflict)
	}
	if cmd.Flags().Changed("remove-tag") && cmd.Flags().Changed("tag") {
		return fmt.Errorf("%w: cannot combine --remove-tag and --tag", errFlagConflict)
	}
	if cmd.Flags().Changed("remove-tag") && editClearTags {
		return fmt.Errorf("%w: cannot combine --remove-tag and --clear-tags", errFlagConflict)
	}
	if editRetry && cmd.Flags().Changed("status") {
		return fmt.Errorf("%w: cannot combine --retry with --status", errFlagConflict)
	}
	if gpuClassChanged {
		if err := validateGPUSKUMemory(editGPUClass); err != nil {
			return err
		}
	}
	// Validate status flag if provided (--retry is equivalent to --status=queued)
	if cmd.Flags().Changed("status") {
		if editStatus != db.StatusQueued {
			return fmt.Errorf("only --status=queued is supported")
		}
	}
	if editRetry {
		editStatus = db.StatusQueued
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return fmt.Errorf("get job: %w", err)
	}
	if job == nil {
		return fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	if job.Backend == db.BackendSkyPilot {
		return fmt.Errorf("SkyPilot job %s cannot be edited through Weft; change executor-owned fields in SkyPilot", ids.FormatJobID(jobID))
	}

	// Handle status change (requeue)
	effectiveStatus := job.EffectiveStatus()
	if statusChanged && editStatus == db.StatusQueued {
		if effectiveStatus == db.StatusQueued {
			// Already queued — treat --retry as a no-op for status, but still
			// allow the edit to proceed (e.g. to re-sync sources).
			statusChanged = false
		} else if !requeueableStatuses[effectiveStatus] {
			return fmt.Errorf("cannot change job %s from '%s' to 'queued'; only killed/dead/failed/canceled jobs can be requeued", ids.FormatJobID(jobID), effectiveStatus)
		}
	}

	// Classify tag changes into placement-affecting vs. display-only so that
	// display/user-management tags (e.g. 'processed') can be edited on a running
	// job without disturbing execution.
	placementTagChanges := false
	if tagsChanged {
		switch {
		case editClearTags:
			for _, tag := range job.Tags {
				if db.IsPlacementTag(tag) {
					placementTagChanges = true
					break
				}
			}
		case cmd.Flags().Changed("remove-tag"):
			for _, tag := range editRemoveTags {
				if db.IsPlacementTag(tag) {
					placementTagChanges = true
					break
				}
			}
		default:
			for _, tag := range editTags {
				if db.IsPlacementTag(tag) {
					placementTagChanges = true
					break
				}
			}
		}
	}

	if effectiveStatus != db.StatusQueued && effectiveStatus != db.StatusDraft && !statusChanged {
		// Allow display-only edits on running/starting jobs: tags that do not
		// affect placement (e.g. 'processed') and the description/message.
		nonDisplayFieldChanged := cmd.Flags().Changed("directory") || cmd.Flags().Changed("command") || cmd.Flags().Changed("project") ||
			envChanged || dependsChanged || queueEditClearDeps || gpuClassChanged || gpuMemChanged ||
			rentalPolicyChanged || wallTimeChanged || providerChanged || runpodCloudTypeChanged || inputsChanged || needsChanged || placementTagChanges || platformChanged
		displayOnlyChange := cmd.Flags().Changed("message") || (tagsChanged && !placementTagChanges)
		if statusChanged || nonDisplayFieldChanged || !displayOnlyChange {
			return editNonQueuedJobError(jobID, effectiveStatus)
		}
	}
	editWasDraft := effectiveStatus == db.StatusDraft

	// Editing anything that affects placement can invalidate a cached blocker.
	placementBlockedChanged := statusChanged || placementTagChanges || spendCeilingCents != nil ||
		cmd.Flags().Changed("directory") || cmd.Flags().Changed("command") || cmd.Flags().Changed("project") ||
		envChanged || dependsChanged || queueEditClearDeps || gpuClassChanged || gpuMemChanged ||
		rentalPolicyChanged || providerChanged || runpodCloudTypeChanged || inputsChanged || needsChanged || platformChanged

	var updates []string
	if platformChanged && job.Backend == db.BackendSkyPilot {
		return fmt.Errorf("SkyPilot owns this job's resource selection; --platform edits are not supported")
	}
	if platformChanged && editPlatform != "" && job.IsLaunchJob() && !statusChanged {
		if job.LaunchID == nil {
			return fmt.Errorf("assigned rental platform is unknown")
		}
		instance, err := db.GetLaunch(database, *job.LaunchID)
		if err != nil {
			return fmt.Errorf("read assigned rental platform: %w", err)
		}
		if instance == nil {
			return fmt.Errorf("assigned rental platform is unknown")
		}
		result := placement.EvaluateEligibility(placement.Constraints{Platform: editPlatform}, campaign.TargetSpecFromCloudInstance(*instance))
		if !result.Eligible {
			return fmt.Errorf("assigned rental: %s", strings.Join(result.Messages(), "; "))
		}
	}
	// Validate the prospective requirement before making a retry dispatchable.
	// A stored host pin can differ from the latest attempt's target.
	if platformChanged || (statusChanged && editStatus == db.StatusQueued && job.RequestedPlatform() != "") {
		targetHost := job.Host
		if statusChanged && editStatus == db.StatusQueued {
			targetHost, _, err = resolveRetryTarget(database, job)
			if err != nil {
				return err
			}
		}
		constraints := placement.ConstraintsFromJob(job)
		if platformChanged {
			constraints.Platform = editPlatform
		}
		if err := validatePinnedHostQueueGate(targetHost, constraints); err != nil {
			return err
		}
	}
	if platformChanged {
		if err := updateJobCLIResourceOverrides(database, job, func(overrides *db.CLIResourceOverrides) {
			overrides.Platform = editPlatform
		}); err != nil {
			return fmt.Errorf("update platform: %w", err)
		}
		updates = append(updates, "platform: "+editPlatform)
	}
	if spendCeilingCents != nil {
		if err := updateJobCLIResourceOverrides(database, job, func(overrides *db.CLIResourceOverrides) {
			overrides.MaxSpendCents = cloneIntPtr(spendCeilingCents)
		}); err != nil {
			return fmt.Errorf("update admitted spend ceiling: %w", err)
		}
		if !cmd.Flags().Changed("max-spend") {
			updates = append(updates, fmt.Sprintf("max-spend: $%.2f", float64(*spendCeilingCents)/100))
		}
	}

	// Install the admitted spend ceiling before making a job dispatchable. Other
	// field updates follow the requeue because they require the job to be queued.
	var wasRequeued bool
	var oldStatus string
	previousInputs := append([]string(nil), job.Inputs...)
	if statusChanged && editStatus == db.StatusQueued {
		oldStatus = job.Status
		if cmd.Flags().Changed("directory") {
			job.WorkingDir = editDirectory
		}
		if cmd.Flags().Changed("command") {
			job.Command = editCommand
		}
		retryInputs := previousInputs
		if inputsChanged {
			retryInputs = nil
			if !editClearInputs {
				retryInputs = editInputs
			}
		}
		job.Inputs = retryInputs
		if err := ops.RefreshProjectDerivedMetadata(database, job); err != nil {
			return err
		}
		// Explicit --input edits retain their existing replacement semantics;
		// otherwise use the current project/script-derived inputs.
		if inputsChanged {
			job.Inputs = retryInputs
		}
		sourceRefreshed, err := refreshPinnedRetrySource(job, job.WorkingDir, job.Inputs, job.Command)
		if err != nil {
			return err
		}
		if sourceRefreshed {
			if err := db.SetJobMetadata(database, jobID, job.Metadata); err != nil {
				return fmt.Errorf("store refreshed source closure: %w", err)
			}
		}
		retryHost, retryLaunchID, err := resolveRetryTarget(database, job)
		if err != nil {
			return err
		}
		if err := withRestartTx(database, func(tx *sql.Tx) error {
			if err := db.RequeueFreshAttemptByTargetTx(tx, jobID, retryHost, retryLaunchID); err != nil {
				return err
			}
			return db.SetJobMetadata(tx, jobID, persistentAttemptMetadata(job.Metadata))
		}); err != nil {
			return fmt.Errorf("update status to queued: %w", err)
		}
		// Remove processed tag so the retried job appears in unprocessed listings
		if job.HasTag(db.ProcessedTag) {
			if err := db.RemoveJobTag(database, jobID, db.ProcessedTag); err != nil {
				return fmt.Errorf("remove processed tag: %w", err)
			}
		}
		// Invalidate local log cache so stale logs aren't served
		_ = logcache.Delete(jobID)
		job.Status = db.StatusQueued
		wasRequeued = true
		updates = append(updates, fmt.Sprintf("status: %s → queued", oldStatus))
	}

	if cmd.Flags().Changed("message") {
		if err := db.UpdateJobDescription(database, jobID, editMessage); err != nil {
			return fmt.Errorf("update description: %w", err)
		}
		job.Description = editMessage
		if editMessage == "" {
			updates = append(updates, "description cleared")
		} else {
			updates = append(updates, fmt.Sprintf("description: %s", editMessage))
		}
	}

	if cmd.Flags().Changed("directory") {
		if err := db.UpdateJobWorkingDir(database, jobID, editDirectory); err != nil {
			return fmt.Errorf("update directory: %w", err)
		}
		job.WorkingDir = editDirectory
		updates = append(updates, fmt.Sprintf("directory: %s", editDirectory))
	}

	if cmd.Flags().Changed("command") {
		if err := db.UpdateJobCommand(database, jobID, editCommand); err != nil {
			return fmt.Errorf("update command: %w", err)
		}
		job.Command = editCommand
		updates = append(updates, fmt.Sprintf("command: %s", editCommand))
	}

	if cmd.Flags().Changed("project") || cmd.Flags().Changed("directory") || cmd.Flags().Changed("command") {
		projectName := editProject
		if !cmd.Flags().Changed("project") {
			var err error
			projectName, err = workdir.ResolveProjectName("", job.WorkingDir)
			if err != nil {
				return fmt.Errorf("resolve project: %w", err)
			}
		}
		if err := db.SetJobProject(database, jobID, projectName); err != nil {
			return fmt.Errorf("update project: %w", err)
		}
		job.Project = projectName
		if projectName == "" {
			updates = append(updates, "project cleared")
		} else {
			updates = append(updates, fmt.Sprintf("project: %s", projectName))
		}
	}

	if envChanged {
		var newEnv []string
		if !editClearEnv {
			newEnv = append([]string(nil), editEnvVars...)
		}
		if err := db.SetJobEnvVars(database, jobID, newEnv); err != nil {
			return fmt.Errorf("update env vars: %w", err)
		}
		job.EnvVars = newEnv
		// Update GPU field to match CUDA_VISIBLE_DEVICES in env vars
		gpu := extractGPUFromEnvVars(newEnv)
		if err := db.SetJobGPU(database, jobID, gpu); err != nil {
			return fmt.Errorf("update gpu from env: %w", err)
		}
		job.GPU = gpu
		if gpu != "" {
			if err := db.SetJobGPUClass(database, jobID, ""); err != nil {
				return fmt.Errorf("clear GPU class from env: %w", err)
			}
			job.GPUClass = ""
		}
		if err := setJobCLIGPUOverride(database, job, gpu); err != nil {
			return fmt.Errorf("update GPU override from env: %w", err)
		}
		if len(newEnv) == 0 {
			updates = append(updates, "env vars cleared")
		} else {
			updates = append(updates, fmt.Sprintf("env vars: %s", formatEnvVarsForDisplay(newEnv)))
		}
	}

	if tagsChanged {
		var newTags []string
		switch {
		case editClearTags:
		case cmd.Flags().Changed("remove-tag"):
			remove := make(map[string]struct{}, len(editRemoveTags))
			for _, tag := range editRemoveTags {
				tag = db.CanonicalizeTag(tag)
				if tag == "" {
					return fmt.Errorf("update tags: tag cannot be empty")
				}
				remove[tag] = struct{}{}
			}
			for _, tag := range job.Tags {
				if _, ok := remove[db.CanonicalizeTag(tag)]; !ok {
					newTags = append(newTags, tag)
				}
			}
		default:
			newTags = append([]string(nil), editTags...)
		}
		if err := db.SetJobTags(database, jobID, newTags); err != nil {
			return fmt.Errorf("update tags: %w", err)
		}
		// Re-read to pick up normalized tags (deduped, trimmed, canonicalized)
		updated, err := db.GetJobByID(database, jobID)
		if err != nil {
			return fmt.Errorf("reload tags: %w", err)
		}
		if updated == nil {
			return fmt.Errorf("job %s not found after updating tags", ids.FormatJobID(jobID))
		}
		job.Tags = updated.Tags
		if !editWasDraft && job.HasTagHostConflict() {
			oldHost := job.Host
			if result, err := ops.UnplaceQueuedJob(database, job, ops.DefaultOptions()); err != nil {
				return fmt.Errorf("unplace after tag change: %w", err)
			} else if result.Success {
				updates = append(updates, fmt.Sprintf("unplaced from %s (rental tag)", oldHost))
			}
		}
		if len(job.Tags) == 0 {
			updates = append(updates, "tags cleared")
		} else {
			updates = append(updates, fmt.Sprintf("tags: %s", strings.Join(job.Tags, ", ")))
		}
	}

	if gpuClassChanged {
		if err := db.SetJobGPUClass(database, jobID, editGPUClass); err != nil {
			return fmt.Errorf("update GPU class: %w", err)
		}
		job.GPUClass = editGPUClass
		if err := setJobCLIGPUClassOverride(database, job, editGPUClass); err != nil {
			return fmt.Errorf("update GPU class override: %w", err)
		}
		// Clear GPU device pin when setting a class, so the scheduler picks the best device
		if editGPUClass != "" && !envChanged {
			if err := db.SetJobGPU(database, jobID, ""); err != nil {
				return fmt.Errorf("clear GPU device: %w", err)
			}
			job.GPU = ""
			// Remove CUDA_VISIBLE_DEVICES from env vars since class-based scheduling sets it
			var filteredEnv []string
			for _, e := range job.EnvVars {
				if !strings.HasPrefix(e, "CUDA_VISIBLE_DEVICES=") {
					filteredEnv = append(filteredEnv, e)
				}
			}
			if len(filteredEnv) != len(job.EnvVars) {
				if err := db.SetJobEnvVars(database, jobID, filteredEnv); err != nil {
					return fmt.Errorf("update env vars: %w", err)
				}
				job.EnvVars = filteredEnv
			}
		}
		if editGPUClass == "" {
			updates = append(updates, "GPU class cleared")
		} else {
			updates = append(updates, fmt.Sprintf("GPU class: %s", editGPUClass))
		}
	}
	if gpuMemChanged {
		var gpuMem *int
		if editGPUMem > 0 {
			gpuMem = &editGPUMem
		}
		if err := db.SetJobGPUMemGB(database, jobID, gpuMem); err != nil {
			return fmt.Errorf("update GPU memory: %w", err)
		}
		job.GPUMemGB = gpuMem
		if err := setJobCLIGPUMemOverride(database, job, gpuMem); err != nil {
			return fmt.Errorf("update GPU memory override: %w", err)
		}
		if gpuMem == nil {
			updates = append(updates, "GPU memory cleared")
		} else {
			updates = append(updates, fmt.Sprintf("GPU memory: %d GB", *gpuMem))
		}
	}
	if gpuMemMaxChanged {
		var gpuMemMax *int
		if editGPUMemMax > 0 {
			gpuMemMax = &editGPUMemMax
		}
		if err := db.SetJobGPUMemMaxGB(database, jobID, gpuMemMax); err != nil {
			return fmt.Errorf("update GPU memory ceiling: %w", err)
		}
		job.GPUMemMaxGB = gpuMemMax
		if err := setJobCLIGPUMemMaxOverride(database, job, gpuMemMax); err != nil {
			return fmt.Errorf("update GPU memory ceiling override: %w", err)
		}
		if gpuMemMax == nil {
			updates = append(updates, "GPU memory ceiling cleared")
		} else {
			updates = append(updates, fmt.Sprintf("GPU memory ceiling: %d GB", *gpuMemMax))
		}
	}
	if rentalPolicyChanged {
		if err := updateJobCLIResourceOverrides(database, job, func(overrides *db.CLIResourceOverrides) {
			applyRentalPolicyFlags(cmd, overrides, rentalPolicyFlags)
		}); err != nil {
			return fmt.Errorf("update rental policy: %w", err)
		}
		updates = append(updates, rentalPolicyUpdateMessages(cmd, rentalPolicyFlags)...)
	}
	if wallTimeChanged {
		meta := cloneJobMetadata(job.Metadata)
		if meta == nil {
			meta = &db.JobMetadata{}
		}
		meta.WallTimeSeconds = wallTimeSeconds
		meta = persistentOrNonEmptyJobMetadata(meta)
		if err := db.SetJobMetadata(database, jobID, meta); err != nil {
			return fmt.Errorf("update wall time: %w", err)
		}
		job.Metadata = meta
		if wallTimeSeconds == 0 {
			updates = append(updates, "wall time cleared")
		} else {
			updates = append(updates, fmt.Sprintf("wall time: %s", time.Duration(wallTimeSeconds)*time.Second))
		}
	}
	if providerChanged {
		normalizedProvider, providerErr := normalizeProviderFlag(editProvider)
		if providerErr != nil {
			return fmt.Errorf("--provider: %w", providerErr)
		}
		if normalizedProvider != "" && job.HasInventoryHost() {
			return fmt.Errorf("--provider=%s cannot be set while job is assigned to inventory host %q; unplace the job first", normalizedProvider, job.Host)
		}
		newTags, providerErr := withProviderTag(job.Tags, normalizedProvider)
		if providerErr != nil {
			return fmt.Errorf("--provider: %w", providerErr)
		}
		if err := db.SetJobTags(database, jobID, newTags); err != nil {
			return fmt.Errorf("update provider tag: %w", err)
		}
		job.Tags = newTags
		if normalizedProvider == "" {
			updates = append(updates, "provider: cleared")
		} else {
			updates = append(updates, fmt.Sprintf("provider: %s", normalizedProvider))
		}
	}
	if runpodCloudTypeChanged {
		normalizedCloudType, cloudTypeErr := normalizeRunpodCloudTypeFlag(editRunpodCloudType)
		if cloudTypeErr != nil {
			return fmt.Errorf("--runpod-cloud-type: %w", cloudTypeErr)
		}
		if normalizedCloudType != "" {
			newTags, providerErr := applyRunpodCloudTypeProviderIntent(job.Tags, job.Host, normalizedCloudType)
			if providerErr != nil {
				return providerErr
			}
			if err := db.SetJobTags(database, jobID, newTags); err != nil {
				return fmt.Errorf("update provider tag: %w", err)
			}
			job.Tags = newTags
		}
		if err := setJobCLIRunpodCloudTypeOverride(database, job, normalizedCloudType); err != nil {
			return fmt.Errorf("update RunPod cloud type override: %w", err)
		}
		if normalizedCloudType == "" {
			updates = append(updates, "RunPod cloud type cleared")
		} else {
			updates = append(updates, fmt.Sprintf("RunPod cloud type: %s", normalizedCloudType))
		}
	}

	newInputs := job.Inputs
	if inputsChanged {
		if !editClearInputs {
			newInputs = editInputs
		}
	}

	newNeeds := job.Needs
	if needsChanged {
		if !editClearNeeds {
			newNeeds = editNeeds
		}
	}
	if inputsChanged {
		if needsChanged {
			// Explicit --needs values remain authoritative; add only the staging
			// needs required by the replacement input set.
			newNeeds = appendNamedAssetInputNeeds(newInputs, newNeeds)
		} else {
			newNeeds = reconcileEditedNamedAssetNeeds(previousInputs, newInputs, newNeeds)
		}
	}
	if needsChanged || inputsChanged {
		if err := artifactspec.ValidateNeedsSpecs(newNeeds); err != nil {
			return fmt.Errorf("--needs: %w", err)
		}
	}
	if inputsChanged {
		if err := db.SetJobInputs(database, jobID, newInputs); err != nil {
			return fmt.Errorf("update inputs: %w", err)
		}
		job.Inputs = newInputs
		if len(newInputs) == 0 {
			updates = append(updates, "inputs cleared")
		} else {
			updates = append(updates, fmt.Sprintf("inputs: %s", strings.Join(newInputs, ", ")))
		}
	}
	if needsChanged || inputsChanged {
		if err := db.SetJobNeeds(database, jobID, newNeeds); err != nil {
			return fmt.Errorf("update needs: %w", err)
		}
		job.Needs = newNeeds
		if len(newNeeds) == 0 {
			updates = append(updates, "needs cleared")
		} else {
			updates = append(updates, fmt.Sprintf("needs: %s", strings.Join(newNeeds, ", ")))
		}
	}

	var depSpec string
	var deps []queueDependency
	var cloudAfter []db.JobDependencyRef
	switch {
	case queueEditClearDeps:
		depSpec = ""
	case dependsChanged:
		depValues := queueEditDepends
		if !cmd.Flags().Changed("depends-on") {
			depValues = nil
		}
		anyValues := queueEditDependsAny
		if !cmd.Flags().Changed("depends-on-any") {
			anyValues = nil
		}
		deps, cloudAfter, err = buildQueueEditDependencies(database, job.Host, job.ID, depValues, anyValues)
		if err != nil {
			return err
		}
		depSpec = encodeQueueDependencies(deps)
	default:
		depSpec = job.DepSpec
		deps = decodeQueueDependencies(job.DepSpec)
	}

	if depSpec != job.DepSpec {
		if err := db.SetJobDepSpec(database, jobID, depSpec); err != nil {
			return fmt.Errorf("update job dependencies: %w", err)
		}
		job.DepSpec = depSpec
		if depSpec == "" {
			updates = append(updates, "dependencies cleared")
		} else {
			updates = append(updates, "dependencies: "+formatQueueDependencies(deps))
		}
	}
	if dependsChanged || queueEditClearDeps {
		var meta *db.JobMetadata
		if job.Metadata != nil {
			clone := *job.Metadata
			meta = &clone
		} else {
			meta = &db.JobMetadata{}
		}
		if queueEditClearDeps {
			if meta.Dependencies != nil {
				meta.Dependencies.CloudAfter = nil
			}
		} else {
			if meta.Dependencies == nil {
				meta.Dependencies = &db.JobDependencyMetadata{}
			}
			meta.Dependencies.CloudAfter = append([]db.JobDependencyRef(nil), cloudAfter...)
		}
		if meta.Dependencies != nil && len(meta.Dependencies.CloudAfter) == 0 && len(meta.Dependencies.CloudNeeds) == 0 {
			meta.Dependencies = nil
		}
		meta = persistentOrNonEmptyJobMetadata(meta)
		if err := db.SetJobMetadata(database, jobID, meta); err != nil {
			return fmt.Errorf("update cloud dependency metadata: %w", err)
		}
		job.Metadata = meta
	}

	deferredUpdate := false

	if editWasDraft {
		job.DepSpec = depSpec
	} else if wasRequeued {
		// Reload job to get all fields (including tags, CPU allotment)
		job, err = db.GetJobByID(database, jobID)
		if err != nil {
			return fmt.Errorf("reload job: %w", err)
		}
		if job.IsUnplacedQueued() {
			// No remote queue; scheduler re-places on next sweep.
			fmt.Printf("Job %s re-queued (unplaced — scheduler will re-place on next sweep)\n", ids.FormatJobID(job.ID))
		} else if job.HasInventoryHost() {
			timeout := ops.DefaultOptions().Timeout
			if err := ops.RemoveRemoteCompletionFiles(job.Host, job.ID, timeout); err != nil {
				slog.Warn("failed to remove remote completion files", "component", "edit", "job_id", job.ID, "error", err)
			}
			if err := ops.AppendJobToQueue(database, job, timeout); err != nil {
				fmt.Fprintf(os.Stderr, "Job saved locally. %s is offline — changes will be applied automatically when the host is reachable.\n", job.TargetDisplay())
				deferredUpdate = true
			} else {
				if err := db.ClearPendingAndUpdateStatus(database, job.ID, db.StatusQueued); err != nil {
					slog.Warn("failed to clear pending status", "component", "queue", "job_id", job.ID, "error", err)
				}
				if err := db.SetQueuedAtNow(database, job.ID); err != nil {
					slog.Warn("failed to update queued_at", "component", "queue", "job_id", job.ID, "error", err)
				}
			}
		} else {
			// Rental retries are dispatched through the instance lifecycle, not
			// an inventory-host SSH queue.
			fmt.Printf("Job %s re-queued on %s\n", ids.FormatJobID(job.ID), job.TargetDisplay())
		}
	} else {
		// Job was already queued - update existing entry via sync path
		job.DepSpec = depSpec

		// Re-sync sources so the queued job picks up local changes. A job whose
		// source is recorded as an immutable pin carries its own authoritative
		// manifest: the remote tree is that pinned snapshot, not a mutable
		// working copy, so pushing local bytes at it would put the recorded pin
		// at risk (and for scoped task snapshots the destination is not even
		// writable by the editing user).
		if job.WorkingDir != "" && job.Host != "" {
			if pin := jobSourcePin(job); pin != nil {
				fmt.Printf("Source not re-synced: job %s has a pinned source snapshot%s\n", ids.FormatJobID(job.ID), formatSourcePinSuffix(pin))
			} else {
				localDir := workdir.ResolveLocal(job.WorkingDir)
				remoteDir := workdir.ToTildeRelative(job.WorkingDir)
				if err := editSyncSourcesFunc(job.Host, localDir, remoteDir, job.Inputs, []string{job.Command}); err != nil {
					fmt.Fprintf(os.Stderr, "Warning: source sync failed: %v\n", err)
				}
			}
		}

		// Update the remote queue entry (only if the job is placed on a host)
		if job.Host != "" && job.UsesQueueRunner() {
			result, err := ops.RequestQueueUpdate(database, job, ops.DefaultOptions())
			if err != nil {
				return err
			}
			if result.Deferred {
				fmt.Printf("Job %s saved locally. %s is offline — changes will be applied automatically when the host is reachable.\n", ids.FormatJobID(job.ID), job.TargetDisplay())
				deferredUpdate = true
			}
		}
	}

	// Invalidate cached placement blockers when edits could change the placement
	// decision (e.g. new --needs, different rental policy, or placement tags).
	// Display-only changes like description or the 'processed' tag do not.
	if placementBlockedChanged {
		if err := db.SetJobPlacementBlocked(database, jobID, ""); err != nil {
			return fmt.Errorf("clear cached placement blocker: %w", err)
		}
	}

	if editWasDraft {
		fmt.Printf("Updated draft job %s\n", ids.FormatJobID(jobID))
	} else if deferredUpdate {
		fmt.Printf("Updated job %s locally (will apply to %s when reachable)\n", ids.FormatJobID(jobID), job.TargetDisplay())
	} else if job.IsUnplacedQueued() {
		fmt.Printf("Updated job %s (unplaced — sources will be synced at launch)\n", ids.FormatJobID(jobID))
	} else {
		fmt.Printf("Updated job %s in queue on %s\n", ids.FormatJobID(jobID), job.TargetDisplay())
	}
	for _, update := range updates {
		fmt.Printf("  %s\n", update)
	}
	if len(updates) == 0 && job.Host != "" {
		fmt.Println("  (no metadata fields changed)")
	}
	if !editWasDraft {
		if syncErr := syncHostAfterQueueChange(database, job.Host); syncErr != nil && !deferredUpdate {
			reportQueueChangeSyncFailure(job.Host, syncErr)
		}
	}
	detail := "edit"
	if wasRequeued {
		detail = "edit retry"
	}
	if deferredUpdate {
		detail += " deferred"
	}
	if len(updates) > 0 {
		detail += ": " + strings.Join(updates, "; ")
	}
	oplog.Log(oplog.OpCLICommand, oplog.WithDetail(detail), oplog.WithJobID(jobID))
	if wasRequeued {
		ensureDaemonForWork(os.Stderr)
	}
	return nil
}

func editNonQueuedJobError(jobID int64, status string) error {
	jobRef := ids.FormatJobID(jobID)
	message := fmt.Sprintf("job %s has status '%s'; only display-only fields (description and non-placement tags such as 'processed') can be edited on a running job", jobRef, status)
	if requeueableStatuses[status] {
		message += fmt.Sprintf("\nSolution: use `weft edit %s --retry ...` to requeue and apply edits, or `weft restart %s ...` to retry with overrides.", jobRef, jobRef)
	}
	return &jobStateDecisionError{message: message}
}

type jobStateDecisionError struct {
	message string
}

func (e *jobStateDecisionError) Error() string {
	return e.message
}

func buildQueueEditDependencies(database *sql.DB, host string, targetJobID int64, successVals, anyVals []string) ([]queueDependency, []db.JobDependencyRef, error) {
	var deps []queueDependency
	var cloudAfter []db.JobDependencyRef
	seen := map[int64]bool{}

	add := func(values []string, defaultAllowFailure bool) error {
		for _, raw := range values {
			for _, part := range splitDependencyValues(raw) {
				allowFailure := defaultAllowFailure
				value := part

				if strings.HasSuffix(value, "+") {
					allowFailure = true
					value = strings.TrimSuffix(value, "+")
				} else if idx := strings.Index(value, ":"); idx != -1 {
					mode := strings.ToLower(strings.TrimSpace(value[idx+1:]))
					value = strings.TrimSpace(value[:idx])
					switch mode {
					case "any", "complete", "completion":
						allowFailure = true
					case "success", "":
						allowFailure = false
					default:
						return fmt.Errorf("%w %q in %q", errUnknownDepMode, mode, part)
					}
				}

				if value == "" {
					continue
				}
				depID, err := resolveJobID(value)
				if err != nil {
					return fmt.Errorf("%w: %q", errInvalidDepJobID, part)
				}
				if depID == targetJobID {
					return fmt.Errorf("job %s: %w", ids.FormatJobID(targetJobID), errSelfDependency)
				}
				if seen[depID] {
					continue
				}
				localDep, cloudDep, err := resolveDependencyForTarget(database, depID, host, allowFailure)
				if err != nil {
					return err
				}
				seen[depID] = true
				if localDep != nil {
					deps = append(deps, *localDep)
				}
				if cloudDep != nil {
					cloudAfter = append(cloudAfter, *cloudDep)
				}
			}
		}
		return nil
	}

	if err := add(successVals, false); err != nil {
		return nil, nil, err
	}
	if err := add(anyVals, true); err != nil {
		return nil, nil, err
	}
	return deps, cloudAfter, nil
}

func splitDependencyValues(raw string) []string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil
	}
	parts := strings.Split(raw, ",")
	result := make([]string, 0, len(parts))
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

func formatQueueDependencies(deps []queueDependency) string {
	if len(deps) == 0 {
		return ""
	}
	parts := make([]string, 0, len(deps))
	for _, dep := range deps {
		mode := "success"
		if dep.AllowFailure {
			mode = "completion"
		}
		parts = append(parts, fmt.Sprintf("%s (%s)", ids.FormatJobID(dep.JobID), mode))
	}
	return strings.Join(parts, ", ")
}

func decodeQueueDependencies(spec string) []queueDependency {
	if strings.TrimSpace(spec) == "" {
		return nil
	}
	chunks := strings.Split(spec, ",")
	deps := make([]queueDependency, 0, len(chunks))
	for _, chunk := range chunks {
		chunk = strings.TrimSpace(chunk)
		if chunk == "" {
			continue
		}
		allowFailure := false
		if strings.HasSuffix(chunk, ":any") {
			allowFailure = true
			chunk = strings.TrimSuffix(chunk, ":any")
		}
		id, err := strconv.ParseInt(chunk, 10, 64)
		if err != nil || id <= 0 {
			continue
		}
		deps = append(deps, queueDependency{JobID: id, AllowFailure: allowFailure})
	}
	return deps
}

func addEditFlags(cmd *cobra.Command) {
	cmd.Flags().StringVarP(&editMessage, "message", "m", "", "Set job description")
	cmd.Flags().StringVar(&editProject, "project", "", "Set project name")
	cmd.Flags().StringVarP(&editDirectory, "directory", "C", "", "Set working directory")
	cmd.Flags().StringVar(&editCommand, "command", "", "Set command")
	cmd.Flags().StringSliceVarP(&editEnvVars, "env", "e", nil, "Replace environment variables (VAR=value)")
	cmd.Flags().BoolVar(&editClearEnv, "clear-env", false, "Remove all environment variables")
	cmd.Flags().StringSliceVar(&editTags, "tag", nil, "Replace job tags (repeat or comma-separate values)")
	cmd.Flags().StringSliceVar(&editRemoveTags, "remove-tag", nil, "Remove job tags without replacing other tags")
	cmd.Flags().BoolVar(&editClearTags, "clear-tags", false, "Remove all job tags")
	cmd.Flags().StringSliceVar(&queueEditDepends, "depends-on", nil, "Wait for these job IDs to succeed before running (comma-separated or repeated)")
	cmd.Flags().StringSliceVar(&queueEditDependsAny, "depends-on-any", nil, "Wait for these job IDs to finish (success or failure)")
	cmd.Flags().BoolVar(&queueEditClearDeps, "clear-depends", false, "Remove all dependencies from the job")
	cmd.Flags().StringVar(&editStatus, "status", "", "Change job status (only 'queued' is allowed, from killed/dead/failed/canceled)")
	cmd.Flags().BoolVar(&editRetry, "retry", false, "Requeue the job (shorthand for --status=queued)")
	cmd.Flags().StringVar(&editGPUClass, "gpu-class", "", "GPU class or generation (e.g., a100, ampere, ampere+); '+' means that generation or newer")
	cmd.Flags().StringVar(&editPlatform, "platform", "", "Required workload OS/architecture (empty clears)")
	cmd.Flags().IntVar(&editGPUMem, "gpu-mem", 0, "GPU memory reservation in GB per device (0 clears)")
	cmd.Flags().IntVar(&editGPUMemMax, "gpu-mem-max", 0, "Maximum GPU memory in GB per device (0 clears)")
	cmd.Flags().Float64Var(&editMinSurvival, "min-survival", 0.4, "Minimum Weft learned end-to-end survival probability (0-1; 0 disables; distinct from provider reliability)")
	cmd.Flags().StringVar(&editMaxHourlyRate, "max-hourly-rate", "", "Maximum rental offer rate in USD per hour; 0 clears")
	cmd.Flags().StringVar(&editMaxSpend, "max-spend", "", "Maximum total rental spend in USD; 0 clears")
	cmd.Flags().StringVar(&editMaxTime, "max-time", "", "Maximum rental lifetime; 0 clears")
	cmd.Flags().StringVar(&editWallTime, "wall-time", "", "Maximum job wall-clock time including setup; 0 clears")
	cmd.Flags().StringVar(&editGracePeriod, "grace-period", "", "Keep a failed rental alive for this duration; 0 disables, default clears")
	cmd.Flags().StringVar(&editProvider, "provider", "", "Cloud provider preference for rental placement (vastai or runpod)")
	cmd.Flags().StringVar(&editRunpodCloudType, "runpod-cloud-type", "", "RunPod cloud type for rental placement: community or secure (use default/auto/none/clear to clear)")
	cmd.Flags().StringSliceVar(&editInputs, "input", nil, "Input data asset (e.g., hf:EleutherAI/pythia-160m), can be repeated")
	cmd.Flags().BoolVar(&editClearInputs, "clear-inputs", false, "Remove all input declarations")
	cmd.Flags().StringSliceVar(&editNeeds, "needs", nil, "Producer artifact dependency (e.g., output/foo.pt:1234), can be repeated; replaces existing --needs")
	cmd.Flags().BoolVar(&editClearNeeds, "clear-needs", false, "Remove all --needs declarations")
}
