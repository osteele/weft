package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"slices"
	"strconv"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/estimate"
	"github.com/osteele/weft/internal/explain"
	"github.com/osteele/weft/internal/gpucatalog"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/issuer"
	"github.com/osteele/weft/internal/logging"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/orchestration"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/queueblock"
	"github.com/osteele/weft/internal/queuejob"
	"github.com/osteele/weft/internal/retrypolicy"
	"github.com/osteele/weft/internal/ui/terminal"
	"github.com/osteele/weft/internal/util"
	"github.com/osteele/weft/internal/workdir"
	"github.com/spf13/cobra"
)

var jobCmd = &cobra.Command{
	Use:     "job",
	Aliases: []string{"jobs"},
	Short:   "Manage jobs",
	Long: `Manage jobs including running, monitoring, and controlling them.

All job-related operations are available under this subcommand. Common
operations (run, log, kill) also have top-level shortcuts.

The info subcommand also accepts show as an alias, and restart accepts retry.`,
}

// Job run subcommand - delegates to main run command
var jobRunCmd = &cobra.Command{
	Use:   "run <command>",
	Short: "Start a new job on a remote host",
	Long:  runCmd.Long,
	Args:  usageArgs(cobra.ExactArgs(1)),
	RunE:  runRun,
}

// Job log subcommand - delegates to main log command
var jobLogCmd = &cobra.Command{
	Use:     "log <job-id>...",
	Aliases: []string{"logs"},
	Short:   "View log output from a job",
	Long:    logCmd.Long,
	Args:    validateLogArgs,
	RunE:    runLog,
}

// Job kill subcommand - delegates to main kill command
var jobKillCmd = &cobra.Command{
	Use:   "kill <job-id>...",
	Short: "Kill one or more running jobs",
	Long:  killCmd.Long,
	Args:  usageArgs(cobra.MinimumNArgs(1)),
	RunE:  runKill,
}

// Job status subcommand - delegates to main status command
var jobStatusCmd = &cobra.Command{
	Use:   "status <job-id>...",
	Short: "Check status of one or more jobs",
	Long: `Check the status of one or more jobs by ID.

Shows job metadata including command, host, status, exit code, and timing.
Supports checking multiple jobs at once.

Without --wait, a successful query exits 0 regardless of job state; inspect
--json output to determine that state. With --wait, the command exits 0 only
when every requested job succeeds.

Examples:
  weft job status 42          # Single job
  weft job status 42 43 44    # Multiple jobs
  weft job status 42...44     # Range syntax
  weft job status 42,43,44    # Comma-separated IDs`,
	Args: usageArgs(cobra.MinimumNArgs(1)),
	RunE: runStatus,
}

var jobPriorityClear bool

var jobPriorityCmd = &cobra.Command{
	Use:   "priority <job-id>...",
	Short: "Mark queued jobs as priority",
	Long: `Mark jobs as priority for queue ordering and cloud placement.

Priority jobs are placed before unprioritized jobs. Use --clear to return
jobs to normal priority.`,
	Args: usageArgs(cobra.MinimumNArgs(1)),
	RunE: runJobPriority,
}

// Job describe subcommand
var jobDescribeCmd = &cobra.Command{
	Use:   "describe <job-id>",
	Short: "Set or update job metadata",
	Long:  describeCmd.Long,
	Args:  usageArgs(cobra.ExactArgs(1)),
	RunE:  runDescribe,
}

// Job restart subcommand
var jobRestartCmd = &cobra.Command{
	Use:     "restart [job-id]...",
	Aliases: []string{"retry"},
	Short:   "Restart an unresolved or terminal job",
	Long:    restartCmd.Long,
	Args:    usageArgs(cobra.ArbitraryArgs),
	RunE:    runRestart,
}

// Job list subcommand
var jobListCmd = &cobra.Command{
	Use:   "list [job-id]...",
	Short: "List and search job history",
	Long:  listCmd.Long,
	RunE:  runList,
}

// Job move subcommand
var (
	jobMoveEach    bool
	jobMoveProject string
	jobMoveTo      string
	jobMoveFrom    string
	jobMoveForce   bool
	jobMoveTUI     bool
	jobMovePlain   bool
	jobMoveNoTUI   bool
)

var (
	moveQueuedJobToNewInstance   = orchestration.MoveQueuedJobToNewInstance
	moveQueuedJobsToNewInstances = orchestration.MoveQueuedJobsToNewInstances
	moveNewMaxAttempts           = retrypolicy.MaxAttempts
	moveNewBackoffDelay          = retrypolicy.BackoffDelay
	moveNewWait                  = waitForNewInstanceRetry
)

var jobMoveCmd = &cobra.Command{
	Use:   "move <job-id>... <destination>",
	Short: "Move queued jobs to a host, instance, or new instance(s)",
	Long: `Move one or more queued jobs to a different destination.

The last argument is the destination; all preceding arguments are job IDs.
Job IDs support ranges (123:127), comma lists (123,124), and wj prefix.
Jobs that are not queued are skipped with a warning.

Destinations:
  <hostname>     Move to an on-prem inventory host (e.g., cool100, studio)
  wi<N>          Submit to an existing cloud instance (e.g., wi872)
  auto           Return to the unplaced pool for automatic placement
  new            Launch new instance(s) sized for the jobs (grouped by GPU affinity)
  create         Alias for 'new'
  distinct       Alias for '--each --to new' (separate new instance per job)

Flags:
  --each              With 'new'/'create': launch a separate instance per job
  --to, -t <dest>     Destination (alternative to positional final argument)
  --from, -f <src>    Select queued jobs from source instance, host, or project (e.g., wi872, cool30, myproj)
  --project <name>    Select all eligible queued jobs in the named project
  --force             Allow running/starting/paused jobs to be moved. The move uses TransferClaim:
                      the source attempt is only superseded once the destination commits. If the
                      launch fails (no offer, provider error) before the instance is created,
                      the source is untouched. On success, the source process is killed (SSH for
                      on-prem, R2 cancel marker for cloud). Currently only supported with --to new.

Examples:
  weft job move 42 cool100              # Place job 42 on cool100
  weft job move 43 wi872                # Submit job 43 to instance wi872
  weft job move 43 --to auto            # Return job 43 to automatic placement
  weft job move 44 new                  # Launch one new instance for job 44
  weft job move 44 45 46 new            # Launch instance(s) for jobs 44-46
  weft job move 44 45 --to new          # Destination via --to/-t
  weft job move 44:46 --each new        # Separate new instance per job
  weft job move 44:46 --to distinct     # Alias for --each --to new
  weft job move --from cool30 --to new  # Move queued jobs from host cool30 to new instance(s)
  weft job move --from wi872 --to wi900 # Move queued jobs from wi872 to wi900
  weft job move --from myproj --to new  # Move queued jobs from project myproj to new instance(s)
  weft job move --project myproj new    # All queued myproj jobs → new instance`,
	Args: usageArgs(cobra.ArbitraryArgs),
	RunE: runJobMove,
}

var jobStartCmd = &cobra.Command{
	Use:   "start <job-id>...",
	Short: "Start a queued job immediately",
	Long: `Start a queued job immediately on its host, bypassing queue order.

This removes the job from the remote queue file, updates the database,
and launches the job right away.`,
	Args: usageArgs(cobra.MinimumNArgs(1)),
	RunE: runJobStartNowBare,
}

var jobInfoCmd = &cobra.Command{
	Use:     "info <job-id>...",
	Aliases: []string{"show"},
	Short:   "Show detailed job information",
	Long: `Show full details for a job including command, working directory,
environment variables, and timing information.

info shows recorded metadata; it does not recompute estimates. To recompute the
disk estimate placement would use for one job, run weft job disk-estimate <job-id>.

Examples:
  weft job info 42`,
	Args: usageArgs(cobra.MinimumNArgs(1)),
	RunE: runJobInfo,
}

// Top-level info command (alias for job info)
var infoCmd = &cobra.Command{
	Use:   "info <id>...",
	Short: "Show detailed job or instance information",
	Long: `Show full details for jobs or cloud instances.

Prefix with wj... for jobs or wi... for instances.
Unprefixed IDs inherit type only when mixed with a prefixed ID.

Examples:
  weft info wj42
  weft info wi42
  weft info wj42 43
  weft info wi42 43`,
	Args: usageArgs(cobra.MinimumNArgs(1)),
	RunE: runInfo,
}

// Top-level show command (alias for job info)
var showCmd = &cobra.Command{
	Use:   "show <id>...",
	Short: "Show detailed job or instance information",
	Long: `Alias for "weft info". Supports wj... (job) and wi... (instance) IDs.

Examples:
  weft show wj42
  weft show wi42`,
	Args: usageArgs(cobra.MinimumNArgs(1)),
	RunE: runInfo,
}

// Top-level start command (alias for job start)
var startCmd = &cobra.Command{
	Use:   "start <wj-id>...",
	Short: "Start a queued job immediately",
	Long: `Start a queued job immediately on its host, bypassing queue order.

This removes the job from the remote queue file, updates the database,
and launches the job right away.

This is an alias for 'job start'. The top-level form requires wj-prefixed IDs;
use 'weft job start' to pass bare numeric IDs.

Examples:
  weft start wj42`,
	Args: usageArgs(cobra.MinimumNArgs(1)),
	RunE: runJobStartNowExplicitPrefix,
}

var jobCancelCmd = &cobra.Command{
	Use:     "cancel <job-id>...",
	Aliases: []string{"remove"},
	Short:   cancelCmd.Short,
	Long:    cancelCmd.Long,
	Args:    usageArgs(cobra.MinimumNArgs(1)),
	RunE:    runCancel,
}

var jobPauseCmd = &cobra.Command{
	Use:   "pause <job-id>...",
	Short: pauseCmd.Short,
	Long:  pauseCmd.Long,
	Args:  usageArgs(cobra.MinimumNArgs(1)),
	RunE:  runPause,
}

var jobResumeCmd = &cobra.Command{
	Use:   "resume <job-id>...",
	Short: resumeCmd.Short,
	Long:  resumeCmd.Long,
	Args:  usageArgs(cobra.MinimumNArgs(1)),
	RunE:  runResume,
}

var jobUnpauseCmd = &cobra.Command{
	Use:   "unpause <job-id>...",
	Short: unpauseCmd.Short,
	Long:  unpauseCmd.Long,
	Args:  usageArgs(cobra.MinimumNArgs(1)),
	RunE:  runUnpause,
}

var jobCleanupCmd = &cobra.Command{
	Use:   "cleanup <host>",
	Short: cleanupCmd.Short,
	Long:  cleanupCmd.Long,
	Args:  usageArgs(cobra.ExactArgs(1)),
	RunE:  runCleanup,
}

var jobMarkProcessedCmd = &cobra.Command{
	Use:   "mark-processed <job-id>...",
	Short: markProcessedCmd.Short,
	Long:  markProcessedCmd.Long,
	Args:  usageArgs(cobra.MinimumNArgs(1)),
	RunE:  runMarkProcessed,
}

var jobMarkUnprocessedCmd = &cobra.Command{
	Use:   "mark-unprocessed <job-id>...",
	Short: markUnprocessedCmd.Short,
	Long:  markUnprocessedCmd.Long,
	Args:  usageArgs(cobra.MinimumNArgs(1)),
	RunE:  runMarkUnprocessed,
}

var jobPredictCmd = &cobra.Command{
	Use:   "predict <command>",
	Short: "Predict job duration and resource usage",
	Long:  predictCmd.Long,
	Args:  usageArgs(cobra.ExactArgs(1)),
	RunE:  runPredict,
}

var jobUnplaceCmd = &cobra.Command{
	Use:   "unplace <job-id>...",
	Short: "Move a queued job back to the unplaced pool",
	Long: `Remove the host or instance assignment from a queued job, returning it
to the unplaced pool where it can be re-placed on a different host or instance.

Scheduling tags and resource constraints are preserved.

Works for both on-prem (inventory host) and cloud (rental instance) jobs.
Only queued jobs can be unplaced — running jobs must be killed first.

Examples:
  weft job unplace 42
  weft job unplace 42 43 44
  weft job unplace 42...44`,
	Args: usageArgs(cobra.MinimumNArgs(1)),
	RunE: runJobUnplace,
}

var jobDiagnoseCmd = &cobra.Command{
	Use:   "diagnose <job-id>...",
	Short: "Explain why a job is in its current state",
	Long: `Explain the current state of one or more jobs using queue blockers,
placement reasons, lifecycle events, and failure metadata.`,
	Args: usageArgs(cobra.MinimumNArgs(1)),
	RunE: runJobDiagnose,
}

var jobTagCmd = &cobra.Command{
	Use:   "tag",
	Short: tagCmd.Short,
	Long:  tagCmd.Long,
}

var jobTagAddCmd = &cobra.Command{
	Use:   "add <job-id>... <tag>",
	Short: tagAddCmd.Short,
	Args:  usageArgs(cobra.MinimumNArgs(2)),
	RunE:  runTagAdd,
}

var jobTagRemoveCmd = &cobra.Command{
	Use:     "rm <job-id>... <tag>",
	Aliases: []string{"remove", "delete"},
	Short:   tagRemoveCmd.Short,
	Args:    usageArgs(cobra.MinimumNArgs(2)),
	RunE:    runTagRemove,
}

func init() {
	// Register job command with root
	rootCmd.AddCommand(jobCmd)

	// Register top-level aliases
	rootCmd.AddCommand(infoCmd)
	rootCmd.AddCommand(showCmd)
	rootCmd.AddCommand(startCmd)

	// Register subcommands
	jobCmd.AddCommand(jobRunCmd)
	jobCmd.AddCommand(jobLogCmd)
	addKillFlags(jobKillCmd)
	jobCmd.AddCommand(jobKillCmd)
	addStatusFlags(jobStatusCmd)
	jobCmd.AddCommand(jobStatusCmd)
	jobCmd.AddCommand(jobDescribeCmd)
	addRestartFlags(jobRestartCmd)
	jobCmd.AddCommand(jobRestartCmd)
	jobCmd.AddCommand(jobListCmd)
	jobCmd.AddCommand(jobWatchCmd)
	jobCmd.AddCommand(jobTimeseriesCmd)
	jobTimeseriesCmd.Flags().BoolVar(&jobTimeseriesRaw, "raw", false, "Stream the JSONL file as the agent wrote it")
	jobTimeseriesCmd.Flags().BoolVar(&jobTimeseriesSummary, "summary", false, "Print high-water marks only")
	jobTimeseriesCmd.Flags().Int64Var(&jobTimeseriesRunID, "run", 0, "Specific attempt run ID (default: latest)")
	addJobMoveFlags(jobMoveCmd, &jobMoveEach, &jobMoveProject, &jobMoveTo, &jobMoveFrom)
	jobCmd.AddCommand(jobMoveCmd)
	jobCmd.AddCommand(jobDraftCmd)
	jobCmd.AddCommand(jobStartCmd)
	jobCmd.AddCommand(jobInfoCmd)
	jobCmd.AddCommand(jobLookupCmd)
	jobCmd.AddCommand(jobFenceCmd)
	jobPriorityCmd.Flags().BoolVar(&jobPriorityClear, "clear", false, "Clear priority instead of setting it")
	jobCmd.AddCommand(jobPriorityCmd)
	jobCmd.AddCommand(jobCancelCmd)
	jobCmd.AddCommand(jobPauseCmd)
	jobCmd.AddCommand(jobUnpauseCmd)
	jobCmd.AddCommand(jobResumeCmd)
	jobCmd.AddCommand(jobCleanupCmd)
	jobCmd.AddCommand(jobMarkProcessedCmd)
	jobCmd.AddCommand(jobMarkUnprocessedCmd)
	jobCmd.AddCommand(jobPredictCmd)
	jobCmd.AddCommand(jobUnplaceCmd)
	jobCmd.AddCommand(jobDiagnoseCmd)
	jobCmd.AddCommand(jobTagCmd)
	jobTagCmd.AddCommand(jobTagAddCmd)
	jobTagCmd.AddCommand(jobTagRemoveCmd)

	// Sync flags for job info (shared across jobInfoCmd, infoCmd, showCmd)
	for _, cmd := range []*cobra.Command{jobInfoCmd, infoCmd, showCmd} {
		cmd.Flags().BoolVar(&jobInfoSync, "sync", false, "Perform full sync (30s timeout)")
		cmd.Flags().BoolVar(&jobInfoNoSync, "no-sync", false, "Skip syncing job statuses")
		cmd.Flags().BoolVar(&jobInfoAllAttempts, "all-attempts", false, "List every attempt (default: collapse same-host runs)")
		cmd.Flags().BoolVar(&jobInfoJSON, "json", false, "Print machine-readable JSON")
	}

	// Copy flags from run command to job run
	jobRunCmd.Flags().StringVarP(&runDescription, "message", "m", "", "Job description")
	jobRunCmd.Flags().StringVarP(&runDescription, "description", "d", "", "[deprecated: use -m] Job description")
	jobRunCmd.Flags().MarkHidden("description")
	jobRunCmd.Flags().StringVarP(&runDir, "directory", "C", "", "Working directory on remote host (alias: --dir)")
	jobRunCmd.Flags().StringVar(&runProject, "project", "", "Project name (default: repo root name for the working directory)")
	jobRunCmd.Flags().BoolVarP(&runFollow, "follow", "f", false, "Follow log output after starting")
	jobRunCmd.Flags().StringVar(&runFromRaw, "from", "", "Copy settings from existing job ID before running")
	jobRunCmd.Flags().StringSliceVar(&runTags, "tag", nil, "Tag to attach to the job (can be repeated). Reserved tags: 'exclusive' runs alone; 'benchmark-isolation' waits for system-wide idle; 'rental' skips local placement; 'inventory' blocks rental placement")
	jobRunCmd.Flags().StringVar(&runProvider, "provider", "", "Cloud provider for rental placement (vastai or runpod)")
	jobRunCmd.Flags().IntVar(&runHostMem, "host-mem", 0, "Minimum reported host RAM capacity in GiB (no headroom)")
	addJobAddFlagAliases(jobRunCmd)

	// Copy flags from log command to job log
	addLogFlags(jobLogCmd)

	// Use shared list flags helper (defined in list.go)
	addListFlags(jobListCmd)

	// Watch flags
	addJobWatchFlags(jobWatchCmd)

	// Copy flags from describe command to job describe
	jobDescribeCmd.Flags().StringVarP(&describeMessage, "message", "m", "", "Set job description")
	jobDescribeCmd.Flags().StringVar(&describeProject, "project", "", "Set project name")
	jobDescribeCmd.Flags().StringVarP(&describeDirectory, "directory", "C", "", "Set working directory")
	jobDescribeCmd.Flags().StringVar(&describeCommand, "command", "", "Set command")
	jobDescribeCmd.Flags().StringVar(&describeGPU, "gpu", "", "Set GPU: device index, class, or class>=NGB (e.g., 1, a100, nvidia>=24GB)")
	jobDescribeCmd.Flags().StringVar(&describeGPUs, "gpus", "", "Set GPUs (CUDA_VISIBLE_DEVICES)")
	jobDescribeCmd.Flags().IntVar(&describeGPUMem, "gpu-mem", 0, "Set workload GPU VRAM reservation in GiB per device (independent capacity floor from --gpu >= selector is retained)")
	jobDescribeCmd.Flags().IntVar(&describeGPUMemMax, "gpu-mem-max", 0, "Set maximum GPU memory in GB per device (0 clears)")
	jobDescribeCmd.Flags().StringVar(&describeGPUClass, "gpu-class", "", "GPU class or generation (e.g., a100, ampere, ampere+); '+' means that generation or newer")
	jobDescribeCmd.Flags().IntVar(&describeCPU, "cpu", 0, "Set CPU allotment percent")
	jobDescribeCmd.Flags().IntVar(&describeCPUCores, "cpu-cores", 0, "Set minimum CPU cores/vCPUs for rental placement (0 clears)")
	jobDescribeCmd.Flags().IntVar(&describeCPUMem, "cpu-mem", 0, "Set workload RAM floor in GiB; placement adds 2 GiB headroom unless strict (0 clears)")
	jobDescribeCmd.Flags().IntVar(&describeHostMem, "host-mem", 0, "Set reported host RAM capacity floor in GiB, without headroom (0 clears)")
	jobDescribeCmd.Flags().IntVar(&describeCPUReserve, "cpu-reserve", 0, "Set per-job CPU reservation in cores, normalized on the destination host (0 clears)")
	jobDescribeCmd.Flags().StringVar(&describeProvider, "provider", "", "Cloud provider preference for rental placement (vastai or runpod)")

	// Flags for job cleanup
	jobCleanupCmd.Flags().BoolVar(&cleanupSessions, "sessions", false, "Clean finished sessions only")
	jobCleanupCmd.Flags().BoolVar(&cleanupLogs, "logs", false, "Clean log files only")
	jobCleanupCmd.Flags().IntVar(&cleanupOlderThan, "older-than", 7, "Only clean items older than N days")
	jobCleanupCmd.Flags().BoolVar(&cleanupDryRun, "dry-run", false, "Preview without actually deleting")

	// Flags for job predict
	jobPredictCmd.Flags().StringVar(&predictHost, "host", "", "Target host")
	jobPredictCmd.Flags().StringVar(&predictProject, "project", "", "Project name")
	jobPredictCmd.Flags().StringVar(&predictGPUClass, "gpu-class", "", "GPU class")
}

func runJobMove(cmd *cobra.Command, args []string) error {
	return runJobMoveOrPlace(cmd.Context(), args, jobMoveProject, jobMoveEach, false, jobMoveTo, jobMoveFrom, jobMoveTUI, jobMovePlain || jobMoveNoTUI, jobMoveForce)
}

func runJobPriority(cmd *cobra.Command, args []string) error {
	jobIDs, err := ParseJobIDsForJobCommand(args)
	if err != nil {
		return err
	}
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	level := 1
	if jobPriorityClear {
		level = 0
	}
	for _, jobID := range jobIDs {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)
		}
		if job == nil {
			return fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
		}
		if err := db.SetJobPriority(database, jobID, level); err != nil {
			return fmt.Errorf("set priority for %s: %w", ids.FormatJobID(jobID), err)
		}
		if level > 0 && job.EffectiveStatus() == db.StatusQueued {
			if job.HasInventoryHost() {
				_ = db.SetQueuedAtBefore(database, jobID, job.Host)
				if result, moveErr := ops.RequestQueuePriority(database, job, ops.DefaultOptions()); moveErr == nil && !result.Deferred {
					_ = syncHostAfterQueueChange(database, job.Host)
				}
			} else if job.Host != "" {
				_ = db.SetQueuedAtBefore(database, jobID, job.Host)
			}
		}
		action := "priority"
		if level == 0 {
			action = "normal priority"
		}
		fmt.Printf("Job %s set to %s\n", ids.FormatJobID(jobID), action)
	}
	return nil
}

func addJobMoveFlags(cmd *cobra.Command, each *bool, project *string, destination *string, from *string) {
	cmd.Flags().BoolVar(each, "each", false, "With 'new'/'create'/'distinct': launch a separate instance per job")
	cmd.Flags().StringVar(project, "project", "", "Select all eligible queued jobs in the named project")
	cmd.Flags().BoolVar(&jobMoveForce, "force", false, "Allow running/starting/paused jobs to be moved. Source attempt is superseded atomically inside the launch; the source process is killed on success (in-progress work is lost). Only supported with --to new.")
	cmd.Flags().BoolVar(&jobMoveTUI, "tui", false, "Force launch progress TUI for move-to-new")
	cmd.Flags().BoolVar(&jobMovePlain, "plain", false, "Force plain text output for move-to-new")
	cmd.Flags().BoolVar(&jobMoveNoTUI, "no-tui", false, "Disable launch progress TUI for move-to-new (alias for --plain)")
	_ = cmd.Flags().MarkHidden("no-tui")
	cmd.MarkFlagsMutuallyExclusive("tui", "plain")
	cmd.MarkFlagsMutuallyExclusive("tui", "no-tui")
	if destination != nil {
		cmd.Flags().StringVarP(destination, "to", "t", "", "Destination host, instance (wi<N>), or 'new'/'create'/'distinct'")
	}
	if from != nil {
		cmd.Flags().StringVarP(from, "from", "f", "", "Select queued jobs from source instance, host, or project (e.g., wi<N>, cool30, myproj)")
	}
}

func runJobMoveOrPlace(ctx context.Context, args []string, project string, each bool, unplacedOnly bool, destinationFlag string, from string, forceTUI bool, forcePlain bool, force bool) error {
	dest, jobArgs, err := resolveMoveDestination(args, destinationFlag)
	if err != nil {
		return err
	}
	dest, each = normalizeMoveDestination(dest, each)

	if err := validateMoveSelectors(jobArgs, project, from); err != nil {
		return err
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	eligible, err := resolveEligibleJobs(database, jobArgs, project, from, unplacedOnly, force)
	if err != nil {
		return err
	}

	switch {
	case strings.EqualFold(dest, "auto") || strings.EqualFold(dest, "unplaced"):
		if each {
			return usageErrorf("--each is only valid with 'new', 'create', or 'distinct' destination")
		}
		if force {
			return usageErrorf("--force is not supported with destination 'auto' / 'unplaced'")
		}
		return moveJobsToAuto(database, eligible)
	case strings.EqualFold(dest, "new") || strings.EqualFold(dest, "create"):
		useTUI, err := resolveTUI(forceTUI, forcePlain)
		if err != nil {
			return err
		}
		return moveJobsToNewInstances(ctx, database, eligible, each, useTUI, force)
	default:
		if each {
			return usageErrorf("--each is only valid with 'new', 'create', or 'distinct' destination")
		}
		if force {
			return usageErrorf("--force is currently only supported with --to new")
		}
		if instanceID, parseErr := ids.ParseInstanceID(dest); parseErr == nil {
			return moveJobsToInstance(database, eligible, instanceID)
		}
		return moveJobsToHost(database, eligible, dest)
	}
}

func normalizeMoveDestination(dest string, each bool) (string, bool) {
	if strings.EqualFold(strings.TrimSpace(dest), "distinct") {
		return "new", true
	}
	return dest, each
}

func resolveMoveDestination(args []string, destinationFlag string) (string, []string, error) {
	destinationFlag = strings.TrimSpace(destinationFlag)
	if destinationFlag != "" {
		if len(args) == 0 {
			return destinationFlag, nil, nil
		}
		return destinationFlag, args, nil
	}

	if len(args) == 0 {
		return "", nil, usageErrorf("provide destination as final argument or --to")
	}
	return strings.TrimSpace(args[len(args)-1]), args[:len(args)-1], nil
}

func validateMoveSelectors(jobArgs []string, project string, from string) error {
	selectors := 0
	if len(jobArgs) > 0 {
		selectors++
	}
	if strings.TrimSpace(project) != "" {
		selectors++
	}
	if strings.TrimSpace(from) != "" {
		selectors++
	}
	if selectors == 0 {
		return usageErrorf("provide job IDs, --project, or --from")
	}
	if selectors > 1 {
		return usageErrorf("choose exactly one selector mode: job IDs, --project, or --from")
	}
	return nil
}

// resolveEligibleJobs fetches jobs by ID list and/or --project, filtering to
// queued jobs. When unplacedOnly is true (place command), already-placed jobs
// are also skipped. When force is true, running/starting/paused jobs are also
// admitted; the move pipeline pins the source attempt before target handoff
// and delivers its exact durable queue fence only after destination acceptance.
func resolveEligibleJobs(database *sql.DB, jobArgs []string, project string, from string, unplacedOnly bool, force bool) ([]*db.Job, error) {
	jobIDs, err := ParseJobIDs(jobArgs)
	if err != nil {
		return nil, fmt.Errorf("parse job IDs: %w", err)
	}
	return orchestration.ResolveEligibleJobsWithForce(database, jobIDs, project, from, unplacedOnly, force, orchestration.JobMoveCallbacks{
		OnWarning: func(message string) {
			fmt.Fprintln(os.Stderr, message)
		},
	})
}

func moveJobsToHost(database *sql.DB, jobs []*db.Job, host string) error {
	_, err := orchestration.MoveJobsToHost(database, jobs, host, orchestration.JobMoveCallbacks{
		OnWarning: func(message string) {
			fmt.Fprintln(os.Stderr, message)
		},
		OnMoved: func(jobID int64, _ string) {
			fmt.Printf("Moved job %s → %s\n", ids.FormatJobID(jobID), host)
		},
	})
	if err != nil {
		return err
	}
	if syncErr := syncHostAfterQueueChange(database, host); syncErr != nil {
		reportQueueChangeSyncFailure(host, syncErr)
	}
	return nil
}

func moveJobsToAuto(database *sql.DB, jobs []*db.Job) error {
	opts := ops.DefaultOptions()
	opts.UnplaceReason = "automatic placement requested"
	errorsList := unplaceJobs(database, jobs, opts, true, unplaceJobCallbacks{
		OnAlreadyUnplaced: func(job *db.Job) {
			fmt.Printf("Job %s already auto\n", ids.FormatJobID(job.ID))
		},
		OnUnplaced: func(job *db.Job, _ ops.Result) {
			fmt.Printf("Moved job %s → auto\n", ids.FormatJobID(job.ID))
		},
	})
	if len(errorsList) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errorsList, "; "))
	}
	return nil
}

func moveJobsToInstance(database *sql.DB, jobs []*db.Job, instanceID int64) error {
	_, err := orchestration.MoveJobsToInstance(database, jobs, instanceID, orchestration.JobMoveCallbacks{
		OnWarning: func(message string) {
			fmt.Fprintln(os.Stderr, message)
		},
		OnMoved: func(jobID int64, target string) {
			fmt.Printf("Moved job %s → %s\n", ids.FormatJobID(jobID), target)
		},
	})
	return err
}

func moveJobsToNewInstances(ctx context.Context, database *sql.DB, jobs []*db.Job, separateEach bool, useLaunchTUI bool, force bool) error {
	if !verbose {
		restore := logging.Suppress()
		defer restore()
	}

	maxAttempts := moveNewMaxAttempts()
	if maxAttempts <= 0 {
		maxAttempts = 1
	}
	var err error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		err = moveJobsToNewInstancesOnce(ctx, database, jobs, separateEach, useLaunchTUI, force)
		if err == nil {
			return nil
		}
		if attempt >= maxAttempts-1 || !orchestration.IsRetryableNewInstanceLaunchError(err) {
			break
		}
		delay, ok := moveNewBackoffDelay(attempt)
		if !ok {
			break
		}
		fmt.Fprintf(os.Stderr, "Move-to-new attempt %d/%d failed: %v\n", attempt+1, maxAttempts, err)
		fmt.Fprintf(os.Stderr, "Retrying move-to-new launch in %s (next attempt %d/%d)\n", delay, attempt+2, maxAttempts)
		if waitErr := moveNewWait(context.Background(), delay); waitErr != nil {
			return waitErr
		}
	}
	if err != nil && maxAttempts > 1 && orchestration.IsRetryableNewInstanceLaunchError(err) {
		return fmt.Errorf("move-to-new launch failed after %d attempts: %w", maxAttempts, err)
	}
	return err
}

func moveJobsToNewInstancesOnce(ctx context.Context, database *sql.DB, jobs []*db.Job, separateEach bool, useLaunchTUI bool, force bool) error {
	// Keep single-job move-to-new on the same implementation path as TUI move,
	// so behavior and instrumentation stay consistent across interfaces.
	if len(jobs) == 1 && !separateEach {
		res, err := moveQueuedJobToNewInstance(database, jobs[0].ID, force)
		if err != nil {
			return err
		}
		target := res.TargetDesc
		if strings.TrimSpace(target) == "" && res.InstanceID > 0 {
			target = fmt.Sprintf("instance %s", ids.FormatInstanceID(res.InstanceID))
		}
		if strings.TrimSpace(target) == "" {
			target = "new instance"
		}
		fmt.Printf("Moved job %s → %s\n", ids.FormatJobID(jobs[0].ID), target)
		return nil
	}
	var launchTUI *terminal.LaunchProgressTUI
	result, err := moveQueuedJobsToNewInstances(ctx, database, jobs, separateEach, force, orchestration.BulkCallbacks{
		OnStatus: func(message string) {
			if shouldPrintMoveLaunchStatus(useLaunchTUI, launchTUI != nil) {
				fmt.Println(message)
			}
		},
		OnWarning: func(message string) {
			if launchTUI != nil {
				launchTUI.SendEvent(campaign.LaunchEvent{
					Kind:  campaign.LaunchEventCampaignStatus,
					Phase: message,
				})
				return
			}
			fmt.Fprintln(os.Stderr, message)
		},
		OnEvent: func(event campaign.LaunchEvent) {
			if launchTUI != nil {
				launchTUI.SendEvent(event)
			}
		},
		OnCampaignCreated: func(campaignID int64, expectedWorkers int) {
			if useLaunchTUI && launchTUI == nil {
				launchTUI = terminal.StartLaunchProgressTUI(campaignID, expectedWorkers)
				return
			}
			if launchTUI != nil {
				launchTUI.SetCampaign(campaignID, expectedWorkers)
			}
		},
	})
	usedLaunchTUI := launchTUI != nil
	if launchTUI != nil {
		if err == nil {
			if stopErr := launchTUI.Complete(result.InstanceIDs); stopErr != nil {
				return stopErr
			}
		} else {
			_ = launchTUI.Stop()
		}
	}
	if err == nil && !usedLaunchTUI {
		for _, id := range result.InstanceIDs {
			fmt.Printf("Launched instance %s\n", ids.FormatInstanceID(id))
		}
	}
	if err == nil && usedLaunchTUI {
		fmt.Fprint(os.Stdout, terminal.FormatMoveExitSummary(database, result))
	}
	return err
}

func shouldPrintMoveLaunchStatus(useLaunchTUI bool, launchTUIStarted bool) bool {
	return !useLaunchTUI && !launchTUIStarted
}

func countGroupJobs(groups []campaign.InstanceGroup) int {
	n := 0
	for _, g := range groups {
		n += len(g.Jobs)
	}
	return n
}

func runJobUnplace(cmd *cobra.Command, args []string) error {
	jobIDs, err := ParseJobIDs(args)
	if err != nil {
		return err
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	jobs, errorsList := loadJobsForUnplace(database, jobIDs)
	opts := ops.OptionsForMode(ops.TimeoutNormal)
	opts.UnplaceReason = "manually unplaced"
	errorsList = append(errorsList, unplaceJobs(database, jobs, opts, false, unplaceJobCallbacks{
		OnUnplaced: func(_ *db.Job, result ops.Result) {
			fmt.Println(result.Message)
		},
	})...)
	if len(errorsList) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errorsList, "; "))
	}
	return nil
}

func loadJobsForUnplace(database *sql.DB, jobIDs []int64) ([]*db.Job, []string) {
	jobs := make([]*db.Job, 0, len(jobIDs))
	var errorsList []string
	for _, jobID := range jobIDs {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
			continue
		}
		if job == nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s not found", ids.FormatJobID(jobID)))
			continue
		}
		jobs = append(jobs, job)
	}
	return jobs, errorsList
}

type unplaceJobCallbacks struct {
	OnAlreadyUnplaced func(job *db.Job)
	OnUnplaced        func(job *db.Job, result ops.Result)
}

func unplaceJobs(database *sql.DB, jobs []*db.Job, opts ops.ExecuteOptions, allowAlreadyUnplaced bool, callbacks unplaceJobCallbacks) []string {
	var errorsList []string
	for _, job := range jobs {
		if job == nil {
			errorsList = append(errorsList, "job is nil")
			continue
		}
		if job.TargetKind() == db.JobTargetUnplaced && allowAlreadyUnplaced {
			if callbacks.OnAlreadyUnplaced != nil {
				callbacks.OnAlreadyUnplaced(job)
			}
			continue
		}
		result, err := ops.UnplaceQueuedJob(database, job, opts)
		if err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(job.ID), err))
			continue
		}
		if callbacks.OnUnplaced != nil {
			callbacks.OnUnplaced(job, result)
		}
	}
	return errorsList
}

func runJobDiagnose(cmd *cobra.Command, args []string) error {
	jobIDs, err := ParseJobIDs(args)
	if err != nil {
		return err
	}
	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	jobs, errorsList := loadJobsForUnplace(database, jobIDs)
	hydrateQueueBlockedReasons(cmd.Context(), jobs)
	placementDiagnoser := newLivePlacementDiagnoser(cmd.Context(), database)
	for i, job := range jobs {
		if i > 0 {
			fmt.Println("---")
		}
		x := explain.ForJob(cmd.Context(), database, job, time.Now())
		fmt.Println(explain.DiagnoseText(x))
		if placement := placementDiagnoser.diagnose(job); placement != "" {
			fmt.Println(placement)
		}
		if needs := needsAdmissionDetailLine(cmd.Context(), database, job); needs != "" {
			fmt.Println(needs)
		}
	}
	if len(errorsList) > 0 {
		return fmt.Errorf("%s", strings.Join(errorsList, "; "))
	}
	return nil
}

func runJobStartNowBare(cmd *cobra.Command, args []string) error {
	return runJobStartNowWithParser(cmd, args, ParseJobIDs)
}

func runJobStartNowExplicitPrefix(cmd *cobra.Command, args []string) error {
	return runJobStartNowWithParser(cmd, args, ParseJobIDsForJobCommand)
}

func runJobStartNowWithParser(cmd *cobra.Command, args []string, parser func([]string) ([]int64, error)) error {
	jobIDs, err := parser(args)
	if err != nil {
		return err
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	var errorsList []string
	for _, jobID := range jobIDs {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: get job: %v", ids.FormatJobID(jobID), err))
			continue
		}
		if job == nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s not found", ids.FormatJobID(jobID)))
			continue
		}
		effectiveStatus := job.EffectiveStatus()
		if effectiveStatus != db.StatusQueued {
			errorsList = append(errorsList, fmt.Sprintf("job %s is not queued (status: %s)", ids.FormatJobID(jobID), effectiveStatus))
			continue
		}

		deferred, err := queuejob.StartNow(database, job)
		if err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
			continue
		}

		if deferred {
			fmt.Printf("Job %s saved locally. %s is offline — it will start on the next sync.\n", ids.FormatJobID(jobID), job.Host)
			continue
		}

		fmt.Printf("Job %s started immediately on %s\n", ids.FormatJobID(jobID), job.Host)
	}

	if len(errorsList) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errorsList, "; "))
	}
	return nil
}

var (
	jobInfoSync        bool
	jobInfoNoSync      bool
	jobInfoAllAttempts bool
	jobInfoJSON        bool
)

var quickSyncJobsFunc = targetedSyncJobs
var runJobInfoFromInfoFunc = runJobInfo
var runInstanceStatusFromInfoFunc = runInstanceStatus

func runInfo(cmd *cobra.Command, args []string) error {
	if activeEdgeMirror != nil {
		return runJobInfoEdge(cmd, args, activeEdgeMirror)
	}
	// info/show is a read-only router. Route to instances only when an explicit
	// wi prefix is present; bare numerics (and wj IDs) resolve to jobs, since an
	// instance is always wi-prefixed and a bare number is never an instance.
	sawJob, sawInstance := idPrefixesSeen(args)
	if sawJob && sawInstance {
		return usageErrorf("cannot mix job and instance IDs in one command; use only wj... or only wi...")
	}
	run := runJobInfoFromInfoFunc
	if sawInstance {
		run = runInstanceStatusFromInfoFunc
		previousInstanceJSON := instanceInfoJSON
		instanceInfoJSON = jobInfoJSON
		defer func() { instanceInfoJSON = previousInstanceJSON }()
	}
	if err := run(cmd, args); err != nil {
		return err
	}
	if !jobInfoJSON {
		writeSessionUnprocessedReminderFor(cmd.OutOrStdout())
	}
	return nil
}

func runJobInfo(cmd *cobra.Command, args []string) error {
	if activeEdgeMirror != nil {
		return runJobInfoEdge(cmd, args, activeEdgeMirror)
	}
	db.MarkCLITiming("info_query", "not_reached")
	db.MarkCLITiming("info_render", "not_reached")
	jobIDs, err := ParseJobIDs(args)
	if err != nil {
		return err
	}

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	// Quick sync for non-terminal jobs before display
	if !jobInfoNoSync {
		var jobsToSync []*db.Job
		for _, jobID := range jobIDs {
			job, err := db.GetJobByID(database, jobID)
			if err != nil || job == nil {
				continue
			}
			jobsToSync = append(jobsToSync, job)
		}
		if len(jobsToSync) > 0 && liveSyncNeededForJobs(database, jobsToSync, jobInfoSync, jobInfoNoSync) {
			timeout := FastSyncTimeout
			cloudTimeout := FastCloudSyncTimeout
			if jobInfoSync {
				timeout = NormalSyncTimeout
				cloudTimeout = NormalCloudSyncTimeout
			}
			doneNotice := func() {}
			if targets := remoteLiveTargets(jobsToSync); targets != "" {
				doneNotice = remoteWaitNotice(cmd, "Refreshing live state from %s; use --no-sync for cached DB state.", targets)
			}
			outcome := quickSyncJobsFunc(database, jobsToSync, timeout, FastSyncHostTimeout, cloudTimeout)
			doneNotice()
			if !outcome.completed() {
				if note := buildTargetedStaleDataNote(database, outcome); note != "" {
					fmt.Fprintln(cmd.ErrOrStderr(), note)
				}
			}
		}
	}

	var errorsList []string
	printed := 0
	views := make([]jobPresentationView, 0, len(jobIDs))
	var issuerScope *issuer.Envelope
	if jobInfoJSON {
		issuerScope = observeLedgerIssuer(cmd.Context(), database, "", cmd.ErrOrStderr())
	}
	for _, jobID := range jobIDs {
		queryDone := db.BeginCLITiming("info_query", false)
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			queryDone()
			errorsList = append(errorsList, fmt.Sprintf("job %s: get job: %v", ids.FormatJobID(jobID), err))
			continue
		}
		if job == nil {
			queryDone()
			errorsList = append(errorsList, fmt.Sprintf("job %s not found", ids.FormatJobID(jobID)))
			continue
		}
		view, err := buildJobInfoPresentation(cmd.Context(), database, jobID)
		queryDone()
		if err != nil {
			errorsList = append(errorsList, err.Error())
			continue
		}
		view.Issuer = issuerScope
		views = append(views, view)
		if jobInfoJSON {
			continue
		}
		if printed > 0 {
			fmt.Fprintln(cmd.OutOrStdout(), "---")
		}
		printed++
		renderDone := db.BeginCLITiming("info_render", false)
		err = renderJobPresentation(cmd.OutOrStdout(), cmd.ErrOrStderr(), view)
		renderDone()
		if err != nil {
			return err
		}
	}

	if len(errorsList) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errorsList, "; "))
	}
	if jobInfoJSON {
		renderDone := db.BeginCLITiming("info_render", false)
		err := writeJobPresentationJSON(cmd.OutOrStdout(), views)
		renderDone()
		return err
	}
	if len(views) == 0 {
		db.MarkCLITiming("info_render", "not_executed")
	}
	return nil
}

func printJobPayloads(w io.Writer, database *sql.DB, jobID int64) error {
	if w == nil || database == nil || jobID <= 0 {
		return nil
	}
	payloads, err := db.ListJobPayloads(context.Background(), database, jobID)
	if err != nil {
		return fmt.Errorf("read payloads for job %s: %w", ids.FormatJobID(jobID), err)
	}
	if len(payloads) == 0 {
		return nil
	}
	fmt.Fprintln(w, "Payloads:")
	for _, payload := range payloads {
		fmt.Fprintf(w, "  %s  %d bytes  sha256:%s\n", payload.Name, payload.SizeBytes, payload.SHA256)
		fmt.Fprintf(w, "    retrieve: weft artifact get %s payload:%s\n", ids.FormatJobID(jobID), payload.Name)
	}
	return nil
}

func printJobLifecycleProof(w io.Writer, database *sql.DB, job *db.Job) {
	if job == nil {
		return
	}
	targetKind := string(job.TargetKind())
	attempts, attemptsErr := db.ListAttempts(database, job.ID)
	var selected *db.JobAttempt
	if attemptsErr == nil {
		selected = selectedJobInfoAttempt(attempts)
	}
	if selected != nil {
		targetKind = "unknown"
		if selected.LaunchID != nil && *selected.LaunchID > 0 {
			targetKind = "rental"
		} else if strings.TrimSpace(selected.Host) != "" {
			targetKind = "inventory_host"
		}
	}
	attemptProof := ""
	if selected != nil {
		attemptProof = fmt.Sprintf(" attempt_id=%d attempt_number=%d host=%s", selected.ID, selected.AttemptNumber, lifecycleValue(selected.Host))
	}
	legacyLaunchAssociation := attemptsErr == nil && len(attempts) == 0 && job.LaunchID != nil && *job.LaunchID > 0
	attemptHistoryUnknown := attemptsErr != nil && job.LaunchID != nil && *job.LaunchID > 0
	attemptAttributionUnknown := legacyLaunchAssociation || attemptHistoryUnknown
	attemptReason := ""
	if legacyLaunchAssociation {
		attemptReason = "no attempt record identifies execution"
	} else if attemptHistoryUnknown {
		attemptReason = "attempt history unknown"
	}
	if attemptAttributionUnknown {
		targetKind = "rental"
		attemptProof = " attempt_attribution=unknown"
	}
	var launchID *int64
	if attemptsErr == nil {
		launchID = jobLifecycleLaunchIDFromAttempts(job, attempts)
	} else if attemptHistoryUnknown {
		launchID = job.LaunchID
	}
	if launchID != nil {
		launch, err := db.GetLaunch(database, *launchID)
		if err != nil || launch == nil {
			lifecycle := fmt.Sprintf("Lifecycle:   target_kind=%s%s instance_id=%s", targetKind, attemptProof, ids.FormatInstanceID(*launchID))
			if attemptReason != "" {
				lifecycle += " reason=" + attemptReason
			}
			fmt.Fprintln(w, lifecycle)
			return
		}
		lifecycle := fmt.Sprintf("Lifecycle:   target_kind=%s%s provider=%s instance_id=%s provider_instance_id=%s machine_id=%s teardown_policy=%s teardown_started_at=%s teardown_completed_at=%s",
			lifecycleTargetKind(job, launch), attemptProof,
			lifecycleValue(launch.Provider),
			ids.FormatInstanceID(launch.ID),
			lifecycleValue(launch.EffectiveProviderID()),
			lifecycleMachineID(launch),
			lifecycleTeardownPolicy(launch),
			lifecycleUnixValue(lifecycleTeardownStartedAt(launch)),
			lifecycleUnixValue(lifecycleTeardownCompletedAt(launch)),
		)
		lifecycle += lifecycleTeardownDiagnostics(launch)
		if attemptReason != "" {
			lifecycle += " reason=" + attemptReason
		}
		fmt.Fprintln(w, lifecycle)
		return
	}
	fmt.Fprintf(w, "Lifecycle:   target_kind=%s%s\n", targetKind, attemptProof)
}

// printDeliveredGPU reports the hardware a rental actually provided, and warns
// when it does not satisfy a memory size the requested class appeared to ask
// for. A GPU class carries two independently-binding axes: the variant, which
// filters provider gpu_name values, and memory, which binds only through a
// `>=NGB` predicate. A trailing memory token in the class name binds neither —
// it is stripped before matching — so `--gpu a100-sxm4-80gb` can be served by a
// 40GB card with nothing in the job's own output contradicting the request.
func printDeliveredGPU(w io.Writer, database *sql.DB, job *db.Job) {
	launch := jobLaunch(database, job)
	if launch == nil {
		return
	}
	delivered := launch.DisplayGPUBrief()
	if delivered == "" {
		return
	}
	fmt.Fprintf(w, "Delivered:   %s\n", delivered)
	if warning := gpuMemorySuffixWarning(job.GPUClass, launch.GPUMemGB); warning != "" {
		fmt.Fprint(w, warning)
	}
}

// gpuMemorySuffixWarning returns the warning block for a request whose trailing
// memory token was not satisfied by the delivered hardware, or "" when the
// request carries no such token, the delivered size is unknown, or it is
// satisfied. The remediation names the binding form: variant from the class,
// memory from a `>=NGB` predicate.
func gpuMemorySuffixWarning(requestedClass string, deliveredGB int) string {
	base, requestedGB := gpucatalog.SplitTrailingMemorySuffix(requestedClass)
	if requestedGB == 0 || deliveredGB == 0 {
		return ""
	}
	// Compare SKUs, not raw sizes. Drivers report usable memory, so a
	// correctly-served 40GB A100 reports 39GB and would otherwise warn.
	deliveredSKU := deliveredGB
	if nominal := gpucatalog.NominalHardwareMemoryGB(base, deliveredGB); nominal > 0 {
		deliveredSKU = nominal
	}
	if deliveredSKU >= requestedGB {
		return ""
	}
	return fmt.Sprintf(
		"Warning:     requested %s but got %dGB — a memory suffix in a GPU class is not binding.\n"+
			"             Use --gpu \"%s>=%dGB\" to bind both the variant and the memory.\n",
		requestedClass, deliveredGB, base, requestedGB)
}

// jobLaunch returns the launch that ran (or is running) this job, or nil.
func jobLaunch(database *sql.DB, job *db.Job) *db.Launch {
	launchID := jobLifecycleLaunchID(database, job)
	if launchID == nil {
		return nil
	}
	launch, err := db.GetLaunch(database, *launchID)
	if err != nil {
		return nil
	}
	return launch
}

// lifecycleMachineID names the physical machine recorded for a rental at
// launch, provider-qualified. A launch with none recorded says so rather than
// printing an empty value: some providers expose no machine identity, and an
// older launch may predate recording it.
func lifecycleMachineID(launch *db.Launch) string {
	if launch == nil || strings.TrimSpace(launch.MachineID) == "" {
		return "not_recorded"
	}
	return db.FormatMachineRef(launch.Provider, launch.MachineID)
}

func jobLifecycleLaunchID(database *sql.DB, job *db.Job) *int64 {
	if job == nil {
		return nil
	}
	attempts, err := db.ListAttempts(database, job.ID)
	if err != nil {
		return nil
	}
	return jobLifecycleLaunchIDFromAttempts(job, attempts)
}

func jobLifecycleLaunchIDFromAttempts(job *db.Job, attempts []db.JobAttempt) *int64 {
	if job == nil {
		return nil
	}
	if attempt := selectedJobInfoAttempt(attempts); attempt != nil {
		return attempt.LaunchID
	}
	// Legacy jobs may predate attempt rows. Preserve their job-level launch
	// identity only when there is no attempt evidence to select.
	if job.LaunchID != nil && len(attempts) == 0 {
		return job.LaunchID
	}
	return nil
}

func lifecycleTargetKind(job *db.Job, launch *db.Launch) string {
	if launch != nil {
		return "rental"
	}
	if job == nil {
		return "unknown"
	}
	return string(job.TargetKind())
}

func lifecycleValue(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return "unknown"
	}
	return value
}

func lifecycleTeardownPolicy(launch *db.Launch) string {
	if launch == nil {
		return "unknown"
	}
	if launch.GracePeriodSeconds > 0 {
		return "grace_period:" + db.FormatDuration(int64(launch.GracePeriodSeconds))
	}
	return "destroy_on_terminal"
}

func lifecycleTeardownStartedAt(launch *db.Launch) *int64 {
	if launch == nil {
		return nil
	}
	if launch.TerminationIntent != nil && launch.TerminationIntent.DestroyStartedAtUnix > 0 {
		return &launch.TerminationIntent.DestroyStartedAtUnix
	}
	if launch.TerminationRequestedAt != nil && *launch.TerminationRequestedAt > 0 {
		return launch.TerminationRequestedAt
	}
	return nil
}

func lifecycleTeardownCompletedAt(launch *db.Launch) *int64 {
	if launch == nil {
		return nil
	}
	if launch.TerminationIntent != nil && launch.TerminationIntent.DestroySucceededAtUnix > 0 {
		return &launch.TerminationIntent.DestroySucceededAtUnix
	}
	return nil
}

func lifecycleUnixValue(ts *int64) string {
	if ts == nil || *ts == 0 {
		return "unknown"
	}
	return formatUnixTime(*ts)
}

func formatUnixTime(t int64) string {
	return util.FormatCLITime(time.Unix(t, 0), "2006-01-02 15:04:05")
}

// lifecycleTeardownDiagnostics explains a teardown that started but has not
// succeeded: without it a stalled provider destroy (52 failed attempts on
// wi7795) renders as a bare unknown completion time.
func lifecycleTeardownDiagnostics(launch *db.Launch) string {
	if launch == nil || launch.TerminationIntent == nil {
		return ""
	}
	intent := launch.TerminationIntent
	if intent.DestroyStartedAtUnix == 0 || intent.DestroySucceededAtUnix > 0 {
		return ""
	}
	diagnostics := fmt.Sprintf(" teardown_attempts=%d", intent.DestroyAttempts)
	if intent.LastAttemptAtUnix > 0 {
		diagnostics += fmt.Sprintf(" teardown_last_attempt_at=%s", formatUnixTime(intent.LastAttemptAtUnix))
	}
	if intent.LastError != "" {
		diagnostics += fmt.Sprintf(" teardown_last_error=%q", intent.LastError)
	}
	return diagnostics
}

func formatCLIRFC3339(value string) string {
	if value == "" {
		return "unknown"
	}

	t, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return value
	}
	return util.FormatCLITime(t, "2006-01-02 15:04:05")
}

// printAttemptsSection prints a per-attempt history table for jobs with
// multiple attempts.
func printAttemptsSection(w io.Writer, errW io.Writer, database *sql.DB, job *db.Job) {
	attempts, err := db.ListAttempts(database, job.ID)
	if err != nil {
		fmt.Fprintf(errW, "warning: list attempts: %v\n", err)
		return
	}
	if len(attempts) == 0 {
		return
	}
	now := time.Now().Unix()
	fmt.Fprintln(w)
	fmt.Fprintf(w, "Attempts:    %d\n", len(attempts))
	provenance, provenanceErr := loadAttemptDisplayProvenance(database, job)
	if provenanceErr == nil && provenance.currentUnstarted {
		fmt.Fprintf(w, "Current:     retry queued; no current attempt has started (target: %s)\n", job.TargetDisplay())
		if provenance.latestStarted != nil {
			started := provenance.latestStarted
			fmt.Fprintf(w, "Evidence:    #%d %s on %s (latest started attempt)\n",
				started.AttemptNumber, attemptStatus(*started), attemptTarget(*started))
			printAttemptLogHint(w, job.ID, started)
		}
	}
	if latest := attempts[0]; latest.StartTime != nil {
		fmt.Fprintf(w, "Latest:      #%d started %s on %s\n", latest.AttemptNumber, formatUnixTime(*latest.StartTime), attemptTarget(latest))
	} else if latest := attempts[0]; isAttemptPreflightRejected(latest) {
		fmt.Fprintf(w, "Latest:      #%d preflight-rejected on %s\n", latest.AttemptNumber, attemptTarget(latest))
	}
	if previous := previousInstanceList(attempts); previous != "" {
		fmt.Fprintf(w, "Previous:    %s\n", previous)
	}
	if len(attempts) < 2 {
		return
	}
	tw := tabwriter.NewWriter(w, 0, 2, 2, ' ', 0)
	fmt.Fprintln(tw, "  #\tWhen\tTarget\tStatus\tExit\tDuration\tOutcome")
	if jobInfoAllAttempts {
		for _, a := range attempts {
			fmt.Fprintf(tw, "  %d\t%s\t%s\t%s\t%s\t%s\t%s\n",
				a.AttemptNumber,
				attemptWhen(a),
				attemptTarget(a),
				attemptStatus(a),
				attemptExit(a),
				attemptDuration(a, now),
				attemptOutcome(a),
			)
		}
	} else {
		sessions := groupAttemptsByTarget(attempts)
		folded := 0
		for _, s := range sessions {
			latest := attempts[s.indices[0]]
			fmt.Fprintf(tw, "  %s\t%s\t%s\t%s\t%s\t%s\t%s\n",
				attemptRangeLabel(attempts, s),
				attemptWhen(latest),
				attemptTarget(latest),
				attemptStatus(latest),
				attemptExit(latest),
				attemptDuration(latest, now),
				attemptOutcomeWithFold(attempts, s),
			)
			if len(s.indices) > 1 {
				folded += len(s.indices) - 1
			}
		}
		if folded > 0 {
			fmt.Fprintf(tw, "\n")
			fmt.Fprintf(tw, "  (%d earlier attempts folded; pass --all-attempts to expand)\n", folded)
		}
	}
	tw.Flush()
}

// attemptSession groups consecutive same-target attempts.
type attemptSession struct {
	indices []int
	target  string
}

// groupAttemptsByTarget folds contiguous runs of same-target attempts (as
// returned newest-first by ListAttempts). No-target attempts inherit from
// older neighbors so the (queued, canceled-superseded) intent pair lands
// in the same session.
func groupAttemptsByTarget(attempts []db.JobAttempt) []attemptSession {
	if len(attempts) == 0 {
		return nil
	}
	targets := make([]string, len(attempts))
	for i, a := range attempts {
		t := attemptTarget(a)
		if t == "-" {
			t = ""
		}
		targets[i] = t
	}
	for i := len(targets) - 2; i >= 0; i-- {
		if targets[i] == "" {
			targets[i] = targets[i+1]
		}
	}
	for i := 1; i < len(targets); i++ {
		if targets[i] == "" {
			targets[i] = targets[i-1]
		}
	}
	var sessions []attemptSession
	for i, t := range targets {
		if i == 0 || t != targets[i-1] || t == "" {
			sessions = append(sessions, attemptSession{target: t})
		}
		s := &sessions[len(sessions)-1]
		s.indices = append(s.indices, i)
	}
	return sessions
}

func attemptRangeLabel(attempts []db.JobAttempt, s attemptSession) string {
	if len(s.indices) == 0 {
		return "-"
	}
	if len(s.indices) == 1 {
		return strconv.Itoa(attempts[s.indices[0]].AttemptNumber)
	}
	first := attempts[s.indices[0]].AttemptNumber
	last := attempts[s.indices[len(s.indices)-1]].AttemptNumber
	return fmt.Sprintf("%d-%d", last, first)
}

func attemptOutcomeWithFold(attempts []db.JobAttempt, s attemptSession) string {
	latest := attemptOutcome(attempts[s.indices[0]])
	if len(s.indices) == 1 {
		return latest
	}
	counts := map[string]int{}
	for _, idx := range s.indices[1:] {
		oc := attempts[idx].CloudOutcome
		if oc == "" {
			oc = "queued"
		}
		counts[oc]++
	}
	var parts []string
	for k, n := range counts {
		parts = append(parts, fmt.Sprintf("%dx %s", n, k))
	}
	slices.Sort(parts)
	return latest + " (+" + strings.Join(parts, ", ") + ")"
}

func previousInstanceList(attempts []db.JobAttempt) string {
	var out []string
	seen := map[int64]struct{}{}
	for i, a := range attempts {
		if i == 0 || a.LaunchID == nil {
			continue
		}
		if _, ok := seen[*a.LaunchID]; ok {
			continue
		}
		seen[*a.LaunchID] = struct{}{}
		out = append(out, ids.FormatInstanceID(*a.LaunchID))
	}
	return strings.Join(out, ", ")
}

func attemptWhen(a db.JobAttempt) string {
	switch {
	case a.StartTime != nil:
		return formatUnixTime(*a.StartTime)
	case a.QueuedAt != nil:
		return formatUnixTime(*a.QueuedAt)
	}
	return "-"
}

func attemptTarget(a db.JobAttempt) string {
	if a.LaunchID != nil {
		return ids.FormatInstanceID(*a.LaunchID)
	}
	return dashIfEmpty(a.Host)
}

func attemptExit(a db.JobAttempt) string {
	if a.ExitCode == nil {
		return "-"
	}
	return strconv.Itoa(*a.ExitCode)
}

// attemptDuration returns elapsed wall time. In-flight attempts (started but
// not ended) report time since start so info doesn't show a misleading dash
// for the row that is currently consuming time/cost.
func attemptDuration(a db.JobAttempt, now int64) string {
	if a.StartTime == nil {
		return "-"
	}
	end := now
	if a.EndTime != nil {
		end = *a.EndTime
	}
	d := end - *a.StartTime
	if d < 0 {
		return "-"
	}
	return db.FormatDuration(d)
}

// attemptOutcome surfaces the most informative outcome label, falling back
// from cloud_outcome → failure_reason → error_message when the more
// structured fields are absent (typical for on-prem failed attempts).
func attemptOutcome(a db.JobAttempt) string {
	switch {
	case a.CloudOutcome != "":
		return a.CloudOutcome
	case a.FailureReason != "":
		return a.FailureReason
	case a.ErrorMessage != "":
		return a.ErrorMessage
	}
	return "-"
}

// isAttemptPreflightRejected detects an attempt the runner refused to start
// (e.g. source provenance mismatch). Such attempts have no start_time, no
// exit_code, and a populated failure_reason — distinguishing them from
// genuine exit-1 failures that ran for 0 seconds.
func isAttemptPreflightRejected(a db.JobAttempt) bool {
	return a.Status == db.StatusFailed && a.StartTime == nil && a.ExitCode == nil && a.FailureReason != ""
}

// attemptStatus returns the display label for an attempt's status, mapping
// preflight rejections to a distinct label rather than the underlying
// "failed" stored on the row.
func attemptStatus(a db.JobAttempt) string {
	if isAttemptPreflightRejected(a) {
		return "preflight-rejected"
	}
	return dashIfEmpty(a.Status)
}

func dashIfEmpty(s string) string {
	if s == "" {
		return "-"
	}
	return s
}

func formatMemoryKB(kb int64) string {
	switch {
	case kb >= 1024*1024:
		return fmt.Sprintf("%.1f GB", float64(kb)/(1024*1024))
	case kb >= 1024:
		return fmt.Sprintf("%.1f MB", float64(kb)/1024)
	default:
		return fmt.Sprintf("%d KB", kb)
	}
}

// driverFloorLine renders the job's effective NVIDIA driver/CUDA floor with
// its provenance, e.g. ">=570 (CUDA >=12.8, from torch 2.9.1+cu128 operational floor)".
// Returns "" when no floor applies. This is the constraint that actually
// rejects hosts in placement (the arch cap above rarely does), so weft info
// must show it.
func driverFloorLine(job *db.Job) string {
	rf := cloudRuntimeFloorForJobInfo(job)
	driver, cuda := rf.Req.MinDriverVersion, rf.Req.MinCUDAVersion
	if driver <= 0 && cuda == "" {
		return ""
	}
	// A non-empty CUDA floor always carries its origin (MergeInferred and
	// ApplyExplicit set them together).
	detail := ""
	if cuda != "" {
		detail = fmt.Sprintf("(CUDA >=%s, from %s)", cuda, rf.CUDAOrigin)
	}
	if driver > 0 {
		return strings.TrimSpace(fmt.Sprintf(">=%d %s", driver, detail))
	}
	return detail
}

// driverFloorAlreadySatisfied reports whether the machine a job last ran on
// already met the job's inferred driver floor, and describes that machine.
//
// ok is false whenever weft cannot tell — no launch, no recorded driver, no
// floor to compare, or a machine genuinely below the floor. An unknown driver
// is not evidence either way, and every caller uses this to make a claim, so
// silence is the only safe answer.
func driverFloorAlreadySatisfied(database *sql.DB, job *db.Job) (string, bool) {
	if job == nil || job.LaunchID == nil {
		return "", false
	}
	floor := cloudRuntimeFloorForJobInfo(job)
	if floor.Req.MinDriverVersion <= 0 && floor.Req.MinCUDAVersion == "" {
		return "", false
	}
	launch, err := db.GetLaunch(database, *job.LaunchID)
	if err != nil || launch == nil || launch.DriverVersion == "" {
		return "", false
	}
	observed := placement.DriverMajor(launch.DriverVersion)
	if observed <= 0 || (floor.Req.MinDriverVersion > 0 && observed < floor.Req.MinDriverVersion) {
		return "", false
	}
	machine := fmt.Sprintf("driver %s", launch.DriverVersion)
	if launch.CUDAVersion > 0 {
		machine += fmt.Sprintf(" (CUDA %.1f)", launch.CUDAVersion)
	}
	return machine, true
}

// driverFloorSatisfiedHint explains a driver-too-old failure on a machine that
// met the job's declared floor. `weft info` prints that floor a few lines from
// the failure reason, and the adjacency reads as "the floor you declared was
// violated" — which sends the reader to the declaration instead of to the
// runtime that actually demanded more. The floor is a placement constraint on
// the machine; the failing requirement comes from the CUDA build the
// environment resolved, which the declaration does not bound.
func driverFloorSatisfiedHint(database *sql.DB, job *db.Job) string {
	if job == nil || job.FailureReason != db.FailureReasonCUDADriverTooOld {
		return ""
	}
	machine, ok := driverFloorAlreadySatisfied(database, job)
	if !ok {
		return ""
	}
	return fmt.Sprintf("Hint:        the machine ran %s and met this job's declared floor, so the\n"+
		"             declaration is not the cause. The requirement that failed came from the\n"+
		"             CUDA build the environment resolved; pin an upper bound on torch to keep\n"+
		"             the resolved build within reach of the drivers you rent.\n", machine)
}

func cloudRuntimeFloorForJobInfo(job *db.Job) placement.RuntimeFloor {
	if job == nil {
		return placement.RuntimeFloor{}
	}
	localDir := workdir.ResolveLocal(job.EffectiveWorkingDir())
	_, rf, _ := campaign.ResolveJobImageSettings(localDir, job.EffectiveCommand(), job.SetupPolicy, job.EnvVars)
	if job.CLIResourceOverrides != nil {
		_ = rf.ApplyCLIOverride(job.CLIResourceOverrides.MinCUDAVersion)
	}
	return rf
}

// printInterconnect reports the GPU fabric a rental provided against the one
// the job asked for. Weft cannot observe topology from outside the workload:
// it infers a part class from the provider's GPU naming and reports the
// provider's bandwidth measurement, which confirms NVLink is present but
// cannot distinguish one NVLink domain from several bridged islands. The line
// says which of those it is showing, so a surprising result can be argued
// with afterwards instead of reconstructed by probing from inside the job.
func printInterconnect(w io.Writer, database *sql.DB, job *db.Job) {
	requested := job.RequestedInterconnect()
	launch := jobLaunch(database, job)
	if launch == nil {
		return
	}
	name := strings.TrimSpace(launch.ResolvedGPUName)
	if requested == "" && name == "" {
		return
	}

	parts := []string{}
	if requested != "" {
		parts = append(parts, "requested "+requested)
	}
	if name != "" {
		parts = append(parts, "delivered "+name+" ("+interconnectClassPhrase(name)+")")
	}
	if launch.NVLinkBandwidth != nil {
		if *launch.NVLinkBandwidth > 0 {
			parts = append(parts, fmt.Sprintf("provider reports %.0f GB/s NVLink", *launch.NVLinkBandwidth))
		} else {
			parts = append(parts, "provider reports no NVLink")
		}
	}
	if len(parts) == 0 {
		return
	}
	fmt.Fprintf(w, "Interconnect: %s\n", strings.Join(parts, " · "))

	if warning := interconnectTopologyWarning(requested, name, job.RequestedGPUCount()); warning != "" {
		fmt.Fprint(w, warning)
	}
}

// interconnectClassPhrase describes what a GPU name implies about the fabric
// between cards, in the same terms placement judges it.
func interconnectClassPhrase(name string) string {
	lowered := strings.ToLower(name)
	switch {
	case strings.Contains(lowered, "sxm"), strings.Contains(lowered, "nvswitch"):
		return "NVSwitch class; every pair NVLink"
	case strings.Contains(lowered, "nvl"):
		return "NVLink-bridged pairs"
	default:
		return "no NVLink indicated by naming"
	}
}

// interconnectTopologyWarning flags the case that costs a benchmark its
// comparability: NVLink present, more than a pair of GPUs, and nothing in the
// naming showing the pairs are joined. The job did not fail — it produced
// numbers whose fabric differs from a single-domain host, which is only
// visible if something says so.
func interconnectTopologyWarning(requested, deliveredName string, numGPUs int) string {
	if requested != placement.InterconnectNVLink || numGPUs <= 2 || deliveredName == "" {
		return ""
	}
	lowered := strings.ToLower(deliveredName)
	if strings.Contains(lowered, "sxm") || strings.Contains(lowered, "nvswitch") {
		return ""
	}
	return fmt.Sprintf(""+
		"  ! %d GPUs on a part whose naming shows no NVSwitch: NVLink may be\n"+
		"    present between pairs but not between every pair. Collective\n"+
		"    timings from a bridged host are not comparable with a single-domain\n"+
		"    host. Use --interconnect nvlink-uniform to require every pair.\n", numGPUs)
}

// renderJobInfoFromLedger renders the full `weft info` view from the live
// ledger. ctx is the owning CLI request context: the blocker detail lines
// and the explanation trace resolve producer declarations on the ledger and
// must stop when the request is canceled.
func renderJobInfoFromLedger(ctx context.Context, w, errW io.Writer, database *sql.DB, job *db.Job) error {
	hydrateQueueBlockedReasons(ctx, []*db.Job{job})
	display := queueblock.Display(job, nil)

	// Show full job details
	fmt.Fprintf(w, "Job ID:      %s\n", ids.FormatJobID(job.ID))
	fmt.Fprintf(w, "Host:        %s\n", job.TargetDisplay())
	if job.EdgeSubmitterHost != "" {
		fmt.Fprintf(w, "Submitted from: %s (key %s, deployment %s, nonce %s)\n",
			job.EdgeSubmitterHost, job.EdgeSigningKeyID, job.EdgeDeploymentDigest, job.EdgeSubmissionNonce)
	}
	printJobLifecycleProof(w, database, job)
	// Show status with waiting info. Tombstoned annotation comes
	// inline so the operator notices it before reading further —
	// otherwise a tombstoned job looks identical to an active queued
	// one and the autopilot's "ignored" decision is invisible.
	tombstone := ""
	if job.Tombstoned {
		tombstone = " [tombstoned, ignored by autopilot]"
	}
	if display.Kind != "" {
		fmt.Fprintf(w, "Status:      %s%s\n", display.Status, tombstone)
		// A placement-avenue failure carries a structured launch/reuse
		// breakdown — print every avenue, not just the truncated head of
		// the joined flat string. Single-cause blockers fall through to
		// the merged flat reasons.
		if s := blockreason.ForJob(job); s.IsPlacementFailure() {
			fmt.Fprintf(w, "Reason:      %s\n", s.Summary)
			for _, line := range s.DetailLines() {
				fmt.Fprintf(w, "             %s\n", line)
			}
		} else {
			reasons := blockedReasonDetailLines(ctx, database, job, display.Reason)
			for i, reason := range reasons {
				if i == 0 {
					fmt.Fprintf(w, "Reason:      %s\n", reason)
				} else {
					fmt.Fprintf(w, "             %s\n", reason)
				}
			}
		}
	} else {
		statusText := job.EffectiveStatus()
		if statusText == db.StatusQueued && job.TargetKind() == db.JobTargetUnplaced {
			// Bare "queued" reads as "queued on <last attempt's
			// instance>" when an attempt table follows. Spell out
			// that the job is not placed and is waiting for the
			// autopilot to assign a target.
			statusText = "queued (unplaced — awaiting placement)"
		}
		fmt.Fprintf(w, "Status:      %s%s\n", statusText, tombstone)
	}
	maybeWarnStaleRunning(w, database, job)
	printExternalBindingSummary(w, database, job, "External:    ", "             ")
	printPlacementLines(w, queuedPlacementLines(ctx, database, job), 12)
	if job.Priority > 0 {
		fmt.Fprintf(w, "Priority:    %d\n", job.Priority)
	}
	// If the autopilot has paused this job's scope via the runaway
	// breaker, surface the trip details here. The canned blocked
	// reason ("paused: repeated launch failures without progress")
	// gives no actionable info; the structured trip metrics tell
	// the operator which threshold actually fired.
	if job.EffectiveStatus() == "queued" {
		if info, err := campaign.LookupRunawayBreakerForJob(ctx, database, job); err == nil && info != nil {
			age := time.Since(info.TrippedAt).Truncate(time.Second)
			fmt.Fprintf(w, "Blocked by:  runaway-breaker (%s), tripped %s ago\n", info.ScopeLabel(), age)
			fmt.Fprintf(w, "             %s\n", info.MetricsLine())
			fmt.Fprintf(w, "             reset: weft autopilot blocked --unblock\n")
		}
	}
	x := explain.ForJob(ctx, database, job, time.Now())
	if explanationHasHighConfidenceBlocker(x) {
		fmt.Fprintf(w, "%-12s %s\n", explanationBlockerLabel(x)+":", explanationBlockerSummary(x))
	}
	if x.SuggestedAction != "" && x.SuggestedAction != "none" {
		fmt.Fprintf(w, "Explain:     %s\n", x.SuggestedAction)
	}
	if explanationHasHighConfidenceBlocker(x) {
		printDiagnoseJobHint(w, "Diagnose", 12, job.ID)
	}
	fmt.Fprintf(w, "Description: %s\n", job.Description)
	fmt.Fprintf(w, "Directory:   %s\n", job.DisplayWorkingDir())
	fmt.Fprintf(w, "Command:     %s\n", job.Command)
	printJobRAMRequirements(w, job)
	if r := jobGPURequirementsFor(job); r != nil {
		fmt.Fprintln(w, "GPU requirements:")
		if r.DeclaredCapacityGiB != nil {
			fmt.Fprintf(w, "  Physical per-device capacity floor: %d GiB (not reserved)\n", *r.DeclaredCapacityGiB)
		}
		if r.EffectiveReservationGiB != nil {
			fmt.Fprintf(w, "  Effective per-device VRAM reservation: %d GiB (checked against free memory)\n", *r.EffectiveReservationGiB)
		}
	}
	if err := printJobPayloads(w, database, job.ID); err != nil {
		return err
	}
	if len(job.EnvVars) > 0 {
		fmt.Fprintf(w, "Env Vars:    %s\n", formatEnvVarsForDisplay(job.EnvVars))
	}
	if job.Metadata != nil {
		printDiskPreview(w, job.Metadata.Disk)
		printJobSourceMetadata(w, job.Metadata.Source)
	}
	if tags := job.DisplayTags(); len(tags) > 0 {
		fmt.Fprintf(w, "Tags:        %s\n", strings.Join(tags, ", "))
	}
	now := time.Now()
	liveRentalTiming := job.LaunchID != nil && !db.IsTerminalStatus(job.EffectiveStatus())
	elapsed := estimate.JobElapsedDuration(job, now)
	if elapsed > 0 {
		if liveRentalTiming {
			fmt.Fprintf(w, "Elapsed:     %s (provisional; start time may be reconciled)\n", db.FormatDuration(int64(elapsed.Seconds())))
		} else {
			fmt.Fprintf(w, "Elapsed:     %s\n", db.FormatDuration(int64(elapsed.Seconds())))
		}
	}
	estimateTotal, hasEstimate := estimate.JobTimeEstimate(job, database, now)
	if hasEstimate {
		fmt.Fprintf(w, "Est. Time:   %s\n", estimateTotal.FormatWithBounds())
		if elapsed > 0 {
			eta := estimate.Remaining(estimateTotal, elapsed)
			fmt.Fprintf(w, "ETA:         %s\n", eta.FormatWithBounds())
		}
	}

	// Show effective command/directory if different
	effectiveCmd := job.EffectiveCommand()
	effectiveDir := job.EffectiveWorkingDir()
	if effectiveCmd != job.Command {
		fmt.Fprintf(w, "  (effective: %s)\n", effectiveCmd)
	}
	if effectiveDir != job.WorkingDir {
		fmt.Fprintf(w, "  (effective dir: %s)\n", effectiveDir)
	}

	// Show GPU if present
	if gpuDev := job.GPUDevice(); gpuDev != "" {
		if job.GPUClass != "" {
			fmt.Fprintf(w, "GPU:         %s (class: %s)\n", gpuDev, job.GPUClass)
		} else {
			fmt.Fprintf(w, "GPU:         %s\n", gpuDev)
		}
	} else if job.GPUClass != "" {
		fmt.Fprintf(w, "GPU Class:   %s\n", job.GPUClass)
	}
	printDeliveredGPU(w, database, job)
	printInterconnect(w, database, job)
	if required := job.RequestedPlatform(); required != "" {
		fmt.Fprintf(w, "Platform:    %s (required)\n", required)
	}
	if job.CLIResourceOverrides != nil && len(job.CLIResourceOverrides.MachineAffinity) > 0 {
		fmt.Fprintf(w, "Pinned to:   %s (machine affinity)\n",
			strings.Join(job.CLIResourceOverrides.MachineAffinity, ", "))
		if job.EffectiveStatus() == db.StatusQueued {
			fmt.Fprintf(w, "             a pinned job waits for that machine to reappear; \"queued\" here is expected, not stuck\n")
		}
	}
	if group := job.RequestedDistinctGroup(); group != "" {
		fmt.Fprintf(w, "Distinct group: %s (no two jobs in this group share a provider physical machine)\n", group)
	}
	if policy := formatJobRentalPolicy(job); policy != "" {
		fmt.Fprintf(w, "Rental policy: %s\n", policy)
	}
	if wallTime := job.WallTime(); wallTime > 0 {
		fmt.Fprintf(w, "Wall time:   %s (setup and command; excludes staging)\n", wallTime)
	}
	if line := jobDuplicateRunRiskInfoLine(job); line != "" {
		fmt.Fprintf(w, "Duplicate-run risk: %s\n", line)
	}
	// Torch-derived GPU-runtime constraints apply only to GPU jobs; a
	// CPU-only job must not display an inert "Arch cap" that reads as
	// the placement blocker.
	if job.RequestsGPU() {
		if job.MaxComputeCap != "" && job.MaxComputeCap != placement.MaxComputeCapAny {
			fmt.Fprintf(w, "Arch cap:    sm_%s (excludes GPUs with higher compute capability)\n", job.MaxComputeCap)
		}
		if line := driverFloorLine(job); line != "" {
			fmt.Fprintf(w, "Driver floor: %s\n", line)
		}
	}

	// Show timing info
	// Show created/queued time if different from start time
	if job.CreatedAt > 0 && job.CreatedAt != job.StartTime {
		label := "Created"
		if job.EffectiveStatus() == db.StatusQueued {
			label = "Queued"
		}
		fmt.Fprintf(w, "%-12s %s\n", label+":", formatUnixTime(job.CreatedAt))
	}
	if staged, ok := recordedStagingDuration(job.ID); ok {
		fmt.Fprintf(w, "Staged:      %s\n", db.FormatDuration(int64(staged.Seconds())))
	}
	if job.StartTime > 0 {
		if liveRentalTiming {
			fmt.Fprintf(w, "Started:     %s (provisional; may be reconciled)\n", formatUnixTime(job.StartTime))
		} else {
			fmt.Fprintf(w, "Started:     %s\n", formatUnixTime(job.StartTime))
		}
	}
	if job.EndTime != nil {
		fmt.Fprintf(w, "Ended:       %s\n", formatUnixTime(*job.EndTime))
		if job.StartTime > 0 {
			duration := *job.EndTime - job.StartTime
			fmt.Fprintf(w, "Duration:    %s\n", db.FormatDuration(duration))
		}
	}
	if job.ExitCode != nil {
		fmt.Fprintf(w, "Exit Code:   %d\n", *job.ExitCode)
	}
	if reason := humanizeFailureReason(job.FailureReason); reason != "" {
		fmt.Fprintf(w, "Reason:      %s\n", reason)
		if cause := dispatchFailureCause(database, job); cause != "" {
			fmt.Fprintf(w, "Cause:       %s\n", cause)
		}
	}
	if hint := driverFloorSatisfiedHint(database, job); hint != "" {
		fmt.Fprint(w, hint)
	}
	if job.FailureReason == "killed_stdout_silence" {
		fmt.Fprintf(w, "Hint:        Emit a periodic progress line so the silence watchdog sees output.\n")
		fmt.Fprintf(w, "             Weft parses any of these formats and displays the parsed progress:\n")
		fmt.Fprintf(w, "               Progress: 42%%\n")
		fmt.Fprintf(w, "               Progress: 9/14\n")
		fmt.Fprintf(w, "               Progress: 9 of 14\n")
		fmt.Fprintf(w, "             You can also write checkpoints to the job's output dir so the run can be resumed.\n")
	}
	if job.ErrorMessage != "" {
		fmt.Fprintf(w, "Error:       %s\n", job.ErrorMessage)
	}
	printJobLocalDiagnostics(w, database, job)
	costView, costErr := jobCostForAttempts(database, job, now)
	if costErr != nil {
		fmt.Fprintf(errW, "warning: rental cost: %v\n", costErr)
	} else {
		if len(costView.Attempts) > 0 {
			fmt.Fprintln(w, "Attempt costs:")
		}
		for _, attemptCost := range costView.Attempts {
			if attemptCost.Cost == nil {
				fmt.Fprintf(w, "  #%d (attempt_id=%d): unknown (%s)\n", attemptCost.AttemptNumber, attemptCost.AttemptID, attemptCost.Reason)
			} else {
				fmt.Fprintf(w, "  #%d (attempt_id=%d): $%.2f (%s)\n", attemptCost.AttemptNumber, attemptCost.AttemptID, attemptCost.Cost.USD, attemptCost.Cost.Basis)
			}
		}
		label := "Cost:"
		if len(costView.Attempts) > 1 {
			label = "Latest cost:"
		}
		if costView.Latest != nil {
			attemptLabel := ""
			if costView.LatestAttemptID > 0 {
				attemptLabel = fmt.Sprintf("; attempt #%d (attempt_id=%d)", costView.LatestAttemptNumber, costView.LatestAttemptID)
			}
			if costView.Latest.Provisional {
				fmt.Fprintf(w, "%-12s $%.2f (provisional; %s to date, finalized after teardown%s)\n", label, costView.Latest.USD, costView.Latest.Basis, attemptLabel)
			} else {
				fmt.Fprintf(w, "%-12s $%.2f (%s%s)\n", label, costView.Latest.USD, costView.Latest.Basis, attemptLabel)
			}
		} else if costView.LatestReason != "" {
			fmt.Fprintf(w, "%-12s unknown (%s)\n", label, costView.LatestReason)
		}
		if costView.Total != nil {
			if costView.Total.Provisional {
				fmt.Fprintf(w, "Total cost:  $%.2f (provisional; %d rental instances to date)\n", costView.Total.USD, costView.RentalInstanceCount)
			} else {
				fmt.Fprintf(w, "Total cost:  $%.2f (%d rental instances)\n", costView.Total.USD, costView.RentalInstanceCount)
			}
		} else if costView.TotalReason != "" && costView.RentalInstanceCount > 0 {
			fmt.Fprintf(w, "Total cost:  unknown (%s)\n", costView.TotalReason)
		}
	}
	if progress := jobProgressSummary(database, job); progress != "" {
		fmt.Fprintf(w, "Progress:    %s\n", progress)
	}

	printAttemptsSection(w, errW, database, job)

	// Resource usage
	if job.Metadata != nil && job.Metadata.Resource != nil {
		r := job.Metadata.Resource
		if r.UserCPUSecs != nil || r.SysCPUSecs != nil {
			userStr := "0s"
			sysStr := "0s"
			if r.UserCPUSecs != nil {
				userStr = db.FormatDuration(int64(*r.UserCPUSecs))
			}
			if r.SysCPUSecs != nil {
				sysStr = db.FormatDuration(int64(*r.SysCPUSecs))
			}
			fmt.Fprintf(w, "CPU Time:    %s user, %s sys\n", userStr, sysStr)
		}
		if r.PeakRSSKB != nil {
			fmt.Fprintf(w, "Peak Memory: %s\n", formatMemoryKB(*r.PeakRSSKB))
		}
		if r.MaxGPUMemMiB != nil {
			fmt.Fprintf(w, "GPU Memory:  %d MiB (peak)\n", *r.MaxGPUMemMiB)
		}
	}

	// Telemetry summary for benchmark jobs
	if job.HasTag(db.TagBenchmark) {
		var stats *db.GPUTelemetryStats
		if job.LatestRunID != nil {
			sources, telErr := loadRunTelemetry(database, *job.LatestRunID)
			if telErr != nil {
				fmt.Fprintf(errW, "warning: telemetry: %v\n", telErr)
			} else {
				stats = sources.gpuStats()
			}
		}
		if stats == nil {
			// Jobs recorded before attempts were tracked have timeseries
			// rows scoped to the job rather than to a run.
			samples, telErr := db.GetTimeseries(database, job.ID)
			if telErr != nil {
				fmt.Fprintf(errW, "warning: telemetry: %v\n", telErr)
			} else if len(samples) > 0 {
				stats = db.ComputeGPUTelemetryStats(samples)
			}
		}
		if stats != nil {
			fmt.Fprintln(w)
			fmt.Fprintln(w, "Telemetry:")
			if stats.TempMax != nil && stats.TempMean != nil {
				fmt.Fprintf(w, "  GPU Temp:  %d°C peak, %.0f°C mean\n", *stats.TempMax, *stats.TempMean)
			}
			if stats.UtilMean != nil {
				fmt.Fprintf(w, "  GPU Util:  %.0f%% mean\n", *stats.UtilMean)
			}
			if stats.ClockMean != nil {
				fmt.Fprintf(w, "  GPU Clock: %.0f MHz mean\n", *stats.ClockMean)
			}
			if stats.Throttled != nil && *stats.Throttled {
				fmt.Fprintf(w, "  ⚠ Thermal throttling likely (temp > %d°C)\n", db.ThermalThrottleThresholdC)
			}
		}
	}
	return nil
}

func recordedStagingDuration(jobID int64) (time.Duration, bool) {
	entries, err := readOpsEntries()
	if err != nil {
		return 0, false
	}
	for i := len(entries) - 1; i >= 0; i-- {
		entry := entries[i]
		if entry.JobID != jobID || entry.Operation != "job.inputs_staged" {
			continue
		}
		if entry.Duration > 0 {
			return time.Duration(entry.Duration) * time.Millisecond, true
		}
		for _, field := range strings.Fields(entry.Detail) {
			if value, ok := strings.CutPrefix(field, "staged_for="); ok {
				duration, parseErr := time.ParseDuration(value)
				if parseErr == nil {
					return duration, true
				}
			}
		}
	}
	return 0, false
}

func printJobRAMRequirements(w io.Writer, job *db.Job) {
	requirements := jobRAMRequirementsFor(job)
	if requirements == nil {
		return
	}
	fmt.Fprintln(w, "RAM requirements:")
	if requirements.DeclaredCPUWorkloadGiB != nil {
		reason := "2 GiB default headroom"
		if requirements.CPUWorkloadAdjustment == "strict_no_headroom" {
			reason = "strict; no headroom"
		}
		fmt.Fprintf(w, "  CPU workload: declared %d GiB, effective %d GiB (%s)\n",
			*requirements.DeclaredCPUWorkloadGiB,
			*requirements.EffectiveCPUWorkloadGiB,
			reason)
	}
	if requirements.DeclaredHostCapacityGiB != nil {
		if requirements.DeclaredCPUWorkloadGiB == nil {
			fmt.Fprintf(w, "  Host capacity floor (placement only): %d GiB (no headroom)\n", *requirements.DeclaredHostCapacityGiB)
		} else {
			fmt.Fprintf(w, "  Host capacity floor: %d GiB (no headroom)\n", *requirements.DeclaredHostCapacityGiB)
		}
	}
	fmt.Fprintf(w, "  Combined placement floor: %d GiB\n", *requirements.EffectivePlacementFloorGiB)
}
