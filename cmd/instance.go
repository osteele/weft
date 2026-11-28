package cmd

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	xterm "github.com/charmbracelet/x/term"
	"github.com/osteele/weft/internal/bidding"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/orchestration"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/retrypolicy"
	"github.com/osteele/weft/internal/sshaudit"
	jobstatus "github.com/osteele/weft/internal/status"
	"github.com/osteele/weft/internal/ui/terminal"
	"github.com/osteele/weft/internal/util"
	"github.com/spf13/cobra"
)

var instanceCmd = &cobra.Command{
	Use:     "instance",
	Aliases: []string{"instances"},
	Short:   "Manage execution targets and cloud GPU instances",
}

var instanceListCmd = &cobra.Command{
	Use:   "list",
	Short: "List execution targets",
	RunE:  runInstanceList,
}

var instanceStatusCmd = &cobra.Command{
	Use:   "status <id> [id...]",
	Short: "Show execution target or cloud instance status",
	Args:  cobra.MinimumNArgs(1),
	RunE:  runInstanceStatus,
}

var instanceInfoCmd = &cobra.Command{
	Use:   "info <id> [id...]",
	Short: "Show execution target or cloud instance status",
	Args:  cobra.MinimumNArgs(1),
	RunE:  runInstanceStatus,
}

var instanceAuditCmd = &cobra.Command{
	Use:   "audit <job-id>",
	Short: "Audit rental cleanup state for a job",
	Long: `Audit the rental instances associated with a job and report whether
provider resources still appear to exist. This is read-only and never deletes
instances; use 'weft cleanup --provider ... --force' for cleanup.`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runInstanceAudit,
}

var instanceTerminateCmd = &cobra.Command{
	Use:     "terminate <id> [id...]",
	Aliases: []string{"cancel"},
	Short:   "Terminate cloud instances and destroy their cloud instances",
	Args:    cobra.MinimumNArgs(1),
	RunE:    runInstanceTerminate,
}

var instanceSSHCmd = &cobra.Command{
	Use:   "ssh <id>",
	Short: "SSH into a cloud instance",
	Long: `Waits for the cloud instance to be ready, then connects
via SSH. Use --print to print the SSH command instead of connecting.`,
	Args: cobra.ExactArgs(1),
	RunE: runInstanceSSH,
}

var instanceSSHPrint bool
var instanceSubmitCommand string
var instanceStatusSync bool
var instanceStatusNoSync bool
var instanceInfoJSON bool
var instanceAuditJSON bool

var instanceSubmitCmd = &cobra.Command{
	Use:   "submit <instance-id> <job-id>",
	Short: "Resubmit a job to a cloud instance in grace period",
	Long: `Re-syncs sources and resubmits a job to a cloud instance that is in
grace period (waiting after job failure). Use --command to override the job command.`,
	Args: cobra.ExactArgs(2),
	RunE: runInstanceSubmit,
}

var instanceExtendCmd = &cobra.Command{
	Use:   "extend <instance-id> [duration]",
	Short: "Extend the grace period of a cloud instance",
	Long:  `Extends the grace period deadline. Default extension is 15m.`,
	Args:  cobra.RangeArgs(1, 2),
	RunE:  runInstanceExtend,
}

var instanceReleaseCmd = &cobra.Command{
	Use:   "release <instance-id>",
	Short: "Release a cloud instance from grace period (clean self-destruct)",
	Long: `Signals the instance to write completion markers and self-destruct.
Unlike terminate, this does a clean shutdown with proper completion markers.`,
	Args: cobra.ExactArgs(1),
	RunE: runInstanceRelease,
}

var instanceCordonReason string

var instanceCordonCmd = &cobra.Command{
	Use:   "cordon <instance-id|host> [id|host...]",
	Short: "Mark an execution target so autopilot stops routing new jobs to it",
	Long: `Cordon flags an execution target as ineligible for new placements. The
target keeps running and any active job continues to completion, but autopilot
and explicit reuse paths will skip it when placing new jobs. Use 'uncordon' to
clear the flag.

For an inventory host the cordon (or uncordon) is committed first and then sent
once to the host's queue runner over its configured transport. The command
reports the runner enforcement state: acknowledged (the runner's fresh state
shows exactly this cordon), published (sent, not yet acknowledged), unknown
(the runner could not be reached or its state was stale or malformed; host sync
retries), or not enforced (the runner predates queue protocol 7). A failed send
never undoes the cordon.`,
	Args: cobra.MinimumNArgs(1),
	RunE: runInstanceCordon,
}

var instanceUncordonCmd = &cobra.Command{
	Use:   "uncordon <instance-id|host> [id|host...]",
	Short: "Clear the cordon flag on an execution target",
	Args:  cobra.MinimumNArgs(1),
	RunE:  runInstanceUncordon,
}

var instanceWatchCmd = &cobra.Command{
	Use:   "watch [instance-id...]",
	Short: "Watch cloud instances, on-prem jobs, and unplaced jobs",
	Long: `Watch the full active system state, or a specific cloud instance.

In an interactive terminal this launches an instance-centric TUI. In plain mode
it prints periodic summaries of cloud instances, on-prem active jobs, and
unplaced jobs. Pass one or more instance IDs to scope the watch to those
instances.`,
	Args: usageArgs(cobra.ArbitraryArgs),
	RunE: runInstanceWatch,
}

var instanceLaunchCmd = &cobra.Command{
	Use:     "launch",
	Aliases: []string{"run", "start"},
	Short:   "Interactively select and launch cloud instances for unplaceable jobs",
	Long:    instanceLaunchLong,
	RunE:    runInstanceLaunchWithManualLease,
}

var (
	instanceNewJobs        string
	instanceNewProject     string
	instanceNewStrategy    string
	instanceNewMinSurvival float64
	instanceNewDryRun      bool
	instanceNewYes         bool
	instanceNewWait        bool
	instanceNewTimeout     time.Duration
)

var instanceNewCmd = &cobra.Command{
	Use:   "new [job-id]...",
	Short: "Launch one new instance and rebalance queued jobs onto it",
	Long: `Launch one new cloud instance for queued work, then start that instance
with the selected launch group.

The command chooses an anchor queued job, adds compatible queued jobs from the
same scope, opens move intents so autopilot stays hands-off, and launches the
new instance with the full initial job list. Source claims are transferred by
the launch path and the command waits for agent_ready before confirming the
move intents.

Without --yes or --dry-run, the command previews the selected launch group and
asks for confirmation before it creates move intents or launches an instance.

Examples:
  weft instance new
  weft instance new --yes
  weft instance new --project myproj --yes
  weft instance new wj42 wj43 --dry-run`,
	Args: usageArgs(cobra.ArbitraryArgs),
	RunE: runInstanceNew,
}

func init() {
	rootCmd.AddCommand(instanceCmd)
	instanceCmd.AddCommand(instanceListCmd)
	instanceCmd.AddCommand(instanceStatusCmd)
	instanceCmd.AddCommand(instanceInfoCmd)
	instanceCmd.AddCommand(instanceAuditCmd)
	instanceCmd.AddCommand(instanceTerminateCmd)
	instanceCmd.AddCommand(instanceSSHCmd)
	instanceAuditCmd.Flags().BoolVar(&instanceAuditJSON, "json", false, "Emit versioned JSON audit")
	instanceCmd.AddCommand(instanceSubmitCmd)
	instanceCmd.AddCommand(instanceExtendCmd)
	instanceCmd.AddCommand(instanceReleaseCmd)
	instanceCmd.AddCommand(instanceCordonCmd)
	instanceCmd.AddCommand(instanceUncordonCmd)
	instanceCmd.AddCommand(instanceWatchCmd)
	instanceCmd.AddCommand(instanceLaunchCmd)
	instanceCmd.AddCommand(instanceNewCmd)
	instanceCmd.AddCommand(instanceDiagnoseCmd)
	instanceCmd.AddCommand(instanceDiskReportCmd)
	instanceCmd.AddCommand(instanceMarkCreditExhaustedCmd)
	instanceCmd.AddCommand(instanceMarkWeftBugCmd)
	instanceCmd.AddCommand(instanceReconcileTeardownCmd)

	instanceSSHCmd.Flags().BoolVar(&instanceSSHPrint, "print", false, "Print the SSH command instead of connecting")
	instanceDiagnoseCmd.Flags().BoolVar(&instanceDiagnoseJSON, "json", false, "Output instance diagnosis as JSON")
	instanceInfoCmd.Flags().BoolVar(&instanceInfoJSON, "json", false, "Output instance identity, GPU probe, lifetime, and billing as JSON")
	instanceSubmitCmd.Flags().StringVar(&instanceSubmitCommand, "command", "", "Override the job command")
	instanceCordonCmd.Flags().StringVar(&instanceCordonReason, "reason", "", "Optional human-readable reason (recorded with the cordon)")
	for _, cmd := range []*cobra.Command{instanceStatusCmd, instanceInfoCmd} {
		cmd.Flags().BoolVar(&instanceStatusSync, "sync", false, "Perform live provider/R2 refresh before showing status")
		cmd.Flags().BoolVar(&instanceStatusNoSync, "no-sync", false, "Skip live provider/R2 refresh")
	}

	configureWatchFlags(instanceWatchCmd)
	addInstanceLaunchFlags(instanceLaunchCmd)
	addInstanceNewFlags(instanceNewCmd)
}

type instanceAuditProviderObservation struct {
	status     string
	providerID string
	attempted  bool
	observedAt time.Time
	err        error
}

var instanceAuditCloudClientForProvider = cloudClientForDBInstance

var instanceAuditObserveProvider = func(launch *db.Launch) instanceAuditProviderObservation {
	if launch == nil || strings.TrimSpace(launch.EffectiveProviderID()) == "" {
		return instanceAuditProviderObservation{status: "not_recorded"}
	}
	client := instanceAuditCloudClientForProvider(launch.Provider)
	if client == nil {
		return instanceAuditProviderObservation{status: "unknown", err: fmt.Errorf("no client for provider %q", launch.Provider)}
	}
	attemptedAt := time.Now().UTC()
	inst, err := client.ShowInstance(launch.EffectiveProviderID())
	if errors.Is(err, cloud.ErrInstanceNotFound) {
		return instanceAuditProviderObservation{status: "not_found", attempted: true, observedAt: attemptedAt}
	}
	if err != nil {
		return instanceAuditProviderObservation{err: err, attempted: true, observedAt: attemptedAt}
	}
	if inst == nil {
		return instanceAuditProviderObservation{status: "unknown", attempted: true, observedAt: attemptedAt}
	}
	return instanceAuditProviderObservation{status: inst.Status, providerID: inst.ProviderID, attempted: true, observedAt: attemptedAt}
}

func runInstanceAudit(cmd *cobra.Command, args []string) error {
	jobIDs, err := ParseJobIDs(args)
	if err != nil {
		return err
	}
	if len(jobIDs) != 1 {
		return usageErrorf("instance audit expects exactly one job ID")
	}

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	job, err := db.GetJobByID(database, jobIDs[0])
	if err != nil {
		return fmt.Errorf("get job %s: %w", ids.FormatJobID(jobIDs[0]), err)
	}
	if job == nil {
		return fmt.Errorf("job %s not found", ids.FormatJobID(jobIDs[0]))
	}

	launches, err := jobAuditLaunches(database, job)
	if err != nil {
		return err
	}
	audits, err := inspectInstanceAuditLaunches(cmd.Context(), database, launches)
	if err != nil {
		return err
	}
	if instanceAuditJSON {
		return writeInstanceAuditResultsJSON(cmd.OutOrStdout(), job, audits)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Job %s cleanup audit\n", ids.FormatJobID(job.ID))
	fmt.Fprintf(cmd.OutOrStdout(), "Status: %s\n", job.EffectiveStatus())
	if !jobstatus.IsTerminal(job.EffectiveStatus()) {
		fmt.Fprintln(cmd.OutOrStdout(), "Note: job is not terminal; resources may still be expected.")
	}
	if len(audits) == 0 {
		fmt.Fprintln(cmd.OutOrStdout(), "Rental resources: none recorded")
		return nil
	}

	gone := 0
	remaining := 0
	unknown := 0
	for _, audit := range audits {
		launch := audit.launch
		switch audit.resource {
		case "remaining":
			remaining++
		case "gone":
			gone++
		default:
			unknown++
		}
		lifecycle := fmt.Sprintf("Instance %s: provider=%s provider_instance_id=%s db_status=%s provider_status=%s resource=%s teardown_policy=%s teardown_started_at=%s teardown_completed_at=%s",
			ids.FormatInstanceID(launch.ID),
			lifecycleValue(launch.Provider),
			lifecycleValue(launch.EffectiveProviderID()),
			lifecycleValue(launch.Status),
			auditProviderStatusLabel(audit.observation),
			audit.resource,
			lifecycleTeardownPolicy(launch),
			lifecycleUnixValue(lifecycleTeardownStartedAt(launch)),
			lifecycleUnixValue(lifecycleTeardownCompletedAt(launch)),
		)
		fmt.Fprintln(cmd.OutOrStdout(), lifecycle+lifecycleTeardownDiagnostics(launch))
		if audit.custody != nil {
			fmt.Fprintf(cmd.OutOrStdout(), "Create custody: source=%s resource=%s provider_instance_id=%s detail=%s\n",
				canonicalCreateAttemptEvidenceSource, audit.custody.Resource, lifecycleValue(audit.custody.ProviderInstanceID), audit.custody.Detail)
			writeCreateCustodyAttemptsText(cmd.OutOrStdout(), audit.custody.CreateAttempts)
			if audit.custodyErr != nil {
				fmt.Fprintf(cmd.OutOrStdout(), "Create custody error: %s\n", audit.custodyErr)
			}
		}
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Summary: %d instance(s), %d remaining, %d gone, %d unknown\n", len(audits), remaining, gone, unknown)
	return nil
}

type instanceAuditLaunchResult struct {
	launch      *db.Launch
	observation instanceAuditProviderObservation
	resource    string
	custody     *campaign.FailedCreateCustodyReport
	custodyErr  error
}

// inspectInstanceAuditLaunches preserves the legacy primary-teardown check,
// except when canonical create attempts make this a failed-create custody
// question. In that case the core read-only report is authoritative for the
// aggregate launch resource, including every unresolved partial allocation.
func inspectInstanceAuditLaunches(ctx context.Context, database *sql.DB, launches []*db.Launch) ([]instanceAuditLaunchResult, error) {
	ordered := append([]*db.Launch(nil), launches...)
	slices.SortFunc(ordered, func(a, b *db.Launch) int {
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	results := make([]instanceAuditLaunchResult, 0, len(ordered))
	for _, launch := range ordered {
		providerID := launch.EffectiveProviderID()
		obs := instanceAuditProviderObservation{status: "not_recorded"}
		if strings.TrimSpace(providerID) != "" {
			obs = instanceAuditObserveProvider(launch)
		}
		result := instanceAuditLaunchResult{
			launch:      launch,
			observation: obs,
			resource:    auditResourceState(launch.TerminationIntent, providerID, obs),
		}
		if database != nil && launch.Status == db.LaunchStatusFailed {
			attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: launch.ID})
			if err != nil {
				return nil, fmt.Errorf("list create-attempt custody for %s: %w", ids.FormatInstanceID(launch.ID), err)
			}
			execution, err := db.FailedCreateExecutionEvidence(ctx, database, launch)
			if err != nil {
				return nil, fmt.Errorf("inspect execution evidence for %s: %w", ids.FormatInstanceID(launch.ID), err)
			}
			// An executed primary uses its bound teardown proof. A distinct
			// allocation still needs aggregate custody, even with an old gone receipt.
			needsCreateCustody := !execution || providerID == ""
			for _, attempt := range attempts {
				primary := attempt.Provider == launch.Provider && attempt.ProviderInstanceID == providerID
				noAllocation := attempt.State == db.RentalAttemptNoAllocation && attempt.ProviderInstanceID == "" &&
					strings.TrimSpace(attempt.LastError) != "" && attempt.DestroySucceededAt.IsZero() && attempt.AbsentObservedAt.IsZero()
				if !primary && !noAllocation {
					needsCreateCustody = true
				}
			}
			if len(attempts) > 0 && needsCreateCustody {
				clients := createCustodyClients(launch, attempts, instanceAuditCloudClientForProvider)
				custody, custodyErr := campaign.ReconcileFailedCreateCustody(ctx, database, clients, launch.ID, false)
				result.custody = &custody
				result.custodyErr = custodyErr
				result.resource = "unknown"
				if custodyErr == nil {
					switch custody.Resource {
					case "gone", "remaining", "unknown":
						result.resource = custody.Resource
					}
				}
			}
		}
		results = append(results, result)
	}
	return results, nil
}

type instanceAuditJSONReport struct {
	APIVersion string                   `json:"api_version"`
	JobID      string                   `json:"job_id"`
	JobStatus  string                   `json:"job_status"`
	AuditedAt  string                   `json:"audited_at"`
	Instances  []instanceAuditJSONRow   `json:"instances"`
	Summary    instanceAuditJSONSummary `json:"summary"`
}

type instanceAuditJSONSummary struct {
	InstanceCount int `json:"instance_count"`
	Remaining     int `json:"remaining"`
	Gone          int `json:"gone"`
	Unknown       int `json:"unknown"`
}

type instanceAuditJSONRow struct {
	InstanceID         string                            `json:"instance_id"`
	Provider           string                            `json:"provider"`
	ProviderInstanceID string                            `json:"provider_instance_id"`
	DBStatus           string                            `json:"db_status"`
	ProviderStatus     string                            `json:"provider_status"`
	Resource           string                            `json:"resource"`
	Observation        instanceAuditJSONObserved         `json:"observation"`
	Teardown           instanceAuditJSONTeardown         `json:"teardown"`
	CreationCustody    *instanceAuditJSONCreationCustody `json:"creation_custody,omitempty"`
}

type instanceAuditJSONObserved struct {
	ObservedAt string `json:"observed_at,omitempty"`
	Error      string `json:"error,omitempty"`
}

type instanceAuditJSONTeardown struct {
	State              string `json:"state"`
	ProviderInstanceID string `json:"provider_instance_id"`
	SucceededAt        string `json:"succeeded_at"`
}

type instanceAuditJSONCreationCustody struct {
	EvidenceSource     string                     `json:"evidence_source"`
	Resource           string                     `json:"resource"`
	Detail             string                     `json:"detail"`
	ProviderInstanceID string                     `json:"provider_instance_id"`
	CreateAttempts     []createCustodyAttemptJSON `json:"create_attempts"`
	Error              string                     `json:"error,omitempty"`
}

func writeInstanceAuditResultsJSON(out io.Writer, job *db.Job, audits []instanceAuditLaunchResult) error {
	report := instanceAuditJSONReport{APIVersion: "weft.instance.audit.v1",
		JobID: ids.FormatJobID(job.ID), JobStatus: job.EffectiveStatus(),
		AuditedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Instances: make([]instanceAuditJSONRow, 0, len(audits))}
	for _, audit := range audits {
		launch := audit.launch
		marker := launch.TerminationIntent
		providerID := launch.EffectiveProviderID()
		row := instanceAuditJSONRow{InstanceID: ids.FormatInstanceID(launch.ID), Provider: launch.Provider,
			ProviderInstanceID: providerID, DBStatus: launch.Status, ProviderStatus: audit.observation.status, Resource: audit.resource}
		if marker != nil {
			row.Teardown.State = string(marker.EffectiveState())
			row.Teardown.ProviderInstanceID = marker.ProviderInstanceID
			if marker.DestroySucceededAtUnix != 0 {
				row.Teardown.SucceededAt = time.Unix(marker.DestroySucceededAtUnix, 0).UTC().Format(time.RFC3339Nano)
			}
		}
		if strings.TrimSpace(providerID) == "" {
			row.Observation.Error = "provider instance ID not recorded"
		} else {
			if audit.observation.attempted && !audit.observation.observedAt.IsZero() {
				row.Observation.ObservedAt = audit.observation.observedAt.UTC().Format(time.RFC3339Nano)
			}
			if audit.observation.err != nil {
				row.Observation.Error = audit.observation.err.Error()
			}
		}
		if audit.custody != nil {
			row.CreationCustody = &instanceAuditJSONCreationCustody{
				EvidenceSource:     canonicalCreateAttemptEvidenceSource,
				Resource:           audit.custody.Resource,
				Detail:             audit.custody.Detail,
				ProviderInstanceID: audit.custody.ProviderInstanceID,
				CreateAttempts:     createCustodyEvidenceJSON(audit.custody.CreateAttempts),
			}
			if audit.custodyErr != nil {
				row.CreationCustody.Error = audit.custodyErr.Error()
			}
		}
		switch row.Resource {
		case "remaining":
			report.Summary.Remaining++
		case "gone":
			report.Summary.Gone++
		default:
			report.Summary.Unknown++
		}
		report.Instances = append(report.Instances, row)
	}
	report.Summary.InstanceCount = len(report.Instances)
	return json.NewEncoder(out).Encode(report)
}

func auditResourceState(marker *instanceintent.Marker, providerID string, obs instanceAuditProviderObservation) string {
	if strings.TrimSpace(providerID) == "" || obs.err != nil || !obs.attempted || obs.observedAt.IsZero() ||
		strings.TrimSpace(obs.status) == "" || obs.status == "unknown" || obs.status == "not_recorded" {
		return "unknown"
	}
	if obs.status == "not_found" {
		if marker != nil && marker.ProviderInstanceID == providerID &&
			marker.EffectiveState() == instanceintent.StateSucceeded && marker.DestroySucceededAtUnix != 0 &&
			!obs.observedAt.Before(time.Unix(marker.DestroySucceededAtUnix, 0)) {
			return "gone"
		}
		return "unknown"
	}
	if obs.providerID == "" || obs.providerID != providerID {
		return "unknown"
	}
	switch obs.status {
	case cloud.ProviderStatusCreated, cloud.ProviderStatusCreating, cloud.ProviderStatusLoading,
		cloud.ProviderStatusRunning, cloud.ProviderStatusExited, cloud.ProviderStatusStopped,
		cloud.ProviderStatusOffline, cloud.ProviderStatusError:
		return "remaining"
	default:
		return "unknown"
	}
}

func jobAuditLaunches(database *sql.DB, job *db.Job) ([]*db.Launch, error) {
	attempts, err := db.ListAttempts(database, job.ID)
	if err != nil {
		return nil, fmt.Errorf("list attempts for %s: %w", ids.FormatJobID(job.ID), err)
	}
	seen := map[int64]struct{}{}
	if job.LaunchID != nil {
		seen[*job.LaunchID] = struct{}{}
	}
	for _, attempt := range attempts {
		if attempt.LaunchID != nil {
			seen[*attempt.LaunchID] = struct{}{}
		}
	}
	launches := make([]*db.Launch, 0, len(seen))
	for launchID := range seen {
		launch, err := db.GetLaunch(database, launchID)
		if err != nil {
			return nil, fmt.Errorf("get instance %s: %w", ids.FormatInstanceID(launchID), err)
		}
		if launch != nil {
			launches = append(launches, launch)
		}
	}
	slices.SortFunc(launches, func(a, b *db.Launch) int {
		switch {
		case a.ID < b.ID:
			return -1
		case a.ID > b.ID:
			return 1
		default:
			return 0
		}
	})
	return launches, nil
}

func auditProviderStatusLabel(obs instanceAuditProviderObservation) string {
	if obs.err != nil {
		return "unknown"
	}
	return lifecycleValue(obs.status)
}

func addInstanceNewFlags(cmd *cobra.Command) {
	cmd.Flags().StringVar(&instanceNewJobs, "jobs", "", "Comma-separated job IDs/ranges to consider")
	cmd.Flags().StringVar(&instanceNewProject, "project", "", "Restrict queued jobs to a project")
	cmd.Flags().StringVar(&instanceNewStrategy, "strategy", "fastest", "Offer selection strategy: cheap, fast, or fastest")
	cmd.Flags().Float64Var(&instanceNewMinSurvival, "min-survival", 0.4, "Minimum Weft learned end-to-end survival probability (0-1; distinct from provider reliability)")
	cmd.Flags().BoolVar(&instanceNewDryRun, "dry-run", false, "Print the selected launch group without launching")
	cmd.Flags().BoolVarP(&instanceNewYes, "yes", "y", false, "Run without interactive confirmation")
	cmd.Flags().BoolVar(&instanceNewWait, "wait", true, "Wait for agent_ready before confirming move intents")
	cmd.Flags().DurationVar(&instanceNewTimeout, "timeout", 20*time.Minute, "Maximum time to wait for agent_ready")
}

func runInstanceNew(cmd *cobra.Command, args []string) error {
	jobScope, err := parseInstanceNewJobScope(args, instanceNewJobs)
	if err != nil {
		return err
	}
	strategy, err := parseInstanceNewStrategy(instanceNewStrategy)
	if err != nil {
		return err
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	statusLine := newInstanceStatusLine(cmd.ErrOrStderr())
	defer statusLine.Finish()

	maxAttempts := instanceNewMaxAttempts()
	var res orchestration.NewInstanceResult
	for attempt := 0; attempt < maxAttempts; attempt++ {
		res, err = orchestration.LaunchNewInstanceWithRebalance(cmd.Context(), database, cfg, orchestration.NewInstanceOptions{
			JobScope:     jobScope,
			Project:      instanceNewProject,
			Strategy:     strategy,
			MinSurvival:  instanceNewMinSurvival,
			DryRun:       instanceNewDryRun,
			WaitReady:    instanceNewWait,
			ReadyTimeout: instanceNewTimeout,
			OnStatus: func(message string) {
				statusLine.Update(message)
			},
			OnEvent: func(event campaign.LaunchEvent) {
				if line := formatInstanceNewLaunchEvent(event); line != "" {
					statusLine.Println(line)
				}
			},
			OnCampaign: func(campaignID int64) {
				statusLine.Println(fmt.Sprintf("Launching one instance in batch %d...", campaignID))
			},
			ConfirmBeforeLaunch: func(res orchestration.NewInstanceResult) (bool, error) {
				if instanceNewDryRun || instanceNewYes {
					return true, nil
				}
				return confirmInstanceNewLaunch(cmd.InOrStdin(), cmd.OutOrStdout(), res)
			},
		})
		if err == nil {
			statusLine.Finish()
			printInstanceNewResult(cmd.OutOrStdout(), res)
			return nil
		}
		if attempt >= maxAttempts-1 || !orchestration.IsRetryableNewInstanceLaunchError(err) {
			break
		}
		delay, ok := retrypolicy.BackoffDelay(attempt)
		if !ok {
			break
		}
		statusLine.Println(fmt.Sprintf("New instance attempt %d/%d failed: %v", attempt+1, maxAttempts, err))
		statusLine.Update(fmt.Sprintf("Retrying new instance launch in %s (next attempt %d/%d)", delay, attempt+2, maxAttempts))
		if waitErr := waitForNewInstanceRetry(cmd.Context(), delay); waitErr != nil {
			statusLine.Finish()
			return waitErr
		}
	}
	if err != nil {
		statusLine.Finish()
		if maxAttempts > 1 && orchestration.IsRetryableNewInstanceLaunchError(err) {
			return fmt.Errorf("new instance launch failed after %d attempts: %w", maxAttempts, err)
		}
		return err
	}
	statusLine.Finish()
	printInstanceNewResult(cmd.OutOrStdout(), res)
	return nil
}

func instanceNewMaxAttempts() int {
	if instanceNewYes && !instanceNewDryRun {
		return retrypolicy.MaxAttempts()
	}
	return 1
}

func waitForNewInstanceRetry(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

type instanceStatusLine struct {
	mu          sync.Mutex
	w           io.Writer
	interactive bool
	frames      []string
	frame       int
	message     string
	rendered    bool
	done        chan struct{}
	closed      bool
	lastPlain   time.Time
}

func newInstanceStatusLine(w io.Writer) *instanceStatusLine {
	s := &instanceStatusLine{
		w:      w,
		frames: []string{"|", "/", "-", "\\"},
	}
	if f, ok := w.(*os.File); ok && xterm.IsTerminal(f.Fd()) {
		s.interactive = true
		s.done = make(chan struct{})
		go s.renderLoop()
	}
	return s
}

func (s *instanceStatusLine) Update(message string) {
	message = strings.TrimSpace(message)
	if message == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.message = message
	if s.interactive {
		s.renderLocked()
		return
	}
	now := time.Now()
	if s.lastPlain.IsZero() || now.Sub(s.lastPlain) >= time.Minute {
		fmt.Fprintln(s.w, message)
		s.lastPlain = now
	}
}

func (s *instanceStatusLine) Println(message string) {
	message = strings.TrimRight(message, "\r\n")
	if message == "" {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	if s.interactive {
		s.clearLocked()
	}
	s.message = ""
	fmt.Fprintln(s.w, message)
}

func (s *instanceStatusLine) Finish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return
	}
	s.closed = true
	if s.done != nil {
		close(s.done)
	}
	if s.interactive {
		s.clearLocked()
	}
}

func (s *instanceStatusLine) renderLoop() {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-ticker.C:
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				return
			}
			if s.message != "" {
				s.renderLocked()
			}
			s.mu.Unlock()
		}
	}
}

func (s *instanceStatusLine) renderLocked() {
	if len(s.frames) == 0 {
		fmt.Fprintf(s.w, "\r\033[K%s", s.message)
		s.rendered = true
		return
	}
	frame := s.frames[s.frame%len(s.frames)]
	s.frame++
	fmt.Fprintf(s.w, "\r\033[K%s %s", frame, s.message)
	s.rendered = true
}

func (s *instanceStatusLine) clearLocked() {
	if !s.rendered {
		return
	}
	fmt.Fprint(s.w, "\r\033[K")
	s.rendered = false
}

func parseInstanceNewJobScope(args []string, jobsFlag string) (map[int64]struct{}, error) {
	if len(args) > 0 && strings.TrimSpace(jobsFlag) != "" {
		return nil, usageErrorf("pass job IDs positionally or via --jobs, not both")
	}
	var raw []string
	if strings.TrimSpace(jobsFlag) != "" {
		raw = []string{jobsFlag}
	} else {
		raw = args
	}
	if len(raw) == 0 {
		return nil, nil
	}
	jobIDs, err := ParseJobIDs(raw)
	if err != nil {
		return nil, err
	}
	scope := make(map[int64]struct{}, len(jobIDs))
	for _, jobID := range jobIDs {
		scope[jobID] = struct{}{}
	}
	return scope, nil
}

func parseInstanceNewStrategy(raw string) (bidding.SelectionStrategy, error) {
	switch strategy := bidding.SelectionStrategy(strings.ToLower(strings.TrimSpace(raw))); strategy {
	case "", bidding.StrategyFastest:
		return bidding.StrategyFastest, nil
	case bidding.StrategyFast:
		return bidding.StrategyFast, nil
	case bidding.StrategyCheap:
		return bidding.StrategyCheap, nil
	default:
		return "", usageErrorf("invalid --strategy %q (want cheap, fast, or fastest)", raw)
	}
}

func formatInstanceNewLaunchEvent(event campaign.LaunchEvent) string {
	switch event.Kind {
	case campaign.LaunchEventCampaignStatus:
		if strings.TrimSpace(event.Phase) != "" {
			return "  " + strings.TrimSpace(event.Phase)
		}
	case campaign.LaunchEventGroupAssets:
		return fmt.Sprintf("  %s: staging (%d/%d assets ready)", event.Group.GPUSpec(), event.AssetsReady, event.AssetsTotal)
	case campaign.LaunchEventGroupRetry:
		return fmt.Sprintf("  %s: retrying with replacement offer (attempt %d/%d)", event.Group.GPUSpec(), event.RetryAttempt, event.RetryMax)
	case campaign.LaunchEventGroupPhase:
		if strings.TrimSpace(event.Phase) != "" {
			return fmt.Sprintf("  %s: %s", event.Group.GPUSpec(), strings.TrimSpace(event.Phase))
		}
	}
	return ""
}

func printInstanceNewResult(out io.Writer, res orchestration.NewInstanceResult) {
	if res.DryRun {
		printInstanceNewPreview(out, res, "Would launch")
		return
	}
	if res.Canceled {
		fmt.Fprintln(out, "Canceled.")
		return
	}
	for _, instanceID := range res.InstanceIDs {
		fmt.Fprintf(out, "Launched instance %s\n", ids.FormatInstanceID(instanceID))
	}
	fmt.Fprintf(out, "Initial jobs: %s\n", ids.FormatJobIDListCompact(res.JobIDs))
	if res.Warning != "" {
		fmt.Fprintf(out, "Warning: %s\n", res.Warning)
	}
}

func confirmInstanceNewLaunch(in io.Reader, out io.Writer, res orchestration.NewInstanceResult) (bool, error) {
	printInstanceNewPreview(out, res, "Selected")
	fmt.Fprint(out, "Launch this instance? [y/N] ")
	line, err := bufio.NewReader(in).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return false, fmt.Errorf("read confirmation: %w", err)
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	return answer == "y" || answer == "yes", nil
}

func printInstanceNewPreview(out io.Writer, res orchestration.NewInstanceResult, verb string) {
	fmt.Fprintf(out, "%s one instance for anchor %s with %d job(s): %s\n",
		verb, ids.FormatJobID(res.AnchorJobID), len(res.JobIDs), ids.FormatJobIDListCompact(res.JobIDs))
	if res.Offer != nil {
		fmt.Fprintf(out, "Offer: %s %s $%.2f/hr\n", res.Offer.Provider, res.Offer.GPUName, res.Offer.CostPerHour)
	}
}

// newR2ClientFromConfig loads config and creates an R2 client.
// Returns an error if R2 is not configured.
func newR2ClientFromConfig() (*r2.Client, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, fmt.Errorf("load config: %w", err)
	}
	client, err := buildR2Client(cfg)
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, fmt.Errorf("R2 not configured in ~/.config/weft/config.toml")
	}
	return client, nil
}

// getGraceInstance fetches a cloud instance and verifies it is in grace period.
func getGraceInstance(database *sql.DB, instanceID int64) (*db.Launch, error) {
	ci, err := db.GetLaunch(database, instanceID)
	if err != nil {
		return nil, fmt.Errorf("get instance: %w", err)
	}
	if ci == nil {
		return nil, fmt.Errorf("instance %s not found", ids.FormatInstanceID(instanceID))
	}
	if ci.Status != db.LaunchStatusGrace {
		return nil, fmt.Errorf("instance %s is not in grace period (status: %s)", ids.FormatInstanceID(instanceID), ci.Status)
	}
	return ci, nil
}

func runInstanceList(cmd *cobra.Command, args []string) error {
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	targets, err := db.ListExecutionTargetsCached(database)
	if err != nil {
		return fmt.Errorf("list execution targets: %w", err)
	}
	if len(targets) == 0 {
		fmt.Println("No execution targets.")
		return nil
	}

	launchIDs := make([]int64, 0, len(targets))
	for _, target := range targets {
		if target != nil && target.LaunchID != nil {
			launchIDs = append(launchIDs, *target.LaunchID)
		}
	}
	launchByID, _ := db.GetLaunchesByIDs(database, launchIDs)
	liveByLaunch, _ := db.GetLaunchLiveStates(database, launchIDs)
	jobCounts, _ := db.GetLaunchJobCounts(database)

	w := tabwriter.NewWriter(os.Stdout, 0, 4, 2, ' ', 0)
	fmt.Fprintf(w, "TARGET\tKIND\tSTATUS\tGPU\tGPUS\tJOBS\tCURRENT\tBACKING\tDEADLINE\tUPDATED\n")

	now := time.Now()
	for _, target := range targets {
		var launch *db.Launch
		var live *db.LaunchLiveState
		if target.LaunchID != nil {
			launch = launchByID[*target.LaunchID]
			live = liveByLaunch[*target.LaunchID]
		}
		statusStr := executionTargetStatus(target, launch, live, now)
		if target.Cordoned {
			statusStr += " [cordoned]"
		}
		gpuSpec := executionTargetGPU(target)
		current := "—"
		if target.CurrentJobID != nil {
			current = ids.FormatJobID(*target.CurrentJobID)
		}
		backing := target.Host
		jobs := target.QueueDepth
		if target.LaunchID != nil {
			launch := launchByID[*target.LaunchID]
			backing = ids.FormatInstanceID(*target.LaunchID)
			if launch != nil {
				if providerID := launch.EffectiveProviderID(); providerID != "" {
					backing += "/" + providerID
				}
			}
			jobs = jobCounts[*target.LaunchID]
		}
		deadline := "—"
		if target.DeadlineUnix != nil && *target.DeadlineUnix > 0 {
			deadline = util.FormatCLITime(time.Unix(*target.DeadlineUnix, 0), "01/02 15:04")
		}
		updated := util.FormatCLITime(time.Unix(target.UpdatedAt, 0), "01/02 15:04")

		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\n",
			executionTargetDisplayID(target), target.Kind, statusStr, gpuSpec, executionTargetGPUCount(target), jobs, current, backing, deadline, updated)
	}
	w.Flush()
	return nil
}

func executionTargetStatus(target *db.ExecutionTarget, launch *db.Launch, live *db.LaunchLiveState, now time.Time) string {
	if target == nil {
		return "unknown"
	}
	statusStr := string(target.Status)
	if target.Status != db.ExecutionTargetRunning || launch == nil {
		return statusStr
	}
	phase := ""
	if live != nil {
		phase = live.InstancePhase
	}
	activity := campaign.InstanceActivityStatus(launch.Status, phase)
	if activity != launch.Status {
		return campaign.InstanceActivityLabel(activity)
	}
	if launch.IsAgentReady() {
		return statusStr
	}
	if launch.BootstrapDeadlineExceeded(now) {
		return "no-agent"
	}
	return "bootstrapping"
}

func executionTargetDisplayID(target *db.ExecutionTarget) string {
	if target == nil {
		return "—"
	}
	if target.LaunchID != nil {
		return ids.FormatInstanceID(*target.LaunchID)
	}
	return target.Host
}

func executionTargetGPU(target *db.ExecutionTarget) string {
	if target == nil {
		return "—"
	}
	if target.GPUClass == "" && target.GPUMemGB == 0 && target.NumGPUs == 0 {
		return "—"
	}
	label := target.GPUClass
	if label == "" {
		label = "GPU"
	}
	if target.GPUMemGB > 0 {
		label += fmt.Sprintf(" %dGB", target.GPUMemGB)
	}
	return label
}

// executionTargetGPUCount renders the GPU count for the GPUS column. A
// single-GPU instance runs one GPU job at a time, so this column makes the
// per-instance concurrency limit explicit alongside the JOBS (queue depth)
// column: "1 GPU, 3 jobs" means two are waiting.
func executionTargetGPUCount(target *db.ExecutionTarget) string {
	if target == nil || target.NumGPUs <= 0 {
		return "—"
	}
	return strconv.Itoa(target.NumGPUs)
}

func runInstanceStatus(cmd *cobra.Command, args []string) error {
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	forceLive, noLive := instanceStatusSyncMode(cmd)
	// Resolve every target before producing any output, so an invalid or
	// unknown later target is rejected up front instead of being silently
	// dropped after earlier targets have already been reported.
	targets, err := resolveInstanceTargets(database, args, instanceInfoJSON)
	if err != nil {
		return err
	}

	for i, target := range targets {
		if i > 0 && !instanceInfoJSON {
			fmt.Println()
		}
		if target.inventoryTarget != nil {
			printInventoryTargetStatus(target.inventoryTarget)
			continue
		}
		id := target.instanceID

		ci, err := db.GetLaunch(database, id)
		if err != nil {
			return fmt.Errorf("get instance %s: %w", ids.FormatInstanceID(id), err)
		}
		if ci == nil {
			fmt.Fprintf(os.Stderr, "Instance %s not found\n", ids.FormatInstanceID(id))
			continue
		}

		providerInstID := ci.EffectiveProviderID()
		var inst *cloud.Instance
		client := cloudClientForDBInstance(ci.Provider)
		useLive := shouldRefreshInstanceLiveState(database, ci, forceLive, noLive)
		if providerInstID != "" {
			if useLive && client != nil {
				inst, _ = client.ShowInstance(providerInstID)
			}
		}

		// Agent version and live status
		var liveUpdate *campaign.InstanceUpdate
		if useLive {
			if r2c, r2err := newR2ClientFromConfig(); r2err == nil && r2c != nil {
				watchCtx, watchCancel := context.WithTimeout(context.Background(), 3*time.Second)
				ch := campaign.WatchInstance(watchCtx, client, database, ci.ID, 100*time.Millisecond, 100*time.Millisecond, r2c)
				if update, ok := <-ch; ok {
					liveUpdate = &update
					if update.Launch != nil {
						ci = update.Launch
					}
				}
				watchCancel()
				if refreshed, err := db.GetLaunch(database, id); err == nil && refreshed != nil {
					ci = refreshed
				}
			}
		}

		if !noLive {
			if err := hydrateInstanceGPUProbe(database, ci); err != nil {
				fmt.Fprintf(os.Stderr, "warning: GPU probe lookup for %s failed; observation unknown: %v\n", ids.FormatInstanceID(ci.ID), err)
			}
		}
		if instanceInfoJSON {
			if err := json.NewEncoder(cmd.OutOrStdout()).Encode(instanceGPUProbeJSON(ci, inst)); err != nil {
				return err
			}
			continue
		}
		statusLabel := instanceInfoStatusLabel(ci, inst)
		fmt.Printf("Instance %s — %s — %s\n", ids.FormatInstanceID(ci.ID), ci.DisplayGPUBrief(), statusLabel)
		if ci.TerminationReason != "" {
			fmt.Printf("  Terminated: %s\n", ci.DisplayTerminationReason())
		}
		if ci.Status == db.LaunchStatusCompleted {
			switch {
			case ci.ResultsVerified != nil && !*ci.ResultsVerified:
				switch ci.ResultsVerifyDetail {
				case db.ResultsVerifyDetailUploadsIncomplete:
					fmt.Printf("  Results: UNVERIFIED (one or more job uploads were partial/failed)\n")
				case db.ResultsVerifyDetailManifestMissingJobs:
					fmt.Printf("  Results: UNVERIFIED (completion manifest is missing results for some jobs)\n")
				default:
					fmt.Printf("  Results: UNVERIFIED (results upload could not be confirmed)\n")
				}
			case ci.ResultsVerified != nil && *ci.ResultsVerified:
				fmt.Printf("  Results: verified\n")
			}
		}
		fmt.Printf("  Provider: %s\n", ci.Provider)
		if line := formatRentalLine(ci); line != "" {
			fmt.Printf("  Rental:   %s\n", line)
		}

		if providerInstID != "" {
			if inst != nil && inst.Status != "" {
				fmt.Printf("  Instance: %s (%s)\n", providerInstID, inst.Status)
			} else {
				fmt.Printf("  Instance: %s\n", providerInstID)
			}
		} else {
			fmt.Printf("  Instance: (provisioning...)\n")
		}
		if machine := lifecycleMachineID(ci); machine == "not_recorded" {
			fmt.Printf("  Machine:  not recorded\n")
		} else {
			fmt.Printf("  Machine:  %s\n", machine)
		}

		fmt.Print(formatInstanceGPUProbe(ci))
		if ci.DataCenter != "" {
			fmt.Printf("  Location: %s\n", ci.DataCenter)
		}

		// Read agent version from DB-cached live state (persists after terminal)
		if liveState, err := db.GetLaunchLiveState(database, ci.ID); err == nil && liveState != nil && liveState.AgentVersion != "" {
			fmt.Printf("  Agent:    %s\n", liveState.AgentVersion)
		}

		obs := terminal.ObserveLaunch(ci, inst, time.Now())
		if obs.Uptime != nil {
			fmt.Printf("  Uptime:   %s\n", *obs.Uptime)
		}
		if obs.Cost != nil {
			fmt.Printf("  Cost:     $%.2f\n", *obs.Cost)
		}
		if obs.Rate != nil {
			fmt.Printf("  Rate:     $%.2f/hr\n", *obs.Rate)
		}
		// Jobs
		jobs, err := db.GetLaunchJobsIncludingAttempts(database, ci.ID)
		if err != nil {
			return fmt.Errorf("get instance %s jobs: %w", ids.FormatInstanceID(ci.ID), err)
		}
		if liveUpdate == nil {
			liveUpdate = &campaign.InstanceUpdate{
				Launch:   ci,
				Instance: inst,
				Jobs:     jobs,
			}
		} else {
			liveUpdate.Launch = ci
			if liveUpdate.Instance == nil {
				liveUpdate.Instance = inst
			}
			if len(liveUpdate.Jobs) == 0 {
				liveUpdate.Jobs = jobs
			}
		}
		// Backfill phase/bootstrap from DB-cached live state when the
		// one-shot WatchInstance call didn't return R2 data in time.
		if liveUpdate.InstancePhase == "" || liveUpdate.BootstrapStage == "" {
			if ls, err := db.GetLaunchLiveState(database, ci.ID); err == nil && ls != nil {
				if liveUpdate.InstancePhase == "" {
					liveUpdate.InstancePhase = ls.InstancePhase
				}
				if liveUpdate.BootstrapStage == "" {
					liveUpdate.BootstrapStage = ls.BootstrapStage
				}
				if liveUpdate.PhaseChangedAt == nil && ls.PhaseChangedAt != nil {
					t := time.Unix(*ls.PhaseChangedAt, 0)
					liveUpdate.PhaseChangedAt = &t
				}
			}
		}
		// Backfill adaptive bootstrap timeout for accurate display.
		if liveUpdate.BootstrapTerminateAfter == 0 && ci.Provider != "" {
			if survival, err := db.ComputeBootstrapSurvival(database, ci.Provider); err == nil && survival != nil {
				liveUpdate.BootstrapTerminateAfter = survival.Terminate.Duration()
				liveUpdate.BootstrapDurations = survival.Durations
			}
		}
		activity := terminal.FormatObservedActivity(*liveUpdate, time.Now())
		if activity.Bootstrap != "" {
			fmt.Printf("  Bootstrap: %s\n", activity.Bootstrap)
		}
		if activity.Phase != "" {
			fmt.Printf("  Phase:    %s\n", activity.Phase)
		}
		if liveUpdate != nil && liveUpdate.HeartbeatAge > 0 {
			fmt.Printf("  Heartbeat: %s ago\n", liveUpdate.HeartbeatAge.Truncate(time.Second))
		}
		if label := campaign.TerminationIntentLabel(ci.TerminationIntent); label != "" {
			fmt.Printf("  Cleanup: %s\n", label)
			if detail := campaign.TerminationIntentDetail(ci.TerminationIntent); detail != "" {
				fmt.Printf("  Cleanup status: %s\n", detail)
			}
		}
		if detail := ci.CordonDetail(); detail != "" {
			fmt.Printf("  Cordoned: %s\n", detail)
			if ci.CordonedAt != nil {
				fmt.Printf("  Cordoned at: %s\n", util.FormatCLITime(time.Unix(*ci.CordonedAt, 0), "01/02 15:04"))
			}
		}

		outcomes, _ := db.GetAttemptOutcomesByLaunch(database, ci.ID)
		if len(jobs) > 0 {
			fmt.Printf("  Jobs:\n")
			printInstanceJob := func(j *db.Job) {
				displayStatus := campaign.AttemptDisplayStatus(j, outcomes)
				desc := j.Description
				if desc == "" {
					desc = campaign.TruncateCommand(j.EffectiveCommand(), 50)
				}
				fmt.Printf("    %-6s %-12s %s\n", ids.FormatJobID(j.ID), displayStatus, desc)
				if campaign.IsJobTerminal(displayStatus) {
					if timings, err := db.GetJobPhaseTimings(database, j.ID); err == nil {
						if summary := terminal.FormatUploadSummary(timings); summary != "" {
							fmt.Printf("             uploads: %s\n", summary)
						}
					}
				}
				if displayStatus == db.StatusFailed || displayStatus == db.AttemptOutcomeFailed || displayStatus == db.AttemptOutcomeOrphaned {
					excerpt := diagnosisSummaryFromJSON(j.ErrorDiagnosis)
					if excerpt == "" && displayStatus != db.AttemptOutcomeOrphaned {
						excerpt = terminal.ReadCachedJobFailureExcerpt(database, j)
					}
					if excerpt == "" {
						excerpt = util.Truncate(joinNonEmpty([]string{j.FailureReason, j.ErrorMessage, j.ErrorDiagnosis}, " | "), 180)
					}
					if excerpt != "" {
						fmt.Printf("             failure: %s\n", excerpt)
					}
				}
			}
			for _, j := range jobs {
				printInstanceJob(j)
			}
		}

		// Previous instances (replacement chain)
		if donors := walkReplacementChain(database, ci); len(donors) > 0 {
			line := terminal.FormatPreviousInstanceLine(donors, time.Now())
			if line != "" {
				fmt.Println(line)
			}
		}
	}
	return nil
}

func instanceStatusSyncMode(cmd *cobra.Command) (forceLive bool, noLive bool) {
	if cmd != nil && isTopLevelStatusCommand(cmd) {
		return statusSync, statusNoSync
	}
	if cmd != nil {
		switch cmd.Name() {
		case "info", "show":
			if cmd.Parent() == rootCmd {
				return jobInfoSync, jobInfoNoSync
			}
		}
	}
	return instanceStatusSync, instanceStatusNoSync
}

func shouldRefreshInstanceLiveState(database *sql.DB, ci *db.Launch, forceLive, noLive bool) bool {
	if ci == nil || campaign.IsInstanceTerminal(ci.Status) || noLive {
		return false
	}
	return forceLive
}

// instanceTarget is one `instance status/info` argument resolved to a cloud
// instance ID or an inventory execution target.
type instanceTarget struct {
	instanceID      int64
	inventoryTarget *db.ExecutionTarget
}

// resolveInstanceTargets classifies every argument before any output is
// produced: cloud instance IDs stay IDs, a non-ID argument must resolve to an
// inventory execution target, and anything else is a usage error. --json only
// accepts cloud instance IDs. Resolving up front implements the documented
// `info <id> [id...]` cardinality — every named target is reported — without
// doing partial work for a command line that must be rejected anyway.
func resolveInstanceTargets(database *sql.DB, args []string, jsonOutput bool) ([]instanceTarget, error) {
	targets := make([]instanceTarget, 0, len(args))
	for _, arg := range args {
		id, parseErr := ids.ParseInstanceID(arg)
		if parseErr == nil {
			targets = append(targets, instanceTarget{instanceID: id})
			continue
		}
		if jsonOutput {
			return nil, fmt.Errorf("--json requires cloud instance IDs; invalid ID %q: %w", arg, parseErr)
		}
		target, err := inventoryExecutionTarget(database, arg)
		if err != nil {
			return nil, err
		}
		if target == nil {
			return nil, fmt.Errorf("invalid instance ID or host %q: %w", arg, parseErr)
		}
		targets = append(targets, instanceTarget{inventoryTarget: target})
	}
	return targets, nil
}

// inventoryExecutionTarget resolves an argument to an inventory execution
// target row, returning nil when the argument does not name one.
func inventoryExecutionTarget(database *sql.DB, host string) (*db.ExecutionTarget, error) {
	if strings.TrimSpace(host) == "" {
		return nil, nil
	}
	targets, err := db.ListExecutionTargets(database)
	if err != nil {
		return nil, err
	}
	for _, target := range targets {
		if target != nil && target.Kind == db.ExecutionTargetInventoryHost && target.Host == host {
			return target, nil
		}
	}
	return nil, nil
}

// printInventoryTargetStatus renders one inventory execution target. Callers
// resolve all arguments first, so every named target reaches this printer and
// none is silently skipped.
func printInventoryTargetStatus(target *db.ExecutionTarget) {
	statusStr := string(target.Status)
	if target.Cordoned {
		statusStr += " [cordoned]"
	}
	fmt.Printf("Target %s — %s\n", target.Host, statusStr)
	if target.CordonReason != "" {
		fmt.Printf("  Cordon: %s\n", target.CordonReason)
	}
	if target.CurrentJobID != nil {
		fmt.Printf("  Current job: %s\n", ids.FormatJobID(*target.CurrentJobID))
	}
	fmt.Printf("  Queue depth: %d\n", target.QueueDepth)
	if target.LastObservedAt != nil {
		fmt.Printf("  Last observed: %s\n", util.FormatCLITime(time.Unix(*target.LastObservedAt, 0), "2006-01-02 15:04:05"))
	}
}

// walkReplacementChain follows ReplacedInstanceID links to build a predecessor chain.
func walkReplacementChain(database *sql.DB, ci *db.Launch) []*db.Launch {
	return terminal.CollectReplacementChain(ci, func(id int64) *db.Launch {
		predecessor, _ := db.GetLaunch(database, id)
		return predecessor
	})
}

// formatRentalLine renders the rental-type segment for `weft info`. Returns
// "" for pre-migration rows where InstanceType was never recorded.
func formatRentalLine(ci *db.Launch) string {
	switch ci.InstanceType {
	case cloud.InstanceTypeInterruptible:
		if ci.MaxBidPriceCents != nil {
			if ci.OnDemandRefCents != nil {
				return fmt.Sprintf("interruptible · max bid $%.2f/hr · rescue cap $%.2f/hr",
					float64(*ci.MaxBidPriceCents)/100, float64(*ci.OnDemandRefCents)/100)
			}
			return fmt.Sprintf("interruptible · max bid $%.2f/hr", float64(*ci.MaxBidPriceCents)/100)
		}
		if ci.OnDemandRefCents != nil {
			return fmt.Sprintf("interruptible · rescue cap $%.2f/hr", float64(*ci.OnDemandRefCents)/100)
		}
		return "interruptible"
	case cloud.InstanceTypeOnDemand:
		return "on-demand"
	}
	return ""
}

func instanceInfoStatusLabel(ci *db.Launch, inst *cloud.Instance) string {
	statusLabel := campaign.DisplayInstanceStatus(ci)
	if ci == nil || inst == nil || inst.Status == "" || db.IsTerminalLaunchStatus(ci.Status) {
		return statusLabel
	}
	switch inst.Status {
	case cloud.ProviderStatusRunning, cloud.ProviderStatusLoading, cloud.ProviderStatusCreated, cloud.ProviderStatusCreating:
		return statusLabel
	default:
		return fmt.Sprintf("%s (%s)", statusLabel, inst.Status)
	}
}

func runInstanceTerminate(cmd *cobra.Command, args []string) error {
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	var instanceIDs []int64
	for _, arg := range args {
		id, err := ids.ParseInstanceID(arg)
		if err != nil {
			return fmt.Errorf("invalid instance ID %q: %w", arg, err)
		}
		instanceIDs = append(instanceIDs, id)
	}

	terminated, errors := terminateInstancesParallel(database, instanceIDs)
	for _, e := range errors {
		fmt.Fprintf(os.Stderr, "Warning: %v\n", e)
	}
	if terminated > 0 {
		fmt.Printf("Terminated %d instance(s)\n", terminated)
	}
	if len(errors) > 0 {
		return fmt.Errorf("%d instance(s) had errors", len(errors))
	}
	return nil
}

// terminateInstancesParallel terminates multiple cloud instances in parallel.
func terminateInstancesParallel(database *sql.DB, instanceIDs []int64) (int, []error) {
	return orchestration.TerminateInstancesParallel(database, instanceIDs)
}

func runInstanceSSH(cmd *cobra.Command, args []string) error {
	id, err := ids.ParseInstanceID(args[0])
	if err != nil {
		return fmt.Errorf("invalid instance ID %q: %w", args[0], err)
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	ci, err := db.GetLaunch(database, id)
	if err != nil {
		return fmt.Errorf("get instance: %w", err)
	}
	if ci == nil {
		return fmt.Errorf("instance %s not found", ids.FormatInstanceID(id))
	}

	providerInstID := ci.EffectiveProviderID()

	if providerInstID == "" {
		fmt.Println("Waiting for instance...")

		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
		defer cancel()

		for providerInstID == "" {
			select {
			case <-ctx.Done():
				return fmt.Errorf("timed out waiting for instance")
			case <-time.After(2 * time.Second):
			}
			ci, err = db.GetLaunch(database, id)
			if err != nil {
				return fmt.Errorf("get instance: %w", err)
			}
			providerInstID = ci.EffectiveProviderID()
		}
	}

	// Get cloud instance info
	client := cloudClientForDBInstance(ci.Provider)
	if client == nil {
		return fmt.Errorf("unsupported cloud provider %q for instance %s", ci.Provider, ids.FormatInstanceID(id))
	}

	// Wait for instance to be ready
	fmt.Println("Waiting for instance...")
	inst, err := client.WaitReady(providerInstID, 5*time.Minute)
	if err != nil {
		return fmt.Errorf("wait for instance: %w", err)
	}

	fmt.Println("ready.")

	if instanceSSHPrint {
		fmt.Println(campaign.FormatSSHCommand(inst))
		return nil
	}

	return execSSH(inst)
}

func runInstanceSubmit(cmd *cobra.Command, args []string) error {
	instanceID, err := ids.ParseInstanceID(args[0])
	if err != nil {
		return fmt.Errorf("invalid instance ID %q: %w", args[0], err)
	}
	jobID, err := resolveJobID(args[1])
	if err != nil {
		return fmt.Errorf("invalid job ID %q: %w", args[1], err)
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	if _, err := getGraceInstance(database, instanceID); err != nil {
		return err
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return fmt.Errorf("get job: %w", err)
	}
	if job == nil {
		return fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}

	// Override command if specified via CLI flag
	if instanceSubmitCommand != "" {
		job.Command = instanceSubmitCommand
	}

	r2Client, err := newR2ClientFromConfig()
	if err != nil {
		return err
	}

	ctx := context.Background()
	fmt.Printf("Re-syncing sources and submitting job %s to instance %s...\n", ids.FormatJobID(jobID), ids.FormatInstanceID(instanceID))

	result, err := campaign.SubmitJobsToInstance(ctx, database, r2Client, instanceID, []*db.Job{job})
	if err != nil {
		return err
	}
	if len(result.SubmittedJobIDs) != 1 || result.SubmittedJobIDs[0] != jobID {
		return db.ErrJobCanceled
	}

	// Persist command override to DB (SubmitJobsToInstance resets status to queued first)
	if instanceSubmitCommand != "" {
		if err := db.UpdateJobCommand(database, jobID, instanceSubmitCommand); err != nil {
			return fmt.Errorf("persist command override: %w", err)
		}
	}

	fmt.Printf("Job %s resubmitted to instance %s.\n", ids.FormatJobID(jobID), ids.FormatInstanceID(instanceID))
	fmt.Println("Use 'weft campaign watch' or 'weft instance status' to monitor progress.")
	return nil
}

func runInstanceExtend(cmd *cobra.Command, args []string) error {
	instanceID, err := ids.ParseInstanceID(args[0])
	if err != nil {
		return fmt.Errorf("invalid instance ID %q: %w", args[0], err)
	}

	duration := 15 * time.Minute
	if len(args) > 1 {
		d, err := time.ParseDuration(args[1])
		if err != nil {
			return fmt.Errorf("invalid duration %q: %w", args[1], err)
		}
		duration = d
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	if _, err := getGraceInstance(database, instanceID); err != nil {
		return err
	}

	r2Client, err := newR2ClientFromConfig()
	if err != nil {
		return err
	}

	ctx := context.Background()
	if _, err := controlplane.SendGraceExtend(ctx, r2Client, instanceID, duration); err != nil {
		return fmt.Errorf("write extend signal: %w", err)
	}

	newDeadline := time.Now().Add(duration).Unix()
	if err := db.ExtendLaunchGrace(database, instanceID, newDeadline); err != nil {
		return fmt.Errorf("update DB: %w", err)
	}

	fmt.Printf("Grace period for instance %s extended by %s.\n", ids.FormatInstanceID(instanceID), duration)
	return nil
}

func runInstanceRelease(cmd *cobra.Command, args []string) error {
	instanceID, err := ids.ParseInstanceID(args[0])
	if err != nil {
		return fmt.Errorf("invalid instance ID %q: %w", args[0], err)
	}

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	if _, err := getGraceInstance(database, instanceID); err != nil {
		return err
	}

	r2Client, err := newR2ClientFromConfig()
	if err != nil {
		return err
	}

	ctx := context.Background()
	if _, err := controlplane.SendGraceRelease(ctx, r2Client, instanceID); err != nil {
		return fmt.Errorf("write release signal: %w", err)
	}

	if err := markReleasedInstanceFailed(database, instanceID); err != nil {
		return err
	}

	fmt.Printf("Instance %s released. It will self-destruct shortly.\n", ids.FormatInstanceID(instanceID))
	return nil
}

func runInstanceCordon(cmd *cobra.Command, args []string) error {
	return setInstanceCordon(cmd.Context(), cmd.OutOrStdout(), args, true, instanceCordonReason)
}

func runInstanceUncordon(cmd *cobra.Command, args []string) error {
	return setInstanceCordon(cmd.Context(), cmd.OutOrStdout(), args, false, "")
}

func setInstanceCordon(ctx context.Context, out io.Writer, args []string, cordoned bool, reason string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	for _, arg := range args {
		id, err := ids.ParseInstanceID(arg)
		if err != nil {
			setHostCordon := db.SetInventoryExecutionTargetCordoned
			if !cordoned {
				setHostCordon = db.SetInventoryExecutionTargetCordonedManually
			}
			if err := setHostCordon(database, arg, cordoned, reason); err != nil {
				return fmt.Errorf("set cordon on host %s: %w", arg, err)
			}
			if !cordoned {
				fmt.Fprintf(out, "Host %s uncordoned.\n", arg)
			} else {
				suffix := ""
				if reason != "" {
					suffix = " (" + reason + ")"
				}
				fmt.Fprintf(out, "Host %s cordoned%s. Autopilot will not route new jobs to it.\n", arg, suffix)
			}
			// The cordon is committed above; delivery only reports how far
			// it has reached the host's runner and never fails the command.
			enforcement := ops.DeliverHostAdmissionPromptly(ctx, database, arg, ops.TimeoutFast.Duration())
			fmt.Fprintln(out, formatHostAdmissionEnforcement(arg, enforcement))
			continue
		}
		err = db.SetLaunchCordoned(database, id, cordoned, reason)
		if errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("instance %s not found", ids.FormatInstanceID(id))
		}
		if err != nil {
			return fmt.Errorf("set cordon on %s: %w", ids.FormatInstanceID(id), err)
		}
		if !cordoned {
			fmt.Fprintf(out, "Instance %s uncordoned.\n", ids.FormatInstanceID(id))
			continue
		}
		suffix := ""
		if reason != "" {
			suffix = " (" + reason + ")"
		}
		fmt.Fprintf(out, "Instance %s cordoned%s. Autopilot will not route new jobs to it.\n", ids.FormatInstanceID(id), suffix)
	}
	return nil
}

// formatHostAdmissionEnforcement renders the runner enforcement line printed
// after an inventory host cordon or uncordon. Only an exact fresh runner read
// is reported as acknowledged; a successful send is reported as published.
func formatHostAdmissionEnforcement(host string, enforcement *db.HostAdmissionEnforcement) string {
	if enforcement == nil {
		return fmt.Sprintf("Runner admission on %s: open (no cordon policy has been issued for this host).", host)
	}
	policy := "cordon"
	if !enforcement.Cordoned {
		policy = "uncordon"
	}
	switch enforcement.State {
	case db.HostAdmissionEnforcementAcknowledged:
		return fmt.Sprintf("Runner enforcement: acknowledged (the runner on %s reports %s generation %d).", host, policy, enforcement.Generation)
	case db.HostAdmissionEnforcementPublished:
		return fmt.Sprintf("Runner enforcement: published (%s generation %d was sent to the runner on %s; not yet acknowledged, host sync checks again).",
			policy, enforcement.Generation, host)
	case db.HostAdmissionEnforcementNotEnforced:
		return fmt.Sprintf("Runner enforcement: not enforced (the runner on %s is older than queue protocol %d; nothing was sent): %s",
			host, opsqueue.QueueProtocolVersionHostAdmission, enforcement.Reason)
	case db.HostAdmissionEnforcementPending:
		return fmt.Sprintf("Runner enforcement: pending (%s generation %d has not reached the runner on %s; will retry at next sync).",
			policy, enforcement.Generation, host)
	default:
		return fmt.Sprintf("Runner enforcement: unknown (%s); will retry at next sync.", enforcement.Reason)
	}
}

func markReleasedInstanceFailed(database *sql.DB, instanceID int64) error {
	if err := db.UpdateLaunchStatus(database, instanceID, db.LaunchStatusFailed, db.TerminationReasonJobFailure); err != nil {
		return fmt.Errorf("update DB: %w", err)
	}
	if _, err := db.NormalizeTerminalLaunchJobs(database, instanceID); err != nil {
		return fmt.Errorf("normalize jobs: %w", err)
	}
	return nil
}

func execSSH(inst *cloud.Instance) error {
	args := append([]string{"ssh"}, cloud.InstanceSSHArgs(inst)...)
	target := cloud.InstanceSSHTarget(inst)
	args = append(args, target)
	sshPath, err := exec.LookPath("ssh")
	if err != nil {
		return fmt.Errorf("ssh not found: %w", err)
	}
	sshaudit.Log(sshaudit.KindInteractive, target, 0)
	return syscall.Exec(sshPath, args, os.Environ())
}

// joinNonEmpty joins non-empty trimmed strings with sep. Empty inputs are
// dropped so the output never contains adjacent separators with nothing
// between them (e.g. "foo |  | bar").
func joinNonEmpty(parts []string, sep string) string {
	out := parts[:0:0]
	for _, p := range parts {
		if s := strings.TrimSpace(p); s != "" {
			out = append(out, s)
		}
	}
	return strings.Join(out, sep)
}
