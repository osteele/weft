package cmd

import (
	"encoding/json"
	"fmt"
	"io"
	"text/tabwriter"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/spf13/cobra"
)

const (
	hostAgentStatusSchemaVersion = 3
	// Quiet host-sync passes run every five minutes. Allow one skipped pass
	// before treating an identity observation as stale.
	hostAgentRuntimeFreshness = 10 * time.Minute
)

var hostAgentStatusJSON bool

var hostAgentStatusCmd = &cobra.Command{
	Use:   "agent-status",
	Short: "Show cached agent versions across inventory hosts",
	Long: `Show the last verified deployed agent and the latest runner identity for
every inventory host. This command reads the local cache and performs no SSH or
R2 requests. Observation ages identify facts that may no longer be current.`,
	Args: cobra.NoArgs,
	RunE: runHostAgentStatus,
}

func init() {
	hostCmd.AddCommand(hostAgentStatusCmd)
	hostAgentStatusCmd.Flags().BoolVar(&hostAgentStatusJSON, "json", false, "Print versioned JSON")
}

type hostAgentStatusRow struct {
	Host   string `json:"host"`
	Status string `json:"status"`
	Reason string `json:"reason"`
	// LocalSource compares this checkout against what is deployed. It is a
	// separate question from Status, which describes the host: a second
	// worktree on another revision changes this field and must not change
	// that one.
	LocalSource               string `json:"local_source"`
	LocalSourceReason         string `json:"local_source_reason"`
	DesiredVersion            string `json:"desired_version"`
	DesiredError              string `json:"desired_error,omitempty"`
	DeployedVersion           string `json:"deployed_version"`
	DeployedObservedAt        int64  `json:"deployed_observed_at"`
	RunningVersion            string `json:"running_version"`
	QueueProtocolVersion      int    `json:"queue_protocol_version"`
	RunningObservedAt         int64  `json:"running_observed_at"`
	DeployTargetVersion       string `json:"deploy_target_version,omitempty"`
	DeployAttempts            int    `json:"deploy_attempts,omitempty"`
	DeployLastAttemptAt       int64  `json:"deploy_last_attempt_at,omitempty"`
	DeployLastError           string `json:"deploy_last_error,omitempty"`
	DeployFailedAt            int64  `json:"deploy_failed_at,omitempty"`
	DeployNextRetryAt         int64  `json:"deploy_next_retry_at,omitempty"`
	QueueSupervisorState      string `json:"queue_supervisor_state,omitempty"`
	QueueSupervisorObservedAt int64  `json:"queue_supervisor_observed_at,omitempty"`
	QueueSupervisorDetail     string `json:"queue_supervisor_detail,omitempty"`
}

type hostAgentStatusDocument struct {
	SchemaVersion int                  `json:"schema_version"`
	GeneratedAt   int64                `json:"generated_at"`
	Hosts         []hostAgentStatusRow `json:"hosts"`
}

func runHostAgentStatus(cmd *cobra.Command, _ []string) error {
	hosts, err := inventory.LoadHosts()
	if err != nil {
		return fmt.Errorf("load inventory hosts: %w", err)
	}
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	observations, err := db.ListHostAgentStates(database)
	if err != nil {
		return fmt.Errorf("list host agent observations: %w", err)
	}

	now := time.Now()
	rows := buildHostAgentStatusRows(hosts, observations, agentdeploy.LocalAgentVersionForTarget, now)
	if hostAgentStatusJSON {
		return writeHostAgentStatusJSON(cmd.OutOrStdout(), rows, now)
	}
	return writeHostAgentStatusTable(cmd.OutOrStdout(), rows, now)
}

func buildHostAgentStatusRows(
	hosts []inventory.HostSpec,
	observations []db.HostAgentState,
	resolveDesired func(goos, goarch string) (string, error),
	now time.Time,
) []hostAgentStatusRow {
	byHost := make(map[string]db.HostAgentState, len(observations))
	for _, observation := range observations {
		byHost[observation.Host] = observation
	}
	type targetKey struct {
		goos   string
		goarch string
	}
	type desiredResult struct {
		version string
		err     error
	}
	desiredByTarget := make(map[targetKey]desiredResult)
	rows := make([]hostAgentStatusRow, 0, len(hosts))
	for _, host := range hosts {
		observation := byHost[host.Name]
		key := targetKey{goos: host.OS, goarch: host.Arch}
		desired, ok := desiredByTarget[key]
		if !ok {
			desired.version, desired.err = resolveDesired(host.OS, host.Arch)
			desiredByTarget[key] = desired
		}
		supervisorState := observation.QueueSupervisorState
		if supervisorState == "" {
			supervisorState = db.HostQueueSupervisorUnknown
		}
		row := hostAgentStatusRow{
			Host:                      host.Name,
			DesiredVersion:            desired.version,
			DeployedVersion:           observation.DeployedVersion,
			DeployedObservedAt:        observation.DeployedObservedAt,
			RunningVersion:            observation.RunningVersion,
			QueueProtocolVersion:      observation.QueueProtocolVersion,
			RunningObservedAt:         observation.RunningObservedAt,
			DeployTargetVersion:       observation.DeployTargetVersion,
			DeployAttempts:            observation.DeployAttempts,
			DeployLastAttemptAt:       observation.DeployLastAttemptAt,
			DeployLastError:           observation.DeployLastError,
			DeployFailedAt:            observation.DeployFailedAt,
			DeployNextRetryAt:         observation.DeployNextRetryAt,
			QueueSupervisorState:      supervisorState,
			QueueSupervisorObservedAt: observation.QueueSupervisorObservedAt,
			QueueSupervisorDetail:     formatQueueSupervisorDetail(observation.QueueSupervisorState, observation.QueueSupervisorObservedAt, observation.QueueSupervisorDetail, now),
		}
		if desired.err != nil {
			row.DesiredError = desired.err.Error()
		}
		row.Status, row.Reason = classifyHostAgentStatus(row, now)
		row.LocalSource, row.LocalSourceReason = classifyHostLocalSource(row)
		rows = append(rows, row)
	}
	return rows
}

// classifyHostAgentStatus answers a question about the HOST: is the agent it is
// running the one that was deployed to it, and was that observed recently
// enough to believe. It deliberately does not consult DesiredVersion, which is
// computed from whichever checkout the command runs in — folding that in made
// the verdict depend on the caller's working tree, so the same host read
// `current` from one worktree and `stale` from another, and a check comparing
// running against desired could be satisfied by desired moving rather than by
// the runner adopting anything.
func classifyHostAgentStatus(row hostAgentStatusRow, now time.Time) (string, string) {
	if row.RunningObservedAt == 0 {
		return "unknown", "runner identity has not been observed"
	}
	runningAge := now.Sub(time.Unix(row.RunningObservedAt, 0))
	if runningAge < 0 {
		return "stale-observation", "runner observation timestamp is in the future"
	}
	if runningAge > hostAgentRuntimeFreshness {
		return "stale-observation", fmt.Sprintf("runner identity was observed %s ago", formatAgentObservationAge(runningAge))
	}
	if row.RunningVersion == "" {
		return "stale", "runner does not publish an agent version"
	}
	if row.QueueProtocolVersion < opsqueue.QueueProtocolVersion {
		return "stale", fmt.Sprintf("runner protocol %d is older than required version %d", row.QueueProtocolVersion, opsqueue.QueueProtocolVersion)
	}
	if row.DeployedVersion == "" {
		return "unknown", "deployed binary has not been verified"
	}
	if row.RunningVersion != row.DeployedVersion {
		return "stale", "runner is executing a different build than the one deployed"
	}
	return "current", "the runner is executing the deployed build"
}

// classifyHostLocalSource answers a question about THIS CHECKOUT: would
// deploying from here change the host. A `differs` verdict says the tree is out
// of step, not that the deployment is broken.
func classifyHostLocalSource(row hostAgentStatusRow) (string, string) {
	if row.DesiredError != "" {
		return "unknown", "desired agent version unavailable: " + row.DesiredError
	}
	if row.DesiredVersion == "" {
		return "unknown", "desired agent version is unavailable"
	}
	// Compare against whatever of the host is actually known. When the
	// deployed binary was never verified, the running identity still tells us
	// what is on the host, and a checkout that disagrees with it would still
	// change the host — losing that to "unknown" would discard a signal we
	// have.
	onHost, source := row.DeployedVersion, "deployed"
	if onHost == "" {
		onHost, source = row.RunningVersion, "running"
	}
	if onHost == "" {
		return "unknown", "nothing has been observed on the host to compare against"
	}
	if agentdeploy.AgentVersionKindOf(row.DesiredVersion) == agentdeploy.AgentVersionRevisionFallback &&
		agentdeploy.AgentVersionKindOf(onHost) == agentdeploy.AgentVersionSourceHash {
		return "unknown", "revision fallback cannot be compared with a source-hash build"
	}
	if row.DesiredVersion != onHost {
		return "differs", fmt.Sprintf("this checkout would deploy a different build than the %s one", source)
	}
	return "matches", fmt.Sprintf("this checkout matches the %s build", source)
}

func formatQueueSupervisorDetail(state string, observedAt int64, detail string, now time.Time) string {
	if state == "" {
		return "boot supervisor unknown (not observed)"
	}
	label := "boot supervisor unknown"
	switch state {
	case db.HostQueueSupervisorLoadedCurrent:
		label = "boot supervisor loaded-current"
	case db.HostQueueSupervisorLoadedOutdated:
		label = "boot supervisor loaded-outdated"
	case db.HostQueueSupervisorNotInstalled:
		label = "boot supervisor not installed"
	case db.HostQueueSupervisorNeedsGUI:
		label = "boot supervisor needs an auto-login GUI session for " + detail
	case db.HostQueueSupervisorUnknown:
		label = "boot supervisor unknown"
	}
	if observedAt > 0 {
		label += " (observed " + formatAgentObservationAge(now.Sub(time.Unix(observedAt, 0))) + " ago)"
	}
	return label
}

func writeHostAgentStatusJSON(w io.Writer, rows []hostAgentStatusRow, now time.Time) error {
	encoder := json.NewEncoder(w)
	encoder.SetIndent("", "  ")
	return encoder.Encode(hostAgentStatusDocument{
		SchemaVersion: hostAgentStatusSchemaVersion,
		GeneratedAt:   now.Unix(),
		Hosts:         rows,
	})
}

func writeHostAgentStatusTable(w io.Writer, rows []hostAgentStatusRow, now time.Time) error {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "HOST\tSTATUS\tLOCAL SOURCE\tDESIRED\tDEPLOYED\tDEPLOYED AGE\tRUNNING\tPROTOCOL\tRUNNING AGE\tDEPLOY RETRY\tDETAIL")
	for _, row := range rows {
		protocol := "-"
		if row.RunningObservedAt > 0 {
			protocol = fmt.Sprintf("%d", row.QueueProtocolVersion)
		}
		detail := row.Reason
		// Only the surprising case earns column width: a checkout that would
		// deploy something else is the reading a caller is most likely to
		// misattribute to the host.
		if row.LocalSource == "differs" {
			detail = row.Reason + "; " + row.LocalSourceReason
		}
		if row.QueueSupervisorDetail != "" {
			if detail != "" {
				detail += "; "
			}
			detail += row.QueueSupervisorDetail
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n",
			row.Host, row.Status, row.LocalSource, row.DesiredVersion,
			versionOrUnknown(row.DeployedVersion), agentObservationAge(row.DeployedObservedAt, now),
			versionOrUnknown(row.RunningVersion), protocol,
			agentObservationAge(row.RunningObservedAt, now), formatAgentDeployRetry(row, now), detail)
	}
	return tw.Flush()
}

func versionOrUnknown(version string) string {
	if version == "" {
		return "unknown"
	}
	return version
}

func agentObservationAge(observedAt int64, now time.Time) string {
	if observedAt == 0 {
		return "never"
	}
	return formatAgentObservationAge(now.Sub(time.Unix(observedAt, 0)))
}

func formatAgentObservationAge(age time.Duration) string {
	if age < 0 {
		return "in the future"
	}
	return age.Round(time.Second).String()
}

func formatAgentDeployRetry(row hostAgentStatusRow, now time.Time) string {
	if row.DeployLastError == "" {
		return "-"
	}
	if row.DeployNextRetryAt == 0 {
		return "retry due"
	}
	next := time.Unix(row.DeployNextRetryAt, 0)
	if !next.After(now) {
		return "retry due"
	}
	return "retry in " + formatAgentObservationAge(next.Sub(now))
}
