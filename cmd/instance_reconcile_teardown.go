package cmd

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/spf13/cobra"
)

var instanceReconcileTeardownApply, instanceReconcileTeardownJSON bool
var instanceReconcileTeardownCloudClientForProvider = cloudClientForDBInstance

var instanceReconcileTeardownCmd = &cobra.Command{
	Use: "reconcile-teardown <instance-id>", Short: "Reconcile identity for an already completed terminal teardown",
	Args: usageArgs(cobra.ExactArgs(1)), RunE: runInstanceReconcileTeardown,
}

func init() {
	instanceReconcileTeardownCmd.Flags().BoolVar(&instanceReconcileTeardownApply, "apply", false, "Apply the identity-only repair after fresh provider absence")
	instanceReconcileTeardownCmd.Flags().BoolVar(&instanceReconcileTeardownJSON, "json", false, "Emit versioned teardown evidence")
}

type terminalTeardownJSON struct {
	APIVersion         string                        `json:"api_version"`
	LaunchID           string                        `json:"launch_id"`
	Resource           string                        `json:"resource"`
	ApplyRequested     bool                          `json:"apply_requested"`
	Applied            bool                          `json:"applied"`
	Detail             string                        `json:"detail"`
	Provider           string                        `json:"provider,omitempty"`
	ProviderInstanceID string                        `json:"provider_instance_id,omitempty"`
	ObservedAt         string                        `json:"observed_at,omitempty"`
	Attempts           []terminalTeardownAttemptJSON `json:"create_attempts"`
	Error              string                        `json:"error,omitempty"`
}
type terminalTeardownAttemptJSON struct {
	ID                 int64  `json:"id"`
	Provider           string `json:"provider"`
	ProviderInstanceID string `json:"provider_instance_id"`
	Label              string `json:"label"`
	State              string `json:"state"`
	CreatedAt          string `json:"created_at"`
	DispatchedAt       string `json:"dispatched_at"`
	DestroySucceededAt string `json:"destroy_succeeded_at"`
	AbsentObservedAt   string `json:"absent_observed_at"`
}

func runInstanceReconcileTeardown(cmd *cobra.Command, args []string) error {
	id, err := ids.ParseInstanceID(args[0])
	if err != nil || id <= 0 {
		if err == nil {
			err = fmt.Errorf("instance ID must be positive")
		}
		return fmt.Errorf("invalid instance ID %q: %w", args[0], err)
	}
	var database *sql.DB
	if instanceReconcileTeardownApply {
		database, err = db.Open()
	} else {
		database, err = db.OpenForReading()
	}
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	launch, err := db.GetLaunch(database, id)
	if err != nil {
		return fmt.Errorf("get instance %s: %w", ids.FormatInstanceID(id), err)
	}
	var report campaign.TerminalTeardownReport
	var resultErr error
	if launch == nil {
		resultErr = fmt.Errorf("instance %s not found", ids.FormatInstanceID(id))
		report = campaign.TerminalTeardownReport{LaunchID: id, Resource: "unknown", Detail: "launch not found"}
	} else {
		client := instanceReconcileTeardownCloudClientForProvider(launch.Provider)
		clients := []cloud.Client{}
		if client != nil {
			clients = append(clients, client)
		}
		report, resultErr = campaign.ReconcileTerminalTeardown(cmd.Context(), database, clients, id, instanceReconcileTeardownApply)
		if resultErr == nil && (report.Resource != "gone" || (instanceReconcileTeardownApply && !report.Applied)) {
			resultErr = fmt.Errorf("reconcile terminal teardown for %s: %s", ids.FormatInstanceID(id), report.Detail)
		}
	}
	if instanceReconcileTeardownJSON {
		value := terminalTeardownJSON{APIVersion: "weft.instance.terminal-teardown.v1", LaunchID: ids.FormatInstanceID(id), Resource: report.Resource, ApplyRequested: instanceReconcileTeardownApply, Applied: report.Applied, Detail: report.Detail, ProviderInstanceID: report.ProviderInstanceID, Attempts: []terminalTeardownAttemptJSON{}}
		if launch != nil {
			value.Provider = launch.Provider
		}
		for _, a := range report.CreateAttempts {
			if a != nil {
				value.Attempts = append(value.Attempts, terminalTeardownAttemptJSON{ID: a.ID, Provider: a.Provider, ProviderInstanceID: a.ProviderInstanceID, Label: a.Label, State: a.State, CreatedAt: formatCustodyTime(a.CreatedAt), DispatchedAt: formatCustodyTime(a.DispatchedAt), DestroySucceededAt: formatCustodyTime(a.DestroySucceededAt), AbsentObservedAt: formatCustodyTime(a.AbsentObservedAt)})
			}
		}
		if !report.ObservedAt.IsZero() {
			value.ObservedAt = report.ObservedAt.UTC().Format(time.RFC3339Nano)
		}
		if resultErr != nil {
			value.Error = resultErr.Error()
		}
		writeErr := json.NewEncoder(cmd.OutOrStdout()).Encode(value)
		return errors.Join(resultErr, writeErr)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Instance %s terminal teardown: resource=%s apply_requested=%t applied=%t\nProvider instance: %s\nDetail: %s\n", ids.FormatInstanceID(id), report.Resource, instanceReconcileTeardownApply, report.Applied, lifecycleValue(report.ProviderInstanceID), report.Detail)
	if resultErr != nil {
		return resultErr
	}
	return nil
}
