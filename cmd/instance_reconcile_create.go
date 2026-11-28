package cmd

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/spf13/cobra"
)

var instanceReconcileCreateApply, instanceReconcileCreateJSON bool
var instanceReconcileCreateAckAbsent bool
var instanceReconcileCreateFinalizeAbsent bool
var instanceReconcileCreateAttemptID int64
var instanceReconcileCreateCloudClientForProvider = cloudClientForDBInstance

const canonicalCreateAttemptEvidenceSource = "canonical_create_attempts"

var instanceReconcileCreateCmd = &cobra.Command{
	Use: "reconcile-create <instance-id>", Short: "Reconcile exact provider custody after a failed create or a launch that lost its create identity",
	Args: usageArgs(cobra.ExactArgs(1)), RunE: runInstanceReconcileCreate,
}

func init() {
	instanceCmd.AddCommand(instanceReconcileCreateCmd)
	instanceReconcileCreateCmd.Flags().BoolVar(&instanceReconcileCreateApply, "apply", false, "Apply only the guarded custody reconciliation")
	instanceReconcileCreateCmd.Flags().BoolVar(&instanceReconcileCreateJSON, "json", false, "Emit versioned JSON custody evidence")
	instanceReconcileCreateCmd.Flags().BoolVar(&instanceReconcileCreateAckAbsent, "ack-absent", false, "Acknowledge one already-absent canonical allocation without changing launch or job state")
	instanceReconcileCreateCmd.Flags().BoolVar(&instanceReconcileCreateFinalizeAbsent, "finalize-absent", false, "Fail an unstarted launch from acknowledged absence and release its pending original jobs for normal retry")
	instanceReconcileCreateCmd.MarkFlagsMutuallyExclusive("ack-absent", "finalize-absent")
	instanceReconcileCreateCmd.Flags().Int64Var(&instanceReconcileCreateAttemptID, "create-attempt", 0, "Exact canonical create-attempt ID required with --ack-absent or --finalize-absent")
}

type createCustodyJSON struct {
	APIVersion         string                     `json:"api_version"`
	LaunchID           string                     `json:"launch_id"`
	Resource           string                     `json:"resource"`
	ApplyRequested     bool                       `json:"apply_requested"`
	Applied            bool                       `json:"applied"`
	Detail             string                     `json:"detail"`
	ProviderInstanceID string                     `json:"provider_instance_id"`
	Evidence           []createCustodyAttemptJSON `json:"create_attempts"`
	Error              string                     `json:"error,omitempty"`
}

type createCustodyAttemptJSON struct {
	ID                 int64  `json:"id"`
	Provider           string `json:"provider"`
	Label              string `json:"label"`
	ProviderInstanceID string `json:"provider_instance_id"`
	State              string `json:"state"`
	LastError          string `json:"last_error"`
	CreatedAt          string `json:"created_at"`
	DispatchedAt       string `json:"dispatched_at"`
	DestroySucceededAt string `json:"destroy_succeeded_at"`
	AbsentObservedAt   string `json:"absent_observed_at"`
}

func runInstanceReconcileCreate(cmd *cobra.Command, args []string) error {
	explicitAbsenceMode := instanceReconcileCreateAckAbsent || instanceReconcileCreateFinalizeAbsent
	if explicitAbsenceMode && instanceReconcileCreateAttemptID <= 0 {
		return fmt.Errorf("--ack-absent and --finalize-absent require a positive --create-attempt")
	}
	if !explicitAbsenceMode && cmd.Flags().Changed("create-attempt") {
		return fmt.Errorf("--create-attempt requires --ack-absent or --finalize-absent")
	}
	id, err := ids.ParseInstanceID(args[0])
	if err != nil || id <= 0 {
		if err == nil {
			err = fmt.Errorf("instance ID must be positive")
		}
		return fmt.Errorf("invalid instance ID %q: %w", args[0], err)
	}
	var database *sql.DB
	if instanceReconcileCreateApply {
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
	if launch == nil {
		return fmt.Errorf("instance %s not found", ids.FormatInstanceID(id))
	}
	attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: id})
	if err != nil {
		return fmt.Errorf("list exact create evidence for %s: %w", ids.FormatInstanceID(id), err)
	}
	clients := createCustodyClients(launch, attempts, instanceReconcileCreateCloudClientForProvider)
	var report campaign.FailedCreateCustodyReport
	var reconcileErr error
	if instanceReconcileCreateAckAbsent {
		report, reconcileErr = campaign.AcknowledgeAbsentCreateAllocation(cmd.Context(), database, clients, id, instanceReconcileCreateAttemptID, instanceReconcileCreateApply)
	} else if instanceReconcileCreateFinalizeAbsent {
		report, reconcileErr = campaign.FinalizeAbsentCreateAllocation(cmd.Context(), database, clients, id, instanceReconcileCreateAttemptID, instanceReconcileCreateApply)
	} else {
		report, reconcileErr = campaign.ReconcileFailedCreateCustody(cmd.Context(), database, clients, id, instanceReconcileCreateApply)
	}
	resultErr := createCustodyResultError(id, launch.Status == db.LaunchStatusFailed, instanceReconcileCreateApply, report, reconcileErr)

	if instanceReconcileCreateJSON {
		writeErr := writeCreateCustodyJSONResult(cmd.OutOrStdout(), report, instanceReconcileCreateApply, resultErr)
		if writeErr != nil {
			return errors.Join(resultErr, fmt.Errorf("write create-custody JSON: %w", writeErr))
		}
		return resultErr
	}
	writeCreateCustodyText(cmd.OutOrStdout(), report, instanceReconcileCreateApply, resultErr)
	return resultErr
}

// createCustodyClients constructs clients only for providers named by this
// launch or its canonical attempts. A missing client is deliberately retained
// as missing evidence for the core reconciliation guard, not replaced by a
// different provider or skipped as though the allocation did not exist.
func createCustodyClients(launch *db.Launch, attempts []*db.RentalCreateAttempt, clientForProvider func(string) cloud.Client) []cloud.Client {
	providers := map[string]bool{}
	if launch != nil && launch.Provider != "" {
		providers[launch.Provider] = true
	}
	for _, attempt := range attempts {
		if attempt != nil && attempt.Provider != "" {
			providers[attempt.Provider] = true
		}
	}
	names := make([]string, 0, len(providers))
	for provider := range providers {
		names = append(names, provider)
	}
	sort.Strings(names)
	clients := make([]cloud.Client, 0, len(names))
	for _, provider := range names {
		if client := clientForProvider(provider); client != nil {
			clients = append(clients, client)
		}
	}
	return clients
}

// createCustodyResultError classifies the consumer-visible outcome. A terminal
// failed launch settles only when its allocation is proven gone. Launching
// identity recovery completes by binding positive presence; explicit absence
// acknowledgment completes by settling only the canonical allocation receipt.
func createCustodyResultError(id int64, terminalFailed, apply bool, report campaign.FailedCreateCustodyReport, reconcileErr error) error {
	if reconcileErr != nil {
		return fmt.Errorf("reconcile create custody for %s: %w", ids.FormatInstanceID(id), reconcileErr)
	}
	if report.Resource != "gone" && report.Resource != "remaining" {
		detail := report.Detail
		if detail == "" {
			detail = "custody remains unknown"
		}
		return fmt.Errorf("reconcile create custody for %s: %s", ids.FormatInstanceID(id), detail)
	}
	if apply && !report.Applied {
		detail := report.Detail
		if detail == "" {
			detail = "apply was refused or did not persist the reconciliation"
		}
		return fmt.Errorf("apply create custody for %s: %s", ids.FormatInstanceID(id), detail)
	}
	if terminalFailed && apply && report.Resource != "gone" {
		return fmt.Errorf("apply create custody for %s: resource=%s applied=%t; allocation was not proven gone", ids.FormatInstanceID(id), report.Resource, report.Applied)
	}
	return nil
}

func writeCreateCustodyText(out io.Writer, report campaign.FailedCreateCustodyReport, requested bool, resultErr error) {
	fmt.Fprintf(out, "Instance %s failed-create custody: resource=%s apply_requested=%t applied=%t\n", ids.FormatInstanceID(report.LaunchID), report.Resource, requested, report.Applied)
	fmt.Fprintf(out, "Provider instance: %s\nDetail: %s\nCreate-attempt evidence: %d record(s)\n", lifecycleValue(report.ProviderInstanceID), report.Detail, len(report.CreateAttempts))
	writeCreateCustodyAttemptsText(out, report.CreateAttempts)
	if resultErr != nil {
		fmt.Fprintf(out, "Error: %s\n", resultErr)
	}
}

func writeCreateCustodyAttemptsText(out io.Writer, attempts []*db.RentalCreateAttempt) {
	for _, attempt := range createCustodyEvidenceJSON(attempts) {
		fmt.Fprintf(out, "Create attempt %d: provider=%s provider_instance_id=%s label=%s state=%s created_at=%s dispatched_at=%s destroy_succeeded_at=%s absent_observed_at=%s\n",
			attempt.ID, lifecycleValue(attempt.Provider), lifecycleValue(attempt.ProviderInstanceID), lifecycleValue(attempt.Label), lifecycleValue(attempt.State),
			lifecycleValue(attempt.CreatedAt), lifecycleValue(attempt.DispatchedAt), lifecycleValue(attempt.DestroySucceededAt), lifecycleValue(attempt.AbsentObservedAt))
	}
}

func writeCreateCustodyJSONResult(out io.Writer, report campaign.FailedCreateCustodyReport, requested bool, resultErr error) error {
	value := createCustodyJSON{
		APIVersion:         "weft.instance.create-custody.v1",
		LaunchID:           ids.FormatInstanceID(report.LaunchID),
		Resource:           report.Resource,
		ApplyRequested:     requested,
		Applied:            report.Applied,
		Detail:             report.Detail,
		ProviderInstanceID: report.ProviderInstanceID,
		Evidence:           createCustodyEvidenceJSON(report.CreateAttempts),
	}
	if resultErr != nil {
		value.Error = resultErr.Error()
	}
	return json.NewEncoder(out).Encode(value)
}

func createCustodyEvidenceJSON(attempts []*db.RentalCreateAttempt) []createCustodyAttemptJSON {
	evidence := make([]createCustodyAttemptJSON, 0, len(attempts))
	for _, attempt := range attempts {
		if attempt == nil {
			continue
		}
		evidence = append(evidence, createCustodyAttemptJSON{
			ID:                 attempt.ID,
			Provider:           attempt.Provider,
			Label:              attempt.Label,
			ProviderInstanceID: attempt.ProviderInstanceID,
			State:              attempt.State,
			LastError:          attempt.LastError,
			CreatedAt:          formatCustodyTime(attempt.CreatedAt),
			DispatchedAt:       formatCustodyTime(attempt.DispatchedAt),
			DestroySucceededAt: formatCustodyTime(attempt.DestroySucceededAt),
			AbsentObservedAt:   formatCustodyTime(attempt.AbsentObservedAt),
		})
	}
	return evidence
}

func formatCustodyTime(value time.Time) string {
	if value.IsZero() {
		return ""
	}
	return value.UTC().Format(time.RFC3339Nano)
}
