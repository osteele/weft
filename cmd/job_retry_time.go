package cmd

import (
	"encoding/json"
	"fmt"

	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

func newJobAuthorizeRetryTimeCmd() *cobra.Command {
	var attemptID int64
	var reason string
	command := &cobra.Command{
		Use:   "authorize-retry-time <job-id> [--attempt <attempt-id> --reason <reason>]",
		Short: "Authorize one queued attempt past its historical retry-time gate",
		Long: `Authorize only the named current, unstarted and unplaced queued attempt
past the historical retry-time gate. Obtain its numeric attempt ID with
weft job inspect JOB --json. The grant expires when placement creates a
successor attempt; it does not authorize another execution after a failure.

Without authorization flags, prints the job's authorization history as JSON.
This command preserves prior attempts and all source, resource, spend,
attempt-count and runtime limits. It does not restart, place or launch work.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			ids, err := ParseJobIDs(args)
			if err != nil {
				return err
			}
			database, err := db.OpenForReading()
			if err != nil {
				return err
			}
			defer database.Close()
			if !cmd.Flags().Changed("attempt") && !cmd.Flags().Changed("reason") {
				entries, err := db.ListRetryTimeAuthorizations(database, ids[0])
				if err != nil {
					return err
				}
				return json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
					APIVersion string                      `json:"api_version"`
					Entries    []db.RetryTimeAuthorization `json:"authorizations"`
				}{"weft.job.retry_time_authorizations.v1", entries})
			}
			if err := db.AuthorizeRetryTime(database, ids[0], attemptID, reason); err != nil {
				return err
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Authorized historical retry time for wj%d attempt %d only; all other limits unchanged.\n", ids[0], attemptID)
			return nil
		},
	}
	command.Flags().Int64Var(&attemptID, "attempt", 0, "Expected current queued attempt ID (required)")
	command.Flags().StringVar(&reason, "reason", "", "Operator authorization or decision reference (required)")
	return command
}

func init() {
	jobCmd.AddCommand(newJobAuthorizeRetryTimeCmd())
}
