package cmd

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

const jobLookupAPIVersion = "weft.job.lookup.v1"

// jobLookupResult answers whether a submission recorded under an idempotency
// key or a preprinted submit token exists. Found and not-found are both
// confirmed answers; the found and fenced states are read from the ledger in
// one snapshot, so an admission landing concurrently can never be split across
// two queries into a stale "absent and unfenced" verdict, and a lookup that
// could not read the ledger exits nonzero and prints no result, so a caller
// never mistakes "could not look" for "not there".
type jobLookupResult struct {
	APIVersion     string                      `json:"api_version"`
	IdempotencyKey string                      `json:"idempotency_key,omitempty"`
	SubmitToken    string                      `json:"submit_token,omitempty"`
	Found          bool                        `json:"found"`
	Fenced         bool                        `json:"fenced"`
	Receipt        *runSubmissionReceipt       `json:"receipt,omitempty"`
	Intake         *pendingRunSubmissionRecord `json:"intake,omitempty"`
}

// idempotencySubmitToken is the stored submit token for a caller's
// idempotency key. `weft run` records it and `weft job lookup` searches for
// it, so both must derive it here.
func idempotencySubmitToken(key string) string {
	return "external:" + key
}

var jobLookupIdempotencyKey string
var jobLookupSubmitToken string

var jobLookupCmd = &cobra.Command{
	Use:   "lookup --idempotency-key KEY | --submit-token TOKEN",
	Short: "Find the job a `weft run` submission recorded",
	Long: `Report whether a submission was recorded, and if so its receipt, as JSON
(` + jobLookupAPIVersion + `).

Pass ` + "`--idempotency-key KEY`" + ` to reconcile a keyed ` + "`weft run --idempotency-key`" + `
submission. Pass ` + "`--submit-token TOKEN`" + ` to reconcile an unkeyed ` + "`weft run`" + ` from
the submission identity it preprinted before admitting anything: a client
interrupted between "submitting" and the acknowledged job ID leaves that
identity on stderr and in a pending-submission record under the state
directory, and the token maps to the job the ledger bound it to. Keyed lookups
include the durable intake phase (received, capturing_payload, admitted,
rejected with its reason code, or unknown when the local record is unreadable)
and admitted job ID when available. This local record is advisory; an unreadable
record does not change the ledger result.

The lookup reads the ledger and its local intake record; it never resubmits or
replays the original
submission, and an absent token never asserts that the original was rejected —
absence is conclusive only once no ` + "`weft run`" + ` with that identity is still
running. The receipt is the one a deduplicated ` + "`weft run --json`" + ` returns.
"found": false together with "fenced": true is final; no future submission can
be accepted. A lookup that cannot read the ledger exits nonzero and prints
nothing on stdout.

Examples:
  weft job lookup --idempotency-key 6011eeabc774406ca10f454716aa0b63
  weft job lookup --submit-token run-1d2c3a90-6b1e-4f0e-9f8a-5f3b2c1d0e9f`,
	Args: usageArgs(cobra.NoArgs),
	RunE: runJobLookup,
}

func init() {
	jobLookupCmd.Flags().StringVar(&jobLookupIdempotencyKey, "idempotency-key", "", "Key passed to `weft run --idempotency-key`")
	jobLookupCmd.Flags().StringVar(&jobLookupSubmitToken, "submit-token", "", "Submission identity preprinted by an unkeyed `weft run`")
	jobLookupCmd.Flags().Bool("json", false, "Print JSON (the default and only output format; accepted for consistency)")
}

func runJobLookup(cmd *cobra.Command, args []string) error {
	key := strings.TrimSpace(jobLookupIdempotencyKey)
	token := strings.TrimSpace(jobLookupSubmitToken)
	if (key == "") == (token == "") {
		return usageErrorf("specify exactly one of --idempotency-key or --submit-token")
	}
	lookupToken := token
	if key != "" {
		lookupToken = idempotencySubmitToken(key)
	}
	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	result := jobLookupResult{APIVersion: jobLookupAPIVersion, IdempotencyKey: key, SubmitToken: token}
	state, err := db.LookupSubmitTokenState(database, lookupToken)
	if err != nil {
		return fmt.Errorf("look up idempotency key: %w", err)
	}
	// Only keyed submissions record intake phases; an unkeyed record has none.
	if key != "" {
		result.Intake = readPendingRunSubmissionBestEffort(lookupToken)
	}
	switch {
	case state.Found:
		job, err := db.GetJobByID(database, state.JobID)
		if err != nil {
			return fmt.Errorf("read job %d: %w", state.JobID, err)
		}
		if job == nil {
			return fmt.Errorf("job %d disappeared during idempotency lookup; submission status unknown", state.JobID)
		}
		receipt, err := runReceiptForJob(database, job, "deduplicated", false, true, key)
		if err != nil {
			return err
		}
		receipt.APIVersion = runReceiptAPIVersion
		result.Found = true
		result.Receipt = &receipt
	case state.Fenced:
		result.Fenced = true
	}
	return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
}
