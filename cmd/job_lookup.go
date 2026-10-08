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
// key exists. Found and not-found are both confirmed answers; a lookup that
// could not read the ledger exits nonzero and prints no result, so a caller
// never mistakes "could not look" for "not there".
type jobLookupResult struct {
	APIVersion     string                `json:"api_version"`
	IdempotencyKey string                `json:"idempotency_key"`
	Found          bool                  `json:"found"`
	Fenced         bool                  `json:"fenced"`
	Receipt        *runSubmissionReceipt `json:"receipt,omitempty"`
}

// idempotencySubmitToken is the stored submit token for a caller's
// idempotency key. `weft run` records it and `weft job lookup` searches for
// it, so both must derive it here.
func idempotencySubmitToken(key string) string {
	return "external:" + key
}

var jobLookupIdempotencyKey string

var jobLookupCmd = &cobra.Command{
	Use:   "lookup --idempotency-key KEY",
	Short: "Find the job a `weft run --idempotency-key` submission recorded",
	Long: `Report whether a submission made with ` + "`weft run --idempotency-key KEY`" + `
was recorded, and if so its receipt, as JSON (` + jobLookupAPIVersion + `).

The receipt is the one a deduplicated ` + "`weft run --json`" + ` returns. "found": false is
conclusive only once no ` + "`weft run`" + ` with that key is still running: a submission
in flight may not have recorded its job yet. "found": false together with
"fenced": true is final; no future submission can be accepted. A lookup that
cannot read the ledger exits nonzero and prints nothing on stdout.

Examples:
  weft job lookup --idempotency-key 6011eeabc774406ca10f454716aa0b63`,
	Args: usageArgs(cobra.NoArgs),
	RunE: runJobLookup,
}

func init() {
	jobLookupCmd.Flags().StringVar(&jobLookupIdempotencyKey, "idempotency-key", "", "Key passed to `weft run --idempotency-key`")
	_ = jobLookupCmd.MarkFlagRequired("idempotency-key")
	jobLookupCmd.Flags().Bool("json", false, "Print JSON (the default and only output format; accepted for consistency)")
}

func runJobLookup(cmd *cobra.Command, args []string) error {
	key := strings.TrimSpace(jobLookupIdempotencyKey)
	if key == "" {
		return usageErrorf("--idempotency-key must not be empty")
	}
	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	result := jobLookupResult{APIVersion: jobLookupAPIVersion, IdempotencyKey: key}
	jobID, found, err := db.FindJobIDBySubmitToken(database, idempotencySubmitToken(key))
	if err != nil {
		return fmt.Errorf("look up idempotency key: %w", err)
	}
	if !found {
		result.Fenced, err = db.IsSubmitTokenFenced(database, idempotencySubmitToken(key))
		if err != nil {
			return fmt.Errorf("check idempotency key fence: %w", err)
		}
	}
	if found {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return fmt.Errorf("read job %d: %w", jobID, err)
		}
		receipt, err := runReceiptForJob(database, job, "deduplicated", false, true, key)
		if err != nil {
			return err
		}
		receipt.APIVersion = runReceiptAPIVersion
		result.Found = true
		result.Receipt = &receipt
	}
	return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
}
