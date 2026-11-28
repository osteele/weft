package cmd

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

const jobFenceAPIVersion = "weft.job.fence.v1"

var jobFenceIdempotencyKey string

type jobFenceResult struct {
	APIVersion     string                      `json:"api_version"`
	IdempotencyKey string                      `json:"idempotency_key"`
	Fenced         bool                        `json:"fenced"`
	Receipt        *runSubmissionReceipt       `json:"receipt,omitempty"`
	Intake         *pendingRunSubmissionRecord `json:"intake,omitempty"`
}

var jobFenceCmd = &cobra.Command{
	Use:   "fence --idempotency-key KEY",
	Short: "Find or permanently fence an idempotency key",
	Args:  usageArgs(cobra.NoArgs),
	RunE:  runJobFence,
}

func init() {
	jobFenceCmd.Flags().StringVar(&jobFenceIdempotencyKey, "idempotency-key", "", "Key to find or permanently fence")
	_ = jobFenceCmd.MarkFlagRequired("idempotency-key")
	jobFenceCmd.Flags().Bool("json", false, "Print JSON (the default and only output format; accepted for consistency)")
}

func runJobFence(cmd *cobra.Command, args []string) error {
	key := strings.TrimSpace(jobFenceIdempotencyKey)
	if key == "" || len(key) > 200 || strings.ContainsAny(key, "\r\n") {
		return usageErrorf("--idempotency-key must be non-empty, at most 200 characters, and contain no newlines")
	}
	intake := readPendingRunSubmissionBestEffort(idempotencySubmitToken(key))
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	tx, err := database.Begin()
	if err != nil {
		return fmt.Errorf("begin fence transaction: %w", err)
	}
	committed := false
	defer func() {
		if !committed {
			_ = tx.Rollback()
		}
	}()
	jobID, found, err := db.FenceSubmitToken(tx, idempotencySubmitToken(key), time.Now())
	if err != nil {
		return fmt.Errorf("fence idempotency key: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit fence transaction: %w", err)
	}
	committed = true
	result := jobFenceResult{APIVersion: jobFenceAPIVersion, IdempotencyKey: key, Fenced: !found, Intake: intake}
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
		result.Receipt = &receipt
	}
	return json.NewEncoder(cmd.OutOrStdout()).Encode(result)
}
