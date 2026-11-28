package db

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/osteele/weft/internal/jobspend"
	"os"
	"path/filepath"
	"strconv"
	"strings"
)

// KillReasonUserKill is the kill_reason recorded in a job's completion record
// when weft itself stopped the job in response to a user kill or cancel
// (runner.KillReasonUserKill aliases this value; runner imports db, not the
// reverse). A completion carrying this reason confirms the user's stop rather
// than reporting a self-failure, so completion ingestion preserves the user's
// killed/canceled status instead of recording failed.
const KillReasonUserKill = "user_kill"

// CloudJobResult is terminal evidence parsed from a downloaded attempt result.
type CloudJobResult struct {
	ExitCode      *int
	RunID         int64
	StartTimeUnix int64
	EndTimeUnix   int64
	FailureReason string
	KillReason    string
	Semantic      *CompletionSemanticOutcome
}

// ParseCloudJobResult reads the process result and any declared worker outcome
// from a downloaded R2 results directory.
func ParseCloudJobResult(tmpDir, jobIDStr string) CloudJobResult {
	var result CloudJobResult
	completionPath := filepath.Join(tmpDir, jobIDStr+".completion.json")
	if data, err := os.ReadFile(completionPath); err == nil {
		var rec struct {
			ExitCode      *int                       `json:"exit_code"`
			RunID         int64                      `json:"run_id"`
			StartTime     int64                      `json:"start_time"`
			EndTime       int64                      `json:"end_time"`
			FailureReason string                     `json:"failure_reason"`
			KillReason    string                     `json:"kill_reason"`
			Semantic      *CompletionSemanticOutcome `json:"worker_result"`
		}
		if json.Unmarshal(data, &rec) == nil && rec.ExitCode != nil {
			result.ExitCode = rec.ExitCode
			result.RunID, result.StartTimeUnix, result.EndTimeUnix = rec.RunID, rec.StartTime, rec.EndTime
			result.FailureReason, result.KillReason, result.Semantic = rec.FailureReason, rec.KillReason, rec.Semantic
			return result
		}
	}
	if data, err := os.ReadFile(filepath.Join(tmpDir, jobIDStr+".status")); err == nil {
		var code int
		if _, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &code); err == nil {
			result.ExitCode = &code
			return result
		}
	}
	if data, err := os.ReadFile(filepath.Join(tmpDir, "exit_code")); err == nil {
		code, err := strconv.Atoi(strings.TrimSpace(string(data)))
		if err == nil {
			endTimeBytes, _ := os.ReadFile(filepath.Join(tmpDir, "end_time"))
			result.ExitCode = &code
			result.EndTimeUnix, _ = strconv.ParseInt(strings.TrimSpace(string(endTimeBytes)), 10, 64)
			return result
		}
	}
	return result
}

// IngestCloudJobPublicationReport imports a report embedded in the attempt's
// completion record. Missing completion files and pre-publication completion
// records are normal and return (false, nil).
func IngestCloudJobPublicationReport(database *sql.DB, tmpDir, jobIDStr string, jobID, attemptID int64) (bool, error) {
	completionPath := filepath.Join(tmpDir, jobIDStr+".completion.json")
	data, err := os.ReadFile(completionPath)
	if errors.Is(err, os.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	var accounting struct {
		RentalSpend *jobspend.Receipt `json:"rental_spend"`
	}
	if err := json.Unmarshal(data, &accounting); err != nil {
		return false, err
	}
	if err := RecordJobRentalReceipt(database, jobID, attemptID, accounting.RentalSpend); err != nil {
		return false, err
	}
	updated, err := IngestAttemptPublicationReport(database, data, jobID, attemptID)
	if err != nil && strings.Contains(err.Error(), "publication report is absent") {
		state, ok := publicationStateFromCompletionUploads(data, jobID, attemptID)
		if !ok {
			return false, nil
		}
		return UpsertAttemptPublicationState(database, state)
	}
	return updated, err
}

// publicationStateFromCompletionUploads preserves the positive publication
// evidence written by agents that predate the standalone publication report.
// An `ok` output summary proves the required artifact upload phase completed;
// paired `ok` output and results summaries prove the legacy drain completed.
// Missing or non-ok summaries remain unknown rather than being inferred from
// execution success or from the existence of an individual artifact object.
func publicationStateFromCompletionUploads(data []byte, jobID, attemptID int64) (*AttemptPublicationState, bool) {
	type uploadSummary struct {
		Status          string `json:"status"`
		CompletedAtUnix int64  `json:"completed_at_unix"`
	}
	var completion struct {
		EndTime       int64          `json:"end_time"`
		OutputUpload  *uploadSummary `json:"output_upload"`
		ResultsUpload *uploadSummary `json:"results_upload"`
	}
	if json.Unmarshal(data, &completion) != nil || completion.OutputUpload == nil || completion.OutputUpload.Status != "ok" {
		return nil, false
	}

	observedAt := max(completion.EndTime, completion.OutputUpload.CompletedAtUnix)
	if completion.ResultsUpload != nil {
		observedAt = max(observedAt, completion.ResultsUpload.CompletedAtUnix)
	}
	if observedAt <= 0 {
		return nil, false
	}

	state := &AttemptPublicationState{
		AttemptID:                attemptID,
		JobID:                    jobID,
		Sequence:                 1,
		ObservedAt:               observedAt,
		ExecutionState:           PublicationExecutionComplete,
		RequiredArtifactsState:   PublicationStateReady,
		RequiredArtifactsReadyAt: publicationInt64Ptr(completion.OutputUpload.CompletedAtUnix),
		DrainState:               PublicationStateUnknown,
		UnknownReason:            "standalone publication report was not observed",
		Detail:                   "artifact readiness derived from completion upload summaries",
	}
	if completion.EndTime > 0 {
		state.ExecutionCompletedAt = publicationInt64Ptr(completion.EndTime)
	}
	if completion.ResultsUpload != nil && completion.ResultsUpload.Status == "ok" {
		state.DrainState = PublicationStateReady
		state.DrainCompletedAt = publicationInt64Ptr(max(
			completion.OutputUpload.CompletedAtUnix,
			completion.ResultsUpload.CompletedAtUnix,
		))
		state.UnknownReason = ""
		state.Detail = "publication readiness derived from completion upload summaries"
	}
	return state, true
}

func publicationInt64Ptr(value int64) *int64 {
	if value <= 0 {
		return nil
	}
	return &value
}
