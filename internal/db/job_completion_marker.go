package db

import (
	"encoding/json"
	"fmt"
	"github.com/osteele/weft/internal/jobspend"
	"strconv"
	"strings"
)

const jobCompletionMarkerSchema = "weft.job-attempt-completion/v1"

// CompletionMarker is the authoritative per-attempt terminal summary. Zero
// timestamps mean unknown, not the Unix epoch.
type CompletionMarker struct {
	RentalSpend   *jobspend.Receipt          `json:"rental_spend,omitempty"`
	FailureReason string                     `json:"failure_reason,omitempty"`
	ExitCode      int                        `json:"exit_code"`
	RunID         int64                      `json:"run_id,omitempty"`
	StartTime     int64                      `json:"start_time,omitempty"`
	EndTime       int64                      `json:"end_time,omitempty"`
	KillReason    string                     `json:"kill_reason,omitempty"`
	WorkerResult  *CompletionSemanticOutcome `json:"worker_result"`
}

// EncodeJobCompletionMarker publishes outcome, timing, and stop provenance
// together, independently of diagnostic and artifact uploads.
func EncodeJobCompletionMarker(marker CompletionMarker) ([]byte, error) {
	return json.Marshal(struct {
		Schema string `json:"schema_version"`
		CompletionMarker
	}{jobCompletionMarkerSchema, marker})
}

// ParseJobCompletionMarker accepts versioned markers and legacy integer exits.
// Missing required evidence is an error, never successful completion.
func ParseJobCompletionMarker(data []byte) (CompletionMarker, error) {
	text := strings.TrimSpace(string(data))
	if !strings.HasPrefix(text, "{") {
		code, err := strconv.Atoi(text)
		if err != nil {
			return CompletionMarker{}, fmt.Errorf("parse legacy completion marker: %w", err)
		}
		return CompletionMarker{ExitCode: code}, nil
	}
	var wire struct {
		RentalSpend   *jobspend.Receipt `json:"rental_spend"`
		FailureReason string            `json:"failure_reason"`
		Schema        string            `json:"schema_version"`
		ExitCode      *int              `json:"exit_code"`
		RunID         int64             `json:"run_id"`
		StartTime     int64             `json:"start_time"`
		EndTime       int64             `json:"end_time"`
		KillReason    string            `json:"kill_reason"`
		WorkerResult  json.RawMessage   `json:"worker_result"`
	}
	if err := json.Unmarshal(data, &wire); err != nil {
		return CompletionMarker{}, fmt.Errorf("parse completion marker: %w", err)
	}
	if wire.Schema != jobCompletionMarkerSchema || wire.ExitCode == nil || len(wire.WorkerResult) == 0 {
		return CompletionMarker{}, fmt.Errorf("unsupported or incomplete completion marker")
	}
	var semantic *CompletionSemanticOutcome
	if err := json.Unmarshal(wire.WorkerResult, &semantic); err != nil {
		return CompletionMarker{}, fmt.Errorf("parse completion marker worker result: %w", err)
	}
	return CompletionMarker{RentalSpend: wire.RentalSpend, FailureReason: wire.FailureReason, ExitCode: *wire.ExitCode, RunID: wire.RunID, StartTime: wire.StartTime, EndTime: wire.EndTime, KillReason: wire.KillReason, WorkerResult: semantic}, nil
}
