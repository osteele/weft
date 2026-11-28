package main

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
)

func runQueueSourceInspect(args []string, output io.Writer) error {
	if len(args) != 1 {
		return fmt.Errorf("expected one numeric job ID")
	}
	jobID, err := strconv.ParseInt(args[0], 10, 64)
	if err != nil || jobID <= 0 {
		return fmt.Errorf("invalid job ID %q", args[0])
	}
	cfg := runner.DefaultConfig()
	data, err := os.ReadFile(filepath.Join(cfg.QueueDir, opsqueue.StateFileName()))
	if err != nil {
		return fmt.Errorf("read receiver state: %w", err)
	}
	var state opsqueue.RunnerState
	if err := json.Unmarshal(data, &state); err != nil {
		return fmt.Errorf("decode receiver state: %w", err)
	}
	view := opsqueue.QueuedSourceObservation{
		APIVersion:           opsqueue.QueuedSourceObservationVersion,
		JobID:                jobID,
		ObservedAt:           time.Now().Unix(),
		StateUpdatedAt:       state.UpdatedAt,
		AgentVersion:         state.AgentVersion,
		QueueProtocolVersion: state.QueueProtocolVersion,
		Payload:              opsqueue.RunnerPayloadState{Observation: opsqueue.ObservationUnknown},
	}
	job, err := runner.ReadJobFile(cfg.QueueDir, jobID)
	if err != nil {
		view.Payload.Detail = fmt.Sprintf("read stored descriptor: %v", err)
	} else if job.ID != jobID || job.RunID <= 0 {
		view.Payload.Detail = "stored descriptor lacks an exact job/physical-attempt identity"
	} else {
		view.Payload = opsqueue.ObserveQueuedPayload(job)
	}
	return json.NewEncoder(output).Encode(view)
}
