package opsqueue

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/osteele/weft/internal/commandintent"
)

const QueuedSourceObservationVersion = "weft.queue-source.inspect.v1"

// QueuedSourceObservation reports stored receiver metadata, not source
// materialization, execution verification, or the absence of future commands.
type QueuedSourceObservation struct {
	APIVersion           string             `json:"api_version"`
	Host                 string             `json:"host,omitempty"`
	JobID                int64              `json:"job_id"`
	ObservedAt           int64              `json:"observed_at"`
	StateUpdatedAt       int64              `json:"state_updated_at"`
	AgentVersion         string             `json:"agent_version"`
	QueueProtocolVersion int                `json:"queue_protocol_version"`
	Payload              RunnerPayloadState `json:"payload"`
}

// ObserveQueuedPayload binds the physical attempt and applied update generation
// to its manifest and submitted command. Callers must validate the file's job ID.
func ObserveQueuedPayload(job *CommandJob) RunnerPayloadState {
	commandSHA := sha256.Sum256([]byte(commandintent.Submitted(job.Cmd)))
	result := RunnerPayloadState{
		Observation:      ObservationPresent,
		RunID:            job.RunID,
		UpdateID:         job.UpdateID,
		QueuedUpdateHeld: job.QueuedUpdateHeld,
		CommandSHA256:    hex.EncodeToString(commandSHA[:]),
	}
	if job.SourceManifest != nil {
		result.SourceManifestSHA256 = job.SourceManifest.SHA256
	}
	return result
}

// NewAdoptQueuedUpdateCommand changes an exact unstarted descriptor under a
// source compare-and-swap. It cannot authorize preparation or execution.
func NewAdoptQueuedUpdateCommand(entry QueueEntry, updateID int64, expectedSource string) QueueCommand {
	command := NewUpdateCommand(entry, updateID)
	command.Op = OpAdoptQueuedUpdate
	command.ProtocolVersion = QueueProtocolVersionQueuedAdoption
	command.ExpectedSourceManifestSHA256 = expectedSource
	command.Job.QueuedUpdateHeld = true
	return command
}
