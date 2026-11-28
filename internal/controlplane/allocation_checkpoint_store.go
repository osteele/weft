package controlplane

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
)

// GetAllocationCheckpoint reads the agent-owned record. Read failures remain
// unknown; this function never manufactures a missing or expired outcome.
func GetAllocationCheckpoint(ctx context.Context, store GraceStore, instanceID int64, id string) (AllocationCheckpoint, error) {
	key, err := AllocationCheckpointKey(instanceID, id)
	if err != nil {
		return AllocationCheckpoint{}, err
	}
	data, err := store.GetObject(ctx, key)
	if err != nil {
		return AllocationCheckpoint{}, fmt.Errorf("read allocation checkpoint (state unknown): %w", err)
	}
	checkpoint, err := DecodeAllocationCheckpoint(data)
	if err != nil {
		return AllocationCheckpoint{}, err
	}
	if checkpoint.InstanceID != instanceID || checkpoint.ID != id {
		return AllocationCheckpoint{}, fmt.Errorf("allocation checkpoint identity mismatch")
	}
	return checkpoint, nil
}

// PutAllocationCheckpointDecision publishes exactly one caller-identified
// decision. A failed response is unknown, not proof that the agent did not read it.
func PutAllocationCheckpointDecision(ctx context.Context, store GraceStore, instanceID int64, id string, decision AllocationCheckpointDecision) error {
	if decision.CheckpointID != id {
		return fmt.Errorf("checkpoint decision identity mismatch")
	}
	key, err := AllocationCheckpointDecisionKey(instanceID, id, decision.RequestID)
	if err != nil {
		return err
	}
	data, err := json.Marshal(decision)
	if err != nil {
		return err
	}
	if _, err := DecodeAllocationCheckpointDecision(data); err != nil {
		return err
	}
	if err := store.PutObject(ctx, key, bytes.NewReader(data), "application/json"); err != nil {
		return fmt.Errorf("checkpoint request %s publication outcome unknown; inspect this same request before another action: %w", decision.RequestID, err)
	}
	return nil
}

func GetAllocationCheckpointAck(ctx context.Context, store GraceStore, instanceID int64, id, requestID string) (GraceCommandAck, error) {
	key, err := AllocationCheckpointAckKey(instanceID, id, requestID)
	if err != nil {
		return GraceCommandAck{}, err
	}
	data, err := store.GetObject(ctx, key)
	if err != nil {
		return GraceCommandAck{}, fmt.Errorf("checkpoint request outcome unknown: %w", err)
	}
	var ack GraceCommandAck
	if err := json.Unmarshal(data, &ack); err != nil {
		return GraceCommandAck{}, err
	}
	if !ValidJobsAck(&ack, requestID) {
		return GraceCommandAck{}, fmt.Errorf("checkpoint acknowledgment identity mismatch")
	}
	return ack, nil
}
