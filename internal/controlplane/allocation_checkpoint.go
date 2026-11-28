package controlplane

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"time"
)

const (
	AllocationCheckpointSchema         = "weft.allocation-checkpoint/v1"
	AllocationCheckpointDecisionSchema = "weft.allocation-checkpoint-decision/v1"
)

const (
	AllocationCheckpointHeld      = "held"
	AllocationCheckpointContinued = "continued"
	AllocationCheckpointDenied    = "denied"
	AllocationCheckpointExpired   = "expired"
	AllocationCheckpointReleased  = "released"
)

type AllocationCheckpoint struct {
	Schema            string   `json:"schema"`
	ID                string   `json:"id"`
	InstanceID        int64    `json:"instance_id"`
	ProducerJobID     int64    `json:"producer_job_id"`
	ProducerRunID     int64    `json:"producer_run_id"`
	GPUUUIDs          []string `json:"gpu_uuids"`
	ArtifactSHA256    string   `json:"artifact_sha256"`
	ArtifactR2Key     string   `json:"artifact_r2_key"`
	SourceSHA256      string   `json:"source_sha256"`
	CreatedAtUnix     int64    `json:"created_at_unix"`
	ExpiresAtUnix     int64    `json:"expires_at_unix"`
	State             string   `json:"state"`
	ConsumerJobID     int64    `json:"consumer_job_id,omitempty"`
	ConsumerRunID     int64    `json:"consumer_run_id,omitempty"`
	DecisionRequestID string   `json:"decision_request_id,omitempty"`
}

type AllocationCheckpointDecision struct {
	Schema         string            `json:"schema"`
	RequestID      string            `json:"request_id"`
	CheckpointID   string            `json:"checkpoint_id"`
	ArtifactSHA256 string            `json:"artifact_sha256"`
	GPUUUIDs       []string          `json:"gpu_uuids"`
	Action         string            `json:"action"`
	Jobs           *GraceJobsRequest `json:"jobs,omitempty"`
}

func DecodeAllocationCheckpoint(data []byte) (AllocationCheckpoint, error) {
	var checkpoint AllocationCheckpoint
	if err := decodeStrictJSON(data, &checkpoint); err != nil {
		return AllocationCheckpoint{}, fmt.Errorf("decode allocation checkpoint: %w", err)
	}
	if err := validateAllocationCheckpoint(checkpoint); err != nil {
		return AllocationCheckpoint{}, err
	}
	return checkpoint, nil
}

func DecodeAllocationCheckpointDecision(data []byte) (AllocationCheckpointDecision, error) {
	var decision AllocationCheckpointDecision
	if err := decodeStrictJSON(data, &decision); err != nil {
		return AllocationCheckpointDecision{}, fmt.Errorf("decode allocation checkpoint decision: %w", err)
	}
	if err := validateAllocationCheckpointDecision(decision, 0); err != nil {
		return AllocationCheckpointDecision{}, err
	}
	return decision, nil
}

func decodeStrictJSON(data []byte, dst any) error {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(dst); err != nil {
		return err
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return fmt.Errorf("trailing JSON value")
		}
		return fmt.Errorf("trailing data: %w", err)
	}
	return nil
}

func validateAllocationCheckpoint(c AllocationCheckpoint) error {
	if c.Schema != AllocationCheckpointSchema {
		return fmt.Errorf("invalid allocation checkpoint schema")
	}
	if !safeKeyComponent(c.ID) || c.InstanceID <= 0 || c.ProducerJobID <= 0 || c.ProducerRunID <= 0 {
		return fmt.Errorf("checkpoint ID and positive instance/producer IDs are required")
	}
	if !validSHA256(c.ArtifactSHA256) || !validSHA256(c.SourceSHA256) {
		return fmt.Errorf("checkpoint artifact and source digests must be lowercase SHA-256")
	}
	if !validGPUUUIDs(c.GPUUUIDs) {
		return fmt.Errorf("checkpoint GPU UUIDs must be nonempty, unique GPU or MIG identities")
	}
	if c.CreatedAtUnix <= 0 || c.ExpiresAtUnix <= c.CreatedAtUnix {
		return fmt.Errorf("checkpoint expiry must follow a positive creation time")
	}
	artifactKey, err := AllocationCheckpointArtifactKey(c.InstanceID, c.ID)
	if err != nil || c.ArtifactR2Key != artifactKey {
		return fmt.Errorf("checkpoint artifact key does not match its allocation")
	}
	switch c.State {
	case AllocationCheckpointHeld:
		if c.ConsumerJobID != 0 || c.ConsumerRunID != 0 || c.DecisionRequestID != "" {
			return fmt.Errorf("held checkpoint cannot have a consumer or winning request")
		}
	case AllocationCheckpointContinued:
		if c.ConsumerJobID <= 0 || c.ConsumerRunID <= 0 || !safeKeyComponent(c.DecisionRequestID) {
			return fmt.Errorf("continued checkpoint requires consumer IDs and winning request")
		}
	case AllocationCheckpointDenied:
		if c.ConsumerJobID != 0 || c.ConsumerRunID != 0 || !safeKeyComponent(c.DecisionRequestID) {
			return fmt.Errorf("denied checkpoint requires a winning request and no consumer")
		}
	case AllocationCheckpointExpired, AllocationCheckpointReleased:
		if c.ConsumerJobID != 0 || c.ConsumerRunID != 0 {
			return fmt.Errorf("expired or released checkpoint cannot have a consumer")
		}
	default:
		return fmt.Errorf("unknown allocation checkpoint state %q", c.State)
	}
	return nil
}

func validateAllocationCheckpointDecision(d AllocationCheckpointDecision, producerJobID int64) error {
	if d.Schema != AllocationCheckpointDecisionSchema || !safeKeyComponent(d.RequestID) || !safeKeyComponent(d.CheckpointID) {
		return fmt.Errorf("invalid decision schema or identifiers")
	}
	if !validSHA256(d.ArtifactSHA256) || !validGPUUUIDs(d.GPUUUIDs) {
		return fmt.Errorf("decision requires a valid artifact digest and GPU UUID set")
	}
	switch d.Action {
	case "continue":
		if d.Jobs == nil || len(d.Jobs.Jobs) != 1 {
			return fmt.Errorf("continue decision requires exactly one job")
		}
		job := d.Jobs.Jobs[0]
		if job.ID <= 0 || job.RunID <= 0 || job.ID == producerJobID || !validSHA256(job.SourceManifestSHA256) {
			return fmt.Errorf("continued job must have positive distinct IDs and a valid source manifest digest")
		}
	case "deny":
		if d.Jobs != nil {
			return fmt.Errorf("deny decision cannot carry jobs")
		}
	default:
		return fmt.Errorf("unknown allocation checkpoint action %q", d.Action)
	}
	return nil
}

// ValidateAllocationCheckpointAdmission admits only a matching live held record,
// decision, and (for continuation) fresh exact GPU observation. Inputs are not mutated.
func ValidateAllocationCheckpointAdmission(checkpoint AllocationCheckpoint, decision AllocationCheckpointDecision, observedGPUUUIDs []string, now time.Time) error {
	if err := validateAllocationCheckpoint(checkpoint); err != nil {
		return err
	}
	if err := validateAllocationCheckpointDecision(decision, checkpoint.ProducerJobID); err != nil {
		return err
	}
	if checkpoint.State != AllocationCheckpointHeld {
		return fmt.Errorf("checkpoint is not held")
	}
	nowUnix := now.Unix()
	if nowUnix < checkpoint.CreatedAtUnix || nowUnix >= checkpoint.ExpiresAtUnix {
		return fmt.Errorf("checkpoint is not live at the supplied time")
	}
	if decision.CheckpointID != checkpoint.ID || decision.ArtifactSHA256 != checkpoint.ArtifactSHA256 || !sameStringSet(decision.GPUUUIDs, checkpoint.GPUUUIDs) {
		return fmt.Errorf("decision does not bind the held checkpoint artifact and GPU set")
	}
	if decision.Action == "continue" && (!validGPUUUIDs(observedGPUUUIDs) || !sameStringSet(observedGPUUUIDs, checkpoint.GPUUUIDs)) {
		return fmt.Errorf("fresh observed GPU UUID set is unknown or does not match the hold")
	}
	return nil
}

func validSHA256(value string) bool {
	if len(value) != 64 {
		return false
	}
	for i := 0; i < len(value); i++ {
		if !(value[i] >= '0' && value[i] <= '9' || value[i] >= 'a' && value[i] <= 'f') {
			return false
		}
	}
	return true
}

func safeKeyComponent(value string) bool {
	if value == "" {
		return false
	}
	for _, b := range []byte(value) {
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '_' || b == '-') {
			return false
		}
	}
	return true
}

func validGPUUUIDs(uuids []string) bool {
	if len(uuids) == 0 {
		return false
	}
	seen := make(map[string]struct{}, len(uuids))
	for _, uuid := range uuids {
		if len(uuid) <= 4 || strings.TrimSpace(uuid) != uuid || !(strings.HasPrefix(uuid, "GPU-") || strings.HasPrefix(uuid, "MIG-")) {
			return false
		}
		for _, character := range uuid {
			if character <= ' ' || character == '\u007f' {
				return false
			}
		}
		if _, exists := seen[uuid]; exists {
			return false
		}
		seen[uuid] = struct{}{}
	}
	return true
}

func sameStringSet(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	set := make(map[string]struct{}, len(a))
	for _, value := range a {
		set[value] = struct{}{}
	}
	for _, value := range b {
		if _, ok := set[value]; !ok {
			return false
		}
	}
	return true
}

func AllocationCheckpointKey(instanceID int64, checkpointID string) (string, error) {
	if instanceID <= 0 || !safeKeyComponent(checkpointID) {
		return "", fmt.Errorf("positive instance ID and safe checkpoint ID are required")
	}
	return fmt.Sprintf("allocation-checkpoints/%d/%s/status.json", instanceID, checkpointID), nil
}
func AllocationCheckpointArtifactKey(instanceID int64, checkpointID string) (string, error) {
	if instanceID <= 0 || !safeKeyComponent(checkpointID) {
		return "", fmt.Errorf("positive instance ID and safe checkpoint ID are required")
	}
	return fmt.Sprintf("allocation-checkpoints/%d/%s/artifact", instanceID, checkpointID), nil
}
func AllocationCheckpointRequestsPrefix(instanceID int64, checkpointID string) (string, error) {
	if instanceID <= 0 || !safeKeyComponent(checkpointID) {
		return "", fmt.Errorf("positive instance ID and safe checkpoint ID are required")
	}
	return fmt.Sprintf("allocation-checkpoints/%d/%s/requests/", instanceID, checkpointID), nil
}
func AllocationCheckpointDecisionKey(instanceID int64, checkpointID, requestID string) (string, error) {
	prefix, err := AllocationCheckpointRequestsPrefix(instanceID, checkpointID)
	if err != nil || !safeKeyComponent(requestID) {
		return "", fmt.Errorf("positive instance ID and safe checkpoint/request IDs are required")
	}
	return prefix + requestID + ".json", nil
}
func AllocationCheckpointAckKey(instanceID int64, checkpointID, requestID string) (string, error) {
	if instanceID <= 0 || !safeKeyComponent(checkpointID) || !safeKeyComponent(requestID) {
		return "", fmt.Errorf("positive instance ID and safe checkpoint/request IDs are required")
	}
	return fmt.Sprintf("allocation-checkpoints/%d/%s/acks/%s.json", instanceID, checkpointID, requestID), nil
}
