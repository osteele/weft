package dataplane

import (
	"fmt"
	"path"
	"strings"
	"time"
)

// AllocationCheckpointSpec requests a success-only hold; its artifact is opaque
// to Weft. Scientific interpretation and admission policy belong to the caller.
type AllocationCheckpointSpec struct {
	ArtifactPath string `json:"artifact_path"`
	HoldSeconds  int    `json:"hold_seconds"`
}

// AllocationCheckpointAdmission binds the materialized frozen artifact and the
// final GPU observation to the receiver's already-recorded admission decision.
type AllocationCheckpointAdmission struct {
	ID                string   `json:"id"`
	DecisionRequestID string   `json:"decision_request_id"`
	ArtifactSHA256    string   `json:"artifact_sha256"`
	ArtifactPath      string   `json:"artifact_path"`
	ExpiresAtUnix     int64    `json:"expires_at_unix"`
	GPUUUIDs          []string `json:"gpu_uuids"`
}

func (s AllocationCheckpointSpec) Validate() error {
	if s.ArtifactPath == "" || s.ArtifactPath != strings.TrimSpace(s.ArtifactPath) || path.IsAbs(s.ArtifactPath) || path.Clean(s.ArtifactPath) != s.ArtifactPath || s.ArtifactPath == "." || s.ArtifactPath == ".." || strings.HasPrefix(s.ArtifactPath, "../") || strings.ContainsAny(s.ArtifactPath, "\\\x00") {
		return fmt.Errorf("allocation checkpoint artifact must be a clean relative file path")
	}
	if s.HoldSeconds <= 0 || int64(s.HoldSeconds) > int64((time.Duration(1<<63-1))/time.Second) {
		return fmt.Errorf("allocation checkpoint requires a positive representable hold duration")
	}
	return nil
}
