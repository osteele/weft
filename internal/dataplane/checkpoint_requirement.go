package dataplane

import "fmt"

// CheckpointRequirement prevents a main job from falling back to ordinary placement.
type CheckpointRequirement struct {
	InstanceID     int64  `json:"instance_id"`
	ID             string `json:"id"`
	ArtifactSHA256 string `json:"artifact_sha256"`
}

func (r CheckpointRequirement) Validate() error {
	if r.InstanceID <= 0 || r.ID == "" || len(r.ArtifactSHA256) != 64 {
		return fmt.Errorf("checkpoint requirement needs an instance, checkpoint ID and artifact digest")
	}
	for _, char := range r.ID {
		if !(char >= 'a' && char <= 'z' || char >= 'A' && char <= 'Z' || char >= '0' && char <= '9' || char == '-' || char == '_') {
			return fmt.Errorf("invalid checkpoint requirement ID")
		}
	}
	for _, char := range r.ArtifactSHA256 {
		if !(char >= 'a' && char <= 'f' || char >= '0' && char <= '9') {
			return fmt.Errorf("invalid checkpoint requirement artifact digest")
		}
	}
	return nil
}
