package cmd

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/spf13/cobra"
)

func init() {
	checkpoint := &cobra.Command{Use: "checkpoint", Short: "Inspect frozen allocation checkpoints and explicitly admit or deny their main phase"}
	show := &cobra.Command{Use: "show <instance-id> <checkpoint-id>", Short: "Read the versioned agent-owned checkpoint record", Args: cobra.ExactArgs(2), RunE: runInstanceCheckpointShow}
	artifact := &cobra.Command{Use: "artifact <instance-id> <checkpoint-id>", Short: "Read the frozen artifact bytes after SHA-256 verification", Args: cobra.ExactArgs(2), RunE: runInstanceCheckpointArtifact}
	request := &cobra.Command{Use: "request <instance-id> <checkpoint-id> <request-id>", Short: "Read this exact checkpoint decision acknowledgment", Args: cobra.ExactArgs(3), RunE: runInstanceCheckpointRequest}
	proceed := &cobra.Command{Use: "continue <instance-id> <checkpoint-id> <draft-job-id>", Short: "Submit one source-frozen draft through the exact-GPU checkpoint gate", Args: cobra.ExactArgs(3), RunE: runInstanceCheckpointContinue}
	deny := &cobra.Command{Use: "deny <instance-id> <checkpoint-id>", Short: "Deny main admission without changing the producer's successful outcome", Args: cobra.ExactArgs(2), RunE: runInstanceCheckpointDeny}
	for _, command := range []*cobra.Command{proceed, deny} {
		command.Flags().String("artifact-sha256", "", "Exact SHA-256 of the frozen artifact used for this decision")
		if err := command.MarkFlagRequired("artifact-sha256"); err != nil {
			panic(err)
		}
	}
	checkpoint.AddCommand(show, artifact, request, proceed, deny)
	instanceCmd.AddCommand(checkpoint)
}

func runInstanceCheckpointShow(cmd *cobra.Command, args []string) error {
	instanceID, err := ids.ParseInstanceID(args[0])
	if err != nil {
		return err
	}
	store, err := newR2ClientFromConfig()
	if err != nil {
		return err
	}
	checkpoint, err := controlplane.GetAllocationCheckpoint(cmd.Context(), store, instanceID, args[1])
	if err != nil {
		return err
	}
	return json.NewEncoder(cmd.OutOrStdout()).Encode(checkpoint)
}

func runInstanceCheckpointArtifact(cmd *cobra.Command, args []string) error {
	instanceID, err := ids.ParseInstanceID(args[0])
	if err != nil {
		return err
	}
	store, err := newR2ClientFromConfig()
	if err != nil {
		return err
	}
	checkpoint, err := controlplane.GetAllocationCheckpoint(cmd.Context(), store, instanceID, args[1])
	if err != nil {
		return err
	}
	data, err := store.GetObject(cmd.Context(), checkpoint.ArtifactR2Key)
	if err != nil {
		return fmt.Errorf("read frozen artifact: %w", err)
	}
	digest := sha256.Sum256(data)
	if hex.EncodeToString(digest[:]) != checkpoint.ArtifactSHA256 {
		return fmt.Errorf("frozen allocation checkpoint artifact digest mismatch")
	}
	_, err = cmd.OutOrStdout().Write(data)
	return err
}

func runInstanceCheckpointRequest(cmd *cobra.Command, args []string) error {
	instanceID, err := ids.ParseInstanceID(args[0])
	if err != nil {
		return err
	}
	store, err := newR2ClientFromConfig()
	if err != nil {
		return err
	}
	ack, err := controlplane.GetAllocationCheckpointAck(cmd.Context(), store, instanceID, args[1], args[2])
	if err != nil {
		return err
	}
	return json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
		Schema       string                       `json:"schema"`
		InstanceID   int64                        `json:"instance_id"`
		CheckpointID string                       `json:"checkpoint_id"`
		Ack          controlplane.GraceCommandAck `json:"ack"`
	}{"weft.allocation-checkpoint-request/v1", instanceID, args[1], ack})
}

func runInstanceCheckpointContinue(cmd *cobra.Command, args []string) error {
	instanceID, err := ids.ParseInstanceID(args[0])
	if err != nil {
		return err
	}
	jobID, err := resolveJobID(args[2])
	if err != nil {
		return err
	}
	digest, err := cmd.Flags().GetString("artifact-sha256")
	if err != nil {
		return err
	}
	database, err := db.Open()
	if err != nil {
		return err
	}
	defer database.Close()
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return err
	}
	store, err := newR2ClientFromConfig()
	if err != nil {
		return err
	}
	result, err := campaign.SubmitAllocationCheckpointJob(cmd.Context(), database, store, instanceID, args[1], digest, job)
	if err != nil {
		return err
	}
	if len(result.SubmittedJobIDs) != 1 || result.SubmittedJobIDs[0] != jobID {
		return fmt.Errorf("checkpoint main was not submitted; no admission claimed")
	}
	return json.NewEncoder(cmd.OutOrStdout()).Encode(struct {
		Schema           string `json:"schema"`
		InstanceID       int64  `json:"instance_id"`
		CheckpointID     string `json:"checkpoint_id"`
		JobID            int64  `json:"job_id"`
		RequestID        string `json:"request_id"`
		ReceiptConfirmed bool   `json:"receipt_confirmed"`
	}{"weft.allocation-checkpoint-submission/v1", instanceID, args[1], jobID, result.PendingRequestID, result.ReceiptConfirmed})
}

func runInstanceCheckpointDeny(cmd *cobra.Command, args []string) error {
	instanceID, err := ids.ParseInstanceID(args[0])
	if err != nil {
		return err
	}
	digest, err := cmd.Flags().GetString("artifact-sha256")
	if err != nil {
		return err
	}
	store, err := newR2ClientFromConfig()
	if err != nil {
		return err
	}
	checkpoint, err := controlplane.GetAllocationCheckpoint(cmd.Context(), store, instanceID, args[1])
	if err != nil {
		return err
	}
	if checkpoint.State != "held" || checkpoint.ArtifactSHA256 != digest || time.Now().Unix() < checkpoint.CreatedAtUnix || time.Now().Unix() >= checkpoint.ExpiresAtUnix {
		return fmt.Errorf("denial requires the caller's exact frozen artifact and an unexpired held checkpoint")
	}
	decision := controlplane.AllocationCheckpointDecision{
		Schema:    controlplane.AllocationCheckpointDecisionSchema,
		RequestID: controlplane.NewGraceRequestID(instanceID), CheckpointID: checkpoint.ID,
		ArtifactSHA256: digest, GPUUUIDs: checkpoint.GPUUUIDs, Action: "deny",
	}
	if err := controlplane.PutAllocationCheckpointDecision(cmd.Context(), store, instanceID, checkpoint.ID, decision); err != nil {
		return err
	}
	return json.NewEncoder(cmd.OutOrStdout()).Encode(decision)
}
