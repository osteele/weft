package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

func allocationCheckpointID(job cloud.AgentJob) string {
	return fmt.Sprintf("job-%d-run-%d", job.ID, job.RunID)
}

func checkpointUUIDsMatch(expected, observed []string) bool {
	if len(expected) == 0 || len(expected) != len(observed) {
		return false
	}
	for _, value := range expected {
		if !slices.Contains(observed, value) {
			return false
		}
	}
	return true
}

func writeAllocationCheckpoint(bucket string, checkpoint controlplane.AllocationCheckpoint) error {
	data, err := json.Marshal(checkpoint)
	if err != nil {
		return err
	}
	if _, err = controlplane.DecodeAllocationCheckpoint(data); err != nil {
		return err
	}
	key, err := controlplane.AllocationCheckpointKey(checkpoint.InstanceID, checkpoint.ID)
	if err != nil {
		return err
	}
	return graceR2Put(context.Background(), bucket, key, string(data))
}

func readAllocationCheckpoint(bucket string, instanceID int64, id string) (*controlplane.AllocationCheckpoint, error) {
	key, err := controlplane.AllocationCheckpointKey(instanceID, id)
	if err != nil {
		return nil, err
	}
	data, err := graceR2Get(context.Background(), bucket, key)
	if err != nil {
		return nil, err
	}
	if data == "" {
		return nil, nil
	}
	checkpoint, err := controlplane.DecodeAllocationCheckpoint([]byte(data))
	if err != nil {
		return nil, err
	}
	if checkpoint.InstanceID != instanceID || checkpoint.ID != id {
		return nil, fmt.Errorf("allocation checkpoint identity mismatch")
	}
	return &checkpoint, nil
}

// A retained start without a published checkpoint is unknown, not permission to
// replay the instrument. A decided checkpoint likewise never replays its main.
func recoverAllocationCheckpoint(job cloud.AgentJob, cfg jobSequenceConfig) (*controlplane.AllocationCheckpoint, error) {
	checkpoint, err := readAllocationCheckpoint(cfg.R2Bucket, cfg.InstanceID, allocationCheckpointID(job))
	if err != nil {
		return nil, err
	}
	if checkpoint != nil {
		if checkpoint.ProducerJobID != job.ID || checkpoint.ProducerRunID != job.RunID || checkpoint.SourceSHA256 != job.SourceManifestSHA256 {
			return nil, fmt.Errorf("retained allocation checkpoint does not identify this producer source and attempt")
		}
		return checkpoint, nil
	}
	started, err := graceR2Get(context.Background(), cfg.R2Bucket, r2keys.JobAttemptStarted(job.ID, job.RunID))
	if err != nil {
		return nil, err
	}
	if started != "" {
		return nil, fmt.Errorf("producer attempt already started without a published allocation checkpoint; execution custody is unknown, refusing replay")
	}
	return nil, nil
}

func validateCheckpointProducer(job cloud.AgentJob, cfg jobSequenceConfig) error {
	if job.AllocationCheckpoint == nil {
		return nil
	}
	if err := job.AllocationCheckpoint.Validate(); err != nil {
		return err
	}
	if cfg.InstanceID <= 0 || cfg.R2Bucket == "" || cfg.ConcurrentSlot || job.SlotGPU || isHedgeAttempt(job) || cfg.MaxTime <= 0 || cfg.StartTime.IsZero() || !time.Now().Before(cfg.StartTime.Add(cfg.MaxTime)) {
		return fmt.Errorf("allocation checkpoint requires a single non-hedged rental attempt with a positive original lifetime bound")
	}
	if job.ID <= 0 || job.RunID <= 0 || len(job.SourceManifestSHA256) != 64 || !db.HasBenchmarkTag(job.Tags) {
		return fmt.Errorf("allocation checkpoint requires a source-bound benchmark producer attempt")
	}
	return nil
}

func freezeAllocationCheckpoint(job cloud.AgentJob, cfg jobSequenceConfig, workDir string, uuids []string) (result *controlplane.AllocationCheckpoint, resultErr error) {
	defer func() {
		if resultErr != nil && cfg.InstanceID > 0 && cfg.R2Bucket != "" && job.ID > 0 && job.RunID > 0 {
			checkpoint := controlplane.AllocationCheckpoint{InstanceID: cfg.InstanceID, ID: allocationCheckpointID(job)}
			if _, err := rejectCheckpointRequests(cfg.R2Bucket, checkpoint, "checkpoint producer preparation failed; no main admitted"); err != nil {
				resultErr = errors.Join(resultErr, fmt.Errorf("settle checkpoint requests: %w", err))
			}
		}
	}()
	if err := validateCheckpointProducer(job, cfg); err != nil {
		return nil, err
	}
	now := time.Now()
	expires := now.Add(time.Duration(job.AllocationCheckpoint.HoldSeconds) * time.Second)
	if bound := cfg.StartTime.Add(cfg.MaxTime); bound.Before(expires) {
		expires = bound
	}
	if expires.Unix() <= now.Unix() {
		return nil, fmt.Errorf("original rental lifetime is spent")
	}
	id := allocationCheckpointID(job)
	artifactKey, err := controlplane.AllocationCheckpointArtifactKey(cfg.InstanceID, id)
	if err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(runner.ExpandTilde(workDir))
	if err != nil {
		return nil, err
	}
	defer root.Close()
	file, err := root.Open(job.AllocationCheckpoint.ArtifactPath)
	if err != nil {
		return nil, fmt.Errorf("open checkpoint artifact: %w", err)
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() == 0 {
		return nil, fmt.Errorf("checkpoint artifact must be a nonempty regular file")
	}
	digest := sha256.New()
	ctx, cancel := context.WithDeadline(context.Background(), expires)
	defer cancel()
	if err := r2PutReaderContext(ctx, cfg.R2Bucket, artifactKey, io.TeeReader(file, digest)); err != nil {
		return nil, fmt.Errorf("publish checkpoint artifact: %w", err)
	}
	checkpoint := controlplane.AllocationCheckpoint{
		Schema: controlplane.AllocationCheckpointSchema, ID: id, InstanceID: cfg.InstanceID,
		ProducerJobID: job.ID, ProducerRunID: job.RunID, GPUUUIDs: slices.Clone(uuids),
		ArtifactSHA256: hex.EncodeToString(digest.Sum(nil)), ArtifactR2Key: artifactKey,
		SourceSHA256: job.SourceManifestSHA256, CreatedAtUnix: now.Unix(), ExpiresAtUnix: expires.Unix(), State: "held",
	}
	if err := writeAllocationCheckpoint(cfg.R2Bucket, checkpoint); err != nil {
		return nil, fmt.Errorf("publish allocation checkpoint: %w", err)
	}
	return &checkpoint, nil
}

func rejectCheckpointRequests(bucket string, checkpoint controlplane.AllocationCheckpoint, reason string) (int, error) {
	prefix, err := controlplane.AllocationCheckpointRequestsPrefix(checkpoint.InstanceID, checkpoint.ID)
	if err != nil {
		return 0, err
	}
	names, err := graceR2List(context.Background(), bucket, prefix)
	if err != nil {
		return 0, fmt.Errorf("list checkpoint requests for %s: %w", checkpoint.ID, err)
	}
	rejected := 0
	var settlementErrors []error
	for _, name := range names {
		requestID := graceRequestID(name)
		counted, err := rejectOneCheckpointRequest(bucket, checkpoint, requestID, reason)
		if err != nil {
			settlementErrors = append(settlementErrors, fmt.Errorf("settle checkpoint request %s: %w", requestID, err))
			continue
		}
		if counted {
			rejected++
		}
	}
	return rejected, errors.Join(settlementErrors...)
}

func rejectOneCheckpointRequest(bucket string, checkpoint controlplane.AllocationCheckpoint, requestID, reason string) (bool, error) {
	checkpointKey, err := controlplane.AllocationCheckpointAckKey(checkpoint.InstanceID, checkpoint.ID, requestID)
	if err != nil {
		return false, err
	}
	commandKey := controlplane.GraceCommandAckKey(checkpoint.InstanceID, requestID)
	graceJobsMu.Lock()
	defer graceJobsMu.Unlock()
	readDecision := func(key string) (string, bool, error) {
		body, err := graceR2Get(context.Background(), bucket, key)
		if errors.Is(err, controlplane.ErrControlObjectNotFound) {
			return "", false, nil
		}
		if err != nil || body == "" {
			return "", false, err
		}
		var ack struct {
			RequestID string                        `json:"request_id"`
			Kind      controlplane.GraceCommandKind `json:"kind"`
			Accepted  *bool                         `json:"accepted"`
		}
		if err := json.Unmarshal([]byte(body), &ack); err != nil {
			return "", false, fmt.Errorf("unreadable acknowledgment %s: %w", key, err)
		}
		if ack.RequestID != requestID || ack.Kind != controlplane.GraceCommandJobs || ack.Accepted == nil {
			return "", false, fmt.Errorf("acknowledgment %s does not identify this jobs request outcome", key)
		}
		return body, *ack.Accepted, nil
	}
	checkpointAck, checkpointAccepted, err := readDecision(checkpointKey)
	if err != nil {
		return false, err
	}
	commandAck, commandAccepted, err := readDecision(commandKey)
	if err != nil {
		return false, err
	}
	if checkpointAck != "" && commandAck != "" {
		if checkpointAccepted != commandAccepted {
			return false, fmt.Errorf("conflicting durable checkpoint decisions")
		}
		return false, nil
	}
	// Complete a partial decision using its original bytes, never a replacement.
	if checkpointAck != "" {
		err := graceR2Put(context.Background(), bucket, commandKey, checkpointAck)
		return !checkpointAccepted && err == nil, err
	}
	if commandAck != "" {
		err := graceR2Put(context.Background(), bucket, checkpointKey, commandAck)
		return !commandAccepted && err == nil, err
	}
	if _, decided := graceDecidedJobs[commandKey]; decided {
		return false, fmt.Errorf("request %s has admission custody without a readable acknowledgment", requestID)
	}
	if checkpoint.State == "continued" && checkpoint.DecisionRequestID == requestID {
		published, err := readAllocationCheckpoint(bucket, checkpoint.InstanceID, checkpoint.ID)
		if err != nil {
			return false, fmt.Errorf("checkpoint admission custody is unknown: %w", err)
		}
		if published != nil && published.State == "continued" && published.DecisionRequestID == requestID {
			return false, fmt.Errorf("request %s has published admission without readable acknowledgments", requestID)
		}
	}
	ack := controlplane.GraceCommandAck{
		RequestID: requestID, Kind: controlplane.GraceCommandJobs,
		ReceivedAt: time.Now().UTC().Format(time.RFC3339Nano), Accepted: false, Message: reason,
	}
	data, err := json.Marshal(ack)
	if err != nil {
		return false, err
	}
	if err := graceR2Put(context.Background(), bucket, checkpointKey, string(data)); err != nil {
		return false, err
	}
	if err := graceR2Put(context.Background(), bucket, commandKey, string(data)); err != nil {
		return false, err
	}
	graceDecidedJobs[commandKey] = struct{}{}
	return true, nil
}

func acknowledgeAllocationCheckpoint(bucket string, checkpoint controlplane.AllocationCheckpoint, requestID string, accepted bool, message string) error {
	key, err := controlplane.AllocationCheckpointAckKey(checkpoint.InstanceID, checkpoint.ID, requestID)
	if err != nil {
		return err
	}
	ack := controlplane.GraceCommandAck{RequestID: requestID, Kind: controlplane.GraceCommandJobs, ReceivedAt: time.Now().UTC().Format(time.RFC3339Nano), Accepted: accepted, Message: message}
	data, err := json.Marshal(ack)
	if err != nil {
		return err
	}
	if err := graceR2Put(context.Background(), bucket, key, string(data)); err != nil {
		return err
	}
	return graceR2Put(context.Background(), bucket, controlplane.GraceCommandAckKey(checkpoint.InstanceID, requestID), string(data))
}

// materializeCheckpointArtifact copies the frozen bytes into the consumer's
// exact-attempt tree and verifies their digest before any admission is recorded.
func materializeCheckpointArtifact(ctx context.Context, bucket string, checkpoint controlplane.AllocationCheckpoint, job *cloud.AgentJob) error {
	root, err := os.OpenRoot(job.Dir)
	if err != nil {
		return err
	}
	defer root.Close()
	name := ".weft-allocation-checkpoint-" + checkpoint.ID
	if err := root.Mkdir(name, 0700); err != nil && !os.IsExist(err) {
		return err
	}
	relative := filepath.Join(name, "artifact")
	file, err := root.OpenFile(relative, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return fmt.Errorf("create private frozen checkpoint artifact: %w", err)
	}
	digest := sha256.New()
	command := exec.CommandContext(ctx, "rclone", "cat", "--no-traverse", fmt.Sprintf("r2:%s/%s", bucket, checkpoint.ArtifactR2Key))
	command.Stdout = io.MultiWriter(file, digest)
	command.Stderr = os.Stderr
	runErr := command.Run()
	closeErr := file.Close()
	if runErr != nil || closeErr != nil {
		if removeErr := root.Remove(relative); removeErr != nil {
			return fmt.Errorf("artifact download failed (%v; close: %v), cleanup: %w", runErr, closeErr, removeErr)
		}
		return fmt.Errorf("download frozen artifact: %v; close: %v", runErr, closeErr)
	}
	if hex.EncodeToString(digest.Sum(nil)) != checkpoint.ArtifactSHA256 {
		if err := root.Remove(relative); err != nil {
			return fmt.Errorf("checkpoint artifact digest mismatch; cleanup: %w", err)
		}
		return fmt.Errorf("checkpoint artifact digest mismatch")
	}
	job.CheckpointAdmission = &dataplane.AllocationCheckpointAdmission{
		ID: checkpoint.ID, DecisionRequestID: checkpoint.DecisionRequestID,
		ArtifactSHA256: checkpoint.ArtifactSHA256, ArtifactPath: filepath.Join(job.Dir, relative),
		ExpiresAtUnix: checkpoint.ExpiresAtUnix, GPUUUIDs: slices.Clone(checkpoint.GPUUUIDs),
	}
	job.Env = append(job.Env, "WEFT_ALLOCATION_CHECKPOINT_ARTIFACT="+job.CheckpointAdmission.ArtifactPath, "WEFT_ALLOCATION_CHECKPOINT_SHA256="+checkpoint.ArtifactSHA256)
	return nil
}

func awaitAllocationCheckpoint(checkpoint controlplane.AllocationCheckpoint, devices []string, cfg jobSequenceConfig) (jobs []cloud.AgentJob, resultErr error) {
	if checkpoint.State != "held" {
		return nil, nil
	}
	defer func() {
		if _, err := rejectCheckpointRequests(cfg.R2Bucket, checkpoint, "checkpoint wait ended; request was not admitted"); err != nil {
			if len(jobs) > 0 {
				fmt.Fprintf(os.Stderr, "retain unresolved checkpoint requests while continuing the acknowledged main: %v\n", err)
			} else {
				resultErr = errors.Join(resultErr, fmt.Errorf("settle checkpoint requests: %w", err))
			}
		}
	}()
	expires := time.Unix(checkpoint.ExpiresAtUnix, 0)
	if cfg.MaxTime <= 0 || cfg.StartTime.IsZero() {
		return nil, fmt.Errorf("checkpoint has no finite original rental lifetime")
	}
	if bound := cfg.StartTime.Add(cfg.MaxTime); bound.Before(expires) {
		expires = bound
	}
	ctx, cancel := context.WithDeadline(context.Background(), expires)
	defer cancel()
	prefix, err := controlplane.AllocationCheckpointRequestsPrefix(cfg.InstanceID, checkpoint.ID)
	if err != nil {
		return nil, err
	}
	setSequencePhase(cfg, "handoff", checkpoint.ProducerJobID)
	ticker := time.NewTicker(successHandoffPollInterval)
	defer ticker.Stop()
	for {
		if !time.Now().Before(expires) {
			checkpoint.State = "expired"
			return nil, writeAllocationCheckpoint(cfg.R2Bucket, checkpoint)
		}
		released, err := hasGraceReleaseRequest(cfg.R2Bucket, cfg.InstanceID)
		if err != nil {
			return nil, fmt.Errorf("checkpoint release status unknown: %w", err)
		}
		if released {
			checkpoint.State = "released"
			return nil, writeAllocationCheckpoint(cfg.R2Bucket, checkpoint)
		}
		requests, err := listGraceRequests(context.Background(), cfg.R2Bucket, prefix)
		if err != nil {
			return nil, err
		}
		for _, request := range requests {
			ackKey, keyErr := controlplane.AllocationCheckpointAckKey(cfg.InstanceID, checkpoint.ID, request.RequestID)
			if keyErr != nil {
				return nil, keyErr
			}
			if previous, err := graceR2Get(context.Background(), cfg.R2Bucket, ackKey); err != nil {
				return nil, err
			} else if previous != "" {
				continue
			}
			decision, validationErr := controlplane.DecodeAllocationCheckpointDecision([]byte(request.Body))
			if validationErr == nil && decision.RequestID != request.RequestID {
				validationErr = fmt.Errorf("checkpoint request identity does not match its key")
			}
			var observed []string
			if validationErr == nil && decision.Action == "continue" {
				observed, validationErr = runner.ObserveGPUUUIDs(ctx, devices)
			}
			if validationErr == nil {
				validationErr = controlplane.ValidateAllocationCheckpointAdmission(checkpoint, decision, observed, time.Now())
			}
			if validationErr == nil && decision.Action == "continue" {
				if decision.Jobs.Jobs[0].AllocationCheckpoint != nil {
					validationErr = fmt.Errorf("a checkpoint continuation cannot create a nested checkpoint")
				}
				if validationErr == nil {
					validationErr = admitGraceJobsLayout(*decision.Jobs)
				}
			}
			if validationErr != nil {
				if err := acknowledgeAllocationCheckpoint(cfg.R2Bucket, checkpoint, request.RequestID, false, validationErr.Error()); err != nil {
					return nil, err
				}
				continue
			}
			checkpoint.DecisionRequestID = decision.RequestID
			if decision.Action == "deny" {
				checkpoint.State = "denied"
				if err := writeAllocationCheckpoint(cfg.R2Bucket, checkpoint); err != nil {
					return nil, err
				}
				return nil, acknowledgeAllocationCheckpoint(cfg.R2Bucket, checkpoint, request.RequestID, true, "denied; no main admitted")
			}
			if err := sourceUpdatesBusy(decision.Jobs.Sources); err != nil {
				return nil, err
			}
			if err := applySourceUpdates(cfg.R2Bucket, decision.Jobs.Sources, decision.Jobs.Jobs[0].ID, cfg.OnPhase); err != nil {
				return nil, err
			}
			job := decision.Jobs.Jobs[0]
			checkpoint.ConsumerJobID = job.ID
			checkpoint.ConsumerRunID = job.RunID
			checkpoint.State = "continued"
			if err := materializeCheckpointArtifact(ctx, cfg.R2Bucket, checkpoint, &job); err != nil {
				return nil, err
			}
			if !time.Now().Before(expires) {
				return nil, fmt.Errorf("checkpoint expired during source/artifact preparation; no main admitted")
			}
			if err := writeAllocationCheckpoint(cfg.R2Bucket, checkpoint); err != nil {
				return nil, err
			}
			if err := acknowledgeAllocationCheckpoint(cfg.R2Bucket, checkpoint, request.RequestID, true, "admitted exact checkpoint continuation; execution not yet observed"); err != nil {
				return nil, err
			}
			return []cloud.AgentJob{job}, nil
		}
		select {
		case <-ctx.Done():
			checkpoint.State = "expired"
			return nil, writeAllocationCheckpoint(cfg.R2Bucket, checkpoint)
		case <-ticker.C:
		}
	}
}

func verifyCheckpointCommandAdmission(job cloud.AgentJob, cfg jobSequenceConfig, devices []string) ([]string, error) {
	admission := job.CheckpointAdmission
	if admission != nil {
		required := job.CheckpointRequirement
		if required == nil || required.Validate() != nil || required.InstanceID != cfg.InstanceID || required.ID != admission.ID || required.ArtifactSHA256 != admission.ArtifactSHA256 {
			return nil, fmt.Errorf("main has no matching durable allocation checkpoint requirement")
		}
	}
	ctx, cancel := context.WithDeadline(context.Background(), cfg.StartTime.Add(cfg.MaxTime))
	defer cancel()
	uuids, err := runner.ObserveGPUUUIDs(ctx, devices)
	if err != nil {
		return nil, err
	}
	if admission == nil {
		return uuids, nil
	}
	checkpoint, err := readAllocationCheckpoint(cfg.R2Bucket, cfg.InstanceID, admission.ID)
	if err != nil {
		return nil, err
	}
	if checkpoint == nil || checkpoint.State != "continued" || checkpoint.ConsumerJobID != job.ID || checkpoint.ConsumerRunID != job.RunID || checkpoint.DecisionRequestID != admission.DecisionRequestID || checkpoint.ArtifactSHA256 != admission.ArtifactSHA256 || !checkpointUUIDsMatch(checkpoint.GPUUUIDs, uuids) || !checkpointUUIDsMatch(checkpoint.GPUUUIDs, admission.GPUUUIDs) || time.Now().Unix() >= checkpoint.ExpiresAtUnix {
		return nil, fmt.Errorf("exact allocation checkpoint admission is absent, changed, expired, or does not identify this consumer")
	}
	root, err := os.OpenRoot(job.Dir)
	if err != nil {
		return nil, err
	}
	defer root.Close()
	relative, err := filepath.Rel(job.Dir, admission.ArtifactPath)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return nil, fmt.Errorf("checkpoint artifact is outside the consumer attempt")
	}
	file, err := root.Open(relative)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	digest := sha256.New()
	if _, err := io.Copy(digest, file); err != nil {
		return nil, err
	}
	if hex.EncodeToString(digest.Sum(nil)) != checkpoint.ArtifactSHA256 {
		return nil, fmt.Errorf("frozen checkpoint artifact changed before command admission")
	}
	return uuids, nil
}
