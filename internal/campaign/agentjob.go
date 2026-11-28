package campaign

import (
	"context"
	"database/sql"
	"fmt"
	"path"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/cloudneeds"
	"github.com/osteele/weft/internal/commandintent"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/runner"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/workdir"
)

var resolveCloudNeedsFunc = cloudneeds.ResolveSpecs

func newAgentJob(job *db.Job, remoteDir string) cloud.AgentJob {
	runID := int64(0)
	if job.LatestRunID != nil {
		runID = *job.LatestRunID
	}
	// A pinned command is compared with the recorded source root, not a
	// directory inferred from the command's own cd target.
	agentJob := cloud.AgentJob{
		ID:                          job.ID,
		RunID:                       runID,
		Command:                     job.Command,
		Dir:                         remoteDir,
		Tags:                        append([]string(nil), job.Tags...),
		Priority:                    job.Priority,
		UsesGPU:                     job.UsesGPU(),
		GPUClass:                    job.GPUClass,
		GPUCount:                    job.RequestedGPUCount(),
		GPUCapacityGB:               job.RequestedGPUCapacityGB(),
		Interconnect:                job.RequestedInterconnect(),
		Platform:                    job.RequestedPlatform(),
		CPUCores:                    job.RequestedCPUCores(),
		SetupPolicy:                 job.SetupPolicy,
		WallTimeSeconds:             int(job.WallTime() / time.Second),
		GPUIdleTimeoutSeconds:       job.GPUIdleTimeoutOverride(),
		StdoutSilenceTimeoutSeconds: job.StdoutSilenceTimeoutOverride(),
		OutputDirs:                  append([]string(nil), job.OutputDirs...),
		Outputs:                     append([]string(nil), job.Outputs...),
		Produces:                    append([]string(nil), job.Produces...),
		Needs:                       append([]string(nil), job.Needs...),
		Inputs:                      append([]string(nil), job.Inputs...),
		BestEffortInputs:            append([]string(nil), job.BestEffortInputs...),
		Env:                         append([]string(nil), job.EnvVars...),
	}
	if job.CLIResourceOverrides != nil && job.CLIResourceOverrides.MaxSpendCents != nil {
		value := *job.CLIResourceOverrides.MaxSpendCents
		agentJob.MaxSpendCents = &value
	}
	if job.Metadata != nil && job.Metadata.Source != nil && job.Metadata.Source.Pin != nil {
		agentJob.Command = dataloc.StripRedundantSourceRootCd(job.Command, job.WorkingDir)
		agentJob.SourceManifestSHA256 = job.Metadata.Source.Pin.Hash
		agentJob.SourceRootCount = len(job.Metadata.Source.Pin.Roots)
	} else {
		agentJob.Command = job.EffectiveCommand()
	}
	if job.Metadata != nil && job.Metadata.AllocationCheckpoint != nil {
		spec := *job.Metadata.AllocationCheckpoint
		agentJob.AllocationCheckpoint = &spec
		agentJob.Command = commandintent.RentalAllocationCheckpointProtocolGuard + agentJob.Command
	}
	if job.Metadata != nil && job.Metadata.CheckpointRequirement != nil {
		requirement := *job.Metadata.CheckpointRequirement
		agentJob.CheckpointRequirement = &requirement
		agentJob.Command = commandintent.RentalAllocationCheckpointAdmissionGuard + agentJob.Command
	}
	if agentJob.GPUCapacityGB > 0 {
		// A previously deployed agent that ignores gpu_capacity_gb must not
		// execute the workload. Only the current runner sets this after preflight.
		agentJob.Command = commandintent.RentalGPUCapacityGuard + agentJob.Command
	}
	if job.GPUMemGB != nil {
		agentJob.GPUMemGB = *job.GPUMemGB
	}
	if agentJob.MaxSpendCents != nil && *agentJob.MaxSpendCents > 0 {
		agentJob.Command = commandintent.JobSpendProtocolGuard + agentJob.Command
	}
	return agentJob
}

func newCloudAgentJob(job *db.Job, remoteDir string) (cloud.AgentJob, error) {
	if job == nil {
		return cloud.AgentJob{}, fmt.Errorf("job is nil")
	}
	if job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return cloud.AgentJob{}, fmt.Errorf("job %s missing non-zero latest_run_id", ids.FormatJobID(job.ID))
	}
	agentJob := newAgentJob(job, remoteDir)
	env, err := secrets.ResolveEnvVars(agentJob.Env)
	if err != nil {
		return cloud.AgentJob{}, err
	}
	agentJob.Env = env
	if agentJob.RunID <= 0 {
		return cloud.AgentJob{}, fmt.Errorf("job %s produced invalid run_id=%d", ids.FormatJobID(job.ID), agentJob.RunID)
	}
	return agentJob, nil
}

func attachAgentJobPayloads(database *sql.DB, jobID int64, agentJob *cloud.AgentJob) error {
	if agentJob == nil {
		return fmt.Errorf("agent job is nil")
	}
	rows, err := db.ListJobPayloads(context.Background(), database, jobID)
	if err != nil {
		return err
	}
	for _, payload := range rows {
		agentJob.Payloads = append(agentJob.Payloads, dataplane.JobPayload{
			Name: payload.Name, SizeBytes: payload.SizeBytes, SHA256: payload.SHA256, R2Key: payload.R2Key,
		})
	}
	return nil
}

// remoteDirForAttempt returns the rental project directory for the job's
// claimed physical attempt: <attempt tree>/<project basename>, where the
// attempt tree is cloud.AttemptRootDir(job.ID, run). Sibling and extra source
// roots are materialized adjacent to it inside the same attempt tree
// (sourceMountsFromManifest, sourceMappingsFromManifest), so every launch,
// reuse, move, retry, hedge, and packed-slot payload executes in a tree no
// other job or physical attempt shares. The physical identity must already be
// claimed: a missing or zero latest_run_id is rejected, never replaced by a
// job-only or shared directory. A job without local source uses a private
// project directory inside its own attempt tree.
func remoteDirForAttempt(job *db.Job) (string, error) {
	if job == nil {
		return "", fmt.Errorf("job is nil")
	}
	if job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return "", fmt.Errorf("job %s missing non-zero latest_run_id for its exact-attempt tree", ids.FormatJobID(job.ID))
	}
	localDir := workdir.ResolveLocal(sourceWorkingDirForJob(job))
	if localDir == "" {
		return cloud.AttemptSourceDir(job.ID, *job.LatestRunID, "project")
	}
	return cloud.AttemptSourceDir(job.ID, *job.LatestRunID, path.Base(localDir))
}

// resolveCloudNeedsForJob resolves the consumer's --needs specs into exact
// R2-backed CloudNeeds against the current state of each producer. A producer
// sharing the consumer's rental is treated like any other: its artifact must
// be published by its authoritative attempt before the consumer is admitted.
//
// The consumer job is re-read from the database so that a stale in-memory
// struct cannot drop Needs captured after submission.
func resolveCloudNeedsForJob(
	ctx context.Context,
	database *sql.DB,
	client *r2.Client,
	job *db.Job,
) ([]cloud.CloudNeed, error) {
	if job == nil {
		return nil, fmt.Errorf("job is nil")
	}
	fresh, err := db.GetJobByID(database, job.ID)
	if err != nil {
		return nil, fmt.Errorf("read job %s before dependency resolution: %w", ids.FormatJobID(job.ID), err)
	}
	if fresh == nil {
		return nil, fmt.Errorf("job %s is no longer available for dependency resolution", ids.FormatJobID(job.ID))
	}
	if err := cloudConsumerWithdrawal(fresh); err != nil {
		return nil, err
	}
	job.Needs = fresh.Needs
	job.Metadata = fresh.Metadata
	cloudNeeds, err := ClassifyNeedsForLaunch(ctx, database, client, job)
	if err != nil {
		return nil, err
	}
	if err := assertNeedsClassified(job, cloudNeeds); err != nil {
		return nil, err
	}
	return cloudNeeds, nil
}

// assertNeedsClassified refuses a rental launch unless every declared need
// has an exact R2 backing. A producer reference, a shared launch, an equal
// source pin, or local producer bytes are never a substitute for a staged
// CloudNeed.
func assertNeedsClassified(job *db.Job, cloudNeeds []cloud.CloudNeed) error {
	if len(job.Needs) == 0 {
		return nil
	}
	resolvedSpecs := make(map[string]bool, len(cloudNeeds))
	for _, n := range cloudNeeds {
		if n.R2Key == "" {
			continue
		}
		resolvedSpecs[n.Spec] = true
	}
	for _, spec := range job.Needs {
		if resolvedSpecs[spec] {
			continue
		}
		if _, err := runner.ParseNeedsSpec(spec); err != nil {
			return fmt.Errorf("invariant check parse --needs %q: %w", spec, err)
		}
		return fmt.Errorf(
			"--needs %q for job %s has no R2-backed CloudNeed (cloudNeeds=%d): "+
				"this indicates dropped dependency metadata; "+
				"refusing to launch because the user command would crash on missing input",
			spec, ids.FormatJobID(job.ID), len(cloudNeeds),
		)
	}
	return nil
}
