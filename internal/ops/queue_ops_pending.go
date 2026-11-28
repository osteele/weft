package ops

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/ssh"
)

var errQueueConnection = errors.New("queue connection error")

// QueuePriorityResult reports the outcome of a move-to-front request.
type QueuePriorityResult struct {
	Moved    bool
	Deferred bool
}

func queueOpTimeout(opts ExecuteOptions) time.Duration {
	if opts.Timeout > 0 {
		return opts.Timeout
	}
	return TimeoutNormal.Duration()
}

func queueEnvVarsForJob(job *db.Job, envVars []string) []string {
	if job == nil {
		return nil
	}
	if envVars == nil {
		envVars = job.EnvVars
	}
	merged := append([]string(nil), envVars...)
	// Only inject CUDA_VISIBLE_DEVICES for explicit GPU device jobs.
	// GPU class-based jobs resolve the device at runtime on the remote host.
	if job.GPU != "" && job.GPUClass == "" && !hasCUDAEnvVar(merged) {
		merged = append(merged, "CUDA_VISIBLE_DEVICES="+job.GPU)
	}
	return merged
}

func hasCUDAEnvVar(envVars []string) bool {
	for _, ev := range envVars {
		if strings.HasPrefix(ev, "CUDA_VISIBLE_DEVICES=") {
			return true
		}
	}
	return false
}

// queueEntryForJob rebuilds the canonical queue entry for a queued job.
// Payloads and artifact needs are re-read from the database and their
// fail-closed command guards re-applied, so every rebuilt entry (describe
// edits, deferred updates, requeues) stages exactly what admission accepted.
// Pinned closures and R2-pull jobs resolve producer needs for agent-side staging.
func queueEntryForJob(database *sql.DB, job *db.Job, envVars []string, depSpec string) (opsqueue.QueueEntry, error) {
	entry, err := queueMetadataEntryForJob(database, job, envVars, depSpec)
	if err != nil {
		return opsqueue.QueueEntry{}, err
	}
	if jobRunsSourceIsolated(job) {
		entry.ArtifactNeeds, err = resolveR2QueueNeeds(database, job, defaultR2Client)
		if err != nil {
			return opsqueue.QueueEntry{}, err
		}
		entry.Command = artifactNeedsGuardedCommand(entry.Command, entry.ArtifactNeeds)
	}
	return entry, nil
}

// queueMetadataEntryForJob describes desired metadata without asserting that
// producer outputs exist. Only an execution-held adoption may publish this form.
func queueMetadataEntryForJob(database *sql.DB, job *db.Job, envVars []string, depSpec string) (opsqueue.QueueEntry, error) {
	payloads, err := queuePayloadsForJob(database, job.ID)
	if err != nil {
		return opsqueue.QueueEntry{}, fmt.Errorf("list job payloads: %w", err)
	}
	// Normalize only submitted pins, before rebuilding command guards.
	// R2 transport alone does not make a legacy command source-pinned.
	command := job.Command
	if job.Metadata != nil && job.Metadata.Source != nil && job.Metadata.Source.Pin != nil {
		command = dataloc.StripRedundantSourceRootCd(command, job.WorkingDir)
	}
	command = payloadGuardedCommand(command, payloads)
	command = gpuCapacityGuardedCommand(command, job.RequestedGPUCapacityGB())
	entry := opsqueue.QueueEntry{
		JobID:                       job.ID,
		WorkingDir:                  job.WorkingDir,
		Command:                     command,
		Description:                 job.Description,
		EnvVars:                     queueEnvVarsForJob(job, envVars),
		DepSpec:                     depSpec,
		CPUAllotment:                job.CPUAllotment,
		GPU:                         job.GPU,
		GPUClass:                    job.GPUClass,
		GPUCount:                    job.RequestedGPUCount(),
		GPUCapacityGB:               job.RequestedGPUCapacityGB(),
		GPUMemGB:                    job.GPUMemGB,
		Interconnect:                job.RequestedInterconnect(),
		Platform:                    job.RequestedPlatform(),
		CPUCores:                    job.RequestedCPUCores(),
		CPUReserveCores:             job.RequestedCPUReserveCores(),
		RAMReservationKB:            jobRAMReservationKB(job),
		WallTimeSeconds:             int(job.WallTime() / time.Second),
		GPUIdleTimeoutSeconds:       job.GPUIdleTimeoutOverride(),
		StdoutSilenceTimeoutSeconds: job.StdoutSilenceTimeoutOverride(),
		Tags:                        job.Tags,
		OutputDirs:                  job.OutputDirs,
		Outputs:                     job.Outputs,
		Produces:                    job.Produces,
		Needs:                       job.Needs,
		Payloads:                    payloads,
		SetupPolicy:                 job.SetupPolicy,
	}
	if job.LatestRunID != nil {
		entry.RunID = *job.LatestRunID
	}
	return entry, nil
}

func applyQueueUpdate(database *sql.DB, snapshot *db.Job, timeout time.Duration, updateID int64) error {
	if snapshot == nil || snapshot.LatestRunID == nil || updateID <= 0 {
		return fmt.Errorf("queued update requires an exact attempt and outbox identity")
	}
	job, err := db.GetJobByID(database, snapshot.ID)
	if err != nil {
		return err
	}
	if job == nil || job.LatestRunID == nil || *job.LatestRunID != *snapshot.LatestRunID ||
		job.Host != snapshot.Host || job.EffectiveStatus() != db.StatusQueued {
		return fmt.Errorf("job %s changed attempt, host, or queued state before update", ids.FormatJobID(snapshot.ID))
	}
	entry, err := queueMetadataEntryForJob(database, job, job.EnvVars, job.DepSpec)
	if err != nil {
		return err
	}
	var needsErr error
	manifest, pinned, err := pinnedQueueSourceManifest(job)
	if err != nil {
		return err
	}
	if pinned {
		entry.SourceManifest = manifest
		entry.SourceSHA256 = manifest.SHA256
		entry.SourceR2Key = dataplane.SourceClosureReceiptV2(manifest.SHA256)
	}
	entry.EnvVars, err = secrets.ResolveEnvVars(entry.EnvVars)
	if err != nil {
		return err
	}
	command := opsqueue.NewUpdateCommand(entry, updateID)
	transport, err := queueTransportForHost(job.Host)
	if err != nil {
		return err
	}
	state, err := queueStateForUpdate(job.Host, transport, timeout)
	if err != nil {
		return err
	}
	if state.QueuedUpdateAcknowledgmentVersion < opsqueue.QueueUpdateAcknowledgmentVersionV1 {
		return fmt.Errorf("host %s does not report queued-update acknowledgments; refusing an unconfirmable update", job.Host)
	}
	if state.QueueProtocolVersion < command.ProtocolVersion {
		return fmt.Errorf("host %s queue protocol %d cannot apply queued updates requiring %d; update its agent first",
			job.Host, state.QueueProtocolVersion, command.ProtocolVersion)
	}
	var payload *opsqueue.RunnerPayloadState
	if pinned && state.QueueProtocolVersion >= opsqueue.QueueProtocolVersionQueuedAdoption {
		observed, err := inspectQueuedSource(job.Host, transport, job.ID, state, timeout)
		if err != nil {
			return err
		}
		payload = &observed.Payload
		if payload.RunID != entry.RunID {
			return fmt.Errorf("receiver holds physical attempt %d, not requested attempt %d", payload.RunID, entry.RunID)
		}
		if payload.UpdateID > updateID {
			return fmt.Errorf("receiver already holds newer queued update %d", payload.UpdateID)
		}
		if payload.SourceManifestSHA256 != manifest.SHA256 {
			if payload.UpdateID == updateID {
				return fmt.Errorf("receiver update %d has a conflicting source", updateID)
			}
			return publishHeldQueueUpdate(job.Host, entry, updateID, payload.SourceManifestSHA256, timeout)
		}
	}
	if jobRunsSourceIsolated(job) {
		entry.ArtifactNeeds, needsErr = resolveR2QueueNeeds(database, job, defaultR2Client)
		if needsErr == nil {
			entry.Command = artifactNeedsGuardedCommand(entry.Command, entry.ArtifactNeeds)
		}
	}
	command = opsqueue.NewUpdateCommand(entry, updateID)
	if payload != nil {
		wanted := opsqueue.ObserveQueuedPayload(command.Job)
		if payload.UpdateID == updateID {
			if payload.CommandSHA256 != wanted.CommandSHA256 {
				return fmt.Errorf("receiver update %d does not match this intent's command", updateID)
			}
			if !payload.QueuedUpdateHeld {
				return needsErr
			}
			if needsErr != nil {
				return fmt.Errorf("queued metadata adoption confirmed (update %d); execution remains held: %w", updateID, needsErr)
			}
		} else if needsErr != nil {
			return publishHeldQueueUpdate(job.Host, entry, updateID, payload.SourceManifestSHA256, timeout)
		}
	}
	if needsErr != nil {
		return needsErr
	}
	// Deferred input propagation: the queue runner stages no HF inputs, so a
	// queued edit that changed the selection must stage the current required
	// and best-effort inputs with the same contract as initial dispatch
	// (appendJobToQueueWithSourceManifest). Required inputs stay required — a
	// failure keeps the deferred intent pending instead of publishing an
	// executable update whose selection is not on the host — and a best-effort
	// asset that cannot stage is reported without blocking the update. An
	// explicit clear stages nothing.
	skipped, err := ensureHFInputsAvailable(database, job.Host, job.Inputs, job.BestEffortInputs, timeout)
	for _, skip := range skipped {
		slog.Warn("dispatching without best-effort input", "job_id", job.ID, "host", job.Host, "error", skip)
		oplog.LogJob(oplog.OpJobSync, job.ID, job.Host,
			oplog.WithDetail("best-effort input not staged; dispatching without it"),
			oplog.WithError(skip),
		)
	}
	if err != nil {
		return fmt.Errorf("prepare HF inputs on %s: %w", job.Host, err)
	}
	if err := appendQueueCommand(job.Host, command, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
		return err
	}
	if transport == queueTransportR2Pull {
		recordQueueDispatchOK(database, job.ID)
	}
	return nil
}

func queueUpdateAcknowledgment(job *db.Job, updateID int64, timeout time.Duration) (bool, string, error) {
	if job == nil || job.LatestRunID == nil || updateID <= 0 {
		return false, "", fmt.Errorf("queued update acknowledgement requires an exact attempt")
	}
	transport, err := queueTransportForHost(job.Host)
	if err != nil {
		return false, "", err
	}
	state, err := queueStateForUpdate(job.Host, transport, timeout)
	if err != nil {
		return false, "", err
	}
	acknowledged, refusal := interpretQueueUpdateAcknowledgment(job, updateID, state)
	return acknowledged, refusal, nil
}

func interpretQueueUpdateAcknowledgment(job *db.Job, updateID int64, state *opsqueue.RunnerState) (bool, string) {
	if job == nil || job.LatestRunID == nil || updateID <= 0 || state == nil {
		return false, ""
	}
	key := strconv.FormatInt(updateID, 10)
	if rejected, ok := state.RefusedUpdates[key]; ok && rejected.JobID == job.ID && rejected.RunID == *job.LatestRunID && rejected.UpdateID == updateID {
		return false, rejected.Reason
	}
	if applied, ok := state.AppliedUpdates[key]; ok && applied.JobID == job.ID && applied.RunID == *job.LatestRunID && applied.UpdateID == updateID {
		return true, ""
	}
	return false, ""
}

func publishHeldQueueUpdate(host string, entry opsqueue.QueueEntry, updateID int64, expectedSource string, timeout time.Duration) error {
	entry.ArtifactNeeds = nil
	adoption := opsqueue.NewAdoptQueuedUpdateCommand(entry, updateID, expectedSource)
	if err := appendQueueCommand(host, adoption, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
		return err
	}
	return fmt.Errorf("queued metadata adoption submitted (update %d); awaiting exact receiver acknowledgement before execution readiness", updateID)
}

func queueStateForUpdate(host, transport string, timeout time.Duration) (*opsqueue.RunnerState, error) {
	if transport == queueTransportR2Pull {
		return fetchR2RunnerState(host)
	}
	stdout, stderr, err := ssh.RunWithTimeout(host, "cat "+opsqueue.StateFilePath(), timeout)
	if err != nil {
		if ssh.IsConnectionError(stderr) || ssh.IsConnectionError(err.Error()) {
			return nil, fmt.Errorf("%w: %s", errQueueConnection, strings.TrimSpace(stderr))
		}
		return nil, fmt.Errorf("read queue update receiver on %s: %w", host, err)
	}
	var state opsqueue.RunnerState
	if err := json.Unmarshal([]byte(stdout), &state); err != nil {
		return nil, fmt.Errorf("decode queue update receiver on %s: %w", host, err)
	}
	age := time.Since(time.Unix(state.UpdatedAt, 0))
	if state.UpdatedAt <= 0 || age > inventoryStateMaxAge || age < -inventoryStateMaxAge {
		return nil, fmt.Errorf("queue update receiver on %s has no fresh observation", host)
	}
	return &state, nil
}

func applyQueuePriority(host string, jobID int64, timeout time.Duration) (bool, error) {
	if hostUsesR2Queue(host) {
		state, err := fetchR2RunnerState(host)
		if err != nil {
			return false, fmt.Errorf("%w: %v", errQueueConnection, err)
		}
		position := -1
		for i, id := range state.Pending {
			if id == jobID {
				position = i
				break
			}
		}
		if position < 0 {
			return false, fmt.Errorf("job %s not found in queue", ids.FormatJobID(jobID))
		}
		if position == 0 {
			return false, nil
		}
		cmd := opsqueue.NewPriorityCommand(jobID)
		if err := appendQueueCommand(host, cmd, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
			return false, err
		}
		return true, nil
	}
	stateFile := opsqueue.StateFilePath()
	checkCmd := fmt.Sprintf("jq -e '.pending | index(%d) != null' %s 2>/dev/null && echo YES || echo NO", jobID, stateFile)
	stdout, stderr, err := ssh.RunWithTimeout(host, checkCmd, timeout)
	if err != nil {
		if ssh.IsConnectionError(stderr) || ssh.IsConnectionError(err.Error()) {
			return false, fmt.Errorf("%w: %s", errQueueConnection, strings.TrimSpace(stderr))
		}
		return false, fmt.Errorf("check job %s in queue: %s", ids.FormatJobID(jobID), ssh.FriendlyError(host, stderr, err))
	}

	result := strings.TrimSpace(stdout)
	if result != "YES" {
		return false, fmt.Errorf("job %s not found in queue", ids.FormatJobID(jobID))
	}

	frontCmd := fmt.Sprintf("jq -r '.pending[0] // \"\"' %s 2>/dev/null", stateFile)
	frontStdout, _, _ := ssh.RunWithTimeout(host, frontCmd, timeout)
	if strings.TrimSpace(frontStdout) == fmt.Sprintf("%d", jobID) {
		return false, nil
	}

	cmd := opsqueue.NewPriorityCommand(jobID)
	if err := appendQueueCommand(host, cmd, opsqueue.AppendCommandOptions{Timeout: timeout}); err != nil {
		if isQueueConnectionError(err) {
			return false, fmt.Errorf("%w: %s", errQueueConnection, err.Error())
		}
		return false, err
	}

	return true, nil
}

func isQueueConnectionError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errQueueConnection) {
		return true
	}
	var qaErr *opsqueue.QueueAppendError
	if errors.As(err, &qaErr) && qaErr.IsConnectionError() {
		return true
	}
	return ssh.IsConnectionError(err.Error())
}

func ensureDeferredQueueOp(database *sql.DB, job *db.Job, op string) error {
	if job == nil {
		return fmt.Errorf("job is nil")
	}
	pending, err := db.HasPendingOperation(database, job.ID, op)
	if err != nil {
		return err
	}
	if pending {
		return nil
	}
	return db.AddDeferredOperation(database, job.Host, op, job.ID, "")
}

// CheckQueueEditAttempt requires fresh receiver evidence that the exact attempt
// remains pending before an execution-field edit may mutate local state.
func CheckQueueEditAttempt(job *db.Job, timeout time.Duration) error {
	if job == nil || job.LatestRunID == nil || *job.LatestRunID <= 0 || job.Host == "" {
		return fmt.Errorf("exact queued attempt is unavailable")
	}
	transport, err := queueTransportForHost(job.Host)
	if err != nil {
		return fmt.Errorf("runner state could not be confirmed on %s: %w", job.Host, err)
	}
	state, err := queueStateForUpdate(job.Host, transport, timeout)
	if err != nil {
		return fmt.Errorf("runner state could not be confirmed on %s: %w", job.Host, err)
	}
	return checkQueueEditAttemptState(job, state)
}

func checkQueueEditAttemptState(job *db.Job, state *opsqueue.RunnerState) error {
	if job == nil || job.LatestRunID == nil || *job.LatestRunID <= 0 || state == nil {
		return fmt.Errorf("runner state could not be confirmed")
	}
	if state.QueueProtocolVersion < opsqueue.QueueProtocolVersionQueuedUpdate || state.QueuedUpdateAcknowledgmentVersion < opsqueue.QueueUpdateAcknowledgmentVersionV1 {
		return fmt.Errorf("runner state could not be confirmed: runner does not report compatible queued-update state and acknowledgments")
	}
	id := strconv.FormatInt(job.ID, 10)
	if preparing, ok := state.Preparing[id]; ok && preparing.RunID == *job.LatestRunID {
		return fmt.Errorf("attempt %d is preparing on %s", *job.LatestRunID, job.Host)
	}
	if running, ok := state.Running[id]; ok && running.RunID == *job.LatestRunID {
		return fmt.Errorf("attempt %d is running on %s", *job.LatestRunID, job.Host)
	}
	if finished, ok := state.Finished[id]; ok && (finished.RunID == 0 || finished.RunID == *job.LatestRunID) {
		return fmt.Errorf("attempt %d is finished on %s", *job.LatestRunID, job.Host)
	}
	if rejected, ok := state.Rejected[id]; ok && rejected.RunID == *job.LatestRunID {
		return fmt.Errorf("attempt %d is no longer pending on %s", *job.LatestRunID, job.Host)
	}
	if !slices.Contains(state.Pending, job.ID) {
		return fmt.Errorf("attempt %d is not pending on %s", *job.LatestRunID, job.Host)
	}
	pendingRunID, observed := state.PendingRuns[id]
	if !observed {
		return fmt.Errorf("runner state could not be confirmed: pending attempt ID is unavailable")
	}
	if pendingRunID != *job.LatestRunID {
		return fmt.Errorf("attempt %d is not pending on %s (runner holds attempt %d)", *job.LatestRunID, job.Host, pendingRunID)
	}
	return nil
}

// RequestQueueUpdate durably binds refresh intent to a physical attempt, then
// publishes it for the runner's queued-only admission loop. Publication is not
// proof of application; any failed or unknown publication retains the intent.
func RequestQueueUpdate(database *sql.DB, job *db.Job, opts ExecuteOptions) (Result, error) {
	if job == nil {
		return Result{}, fmt.Errorf("job is nil")
	}
	if job.EffectiveStatus() != db.StatusQueued {
		return Result{}, fmt.Errorf("job %s (status: %s): %w", ids.FormatJobID(job.ID), job.EffectiveStatus(), ErrNotQueued)
	}
	if !job.UsesQueueRunner() {
		return Result{}, fmt.Errorf("queue updates only supported for queue-runner jobs")
	}

	if job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return Result{}, fmt.Errorf("job %s has no exact queued attempt", ids.FormatJobID(job.ID))
	}
	payload, err := json.Marshal(queuedUpdateAttempt{RunID: *job.LatestRunID})
	if err != nil {
		return Result{}, err
	}
	updateID, err := db.AddDeferredOperationReturningID(database, job.Host, db.OpUpdateQueuedJob, job.ID, string(payload))
	if err != nil {
		return Result{}, err
	}
	timeout := queueOpTimeout(opts)
	if err := applyQueueUpdate(database, job, timeout, updateID); err != nil {
		if isQueueConnectionError(err) {
			return Result{
				Success:  true,
				Deferred: true,
				JobID:    job.ID,
				Message:  fmt.Sprintf("Job %s update pending (host unreachable)", ids.FormatJobID(job.ID)),
			}, nil
		}
		return Result{}, err
	}

	acknowledged, refusal, ackErr := queueUpdateAcknowledgment(job, updateID, timeout)
	if ackErr != nil {
		return Result{Success: true, Deferred: true, JobID: job.ID, Message: fmt.Sprintf("Job %s update published; runner state is unknown, application remains pending: %v", ids.FormatJobID(job.ID), ackErr)}, nil
	}
	if refusal != "" {
		return Result{}, fmt.Errorf("queued edit not applied by %s: %s", job.Host, refusal)
	}
	if !acknowledged {
		return Result{Success: true, Deferred: true, JobID: job.ID, Message: fmt.Sprintf("Job %s update published; awaiting runner acknowledgement", ids.FormatJobID(job.ID))}, nil
	}
	if err := clearQueuedUpdatesThrough(database, job.ID, job.Host, updateID); err != nil {
		return Result{}, fmt.Errorf("queued update published but intent cleanup remains pending: %w", err)
	}
	return Result{
		Success: true,
		JobID:   job.ID,
		Message: fmt.Sprintf("Job %s queued update published for attempt %d", ids.FormatJobID(job.ID), *job.LatestRunID),
	}, nil
}

type queuedUpdateAttempt struct {
	RunID int64 `json:"run_id"`
}

func clearQueuedUpdatesThrough(database *sql.DB, jobID int64, host string, updateID int64) error {
	// A newer tag mutation can commit during the network call. Only this
	// publication and older intents are covered; newer outbox IDs survive.
	_, err := database.Exec(`DELETE FROM deferred_operations
		WHERE job_id = ? AND host = ? AND operation = ? AND id <= ?`,
		jobID, host, db.OpUpdateQueuedJob, updateID)
	return err
}

// RequestQueuePriority records a move-to-front request and attempts to apply it immediately.
// If the host is unreachable, the operation remains pending for the next sync.
func RequestQueuePriority(database *sql.DB, job *db.Job, opts ExecuteOptions) (QueuePriorityResult, error) {
	if job == nil {
		return QueuePriorityResult{}, fmt.Errorf("job is nil")
	}
	if job.EffectiveStatus() != db.StatusQueued {
		return QueuePriorityResult{}, fmt.Errorf("job %s (status: %s): %w", ids.FormatJobID(job.ID), job.EffectiveStatus(), ErrNotQueued)
	}
	if !job.UsesQueueRunner() {
		return QueuePriorityResult{}, fmt.Errorf("queue priority only supported for queue-runner jobs")
	}

	if err := ensureDeferredQueueOp(database, job, db.OpMoveToFront); err != nil {
		return QueuePriorityResult{}, err
	}

	timeout := queueOpTimeout(opts)
	moved, err := applyQueuePriority(job.Host, job.ID, timeout)
	if err != nil {
		if isQueueConnectionError(err) {
			return QueuePriorityResult{Deferred: true}, nil
		}
		if delErr := db.DeletePendingOperation(database, job.ID, db.OpMoveToFront); delErr != nil {
			slog.Warn("failed to delete pending op", "component", "sync", "job_id", job.ID, "error", delErr)
		}
		return QueuePriorityResult{}, err
	}

	if err := db.DeletePendingOperation(database, job.ID, db.OpMoveToFront); err != nil {
		slog.Warn("failed to delete pending op", "component", "sync", "job_id", job.ID, "error", err)
	}
	if moved {
		if err := db.SetQueuedAtBefore(database, job.ID, job.Host); err != nil {
			slog.Warn("failed to update queued_at", "component", "sync", "job_id", job.ID, "error", err)
		}
	}
	return QueuePriorityResult{Moved: moved}, nil
}

// ProcessDeferredQueueOps applies pending queue operations for a host.
// Connection failures are treated as deferred work and do not return an error.
func ProcessDeferredQueueOps(database *sql.DB, host string, timeout time.Duration) (SyncResult, error) {
	ops, err := db.GetDeferredOperations(database, host)
	if err != nil {
		return SyncResult{}, err
	}

	var result SyncResult
	var refreshErrors []error
	for _, op := range ops {
		switch op.Operation {
		case db.OpRemoveQueued:
			job, err := db.GetJobByID(database, op.JobID)
			if err != nil {
				return result, err
			}
			if job == nil {
				_ = db.DeleteDeferredOperation(database, op.ID)
				continue
			}
			// If the job has been assigned back to this host, the cleanup request is stale.
			if job.Host == host {
				_ = db.DeleteDeferredOperation(database, op.ID)
				continue
			}
			cleanupJob := *job
			cleanupJob.Host = host
			if err := applyCancelToRemote(&cleanupJob, timeout); err != nil {
				if isQueueConnectionError(err) {
					return result, nil
				}
				return result, err
			}
			if err := db.DeleteDeferredOperation(database, op.ID); err != nil {
				slog.Warn("failed to delete deferred op", "component", "sync", "op_id", op.ID, "error", err)
			}
			result.HostContacted = true
		case db.OpUpdateQueuedJob:
			job, err := db.GetJobByID(database, op.JobID)
			if err != nil {
				refreshErrors = append(refreshErrors, fmt.Errorf("load queued update %d: %w", op.ID, err))
				continue
			}
			if job == nil || job.Host != host || job.EffectiveStatus() != db.StatusQueued ||
				!job.UsesQueueRunner() {
				if err := db.DeleteDeferredOperation(database, op.ID); err != nil {
					refreshErrors = append(refreshErrors, fmt.Errorf("clear obsolete queued update %d: %w", op.ID, err))
				}
				continue
			}
			var expected queuedUpdateAttempt
			if err := json.Unmarshal([]byte(op.Payload), &expected); err != nil || expected.RunID <= 0 {
				refreshErrors = append(refreshErrors, fmt.Errorf("queued update %d for job %s has no exact attempt binding; reissue its edit", op.ID, ids.FormatJobID(op.JobID)))
				continue
			}
			if job.LatestRunID == nil || *job.LatestRunID != expected.RunID {
				if err := db.DeleteDeferredOperation(database, op.ID); err != nil {
					refreshErrors = append(refreshErrors, fmt.Errorf("clear superseded queued update %d: %w", op.ID, err))
				}
				continue
			}
			if err := applyQueueUpdate(database, job, timeout, op.ID); err != nil {
				if isQueueConnectionError(err) {
					return result, errors.Join(refreshErrors...)
				}
				refreshErrors = append(refreshErrors, fmt.Errorf("publish queued update %d: %w", op.ID, err))
				continue
			}
			acknowledged, refusal, ackErr := queueUpdateAcknowledgment(job, op.ID, timeout)
			if ackErr != nil {
				refreshErrors = append(refreshErrors, fmt.Errorf("check queued update %d acknowledgement: %w", op.ID, ackErr))
				continue
			}
			if refusal != "" {
				message := fmt.Sprintf("queued edit not applied by %s: %s", host, refusal)
				block, _ := json.Marshal(struct {
					Summary string `json:"summary"`
				}{Summary: message})
				_ = db.SetJobPlacementBlocked(database, job.ID, string(block))
				_ = db.DeleteDeferredOperation(database, op.ID)
				refreshErrors = append(refreshErrors, fmt.Errorf("%s", message))
				continue
			}
			if !acknowledged {
				continue
			}
			var blocked struct {
				Summary string `json:"summary"`
			}
			if json.Unmarshal([]byte(job.PlacementBlockedJSON), &blocked) == nil && strings.HasPrefix(blocked.Summary, "queued edit not applied by ") {
				if err := db.SetJobPlacementBlocked(database, job.ID, ""); err != nil {
					refreshErrors = append(refreshErrors, fmt.Errorf("clear resolved queued-edit blocker for job %s: %w", ids.FormatJobID(job.ID), err))
				}
			}
			if err := clearQueuedUpdatesThrough(database, job.ID, host, op.ID); err != nil {
				refreshErrors = append(refreshErrors, fmt.Errorf("clear published queued updates through %d: %w", op.ID, err))
			}
			result.HostContacted = true
		case db.OpMoveToFront:
			job, err := db.GetJobByID(database, op.JobID)
			if err != nil {
				return result, err
			}
			if job == nil || job.Host != host || job.EffectiveStatus() != db.StatusQueued {
				_ = db.DeleteDeferredOperation(database, op.ID)
				continue
			}
			moved, err := applyQueuePriority(job.Host, job.ID, timeout)
			if err != nil {
				if isQueueConnectionError(err) {
					return result, nil
				}
				return result, err
			}
			if moved {
				if err := db.SetQueuedAtBefore(database, job.ID, job.Host); err != nil {
					slog.Warn("failed to update queued_at", "component", "sync", "job_id", job.ID, "error", err)
				}
			}
			if err := db.DeleteDeferredOperation(database, op.ID); err != nil {
				slog.Warn("failed to delete deferred op", "component", "sync", "op_id", op.ID, "error", err)
			}
			result.HostContacted = true
		default:
			continue
		}
	}

	return result, errors.Join(refreshErrors...)
}
