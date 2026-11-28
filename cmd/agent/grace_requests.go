package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/r2keys"
)

var (
	graceR2List          = r2ListContext
	graceR2ListRecursive = r2ListRecursiveContext
	graceR2Get           = r2GetContext
	graceR2Put           = r2PutContext
	graceR2Delete        = r2DeleteContext
)

// One rental agent owns the jobs inbox. Serialize its drains and terminal
// sweep, and retain local admission custody even when the R2 acknowledgment
// outcome is unknown. Existing durable decisions also survive agent re-exec.
var graceJobsMu sync.Mutex
var graceDecidedJobs = make(map[string]struct{})

// graceJobsRequestDecided is called with graceJobsMu held. A failed lookup
// stays unknown; neither admission nor teardown may replace its decision.
func graceJobsRequestDecided(bucket string, instanceID int64, requestID string) (bool, error) {
	key := controlplane.GraceCommandAckKey(instanceID, requestID)
	if _, decided := graceDecidedJobs[key]; decided {
		return true, nil
	}
	body, err := graceR2Get(context.Background(), bucket, key)
	if errors.Is(err, controlplane.ErrControlObjectNotFound) || err == nil && body == "" {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("request %s decision is unknown: %w", requestID, err)
	}
	var ack struct {
		RequestID string                        `json:"request_id"`
		Kind      controlplane.GraceCommandKind `json:"kind"`
		Accepted  *bool                         `json:"accepted"`
	}
	if err := json.Unmarshal([]byte(body), &ack); err != nil {
		return false, fmt.Errorf("request %s decision is unreadable: %w", requestID, err)
	}
	if ack.RequestID != requestID || ack.Kind != controlplane.GraceCommandJobs || ack.Accepted == nil {
		return false, fmt.Errorf("request %s decision does not identify a jobs admission outcome", requestID)
	}
	graceDecidedJobs[key] = struct{}{}
	return true, nil
}

type graceRequest struct {
	RequestID string
	Key       string
	Body      string
}

type hedgeExecutionEvidence struct {
	JobID            int64 `json:"job_id"`
	AttemptID        int64 `json:"attempt_id"`
	StartedUnix      int64 `json:"started_unix"`
	ObservedLiveUnix int64 `json:"observed_live_unix"`
}

type hedgeExecutionGrant struct {
	AttemptID     int64 `json:"attempt_id"`
	CohortID      int64 `json:"cohort_id"`
	GrantedAtUnix int64 `json:"granted_at_unix"`
	ExpiresAtUnix int64 `json:"expires_at_unix"`
}

type hedgePublicationGrant struct {
	AttemptID      int64 `json:"attempt_id"`
	CohortID       int64 `json:"cohort_id"`
	AuthorityEpoch int64 `json:"authority_epoch"`
	GrantedAtUnix  int64 `json:"granted_at_unix"`
	ExpiresAtUnix  int64 `json:"expires_at_unix"`
}

// readHedgeExecutionStarted returns positive command-start evidence. Read and
// parse errors remain unknown and are never converted into absence.
func readHedgeExecutionStarted(bucket string, jobID, attemptID int64) (hedgeExecutionEvidence, bool, error) {
	data, err := graceR2Get(context.Background(), bucket, r2keys.HedgeExecutionStarted(jobID, attemptID))
	if err != nil {
		return hedgeExecutionEvidence{}, false, err
	}
	var evidence hedgeExecutionEvidence
	if err := json.Unmarshal([]byte(data), &evidence); err != nil {
		return hedgeExecutionEvidence{}, false, fmt.Errorf("decode hedge execution evidence: %w", err)
	}
	if evidence.JobID != jobID || evidence.AttemptID != attemptID ||
		evidence.StartedUnix <= 0 || evidence.ObservedLiveUnix < evidence.StartedUnix {
		return hedgeExecutionEvidence{}, false, fmt.Errorf("hedge execution evidence identity mismatch")
	}
	return evidence, true, nil
}

func validHedgeExecutionGrant(bucket string, job cloud.AgentJob, now time.Time) error {
	if job.AttemptID <= 0 || job.CohortID <= 0 || job.SpeculativeDeadlineUnix <= now.Unix() {
		return fmt.Errorf("invalid or expired speculative attempt deadline")
	}
	data, err := graceR2Get(context.Background(), bucket, r2keys.HedgeExecutionGrant(job.AttemptID))
	if err != nil {
		return fmt.Errorf("read hedge execution grant: %w", err)
	}
	var grant hedgeExecutionGrant
	if err := json.Unmarshal([]byte(data), &grant); err != nil {
		return fmt.Errorf("decode hedge execution grant: %w", err)
	}
	if grant.AttemptID != job.AttemptID || grant.CohortID != job.CohortID ||
		grant.GrantedAtUnix <= 0 || grant.GrantedAtUnix > now.Unix() ||
		grant.ExpiresAtUnix <= now.Unix() || grant.ExpiresAtUnix <= grant.GrantedAtUnix ||
		grant.ExpiresAtUnix > job.SpeculativeDeadlineUnix {
		return fmt.Errorf("hedge execution grant is not valid for this attempt")
	}
	return nil
}

func validHedgePublicationGrant(ctx context.Context, bucket string, job cloud.AgentJob, now time.Time) (hedgePublicationGrant, error) {
	data, err := graceR2Get(ctx, bucket, r2keys.HedgePublicationGrant(job.AttemptID))
	if err != nil {
		return hedgePublicationGrant{}, fmt.Errorf("read hedge publication grant: %w", err)
	}
	var grant hedgePublicationGrant
	if err := json.Unmarshal([]byte(data), &grant); err != nil {
		return hedgePublicationGrant{}, fmt.Errorf("decode hedge publication grant: %w", err)
	}
	if grant.AttemptID != job.AttemptID || grant.CohortID != job.CohortID ||
		grant.AuthorityEpoch <= 0 || grant.GrantedAtUnix <= 0 || grant.GrantedAtUnix > now.Unix() ||
		(grant.ExpiresAtUnix > 0 && (grant.ExpiresAtUnix <= now.Unix() || grant.ExpiresAtUnix <= grant.GrantedAtUnix)) {
		return hedgePublicationGrant{}, fmt.Errorf("hedge publication grant is not valid for this attempt")
	}
	return grant, nil
}

var errHedgeAttemptCanceled = fmt.Errorf("hedge attempt canceled")

func putHedgeExecutionStarted(bucket string, job cloud.AgentJob, at time.Time) error {
	return putHedgeExecutionEvidence(bucket, job, at, at)
}

func putHedgeExecutionObservedLive(bucket string, job cloud.AgentJob, startedAt, observedAt time.Time) error {
	return putHedgeExecutionEvidence(bucket, job, startedAt, observedAt)
}

func putHedgeExecutionEvidence(bucket string, job cloud.AgentJob, startedAt, observedAt time.Time) error {
	if job.AttemptID <= 0 || job.ID <= 0 || startedAt.IsZero() || observedAt.IsZero() {
		return fmt.Errorf("missing hedge execution evidence identity or timestamp")
	}
	data, err := json.Marshal(hedgeExecutionEvidence{
		JobID: job.ID, AttemptID: job.AttemptID,
		StartedUnix: startedAt.Unix(), ObservedLiveUnix: observedAt.Unix(),
	})
	if err != nil {
		return err
	}
	return graceR2Put(context.Background(), bucket, r2keys.HedgeExecutionStarted(job.ID, job.AttemptID), string(data))
}

func hedgePublicationGrantActive(bucket string, attemptID int64, now time.Time) bool {
	if attemptID <= 0 {
		return false
	}
	data, err := graceR2Get(context.Background(), bucket, r2keys.HedgePublicationGrant(attemptID))
	if err != nil {
		return false
	}
	var grant hedgePublicationGrant
	if err := json.Unmarshal([]byte(data), &grant); err != nil {
		return false
	}
	return grant.AttemptID == attemptID && grant.CohortID > 0 &&
		grant.AuthorityEpoch > 0 && grant.GrantedAtUnix > 0 && grant.GrantedAtUnix <= now.Unix() &&
		(grant.ExpiresAtUnix == 0 || grant.ExpiresAtUnix > now.Unix() && grant.ExpiresAtUnix > grant.GrantedAtUnix)
}

func hedgeActiveAttemptMarkerPath(jobID int64) string {
	return fmt.Sprintf("%s/weft-hedge-active-attempt-%d", supervisorMarkerDir, jobID)
}

func trackHedgeJobAttempt(jobID, attemptID int64) {
	if jobID > 0 && attemptID > 0 {
		_ = os.WriteFile(hedgeActiveAttemptMarkerPath(jobID), []byte(fmt.Sprintf("%d\n", attemptID)), 0o600)
	}
}

func hedgeRetainedAttemptMarkerPath(attemptID int64) string {
	return fmt.Sprintf("%s/weft-hedge-retained-attempt-%d", supervisorMarkerDir, attemptID)
}

func isHedgeAttempt(job cloud.AgentJob) bool {
	return job.Speculative || job.CohortID > 0 || job.AttemptID > 0
}

func markHedgeJobRetained(jobID, attemptID int64) {
	if jobID <= 0 || attemptID <= 0 {
		return
	}
	_ = os.WriteFile(hedgeActiveAttemptMarkerPath(jobID), []byte(fmt.Sprintf("%d\n", attemptID)), 0o600)
	_ = os.WriteFile(hedgeRetainedAttemptMarkerPath(attemptID), []byte("retained\n"), 0o600)
}

// Ordinary manifest work has exclusive DB authority and needs no hedge grant.
func markOrdinaryJobRetained(jobID, attemptID int64) {
	if jobID <= 0 || attemptID <= 0 {
		return
	}
	_ = os.WriteFile(hedgeActiveAttemptMarkerPath(jobID), []byte(fmt.Sprintf("%d\n", attemptID)), 0o600)
	_ = os.WriteFile(hedgeRetainedAttemptMarkerPath(attemptID), []byte("ordinary\n"), 0o600)
}

func clearHedgeJobRetained(jobID int64) {
	if jobID > 0 {
		_ = os.Remove(hedgeActiveAttemptMarkerPath(jobID))
	}
}

func clearHedgeRetainedAttemptMarker(attemptID int64) {
	if attemptID > 0 {
		_ = os.Remove(hedgeRetainedAttemptMarkerPath(attemptID))
	}
}

// drainGraceJobRequests admits queued jobs requests in arrival order. A
// request whose pinned source would replace a workdir that is still in use
// (an admitted job, or a post-job publication still reading it) is deferred:
// it stays in R2 undecided, with no acknowledgment, and is retried at the
// next drain. Later requests for the same workdir are deferred behind it so
// admission order is preserved. Deferral is the only outcome for a busy
// workdir; it is never reported as a rejection, because the request is
// valid and will be admitted once the current user releases the tree.
//
// A request whose payload does not name each job's own protocol-6
// exact-attempt tree (admitGraceJobsLayout) is not valid: it is rejected as
// never started, before any source work, so a pre-cutover controller never
// gets shared-layout execution from an agent that advertises protocol 6.
func drainGraceJobRequests(bucket string, instanceID int64, onPhase func(string)) ([]cloud.AgentJob, error) {
	graceJobsMu.Lock()
	defer graceJobsMu.Unlock()
	retirement, err := readRentalRetirementLocked(bucket, instanceID)
	if err != nil {
		return nil, fmt.Errorf("rental admission ownership is unknown: %w", err)
	}
	if retirement != nil {
		return nil, errRentalAdmissionClosed
	}
	requests, err := listGraceRequests(context.Background(), bucket, controlplane.GraceJobsPrefix(instanceID))
	if err != nil {
		return nil, err
	}
	var jobs []cloud.AgentJob
	deferredDirs := map[string]bool{}
	for _, req := range requests {
		decided, err := graceJobsRequestDecided(bucket, instanceID, req.RequestID)
		if err != nil {
			fmt.Fprintf(os.Stderr, "retain jobs request without a known decision: %v\n", err)
			continue
		}
		if decided {
			continue
		}
		var payload controlplane.GraceJobsRequest
		if err := json.Unmarshal([]byte(req.Body), &payload); err != nil {
			ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandJobs, false, fmt.Sprintf("invalid jobs payload: %v", err))
			_ = graceR2Delete(context.Background(), bucket, req.Key)
			continue
		}
		if len(payload.Jobs) == 0 {
			ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandJobs, false, "empty jobs payload")
			_ = graceR2Delete(context.Background(), bucket, req.Key)
			continue
		}
		// Positive protocol-6 layout admission comes first: a payload that
		// does not name each job's own exact-attempt tree is refused with
		// the never-started rejection receipt before any source download,
		// extraction, phase change, or deferral.
		if err := admitGraceJobsLayout(payload); err != nil {
			fmt.Fprintf(os.Stderr, "refusing jobs request %s: %v\n", req.RequestID, err)
			ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandJobs, false, fmt.Sprintf("refused before start: %v", err))
			_ = graceR2Delete(context.Background(), bucket, req.Key)
			continue
		}
		if sourceUpdatesTouch(payload.Sources, deferredDirs) {
			continue
		}
		// Check every root before replacing any, so a request is never
		// half-applied and then deferred.
		err = sourceUpdatesBusy(payload.Sources)
		if err == nil {
			err = applySourceUpdates(bucket, payload.Sources, singleJobID(payload.Jobs), onPhase)
		}
		if err != nil {
			if errors.Is(err, errSourceWorkdirBusy) {
				// Keep the durable request and its pinned source payload in
				// R2. A later drain at a safe admission boundary retries once
				// the current user releases the tree.
				for _, upd := range payload.Sources {
					if dir := strings.TrimSpace(upd.RemoteDir); dir != "" {
						deferredDirs[filepath.Clean(dir)] = true
					}
				}
				fmt.Fprintf(os.Stderr, "deferring jobs request %s: %v\n", req.RequestID, err)
				continue
			}
			ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandJobs, false, fmt.Sprintf("failed to apply sources: %v", err))
			_ = graceR2Delete(context.Background(), bucket, req.Key)
			continue
		}
		jobs = append(jobs, payload.Jobs...)
		graceDecidedJobs[controlplane.GraceCommandAckKey(instanceID, req.RequestID)] = struct{}{}
		ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandJobs, true, "received")
		_ = graceR2Delete(context.Background(), bucket, req.Key)
	}
	return jobs, nil
}

// sourceUpdatesBusy reports the first root that would need replacement while
// still in use. Roots already holding the requested pin need no replacement
// and never block.
func sourceUpdatesBusy(updates []controlplane.SourceUpdate) error {
	for _, upd := range updates {
		if strings.TrimSpace(upd.RemoteDir) == "" {
			continue
		}
		if source, ok := sources.lookupSource(upd.RemoteDir); ok && source.r2Key == upd.R2Key && slices.Equal(source.blobs, upd.Blobs) && hasSourceMarkers(upd.RemoteDir) {
			continue
		}
		if err := activeSourceWorkdirs.busyError(upd.RemoteDir); err != nil {
			return err
		}
	}
	return nil
}

func sourceUpdatesTouch(updates []controlplane.SourceUpdate, dirs map[string]bool) bool {
	if len(dirs) == 0 {
		return false
	}
	for _, upd := range updates {
		if dir := strings.TrimSpace(upd.RemoteDir); dir != "" && dirs[filepath.Clean(dir)] {
			return true
		}
	}
	return false
}

// rejectUnadmittedAllocationCheckpointRequests discovers retained checkpoint
// records after restart and settles only requests with known decision custody.
func rejectUnadmittedAllocationCheckpointRequests(bucket string, instanceID int64, reason string) int {
	prefix := fmt.Sprintf("allocation-checkpoints/%d/", instanceID)
	names, err := graceR2ListRecursive(context.Background(), bucket, prefix)
	if err != nil {
		fmt.Fprintf(os.Stderr, "list allocation checkpoints at teardown: %v\n", err)
		return 0
	}
	ids := map[string]struct{}{}
	for _, name := range names {
		id, _, nested := strings.Cut(strings.Trim(name, "/"), "/")
		if nested && id != "" {
			ids[id] = struct{}{}
		}
	}
	rejected := 0
	for id := range ids {
		checkpoint, err := readAllocationCheckpoint(bucket, instanceID, id)
		if err != nil {
			fmt.Fprintf(os.Stderr, "retain unreadable allocation checkpoint %s at teardown: %v\n", id, err)
			continue
		}
		if checkpoint == nil {
			fmt.Fprintf(os.Stderr, "retain checkpoint requests for %s without an observed status record\n", id)
			continue
		}
		count, err := rejectCheckpointRequests(bucket, *checkpoint, reason)
		rejected += count
		if err != nil {
			fmt.Fprintf(os.Stderr, "retain unresolved checkpoint requests for %s at teardown: %v\n", id, err)
		}
	}
	return rejected
}

// rejectUnadmittedJobRequests preserves established admission custody and
// existing decisions even when request deletion failed.
func rejectUnadmittedJobRequests(bucket string, instanceID int64, reason string) int {
	graceJobsMu.Lock()
	requests, err := listGraceRequests(context.Background(), bucket, controlplane.GraceJobsPrefix(instanceID))
	if err != nil {
		fmt.Fprintf(os.Stderr, "list unadmitted jobs requests at teardown: %v\n", err)
		graceJobsMu.Unlock()
		return rejectUnadmittedAllocationCheckpointRequests(bucket, instanceID, reason)
	}
	rejected := 0
	for _, req := range requests {
		decided, err := graceJobsRequestDecided(bucket, instanceID, req.RequestID)
		if err != nil {
			fmt.Fprintf(os.Stderr, "retain jobs request at teardown without a known decision: %v\n", err)
			continue
		}
		if decided {
			continue
		}
		if err := writeGraceAck(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandJobs, false, reason); err != nil {
			continue
		}
		graceDecidedJobs[controlplane.GraceCommandAckKey(instanceID, req.RequestID)] = struct{}{}
		_ = graceR2Delete(context.Background(), bucket, req.Key)
		rejected++
	}
	graceJobsMu.Unlock()
	return rejected + rejectUnadmittedAllocationCheckpointRequests(bucket, instanceID, reason)
}

func applySourceUpdates(bucket string, updates []controlplane.SourceUpdate, jobID int64, onPhase func(string)) error {
	if len(updates) == 0 {
		return nil
	}
	if onPhase != nil {
		onPhase(sourceUpdatePhase(jobID, fmt.Sprintf("sources_extracting:0/%d", len(updates))))
	}
	for i, upd := range updates {
		if strings.TrimSpace(upd.RemoteDir) == "" || strings.TrimSpace(upd.R2Key) == "" {
			return fmt.Errorf("source update %d missing remote_dir or r2_key", i+1)
		}
		if err := applySourceUpdate(bucket, upd); err != nil {
			return fmt.Errorf("apply source update %d (%s): %w", i+1, upd.RemoteDir, err)
		}
		if onPhase != nil {
			onPhase(sourceUpdatePhase(jobID, fmt.Sprintf("sources_extracting:%d/%d", i+1, len(updates))))
		}
	}
	if onPhase != nil {
		onPhase(sourceUpdatePhase(jobID, "sources_extracted"))
	}
	return nil
}

func singleJobID(jobs []cloud.AgentJob) int64 {
	if len(jobs) != 1 {
		return 0
	}
	return jobs[0].ID
}

func sourceUpdatePhase(jobID int64, fallback string) string {
	if jobID > 0 {
		return fmt.Sprintf("staging:%d", jobID)
	}
	return fallback
}

var errSourceWorkdirBusy = errors.New("source workdir is in active use")

func applySourceUpdate(bucket string, upd controlplane.SourceUpdate) error {
	// The same pin is already installed: nothing to replace. The marker check
	// keeps a removed or wiped tree from being trusted on registry identity
	// alone; such a tree is re-materialized below.
	if source, ok := sources.lookupSource(upd.RemoteDir); ok && source.r2Key == upd.R2Key && slices.Equal(source.blobs, upd.Blobs) && hasSourceMarkers(upd.RemoteDir) {
		return nil
	}
	// Cheap early refusal before any download; runSourceReplacement repeats
	// the check under the gate.
	if err := activeSourceWorkdirs.busyError(upd.RemoteDir); err != nil {
		return err
	}

	// Prepare remote bytes before admission serialization: R2 copies run
	// until rclone completes or its idle I/O policy ends a stall, and must
	// not block admission. Rental source updates have no caller
	// cancellation scope, so the transfer's parent is explicitly Background.
	ctx := context.Background()
	release, err := holdSourceCacheShared()
	if err != nil {
		return err
	}
	defer release()
	cachePath := sourceCachePath(upd.R2Key)
	if err := downloadSourceToCache(ctx, bucket, upd.R2Key, cachePath); err != nil {
		return fmt.Errorf("download source tarball: %w", err)
	}
	if err := ensureSourceBlobsCached(ctx, bucket, upd.Blobs); err != nil {
		return fmt.Errorf("cache source blobs: %w", err)
	}

	// Admission and replacement share this gate. A job or another updater may
	// have acquired this workdir while its source bytes were being prepared;
	// runSourceReplacement refuses those and keeps the gate held across the
	// destructive section so no admission can verify or be admitted against
	// the tree mid-replacement.
	return runSourceReplacement(upd.RemoteDir, func() error {
		if source, ok := sources.lookupSource(upd.RemoteDir); ok && source.r2Key == upd.R2Key && slices.Equal(source.blobs, upd.Blobs) && hasSourceMarkers(upd.RemoteDir) {
			return nil
		}
		if err := os.RemoveAll(upd.RemoteDir); err != nil {
			return fmt.Errorf("clean remote dir %s: %w", upd.RemoteDir, err)
		}
		if err := os.MkdirAll(upd.RemoteDir, 0o755); err != nil {
			return fmt.Errorf("create remote dir %s: %w", upd.RemoteDir, err)
		}

		if err := extractSourceTarball(ctx, cachePath, upd.RemoteDir); err != nil {
			return fmt.Errorf("extract source tarball: %w", err)
		}
		if err := materializeSourceBlobs(upd.RemoteDir, upd.Blobs); err != nil {
			return fmt.Errorf("materialize source blobs: %w", err)
		}
		sources.recordWithBlobs(upd.RemoteDir, upd.R2Key, upd.Blobs)
		return nil
	})
}

func applyGraceExtendRequests(bucket string, instanceID int64, deadline time.Time) (time.Time, error) {
	requests, err := listGraceRequests(context.Background(), bucket, controlplane.GraceExtendPrefix(instanceID))
	if err != nil {
		return deadline, err
	}
	extended := false
	for _, req := range requests {
		dur, err := time.ParseDuration(strings.TrimSpace(req.Body))
		if err != nil {
			ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandExtend, false, fmt.Sprintf("invalid duration: %v", err))
			_ = graceR2Delete(context.Background(), bucket, req.Key)
			continue
		}
		deadline = time.Now().Add(dur)
		extended = true
		ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandExtend, true, "received")
		_ = graceR2Delete(context.Background(), bucket, req.Key)
	}
	if extended {
		// The extended grace deadline is the agent's authorized end:
		// publish it so the sidecar's Lifetime rule moves with the
		// extension instead of firing at the static launch bound.
		writeSupervisorAuthorizedEnd(deadline)
	}
	return deadline, nil
}

// drainGraceCancelAttemptRequests collects any pending cancel-attempts
// requests, returning the union of all canceled attempt ids. Each request
// is acked and deleted as it is consumed.
func drainGraceCancelAttemptRequests(ctx context.Context, bucket string, instanceID int64, observed func(int64)) (map[int64]struct{}, error) {
	prefix := controlplane.GraceCancelAttemptsPrefix(instanceID)
	names, err := graceR2List(ctx, bucket, prefix)
	if err != nil {
		return nil, err
	}
	out := map[int64]struct{}{}
	var readErrors []error
	for _, name := range names {
		key := path.Join(prefix, name)
		body, err := graceR2Get(ctx, bucket, key)
		if err != nil {
			readErrors = append(readErrors, err)
			continue
		}
		requestID := graceRequestID(name)
		var payload controlplane.GraceCancelAttemptsRequest
		if err := json.Unmarshal([]byte(body), &payload); err != nil {
			ackGraceRequest(ctx, bucket, instanceID, requestID, controlplane.GraceCommandCancelAttempts, false, fmt.Sprintf("invalid cancel-attempts payload: %v", err))
			_ = graceR2Delete(ctx, bucket, key)
			continue
		}
		for _, id := range payload.AttemptIDs {
			if id > 0 {
				out[id] = struct{}{}
				if observed != nil {
					observed(id)
				}
			}
		}
		ackGraceRequest(ctx, bucket, instanceID, requestID, controlplane.GraceCommandCancelAttempts, true, "received")
		_ = graceR2Delete(ctx, bucket, key)
	}
	return out, errors.Join(readErrors...)
}

func hasGraceReleaseRequest(bucket string, instanceID int64) (bool, error) {
	requests, err := listGraceRequests(context.Background(), bucket, controlplane.GraceReleasePrefix(instanceID))
	if err != nil {
		return false, err
	}
	if len(requests) == 0 {
		return false, nil
	}
	for _, req := range requests {
		ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandRelease, true, "received")
		_ = graceR2Delete(context.Background(), bucket, req.Key)
	}
	return true, nil
}

// activeSuccessHandoffDeadline reads durable success-handoff leases. Active
// requests remain in R2 so an agent restart cannot forget an acknowledged
// hold; expired and malformed requests are acknowledged and removed.
func activeSuccessHandoffDeadline(bucket string, instanceID int64) (time.Time, error) {
	requests, err := listGraceRequests(context.Background(), bucket, controlplane.SuccessHandoffPrefix(instanceID))
	if err != nil {
		return time.Time{}, err
	}
	now := time.Now()
	var latest time.Time
	for _, req := range requests {
		var payload controlplane.SuccessHandoffRequest
		if err := json.Unmarshal([]byte(req.Body), &payload); err != nil {
			ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandSuccessHandoff, false, fmt.Sprintf("invalid handoff payload: %v", err))
			_ = graceR2Delete(context.Background(), bucket, req.Key)
			continue
		}
		deadline, err := time.Parse(time.RFC3339Nano, payload.Deadline)
		if err != nil {
			ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandSuccessHandoff, false, fmt.Sprintf("invalid handoff deadline: %v", err))
			_ = graceR2Delete(context.Background(), bucket, req.Key)
			continue
		}
		if !deadline.After(now) {
			_ = graceR2Delete(context.Background(), bucket, req.Key)
			continue
		}
		ackGraceRequest(context.Background(), bucket, instanceID, req.RequestID, controlplane.GraceCommandSuccessHandoff, true, "lease active")
		if deadline.After(latest) {
			latest = deadline
		}
	}
	return latest, nil
}

func ackGraceRequest(ctx context.Context, bucket string, instanceID int64, requestID string, kind controlplane.GraceCommandKind, accepted bool, message string) {
	if requestID == "" {
		return
	}
	_ = writeGraceAck(ctx, bucket, instanceID, requestID, kind, accepted, message)
}

// writeGraceAck is ackGraceRequest for callers that must know whether the
// decision reached R2 before acting on it.
func writeGraceAck(ctx context.Context, bucket string, instanceID int64, requestID string, kind controlplane.GraceCommandKind, accepted bool, message string) error {
	if requestID == "" {
		return fmt.Errorf("request ID is required")
	}
	ack := controlplane.GraceCommandAck{
		RequestID:  requestID,
		Kind:       kind,
		ReceivedAt: time.Now().UTC().Format(time.RFC3339Nano),
		Accepted:   accepted,
		Message:    message,
	}
	data, err := json.Marshal(ack)
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal grace ack: %v\n", err)
		return err
	}
	if err := graceR2Put(ctx, bucket, controlplane.GraceCommandAckKey(instanceID, requestID), string(data)); err != nil {
		fmt.Fprintf(os.Stderr, "write grace ack: %v\n", err)
		return err
	}
	return nil
}

func listGraceRequests(ctx context.Context, bucket, prefix string) ([]graceRequest, error) {
	names, err := graceR2List(ctx, bucket, prefix)
	if err != nil {
		return nil, err
	}
	requests := make([]graceRequest, 0, len(names))
	for _, name := range names {
		key := path.Join(prefix, name)
		body, err := graceR2Get(ctx, bucket, key)
		if err != nil {
			return nil, err
		}
		requests = append(requests, graceRequest{
			RequestID: graceRequestID(name),
			Key:       key,
			Body:      body,
		})
	}
	return requests, nil
}

func graceRequestID(name string) string {
	base := path.Base(name)
	base = strings.TrimSuffix(base, ".json")
	base = strings.TrimSuffix(base, ".txt")
	return base
}
