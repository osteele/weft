package ops

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// parseNativeSourceMeta checks the existing worker-owned .meta format. A
// legacy record without a structured source block supplies no source evidence.
func parseNativeSourceMeta(data []byte, jobID int64, token string) (*db.JobSourceExecutionMetadata, error) {
	var source db.JobSourceExecutionMetadata
	var recordedJob, recordedToken string
	var seen uint16
	for rest := string(data); rest != ""; {
		line, remaining, _ := strings.Cut(rest, "\n")
		rest = remaining
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		var bit uint16
		switch key {
		case "job_id":
			bit, recordedJob = 1, value
		case "completion_token":
			bit, recordedToken = 2, value
		case "source_dispatch_mode":
			bit, source.DispatchMode = 4, value
		case "source_identity_kind":
			bit, source.IdentityKind = 8, value
		case "source_dispatched_sha256":
			bit, source.DispatchedSHA256 = 16, value
		case "source_verified_sha256":
			bit, source.VerifiedSHA256 = 32, value
		case "source_verification":
			bit, source.Verification = 64, value
		case "source_verified_at":
			bit = 128
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed < 0 {
				return nil, fmt.Errorf("invalid source verification timestamp")
			}
			source.VerifiedAt = parsed
		case "source_root_count":
			bit = 256
			parsed, err := strconv.Atoi(value)
			if err != nil || parsed < 1 {
				return nil, fmt.Errorf("invalid source root count")
			}
			source.RootCount = parsed
		case "agent_version":
			bit, source.AgentVersion = 512, value
		default:
			continue
		}
		if seen&bit != 0 {
			return nil, fmt.Errorf("duplicate source receipt field %s", key)
		}
		seen |= bit
	}
	if seen&508 == 0 {
		return nil, nil
	}
	if seen&508 != 508 || source.DispatchMode == "" {
		return nil, fmt.Errorf("incomplete structured source receipt")
	}
	parsedJob, err := strconv.ParseInt(recordedJob, 10, 64)
	if err != nil || parsedJob != jobID || token == "" || recordedToken != token {
		return nil, fmt.Errorf("source receipt job or completion capture does not match")
	}
	switch source.DispatchMode {
	case "pinned_inventory_manifest", "pinned_cloud_manifest", "legacy_r2_tarball", "live_rsync_marker":
	default:
		return nil, fmt.Errorf("unknown source dispatch mode")
	}
	switch source.IdentityKind {
	case db.SourceIdentityManifestV2, db.SourceIdentityCanonicalTar:
	default:
		return nil, fmt.Errorf("unknown source identity kind")
	}
	if !sourceReceiptSHA256(source.DispatchedSHA256) || source.VerifiedSHA256 != "" && !sourceReceiptSHA256(source.VerifiedSHA256) {
		return nil, fmt.Errorf("invalid source receipt SHA-256")
	}
	switch source.Verification {
	case db.SourceVerificationVerified:
		if source.VerifiedSHA256 == "" || source.VerifiedAt <= 0 || source.VerifiedSHA256 != source.DispatchedSHA256 {
			return nil, fmt.Errorf("verified source receipt lacks consistent verification evidence")
		}
	case db.SourceVerificationPending, db.SourceVerificationMismatch,
		db.SourceVerificationLegacyUnverifiable, db.SourceVerificationObjectsUnavailable:
	default:
		return nil, fmt.Errorf("unknown source verification state")
	}
	return &source, nil
}

func sourceReceiptSHA256(value string) bool {
	if len(value) != 64 {
		return false
	}
	for i := range value {
		if value[i] < '0' || value[i] > '9' {
			if value[i] < 'a' || value[i] > 'f' {
				return false
			}
		}
	}
	return true
}

// RecordAttemptSourceReceipt binds a structured source sidecar to the exact
// physical attempt and completion capture token before recording its observation.
func RecordAttemptSourceReceipt(ctx context.Context, client r2ObjectGetter, database *sql.DB, jobID, runID int64, completionData []byte) (bool, error) {
	var completion struct {
		RunID int64  `json:"run_id"`
		Token string `json:"completion_token"`
	}
	if err := json.Unmarshal(completionData, &completion); err != nil {
		return false, fmt.Errorf("decode source capture completion: %w", err)
	}
	// Older completion formats cannot bind a source observation to a capture.
	if completion.RunID == 0 || completion.Token == "" {
		return false, nil
	}
	if completion.RunID != runID {
		return false, fmt.Errorf("source capture run does not match attempt %d", runID)
	}
	meta, err := client.GetObject(ctx, r2keys.JobAttemptResultsPrefix(jobID, runID)+fmt.Sprintf("%d.meta", jobID))
	if err != nil {
		if r2.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	source, err := parseNativeSourceMeta(meta, jobID, completion.Token)
	if err != nil || source == nil {
		return false, err
	}
	return db.RecordAttemptSourceExecution(ctx, database, jobID, runID, *source)
}

// SyncAttemptSourceReceipt reads retained completion evidence for one attempt.
// Missing legacy evidence remains pending; it is never inferred from completion.
func SyncAttemptSourceReceipt(ctx context.Context, client r2ObjectGetter, database *sql.DB, jobID, runID int64) (bool, error) {
	completion, err := client.GetObject(ctx, r2keys.JobAttemptResultsPrefix(jobID, runID)+fmt.Sprintf("%d.completion.json", jobID))
	if err != nil {
		if r2.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return RecordAttemptSourceReceipt(ctx, client, database, jobID, runID, completion)
}

// parseNativeRuntimeMeta extracts the worker's own runtime evidence (worker
// hostname and worker-recorded clocks) from the existing .meta sidecar that
// the native worker's WriteMetaFile writes. A legacy record with neither a
// hostname nor a recorded clock supplies no runtime evidence. The record's
// job_id, run_id, and completion capture token must all name the exact
// attempt before any evidence is accepted; duplicate or malformed fields are
// diagnosed rather than partially trusted.
func parseNativeRuntimeMeta(data []byte, jobID, runID int64, token string) (*db.AttemptRuntimeObservation, error) {
	var observed db.AttemptRuntimeObservation
	var recordedJob, recordedRun, recordedToken string
	var seen uint16
	for rest := string(data); rest != ""; {
		line, remaining, _ := strings.Cut(rest, "\n")
		rest = remaining
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		var bit uint16
		switch key {
		case "job_id":
			bit, recordedJob = 1, value
		case "run_id":
			bit, recordedRun = 2, value
		case "completion_token":
			bit, recordedToken = 4, value
		case "host":
			bit = 8
			observed.Host = value
		case "start_time":
			bit = 16
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed <= 0 {
				return nil, fmt.Errorf("invalid runtime start timestamp")
			}
			observed.StartTime = parsed
		case "end_time":
			bit = 32
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed < 0 {
				return nil, fmt.Errorf("invalid runtime end timestamp")
			}
			observed.EndTime = parsed
		default:
			continue
		}
		if seen&bit != 0 {
			return nil, fmt.Errorf("duplicate runtime receipt field %s", key)
		}
		seen |= bit
	}
	if observed.Host == "" && observed.StartTime == 0 && observed.EndTime == 0 {
		// A legacy sidecar without runtime evidence stays unknown.
		return nil, nil
	}
	parsedJob, err := strconv.ParseInt(recordedJob, 10, 64)
	if err != nil || parsedJob != jobID {
		return nil, fmt.Errorf("runtime receipt job does not match")
	}
	parsedRun, err := strconv.ParseInt(recordedRun, 10, 64)
	if err != nil || parsedRun != runID {
		return nil, fmt.Errorf("runtime receipt run does not match attempt %d", runID)
	}
	if token == "" || recordedToken != token {
		return nil, fmt.Errorf("runtime receipt completion capture does not match")
	}
	if observed.StartTime > 0 && observed.EndTime > 0 && observed.EndTime < observed.StartTime {
		return nil, fmt.Errorf("runtime receipt end predates its producer start")
	}
	observed.SchemaVersion = db.AttemptRuntimeSchemaVersion
	return &observed, nil
}

// RecordAttemptRuntimeReceipt binds the worker's runtime sidecar to the exact
// physical attempt and its completion capture before recording the
// observation. Runtime evidence is independent of source verification and
// pinning: a native job with no source block still has a worker host and
// clock. The terminal end clock comes only from the producer's completion
// record (or a worker-recorded end in the sidecar that agrees with it) —
// never from a controller-side completion observation.
func RecordAttemptRuntimeReceipt(ctx context.Context, client r2ObjectGetter, database *sql.DB, jobID, runID int64, completionData []byte) (bool, error) {
	var completion struct {
		RunID   int64  `json:"run_id"`
		Token   string `json:"completion_token"`
		EndTime int64  `json:"end_time"`
	}
	if err := json.Unmarshal(completionData, &completion); err != nil {
		return false, fmt.Errorf("decode runtime capture completion: %w", err)
	}
	// Older completion formats cannot bind a runtime observation to a capture.
	if completion.RunID == 0 || completion.Token == "" {
		return false, nil
	}
	if completion.RunID != runID {
		return false, fmt.Errorf("runtime capture run does not match attempt %d", runID)
	}
	if completion.EndTime < 0 {
		return false, fmt.Errorf("invalid runtime completion end timestamp")
	}
	meta, err := client.GetObject(ctx, r2keys.JobAttemptResultsPrefix(jobID, runID)+fmt.Sprintf("%d.meta", jobID))
	if err != nil {
		if r2.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	observed, err := parseNativeRuntimeMeta(meta, jobID, runID, completion.Token)
	if err != nil || observed == nil {
		return false, err
	}
	if observed.EndTime == 0 {
		observed.EndTime = completion.EndTime
	} else if completion.EndTime > 0 && observed.EndTime != completion.EndTime {
		return false, fmt.Errorf("runtime sidecar end %d contradicts completion record end %d", observed.EndTime, completion.EndTime)
	}
	return db.RecordAttemptRuntimeObservation(ctx, database, jobID, runID, *observed)
}

// SyncAttemptRuntimeReceipt reads retained completion evidence for one
// attempt. Missing legacy evidence remains unknown; it is never inferred from
// the attempt's placement, its source verification, or controller clocks.
func SyncAttemptRuntimeReceipt(ctx context.Context, client r2ObjectGetter, database *sql.DB, jobID, runID int64) (bool, error) {
	completion, err := client.GetObject(ctx, r2keys.JobAttemptResultsPrefix(jobID, runID)+fmt.Sprintf("%d.completion.json", jobID))
	if err != nil {
		if r2.IsNotFound(err) {
			return false, nil
		}
		return false, err
	}
	return RecordAttemptRuntimeReceipt(ctx, client, database, jobID, runID, completion)
}

type pendingInventorySource struct {
	jobID int64
	runID int64
	host  string
}

// Source receipts follow physical attempts, including attempts superseded while
// their diagnostic upload was settling. The existing missing-evidence window
// bounds reads; missing evidence never becomes a negative source conclusion.
// The scan runs under ctx so an ended sync pass stops waiting on the pool.
func listPendingInventorySources(ctx context.Context, database *sql.DB, host string, since int64) ([]pendingInventorySource, error) {
	rows, err := database.QueryContext(ctx, `SELECT a.job_id, a.id, a.host
		FROM job_attempts a JOIN jobs j ON j.id = a.job_id
		WHERE j.tombstoned = 0 AND a.launch_id IS NULL AND a.host != ''
		  AND a.end_time >= ? AND (? = '' OR a.host = ?)
		  AND a.status IN (?, ?, ?, ?, ?, ?)
		  AND json_extract(a.job_metadata, '$.source.pin.hash') IS NOT NULL
		  AND COALESCE(json_extract(a.job_metadata, '$.source.execution.verification'), '') IN ('', 'pending')
		ORDER BY a.id`, since, host, host, db.StatusCompleted, db.StatusFailed,
		db.StatusKilled, db.StatusCanceled, db.StatusSkipped, db.StatusDead)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pending []pendingInventorySource
	for rows.Next() {
		var attempt pendingInventorySource
		if err := rows.Scan(&attempt.jobID, &attempt.runID, &attempt.host); err != nil {
			return nil, err
		}
		pending = append(pending, attempt)
	}
	return pending, rows.Err()
}

func syncPendingInventorySources(ctx context.Context, database *sql.DB, host string, now time.Time) int {
	_, since := publicationRefreshBounds(now)
	pending, err := listPendingInventorySources(ctx, database, host, since)
	if err != nil {
		slog.Warn("list pending inventory source receipts", "host", host, "error", err)
		return 0
	}
	if len(pending) == 0 {
		return 0
	}
	client, err := newInventoryQueueStore()
	if err != nil {
		slog.Warn("open inventory source receipt store", "host", host, "error", err)
		return 0
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	updated := 0
	for _, attempt := range pending {
		changed, err := SyncAttemptSourceReceipt(ctx, client, database, attempt.jobID, attempt.runID)
		if err != nil {
			slog.Warn("inventory source receipt remains unknown", "job_id", attempt.jobID, "run_id", attempt.runID, "error", err)
		} else if changed {
			updated++
		}
		if ctx.Err() != nil {
			break
		}
	}
	return updated
}

// Runtime evidence follows physical attempts like source receipts, but is
// independent of source verification and pinning: any settled inventory
// attempt without a recorded runtime observation is re-read within the
// missing-evidence window. An observation that exists but never gained its
// producer end clock (a running observation whose terminal capture arrived
// late) also stays eligible: an incomplete object must not permanently
// suppress the refresh that completes it. Attempts whose legacy sidecar and
// completion cannot bind evidence stay unknown, never negative, and fall out
// of the bounded window instead of being re-read forever.
func listPendingInventoryRuntimes(ctx context.Context, database *sql.DB, host string, since int64) ([]pendingInventorySource, error) {
	rows, err := database.QueryContext(ctx, `SELECT a.job_id, a.id, a.host
		FROM job_attempts a JOIN jobs j ON j.id = a.job_id
		WHERE j.tombstoned = 0 AND a.launch_id IS NULL AND a.host != ''
		  AND a.end_time >= ? AND (? = '' OR a.host = ?)
		  AND a.status IN (?, ?, ?, ?, ?, ?)
		  AND (COALESCE(json_extract(a.job_metadata, '$.runtime'), '') = ''
		       OR COALESCE(json_extract(a.job_metadata, '$.runtime.end_time'), 0) = 0)
		ORDER BY a.id`, since, host, host, db.StatusCompleted, db.StatusFailed,
		db.StatusKilled, db.StatusCanceled, db.StatusSkipped, db.StatusDead)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var pending []pendingInventorySource
	for rows.Next() {
		var attempt pendingInventorySource
		if err := rows.Scan(&attempt.jobID, &attempt.runID, &attempt.host); err != nil {
			return nil, err
		}
		pending = append(pending, attempt)
	}
	return pending, rows.Err()
}

// syncPendingInventoryRuntimes re-reads the bounded window's pending runtime
// evidence. The refresh runs under the caller's context — its cancellation
// and deadline carry through — bounded further by the same 15-second budget
// the other R2 refresh steps use; anything not refreshed stays pending for a
// later pass.
func syncPendingInventoryRuntimes(ctx context.Context, database *sql.DB, host string, now time.Time) int {
	_, since := publicationRefreshBounds(now)
	pending, err := listPendingInventoryRuntimes(ctx, database, host, since)
	if err != nil {
		slog.Warn("list pending attempt runtime evidence", "host", host, "error", err)
		return 0
	}
	if len(pending) == 0 {
		return 0
	}
	client, err := newInventoryQueueStore()
	if err != nil {
		slog.Warn("open attempt runtime evidence store", "host", host, "error", err)
		return 0
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	updated := 0
	for _, attempt := range pending {
		changed, err := SyncAttemptRuntimeReceipt(ctx, client, database, attempt.jobID, attempt.runID)
		if err != nil {
			slog.Warn("attempt runtime evidence remains unknown", "job_id", attempt.jobID, "run_id", attempt.runID, "error", err)
		} else if changed {
			updated++
		}
		if ctx.Err() != nil {
			break
		}
	}
	return updated
}
