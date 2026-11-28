package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// dbQuerier is dbExecer plus multi-row reads: the surface shared by *sql.DB
// and *sql.Tx that raw telemetry readers need. Readers accept it so a
// finalization transaction can derive its coverage decision from its own
// reads. A *sql.Tx runs every statement on one connection, so a reader that
// issues more than one query closes each result set before the next.
type dbQuerier interface {
	dbExecer
	Query(query string, args ...any) (*sql.Rows, error)
}

// validateRawTelemetryReceipt checks exact content identity and an attempt's
// complete-stream key or content-addressed snapshot key. Snapshots establish
// durable custody of known bytes without asserting producer completeness.
func validateRawTelemetryReceipt(obj RawTelemetryObject) (RawTelemetryObject, error) {
	if obj.JobID <= 0 || obj.AttemptID <= 0 || obj.Kind == "" {
		return RawTelemetryObject{}, fmt.Errorf("raw telemetry receipt requires a job, attempt and kind")
	}
	if obj.R2Key == "" || obj.SizeBytes <= 0 || !validRawTelemetryDigest(obj.SHA256) {
		return RawTelemetryObject{}, fmt.Errorf("%w: job %d attempt %d %s has key %q, %d bytes, sha256 %q",
			ErrRawTelemetryReceiptRequired, obj.JobID, obj.AttemptID, obj.Kind, obj.R2Key, obj.SizeBytes, obj.SHA256)
	}
	canonical, err := RawTelemetryKey(obj.Kind, obj.JobID, obj.AttemptID)
	if err != nil {
		return RawTelemetryObject{}, fmt.Errorf("%w: %v", ErrRawTelemetryIdentityConflict, err)
	}
	if obj.R2Key != canonical && obj.R2Key != canonical+".snapshots/"+obj.SHA256 {
		return RawTelemetryObject{}, fmt.Errorf("%w: key %q is neither the complete %s key nor the snapshot for sha256 %s for job %d attempt %d",
			ErrRawTelemetryIdentityConflict, obj.R2Key, obj.Kind, obj.SHA256, obj.JobID, obj.AttemptID)
	}
	if obj.SchemaVersion == 0 {
		obj.SchemaVersion = 1
	}
	return obj, nil
}

// BindRawTelemetryReceipt records a verified R2 receipt for one attempt's raw
// stream in its own write transaction. This and BindRawTelemetryReceiptTx are
// the only write paths for raw-object registry rows: a row that does not name
// an R2 key with the exact size and lower-case hex SHA-256 is refused, so a
// local write or an unknown upload outcome can never be recorded as durable.
// The key must identify exactly this job, attempt, kind and content. A complete
// stream receipt is immutable. A durable snapshot may be superseded by another
// snapshot or the complete stream; the earlier snapshot bytes remain in R2.
// An unbanked local blob cannot be superseded by different bytes.
//
// A legacy local blob reference survives the binding as pending-release
// metadata. When this call returns a stored path, no other row still depends
// on those local bytes: the caller removes that exact file only after the
// commit and then acknowledges the removal with
// AcknowledgeRawTelemetryLocalRelease, which clears the reference. Until that
// acknowledgment, the path stays recorded, so a failed or interrupted removal
// is rediscovered by ListLocalRawTelemetryObjects and retried on a later pass
// instead of leaking the blob. SQLITE_BUSY retries the whole read/check/write
// unit.
func BindRawTelemetryReceipt(ctx context.Context, database *sql.DB, obj RawTelemetryObject) (string, error) {
	// Refuse malformed receipts before taking the SQLite writer.
	obj, err := validateRawTelemetryReceipt(obj)
	if err != nil {
		return "", err
	}
	var released string
	err = RunWriteTxContext(ctx, database, "bind raw telemetry receipt", func(tx *sql.Tx) error {
		var bindErr error
		released, bindErr = BindRawTelemetryReceiptTx(tx, obj)
		return bindErr
	})
	if err != nil {
		return "", err
	}
	return released, nil
}

// BindRawTelemetryReceiptTx is BindRawTelemetryReceipt inside the caller's
// write transaction, so binding commits or rolls back together with the
// caller's coverage checks, summary writes and pruning. The returned stored
// path is releasable only after that transaction commits; on rollback the
// legacy reference is restored and the path must not be touched. A committed
// binding keeps the path recorded until the caller's removal is acknowledged,
// so a failed release never forgets the file, and a superseding receipt never
// clears another binding's pending reference.
func BindRawTelemetryReceiptTx(tx *sql.Tx, obj RawTelemetryObject) (string, error) {
	if tx == nil {
		return "", fmt.Errorf("bind raw telemetry receipt: nil transaction")
	}
	obj, err := validateRawTelemetryReceipt(obj)
	if err != nil {
		return "", err
	}

	var owner int64
	if err := tx.QueryRow(`SELECT job_id FROM job_attempts WHERE id = ?`, obj.AttemptID).Scan(&owner); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", fmt.Errorf("%w: attempt %d does not exist", ErrRawTelemetryIdentityConflict, obj.AttemptID)
		}
		return "", fmt.Errorf("resolve raw telemetry attempt: %w", err)
	}
	if owner != obj.JobID {
		return "", fmt.Errorf("%w: attempt %d belongs to job %d, not job %d",
			ErrRawTelemetryIdentityConflict, obj.AttemptID, owner, obj.JobID)
	}

	var (
		existingJob  int64
		existingKey  string
		existingSize int64
		existingPath sql.NullString
		existingSHA  sql.NullString
	)
	exists := true
	err = tx.QueryRow(`
		SELECT job_id, r2_key, stored_path, sha256, size_bytes
		  FROM job_timeseries_raw_objects
		 WHERE attempt_id = ? AND kind = ?`, obj.AttemptID, obj.Kind).
		Scan(&existingJob, &existingKey, &existingPath, &existingSHA, &existingSize)
	if errors.Is(err, sql.ErrNoRows) {
		exists = false
	} else if err != nil {
		return "", fmt.Errorf("read raw telemetry receipt: %w", err)
	}
	if exists {
		if existingJob != obj.JobID {
			return "", fmt.Errorf("%w: attempt %d %s is recorded for job %d, not job %d",
				ErrRawTelemetryIdentityConflict, obj.AttemptID, obj.Kind, existingJob, obj.JobID)
		}
		existing := RawTelemetryObject{
			JobID: existingJob, AttemptID: obj.AttemptID, Kind: obj.Kind,
			R2Key: existingKey, SizeBytes: existingSize, SHA256: existingSHA.String,
		}
		if existing.Complete() && !obj.Complete() {
			return "", fmt.Errorf("%w: attempt %d %s already has complete-stream authority",
				ErrRawTelemetryIdentityConflict, obj.AttemptID, obj.Kind)
		}
		if existingSHA.Valid && existingSHA.String != "" {
			if existingSHA.String != obj.SHA256 && (existing.Complete() || !existing.Durable()) {
				return "", fmt.Errorf("%w: attempt %d %s is recorded with sha256 %s (key %q), not %s",
					ErrRawTelemetryIdentityConflict, obj.AttemptID, obj.Kind, existingSHA.String, existingKey, obj.SHA256)
			}
			if existingSize > 0 && existingSize != obj.SizeBytes && (existing.Complete() || !existing.Durable()) {
				return "", fmt.Errorf("%w: attempt %d %s is recorded with %d bytes, not %d",
					ErrRawTelemetryIdentityConflict, obj.AttemptID, obj.Kind, existingSize, obj.SizeBytes)
			}
		}
	}

	now := time.Now().Unix()
	// The legacy stored_path is deliberately absent from the conflict update:
	// a committed receipt keeps the superseded local copy recorded as
	// pending-release metadata until its removal is acknowledged, so a failed
	// post-commit release stays discoverable instead of leaking the blob.
	if _, err := tx.Exec(`
		INSERT INTO job_timeseries_raw_objects (
			job_id, attempt_id, kind, r2_key, stored_path, size_bytes, sha256,
			etag, schema_version, confirmed_at, created_at
		) VALUES (?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?)
		ON CONFLICT(attempt_id, kind) DO UPDATE SET
			r2_key = excluded.r2_key,
			size_bytes = excluded.size_bytes,
			sha256 = excluded.sha256,
			etag = excluded.etag,
			schema_version = excluded.schema_version,
			confirmed_at = excluded.confirmed_at`,
		obj.JobID, obj.AttemptID, obj.Kind, obj.R2Key, obj.SizeBytes, obj.SHA256,
		nullString(obj.ETag), obj.SchemaVersion, now, now,
	); err != nil {
		return "", fmt.Errorf("record raw telemetry receipt: %w", err)
	}

	if !existingPath.Valid || existingPath.String == "" {
		return "", nil
	}
	// The caller may remove the named file only once no registry row still
	// depends on those local bytes. Every row sharing the path without a
	// durable receipt still reads them; durable rows carry the path only as
	// their own pending-release metadata and read the verified R2 body.
	var users int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM job_timeseries_raw_objects
		WHERE stored_path = ? AND NOT `+rawTelemetryDurableSQL,
		existingPath.String).Scan(&users); err != nil {
		return "", fmt.Errorf("count local raw telemetry references: %w", err)
	}
	if users > 0 {
		return "", nil
	}
	return existingPath.String, nil
}

// AcknowledgeRawTelemetryLocalRelease clears the pending-release reference to
// one exactly named legacy local blob after the caller removed it, or after
// the blob is positively absent. Only rows whose custody is the verified R2
// receipt and that still name exactly storedPath are cleared: a row a
// concurrent writer has since bound to a different local copy keeps its
// replacement reference, and a row that still depends on local bytes keeps
// its source. Acknowledging an already-cleared or unknown path changes
// nothing, so resuming an interrupted acknowledgment is idempotent.
func AcknowledgeRawTelemetryLocalRelease(ctx context.Context, database *sql.DB, storedPath string) error {
	if database == nil {
		return fmt.Errorf("acknowledge raw telemetry local release: nil database")
	}
	if storedPath == "" {
		return nil
	}
	return RunWriteTxContext(ctx, database, "acknowledge raw telemetry local release", func(tx *sql.Tx) error {
		if _, err := tx.Exec(`UPDATE job_timeseries_raw_objects SET stored_path = NULL
			WHERE stored_path = ? AND `+rawTelemetryDurableSQL, storedPath); err != nil {
			return fmt.Errorf("acknowledge local raw telemetry release of %s: %w", storedPath, err)
		}
		return nil
	})
}

// rawTelemetryPruneStatements lists the statements that delete one attempt's
// relational raw samples of kind. GPU rows precede the process samples they
// annotate.
func rawTelemetryPruneStatements(kind string) ([]string, error) {
	switch kind {
	case TimeseriesRawKind:
		return []string{`DELETE FROM job_timeseries WHERE attempt_id = ?`}, nil
	case TelemetryRawKind:
		return []string{
			`DELETE FROM job_telemetry_gpus WHERE attempt_id = ?`,
			`DELETE FROM job_telemetry_samples WHERE attempt_id = ?`,
		}, nil
	case HostTelemetryRawKind:
		return []string{`DELETE FROM job_host_telemetry_samples WHERE attempt_id = ?`}, nil
	default:
		return nil, fmt.Errorf("unknown raw telemetry kind %q", kind)
	}
}

// PruneRawTelemetryRowsTx deletes relational raw samples only after their
// coverage proof, summary and verified R2 byte receipt share one transaction.
// A snapshot permits covered cache rows to be evicted without asserting that
// the producer stream is complete.
func PruneRawTelemetryRowsTx(tx *sql.Tx, runID int64, kind string) error {
	if tx == nil {
		return fmt.Errorf("prune raw telemetry rows: nil transaction")
	}
	statements, err := rawTelemetryPruneStatements(kind)
	if err != nil {
		return err
	}
	var durable int
	if err := tx.QueryRow(`SELECT COUNT(*) FROM job_timeseries_raw_objects
		WHERE attempt_id = ? AND kind = ? AND `+rawTelemetryDurableSQL, runID, kind).Scan(&durable); err != nil {
		return fmt.Errorf("check raw telemetry receipt: %w", err)
	}
	if durable == 0 {
		return fmt.Errorf("%w: attempt %d %s rows retained", ErrRawTelemetryReceiptRequired, runID, kind)
	}
	for _, statement := range statements {
		if _, err := tx.Exec(statement, runID); err != nil {
			return fmt.Errorf("prune %s raw rows: %w", kind, err)
		}
	}
	return nil
}

// ListLocalRawTelemetryObjects returns registry rows that still reference a
// local blob: legacy sole copies pending R2 publication, legacy copies already
// covered by an R2 receipt, and committed receipts whose superseded local copy
// still awaits its release acknowledgment. attemptID zero selects every
// attempt. A pending-release path is never output authority: reads take the
// verified R2 or cache body.
func ListLocalRawTelemetryObjects(database *sql.DB, attemptID int64, limit int) ([]RawTelemetryObject, error) {
	query := `
		SELECT job_id, attempt_id, kind, r2_key, stored_path, size_bytes, sha256,
		       etag, schema_version, confirmed_at, created_at
		  FROM job_timeseries_raw_objects
		 WHERE stored_path IS NOT NULL AND stored_path != ''
		   AND (? = 0 OR attempt_id = ?)
		 ORDER BY attempt_id, kind`
	args := []any{attemptID, attemptID}
	if limit > 0 {
		query += ` LIMIT ?`
		args = append(args, limit)
	}
	rows, err := database.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("list local raw telemetry objects: %w", err)
	}
	defer rows.Close()
	var objects []RawTelemetryObject
	for rows.Next() {
		obj, err := scanRawTelemetryObject(rows)
		if err != nil {
			return nil, err
		}
		objects = append(objects, obj)
	}
	return objects, rows.Err()
}

// LocalRawTelemetrySummary counts legacy local blobs by custody state.
type LocalRawTelemetrySummary struct {
	PendingObjects    int64
	PendingBytes      int64
	SupersededObjects int64
	SupersededBytes   int64
}

// SummarizeLocalRawTelemetryObjects reports legacy local blobs that still
// await R2 publication (no receipt) and those already covered by one.
func SummarizeLocalRawTelemetryObjects(database *sql.DB, attemptID int64) (LocalRawTelemetrySummary, error) {
	var summary LocalRawTelemetrySummary
	err := database.QueryRow(`
		SELECT COALESCE(SUM(CASE WHEN `+rawTelemetryDurableSQL+` THEN 0 ELSE 1 END), 0),
		       COALESCE(SUM(CASE WHEN `+rawTelemetryDurableSQL+` THEN 0 ELSE size_bytes END), 0),
		       COALESCE(SUM(CASE WHEN `+rawTelemetryDurableSQL+` THEN 1 ELSE 0 END), 0),
		       COALESCE(SUM(CASE WHEN `+rawTelemetryDurableSQL+` THEN size_bytes ELSE 0 END), 0)
		  FROM job_timeseries_raw_objects
		 WHERE stored_path IS NOT NULL AND stored_path != ''
		   AND (? = 0 OR attempt_id = ?)`, attemptID, attemptID).
		Scan(&summary.PendingObjects, &summary.PendingBytes, &summary.SupersededObjects, &summary.SupersededBytes)
	if err != nil {
		return LocalRawTelemetrySummary{}, fmt.Errorf("summarize local raw telemetry objects: %w", err)
	}
	return summary, nil
}

type rawTelemetryRowScanner interface {
	Scan(dest ...any) error
}

func scanRawTelemetryObject(row rawTelemetryRowScanner) (RawTelemetryObject, error) {
	var obj RawTelemetryObject
	var storedPath, sha256Digest, etag sql.NullString
	if err := row.Scan(&obj.JobID, &obj.AttemptID, &obj.Kind, &obj.R2Key, &storedPath,
		&obj.SizeBytes, &sha256Digest, &etag, &obj.SchemaVersion, &obj.ConfirmedAt, &obj.CreatedAt); err != nil {
		return RawTelemetryObject{}, err
	}
	obj.StoredPath = storedPath.String
	obj.SHA256 = sha256Digest.String
	obj.ETag = etag.String
	return obj, nil
}
