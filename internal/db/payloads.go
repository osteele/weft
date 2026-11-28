package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// JobPayload is an immutable, logical-job-scoped input artifact. Unlike an
// output Artifact, it has no attempt ID and latest-attempt selection never
// changes which bytes a payload name denotes.
type JobPayload struct {
	JobID      int64
	Name       string
	StoredPath string
	SizeBytes  int64
	SHA256     string
	R2Key      string
	CreatedAt  int64
}

var ErrJobPayloadNotFound = errors.New("job payload not found")

// InsertJobPayload associates already-captured immutable bytes with a job.
// Callers normally pass the admission transaction so the job and every
// promised payload become visible together.
func InsertJobPayload(database dbExecer, payload JobPayload) error {
	if payload.JobID <= 0 || payload.Name == "" || payload.StoredPath == "" || payload.SHA256 == "" || payload.R2Key == "" {
		return fmt.Errorf("job payload: incomplete metadata")
	}
	if payload.CreatedAt == 0 {
		payload.CreatedAt = time.Now().Unix()
	}
	_, err := database.Exec(`
		INSERT INTO job_payloads (job_id, name, stored_path, size_bytes, sha256, r2_key, created_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)
	`, payload.JobID, payload.Name, payload.StoredPath, payload.SizeBytes, payload.SHA256, payload.R2Key, payload.CreatedAt)
	if err != nil {
		return fmt.Errorf("insert payload %q for job %d: %w", payload.Name, payload.JobID, err)
	}
	return nil
}

type payloadQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

func ListJobPayloads(ctx context.Context, database payloadQuerier, jobID int64) ([]JobPayload, error) {
	rows, err := database.QueryContext(ctx, `
		SELECT job_id, name, stored_path, size_bytes, sha256, r2_key, created_at
		FROM job_payloads WHERE job_id = ? ORDER BY name
	`, jobID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []JobPayload
	for rows.Next() {
		var payload JobPayload
		if err := rows.Scan(&payload.JobID, &payload.Name, &payload.StoredPath, &payload.SizeBytes, &payload.SHA256, &payload.R2Key, &payload.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, payload)
	}
	return out, rows.Err()
}

// JobPayloadReference is one job's association with a payload locator or
// digest, with the job's current derived status ("" when the status view has
// no row, which callers must treat as unknown, never as finished).
type JobPayloadReference struct {
	JobID      int64
	Name       string
	StoredPath string
	SizeBytes  int64
	SHA256     string
	R2Key      string
	Status     string
}

// ListJobPayloadReferences returns every job payload row whose stored_path
// equals storedPath or, when digest is nonempty, whose sha256 equals digest.
// Payload collectors filter the digest matches themselves; the digest arm
// uses idx_job_payloads_sha256 so no schema change is needed.
func ListJobPayloadReferences(ctx context.Context, database payloadQuerier, storedPath, digest string) ([]JobPayloadReference, error) {
	query := `
		SELECT jp.job_id, jp.name, jp.stored_path, jp.size_bytes, jp.sha256, jp.r2_key, COALESCE(js.status, '')
		FROM job_payloads jp LEFT JOIN job_status js ON js.id = jp.job_id
		WHERE jp.stored_path = ?`
	args := []any{storedPath}
	if digest != "" {
		query += ` OR jp.sha256 = ?`
		args = append(args, digest)
	}
	query += ` ORDER BY jp.job_id, jp.name`
	rows, err := database.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("read payload references: %w", err)
	}
	defer rows.Close()
	var out []JobPayloadReference
	for rows.Next() {
		var ref JobPayloadReference
		if err := rows.Scan(&ref.JobID, &ref.Name, &ref.StoredPath, &ref.SizeBytes, &ref.SHA256, &ref.R2Key, &ref.Status); err != nil {
			return nil, fmt.Errorf("read payload references: %w", err)
		}
		out = append(out, ref)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read payload references: %w", err)
	}
	return out, nil
}

// ListNamedAssetNamesByContentHash returns the names of explicitly published
// named assets whose bytes are the given content-addressed digest.
func ListNamedAssetNamesByContentHash(ctx context.Context, database payloadQuerier, contentHash string) ([]string, error) {
	rows, err := database.QueryContext(ctx, `SELECT name FROM named_assets WHERE content_hash = ? ORDER BY name`, contentHash)
	if err != nil {
		return nil, fmt.Errorf("read named asset references: %w", err)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, fmt.Errorf("read named asset references: %w", err)
		}
		out = append(out, name)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("read named asset references: %w", err)
	}
	return out, nil
}

// CountArtifactsByStoredPath counts output-artifact rows whose stored_path
// names storedPath. Payload collectors use it to refuse any file an output
// row records, whatever namespace it is in.
func CountArtifactsByStoredPath(ctx context.Context, database payloadQuerier, storedPath string) (int, error) {
	rows, err := database.QueryContext(ctx, `SELECT COUNT(*) FROM artifacts WHERE stored_path = ?`, storedPath)
	if err != nil {
		return 0, fmt.Errorf("read artifact references: %w", err)
	}
	defer rows.Close()
	count := 0
	if rows.Next() {
		if err := rows.Scan(&count); err != nil {
			return 0, fmt.Errorf("read artifact references: %w", err)
		}
	}
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("read artifact references: %w", err)
	}
	return count, nil
}

func GetJobPayload(database dbExecer, jobID int64, name string) (*JobPayload, error) {
	var payload JobPayload
	err := database.QueryRow(`
		SELECT job_id, name, stored_path, size_bytes, sha256, r2_key, created_at
		FROM job_payloads WHERE job_id = ? AND name = ?
	`, jobID, name).Scan(&payload.JobID, &payload.Name, &payload.StoredPath, &payload.SizeBytes, &payload.SHA256, &payload.R2Key, &payload.CreatedAt)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrJobPayloadNotFound
	}
	if err != nil {
		return nil, err
	}
	return &payload, nil
}
