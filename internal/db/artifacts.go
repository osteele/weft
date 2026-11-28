package db

import (
	"database/sql"
	"fmt"
	"path"
	"strings"
	"time"
)

// Artifact represents a cached artifact for a job.
type Artifact struct {
	ID         int64
	JobID      int64
	JobRunID   *int64
	Name       string
	Path       string
	StoredPath string
	SizeBytes  int64
	SHA256     string
	CreatedAt  int64
}

// UpsertArtifact inserts or updates an artifact, selecting the job's current
// attempt when JobRunID is nil. Exact registration uses UpsertArtifactExact
// to preserve unknown attempt attribution.
func UpsertArtifact(db *sql.DB, art Artifact) error {
	return upsertArtifact(db, art, true)
}

// UpsertArtifactExact inserts or updates an artifact without inventing attempt
// attribution. In particular, a nil JobRunID remains SQL NULL: it describes
// legacy/unknown authorship, not whichever attempt happens to be current now.
func UpsertArtifactExact(db *sql.DB, art Artifact) error {
	if art.JobRunID != nil && *art.JobRunID > 0 {
		if err := requireArtifactAttemptOwner(db, art.JobID, *art.JobRunID); err != nil {
			return err
		}
	}
	return upsertArtifact(db, art, false)
}

func requireArtifactAttemptOwner(database *sql.DB, jobID, attemptID int64) error {
	var owner int64
	if err := database.QueryRow(`SELECT job_id FROM job_attempts WHERE id = ?`, attemptID).Scan(&owner); err != nil {
		return fmt.Errorf("observe artifact attempt %d: %w", attemptID, err)
	}
	if owner != jobID {
		return fmt.Errorf("artifact attempt %d belongs to job %d, not job %d", attemptID, owner, jobID)
	}
	return nil
}

func upsertArtifact(db *sql.DB, art Artifact, defaultLatest bool) error {
	now := time.Now().Unix()
	if art.CreatedAt == 0 {
		art.CreatedAt = now
	}
	// A non-positive run id names no attempt row. Only the legacy default API
	// may subsequently attribute that unknown authorship to the latest run.
	if art.JobRunID != nil && *art.JobRunID <= 0 {
		art.JobRunID = nil
	}
	if art.JobRunID == nil && defaultLatest {
		runID, err := latestRunIDForJob(db, art.JobID)
		if err != nil {
			return err
		}
		art.JobRunID = runID
	}

	if art.JobRunID != nil {
		var existingID int64
		err := db.QueryRow(
			`SELECT id FROM artifacts WHERE job_id = ? AND attempt_id = ? AND name = ? AND path = ?`,
			art.JobID, *art.JobRunID, art.Name, art.Path,
		).Scan(&existingID)
		switch err {
		case nil:
			_, err = db.Exec(
				`UPDATE artifacts
				 SET job_id = ?, stored_path = ?, size_bytes = ?, sha256 = ?, created_at = ?
				 WHERE id = ?`,
				art.JobID, art.StoredPath, art.SizeBytes, art.SHA256, art.CreatedAt, existingID,
			)
			return err
		case sql.ErrNoRows:
			_, err = db.Exec(
				`INSERT INTO artifacts (job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at)
				 VALUES (?, ?, ?, ?, ?, ?, ?, ?)`,
				art.JobID, *art.JobRunID, art.Name, art.Path, art.StoredPath, art.SizeBytes, art.SHA256, art.CreatedAt,
			)
			return err
		default:
			return err
		}
	}

	var existingID int64
	err := db.QueryRow(
		`SELECT id FROM artifacts WHERE job_id = ? AND attempt_id IS NULL AND name = ? AND path = ?`,
		art.JobID, art.Name, art.Path,
	).Scan(&existingID)
	switch err {
	case nil:
		_, err = db.Exec(
			`UPDATE artifacts
			 SET stored_path = ?, size_bytes = ?, sha256 = ?, created_at = ?
			 WHERE id = ?`,
			art.StoredPath, art.SizeBytes, art.SHA256, art.CreatedAt, existingID,
		)
		return err
	case sql.ErrNoRows:
		_, err = db.Exec(
			`INSERT INTO artifacts (job_id, name, path, stored_path, size_bytes, sha256, created_at)
			 VALUES (?, ?, ?, ?, ?, ?, ?)`,
			art.JobID, art.Name, art.Path, art.StoredPath, art.SizeBytes, art.SHA256, art.CreatedAt,
		)
		return err
	default:
		return err
	}
}

// FindArtifactByStoredPath returns the artifact row that already describes
// one stored file for a job attempt, scoped the way UpsertArtifact scopes
// rows (a nil or non-positive run id means the job's latest run). A named
// row is preferred over an unnamed one. It returns sql.ErrNoRows when no
// row describes storedPath.
func FindArtifactByStoredPath(db *sql.DB, jobID int64, runID *int64, storedPath string) (*Artifact, error) {
	if runID != nil && *runID <= 0 {
		runID = nil
	}
	if runID == nil {
		latest, err := latestRunIDForJob(db, jobID)
		if err != nil {
			return nil, err
		}
		runID = latest
	}
	const cols = `SELECT id, job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at FROM artifacts`
	if runID != nil {
		return scanOneArtifact(db, cols+` WHERE job_id = ? AND attempt_id = ? AND stored_path = ?
			ORDER BY (name = '') ASC, id ASC LIMIT 1`, jobID, *runID, storedPath)
	}
	return scanOneArtifact(db, cols+` WHERE job_id = ? AND attempt_id IS NULL AND stored_path = ?
		ORDER BY (name = '') ASC, id ASC LIMIT 1`, jobID, storedPath)
}

// FindArtifactByExactStoredPath is the exact-attempt counterpart of
// FindArtifactByStoredPath. Nil selects only legacy NULL-attribution rows.
func FindArtifactByExactStoredPath(db *sql.DB, jobID int64, runID *int64, storedPath string) (*Artifact, error) {
	if runID != nil && *runID <= 0 {
		runID = nil
	}
	const cols = `SELECT id, job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at FROM artifacts`
	if runID != nil {
		return scanOneArtifact(db, cols+` WHERE job_id = ? AND attempt_id = ? AND stored_path = ?
			ORDER BY (name = '') ASC, id ASC LIMIT 1`, jobID, *runID, storedPath)
	}
	return scanOneArtifact(db, cols+` WHERE job_id = ? AND attempt_id IS NULL AND stored_path = ?
		ORDER BY (name = '') ASC, id ASC LIMIT 1`, jobID, storedPath)
}

// FindArtifactByRunPath finds one logical artifact in exactly the requested
// job and physical attempt, independently of its shared backing file. An empty
// name reuses a named row for this exact path; a nonempty name selects only
// that alias. A nil or non-positive run selects the legacy NULL-attempt row;
// it never means "latest". Callers wanting default latest-run selection must
// resolve that policy before calling this exact-identity lookup.
func FindArtifactByRunPath(db *sql.DB, jobID int64, runID *int64, path, name string) (*Artifact, error) {
	if runID != nil && *runID <= 0 {
		runID = nil
	}
	const cols = `SELECT id, job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at FROM artifacts`
	if runID != nil {
		return scanOneArtifact(db, cols+` WHERE job_id = ? AND attempt_id = ? AND path = ?
			AND (? = '' OR name = ?) ORDER BY (name = '') ASC, id ASC LIMIT 1`, jobID, *runID, path, name, name)
	}
	return scanOneArtifact(db, cols+` WHERE job_id = ? AND attempt_id IS NULL AND path = ?
		AND (? = '' OR name = ?) ORDER BY (name = '') ASC, id ASC LIMIT 1`, jobID, path, name, name)
}

// ListArtifactsByJob returns the logical job's cached artifacts. A hedged
// job never falls back to an unselected attempt when its winner has no cache.
func ListArtifactsByJob(db *sql.DB, jobID int64) ([]Artifact, error) {

	rows, err := db.Query(
		`SELECT id, job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at
		FROM artifacts WHERE job_id = ?
		  AND (
		    attempt_id = (SELECT latest_run_id FROM job_status WHERE id = artifacts.job_id)
		    OR (
		      NOT EXISTS (
		        SELECT 1 FROM artifacts current
		        JOIN job_status js ON js.latest_run_id = current.attempt_id
		        WHERE js.id = artifacts.job_id
		      )
		      AND NOT EXISTS (
		        SELECT 1 FROM hedge_attempts ha
		        JOIN job_attempts ja ON ja.id = ha.attempt_id
		        WHERE ja.job_id = artifacts.job_id
		      )
		    )
		  )
		ORDER BY id ASC`,
		jobID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var artifacts []Artifact
	for rows.Next() {
		var art Artifact
		var jobRunID sql.NullInt64
		if err := rows.Scan(&art.ID, &art.JobID, &jobRunID, &art.Name, &art.Path, &art.StoredPath, &art.SizeBytes, &art.SHA256, &art.CreatedAt); err != nil {
			return nil, err
		}
		if jobRunID.Valid {
			art.JobRunID = &jobRunID.Int64
		}
		artifacts = append(artifacts, art)
	}
	return artifacts, rows.Err()
}

// ListArtifactsByRun returns cached artifacts for a specific execution attempt.
func ListArtifactsByRun(db *sql.DB, runID int64) ([]Artifact, error) {
	rows, err := db.Query(
		`SELECT id, job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at
		 FROM artifacts WHERE attempt_id = ? ORDER BY id ASC`,
		runID,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var artifacts []Artifact
	for rows.Next() {
		var art Artifact
		var jobRunID sql.NullInt64
		if err := rows.Scan(&art.ID, &art.JobID, &jobRunID, &art.Name, &art.Path, &art.StoredPath, &art.SizeBytes, &art.SHA256, &art.CreatedAt); err != nil {
			return nil, err
		}
		if jobRunID.Valid {
			art.JobRunID = &jobRunID.Int64
		}
		artifacts = append(artifacts, art)
	}
	return artifacts, rows.Err()
}

// FindArtifactByNameOrPath locates a cached artifact by name or path: an
// exact match on name or full path first, then a path-suffix match at a '/'
// boundary (covering both a bare basename and a multi-segment suffix like
// "data/exports/foo.jsonl").
func FindArtifactByNameOrPath(db *sql.DB, jobID int64, token string) (*Artifact, error) {
	runID, err := latestRunIDForJob(db, jobID)
	if err != nil {
		return nil, err
	}
	if runID != nil {
		art, err := findArtifactWithPatterns(db, `attempt_id = ?`, *runID, token)
		if err == nil {
			return art, nil
		}
		if err != sql.ErrNoRows {
			return nil, err
		}
	}

	return findArtifactWithPatterns(db, `job_id = ?`, jobID, token)
}

// escapeLikePattern escapes SQL LIKE metacharacters in a user token so a
// literal '%' or '_' in an artifact name cannot match unintended rows. Use
// with `ESCAPE '\'`.
func escapeLikePattern(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	return strings.ReplaceAll(s, `_`, `\_`)
}

// findArtifactWithPatterns searches for an artifact using exact match, then
// '/'-boundary suffix match. The scopeClause should be "attempt_id = ?" or
// "job_id = ?", with scopeVal being the corresponding ID.
func findArtifactWithPatterns(db *sql.DB, scopeClause string, scopeVal int64, token string) (*Artifact, error) {
	art, err := scanOneArtifact(db,
		`SELECT id, job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at
		 FROM artifacts WHERE `+scopeClause+` AND `+artifactAuthorityPredicate+` AND (name = ? OR path = ?)
		 ORDER BY id ASC LIMIT 1`,
		scopeVal, token, token,
	)
	if err == nil {
		return art, nil
	}
	if err != sql.ErrNoRows {
		return nil, err
	}

	return scanOneArtifact(db,
		`SELECT id, job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at
		 FROM artifacts WHERE `+scopeClause+` AND `+artifactAuthorityPredicate+` AND path LIKE ? ESCAPE '\'
		 ORDER BY id ASC LIMIT 1`,
		scopeVal, "%/"+escapeLikePattern(token),
	)
}

// Historical cache entries remain available through explicit attempt queries.
// Logical lookup must not substitute speculative bytes for missing winner bytes.
const artifactAuthorityPredicate = `(NOT EXISTS (
	SELECT 1 FROM hedge_attempts ha JOIN job_attempts ja ON ja.id = ha.attempt_id
	WHERE ja.job_id = artifacts.job_id
) OR attempt_id = (SELECT latest_run_id FROM job_status WHERE id = artifacts.job_id))`

func scanOneArtifact(db *sql.DB, query string, args ...any) (*Artifact, error) {
	rows, err := db.Query(query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	if !rows.Next() {
		return nil, sql.ErrNoRows
	}
	var art Artifact
	var jobRunID sql.NullInt64
	if err := rows.Scan(&art.ID, &art.JobID, &jobRunID, &art.Name, &art.Path, &art.StoredPath, &art.SizeBytes, &art.SHA256, &art.CreatedAt); err != nil {
		return nil, err
	}
	if jobRunID.Valid {
		art.JobRunID = &jobRunID.Int64
	}
	return &art, nil
}

// ListAllArtifacts returns every artifact lineage row, including historical
// attempts. The output-cache inventory needs all rows because eviction must
// know every reference to a stored file before removing bytes; per-job or
// per-attempt lists would under-count shared content.
func ListAllArtifacts(db *sql.DB) ([]Artifact, error) {
	rows, err := db.Query(`SELECT id, job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at FROM artifacts ORDER BY id`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Artifact
	for rows.Next() {
		var art Artifact
		var run sql.NullInt64
		if err := rows.Scan(&art.ID, &art.JobID, &run, &art.Name, &art.Path, &art.StoredPath, &art.SizeBytes, &art.SHA256, &art.CreatedAt); err != nil {
			return nil, err
		}
		if run.Valid {
			art.JobRunID = &run.Int64
		}
		out = append(out, art)
	}
	return out, rows.Err()
}

// RecordArtifactCacheAccess updates the durable LRU timestamp for a content hash.
func RecordArtifactCacheAccess(db *sql.DB, sha string, at int64) error {
	_, err := db.Exec(`INSERT INTO artifact_cache_access (sha256, last_access) VALUES (?, ?)
		ON CONFLICT(sha256) DO UPDATE SET last_access = excluded.last_access`, sha, at)
	return err
}

// ArtifactCacheAccess returns the last recorded access time for a content hash.
func ArtifactCacheAccess(db *sql.DB, sha string) (int64, error) {
	var at int64
	err := db.QueryRow(`SELECT last_access FROM artifact_cache_access WHERE sha256 = ?`, sha).Scan(&at)
	if err == sql.ErrNoRows {
		return 0, nil
	}
	return at, err
}

// DeleteArtifactCacheAccess removes LRU state after content has been evicted.
func DeleteArtifactCacheAccess(db *sql.DB, sha string) error {
	_, err := db.Exec(`DELETE FROM artifact_cache_access WHERE sha256 = ?`, sha)
	return err
}

// ArtifactRemoteCopy is the recorded remote locator for one registered output
// body of one physical attempt. R2Key identifies an object or directory prefix;
// Host and RemotePath instead identify an immutable retained host file. A row
// is provenance, never local-residency evidence.
type ArtifactRemoteCopy struct {
	JobID      int64
	AttemptID  int64 // 0 preserves unknown artifact-attempt attribution
	Path       string
	Name       string
	R2Key      string
	Host       string
	RemotePath string
	SizeBytes  int64 // -1 when the remote size was not observed
	ObservedAt int64
}

// RecordArtifactRemoteCopy records exactly one R2 key/prefix or immutable host
// snapshot path. Host paths may be absolute or relative to the remote login's
// home. Unknown sizes are -1; zero is an observed empty body.
func RecordArtifactRemoteCopy(db *sql.DB, copy ArtifactRemoteCopy) error {
	copy.R2Key = strings.TrimSpace(copy.R2Key)
	copy.Host = strings.TrimSpace(copy.Host)
	copy.RemotePath = strings.TrimSpace(copy.RemotePath)
	if copy.JobID <= 0 || strings.TrimSpace(copy.Path) == "" {
		return fmt.Errorf("remote artifact copy requires job and path")
	}
	r2Locator := copy.R2Key != ""
	hostLocator := copy.Host != "" || copy.RemotePath != ""
	if r2Locator == hostLocator || (hostLocator && (copy.Host == "" || copy.RemotePath == "")) {
		return fmt.Errorf("remote artifact copy requires exactly one complete R2 or host locator")
	}
	cleanHostPath := path.Clean(copy.RemotePath) == copy.RemotePath &&
		(path.IsAbs(copy.RemotePath) || strings.HasPrefix(copy.RemotePath, "~/"))
	if hostLocator && !cleanHostPath {
		return fmt.Errorf("remote artifact host path must be a clean absolute or home-relative snapshot path")
	}
	if copy.AttemptID > 0 {
		if err := requireArtifactAttemptOwner(db, copy.JobID, copy.AttemptID); err != nil {
			return err
		}
	}
	if copy.SizeBytes < 0 {
		copy.SizeBytes = -1
	}
	now := time.Now().Unix()
	if copy.ObservedAt == 0 {
		copy.ObservedAt = now
	}
	var id int64
	err := db.QueryRow(
		`SELECT id FROM artifact_remote_copies
		 WHERE job_id = ? AND COALESCE(attempt_id, 0) = ? AND path = ? AND name = ?`,
		copy.JobID, copy.AttemptID, copy.Path, copy.Name,
	).Scan(&id)
	if err == sql.ErrNoRows {
		if copy.AttemptID > 0 {
			_, err = db.Exec(
				`INSERT INTO artifact_remote_copies (job_id, attempt_id, path, name, r2_key, host, remote_path, size_bytes, observed_at)
				 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)`,
				copy.JobID, copy.AttemptID, copy.Path, copy.Name, copy.R2Key, copy.Host, copy.RemotePath, copy.SizeBytes, copy.ObservedAt,
			)
			return err
		}
		_, err = db.Exec(
			`INSERT INTO artifact_remote_copies (job_id, attempt_id, path, name, r2_key, host, remote_path, size_bytes, observed_at)
			 VALUES (?, NULL, ?, ?, ?, ?, ?, ?, ?)`,
			copy.JobID, copy.Path, copy.Name, copy.R2Key, copy.Host, copy.RemotePath, copy.SizeBytes, copy.ObservedAt,
		)
		return err
	}
	if err != nil {
		return err
	}
	// A later metadata-only observation must not downgrade an already observed
	// size to unknown. Locator and observation time still refresh normally.
	if copy.AttemptID > 0 {
		_, err = db.Exec(
			`UPDATE artifact_remote_copies
			 SET r2_key = ?, host = ?, remote_path = ?,
			     size_bytes = CASE WHEN ? < 0 AND size_bytes >= 0 THEN size_bytes ELSE ? END,
			     observed_at = ?
			 WHERE id = ?`,
			copy.R2Key, copy.Host, copy.RemotePath, copy.SizeBytes, copy.SizeBytes, copy.ObservedAt, id,
		)
		return err
	}
	_, err = db.Exec(
		`UPDATE artifact_remote_copies
		 SET r2_key = ?, host = ?, remote_path = ?, attempt_id = NULL,
		     size_bytes = CASE WHEN ? < 0 AND size_bytes >= 0 THEN size_bytes ELSE ? END,
		     observed_at = ?
		 WHERE id = ?`,
		copy.R2Key, copy.Host, copy.RemotePath, copy.SizeBytes, copy.SizeBytes, copy.ObservedAt, id,
	)
	return err
}

// ArtifactRemoteCopyForPath returns the recorded remote locator for one
// logical output of exactly this job attempt, or nil when none was recorded.
// Aliases may share a locator, but conflicting locators are an error rather
// than an arbitrary last-row choice.
func ArtifactRemoteCopyForPath(db *sql.DB, jobID, attemptID int64, path string) (*ArtifactRemoteCopy, error) {
	rows, err := db.Query(
		`SELECT COALESCE(attempt_id, 0), path, name, r2_key, host, remote_path, size_bytes, observed_at
		 FROM artifact_remote_copies
		 WHERE job_id = ? AND COALESCE(attempt_id, 0) = ? AND path = ?
		 ORDER BY id ASC`,
		jobID, attemptID, path,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out *ArtifactRemoteCopy
	for rows.Next() {
		var c ArtifactRemoteCopy
		if err := rows.Scan(&c.AttemptID, &c.Path, &c.Name, &c.R2Key, &c.Host, &c.RemotePath, &c.SizeBytes, &c.ObservedAt); err != nil {
			return nil, err
		}
		c.JobID = jobID
		if out != nil && (out.R2Key != c.R2Key || out.Host != c.Host || out.RemotePath != c.RemotePath || out.SizeBytes != c.SizeBytes) {
			return nil, fmt.Errorf("ambiguous remote copies for job %d attempt %d path %q", jobID, attemptID, path)
		}
		if out == nil {
			out = &c
		}
	}
	return out, rows.Err()
}

func latestRunIDForJob(db *sql.DB, jobID int64) (*int64, error) {
	var runID sql.NullInt64
	if err := db.QueryRow(`SELECT latest_run_id FROM job_status WHERE id = ?`, jobID).Scan(&runID); err != nil {
		if err == sql.ErrNoRows {
			return nil, nil
		}
		return nil, err
	}
	if !runID.Valid {
		return nil, nil
	}
	return &runID.Int64, nil
}
