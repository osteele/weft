package db

import (
	"database/sql"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strconv"
	"strings"
)

// ArtifactCacheResidentBytes counts registered central job-output files once
// per stored path. Stale bindings overcount safely; unregistered files require
// a manual full inventory. Unknown sizes and unsafe paths fail closed.
func ArtifactCacheResidentBytes(database *sql.DB) (int64, error) {
	rows, err := database.Query(`SELECT stored_path, MIN(size_bytes), MAX(size_bytes) FROM artifacts WHERE stored_path <> '' GROUP BY stored_path`)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var total int64
	for rows.Next() {
		var path string
		var minimum, size sql.NullInt64
		if err := rows.Scan(&path, &minimum, &size); err != nil {
			return 0, err
		}
		if !cacheOutputPath(path) {
			return 0, fmt.Errorf("unknown output-cache residency: unsafe stored path %q", path)
		}
		if !minimum.Valid || minimum.Int64 < 0 || !size.Valid || size.Int64 < 0 || size.Int64 > math.MaxInt64-total {
			return 0, fmt.Errorf("unknown output-cache residency for %q", path)
		}
		total += size.Int64
	}
	return total, rows.Err()
}

func cacheOutputPath(path string) bool {
	if filepath.IsAbs(path) || filepath.Clean(path) != path {
		return false
	}
	first, _, found := strings.Cut(filepath.ToSlash(path), "/")
	if !found {
		return false
	}
	id, err := strconv.ParseInt(first, 10, 64)
	return err == nil && id > 0
}

// ArtifactCacheHasStoredAncestor reports another registered body covering this
// path. A cached directory owns its members even when a member has its own row.
func ArtifactCacheHasStoredAncestor(database *sql.DB, stored string) (bool, error) {
	var found bool
	err := database.QueryRow(`SELECT EXISTS (
 SELECT 1 FROM artifacts WHERE stored_path <> ''
 AND instr(?, stored_path || '/') = 1
)`, stored).Scan(&found)
	return found, err
}

// ArtifactCacheCandidateHashes selects a fixed number of oldest registered
// small groups without walking or hashing the filesystem.
func ArtifactCacheCandidateHashes(database *sql.DB, limit int, maxBytes int64) ([]string, error) {
	if limit <= 0 || limit > 16 || maxBytes <= 0 {
		return nil, fmt.Errorf("invalid bounded cache candidate request")
	}
	rows, err := database.Query(`SELECT a.sha256 FROM artifacts a
 LEFT JOIN artifact_cache_access ca ON ca.sha256 = a.sha256
 WHERE a.sha256 <> ''
 GROUP BY a.sha256
 HAVING COUNT(*) <= 8 AND COUNT(DISTINCT NULLIF(a.stored_path, '')) BETWEEN 1 AND 4
 AND MIN(a.size_bytes) > 0 AND MAX(a.size_bytes) <= ?
 ORDER BY COALESCE(ca.last_access, 0), a.sha256 LIMIT ?`, maxBytes, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var hashes []string
	for rows.Next() {
		var hash string
		if err := rows.Scan(&hash); err != nil {
			return nil, err
		}
		hashes = append(hashes, hash)
	}
	return hashes, rows.Err()
}

var ErrArtifactCacheReferenceLimit = errors.New("cache reference limit exceeded")

// ArtifactCacheRowsForHash includes metadata-only references and rejects an
// incomplete result rather than treating a bounded prefix as every owner.
func ArtifactCacheRowsForHash(database *sql.DB, hash string, maxRows int) ([]Artifact, error) {
	if maxRows <= 0 {
		return nil, fmt.Errorf("cache reference bound must be positive")
	}
	rows, err := database.Query(`SELECT id, job_id, attempt_id, name, path, stored_path, size_bytes, sha256, created_at FROM artifacts WHERE sha256 = ? ORDER BY id LIMIT ?`, hash, maxRows+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []Artifact
	for rows.Next() {
		var a Artifact
		var run sql.NullInt64
		if err := rows.Scan(&a.ID, &a.JobID, &run, &a.Name, &a.Path, &a.StoredPath, &a.SizeBytes, &a.SHA256, &a.CreatedAt); err != nil {
			return nil, err
		}
		if run.Valid {
			a.JobRunID = &run.Int64
		}
		out = append(out, a)
		if len(out) > maxRows {
			return nil, fmt.Errorf("%w: %d", ErrArtifactCacheReferenceLimit, maxRows)
		}
	}
	return out, rows.Err()
}

// ArtifactCacheBindings returns distinct central job-output cache bindings,
// least recently accessed first. limit <= 0 returns every binding. Stored paths
// outside the numbered cache layout are never returned, so payload, system, or
// otherwise unrecognized bindings are left untouched by cache maintenance.
func ArtifactCacheBindings(database *sql.DB, limit int) ([]string, error) {
	if limit <= 0 {
		limit = -1 // SQLite: no limit
	}
	rows, err := database.Query(`SELECT a.stored_path FROM artifacts a
 LEFT JOIN artifact_cache_access ca ON ca.sha256 = a.sha256 AND a.sha256 <> ''
 WHERE a.stored_path <> ''
 GROUP BY a.stored_path
 ORDER BY MIN(COALESCE(ca.last_access, 0)), a.stored_path
 LIMIT ?`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return nil, err
		}
		if cacheOutputPath(path) {
			out = append(out, path)
		}
	}
	return out, rows.Err()
}

// SampleArtifactCacheBindings scans distinct output-cache metadata and keeps at
// most limit paths using reservoir sampling. It returns the full binding count
// without materializing every path in memory. limit <= 0 returns every binding.
// choose selects an index in [0, n); callers use rand.IntN in production.
func SampleArtifactCacheBindings(database *sql.DB, limit int, choose func(int) int) ([]string, int, error) {
	if limit > 0 && choose == nil {
		return nil, 0, fmt.Errorf("bounded cache binding sample requires an index selector")
	}
	rows, err := database.Query(`SELECT DISTINCT stored_path FROM artifacts WHERE stored_path <> '' ORDER BY stored_path`)
	if err != nil {
		return nil, 0, err
	}
	defer rows.Close()
	var paths []string
	if limit > 0 {
		paths = make([]string, 0, limit)
	}
	total := 0
	for rows.Next() {
		var path string
		if err := rows.Scan(&path); err != nil {
			return nil, 0, err
		}
		if !cacheOutputPath(path) {
			continue
		}
		total++
		if limit <= 0 || len(paths) < limit {
			paths = append(paths, path)
		} else if index := choose(total); index < limit {
			paths[index] = path
		}
	}
	if err := rows.Err(); err != nil {
		return nil, 0, err
	}
	return paths, total, nil
}

// ArtifactCacheBindingsMatch requires every binding at a stored path to
// identify the same body. Missing and ambiguous ownership both fail closed.
func ArtifactCacheBindingsMatch(database *sql.DB, path, sha string, size int64) (bool, error) {
	var match bool
	err := database.QueryRow(`SELECT COUNT(*) > 0 AND
		COUNT(*) = COUNT(CASE WHEN LOWER(sha256) = LOWER(?) AND size_bytes = ? THEN 1 END)
		FROM artifacts WHERE stored_path = ?`, sha, size, path).Scan(&match)
	return match, err
}

// ClearArtifactCacheBindings clears local residency for the given central cache
// paths after eviction or confirmed filesystem absence. Every row bound to a
// removed path loses only its stored_path: lineage, attempt attribution, size,
// digest, and remote-copy rows are preserved. Non-cache paths are ignored.
func ClearArtifactCacheBindings(database *sql.DB, paths []string) error {
	if len(paths) == 0 {
		return nil
	}
	tx, err := database.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	for _, path := range paths {
		if !cacheOutputPath(path) {
			continue
		}
		if _, err := tx.Exec(`UPDATE artifacts SET stored_path = '' WHERE stored_path = ?`, path); err != nil {
			return err
		}
	}
	return tx.Commit()
}
