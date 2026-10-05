package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

// pruneRemoteStore shares one network budget among all discovery and verification
// operations. In particular, waiting for a slot cannot consume the network timeout.
type pruneRemoteStore struct {
	backend pruneObjectStore
	slots   chan struct{}
}

func newPruneRemoteStore(backend pruneObjectStore, concurrency int) pruneObjectStore {
	if backend == nil {
		return nil
	}
	if concurrency < 1 {
		concurrency = 1
	}
	return &pruneRemoteStore{backend: backend, slots: make(chan struct{}, concurrency)}
}

func (s *pruneRemoteStore) acquire(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case s.slots <- struct{}{}:
		if err := ctx.Err(); err != nil {
			<-s.slots
			return err
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *pruneRemoteStore) ListObjects(ctx context.Context, prefix string) ([]r2.ObjectInfo, error) {
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer func() { <-s.slots }()
	operationCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return s.backend.ListObjects(operationCtx, prefix)
}

func (s *pruneRemoteStore) HeadObject(ctx context.Context, key string) (*r2.ObjectInfo, error) {
	if err := s.acquire(ctx); err != nil {
		return nil, err
	}
	defer func() { <-s.slots }()
	operationCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return s.backend.HeadObject(operationCtx, key)
}

func (s *pruneRemoteStore) DownloadObjectToWriterWithIdleTimeout(ctx context.Context, key string, dst io.Writer, idleTimeout time.Duration) (int64, error) {
	if err := s.acquire(ctx); err != nil {
		return 0, err
	}
	defer func() { <-s.slots }()
	return s.backend.DownloadObjectToWriterWithIdleTimeout(ctx, key, dst, idleTimeout)
}

// pruneCatalogJobResult is produced independently for each scoped job, then
// merged in input order rather than completion order.
type pruneCatalogJobResult struct {
	sources  map[string][]pruneRecoverySource
	warnings []string
	complete bool
}

// discoverPruneSources discovers backing identities, not proofs of matching
// content. Only the verifier may decide whether a source is safe to rely on.
func discoverPruneSources(ctx context.Context, database *sql.DB, jobs []*db.Job, store pruneObjectStore, includeOutputs bool, keepPath func(string) bool) (pruneCatalog, error) {
	catalog := pruneCatalog{Sources: make(map[string][]pruneRecoverySource), Complete: true}
	if err := ctx.Err(); err != nil {
		return catalog, err
	}
	if len(jobs) == 0 {
		return catalog, nil
	}

	results := make([]pruneCatalogJobResult, len(jobs))
	const maxWorkers = 4
	workerCount := min(len(jobs), maxWorkers)
	indices := make(chan int)
	var workers sync.WaitGroup
	workers.Add(workerCount)
	for range workerCount {
		go func() {
			defer workers.Done()
			for index := range indices {
				if ctx.Err() != nil {
					continue
				}
				results[index] = discoverPruneJobSources(ctx, database, jobs[index], store, includeOutputs, keepPath)
			}
		}()
	}
dispatch:
	for i := range jobs {
		select {
		case <-ctx.Done():
			break dispatch
		case indices <- i:
		}
	}
	close(indices)
	workers.Wait()
	if err := ctx.Err(); err != nil {
		return catalog, err
	}

	for _, result := range results {
		if !result.complete {
			catalog.Complete = false
		}
		catalog.Warnings = append(catalog.Warnings, result.warnings...)
		for rel, sources := range result.sources {
			catalog.Sources[rel] = append(catalog.Sources[rel], sources...)
		}
	}
	return catalog, nil
}

func discoverPruneJobSources(ctx context.Context, database *sql.DB, job *db.Job, store pruneObjectStore, includeOutputs bool, keepPath func(string) bool) pruneCatalogJobResult {
	result := pruneCatalogJobResult{sources: make(map[string][]pruneRecoverySource), complete: true}
	if job == nil {
		result.complete = false
		result.warnings = append(result.warnings, "cannot discover prune sources: nil job")
		return result
	}

	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		result.complete = false
		result.warnings = append(result.warnings, fmt.Sprintf("job %d: query local artifact cache: %v", job.ID, err))
	} else {
		for _, entry := range entries {
			rel, valid := pruneSourceRelPath(entry.Path)
			if !valid || !pruneStoredPathValid(entry.StoredPath) {
				result.complete = false
				result.warnings = append(result.warnings, fmt.Sprintf("job %d: unsupported artifact path %q or cache path %q; backup unknown", job.ID, entry.Path, entry.StoredPath))
				continue
			}
			if keepPath != nil && !keepPath(rel) {
				continue
			}
			localPath, pathErr := artifacts.LocalPathFromStored(entry.StoredPath)
			if pathErr != nil {
				result.complete = false
				result.warnings = append(result.warnings, fmt.Sprintf("job %d: resolve artifact cache path %q: %v", job.ID, entry.StoredPath, pathErr))
				continue
			}
			result.sources[rel] = append(result.sources[rel], pruneRecoverySource{LocalPath: localPath})
		}
	}

	if !job.IsLaunchJob() {
		return result
	}
	if store == nil {
		result.complete = false
		result.warnings = append(result.warnings, fmt.Sprintf("job %d: R2 not configured; cloud backups unknown", job.ID))
		return result
	}
	prefix := r2keys.JobPrefix(job.ID) + "/"
	objects, err := store.ListObjects(ctx, prefix)
	if err != nil {
		result.complete = false
		result.warnings = append(result.warnings, fmt.Sprintf("job %d: list R2 objects under %s: %v", job.ID, prefix, err))
	}
	// Confirmed object observations remain usable after a partial listing;
	// the incomplete catalog cannot prove absence or narrow a disk scan.
	sort.Slice(objects, func(i, j int) bool { return objects[i].Key < objects[j].Key })
	for _, object := range objects {
		if rel, valid := pruneObjectRelPath(job.ID, object.Key, includeOutputs); valid && (keepPath == nil || keepPath(rel)) {
			result.sources[rel] = append(result.sources[rel], pruneRecoverySource{Object: object})
		}
	}
	return result
}

// Key parsing recognizes only the four published file namespaces. The
// artifacts/files/ segment describes storage, not a literal artifacts/
// directory in the original worktree.
func pruneObjectRelPath(jobID int64, key string, includeOutputs bool) (string, bool) {
	root := r2keys.JobPrefix(jobID) + "/"
	if !strings.HasPrefix(key, root) {
		return "", false
	}
	remainder := strings.TrimPrefix(key, root)
	runID := int64(0)
	if strings.HasPrefix(remainder, "runs/") {
		candidate, _, ok := strings.Cut(strings.TrimPrefix(remainder, "runs/"), "/")
		if !ok || candidate == "" {
			return "", false
		}
		parsed, err := strconv.ParseInt(candidate, 10, 64)
		if err != nil || parsed <= 0 || strconv.FormatInt(parsed, 10) != candidate {
			return "", false
		}
		runID = parsed
	}
	// Comparing against the full constructor prevents accepting malformed
	// attempt tokens or some other job's similarly named object.
	filePrefix := r2keys.JobAttemptArtifactFilesPrefix(jobID, runID)
	if strings.HasPrefix(key, filePrefix) {
		return pruneSourceRelPath(strings.TrimPrefix(key, filePrefix))
	}
	if includeOutputs {
		filePrefix = r2keys.JobAttemptOutputsPrefix(jobID, runID)
		if strings.HasPrefix(key, filePrefix) {
			return pruneSourceRelPath(strings.TrimPrefix(key, filePrefix))
		}
	}
	return "", false
}

// pruneSourceRelPath preserves the worktree spelling exactly. Cleaning a key
// before validation could turn a traversal into an apparently valid alias.
func pruneSourceRelPath(rel string) (string, bool) {
	if rel == "" || path.IsAbs(rel) || strings.ContainsAny(rel, "\\\x00") || strings.TrimSpace(rel) != rel {
		return "", false
	}
	for _, part := range strings.Split(rel, "/") {
		if part == "" || part == "." || part == ".." {
			return "", false
		}
	}
	if path.Clean(rel) != rel {
		return "", false
	}
	return rel, true
}

func pruneStoredPathValid(stored string) bool {
	if filepath.IsAbs(stored) || stored == "" || strings.ContainsAny(stored, "\\\x00") {
		return false
	}
	for _, part := range strings.Split(filepath.ToSlash(stored), "/") {
		if part == "" || part == "." || part == ".." {
			return false
		}
	}
	return true
}
