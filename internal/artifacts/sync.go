package artifacts

import (
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ssh"
)

// SyncResult captures artifact sync results.
type SyncResult struct {
	Added           int
	Skipped         int
	Downloaded      int
	DownloadedBytes int64
}

// manifestMissingSentinel is printed by the remote probe when the manifest
// file is confirmed absent.
const manifestMissingSentinel = "__WEFT_MANIFEST_MISSING__"

// FetchManifest loads the artifact manifest from the remote host.
// ErrManifestMissing is returned only on positive evidence of absence (the
// remote probe printed the sentinel); an SSH timeout or transport failure
// surfaces as its own error, because callers like `weft artifact add`
// initialize (and overwrite) a fresh manifest on confirmed absence.
func FetchManifest(host string, jobID int64, timeout time.Duration) (Manifest, error) {
	manifestPath := RemoteManifestPath(jobID)
	cmd := fmt.Sprintf("if [ -f %[1]s ]; then cat %[1]s; else echo %[2]s; fi", manifestPath, manifestMissingSentinel)
	stdout, stderr, err := ssh.RunWithTimeout(host, cmd, timeout)
	if err != nil {
		if msg := strings.TrimSpace(stderr); msg != "" {
			err = fmt.Errorf("%s: %w", msg, err)
		}
		return Manifest{}, fmt.Errorf("fetch manifest from %s: %w", host, err)
	}
	if strings.TrimSpace(stdout) == manifestMissingSentinel {
		return Manifest{}, ErrManifestMissing
	}
	return ParseManifest(stdout, jobID)
}

// SyncJob registers artifacts from a remote host. Versioned retained custody
// is durable but has no size metadata, so its bodies remain metadata-only until
// an explicit retrieval. Legacy manifests have no confirmed immutable backup,
// so their bytes are copied into the central cache for convenience; that copy
// is disposable like every cached body and is not durable custody.
func SyncJob(database *sql.DB, job *db.Job, timeout time.Duration) (SyncResult, error) {
	return syncHostJob(database, job, timeout, false)
}

// SyncOutstandingJob registers artifacts that are not already cached locally.
func SyncOutstandingJob(database *sql.DB, job *db.Job, timeout time.Duration) (SyncResult, error) {
	return syncHostJob(database, job, timeout, true)
}

func syncHostJob(database *sql.DB, job *db.Job, timeout time.Duration, outstandingOnly bool) (SyncResult, error) {
	// Do not turn a current DB attempt into evidence that an unattributed
	// completion's host_data row belongs to that attempt.
	physicalID := int64(0)
	if job != nil {
		physicalID = runIDValue(job.LatestRunID)
	}
	var err error
	job, err = artifactAttemptSnapshot(database, job)
	if err != nil {
		return SyncResult{}, err
	}
	snapshots, err := hostOutputSnapshots(database, job, physicalID)
	if err != nil {
		return SyncResult{}, err
	}
	manifest, sources, probeErr := fetchJobManifest(job, timeout)
	if probeErr != nil && !errors.Is(probeErr, ErrManifestMissing) && len(snapshots) == 0 {
		return SyncResult{}, probeErr
	}
	if probeErr != nil {
		manifest = Manifest{JobID: job.ID}
	}
	root := ResolveArtifactRoot(manifest, job.WorkingDir)

	var existingByPath map[string]db.Artifact
	if outstandingOnly {
		existing, err := db.ListArtifactsByJob(database, job.ID)
		if err != nil {
			return SyncResult{}, err
		}
		existingByPath = make(map[string]db.Artifact, len(existing))
		for _, art := range existing {
			existingByPath[art.Path] = art
		}
	}

	localRoot, err := ArtifactCacheDir()
	if err != nil {
		return SyncResult{}, err
	}
	// The manifest alone is not exhaustive: completion also snapshots local:
	// outputs and --produces declarations, even on hosts without R2 custody.
	specs := append([]ArtifactSpec(nil), manifest.Artifacts...)
	seen := make(map[string]bool)
	for _, spec := range specs {
		seen[spec.Path] = true
	}
	for rel := range snapshots {
		if !seen[rel] {
			specs = append(specs, ArtifactSpec{Path: rel})
			seen[rel] = true
		}
	}
	// Completion snapshots local: and --produces declarations independently
	// of the remote manifest. Keep unrecorded declarations unresolved rather
	// than interpreting an absent host_data row as proof of absence.
	declared := declaredSnapshotPaths(job)
	var unresolved []string
	for _, rel := range declared {
		if snapshots[rel] == "" && (!seen[rel] || probeErr != nil) {
			unresolved = append(unresolved, rel)
		}
	}
	result := SyncResult{}
	for _, spec := range specs {
		if strings.TrimSpace(spec.Path) == "" {
			result.Skipped++
			continue
		}
		remotePath, snapshot := snapshots[spec.Path]
		retainedPath, retained := sources[spec.Path]
		if !snapshot && retained {
			remotePath = retainedPath
		}
		if outstandingOnly {
			if art, ok := existingByPath[spec.Path]; ok &&
				((job.LatestRunID == nil && art.JobRunID == nil) ||
					(job.LatestRunID != nil && art.JobRunID != nil && *art.JobRunID == *job.LatestRunID)) {
				if snapshot || retained {
					locator, err := db.ArtifactRemoteCopyForPath(database, job.ID, runIDValue(job.LatestRunID), art.Path)
					if err != nil {
						return result, err
					}
					if locator != nil && locator.Host == job.Host && locator.RemotePath == remotePath {
						result.Skipped++
						continue
					}
				} else if art.StoredPath != "" {
					if _, err := os.Stat(filepath.Join(localRoot, art.StoredPath)); err == nil {
						result.Skipped++
						continue
					}
				}
			}
		}
		if snapshot || retained {
			if err := registerHostCustodyMetadata(database, job, spec, remotePath); err != nil {
				return result, err
			}
			result.Added++
			continue
		}
		if probeErr != nil {
			continue // No known source; do not infer absence or copy a mutable workdir.
		}
		remotePath = ResolveRemotePath(root, spec.Path)
		err := WithCacheLock(true, func(root string) error {
			var downloaded int64
			_, _, _, err := copyRemoteArtifact(job, spec, remotePath, root, ssh.CopyFromWithRetry, func(storedPath string, size int64, sha string) error {
				downloaded = size
				if err := DiscardVerifiedCacheBody(database, job.ID, job.LatestRunID, storedPath); err != nil {
					return err
				}
				return db.UpsertArtifactExact(database, db.Artifact{
					JobID: job.ID, JobRunID: job.LatestRunID, Name: spec.Name,
					Path: spec.Path, StoredPath: storedPath, SizeBytes: size, SHA256: sha,
				})
			})
			if err != nil {
				return err
			}
			result.Downloaded++
			result.DownloadedBytes += downloaded
			return nil
		})
		if err != nil {
			if optionalCopyFailureExcused(spec, job.Host, remotePath) {
				result.Skipped++
				continue
			}
			return result, err
		}
		result.Added++
	}
	if len(unresolved) != 0 {
		missing := fmt.Errorf("declared outputs have no recorded snapshot or manifest source: %s", strings.Join(unresolved, ", "))
		if probeErr != nil {
			return result, errors.Join(probeErr, missing)
		}
		return result, missing
	}
	if probeErr != nil && (!errors.Is(probeErr, ErrManifestMissing) || result.Added == 0) {
		return result, probeErr
	}
	return result, nil
}

func declaredSnapshotPaths(job *db.Job) []string {
	var paths []string
	seen := make(map[string]bool)
	add := func(raw string) {
		rel := filepath.ToSlash(filepath.Clean(strings.TrimSpace(raw)))
		if rel != "." && rel != "" && !seen[rel] {
			seen[rel] = true
			paths = append(paths, rel)
		}
	}
	for _, ref := range job.Outputs {
		if strings.HasPrefix(ref, "local:") {
			add(strings.TrimPrefix(ref, "local:"))
		}
	}
	for _, raw := range job.Produces {
		if idx := strings.LastIndex(raw, ":"); idx >= 0 {
			if _, err := strconv.ParseInt(raw[idx+1:], 10, 64); err == nil {
				raw = raw[:idx]
			}
		}
		add(raw)
	}
	return paths
}

// hostOutputSnapshots accepts only the exact path written by completion for
// this job and physical attempt. An asset ID or a workdir path alone is not
// evidence of durable custody. Unknown attempt attribution stays unknown.
func hostOutputSnapshots(database *sql.DB, job *db.Job, physicalID int64) (map[string]string, error) {
	result := make(map[string]string)
	if physicalID <= 0 {
		return result, nil
	}
	if err := dataloc.InitSchema(database); err != nil {
		return nil, err
	}
	entries, err := dataloc.ListHostAssets(database, job.Host)
	if err != nil {
		return nil, err
	}
	prefix := strconv.FormatInt(job.ID, 10) + "/"
	for _, entry := range entries {
		if entry.Asset.Kind != dataloc.AssetJobOutput || !strings.HasPrefix(entry.Asset.ID, prefix) {
			continue
		}
		rel := strings.TrimPrefix(entry.Asset.ID, prefix)
		if clean, ok := DeclaredWorkdirRelPath(rel); !ok || clean != rel {
			continue
		}
		want := RemoteOutputSnapshotPath(job.ID, physicalID, rel)
		if entry.Path == want {
			result[rel] = want
		}
	}
	return result, nil
}

func registerHostCustodyMetadata(database *sql.DB, job *db.Job, spec ArtifactSpec, remotePath string) error {
	_, err := db.FindArtifactByRunPath(database, job.ID, job.LatestRunID, spec.Path, spec.Name)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if errors.Is(err, sql.ErrNoRows) {
		if err := db.UpsertArtifactExact(database, db.Artifact{
			JobID:      job.ID,
			JobRunID:   job.LatestRunID,
			Name:       spec.Name,
			Path:       spec.Path,
			StoredPath: "",
			SizeBytes:  -1,
		}); err != nil {
			return err
		}
	}
	// An existing row may be the only reference to previously copied legacy
	// bytes. Registration refreshes provenance without clearing that residency
	// or replacing a known digest with unobserved metadata.
	return db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
		JobID:      job.ID,
		AttemptID:  runIDValue(job.LatestRunID),
		Path:       spec.Path,
		Name:       spec.Name,
		Host:       job.Host,
		RemotePath: remotePath,
		SizeBytes:  -1,
	})
}

func runIDValue(runID *int64) int64 {
	if runID == nil {
		return 0
	}
	return *runID
}

// optionalCopyFailureExcused reports whether a failed copy of spec is excused:
// the declaration is optional and a probe on host confirmed its source is
// missing. A probe that fails, or any answer other than the exact missing
// marker, is unknown and leaves the copy failure in force.
func optionalCopyFailureExcused(spec ArtifactSpec, host, remotePath string) bool {
	if !spec.Optional {
		return false
	}
	target := "'" + strings.ReplaceAll(remotePath, "'", `'\''`) + "'"
	if rest, ok := strings.CutPrefix(remotePath, "~/"); ok {
		target = `"$HOME"/'` + strings.ReplaceAll(rest, "'", `'\''`) + "'"
	}
	stdout, _, err := ssh.Run(host, "test -e "+target+" && echo EXISTS || echo NOTEXISTS")
	if err != nil {
		return false
	}
	return strings.TrimSpace(stdout) == "NOTEXISTS"
}

func copyRemoteArtifact(job *db.Job, spec ArtifactSpec, remotePath, localRoot string, copyFrom func(remotePath, host, localPath string) error, bind func(storedPath string, size int64, sha string) error) (storedPath string, size int64, sha string, err error) {
	runID := int64(0)
	if job.LatestRunID != nil {
		runID = *job.LatestRunID
	}
	storedPath = LocalAttemptStoredPath(job.ID, runID, spec.Path)
	localPath := filepath.Join(localRoot, storedPath)
	size, sha, err = stageCacheBody(localPath, func(stage string) error {
		if err := copyFrom(remotePath, job.Host, stage); err != nil {
			return fmt.Errorf("copy artifact %q from %s:%s: %w", spec.Path, job.Host, remotePath, err)
		}
		return nil
	}, func(size int64, sha string) error {
		if bind == nil {
			return nil
		}
		return bind(storedPath, size, sha)
	})
	if err != nil {
		return "", 0, "", err
	}
	return storedPath, size, sha, nil
}

// StoreRemoteArtifact copies a remote file into the local artifact cache and
// records it in the artifact database.
func StoreRemoteArtifact(database *sql.DB, job *db.Job, relPath, remotePath string, copyFrom func(remotePath, host, localPath string) error) error {
	if job == nil || strings.TrimSpace(relPath) == "" || strings.TrimSpace(remotePath) == "" {
		return nil
	}
	var err error
	job, err = artifactAttemptSnapshot(database, job)
	if err != nil {
		return err
	}
	spec := ArtifactSpec{Path: relPath}
	return WithCacheLock(true, func(root string) error {
		_, _, _, err := copyRemoteArtifact(job, spec, remotePath, root, copyFrom, func(storedPath string, size int64, sha string) error {
			if err := DiscardVerifiedCacheBody(database, job.ID, job.LatestRunID, storedPath); err != nil {
				return err
			}
			return db.UpsertArtifactExact(database, db.Artifact{
				JobID: job.ID, JobRunID: job.LatestRunID, Path: relPath,
				StoredPath: storedPath, SizeBytes: size, SHA256: sha,
			})
		})
		return err
	})
}

// StoreLocalArtifact copies a local file into the artifact cache and records
// it in the artifact database, attributed to the job's latest run.
func StoreLocalArtifact(database *sql.DB, jobID int64, relPath, sourcePath string) error {
	return StoreLocalArtifactForRun(database, jobID, 0, relPath, sourcePath)
}

// StoreLocalArtifactForRun records the artifact under the run whose bytes were
// fetched; a non-positive runID falls back to latest-run attribution
// (spec: ArtifactRetrievalCoversAllRuns in specs/job-lifecycle.allium).
func StoreLocalArtifactForRun(database *sql.DB, jobID, runID int64, relPath, sourcePath string) error {
	return storeLocalArtifactForRun(database, jobID, runID, relPath, sourcePath, false)
}

// StoreArtifactForRun publishes bytes already owned by this live capture
// without copying them into another stage.
func (s *CacheCaptureStage) StoreArtifactForRun(database *sql.DB, jobID, runID int64, relPath, sourcePath string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.done || s.lease == nil || s.root == nil {
		return fmt.Errorf("cache capture stage is not live")
	}
	relative, err := filepath.Rel(s.Path, sourcePath)
	if err != nil || relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
		return fmt.Errorf("artifact source is outside its owned capture stage")
	}
	rootRelative := filepath.Join(s.ID, cacheStageBodyName, relative)
	for parent := filepath.Dir(rootRelative); parent != "."; parent = filepath.Dir(parent) {
		info, err := s.root.Lstat(parent)
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("artifact source has a non-directory staging ancestor")
		}
	}
	if _, err := s.root.Lstat(rootRelative); err != nil {
		return err
	}
	return storeLocalArtifactForRun(database, jobID, runID, relPath, sourcePath, true)
}

func storeLocalArtifactForRun(database *sql.DB, jobID, runID int64, relPath, sourcePath string, staged bool) error {
	if strings.TrimSpace(relPath) == "" {
		return nil
	}
	if runID <= 0 {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return err
		}
		if job != nil && job.LatestRunID != nil {
			runID = *job.LatestRunID
		}
	}
	localRoot, err := ArtifactCacheDir()
	if err != nil {
		return err
	}

	storedPath := LocalAttemptStoredPath(jobID, runID, relPath)
	localPath := filepath.Join(localRoot, storedPath)
	// The destination directory is created only at publication, inside the
	// lock that confirmed the client root is isolated from producer storage.
	return WithCacheLock(true, func(root string) error {
		bind := func(size int64, sha string) error {
			if err := DiscardVerifiedCacheBody(database, jobID, &runID, storedPath); err != nil {
				return err
			}
			return db.UpsertArtifactExact(database, db.Artifact{
				JobID: jobID, JobRunID: &runID, Path: relPath,
				StoredPath: storedPath, SizeBytes: size, SHA256: sha,
			})
		}
		if staged {
			_, _, err := publishCacheBody(sourcePath, localPath, bind)
			return err
		}
		_, _, err := stageCacheBody(localPath, func(stage string) error {
			return CopyLocalArtifactBody(sourcePath, stage)
		}, bind)
		return err
	})
}

// Resolve attribution before copying bytes. A concurrent retry or hedge
// selection must not attribute an in-flight transfer to a different attempt.
func artifactAttemptSnapshot(database *sql.DB, job *db.Job) (*db.Job, error) {
	if job == nil {
		return nil, fmt.Errorf("artifact sync requires a job")
	}
	if job.LatestRunID != nil && *job.LatestRunID > 0 {
		return job, nil
	}
	current, err := db.GetJobByID(database, job.ID)
	if err != nil {
		return nil, err
	}
	if current == nil || current.LatestRunID == nil {
		return job, nil
	}
	snapshot := *job
	snapshot.LatestRunID = current.LatestRunID
	return &snapshot, nil
}

// LocalAttemptStoredPath keeps distinct executions' cached bytes separate.
func LocalAttemptStoredPath(jobID, runID int64, artifactPath string) string {
	if runID > 0 {
		return filepath.Join(fmt.Sprintf("%d", jobID), "attempts", fmt.Sprintf("%d", runID), LocalRelativePath(artifactPath))
	}
	return LocalStoredPath(jobID, artifactPath)
}

// CopyLocalArtifactBody copies regular files or directory trees into a
// caller-owned destination and rejects non-regular tree members. Cache
// publication and locking are the caller's responsibility.
func CopyLocalArtifactBody(src, dst string) error {
	if filepath.Clean(src) == filepath.Clean(dst) {
		return nil
	}
	srcInfo, err := os.Stat(src)
	if err != nil {
		return err
	}
	if srcInfo.IsDir() {
		return filepath.WalkDir(src, func(current string, entry os.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			rel, err := filepath.Rel(src, current)
			if err != nil {
				return err
			}
			target := filepath.Join(dst, rel)
			if entry.IsDir() {
				return os.MkdirAll(target, 0o755)
			}
			if !entry.Type().IsRegular() {
				return fmt.Errorf("unsupported artifact entry %s", current)
			}
			return CopyLocalArtifactBody(current, target)
		})
	}
	dstInfo, err := os.Stat(dst)
	if err == nil && os.SameFile(srcInfo, dstInfo) {
		return nil
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}

	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	out, err := os.Create(dst)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		return err
	}
	return out.Close()
}

// DiscardVerifiedCacheBody removes an existing registered cache body before
// its row is rebound to replacement bytes. A crash between removal, binding
// and publication leaves a cache miss, never old bytes under a new digest.
// The caller holds the exclusive cache lock. Unknown or changed bodies stay.
func DiscardVerifiedCacheBody(database *sql.DB, jobID int64, runID *int64, storedPath string) error {
	clean, err := CacheStoredName(storedPath)
	if err != nil {
		return err
	}
	if clean != storedPath {
		return fmt.Errorf("client cache body path is not canonical; preserving it")
	}
	root, err := ArtifactCacheDir()
	if err != nil {
		return err
	}
	cache, err := os.OpenRoot(root)
	if err != nil {
		return err
	}
	defer cache.Close()
	path := filepath.Join(root, clean)
	for parent := filepath.Dir(clean); parent != "."; parent = filepath.Dir(parent) {
		info, err := cache.Lstat(parent)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		if !info.IsDir() {
			return fmt.Errorf("client cache body has a non-directory ancestor; preserving it")
		}
	}
	before, err := cache.Lstat(clean)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	if !before.Mode().IsRegular() && !before.IsDir() {
		return fmt.Errorf("existing artifact cache body is not a regular file or directory; preserving it")
	}
	if database == nil {
		return fmt.Errorf("existing artifact cache body has no available identity registry; preserving it")
	}
	owned, err := db.FindArtifactByExactStoredPath(database, jobID, runID, storedPath)
	if err != nil {
		return err
	}
	matches, err := db.ArtifactCacheBindingsMatch(database, storedPath, owned.SHA256, owned.SizeBytes)
	if err != nil {
		return err
	}
	if !matches {
		return fmt.Errorf("existing artifact cache body has ambiguous identity bindings; preserving it")
	}
	observed, err := dataloc.DigestPath(path)
	if err != nil {
		return err
	}
	if owned.SHA256 == "" || observed.SizeBytes != owned.SizeBytes || !strings.EqualFold(observed.Hash, owned.SHA256) {
		return fmt.Errorf("existing artifact cache body differs from its recorded identity; preserving it")
	}
	current, err := cache.Lstat(clean)
	if err != nil {
		return err
	}
	if !os.SameFile(before, current) || before.Size() != current.Size() || !before.ModTime().Equal(current.ModTime()) {
		return fmt.Errorf("existing artifact cache body changed during verification; preserving it")
	}
	if err := cache.RemoveAll(clean); err != nil {
		return err
	}
	return db.ClearArtifactCacheBindings(database, []string{storedPath})
}

// stageCacheBody digests an owned staging body, binds its identity while
// the final path is absent, and publishes it whole. The bind callback must
// discard a positively verified previous body before changing its row.
func stageCacheBody(dst string, copyBody func(string) error, bind func(size int64, sha string) error) (int64, string, error) {
	stage, err := BeginCacheCaptureStage()
	if err != nil {
		return 0, "", err
	}
	defer stage.Release()
	if err := copyBody(stage.Path); err != nil {
		return 0, "", err
	}
	return publishCacheBody(stage.Path, dst, bind)
}

func publishCacheBody(stagedPath, dst string, bind func(size int64, sha string) error) (int64, string, error) {
	stagedInfo, err := os.Lstat(stagedPath)
	if err != nil {
		return 0, "", err
	}
	if !stagedInfo.IsDir() && !stagedInfo.Mode().IsRegular() {
		return 0, "", fmt.Errorf("artifact capture is not a regular file or directory")
	}
	info, err := dataloc.DigestPath(stagedPath)
	if err != nil {
		return 0, "", err
	}
	if bind != nil {
		if err := bind(info.SizeBytes, info.Hash); err != nil {
			return 0, "", err
		}
	}
	// The destination directory appears only at publication, so an
	// interrupted capture leaves no numbered-tree litter at all.
	if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
		return 0, "", err
	}
	// Binding has already discarded any positively identified previous
	// body. An unrecognized concurrent replacement must not be overwritten.
	if stagedInfo.IsDir() {
		if _, err := os.Lstat(dst); err == nil {
			return 0, "", fmt.Errorf("cache destination appeared during capture; preserving it")
		} else if !errors.Is(err, os.ErrNotExist) {
			return 0, "", err
		}
		if err := os.Rename(stagedPath, dst); err != nil {
			return 0, "", err
		}
	} else if err := os.Link(stagedPath, dst); err != nil {
		return 0, "", err
	}
	return info.SizeBytes, info.Hash, nil
}
