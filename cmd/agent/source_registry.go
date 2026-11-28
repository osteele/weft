package main

import (
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/opsqueue"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/sysload"
)

// sourceCacheDir returns the directory where the agent keeps the most recent
// source tarball for each RemoteDir, so it can re-extract on demand if a
// job's working directory is found empty/incomplete at start. Overridable
// for tests via sourceCacheDirOverride.
//
// Default selection (resolveSourceCacheDir): cloud rentals run the agent as
// root and use /var/cache/weft-sources; on-prem hosts run as a regular user
// and use ${XDG_CACHE_HOME:-$HOME/.cache}/weft-sources. Non-root processes
// without a usable HOME fall back to os.TempDir()/weft-sources rather than
// /var/cache (which is the original permission-denied bug). Resolution is
// lazy so privilege drops between init and first use, and tests that
// t.Setenv HOME/XDG_CACHE_HOME, are honored.
var sourceCacheDirOverride string

func sourceCacheDir() string {
	if sourceCacheDirOverride != "" {
		return sourceCacheDirOverride
	}
	return resolveSourceCacheDir()
}

// resolveSourceCacheDir picks a writable default for the source tarball
// cache. Root processes (typical on cloud rentals) get the system path;
// other uids get a user-cache path so the agent can mkdir without sudo.
// When XDG_CACHE_HOME is unset and UserHomeDir fails (HOME-less daemons,
// stripped-env containers), fall back to a TempDir path the current uid
// can definitely write — never /var/cache, which is the configuration
// that originally produced the permission-denied wedge.
func resolveSourceCacheDir() string {
	const systemPath = "/var/cache/weft-sources"
	if os.Geteuid() == 0 {
		return systemPath
	}
	if dir := os.Getenv("XDG_CACHE_HOME"); dir != "" {
		return filepath.Join(dir, "weft-sources")
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		return filepath.Join(home, ".cache", "weft-sources")
	}
	return filepath.Join(os.TempDir(), "weft-sources")
}

// sourceRegistry maps a RemoteDir (the on-rental absolute path of a project's
// working directory) to the most recently applied source payload for that
// directory. It is populated by applySourceUpdate and consulted by
// admitIfPinVerified before each job or setup prewarm is admitted.
//
// The registry lets the agent recover from a missing/partial workdir without
// requiring the controller to re-send the job request. The original failure
// mode this guards against: a previous campaign-mid eager-cleanup race
// (now fixed) deleted the workdir between checkForNewJobs polls. Even with
// that race fixed, the on-rental disk can still go missing for other reasons
// (manual rm, a buggy job, an interrupted source extract), and a one-line
// warning + re-extract is a much better failure mode than a silent
// ModuleNotFoundError.
type sourceRegistry struct {
	mu     sync.Mutex
	latest map[string]registeredSource // RemoteDir → source payload
}

type registeredSource struct {
	r2Key string
	blobs []controlplane.SourceBlob
}

var sources = &sourceRegistry{latest: map[string]registeredSource{}}

type activeSourceWorkdirTracker struct {
	mu    sync.Mutex
	users map[string]map[int64]int
	// publishing counts post-job publication fences per cleaned workdir.
	// A chain reads its attempt's outputs and artifact manifest from the
	// workdir until its custody is durable, so the tree must not be
	// replaced underneath it even after the job's own admission released.
	publishing map[string]int
}

var activeSourceWorkdirs = &activeSourceWorkdirTracker{users: map[string]map[int64]int{}}

// trackLocked records jobID as an active user of dir and returns the
// idempotent release. The caller holds t.mu.
func (t *activeSourceWorkdirTracker) trackLocked(jobID int64, dir string) func() {
	if t.users == nil {
		t.users = map[string]map[int64]int{}
	}
	jobs := t.users[dir]
	if jobs == nil {
		jobs = map[int64]int{}
		t.users[dir] = jobs
	}
	jobs[jobID]++

	var once sync.Once
	return func() {
		once.Do(func() {
			t.mu.Lock()
			defer t.mu.Unlock()
			jobs := t.users[dir]
			if jobs == nil {
				return
			}
			if jobs[jobID] <= 1 {
				delete(jobs, jobID)
			} else {
				jobs[jobID]--
			}
			if len(jobs) == 0 {
				delete(t.users, dir)
			}
		})
	}
}

// admitIfPinVerified verifies, under t.mu, that mount's root currently holds
// its exact pinned payload, and records jobID as an active user of the root in
// the same critical section. Verification reads the source registry (the
// recorded payload identity for the root) and the populated-directory test;
// the latter only detects a wiped tree after the registry identity matched and
// never substitutes for it — an unregistered root is a hard error, never
// "verified". Holding t.mu across both means a concurrent replacement
// (applySourceUpdate, restoration) can neither run between the observation
// and the admission count nor make a merely nonempty directory pass for the
// wrong payload while an extraction is in flight.
//
// verified=false with a nil error means the standard repair must run first
// (pin switch or restoration); the caller retries admission afterwards.
func (t *activeSourceWorkdirTracker) admitIfPinVerified(jobID int64, mount cloud.SourceMount) (release func(), verified bool, err error) {
	dir := mount.RemoteDir
	if strings.TrimSpace(dir) == "" {
		return func() {}, true, nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	source, ok := sources.lookupSource(dir)
	if !ok {
		return nil, false, fmt.Errorf("empty or missing source directory has no registered source payload")
	}
	if mount.R2Key != "" && (source.r2Key != mount.R2Key || (mount.Blobs != nil && !slices.Equal(source.blobs, mount.Blobs))) {
		return nil, false, nil
	}
	if !hasSourceMarkers(dir) {
		return nil, false, nil
	}
	if jobID <= 0 {
		return func() {}, true, nil
	}
	return t.trackLocked(jobID, filepath.Clean(dir)), true, nil
}

// admitVerifiedSourceMounts holds each pin-verified root until release.
// Verification and admission share replacement's tracker gate per mount.
// Earlier holds remain while later mounts are checked; failure releases them.
func admitVerifiedSourceMounts(bucket string, jobID int64, mounts []cloud.SourceMount) (func(), error) {
	held := make([]func(), 0, len(mounts))
	release := func() {
		for i := len(held) - 1; i >= 0; i-- {
			held[i]()
		}
	}
	for _, mount := range mounts {
		releaseMount, err := admitVerifiedSourceMount(bucket, jobID, mount)
		if err != nil {
			release()
			return nil, fmt.Errorf("restore source mount %s: %w", mount.RemoteDir, err)
		}
		held = append(held, releaseMount)
	}
	return release, nil
}

// admitVerifiedSourceMount repairs an unverified mount once before a final
// admission check. Network preparation runs outside the gate; destructive
// repair and final verification use the same tracker gate.
func admitVerifiedSourceMount(bucket string, jobID int64, mount cloud.SourceMount) (func(), error) {
	release, verified, err := activeSourceWorkdirs.admitIfPinVerified(jobID, mount)
	if err != nil || verified {
		return release, err
	}
	if err := ensureOneSourceFresh(bucket, mount); err != nil {
		return nil, err
	}
	release, verified, err = activeSourceWorkdirs.admitIfPinVerified(jobID, mount)
	if err != nil || verified {
		return release, err
	}
	return nil, fmt.Errorf("source mount %s remains unverified after repair", mount.RemoteDir)
}

// holdPublication records an in-flight post-job publication that reads from
// workdir and returns its idempotent release. Destructive replacement of the
// workdir is refused (as busy) while any hold remains.
func (t *activeSourceWorkdirTracker) holdPublication(workdir string) func() {
	if strings.TrimSpace(workdir) == "" {
		return func() {}
	}
	dir := filepath.Clean(workdir)
	t.mu.Lock()
	if t.publishing == nil {
		t.publishing = map[string]int{}
	}
	t.publishing[dir]++
	t.mu.Unlock()
	var once sync.Once
	return func() {
		once.Do(func() {
			t.mu.Lock()
			defer t.mu.Unlock()
			if t.publishing[dir] <= 1 {
				delete(t.publishing, dir)
			} else {
				t.publishing[dir]--
			}
		})
	}
}

// busyErrorLocked reports why workdir's tree cannot be replaced now: an
// admitted job reads it, or a post-job publication still reads it. The
// caller holds t.mu. The error wraps errSourceWorkdirBusy.
func (t *activeSourceWorkdirTracker) busyErrorLocked(workdir string) error {
	if jobID, active := t.runningJobLocked(workdir); active {
		return fmt.Errorf("%w: source dir %s is in use by running job %d", errSourceWorkdirBusy, workdir, jobID)
	}
	if strings.TrimSpace(workdir) != "" && t.publishing[filepath.Clean(workdir)] > 0 {
		return fmt.Errorf("%w: source dir %s has post-job publication in progress", errSourceWorkdirBusy, workdir)
	}
	return nil
}

// busyError is busyErrorLocked for callers that do not hold t.mu. It is an
// early, advisory check; runSourceReplacement re-checks under the gate.
func (t *activeSourceWorkdirTracker) busyError(workdir string) error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.busyErrorLocked(workdir)
}

func (t *activeSourceWorkdirTracker) runningJob(workdir string) (int64, bool) {
	if strings.TrimSpace(workdir) == "" {
		return 0, false
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.runningJobLocked(workdir)
}

// runningJobLocked reports the lowest active job for a cleaned exact workdir.
// The caller must hold t.mu.
func (t *activeSourceWorkdirTracker) runningJobLocked(workdir string) (int64, bool) {
	if strings.TrimSpace(workdir) == "" {
		return 0, false
	}
	jobs := t.users[filepath.Clean(workdir)]
	if len(jobs) == 0 {
		return 0, false
	}
	var id int64
	for jobID := range jobs {
		if id == 0 || jobID < id {
			id = jobID
		}
	}
	return id, true
}

func (r *sourceRegistry) record(remoteDir, r2Key string) {
	r.recordWithBlobs(remoteDir, r2Key, nil)
}

func (r *sourceRegistry) recordWithBlobs(remoteDir, r2Key string, blobs []controlplane.SourceBlob) {
	if remoteDir == "" || r2Key == "" {
		return
	}
	r.mu.Lock()
	r.latest[remoteDir] = registeredSource{
		r2Key: r2Key,
		blobs: append([]controlplane.SourceBlob(nil), blobs...),
	}
	r.mu.Unlock()
}

// forget drops the registered payload for remoteDir (matched after path
// cleaning). Called when the tree itself is removed, so the registry never
// claims a payload for a directory that no longer holds it.
func (r *sourceRegistry) forget(remoteDir string) {
	if strings.TrimSpace(remoteDir) == "" {
		return
	}
	clean := filepath.Clean(remoteDir)
	r.mu.Lock()
	defer r.mu.Unlock()
	for dir := range r.latest {
		if filepath.Clean(dir) == clean {
			delete(r.latest, dir)
		}
	}
}

func (r *sourceRegistry) lookup(remoteDir string) (string, bool) {
	source, ok := r.lookupSource(remoteDir)
	return source.r2Key, ok
}

func (r *sourceRegistry) lookupSource(remoteDir string) (registeredSource, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	source, ok := r.latest[remoteDir]
	source.blobs = append([]controlplane.SourceBlob(nil), source.blobs...)
	return source, ok
}

// sourceCachePath returns the stable on-disk path under sourceCacheDir for
// a given R2 key. Hashing the key avoids slash-in-filename issues.
func sourceCachePath(r2Key string) string {
	h := sha256.Sum256([]byte(r2Key))
	return filepath.Join(sourceCacheDir(), hex.EncodeToString(h[:])+".tar.gz")
}

// hasSourceMarkers reports whether dir looks like a populated project
// working directory. Used by admitIfPinVerified (and the ensureOneSourceFresh
// repair it drives) to decide whether re-extract is needed. It is only ever a
// wipe detector layered on top of the registry's exact payload identity, never
// a substitute for it.
//
// "Populated" means either a recognized project manifest is present, or the
// directory exists and is non-empty. We deliberately accept non-Python
// projects; the bug we are guarding against is a missing/wiped workdir, not
// a misconfigured project.
func hasSourceMarkers(dir string) bool {
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return false
	}
	for _, m := range []string{"pyproject.toml", "package.json", "Cargo.toml", "go.mod", "requirements.txt", "setup.py"} {
		if _, err := os.Stat(filepath.Join(dir, m)); err == nil {
			return true
		}
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	return len(entries) > 0
}

// runSourceReplacement runs a destructive tree replacement under the
// active-workdir gate: it refuses while any job is admitted against dir and
// otherwise keeps the gate held across replace, so no admission can verify a
// mount or record its active-workdir count while the tree is being replaced,
// and an already admitted root is never deleted or re-extracted. Downloads
// and every other network step must finish before calling this; only
// filesystem work runs under the gate.
//
// A post-job publication still reading the tree (holdPublication) also
// refuses replacement: its outputs and artifact manifest live in the tree
// until the chain's custody is durable.
func runSourceReplacement(dir string, replace func() error) error {
	activeSourceWorkdirs.mu.Lock()
	defer activeSourceWorkdirs.mu.Unlock()
	if err := activeSourceWorkdirs.busyErrorLocked(dir); err != nil {
		return err
	}
	return replace()
}

// removeSourceWorkdir deletes a workdir at end of sequence under the same
// gate as replacement, and forgets its registered payload in the same
// critical section. A directory still admitted or still being published is
// left in place (errSourceWorkdirBusy) rather than deleted from under its
// user.
func removeSourceWorkdir(dir string) error {
	return runSourceReplacement(dir, func() error {
		sources.forget(dir)
		return os.RemoveAll(dir)
	})
}

// busyWithinLockedTree reports why the exact-attempt tree rooted at root
// cannot be removed now: a job or setup prewarm is admitted against one of its
// mounts, or a post-job publication (including an unresolved one recovered
// from a durable record) still holds a directory inside it. The caller holds
// t.mu. The error wraps errSourceWorkdirBusy.
func (t *activeSourceWorkdirTracker) busyWithinLockedTree(root string) error {
	within := func(dir string) bool { return dir == root || pathWithin(root, dir) }
	for dir, jobs := range t.users {
		if len(jobs) > 0 && within(dir) {
			if jobID, active := t.runningJobLocked(dir); active {
				return fmt.Errorf("%w: attempt tree %s is in use by job %d (%s)", errSourceWorkdirBusy, root, jobID, dir)
			}
		}
	}
	for dir, holds := range t.publishing {
		if holds > 0 && within(dir) {
			return fmt.Errorf("%w: attempt tree %s has post-job publication in progress (%s)", errSourceWorkdirBusy, root, dir)
		}
	}
	return nil
}

// removeAttemptTree deletes one physical attempt's exact-attempt tree (its
// project and sibling mounts, staged payloads, environment, and outputs)
// under the replacement gate, and forgets every registered payload inside it
// in the same critical section. A tree that any reader still holds is left
// in place (errSourceWorkdirBusy). Other attempts' trees, including another
// attempt of the same logical job, are never touched: the root names exactly
// one (job, run) pair.
func removeAttemptTree(root string) error {
	root = filepath.Clean(root)
	if strings.TrimSpace(root) == "" || !filepath.IsAbs(root) || root == filepath.Dir(root) {
		return fmt.Errorf("refusing to remove attempt tree %q", root)
	}
	activeSourceWorkdirs.mu.Lock()
	defer activeSourceWorkdirs.mu.Unlock()
	if err := activeSourceWorkdirs.busyWithinLockedTree(root); err != nil {
		return err
	}
	sources.forgetWithin(root)
	return os.RemoveAll(root)
}

// forgetWithin drops every registered payload at or beneath root.
func (r *sourceRegistry) forgetWithin(root string) {
	root = filepath.Clean(root)
	r.mu.Lock()
	defer r.mu.Unlock()
	for dir := range r.latest {
		if clean := filepath.Clean(dir); clean == root || pathWithin(root, clean) {
			delete(r.latest, dir)
		}
	}
}

// attemptTreeRoot returns the exact-attempt tree that job's payload names, or
// "" when the job does not run in one. The tree is recognized only by its
// binding to this job's own logical and physical identity
// (cloud.AttemptDirName) and only when the project directory and every source
// mount sit directly inside it, so a removal rooted here can never reach a
// directory another job or attempt owns.
func attemptTreeRoot(job cloud.AgentJob) string {
	if job.ID <= 0 || job.RunID <= 0 {
		return ""
	}
	dir := runnerExpandTilde(strings.TrimSpace(job.Dir))
	if dir == "" || !filepath.IsAbs(dir) {
		return ""
	}
	root := filepath.Dir(filepath.Clean(dir))
	if filepath.Base(root) != cloud.AttemptDirName(job.ID, job.RunID) {
		return ""
	}
	for _, mount := range expandedSourceMountsForJob(job) {
		if filepath.Dir(filepath.Clean(mount.RemoteDir)) != root {
			return ""
		}
	}
	return root
}

func registerSourceMounts(mounts []cloud.SourceMount) {
	for _, mount := range mounts {
		sources.recordWithBlobs(mount.RemoteDir, mount.R2Key, mount.Blobs)
	}
}

func expandedSourceMountsForJob(job cloud.AgentJob) []cloud.SourceMount {
	if len(job.SourceMounts) > 0 {
		mounts := append([]cloud.SourceMount(nil), job.SourceMounts...)
		for i := range mounts {
			mounts[i].RemoteDir = runnerExpandTilde(mounts[i].RemoteDir)
		}
		return mounts
	}
	if job.Dir == "" {
		return nil
	}
	return []cloud.SourceMount{{RemoteDir: runnerExpandTilde(job.Dir)}}
}

func runnerExpandTilde(p string) string {
	if len(p) > 1 && p[0] == '~' {
		home, _ := os.UserHomeDir()
		return home + p[1:]
	}
	return p
}

func ensureOneSourceFresh(bucket string, mount cloud.SourceMount) error {
	jobDir := mount.RemoteDir
	if jobDir == "" {
		return nil
	}
	// Rental admission repair has no caller cancellation scope. Its
	// downloads are bounded by rclone's idle I/O policy (and on rentals by
	// the on-instance staging supervision), not by an added elapsed limit.
	ctx := context.Background()
	source, ok := sources.lookupSource(jobDir)
	if !ok {
		return fmt.Errorf("empty or missing source directory has no registered source payload")
	}
	blobsDiffer := mount.Blobs != nil && !slices.Equal(source.blobs, mount.Blobs)
	if mount.R2Key != "" && (source.r2Key != mount.R2Key || blobsDiffer) {
		return applySourceUpdate(bucket, controlplane.SourceUpdate{
			RemoteDir: jobDir,
			R2Key:     mount.R2Key,
			Blobs:     mount.Blobs,
		})
	}
	if hasSourceMarkers(jobDir) {
		return nil
	}

	release, err := holdSourceCacheShared()
	if err != nil {
		return err
	}
	defer release()
	cachePath := sourceCachePath(source.r2Key)
	if _, err := os.Stat(cachePath); err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("inspect cached source tarball %s: %w", source.r2Key, err)
		}
		slog.Warn("workdir empty; re-downloading source tarball from R2",
			"component", "agent", "workdir", jobDir, "r2_key", source.r2Key)
		if err := downloadSourceToCache(ctx, bucket, source.r2Key, cachePath); err != nil {
			return fmt.Errorf("download source tarball %s: %w", source.r2Key, err)
		}
	} else {
		slog.Warn("workdir empty; re-extracting cached source tarball",
			"component", "agent", "workdir", jobDir, "r2_key", source.r2Key, "cache_path", cachePath)
	}
	if err := ensureSourceBlobsCached(ctx, bucket, source.blobs); err != nil {
		return fmt.Errorf("restore source blobs: %w", err)
	}

	// Restoration deletes and re-extracts the root, so it obeys the same gate
	// as replacement: a job admitted since the freshness check above must
	// never lose its tree, and the destructive section re-checks that the
	// registered payload is still this mount's pin so a replacement that
	// completed while the cache was prepared is never clobbered. If it was
	// superseded, do nothing: the caller re-verifies under the gate and
	// refuses admission if the requested pin is still not installed.
	return runSourceReplacement(jobDir, func() error {
		current, ok := sources.lookupSource(jobDir)
		if !ok || current.r2Key != source.r2Key || !slices.Equal(current.blobs, source.blobs) {
			return nil
		}
		if err := os.RemoveAll(jobDir); err != nil {
			return fmt.Errorf("clean source directory: %w", err)
		}
		if err := os.MkdirAll(jobDir, 0o755); err != nil {
			return fmt.Errorf("create source directory: %w", err)
		}
		if err := extractSourceTarball(ctx, cachePath, jobDir); err != nil {
			return fmt.Errorf("extract source tarball %s: %w", source.r2Key, err)
		}
		if err := materializeSourceBlobs(jobDir, source.blobs); err != nil {
			return fmt.Errorf("materialize restored source blobs: %w", err)
		}
		return nil
	})
}

// fetchSourceTarballToDir downloads the exact recorded v1 or v2 source key
// from R2 (or reuses a cached copy) and extracts it into perJobDir. Used as the
// implementation of runner.Runner.EnsureSourceFromR2: returns a non-nil error
// on any failure so the runner can reject the attempt at preflight instead of
// silently running against the wrong sources.
//
// The per-job dir is created if missing and the cached tarball is shared
// across jobs that need the same R2 key (content-addressed).
//
// ctx is the runner's preparation scope: ending it stops the download or
// extraction promptly, and the error wraps the context's error and cause.
func fetchSourceTarballToDir(ctx context.Context, bucket, r2Key, perJobDir string) error {
	if bucket == "" {
		return fmt.Errorf("no R2 bucket configured")
	}
	if r2Key == "" {
		return fmt.Errorf("empty r2 key")
	}
	if perJobDir == "" {
		return fmt.Errorf("empty per-job dir")
	}
	release, err := holdSourceCacheShared()
	if err != nil {
		return err
	}
	defer release()
	cachePath := sourceCachePath(r2Key)
	if _, err := os.Stat(cachePath); err != nil {
		if err := downloadSourceToCache(ctx, bucket, r2Key, cachePath); err != nil {
			return fmt.Errorf("download tarball: %w", err)
		}
	}
	markSourceCacheUse(cachePath, time.Now())
	if ctx.Err() != nil {
		return fmt.Errorf("stopped before extracting tarball: %w", contextStopError(ctx))
	}
	// Clean any partial leftovers from a prior interrupted extract so the
	// new extract isn't a merge of two trees. Cheap insurance — the per-job
	// dir is single-use.
	if err := os.RemoveAll(perJobDir); err != nil {
		return fmt.Errorf("clean per-job dir: %w", err)
	}
	if err := os.MkdirAll(perJobDir, 0o755); err != nil {
		return fmt.Errorf("mkdir per-job dir: %w", err)
	}
	if err := extractSourceTarball(ctx, cachePath, perJobDir); err != nil {
		return fmt.Errorf("extract tarball: %w", err)
	}
	// Record the mapping so any subsequent ensureSourceFreshMounts recovery (e.g.
	// a kill+resubmit during a grace window) can find the tarball again.
	sources.record(perJobDir, r2Key)
	slog.Info("staged R2-isolated source", "component", "agent", "per_job_dir", perJobDir, "r2_key", r2Key)
	return nil
}

// fetchSourceManifestToDir materializes every root in an immutable source
// closure under one per-job parent. The first root is the project working
// directory; later roots are adjacent siblings, preserving ../path imports.
// Ending ctx stops an in-flight download or digest verification promptly and
// extraction at the next root; the error wraps the context's error and cause.
func fetchSourceManifestToDir(ctx context.Context, bucket string, manifest opsqueue.SourceManifest, perJobRoot string) (string, error) {
	if bucket == "" {
		return "", fmt.Errorf("no R2 bucket configured")
	}
	if perJobRoot == "" {
		return "", fmt.Errorf("empty per-job source root")
	}
	if err := validateQueueSourceManifest(manifest); err != nil {
		return "", err
	}

	release, err := holdSourceCacheShared()
	if err != nil {
		return "", err
	}
	defer release()
	for _, root := range manifest.Roots {
		if err := ensurePinnedSourceTarballCached(ctx, bucket, root); err != nil {
			return "", fmt.Errorf("prepare source root %s: %w", root.MountBasename, err)
		}
		markSourceCacheUse(sourceCachePath(root.R2Key), time.Now())
	}
	var blobs []controlplane.SourceBlob
	for _, root := range manifest.Roots {
		blobs = append(blobs, root.Blobs...)
	}
	if err := ensureSourceBlobsCached(ctx, bucket, blobs); err != nil {
		return "", fmt.Errorf("prepare source blobs: %w", err)
	}
	if ctx.Err() != nil {
		return "", fmt.Errorf("stopped before materializing source roots: %w", contextStopError(ctx))
	}

	if err := os.RemoveAll(perJobRoot); err != nil {
		return "", fmt.Errorf("clean per-job source root: %w", err)
	}
	if err := os.MkdirAll(perJobRoot, 0o755); err != nil {
		return "", fmt.Errorf("create per-job source root: %w", err)
	}
	for _, root := range manifest.Roots {
		// srcsync.ExtractTarball is not interruptible; a stopped caller ends
		// materialization at the next root.
		if ctx.Err() != nil {
			return "", fmt.Errorf("stopped before extracting source root %s: %w", root.MountBasename, contextStopError(ctx))
		}
		rootDir := filepath.Join(perJobRoot, root.MountBasename)
		if err := os.MkdirAll(rootDir, 0o755); err != nil {
			return "", fmt.Errorf("create source root %s: %w", root.MountBasename, err)
		}
		if err := srcsync.ExtractTarball(sourceCachePath(root.R2Key), rootDir); err != nil {
			return "", fmt.Errorf("extract source root %s: %w", root.MountBasename, err)
		}
		if err := materializeSourceBlobs(rootDir, root.Blobs); err != nil {
			return "", fmt.Errorf("materialize source root %s blobs: %w", root.MountBasename, err)
		}
	}

	projectDir := filepath.Join(perJobRoot, manifest.Roots[0].MountBasename)
	slog.Info("staged pinned source manifest", "component", "agent", "per_job_dir", projectDir, "source_manifest_sha256", manifest.SHA256, "roots", len(manifest.Roots))
	return projectDir, nil
}

func validateQueueSourceManifest(manifest opsqueue.SourceManifest) error {
	manifestHash, err := normalizeSHA256(manifest.SHA256)
	if err != nil {
		return fmt.Errorf("source manifest: %w", err)
	}
	if len(manifest.Roots) == 0 {
		return fmt.Errorf("source manifest has no roots")
	}
	identities := make([]dataplane.SourceManifestRoot, 0, len(manifest.Roots))
	basenames := make(map[string]struct{}, len(manifest.Roots))
	for i, root := range manifest.Roots {
		if root.MountBasename == "" || root.MountBasename == "." || root.MountBasename == ".." || strings.ContainsAny(root.MountBasename, "/\\") {
			return fmt.Errorf("source root %d has unsafe mount basename %q", i, root.MountBasename)
		}
		if _, exists := basenames[root.MountBasename]; exists {
			return fmt.Errorf("source root %d duplicates mount basename %q", i, root.MountBasename)
		}
		basenames[root.MountBasename] = struct{}{}
		rootHash, err := normalizeSHA256(root.Hash)
		if err != nil {
			return fmt.Errorf("source root %d: %w", i, err)
		}
		if !safeSlashRelativePath(root.R2Key) {
			return fmt.Errorf("source root %d has unsafe r2_key %q", i, root.R2Key)
		}
		if _, err := validateSourceBlobs(root.Blobs); err != nil {
			return fmt.Errorf("source root %d blobs: %w", i, err)
		}
		identities = append(identities, dataplane.SourceManifestRoot{
			MountBasename: root.MountBasename,
			Hash:          rootHash,
			R2Key:         root.R2Key,
			Blobs:         root.Blobs,
		})
	}
	actual, err := dataplane.SourceManifestSHA256(identities)
	if err != nil {
		return err
	}
	if actual != manifestHash {
		return fmt.Errorf("source manifest SHA-256 %s does not match payload %s", manifestHash, actual)
	}
	return nil
}

func ensurePinnedSourceTarballCached(ctx context.Context, bucket string, root opsqueue.SourceRoot) error {
	cachePath := sourceCachePath(root.R2Key)
	if _, err := os.Stat(cachePath); err != nil {
		if !os.IsNotExist(err) {
			return fmt.Errorf("inspect cache: %w", err)
		}
		if err := downloadSourceToCache(ctx, bucket, root.R2Key, cachePath); err != nil {
			return fmt.Errorf("download tarball: %w", err)
		}
	}
	if err := verifySourceTarballSHA256(ctx, cachePath, root.Hash); err != nil {
		// A stopped caller interrupted verification; the cached copy was not
		// shown to be invalid, so it is neither discarded nor refetched.
		if ctx.Err() != nil {
			return fmt.Errorf("verify cached tarball %s: %w", root.R2Key, err)
		}
		// A partial prior download or local cache corruption is recoverable.
		// Fetch once more from the immutable object before rejecting the job.
		if removeErr := os.Remove(cachePath); removeErr != nil && !os.IsNotExist(removeErr) {
			return fmt.Errorf("discard invalid cached tarball %s: %w", root.R2Key, removeErr)
		}
		if downloadErr := downloadSourceToCache(ctx, bucket, root.R2Key, cachePath); downloadErr != nil {
			return fmt.Errorf("redownload tarball %s after verification failure: %w", root.R2Key, downloadErr)
		}
		if retryErr := verifySourceTarballSHA256(ctx, cachePath, root.Hash); retryErr != nil {
			return fmt.Errorf("verify tarball %s after redownload: %w", root.R2Key, retryErr)
		}
	}
	return nil
}

func verifySourceTarballSHA256(ctx context.Context, filename, expected string) error {
	want, err := normalizeSHA256(expected)
	if err != nil {
		return err
	}
	f, err := os.Open(filename)
	if err != nil {
		return err
	}
	defer f.Close()
	gr, err := gzip.NewReader(contextReader{ctx: ctx, r: f})
	if err != nil {
		return fmt.Errorf("open gzip stream: %w", err)
	}
	h := sha256.New()
	if _, err := io.Copy(h, gr); err != nil {
		_ = gr.Close()
		return fmt.Errorf("hash canonical tar stream: %w", err)
	}
	if err := gr.Close(); err != nil {
		return fmt.Errorf("close gzip stream: %w", err)
	}
	got := hex.EncodeToString(h.Sum(nil))
	if got != want {
		return fmt.Errorf("canonical tar SHA-256 %s, want %s", got, want)
	}
	return nil
}

// sourceTarballExtractTimeout is the idle-machine bound on one local tar
// extraction of a source tarball; it stretches with load. It is a local-disk
// bound, not a transfer limit.
const sourceTarballExtractTimeout = 2 * time.Minute

// extractSourceTarball extracts a cached source tarball into dir with tar,
// under ctx and the local extraction bound. A stopped caller's error wraps
// the context's error and cause.
func extractSourceTarball(ctx context.Context, tarball, dir string) error {
	extractCtx, cancel := context.WithTimeout(ctx, sysload.ScaleBudget(sourceTarballExtractTimeout))
	defer cancel()
	cmd := exec.CommandContext(extractCtx, "tar", "xzf", tarball, "-C", dir)
	cmd.Stderr = os.Stderr
	err := cmd.Run()
	if err != nil && ctx.Err() != nil {
		return fmt.Errorf("%w (tar: %v)", contextStopError(ctx), err)
	}
	return err
}

// downloadSourceToCache fetches the exact source object r2Key into a fresh
// temporary file beside cachePath and publishes it by rename only after
// rclone reports a complete transfer. The download has no elapsed-time
// limit; stalls end under rclone's idle I/O policy and ctx owns
// cancellation (see runRcloneDownload).
func downloadSourceToCache(ctx context.Context, bucket, r2Key, cachePath string) error {
	cacheDir := filepath.Dir(cachePath)
	if err := os.MkdirAll(cacheDir, 0o755); err != nil {
		return fmt.Errorf("mkdir cache: %w", err)
	}
	tempFile, err := os.CreateTemp(cacheDir, ".source-download-*")
	if err != nil {
		return fmt.Errorf("create temporary source download: %w", err)
	}
	tempPath := tempFile.Name()
	if err := tempFile.Close(); err != nil {
		_ = os.Remove(tempPath)
		return fmt.Errorf("close temporary source download: %w", err)
	}
	defer os.Remove(tempPath)

	if err := runRcloneDownload(ctx, "copyto", fmt.Sprintf("r2:%s/%s", bucket, r2Key), tempPath); err != nil {
		return err
	}
	if err := os.Rename(tempPath, cachePath); err != nil {
		return fmt.Errorf("publish source download: %w", err)
	}
	return nil
}
