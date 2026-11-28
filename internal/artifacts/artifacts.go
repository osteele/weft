package artifacts

import (
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/appdirs"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

// RemoteArtifactsDir is the PRODUCER directory on execution hosts: artifact
// manifests and immutable completion snapshots (RemoteOutputSnapshotPath).
// It is not client cache storage; see ArtifactCacheDir.
const RemoteArtifactsDir = "~/.cache/weft/artifacts"

// AttemptOutputEndSlack is the mtime slack past an attempt's end inside which
// an output file still counts as written by the attempt. Every end-of-attempt
// cutoff — output discovery, artifact sync, and the output snapshot — shares
// this bound (spec: OutputDiscoveryUsesAttemptStartCutoff in
// specs/job-lifecycle.allium).
const AttemptOutputEndSlack = 2 * time.Minute

// RemoteManifestPath returns the remote manifest path for a job.
func RemoteManifestPath(jobID int64) string {
	return fmt.Sprintf("%s/%d.json", RemoteArtifactsDir, jobID)
}

// RemoteOutputSnapshotPath is the home-relative, persistent location used by
// completion for one physical attempt's workdir-relative output. The leading
// tilde is retained for remote-host resolution, never expanded on this machine.
func RemoteOutputSnapshotPath(jobID, physicalAttemptID int64, relativeOutputPath string) string {
	return path.Join(RemoteArtifactsDir, fmt.Sprintf("%d", jobID), fmt.Sprintf("%d", physicalAttemptID), "outputs", relativeOutputPath)
}

// NamedAssetSatisfiedFile returns the satisfied marker file for a named asset
// staged from the asset store.
func NamedAssetSatisfiedFile(logDir string, name string) string {
	encoded := url.PathEscape(name)
	return filepath.Join(logDir, fmt.Sprintf("asset-%s.satisfied", encoded))
}

// LocalArtifactsDir returns the durable data artifact root. It holds named
// stores (payloads/, system/) and the cache lock files; job-output bodies do
// not live here (see ArtifactCacheDir).
func LocalArtifactsDir() (string, error) {
	dataDir, err := appdirs.DataDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dataDir, "artifacts"), nil
}

// clientCacheDirName names the client job-output cache inside appdirs.CacheDir.
// It must differ from the last component of RemoteArtifactsDir: on Linux (and
// any XDG_CACHE_HOME=~/.cache setup) appdirs.CacheDir() is ~/.cache/weft, so
// "artifacts" would be the producer snapshot namespace itself.
const clientCacheDirName = "client-artifacts"

// previousCacheDirName is the OS-cache root used by clients before the client
// namespace was separated from producer storage.
const previousCacheDirName = "artifacts"

// ArtifactCacheDir returns the disposable CLIENT job-output cache root
// (appdirs.CacheDir()/client-artifacts: ~/Library/Caches/weft/client-artifacts
// on macOS, ~/.cache/weft/client-artifacts on Linux). It is physically
// separate from producer completion snapshots (RemoteArtifactsDir). Its bodies
// are an optimization only: the OS may evict them at any time, and clients
// recover the exact recorded attempt from its remote locator on a miss.
func ArtifactCacheDir() (string, error) {
	cacheDir, err := appdirs.CacheDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(cacheDir, clientCacheDirName), nil
}

// PreviousArtifactCacheDir returns the OS-cache root earlier clients used for
// job-output bodies (appdirs.CacheDir()/artifacts). On Linux by default it is
// the same directory as this machine's producer snapshot namespace, so its
// numbered entries cannot be attributed to the client from their names alone.
// Cache maintenance never deletes anything under it; bindings to bodies there
// are cache misses.
func PreviousArtifactCacheDir() (string, error) {
	cacheDir, err := appdirs.CacheDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(cacheDir, previousCacheDirName), nil
}

// LocalProducerArtifactsDir is RemoteArtifactsDir resolved against this
// machine's home directory: where an agent running here as this user writes
// manifests and completion snapshots. Client cache code uses it only to prove
// it stays out of producer storage; it never writes or deletes there.
func LocalProducerArtifactsDir() (string, error) {
	expanded := expandTildeWithEnv(RemoteArtifactsDir, nil)
	if expanded == "" || !filepath.IsAbs(expanded) {
		return "", fmt.Errorf("resolve local producer artifact directory %s: home directory unknown", RemoteArtifactsDir)
	}
	return filepath.Clean(expanded), nil
}

// LocalJobDir returns a job's directory in the client cache (ArtifactCacheDir).
func LocalJobDir(jobID int64) (string, error) {
	root, err := ArtifactCacheDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, fmt.Sprintf("%d", jobID)), nil
}

// JobEnvVars returns environment variables injected into job shells.
// Both WEFT_* and legacy RJ_* prefixes are set for backward compatibility.
//
// WEFT_TARGET_KIND defaults to "host" here; the agent overrides it to
// "rental" by setting it explicitly via the agent's env path before
// MergeEnvVars sees this default (existing keys are preserved). See
// cmd/agent/jobloop.go agentRentalEnv.
func JobEnvVars(jobID int64) []string {
	manifest := RemoteManifestPath(jobID)
	return []string{
		fmt.Sprintf("WEFT_JOB_ID=%d", jobID),
		fmt.Sprintf("WEFT_ARTIFACT_MANIFEST=%s", manifest),
		"WEFT_ARTIFACT_ROOT=.",
		"WEFT_TARGET_KIND=host",
		fmt.Sprintf("RJ_JOB_ID=%d", jobID),
		fmt.Sprintf("RJ_ARTIFACT_MANIFEST=%s", manifest),
		"RJ_ARTIFACT_ROOT=.",
	}
}

// Manifest describes the artifacts produced by a job.
type Manifest struct {
	JobID        int64          `json:"job_id"`
	ArtifactRoot string         `json:"artifact_root,omitempty"`
	Artifacts    []ArtifactSpec `json:"artifacts"`
}

// OptionalMarker is the attribute a manifest line may carry after a tab to
// declare its path optional: "logs/server.log<TAB>optional". A path that is
// optional may be absent when the job ends without making the job's artifacts
// partial; it is never excused when it is a --produces path or when its
// absence is not confirmed.
const OptionalMarker = "optional"

// ArtifactSpec identifies a single artifact path.
type ArtifactSpec struct {
	Name     string `json:"name,omitempty"`
	Path     string `json:"path"`
	Optional bool   `json:"optional,omitempty"`
}

// parseManifestLine parses one plain-text manifest line. ok is false for a
// blank line. A trailing TAB+"optional" marks the path optional; the marker is
// stripped so Path stays the bare path.
func parseManifestLine(line string) (spec ArtifactSpec, ok bool) {
	p := strings.TrimSpace(line)
	if p == "" {
		return ArtifactSpec{}, false
	}
	if i := strings.LastIndexByte(p, '\t'); i >= 0 && strings.TrimSpace(p[i+1:]) == OptionalMarker {
		if bare := strings.TrimSpace(p[:i]); bare != "" {
			return ArtifactSpec{Path: bare, Optional: true}, true
		}
	}
	return ArtifactSpec{Path: p}, true
}

// requiredWins makes a path required everywhere it is declared when any
// declaration of it is required: a --produces contract or an explicit required
// line outranks an optional one.
func requiredWins(specs []ArtifactSpec) {
	required := make(map[string]bool, len(specs))
	for _, s := range specs {
		if !s.Optional {
			required[s.Path] = true
		}
	}
	for i := range specs {
		if specs[i].Optional && required[specs[i].Path] {
			specs[i].Optional = false
		}
	}
}

// ErrManifestMissing is returned when no manifest is found.
var ErrManifestMissing = errors.New("artifact manifest not found")

// ParseManifest accepts JSON, newline-separated paths, or a JSON object followed
// by paths appended on separate lines to $WEFT_ARTIFACT_MANIFEST.
func ParseManifest(content string, fallbackJobID int64) (Manifest, error) {
	trimmed := strings.TrimSpace(content)
	if trimmed == "" {
		return Manifest{}, ErrManifestMissing
	}

	var manifest Manifest
	if trimmed[0] == '{' {
		decoder := json.NewDecoder(strings.NewReader(trimmed))
		if err := decoder.Decode(&manifest); err != nil {
			return Manifest{}, err
		}
		if manifest.JobID == 0 {
			manifest.JobID = fallbackJobID
		}
		trimmed = trimmed[decoder.InputOffset():]
		if trimmed == "" {
			requiredWins(manifest.Artifacts)
			return manifest, nil
		}
		newline := strings.IndexByte(trimmed, '\n')
		if newline < 0 || strings.TrimSpace(trimmed[:newline]) != "" {
			return Manifest{}, fmt.Errorf("appended artifact paths must start on a new line")
		}
		trimmed = trimmed[newline+1:]
	} else {
		manifest.JobID = fallbackJobID
	}

	// Plain-text paths, either the whole manifest or appended after JSON.
	for _, line := range strings.Split(trimmed, "\n") {
		if spec, ok := parseManifestLine(line); ok {
			manifest.Artifacts = append(manifest.Artifacts, spec)
		}
	}
	if len(manifest.Artifacts) == 0 {
		return Manifest{}, ErrManifestMissing
	}
	requiredWins(manifest.Artifacts)
	return manifest, nil
}

// ReadManifestFile reads a manifest from disk, returning an empty manifest if missing.
func ReadManifestFile(path string, jobID int64) (Manifest, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return Manifest{JobID: jobID}, nil
		}
		return Manifest{}, err
	}
	return ParseManifest(string(content), jobID)
}

// WriteManifestFile writes a manifest to disk.
func WriteManifestFile(path string, manifest Manifest) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	data = append(data, '\n')
	return os.WriteFile(path, data, 0o644)
}

// ResolveArtifactRoot resolves a relative manifest root from the job working directory.
func ResolveArtifactRoot(manifest Manifest, workingDir string) string {
	root := manifest.ArtifactRoot
	if strings.HasPrefix(root, "/") || strings.HasPrefix(root, "~") {
		return root
	}
	if workingDir == "" {
		workingDir = "~"
	}
	if root != "" {
		return path.Join(workingDir, root)
	}
	return workingDir
}

// ResolveRemotePath joins root and artifact path when needed.
func ResolveRemotePath(root, artifactPath string) string {
	if artifactPath == "" {
		return ""
	}
	if strings.HasPrefix(artifactPath, "/") || strings.HasPrefix(artifactPath, "~") {
		return artifactPath
	}
	if root == "" {
		return artifactPath
	}
	return path.Join(root, artifactPath)
}

// LocalRelativePath returns a safe relative path for storing an artifact.
func LocalRelativePath(input string) string {
	cleaned := path.Clean(strings.TrimSpace(input))
	if cleaned == "." || cleaned == "" {
		return "artifact"
	}
	cleaned = strings.TrimPrefix(cleaned, "./")
	if strings.HasPrefix(cleaned, "/") || strings.HasPrefix(cleaned, "../") || cleaned == ".." || strings.Contains(cleaned, "../") {
		cleaned = path.Base(cleaned)
	}
	return filepath.FromSlash(cleaned)
}

// DeclaredWorkdirRelPath returns the cleaned slash-separated path of a
// declared artifact that is relative to the job's working directory. It
// decides from the raw declaration, before LocalRelativePath's basename
// collapse: absolute, "~"-prefixed, backslash-containing, and escaping
// ("..") declarations report false. These are the forms
// r2resolve.ConventionOutputRelPath rejects; the uploader can map such a
// declaration only by resolving it against the remote working directory,
// and records the resulting key in its publication report.
func DeclaredWorkdirRelPath(artifactPath string) (string, bool) {
	artifactPath = strings.TrimSpace(artifactPath)
	if artifactPath == "" || strings.Contains(artifactPath, `\`) || strings.HasPrefix(artifactPath, "~") ||
		filepath.IsAbs(artifactPath) || path.IsAbs(artifactPath) {
		return "", false
	}
	rel := path.Clean(artifactPath)
	if rel == "." || rel == ".." || strings.HasPrefix(rel, "../") {
		return "", false
	}
	return rel, true
}

// LocalStoredPath returns the stored path relative to the local artifacts root.
func LocalStoredPath(jobID int64, artifactPath string) string {
	return filepath.Join(fmt.Sprintf("%d", jobID), LocalRelativePath(artifactPath))
}

// expandTildeWithEnv expands a leading ~ in a path using HOME from the env vars
// or os.UserHomeDir(). Returns empty string if expansion fails.
func expandTildeWithEnv(p string, envVars []string) string {
	if !strings.HasPrefix(p, "~/") {
		return p
	}
	for _, ev := range envVars {
		if strings.HasPrefix(ev, "HOME=") {
			return strings.Replace(p, "~", ev[5:], 1)
		}
	}
	if home, err := os.UserHomeDir(); err == nil {
		return strings.Replace(p, "~", home, 1)
	}
	return ""
}

// CacheStoredName validates a job-output cache binding: a clean relative path
// whose first component is a positive job ID, with at least one more component.
// Payload, system, and escaping paths are rejected, so a cache binding can
// never resolve outside the numbered layout of ArtifactCacheDir.
func CacheStoredName(stored string) (string, error) {
	if strings.TrimSpace(stored) == "" {
		return "", fmt.Errorf("stored artifact path is empty")
	}
	if filepath.IsAbs(stored) {
		return "", fmt.Errorf("absolute stored artifact path")
	}
	rel := filepath.Clean(stored)
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("stored artifact path escapes cache")
	}
	first, _, nested := strings.Cut(filepath.ToSlash(rel), "/")
	jobID, err := strconv.ParseInt(first, 10, 64)
	if err != nil || jobID <= 0 || !nested {
		return "", fmt.Errorf("not a numbered job-output path: %q", stored)
	}
	return rel, nil
}

// LocalCachePathFromStored returns the absolute path of a disposable job-output
// body in the central cache. A path that does not exist is a cache miss.
func LocalCachePathFromStored(storedPath string) (string, error) {
	rel, err := CacheStoredName(storedPath)
	if err != nil {
		return "", err
	}
	root, err := ArtifactCacheDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, rel), nil
}

// LocalPathFromStored returns the absolute local path for durable data-root
// content (payloads/ and system/ blobs). Job-output cache bindings use
// LocalCachePathFromStored instead.
func LocalPathFromStored(storedPath string) (string, error) {
	if strings.TrimSpace(storedPath) == "" {
		return "", fmt.Errorf("stored artifact path is empty")
	}
	root, err := LocalArtifactsDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(root, storedPath), nil
}

// MergeEnvVars appends artifact env vars, preserving any user overrides.
func MergeEnvVars(envVars []string, jobID int64) []string {
	existing := map[string]bool{}
	for _, ev := range envVars {
		if key, _, ok := strings.Cut(ev, "="); ok {
			existing[key] = true
		}
	}
	for _, ev := range JobEnvVars(jobID) {
		if key, _, ok := strings.Cut(ev, "="); ok {
			if existing[key] {
				continue
			}
		}
		envVars = append(envVars, ev)
	}

	// Ensure the artifact manifest directory exists so job scripts can write
	// to $WEFT_ARTIFACT_MANIFEST without creating the directory themselves.
	manifestPath := RemoteManifestPath(jobID)
	if expanded := expandTildeWithEnv(manifestPath, envVars); expanded != "" {
		os.MkdirAll(filepath.Dir(expanded), 0o755)
	}

	return envVars
}

// AvailableBytes reports unprivileged available space on the filesystem containing path.
// The function variable is an ownership-boundary seam for deterministic tests.
var availableBytesFunc = func(path string) (int64, error) {
	for {
		if _, err := os.Stat(path); err == nil {
			break
		} else if !errors.Is(err, os.ErrNotExist) {
			return 0, err
		}
		parent := filepath.Dir(path)
		if parent == path {
			return 0, fmt.Errorf("no existing ancestor for cache path")
		}
		path = parent
	}
	var stat syscall.Statfs_t
	if err := syscall.Statfs(path, &stat); err != nil {
		return 0, err
	}
	blocks, blockSize := int64(stat.Bavail), int64(stat.Bsize)
	if blocks < 0 || blockSize <= 0 || blocks > int64(^uint64(0)>>1)/blockSize {
		return 0, fmt.Errorf("filesystem availability is out of range")
	}
	return blocks * blockSize, nil
}

func AvailableBytes(path string) (int64, error) {
	available, err := availableBytesFunc(path)
	if err == nil && available < 0 {
		return 0, errors.New("free-space availability is negative")
	}
	return available, err
}

// CacheAdmissionPolicy is loaded once for an automatic registration operation.
// It accounts for both the per-entry ceiling and remaining positive-budget
// headroom. reserved is conservative across a multi-file operation: later
// entries cannot collectively admit more than the budget allowed at load time.
type CacheAdmissionPolicy struct {
	entryLimit int64
	budget     int64
	resident   int64
	known      bool
	reserved   int64
	minFree    int64
	available  int64
	spaceKnown bool
	reason     string
}

// LoadCacheAdmissionPolicy loads configuration and central residency once.
// Unknown positive-budget accounting fails closed for opportunistic caching,
// while leaving metadata-only remote registration available.
func LoadCacheAdmissionPolicy(database *sql.DB) (*CacheAdmissionPolicy, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}
	return NewCacheAdmissionPolicy(database, cfg)
}

// NewCacheAdmissionPolicy builds admission state from a configuration already
// loaded by the surrounding operation.
func NewCacheAdmissionPolicy(database *sql.DB, cfg *config.Config) (*CacheAdmissionPolicy, error) {
	entryLimit, err := cfg.ArtifactCacheMaxEntryBytes()
	if err != nil {
		return nil, err
	}
	budget, err := cfg.ArtifactCacheMaxBytes()
	if err != nil {
		return nil, err
	}
	minFree, err := cfg.ArtifactCacheMinFreeBytes()
	if err != nil {
		return nil, err
	}
	p := &CacheAdmissionPolicy{entryLimit: entryLimit, budget: budget, minFree: minFree, known: true}
	if budget > 0 {
		if database == nil {
			p.known = false
		} else {
			p.resident, err = db.ArtifactCacheResidentBytes(database)
			if err != nil || p.resident < 0 {
				p.known = false
				p.resident = 0
			}
		}
	}
	if minFree > 0 {
		root, rootErr := ArtifactCacheDir()
		if rootErr == nil {
			p.available, rootErr = AvailableBytes(root)
		}
		if rootErr != nil || p.available < 0 {
			p.reason = "free-space availability unknown"
			if rootErr != nil {
				p.reason += ": " + rootErr.Error()
			}
		} else {
			p.spaceKnown = true
		}
	}
	return p, nil
}

// Reason describes the most recent optional-admission refusal, if any.
func (p *CacheAdmissionPolicy) Reason() string {
	if p == nil {
		return "cache admission policy unavailable"
	}
	return p.reason
}

// Admit reports whether a known-size body may be cached and reserves its
// headroom for the rest of this operation. Unknown sizes are never zero, an
// entry equal to the limit is eligible, zero entry limit disables admission,
// and zero budget disables only budget-based admission/eviction.
func (p *CacheAdmissionPolicy) Admit(size int64) bool {
	if p == nil {
		return false
	}
	p.reason = ""
	if size < 0 {
		p.reason = "size unknown"
		return false
	}
	if p.entryLimit <= 0 {
		p.reason = "optional cache admission disabled"
		return false
	}
	if size > p.entryLimit {
		p.reason = "entry exceeds cache admission limit"
		return false
	}
	if p.minFree > 0 {
		if !p.spaceKnown {
			if p.reason == "" {
				p.reason = "free-space availability unknown"
			}
			return false
		}
		if p.available <= p.minFree || p.reserved >= p.available-p.minFree || size > p.available-p.minFree-p.reserved {
			p.reason = "insufficient free space for configured reserve"
			return false
		}
	}
	if p.budget > 0 {
		if !p.known {
			p.reason = "cache residency unknown"
			return false
		}
		if p.resident > p.budget || p.reserved > p.budget-p.resident || size > p.budget-p.resident-p.reserved {
			p.reason = "cache budget headroom exhausted"
			return false
		}
	}
	p.reserved += size
	return true
}
