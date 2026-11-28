package sync

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/osteele/weft/internal/ssh"
)

// SourceMarkerFile stores the rolling source snapshot hash in each synced
// working directory on the remote host. Kept for human-debugging and
// backward-compat; agents read the per-job marker file (see
// PerJobSourceMarkerFile) so peer-job syncs cannot invalidate an
// already-queued job's preflight check.
const SourceMarkerFile = ".weft-source.sha256"

// PerJobSourceMarkerFile returns the per-job source marker filename for jobID.
// Each queued job gets its own marker stamped at dispatch time, so concurrent
// jobs sharing a working dir don't race on the rolling marker.
func PerJobSourceMarkerFile(jobID int64) string {
	return fmt.Sprintf(".weft-source.%d.sha256", jobID)
}

// ComputeSourceSHA256 computes a deterministic SHA-256 fingerprint of the
// canonical tar stream for the source snapshot that SyncSources would send
// (same exclude rules). It does not hash the gzip representation.
//
// Hashing reads live source, so it runs under an active read publication-use
// hold bound to jobID (0 for unbound work); a held matching fence refuses the
// hash rather than letting bytes be read unowned.
func ComputeSourceSHA256(ctx context.Context, database *sql.DB, localDir string, jobID int64) (string, error) {
	return ComputeSourceSHA256ForCommands(ctx, database, localDir, nil, jobID)
}

func ComputeSourceSHA256ForCommands(ctx context.Context, database *sql.DB, localDir string, commands []string, jobID int64) (string, error) {
	// Root discovery reads pyproject.toml, PEP 723 script metadata, and the
	// project config, so the base whole-root read hold is acquired from
	// metadata-only canonical identity before the first original read. The
	// hashing below reacquires its own ownership — read for a single root,
	// capture for a multi-root manifest build — so the discovery hold is
	// released once the root set is known instead of overlapping it.
	var roots []SourceRoot
	err := UnderSourceDiscoveryHold(ctx, database, []int64{jobID}, localDir, func() error {
		var resolveErr error
		roots, _, resolveErr = ResolveSourceRootsForCommands(localDir, commands)
		return resolveErr
	})
	if err != nil {
		return "", err
	}
	if len(roots) > 1 {
		// Multi-root hashing captures every root into private trees under
		// capture holds inside the manifest build, then hashes those trees.
		manifest, tmpPaths, err := BuildSourceManifestForInputsAndCommands(ctx, database, localDir, nil, commands)
		if err != nil {
			return "", err
		}
		removeFiles(tmpPaths)
		return manifest.Hash, nil
	}
	origin, err := PublicationOriginForDir(localDir)
	if err != nil {
		return "", err
	}
	var sha256hex string
	err = withPublicationUses(ctx, database, PublicationUseKindRead, []int64{jobID}, []PublicationOrigin{origin}, func() error {
		tarPath, hash, tarErr := CreateSourceTarball(localDir)
		if tarErr != nil {
			return tarErr
		}
		sha256hex = hash
		_ = os.Remove(tarPath)
		return nil
	})
	if err != nil {
		return "", err
	}
	return sha256hex, nil
}

// WriteRemoteSourceMarker writes SourceMarkerFile into the remote working
// directory after a successful source sync.
func WriteRemoteSourceMarker(host, remoteDir, sha256hex string, timeout time.Duration) error {
	if strings.TrimSpace(sha256hex) == "" {
		return nil
	}
	escapedHash := ssh.EscapeForSingleQuotes(sha256hex)
	trimmedDir := strings.TrimRight(remoteDir, "/")
	markerPath := fmt.Sprintf("%s/%s", trimmedDir, SourceMarkerFile)
	cmd := fmt.Sprintf("mkdir -p %s && printf '%%s\\n' '%s' > %s", trimmedDir, escapedHash, markerPath)
	_, stderr, err := ssh.RunWithTimeout(host, cmd, timeout)
	if err != nil {
		return fmt.Errorf("write source marker: %s: %w", strings.TrimSpace(stderr), err)
	}
	return nil
}

// WriteRemoteSourceMarkerForJob writes the per-job source marker into the
// remote working directory. Called once per queued job at dispatch time; the
// agent reads this file (not the rolling marker) so peer-job syncs to the
// same working dir don't invalidate this job's preflight check.
func WriteRemoteSourceMarkerForJob(host, remoteDir string, jobID int64, sha256hex string, timeout time.Duration) error {
	if strings.TrimSpace(sha256hex) == "" {
		return nil
	}
	escapedHash := ssh.EscapeForSingleQuotes(sha256hex)
	trimmedDir := strings.TrimRight(remoteDir, "/")
	markerPath := fmt.Sprintf("%s/%s", trimmedDir, PerJobSourceMarkerFile(jobID))
	cmd := fmt.Sprintf("mkdir -p %s && printf '%%s\\n' '%s' > %s", trimmedDir, escapedHash, markerPath)
	_, stderr, err := ssh.RunWithTimeout(host, cmd, timeout)
	if err != nil {
		return fmt.Errorf("write per-job source marker: %s: %w", strings.TrimSpace(stderr), err)
	}
	return nil
}

// RemovePerJobSourceMarker deletes the per-job source marker file from the
// remote working directory. Called on job final state (completion, failure,
// kill, cancel) to keep the working dir tidy.
func RemovePerJobSourceMarker(host, remoteDir string, jobID int64, timeout time.Duration) error {
	trimmedDir := strings.TrimRight(remoteDir, "/")
	markerPath := fmt.Sprintf("%s/%s", trimmedDir, PerJobSourceMarkerFile(jobID))
	cmd := fmt.Sprintf("rm -f %s", markerPath)
	_, stderr, err := ssh.RunWithTimeout(host, cmd, timeout)
	if err != nil {
		return fmt.Errorf("remove per-job source marker: %s: %w", strings.TrimSpace(stderr), err)
	}
	return nil
}

// ReadSourceMarker reads SourceMarkerFile from a local working directory.
func ReadSourceMarker(localDir string) (string, error) {
	data, err := os.ReadFile(filepath.Join(localDir, SourceMarkerFile))
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(string(data)), nil
}

// ReadSourceMarkerForJob reads the per-job source marker file from localDir,
// falling back to the rolling SourceMarkerFile when the per-job file is
// absent. The fallback keeps already-queued jobs from older runner versions
// working during a rollout.
func ReadSourceMarkerForJob(localDir string, jobID int64) (string, error) {
	data, err := os.ReadFile(filepath.Join(localDir, PerJobSourceMarkerFile(jobID)))
	if err == nil {
		return strings.TrimSpace(string(data)), nil
	}
	if !os.IsNotExist(err) {
		return "", err
	}
	return ReadSourceMarker(localDir)
}
