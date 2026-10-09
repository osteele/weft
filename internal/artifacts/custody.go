package artifacts

import (
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ssh"
)

// ErrCustodyUnavailable means retained ownership or transfer is unresolved.
// Callers must not replace these bytes with working-directory outputs.
var ErrCustodyUnavailable = errors.New("retained artifact custody unavailable")

// CustodyManifest is the versioned agent response for one attempt's retained
// declarations. Sources maps each logical declaration to its immutable host
// copy; the logical path remains the cache key.
type CustodyManifest struct {
	Version  int               `json:"version"`
	JobID    int64             `json:"job_id"`
	RunID    int64             `json:"run_id"`
	Retained bool              `json:"retained"`
	Manifest Manifest          `json:"manifest"`
	Sources  map[string]string `json:"sources,omitempty"`
}

// Validate binds the response to the requested attempt and rejects incomplete
// source maps rather than letting callers fall back to reusable originals.
func (m CustodyManifest) Validate(jobID, runID int64) error {
	if m.Version != 1 || m.JobID != jobID || m.RunID != runID {
		return fmt.Errorf("invalid custody response version/attempt: %d %d/%d (want version 1, %d/%d)", m.Version, m.JobID, m.RunID, jobID, runID)
	}
	if !m.Retained {
		if len(m.Sources) != 0 || len(m.Manifest.Artifacts) != 0 {
			return fmt.Errorf("custody response contains artifacts without retained ownership")
		}
		return nil
	}
	if m.Manifest.JobID != jobID {
		return fmt.Errorf("custody manifest belongs to job %d, not %d", m.Manifest.JobID, jobID)
	}
	for _, spec := range m.Manifest.Artifacts {
		if strings.TrimSpace(spec.Path) == "" {
			return fmt.Errorf("custody manifest contains an empty artifact path")
		}
		source := m.Sources[spec.Path]
		if !path.IsAbs(source) || path.Clean(source) != source {
			return fmt.Errorf("custody artifact %q has no valid absolute source", spec.Path)
		}
	}
	return nil
}

func fetchJobManifest(job *db.Job, timeout time.Duration) (Manifest, map[string]string, error) {
	if job.LatestRunID != nil && *job.LatestRunID > 0 {
		runID := *job.LatestRunID
		command := fmt.Sprintf("~/.cache/weft/bin/weft-agent artifact-custody %d %d", job.ID, runID)
		stdout, stderr, err := ssh.RunWithTimeout(job.Host, command, timeout)
		if err != nil {
			return Manifest{}, nil, fmt.Errorf("%w: fetch %d/%d from %s (requires an up-to-date weft-agent): %s: %w", ErrCustodyUnavailable, job.ID, runID, job.Host, strings.TrimSpace(stderr), err)
		}
		var retained CustodyManifest
		if err := json.Unmarshal([]byte(stdout), &retained); err != nil {
			return Manifest{}, nil, fmt.Errorf("%w: decode response from %s: %w", ErrCustodyUnavailable, job.Host, err)
		}
		if err := retained.Validate(job.ID, runID); err != nil {
			return Manifest{}, nil, fmt.Errorf("%w: %w", ErrCustodyUnavailable, err)
		}
		if retained.Retained {
			return retained.Manifest, retained.Sources, nil
		}
	}
	manifest, err := FetchManifest(job.Host, job.ID, timeout)
	return manifest, nil, err
}

func artifactSourcePath(root string, spec ArtifactSpec, sources map[string]string) string {
	if sources != nil {
		return sources[spec.Path]
	}
	return ResolveRemotePath(root, spec.Path)
}
