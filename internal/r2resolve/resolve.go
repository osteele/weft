// Package r2resolve owns the policy for finding a producer's artifact in R2:
// which prefix to look under (latest run vs. legacy run-zero, artifact-files
// prefix vs. outputs prefix) and in what order.
//
// It lives apart from internal/cloudneeds so callers in internal/ops can use
// it without dragging in cloudneeds → runner → placement → ops, which would
// be an import cycle.
package r2resolve

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io/fs"
	"path"
	"sort"
	"strings"
	"time"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
)

const objectExistsTimeout = 20 * time.Second

// SameReadyPayload reports whether two declarations identify one ready payload.
// Callers match their artifact paths and validate attempt attribution separately.
func SameReadyPayload(a, b *db.AttemptPublicationArtifact) bool {
	if a.State != db.PublicationStateReady || b.State != db.PublicationStateReady {
		return false
	}
	return a.PayloadKey != "" && a.PayloadKey == b.PayloadKey
}

// Lister lists R2 objects under a prefix. *r2.Client satisfies it;
// command-layer fakes can too.
type Lister interface {
	ListObjects(ctx context.Context, prefix string) ([]r2.ObjectInfo, error)
}

// Store adds the existence probe NeedR2Key needs on top of listing.
type Store interface {
	Lister
	ObjectExists(ctx context.Context, key string) (bool, error)
}

// ErrArtifactMissing reports that no R2 key under the producer's prefixes
// matches the requested artifact path. Callers that have producer/spec
// context (e.g. cloudneeds.ResolveSpecs) can use errors.Is to discriminate
// this from transient lookup errors and surface a user-facing message.
var ErrArtifactMissing = errors.New("artifact not found in cloud outputs")

// ObjectExistsFunc is the R2 existence-check used by NeedR2Key. Exported so
// tests can stub the R2 round-trip without a live client.
var ObjectExistsFunc = func(ctx context.Context, client Store, key string) (bool, error) {
	return client.ObjectExists(ctx, key)
}

// ListObjectsFunc is the bounded directory probe used for published needs.
var ListObjectsFunc = func(ctx context.Context, client Lister, prefix string) ([]r2.ObjectInfo, error) {
	return client.ListObjects(ctx, prefix)
}

// ListRunIDsFunc enumerates run IDs that have R2 keys under
// jobs/<jobID>/runs/. Used by the fallback path when latest_run_id and
// run-zero both miss. Exported so tests can stub without a live S3 client.
var ListRunIDsFunc = func(ctx context.Context, client Lister, jobID int64) ([]int64, error) {
	prefix := r2keys.JobRunsPrefix(jobID)
	objects, err := client.ListObjects(ctx, prefix)
	if err != nil {
		return nil, err
	}
	seen := map[int64]struct{}{}
	var runIDs []int64
	for _, obj := range objects {
		rest := strings.TrimPrefix(obj.Key, prefix)
		slash := strings.IndexByte(rest, '/')
		if slash <= 0 {
			continue
		}
		var runID int64
		if _, parseErr := fmt.Sscanf(rest[:slash], "%d", &runID); parseErr != nil || runID <= 0 {
			continue
		}
		if _, ok := seen[runID]; ok {
			continue
		}
		seen[runID] = struct{}{}
		runIDs = append(runIDs, runID)
	}
	sort.Slice(runIDs, func(i, j int) bool { return runIDs[i] > runIDs[j] })
	return runIDs, nil
}

// NeedR2Key probes R2 for a producer's artifact and returns the concrete
// key. It tries the latest-run prefix first (if known), then run-zero, and
// within each run the artifact-files prefix before the outputs prefix. If
// neither candidate exists, it falls back to listing the producer's
// runs/ subdirectories on R2 and probing each — this catches the
// run_id-mismatch case where an attempt was canceled/superseded after
// uploading artifacts (latest_run_id moves on, but the .complete and
// artifact files stay under the run that actually ran).
//
// Returns an error if no candidate exists.
func NeedR2Key(ctx context.Context, client Store, database *sql.DB, jobID int64, latestRunID *int64, relPath string) (string, error) {
	hedged, err := db.IsHedgedJob(database, jobID)
	if err != nil {
		return "", fmt.Errorf("resolve artifact attempt authority: %w", err)
	}
	tried := map[int64]struct{}{}
	runIDs := []int64{0}
	if latestRunID != nil && *latestRunID > 0 {
		runIDs = append([]int64{*latestRunID}, runIDs...)
	}
	if hedged {
		if latestRunID == nil || *latestRunID <= 0 {
			return "", fmt.Errorf("job %d has no selected artifact attempt", jobID)
		}
		runIDs = []int64{*latestRunID}
	}
	artifactRel := artifacts.LocalRelativePath(relPath)
	outputRel := path.Clean(strings.TrimPrefix(relPath, "/"))

	tryRun := func(runID int64) (string, bool, error) {
		if _, seen := tried[runID]; seen {
			return "", false, nil
		}
		tried[runID] = struct{}{}
		keys := []string{
			r2keys.JobAttemptArtifactFilesPrefix(jobID, runID) + artifactRel,
			r2keys.JobAttemptOutputsPrefix(jobID, runID) + outputRel,
		}
		for _, key := range keys {
			checkCtx, cancel := context.WithTimeout(ctx, objectExistsTimeout)
			exists, err := ObjectExistsFunc(checkCtx, client, key)
			cancel()
			if err != nil {
				return "", false, fmt.Errorf("check %s: %w", key, err)
			}
			if exists {
				return key, true, nil
			}
		}
		return "", false, nil
	}

	for _, runID := range runIDs {
		if key, ok, err := tryRun(runID); err != nil {
			return "", err
		} else if ok {
			return key, nil
		}
	}
	if hedged {
		return "", fmt.Errorf("%w: %q", ErrArtifactMissing, relPath)
	}

	// Fallback: scan actual runs/ subdirectories. The producer's
	// supersede/reuse history can leave latest_run_id pointing at an
	// attempt that never uploaded anything; the run that did is still
	// discoverable on R2.
	listCtx, cancel := context.WithTimeout(ctx, objectExistsTimeout)
	defer cancel()
	runIDs, err = ListRunIDsFunc(listCtx, client, jobID)
	if err != nil {
		return "", fmt.Errorf("list runs for job %d: %w", jobID, err)
	}
	for _, runID := range runIDs {
		if key, ok, err := tryRun(runID); err != nil {
			return "", err
		} else if ok {
			return key, nil
		}
	}

	return "", fmt.Errorf("%w: %q", ErrArtifactMissing, relPath)
}

// ResolvePublishedNeed resolves a ready publication within one producer attempt.
// The caller must establish publication readiness before calling: a directory
// listing alone cannot prove that all of its files have finished uploading.
// An explicit payload key fences resolution to that backing; otherwise only
// this attempt's artifact and output prefixes are considered.
func ResolvePublishedNeed(ctx context.Context, client Store, jobID, runID int64, spec, relPath, payloadKey string) ([]dataplane.ArtifactNeed, error) {
	rel := path.Clean(strings.TrimPrefix(relPath, "/"))
	if !safeNeedPath(rel) {
		return nil, fmt.Errorf("unsafe artifact destination %q", relPath)
	}
	artifactPrefix := r2keys.JobAttemptArtifactFilesPrefix(jobID, runID)
	outputPrefix := r2keys.JobAttemptOutputsPrefix(jobID, runID)
	keys := []string{artifactPrefix + artifacts.LocalRelativePath(rel), outputPrefix + rel}
	if payloadKey != "" {
		key := strings.TrimSuffix(payloadKey, "/")
		if !safeNeedPath(key) || (!strings.HasPrefix(key, artifactPrefix) && !strings.HasPrefix(key, outputPrefix)) {
			return nil, fmt.Errorf("artifact payload key %q does not belong to job %d attempt %d", payloadKey, jobID, runID)
		}
		keys = []string{key}
	}
	for _, key := range keys {
		needs, err := resolvePublishedKey(ctx, client, spec, rel, key)
		if err == nil {
			return needs, nil
		}
		if !errors.Is(err, ErrArtifactMissing) {
			return nil, err
		}
	}
	return nil, fmt.Errorf("%w: %q", ErrArtifactMissing, relPath)
}

func resolvePublishedKey(ctx context.Context, client Store, spec, relPath, key string) ([]dataplane.ArtifactNeed, error) {
	checkCtx, cancel := context.WithTimeout(ctx, objectExistsTimeout)
	exists, err := ObjectExistsFunc(checkCtx, client, key)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("check %s: %w", key, err)
	}
	if exists {
		return []dataplane.ArtifactNeed{{Spec: spec, Path: relPath, R2Key: key}}, nil
	}

	// The trailing slash is a boundary, not merely an optimization: a need
	// for output/model must never stage output/model-backup or model.pt.
	prefix := key + "/"
	listCtx, cancel := context.WithTimeout(ctx, objectExistsTimeout)
	objects, err := ListObjectsFunc(listCtx, client, prefix)
	cancel()
	if err != nil {
		return nil, fmt.Errorf("list %s: %w", prefix, err)
	}
	if len(objects) == 0 {
		return nil, fmt.Errorf("%w: %q", ErrArtifactMissing, relPath)
	}
	needs := make([]dataplane.ArtifactNeed, 0, len(objects))
	seen := make(map[string]struct{}, len(objects))
	for _, object := range objects {
		child, ok := strings.CutPrefix(object.Key, prefix)
		if !ok || !safeNeedPath(child) {
			return nil, fmt.Errorf("invalid artifact directory member %q under %q", object.Key, prefix)
		}
		if _, duplicate := seen[child]; duplicate {
			return nil, fmt.Errorf("duplicate artifact directory member %q", object.Key)
		}
		seen[child] = struct{}{}
		needs = append(needs, dataplane.ArtifactNeed{
			Spec: spec, Path: path.Join(relPath, child), R2Key: object.Key,
		})
	}
	for child := range seen {
		for parent := path.Dir(child); parent != "."; parent = path.Dir(parent) {
			if _, conflict := seen[parent]; conflict {
				return nil, fmt.Errorf("artifact directory contains both file %q and child %q", parent, child)
			}
		}
	}
	sort.Slice(needs, func(i, j int) bool { return needs[i].Path < needs[j].Path })
	return needs, nil
}

func safeNeedPath(value string) bool {
	return value != "." && fs.ValidPath(value) && !strings.ContainsAny(value, "\\\x00")
}
