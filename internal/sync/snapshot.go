package sync

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"path/filepath"

	"github.com/osteele/weft/internal/db"
)

// SnapshotResult holds the output of BuildSourceSnapshot.
type SnapshotResult struct {
	Dir      string   // staged snapshot directory
	Cleanup  func()   // must be called to remove the staging directory
	Overlays []string // declared local: inputs that were overlaid (e.g. "local:data/conllu/")
	// Publication is the complete original-origin provenance of this capture:
	// every sealed capture reference covering the project root and any
	// supplemental original-origin external captures. It must travel with the
	// captured closure to admission (db.PublicationAdmissionMetadata); a
	// caller that drops it submits a packet whose origins can no longer be
	// proven against a held fence.
	Publication *db.PublicationAdmissionMetadata
}

// BuildSourceSnapshot materializes a source snapshot for localDir using the
// default source excludes, then overlays declared local: inputs into that
// snapshot. The returned directory must be cleaned up by the caller.
//
// Live source is owned through the publication-use fence for the whole call,
// and ownership precedes every original read: the base whole-root capture
// hold is registered from metadata-only canonical identity BEFORE overlay
// discovery, because resolving declared local: inputs already reads original
// metadata (declared paths and symlink targets). Every external original root
// that discovery then finds is adopted into the hold set before any of its
// content is read. Once the private snapshot tree is complete — after the
// last original read — every hold is sealed into a durable capture reference
// as one complete set, and only then is ownership released, so the returned
// tree stays coupled to its canonical original origins. The returned tree is
// private, so callers may keep reading it after release. A held matching
// fence refuses the capture; failed scope inspection fails closed rather
// than reading unowned bytes.
func BuildSourceSnapshot(ctx context.Context, database *sql.DB, localDir string, inputs []string) (SnapshotResult, error) {
	localDir, err := filepath.Abs(localDir)
	if err != nil {
		return SnapshotResult{}, fmt.Errorf("resolve source directory: %w", err)
	}

	holds, err := BeginPublicationUseHold(ctx, database, PublicationUseKindCapture, nil, localDir)
	if err != nil {
		return SnapshotResult{}, err
	}

	// Overlay discovery reads original metadata under the base hold acquired
	// above; the external roots it finds are adopted before staging reads any
	// of their bytes. A refused adoption releases the holds acquired so far,
	// so a refused batch leaks no partial registration.
	overlays, err := LocalInputOverlays(localDir, inputs, RequireLocalInput)
	if err != nil {
		return SnapshotResult{}, errors.Join(err, holds.Close())
	}
	origins, err := publicationOriginsForOverlays(localDir, overlays)
	if err != nil {
		return SnapshotResult{}, errors.Join(err, holds.Close())
	}
	if err := holds.Adopt(ctx, database, origins); err != nil {
		return SnapshotResult{}, errors.Join(err, holds.Close())
	}

	var overlayNames []string
	for _, o := range overlays {
		overlayNames = append(overlayNames, o.Input)
	}

	dir, cleanup, err := stageSourceSnapshotWithOverlaysLimit(localDir, overlays, MaxSourceTarballBytes)
	if err != nil {
		// A failed capture seals nothing: the incomplete registration is
		// withdrawn without origin proofs and must never later admit
		// anything.
		return SnapshotResult{}, errors.Join(err, holds.Close())
	}
	refs, sealErr := holds.SealCapture(ctx)
	if sealErr != nil {
		cleanup()
		return SnapshotResult{}, sealErr
	}
	return SnapshotResult{Dir: dir, Cleanup: cleanup, Overlays: overlayNames, Publication: publicationAdmissionMetadata(refs)}, nil
}

// BuildForeignSourceSnapshot captures a DB-less edge's physical source trees.
// These are not hub-local reads: no hub lease or opaque capture proof is
// invented. The caller signs the complete origin list with the closure digest;
// the hub authenticates the physical host before registering foreign origins.
func BuildForeignSourceSnapshot(ctx context.Context, localDir string, inputs []string) (SnapshotResult, []PublicationOrigin, error) {
	if err := ctx.Err(); err != nil {
		return SnapshotResult{}, nil, err
	}
	root, err := canonicalPublicationRoot(localDir)
	if err != nil {
		return SnapshotResult{}, nil, err
	}
	overlays, err := LocalInputOverlays(root, inputs, RequireLocalInput)
	if err != nil {
		return SnapshotResult{}, nil, err
	}
	origins, err := publicationOriginsForOverlays(root, overlays)
	if err != nil {
		return SnapshotResult{}, nil, err
	}
	dir, cleanup, err := stageSourceSnapshotWithOverlaysLimit(root, overlays, MaxSourceTarballBytes)
	if err != nil {
		return SnapshotResult{}, nil, err
	}
	if err := ctx.Err(); err != nil {
		cleanup()
		return SnapshotResult{}, nil, err
	}
	return SnapshotResult{Dir: dir, Cleanup: cleanup}, origins, nil
}

// stageSourceSnapshotWithOverlaysLimit reads live source into a private tree.
// Local callers hold capture leases; DB-less edge callers retain explicit
// foreign-origin provenance for authenticated hub admission.
func stageSourceSnapshotWithOverlaysLimit(localDir string, overlays []LocalOverlay, maxBytes int64) (string, func(), error) {
	capture, err := newSourceCapture(localDir)
	if err != nil {
		return "", nil, err
	}
	if err := capture.collect(localDir, true, maxBytes); err != nil {
		capture.cleanup()
		return "", nil, fmt.Errorf("stage source snapshot: %w", err)
	}
	for _, overlay := range overlays {
		if err := capture.overlay(overlay); err != nil {
			capture.cleanup()
			return "", nil, fmt.Errorf("stage declared local input %q: %w", overlay.Input, err)
		}
	}
	return capture.dir, capture.cleanup, nil
}
