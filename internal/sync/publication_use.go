package sync

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/workdir"
)

// Publication-use kinds accepted by internal/db.BeginPublicationUse. A capture
// reads live source into an immutable private tree (or a content-addressed
// upload); a read touches live source without producing such a tree (hashing,
// rsync dispatch). These strings are part of the frozen consumer contract.
const (
	PublicationUseKindCapture = "capture"
	PublicationUseKindRead    = "read"
)

// ErrPublicationScopeUnknown marks a source scope that could not be inspected
// into a canonical project identity or a regular relative file. It is a typed
// refusal: callers must fail closed instead of treating the unknown scope as
// empty or as no dependencies.
var ErrPublicationScopeUnknown = errors.New("publication scope could not be inspected")

// PublicationOrigin is one resolved publication-use scope: a canonical
// physical project identity plus the positively known regular relative files
// inside it. Paths == nil means the file scope is unknown or covers the whole
// project — never that there are no dependencies.
//
// Root is the canonical physical absolute original root the scope was
// inspected against: symlink-resolved, existing, and never a display label or
// a copied packet's working directory. Every publication-use request built
// from an origin must carry it (db.PublicationUseRequest.ProjectRoot), so a
// fence, a sealed capture, and a later admission all bind the same physical
// tree instead of two trees that happen to share a basename.
type PublicationOrigin struct {
	Project string
	Root    string
	Paths   []string
}

// canonicalPublicationRoot resolves dir to the canonical physical project
// root: an existing regular directory with every symlink resolved, so no
// alias can smuggle a second identity for the same tree (or a fake identity
// for a different one).
func canonicalPublicationRoot(dir string) (string, error) {
	if strings.TrimSpace(dir) == "" {
		return "", fmt.Errorf("%w: no source directory", ErrPublicationScopeUnknown)
	}
	canonical, err := workdir.CanonicalPath(dir)
	if err != nil {
		return "", fmt.Errorf("%w: resolve %s: %v", ErrPublicationScopeUnknown, dir, err)
	}
	info, err := os.Stat(canonical)
	if err != nil {
		return "", fmt.Errorf("%w: stat %s: %v", ErrPublicationScopeUnknown, canonical, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("%w: %s is not a directory", ErrPublicationScopeUnknown, canonical)
	}
	if err := checkSourceRoot(canonical); err != nil {
		return "", err
	}
	return canonical, nil
}

// PublicationOriginForDir resolves a whole-directory publication origin. The
// project identity is the canonical root's basename; the file scope is
// unknown/all of that project.
func PublicationOriginForDir(dir string) (PublicationOrigin, error) {
	canonical, err := canonicalPublicationRoot(dir)
	if err != nil {
		return PublicationOrigin{}, err
	}
	return PublicationOrigin{Project: filepath.Base(canonical), Root: canonical}, nil
}

// PublicationOriginForProject resolves the publication origin for a project
// root plus positively known file scopes. Every path must be a clean relative
// path that resolves — without symlink or traversal aliases — to a regular
// file inside the canonical project root. A path that fails inspection is a
// typed refusal, never silently widened or dropped.
func PublicationOriginForProject(projectDir string, relPaths []string) (PublicationOrigin, error) {
	canonical, err := canonicalPublicationRoot(projectDir)
	if err != nil {
		return PublicationOrigin{}, err
	}
	origin := PublicationOrigin{Project: filepath.Base(canonical), Root: canonical}
	for _, rel := range relPaths {
		resolved, err := canonicalPublicationFile(canonical, rel)
		if err != nil {
			return PublicationOrigin{}, err
		}
		if !containsString(origin.Paths, resolved) {
			origin.Paths = append(origin.Paths, resolved)
		}
	}
	sort.Strings(origin.Paths)
	return origin, nil
}

// canonicalPublicationFile validates one positively known file scope: a local
// relative path whose symlink-resolved target is a regular file that stays
// inside the canonical project root. Returns the slash-relative path of the
// resolved file so the scope names physical content, not an alias.
func canonicalPublicationFile(canonicalRoot, rel string) (string, error) {
	rel = strings.TrimSpace(rel)
	if rel == "" {
		return "", fmt.Errorf("%w: empty file scope", ErrPublicationScopeUnknown)
	}
	if !filepath.IsLocal(rel) || filepath.ToSlash(rel) != filepath.ToSlash(filepath.Clean(rel)) {
		return "", fmt.Errorf("%w: file scope %q is not a clean relative path", ErrPublicationScopeUnknown, rel)
	}
	target, err := workdir.CanonicalPath(filepath.Join(canonicalRoot, rel))
	if err != nil {
		return "", fmt.Errorf("%w: resolve file scope %q: %v", ErrPublicationScopeUnknown, rel, err)
	}
	if !pathInsideOrSame(canonicalRoot, target) {
		return "", fmt.Errorf("%w: file scope %q resolves to %s outside project %s", ErrPublicationScopeUnknown, rel, target, canonicalRoot)
	}
	info, err := os.Stat(target)
	if err != nil {
		return "", fmt.Errorf("%w: inspect file scope %q: %v", ErrPublicationScopeUnknown, rel, err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("%w: file scope %q is not a regular file", ErrPublicationScopeUnknown, rel)
	}
	inside, err := filepath.Rel(canonicalRoot, target)
	if err != nil {
		return "", fmt.Errorf("%w: relate file scope %q: %v", ErrPublicationScopeUnknown, rel, err)
	}
	return filepath.ToSlash(inside), nil
}

func containsString(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

// publicationOriginsForOverlays resolves the origins read when staging
// declared local: inputs. Overlays confined to the project root are covered by
// the project origin; an overlay whose physical content lives outside the
// project (an out-of-root symlink target) is its own origin: a whole-dir
// scope for a directory overlay, a positively known file scope for a file
// overlay. Inspection failure is a typed refusal, preserving unknown.
func publicationOriginsForOverlays(projectRoot string, overlays []LocalOverlay) ([]PublicationOrigin, error) {
	canonicalRoot, err := canonicalPublicationRoot(projectRoot)
	if err != nil {
		return nil, err
	}
	origins := []PublicationOrigin{{Project: filepath.Base(canonicalRoot), Root: canonicalRoot}}
	for _, overlay := range overlays {
		resolved, err := workdir.CanonicalPath(overlay.Abs)
		if err != nil {
			return nil, fmt.Errorf("%w: resolve declared input %q: %v", ErrPublicationScopeUnknown, overlay.Input, err)
		}
		if pathInsideOrSame(canonicalRoot, resolved) {
			continue
		}
		info, err := os.Stat(resolved)
		if err != nil {
			return nil, fmt.Errorf("%w: inspect declared input %q: %v", ErrPublicationScopeUnknown, overlay.Input, err)
		}
		origin := PublicationOrigin{Project: filepath.Base(resolved), Root: resolved}
		if !info.IsDir() {
			file, err := canonicalPublicationFile(filepath.Dir(resolved), filepath.Base(resolved))
			if err != nil {
				return nil, err
			}
			origin.Root = filepath.Dir(resolved)
			origin.Project = filepath.Base(origin.Root)
			origin.Paths = []string{file}
		}
		origins = append(origins, origin)
	}
	return origins, nil
}

// PublicationOriginForFile resolves a positively known single-file origin:
// the canonical parent directory as the project identity and the file itself
// as the only scope member. Anything unreadable, non-regular, aliased outside
// its directory, or traversing elsewhere is a typed refusal.
func PublicationOriginForFile(path string) (PublicationOrigin, error) {
	canonical, err := canonicalPublicationRoot(filepath.Dir(path))
	if err != nil {
		return PublicationOrigin{}, err
	}
	rel, err := canonicalPublicationFile(canonical, filepath.Base(path))
	if err != nil {
		return PublicationOrigin{}, err
	}
	return PublicationOrigin{Project: filepath.Base(canonical), Root: canonical, Paths: []string{rel}}, nil
}

// publicationOriginForOverlay resolves the read origin of one declared local
// input: a positively known file scope for a file overlay, a directory-wide
// scope for a directory overlay.
func publicationOriginForOverlay(overlay LocalOverlay) (PublicationOrigin, error) {
	if overlay.IsDir {
		return PublicationOriginForDir(overlay.Abs)
	}
	return PublicationOriginForFile(overlay.Abs)
}

// BeginPublicationUses acquires every publication-use hold for the given
// origins and job bindings before the caller may read any source bytes. Each
// (job, origin) pair is one durable lease behind the frozen
// internal/db.BeginPublicationUse contract; JobID 0 (jobIDs nil or containing
// 0) marks new unbound work, which a held matching fence refuses atomically.
// An empty binding list is unbound work, not no work: it is normalized to
// JobID 0 so submission-time captures and reads always register before any
// byte is read, and so the captures they complete can be sealed.
// If any hold fails, the holds already acquired are released so a refused
// batch leaks no active leases, and the refusal is returned typed.
func BeginPublicationUses(ctx context.Context, database *sql.DB, kind string, jobIDs []int64, origins []PublicationOrigin) ([]*db.PublicationUseLease, error) {
	if database == nil {
		return nil, fmt.Errorf("publication use requires a caller-owned database")
	}
	if kind != PublicationUseKindCapture && kind != PublicationUseKindRead {
		return nil, fmt.Errorf("publication use requires kind %q or %q, got %q", PublicationUseKindCapture, PublicationUseKindRead, kind)
	}
	bindings := dedupeJobIDs(jobIDs)
	if len(bindings) == 0 {
		bindings = []int64{0}
	}
	requests := dedupePublicationRequests(kind, bindings, origins)
	leases := make([]*db.PublicationUseLease, 0, len(requests))
	for _, request := range requests {
		lease, err := db.BeginPublicationUse(ctx, database, request)
		if err != nil {
			releaseErr := ClosePublicationUses(leases)
			if releaseErr != nil {
				return nil, fmt.Errorf("publication use %s %s refused: %w (releasing partial holds: %v)", kind, request.Project, err, releaseErr)
			}
			return nil, fmt.Errorf("publication use %s %s refused: %w", kind, request.Project, err)
		}
		leases = append(leases, lease)
	}
	return leases, nil
}

// ClosePublicationUses releases publication-use holds. Errors are preserved
// and joined rather than ignored: a failed release leaves an active lease
// behind, and callers must see that instead of a fake success.
func ClosePublicationUses(leases []*db.PublicationUseLease) error {
	var releaseErrs []error
	for _, lease := range leases {
		if lease == nil {
			continue
		}
		if err := lease.Close(); err != nil {
			releaseErrs = append(releaseErrs, err)
		}
	}
	return errors.Join(releaseErrs...)
}

func dedupeJobIDs(jobIDs []int64) []int64 {
	seen := make(map[int64]struct{}, len(jobIDs))
	bindings := make([]int64, 0, len(jobIDs))
	for _, id := range jobIDs {
		if _, ok := seen[id]; ok {
			continue
		}
		seen[id] = struct{}{}
		bindings = append(bindings, id)
	}
	sort.Slice(bindings, func(i, j int) bool { return bindings[i] < bindings[j] })
	return bindings
}

func dedupePublicationRequests(kind string, jobIDs []int64, origins []PublicationOrigin) []db.PublicationUseRequest {
	seen := make(map[string]struct{})
	requests := make([]db.PublicationUseRequest, 0, len(jobIDs)*len(origins))
	for _, jobID := range jobIDs {
		for _, origin := range origins {
			request := db.PublicationUseRequest{
				Project:     origin.Project,
				ProjectRoot: origin.Root,
				Paths:       append([]string(nil), origin.Paths...),
				Kind:        kind,
				JobID:       jobID,
			}
			if jobID != 0 {
				// The job owns its project identity; a dependency's basename
				// names its physical origin, not a different owning job.
				request.Project = ""
			}
			key := publicationRequestKey(request)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			requests = append(requests, request)
		}
	}
	return requests
}

// publicationRequestKey deduplicates on the canonical physical root, file
// scope, kind, and job binding. Display labels do not identify physical scope;
// bound requests inherit the recorded job identity at admission.
func publicationRequestKey(request db.PublicationUseRequest) string {
	return fmt.Sprintf("%s\x00%v\x00%s\x00%d", request.ProjectRoot, request.Paths, request.Kind, request.JobID)
}

// PublicationUseHolds owns the growing lease set of one original-root use.
// The base hold is registered from metadata-only canonical identity before
// the first original read; every original root that discovery then finds —
// declared siblings, tool.uv.sources path dependencies, out-of-root overlays
// — is adopted with Adopt before any of its contents is read. The complete
// set stays held through the final original read and reader-child join: it is
// sealed together (captures only) and then closed, or released unsealed when
// the use fails, so no original discovery, hash, or archive can escape the
// hold and no refused batch leaks a partial registration.
type PublicationUseHolds struct {
	kind   string
	jobIDs []int64
	leases []*db.PublicationUseLease
	held   []PublicationOrigin
}

// BeginPublicationUseHold acquires the base whole-root hold (read or capture)
// for dir. The scope is inspected from metadata only — a canonical, existing
// directory — so the registration itself never reads original bytes.
func BeginPublicationUseHold(ctx context.Context, database *sql.DB, kind string, jobIDs []int64, dir string) (*PublicationUseHolds, error) {
	origin, err := PublicationOriginForDir(dir)
	if err != nil {
		return nil, err
	}
	leases, err := BeginPublicationUses(ctx, database, kind, jobIDs, []PublicationOrigin{origin})
	if err != nil {
		return nil, err
	}
	return &PublicationUseHolds{kind: kind, jobIDs: jobIDs, leases: leases, held: []PublicationOrigin{origin}}, nil
}

// originCovers reports whether an already-held scope covers another: the same
// canonical root with a whole-root scope (nil paths — unknown scope, never an
// empty one) or the exact same file scope.
func originCovers(held, origin PublicationOrigin) bool {
	if held.Root != origin.Root {
		return false
	}
	if held.Paths == nil {
		return true
	}
	if len(held.Paths) != len(origin.Paths) {
		return false
	}
	for i := range held.Paths {
		if held.Paths[i] != origin.Paths[i] {
			return false
		}
	}
	return true
}

func (h *PublicationUseHolds) covers(origin PublicationOrigin) bool {
	for _, held := range h.held {
		if originCovers(held, origin) {
			return true
		}
	}
	return false
}

// Adopt registers the hold kind for every origin the hold set does not
// already cover. Callers run discovery under the base hold and hand the
// origins they found here before reading any of their contents. Coverage is
// per scope — a whole-root hold subsumes every scope inside its root, while
// file scopes with different paths in one parent stay distinct leases — so
// adoption never widens or drops a discovered scope. A refused adoption
// leaves the holds already acquired live: the caller must Close (or seal)
// them on the failure path so a refused multi-origin batch leaks no partial
// registration.
func (h *PublicationUseHolds) Adopt(ctx context.Context, database *sql.DB, origins []PublicationOrigin) error {
	var additional []PublicationOrigin
	for _, origin := range origins {
		if h.covers(origin) {
			continue
		}
		h.held = append(h.held, origin)
		additional = append(additional, origin)
	}
	if len(additional) == 0 {
		return nil
	}
	leases, err := BeginPublicationUses(ctx, database, h.kind, h.jobIDs, additional)
	if err != nil {
		return err
	}
	h.leases = append(h.leases, leases...)
	return nil
}

// SealCapture positively completes the capture recorded by every held lease
// and returns the durable origin proofs. It must run only after every
// original read and reader child has completed; the holds are released after
// sealing, so a caller that keeps reading original bytes afterwards reads
// beyond its completed capture. A seal or release failure joins both errors:
// the caller must treat the capture as incomplete even when some proofs
// came back.
func (h *PublicationUseHolds) SealCapture(ctx context.Context) ([]db.PublicationCaptureRef, error) {
	refs, sealErr := SealPublicationUses(ctx, h.leases)
	releaseErr := ClosePublicationUses(h.leases)
	if sealErr != nil {
		return refs, fmt.Errorf("seal publication capture: %w", errors.Join(sealErr, releaseErr))
	}
	if releaseErr != nil {
		return refs, fmt.Errorf("release publication use: %w", releaseErr)
	}
	return refs, nil
}

// Close releases every held registration without sealing. Errors are joined
// and reported: a failed release leaves an active lease behind and must be
// visible, never swallowed.
func (h *PublicationUseHolds) Close() error {
	if releaseErr := ClosePublicationUses(h.leases); releaseErr != nil {
		return fmt.Errorf("release publication use: %w", releaseErr)
	}
	return nil
}

// UnderSourceDiscoveryHold runs body while a whole-root read hold owns the
// original root, released when body returns. Root discovery reads original
// bytes — project manifests, PEP 723 script metadata, sibling declarations,
// ignore files — so every discovery entrypoint takes this hold from
// metadata-only canonical identity before the first read. Callers whose
// content reads acquire their own holds afterwards (per-root syncs, capture
// manifest builds) release the discovery hold here first so the holds never
// overlap the same tree.
func UnderSourceDiscoveryHold(ctx context.Context, database *sql.DB, jobIDs []int64, localDir string, body func() error) error {
	holds, err := BeginPublicationUseHold(ctx, database, PublicationUseKindRead, jobIDs, localDir)
	if err != nil {
		return err
	}
	bodyErr := body()
	if releaseErr := holds.Close(); releaseErr != nil {
		return errors.Join(bodyErr, releaseErr)
	}
	return bodyErr
}

// withPublicationUses runs body while every (job, origin) publication-use
// hold is active. The holds are acquired before body runs — no source byte is
// read without ownership — and released afterwards on every path, including
// body errors and cancellation. Release failures are preserved and joined
// with the body result rather than swallowed, so a lease that failed to
// close never masquerades as a clean completion.
func withPublicationUses(ctx context.Context, database *sql.DB, kind string, jobIDs []int64, origins []PublicationOrigin, body func() error) error {
	leases, err := BeginPublicationUses(ctx, database, kind, jobIDs, origins)
	if err != nil {
		return err
	}
	bodyErr := body()
	if releaseErr := ClosePublicationUses(leases); releaseErr != nil {
		return errors.Join(bodyErr, fmt.Errorf("release publication use: %w", releaseErr))
	}
	return bodyErr
}

// SealPublicationUses positively completes the capture reading recorded by
// every lease: each hold's canonical original root and file scope is retained
// in a durable sealed capture record and returned as an opaque origin proof
// for later admission. Sealing is idempotent per lease. It must run only
// after every original read and reader child has completed — the leases stay
// held until ClosePublicationUses explicitly releases them, so a caller that
// seals and then keeps reading original bytes reads beyond its completed
// capture.
func SealPublicationUses(ctx context.Context, leases []*db.PublicationUseLease) ([]db.PublicationCaptureRef, error) {
	var refs []db.PublicationCaptureRef
	var sealErrs []error
	for _, lease := range leases {
		if lease == nil {
			continue
		}
		ref, err := lease.SealCapture(ctx)
		if err != nil {
			sealErrs = append(sealErrs, err)
			continue
		}
		if ref.Token == "" {
			sealErrs = append(sealErrs, fmt.Errorf("sealed capture returned an empty origin proof"))
			continue
		}
		refs = append(refs, ref)
	}
	return refs, errors.Join(sealErrs...)
}

// withPublicationUseCaptures runs body — which must complete every original
// read, including reader children — under active capture holds, then seals
// each hold into a durable capture reference before releasing ownership. The
// returned references are the admission evidence for the captured scope: a
// caller submitting a job from this capture must carry them in
// db.PublicationAdmissionMetadata so the admission binds the same canonical
// origins. A body error closes the holds without sealing: an incomplete
// capture has no positive origin proof, and its withdrawn registration must
// never later admit anything.
func withPublicationUseCaptures(ctx context.Context, database *sql.DB, jobIDs []int64, origins []PublicationOrigin, body func() error) ([]db.PublicationCaptureRef, error) {
	leases, err := BeginPublicationUses(ctx, database, PublicationUseKindCapture, jobIDs, origins)
	if err != nil {
		return nil, err
	}
	bodyErr := body()
	if bodyErr != nil {
		releaseErr := ClosePublicationUses(leases)
		if releaseErr != nil {
			return nil, errors.Join(bodyErr, fmt.Errorf("release publication use: %w", releaseErr))
		}
		return nil, bodyErr
	}
	refs, sealErr := SealPublicationUses(ctx, leases)
	releaseErr := ClosePublicationUses(leases)
	if sealErr != nil {
		return refs, fmt.Errorf("seal publication capture: %w", errors.Join(sealErr, releaseErr))
	}
	if releaseErr != nil {
		return refs, fmt.Errorf("release publication use: %w", releaseErr)
	}
	return refs, nil
}

// publicationAdmissionMetadata declares complete original-origin provenance
// for captured source: every sealed capture reference, including the
// supplemental original-origin external captures for overlays and sibling
// roots. OriginsKnown is a positive provenance declaration carried with the
// captured identity — it is never inferred merely from a working directory,
// and callers without a completed capture pass nil instead of an empty proof.
func publicationAdmissionMetadata(refs []db.PublicationCaptureRef) *db.PublicationAdmissionMetadata {
	if len(refs) == 0 {
		return nil
	}
	return &db.PublicationAdmissionMetadata{OriginsKnown: true, Captures: refs}
}
