// Publication scope admission is a pure built-in SQLite boundary, and the
// store's Go-side scope matching shares its exact semantics.
//
// History: an earlier prototype registered the SQL scalar function
// `weft_scope_admission_refused` on the process's SQLite driver and had the
// migration-00104 scope triggers call it. That design was retired. SQLite
// resolves trigger-body functions at statement-preparation time — even for a
// WHEN clause that would be false — so a writer whose binary did not
// register the function failed to PREPARE every jobs INSERT and UPDATE,
// globally breaking ordinary accepted status reconciliation, while the
// intended fail-closed behavior was indistinguishable from a compile error.
//
// The boundary now lives entirely inside the database:
// migration-00104_publication_scope_fence.sql installs pure built-in
// triggers (jobs_publication_scope_admission_insert,
// jobs_publication_scope_admission_update, the admission-ordering recorder
// jobs_publication_admission_record, and the custody-forgetting
// jobs_publication_custody_forget). No function registration is consulted,
// so
//
//   - an old or functionless writer gets exactly the same admission
//     decision — it can never bypass a held fence, can never slip unknown or
//     mixed provenance through an unrelated packet cwd, and can never
//     present an unknown, withdrawn, wrong-authority, or stale-generation
//     capture token past the boundary, and
//   - ordinary accepted status reconciliation is never globally broken by a
//     missing function,
//
// and the frozen weft.fence/v2 / weft.fence-refusal/v2 consumer contract is
// unchanged. The durable admission ordering that defines "accepted
// pre-cutoff" is maintained by jobs_publication_admission_record over the
// publication_admission_sequence counter and the publication_job_admissions
// ledger, both written only by triggers under the single serialized SQLite
// writer; a deleted job row's admission record and origin bindings die with
// it, so a borrowed or recycled pre-cutoff ID is new work. The monotonic
// publication history (publication_scope_history) and the Begin-bound /
// Seal-retained scope generations live in the same migration, so a
// successful target release invalidates exactly the overlapping changed
// canonical root/files and nothing else.

package db

import (
	"encoding/json"
	"strings"
)

// publicationScopeOverlaps reports whether two positively declared file
// scopes overlap. An empty scope is the unknown scope: it covers the whole
// project, never "no files", so it positively overlaps any fence on the same
// canonical root.
func publicationScopeOverlaps(a, b []string) bool {
	if len(a) == 0 || len(b) == 0 {
		return true
	}
	declared := make(map[string]struct{}, len(b))
	for _, p := range b {
		declared[p] = struct{}{}
	}
	for _, p := range a {
		if _, ok := declared[p]; ok {
			return true
		}
	}
	return false
}

// Physical scopes retain their declared roots, but compare the files they
// actually name. A child directory cannot hide a reader from a parent fence.
// Host-qualified foreign roots remain distinct from local filesystem roots.
func publicationPhysicalScopeOverlaps(aRoot string, a []string, bRoot string, b []string) bool {
	if aRoot == "" || bRoot == "" {
		return true
	}
	if aRoot == bRoot {
		return publicationScopeOverlaps(a, b)
	}
	if len(a) == 0 && len(b) == 0 {
		_, aContainsB := publicationRootRelative(aRoot, bRoot)
		_, bContainsA := publicationRootRelative(bRoot, aRoot)
		return aContainsB || bContainsA
	}
	if len(a) == 0 {
		for _, file := range b {
			if publicationFileWithinRoot(bRoot, file, aRoot) {
				return true
			}
		}
		return false
	}
	if len(b) == 0 {
		for _, file := range a {
			if publicationFileWithinRoot(aRoot, file, bRoot) {
				return true
			}
		}
		return false
	}
	for _, aFile := range a {
		for _, bFile := range b {
			if publicationPhysicalFileEqual(aRoot, aFile, bRoot, bFile) {
				return true
			}
		}
	}
	return false
}

// Containment is positive ownership evidence, unlike conservative overlap.
// Unknown roots or a whole-root read cannot fit inside a finite file set.
func publicationPhysicalScopeContains(ownerRoot string, ownerPaths []string, readRoot string, readPaths []string) bool {
	if ownerRoot == "" || readRoot == "" {
		return false
	}
	if len(ownerPaths) == 0 {
		if len(readPaths) == 0 {
			_, contained := publicationRootRelative(ownerRoot, readRoot)
			return contained
		}
		for _, file := range readPaths {
			if !publicationFileWithinRoot(readRoot, file, ownerRoot) {
				return false
			}
		}
		return true
	}
	if len(readPaths) == 0 {
		return false
	}
	for _, file := range readPaths {
		found := false
		for _, owned := range ownerPaths {
			if publicationPhysicalFileEqual(ownerRoot, owned, readRoot, file) {
				found = true
				break
			}
		}
		if !found {
			return false
		}
	}
	return true
}

// Roots and paths have already been canonicalized. Comparing their components
// avoids allocating joined absolute paths or treating a sibling prefix as a
// descendant. Trimming the root slash also handles the filesystem root.
func publicationRootRelative(parent, child string) (string, bool) {
	if parent == "" || child == "" {
		return "", false
	}
	if parent == child {
		return "", true
	}
	prefix := strings.TrimSuffix(parent, "/")
	if len(child) > len(prefix) && strings.HasPrefix(child, prefix) && child[len(prefix)] == '/' {
		return child[len(prefix)+1:], true
	}
	return "", false
}

func publicationFileWithinRoot(fileRoot, file, root string) bool {
	if _, contained := publicationRootRelative(root, fileRoot); contained {
		return true
	}
	prefix, descendant := publicationRootRelative(fileRoot, root)
	return descendant && len(file) > len(prefix) && strings.HasPrefix(file, prefix) && file[len(prefix)] == '/'
}

func publicationPhysicalFileEqual(aRoot, aFile, bRoot, bFile string) bool {
	if aRoot == bRoot {
		return aFile == bFile
	}
	if prefix, nested := publicationRootRelative(aRoot, bRoot); nested {
		return len(aFile) > len(prefix) && strings.HasPrefix(aFile, prefix) &&
			aFile[len(prefix)] == '/' && aFile[len(prefix)+1:] == bFile
	}
	if prefix, nested := publicationRootRelative(bRoot, aRoot); nested {
		return len(bFile) > len(prefix) && strings.HasPrefix(bFile, prefix) &&
			bFile[len(prefix)] == '/' && bFile[len(prefix)+1:] == aFile
	}
	return false
}

// History watermarks name physical files even when a release and a capture
// express the same file relative to different ancestor roots. Prefix matching
// uses substring equality, not LIKE, so literal '%' and '_' stay literal.
const publicationHistoryWithinRootSQL = `
	SELECT COALESCE(MAX(id), 0) FROM publication_scope_history
	WHERE substr(rtrim(project_root, '/') || '/' || path, 1, length(rtrim(?, '/')) + 1)
	      = rtrim(?, '/') || '/'`

const publicationHistoryAtPathSQL = `
	SELECT COALESCE(MAX(id), 0) FROM publication_scope_history
	WHERE rtrim(project_root, '/') || '/' || path = rtrim(?, '/') || '/' || ?`

// publicationDecodeScopePaths decodes a stored paths JSON document. A
// malformed or unparseable document can never prove a narrow scope: it
// decodes as the unknown scope (the whole project), never as empty.
func publicationDecodeScopePaths(raw string) []string {
	var paths []string
	if err := json.Unmarshal([]byte(raw), &paths); err != nil || paths == nil {
		return []string{}
	}
	return paths
}
