package db

// Durable scoped publication fence store (weft.fence/v2).
//
// A publication fence is user-authorized, project/file-scoped execution
// admission control. While a fence row is held or ready, new matching
// admission is refused atomically (the migration-00104 trigger on jobs plus
// the lease registration in BeginPublicationUse), while positively accepted
// pre-cutoff work drains naturally through ordinary status reconciliation.
// Fence records are never expired; nothing here terminalizes a job or
// falsifies readiness. Readiness is only ever derived from observations
// taken inside the same serialized write transaction that registered or
// refreshed the fence row, so a stop can never race an admission into a
// "ready plus a matching admitted consumer" state: SQLite's single writer
// orders the two registrations.
//
// Ownership is crash-safe and cross-process. The fence's lease file lock is
// acquired BEFORE the fence row is registered and the file is retained until
// release; admission leases pair a durable row with a kernel lock acquired
// before the row insert. The durable row — never the lock — is the custody
// observation: only an explicit Close completes a read or a sealed capture,
// and a crash, EOF, or a freed kernel lock is unknown custody that keeps the
// fence held and is never silently removed. Timestamps, pids, lock state,
// and row absence are never treated as proof of absence.
//
// The admission boundary lives entirely inside the database: migration-00104
// installs pure built-in triggers (jobs_publication_scope_admission_insert,
// jobs_publication_scope_admission_update, the admission-ordering recorder
// jobs_publication_admission_record, and jobs_publication_custody_forget).
// No function registration is consulted, so an old or functionless writer
// gets exactly the same decision — it can never bypass a held fence, and
// ordinary accepted status reconciliation is never globally broken. (An
// earlier prototype registered the SQL scalar function
// `weft_scope_admission_refused` on the process's driver and had the
// triggers call it; that design was retired because SQLite resolves
// trigger-body functions at statement-preparation time, so a writer whose
// binary did not register the function failed to prepare every jobs
// statement, making fail-closed indistinguishable from a compile error.)
// Scope matching is by positively overlapping file scopes against the
// canonical original roots; unknown paths mean the whole project, never
// empty; presented capture evidence is validated inside the database itself;
// and a row whose declared origin closure is incomplete is unknown work that
// cannot slip through a held fence via an unrelated packet cwd. Successful
// target releases advance the monotonic publication history
// (publication_scope_history) under the same serialized writer — never
// wall-clock seconds — so a seal bound before a release cannot admit stale
// original bytes afterwards.

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/appdirs"
)

// Wire schema versions. Success receipts carry
// PublicationFenceSchemaVersion; every typed refusal carries
// PublicationFenceRefusalSchemaVersion.
const (
	PublicationFenceSchemaVersion        = "weft.fence/v2"
	PublicationFenceRefusalSchemaVersion = "weft.fence-refusal/v2"
)

// Fence states. held: registered, draining. ready: held and every known and
// unknown observation collection is empty. released: explicitly released;
// sticky, no TTL.
const (
	PublicationFenceStateHeld     = "held"
	PublicationFenceStateReady    = "ready"
	PublicationFenceStateReleased = "released"
)

// Release outcomes. The whole fenced tree was, at release time, wholly at
// its declared base (nothing published) or wholly at its declared target
// (change published). A mixed tree refuses and retains the fence.
const (
	PublicationFenceReleaseOutcomeBase   = "base"
	PublicationFenceReleaseOutcomeTarget = "target"
)

// File observation states.
const (
	PublicationFileStateBase    = "base"
	PublicationFileStateTarget  = "target"
	PublicationFileStateDrift   = "drift"
	PublicationFileStateUnknown = "unknown"
)

// Typed refusal codes (weft.fence-refusal/v2 "code" values).
const (
	PublicationRefusalScopeInvalid       = "scope_invalid"
	PublicationRefusalPayloadConflict    = "payload_conflict"
	PublicationRefusalBaseDrift          = "base_drift"
	PublicationRefusalUnknownObservation = "unknown_observation"
	PublicationRefusalFenceBusy          = "fence_busy"
	PublicationRefusalScopeHeld          = "scope_held"
	PublicationRefusalJobUnknown         = "job_unknown"
	PublicationRefusalScopeConflict      = "scope_conflict"
	PublicationRefusalScopeUnknown       = "scope_unknown"
	PublicationRefusalTokenUnknown       = "token_unknown"
	PublicationRefusalGenerationMismatch = "generation_mismatch"
	PublicationRefusalPartialPublication = "partial_publication"
)

// Reason values reported for legacy_unknown job observations.
const (
	PublicationLegacyReasonUnprovenRoot = "unproven_project_root"
	PublicationLegacyReasonUnknownAge   = "unknown_age"
	// PublicationLegacyReasonUnknownClosure marks an active job whose own
	// persisted publication metadata declares its original-origin closure
	// incomplete (or whose closure is malformed): it may still consume this
	// scope whatever its primary project_root says, so it is never omitted
	// from a fence's observations and never terminalized for readiness.
	PublicationLegacyReasonUnknownClosure = "unknown_origin_closure"
)

// Statuses that count a job as still holding accepted scope: work that is
// executing, about to execute, parked, or whose execution outcome is
// unresolved. Draft rows are local intent, not execution, and terminal
// statuses drain.
var publicationActiveStatusSet = map[string]bool{
	"queued":            true,
	"starting":          true,
	"running":           true,
	"pending_placement": true,
	"paused":            true,
	"unresolved":        true,
}

// Requested statuses that mean the job will not execute further.
var publicationRequestedTerminalStatusSet = map[string]bool{
	"completed": true,
	"failed":    true,
	"dead":      true,
	"killed":    true,
	"canceled":  true,
	"skipped":   true,
	"draft":     true,
}

// PublicationFileVector is one file's declared or observed physical identity:
// lowercase content SHA256 and permission bits as a zero-padded octal mode
// (for example "0644"). A nil vector means the file is absent.
type PublicationFileVector struct {
	SHA256 string `json:"sha256"`
	Mode   string `json:"mode"`
}

// PublicationPathChange is the declared base/target pair for one path.
type PublicationPathChange struct {
	Path   string                 `json:"path"`
	Base   *PublicationFileVector `json:"base"`
	Target *PublicationFileVector `json:"target"`
}

// PublicationFileObservation is the observed state of one fenced path at one
// instant: base (matches the declared base), target (matches the declared
// target), drift (exists but matches neither), or unknown (inspection
// failed, including any symlink component — unknown is preserved, never
// guessed).
type PublicationFileObservation struct {
	Path     string                 `json:"path"`
	State    string                 `json:"state"`
	Observed *PublicationFileVector `json:"observed"`
}

// PublicationActiveJobObservation is one positively identified in-scope job
// that still holds accepted scope.
type PublicationActiveJobObservation struct {
	JobID  int64  `json:"job_id"`
	Status string `json:"status"`
}

// PublicationLeaseObservation is one live admitted use lease.
type PublicationLeaseObservation struct {
	JobID int64 `json:"job_id"`
}

// PublicationLegacyJobObservation is one active job whose scope or age
// cannot be proven. Unknown identity is never counted as empty: these
// observations keep a fence held.
type PublicationLegacyJobObservation struct {
	JobID  int64  `json:"job_id"`
	Reason string `json:"reason"`
}

// PublicationObservationSet is the fence's observation snapshot. Ready
// requires every collection to be empty.
type PublicationObservationSet struct {
	Active        []PublicationActiveJobObservation `json:"active"`
	Capture       []PublicationLeaseObservation     `json:"capture"`
	Read          []PublicationLeaseObservation     `json:"read"`
	LegacyUnknown []PublicationLegacyJobObservation `json:"legacy_unknown"`
}

func emptyPublicationObservationSet() PublicationObservationSet {
	return PublicationObservationSet{
		Active:        []PublicationActiveJobObservation{},
		Capture:       []PublicationLeaseObservation{},
		Read:          []PublicationLeaseObservation{},
		LegacyUnknown: []PublicationLegacyJobObservation{},
	}
}

func (s PublicationObservationSet) empty() bool {
	return len(s.Active) == 0 && len(s.Capture) == 0 && len(s.Read) == 0 && len(s.LegacyUnknown) == 0
}

// PublicationFenceReceipt is the fence's stable, versioned handle and the
// only success envelope of the fence CLI.
type PublicationFenceReceipt struct {
	SchemaVersion    string                       `json:"schema_version"`
	Project          string                       `json:"project"`
	Paths            []string                     `json:"paths"`
	Change           []PublicationPathChange      `json:"change"`
	Token            string                       `json:"token"`
	Generation       int64                        `json:"generation"`
	Cutoff           int64                        `json:"cutoff"`
	AuthorityID      string                       `json:"authority_id"`
	Holder           string                       `json:"holder"`
	Owner            string                       `json:"owner"`
	AuthorizedBy     string                       `json:"authorized_by"`
	ObservedAt       string                       `json:"observed_at"`
	State            string                       `json:"state"`
	Observations     PublicationObservationSet    `json:"observations"`
	FileObservations []PublicationFileObservation `json:"file_observations"`
	ReleaseOutcome   *string                      `json:"release_outcome"`
}

// PublicationFenceRefusalEnvelope is the typed refusal body.
type PublicationFenceRefusalEnvelope struct {
	SchemaVersion    string                       `json:"schema_version"`
	Code             string                       `json:"code"`
	Message          string                       `json:"message"`
	FileObservations []PublicationFileObservation `json:"file_observations"`
	Fence            *PublicationFenceReceipt     `json:"fence,omitempty"`
}

// PublicationFenceRefusalError is a typed fence refusal; Err() consumers can
// errors.As it and render Refusal directly.
type PublicationFenceRefusalError struct {
	Refusal PublicationFenceRefusalEnvelope
}

func (e *PublicationFenceRefusalError) Error() string {
	return fmt.Sprintf("publication fence refusal %s: %s", e.Refusal.Code, e.Refusal.Message)
}

func newPublicationRefusal(code, message string, files []PublicationFileObservation, fence *PublicationFenceReceipt) *PublicationFenceRefusalError {
	return &PublicationFenceRefusalError{Refusal: PublicationFenceRefusalEnvelope{
		SchemaVersion:    PublicationFenceRefusalSchemaVersion,
		Code:             code,
		Message:          message,
		FileObservations: files,
		Fence:            fence,
	}}
}

// IsPublicationFenceRefusal identifies native validation and SQLite admission
// refusals without replacing SQL diagnostics or manufacturing a fence receipt.
func IsPublicationFenceRefusal(err error) bool {
	if err == nil {
		return false
	}
	var refusal *PublicationFenceRefusalError
	if errors.As(err, &refusal) {
		return true
	}
	message := err.Error()
	return strings.Contains(message, "weft: publication fence holds this project scope") ||
		strings.Contains(message, "weft: publication fence cannot admit unknown original scope")
}

// PublicationFenceRequest is one `weft fence stop` request.
type PublicationFenceRequest struct {
	// Key is the caller's idempotency key. Repeating the exact key with the
	// exact payload recovers the original handle; a conflicting payload
	// refuses.
	Key string
	// ProjectRoot is the canonical physical project root directory.
	ProjectRoot string
	// Paths are regular relative file paths under the root. Empty means the
	// whole project (unknown scope), never "no dependencies".
	Paths []string
	// Change declares one base/target vector pair per path. Its path set
	// must equal Paths exactly.
	Change []PublicationPathChange
	// Holder, Owner, AuthorizedBy are opaque labels recorded verbatim.
	Holder       string
	Owner        string
	AuthorizedBy string
}

// publicationFencePayload is the canonical idempotency payload: the exact
// bytes compared across retries of the same key.
type publicationFencePayload struct {
	ProjectRoot  string                  `json:"project_root"`
	Paths        []string                `json:"paths"`
	Change       []PublicationPathChange `json:"change"`
	Holder       string                  `json:"holder"`
	Owner        string                  `json:"owner"`
	AuthorizedBy string                  `json:"authorized_by"`
}

type publicationFenceRow struct {
	ID           int64
	FenceKey     string
	Project      string
	ProjectRoot  string
	PathsJSON    string
	ChangeJSON   string
	Token        string
	Generation   int64
	State        string
	AuthorityID  string
	Holder       string
	Owner        string
	AuthorizedBy string
	LeasePath    string
	Cutoff       int64
	Receipt      string
	ObservedAt   string
	ReleaseOut   sql.NullString
	CreatedAt    int64
	UpdatedAt    int64
}

const publicationFenceColumns = `id, fence_key, project, project_root, paths, change_document, token,
	generation, state, authority_id, holder, owner, authorized_by, lease_path,
	cutoff, receipt, observed_at, release_outcome, created_at, updated_at`

func scanPublicationFenceRow(scanner interface{ Scan(dest ...any) error }) (*publicationFenceRow, error) {
	var row publicationFenceRow
	if err := scanner.Scan(&row.ID, &row.FenceKey, &row.Project, &row.ProjectRoot, &row.PathsJSON,
		&row.ChangeJSON, &row.Token, &row.Generation, &row.State, &row.AuthorityID, &row.Holder,
		&row.Owner, &row.AuthorizedBy, &row.LeasePath, &row.Cutoff, &row.Receipt, &row.ObservedAt,
		&row.ReleaseOut, &row.CreatedAt, &row.UpdatedAt); err != nil {
		return nil, err
	}
	return &row, nil
}

// publicationFencesDir is the directory holding the retained lease lock
// files. Overridable for tests; production state lives under the user's
// state directory, which users do not treat as disposable.
var publicationFencesDir = func() (string, error) {
	dir, err := appdirs.StateDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "publication-fences"), nil
}

// --- input normalization ---------------------------------------------------

func publicationLabelValid(label string) bool {
	label = strings.TrimSpace(label)
	return label != "" && len(label) <= 200 && !strings.ContainsAny(label, "\r\n")
}

// normalizePublicationRelPath rejects absolute paths, traversal, and any
// spelling other than the path's own Clean form, so stored scopes cannot
// carry symlink or traversal aliases. Component symlinks are caught at
// inspection time as unknown observations.
func normalizePublicationRelPath(p string) (string, error) {
	p = strings.TrimSpace(p)
	if p == "" {
		return "", fmt.Errorf("path must not be empty")
	}
	if strings.ContainsRune(p, 0) {
		return "", fmt.Errorf("path %q contains a NUL byte", p)
	}
	if filepath.IsAbs(p) || strings.HasPrefix(p, "/") || strings.HasPrefix(p, `\`) {
		return "", fmt.Errorf("path %q must be relative to the project root", p)
	}
	clean := filepath.Clean(p)
	if clean != p {
		return "", fmt.Errorf("path %q is not in canonical form (use %q)", p, clean)
	}
	if clean == ".." || strings.HasPrefix(clean, "../") || strings.Contains(clean, "/../") {
		return "", fmt.Errorf("path %q escapes the project root", p)
	}
	if clean == "." {
		return "", fmt.Errorf("path must name a file, not the project root")
	}
	return clean, nil
}

// normalizePublicationMode canonicalizes an octal permission-bit string to
// its zero-padded four-digit form.
func normalizePublicationMode(mode string) (string, error) {
	mode = strings.TrimSpace(mode)
	if mode == "" {
		return "", fmt.Errorf("mode must not be empty")
	}
	n, err := strconv.ParseUint(mode, 8, 32)
	if err != nil {
		return "", fmt.Errorf("mode %q is not an octal permission string", mode)
	}
	return fmt.Sprintf("%04o", n), nil
}

func normalizePublicationVector(v *PublicationFileVector, what string) (*PublicationFileVector, error) {
	if v == nil {
		return nil, nil
	}
	sha := strings.ToLower(strings.TrimSpace(v.SHA256))
	if len(sha) != 64 {
		return nil, fmt.Errorf("%s sha256 must be 64 hex characters", what)
	}
	if _, err := hex.DecodeString(sha); err != nil {
		return nil, fmt.Errorf("%s sha256 is not hex: %v", what, err)
	}
	mode, err := normalizePublicationMode(v.Mode)
	if err != nil {
		return nil, fmt.Errorf("%s %v", what, err)
	}
	return &PublicationFileVector{SHA256: sha, Mode: mode}, nil
}

type normalizedPublicationFenceRequest struct {
	request PublicationFenceRequest
	payload publicationFencePayload
}

func normalizePublicationFenceRequest(request PublicationFenceRequest) (*normalizedPublicationFenceRequest, *PublicationFenceRefusalError) {
	key := strings.TrimSpace(request.Key)
	if key == "" || len(key) > 200 || strings.ContainsAny(key, "\r\n") {
		return nil, newPublicationRefusal(PublicationRefusalScopeInvalid,
			"--key must be non-empty, at most 200 characters, and contain no newlines", nil, nil)
	}
	for _, label := range []struct{ name, value string }{
		{"--holder", request.Holder},
		{"--owner", request.Owner},
		{"--authorized-by", request.AuthorizedBy},
	} {
		if !publicationLabelValid(label.value) {
			return nil, newPublicationRefusal(PublicationRefusalScopeInvalid,
				fmt.Sprintf("%s must be a non-empty label of at most 200 characters with no newlines", label.name), nil, nil)
		}
	}
	root := strings.TrimSpace(request.ProjectRoot)
	if root == "" {
		return nil, newPublicationRefusal(PublicationRefusalScopeInvalid, "--project must be a project root directory", nil, nil)
	}
	canonical, err := workdirCanonicalExistingDir(root)
	if err != nil {
		return nil, newPublicationRefusal(PublicationRefusalScopeInvalid, err.Error(), nil, nil)
	}

	pathSet := make(map[string]struct{}, len(request.Paths))
	paths := make([]string, 0, len(request.Paths))
	for _, raw := range request.Paths {
		rel, err := normalizePublicationRelPath(raw)
		if err != nil {
			return nil, newPublicationRefusal(PublicationRefusalScopeInvalid, err.Error(), nil, nil)
		}
		if _, dup := pathSet[rel]; dup {
			return nil, newPublicationRefusal(PublicationRefusalScopeInvalid, fmt.Sprintf("duplicate path %q", rel), nil, nil)
		}
		pathSet[rel] = struct{}{}
		paths = append(paths, rel)
	}
	sort.Strings(paths)

	change := make([]PublicationPathChange, 0, len(request.Change))
	changeSeen := make(map[string]struct{}, len(request.Change))
	for _, entry := range request.Change {
		rel, err := normalizePublicationRelPath(entry.Path)
		if err != nil {
			return nil, newPublicationRefusal(PublicationRefusalScopeInvalid, err.Error(), nil, nil)
		}
		if _, dup := changeSeen[rel]; dup {
			return nil, newPublicationRefusal(PublicationRefusalScopeInvalid, fmt.Sprintf("duplicate change entry for path %q", rel), nil, nil)
		}
		changeSeen[rel] = struct{}{}
		if _, declared := pathSet[rel]; !declared {
			return nil, newPublicationRefusal(PublicationRefusalScopeInvalid,
				fmt.Sprintf("change entry %q is not among the declared paths", rel), nil, nil)
		}
		base, err := normalizePublicationVector(entry.Base, fmt.Sprintf("base vector for %q:", rel))
		if err != nil {
			return nil, newPublicationRefusal(PublicationRefusalScopeInvalid, err.Error(), nil, nil)
		}
		target, err := normalizePublicationVector(entry.Target, fmt.Sprintf("target vector for %q:", rel))
		if err != nil {
			return nil, newPublicationRefusal(PublicationRefusalScopeInvalid, err.Error(), nil, nil)
		}
		change = append(change, PublicationPathChange{Path: rel, Base: base, Target: target})
	}
	sort.Slice(change, func(i, j int) bool { return change[i].Path < change[j].Path })
	if len(changeSeen) != len(pathSet) {
		return nil, newPublicationRefusal(PublicationRefusalScopeInvalid,
			"the change file must declare exactly one base/target entry per --path", nil, nil)
	}

	normalized := &normalizedPublicationFenceRequest{
		request: PublicationFenceRequest{
			Key:          key,
			ProjectRoot:  canonical,
			Paths:        paths,
			Change:       change,
			Holder:       strings.TrimSpace(request.Holder),
			Owner:        strings.TrimSpace(request.Owner),
			AuthorizedBy: strings.TrimSpace(request.AuthorizedBy),
		},
		payload: publicationFencePayload{
			ProjectRoot:  canonical,
			Paths:        paths,
			Change:       change,
			Holder:       strings.TrimSpace(request.Holder),
			Owner:        strings.TrimSpace(request.Owner),
			AuthorizedBy: strings.TrimSpace(request.AuthorizedBy),
		},
	}
	return normalized, nil
}

func (n *normalizedPublicationFenceRequest) canonicalPayloadJSON() (string, error) {
	data, err := json.Marshal(n.payload)
	if err != nil {
		return "", fmt.Errorf("encode fence payload: %w", err)
	}
	return string(data), nil
}

func workdirCanonicalExistingDir(root string) (string, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("resolve project root %q: %v", root, err)
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err != nil {
		return "", fmt.Errorf("canonicalize project root %q: %v", root, err)
	}
	resolved = filepath.Clean(resolved)
	info, err := os.Stat(resolved)
	if err != nil {
		return "", fmt.Errorf("project root %q: %v", root, err)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("project root %q is not a directory", root)
	}
	return resolved, nil
}

// --- receipts ---------------------------------------------------------------

func (r *publicationFenceRow) decodePaths() []string {
	var paths []string
	_ = json.Unmarshal([]byte(r.PathsJSON), &paths)
	if paths == nil {
		paths = []string{}
	}
	return paths
}

func (r *publicationFenceRow) decodeChange() []PublicationPathChange {
	var change []PublicationPathChange
	_ = json.Unmarshal([]byte(r.ChangeJSON), &change)
	if change == nil {
		change = []PublicationPathChange{}
	}
	return change
}

func (r *publicationFenceRow) storedReceipt() (*PublicationFenceReceipt, error) {
	var receipt PublicationFenceReceipt
	if err := json.Unmarshal([]byte(r.Receipt), &receipt); err != nil {
		return nil, fmt.Errorf("decode stored fence receipt: %w", err)
	}
	return &receipt, nil
}

// liveReceipt rebuilds the receipt for a held or ready fence from the row and
// a fresh observation set.
func (r *publicationFenceRow) liveReceipt(observations PublicationObservationSet, observedAt string) *PublicationFenceReceipt {
	outcome := &r.ReleaseOut.String
	if !r.ReleaseOut.Valid {
		outcome = nil
	}
	return &PublicationFenceReceipt{
		SchemaVersion:    PublicationFenceSchemaVersion,
		Project:          r.ProjectRoot,
		Paths:            r.decodePaths(),
		Change:           r.decodeChange(),
		Token:            r.Token,
		Generation:       r.Generation,
		Cutoff:           r.Cutoff,
		AuthorityID:      r.AuthorityID,
		Holder:           r.Holder,
		Owner:            r.Owner,
		AuthorizedBy:     r.AuthorizedBy,
		ObservedAt:       observedAt,
		State:            r.State,
		Observations:     observations,
		FileObservations: nil,
		ReleaseOutcome:   outcome,
	}
}

// --- fence lease lock files --------------------------------------------------

func publicationFenceLeasePath(key string) (string, error) {
	dir, err := publicationFencesDir()
	if err != nil {
		return "", fmt.Errorf("resolve publication fence directory: %w", err)
	}
	sum := sha256.Sum256([]byte(key))
	return filepath.Join(dir, fmt.Sprintf("fence-%s.lease", hex.EncodeToString(sum[:16]))), nil
}

func publicationUseLeasePath() (string, error) {
	dir, err := publicationFencesDir()
	if err != nil {
		return "", fmt.Errorf("resolve publication fence directory: %w", err)
	}
	random, err := publicationRandomHex(12)
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "use", fmt.Sprintf("lease-%s.lease", random)), nil
}

// acquirePublicationLeaseLock opens (creating) the retained lease file and
// takes its exclusive kernel lock. EWOULDBLOCK means a live holder exists.
// Like the migration lock, the file is opened with O_NOFOLLOW and must be a
// regular file: a symlinked lease path is refused, never resolved.
func acquirePublicationLeaseLock(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create lease directory: %w", err)
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|syscall.O_NOFOLLOW, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open lease file %s: %w", path, err)
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("inspect lease file %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, fmt.Errorf("lease file %s is not a regular file", path)
	}
	if err := lockPublicationLeaseFile(f.Fd()); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("lease %s is held by another live process: %w", path, err)
	}
	return f, nil
}

// publicationRandomRead is the secure randomness seam. Random handles,
// tokens, and authority identities are never degraded to a placeholder: if
// generation fails, the caller surfaces the error honestly instead of
// minting a collision-prone value that would look real.
var publicationRandomRead = rand.Read

func publicationRandomHex(n int) (string, error) {
	b := make([]byte, n)
	if _, err := publicationRandomRead(b); err != nil {
		return "", fmt.Errorf("generate secure random value: %w", err)
	}
	return hex.EncodeToString(b), nil
}

// --- authority identity -------------------------------------------------------

const publicationAuthoritySettingKey = "authority_id"

func ensurePublicationAuthorityTx(tx *sql.Tx) (string, error) {
	var value string
	err := tx.QueryRow(`SELECT value FROM publication_fence_settings WHERE key = ?`,
		publicationAuthoritySettingKey).Scan(&value)
	if err == nil && strings.TrimSpace(value) != "" {
		return value, nil
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return "", fmt.Errorf("read publication authority identity: %w", err)
	}
	generated, err := publicationRandomHex(12)
	if err != nil {
		return "", err
	}
	if _, err := tx.Exec(`INSERT INTO publication_fence_settings(key, value) VALUES (?, ?)
		ON CONFLICT(key) DO NOTHING`, publicationAuthoritySettingKey, generated); err != nil {
		return "", fmt.Errorf("persist publication authority identity: %w", err)
	}
	if err := tx.QueryRow(`SELECT value FROM publication_fence_settings WHERE key = ?`,
		publicationAuthoritySettingKey).Scan(&value); err != nil {
		return "", fmt.Errorf("read publication authority identity: %w", err)
	}
	return value, nil
}

// --- row access ----------------------------------------------------------------

func publicationFenceByKey(q interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}, key string) (*publicationFenceRow, error) {
	ctx := context.Background()
	row, err := scanPublicationFenceRow(q.QueryRowContext(ctx,
		`SELECT `+publicationFenceColumns+` FROM publication_fences WHERE fence_key = ?`, key))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read publication fence by key: %w", err)
	}
	return row, nil
}

func publicationFenceByToken(q interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}, token string) (*publicationFenceRow, error) {
	ctx := context.Background()
	row, err := scanPublicationFenceRow(q.QueryRowContext(ctx,
		`SELECT `+publicationFenceColumns+` FROM publication_fences WHERE token = ?`, token))
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read publication fence by token: %w", err)
	}
	return row, nil
}

// --- observations ----------------------------------------------------------------

func publicationJobActive(status, requested string) bool {
	if requested != "" {
		if publicationRequestedTerminalStatusSet[requested] {
			return false
		}
		return publicationActiveStatusSet[requested]
	}
	return publicationActiveStatusSet[status]
}

func publicationWorkingDirUnder(root, workingDir string) bool {
	if workingDir == "" || !filepath.IsAbs(workingDir) {
		return false
	}
	clean := filepath.Clean(workingDir)
	return clean == root || strings.HasPrefix(clean, root+string(filepath.Separator))
}

// observePublicationScopeTx takes the fence's observation snapshot inside the
// caller's serialized write transaction: live admitted leases, positively
// identified active in-scope jobs, jobs durably bound to sealed canonical
// origins that positively overlap this fence's scope (an admitted
// external-origin packet must never disappear from the fence it consumes),
// and active jobs whose persisted origin closure is declared incomplete or
// malformed. A publication use lease's durable row IS the custody
// observation — only an explicit Close removes it, so a crash, EOF, or a
// freed kernel lock is unknown custody that stays in the observation set and
// is never silently deleted here. Anything that cannot be proven absent is
// present.
func observePublicationScopeTx(tx *sql.Tx, project, projectRoot string, fencePaths []string) (PublicationObservationSet, error) {
	set := emptyPublicationObservationSet()
	observed := map[int64]bool{}

	leaseRows, err := tx.QueryContext(context.Background(), `
		SELECT id, project, COALESCE(project_root, ''), kind, job_id, COALESCE(paths, '[]')
		FROM publication_use_leases ORDER BY id`)
	if err != nil {
		return set, fmt.Errorf("list publication use leases: %w", err)
	}
	for leaseRows.Next() {
		var id, jobID int64
		var leaseProj, leaseRoot, kind, leasePathsRaw string
		if err := leaseRows.Scan(&id, &leaseProj, &leaseRoot, &kind, &jobID, &leasePathsRaw); err != nil {
			leaseRows.Close()
			return set, fmt.Errorf("scan publication use lease: %w", err)
		}
		matches := publicationPhysicalScopeOverlaps(leaseRoot, publicationDecodeScopePaths(leasePathsRaw), projectRoot, fencePaths)
		if !matches {
			continue
		}
		entry := PublicationLeaseObservation{JobID: jobID}
		switch kind {
		case PublicationUseKindCapture:
			set.Capture = append(set.Capture, entry)
		case PublicationUseKindRead:
			set.Read = append(set.Read, entry)
		default:
			// An unknown kind cannot be proven absent either.
			set.Capture = append(set.Capture, entry)
		}
	}
	if err := leaseRows.Err(); err != nil {
		leaseRows.Close()
		return set, fmt.Errorf("iterate publication use leases: %w", err)
	}
	leaseRows.Close()

	jobRows, err := tx.QueryContext(context.Background(), `
		SELECT j.id, COALESCE(j.requested_status, ''), COALESCE(js.status, ''),
		       COALESCE(j.created_at, 0), j.project_root
		FROM jobs j LEFT JOIN job_status js ON js.id = j.id
		WHERE j.tombstoned = 0 AND COALESCE(j.project_root, '') != ''
		ORDER BY j.id`)
	if err != nil {
		return set, fmt.Errorf("list in-scope jobs: %w", err)
	}
	for jobRows.Next() {
		var id int64
		var requested, status, jobRoot string
		var createdAt int64
		if err := jobRows.Scan(&id, &requested, &status, &createdAt, &jobRoot); err != nil {
			jobRows.Close()
			return set, fmt.Errorf("scan in-scope job: %w", err)
		}
		if !publicationJobActive(status, requested) || !publicationPhysicalScopeOverlaps(jobRoot, nil, projectRoot, fencePaths) {
			continue
		}
		effective := requested
		if effective == "" {
			effective = status
		}
		if createdAt > 0 {
			set.Active = append(set.Active, PublicationActiveJobObservation{JobID: id, Status: effective})
			observed[id] = true
			continue
		}
		// Positively in scope but of unknown age: uncertain, never omitted.
		set.LegacyUnknown = append(set.LegacyUnknown, PublicationLegacyJobObservation{
			JobID: id, Reason: PublicationLegacyReasonUnknownAge,
		})
		observed[id] = true
	}
	if err := jobRows.Err(); err != nil {
		jobRows.Close()
		return set, fmt.Errorf("iterate in-scope jobs: %w", err)
	}
	jobRows.Close()

	// Old jobs without a proven root: uncertain scope when the only signals
	// (claimed project name, raw working_dir spelling) still point at this
	// project. They cannot positively match, and they cannot be omitted.
	rootlessRows, err := tx.QueryContext(context.Background(), `
		SELECT j.id, COALESCE(j.requested_status, ''), COALESCE(js.status, ''),
		       COALESCE(j.project, ''), COALESCE(j.working_dir, '')
		FROM jobs j LEFT JOIN job_status js ON js.id = j.id
		WHERE j.tombstoned = 0 AND (j.project_root IS NULL OR j.project_root = '')
		ORDER BY j.id`)
	if err != nil {
		return set, fmt.Errorf("list rootless jobs: %w", err)
	}
	for rootlessRows.Next() {
		var id int64
		var requested, status, jobProject, workingDir string
		if err := rootlessRows.Scan(&id, &requested, &status, &jobProject, &workingDir); err != nil {
			rootlessRows.Close()
			return set, fmt.Errorf("scan rootless job: %w", err)
		}
		if !publicationJobActive(status, requested) || observed[id] {
			continue
		}
		if jobProject != project && !publicationWorkingDirUnder(projectRoot, workingDir) {
			continue
		}
		set.LegacyUnknown = append(set.LegacyUnknown, PublicationLegacyJobObservation{
			JobID: id, Reason: PublicationLegacyReasonUnprovenRoot,
		})
		observed[id] = true
	}
	if err := rootlessRows.Err(); err != nil {
		rootlessRows.Close()
		return set, fmt.Errorf("iterate rootless jobs: %w", err)
	}
	rootlessRows.Close()

	// Persisted canonical origin bindings: jobs durably bound — in the same
	// transaction that admitted them — to sealed captures whose canonical
	// original root and file scope positively overlap this fence. Their
	// primary project_root may be a private packet directory, but the
	// binding proves they consume this origin, so they are observed here and
	// never disappear from the fence they depend on.
	bindingRows, err := tx.QueryContext(context.Background(), `
		SELECT j.id, COALESCE(j.requested_status, ''), COALESCE(js.status, ''),
		       CASE WHEN j.created_at IS NULL THEN 0 ELSE j.created_at END,
		       COALESCE(s.paths, '[]'), COALESCE(s.project_root, '')
		FROM publication_capture_admissions ca
		JOIN publication_capture_seals s ON s.token = ca.capture_token AND s.state = ?
		JOIN jobs j ON j.id = ca.job_id
		LEFT JOIN job_status js ON js.id = j.id
		WHERE j.tombstoned = 0
		ORDER BY j.id`, PublicationCaptureStateSealed)
	if err != nil {
		return set, fmt.Errorf("list origin-bound jobs: %w", err)
	}
	for bindingRows.Next() {
		var id int64
		var requested, status, sealPathsRaw, sealRoot string
		var createdAt int64
		if err := bindingRows.Scan(&id, &requested, &status, &createdAt, &sealPathsRaw, &sealRoot); err != nil {
			bindingRows.Close()
			return set, fmt.Errorf("scan origin-bound job: %w", err)
		}
		if !publicationJobActive(status, requested) || observed[id] {
			continue
		}
		if !publicationPhysicalScopeOverlaps(sealRoot, publicationDecodeScopePaths(sealPathsRaw), projectRoot, fencePaths) {
			continue
		}
		effective := requested
		if effective == "" {
			effective = status
		}
		if createdAt > 0 {
			set.Active = append(set.Active, PublicationActiveJobObservation{JobID: id, Status: effective})
		} else {
			set.LegacyUnknown = append(set.LegacyUnknown, PublicationLegacyJobObservation{
				JobID: id, Reason: PublicationLegacyReasonUnknownAge,
			})
		}
		observed[id] = true
	}
	if err := bindingRows.Err(); err != nil {
		bindingRows.Close()
		return set, fmt.Errorf("iterate origin-bound jobs: %w", err)
	}
	bindingRows.Close()

	// Declared unknown or malformed origin closures remain explicit
	// observations: a job whose own metadata says its origin closure is
	// incomplete — or whose closure cannot be parsed — may still consume this
	// scope whatever its primary project_root or packet cwd says. It is never
	// omitted, never counted as empty, and never terminalized for readiness.
	// A valid source pin or any other provenance signal alone is not origin
	// custody and never substitutes for this observation.
	closureRows, err := tx.QueryContext(context.Background(), `
		SELECT j.id, COALESCE(j.requested_status, ''), COALESCE(js.status, ''),
		       COALESCE(j.created_at, 0)
		FROM jobs j LEFT JOIN job_status js ON js.id = j.id
		WHERE j.tombstoned = 0 AND (
		    COALESCE(json_extract(CASE WHEN json_valid(COALESCE(j.job_metadata, '')) THEN j.job_metadata ELSE '{}' END, '$.publication.origins_known'), 0) != 1
		    OR COALESCE(json_type(CASE WHEN json_valid(COALESCE(j.job_metadata, '')) THEN j.job_metadata ELSE '{}' END, '$.publication.captures'), '') != 'array'
		    OR COALESCE(json_array_length(CASE WHEN json_valid(COALESCE(j.job_metadata, '')) THEN j.job_metadata ELSE '{}' END, '$.publication.captures'), 0) = 0
		)
		ORDER BY j.id`)
	if err != nil {
		return set, fmt.Errorf("list unknown-closure jobs: %w", err)
	}
	for closureRows.Next() {
		var id int64
		var requested, status string
		var createdAt int64
		if err := closureRows.Scan(&id, &requested, &status, &createdAt); err != nil {
			closureRows.Close()
			return set, fmt.Errorf("scan unknown-closure job: %w", err)
		}
		if !publicationJobActive(status, requested) || observed[id] {
			continue
		}
		set.LegacyUnknown = append(set.LegacyUnknown, PublicationLegacyJobObservation{
			JobID: id, Reason: PublicationLegacyReasonUnknownClosure,
		})
		observed[id] = true
	}
	if err := closureRows.Err(); err != nil {
		closureRows.Close()
		return set, fmt.Errorf("iterate unknown-closure jobs: %w", err)
	}
	closureRows.Close()

	return set, nil
}

// refreshPublicationFenceTx recomputes observations for a held/ready fence in
// the caller's serialized transaction, persists the honest state, and returns
// the rebuilt receipt.
func refreshPublicationFenceTx(tx *sql.Tx, row *publicationFenceRow) (*PublicationFenceReceipt, error) {
	observations, err := observePublicationScopeTx(tx, row.Project, row.ProjectRoot, row.decodePaths())
	if err != nil {
		return nil, err
	}
	observedAt := time.Now().UTC().Format(time.RFC3339Nano)
	nextState := row.State
	if observations.empty() {
		nextState = PublicationFenceStateReady
	} else {
		nextState = PublicationFenceStateHeld
	}
	row.State = nextState
	row.ObservedAt = observedAt
	receipt := row.liveReceipt(observations, observedAt)
	data, err := json.Marshal(receipt)
	if err != nil {
		return nil, fmt.Errorf("encode fence receipt: %w", err)
	}
	row.Receipt = string(data)
	if _, err := tx.ExecContext(context.Background(), `
		UPDATE publication_fences
		   SET state = ?, receipt = ?, observed_at = ?, updated_at = ?
		 WHERE id = ?`,
		row.State, row.Receipt, row.ObservedAt, time.Now().Unix(), row.ID); err != nil {
		return nil, fmt.Errorf("refresh publication fence: %w", err)
	}
	return receipt, nil
}

// --- file inspection ----------------------------------------------------------

func publicationVectorForFile(info os.FileInfo, content []byte) (*PublicationFileVector, error) {
	sum := sha256.Sum256(content)
	return &PublicationFileVector{
		SHA256: hex.EncodeToString(sum[:]),
		Mode:   fmt.Sprintf("%04o", info.Mode().Perm()),
	}, nil
}

func vectorsMatch(declared, observed *PublicationFileVector) bool {
	return declared != nil && observed != nil &&
		declared.SHA256 == observed.SHA256 && declared.Mode == observed.Mode
}

// inspectPublicationFiles observes every declared path. Any component that
// is a symlink, any non-regular final entry, and any read failure observe as
// unknown — unknown is preserved, never silently resolved.
func inspectPublicationFiles(projectRoot string, change []PublicationPathChange) []PublicationFileObservation {
	observations := make([]PublicationFileObservation, 0, len(change))
	for _, entry := range change {
		observations = append(observations, observePublicationPath(projectRoot, entry))
	}
	return observations
}

func observePublicationPath(projectRoot string, entry PublicationPathChange) PublicationFileObservation {
	observation := PublicationFileObservation{Path: entry.Path, Observed: nil}
	setUnknown := func() PublicationFileObservation {
		observation.State = PublicationFileStateUnknown
		return observation
	}

	// Walk parent components with Lstat so a symlinked directory anywhere in
	// the chain is an unknown observation rather than an alias resolve.
	current := projectRoot
	parts := strings.Split(entry.Path, "/")
	for _, part := range parts[:len(parts)-1] {
		current = filepath.Join(current, part)
		info, err := os.Lstat(current)
		if err != nil {
			if os.IsNotExist(err) {
				observation.State = publicationFileStateForAbsent(entry)
				return observation
			}
			return setUnknown()
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return setUnknown()
		}
		if !info.IsDir() {
			return setUnknown()
		}
	}
	final := filepath.Join(current, parts[len(parts)-1])
	info, err := os.Lstat(final)
	if err != nil {
		if os.IsNotExist(err) {
			observation.State = publicationFileStateForAbsent(entry)
			return observation
		}
		return setUnknown()
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return setUnknown()
	}
	content, err := os.ReadFile(final)
	if err != nil {
		return setUnknown()
	}
	observed, err := publicationVectorForFile(info, content)
	if err != nil {
		return setUnknown()
	}
	observation.Observed = observed
	switch {
	case vectorsMatch(entry.Base, observed):
		observation.State = PublicationFileStateBase
	case vectorsMatch(entry.Target, observed):
		observation.State = PublicationFileStateTarget
	default:
		observation.State = PublicationFileStateDrift
	}
	return observation
}

func publicationFileStateForAbsent(entry PublicationPathChange) string {
	if entry.Base == nil {
		return PublicationFileStateBase
	}
	if entry.Target == nil {
		return PublicationFileStateTarget
	}
	return PublicationFileStateDrift
}

// publicationFileStatesDecide classifies an inspection: unknown keeps the
// fence (unknown_observation); base and target must not mix
// (partial_publication).
func publicationFileStatesDecide(observations []PublicationFileObservation) (outcome string, refusal *PublicationFenceRefusalError) {
	allBase, allTarget := true, true
	for _, o := range observations {
		switch o.State {
		case PublicationFileStateBase:
			allTarget = false
		case PublicationFileStateTarget:
			allBase = false
		case PublicationFileStateUnknown:
			return "", newPublicationRefusal(PublicationRefusalUnknownObservation,
				fmt.Sprintf("inspection of %q failed (symlink components, unreadable or irregular entries preserve unknown)", o.Path), observations, nil)
		default:
			allBase, allTarget = false, false
		}
	}
	switch {
	case allBase:
		return PublicationFenceReleaseOutcomeBase, nil
	case allTarget:
		return PublicationFenceReleaseOutcomeTarget, nil
	default:
		return "", newPublicationRefusal(PublicationRefusalPartialPublication,
			"the fenced tree is neither wholly at its base nor wholly at its target; the fence is retained", observations, nil)
	}
}

// --- fence operations -----------------------------------------------------------

// EstablishPublicationFence implements `weft fence stop`. It validates and
// canonicalizes the request, recovers an existing handle for the same
// key+payload (idempotently, without re-checking the base, so a retry of the
// original successful stop works even after the files changed under its own
// held publication), otherwise verifies the declared base on disk, takes the
// retained lease-file lock, and registers the fence inside one serialized
// write transaction that also takes the observation snapshot and derives
// readiness.
func EstablishPublicationFence(ctx context.Context, database *sql.DB, request PublicationFenceRequest) (*PublicationFenceReceipt, error) {
	normalized, refusal := normalizePublicationFenceRequest(request)
	if refusal != nil {
		return nil, refusal
	}
	payloadJSON, err := normalized.canonicalPayloadJSON()
	if err != nil {
		return nil, err
	}

	existing, err := publicationFenceByKey(database, normalized.request.Key)
	if err != nil {
		return nil, err
	}

	if existing != nil {
		return recoverPublicationFence(ctx, database, normalized, payloadJSON, existing)
	}

	// First registration: the actual tree must be wholly at its declared
	// base. Unknown observations refuse and preserve nothing (no fence yet).
	observations := inspectPublicationFiles(normalized.request.ProjectRoot, normalized.request.Change)
	for _, o := range observations {
		if o.State == PublicationFileStateUnknown {
			return nil, newPublicationRefusal(PublicationRefusalUnknownObservation,
				fmt.Sprintf("inspection of %q failed (symlink components, unreadable or irregular entries preserve unknown)", o.Path), observations, nil)
		}
		if o.State != PublicationFileStateBase {
			return nil, newPublicationRefusal(PublicationRefusalBaseDrift,
				fmt.Sprintf("declared base for %q does not match the project (observed state %s)", o.Path, o.State), observations, nil)
		}
	}

	leasePath, err := publicationFenceLeasePath(normalized.request.Key)
	if err != nil {
		return nil, err
	}
	leaseFile, err := acquirePublicationLeaseLock(leasePath)
	if err != nil {
		return nil, newPublicationRefusal(PublicationRefusalFenceBusy,
			"another live stop holds this fence key's lease: "+err.Error(), nil, nil)
	}
	defer func() {
		_ = unlockPublicationLeaseFile(leaseFile.Fd())
		_ = leaseFile.Close()
	}()

	var receipt *PublicationFenceReceipt
	err = RunWriteTxContext(ctx, database, "establish publication fence", func(tx *sql.Tx) error {
		raced, err := publicationFenceByKey(tx, normalized.request.Key)
		if err != nil {
			return err
		}
		if raced != nil {
			// Another stop registered the same key between the pre-read and
			// this transaction; apply the same recovery rules.
			r, err := recoverPublicationFenceTx(tx, normalized, payloadJSON, raced)
			if err != nil {
				return err
			}
			receipt = r
			return nil
		}
		authorityID, err := ensurePublicationAuthorityTx(tx)
		if err != nil {
			return err
		}
		scopeObservations, err := observePublicationScopeTx(tx, filepath.Base(normalized.request.ProjectRoot),
			normalized.request.ProjectRoot, normalized.request.Paths)
		if err != nil {
			return err
		}
		// The cutoff is the durable admission-ordering boundary: every job
		// whose recorded admission sequence is strictly below it was accepted
		// before this fence registered, and everything from the next
		// admission on is gated. It stays a nonnegative opaque integer in
		// the v2 receipt.
		watermark, err := publicationAdmissionWatermarkTx(tx)
		if err != nil {
			return err
		}
		now := time.Now()
		state := PublicationFenceStateHeld
		if scopeObservations.empty() {
			state = PublicationFenceStateReady
		}
		random, err := publicationRandomHex(16)
		if err != nil {
			return err
		}
		token := "wf-" + random
		fence := &publicationFenceRow{
			FenceKey:     normalized.request.Key,
			Project:      filepath.Base(normalized.request.ProjectRoot),
			ProjectRoot:  normalized.request.ProjectRoot,
			PathsJSON:    marshalPublicationJSON(normalized.request.Paths),
			ChangeJSON:   marshalPublicationJSON(normalized.request.Change),
			Token:        token,
			Generation:   0,
			State:        state,
			AuthorityID:  authorityID,
			Holder:       normalized.request.Holder,
			Owner:        normalized.request.Owner,
			AuthorizedBy: normalized.request.AuthorizedBy,
			LeasePath:    leasePath,
			Cutoff:       watermark + 1,
			ObservedAt:   now.UTC().Format(time.RFC3339Nano),
			CreatedAt:    now.Unix(),
			UpdatedAt:    now.Unix(),
		}
		receipt = fence.liveReceipt(scopeObservations, fence.ObservedAt)
		receiptData, err := json.Marshal(receipt)
		if err != nil {
			return fmt.Errorf("encode fence receipt: %w", err)
		}
		fence.Receipt = string(receiptData)
		if _, err := tx.ExecContext(context.Background(), `
			INSERT INTO publication_fences (
				fence_key, project, project_root, paths, change_document, token,
				generation, state, authority_id, holder, owner, authorized_by,
				lease_path, cutoff, receipt, observed_at, release_outcome,
				created_at, updated_at
			) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)`,
			fence.FenceKey, fence.Project, fence.ProjectRoot, fence.PathsJSON, fence.ChangeJSON,
			fence.Token, fence.Generation, fence.State, fence.AuthorityID, fence.Holder,
			fence.Owner, fence.AuthorizedBy, fence.LeasePath, fence.Cutoff, fence.Receipt,
			fence.ObservedAt, fence.CreatedAt, fence.UpdatedAt); err != nil {
			return fmt.Errorf("register publication fence: %w", err)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return receipt, nil
}

// recoverPublicationFence is the out-of-transaction entry for an existing
// fence: same key + same payload recovers the original handle (state held or
// ready is refreshed honestly; released is sticky and returned verbatim);
// same key + different payload refuses and reports the actually-held fence.
func recoverPublicationFence(ctx context.Context, database *sql.DB, normalized *normalizedPublicationFenceRequest, payloadJSON string, row *publicationFenceRow) (*PublicationFenceReceipt, error) {
	leasePath, err := publicationFenceLeasePath(normalized.request.Key)
	if err != nil {
		return nil, err
	}
	leaseFile, err := acquirePublicationLeaseLock(leasePath)
	if err != nil {
		stored, storedErr := row.storedReceipt()
		if storedErr != nil {
			return nil, storedErr
		}
		return nil, newPublicationRefusal(PublicationRefusalFenceBusy,
			"another live stop holds this fence key's lease: "+err.Error(), nil, stored)
	}
	defer func() {
		_ = unlockPublicationLeaseFile(leaseFile.Fd())
		_ = leaseFile.Close()
	}()

	var receipt *PublicationFenceReceipt
	err = RunWriteTxContext(ctx, database, "recover publication fence", func(tx *sql.Tx) error {
		fresh, err := publicationFenceByKey(tx, normalized.request.Key)
		if err != nil {
			return err
		}
		if fresh == nil {
			return errors.New("publication fence disappeared while recovering its handle")
		}
		r, err := recoverPublicationFenceTx(tx, normalized, payloadJSON, fresh)
		if err != nil {
			return err
		}
		receipt = r
		return nil
	})
	if err != nil {
		return nil, err
	}
	return receipt, nil
}

func recoverPublicationFenceTx(tx *sql.Tx, normalized *normalizedPublicationFenceRequest, payloadJSON string, row *publicationFenceRow) (*PublicationFenceReceipt, error) {
	if row.FenceKey != normalized.request.Key {
		return nil, errors.New("publication fence key mismatch")
	}
	storedPayloadJSON, err := publicationStoredPayloadJSON(row)
	if err != nil {
		return nil, err
	}
	if storedPayloadJSON != payloadJSON {
		stored, err := row.storedReceipt()
		if err != nil {
			return nil, err
		}
		return nil, newPublicationRefusal(PublicationRefusalPayloadConflict,
			fmt.Sprintf("fence key %q already holds a different publication payload; the original handle is preserved", normalized.request.Key), nil, stored)
	}
	if row.State == PublicationFenceStateReleased {
		return row.storedReceipt()
	}
	return refreshPublicationFenceTx(tx, row)
}

func publicationStoredPayloadJSON(row *publicationFenceRow) (string, error) {
	change := row.decodeChange()
	payload := publicationFencePayload{
		ProjectRoot:  row.ProjectRoot,
		Paths:        row.decodePaths(),
		Change:       change,
		Holder:       row.Holder,
		Owner:        row.Owner,
		AuthorizedBy: row.AuthorizedBy,
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return "", fmt.Errorf("encode stored fence payload: %w", err)
	}
	return string(data), nil
}

// PublicationFenceStatus implements `weft fence status --token T`. Released
// fences are sticky and return their stored receipt verbatim. Held and ready
// fences re-observe inside one serialized transaction so readiness is always
// an honest, current snapshot; a fence whose accepted work resumed reads
// held again.
func PublicationFenceStatus(ctx context.Context, database *sql.DB, token string) (*PublicationFenceReceipt, error) {
	token = strings.TrimSpace(token)
	row, err := publicationFenceByToken(database, token)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, newPublicationRefusal(PublicationRefusalTokenUnknown,
			fmt.Sprintf("no publication fence holds token %q", token), nil, nil)
	}
	if row.State == PublicationFenceStateReleased {
		return row.storedReceipt()
	}
	var receipt *PublicationFenceReceipt
	err = RunWriteTxContext(ctx, database, "observe publication fence", func(tx *sql.Tx) error {
		fresh, err := publicationFenceByToken(tx, token)
		if err != nil {
			return err
		}
		if fresh == nil {
			return errors.New("publication fence disappeared while observing")
		}
		if fresh.State == PublicationFenceStateReleased {
			r, err := fresh.storedReceipt()
			if err != nil {
				return err
			}
			receipt = r
			return nil
		}
		r, err := refreshPublicationFenceTx(tx, fresh)
		if err != nil {
			return err
		}
		receipt = r
		return nil
	})
	if err != nil {
		return nil, err
	}
	return receipt, nil
}

// ReleasePublicationFence implements `weft fence release --token T
// --generation G`. Only the exact token and generation release. The whole
// fenced tree must be wholly at its declared base or wholly at its declared
// target; unknown observations and mixed trees refuse and retain the fence
// (state, generation, and handle all survive). Release is sticky: releasing
// an already-released fence with the exact token and generation returns its
// receipt unchanged.
func ReleasePublicationFence(ctx context.Context, database *sql.DB, token string, generation int64) (*PublicationFenceReceipt, error) {
	token = strings.TrimSpace(token)
	row, err := publicationFenceByToken(database, token)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, newPublicationRefusal(PublicationRefusalTokenUnknown,
			fmt.Sprintf("no publication fence holds token %q", token), nil, nil)
	}
	stored, err := row.storedReceipt()
	if err != nil {
		return nil, err
	}
	if generation < 0 || row.Generation != generation {
		return nil, newPublicationRefusal(PublicationRefusalGenerationMismatch,
			fmt.Sprintf("release requires the exact current generation %d; got %d", row.Generation, generation), nil, stored)
	}
	if row.State == PublicationFenceStateReleased {
		return stored, nil
	}

	observations := inspectPublicationFiles(row.ProjectRoot, row.decodeChange())
	outcome, refusal := publicationFileStatesDecide(observations)
	if refusal != nil {
		refusal.Refusal.Fence = stored
		return nil, refusal
	}

	var receipt *PublicationFenceReceipt
	err = RunWriteTxContext(ctx, database, "release publication fence", func(tx *sql.Tx) error {
		fresh, err := publicationFenceByToken(tx, token)
		if err != nil {
			return err
		}
		if fresh == nil {
			return errors.New("publication fence disappeared while releasing")
		}
		if fresh.State == PublicationFenceStateReleased {
			r, err := fresh.storedReceipt()
			if err != nil {
				return err
			}
			receipt = r
			return nil
		}
		if fresh.Generation != generation {
			r, err := fresh.storedReceipt()
			if err != nil {
				return err
			}
			return newPublicationRefusal(PublicationRefusalGenerationMismatch,
				fmt.Sprintf("release requires the exact current generation %d; got %d", fresh.Generation, generation), nil, r)
		}
		now := time.Now()
		observedAt := now.UTC().Format(time.RFC3339Nano)
		updated := PublicationFenceReceipt{
			SchemaVersion:    PublicationFenceSchemaVersion,
			Project:          fresh.ProjectRoot,
			Paths:            fresh.decodePaths(),
			Change:           fresh.decodeChange(),
			Token:            fresh.Token,
			Generation:       fresh.Generation,
			Cutoff:           fresh.Cutoff,
			AuthorityID:      fresh.AuthorityID,
			Holder:           fresh.Holder,
			Owner:            fresh.Owner,
			AuthorizedBy:     fresh.AuthorizedBy,
			ObservedAt:       observedAt,
			State:            PublicationFenceStateReleased,
			Observations:     emptyPublicationObservationSet(),
			FileObservations: observations,
			ReleaseOutcome:   &outcome,
		}
		data, err := json.Marshal(updated)
		if err != nil {
			return fmt.Errorf("encode released receipt: %w", err)
		}
		if _, err := tx.ExecContext(context.Background(), `
			UPDATE publication_fences
			   SET state = ?, receipt = ?, observed_at = ?, release_outcome = ?, updated_at = ?
			 WHERE id = ? AND generation = ?`,
			PublicationFenceStateReleased, string(data), observedAt, outcome, now.Unix(), fresh.ID, generation); err != nil {
			return fmt.Errorf("release publication fence: %w", err)
		}
		// A successful TARGET release published the changed canonical
		// root/files: advance the monotonic durable publication history for
		// exactly those paths inside this same serialized transaction, so
		// seals bound before this release can never admit stale original
		// bytes afterwards. A BASE release published nothing and must not
		// invalidate any token.
		if outcome == PublicationFenceReleaseOutcomeTarget {
			if err := recordPublicationScopeReleaseTx(tx, fresh.ProjectRoot, fresh.decodeChange(), now.Unix()); err != nil {
				return err
			}
		}
		receipt = &updated
		return nil
	})
	if err != nil {
		return nil, err
	}
	return receipt, nil
}

// recordPublicationScopeReleaseTx appends one history row per changed
// canonical root/file the released fence covered. The row id is the
// monotonic ordering watermark — assigned by the single serialized writer,
// never wall-clock seconds — and generation counts that path's releases.
// Capture seals keep the watermark they were bound to at their lease's Begin
// and are stale once any bound path's history passes it.
func recordPublicationScopeReleaseTx(tx *sql.Tx, projectRoot string, change []PublicationPathChange, releasedAt int64) error {
	for _, entry := range change {
		if _, err := tx.ExecContext(context.Background(), `
			INSERT INTO publication_scope_history (project_root, path, generation, released_at)
			VALUES (?, ?,
				COALESCE((SELECT MAX(generation) FROM publication_scope_history
				          WHERE project_root = ? AND path = ?), 0) + 1,
				?)`,
			projectRoot, entry.Path, projectRoot, entry.Path, releasedAt); err != nil {
			return fmt.Errorf("record publication history for %q %q: %w", projectRoot, entry.Path, err)
		}
	}
	return nil
}

func marshalPublicationJSON(v any) string {
	data, err := json.Marshal(v)
	if err != nil {
		// Paths and changes are plain JSON structures; marshal cannot fail.
		return "[]"
	}
	return string(data)
}
