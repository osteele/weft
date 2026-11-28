// Package issuer describes which control plane issued a job-scoped reply: the
// host whose process read the ledger, and the ledger it read. It is the shared
// envelope for exact-job status/info JSON and durable run acceptance receipts,
// so every producer applies the same host and namespace rules.
//
// The envelope is scope, not authority. It never says a job ran, where it ran,
// or that a remote host confirmed anything: a job's host / selected_host is its
// execution target, which is a different thing from the control plane that
// recorded it. Source pins and source identity kinds describe workload source
// and are unrelated to this scope.
//
// The state namespace is a versioned path namespace
// ("weft.jobs.path-sha256.v1:<hex>"): the SHA-256 of the canonical absolute
// path of the file-backed main SQLite database the issuing handle actually has
// open, with symlinks resolved. It is not a database-incarnation identity: a
// ledger deleted and recreated at the same path keeps the same namespace, and a
// ledger moved to another path gets a new one. Deriving it only reads the
// handle's PRAGMA database_list and the filesystem; it never writes the ledger,
// creates a sidecar, or needs a migration.
//
// A source that cannot name a file-backed ledger (an in-memory or temporary
// database) has no stable namespace. Observation returns an error wrapping
// ErrNoFileBackedLedger rather than an empty or guessed scope, and producers
// omit the envelope, which consumers must read as unknown.
package issuer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// APIVersion versions the envelope itself. It is independent of the version
// of the document that carries it.
const APIVersion = "weft.issuer.v1"

// NamespaceScheme prefixes every state namespace this version derives.
const NamespaceScheme = "weft.jobs.path-sha256.v1"

// CoverageLocalLedger means the issuing process read its own local ledger.
// observed_at is then that process's wall-clock time of the observation, not
// a remote execution, heartbeat, or host confirmation.
const CoverageLocalLedger = "local_ledger"

// maxHostBytes bounds control_plane_host; DNS names are at most 253 bytes.
const maxHostBytes = 255

// ErrNoFileBackedLedger reports a ledger handle with no main database file
// (in-memory or temporary). Its scope is unknown, never empty.
var ErrNoFileBackedLedger = errors.New("ledger is not a file-backed SQLite database; issuer state namespace is unknown")

// Envelope is the weft.issuer.v1 object. A nil *Envelope on a document means
// the issuer scope is unknown (legacy publisher, unresolvable ledger, or a
// failed observation); consumers must not fill it from the reader's host, the
// job's host, selected_host, or mirror provenance.
type Envelope struct {
	APIVersion       string    `json:"api_version"`
	ControlPlaneHost string    `json:"control_plane_host"`
	StateNamespace   string    `json:"state_namespace"`
	ObservedAt       time.Time `json:"observed_at"`
	Coverage         string    `json:"coverage"`
}

// Querier is satisfied by *sql.DB, *sql.Conn and *sql.Tx.
type Querier interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// LedgerFile returns the path SQLite reports for the handle's main database.
// The read is a PRAGMA table-valued function and does not modify the ledger.
func LedgerFile(ctx context.Context, q Querier) (string, error) {
	if q == nil {
		return "", ErrNoFileBackedLedger
	}
	var file sql.NullString
	if err := q.QueryRowContext(ctx, `SELECT file FROM pragma_database_list WHERE name = 'main'`).Scan(&file); err != nil {
		return "", fmt.Errorf("read ledger database file: %w", err)
	}
	if !file.Valid || strings.TrimSpace(file.String) == "" {
		return "", ErrNoFileBackedLedger
	}
	return file.String, nil
}

// NamespaceForPath derives the state namespace for a ledger file path. The
// path must be absolute (SQLite reports absolute paths for file databases) and
// must exist, so symlinked aliases resolve to the same namespace.
func NamespaceForPath(path string) (string, error) {
	if !filepath.IsAbs(path) {
		return "", fmt.Errorf("ledger path %q is not absolute; issuer state namespace is unknown", path)
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		return "", fmt.Errorf("resolve ledger path: %w", err)
	}
	resolved, err = filepath.Abs(resolved)
	if err != nil {
		return "", fmt.Errorf("resolve ledger path: %w", err)
	}
	sum := sha256.Sum256([]byte(filepath.Clean(resolved)))
	return NamespaceScheme + ":" + hex.EncodeToString(sum[:]), nil
}

// LedgerNamespace derives the state namespace of the ledger the handle has
// open.
func LedgerNamespace(ctx context.Context, q Querier) (string, error) {
	file, err := LedgerFile(ctx, q)
	if err != nil {
		return "", err
	}
	return NamespaceForPath(file)
}

// ObserveLedger builds a local_ledger envelope for host, the issuing control
// plane host as its producer already names itself (os.Hostname at the hub).
// The result is validated; any failure returns no envelope.
func ObserveLedger(ctx context.Context, q Querier, host string, now time.Time) (*Envelope, error) {
	namespace, err := LedgerNamespace(ctx, q)
	if err != nil {
		return nil, err
	}
	env := &Envelope{
		APIVersion:       APIVersion,
		ControlPlaneHost: host,
		StateNamespace:   namespace,
		ObservedAt:       now.UTC(),
		Coverage:         CoverageLocalLedger,
	}
	if err := env.Validate(); err != nil {
		return nil, err
	}
	return env, nil
}

// ObserveLocalLedger is ObserveLedger for this process's own host name.
func ObserveLocalLedger(ctx context.Context, q Querier, now time.Time) (*Envelope, error) {
	host, err := os.Hostname()
	if err != nil {
		return nil, fmt.Errorf("determine issuing control-plane host: %w", err)
	}
	return ObserveLedger(ctx, q, host, now)
}

// Validate checks the mechanical shape of a weft.issuer.v1 envelope. It does
// not, and cannot, check that the scope is true.
func (e *Envelope) Validate() error {
	if e == nil {
		return errors.New("issuer envelope is absent")
	}
	if e.APIVersion != APIVersion {
		return fmt.Errorf("issuer api_version %q is not %s", e.APIVersion, APIVersion)
	}
	if err := validateHost(e.ControlPlaneHost); err != nil {
		return err
	}
	if err := ValidateNamespace(e.StateNamespace); err != nil {
		return err
	}
	if e.ObservedAt.IsZero() {
		return errors.New("issuer observed_at is missing")
	}
	if e.Coverage != CoverageLocalLedger {
		return fmt.Errorf("issuer coverage %q is not %s", e.Coverage, CoverageLocalLedger)
	}
	return nil
}

// ValidateNamespace checks a weft.jobs.path-sha256.v1 namespace string.
func ValidateNamespace(namespace string) error {
	digest, ok := strings.CutPrefix(namespace, NamespaceScheme+":")
	if !ok {
		return fmt.Errorf("issuer state_namespace %q does not use %s", namespace, NamespaceScheme)
	}
	if len(digest) != sha256.Size*2 {
		return fmt.Errorf("issuer state_namespace digest has %d characters, want %d", len(digest), sha256.Size*2)
	}
	for _, r := range digest {
		if !(r >= '0' && r <= '9' || r >= 'a' && r <= 'f') {
			return errors.New("issuer state_namespace digest is not lowercase hex")
		}
	}
	return nil
}

func validateHost(host string) error {
	if host == "" {
		return errors.New("issuer control_plane_host is empty")
	}
	if len(host) > maxHostBytes || !utf8.ValidString(host) {
		return errors.New("issuer control_plane_host must be valid UTF-8 of at most 255 bytes")
	}
	for _, r := range host {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return errors.New("issuer control_plane_host contains whitespace or control characters")
		}
	}
	return nil
}

// SameScope reports whether two envelopes name the same control-plane host
// and state namespace. known is false when either is absent or invalid; such
// a comparison is unknown, never a match or a mismatch.
func SameScope(a, b *Envelope) (same, known bool) {
	if a.Validate() != nil || b.Validate() != nil {
		return false, false
	}
	return a.ControlPlaneHost == b.ControlPlaneHost && a.StateNamespace == b.StateNamespace, true
}
