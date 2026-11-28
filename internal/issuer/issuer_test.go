package issuer

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

// createLedger makes a real file-backed SQLite database under root and
// returns its path. The handle that created it is closed, so later opens model
// separate processes (or restarts) reading the same ledger.
func createLedger(t *testing.T, root string) string {
	t.Helper()
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(root, "jobs.db")
	database, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`CREATE TABLE jobs (id INTEGER PRIMARY KEY, command TEXT)`); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`INSERT INTO jobs (id, command) VALUES (42, 'true')`); err != nil {
		t.Fatal(err)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	return path
}

func openLedger(t *testing.T, dsn string) *sql.DB {
	t.Helper()
	database, err := sql.Open("sqlite", dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })
	return database
}

func observe(t *testing.T, database *sql.DB, host string) *Envelope {
	t.Helper()
	env, err := ObserveLedger(context.Background(), database, host, time.Now())
	if err != nil {
		t.Fatalf("ObserveLedger: %v", err)
	}
	return env
}

func TestNamespaceIsStableAcrossHandlesAndReads(t *testing.T) {
	path := createLedger(t, t.TempDir())
	first := openLedger(t, "file:"+path)
	a := observe(t, first, "hub-a")
	b := observe(t, first, "hub-a")
	// A fresh handle at the same root models a restart of the issuing process.
	restarted := openLedger(t, "file:"+path+"?mode=ro")
	c := observe(t, restarted, "hub-a")
	if a.StateNamespace != b.StateNamespace || a.StateNamespace != c.StateNamespace {
		t.Fatalf("namespace drifted across reads/restarts: %q %q %q", a.StateNamespace, b.StateNamespace, c.StateNamespace)
	}
	if same, known := SameScope(a, c); !known || !same {
		t.Fatalf("SameScope(same root) = same=%t known=%t", same, known)
	}
	resolved, err := filepath.EvalSymlinks(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte(resolved))
	if want := NamespaceScheme + ":" + hex.EncodeToString(sum[:]); a.StateNamespace != want {
		t.Fatalf("namespace = %q, want SHA-256 of canonical path %q (%s)", a.StateNamespace, resolved, want)
	}
}

func TestDifferentLedgerRootsWithOverlappingJobIDsDiffer(t *testing.T) {
	base := t.TempDir()
	left := openLedger(t, "file:"+createLedger(t, filepath.Join(base, "left")))
	right := openLedger(t, "file:"+createLedger(t, filepath.Join(base, "right")))
	// Both ledgers hold job 42; the job id alone cannot tell them apart.
	for _, database := range []*sql.DB{left, right} {
		var id int64
		if err := database.QueryRow(`SELECT id FROM jobs WHERE id = 42`).Scan(&id); err != nil {
			t.Fatal(err)
		}
	}
	l, r := observe(t, left, "studio"), observe(t, right, "studio")
	if l.StateNamespace == r.StateNamespace {
		t.Fatalf("distinct ledger roots share namespace %q", l.StateNamespace)
	}
	if same, known := SameScope(l, r); !known || same {
		t.Fatalf("SameScope(distinct roots) = same=%t known=%t, want known mismatch", same, known)
	}
}

func TestSymlinkAliasesOfOneLedgerAgree(t *testing.T) {
	base := t.TempDir()
	path := createLedger(t, filepath.Join(base, "state"))
	alias := filepath.Join(base, "alias")
	if err := os.Symlink(filepath.Join(base, "state"), alias); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	fileAlias := filepath.Join(base, "jobs-link.db")
	if err := os.Symlink(path, fileAlias); err != nil {
		t.Fatal(err)
	}
	direct := observe(t, openLedger(t, "file:"+path), "hub")
	viaDir := observe(t, openLedger(t, "file:"+filepath.Join(alias, "jobs.db")), "hub")
	viaFile := observe(t, openLedger(t, "file:"+fileAlias), "hub")
	if direct.StateNamespace != viaDir.StateNamespace || direct.StateNamespace != viaFile.StateNamespace {
		t.Fatalf("aliases disagree: direct=%q dir-alias=%q file-alias=%q", direct.StateNamespace, viaDir.StateNamespace, viaFile.StateNamespace)
	}
}

func TestInMemoryLedgerHasNoNamespace(t *testing.T) {
	for _, dsn := range []string{":memory:", "file::memory:"} {
		t.Run("dsn="+dsn, func(t *testing.T) {
			database := openLedger(t, dsn)
			database.SetMaxOpenConns(1)
			env, err := ObserveLedger(context.Background(), database, "hub", time.Now())
			if !errors.Is(err, ErrNoFileBackedLedger) {
				t.Fatalf("err = %v, want ErrNoFileBackedLedger", err)
			}
			if env != nil {
				t.Fatalf("unresolvable ledger fabricated scope %+v", env)
			}
		})
	}
}

func TestObservationDoesNotMutateLedgerOrCreateSidecars(t *testing.T) {
	root := t.TempDir()
	path := createLedger(t, root)
	database := openLedger(t, "file:"+path)
	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	beforeBytes, beforeNames := snapshotDir(t, root, path)
	observe(t, database, "hub")
	afterBytes, afterNames := snapshotDir(t, root, path)
	if beforeBytes != afterBytes {
		t.Fatal("observing issuer scope changed the ledger bytes")
	}
	if strings.Join(beforeNames, ",") != strings.Join(afterNames, ",") {
		t.Fatalf("observing issuer scope created files: before=%v after=%v", beforeNames, afterNames)
	}
}

func snapshotDir(t *testing.T, root, path string) (string, []string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(root)
	if err != nil {
		t.Fatal(err)
	}
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	sort.Strings(names)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), names
}

func TestNamespaceForPathRequiresAbsoluteExistingPath(t *testing.T) {
	if _, err := NamespaceForPath("jobs.db"); err == nil {
		t.Fatal("relative ledger path produced a namespace")
	}
	if _, err := NamespaceForPath(filepath.Join(t.TempDir(), "missing.db")); err == nil {
		t.Fatal("missing ledger path produced a namespace")
	}
}

func TestValidateEnvelope(t *testing.T) {
	path := createLedger(t, t.TempDir())
	valid := observe(t, openLedger(t, "file:"+path), "studio.local")
	if err := valid.Validate(); err != nil {
		t.Fatalf("observed envelope invalid: %v", err)
	}
	// Round-trip through JSON keeps the exact v1 field names.
	data, err := json.Marshal(valid)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	if err := json.Unmarshal(data, &fields); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"api_version", "control_plane_host", "state_namespace", "observed_at", "coverage"} {
		if _, ok := fields[key]; !ok {
			t.Fatalf("envelope JSON lacks %s: %s", key, data)
		}
	}
	if len(fields) != 5 {
		t.Fatalf("envelope JSON has unexpected fields: %s", data)
	}
	for _, tt := range []struct {
		name   string
		mutate func(*Envelope)
	}{
		{"api version", func(e *Envelope) { e.APIVersion = "weft.issuer.v2" }},
		{"empty host", func(e *Envelope) { e.ControlPlaneHost = "" }},
		{"host whitespace", func(e *Envelope) { e.ControlPlaneHost = "studio hub" }},
		{"host invalid utf8", func(e *Envelope) { e.ControlPlaneHost = "\xff" }},
		{"empty namespace", func(e *Envelope) { e.StateNamespace = "" }},
		{"bare digest", func(e *Envelope) { e.StateNamespace = strings.TrimPrefix(e.StateNamespace, NamespaceScheme+":") }},
		{"uppercase digest", func(e *Envelope) {
			e.StateNamespace = NamespaceScheme + ":" + strings.ToUpper(strings.TrimPrefix(e.StateNamespace, NamespaceScheme+":"))
		}},
		{"short digest", func(e *Envelope) { e.StateNamespace = e.StateNamespace[:len(e.StateNamespace)-1] }},
		{"zero observed_at", func(e *Envelope) { e.ObservedAt = time.Time{} }},
		{"unknown coverage", func(e *Envelope) { e.Coverage = "remote_heartbeat" }},
		{"empty coverage", func(e *Envelope) { e.Coverage = "" }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			bad := *valid
			tt.mutate(&bad)
			if err := bad.Validate(); err == nil {
				t.Fatalf("malformed envelope accepted: %+v", bad)
			}
			if same, known := SameScope(valid, &bad); known || same {
				t.Fatalf("SameScope with malformed envelope = same=%t known=%t, want unknown", same, known)
			}
		})
	}
	var absent *Envelope
	if err := absent.Validate(); err == nil {
		t.Fatal("absent envelope validated")
	}
	if same, known := SameScope(valid, nil); known || same {
		t.Fatalf("SameScope with absent envelope = same=%t known=%t, want unknown", same, known)
	}
	otherHost := *valid
	otherHost.ControlPlaneHost = "laptop"
	if same, known := SameScope(valid, &otherHost); !known || same {
		t.Fatalf("SameScope across hosts = same=%t known=%t, want known mismatch", same, known)
	}
}
