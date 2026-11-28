package artifacts

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// A partial discard resumes on the next pass until every numbered cache body
// is gone. Named stores are never selected.
func TestDiscardLegacyOutputCacheIsBoundedAndResumable(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	dataRoot, err := LocalArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"12/output/a", "3/output/b", "5/attempts/9/output/c", "payloads/p", "system/s"} {
		path := filepath.Join(dataRoot, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(rel), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	pass := func(limit int) LegacyCacheDiscard {
		t.Helper()
		var result LegacyCacheDiscard
		if err := WithCacheLock(true, func(string) error {
			var err error
			result, err = DiscardLegacyOutputCache(true, limit)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return result
	}
	if got := pass(2); len(got.Entries) != 2 || got.Remaining != 1 {
		t.Fatalf("first bounded pass = %+v", got)
	}
	if got := pass(2); len(got.Entries) != 1 || got.Remaining != 0 {
		t.Fatalf("resumed pass = %+v", got)
	}
	if got := pass(2); len(got.Entries) != 0 || got.Remaining != 0 {
		t.Fatalf("repeat pass = %+v", got)
	}
	for _, rel := range []string{"12/output/a", "3/output/b", "5/attempts/9/output/c"} {
		if _, err := os.Stat(filepath.Join(dataRoot, filepath.FromSlash(rel))); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("discarded body %s still present or unobservable: %v", rel, err)
		}
	}
	for _, rel := range []string{"payloads/p", "system/s"} {
		if _, err := os.Stat(filepath.Join(dataRoot, filepath.FromSlash(rel))); err != nil {
			t.Fatalf("named store %s damaged: %v", rel, err)
		}
	}
}

// The legacy discard deletes numbered directories only from a data root whose
// custody is unambiguous. When overrides or symlinks make the data root
// producer snapshot storage, the previous OS-cache root, or the client cache,
// numbered entries are preserved and the reason is reported.
func TestDiscardLegacyOutputCachePreservesAmbiguousDataRoots(t *testing.T) {
	for name, setup := range map[string]func(t *testing.T, home string){
		"data home is ~/.cache (producer storage)": func(t *testing.T, home string) {
			t.Setenv("XDG_DATA_HOME", filepath.Join(home, ".cache"))
			t.Setenv("XDG_CACHE_HOME", filepath.Join(home, ".cache"))
		},
		"data home equals cache home (previous OS-cache root)": func(t *testing.T, home string) {
			shared := filepath.Join(home, "shared")
			t.Setenv("XDG_DATA_HOME", shared)
			t.Setenv("XDG_CACHE_HOME", shared)
		},
		"data root symlinked to producer storage": func(t *testing.T, home string) {
			t.Setenv("XDG_DATA_HOME", filepath.Join(home, "data"))
			t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
			producer, err := LocalProducerArtifactsDir()
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(producer, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(home, "data", "weft"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(producer, filepath.Join(home, "data", "weft", "artifacts")); err != nil {
				t.Fatal(err)
			}
		},
		"data root symlinked to the client cache": func(t *testing.T, home string) {
			t.Setenv("XDG_DATA_HOME", filepath.Join(home, "data"))
			t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
			cacheRoot, err := ArtifactCacheDir()
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(cacheRoot, 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Join(home, "data", "weft"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(cacheRoot, filepath.Join(home, "data", "weft", "artifacts")); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			home := t.TempDir()
			t.Setenv("HOME", home)
			setup(t, home)
			dataRoot, err := LocalArtifactsDir()
			if err != nil {
				t.Fatal(err)
			}
			// Shaped like a completion snapshot: <job>/<run>/outputs/<rel>.
			body := filepath.Join(dataRoot, "9", "4", "outputs", "result.bin")
			if err := os.MkdirAll(filepath.Dir(body), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(body, []byte("not provably client bytes"), 0o600); err != nil {
				t.Fatal(err)
			}
			var result LegacyCacheDiscard
			lockErr := WithCacheLock(true, func(string) error {
				var err error
				result, err = DiscardLegacyOutputCache(true, 0)
				return err
			})
			if lockErr != nil && !errors.Is(lockErr, ErrClientCacheNotIsolated) {
				t.Fatal(lockErr)
			}
			if lockErr == nil && (len(result.Entries) != 0 || result.Preserved == "") {
				t.Fatalf("ambiguous data root discarded or unreported: %+v", result)
			}
			if got, err := os.ReadFile(body); err != nil || string(got) != "not provably client bytes" {
				t.Fatalf("numbered entry removed from an ambiguous root: %q, %v", got, err)
			}
			listed, err := LegacyOutputCacheEntries()
			if err != nil || len(listed.Entries) != 0 || listed.Preserved == "" {
				t.Fatalf("status listing of ambiguous root: %+v, %v", listed, err)
			}
		})
	}
}

// Reconciliation clears only numbered cache bindings whose bodies are absent;
// present bodies and non-cache stored paths keep their bindings, and every
// row keeps its lineage.
func TestReconcileCacheResidencyClearsOnlyMissingCacheBindings(t *testing.T) {
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "echo hi", "reconcile")
	if err != nil {
		t.Fatal(err)
	}
	root, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	present := LocalStoredPath(jobID, "output/present.txt")
	missing := LocalStoredPath(jobID, "output/missing.txt")
	if err := os.MkdirAll(filepath.Join(root, filepath.Dir(present)), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, present), []byte("here"), 0o600); err != nil {
		t.Fatal(err)
	}
	rows := map[string]string{"output/present.txt": present, "output/missing.txt": missing, "notes/odd.txt": "payloads/not-a-cache-path"}
	for path, stored := range rows {
		if err := db.UpsertArtifactExact(database, db.Artifact{JobID: jobID, Path: path, StoredPath: stored, SizeBytes: 4, SHA256: "digest-" + path}); err != nil {
			t.Fatal(err)
		}
	}
	if got, err := ReconcileCacheResidency(database, false, 0); err != nil || got.Stale != 1 || got.Cleared != 0 || !got.Complete() {
		t.Fatalf("dry reconcile = %+v, %v", got, err)
	}
	if err := WithCacheLock(true, func(string) error {
		got, err := ReconcileCacheResidency(database, true, 0)
		if got.Cleared != 1 || !got.Complete() {
			t.Errorf("reconcile = %+v, want one cleared binding and complete coverage", got)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"output/present.txt": present, "output/missing.txt": "", "notes/odd.txt": "payloads/not-a-cache-path"}
	for path, stored := range want {
		row, err := db.FindArtifactByRunPath(database, jobID, nil, path, "")
		if err != nil || row == nil || row.StoredPath != stored || row.SHA256 != "digest-"+path {
			t.Fatalf("%s after reconcile: %+v, %v", path, row, err)
		}
	}
}

// A binding whose body cannot be observed (permission denied) is unknown, not
// absent: it keeps its residency and lineage, is reported, and does not stop
// a confirmed-absent binding from being cleared.
func TestReconcileCacheResidencyKeepsUnobservableBindings(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("permission bits do not restrict root")
	}
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	database := db.SetupTestDB(t)
	sealedJob, err := db.RecordQueued(database, "", t.TempDir(), "echo hi", "sealed")
	if err != nil {
		t.Fatal(err)
	}
	goneJob, err := db.RecordQueued(database, "", t.TempDir(), "echo hi", "gone")
	if err != nil {
		t.Fatal(err)
	}
	root, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	sealed := LocalStoredPath(sealedJob, "output/sealed.bin")
	gone := LocalStoredPath(goneJob, "output/gone.bin")
	sealedDir := filepath.Join(root, filepath.Dir(sealed))
	if err := os.MkdirAll(sealedDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, sealed), []byte("body"), 0o600); err != nil {
		t.Fatal(err)
	}
	for jobID, stored := range map[int64]string{sealedJob: sealed, goneJob: gone} {
		rel := filepath.ToSlash(filepath.Join("output", filepath.Base(stored)))
		if err := db.UpsertArtifactExact(database, db.Artifact{JobID: jobID, Path: rel, StoredPath: stored, SizeBytes: 4, SHA256: "digest-" + rel}); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Chmod(filepath.Join(root, fmt.Sprint(sealedJob)), 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(filepath.Join(root, fmt.Sprint(sealedJob)), 0o755) })

	var got CacheResidencyReconcile
	err = WithCacheLock(true, func(string) error {
		var err error
		got, err = ReconcileCacheResidency(database, true, 0)
		return err
	})
	if err == nil {
		t.Fatal("unobservable binding was not reported")
	}
	if got.Unknown != 1 || got.Cleared != 1 || got.Complete() {
		t.Fatalf("reconcile = %+v", got)
	}
	sealedRow, err := db.FindArtifactByRunPath(database, sealedJob, nil, "output/sealed.bin", "")
	if err != nil || sealedRow == nil || sealedRow.StoredPath != sealed || sealedRow.SHA256 != "digest-output/sealed.bin" {
		t.Fatalf("unobservable binding changed: %+v, %v", sealedRow, err)
	}
	goneRow, err := db.FindArtifactByRunPath(database, goneJob, nil, "output/gone.bin", "")
	if err != nil || goneRow == nil || goneRow.StoredPath != "" || goneRow.SHA256 != "digest-output/gone.bin" {
		t.Fatalf("absent binding not cleared as a miss: %+v, %v", goneRow, err)
	}
}

// A bounded pass reports partial coverage even when it finds nothing stale,
// and successive bounded passes reach bindings beyond the least-recently-used
// prefix without a persisted cursor.
func TestBoundedReconcileFindsMissingBindingBeyondPrefix(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	retainPrefix := true
	previous := reconcileSampleIndex
	reconcileSampleIndex = func(n int) int {
		if retainPrefix {
			return n - 1
		}
		return 0
	}
	t.Cleanup(func() { reconcileSampleIndex = previous })
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "echo hi", "bounded")
	if err != nil {
		t.Fatal(err)
	}
	root, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	// Bindings sort by stored path; only the last one has lost its body.
	for _, name := range []string{"a", "b", "c", "d", "e"} {
		rel := "output/" + name + ".txt"
		stored := LocalStoredPath(jobID, rel)
		if name != "e" {
			if err := os.MkdirAll(filepath.Join(root, filepath.Dir(stored)), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(root, stored), []byte(name), 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if err := db.UpsertArtifactExact(database, db.Artifact{JobID: jobID, Path: rel, StoredPath: stored, SizeBytes: 1, SHA256: "digest-" + name}); err != nil {
			t.Fatal(err)
		}
	}
	pass := func() CacheResidencyReconcile {
		t.Helper()
		var got CacheResidencyReconcile
		if err := WithCacheLock(true, func(string) error {
			var err error
			got, err = ReconcileCacheResidency(database, true, 2)
			return err
		}); err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := pass(); got.Checked != 2 || got.Total != 5 || got.Stale != 0 || got.Complete() {
		t.Fatalf("first bounded pass = %+v (must not claim the whole cache)", got)
	}
	retainPrefix = false
	if got := pass(); got.Checked != 2 || got.Total != 5 || got.Cleared != 1 || got.Complete() {
		t.Fatalf("second bounded pass = %+v, want the missing binding beyond the prefix cleared", got)
	}
	row, err := db.FindArtifactByRunPath(database, jobID, nil, "output/e.txt", "")
	if err != nil || row == nil || row.StoredPath != "" || row.SHA256 != "digest-e" {
		t.Fatalf("binding beyond the bounded prefix: %+v, %v", row, err)
	}
	if err := os.RemoveAll(root); err != nil {
		t.Fatal(err)
	}
	if got := pass(); got.Checked != 2 || got.Total != 4 || got.Cleared != 2 || got.Complete() {
		t.Fatalf("bounded pass over an evicted root = %+v", got)
	}
	var complete CacheResidencyReconcile
	if err := WithCacheLock(true, func(string) error {
		var err error
		complete, err = ReconcileCacheResidency(database, true, 0)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if complete.Total != 2 || complete.Cleared != 2 || !complete.Complete() {
		t.Fatalf("unbounded reconciliation of the remaining evicted bodies = %+v", complete)
	}
	for _, name := range []string{"a", "b", "c", "d"} {
		row, err := db.FindArtifactByRunPath(database, jobID, nil, "output/"+name+".txt", "")
		if err != nil || row == nil || row.StoredPath != "" || row.SHA256 != "digest-"+name {
			t.Fatalf("evicted body %s lost durable lineage: %+v, %v", name, row, err)
		}
	}
}
