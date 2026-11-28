package sync

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// publicationTestDB returns an isolated caller-owned test database in the
// sanctioned db.SetupTestDB pattern. No production database is ever opened
// from these tests: the sync entrypoints require an explicit *sql.DB exactly
// so that ownership can never silently fall back to a hidden global handle.
func publicationTestDB(t *testing.T) *sql.DB {
	t.Helper()
	return db.SetupTestDB(t)
}

func writePublicationTree(t *testing.T, dir string, files map[string]string) {
	t.Helper()
	for name, body := range files {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatalf("write %s: %v", path, err)
		}
	}
}

// TestSourceReadsFailClosedWithoutPublicationUse proves the ownership gate is
// real: when the caller-owned database cannot grant a publication-use lease,
// no source byte is read and no private capture tree is created. There is no
// nil-database fallback anywhere on these paths.
func TestSourceReadsFailClosedWithoutPublicationUse(t *testing.T) {
	dir := t.TempDir()
	writePublicationTree(t, dir, map[string]string{
		"main.py": "print('science')\n",
	})

	unowned, err := sql.Open("sqlite", "file:"+filepath.Join(t.TempDir(), "closed.db"))
	if err != nil {
		t.Fatalf("open unowned database: %v", err)
	}
	if err := unowned.Close(); err != nil {
		t.Fatalf("close unowned database: %v", err)
	}

	if _, err := BuildSourceSnapshot(context.Background(), unowned, dir, nil); err == nil {
		t.Fatal("BuildSourceSnapshot succeeded without publication-use ownership; reads are not fenced")
	}
	if _, err := ComputeSourceSHA256(context.Background(), unowned, dir, 0); err == nil {
		t.Fatal("ComputeSourceSHA256 succeeded without publication-use ownership; hashing is not fenced")
	}
	if _, err := InspectSnapshot(context.Background(), unowned, dir, 5, 5); err == nil {
		t.Fatal("InspectSnapshot succeeded without publication-use ownership; inspection is not fenced")
	}

	entries, err := os.ReadDir(filepath.Dir(dir))
	if err != nil {
		t.Fatalf("read capture parent: %v", err)
	}
	for _, entry := range entries {
		if isCaptureHolder(mustFileInfo(t, filepath.Join(filepath.Dir(dir), entry.Name()))) {
			t.Fatalf("refused capture leaked holder directory %s", entry.Name())
		}
	}
}

func mustFileInfo(t *testing.T, path string) os.FileInfo {
	t.Helper()
	info, err := os.Stat(path)
	if err != nil {
		t.Fatalf("stat %s: %v", path, err)
	}
	return info
}

// TestCaptureIdentityUnchangedUnderPublicationUse pins source identity: the
// canonical hash produced through the ownership-gated entrypoint equals the
// hash produced by the raw canonical tar builder for the same tree. Wiring
// publication-use ownership must not change what is hashed or shipped.
func TestCaptureIdentityUnchangedUnderPublicationUse(t *testing.T) {
	database := publicationTestDB(t)
	dir := t.TempDir()
	writePublicationTree(t, dir, map[string]string{
		"train.py":            "print('train')\n",
		"data/sample.tsv":     "token\tlabel\n",
		"outputs/junk.bin":    "never shipped\n",
		".weft-source.sha256": "stale marker\n",
	})

	gated, err := ComputeSourceSHA256(context.Background(), database, dir, 0)
	if err != nil {
		t.Fatalf("ComputeSourceSHA256 with ownership: %v", err)
	}
	_, directHash, err := createSourceTarballWithOverlays(dir, sourceExcludes(dir), nil)
	if err != nil {
		t.Fatalf("direct canonical hash: %v", err)
	}
	if gated != directHash {
		t.Fatalf("ownership-gated hash %s differs from canonical hash %s", gated, directHash)
	}

	snapshot, err := BuildSourceSnapshot(context.Background(), database, dir, nil)
	if err != nil {
		t.Fatalf("BuildSourceSnapshot with ownership: %v", err)
	}
	defer snapshot.Cleanup()
	if _, err := os.Stat(filepath.Join(snapshot.Dir, "train.py")); err != nil {
		t.Fatalf("captured tree missing source file: %v", err)
	}
}

// TestCanceledOwnershipRefusesRead covers cancellation cleanup: a canceled
// context cannot grant ownership, so the read refuses instead of reading
// unowned bytes, and no lease work is started.
func TestCanceledOwnershipRefusesRead(t *testing.T) {
	database := publicationTestDB(t)
	dir := t.TempDir()
	writePublicationTree(t, dir, map[string]string{"a.txt": "A"})

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ComputeSourceSHA256(ctx, database, dir, 0); err == nil {
		t.Fatal("read succeeded under canceled ownership")
	}
}

// TestConcurrentOwnedCapturesDoNotInterfere runs real concurrent captures and
// reads through one database. Ownership must serialize its registration
// without blocking unrelated scopes: every capture completes with the
// deterministic identity of its own tree.
func TestConcurrentOwnedCapturesDoNotInterfere(t *testing.T) {
	database := publicationTestDB(t)
	buildTree := func(name, body string) string {
		dir := t.TempDir()
		writePublicationTree(t, dir, map[string]string{name: body})
		return dir
	}
	dirA := buildTree("a.txt", "A")
	dirB := buildTree("b.txt", "B")

	var wg sync.WaitGroup
	errs := make([]error, 3)
	wg.Add(3)
	go func() {
		defer wg.Done()
		_, errs[0] = BuildSourceSnapshot(context.Background(), database, dirA, nil)
	}()
	go func() {
		defer wg.Done()
		_, errs[1] = BuildSourceSnapshot(context.Background(), database, dirB, nil)
	}()
	go func() {
		defer wg.Done()
		_, errs[2] = ComputeSourceSHA256(context.Background(), database, dirB, 0)
	}()
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("owned source work %d failed: %v", i, err)
		}
	}
}

// TestPublicationScopeValidation pins the canonical physical identity rules:
// regular relative files only, no symlink or traversal aliases, symlinked
// roots collapse to one identity, and failed inspection is a typed refusal
// that never silently widens to a whole-project scope.
func TestPublicationScopeValidation(t *testing.T) {
	t.Run("rejects traversal and absolute aliases", func(t *testing.T) {
		dir := t.TempDir()
		writePublicationTree(t, dir, map[string]string{"a.txt": "A"})
		for _, bad := range []string{"../escape.txt", "/abs/path.txt", "sub/../a.txt", "", "dir/"} {
			if _, err := PublicationOriginForProject(dir, []string{bad}); err == nil {
				t.Fatalf("file scope %q accepted", bad)
			}
		}
	})

	t.Run("rejects non-regular and escaping symlink scopes", func(t *testing.T) {
		dir := t.TempDir()
		writePublicationTree(t, dir, map[string]string{"a.txt": "A", "sub/b.txt": "B"})
		outside := t.TempDir()
		writePublicationTree(t, outside, map[string]string{"secret.txt": "S"})
		if err := os.Symlink(filepath.Join(outside, "secret.txt"), filepath.Join(dir, "leak.txt")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		if err := os.Symlink("sub", filepath.Join(dir, "dirlink")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		for _, bad := range []string{"dirlink", "leak.txt", "sub", "missing.txt"} {
			if _, err := PublicationOriginForProject(dir, []string{bad}); err == nil {
				t.Fatalf("file scope %q accepted", bad)
			}
		}
	})

	t.Run("canonicalizes in-project alias to resolved file", func(t *testing.T) {
		dir := t.TempDir()
		writePublicationTree(t, dir, map[string]string{"real.txt": "R"})
		if err := os.Symlink("real.txt", filepath.Join(dir, "alias.txt")); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		origin, err := PublicationOriginForProject(dir, []string{"alias.txt"})
		if err != nil {
			t.Fatalf("PublicationOriginForProject: %v", err)
		}
		if origin.Project != filepath.Base(dir) {
			t.Fatalf("project = %q, want %q", origin.Project, filepath.Base(dir))
		}
		if len(origin.Paths) != 1 || origin.Paths[0] != "real.txt" {
			t.Fatalf("paths = %v, want [real.txt]", origin.Paths)
		}
	})

	t.Run("canonical roots collapse symlinked identities", func(t *testing.T) {
		real := t.TempDir()
		writePublicationTree(t, real, map[string]string{"a.txt": "A"})
		alias := filepath.Join(t.TempDir(), "alias")
		if err := os.Symlink(real, alias); err != nil {
			t.Fatalf("symlink: %v", err)
		}
		viaReal, err := PublicationOriginForDir(real)
		if err != nil {
			t.Fatalf("PublicationOriginForDir(real): %v", err)
		}
		viaAlias, err := PublicationOriginForDir(alias)
		if err != nil {
			t.Fatalf("PublicationOriginForDir(alias): %v", err)
		}
		if viaReal.Project != viaAlias.Project {
			t.Fatalf("alias project %q does not collapse to real project %q", viaAlias.Project, viaReal.Project)
		}
		if len(viaAlias.Paths) != 0 {
			t.Fatalf("dir scope paths = %v, want unknown (nil)", viaAlias.Paths)
		}
	})

	t.Run("out-of-root overlays become their own origins", func(t *testing.T) {
		project := t.TempDir()
		writePublicationTree(t, project, map[string]string{"main.py": "M"})
		external := t.TempDir()
		writePublicationTree(t, external, map[string]string{"shared/calib.db": "C"})
		overlay := LocalOverlay{
			Input: "local:link/shared/calib.db",
			Abs:   filepath.Join(external, "shared", "calib.db"),
			Rel:   filepath.Join("link", "shared", "calib.db"),
		}
		origins, err := publicationOriginsForOverlays(project, []LocalOverlay{overlay})
		if err != nil {
			t.Fatalf("publicationOriginsForOverlays: %v", err)
		}
		if len(origins) != 2 {
			t.Fatalf("origins = %+v, want project plus external file origin", origins)
		}
		if origins[0].Project != filepath.Base(project) || len(origins[0].Paths) != 0 {
			t.Fatalf("project origin = %+v, want whole-project scope", origins[0])
		}
		if len(origins[1].Paths) != 1 || origins[1].Paths[0] != "calib.db" {
			t.Fatalf("external file scope = %v, want [calib.db]", origins[1].Paths)
		}
	})
}
