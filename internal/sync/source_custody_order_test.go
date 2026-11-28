package sync

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// These tests pin the original-root ordering with real filesystems and real
// SQLite fence state: capture ownership is registered from metadata-only
// identity BEFORE the first original read (including the manifest reads that
// discover external roots), every discovered root is adopted before its
// contents are read, and the hold set stays live until the blocked original
// reader finishes, is sealed as one complete set, and is only then released.

// mustFifo creates a named pipe standing in for an original file whose read
// blocks until a writer appears, so tests can observe exactly when a reader
// opens it. A non-blocking writer open fails exactly while no reader holds
// the read end, which makes "was this file ever read" directly observable.
func mustFifo(t *testing.T, path string) {
	t.Helper()
	if err := syscall.Mkfifo(path, 0o644); err != nil {
		t.Fatalf("mkfifo %s: %v", path, err)
	}
}

const sourceFenceControl = "fence-control.py"
const sourceFenceBase = "print('original')\n"

func prepareSourceFenceControl(t *testing.T, root string) {
	t.Helper()
	writePublicationTree(t, root, map[string]string{sourceFenceControl: sourceFenceBase})
	if err := os.Chmod(filepath.Join(root, sourceFenceControl), 0o644); err != nil {
		t.Fatal(err)
	}
}

func establishSourceWriterFence(t *testing.T, database *sql.DB, root string) *db.PublicationFenceReceipt {
	t.Helper()
	base := sha256.Sum256([]byte(sourceFenceBase))
	target := sha256.Sum256([]byte("print('published')\n"))
	fence, err := db.EstablishPublicationFence(t.Context(), database, db.PublicationFenceRequest{
		Key: t.Name(), ProjectRoot: root, Paths: []string{sourceFenceControl},
		Change: []db.PublicationPathChange{{
			Path:   sourceFenceControl,
			Base:   &db.PublicationFileVector{SHA256: hex.EncodeToString(base[:]), Mode: "0644"},
			Target: &db.PublicationFileVector{SHA256: hex.EncodeToString(target[:]), Mode: "0644"},
		}},
		Holder: "test-publisher", Owner: "test-publisher", AuthorizedBy: "test",
	})
	if err != nil {
		t.Fatalf("establish writer fence: %v", err)
	}
	t.Cleanup(func() {
		current, err := db.PublicationFenceStatus(context.Background(), database, fence.Token)
		if err != nil {
			t.Errorf("observe writer fence for release: %v", err)
			return
		}
		if _, err := db.ReleasePublicationFence(context.Background(), database, fence.Token, current.Generation); err != nil {
			t.Errorf("release writer fence: %v", err)
		}
	})
	return fence
}

// TestSourceManifestRegistersCaptureBeforeDiscoveryReads pins the discovery
// ordering: with a foreign fence already holding the project root, the base
// capture registration is refused BEFORE root discovery reads anything. The
// named pipe standing in for pyproject.toml proves the point — a broken
// ordering would block forever reading it unowned, and a correct ordering
// leaves it untouched.
func TestSourceManifestRegistersCaptureBeforeDiscoveryReads(t *testing.T) {
	database := publicationTestDB(t)
	parent := t.TempDir()
	project := filepath.Join(parent, "project")
	if err := os.MkdirAll(project, 0o755); err != nil {
		t.Fatalf("mkdir project: %v", err)
	}
	fifo := filepath.Join(project, "pyproject.toml")
	mustFifo(t, fifo)

	prepareSourceFenceControl(t, project)
	establishSourceWriterFence(t, database, project)

	type buildResult struct {
		build sourceManifestBuild
		err   error
	}
	done := make(chan buildResult, 1)
	go func() {
		build, buildErr := buildSourceManifestForInputsAndCommands(context.Background(), database, project, nil, nil, false, nil)
		done <- buildResult{build, buildErr}
	}()
	select {
	case res := <-done:
		if res.err == nil {
			t.Fatal("manifest build succeeded while a foreign fence held the project root")
		}
		var refusal *db.PublicationFenceRefusalError
		if !errors.As(res.err, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeHeld {
			t.Fatalf("capture did not report the held writer fence: %v", res.err)
		}
		// The FIFO standing in for pyproject.toml must have no reader: a
		// non-blocking writer open fails exactly when nothing holds the
		// read end, proving discovery never read the manifest unowned.
		if w, openErr := os.OpenFile(fifo, os.O_WRONLY|syscall.O_NONBLOCK, 0); openErr == nil {
			w.Close()
			t.Fatal("discovery read pyproject.toml before the capture hold was registered; original bytes left the tree unowned")
		}
		if res.build.manifest.Publication != nil {
			t.Fatalf("refused build produced publication evidence %+v; failed captures must not mint proofs", res.build.manifest.Publication)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("manifest build blocked reading pyproject.toml before registering its capture hold")
	}
}

// TestSourceManifestRefusesHeldExternalRootBeforeReadingItsContent pins the
// dynamic adoption ordering: a derived sibling root whose fence is already
// held must be refused at registration, BEFORE any of its contents is read.
// The external root's only file is a dangling out-of-tree symlink — if the
// capture read the root's contents first, the failure would be the symlink
// snapshot error instead of the fence refusal.
func TestSourceManifestRefusesHeldExternalRootBeforeReadingItsContent(t *testing.T) {
	database := publicationTestDB(t)
	parent := t.TempDir()
	project := filepath.Join(parent, "project")
	external := filepath.Join(parent, "extlib")
	for _, dir := range []string{project, external} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	writePublicationTree(t, project, map[string]string{
		"main.py":        "print('ok')\n",
		"pyproject.toml": "[tool.uv.sources]\nextlib = { path = \"../extlib\", editable = true }\n",
	})
	if err := os.Symlink("/nonexistent/custody/poison.bin", filepath.Join(external, "weights.bin")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	prepareSourceFenceControl(t, external)
	establishSourceWriterFence(t, database, external)

	_, tmpPaths, buildErr := BuildSourceManifestForInputsAndCommands(context.Background(), database, project, nil, nil)
	removeFiles(tmpPaths)
	if buildErr == nil {
		t.Fatal("manifest build adopted a derived root whose fence was already held")
	}
	var refusal *db.PublicationFenceRefusalError
	if !errors.As(buildErr, &refusal) || refusal.Refusal.Code != db.PublicationRefusalScopeHeld {
		t.Fatalf("external origin was read instead of refusing its writer fence: %v", buildErr)
	}
}

// A writer fence remains held throughout the original reader's lifetime and
// becomes ready only after that reader seals and explicitly closes its hold.
func TestSourceManifestHoldsOriginalReaderUntilItCompletes(t *testing.T) {
	database := publicationTestDB(t)
	project := t.TempDir()
	fifo := filepath.Join(project, "pyproject.toml")
	mustFifo(t, fifo)
	writePublicationTree(t, project, map[string]string{"main.py": "print('ok')\n"})
	prepareSourceFenceControl(t, project)

	type buildResult struct {
		manifest SourceManifest
		err      error
	}
	done := make(chan buildResult, 1)
	go func() {
		manifest, tmpPaths, buildErr := BuildSourceManifest(context.Background(), database, project)
		removeFiles(tmpPaths)
		done <- buildResult{manifest, buildErr}
	}()

	// Wait until the discovery reader holds the FIFO open: from that moment
	// the build is strictly inside its capture holds. The writer handle stays
	// open so the reader stays blocked while the hold is probed.
	deadline := time.Now().Add(10 * time.Second)
	var writer *os.File
	for time.Now().Before(deadline) {
		select {
		case res := <-done:
			t.Fatalf("manifest build finished without ever reading pyproject.toml under its hold: %+v err=%v", res.manifest, res.err)
		default:
		}
		w, err := os.OpenFile(fifo, os.O_WRONLY|syscall.O_NONBLOCK, 0)
		if err == nil {
			writer = w
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if writer == nil {
		t.Fatal("discovery never opened pyproject.toml under the capture hold")
	}

	fence := establishSourceWriterFence(t, database, project)
	observed, err := db.PublicationFenceStatus(t.Context(), database, fence.Token)
	if err != nil || observed.State != db.PublicationFenceStateHeld {
		t.Fatalf("writer became ready while the original reader was blocked: %+v %v", observed, err)
	}

	// Release the reader with a real manifest; the build then completes,
	// seals the complete set, and closes.
	if _, err := writer.Write([]byte("[project]\nname = 'held'\n")); err != nil {
		t.Fatalf("write manifest to reader: %v", err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("close fifo writer: %v", err)
	}

	select {
	case res := <-done:
		if res.err != nil {
			t.Fatalf("manifest build: %v", res.err)
		}
		if res.manifest.Publication == nil || !res.manifest.Publication.OriginsKnown || len(res.manifest.Publication.Captures) == 0 {
			t.Fatalf("manifest publication = %+v, want the sealed complete capture", res.manifest.Publication)
		}
		for _, ref := range res.manifest.Publication.Captures {
			if ref.Token == "" {
				t.Fatalf("sealed capture carried an empty origin proof: %+v", res.manifest.Publication.Captures)
			}
		}
		observed, err := db.PublicationFenceStatus(t.Context(), database, fence.Token)
		if err != nil || observed.State != db.PublicationFenceStateReady {
			t.Fatalf("writer did not become ready after the final original read: %+v %v", observed, err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("manifest build did not complete after the blocked original read was released")
	}
}

// TestSourceManifestCapturesCompleteMultiOriginSet pins the complete
// multi-origin capture: declared siblings, derived uv path roots, and
// external overlay targets each contribute a distinct sealed proof, and the
// custody metadata never churns the source identity — a second capture of the
// same tree reproduces every root hash, R2 key, and manifest hash exactly
// while minting fresh proofs.
func TestSourceManifestCapturesCompleteMultiOriginSet(t *testing.T) {
	database := publicationTestDB(t)
	parent := t.TempDir()
	project := filepath.Join(parent, "project")
	sibling := filepath.Join(parent, "research-expkit")
	external := t.TempDir()
	for _, dir := range []string{project, sibling} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	writePublicationTree(t, project, map[string]string{
		".weft.toml":     "[sync]\nsibling_roots = [\"../research-expkit\"]\n",
		"pyproject.toml": "[tool.uv.sources]\nresearch-expkit = { path = \"../research-expkit\", editable = true }\n",
		"main.py":        "print('ok')\n",
	})
	writePublicationTree(t, sibling, map[string]string{"pkg.py": "value = 1\n"})
	writePublicationTree(t, external, map[string]string{"shared/calib.db": "C"})
	if err := os.Symlink(external, filepath.Join(project, "link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	tokensOf := func(publication *db.PublicationAdmissionMetadata) map[string]struct{} {
		t.Helper()
		if publication == nil || !publication.OriginsKnown || len(publication.Captures) == 0 {
			t.Fatalf("publication = %+v, want sealed complete provenance", publication)
		}
		tokens := make(map[string]struct{}, len(publication.Captures))
		for _, ref := range publication.Captures {
			if ref.Token == "" {
				t.Fatalf("sealed capture carried an empty origin proof: %+v", publication.Captures)
			}
			tokens[ref.Token] = struct{}{}
		}
		return tokens
	}

	manifest, tmpPaths, err := BuildSourceManifestForInputsAndCommands(context.Background(), database, project, []string{"local:link/shared/calib.db"}, nil)
	if err != nil {
		t.Fatalf("BuildSourceManifestForInputsAndCommands: %v", err)
	}
	defer removeFiles(tmpPaths)
	if len(manifest.Roots) != 2 {
		t.Fatalf("roots = %d, want the project plus the sibling root", len(manifest.Roots))
	}
	firstTokens := tokensOf(manifest.Publication)
	if len(firstTokens) < 3 {
		t.Fatalf("sealed proofs = %d, want the project, sibling, and external overlay origins", len(firstTokens))
	}

	second, secondPaths, err := BuildSourceManifestForInputsAndCommands(context.Background(), database, project, []string{"local:link/shared/calib.db"}, nil)
	if err != nil {
		t.Fatalf("second BuildSourceManifestForInputsAndCommands: %v", err)
	}
	defer removeFiles(secondPaths)
	if second.Hash != manifest.Hash {
		t.Fatalf("manifest hash changed between captures of the same tree: %s != %s", second.Hash, manifest.Hash)
	}
	for i, root := range manifest.Roots {
		reused := second.Roots[i]
		if reused.Hash != root.Hash || reused.R2Key != root.R2Key || reused.SizeBytes != root.SizeBytes {
			t.Fatalf("root %d identity changed under custody metadata: %+v != %+v", i, reused, root)
		}
	}
	secondTokens := tokensOf(second.Publication)
	for token := range secondTokens {
		if _, sealed := firstTokens[token]; sealed {
			t.Fatalf("second capture reused sealed proof %q; each capture mints its own evidence", token)
		}
	}
}
