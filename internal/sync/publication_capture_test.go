package sync

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// mustCanonicalRoot returns the canonical physical root the publication
// helpers must derive for dir, so tests assert physical identity rather than
// repeating the helper's own logic.
func mustCanonicalRoot(t *testing.T, dir string) string {
	t.Helper()
	canonical, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatalf("canonicalize %s: %v", dir, err)
	}
	return canonical
}

// TestPublicationOriginsCarryCanonicalPhysicalRoots pins original-origin
// custody at the scope layer: every resolved origin names the canonical
// physical root it was inspected against — never just the basename — so a
// fence, a sealed capture, and a later admission bind the same tree. Symlink
// aliases collapse to one physical root, and two scopes that merely share a
// basename stay distinct roots.
func TestPublicationOriginsCarryCanonicalPhysicalRoots(t *testing.T) {
	t.Run("directory origin keeps its physical root", func(t *testing.T) {
		dir := t.TempDir()
		writePublicationTree(t, dir, map[string]string{"main.py": "M"})
		origin, err := PublicationOriginForDir(dir)
		if err != nil {
			t.Fatalf("PublicationOriginForDir: %v", err)
		}
		if origin.Root != mustCanonicalRoot(t, dir) {
			t.Fatalf("origin root = %q, want canonical %q", origin.Root, mustCanonicalRoot(t, dir))
		}
	})

	t.Run("symlink aliases collapse to one physical root", func(t *testing.T) {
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
		if viaReal.Root != viaAlias.Root {
			t.Fatalf("alias root %q does not collapse to physical root %q", viaAlias.Root, viaReal.Root)
		}
	})

	t.Run("same basename in different directories stays distinct", func(t *testing.T) {
		left := filepath.Join(t.TempDir(), "nest")
		right := filepath.Join(t.TempDir(), "other", "nest")
		for _, dir := range []string{left, right} {
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatalf("mkdir %s: %v", dir, err)
			}
			writePublicationTree(t, dir, map[string]string{"x.txt": "X"})
		}
		leftOrigin, err := PublicationOriginForDir(left)
		if err != nil {
			t.Fatalf("PublicationOriginForDir(left): %v", err)
		}
		rightOrigin, err := PublicationOriginForDir(right)
		if err != nil {
			t.Fatalf("PublicationOriginForDir(right): %v", err)
		}
		if leftOrigin.Root == rightOrigin.Root {
			t.Fatalf("distinct physical trees collapsed to one root %q", leftOrigin.Root)
		}
	})

}

// TestSourceCaptureSealsCanonicalOriginProofs runs a real snapshot and
// manifest capture through the caller-owned store: after the last original
// read, the capture holds must seal into distinct durable origin proofs that
// declare complete provenance, including the supplemental external overlay
// origin.
func TestSourceCaptureSealsCanonicalOriginProofs(t *testing.T) {
	database := publicationTestDB(t)
	project := t.TempDir()
	writePublicationTree(t, project, map[string]string{"train.py": "print('train')\n"})
	external := t.TempDir()
	writePublicationTree(t, external, map[string]string{"shared/calib.db": "C"})
	// The declared local: input reaches the external tree through an in-tree
	// symlink, exactly as production origin discovery resolves it: the
	// overlay target's physical content lives outside the project root, so
	// the external file must be provenanced as its own original origin.
	if err := os.Symlink(external, filepath.Join(project, "link")); err != nil {
		t.Fatalf("symlink: %v", err)
	}

	snapshot, err := BuildSourceSnapshot(context.Background(), database, project, []string{"local:link/shared/calib.db"})
	if err != nil {
		t.Fatalf("BuildSourceSnapshot: %v", err)
	}
	defer snapshot.Cleanup()
	if snapshot.Publication == nil {
		t.Fatal("snapshot carried no publication provenance; the capture was never sealed")
	}
	if !snapshot.Publication.OriginsKnown {
		t.Fatal("sealed snapshot capture did not declare complete origins")
	}
	if len(snapshot.Publication.Captures) < 2 {
		t.Fatalf("captures = %d, want the project origin plus the external overlay origin", len(snapshot.Publication.Captures))
	}
	seen := make(map[string]struct{}, len(snapshot.Publication.Captures))
	for _, ref := range snapshot.Publication.Captures {
		if ref.Token == "" {
			t.Fatal("sealed capture carried an empty origin proof")
		}
		if _, dup := seen[ref.Token]; dup {
			t.Fatalf("sealed capture token %q was minted twice", ref.Token)
		}
		seen[ref.Token] = struct{}{}
	}
	if _, err := os.Stat(filepath.Join(snapshot.Dir, "link", "shared", "calib.db")); err != nil {
		t.Fatalf("captured tree lost the external overlay: %v", err)
	}

	manifest, tmpPaths, err := BuildSourceManifest(context.Background(), database, project)
	if err != nil {
		t.Fatalf("BuildSourceManifest: %v", err)
	}
	removeFiles(tmpPaths)
	if manifest.Publication == nil || !manifest.Publication.OriginsKnown || len(manifest.Publication.Captures) == 0 {
		t.Fatalf("manifest publication = %+v, want sealed complete provenance", manifest.Publication)
	}
}

// TestSourceManifestPublicationDoesNotChurnIdentity pins that custody
// metadata is protocol evidence, not source identity: stripping it and
// re-hashing the roots reproduces the manifest hash exactly, so carrying
// origin proofs can never change a source-input hash or R2 pin.
func TestSourceManifestPublicationDoesNotChurnIdentity(t *testing.T) {
	database := publicationTestDB(t)
	project := t.TempDir()
	writePublicationTree(t, project, map[string]string{"train.py": "print('train')\n"})

	manifest, tmpPaths, err := BuildSourceManifest(context.Background(), database, project)
	if err != nil {
		t.Fatalf("BuildSourceManifest: %v", err)
	}
	removeFiles(tmpPaths)
	if manifest.Publication == nil {
		t.Fatal("manifest capture was never sealed")
	}
	stripped := manifest
	stripped.Publication = nil
	hash, err := manifestHash(stripped.Roots)
	if err != nil {
		t.Fatalf("rehash stripped manifest: %v", err)
	}
	if hash != manifest.Hash {
		t.Fatalf("publication metadata changed the manifest hash: %s != %s", hash, manifest.Hash)
	}
}

// TestCaptureCompletionSealsBeforeReleaseAndFailsClosed pins the completion
// order on the capture path: a completed capture releases ownership only
// after sealing (the matching scope is free again and every sealed proof is
// distinct), while a failed capture body releases without sealing — an
// incomplete capture mints no origin proof.
func TestCaptureCompletionSealsBeforeReleaseAndFailsClosed(t *testing.T) {
	database := publicationTestDB(t)
	dir := t.TempDir()
	writePublicationTree(t, dir, map[string]string{"a.txt": "A"})
	origin, err := PublicationOriginForDir(dir)
	if err != nil {
		t.Fatalf("PublicationOriginForDir: %v", err)
	}

	refs, err := withPublicationUseCaptures(context.Background(), database, nil, []PublicationOrigin{origin}, func() error { return nil })
	if err != nil {
		t.Fatalf("capture: %v", err)
	}
	if len(refs) != 1 || refs[0].Token == "" {
		t.Fatalf("refs = %+v, want one sealed origin proof", refs)
	}
	if _, err := BeginPublicationUses(context.Background(), database, PublicationUseKindCapture, nil, []PublicationOrigin{origin}); err != nil {
		t.Fatalf("completed capture still held the origin: %v", err)
	}

	failure := errors.New("capture body failed")
	failedRefs, err := withPublicationUseCaptures(context.Background(), database, nil, []PublicationOrigin{origin}, func() error { return failure })
	if !errors.Is(err, failure) {
		t.Fatalf("failed capture error = %v, want the body failure", err)
	}
	if len(failedRefs) != 0 {
		t.Fatalf("failed capture sealed %+v; an incomplete capture must mint no origin proof", failedRefs)
	}
	if _, err := BeginPublicationUses(context.Background(), database, PublicationUseKindCapture, nil, []PublicationOrigin{origin}); err != nil {
		t.Fatalf("failed capture did not release ownership: %v", err)
	}
}

// Concurrent readers of one original tree retain independent durable proofs.
// A writer fence, not another reader, prevents new matching captures.
func TestConcurrentCapturesSealDistinctProofsOfOneOrigin(t *testing.T) {
	database := publicationTestDB(t)
	dir := t.TempDir()
	writePublicationTree(t, dir, map[string]string{"train.py": "print('train')\n"})
	origins := mustOriginsForTest(t, dir)

	const racers = 4
	var wg sync.WaitGroup
	results := make([][]db.PublicationCaptureRef, racers)
	errs := make([]error, racers)
	wg.Add(racers)
	for i := range racers {
		go func(slot int) {
			defer wg.Done()
			refs, err := withPublicationUseCaptures(context.Background(), database, nil, origins, func() error { return nil })
			results[slot], errs[slot] = refs, err
		}(i)
	}
	wg.Wait()
	tokens := make(map[string]struct{})
	for slot := range racers {
		if errs[slot] != nil {
			t.Fatalf("racing capture %d failed: %v", slot, errs[slot])
		}
		if len(results[slot]) != 1 || results[slot][0].Token == "" {
			t.Fatalf("racing capture %d sealed %+v, want one origin proof", slot, results[slot])
		}
		tokens[results[slot][0].Token] = struct{}{}
	}
	if len(tokens) != racers {
		t.Fatalf("concurrent captures minted %d distinct proofs, want %d", len(tokens), racers)
	}
}

func TestAdmittedSourceEstimatesKeepOwningJobIdentity(t *testing.T) {
	ctx := t.Context()
	database := publicationTestDB(t)
	root := mustCanonicalRoot(t, t.TempDir())
	sibling := mustCanonicalRoot(t, t.TempDir())
	child := filepath.Join(root, "child")
	if err := os.MkdirAll(filepath.Join(root, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(child, 0o755); err != nil {
		t.Fatal(err)
	}
	for path, body := range map[string]string{
		filepath.Join(child, "input.txt"):   "child-source",
		filepath.Join(sibling, "input.txt"): "sibling-source",
	} {
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(path, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	capture := func(origin, file string) db.PublicationCaptureRef {
		lease, err := db.BeginPublicationUse(ctx, database, db.PublicationUseRequest{
			ProjectRoot: origin, Kind: db.PublicationUseKindCapture,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := os.ReadFile(filepath.Join(origin, file)); err != nil {
			t.Fatal(err)
		}
		ref, err := lease.SealCapture(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := lease.Close(); err != nil {
			t.Fatal(err)
		}
		return ref
	}
	ident := db.PrepareSubmissionIdentity(root, db.SubmissionIdentity{
		Project: filepath.Base(root),
		Publication: &db.PublicationAdmissionMetadata{OriginsKnown: true, Captures: []db.PublicationCaptureRef{
			capture(root, "child/input.txt"), capture(sibling, "input.txt"),
		}},
	})
	var jobID int64
	if err := db.RunWriteTxContext(ctx, database, "admit source consumer", func(tx *sql.Tx) error {
		var err error
		jobID, err = db.RecordQueuedWithIdentityTx(tx, "", root, "echo source", "", "", ident)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, readRoot, fenceRoot, path, body string
	}{
		{"child", child, root, "child/input.txt", "child-source"},
		{"sibling", sibling, sibling, "input.txt", "sibling-source"},
	} {
		t.Run(test.name, func(t *testing.T) {
			digest := sha256.Sum256([]byte(test.body))
			fence, err := db.EstablishPublicationFence(ctx, database, db.PublicationFenceRequest{
				Key: test.name, ProjectRoot: test.fenceRoot, Paths: []string{test.path},
				Change: []db.PublicationPathChange{{Path: test.path, Base: &db.PublicationFileVector{
					SHA256: hex.EncodeToString(digest[:]), Mode: "0644",
				}}},
				Holder: "holder", Owner: "owner", AuthorizedBy: "test",
			})
			if err != nil {
				t.Fatal(err)
			}
			size, _, err := EstimateCloudSourceTarballBytesWithInputs(ctx, database, test.readRoot, nil, []int64{jobID})
			if err != nil || size != int64(len(test.body)) {
				t.Fatalf("accepted source estimate = %d, %v; want %d bytes", size, err, len(test.body))
			}
			status, err := db.PublicationFenceStatus(ctx, database, fence.Token)
			if err != nil {
				t.Fatal(err)
			}
			if len(status.Observations.Read) != 0 {
				t.Fatalf("synchronous source estimate retained reader custody: %+v", status.Observations.Read)
			}
		})
	}
}

func mustOriginsForTest(t *testing.T, dir string) []PublicationOrigin {
	t.Helper()
	origin, err := PublicationOriginForDir(dir)
	if err != nil {
		t.Fatalf("PublicationOriginForDir: %v", err)
	}
	return []PublicationOrigin{origin}
}
