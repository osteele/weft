package sync

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

type captureBoundaryStore struct {
	*countingSourceStore
	once      sync.Once
	before    func() error
	beforeErr error
	probeErr  error
}

func (store *captureBoundaryStore) ObjectExists(ctx context.Context, key string) (bool, error) {
	store.once.Do(func() {
		if store.before != nil {
			store.beforeErr = store.before()
		}
	})
	if store.beforeErr != nil {
		return false, store.beforeErr
	}
	if store.probeErr != nil {
		return false, store.probeErr
	}
	return store.countingSourceStore.ObjectExists(ctx, key)
}

func TestUploadSourceUsesCapturedClosureAfterLiveMutation(t *testing.T) {
	parent := t.TempDir()
	app := filepath.Join(parent, "app")
	dep := filepath.Join(parent, "dep")
	external := filepath.Join(parent, "external")
	write := func(filename string, content []byte) {
		t.Helper()
		if err := os.MkdirAll(filepath.Dir(filename), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filename, content, 0644); err != nil {
			t.Fatal(err)
		}
	}
	write(filepath.Join(app, ".weft.toml"), []byte("[sync]\nsibling_roots = [\"../dep\"]\n"))
	write(filepath.Join(app, ".gitignore"), []byte("data/\n"))
	wantSmall := map[string]map[string]string{
		"app": {"main.py": "primary-before", "vendored/small.py": "external-before"},
		"dep": {"package.py": "sibling-before"},
	}
	write(filepath.Join(app, "main.py"), []byte(wantSmall["app"]["main.py"]))
	write(filepath.Join(dep, "package.py"), []byte(wantSmall["dep"]["package.py"]))
	write(filepath.Join(external, "small.py"), []byte(wantSmall["app"]["vendored/small.py"]))
	write(filepath.Join(app, ".env"), []byte("WITHHELD=primary-fixture"))
	write(filepath.Join(external, ".env"), []byte("WITHHELD=external-fixture"))
	wantBlobs := map[string]map[string][]byte{
		"app": {
			"large.bin":             bytes.Repeat([]byte{'p'}, int(LargeSourceBlobThresholdBytes)+1),
			"data/overlay.bin":      bytes.Repeat([]byte{'o'}, int(LargeSourceBlobThresholdBytes)+1),
			"vendored/external.bin": bytes.Repeat([]byte{'e'}, int(LargeSourceBlobThresholdBytes)+1),
		},
		"dep": {"large.bin": bytes.Repeat([]byte{'d'}, int(LargeSourceBlobThresholdBytes)+1)},
	}
	write(filepath.Join(app, "large.bin"), wantBlobs["app"]["large.bin"])
	write(filepath.Join(app, "data", "overlay.bin"), wantBlobs["app"]["data/overlay.bin"])
	write(filepath.Join(dep, "large.bin"), wantBlobs["dep"]["large.bin"])
	write(filepath.Join(external, "external.bin"), wantBlobs["app"]["vendored/external.bin"])
	if err := os.Symlink(external, filepath.Join(app, "vendored")); err != nil {
		t.Fatal(err)
	}
	mutated := false
	store := &captureBoundaryStore{countingSourceStore: newCountingSourceStore(), before: func() error {
		for _, filename := range []string{
			filepath.Join(app, "main.py"), filepath.Join(dep, "package.py"), filepath.Join(external, "small.py"),
			filepath.Join(app, "large.bin"), filepath.Join(app, "data", "overlay.bin"),
			filepath.Join(dep, "large.bin"), filepath.Join(external, "external.bin"),
		} {
			if err := os.WriteFile(filename, []byte("live-after-capture"), 0644); err != nil {
				return err
			}
		}
		mutated = true
		return nil
	}}
	inputs := []string{"local:data/overlay.bin"}
	result, err := uploadSourceRootsToR2(context.Background(), publicationTestDB(t), nil, store, app, inputs, nil, nil, true)
	if err != nil {
		t.Fatal(err)
	}
	if !mutated {
		t.Fatal("live mutation instrument did not run")
	}
	seenRoots := make(map[string]bool)
	for _, root := range result.Manifest.Roots {
		if _, expected := wantSmall[root.MountBasename]; !expected || seenRoots[root.MountBasename] {
			t.Fatalf("unexpected or duplicate captured root %s", root.MountBasename)
		}
		seenRoots[root.MountBasename] = true
		contents := capturedArchiveContents(t, store.objects[root.R2Key])
		for name, want := range wantSmall[root.MountBasename] {
			if string(contents[name]) != want {
				t.Fatalf("%s/%s executed bytes = %q, want captured %q", root.MountBasename, name, contents[name], want)
			}
		}
		for _, name := range []string{".env", "vendored/.env"} {
			if _, leaked := contents[name]; leaked {
				t.Fatalf("withheld source %s/%s was uploaded", root.MountBasename, name)
			}
		}
		seen := make(map[string]bool)
		for _, blob := range root.Blobs {
			want, ok := wantBlobs[root.MountBasename][blob.RelPath]
			if !ok {
				t.Fatalf("unexpected blob %s/%s", root.MountBasename, blob.RelPath)
			}
			sum := sha256.Sum256(want)
			if blob.SHA256 != hex.EncodeToString(sum[:]) || !bytes.Equal(store.objects[blob.R2Key], want) {
				t.Fatalf("%s/%s blob identity or uploaded bytes changed after capture", root.MountBasename, blob.RelPath)
			}
			if _, duplicated := contents[blob.RelPath]; duplicated {
				t.Fatalf("diverted blob %s remained in residual archive", blob.RelPath)
			}
			seen[blob.RelPath] = true
		}
		for name := range wantBlobs[root.MountBasename] {
			if !seen[name] {
				t.Fatalf("captured blob %s/%s missing from manifest", root.MountBasename, name)
			}
		}
	}
	for name := range wantSmall {
		if !seenRoots[name] {
			t.Fatalf("captured source root %s missing from manifest", name)
		}
	}
	assertCaptureParentClean(t, parent, "app", "dep", "external")
	live, tarPaths, err := BuildCloudSourceManifestForInputsAndCommands(context.Background(), publicationTestDB(t), app, inputs, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer removeFiles(tarPaths)
	if live.Hash == result.Manifest.Hash {
		t.Fatal("changed live source retained the captured manifest identity")
	}
}

func TestSourceCaptureCleanupAcrossUploadOutcomes(t *testing.T) {
	for _, outcome := range []string{"uploaded", "receipt-hit", "probe-failed"} {
		t.Run(outcome, func(t *testing.T) {
			parent := t.TempDir()
			app := filepath.Join(parent, "app")
			if err := os.Mkdir(app, 0755); err != nil {
				t.Fatal(err)
			}
			writeSparseTestFile(t, filepath.Join(app, "large.bin"), LargeSourceBlobThresholdBytes)
			store := &captureBoundaryStore{countingSourceStore: newCountingSourceStore()}
			database := publicationTestDB(t)
			if outcome == "receipt-hit" {
				if _, err := uploadSourceRootsToR2(context.Background(), database, nil, store, app, nil, nil, nil, true); err != nil {
					t.Fatal(err)
				}
			}
			probeErr := errors.New("source store unavailable")
			if outcome == "probe-failed" {
				store.probeErr = probeErr
			}
			result, err := uploadSourceRootsToR2(context.Background(), database, nil, store, app, nil, nil, nil, true)
			if outcome == "probe-failed" {
				if !errors.Is(err, probeErr) {
					t.Fatalf("upload error = %v, want probe failure", err)
				}
			} else if err != nil {
				t.Fatal(err)
			} else if result.Stats.ReceiptHit != (outcome == "receipt-hit") {
				t.Fatalf("receipt-hit = %v for %s", result.Stats.ReceiptHit, outcome)
			}
			assertCaptureParentClean(t, parent, "app")
		})
	}
}

func capturedArchiveContents(t *testing.T, compressed []byte) map[string][]byte {
	t.Helper()
	gz, err := gzip.NewReader(bytes.NewReader(compressed))
	if err != nil {
		t.Fatal(err)
	}
	defer gz.Close()
	tr := tar.NewReader(gz)
	contents := make(map[string][]byte)
	for {
		header, err := tr.Next()
		if err == io.EOF {
			return contents
		}
		if err != nil {
			t.Fatal(err)
		}
		if header.Typeflag == tar.TypeReg {
			contents[header.Name], err = io.ReadAll(tr)
			if err != nil {
				t.Fatal(err)
			}
		}
	}
}

func assertCaptureParentClean(t *testing.T, parent string, names ...string) {
	t.Helper()
	want := make(map[string]bool, len(names))
	for _, name := range names {
		want[name] = true
	}
	entries, err := os.ReadDir(parent)
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range entries {
		if !want[entry.Name()] {
			t.Fatalf("source capture retained private staging path %s", filepath.Join(parent, entry.Name()))
		}
	}
}

func TestCapturePreservesCanonicalIdentityAndExternalBlobPolicy(t *testing.T) {
	for _, kind := range []string{"plain", "hf-only", "local-overlay"} {
		t.Run(kind, func(t *testing.T) {
			parent := t.TempDir()
			app := filepath.Join(parent, "app")
			external := filepath.Join(parent, "external")
			for _, dir := range []string{app, external} {
				if err := os.Mkdir(dir, 0755); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.WriteFile(filepath.Join(app, "readonly.txt"), []byte("before"), 0444); err != nil {
				t.Fatal(err)
			}
			userData := filepath.Join(app, ".weft-source-stage-userdata")
			if err := os.Mkdir(userData, 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(userData, "keep.txt"), []byte("ordinary selected source\n"), 0644); err != nil {
				t.Fatal(err)
			}
			writeSparseTestFile(t, filepath.Join(app, "large.bin"), LargeSourceBlobThresholdBytes)
			writeSparseTestFile(t, filepath.Join(external, "large.bin"), LargeSourceBlobThresholdBytes)
			if err := os.Symlink(external, filepath.Join(app, "vendored")); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(app, ".gitignore"), []byte("data/\n"), 0644); err != nil {
				t.Fatal(err)
			}
			if err := os.Mkdir(filepath.Join(app, "data"), 0755); err != nil {
				t.Fatal(err)
			}
			overlay := filepath.Join(app, "data", "input.py")
			if err := os.WriteFile(overlay, []byte("overlay"), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(app, 0555); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.Chmod(app, 0755) })
			var inputs []string
			omitted := map[string]struct{}{"large.bin": {}}
			referenceDir := app
			excludes := sourceExcludes(app)
			if kind == "hf-only" {
				inputs = []string{"hf:fixture/model"}
			}
			if kind == "local-overlay" {
				inputs = []string{"local:data/input.py"}
				// Reference the established tar/extract/CopyPath semantics,
				// independently of capture's mode and diversion bookkeeping.
				base, _, err := createSourceTarball(app, excludes, nil, nil, 0)
				if err != nil {
					t.Fatal(err)
				}
				defer os.Remove(base)
				referenceDir = t.TempDir()
				if err := ExtractTarball(base, referenceDir); err != nil {
					t.Fatal(err)
				}
				if err := CopyPath(overlay, filepath.Join(referenceDir, "data", "input.py")); err != nil {
					t.Fatal(err)
				}
				excludes = nil
				omitted["vendored/large.bin"] = struct{}{}
			}
			referenceTar, wantHash, err := createSourceTarball(referenceDir, excludes, inputs, omitted, MaxSourceTarballBytes)
			if err != nil {
				t.Fatal(err)
			}
			defer os.Remove(referenceTar)
			manifest, tarPaths, err := BuildCloudSourceManifestForInputsAndCommands(context.Background(), publicationTestDB(t), app, inputs, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer removeFiles(tarPaths)
			if len(manifest.Roots) != 1 || manifest.Roots[0].Hash != wantHash {
				t.Fatalf("canonical source identity changed for %s: %+v; want %s", kind, manifest.Roots, wantHash)
			}
			seen := make(map[string]bool)
			for _, blob := range manifest.Roots[0].Blobs {
				if _, expected := omitted[blob.RelPath]; !expected {
					t.Fatalf("capture changed external-file blob eligibility: %s", blob.RelPath)
				}
				seen[blob.RelPath] = true
			}
			for name := range omitted {
				if !seen[name] {
					t.Fatalf("expected diverted file %s missing for %s", name, kind)
				}
			}
			assertCaptureParentClean(t, parent, "app", "external")
		})
	}
}

func TestSourceCaptureOmitsForeignCaptureHolders(t *testing.T) {
	for _, kind := range []string{"external-parent", "declared-overlay"} {
		t.Run(kind, func(t *testing.T) {
			parent := t.TempDir()
			app := filepath.Join(parent, "app")
			write := func(path, body string) {
				t.Helper()
				if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, []byte(body), 0644); err != nil {
					t.Fatal(err)
				}
			}
			write(filepath.Join(app, "main.py"), "application\n")
			foreignRoot := app
			rel := "parent"
			var inputs []string
			if kind == "external-parent" {
				write(filepath.Join(app, ".weftignore"), "parent/app/\n")
				write(filepath.Join(parent, "shared.txt"), "selected shared bytes\n")
				if err := os.Symlink("..", filepath.Join(app, rel)); err != nil {
					t.Fatal(err)
				}
			} else {
				rel = "data"
				write(filepath.Join(app, ".gitignore"), "data/\n")
				foreignRoot = filepath.Join(app, rel, "nested-project")
				write(filepath.Join(foreignRoot, "main.py"), "nested project\n")
				write(filepath.Join(app, rel, "shared.txt"), "selected shared bytes\n")
				inputs = []string{"local:data/"}
			}
			// A separate build's private holder is deliberately absent from the
			// current build's ownership list, as with another submitter process.
			foreign, err := newSourceCapture(foreignRoot)
			if err != nil {
				t.Fatal(err)
			}
			defer foreign.cleanup()
			write(filepath.Join(foreign.dir, "private.txt"), "another capture's private bytes\n")
			database := publicationTestDB(t)
			snapshot, err := BuildSourceSnapshot(context.Background(), database, app, inputs)
			if err != nil {
				t.Fatal(err)
			}
			defer snapshot.Cleanup()
			if _, err := os.Lstat(filepath.Join(snapshot.Dir, rel, filepath.Base(foreign.holder))); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("foreign private capture entered selected source (%s): %v", kind, err)
			}
			body, err := os.ReadFile(filepath.Join(snapshot.Dir, rel, "shared.txt"))
			if err != nil || string(body) != "selected shared bytes\n" {
				t.Fatalf("ordinary selected data was lost: %q, %v", body, err)
			}
		})
	}
}
