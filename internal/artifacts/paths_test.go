package artifacts

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/db"
)

// linuxLikeHome sets the default Linux layout, where appdirs.CacheDir() is
// ~/.cache/weft: the parent of the producer snapshot namespace.
func linuxLikeHome(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_DATA_HOME", filepath.Join(home, ".local", "share"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, ".cache"))
	return home
}

func writeProducerSnapshot(t *testing.T, jobID, runID int64, rel, body string) string {
	t.Helper()
	path := expandTildeWithEnv(RemoteOutputSnapshotPath(jobID, runID, rel), nil)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// On a machine that is both client and producer with the Linux layout, the
// whole client cache can be discarded (OS purge or manual clear) without
// touching completion snapshots or manifests, and the client binding then
// reads as an ordinary miss with its lineage intact.
func TestClientCacheClearKeepsProducerSnapshotsOnLinuxLayout(t *testing.T) {
	linuxLikeHome(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "echo hi", "isolation")
	if err != nil {
		t.Fatal(err)
	}
	runID, err := db.CreateAttempt(database, jobID, "", nil, db.StatusCompleted)
	if err != nil {
		t.Fatal(err)
	}
	snapshot := writeProducerSnapshot(t, jobID, runID, "out/result.bin", "producer bytes")
	manifest := expandTildeWithEnv(RemoteManifestPath(jobID), nil)
	if err := WriteManifestFile(manifest, Manifest{JobID: jobID, Artifacts: []ArtifactSpec{{Path: "out/result.bin"}}}); err != nil {
		t.Fatal(err)
	}
	// The client capture is made from the producer's own snapshot, the
	// closest the two roles can be on one machine.
	if err := StoreLocalArtifactForRun(database, jobID, runID, "out/result.bin", snapshot); err != nil {
		t.Fatal(err)
	}
	row, err := db.FindArtifactByRunPath(database, jobID, &runID, "out/result.bin", "")
	if err != nil || row == nil || row.StoredPath == "" {
		t.Fatalf("client capture: %+v, %v", row, err)
	}
	cacheRoot, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(cacheRoot); err != nil {
		t.Fatal(err)
	}
	if got, err := os.ReadFile(snapshot); err != nil || string(got) != "producer bytes" {
		t.Fatalf("producer snapshot lost with the client cache: %q, %v", got, err)
	}
	if _, err := ReadManifestFile(manifest, jobID); err != nil {
		t.Fatalf("producer manifest lost with the client cache: %v", err)
	}
	if err := WithCacheLock(true, func(string) error {
		_, err := ReconcileCacheResidency(database, true, 0)
		return err
	}); err != nil {
		t.Fatal(err)
	}
	after, err := db.FindArtifactByRunPath(database, jobID, &runID, "out/result.bin", "")
	if err != nil || after == nil || after.StoredPath != "" || after.SHA256 != row.SHA256 || after.SizeBytes != row.SizeBytes ||
		after.JobRunID == nil || *after.JobRunID != runID {
		t.Fatalf("lineage after client clear: %+v, %v", after, err)
	}
}

// Overrides that put the client cache inside producer storage, or a client
// root whose location cannot be resolved, are refused rather than guessed.
func TestClientCacheRefusesNestedOrUnresolvableRoots(t *testing.T) {
	for name, setup := range map[string]func(t *testing.T, home string){
		"cache home inside producer storage": func(t *testing.T, home string) {
			t.Setenv("XDG_CACHE_HOME", filepath.Join(home, ".cache", "weft", "artifacts", "nested"))
		},
		"dangling client root symlink": func(t *testing.T, home string) {
			root, err := ArtifactCacheDir()
			if err != nil {
				t.Fatal(err)
			}
			if err := os.MkdirAll(filepath.Dir(root), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(home, "unmounted-volume", "cache"), root); err != nil {
				t.Fatal(err)
			}
		},
	} {
		t.Run(name, func(t *testing.T) {
			home := linuxLikeHome(t)
			snapshot := writeProducerSnapshot(t, 11, 2, "model.pt", "weights")
			setup(t, home)
			source := filepath.Join(t.TempDir(), "model.pt")
			if err := os.WriteFile(source, []byte("client copy"), 0o600); err != nil {
				t.Fatal(err)
			}
			if err := StoreLocalArtifactForRun(nil, 11, 2, "model.pt", source); !errors.Is(err, ErrClientCacheNotIsolated) {
				t.Fatalf("capture accepted: %v", err)
			}
			if got, err := os.ReadFile(snapshot); err != nil || string(got) != "weights" {
				t.Fatalf("producer snapshot changed: %q, %v", got, err)
			}
		})
	}
}
