package sync

import (
	"context"
	"os"
	"path/filepath"
	"slices"
	"testing"
)

// symlinkedProject builds <base>/agent-tools/proj with a few source files and
// a relative alias <base>/proj -> agent-tools/proj, the shape a project leaves
// behind when it moves and its old path is kept as a link.
func symlinkedProject(t *testing.T) (real, alias string) {
	t.Helper()
	base := t.TempDir()
	real = filepath.Join(base, "agent-tools", "proj")
	for name, body := range map[string]string{
		"main.py":    "print(1)\n",
		"pkg/mod.py": "X = 1\n",
	} {
		full := filepath.Join(real, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	alias = filepath.Join(base, "proj")
	if err := os.Symlink(filepath.Join("agent-tools", "proj"), alias); err != nil {
		t.Fatal(err)
	}
	return real, alias
}

// TestCreateSourceTarballDescendsSymlinkedRoot is the wb184 regression: a
// project reached through a symlinked alias snapshotted as the link alone,
// so the host materialized a dangling workdir.
func TestCreateSourceTarballDescendsSymlinkedRoot(t *testing.T) {
	_, alias := symlinkedProject(t)

	path, _, err := CreateSourceTarball(alias)
	if err != nil {
		t.Fatal(err)
	}
	defer os.Remove(path)

	names := tarballEntryNames(t, path)
	for _, want := range []string{"main.py", "pkg/mod.py"} {
		if !slices.Contains(names, want) {
			t.Errorf("%s missing from snapshot of a symlinked root: %v", want, names)
		}
	}
}

func TestSourceManifestThroughAliasMatchesCanonicalRoot(t *testing.T) {
	real, alias := symlinkedProject(t)

	viaAlias, aliasTars, err := BuildSourceManifest(context.Background(), publicationTestDB(t), alias)
	if err != nil {
		t.Fatal(err)
	}
	defer removeFiles(aliasTars)
	viaReal, realTars, err := BuildSourceManifest(context.Background(), publicationTestDB(t), real)
	if err != nil {
		t.Fatal(err)
	}
	defer removeFiles(realTars)

	aliasRoot, realRoot := viaAlias.Roots[0], viaReal.Roots[0]
	if aliasRoot.LocalPath != alias {
		t.Errorf("recorded root = %s, want the path as given (%s)", aliasRoot.LocalPath, alias)
	}
	if aliasRoot.Hash != realRoot.Hash {
		t.Errorf("snapshot through alias hash = %s, want canonical root's %s", aliasRoot.Hash, realRoot.Hash)
	}
	if aliasRoot.SizeBytes == 0 || aliasRoot.SizeBytes != realRoot.SizeBytes {
		t.Errorf("size through alias = %d, want canonical root's %d", aliasRoot.SizeBytes, realRoot.SizeBytes)
	}
}

func TestInspectSnapshotDescendsSymlinkedRoot(t *testing.T) {
	real, alias := symlinkedProject(t)

	database := publicationTestDB(t)
	viaAlias, err := InspectSnapshot(context.Background(), database, alias, 10, 10)
	if err != nil {
		t.Fatal(err)
	}
	viaReal, err := InspectSnapshot(context.Background(), database, real, 10, 10)
	if err != nil {
		t.Fatal(err)
	}
	if viaAlias.FileCount != 2 || viaAlias.FileCount != viaReal.FileCount {
		t.Errorf("file count through alias = %d, canonical = %d, want 2", viaAlias.FileCount, viaReal.FileCount)
	}
	if viaAlias.TotalBytes != viaReal.TotalBytes {
		t.Errorf("bytes through alias = %d, canonical = %d", viaAlias.TotalBytes, viaReal.TotalBytes)
	}
}
