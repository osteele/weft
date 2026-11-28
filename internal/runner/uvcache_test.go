package runner

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/estimate"
)

// writeInstalledPackage creates a PEP 376 dist-info directory with METADATA
// and a RECORD under sitePackages, materializing each listed file at the
// given size. Only public installed-package metadata is used: no uv cache
// layout appears anywhere in these fixtures.
func writeInstalledPackage(t *testing.T, sitePackages, name, version string, files map[string]int64) int64 {
	t.Helper()
	distInfo := filepath.Join(sitePackages, fmt.Sprintf("%s-%s.dist-info", name, version))
	if err := os.MkdirAll(distInfo, 0o755); err != nil {
		t.Fatalf("mkdir dist-info: %v", err)
	}
	metadata := fmt.Sprintf("Metadata-Version: 2.1\nName: %s\nVersion: %s\n", name, version)
	if err := os.WriteFile(filepath.Join(distInfo, "METADATA"), []byte(metadata), 0o644); err != nil {
		t.Fatalf("write METADATA: %v", err)
	}
	var record strings.Builder
	total := int64(len(metadata))
	for rel, size := range files {
		path := filepath.Join(sitePackages, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", filepath.Dir(rel), err)
		}
		if err := os.WriteFile(path, make([]byte, size), 0o644); err != nil {
			t.Fatalf("write %s: %v", rel, err)
		}
		fmt.Fprintf(&record, "%s,,%d\n", rel, size)
		total += size
	}
	fmt.Fprintf(&record, "%s-%s.dist-info/METADATA,,%d\n", name, version, len(metadata))
	fmt.Fprintf(&record, "%s-%s.dist-info/RECORD,,\n", name, version)
	if err := os.WriteFile(filepath.Join(distInfo, "RECORD"), []byte(record.String()), 0o644); err != nil {
		t.Fatalf("write RECORD: %v", err)
	}
	return total + int64(record.Len())
}

func writeUVLock(t *testing.T, dir string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte("lock content\n"), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}
}

func TestCollectUVManifest_NoLockfile(t *testing.T) {
	dir := t.TempDir()
	m, err := CollectUVManifest(dir, nil)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if m != nil {
		t.Error("expected nil manifest when no uv.lock exists")
	}
}

// The collector must describe the attempt's effective project environment:
// an explicit UV_PROJECT_ENVIRONMENT wins over a workingDir/.venv guess, and
// the agent process's global state is never consulted.
func TestCollectUVManifest_ReadsExplicitProjectEnvironment(t *testing.T) {
	dir := t.TempDir()
	writeUVLock(t, dir)

	// A workingDir/.venv guess would find numpy; the job's effective
	// environment points elsewhere, so numpy must not be reported.
	venvSite := filepath.Join(dir, ".venv", "lib", "python3.12", "site-packages")
	writeInstalledPackage(t, venvSite, "numpy", "1.26.4", map[string]int64{
		"numpy/__init__.py": 1111,
	})

	attemptEnv := filepath.Join(dir, "attempts", "job-7-run-8", ".weft-env", "project-venv")
	attemptSite := filepath.Join(attemptEnv, "lib", "python3.12", "site-packages")
	expectedTorchBytes := writeInstalledPackage(t, attemptSite, "torch", "2.2.1", map[string]int64{
		"torch/__init__.py":      3000,
		"torch/libtorch_cuda.so": 7000,
		"torch/empty-but-listed": 0,
	})

	t.Setenv("UV_PROJECT_ENVIRONMENT", filepath.Join(dir, ".venv"))
	m, err := CollectUVManifest(dir, []string{
		"UV_PROJECT_ENVIRONMENT=" + filepath.Join(dir, ".venv"),
		"UV_PROJECT_ENVIRONMENT=" + attemptEnv,
	})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if m == nil {
		t.Fatal("expected non-nil manifest")
	}

	if len(m.Packages) != 1 {
		t.Fatalf("expected 1 package, got %d: %+v", len(m.Packages), m.Packages)
	}
	torch := m.Packages[0]
	if torch.Name != "torch" || torch.Version != "2.2.1" {
		t.Fatalf("package = %s %s, want torch 2.2.1", torch.Name, torch.Version)
	}
	if torch.InstalledBytes != expectedTorchBytes {
		t.Errorf("torch installed_bytes = %d, want all %d bytes listed in its RECORD", torch.InstalledBytes, expectedTorchBytes)
	}
	// Wheel/download size has no supported public boundary in the installed
	// environment: it stays unknown, never zero and never installed bytes.
	if torch.SizeBytes != nil {
		t.Errorf("torch size_bytes = %v, want unknown (nil)", *torch.SizeBytes)
	}

}

func TestCollectUVManifest_EmptyOverrideMasksInheritedEnvironment(t *testing.T) {
	dir := t.TempDir()
	writeUVLock(t, dir)
	inherited := filepath.Join(t.TempDir(), "inherited-environment")
	t.Setenv("UV_PROJECT_ENVIRONMENT", inherited)
	writeInstalledPackage(t, filepath.Join(inherited, "lib", "python3.12", "site-packages"),
		"wrong-package", "9.0", map[string]int64{"wrong_package/__init__.py": 9000})
	expectedBytes := writeInstalledPackage(t,
		filepath.Join(dir, ".venv", "lib", "python3.12", "site-packages"),
		"numpy", "1.26.4", map[string]int64{"numpy/__init__.py": 1111})

	manifest, err := CollectUVManifest(dir, []string{
		"UV_PROJECT_ENVIRONMENT=" + inherited,
		"UV_PROJECT_ENVIRONMENT=",
	})
	if err != nil {
		t.Fatal(err)
	}
	if manifest == nil || len(manifest.Packages) != 1 {
		t.Fatalf("expected only the installed default-environment package, got %+v", manifest)
	}
	pkg := manifest.Packages[0]
	if pkg.Name != "numpy" || pkg.Version != "1.26.4" || pkg.InstalledBytes != expectedBytes {
		t.Fatalf("empty override leaked inherited package facts: %+v", pkg)
	}
}

// Two effective attempt prefixes must each report their own installed
// package/version/bytes, and the agent's global uv cache must not leak into
// either manifest even when the process environment still names it. The
// trap in the global cache uses only public installed-package metadata: if
// any collection route mistook the shared cache for an environment, its
// packages would appear here.
func TestCollectUVManifest_AttemptPrefixesAreIndependent(t *testing.T) {
	globalCache := t.TempDir()
	writeInstalledPackage(t, globalCache, "whee", "1.0.0", map[string]int64{
		"whee/__init__.py": 4096,
	})
	t.Setenv("UV_CACHE_DIR", globalCache)

	buildAttempt := func(version string, size int64) (string, int64) {
		t.Helper()
		dir := t.TempDir()
		writeUVLock(t, dir)
		site := filepath.Join(dir, ".venv", "lib", "python3.12", "site-packages")
		total := writeInstalledPackage(t, site, "weftprobe", version, map[string]int64{
			"weftprobe/__init__.py": size,
		})
		return dir, total
	}
	attemptA, expectedA := buildAttempt("0.1.0", 1200)
	attemptB, expectedB := buildAttempt("0.2.0", 3400)

	collect := func(dir string) UVManifest {
		t.Helper()
		// Pin the effective environment exactly as the attempt guard would.
		m, err := CollectUVManifest(dir, []string{"UV_PROJECT_ENVIRONMENT=" + filepath.Join(dir, ".venv")})
		if err != nil {
			t.Fatalf("collect manifest for %s: %v", dir, err)
		}
		if m == nil {
			t.Fatalf("expected non-nil manifest for %s", dir)
		}
		return *m
	}

	manifests := map[string]UVManifest{"A": collect(attemptA), "B": collect(attemptB)}
	for name, m := range manifests {
		if len(m.Packages) != 1 {
			t.Fatalf("attempt %s: expected its own single package, got %+v", name, m.Packages)
		}
		if m.Packages[0].Name != "weftprobe" {
			t.Fatalf("attempt %s: package = %s, want weftprobe", name, m.Packages[0].Name)
		}
	}
	if manifests["A"].Packages[0].Version != "0.1.0" || manifests["A"].Packages[0].InstalledBytes != expectedA {
		t.Errorf("attempt A reported %+v, want its 0.1.0 package's %d recorded bytes", manifests["A"].Packages[0], expectedA)
	}
	if manifests["B"].Packages[0].Version != "0.2.0" || manifests["B"].Packages[0].InstalledBytes != expectedB {
		t.Errorf("attempt B reported %+v, want its 0.2.0 package's %d recorded bytes", manifests["B"].Packages[0], expectedB)
	}
}

// Missing environment or unreadable/malformed installed metadata is a
// visible failure, never an empty or zero-byte manifest.
func TestCollectUVManifest_MetadataFailuresAreVisible(t *testing.T) {
	venvEnv := func(dir string) []string {
		return []string{"UV_PROJECT_ENVIRONMENT=" + filepath.Join(dir, ".venv")}
	}
	t.Run("environment without site-packages", func(t *testing.T) {
		dir := t.TempDir()
		writeUVLock(t, dir)
		if _, err := CollectUVManifest(dir, venvEnv(dir)); err == nil {
			t.Fatal("expected an error for a missing project environment")
		}
	})
	t.Run("dist-info without METADATA", func(t *testing.T) {
		dir := t.TempDir()
		writeUVLock(t, dir)
		site := filepath.Join(dir, ".venv", "lib", "python3.12", "site-packages")
		writeInstalledPackage(t, site, "torch", "2.2.1", map[string]int64{"torch/__init__.py": 10})
		if err := os.Remove(filepath.Join(site, "torch-2.2.1.dist-info", "METADATA")); err != nil {
			t.Fatalf("remove METADATA: %v", err)
		}
		if _, err := CollectUVManifest(dir, venvEnv(dir)); err == nil {
			t.Fatal("expected an error for unreadable METADATA")
		}
	})
	t.Run("dist-info without RECORD", func(t *testing.T) {
		dir := t.TempDir()
		writeUVLock(t, dir)
		site := filepath.Join(dir, ".venv", "lib", "python3.12", "site-packages")
		writeInstalledPackage(t, site, "torch", "2.2.1", map[string]int64{"torch/__init__.py": 10})
		if err := os.Remove(filepath.Join(site, "torch-2.2.1.dist-info", "RECORD")); err != nil {
			t.Fatalf("remove RECORD: %v", err)
		}
		if _, err := CollectUVManifest(dir, venvEnv(dir)); err == nil {
			t.Fatal("expected an error for unreadable RECORD")
		}
	})
	t.Run("unreadable installed-file evidence", func(t *testing.T) {
		dir := t.TempDir()
		writeUVLock(t, dir)
		site := filepath.Join(dir, ".venv", "lib", "python3.12", "site-packages")
		writeInstalledPackage(t, site, "weftprobe", "1.0", map[string]int64{"weftprobe/good.py": 16})
		if err := os.Symlink("loop.py", filepath.Join(site, "weftprobe", "loop.py")); err != nil {
			t.Fatal(err)
		}
		record := "weftprobe/good.py,,16\nweftprobe/loop.py,,\n"
		if err := os.WriteFile(filepath.Join(site, "weftprobe-1.0.dist-info", "RECORD"), []byte(record), 0o644); err != nil {
			t.Fatal(err)
		}
		if manifest, err := CollectUVManifest(dir, venvEnv(dir)); err == nil {
			t.Fatalf("unknown file sizes became a partial measured environment: %+v", manifest)
		}
	})
}

// The collector's serialized evidence is consumed by the independent estimator
// schema, including positive facts in legacy manifests.
func TestCollectedUVManifestFeedsEnvironmentEstimate(t *testing.T) {
	dir := t.TempDir()
	writeUVLock(t, dir)
	site := filepath.Join(dir, ".venv", "lib", "python3.12", "site-packages")
	expected := writeInstalledPackage(t, site, "numpy", "1.26.4", map[string]int64{"numpy/__init__.py": 1000})
	manifest, err := CollectUVManifest(dir, []string{"UV_PROJECT_ENVIRONMENT=" + filepath.Join(dir, ".venv")})
	if err != nil {
		t.Fatal(err)
	}
	if err := WriteUVManifest(dir, manifest); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "uv-manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var loaded estimate.UVManifestRef
	if err := json.Unmarshal(data, &loaded); err != nil {
		t.Fatal(err)
	}
	if got := estimate.EstimateUVSyncBytes(map[string]*estimate.UVManifestRef{dir: &loaded}); got != expected {
		t.Fatalf("environment estimate = %d, want the collected package's %d recorded bytes", got, expected)
	}
	if loaded.Packages[0].SizeBytes != nil {
		t.Fatal("a collected environment invented a wheel download size")
	}

	legacy := []byte(`{"lockfile_hash":"sha256:old","platform":"linux-amd64","collected_at":"2026-01-01T00:00:00Z","packages":[{"name":"numpy","version":"1.26.4","size_bytes":4000,"installed_bytes":9000}]}`)
	var old estimate.UVManifestRef
	if err := json.Unmarshal(legacy, &old); err != nil {
		t.Fatal(err)
	}
	if got := estimate.EstimateUVSyncBytes(map[string]*estimate.UVManifestRef{dir: &old}); got != 9000 {
		t.Fatalf("legacy environment estimate = %d, want its measured installed footprint", got)
	}
}

func TestNormalizePackageName(t *testing.T) {
	tests := []struct {
		input, want string
	}{
		{"numpy", "numpy"},
		{"Pillow", "pillow"},
		{"my_package", "my-package"},
		{"some.pkg.name", "some-pkg-name"},
		{"Mixed_Case.Name", "mixed-case-name"},
		{"double__underscore", "double-underscore"},
	}
	for _, tt := range tests {
		got := normalizePackageName(tt.input)
		if got != tt.want {
			t.Errorf("normalizePackageName(%q) = %q, want %q", tt.input, got, tt.want)
		}
	}
}
