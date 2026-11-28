package agentdeploy

import (
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

const bundleFixtureVersion = "bundle-fixture-v1"

type bundleTestManifest struct {
	SchemaVersion int    `json:"schema_version"`
	AgentVersion  string `json:"agent_version"`
	GOOS          string `json:"goos"`
	GOARCH        string `json:"goarch"`
	CLISHA256     string `json:"cli_sha256"`
	AgentSHA256   string `json:"agent_sha256"`
}

type bundleFixture struct {
	cliPath   string
	agentPath string
	harness   string
}

// Build real Go executables with the public build information inspected by the
// bundle API. The CLI overlay keeps the module's actual main package path while
// replacing only its entrypoint with a tiny importer for the source-free test.
func buildBundleFixture(t *testing.T) bundleFixture {
	t.Helper()
	goPath, err := exec.LookPath("go")
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	module := filepath.Join(dir, "module")
	if err := os.MkdirAll(filepath.Join(module, "cmd", "agent"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(module, "go.mod"), []byte("module github.com/osteele/weft\n\ngo 1.23\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	agentSource := `package main
import (
 "fmt"
 "os"
)
const version = "bundle-fixture-v1"
func main() {
 if len(os.Args) == 2 && os.Args[1] == "--version" { fmt.Println("weft-agent " + version); return }
}
`
	if err := os.WriteFile(filepath.Join(module, "cmd", "agent", "main.go"), []byte(agentSource), 0o644); err != nil {
		t.Fatal(err)
	}
	agentPath := filepath.Join(dir, "fixture-agent")
	buildGo(t, goPath, module, agentPath, "./cmd/agent")

	harnessSource := `package main
import (
 "fmt"
 "os"
 "github.com/osteele/weft/internal/agentdeploy"
)
func main() {
 if len(os.Args) != 2 { fmt.Fprintln(os.Stderr, "usage: importer BUNDLE"); os.Exit(2) }
 path, err := agentdeploy.ImportNativeAgentBundle(os.Args[1])
 if err != nil { fmt.Fprintln(os.Stderr, err); os.Exit(1) }
 fmt.Println(path)
}
`
	harnessPath := filepath.Join(dir, "fixture-cli")
	replacement := filepath.Join(dir, "main.go")
	if err := os.WriteFile(replacement, []byte(harnessSource), 0o644); err != nil {
		t.Fatal(err)
	}
	overlay, err := json.Marshal(map[string]any{"Replace": map[string]string{filepath.Join(repoRootForBundleTests(t), "main.go"): replacement}})
	if err != nil {
		t.Fatal(err)
	}
	overlayPath := filepath.Join(dir, "overlay.json")
	if err := os.WriteFile(overlayPath, overlay, 0o644); err != nil {
		t.Fatal(err)
	}
	buildGo(t, goPath, repoRootForBundleTests(t), harnessPath, "-overlay="+overlayPath, ".")
	return bundleFixture{cliPath: harnessPath, agentPath: agentPath, harness: harnessPath}
}

func repoRootForBundleTests(t *testing.T) string {
	t.Helper()
	root, err := RepoRoot()
	if err != nil {
		t.Fatal(err)
	}
	return root
}

func buildGo(t *testing.T, goPath, dir, output string, args ...string) {
	t.Helper()
	cmdArgs := append([]string{"build", "-o", output}, args...)
	cmd := exec.Command(goPath, cmdArgs...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GOTOOLCHAIN=local")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build fixture (%v): %v\n%s", cmdArgs, err, out)
	}
}

func newBundleTestEnv(t *testing.T) string {
	t.Helper()
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, "cache"))
	return home
}

func exportBundleFixture(t *testing.T, f bundleFixture, bundleDir string) {
	t.Helper()
	cachePath := CachePath(bundleFixtureVersion, runtime.GOOS, runtime.GOARCH)
	if err := os.MkdirAll(filepath.Dir(cachePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := copyBundleFixture(f.agentPath, cachePath); err != nil {
		t.Fatal(err)
	}
	if err := ExportAgentBundle(bundleFixtureVersion, runtime.GOOS, runtime.GOARCH, f.cliPath, bundleDir); err != nil {
		t.Fatalf("ExportAgentBundle: %v", err)
	}
}

func copyBundleFixture(src, dst string) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	return os.WriteFile(dst, data, 0o755)
}

func invokeBundleImporter(t *testing.T, f bundleFixture, bundleDir, path string) ([]byte, error) {
	t.Helper()
	cmd := exec.Command(f.harness, bundleDir)
	cmd.Env = []string{
		"HOME=" + path,
		"XDG_CACHE_HOME=" + filepath.Join(path, "cache"),
		"PATH=" + filepath.Join(path, "missing-bin"),
	}
	return cmd.CombinedOutput()
}

func bundleManifestPath(dir string) string { return filepath.Join(dir, "manifest.json") }

func readTestBundleManifest(t *testing.T, dir string) bundleTestManifest {
	t.Helper()
	data, err := os.ReadFile(bundleManifestPath(dir))
	if err != nil {
		t.Fatal(err)
	}
	var manifest bundleTestManifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		t.Fatal(err)
	}
	return manifest
}

func writeBundleManifest(t *testing.T, dir string, manifest bundleTestManifest) {
	t.Helper()
	data, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(bundleManifestPath(dir), data, 0o644); err != nil {
		t.Fatal(err)
	}
}

func cloneBundle(t *testing.T, src string) string {
	t.Helper()
	dst := filepath.Join(t.TempDir(), "bundle")
	if err := os.MkdirAll(dst, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"manifest.json", "weft-agent"} {
		if err := copyBundleFixture(filepath.Join(src, name), filepath.Join(dst, name)); err != nil {
			t.Fatal(err)
		}
	}
	return dst
}

func TestAgentBundleExportImportNativeWithoutPath(t *testing.T) {
	f := buildBundleFixture(t)
	home := newBundleTestEnv(t)
	bundleDir := filepath.Join(t.TempDir(), "bundle")
	exportBundleFixture(t, f, bundleDir)

	if err := os.Remove(CachePath(bundleFixtureVersion, runtime.GOOS, runtime.GOARCH)); err != nil {
		t.Fatal(err)
	}

	// The importer executable is itself the real CLI artifact bound by export.
	// Its process gets an empty PATH and isolated cache/home; Go and source are
	// unavailable to the operation under test.
	output, err := invokeBundleImporter(t, f, bundleDir, home)
	if err != nil {
		t.Fatalf("source-free import with empty PATH: %v\n%s", err, output)
	}
	cachePath := CachePath(bundleFixtureVersion, runtime.GOOS, runtime.GOARCH)
	versionOutput, err := exec.Command(cachePath, "--version").CombinedOutput()
	if err != nil || string(versionOutput) != "weft-agent "+bundleFixtureVersion+"\n" {
		t.Fatalf("published cache is not the usable native agent: error=%v output=%q", err, versionOutput)
	}
	identityPath := installedAgentIdentityPathForExecutable(f.harness)
	if _, err := os.Stat(identityPath); !os.IsNotExist(err) {
		t.Fatalf("source-free import wrote installed identity sidecar (stat error %v)", err)
	}
}

func TestAgentBundleSupportsCLIActivationSymlink(t *testing.T) {
	f := buildBundleFixture(t)
	alias := filepath.Join(t.TempDir(), "weft")
	if err := os.Symlink(f.cliPath, alias); err != nil {
		t.Fatal(err)
	}
	for _, operation := range []string{"import", "export"} {
		t.Run(operation, func(t *testing.T) {
			home := newBundleTestEnv(t)
			bundleDir := filepath.Join(t.TempDir(), "bundle")
			producer := f
			if operation == "export" {
				producer.cliPath = alias
			}
			exportBundleFixture(t, producer, bundleDir)
			cachePath := CachePath(bundleFixtureVersion, runtime.GOOS, runtime.GOARCH)
			if err := os.Remove(cachePath); err != nil {
				t.Fatal(err)
			}
			consumer := f
			if operation == "import" {
				consumer.harness = alias
			}
			if output, err := invokeBundleImporter(t, consumer, bundleDir, home); err != nil {
				t.Fatalf("activation-symlink import failed: %v\n%s", err, output)
			}
			output, err := exec.Command(cachePath, "--version").CombinedOutput()
			if err != nil || string(output) != "weft-agent "+bundleFixtureVersion+"\n" {
				t.Fatalf("symlink bootstrap did not publish a usable agent: error=%v output=%q", err, output)
			}
		})
	}
}

func TestAgentBundleImportRejectsInvalidBundlesWithoutReplacingCache(t *testing.T) {
	f := buildBundleFixture(t)
	home := newBundleTestEnv(t)
	base := filepath.Join(t.TempDir(), "bundle")
	exportBundleFixture(t, f, base)
	cases := []struct {
		name   string
		mutate func(*testing.T, string)
	}{
		{"payload digest mismatch", func(t *testing.T, dir string) {
			payloadPath := filepath.Join(dir, "weft-agent")
			payload, err := os.ReadFile(payloadPath)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(payloadPath, append(payload, 'x'), 0o755); err != nil {
				t.Fatal(err)
			}
		}},
		{"CLI digest mismatch", func(t *testing.T, dir string) {
			m := readTestBundleManifest(t, dir)
			m.CLISHA256 = strings.Repeat("0", 64)
			writeBundleManifest(t, dir, m)
		}},
		{"runtime version mismatch", func(t *testing.T, dir string) {
			m := readTestBundleManifest(t, dir)
			m.AgentVersion = "another-valid-version"
			writeBundleManifest(t, dir, m)
		}},
		{"wrong platform", func(t *testing.T, dir string) {
			m := readTestBundleManifest(t, dir)
			m.GOOS = "not-" + runtime.GOOS
			writeBundleManifest(t, dir, m)
		}},
		{"unsupported schema", func(t *testing.T, dir string) {
			m := readTestBundleManifest(t, dir)
			m.SchemaVersion = 99
			writeBundleManifest(t, dir, m)
		}},
		{"invalid digest", func(t *testing.T, dir string) {
			m := readTestBundleManifest(t, dir)
			m.AgentSHA256 = "not-a-sha256"
			writeBundleManifest(t, dir, m)
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			bundleDir := cloneBundle(t, base)
			tc.mutate(t, bundleDir)
			cacheVersion := readTestBundleManifest(t, bundleDir).AgentVersion
			cachePath := CachePath(cacheVersion, runtime.GOOS, runtime.GOARCH)
			if err := os.MkdirAll(filepath.Dir(cachePath), 0o755); err != nil {
				t.Fatal(err)
			}
			const sentinel = "preexisting valid cache bytes"
			if err := os.WriteFile(cachePath, []byte(sentinel), 0o755); err != nil {
				t.Fatal(err)
			}
			output, err := invokeBundleImporter(t, f, bundleDir, home)
			if err == nil {
				t.Fatalf("invalid bundle unexpectedly imported: %s", output)
			}
			got, readErr := os.ReadFile(cachePath)
			if readErr != nil {
				t.Fatalf("existing cache was removed: %v", readErr)
			}
			if string(got) != sentinel {
				t.Fatalf("existing cache changed to %q", got)
			}
			identityPath := installedAgentIdentityPathForExecutable(f.harness)
			if _, statErr := os.Stat(identityPath); !os.IsNotExist(statErr) {
				t.Fatalf("failed import wrote installed identity sidecar (stat error %v)", statErr)
			}
		})
	}
}

func TestAgentBundleExportRefusesExistingDirectory(t *testing.T) {
	f := buildBundleFixture(t)
	newBundleTestEnv(t)
	cachePath := CachePath(bundleFixtureVersion, runtime.GOOS, runtime.GOARCH)
	if err := os.MkdirAll(filepath.Dir(cachePath), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := copyBundleFixture(f.agentPath, cachePath); err != nil {
		t.Fatal(err)
	}
	bundleDir := filepath.Join(t.TempDir(), "bundle")
	if err := os.MkdirAll(bundleDir, 0o755); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(bundleDir, "keep")
	if err := os.WriteFile(marker, []byte("existing"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := ExportAgentBundle(bundleFixtureVersion, runtime.GOOS, runtime.GOARCH, f.cliPath, bundleDir); err == nil {
		t.Fatal("ExportAgentBundle accepted an existing destination")
	}
	if got, err := os.ReadFile(marker); err != nil || string(got) != "existing" {
		t.Fatalf("existing destination changed: bytes=%q err=%v", got, err)
	}
}
