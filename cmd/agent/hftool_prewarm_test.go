package main

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// ===========================================================================
// wb307: the setup prewarm must use the same dependency environment it
// installs into. These tests execute the actual hfDownloadScript output under
// bash against genuinely disjoint boundaries: a fake uv whose huggingface-hub
// tool environment lives in a non-default bin directory that is never on
// PATH, and a system python3 that cannot import huggingface_hub. Only the
// external boundaries are faked; assertions are on exit codes and the cache
// bytes the download leaves behind.
// ===========================================================================

const testHFPrewarmRev = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"

// hfToolCLIStub is the huggingface-hub CLI stand-in installed into the
// isolated uv tool environment. It materializes the blob/snapshot cache
// layout the real CLI writes, honors the exclude patterns it receives with
// each CLI's own --exclude grammar, and records every invocation.
const hfToolCLIStub = `#!/bin/sh
set -e
for _a in "$@"; do printf '%s ' "$_a" >> "$WEFT_TEST_HF_LOG"; done
printf '\n' >> "$WEFT_TEST_HF_LOG"
[ "${WEFT_TEST_HF_FAIL:-0}" = 0 ] || { echo 'stub hf: simulated download failure' >&2; exit "$WEFT_TEST_HF_FAIL"; }
[ $# -ge 2 ] || { echo 'stub hf: expected download REPO_ID' >&2; exit 64; }
[ "$1" = download ] || { echo "stub hf: unsupported subcommand $1" >&2; exit 64; }
case "$2" in */*) ;; *) echo 'stub hf: repo id must be org/name' >&2; exit 64 ;; esac
_repo_id=$2
_repo_type=model
_excludes=
_prev=
_rest=0
for _a in "$@"; do
  if [ "$_rest" -eq 1 ]; then _excludes="$_excludes:$_a"; continue; fi
  if [ "$_prev" = "--exclude" ]; then
    _excludes="$_excludes:$_a"
    case "$0" in *huggingface-cli) _rest=1 ;; esac
    _prev=
    continue
  fi
  if [ "$_prev" = "--repo-type" ]; then _repo_type=$_a; _prev=; continue; fi
  _prev=$_a
done
_cache=${HF_HUB_CACHE:?HF_HUB_CACHE must be set}
_rev=${WEFT_TEST_REPO_REV:?WEFT_TEST_REPO_REV must be set}
_repo=$_cache/${_repo_type}s--${_repo_id%%/*}--${_repo_id##*/}
mkdir -p "$_repo/blobs" "$_repo/refs" "$_repo/snapshots/$_rev"
printf '%s\n' "$_rev" > "$_repo/refs/main"
_hf_emit() {
  _f=$1
  _payload=$2
  for _p in $(printf '%s' "$_excludes" | tr ':' ' '); do
    case "$_f" in
      $_p) return ;;
    esac
  done
  _safe=$(printf '%s' "$_f" | tr '/' '_')
  _blob=$_repo/blobs/$_rev-$_safe
  printf '%s\n' "$_payload" > "$_blob"
  case "$_f" in
    */*) mkdir -p "$_repo/snapshots/$_rev/${_f%/*}" ;;
  esac
  ln -sf "$_blob" "$_repo/snapshots/$_rev/$_f"
}
_hf_emit config.json "config for $_repo_id"
_hf_emit model.safetensors "weights for $_repo_id"
_hf_emit flax_model.msgpack "flax weights for $_repo_id"
_hf_emit original/consolidated.00.pth "native checkpoint for $_repo_id"
`

// hfToolFixture holds the disjoint wb307 boundaries around the generated
// prewarm script: a stub bin placed first on PATH (fake uv and, optionally, a
// system python3 without huggingface_hub) and uv's private tool bin directory
// that no generated PATH ever contains up front.
type hfToolFixture struct {
	dir         string
	stubBin     string
	toolBin     string
	hub         string
	hfLog       string
	uvLog       string
	cliStubPath string
}

// newHFToolFixture builds the fixture. With blockPython, the PATH python3 is
// a shim that fails `import huggingface_hub` exactly like the reported image
// and delegates every other invocation to the host interpreter.
func newHFToolFixture(t *testing.T, blockPython bool) *hfToolFixture {
	t.Helper()
	if _, err := exec.LookPath("bash"); err != nil {
		t.Skipf("bash is required to execute the generated prewarm script: %v", err)
	}
	realPython, err := exec.LookPath("python3")
	if err != nil {
		t.Skipf("python3 is required to simulate the system interpreter: %v", err)
	}
	f := &hfToolFixture{dir: t.TempDir()}
	f.stubBin = filepath.Join(f.dir, "stubbin")
	f.toolBin = filepath.Join(f.dir, "uv", "tool-bin") // deliberately not .local/bin
	f.hub = filepath.Join(f.dir, "hub")
	f.hfLog = filepath.Join(f.dir, "hf-invocations")
	f.uvLog = filepath.Join(f.dir, "uv-invocations")
	f.cliStubPath = filepath.Join(f.dir, "hf-cli-stub")
	for _, d := range []string{f.stubBin, f.toolBin, f.hub} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(f.cliStubPath, []byte(hfToolCLIStub), 0o755); err != nil {
		t.Fatal(err)
	}
	if blockPython {
		pythonShim := "#!/bin/sh\n" +
			"if [ \"$1\" = -c ] && [ \"$2\" = \"import huggingface_hub\" ]; then\n" +
			"  echo \"ModuleNotFoundError: No module named 'huggingface_hub'\" >&2\n" +
			"  exit 1\n" +
			"fi\n" +
			"exec " + realPython + " \"$@\"\n"
		if err := os.WriteFile(filepath.Join(f.stubBin, "python3"), []byte(pythonShim), 0o755); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// writeFakeUV installs a `uv` stand-in whose `tool install` materializes the
// named CLIs into the fixture's private tool bin directory — creating them
// only when missing, like the real idempotent install — and whose
// `tool dir --bin` reports that directory.
func (f *hfToolFixture) writeFakeUV(t *testing.T, cliNames ...string) {
	t.Helper()
	uvStub := "#!/bin/sh\n" +
		"case \"$1 $2\" in\n" +
		"  \"tool install\") ;;\n" +
		"  \"tool dir\") printf '%s\\n' \"" + f.toolBin + "\"\n    exit 0 ;;\n" +
		"  *) exit 64 ;;\nesac\n" +
		"printf 'install %s\\n' \"$3\" >> \"" + f.uvLog + "\"\n" +
		"if [ \"${WEFT_TEST_UV_FAIL:-0}\" = 1 ]; then echo 'uv: simulated install failure' >&2; exit 2; fi\n" +
		"_installed=1\n" +
		"for _name in " + strings.Join(cliNames, " ") + "; do\n" +
		"  [ -e \"" + f.toolBin + "/$_name\" ] && continue\n" +
		"  _installed=0\n" +
		"  cat \"" + f.cliStubPath + "\" > \"" + f.toolBin + "/$_name\"\n" +
		"  chmod +x \"" + f.toolBin + "/$_name\"\n" +
		"done\n" +
		"if [ \"$_installed\" = 1 ]; then echo '`huggingface-hub[hf-xet]` is already installed'; fi\n" +
		"exit 0\n"
	if err := os.WriteFile(filepath.Join(f.stubBin, "uv"), []byte(uvStub), 0o755); err != nil {
		t.Fatal(err)
	}
}

// preinstallToolCLI simulates a previous `uv tool install`: the CLI already
// exists in the tool environment's bin directory.
func (f *hfToolFixture) preinstallToolCLI(t *testing.T, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := os.WriteFile(filepath.Join(f.toolBin, name), []byte(hfToolCLIStub), 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

func runHFPrewarm(t *testing.T, f *hfToolFixture, assets []string, extraEnv ...string) (string, int) {
	t.Helper()
	script := hfDownloadScript(hfInputAssets(assets))
	cmd := exec.Command("bash", "-c", script)
	env := []string{
		"PATH=" + f.stubBin + ":/usr/bin:/bin",
		"HOME=" + f.dir,
		"HF_HUB_CACHE=" + f.hub,
		"HF_HOME=" + f.hub,
		"PYTHONPATH=",
		"HF_TOKEN=",
		"WEFT_TEST_HF_LOG=" + f.hfLog,
		"WEFT_TEST_REPO_REV=" + testHFPrewarmRev,
	}
	env = append(env, extraEnv...)
	cmd.Env = env
	out, err := cmd.CombinedOutput()
	code := 0
	if err != nil {
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) {
			t.Fatalf("run prewarm script: %v\n%s", err, out)
		}
		code = exitErr.ExitCode()
	}
	return string(out), code
}

func assertStagedSnapshot(t *testing.T, f *hfToolFixture, repoType, repoID string, wantFiles map[string]string, absentFiles ...string) {
	t.Helper()
	repoDir := filepath.Join(f.hub, repoType+"s--"+strings.ReplaceAll(repoID, "/", "--"))
	refs, err := os.ReadFile(filepath.Join(repoDir, "refs", "main"))
	if err != nil || string(refs) != testHFPrewarmRev+"\n" {
		t.Fatalf("refs/main = (%q, %v), want the stub revision", refs, err)
	}
	for _, name := range wantKeys(wantFiles) {
		got, err := os.ReadFile(filepath.Join(repoDir, "snapshots", testHFPrewarmRev, name))
		if err != nil || string(got) != wantFiles[name] {
			t.Fatalf("snapshot %s = (%q, %v), want %q", name, got, err, wantFiles[name])
		}
	}
	for _, name := range absentFiles {
		if _, err := os.Lstat(filepath.Join(repoDir, "snapshots", testHFPrewarmRev, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("snapshot contains %s (err %v); exclude semantics were lost", name, err)
		}
	}
}

func wantKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}

// TestHFPrewarmAlreadyInstalledUVToolReachesIsolatedCLI replays wb307: uv has
// already installed huggingface-hub into a non-default tool bin directory
// that is not on PATH, and the system python3 cannot import huggingface_hub.
// The prewarm must still download — through the tool's own CLI, with the
// model excludes intact — instead of dying in ModuleNotFoundError.
func TestHFPrewarmAlreadyInstalledUVToolReachesIsolatedCLI(t *testing.T) {
	f := newHFToolFixture(t, true)
	f.writeFakeUV(t, "hf")
	f.preinstallToolCLI(t, "hf")
	out, code := runHFPrewarm(t, f, []string{"hf:org/selected"})
	if code != 0 {
		t.Fatalf("prewarm exited %d with the tool environment isolated from PATH; output:\n%s", code, out)
	}
	assertStagedSnapshot(t, f, "model", "org/selected", map[string]string{
		"config.json":       "config for org/selected\n",
		"model.safetensors": "weights for org/selected\n",
	}, "flax_model.msgpack", "original/consolidated.00.pth")
}

// TestHFPrewarmFreshUVToolInstallBecomesReachable: the same repair must hold
// when the tool is installed for the first time — the CLI the install creates
// in the non-default tool bin must be the CLI that downloads.
func TestHFPrewarmFreshUVToolInstallBecomesReachable(t *testing.T) {
	f := newHFToolFixture(t, true)
	f.writeFakeUV(t, "hf")
	out, code := runHFPrewarm(t, f, []string{"hf:org/selected"})
	if code != 0 {
		t.Fatalf("prewarm exited %d after a fresh uv tool install; output:\n%s", code, out)
	}
	if _, err := os.Stat(filepath.Join(f.toolBin, "hf")); err != nil {
		t.Fatalf("fresh uv tool install did not materialize the CLI: %v", err)
	}
	assertStagedSnapshot(t, f, "model", "org/selected", map[string]string{
		"config.json":       "config for org/selected\n",
		"model.safetensors": "weights for org/selected\n",
	}, "flax_model.msgpack", "original/consolidated.00.pth")
}

// TestHFPrewarmUVToolInstallFailureStaysAnError: a real install failure must
// fail the prewarm with the installer's own exit code, not be absorbed.
func TestHFPrewarmUVToolInstallFailureStaysAnError(t *testing.T) {
	f := newHFToolFixture(t, true)
	f.writeFakeUV(t, "hf")
	out, code := runHFPrewarm(t, f, []string{"hf:org/selected"}, "WEFT_TEST_UV_FAIL=1")
	if code != 2 {
		t.Fatalf("prewarm exited %d, want the uv install failure code 2; output:\n%s", code, out)
	}
	if entries, err := os.ReadDir(f.hub); err != nil || len(entries) != 0 {
		t.Fatalf("failed install left cache entries: %v (%v)", entries, err)
	}
}

// TestHFPrewarmInstallWithoutReachableRouteFailsLoudly: an install that
// reports success but leaves neither a CLI on the repaired PATH nor an
// importable module must fail the helper up front — the download that follows
// must never run against an environment that cannot serve it.
func TestHFPrewarmInstallWithoutReachableRouteFailsLoudly(t *testing.T) {
	f := newHFToolFixture(t, true)
	uvStub := "#!/bin/sh\ncase \"$1 $2\" in\n" +
		"  \"tool install\") exit 0 ;;\n" +
		"  \"tool dir\") printf '%s\\n' \"" + f.toolBin + "\" ;;\n" +
		"  *) exit 64 ;;\nesac\n"
	if err := os.WriteFile(filepath.Join(f.stubBin, "uv"), []byte(uvStub), 0o755); err != nil {
		t.Fatal(err)
	}
	out, code := runHFPrewarm(t, f, []string{"hf:org/selected"})
	if code != 1 {
		t.Fatalf("prewarm exited %d, want the helper's unreachable-install failure 1; output:\n%s", code, out)
	}
	if entries, err := os.ReadDir(f.hub); err != nil || len(entries) != 0 {
		t.Fatalf("unreachable install must not reach the download: %v (%v)", entries, err)
	}
}

// TestHFPrewarmDownloadFailurePropagates: once the tool environment is
// reachable, a failing download must surface the download's own exit code and
// leave no staged repository.
func TestHFPrewarmDownloadFailurePropagates(t *testing.T) {
	f := newHFToolFixture(t, true)
	f.writeFakeUV(t, "hf")
	f.preinstallToolCLI(t, "hf")
	out, code := runHFPrewarm(t, f, []string{"hf:org/selected"}, "WEFT_TEST_HF_FAIL=7")
	if code != 7 {
		t.Fatalf("prewarm exited %d, want the download's exit code 7; output:\n%s", code, out)
	}
	if _, err := os.Stat(filepath.Join(f.hub, "models--org--selected")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed download left repository cache state: %v", err)
	}
}

// TestHFPrewarmLegacyCLIToolRoute: the legacy huggingface-cli, installed in
// the same isolated tool environment, must be equally reachable, with its
// consume-everything --exclude grammar honored by the download.
func TestHFPrewarmLegacyCLIToolRoute(t *testing.T) {
	f := newHFToolFixture(t, true)
	f.writeFakeUV(t, "huggingface-cli")
	f.preinstallToolCLI(t, "huggingface-cli")
	out, code := runHFPrewarm(t, f, []string{"hf:org/selected"})
	if code != 0 {
		t.Fatalf("prewarm exited %d via the legacy CLI route; output:\n%s", code, out)
	}
	assertStagedSnapshot(t, f, "model", "org/selected", map[string]string{
		"config.json":       "config for org/selected\n",
		"model.safetensors": "weights for org/selected\n",
	}, "flax_model.msgpack", "original/consolidated.00.pth")
}

// TestHFPrewarmDatasetStagesIntoDatasetsCacheLayout: dataset inputs stage
// under datasets-- with the full snapshot (no exclude reaches a dataset
// download), never into the model layout.
func TestHFPrewarmDatasetStagesIntoDatasetsCacheLayout(t *testing.T) {
	f := newHFToolFixture(t, true)
	f.writeFakeUV(t, "hf")
	f.preinstallToolCLI(t, "hf")
	out, code := runHFPrewarm(t, f, []string{"hf-dataset:org/data"})
	if code != 0 {
		t.Fatalf("prewarm exited %d; output:\n%s", code, out)
	}
	assertStagedSnapshot(t, f, "dataset", "org/data", map[string]string{
		"config.json":                  "config for org/data\n",
		"model.safetensors":            "weights for org/data\n",
		"flax_model.msgpack":           "flax weights for org/data\n",
		"original/consolidated.00.pth": "native checkpoint for org/data\n",
	})
	if _, err := os.Stat(filepath.Join(f.hub, "models--org--data")); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("dataset staged into the model cache layout: %v", err)
	}
}

// TestHFPrewarmCLIOnPathSkipsInstall: a reachable CLI must short-circuit the
// helper without touching uv at all — no install, no environment mutation.
func TestHFPrewarmCLIOnPathSkipsInstall(t *testing.T) {
	f := newHFToolFixture(t, true)
	if err := os.WriteFile(filepath.Join(f.stubBin, "huggingface-cli"), []byte(hfToolCLIStub), 0o755); err != nil {
		t.Fatal(err)
	}
	out, code := runHFPrewarm(t, f, []string{"hf:org/selected"})
	if code != 0 {
		t.Fatalf("prewarm exited %d with a CLI already on PATH; output:\n%s", code, out)
	}
	if _, err := os.Stat(f.uvLog); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("uv was invoked although a CLI was already reachable: %v", err)
	}
	assertStagedSnapshot(t, f, "model", "org/selected", map[string]string{
		"config.json":       "config for org/selected\n",
		"model.safetensors": "weights for org/selected\n",
	}, "flax_model.msgpack", "original/consolidated.00.pth")
}

// writeStubHubPyModule writes a huggingface_hub stand-in providing
// snapshot_download with the real module's cache layout, so the Python
// fallback route can be exercised without the network. Returns the PYTHONPATH
// entry that provides it.
func writeStubHubPyModule(t *testing.T, dir string) string {
	t.Helper()
	pkg := filepath.Join(dir, "pystub", "huggingface_hub")
	if err := os.MkdirAll(pkg, 0o755); err != nil {
		t.Fatal(err)
	}
	constants := `import os


def _hub_cache():
    if os.environ.get("HF_HUB_CACHE"):
        return os.path.expanduser(os.environ["HF_HUB_CACHE"])
    if os.environ.get("HF_HOME"):
        return os.path.join(os.path.expanduser(os.environ["HF_HOME"]), "hub")
    return os.path.join(os.path.expanduser("~"), ".cache", "huggingface", "hub")


HF_HUB_CACHE = _hub_cache()
`
	snapshot := `import fnmatch
import os

from .constants import HF_HUB_CACHE


def snapshot_download(repo_id=None, repo_type="model", ignore_patterns=(), **kwargs):
    repo_dir = os.path.join(HF_HUB_CACHE, repo_type + "s--" + repo_id.replace("/", "--"))
    rev = os.environ["WEFT_TEST_REPO_REV"]
    snap = os.path.join(repo_dir, "snapshots", rev)
    os.makedirs(os.path.join(repo_dir, "blobs"), exist_ok=True)
    os.makedirs(os.path.join(repo_dir, "refs"), exist_ok=True)
    os.makedirs(snap, exist_ok=True)
    with open(os.path.join(repo_dir, "refs", "main"), "w") as handle:
        handle.write(rev + "\n")
    for name, payload in (
        ("config.json", "py-stub:%s\n" % repo_id),
        ("model.safetensors", "py-stub-weights:%s\n" % repo_id),
    ):
        if any(fnmatch.fnmatch(name, pattern) for pattern in ignore_patterns):
            continue
        blob = os.path.join(repo_dir, "blobs", name)
        with open(blob, "w") as handle:
            handle.write(payload)
        target = os.path.join(snap, name)
        if os.path.lexists(target):
            os.remove(target)
        os.symlink(blob, target)
    return snap
`
	if err := os.WriteFile(filepath.Join(pkg, "constants.py"), []byte(constants), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pkg, "__init__.py"), []byte(snapshot), 0o644); err != nil {
		t.Fatal(err)
	}
	return filepath.Dir(pkg)
}

// TestHFPrewarmPythonFallbackStagesWithoutCLIOrUV: with no CLI and no uv, a
// system python3 that can import huggingface_hub remains a supported route —
// the helper must recognize it and download through it without attempting an
// install.
func TestHFPrewarmPythonFallbackStagesWithoutCLIOrUV(t *testing.T) {
	f := newHFToolFixture(t, false)
	pythonpath := writeStubHubPyModule(t, f.dir)
	out, code := runHFPrewarm(t, f, []string{"hf:org/pyfallback"}, "PYTHONPATH="+pythonpath)
	if code != 0 {
		t.Fatalf("prewarm exited %d on the python fallback route; output:\n%s", code, out)
	}
	if _, err := os.Stat(f.hfLog); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("python fallback must not invoke a CLI: %v", err)
	}
	for name, want := range map[string]string{
		"config.json":       "py-stub:org/pyfallback\n",
		"model.safetensors": "py-stub-weights:org/pyfallback\n",
	} {
		got, err := os.ReadFile(filepath.Join(f.hub, "models--org--pyfallback", "snapshots", testHFPrewarmRev, name))
		if err != nil || string(got) != want {
			t.Fatalf("fallback snapshot %s = (%q, %v), want %q", name, got, err, want)
		}
	}
}

// TestHFPrewarmWithoutAnyHubToolFails127: with no CLI, no uv, and no python3
// at all, the helper must fail loudly with its own diagnostic exit code
// instead of staging anything.
func TestHFPrewarmWithoutAnyHubToolFails127(t *testing.T) {
	f := newHFToolFixture(t, false)
	out, code := runHFPrewarm(t, f, []string{"hf:org/none"}, "PATH="+f.stubBin)
	if code != 127 {
		t.Fatalf("prewarm exited %d, want 127 without any hub tool; output:\n%s", code, out)
	}
	if entries, err := os.ReadDir(f.hub); err != nil || len(entries) != 0 {
		t.Fatalf("failed prewarm left cache entries: %v (%v)", entries, err)
	}
}
