package runner

import (
	"archive/zip"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/opsqueue"
)

// These tests drive real uv, offline, over a private wheelhouse of tiny
// distributions. Nothing is installed into the test interpreter; the image
// stand-in and the project environments are private venvs.

const fixtureImageTorch = "2.7.0+cu128"

// fixtureDist is a tiny distribution with real metadata. Torch-family and
// triton distributions also carry their import package, whose __version__
// is the distribution version. NVIDIA runtime distributions carry the
// nvidia/<lib> package and native-library tree their wheels install.
type fixtureDist struct {
	name, version string
	// metadataOnly omits the import package and native-library tree.
	metadataOnly bool
	// origin, when set, is the import package's ORIGIN: the identity of one
	// artifact among several with the same name and version.
	origin string
	// nvidiaInit adds nvidia/__init__.py, which makes nvidia a regular
	// package as older NVIDIA wheels install it.
	nvidiaInit bool
}

func dist(name, version string) fixtureDist { return fixtureDist{name: name, version: version} }

var fixtureImportNames = map[string]string{"torch": "torch", "torchvision": "torchvision", "torchaudio": "torchaudio", "triton": "triton"}

var fixtureNvidiaRe = regexp.MustCompile(`^nvidia-(.+)-cu\d+$`)

// fixtureNvidiaLibrary returns the nvidia/<lib> directory an NVIDIA runtime
// distribution installs ("cuda_runtime" for nvidia-cuda-runtime-cu12).
func fixtureNvidiaLibrary(name string) string {
	m := fixtureNvidiaRe.FindStringSubmatch(name)
	if m == nil {
		return ""
	}
	return strings.ReplaceAll(m[1], "-", "_")
}

// nvidiaLibraryFiles returns the files of an nvidia/<lib> tree: its package
// and the shared library torch loads from nvidia/<lib>/lib.
func nvidiaLibraryFiles(lib, content string) [][2]string {
	return [][2]string{
		{"nvidia/" + lib + "/__init__.py", ""},
		{"nvidia/" + lib + "/lib/lib" + lib + ".so", content},
	}
}

func (d fixtureDist) stem() string { return strings.ReplaceAll(d.name, "-", "_") + "-" + d.version }

// files returns the distribution's installed files, RECORD last.
func (d fixtureDist) files() [][2]string {
	info := d.stem() + ".dist-info/"
	files := [][2]string{
		{info + "METADATA", "Metadata-Version: 2.1\nName: " + d.name + "\nVersion: " + d.version + "\n"},
		{info + "WHEEL", "Wheel-Version: 1.0\nGenerator: weft-test\nRoot-Is-Purelib: true\nTag: py3-none-any\n"},
	}
	if module := fixtureImportNames[d.name]; module != "" && !d.metadataOnly {
		body := fmt.Sprintf("__version__ = %q\n", d.version)
		if d.origin != "" {
			body += fmt.Sprintf("ORIGIN = %q\n", d.origin)
		}
		files = append(files, [2]string{module + "/__init__.py", body})
	}
	if lib := fixtureNvidiaLibrary(d.name); lib != "" && !d.metadataOnly {
		if d.nvidiaInit {
			files = append(files, [2]string{"nvidia/__init__.py", ""})
		}
		files = append(files, nvidiaLibraryFiles(lib, d.name+" "+d.version+"\n")...)
	}
	var record strings.Builder
	for _, f := range files {
		sum := sha256.Sum256([]byte(f[1]))
		fmt.Fprintf(&record, "%s,sha256=%s,%d\n", f[0], base64.RawURLEncoding.EncodeToString(sum[:]), len(f[1]))
	}
	record.WriteString(info + "RECORD,,\n")
	return append(files, [2]string{info + "RECORD", record.String()})
}

func writeFixtureWheel(t *testing.T, dir string, d fixtureDist) {
	t.Helper()
	f, err := os.Create(filepath.Join(dir, d.stem()+"-py3-none-any.whl"))
	if err != nil {
		t.Fatal(err)
	}
	w := zip.NewWriter(f)
	for _, file := range d.files() {
		part, err := w.Create(file[0])
		if err != nil {
			t.Fatal(err)
		}
		if _, err := part.Write([]byte(file[1])); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
}

// installFixtureDist installs d into a private site-packages directory the
// way an installer leaves it, RECORD included, so uv can replace it.
func installFixtureDist(t *testing.T, site string, d fixtureDist) {
	t.Helper()
	writeTreeFiles(t, site, d.files())
}

// writeTreeFiles writes files, relative to root, creating their directories.
func writeTreeFiles(t *testing.T, root string, files [][2]string) {
	t.Helper()
	for _, file := range files {
		path := filepath.Join(root, filepath.FromSlash(file[0]))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		writeFile(t, path, file[1])
	}
}

func runFixtureCommand(t *testing.T, dir string, env []string, name string, args ...string) string {
	t.Helper()
	cmd := exec.Command(name, args...)
	cmd.Dir = dir
	cmd.Env = mergeEnvVars(os.Environ(), env)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("%s %s: %v\n%s", name, strings.Join(args, " "), err, out)
	}
	return strings.TrimSpace(string(out))
}

// fixtureSitePackages returns the resolved purelib directory of python.
func fixtureSitePackages(t *testing.T, python string) string {
	t.Helper()
	site := runFixtureCommand(t, "", nil, python, "-I", "-c", "import sysconfig; print(sysconfig.get_paths()['purelib'])")
	resolved, err := filepath.EvalSymlinks(site)
	if err != nil {
		t.Fatal(err)
	}
	return resolved
}

// uvFixture is an offline uv toolchain over a private wheelhouse. uv reads no
// network index, host configuration, or host cache, and project interpreters
// see no host user site.
type uvFixture struct {
	base string
}

// setFixtureBasePython selects the test Python as the base of the fixture
// interpreters. Python 3.11+ venvs record the base interpreter's home, which
// the shortcut's .venv contract compares.
func setFixtureBasePython(t *testing.T) string {
	t.Helper()
	base := setSystemPython(t)
	if err := exec.Command(base, "-I", "-c", "import sys; sys.exit(sys.version_info < (3, 11))").Run(); err != nil {
		t.Skipf("fixture needs Python >= 3.11: %v", err)
	}
	t.Setenv("PYTHONUSERBASE", t.TempDir())
	return base
}

// newImageInterpreter makes a PyTorch-image stand-in the system interpreter:
// a private venv of base with dists in its own site-packages. It returns
// that site-packages directory.
func newImageInterpreter(t *testing.T, base string, dists ...fixtureDist) string {
	t.Helper()
	root := filepath.Join(t.TempDir(), "image")
	runFixtureCommand(t, "", nil, base, "-m", "venv", "--without-pip", root)
	python := filepath.Join(root, "bin", "python")
	site := fixtureSitePackages(t, python)
	for _, d := range dists {
		installFixtureDist(t, site, d)
	}
	uvSystemPythonPath = python
	return site
}

// writeImageVenv creates workDir/.venv as the shortcut contract shapes it —
// system site packages on the image interpreter's base — with a .pth entry
// for imageSite. A nested venv does not inherit its parent venv's packages,
// so the entry stands in for a real image's system site-packages, which a
// .venv-local distribution shadows.
func writeImageVenv(t *testing.T, workDir, imageSite string) {
	t.Helper()
	venv := filepath.Join(workDir, ".venv")
	runFixtureCommand(t, workDir, nil, uvSystemPythonPath, "-m", "venv", "--without-pip", "--system-site-packages", venv)
	writeFile(t, filepath.Join(fixtureSitePackages(t, filepath.Join(venv, "bin", "python")), "weft_fixture_image.pth"), imageSite+"\n")
	if home := probedVenvHome(t); !venvMatchesSystemContract(venv, uvSystemPythonPath, home) {
		t.Fatalf("fixture .venv is not on the image interpreter's home %q", home)
	}
}

func newUVFixture(t *testing.T, wheels ...fixtureDist) *uvFixture {
	t.Helper()
	if _, err := exec.LookPath("uv"); err != nil {
		t.Skip("uv not available")
	}
	base := setFixtureBasePython(t)
	wheelhouse := t.TempDir()
	for _, w := range wheels {
		writeFixtureWheel(t, wheelhouse, w)
	}
	for _, name := range []string{
		"UV_PYTHON", "UV_NO_SYNC", "UV_LOCKED", "UV_FROZEN", "UV_PROJECT_ENVIRONMENT",
		"UV_INDEX", "UV_INDEX_URL", "UV_DEFAULT_INDEX", "UV_EXTRA_INDEX_URL",
		"UV_SYSTEM_PYTHON", "UV_PYTHON_PREFERENCE", "UV_CONFIG_FILE",
		"VIRTUAL_ENV", "PYTHONPATH", "PYTHONHOME", "PYTHONNOUSERSITE",
	} {
		t.Setenv(name, "")
		if err := os.Unsetenv(name); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("UV_CACHE_DIR", t.TempDir())
	t.Setenv("XDG_CONFIG_HOME", t.TempDir())
	t.Setenv("UV_OFFLINE", "1")
	t.Setenv("UV_NO_INDEX", "1")
	t.Setenv("UV_FIND_LINKS", wheelhouse)
	t.Setenv("UV_PYTHON_DOWNLOADS", "never")
	return &uvFixture{base: base}
}

func (f *uvFixture) image(t *testing.T, dists ...fixtureDist) string {
	t.Helper()
	return newImageInterpreter(t, f.base, dists...)
}

// project writes a virtual uv project and locks it with uv itself, offline,
// on the fixture interpreter. A non-empty imageSite also creates the
// project's .venv on the image interpreter (writeImageVenv). Its registry
// packages resolve from the private wheelhouse, an origin that does not
// establish which artifact the image provides, so the project never reuses
// image packages; uv installs every locked package.
func (f *uvFixture) project(t *testing.T, imageSite string, dependencies ...string) string {
	t.Helper()
	dir := t.TempDir()
	if imageSite != "" {
		writeImageVenv(t, dir, imageSite)
	}
	f.lockProject(t, dir, false, "", dependencies...)
	return dir
}

// canonicalProject is project with every registry package locked as uv
// locks it from its canonical publisher: a CUDA local-label build from the
// PyTorch index of that variant (declared in pyproject.toml), any other
// release from PyPI. uv then validates the lock offline against those
// indexes, but cannot download from them, so only a sync that reuses every
// locked package from the image can run.
func (f *uvFixture) canonicalProject(t *testing.T, imageSite string, dependencies ...string) string {
	t.Helper()
	dir := t.TempDir()
	if imageSite != "" {
		writeImageVenv(t, dir, imageSite)
	}
	f.lockProject(t, dir, true, "", dependencies...)
	return dir
}

var fixtureCUDALabelRe = regexp.MustCompile(`\+(cu\d+)\b`)

// lockProject writes dir/pyproject.toml and locks it offline from the
// wheelhouse. canonical then rewrites the lock's registry packages to their
// canonical publishers and lets uv see those indexes.
func (f *uvFixture) lockProject(t *testing.T, dir string, canonical bool, requiresPython string, dependencies ...string) {
	t.Helper()
	quoted := make([]string, len(dependencies))
	indexes := map[string]bool{}
	for i, dep := range dependencies {
		quoted[i] = strconv.Quote(dep)
		if m := fixtureCUDALabelRe.FindStringSubmatch(dep); m != nil {
			indexes[m[1]] = true
		}
	}
	pyproject := "[project]\nname = \"locked-torch\"\nversion = \"0.1.0\"\n"
	if requiresPython != "" {
		pyproject += "requires-python = " + strconv.Quote(requiresPython) + "\n"
	}
	pyproject += "dependencies = [" + strings.Join(quoted, ", ") + "]\n"
	if canonical {
		for variant := range indexes {
			pyproject += "\n[[tool.uv.index]]\nurl = \"https://download.pytorch.org/whl/" + variant + "\"\n"
		}
	}
	writeFile(t, filepath.Join(dir, "pyproject.toml"), pyproject)
	runFixtureCommand(t, dir, []string{"UV_PYTHON=" + f.base, "UV_NO_INDEX=1"}, "uv", "lock", "--offline")
	if canonical {
		canonicalizeFixtureLock(t, dir)
		// uv validates a registry package only against configured indexes:
		// PyPI by default and the PyTorch indexes pyproject.toml declares.
		// UV_OFFLINE keeps every check and sync from reaching them.
		t.Setenv("UV_NO_INDEX", "false")
	}
}

var (
	fixtureLockVersionRe  = regexp.MustCompile(`^version = "([^"]+)"$`)
	fixtureLockRegistryRe = regexp.MustCompile(`^source = \{ registry = "[^"]*" \}$`)
	fixtureLockArtifactRe = regexp.MustCompile(`\{ (?:path|url|filename) = "([^"]+)"`)
)

// canonicalizeFixtureLock rewrites each wheelhouse registry package in
// dir/uv.lock to the source and wheel URL uv records for the same release
// from its canonical publisher.
func canonicalizeFixtureLock(t *testing.T, dir string) {
	t.Helper()
	path := filepath.Join(dir, "uv.lock")
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(string(data), "\n")
	var registry, files string
	inRegistryPackage := false
	rewritten := 0
	for i, line := range lines {
		switch {
		case line == "[[package]]":
			registry, files, inRegistryPackage = "", "", false
		case fixtureLockVersionRe.MatchString(line):
			version := fixtureLockVersionRe.FindStringSubmatch(line)[1]
			if m := fixtureCUDALabelRe.FindStringSubmatch(version); m != nil {
				registry, files = "https://download.pytorch.org/whl/"+m[1], "https://download.pytorch.org/whl/"+m[1]+"/"
			} else {
				registry, files = "https://pypi.org/simple", "https://files.pythonhosted.org/packages/00/00/"
			}
		case fixtureLockRegistryRe.MatchString(line) && registry != "":
			lines[i] = "source = { registry = \"" + registry + "\" }"
			inRegistryPackage = true
			rewritten++
		case inRegistryPackage && fixtureLockArtifactRe.MatchString(line):
			file := filepath.Base(strings.TrimPrefix(fixtureLockArtifactRe.FindStringSubmatch(line)[1], "file://"))
			lines[i] = fixtureLockArtifactRe.ReplaceAllLiteralString(line, "{ url = \""+files+strings.ReplaceAll(file, "+", "%2B")+"\"")
		}
	}
	if rewritten == 0 {
		t.Fatalf("uv.lock has no wheelhouse registry package to canonicalize:\n%s", data)
	}
	writeFile(t, path, strings.Join(lines, "\n"))
}

// reportScript imports the workload's torch (and torchvision when present)
// and records the versions, the artifact identity torch carries, and the
// directory torch was imported from.
const reportScript = `import json, os
import torch
report = {"torch": torch.__version__, "torch_origin": getattr(torch, "ORIGIN", ""), "torch_path": os.path.realpath(os.path.dirname(os.path.dirname(torch.__file__)))}
try:
    import torchvision
except ImportError:
    pass
else:
    report["torchvision"] = torchvision.__version__
with open(os.environ["WORKLOAD_REPORT"], "w") as f:
    json.dump(report, f)
`

type workloadReport struct {
	Torch       string `json:"torch"`
	TorchOrigin string `json:"torch_origin"`
	TorchPath   string `json:"torch_path"`
	Torchvision string `json:"torchvision"`
}

// runWorkload runs command through RunSingleJob — setup, uv run environment,
// and the command — and returns what the workload imported.
func runWorkload(t *testing.T, jobID int64, workDir, command string) workloadReport {
	t.Helper()
	disableInheritedSSHShellStartup(t)
	report := filepath.Join(t.TempDir(), "report.json")
	t.Setenv("WORKLOAD_REPORT", report)
	logDir := t.TempDir()
	ei, err := RunSingleJob(context.Background(), SingleJobConfig{
		JobID:      jobID,
		Job:        opsqueue.CommandJob{Cmd: command},
		WorkingDir: workDir,
		LogDir:     logDir,
		SkipProbes: true,
	})
	log, _ := os.ReadFile(NewJobPaths(logDir, jobID).Log)
	if err != nil || ei.ExitCode != 0 {
		t.Fatalf("RunSingleJob: exit=%+v err=%v\n%s", ei, err, log)
	}
	data, err := os.ReadFile(report)
	if err != nil {
		t.Fatalf("workload report: %v\n%s", err, log)
	}
	var got workloadReport
	if err := json.Unmarshal(data, &got); err != nil {
		t.Fatal(err)
	}
	return got
}

func venvSite(t *testing.T, workDir string) string {
	t.Helper()
	return fixtureSitePackages(t, filepath.Join(workDir, ".venv", "bin", "python"))
}

// wb323: uv.lock resolves torch 2.10.0 and the image provides torch
// 2.7.0+cu128. The workload must import the locked torch, installed into its
// project environment, not the image torch its .venv can also see.
func TestRunSingleJobImportsLockedTorchWhenImageTorchDiffers(t *testing.T) {
	f := newUVFixture(t, dist("torch", "2.10.0"))
	imageSite := f.image(t, dist("torch", fixtureImageTorch))
	workDir := f.project(t, imageSite, "torch==2.10.0")
	writeFile(t, filepath.Join(workDir, "report.py"), reportScript)

	got := runWorkload(t, 32301, workDir, "uv run --locked python report.py")

	if got.Torch != "2.10.0" || got.TorchPath != venvSite(t, workDir) {
		t.Fatalf("workload imported torch %s from %s, want locked 2.10.0 from the project .venv", got.Torch, got.TorchPath)
	}
}

// Positive control: a lock that resolves the image's own torch build from
// the PyTorch index reuses the image distribution through setup and the
// workload's uv run. (uv could not install the locked wheel offline, so the
// job only succeeds by reusing the image.)
func TestRunSingleJobReusesConformingImageTorch(t *testing.T) {
	f := newUVFixture(t, dist("torch", fixtureImageTorch))
	imageSite := f.image(t, dist("torch", fixtureImageTorch))
	workDir := f.canonicalProject(t, imageSite, "torch=="+fixtureImageTorch)
	writeFile(t, filepath.Join(workDir, "report.py"), reportScript)

	got := runWorkload(t, 32302, workDir, "uv run python report.py")

	// uv run without the shortcut's UV_NO_SYNC would install the locked
	// wheel into .venv, which precedes the image packages.
	if got.Torch != fixtureImageTorch || got.TorchPath != imageSite {
		t.Fatalf("workload imported torch %s from %s, want the image's %s from %s", got.Torch, got.TorchPath, fixtureImageTorch, imageSite)
	}
}

// A lock can name a custom torch artifact with exactly the image's name,
// version and CUDA label. The image's matching version is no evidence that
// it provides that artifact, so setup must install the locked one and the
// workload must import its content, not the image's.
func TestRunSingleJobInstallsSameVersionCustomTorch(t *testing.T) {
	skipSlowInShort(t)
	custom := fixtureDist{name: "torch", version: fixtureImageTorch, origin: "custom-artifact"}
	image := fixtureDist{name: "torch", version: fixtureImageTorch, origin: "image"}
	t.Run("direct wheel", func(t *testing.T) {
		f := newUVFixture(t)
		imageSite := f.image(t, image)
		wheels := t.TempDir()
		writeFixtureWheel(t, wheels, custom)
		workDir := f.project(t, imageSite, "torch @ file://"+filepath.ToSlash(filepath.Join(wheels, custom.stem()+"-py3-none-any.whl")))
		writeFile(t, filepath.Join(workDir, "report.py"), reportScript)

		got := runWorkload(t, 32307, workDir, "uv run python report.py")

		if got.TorchOrigin != custom.origin || got.Torch != fixtureImageTorch || got.TorchPath != venvSite(t, workDir) {
			t.Fatalf("workload imported torch %s (%q) from %s, want the locked %s wheel (%q) in the project .venv", got.Torch, got.TorchOrigin, got.TorchPath, fixtureImageTorch, custom.origin)
		}
	})
	t.Run("local project", func(t *testing.T) {
		f := newUVFixture(t)
		imageSite := f.image(t, image)
		project := writeLocalTorchProject(t, custom)
		workDir := f.project(t, imageSite, "torch @ file://"+filepath.ToSlash(project))
		writeFile(t, filepath.Join(workDir, "report.py"), reportScript)

		got := runWorkload(t, 32308, workDir, "uv run python report.py")

		if got.TorchOrigin != custom.origin || got.Torch != fixtureImageTorch || got.TorchPath != venvSite(t, workDir) {
			t.Fatalf("workload imported torch %s (%q) from %s, want the locked local project %s (%q) in the project .venv", got.Torch, got.TorchOrigin, got.TorchPath, fixtureImageTorch, custom.origin)
		}
	})
	t.Run("editable project", func(t *testing.T) {
		// uv installs an editable project through PEP 660, which the fixture
		// backend does not build; the decision is the setup's consumer.
		f := newUVFixture(t)
		f.image(t, image)
		project := writeLocalTorchProject(t, custom)
		workDir := t.TempDir()
		writeFile(t, filepath.Join(workDir, "pyproject.toml"), "[project]\nname = \"locked-torch\"\nversion = \"0.1.0\"\ndependencies = [\"torch\"]\n\n[tool.uv.sources]\ntorch = { path = "+strconv.Quote(project)+", editable = true }\n")
		runFixtureCommand(t, workDir, []string{"UV_PYTHON=" + f.base, "UV_NO_INDEX=1"}, "uv", "lock", "--offline")
		if decision, err := decideSystemTorch(context.Background(), workDir, "uv run python report.py", nil); err != nil || decision.candidate {
			t.Fatalf("editable torch %s reused the image: shortcut=%v err=%v", fixtureImageTorch, decision.candidate, err)
		}
	})
}

// writeLocalTorchProject writes a local torch project of d's name, version
// and content. Its in-tree build backend returns d's prebuilt wheel, so uv
// builds it offline without a build dependency.
func writeLocalTorchProject(t *testing.T, d fixtureDist) string {
	t.Helper()
	project := filepath.Join(t.TempDir(), "vendor-torch")
	if err := os.MkdirAll(filepath.Join(project, "prebuilt"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeFixtureWheel(t, filepath.Join(project, "prebuilt"), d)
	wheel := d.stem() + "-py3-none-any.whl"
	writeFile(t, filepath.Join(project, "pyproject.toml"), "[project]\nname = \""+d.name+"\"\nversion = \""+d.version+"\"\n\n[build-system]\nrequires = []\nbuild-backend = \"weft_fixture_backend\"\nbackend-path = [\".\"]\n")
	writeFile(t, filepath.Join(project, "weft_fixture_backend.py"), `import os, shutil
WHEEL = `+strconv.Quote(wheel)+`
def build_wheel(wheel_directory, config_settings=None, metadata_directory=None):
    shutil.copy(os.path.join(os.path.dirname(os.path.abspath(__file__)), "prebuilt", WHEEL), wheel_directory)
    return WHEEL
`)
	return project
}

// Image reuse omits every lock-listed image package, so each must conform:
// matching torch does not justify skipping a mismatched torchvision.
func TestRunSingleJobInstallsLockedTorchvisionTheImageMismatches(t *testing.T) {
	skipSlowInShort(t)
	f := newUVFixture(t, dist("torch", fixtureImageTorch), dist("torchvision", "0.22.0+cu128"))
	imageSite := f.image(t, dist("torch", fixtureImageTorch), dist("torchvision", "0.21.0+cu126"))
	workDir := f.project(t, imageSite, "torch=="+fixtureImageTorch, "torchvision==0.22.0+cu128")
	writeFile(t, filepath.Join(workDir, "report.py"), reportScript)

	got := runWorkload(t, 32303, workDir, "uv run python report.py")

	if got.Torch != fixtureImageTorch || got.Torchvision != "0.22.0+cu128" {
		t.Fatalf("workload imported torch %s, torchvision %s; want locked %s, 0.22.0+cu128", got.Torch, got.Torchvision, fixtureImageTorch)
	}
}

// A lock that resolves torch per platform fork has no single runtime pin.
// Its first torch entry matches the image, which placement's heuristic pin
// reports, but uv installs the entry for the running platform.
func TestRunSingleJobDeclinesForkedTorchLock(t *testing.T) {
	skipSlowInShort(t)
	f := newUVFixture(t, dist("torch", fixtureImageTorch), dist("torch", "2.10.0"))
	imageSite := f.image(t, dist("torch", fixtureImageTorch))
	platform := runFixtureCommand(t, "", nil, f.base, "-I", "-c", "import sys; print(sys.platform)")
	workDir := f.project(t, imageSite,
		"torch==2.10.0; sys_platform == '"+platform+"'",
		"torch=="+fixtureImageTorch+"; sys_platform != '"+platform+"'")
	if pin := dataloc.ScanTorchPin(workDir); pin == nil || pin.Version != fixtureImageTorch {
		t.Fatalf("fixture lock's first torch entry = %+v, want the image build %s", pin, fixtureImageTorch)
	}
	writeFile(t, filepath.Join(workDir, "report.py"), reportScript)

	got := runWorkload(t, 32304, workDir, "uv run python report.py")

	if got.Torch != "2.10.0" {
		t.Fatalf("workload imported torch %s from %s, want 2.10.0, the lock entry for %s", got.Torch, got.TorchPath, platform)
	}
}

// A stale torch installed in .venv shadows the matching image distribution.
// Setup must not skip the locked install on that .venv. The workload runs the
// project interpreter directly, so no later uv run sync can repair a skipped
// install; TestUVNoSyncRequiresAppliedShortcutAndEffectiveImagePackages
// covers the uv run side.
func TestRunSingleJobInstallsLockedTorchOverShadowingVenvTorch(t *testing.T) {
	skipSlowInShort(t)
	f := newUVFixture(t, dist("torch", fixtureImageTorch))
	imageSite := f.image(t, dist("torch", fixtureImageTorch))
	workDir := f.project(t, imageSite, "torch=="+fixtureImageTorch)
	installFixtureDist(t, venvSite(t, workDir), dist("torch", "2.6.0"))
	writeFile(t, filepath.Join(workDir, "report.py"), reportScript)

	got := runWorkload(t, 32305, workDir, ".venv/bin/python report.py")

	if got.Torch != fixtureImageTorch || got.TorchPath != venvSite(t, workDir) {
		t.Fatalf("workload imported torch %s from %s, want locked %s installed in the project .venv", got.Torch, got.TorchPath, fixtureImageTorch)
	}
}

// A direct PEP 723 script owns its environment (decision 0023): the project
// lock, which matches the image, prepares nothing, and the script imports
// the torch its own metadata resolves.
func TestRunSingleJobDirectPEP723ScriptOwnsItsEnvironment(t *testing.T) {
	skipSlowInShort(t)
	f := newUVFixture(t, dist("torch", fixtureImageTorch), dist("torch", "2.10.0"))
	f.image(t, dist("torch", fixtureImageTorch))
	workDir := f.project(t, "", "torch=="+fixtureImageTorch)
	writeFile(t, filepath.Join(workDir, "script.py"), "# /// script\n# dependencies = [\"torch==2.10.0\"]\n# ///\n"+reportScript)

	got := runWorkload(t, 32306, workDir, "uv run script.py")

	if got.Torch != "2.10.0" {
		t.Fatalf("script imported torch %s from %s, want 2.10.0 from its own metadata", got.Torch, got.TorchPath)
	}
	if _, err := os.Stat(filepath.Join(workDir, ".venv")); !os.IsNotExist(err) {
		t.Fatalf("project environment was prepared for a script-owned job: %v", err)
	}
}

func TestSystemTorchDecisionRequiresEveryOmittedPackageToConform(t *testing.T) {
	locked := []fixtureDist{
		dist("torch", "2.8.0"),
		dist("torchvision", "0.23.0"),
		dist("nvidia-cuda-runtime-cu12", "12.8.90"),
		dist("triton", "3.4.0"),
	}
	f := newUVFixture(t, locked...)
	// A PyPI torch lock: its build is the CUDA variant the runtime library
	// names (cu128).
	workDir := f.canonicalProject(t, "", "torch==2.8.0", "torchvision==0.23.0", "nvidia-cuda-runtime-cu12==12.8.90", "triton==3.4.0")
	conforming := []fixtureDist{
		dist("torch", "2.8.0+cu128"),
		dist("torchvision", "0.23.0+cu128"),
		dist("nvidia-cuda-runtime-cu12", "12.8.90"),
		dist("triton", "3.4.0"),
	}
	with := func(index int, d fixtureDist) []fixtureDist {
		image := append([]fixtureDist(nil), conforming...)
		image[index] = d
		return image
	}
	for _, tc := range []struct {
		name  string
		image []fixtureDist
		want  bool
	}{
		{name: "every omitted package is the locked release and build", image: conforming, want: true},
		{name: "image torch is another release", image: with(0, dist("torch", "2.10.0+cu128"))},
		{name: "image torch is another CUDA build", image: with(0, dist("torch", "2.8.0+cu126"))},
		{name: "image torch has no build label", image: with(0, dist("torch", "2.8.0"))},
		{name: "image torch metadata without its package", image: with(0, fixtureDist{name: "torch", version: "2.8.0+cu128", metadataOnly: true})},
		{name: "image torchvision differs", image: with(1, dist("torchvision", "0.22.0+cu128"))},
		{name: "image CUDA runtime differs", image: with(2, dist("nvidia-cuda-runtime-cu12", "12.8.57"))},
		{name: "image CUDA runtime metadata without its library tree", image: with(2, fixtureDist{name: "nvidia-cuda-runtime-cu12", version: "12.8.90", metadataOnly: true})},
		{name: "image CUDA runtime as a regular nvidia package", image: with(2, fixtureDist{name: "nvidia-cuda-runtime-cu12", version: "12.8.90", nvidiaInit: true}), want: true},
		{name: "image lacks triton", image: conforming[:3]},
		{name: "image lacks torch", image: conforming[1:]},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.image(t, tc.image...)
			decision, err := decideSystemTorch(context.Background(), workDir, "uv run python train.py", nil)
			if err != nil {
				t.Fatal(err)
			}
			if decision.candidate != tc.want {
				t.Fatalf("shortcut=%v, want %v; %s", decision.candidate, tc.want, decision.reason)
			}
		})
	}
	t.Run("image CUDA runtime tree escapes through a symlink", func(t *testing.T) {
		site := f.image(t, conforming...)
		tree := filepath.Join(site, "nvidia", "cuda_runtime")
		outside := filepath.Join(t.TempDir(), "cuda_runtime")
		if err := os.Rename(tree, outside); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(outside, tree); err != nil {
			t.Fatal(err)
		}
		if decision, err := decideSystemTorch(context.Background(), workDir, "uv run python train.py", nil); err != nil || decision.candidate {
			t.Fatalf("shortcut=%v err=%v for a CUDA runtime tree outside the image distribution", decision.candidate, err)
		}
	})
	t.Run("lock resolves from the private wheelhouse", func(t *testing.T) {
		// The same releases and image, locked from a registry that does not
		// establish which artifact the image provides.
		f.image(t, conforming...)
		wheelhouse := f.project(t, "", "torch==2.8.0", "torchvision==0.23.0", "nvidia-cuda-runtime-cu12==12.8.90", "triton==3.4.0")
		if decision, err := decideSystemTorch(context.Background(), wheelhouse, "uv run python train.py", nil); err != nil || decision.candidate {
			t.Fatalf("shortcut=%v err=%v for a wheelhouse lock", decision.candidate, err)
		}
	})
	t.Run("image interpreter cannot be probed", func(t *testing.T) {
		broken := filepath.Join(t.TempDir(), "python")
		writeExecutable(t, broken, "#!/bin/sh\nexit 1\n")
		uvSystemPythonPath = broken
		if decision, err := decideSystemTorch(context.Background(), workDir, "uv run python train.py", nil); err != nil || decision.candidate {
			t.Fatalf("shortcut=%v err=%v without image evidence", decision.candidate, err)
		}
	})
}

func TestSystemTorchDecisionHonorsInterpreterRequests(t *testing.T) {
	f := newUVFixture(t, dist("torch", fixtureImageTorch))
	f.image(t, dist("torch", fixtureImageTorch))
	versions := strings.Fields(runFixtureCommand(t, "", nil, f.base, "-I", "-c",
		"import sys; v = sys.version_info; print('%d.%d %d.%d.%d %d.%d.%d' % (v.major, v.minor, v.major, v.minor, v.micro, v.major, v.minor, v.micro + 1))"))
	minor, patch, nextPatch := versions[0], versions[1], versions[2]
	for _, tc := range []struct {
		name           string
		pythonVersion  string
		requiresPython string
		script         string
		want           bool
	}{
		{name: "no interpreter request", want: true},
		{name: ".python-version names the image minor", pythonVersion: minor, want: true},
		{name: ".python-version names the image patch", pythonVersion: patch, want: true},
		{name: ".python-version names another patch", pythonVersion: nextPatch},
		{name: ".python-version names an absent interpreter", pythonVersion: "99.99"},
		{name: "project requires-python admits the image", requiresPython: ">=" + minor, want: true},
		{name: "referenced script requires-python excludes the image", script: "# /// script\n# requires-python = \"<" + minor + "\"\n# dependencies = [\"torch\"]\n# ///\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			workDir := t.TempDir()
			f.lockProject(t, workDir, true, tc.requiresPython, "torch=="+fixtureImageTorch)
			if tc.pythonVersion != "" {
				writeFile(t, filepath.Join(workDir, ".python-version"), tc.pythonVersion+"\n")
			}
			if tc.script != "" {
				writeFile(t, filepath.Join(workDir, "train.py"), tc.script)
			}
			decision, err := decideSystemTorch(context.Background(), workDir, "python train.py", nil)
			if err != nil {
				t.Fatal(err)
			}
			if decision.candidate != tc.want {
				t.Fatalf("shortcut=%v, want %v; %s", decision.candidate, tc.want, decision.reason)
			}
		})
	}
	t.Run("project requires-python excludes the image", func(t *testing.T) {
		workDir := f.canonicalProject(t, "", "torch=="+fixtureImageTorch)
		writeFile(t, filepath.Join(workDir, "pyproject.toml"), "[project]\nname = \"locked-torch\"\nversion = \"0.1.0\"\nrequires-python = \"<"+minor+"\"\ndependencies = [\"torch=="+fixtureImageTorch+"\"]\n")
		if decision, err := decideSystemTorch(context.Background(), workDir, "python train.py", nil); err != nil || decision.candidate {
			t.Fatalf("shortcut=%v err=%v for an excluded image interpreter", decision.candidate, err)
		}
	})
}

// A lock that no longer matches pyproject.toml is not the runtime `uv sync`
// would install.
func TestSystemTorchDecisionRequiresCurrentLock(t *testing.T) {
	f := newUVFixture(t, dist("torch", fixtureImageTorch))
	f.image(t, dist("torch", fixtureImageTorch))
	workDir := f.canonicalProject(t, "", "torch=="+fixtureImageTorch)
	if decision, err := decideSystemTorch(context.Background(), workDir, "uv run python train.py", nil); err != nil || !decision.candidate {
		t.Fatalf("current lock: shortcut=%v err=%v; %s", decision.candidate, err, decision.reason)
	}
	writeFile(t, filepath.Join(workDir, "pyproject.toml"), "[project]\nname = \"locked-torch\"\nversion = \"0.1.0\"\ndependencies = [\"torch>=2.7\"]\n")
	if decision, err := decideSystemTorch(context.Background(), workDir, "uv run python train.py", nil); err != nil || decision.candidate {
		t.Fatalf("stale lock: shortcut=%v err=%v", decision.candidate, err)
	}
}

// An explicit interpreter or project environment belongs to the job: setup
// keeps the submitted sync and environment, and nothing is recorded for the
// workload to skip its sync.
func TestSystemTorchShortcutKeepsExplicitJobEnvironment(t *testing.T) {
	f := newUVFixture(t, dist("torch", fixtureImageTorch))
	imageSite := f.image(t, dist("torch", fixtureImageTorch))
	workDir := f.canonicalProject(t, imageSite, "torch=="+fixtureImageTorch)
	const command = "uv run python train.py"
	if decision, err := decideSystemTorch(context.Background(), workDir, command, nil); err != nil || !decision.candidate {
		t.Fatalf("fixture does not conform without an explicit environment: shortcut=%v err=%v; %s", decision.candidate, err, decision.reason)
	}
	for _, env := range [][]string{
		{"UV_PYTHON=" + f.base},
		{"UV_PROJECT_ENVIRONMENT=" + filepath.Join(t.TempDir(), "env")},
	} {
		plan, err := prepareUVSyncEnvironment(context.Background(), workDir, "uv sync", env, "", command)
		if err != nil {
			t.Fatal(err)
		}
		if plan.command != "uv sync" || plan.marker != nil || len(plan.env) != 1 || plan.env[0] != env[0] {
			t.Fatalf("%v replaced: command=%q env=%v marker=%v", env, plan.command, plan.env, plan.marker)
		}
	}
}

// UV_NO_SYNC follows the setup that applied the shortcut only while the
// workload's .venv still imports the image packages setup omitted.
func TestUVNoSyncRequiresAppliedShortcutAndEffectiveImagePackages(t *testing.T) {
	skipSlowInShort(t)
	f := newUVFixture(t, dist("torch", fixtureImageTorch))
	imageSite := f.image(t, dist("torch", fixtureImageTorch))
	workDir := f.canonicalProject(t, imageSite, "torch=="+fixtureImageTorch)
	const command = "uv run python train.py"
	var note string
	noSync := func(env []string, command string) bool {
		t.Helper()
		additions, withheld, err := uvRunEnvAdditions(context.Background(), workDir, "uv sync", env, command)
		if err != nil {
			t.Fatal(err)
		}
		note = withheld
		return len(additions) > 0
	}
	if noSync(nil, command) {
		t.Fatal("UV_NO_SYNC before any setup applied the shortcut")
	}
	logDir := t.TempDir()
	if _, err := RunSetupCommand("uv sync", 32311, workDir, nil, NewJobPaths(logDir, 32311), 2*time.Minute, command); err != nil {
		log, _ := os.ReadFile(NewJobPaths(logDir, 32311).Log)
		t.Fatalf("setup: %v\n%s", err, log)
	}
	if !noSync(nil, command) {
		log, _ := os.ReadFile(NewJobPaths(logDir, 32311).Log)
		t.Fatalf("applied shortcut withheld UV_NO_SYNC (%s)\n%s", note, log)
	}
	if noSync(nil, "uv run python other.py") {
		t.Fatal("UV_NO_SYNC for a command setup did not prepare")
	}
	if noSync([]string{"UV_PYTHON=" + f.base}, command) {
		t.Fatal("UV_NO_SYNC with an explicit workload interpreter")
	}
	installFixtureDist(t, venvSite(t, workDir), dist("torch", "2.6.0"))
	if noSync(nil, command) {
		t.Fatal("UV_NO_SYNC while .venv torch shadows the image torch")
	}
}

// effectiveNvidiaScript reports what the interpreter, started the way the
// workload starts it, loads for the CUDA runtime: the file `import
// nvidia.cuda_runtime` loads, and the first nvidia/cuda_runtime/lib library
// on sys.path, the way torch preloads its CUDA libraries.
const effectiveNvidiaScript = `import glob, json, os, sys
import nvidia.cuda_runtime as lib
loaded = getattr(lib, "__file__", None) or list(lib.__path__)[0]
native = ""
for entry in sys.path:
    hits = sorted(glob.glob(os.path.join(entry, "nvidia", "cuda_runtime", "lib", "*.so*")))
    if hits:
        native = hits[0]
        break
print(json.dumps({"import": os.path.realpath(loaded), "native": os.path.realpath(native) if native else ""}))`

// An image NVIDIA runtime distribution has no import name the probe can ask
// for, and a code-only nvidia tree — a PYTHONPATH entry, a .venv directory,
// a working-directory package, none with distribution metadata — can shadow
// it while the image metadata stays first on sys.path. Image reuse must
// follow the trees the workload interpreter actually loads, at setup and at
// workload validation, while a genuine image namespace (and unrelated
// packages sharing it) still reuses the image.
func TestSystemTorchReuseRequiresImageOwnedNvidiaTrees(t *testing.T) {
	skipSlowInShort(t)
	f := newUVFixture(t, dist("torch", "2.8.0"), dist("nvidia-cuda-runtime-cu12", "12.8.90"))
	const command = "uv run python train.py"
	codeOnly := nvidiaLibraryFiles("cuda_runtime", "shadow\n")
	pythonPath := func(files [][2]string) func(*testing.T, string) []string {
		return func(t *testing.T, _ string) []string {
			dir := t.TempDir()
			writeTreeFiles(t, dir, files)
			return []string{"PYTHONPATH=" + dir}
		}
	}
	inVenv := func(files [][2]string) func(*testing.T, string) []string {
		return func(t *testing.T, workDir string) []string {
			writeTreeFiles(t, venvSite(t, workDir), files)
			return nil
		}
	}
	for _, tc := range []struct {
		name string
		// nvidiaInit installs the image runtime with nvidia/__init__.py.
		nvidiaInit bool
		// shadow adds a tree after setup and returns the job environment.
		shadow func(t *testing.T, workDir string) []string
		reuse  bool
	}{
		{name: "image namespace tree", reuse: true},
		{name: "image regular nvidia package", nvidiaInit: true, reuse: true},
		{name: "unrelated package sharing the nvidia namespace in .venv", shadow: inVenv(nvidiaLibraryFiles("dali", "dali\n")), reuse: true},
		{name: "code-only tree on PYTHONPATH", shadow: pythonPath(codeOnly)},
		{name: "code-only tree in .venv", shadow: inVenv(codeOnly)},
		{name: "code-only tree in the working directory", shadow: func(t *testing.T, workDir string) []string {
			writeTreeFiles(t, workDir, codeOnly)
			return nil
		}},
		{name: "module shadowing the namespace child on PYTHONPATH", shadow: pythonPath([][2]string{{"nvidia/cuda_runtime.py", ""}})},
		{name: "native library tree on PYTHONPATH beside a regular image package", nvidiaInit: true,
			shadow: pythonPath([][2]string{{"nvidia/cuda_runtime/lib/libcuda_runtime.so", "shadow\n"}})},
	} {
		t.Run(tc.name, func(t *testing.T) {
			imageSite := f.image(t, dist("torch", "2.8.0+cu128"), fixtureDist{name: "nvidia-cuda-runtime-cu12", version: "12.8.90", nvidiaInit: tc.nvidiaInit})
			workDir := f.canonicalProject(t, imageSite, "torch==2.8.0", "nvidia-cuda-runtime-cu12==12.8.90")
			logDir := t.TempDir()
			if _, err := RunSetupCommand("uv sync", 32320, workDir, nil, NewJobPaths(logDir, 32320), 2*time.Minute, command); err != nil {
				log, _ := os.ReadFile(NewJobPaths(logDir, 32320).Log)
				t.Fatalf("setup: %v\n%s", err, log)
			}
			if additions, note, err := uvRunEnvAdditions(context.Background(), workDir, "uv sync", nil, command); err != nil || len(additions) == 0 {
				log, _ := os.ReadFile(NewJobPaths(logDir, 32320).Log)
				t.Fatalf("image tree alone was not reused: %v (%s)\n%s", err, note, log)
			}
			var env []string
			if tc.shadow != nil {
				env = tc.shadow(t, workDir)
			}

			var loaded struct{ Import, Native string }
			out := runFixtureCommand(t, workDir, env, filepath.Join(workDir, ".venv", "bin", "python"), "-c", effectiveNvidiaScript)
			if err := json.Unmarshal([]byte(lastLine([]byte(out))), &loaded); err != nil {
				t.Fatalf("effective CUDA runtime: %v\n%s", err, out)
			}
			fromImage := strings.HasPrefix(loaded.Import, imageSite+string(filepath.Separator)) && strings.HasPrefix(loaded.Native, imageSite+string(filepath.Separator))
			if fromImage != tc.reuse {
				t.Fatalf("workload loads CUDA runtime %+v; image tree effective=%v, want %v", loaded, fromImage, tc.reuse)
			}

			// Workload validation of the applied shortcut.
			additions, note, err := uvRunEnvAdditions(context.Background(), workDir, "uv sync", env, command)
			if err != nil {
				t.Fatal(err)
			}
			if (len(additions) > 0) != tc.reuse {
				t.Fatalf("workload UV_NO_SYNC=%v, want %v (%s)", len(additions) > 0, tc.reuse, note)
			}
			// The next setup on the same environment.
			plan, err := prepareUVSyncEnvironment(context.Background(), workDir, "uv sync", env, "", command)
			if err != nil {
				t.Fatal(err)
			}
			if (plan.marker != nil) != tc.reuse {
				t.Fatalf("setup reuses image packages=%v, want %v (%s)", plan.marker != nil, tc.reuse, plan.note)
			}
		})
	}
}
