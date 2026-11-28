package dataloc

import (
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestScanTorchPin_UVLockWheelURL(t *testing.T) {
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "uv.lock"), `
[[package]]
name = "torch"
version = "2.6.0"
source = { registry = "https://download.pytorch.org/whl/cu128" }
wheels = [
    { url = "https://download.pytorch.org/whl/cu128/torch-2.6.0%2Bcu128-cp312-cp312-linux_x86_64.whl" },
]
`)
	pin := ScanTorchPin(dir)
	if pin == nil {
		t.Fatalf("expected pin, got nil")
	}
	if pin.Version != "2.6.0" {
		t.Errorf("Version = %q, want %q", pin.Version, "2.6.0")
	}
	if pin.CudaVariant != "cu128" {
		t.Errorf("CudaVariant = %q, want %q", pin.CudaVariant, "cu128")
	}
}

func TestScanTorchPin_UVLockNvidiaRuntime(t *testing.T) {
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "uv.lock"), `
[[package]]
name = "torch"
version = "2.10.0"
source = { registry = "https://pypi.org/simple" }
wheels = [
    { url = "https://files.pythonhosted.org/packages/foo/torch-2.10.0-cp312-linux_x86_64.whl" },
]

[[package]]
name = "nvidia-cuda-runtime-cu12"
version = "12.8.90"
`)
	pin := ScanTorchPin(dir)
	if pin == nil {
		t.Fatalf("expected pin, got nil")
	}
	if pin.Version != "2.10.0" {
		t.Errorf("Version = %q", pin.Version)
	}
	if pin.CudaVariant != "cu128" {
		t.Errorf("CudaVariant = %q, want cu128", pin.CudaVariant)
	}
	if got := TorchMinCUDAVersion(dir); got != "12.8" {
		t.Errorf("TorchMinCUDAVersion = %q, want 12.8", got)
	}
}

func TestScanTorchPin_UVLockNvidiaCUDA13Deps(t *testing.T) {
	dir := t.TempDir()
	// A CUDA 13 stack ships nvidia-*-cu13 runtime packages. The scanner's
	// nvidia matcher must recognize the open -cuNN suffix, not just cu12, or
	// the variant silently comes back empty and cloud placement loses its
	// driver floor. nvidia-nccl-cu13 is present to confirm it is ignored: its
	// version (2.x, the NCCL version) does not track the CUDA toolkit and would
	// infer a bogus variant if matched.
	mustWrite(t, filepath.Join(dir, "uv.lock"), `
[[package]]
name = "torch"
version = "2.12.1"
source = { registry = "https://pypi.org/simple" }

[[package]]
name = "nvidia-cublas-cu13"
version = "13.0.0.19"

[[package]]
name = "nvidia-cusparse-cu13"
version = "13.0.1.3"

[[package]]
name = "nvidia-nccl-cu13"
version = "2.28.3"
`)
	pin := ScanTorchPin(dir)
	if pin == nil {
		t.Fatalf("expected pin, got nil")
	}
	if pin.Version != "2.12.1" {
		t.Errorf("Version = %q", pin.Version)
	}
	if pin.CudaVariant != "cu130" {
		t.Errorf("CudaVariant = %q, want cu130", pin.CudaVariant)
	}
	if got := TorchMinCUDAVersion(dir); got != "13.0" {
		t.Errorf("TorchMinCUDAVersion = %q, want 13.0", got)
	}
}

func TestCUDAVariantVersion(t *testing.T) {
	tests := []struct {
		variant string
		want    string
	}{
		{"cu118", "11.8"},
		{"cu121", "12.1"},
		{"cu128", "12.8"},
		{"CU129", "12.9"},
		{"cpu", ""},
		{"", ""},
	}
	for _, tt := range tests {
		if got := CUDAVariantVersion(tt.variant); got != tt.want {
			t.Errorf("CUDAVariantVersion(%q) = %q, want %q", tt.variant, got, tt.want)
		}
	}
}

func TestScanTorchPin_UVLockNvidiaCUDADeps(t *testing.T) {
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "uv.lock"), `
[[package]]
name = "torch"
version = "2.6.0"
source = { registry = "https://pypi.org/simple" }

[[package]]
name = "nvidia-cublas-cu12"
version = "12.4.5.8"

[[package]]
name = "nvidia-cusparse-cu12"
version = "12.3.1.170"
`)
	pin := ScanTorchPin(dir)
	if pin == nil {
		t.Fatalf("expected pin, got nil")
	}
	if pin.Version != "2.6.0" {
		t.Errorf("Version = %q", pin.Version)
	}
	if pin.CudaVariant != "cu124" {
		t.Errorf("CudaVariant = %q, want cu124", pin.CudaVariant)
	}
	if got := TorchMaxComputeCap(pin.Version, pin.CudaVariant); got != "9.0" {
		t.Errorf("TorchMaxComputeCap(%q, %q) = %q, want 9.0", pin.Version, pin.CudaVariant, got)
	}
}

func TestScanTorchPin_PyprojectFallback(t *testing.T) {
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "pyproject.toml"), `
[project]
name = "demo"
version = "0.1.0"
dependencies = [
    "torch==2.4.1",
    "transformers",
]

[tool.uv]
extra-index-url = ["https://download.pytorch.org/whl/cu121"]
`)
	pin := ScanTorchPin(dir)
	if pin == nil {
		t.Fatalf("expected pin, got nil")
	}
	if pin.Version != "2.4.1" {
		t.Errorf("Version = %q", pin.Version)
	}
	if pin.CudaVariant != "cu121" {
		t.Errorf("CudaVariant = %q, want cu121", pin.CudaVariant)
	}
}

func TestScanTorchPin_PyprojectRangeIsNotPin(t *testing.T) {
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "pyproject.toml"), `
[project]
name = "demo"
dependencies = [
    "torch>=2.5",
]
`)
	if pin := ScanTorchPin(dir); pin != nil {
		t.Fatalf("ScanTorchPin returned %+v for unlocked range, want nil", pin)
	}
	req := ScanPyprojectTorchRequirement(dir)
	if req == nil {
		t.Fatal("ScanPyprojectTorchRequirement = nil, want range")
	}
	if req.Exact {
		t.Fatalf("Exact = true for %q, want false", req.Spec)
	}
	if req.Version != "2.5" {
		t.Fatalf("Version = %q, want 2.5", req.Version)
	}
}

func TestScanTorchPin_NoTorch(t *testing.T) {
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "pyproject.toml"), `
[project]
name = "demo"
dependencies = ["requests"]
`)
	if pin := ScanTorchPin(dir); pin != nil {
		t.Errorf("expected nil pin, got %+v", pin)
	}
}

func TestScanTorchPin_WalkUp(t *testing.T) {
	root := t.TempDir()
	sub := filepath.Join(root, "src", "experiments")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatal(err)
	}
	mustWrite(t, filepath.Join(root, "uv.lock"), `
[[package]]
name = "torch"
version = "2.5.1"

[[package]]
name = "nvidia-cuda-runtime-cu12"
version = "12.4.0"
`)
	pin := ScanTorchPin(sub)
	if pin == nil {
		t.Fatalf("expected to find pin via walk-up")
	}
	if pin.Version != "2.5.1" || pin.CudaVariant != "cu124" {
		t.Errorf("got %+v", pin)
	}
}

const imageTorchLockHeader = `version = 1
revision = 2
requires-python = ">=3.11"

[[package]]
name = "fixture"
version = "0.1.0"
source = { virtual = "." }
dependencies = [{ name = "numpy" }, { name = "torch" }, { name = "torchvision" }]

[package.metadata]
requires-dist = [{ name = "numpy" }, { name = "torch", specifier = "==2.8.0" }, { name = "torchvision" }]

[[package]]
name = "numpy"
version = "2.1.0"
source = { registry = "https://pypi.org/simple" }

[[package]]
name = "nvidia-ml-py"
version = "13.590.48"
source = { registry = "https://pypi.org/simple" }
`

// singleResolutionTorchLock is the shape uv writes for a project that
// resolves once: one entry per package, the PyPI torch build named by its
// NVIDIA runtime dependency.
const singleResolutionTorchLock = imageTorchLockHeader + `
[[package]]
name = "nvidia-cuda-runtime-cu12"
version = "12.8.90"
source = { registry = "https://pypi.org/simple" }
wheels = [
    { url = "https://files.pythonhosted.org/packages/nvidia_cuda_runtime_cu12-12.8.90-py3-none-manylinux2014_x86_64.whl", hash = "sha256:00", size = 1, upload-time = 2025-03-07T01:42:13.562Z },
]

[[package]]
name = "torch"
version = "2.8.0"
source = { registry = "https://pypi.org/simple" }
dependencies = [
    { name = "nvidia-cuda-runtime-cu12", marker = "platform_machine == 'x86_64' and sys_platform == 'linux'" },
    { name = "triton", marker = "platform_machine == 'x86_64' and sys_platform == 'linux'" },
]

[[package]]
name = "torchvision"
version = "0.23.0"
source = { registry = "https://pypi.org/simple" }

[[package]]
name = "triton"
version = "3.4.0"
source = { registry = "https://pypi.org/simple" }
`

func TestReadImageTorchLockReturnsEveryImageProvidedEntry(t *testing.T) {
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "uv.lock"), singleResolutionTorchLock)
	lock, err := ReadImageTorchLock(filepath.Join(dir, "uv.lock"))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]LockedImagePackage{
		"torch":                    {Version: "2.8.0", TorchBuild: true},
		"torchvision":              {Version: "0.23.0", TorchBuild: true},
		"nvidia-cuda-runtime-cu12": {Version: "12.8.90"},
		"triton":                   {Version: "3.4.0"},
	}
	if !maps.Equal(lock.Packages, want) || lock.CUDAVariant != "cu128" {
		t.Fatalf("lock evidence = %+v (%q), want %+v (cu128)", lock.Packages, lock.CUDAVariant, want)
	}
}

func TestReadImageTorchLockAgreesOnPyTorchIndexBuild(t *testing.T) {
	dir := t.TempDir()
	mustWrite(t, filepath.Join(dir, "uv.lock"), imageTorchLockHeader+`
[[package]]
name = "torch"
version = "2.7.0+cu128"
source = { registry = "https://download.pytorch.org/whl/cu128" }
wheels = [
    { url = "https://download.pytorch.org/whl/cu128/torch-2.7.0%2Bcu128-cp311-cp311-manylinux_2_28_x86_64.whl", hash = "sha256:00" },
]
`)
	lock, err := ReadImageTorchLock(filepath.Join(dir, "uv.lock"))
	if err != nil {
		t.Fatal(err)
	}
	if lock.CUDAVariant != "cu128" || lock.Packages["torch"].Version != "2.7.0+cu128" {
		t.Fatalf("lock evidence = %+v (%q)", lock.Packages, lock.CUDAVariant)
	}
}

// A lock whose resolved runtime is not unique is never reduced to a
// convenient pin: placement's ScanTorchPin would take the first torch entry
// or fall back to pyproject.toml, which the runtime evidence must not.
func TestReadImageTorchLockRejectsAmbiguousEvidence(t *testing.T) {
	for _, tc := range []struct {
		name string
		lock string // "" leaves uv.lock absent
	}{
		{name: "missing lock"},
		{name: "malformed lock", lock: "version = 1\n[[package]\nname = \"torch\"\n"},
		{name: "unsupported lock format", lock: strings.Replace(singleResolutionTorchLock, "version = 1\n", "version = 2\n", 1)},
		{name: "no lock format", lock: strings.Replace(singleResolutionTorchLock, "version = 1\n", "", 1)},
		{name: "torch not locked", lock: imageTorchLockHeader},
		{name: "torch resolved per platform fork", lock: imageTorchLockHeader + `
[[package]]
name = "torch"
version = "2.7.0+cu128"
source = { registry = "https://download.pytorch.org/whl/cu128" }
resolution-markers = ["sys_platform == 'linux'"]

[[package]]
name = "torch"
version = "2.10.0"
source = { registry = "https://pypi.org/simple" }
resolution-markers = ["sys_platform != 'linux'"]
`},
		{name: "torch only in some forks", lock: imageTorchLockHeader + `
[[package]]
name = "torch"
version = "2.7.0+cu128"
source = { registry = "https://download.pytorch.org/whl/cu128" }
resolution-markers = ["python_full_version >= '3.12'"]
`},
		{name: "torchvision resolved twice", lock: singleResolutionTorchLock + `
[[package]]
name = "torchvision"
version = "0.22.0"
source = { registry = "https://pypi.org/simple" }
`},
		{name: "wheel index and runtime library disagree", lock: imageTorchLockHeader + `
[[package]]
name = "torch"
version = "2.7.0"
source = { registry = "https://download.pytorch.org/whl/cu126" }

[[package]]
name = "nvidia-cuda-runtime-cu12"
version = "12.8.90"
source = { registry = "https://pypi.org/simple" }
`},
		{name: "local label and runtime library disagree", lock: imageTorchLockHeader + `
[[package]]
name = "torch"
version = "2.7.0+cu128"
source = { registry = "https://download.pytorch.org/whl/cu128" }

[[package]]
name = "nvidia-cuda-runtime-cu12"
version = "12.6.77"
source = { registry = "https://pypi.org/simple" }
`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			path := filepath.Join(dir, "uv.lock")
			if tc.lock != "" {
				mustWrite(t, path, tc.lock)
			}
			mustWrite(t, filepath.Join(dir, "pyproject.toml"), "[project]\nname = \"fixture\"\ndependencies = [\"torch==2.7.0\"]\n")
			if lock, err := ReadImageTorchLock(path); err == nil {
				t.Fatalf("accepted ambiguous lock evidence %+v (%q)", lock.Packages, lock.CUDAVariant)
			}
		})
	}
}

// An image distribution records only a name and version, so it can stand in
// for a locked package only when one canonical publisher assigns that
// version. Every other origin can carry a different artifact — a custom
// build, a patched project — under the image's exact name, version and CUDA
// label, and reusing the image would never install it.
func TestReadImageTorchLockRequiresCanonicalRegistrySource(t *testing.T) {
	const pypiTorch = "name = \"torch\"\nversion = \"2.8.0\"\nsource = { registry = \"https://pypi.org/simple\" }\n"
	const pypiTriton = "name = \"triton\"\nversion = \"3.4.0\"\nsource = { registry = \"https://pypi.org/simple\" }\n"
	withTorch := func(entry string) string {
		if !strings.Contains(singleResolutionTorchLock, pypiTorch) {
			t.Fatal("fixture torch entry changed")
		}
		return strings.Replace(singleResolutionTorchLock, pypiTorch, "name = \"torch\"\nversion = \"2.8.0\"\n"+entry, 1)
	}
	t.Run("PyPI files are accepted", func(t *testing.T) {
		dir := t.TempDir()
		mustWrite(t, filepath.Join(dir, "uv.lock"), withTorch(`source = { registry = "https://pypi.org/simple/" }
wheels = [{ url = "https://files.pythonhosted.org/packages/00/00/torch-2.8.0-cp312-cp312-manylinux_2_28_x86_64.whl", hash = "sha256:00" }]
`))
		lock, err := ReadImageTorchLock(filepath.Join(dir, "uv.lock"))
		if err != nil || lock.Packages["torch"].Version != "2.8.0" || lock.CUDAVariant != "cu128" {
			t.Fatalf("canonical PyPI lock = %+v, %v", lock, err)
		}
	})
	for _, tc := range []struct {
		name string
		lock string
	}{
		{name: "direct URL wheel", lock: withTorch(`source = { url = "https://example.com/wheels/torch-2.8.0-cp312-cp312-manylinux_2_28_x86_64.whl" }
wheels = [{ url = "https://example.com/wheels/torch-2.8.0-cp312-cp312-manylinux_2_28_x86_64.whl", hash = "sha256:00" }]
`)},
		{name: "local wheel", lock: withTorch(`source = { path = "wheels/torch-2.8.0-py3-none-any.whl" }
wheels = [{ filename = "torch-2.8.0-py3-none-any.whl", hash = "sha256:00" }]
`)},
		{name: "local project directory", lock: withTorch("source = { directory = \"vendor/torch\" }\n")},
		{name: "editable project", lock: withTorch("source = { editable = \"vendor/torch\" }\n")},
		{name: "virtual project", lock: withTorch("source = { virtual = \"vendor/torch\" }\n")},
		{name: "git checkout", lock: withTorch("source = { git = \"https://github.com/pytorch/pytorch?rev=v2.8.0#ba56102387ef21a3b04b357e5b183d48f0afefc7\" }\n")},
		{name: "no source", lock: withTorch("")},
		{name: "private registry", lock: withTorch(`source = { registry = "https://mirror.example.com/simple" }
wheels = [{ url = "https://mirror.example.com/packages/torch-2.8.0-py3-none-any.whl", hash = "sha256:00" }]
`)},
		{name: "local find-links directory", lock: withTorch(`source = { registry = "../wheelhouse" }
wheels = [{ path = "torch-2.8.0-py3-none-any.whl" }]
`)},
		{name: "PyPI over http", lock: withTorch("source = { registry = \"http://pypi.org/simple\" }\n")},
		{name: "PyPI with credentials", lock: withTorch("source = { registry = \"https://user:token@pypi.org/simple\" }\n")},
		{name: "PyPI registry naming files elsewhere", lock: withTorch(`source = { registry = "https://pypi.org/simple" }
wheels = [{ url = "https://mirror.example.com/packages/torch-2.8.0-py3-none-any.whl", hash = "sha256:00" }]
`)},
		{name: "PyPI registry naming a local file", lock: withTorch(`source = { registry = "https://pypi.org/simple" }
wheels = [{ path = "torch-2.8.0-py3-none-any.whl" }]
`)},
		{name: "PyTorch nightly index", lock: withTorch("source = { registry = \"https://download.pytorch.org/whl/nightly/cu128\" }\n")},
		{name: "PyTorch index without a CUDA variant", lock: withTorch("source = { registry = \"https://download.pytorch.org/whl\" }\n")},
		{name: "PyTorch index naming PyPI files", lock: withTorch(`source = { registry = "https://download.pytorch.org/whl/cu128" }
wheels = [{ url = "https://files.pythonhosted.org/packages/00/00/torch-2.8.0-py3-none-any.whl", hash = "sha256:00" }]
`)},
		{name: "PyTorch CUDA index naming another variant's files", lock: withTorch(`source = { registry = "https://download.pytorch.org/whl/cu128" }
wheels = [{ url = "https://download.pytorch.org/whl/cu126/torch-2.8.0%2Bcu126-cp312-cp312-manylinux_2_28_x86_64.whl", hash = "sha256:00" }]
`)},
		{name: "PyTorch CUDA index naming nightly files", lock: withTorch(`source = { registry = "https://download.pytorch.org/whl/cu128" }
wheels = [{ url = "https://download.pytorch.org/whl/nightly/cu128/torch-2.8.0-cp312-cp312-manylinux_2_28_x86_64.whl", hash = "sha256:00" }]
`)},
		{name: "triton from a private registry", lock: strings.Replace(singleResolutionTorchLock, pypiTriton,
			"name = \"triton\"\nversion = \"3.4.0\"\nsource = { registry = \"https://mirror.example.com/simple\" }\n", 1)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.lock == singleResolutionTorchLock {
				t.Fatal("fixture replacement did not apply")
			}
			dir := t.TempDir()
			mustWrite(t, filepath.Join(dir, "uv.lock"), tc.lock)
			if lock, err := ReadImageTorchLock(filepath.Join(dir, "uv.lock")); err == nil {
				t.Fatalf("accepted %s as image evidence: %+v (%q)", tc.name, lock.Packages, lock.CUDAVariant)
			}
		})
	}
}

func TestUVNoInstallPackageFlags(t *testing.T) {
	if got := UVNoInstallPackageFlags(nil); got != "" {
		t.Errorf("UVNoInstallPackageFlags(nil) = %q, want empty", got)
	}
	got := UVNoInstallPackageFlags([]string{"torch", "nvidia-cusparse-cu12"})
	want := " --no-install-package torch --no-install-package nvidia-cusparse-cu12"
	if got != want {
		t.Errorf("UVNoInstallPackageFlags = %q, want %q", got, want)
	}
}

func mustWrite(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestProjectUsesTorch(t *testing.T) {
	tests := []struct {
		name      string
		pyproject string
		want      bool
	}{
		{"torch in dependencies", `[project]
dependencies = ["torch==2.4.1", "numpy"]
`, true},
		{"torchvision", `[project]
dependencies = ["torchvision"]
`, true},
		{"pytorch-lightning", `[project]
dependencies = ["pytorch-lightning"]
`, true},
		{"no torch", `[project]
dependencies = ["numpy", "pandas"]
`, false},
		{"empty file", "", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			dir := t.TempDir()
			writeProjectPyproject(t, dir, tt.pyproject)
			if got := ProjectUsesTorch(dir); got != tt.want {
				t.Errorf("ProjectUsesTorch(%q) = %v, want %v", dir, got, tt.want)
			}
		})
	}
}

func TestProjectUsesTorch_NoPyproject(t *testing.T) {
	dir := t.TempDir()
	if ProjectUsesTorch(dir) {
		t.Error("ProjectUsesTorch(empty dir) = true, want false")
	}
}

func TestProjectUsesTorch_AncestorPyproject(t *testing.T) {
	dir := t.TempDir()
	writeProjectPyproject(t, dir, `[project]
dependencies = ["torch"]
`)
	sub := filepath.Join(dir, "experiments", "phase2")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}
	if !ProjectUsesTorch(sub) {
		t.Error("ProjectUsesTorch(sub) = false, want true (should walk up)")
	}
}

func TestHasUVLock(t *testing.T) {
	dir := t.TempDir()
	if HasUVLock(dir) {
		t.Error("HasUVLock(empty dir) = true, want false")
	}
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(""), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}
	if !HasUVLock(dir) {
		t.Error("HasUVLock(dir with uv.lock) = false, want true")
	}
}

func TestHasUVLock_AncestorWalk(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(""), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}
	sub := filepath.Join(dir, "experiments")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}
	if !HasUVLock(sub) {
		t.Error("HasUVLock(sub) = false, want true (should walk up to find ancestor uv.lock)")
	}
}

func writeProjectPyproject(t *testing.T, dir, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(content), 0o644); err != nil {
		t.Fatalf("write pyproject.toml: %v", err)
	}
}

func TestCUDAFamilyFloor(t *testing.T) {
	cases := []struct{ variant, want string }{
		{"cu128", "12.0"},
		{"cu121", "12.0"},
		{"cu126", "12.0"},
		{"cu118", "11.0"},
		{"cu130", "13.0"},
		{"cpu", ""},
		{"", ""},
	}
	for _, c := range cases {
		if got := CUDAFamilyFloor(c.variant); got != c.want {
			t.Errorf("CUDAFamilyFloor(%q) = %q, want %q", c.variant, got, c.want)
		}
	}
}

func TestProjectHasCUDAPackages(t *testing.T) {
	dir := t.TempDir()
	writeProjectPyproject(t, dir, `[project]
dependencies = ["torch>=2.6", "numpy"]
`)

	sub := filepath.Join(dir, "experiments")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}

	if !ProjectHasCUDAPackages(sub) {
		t.Errorf("ProjectHasCUDAPackages(sub) = false, want true (walks up to project root)")
	}

	nonCUDA := t.TempDir()
	writeProjectPyproject(t, nonCUDA, `[project]
dependencies = ["requests"]
`)
	if ProjectHasCUDAPackages(nonCUDA) {
		t.Errorf("ProjectHasCUDAPackages(nonCUDA) = true, want false")
	}

	if ProjectHasCUDAPackages(t.TempDir()) {
		t.Errorf("ProjectHasCUDAPackages(no project) = true, want false")
	}
}

// A rewritten lockfile is re-read: the scan result is reused only while the
// file's size and modification time are unchanged.
func TestScanTorchPin_RereadsChangedUVLock(t *testing.T) {
	dir := t.TempDir()
	lock := filepath.Join(dir, "uv.lock")
	write := func(version string, mtime time.Time) {
		t.Helper()
		mustWrite(t, lock, "\n[[package]]\nname = \"torch\"\nversion = \""+version+"\"\n")
		if err := os.Chtimes(lock, mtime, mtime); err != nil {
			t.Fatal(err)
		}
	}
	base := time.Now().Add(-time.Hour).Truncate(time.Second)
	write("2.4.1", base)
	if pin := ScanTorchPin(dir); pin == nil || pin.Version != "2.4.1" {
		t.Fatalf("first scan = %+v, want 2.4.1", pin)
	}
	write("2.5.0", base.Add(time.Second))
	if pin := ScanTorchPin(dir); pin == nil || pin.Version != "2.5.0" {
		t.Fatalf("scan after rewrite = %+v, want 2.5.0", pin)
	}
	write("2.10.0", base.Add(time.Second))
	if pin := ScanTorchPin(dir); pin == nil || pin.Version != "2.10.0" {
		t.Fatalf("scan after size change = %+v, want 2.10.0", pin)
	}
	if err := os.Remove(lock); err != nil {
		t.Fatal(err)
	}
	if pin := ScanTorchPin(dir); pin != nil {
		t.Fatalf("scan after removal = %+v, want nil", pin)
	}
}

// A lockfile replaced or rewritten with equal-length contents and its
// modification time preserved is still re-read.
func TestScanTorchPin_RereadsSameSizeSameMtimeUVLock(t *testing.T) {
	lockFor := func(version string) string {
		return "\n[[package]]\nname = \"torch\"\nversion = \"" + version + "\"\n"
	}
	mtime := time.Now().Add(-time.Hour).Truncate(time.Second)
	scan := func(t *testing.T, dir string) string {
		t.Helper()
		pin := ScanTorchPin(dir)
		if pin == nil {
			t.Fatal("no torch pin")
		}
		return pin.Version
	}
	t.Run("replaced by rename", func(t *testing.T) {
		dir := t.TempDir()
		lock := filepath.Join(dir, "uv.lock")
		mustWrite(t, lock, lockFor("2.4.1"))
		if err := os.Chtimes(lock, mtime, mtime); err != nil {
			t.Fatal(err)
		}
		if got := scan(t, dir); got != "2.4.1" {
			t.Fatalf("first scan = %s", got)
		}
		replacement := filepath.Join(dir, "uv.lock.new")
		mustWrite(t, replacement, lockFor("2.5.0"))
		if err := os.Chtimes(replacement, mtime, mtime); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(replacement, lock); err != nil {
			t.Fatal(err)
		}
		if got := scan(t, dir); got != "2.5.0" {
			t.Fatalf("scan after replacement = %s, want 2.5.0", got)
		}
	})
	t.Run("rewritten in place", func(t *testing.T) {
		dir := t.TempDir()
		lock := filepath.Join(dir, "uv.lock")
		mustWrite(t, lock, lockFor("2.4.1"))
		if err := os.Chtimes(lock, mtime, mtime); err != nil {
			t.Fatal(err)
		}
		if got := scan(t, dir); got != "2.4.1" {
			t.Fatalf("first scan = %s", got)
		}
		if err := os.WriteFile(lock, []byte(lockFor("2.5.0")), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(lock, mtime, mtime); err != nil {
			t.Fatal(err)
		}
		if got := scan(t, dir); got != "2.5.0" {
			t.Fatalf("scan after in-place rewrite = %s, want 2.5.0", got)
		}
	})
}
