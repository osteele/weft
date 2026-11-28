package placement

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/inventory"
)

func TestTorchMaxComputeCap(t *testing.T) {
	cases := []struct {
		version string
		cuda    string
		want    string
	}{
		// Hopper-only era
		{"1.13.1", "cu117", "8.0"},
		{"2.0.1", "cu118", "9.0"},
		{"2.3.1", "cu121", "9.0"},
		{"2.4.1", "cu121", "9.0"},
		// 2.5: cu124 remains Hopper-bound; cu126 admits sm_100.
		{"2.5.0", "cu118", "9.0"},
		{"2.5.0", "cu121", "9.0"},
		{"2.5.1", "cu124", "9.0"},
		{"2.5.1", "cu126", "10.0"},
		// 2.6 wheels remain Hopper-bound across CUDA toolkit variants.
		{"2.6.0", "cu124", "9.0"},
		{"2.6.0", "cu126", "9.0"},
		{"2.6.0", "cu128", "9.0"},
		// 2.7+
		{"2.7.0", "cu126", "12.0"},
		{"2.7.0", "cu128", "12.0"},
		// CPU-only or unknown variant
		{"2.4.0", "cpu", ""},
		{"2.4.0", "", "9.0"},
		{"2.6.0", "", "9.0"},
		{"2.7.0", "", "12.0"},
		// Malformed version
		{"", "cu121", ""},
		{"abc", "cu121", ""},
		// Local-version suffix is stripped
		{"2.6.0+cu128", "cu128", "9.0"},
	}
	for _, c := range cases {
		got := TorchMaxComputeCap(c.version, c.cuda)
		if got != c.want {
			t.Errorf("TorchMaxComputeCap(%q, %q) = %q, want %q", c.version, c.cuda, got, c.want)
		}
	}
}

func TestTorch26Cu128ComputeCapBoundary(t *testing.T) {
	cap := TorchMaxComputeCap("2.6.0", "cu128")
	parsed, ok := parseComputeCap(cap)
	if !ok || parsed != 9.0 {
		t.Fatalf("parsed torch 2.6 cu128 cap = %v, %v; want canonical compute capability 9.0", parsed, ok)
	}

	tests := []struct {
		name      string
		gpu       string
		deviceCap string
		eligible  bool
	}{
		{name: "sm_90 boundary admitted", gpu: "H100", deviceCap: "9.0", eligible: true},
		{name: "sm_120 rejected", gpu: "RTX PRO 5000", deviceCap: "12.0", eligible: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			device := TargetDeviceFromGPU("", tt.gpu, 0, 1, nil)
			if device.ComputeCap != tt.deviceCap {
				t.Fatalf("%s compute cap = %q, want %q", tt.gpu, device.ComputeCap, tt.deviceCap)
			}
			verdict := EvaluateEligibility(
				Constraints{MaxComputeCap: cap},
				TargetSpec{
					Devices:                         []TargetDevice{device},
					GPUInventoryKnown:               true,
					MaxComputeCapUnknownFailsClosed: true,
				},
			)
			if verdict.Eligible != tt.eligible {
				t.Fatalf("eligibility = %v (%v), want %v", verdict.Eligible, verdict.Messages(), tt.eligible)
			}
		})
	}
}

func TestTorchMinComputeCap(t *testing.T) {
	cases := []struct {
		version string
		cuda    string
		want    string
	}{
		{"2.7.0", "cu126", ""},
		{"2.7.0", "cu128", "7.5"},
		{"2.8.0", "", "7.5"},
		{"2.8.0", "cpu", ""},
		{"", "cu128", ""},
	}
	for _, c := range cases {
		got := TorchMinComputeCap(c.version, c.cuda)
		if got != c.want {
			t.Errorf("TorchMinComputeCap(%q, %q) = %q, want %q", c.version, c.cuda, got, c.want)
		}
	}
}

func TestComputeCapForGPU(t *testing.T) {
	cases := []struct {
		gpu  string
		want string
	}{
		{"A100", "8.0"},
		{"NVIDIA A100-PCIE-80GB", "8.0"},
		{"H100", "9.0"},
		{"RTX 3090", "8.6"},
		{"RTX 4090", "8.9"},
		{"B200", "10.0"},
		{"NVIDIA B200", "10.0"},
		{"RTX PRO 4500 Blackwell", "12.0"},
		{"RTX PRO 6000 WS", "12.0"},
		{"RTX 5090", "12.0"},
		// Regression for wj2365 on 2026-06-02: RunPod's offer.GPUName is
		// the terse displayName (no "Blackwell" suffix), so the
		// generation-name fallback misses these and we need explicit
		// catalog entries.
		{"RTX PRO 4500", "12.0"},
		{"RTX PRO 5000", "12.0"},
		{"RTX PRO 6000", "12.0"},
		// Pascal and Maxwell — regression for EXP-179 wj2240 on 2026-05-28,
		// where Vast.ai offered GTX 1080 Tis and weft's catalog didn't
		// recognize them, letting the torch-min compute-cap filter
		// fail-open and dispatching the job onto sm_61 (below torch 2.10's
		// sm_75 floor).
		{"GTX 1080 Ti", "6.1"},
		{"GTX 1080", "6.1"},
		{"GTX 1070", "6.1"},
		{"Tesla P100", "6.1"},
		{"TITAN Xp", "6.1"},
		{"Tesla M40", "5.2"},
		{"GTX 980 Ti", "5.2"},
		{"unknown-gpu-name", ""},
		{"", ""},
	}
	for _, c := range cases {
		got := ComputeCapForGPU(c.gpu)
		if got != c.want {
			t.Errorf("ComputeCapForGPU(%q) = %q, want %q", c.gpu, got, c.want)
		}
	}
}

func TestCompareComputeCap(t *testing.T) {
	cases := []struct {
		a, b string
		want int
	}{
		{"9.0", "10.0", -1},
		{"10.0", "12.0", -1},
		{"12.0", "9.0", 1},
		{"9.0", "9.0", 0},
		{"", "9.0", -1},
		{"9.0", "", 1},
		{"", "", 0},
		{"garbage", "9.0", -1},
	}
	for _, c := range cases {
		got := CompareComputeCap(c.a, c.b)
		if got != c.want {
			t.Errorf("CompareComputeCap(%q, %q) = %d, want %d", c.a, c.b, got, c.want)
		}
	}
}

func writeTestUVLockCu128(t *testing.T) string {
	t.Helper()
	return writeTestUVLockCu128Version(t, "2.9.1")
}

func writeTestUVLockCu128Version(t *testing.T, version string) string {
	t.Helper()
	dir := t.TempDir()
	dataloc.WriteTestTorchPin(t, dir, version, "cu128")
	return dir
}

// Regression for the wb18 driver-floor defect: older cu128 pip-wheel torch
// pins still use the CUDA FAMILY floor (12.0 / driver >=525), not the 12.8
// toolkit floor (driver >=570) that excluded every on-prem host.
func TestMinRuntimeFloorForJob_TorchPinUsesFamilyFloor(t *testing.T) {
	dir := writeTestUVLockCu128Version(t, "2.6.0")

	rf, err := MinRuntimeFloorForJob(dir, "uv run train.py")
	if err != nil {
		t.Fatalf("MinRuntimeFloorForJob: %v", err)
	}
	if rf.Req.MinCUDAVersion != "12.0" {
		t.Errorf("MinCUDAVersion = %q, want %q (family floor)", rf.Req.MinCUDAVersion, "12.0")
	}
	if rf.Req.MinDriverVersion != 525 {
		t.Errorf("MinDriverVersion = %d, want 525", rf.Req.MinDriverVersion)
	}
	if !strings.Contains(rf.CUDAOrigin, "torch 2.6.0+cu128") {
		t.Errorf("CUDAOrigin = %q, want torch pin provenance", rf.CUDAOrigin)
	}
}

func TestResolveEffectiveRuntime_ExactAndFamilyModesShareRuntimeFacts(t *testing.T) {
	dir := writeTestUVLockCu128Version(t, "2.6.0")
	if err := os.WriteFile(filepath.Join(dir, "serve.py"), []byte(`
import sglang as sgl

def main():
    launch_server(kv_cache_dtype="fp4_e2m1")
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	exact, err := ResolveEffectiveRuntime(dir, "python serve.py", EffectiveRuntimeOptions{FloorMode: RuntimeFloorExact})
	if err != nil {
		t.Fatalf("ResolveEffectiveRuntime exact: %v", err)
	}
	family, err := ResolveEffectiveRuntime(dir, "python serve.py", EffectiveRuntimeOptions{FloorMode: RuntimeFloorFamily})
	if err != nil {
		t.Fatalf("ResolveEffectiveRuntime family: %v", err)
	}

	if exact.Image != SGLangDevCU13RuntimeImage || family.Image != SGLangDevCU13RuntimeImage {
		t.Fatalf("image exact=%q family=%q, want %q", exact.Image, family.Image, SGLangDevCU13RuntimeImage)
	}
	if exact.Floor.Req.MinCUDAVersion != "13.0" || family.Floor.Req.MinCUDAVersion != "13.0" {
		t.Fatalf("MinCUDAVersion exact=%q family=%q, want 13.0 from runtime image", exact.Floor.Req.MinCUDAVersion, family.Floor.Req.MinCUDAVersion)
	}
	if exact.Floor.Req.MinDriverVersion != 580 || family.Floor.Req.MinDriverVersion != 580 {
		t.Fatalf("MinDriverVersion exact=%d family=%d, want 580", exact.Floor.Req.MinDriverVersion, family.Floor.Req.MinDriverVersion)
	}
}

func TestMinRuntimeFloorForJob_SGLangDevCU13AliasAddsOnPremFloor(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "infer.py"), []byte(`# /// script
# [tool.weft]
# image = "sglang:dev-cu13"
# ///
print("ok")
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	rf, err := MinRuntimeFloorForJob(dir, "uv run infer.py")
	if err != nil {
		t.Fatalf("MinRuntimeFloorForJob: %v", err)
	}
	if rf.Req.MinCUDAVersion != "13.0" {
		t.Fatalf("MinCUDAVersion = %q, want 13.0", rf.Req.MinCUDAVersion)
	}
	if rf.Req.MinDriverVersion != 580 {
		t.Fatalf("MinDriverVersion = %d, want 580", rf.Req.MinDriverVersion)
	}
}

// Regression for wb32: torch 2.9.x cu128 is known to fail on cool30's
// 525/CUDA-12.0 driver, so placement needs an operational floor above the
// theoretical CUDA-family floor.
func TestMinRuntimeFloorForJob_TorchCu128OperationalFloor(t *testing.T) {
	dir := writeTestUVLockCu128(t)

	rf, err := MinRuntimeFloorForJob(dir, "uv run train.py")
	if err != nil {
		t.Fatalf("MinRuntimeFloorForJob: %v", err)
	}
	if rf.Req.MinCUDAVersion != "12.8" {
		t.Errorf("MinCUDAVersion = %q, want 12.8 (operational floor)", rf.Req.MinCUDAVersion)
	}
	if rf.Req.MinDriverVersion != 570 {
		t.Errorf("MinDriverVersion = %d, want 570", rf.Req.MinDriverVersion)
	}
	if !strings.Contains(rf.CUDAOrigin, "operational floor") {
		t.Errorf("CUDAOrigin = %q, want operational floor provenance", rf.CUDAOrigin)
	}
}

// Library dependency floors are cited toolkit requirements and stay exact:
// vLLM >= 0.17 needs CUDA 12.8 / driver 570 regardless of the torch family
// floor.
func TestMinRuntimeFloorForJob_LibraryFloorStaysExact(t *testing.T) {
	dir := writeTestUVLockCu128(t)

	rf, err := MinRuntimeFloorForJob(dir, `uv run --with "vllm==0.17.0" serve.py`)
	if err != nil {
		t.Fatalf("MinRuntimeFloorForJob: %v", err)
	}
	if rf.Req.MinCUDAVersion != "12.8" {
		t.Errorf("MinCUDAVersion = %q, want %q (vLLM library floor)", rf.Req.MinCUDAVersion, "12.8")
	}
	if rf.Req.MinDriverVersion != 570 {
		t.Errorf("MinDriverVersion = %d, want 570", rf.Req.MinDriverVersion)
	}
	if !strings.Contains(rf.CUDAOrigin, "library") {
		t.Errorf("CUDAOrigin = %q, want library floor provenance", rf.CUDAOrigin)
	}
}

func TestMinRuntimeFloorForJob_ScriptTorchRangeOverridesProjectLock(t *testing.T) {
	dir := writeTestUVLockCu128Version(t, "2.6.0")
	script := `# /// script
# dependencies = ["torch>=2.2", "transformers>=4.44", "numpy>=1.26"]
# ///
import torch
`
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write train.py: %v", err)
	}

	rf, err := MinRuntimeFloorForJob(dir, "uv run train.py")
	if err != nil {
		t.Fatalf("MinRuntimeFloorForJob: %v", err)
	}
	if rf.Req.MinCUDAVersion != "13.0" {
		t.Errorf("MinCUDAVersion = %q, want 13.0 for open script torch range", rf.Req.MinCUDAVersion)
	}
	if rf.Req.MinDriverVersion != 580 {
		t.Errorf("MinDriverVersion = %d, want 580", rf.Req.MinDriverVersion)
	}
	if !strings.Contains(rf.CUDAOrigin, "script PEP 723 torch") {
		t.Errorf("CUDAOrigin = %q, want script torch provenance", rf.CUDAOrigin)
	}
}

// End-to-end regression for wb18: older cu128 pins should still admit hosts
// shaped like cool30 (driver 525.x, CUDA 12.0) and cool100 (driver 550.x,
// CUDA 12.4); a genuinely old CUDA-11 host is still rejected.
func TestMinRuntimeFloor_OnPremHostsEligibleUnderCu128Pin(t *testing.T) {
	dir := writeTestUVLockCu128Version(t, "2.6.0")
	rf, err := MinRuntimeFloorForJob(dir, "uv run train.py")
	if err != nil {
		t.Fatalf("MinRuntimeFloorForJob: %v", err)
	}
	c := Constraints{
		GPUClass:         "nvidia",
		GPUMemGB:         8,
		MinCUDAVersion:   rf.Req.MinCUDAVersion,
		MinDriverVersion: rf.Req.MinDriverVersion,
	}

	cool30 := inventory.HostSpec{
		Name:                "cool30-shaped",
		NVIDIADriverVersion: "525.125.06",
		CUDAVersion:         "12.0",
		GPUs:                []inventory.GPUSpec{{Name: "RTX 3090", Class: "rtx3090", Memory: "24GB"}},
	}
	cool100 := inventory.HostSpec{
		Name:                "cool100-shaped",
		NVIDIADriverVersion: "550.120",
		CUDAVersion:         "12.4",
		GPUs:                []inventory.GPUSpec{{Name: "A100 80GB PCIe", Class: "a100", Memory: "80GB"}},
	}
	old := inventory.HostSpec{
		Name:                "cuda11-host",
		NVIDIADriverVersion: "450.80.02",
		CUDAVersion:         "11.4",
		GPUs:                []inventory.GPUSpec{{Name: "RTX 3090", Class: "rtx3090", Memory: "24GB"}},
	}

	for _, host := range []inventory.HostSpec{cool30, cool100} {
		if ok, reasons := checkHostConstraintResult(host, c); !ok {
			t.Errorf("%s should be eligible under cu128 family floor: %v", host.Name, reasons)
		}
	}
	if ok, _ := checkHostConstraintResult(old, c); ok {
		t.Errorf("CUDA-11 host should be rejected under cu128 family floor")
	}
}

func TestMinRuntimeFloor_Torch291Cu128RejectsCool30(t *testing.T) {
	dir := writeTestUVLockCu128(t)
	rf, err := MinRuntimeFloorForJob(dir, "uv run train.py")
	if err != nil {
		t.Fatalf("MinRuntimeFloorForJob: %v", err)
	}
	c := Constraints{
		GPUClass:         "nvidia",
		GPUMemGB:         8,
		MinCUDAVersion:   rf.Req.MinCUDAVersion,
		MinDriverVersion: rf.Req.MinDriverVersion,
	}

	cool30 := inventory.HostSpec{
		Name:                "cool30-shaped",
		NVIDIADriverVersion: "525.125.06",
		CUDAVersion:         "12.0",
		GPUs:                []inventory.GPUSpec{{Name: "RTX 3090", Class: "rtx3090", Memory: "24GB"}},
	}
	cool100 := inventory.HostSpec{
		Name:                "cool100-shaped",
		NVIDIADriverVersion: "550.120",
		CUDAVersion:         "12.4",
		GPUs:                []inventory.GPUSpec{{Name: "A100 80GB PCIe", Class: "a100", Memory: "80GB"}},
	}
	newerDriver := inventory.HostSpec{
		Name:                "cuda128-host",
		NVIDIADriverVersion: "570.86.15",
		CUDAVersion:         "12.8",
		GPUs:                []inventory.GPUSpec{{Name: "A100 80GB PCIe", Class: "a100", Memory: "80GB"}},
	}

	for _, host := range []inventory.HostSpec{cool30, cool100} {
		if ok, reasons := checkHostConstraintResult(host, c); ok {
			t.Errorf("%s should be rejected under torch 2.9.1 cu128 operational floor: %v", host.Name, reasons)
		}
	}
	if ok, reasons := checkHostConstraintResult(newerDriver, c); !ok {
		t.Errorf("newer driver host should be eligible under torch 2.9.1 cu128 operational floor: %v", reasons)
	}
}

// TestCheckHostConstraints_MaxCapFailsClosedOnUnknownGPU documents the
// shared placement rule: max-cap constraints require a known device cap at or
// below the bound. Unknown caps fail closed for inventory hosts and cloud
// targets alike.
func TestCheckHostConstraints_MaxCapFailsClosedOnUnknownGPU(t *testing.T) {
	c := Constraints{GPUClass: "nvidia", MaxComputeCap: "9.0"}

	unknown := inventory.HostSpec{
		Name:                "unknown-cap-host",
		NVIDIADriverVersion: "570.86.15",
		CUDAVersion:         "12.8",
		GPUs:                []inventory.GPUSpec{{Name: "NVIDIA Mystery Accelerator Z9", Memory: "24GB"}},
	}
	ok, reasons := checkHostConstraintResult(unknown, c)
	if ok {
		t.Fatalf("uncatalogued GPU accepted under sm_9.0 cap; want fail-closed rejection")
	}
	if joined := strings.Join(reasons, "; "); !strings.Contains(joined, "compute capability unknown") {
		t.Fatalf("reason %q should flag the unknown compute capability", joined)
	}

	// A catalogued sm_9.0 card sits exactly at the cap and must be accepted.
	atCap := inventory.HostSpec{
		Name:                "h100-host",
		NVIDIADriverVersion: "550.120",
		CUDAVersion:         "12.4",
		GPUs:                []inventory.GPUSpec{{Name: "H100 NVL", Class: "nvidia", Memory: "80GB"}},
	}
	if ok, reasons := checkHostConstraintResult(atCap, c); !ok {
		t.Errorf("sm_9.0 GPU rejected under sm_9.0 cap; want acceptance: %v", reasons)
	}

	// A catalogued Blackwell sm_12.0 card is genuinely too new: rejected, but
	// with the too-new reason rather than the unknown-cap reason.
	tooNew := inventory.HostSpec{
		Name:                "blackwell-host",
		NVIDIADriverVersion: "570.86.15",
		CUDAVersion:         "12.8",
		GPUs:                []inventory.GPUSpec{{Name: "RTX 5090", Class: "nvidia", Memory: "32GB"}},
	}
	ok, reasons = checkHostConstraintResult(tooNew, c)
	if ok {
		t.Fatalf("sm_12.0 GPU accepted under sm_9.0 cap; want rejection")
	}
	joined := strings.Join(reasons, "; ")
	if strings.Contains(joined, "compute capability unknown") {
		t.Errorf("reason %q wrongly flags unknown cap for a catalogued too-new GPU", joined)
	}
	if !strings.Contains(joined, "9.0") {
		t.Errorf("reason %q should reference the sm_9.0 arch cap", joined)
	}
}

func writeScriptWithCUDADriverMin(t *testing.T, dir, value string) string {
	t.Helper()
	script := fmt.Sprintf(`# /// script
# dependencies = []
#
# [tool.weft]
# cuda-driver-min = %q
# ///
print("hi")
`, value)
	path := filepath.Join(dir, "train.py")
	if err := os.WriteFile(path, []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// Regression for wb18: cuda-driver-min = "cu128" was silently discarded by a
// float parse whose error was swallowed. The cuNNN spelling must parse, and
// an explicit value must REPLACE the inferred floor provenance rather than be
// dropped.
func TestMinRuntimeFloorForJob_CuNNNSpellingParses(t *testing.T) {
	dir := writeTestUVLockCu128(t)
	writeScriptWithCUDADriverMin(t, dir, "cu128")

	rf, err := MinRuntimeFloorForJob(dir, "uv run train.py")
	if err != nil {
		t.Fatalf("MinRuntimeFloorForJob: %v", err)
	}
	if rf.Req.MinCUDAVersion != "12.8" {
		t.Errorf("MinCUDAVersion = %q, want %q (explicit cu128)", rf.Req.MinCUDAVersion, "12.8")
	}
	if rf.Req.MinDriverVersion != 570 {
		t.Errorf("MinDriverVersion = %d, want 570", rf.Req.MinDriverVersion)
	}
	if !strings.Contains(rf.CUDAOrigin, "script [tool.weft]") {
		t.Errorf("CUDAOrigin = %q, want script provenance", rf.CUDAOrigin)
	}
}

// An explicit cuda-driver-min may LOWER the inferred floor: a library floor
// of 13.0 drops to 12.0 / driver 525 when the user pins it down.
func TestMinRuntimeFloorForJob_ExplicitLowersInferredFloor(t *testing.T) {
	dir := writeTestUVLockCu128(t)
	writeScriptWithCUDADriverMin(t, dir, "12.0")

	rf, err := MinRuntimeFloorForJob(dir, `uv run --with "vllm>=0.20" train.py`)
	if err != nil {
		t.Fatalf("MinRuntimeFloorForJob: %v", err)
	}
	if rf.Req.MinCUDAVersion != "12.0" {
		t.Errorf("MinCUDAVersion = %q, want %q (explicit lowers library floor)", rf.Req.MinCUDAVersion, "12.0")
	}
	if rf.Req.MinDriverVersion != 525 {
		t.Errorf("MinDriverVersion = %d, want 525", rf.Req.MinDriverVersion)
	}
}

// cuda-driver-min = "any" clears the inferred CUDA and driver floors.
func TestMinRuntimeFloorForJob_AnyClearsFloors(t *testing.T) {
	dir := writeTestUVLockCu128(t)
	writeScriptWithCUDADriverMin(t, dir, "any")

	rf, err := MinRuntimeFloorForJob(dir, "uv run train.py")
	if err != nil {
		t.Fatalf("MinRuntimeFloorForJob: %v", err)
	}
	if rf.Req.MinCUDAVersion != "" || rf.Req.MinDriverVersion != 0 {
		t.Errorf("floors = %q/%d, want cleared", rf.Req.MinCUDAVersion, rf.Req.MinDriverVersion)
	}
}

// Unparseable explicit metadata returns an error (surfaced at submit time)
// while the floor still reflects the sources that parsed.
func TestMinRuntimeFloorForJob_GarbageErrors(t *testing.T) {
	dir := writeTestUVLockCu128(t)
	writeScriptWithCUDADriverMin(t, dir, "garbage")

	rf, err := MinRuntimeFloorForJob(dir, "uv run train.py")
	if err == nil {
		t.Fatal("expected parse error for cuda-driver-min = garbage")
	}
	if rf.Req.MinCUDAVersion != "12.8" {
		t.Errorf("MinCUDAVersion = %q, want operational floor retained", rf.Req.MinCUDAVersion)
	}
}

// An explicit min-driver is preserved exactly — the CUDA-floor backfill must
// not raise it.
func TestRuntimeFloor_ExplicitDriverNotRaised(t *testing.T) {
	var rf RuntimeFloor
	rf.MergeInferred(cloud.ImageRequirements{MinCUDAVersion: "12.8"}, "torch pin")
	if err := rf.ApplyExplicit("530", "", "script [tool.weft]"); err != nil {
		t.Fatalf("ApplyExplicit: %v", err)
	}
	rf.FinalizeDriver()
	if rf.Req.MinDriverVersion != 530 {
		t.Errorf("MinDriverVersion = %d, want explicit 530 preserved", rf.Req.MinDriverVersion)
	}
}

func TestResolveEffectiveRuntime_ProjectEnvOwnsTorch(t *testing.T) {
	dir := t.TempDir()
	writePyproject(t, dir, `[project]
dependencies = ["torch>=2.6"]
`)
	writeUVLock(t, dir, `
[[package]]
name = "torch"
version = "2.6.0"
source = { registry = "https://download.pytorch.org/whl/cu124" }
wheels = [
    { url = "https://download.pytorch.org/whl/cu124/torch-2.6.0%2Bcu124-cp312-cp312-linux_x86_64.whl" },
]
`)

	// Plain project command: project env imports torch.
	runtime, err := ResolveEffectiveRuntime(dir, "uv run python train.py", EffectiveRuntimeOptions{FloorMode: RuntimeFloorExact})
	if err != nil {
		t.Fatalf("ResolveEffectiveRuntime: %v", err)
	}
	if !runtime.Floor.ProjectEnvOwnsTorch {
		t.Errorf("ProjectEnvOwnsTorch = false, want true")
	}
	if runtime.Floor.Req.MinCUDAVersion != "12.4" {
		t.Errorf("MinCUDAVersion = %q, want 12.4", runtime.Floor.Req.MinCUDAVersion)
	}
	// The cu124 wheel resolves, so the pin is hard and binds the image.
	if runtime.Floor.ProjectTorchPinCUDA != "12.4" {
		t.Errorf("ProjectTorchPinCUDA = %q, want 12.4", runtime.Floor.ProjectTorchPinCUDA)
	}

	// Isolated PEP 723 script: project env is skipped.
	script := filepath.Join(dir, "infer.py")
	writeScript(t, script, `# /// script
# dependencies = ["vllm==0.19.1"]
# [tool.weft]
# isolated = true
# ///
import vllm
`)
	runtime, err = ResolveEffectiveRuntime(dir, "uv run infer.py", EffectiveRuntimeOptions{FloorMode: RuntimeFloorExact})
	if err != nil {
		t.Fatalf("ResolveEffectiveRuntime: %v", err)
	}
	if runtime.Floor.ProjectEnvOwnsTorch {
		t.Errorf("isolated script: ProjectEnvOwnsTorch = true, want false")
	}
	if runtime.Floor.Req.MinCUDAVersion != "12.8" {
		t.Errorf("isolated script: MinCUDAVersion = %q, want 12.8 from vllm floor", runtime.Floor.Req.MinCUDAVersion)
	}
	if !runtime.Floor.NeedsDevel {
		t.Errorf("isolated script: NeedsDevel = false, want true")
	}
	// The project lockfile is not even read for a script-owned env, so no
	// hard pin is recorded even though the same cu124 lock is present.
	if runtime.Floor.ProjectTorchPinCUDA != "" {
		t.Errorf("isolated script: ProjectTorchPinCUDA = %q, want empty", runtime.Floor.ProjectTorchPinCUDA)
	}
}

func TestResolveEffectiveRuntime_UnresolvedProjectPin(t *testing.T) {
	// A bare range proves the project uses torch but binds no CUDA wheel, so
	// the project env owns torch while no hard pin governs the image.
	dir := t.TempDir()
	writePyproject(t, dir, `[project]
dependencies = ["torch>=2.6"]
`)

	runtime, err := ResolveEffectiveRuntime(dir, "uv run python train.py", EffectiveRuntimeOptions{FloorMode: RuntimeFloorExact})
	if err != nil {
		t.Fatalf("ResolveEffectiveRuntime: %v", err)
	}
	if !runtime.Floor.ProjectEnvOwnsTorch {
		t.Errorf("ProjectEnvOwnsTorch = false, want true")
	}
	if runtime.Floor.ProjectTorchPinCUDA != "" {
		t.Errorf("ProjectTorchPinCUDA = %q, want empty for a bare range", runtime.Floor.ProjectTorchPinCUDA)
	}
}

func writePyproject(t *testing.T, dir, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte(content), 0o644); err != nil {
		t.Fatalf("write pyproject.toml: %v", err)
	}
}

func writeUVLock(t *testing.T, dir, content string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "uv.lock"), []byte(content), 0o644); err != nil {
		t.Fatalf("write uv.lock: %v", err)
	}
}

func writeScript(t *testing.T, path, content string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
}

// a job that declared it owns its environment (setup policy "none")
// does not inherit the inspected project's CUDA/driver floor unless a command
// step provably imports the project environment. PEP 723 script floors and
// explicit overrides bind regardless.
func TestMinRuntimeFloorForSetupPolicyScopesProjectPin(t *testing.T) {
	newProject := func(t *testing.T) string {
		t.Helper()
		dir := t.TempDir()
		dataloc.WriteTestTorchPin(t, dir, "2.6.0", "cu124")
		return dir
	}

	t.Run("self-owned worker command inherits nothing", func(t *testing.T) {
		dir := newProject(t)
		rf, err := MinRuntimeFloorForSetupPolicy(dir, "review-worker --serve", "none")
		if err != nil {
			t.Fatalf("MinRuntimeFloorForSetupPolicy: %v", err)
		}
		if rf.Req.MinCUDAVersion != "" || rf.Req.MinDriverVersion != 0 {
			t.Fatalf("floors = %+v, want no project CUDA/driver floor", rf.Req)
		}
		if rf.ProjectTorchPinCUDA != "" {
			t.Fatalf("ProjectTorchPinCUDA = %q, want empty", rf.ProjectTorchPinCUDA)
		}
	})

	t.Run("proven project python keeps the floor", func(t *testing.T) {
		dir := newProject(t)
		for _, command := range []string{"uv run train.py", ".venv/bin/python train.py"} {
			rf, err := MinRuntimeFloorForSetupPolicy(dir, command, "none")
			if err != nil {
				t.Fatalf("MinRuntimeFloorForSetupPolicy(%q): %v", command, err)
			}
			if rf.Req.MinCUDAVersion != "12.0" || rf.Req.MinDriverVersion != 525 {
				t.Fatalf("%q floors = %+v, want torch 2.6.0+cu124 family floor 12.0/525", command, rf.Req)
			}
		}
	})

	t.Run("auto policy stays conservative", func(t *testing.T) {
		dir := newProject(t)
		rf, err := MinRuntimeFloorForJob(dir, "review-worker --serve")
		if err != nil {
			t.Fatalf("MinRuntimeFloorForJob: %v", err)
		}
		if rf.Req.MinCUDAVersion != "12.0" || rf.Req.MinDriverVersion != 525 {
			t.Fatalf("floors = %+v, want the conservative project family floor", rf.Req)
		}
	})

	t.Run("script-owned torch binds the owned job", func(t *testing.T) {
		dir := newProject(t)
		writeScript(t, filepath.Join(dir, "entry.py"), `# /// script
# dependencies = ["torch==2.9.1"]
# ///
import torch
`)
		rf, err := MinRuntimeFloorForSetupPolicy(dir, "uv run entry.py", "none")
		if err != nil {
			t.Fatalf("MinRuntimeFloorForSetupPolicy: %v", err)
		}
		if rf.Req.MinCUDAVersion != "12.8" || rf.Req.MinDriverVersion != 570 {
			t.Fatalf("floors = %+v, want the script's own 2.9.1+cu128 floor 12.8/570", rf.Req)
		}
	})
}
