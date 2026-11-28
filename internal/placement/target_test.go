package placement

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
)

func checkHostConstraintResult(host inventory.HostSpec, c Constraints) (bool, []string) {
	verdict := CheckHostConstraints(host, c)
	if !verdict.Eligible {
		return false, verdict.Messages()
	}
	return true, hostGPUPassReasons(host, c)
}

func TestEvaluateEligibilityHostParityWithCheckHostConstraints(t *testing.T) {
	inventory.UseTestHosts(t)
	tests := []struct {
		name string
		c    Constraints
	}{
		{name: "a100", c: Constraints{GPUClass: "a100"}},
		{name: "rtx3090", c: Constraints{GPUClass: "rtx3090"}},
		{name: "bare numeric normalizes", c: Constraints{GPUClass: "3090"}},
		{name: "nvidia family", c: Constraints{GPUClass: "nvidia"}},
		{name: "ampere generation", c: Constraints{GPUClass: "ampere"}},
		{name: "ampere plus generation", c: Constraints{GPUClass: "ampere+"}},
		{name: "turing generation", c: Constraints{GPUClass: "turing"}},
		{name: "memory floor", c: Constraints{GPUMemGB: 24}},
		{name: "matching count", c: Constraints{GPUClass: "a100", NumGPUs: 2}},
		{name: "insufficient count", c: Constraints{GPUClass: "a100", NumGPUs: 3}},
		{name: "arch floor", c: Constraints{GPUMemGB: 1, MinComputeCap: "7.5"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			for _, host := range inventory.TestHosts() {
				oldEligible, _ := checkHostConstraintResult(host, tt.c)
				got := EvaluateEligibility(tt.c, TargetSpecFromHostSpec(host, nil, nil))
				if got.Eligible != oldEligible {
					t.Fatalf("%s: EvaluateEligibility = %v (%v), CheckHostConstraints = %v",
						host.Name, got.Eligible, got.Messages(), oldEligible)
				}
			}
		})
	}
}

func TestEvaluateEligibilityHostAxes(t *testing.T) {
	host := inventory.HostSpec{
		Name:     "host-beta",
		CPUCores: 16,
		Memory:   "64GB",
		GPUs: []inventory.GPUSpec{{
			Name:   "RTX 3090",
			Class:  "rtx3090",
			Memory: "24GB",
		}},
	}
	tests := []struct {
		name        string
		constraints Constraints
		wantKind    EligibilityReasonKind
	}{
		{
			name:        "cpu cores",
			constraints: Constraints{CPUCores: 32},
			wantKind:    ReasonCPUCores,
		},
		{
			name:        "host ram",
			constraints: Constraints{CPUMemGB: 128},
			wantKind:    ReasonHostRAM,
		},
		{
			name:        "interconnect",
			constraints: Constraints{GPUClass: "nvidia", Interconnect: "nvlink"},
			wantKind:    ReasonInterconnect,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			verdict := EvaluateEligibility(tt.constraints, TargetSpecFromHostSpec(host, nil, nil))
			if verdict.Eligible {
				t.Fatal("EvaluateEligibility eligible, want host-axis rejection")
			}
			if !hasReason(verdict, tt.wantKind) {
				t.Fatalf("reasons = %+v, want %s", verdict.Reasons, tt.wantKind)
			}
		})
	}
}

func TestEvaluateEligibilityRequiredCapabilities(t *testing.T) {
	target := TargetSpec{
		Capabilities:           []string{"agent:codex", "service:r2"},
		CapabilityAvailability: map[string]int{"agent:codex": 1},
	}
	if got := EvaluateEligibility(Constraints{RequiredCapabilities: []string{"agent:codex"}}, target); !got.Eligible {
		t.Fatalf("matching capability rejected: %v", got.Messages())
	}
	if got := EvaluateEligibility(Constraints{RequiredCapabilities: []string{"agent:gemini"}}, target); got.Eligible {
		t.Fatal("missing capability accepted")
	}
	target.CapabilityAvailability["agent:codex"] = 0
	if got := EvaluateEligibility(Constraints{RequiredCapabilities: []string{"agent:codex"}}, target); got.Eligible {
		t.Fatal("capability with exhausted concurrency accepted")
	}
	target.CapabilityAvailability["agent:codex"] = 1
	remaining := 0
	target.AgentSlotsRemaining = &remaining
	if got := EvaluateEligibility(Constraints{RequiredCapabilities: []string{"agent:codex"}}, target); got.Eligible {
		t.Fatal("agent capability with exhausted shared concurrency accepted")
	}
}

// This kills mutations that drop edge-authorized targets while deriving job
// constraints, remove their hard filter, or treat it as advisory.
func TestEvaluateEligibilityAuthorizedTargets(t *testing.T) {
	constraints := ConstraintsFromJob(&db.Job{EdgeAuthorizedTargets: []string{"host-alpha", "HOST-BETA"}})
	if got := strings.Join(constraints.AuthorizedTargets, ","); got != "host-alpha,HOST-BETA" {
		t.Fatalf("job constraints authorized targets = %q", got)
	}
	if verdict := EvaluateEligibility(constraints, TargetSpec{Name: "host-beta"}); !verdict.Eligible {
		t.Fatalf("authorized target rejected: %v", verdict.Messages())
	}
	verdict := EvaluateEligibility(constraints, TargetSpec{Name: "host-gamma"})
	if verdict.Eligible {
		t.Fatal("target outside edge authorization was eligible")
	}
	if len(verdict.Reasons) != 1 || verdict.Reasons[0].Kind != ReasonAuthorizedTarget || verdict.Reasons[0].Message != `target "host-gamma" is outside the authorized targets [host-alpha HOST-BETA]` {
		t.Fatalf("outside-target reasons = %#v", verdict.Reasons)
	}
}

func TestEvaluateEligibilityHostAxisUnknownCoresAndRAMPass(t *testing.T) {
	target := TargetSpecFromHostSpec(inventory.HostSpec{Name: "legacy"}, nil, nil)
	verdict := EvaluateEligibility(Constraints{CPUCores: 32, CPUMemGB: 128}, target)
	if !verdict.Eligible {
		t.Fatalf("EvaluateEligibility = ineligible (%v), want unknown host cores/RAM accepted", verdict.Messages())
	}
}

func TestEvaluateEligibilityGPUCountUsesIndividuallyMatchingDevices(t *testing.T) {
	host := inventory.HostSpec{
		Name: "mixed",
		GPUs: []inventory.GPUSpec{
			{Name: "A100 80GB PCIe", Class: "a100", Memory: "80GB", Indices: []int{0, 1}},
			{Name: "RTX 3090", Class: "rtx3090", Memory: "24GB", Indices: []int{2, 3}},
		},
	}
	verdict := EvaluateEligibility(Constraints{GPUClass: "a100", NumGPUs: 3}, TargetSpecFromHostSpec(host, nil, nil))
	if verdict.Eligible {
		t.Fatalf("EvaluateEligibility eligible, want count rejection")
	}
	if !hasReason(verdict, ReasonGPUCount) {
		t.Fatalf("reasons = %+v, want %s", verdict.Reasons, ReasonGPUCount)
	}
}

func TestEvaluateEligibilityFreeCapacityUsesReservations(t *testing.T) {
	host := inventory.HostSpec{
		Name: "reserved",
		GPUs: []inventory.GPUSpec{
			{Name: "A100 80GB PCIe", Class: "a100", Memory: "80GB", Indices: []int{0, 1}},
		},
	}
	reservations := []GPUReservation{{JobID: 10, Count: 2, GPUClass: "a100"}}
	target := TargetSpecFromHostSpec(host, nil, reservations)
	verdict := EvaluateEligibility(Constraints{GPUClass: "a100"}, target)
	if verdict.Eligible {
		t.Fatalf("EvaluateEligibility eligible, want reservation rejection")
	}
	if !hasReason(verdict, ReasonGPUAvailability) {
		t.Fatalf("reasons = %+v, want %s", verdict.Reasons, ReasonGPUAvailability)
	}

	self := Constraints{GPUClass: "a100", SelfJobID: 10}
	if got := EvaluateEligibility(self, target); !got.Eligible {
		t.Fatalf("self reservation should be ignored, got %v", got.Messages())
	}
}

func TestEvaluateEligibilityCUDAChainUsesUnifiedValidator(t *testing.T) {
	target := TargetSpec{
		Name:              "cuda-old",
		CUDAVersion:       "12.0",
		NVIDIADriverMajor: 550,
		Devices: []TargetDevice{
			TargetDeviceFromGPU("rtx4090", "RTX 4090", 24, 1, nil),
		},
	}
	constraints := Constraints{
		GPUClass:       "nvidia",
		MinCUDAVersion: "12.8",
		VersionRequirements: []compat.Requirement{{
			Axis:       compat.AxisGLIBCXX,
			Comparator: compat.ComparatorVersionMin,
		}},
	}
	verdict := EvaluateEligibility(constraints, target)
	if verdict.Eligible {
		t.Fatal("EvaluateEligibility eligible, want CUDA chain rejection")
	}
	if !hasReason(verdict, ReasonCUDAChain) {
		t.Fatalf("reasons = %+v, want %s", verdict.Reasons, ReasonCUDAChain)
	}
}

func TestEvaluateEligibility_TorchNoGPUDriverFloorFailsClosedOnUnknownNVIDIAHost(t *testing.T) {
	c := resolvedTorchNoGPUConstraints(t)
	host := inventory.HostSpec{
		Name: "nvidia-without-driver",
		GPUs: []inventory.GPUSpec{{
			Name: "NVIDIA GeForce RTX 3090", Class: "rtx3090", Memory: "24GB", Indices: []int{0},
		}},
	}

	verdict := EvaluateEligibility(c, TargetSpecFromHostSpec(host, nil, nil))
	if verdict.Eligible {
		t.Fatal("EvaluateEligibility eligible, want fail-closed rejection for missing driver")
	}
	if !hasReason(verdict, ReasonCompatibility) || !strings.Contains(strings.Join(verdict.Messages(), "; "), "driver floor: no recorded NVIDIA driver") {
		t.Fatalf("reasons = %+v, want missing-driver compatibility rejection", verdict.Reasons)
	}
}

func TestEvaluateEligibility_TorchNoGPUDriverFloorAllowsRecordedNVIDIAHost(t *testing.T) {
	c := resolvedTorchNoGPUConstraints(t)
	host := inventory.HostSpec{
		Name:                "nvidia-compatible-driver",
		NVIDIADriverVersion: "570.86.15",
		CUDAVersion:         "12.8",
		GPUs: []inventory.GPUSpec{{
			Name: "NVIDIA GeForce RTX 3090", Class: "rtx3090", Memory: "24GB", Indices: []int{0},
		}},
	}

	verdict := EvaluateEligibility(c, TargetSpecFromHostSpec(host, nil, nil))
	if !verdict.Eligible {
		t.Fatalf("EvaluateEligibility rejected compatible NVIDIA host: %v", verdict.Messages())
	}
}

func TestEvaluateEligibility_DerivedDriverFloorAllowsRecordedCUDAWithoutDriver(t *testing.T) {
	c := resolvedTorchNoGPUConstraints(t)
	host := inventory.HostSpec{
		Name:        "nvidia-compatible-cuda",
		CUDAVersion: c.MinCUDAVersion,
		GPUs: []inventory.GPUSpec{{
			Name: "NVIDIA GeForce RTX 3090", Class: "rtx3090", Memory: "24GB", Indices: []int{0},
		}},
	}

	verdict := EvaluateEligibility(c, TargetSpecFromHostSpec(host, nil, nil))
	if !verdict.Eligible {
		t.Fatalf("EvaluateEligibility rejected host with recorded CUDA compatibility and no driver: %v", verdict.Messages())
	}
}

func TestEvaluateEligibility_DerivedDriverFloorRejectsMissingDriverAndCUDA(t *testing.T) {
	c := resolvedTorchNoGPUConstraints(t)
	host := inventory.HostSpec{
		Name: "nvidia-without-cuda-or-driver",
		GPUs: []inventory.GPUSpec{{
			Name: "NVIDIA GeForce RTX 3090", Class: "rtx3090", Memory: "24GB", Indices: []int{0},
		}},
	}

	verdict := EvaluateEligibility(c, TargetSpecFromHostSpec(host, nil, nil))
	if verdict.Eligible {
		t.Fatal("EvaluateEligibility eligible, want fail-closed rejection for missing driver and CUDA compatibility")
	}
	if !hasReason(verdict, ReasonCompatibility) || !strings.Contains(strings.Join(verdict.Messages(), "; "), "driver floor: no recorded NVIDIA driver") {
		t.Fatalf("reasons = %+v, want missing-driver compatibility rejection", verdict.Reasons)
	}
}

func TestEvaluateEligibility_TorchNoGPUDriverAndCUDAFloorsAllowAppleMPSHost(t *testing.T) {
	c := resolvedTorchNoGPUConstraints(t)
	host := inventory.HostSpec{
		Name: "mps-only",
		OS:   "darwin",
		Arch: "arm64",
		GPUs: []inventory.GPUSpec{{
			Name: "Apple M2 Max (38 cores)", Class: "m2max", Memory: "64GB", Indices: []int{0},
		}},
	}

	verdict := EvaluateEligibility(c, TargetSpecFromHostSpec(host, nil, nil))
	if !verdict.Eligible {
		t.Fatalf("EvaluateEligibility rejected Apple/MPS host for non-GPU torch job: %v", verdict.Messages())
	}
}

func TestEvaluateEligibility_TorchNoGPUCUDAFloorFailsClosedOnUnknownNVIDIAHost(t *testing.T) {
	c := resolvedTorchNoGPUConstraints(t)
	c.MinDriverVersion = 0
	c.VersionRequirements = nil
	host := inventory.HostSpec{
		Name:                "nvidia-without-cuda",
		NVIDIADriverVersion: "570.86.15",
		GPUs: []inventory.GPUSpec{{
			Name: "NVIDIA GeForce RTX 3090", Class: "rtx3090", Memory: "24GB", Indices: []int{0},
		}},
	}

	verdict := EvaluateEligibility(c, TargetSpecFromHostSpec(host, nil, nil))
	if verdict.Eligible {
		t.Fatal("EvaluateEligibility eligible, want fail-closed rejection for missing CUDA compatibility")
	}
	if !hasReason(verdict, ReasonCompatibility) || !strings.Contains(strings.Join(verdict.Messages(), "; "), "CUDA floor: no recorded CUDA compatibility") {
		t.Fatalf("reasons = %+v, want missing-CUDA compatibility rejection", verdict.Reasons)
	}

	host.CUDAVersion = "12.8"
	verdict = EvaluateEligibility(c, TargetSpecFromHostSpec(host, nil, nil))
	if !verdict.Eligible {
		t.Fatalf("EvaluateEligibility rejected host with recorded CUDA compatibility: %v", verdict.Messages())
	}
}

func TestEvaluateEligibilityMaxComputeCapUnknownFailsClosed(t *testing.T) {
	host := inventory.HostSpec{
		Name:        "future",
		CUDAVersion: "12.9",
		GPUs: []inventory.GPUSpec{{
			Name:   "Mystery Accelerator Z9",
			Class:  "mysteryz9",
			Memory: "80GB",
		}},
	}
	c := Constraints{MaxComputeCap: "9.0"}
	verdict := EvaluateEligibility(c, TargetSpecFromHostSpec(host, nil, nil))
	if verdict.Eligible {
		t.Fatalf("EvaluateEligibility = eligible, want unknown max cap to fail closed")
	}
	if !hasReason(verdict, ReasonComputeCapMax) {
		t.Fatalf("reasons = %+v, want %s", verdict.Reasons, ReasonComputeCapMax)
	}
	if ok, _ := checkHostConstraintResult(host, c); ok {
		t.Fatalf("CheckHostConstraints = eligible, want wrapper to follow EvaluateEligibility")
	}
}

func TestEvaluateEligibilityMinComputeCapUnknownFailsClosed(t *testing.T) {
	target := TargetSpec{
		Name: "unknown-min",
		Devices: []TargetDevice{{
			Name:     "Mystery Accelerator Z9",
			Class:    "mysteryz9",
			Family:   "nvidia",
			MemoryGB: 80,
			Count:    1,
		}},
	}
	verdict := EvaluateEligibility(Constraints{GPUMemGB: 1, MinComputeCap: "7.5"}, target)
	if verdict.Eligible {
		t.Fatal("EvaluateEligibility eligible, want min-cap unknown rejection")
	}
	if !hasReason(verdict, ReasonComputeCapMin) {
		t.Fatalf("reasons = %+v, want %s", verdict.Reasons, ReasonComputeCapMin)
	}
}

func hasReason(v Verdict, kind EligibilityReasonKind) bool {
	return slices.ContainsFunc(v.Reasons, func(r EligibilityReason) bool {
		return r.Kind == kind
	})
}

func resolvedTorchNoGPUConstraints(t *testing.T) Constraints {
	t.Helper()
	dir := writeTestUVLockCu128(t)
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("import torch\n"), 0o644); err != nil {
		t.Fatalf("write train.py: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pyproject.toml"), []byte("[project]\ndependencies = [\"torch==2.9.1\"]\n"), 0o644); err != nil {
		t.Fatalf("write pyproject.toml: %v", err)
	}
	resolved, err := ResolveConstraints(ConstraintSource{LocalDir: dir, Command: "uv run train.py"})
	if err != nil {
		t.Fatalf("ResolveConstraints: %v", err)
	}
	c := resolved.Constraints
	if c.NeedsGPU() {
		t.Fatal("precondition: torch project should not request a GPU")
	}
	if c.MinDriverVersion == 0 || c.MinCUDAVersion == "" {
		t.Fatalf("precondition: torch project did not resolve driver/CUDA floors: driver=%d cuda=%q", c.MinDriverVersion, c.MinCUDAVersion)
	}
	if !c.MinDriverVersionDerived {
		t.Fatalf("precondition: driver floor should be derived from inferred CUDA floor: %+v", c)
	}
	if !hasVersionRequirement(c, compat.AxisNVIDIADriver) || !hasVersionRequirement(c, compat.AxisCUDA) {
		t.Fatalf("precondition: resolved floors did not become enforceable requirements: %+v", c.VersionRequirements)
	}
	return c
}

func hasVersionRequirement(c Constraints, axis compat.Axis) bool {
	return slices.ContainsFunc(c.VersionRequirements, func(req compat.Requirement) bool {
		return req.Axis == axis
	})
}

func TestEvaluateEligibility_GPUMemMaxGB(t *testing.T) {
	target80 := TargetSpec{
		Name: "host-80gb",
		Devices: []TargetDevice{
			{Name: "NVIDIA A100-SXM4-80GB", Class: "a100-sxm4", MemoryGB: 80, Family: "nvidia", Count: 1},
		},
		GPUInventoryKnown: true,
	}
	target40 := TargetSpec{
		Name: "host-40gb",
		Devices: []TargetDevice{
			{Name: "NVIDIA A100-SXM4-40GB", Class: "a100-sxm4", MemoryGB: 40, Family: "nvidia", Count: 1},
		},
		GPUInventoryKnown: true,
	}

	c40Max := Constraints{
		GPUClass:    "a100-sxm4",
		GPUMemGB:    40,
		GPUMemMaxGB: 40,
	}

	if got := EvaluateEligibility(c40Max, target80); got.Eligible {
		t.Errorf("EvaluateEligibility(target80) = eligible, want rejected by GPUMemMaxGB")
	}
	if got := EvaluateEligibility(c40Max, target40); !got.Eligible {
		t.Errorf("EvaluateEligibility(target40) = ineligible (%v), want eligible", got.Messages())
	}
}

// Physical VRAM selection must not turn a smaller workload reservation into
// a 24 GiB live-memory reservation, or admit an undersized card.
func TestIndependentGPUCapacityAndReservationEligibility(t *testing.T) {
	c := Constraints{GPUClass: "nvidia", GPUCapacityGB: 24, GPUMemGB: 10}
	reported := inventory.HostSpec{Name: "reported-24", GPUs: []inventory.GPUSpec{{Name: "NVIDIA sample", Class: "rtx3090", Memory: "24564MiB", Indices: []int{0}}}}
	if got := EvaluateEligibility(c, TargetSpecFromHostSpec(reported, nil, nil)); !got.Eligible {
		t.Fatalf("24564 MiB reported physical VRAM rejected despite 512 MiB allowance: %v", got.Messages())
	}
	for _, tc := range []struct {
		memory int
		want   bool
	}{{24, true}, {16, false}, {0, false}} {
		target := TargetSpec{Name: "fictional", Devices: []TargetDevice{{Name: "NVIDIA sample", Class: "rtx3090", Family: "nvidia", MemoryGB: tc.memory, Count: 1}}, GPUInventoryKnown: true}
		if got := EvaluateEligibility(c, target).Eligible; got != tc.want {
			t.Fatalf("%d GiB card eligible=%v, want %v", tc.memory, got, tc.want)
		}
	}
}

// An inventory host reporting an uncatalogued positively branded NVIDIA part
// (wj16121: offer said RTX 8000, the bootstrap probe found a Quadro RTX 8000)
// must satisfy a broad nvidia request exactly like catalogued NVIDIA parts do,
// while every architecture fact stays unknown: branding is not a generation,
// a compute cap, or a catalog model.
func TestUncataloguedNVIDIABrandingSatisfiesBroadFamilyOnly(t *testing.T) {
	quadroHost := inventory.HostSpec{
		Name: "quadro-host",
		GPUs: []inventory.GPUSpec{{Name: "Quadro RTX 8000", Class: "quadro rtx 8000", Memory: "48GB", Indices: []int{0}}},
	}
	target := TargetSpecFromHostSpec(quadroHost, nil, nil)
	device := target.Devices[0]
	if device.Family != "nvidia" {
		t.Fatalf("device family = %q, want nvidia from positive branding", device.Family)
	}
	if device.Generation != GenUnknown {
		t.Fatalf("device generation = %d, want GenUnknown: branding invents no generation", device.Generation)
	}
	if device.ComputeCap != "" {
		t.Fatalf("device compute cap = %q, want empty: branding invents no capability", device.ComputeCap)
	}

	eligible := map[string]bool{
		"nvidia": true,
		// Pre-existing uncatalogued-name boundary: the exact-model request
		// "rtx8000" keeps its full-name substring match ("quadroRTX8000"
		// contains "rtx8000"), independent of family recognition.
		"rtx8000":  true,
		"rtx8000+": true,
		"turing":   false,
		"turing+":  false,
		"ampere":   false,
		"m2max":    false,
	}
	for class, want := range eligible {
		if got := EvaluateEligibility(Constraints{GPUClass: class}, target).Eligible; got != want {
			t.Errorf("Quadro RTX 8000 vs %q eligible=%v, want %v", class, got, want)
		}
	}

	// A min-cap requirement has no evidence to compare against: the device
	// stays excluded instead of passing on branding.
	if got := EvaluateEligibility(Constraints{GPUMemGB: 16, MinComputeCap: "7.0"}, target).Eligible; got {
		t.Error("unknown compute cap admitted under a min-cap requirement")
	}

	// The same shape with no vendor evidence anywhere must not become
	// NVIDIA just because its family is empty.
	unknownHost := inventory.HostSpec{
		Name: "unknown-host",
		GPUs: []inventory.GPUSpec{{Name: "Future Accelerator Z9", Class: "futureacceleratorz9", Memory: "48GB", Indices: []int{0}}},
	}
	unknown := TargetSpecFromHostSpec(unknownHost, nil, nil)
	if unknown.Devices[0].Family != "" {
		t.Fatalf("unknown vendor family = %q, want empty", unknown.Devices[0].Family)
	}
	if got := EvaluateEligibility(Constraints{GPUClass: "nvidia"}, unknown).Eligible; got {
		t.Error("unbranded device admitted as nvidia")
	}
}
