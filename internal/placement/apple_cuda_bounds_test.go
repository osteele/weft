package placement

import (
	"strings"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/inventory"
)

// wb207: a torch pin that resolves to a CUDA wheel (e.g. a Linux-only cu128
// pin) makes weft infer a CUDA floor, a derived driver floor, and torch arch
// bounds. Those bounds describe the CUDA build the dependencies resolve to;
// they must not reject an Apple-only host for a job that requests no GPU or
// requests Apple GPUs. A job requesting an unspecified or NVIDIA GPU keeps
// them, which keeps a CUDA-pinned project off Apple hosts. An explicit floor
// (--cuda-driver-min / min-driver) is the user stating the job needs CUDA,
// so it still fails closed there, and unknown GPU inventory fails closed.

func appleOnlyHost() inventory.HostSpec {
	return inventory.HostSpec{
		Name: "studio",
		OS:   "darwin",
		GPUs: []inventory.GPUSpec{{
			Name: "Apple M2 Max (38 cores)", Class: "m2max", Memory: "64GB", Indices: []int{0},
		}},
	}
}

// inferredCUDAConstraints mirrors what resolveConstraints produces for a
// project whose torch pin resolves to a cu128 wheel: a CUDA 12.8 floor, the
// driver floor derived from it, and an inferred torch arch floor.
func inferredCUDAConstraints(gpuClass string) Constraints {
	return Constraints{
		GPUClass:                gpuClass,
		MinCUDAVersion:          "12.8",
		MinDriverVersion:        570,
		MinDriverVersionDerived: true,
		MinComputeCap:           "7.5",
	}
}

func TestCheckHostConstraints_AppleHostInferredCUDAFloorEligible(t *testing.T) {
	ok, reasons := checkHostConstraintResult(appleOnlyHost(), inferredCUDAConstraints("apple"))
	if !ok {
		t.Fatalf("--gpu apple job with inferred CUDA floor rejected on Apple-only host; want eligible (reasons=%v)", reasons)
	}
}

func TestCheckHostConstraints_AppleHostExplicitCUDAFloorIneligible(t *testing.T) {
	c := inferredCUDAConstraints("apple")
	c.CUDAFloorExplicit = true
	ok, reasons := checkHostConstraintResult(appleOnlyHost(), c)
	if ok {
		t.Fatal("explicit CUDA floor accepted an Apple-only host; want ineligible")
	}
	joined := strings.Join(reasons, "; ")
	if !strings.Contains(joined, "driver floor") || !strings.Contains(joined, ">=570") {
		t.Fatalf("reasons = %v; want the driver-floor failure, got %q", reasons, joined)
	}
}

func TestEvaluateEligibility_AppleHostUnknownInventoryFailsClosed(t *testing.T) {
	spec := TargetSpec{
		Devices:                         []TargetDevice{TargetDeviceFromGPU("m2max", "Apple M2 Max", 64, 1, nil)},
		GPUInventoryKnown:               false,
		MaxComputeCapUnknownFailsClosed: true,
	}

	t.Run("inferred CUDA and driver floors keep binding", func(t *testing.T) {
		v := EvaluateEligibility(inferredCUDAConstraints("apple"), spec)
		if v.Eligible {
			t.Fatal("unknown GPU inventory treated as confirmed non-CUDA; want ineligible")
		}
		if joined := strings.Join(v.Messages(), "; "); !strings.Contains(joined, "driver floor") {
			t.Fatalf("reasons = %v; want the driver-floor failure", v.Messages())
		}
	})

	t.Run("arch bounds keep applying to devices", func(t *testing.T) {
		c := Constraints{GPUClass: "apple", MinComputeCap: "7.5"}
		v := EvaluateEligibility(c, spec)
		if v.Eligible {
			t.Fatal("unknown GPU inventory exempted an Apple device from arch bounds; want ineligible")
		}
		if len(v.Reasons) == 0 || v.Reasons[0].Kind != ReasonComputeCapMin {
			t.Fatalf("reasons = %+v; want an arch-floor rejection", v.Reasons)
		}
	})
}

func TestCheckHostConstraints_NVIDIAHostNoDriverInferredFloorIneligible(t *testing.T) {
	host := inventory.HostSpec{
		Name: "host-beta",
		OS:   "linux",
		GPUs: []inventory.GPUSpec{{Name: "RTX 3090", Class: "rtx3090", Memory: "24GB", Indices: []int{0}}},
	}
	ok, reasons := checkHostConstraintResult(host, inferredCUDAConstraints("nvidia"))
	if ok {
		t.Fatal("inferred CUDA floor accepted an NVIDIA host with no recorded driver; want ineligible")
	}
	if joined := strings.Join(reasons, "; "); !strings.Contains(joined, "no recorded NVIDIA driver") {
		t.Fatalf("reasons = %v; want the missing-driver failure, got %q", reasons, joined)
	}
}

func TestEvaluateEligibility_MixedHostArchBoundsRejectNVIDIAOnly(t *testing.T) {
	spec := TargetSpec{
		Devices: []TargetDevice{
			TargetDeviceFromGPU("rtx3090", "NVIDIA GeForce RTX 3090", 24, 1, []int{0}),
			TargetDeviceFromGPU("m2max", "Apple M2 Max", 96, 1, []int{1}),
		},
		GPUInventoryKnown:               true,
		MaxComputeCapUnknownFailsClosed: true,
	}

	// The RTX 3090's compute cap (8.6) sits below the floor; the Apple device
	// must not satisfy the --gpu nvidia job in its place, and the arch floor
	// must still reject the card.
	c := Constraints{GPUClass: "nvidia", MinComputeCap: "9.0"}
	v := EvaluateEligibility(c, spec)
	if v.Eligible {
		t.Fatal("Apple device satisfied a --gpu nvidia job no NVIDIA card could; want ineligible")
	}
	if len(v.Reasons) == 0 || v.Reasons[0].Kind != ReasonComputeCapMin {
		t.Fatalf("reasons = %+v; want an arch-floor rejection of the NVIDIA card", v.Reasons)
	}

	// The arch bounds are CUDA bounds: they do not reject the Apple device
	// when the job asks for it.
	appleJob := Constraints{GPUClass: "apple", MinComputeCap: "9.0"}
	if v := EvaluateEligibility(appleJob, spec); !v.Eligible {
		t.Fatalf("--gpu apple job rejected by CUDA arch bounds on the same host: %v", v.Messages())
	}
}

func TestRuntimeFloor_CUDAExplicitProvenance(t *testing.T) {
	var rf RuntimeFloor
	rf.MergeInferred(cloud.ImageRequirements{MinCUDAVersion: "12.8"}, "torch pin")
	if rf.CUDAExplicit {
		t.Fatal("MergeInferred must not set CUDAExplicit")
	}
	if err := rf.ApplyExplicit("", "cu128", "script [tool.weft]"); err != nil {
		t.Fatalf("ApplyExplicit: %v", err)
	}
	if !rf.CUDAExplicit || rf.CUDAOrigin != "script [tool.weft]" {
		t.Fatalf("CUDAExplicit = %v, origin = %q; want explicit provenance from the explicit source", rf.CUDAExplicit, rf.CUDAOrigin)
	}
	if err := rf.ApplyExplicit("", "any", "--cuda-driver-min"); err != nil {
		t.Fatalf("ApplyExplicit(any): %v", err)
	}
	if rf.CUDAExplicit || rf.Req.MinCUDAVersion != "" {
		t.Fatalf("CUDAExplicit = %v, floor = %q; want the explicit clear to clear both", rf.CUDAExplicit, rf.Req.MinCUDAVersion)
	}

	var driverOnly RuntimeFloor
	driverOnly.MergeInferred(cloud.ImageRequirements{MinCUDAVersion: "12.8"}, "torch pin")
	if err := driverOnly.ApplyExplicit("530", "", "script [tool.weft]"); err != nil {
		t.Fatalf("ApplyExplicit(min-driver): %v", err)
	}
	// CUDAExplicit tracks the CUDA floor's provenance; an explicit min-driver
	// marks DriverExplicit instead. The Constraints-level union of the two is
	// what binds explicit floors to non-CUDA targets.
	if driverOnly.CUDAExplicit || !driverOnly.DriverExplicit {
		t.Fatalf("CUDAExplicit = %v, DriverExplicit = %v; want an explicit min-driver to set DriverExplicit only", driverOnly.CUDAExplicit, driverOnly.DriverExplicit)
	}
}

// A CUDA-pinned project asking for "a GPU" (memory floor, no class) means a
// CUDA GPU: the inferred bounds still bind an Apple-only host.
func TestCheckHostConstraints_AppleHostUnclassedGPURequestKeepsInferredBounds(t *testing.T) {
	c := inferredCUDAConstraints("")
	c.GPUMemGB = 8
	if ok, _ := checkHostConstraintResult(appleOnlyHost(), c); ok {
		t.Fatal("unclassed GPU request from a CUDA-pinned project placed on an Apple-only host; want ineligible")
	}
	c = inferredCUDAConstraints("nvidia")
	if ok, _ := checkHostConstraintResult(appleOnlyHost(), c); ok {
		t.Fatal("--gpu nvidia job placed on an Apple-only host; want ineligible")
	}
}

func TestGPUConstraintRequestsAppleOnly(t *testing.T) {
	for class, want := range map[string]bool{
		"apple": true, "m2": true, "m2+": true, "m2max": true,
		"nvidia": false, "ampere": false, "a100": false, "": false,
	} {
		if got := ParseGPUConstraint(class).RequestsAppleOnly(); got != want {
			t.Errorf("RequestsAppleOnly(%q) = %v, want %v", class, got, want)
		}
	}
}

// A torch job that requests no GPU keeps running on CPU-only and Apple hosts
// even when its project sets an explicit cuda-driver-min: the floor describes
// the wheel's CUDA build, and a no-GPU job will not run CUDA there.
func TestCheckHostConstraints_NoGPUJobExplicitFloorAllowsNonCUDAHosts(t *testing.T) {
	c := inferredCUDAConstraints("")
	c.MinComputeCap = ""
	c.CUDAFloorExplicit = true
	cpuOnly := inventory.HostSpec{Name: "cpu-box", OS: "linux"}
	for _, host := range []inventory.HostSpec{cpuOnly, appleOnlyHost()} {
		if ok, reasons := checkHostConstraintResult(host, c); !ok {
			t.Errorf("no-GPU job with explicit floor rejected on %s: %v", host.Name, reasons)
		}
	}
}
