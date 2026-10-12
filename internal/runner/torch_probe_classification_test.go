package runner

import (
	"strings"
	"testing"

	"github.com/osteele/weft/internal/compat"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
)

func TestClassifyTorchCUDAProbe(t *testing.T) {
	cases := []struct {
		name, want, detail string
		probe              *compat.GPUProbe
	}{
		{"below floor", db.FailureReasonTorchPreflightPlacementDefect, "placement defect", &compat.GPUProbe{Status: "ok", DriverVersion: "550.90.07", GPUs: []compat.ProbedGPU{{Name: "RTX 4090", ComputeCapability: "8.9"}}}},
		{"at floor", db.FailureReasonInfraTorchPreflightFailed, "host infrastructure", &compat.GPUProbe{Status: "ok", DriverVersion: "570.133.07"}},
		{"above floor", db.FailureReasonInfraTorchPreflightFailed, "host infrastructure", &compat.GPUProbe{Status: "ok", DriverVersion: "580.1"}},
		{"unknown", db.FailureReasonInfraTorchPreflightFailed, "driver unknown", nil},
		{"failed probe", db.FailureReasonInfraTorchPreflightFailed, "driver unknown", &compat.GPUProbe{Status: "failed", Error: "nvidia-smi missing"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			reason, detail := classifyTorchCUDAProbe(tc.probe, 570, t.TempDir(), "python train.py")
			if reason != tc.want || !strings.Contains(detail, tc.detail) {
				t.Fatalf("%q %q", reason, detail)
			}
			if tc.name == "below floor" && db.IsInfraFailureReason(reason) {
				t.Fatal("placement defect must not trigger infra relaunch")
			}
		})
	}
}

func TestClassifyTorchCUDAProbeArch(t *testing.T) {
	dir := t.TempDir()
	dataloc.WriteTestTorchPin(t, dir, "2.6.0", "cu128")
	probe := &compat.GPUProbe{Status: "ok", DriverVersion: "570.133.07", GPUs: []compat.ProbedGPU{
		{Name: "RTX 4090", ComputeCapability: "8.9"},
		{Name: "RTX 5090", ComputeCapability: "12.0"},
	}}
	reason, detail := classifyTorchCUDAProbe(probe, 570, dir, "python train.py")
	if reason != db.FailureReasonTorchPreflightPlacementDefect || !strings.Contains(detail, "RTX 5090") || db.IsInfraFailureReason(reason) {
		t.Fatalf("classification = %q: %s", reason, detail)
	}
	reason, detail = classifyTorchCUDAProbe(probe, 570, dir, "python train.py", "0")
	if reason != db.FailureReasonInfraTorchPreflightFailed {
		t.Fatalf("unassigned GPU condemned placement: %q: %s", reason, detail)
	}
}
