package compat

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseGPUProbe(t *testing.T) {
	p, err := ParseGPUProbe("570.133.07, NVIDIA RTX 4090, 8.9\n570.133.07, NVIDIA RTX 5090, 12.0\n", "NVIDIA-SMI 570.133.07 Driver Version: 570.133.07 CUDA Version: 12.8")
	if err != nil {
		t.Fatal(err)
	}
	if p.DriverVersion != "570.133.07" || p.CUDADriverVersion != "12.8" || len(p.GPUs) != 2 || p.GPUs[1].ComputeCapability != "12.0" {
		t.Fatalf("probe = %+v", p)
	}
	for _, query := range []string{"", "570.1, RTX 4090, N/A", "unknown, RTX 4090, 8.9", "570.1, RTX 4090"} {
		if _, err := ParseGPUProbe(query, "CUDA Version: 12.8"); err == nil {
			t.Fatalf("accepted %q", query)
		}
	}
}

func TestGPUProbeFailureRecorded(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "nvidia-smi"), []byte("#!/bin/sh\necho 'device unavailable' >&2\nexit 3\n"), 0755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	p := ProbeGPU(1)
	if p.Status != "failed" || !strings.Contains(p.Error, "device unavailable") {
		t.Fatalf("probe = %+v", p)
	}
	if p := ProbeGPU(0); p.Status != "not_applicable" {
		t.Fatalf("CPU probe = %+v", p)
	}
	t.Setenv("PATH", t.TempDir())
	if p := ProbeGPU(1); p.Status != "failed" || !strings.Contains(p.Error, "nvidia-smi") {
		t.Fatalf("missing command: %+v", p)
	}
}
