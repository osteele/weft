package compat

import (
	"context"
	"encoding/csv"
	"fmt"
	"os/exec"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/sysload"
)

type ProbedGPU struct {
	Name              string `json:"name"`
	ComputeCapability string `json:"compute_capability"`
}

// GPUProbe is a bootstrap observation, not an offer's advertised capability.
type GPUProbe struct {
	Status            string      `json:"status"` // ok, failed, not_applicable
	Error             string      `json:"error,omitempty"`
	DriverVersion     string      `json:"driver_version,omitempty"`
	CUDADriverVersion string      `json:"cuda_driver_version,omitempty"` // driver-supported CUDA API, not wheel runtime
	GPUs              []ProbedGPU `json:"gpus,omitempty"`
}

var cudaHeader = regexp.MustCompile(`CUDA Version:\s*([0-9]+\.[0-9]+)`)
var driverVersion = regexp.MustCompile(`^[0-9]+(?:\.[0-9]+)*$`)
var computeCapability = regexp.MustCompile(`^[0-9]+\.[0-9]+$`)

// Validate accepts partial driver-only observations from the pre-agent gate.
func (r GPUProbe) Validate() error {
	switch r.Status {
	case "ok":
		if r.DriverMajor() <= 0 || r.Error != "" {
			return fmt.Errorf("invalid successful GPU probe")
		}
		if r.CUDADriverVersion != "" && !computeCapability.MatchString(r.CUDADriverVersion) {
			return fmt.Errorf("invalid driver-supported CUDA version %q", r.CUDADriverVersion)
		}
		for _, gpu := range r.GPUs {
			if strings.TrimSpace(gpu.Name) == "" || !computeCapability.MatchString(gpu.ComputeCapability) {
				return fmt.Errorf("invalid GPU observation: %+v", gpu)
			}
		}
	case "failed", "not_applicable":
		if r.DriverVersion != "" || r.CUDADriverVersion != "" || len(r.GPUs) > 0 ||
			(r.Status == "failed") != (strings.TrimSpace(r.Error) != "") {
			return fmt.Errorf("invalid %s GPU probe", r.Status)
		}
	default:
		return fmt.Errorf("invalid GPU probe status %q", r.Status)
	}
	return nil
}

func ParseGPUProbe(query, header string) (GPUProbe, error) {
	r := GPUProbe{Status: "ok"}
	rows, err := csv.NewReader(strings.NewReader(strings.TrimSpace(query))).ReadAll()
	if err != nil || len(rows) == 0 {
		return GPUProbe{}, fmt.Errorf("invalid nvidia-smi GPU query: %q: %v", query, err)
	}
	for _, row := range rows {
		if len(row) != 3 {
			return GPUProbe{}, fmt.Errorf("invalid nvidia-smi GPU row: %q", row)
		}
		version, name, cap := strings.TrimSpace(row[0]), strings.TrimSpace(row[1]), strings.TrimSpace(row[2])
		if !driverVersion.MatchString(version) || name == "" || !computeCapability.MatchString(cap) {
			return GPUProbe{}, fmt.Errorf("invalid nvidia-smi GPU row: %q", row)
		}
		if r.DriverVersion != "" && r.DriverVersion != version {
			return GPUProbe{}, fmt.Errorf("inconsistent driver versions across GPUs")
		}
		r.DriverVersion = version
		r.GPUs = append(r.GPUs, ProbedGPU{Name: name, ComputeCapability: cap})
	}
	if m := cudaHeader.FindStringSubmatch(header); len(m) == 2 {
		r.CUDADriverVersion = m[1]
	} else {
		return GPUProbe{}, fmt.Errorf("nvidia-smi header has no CUDA Version")
	}
	return r, nil
}

// ProbeGPU does not turn a failed query into evidence of an absent GPU.
func ProbeGPU(gpuCount int) GPUProbe {
	if gpuCount == 0 {
		return GPUProbe{Status: "not_applicable"}
	}
	ctx, cancel := context.WithTimeout(context.Background(), sysload.ScaleBudget(5*time.Second))
	defer cancel()
	run := func(args ...string) (string, error) {
		out, err := exec.CommandContext(ctx, "nvidia-smi", args...).CombinedOutput()
		if err != nil {
			return "", fmt.Errorf("nvidia-smi %s: %w: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
		}
		return string(out), nil
	}
	query, err := run("--query-gpu=driver_version,name,compute_cap", "--format=csv,noheader")
	if err != nil {
		return GPUProbe{Status: "failed", Error: err.Error()}
	}
	header, err := run()
	if err != nil {
		return GPUProbe{Status: "failed", Error: err.Error()}
	}
	r, err := ParseGPUProbe(query, header)
	if err != nil {
		return GPUProbe{Status: "failed", Error: err.Error()}
	}
	return r
}

func (r GPUProbe) DriverMajor() int {
	if !driverVersion.MatchString(r.DriverVersion) {
		return 0
	}
	major, _, _ := strings.Cut(r.DriverVersion, ".")
	n, _ := strconv.Atoi(major)
	return n
}
