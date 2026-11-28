package dataloc

import (
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
)

const MaxComputeCapAny = "any"

var archNameMaxComputeCap = map[string]string{
	"volta":       "7.0",
	"turing":      "7.5",
	"ampere":      "8.6",
	"ada":         "8.9",
	"adalovelace": "8.9",
	"hopper":      "9.0",
	"blackwell":   "12.0",
}

func TorchMaxComputeCap(version, cudaVariant string) string {
	maj, min, ok := parseTorchMajMin(version)
	if !ok {
		return ""
	}
	cu := strings.ToLower(strings.TrimSpace(cudaVariant))
	if cu == "cpu" {
		return ""
	}
	if cu == "" {
		cu = defaultTorchCudaVariant(maj, min)
		if cu == "" {
			return ""
		}
	}
	switch {
	case maj < 2:
		return "8.0"
	case maj == 2 && min <= 4:
		return "9.0"
	case maj == 2 && min == 5:
		if cu == "cu126" || cu == "cu128" {
			return "10.0"
		}
		return "9.0"
	case maj == 2 && min == 6:
		// The CUDA wheel variant names the bundled toolkit, not the highest
		// architecture compiled into the wheel. Torch 2.6 wheels, including
		// cu126 and cu128, contain kernels only through Hopper (sm_90).
		return "9.0"
	case maj == 2 && min >= 7:
		if cu == "cu126" || cu == "cu128" {
			return "12.0"
		}
		return "10.0"
	case maj >= 3:
		return "12.0"
	}
	return ""
}

func TorchMinComputeCap(version, cudaVariant string) string {
	maj, min, ok := parseTorchMajMin(version)
	if !ok {
		return ""
	}
	cu := strings.ToLower(strings.TrimSpace(cudaVariant))
	if cu == "cpu" {
		return ""
	}
	if cu == "" {
		cu = defaultTorchCudaVariant(maj, min)
		if cu == "" {
			return ""
		}
	}
	if cudaVariantNumber(cu) >= 128 {
		return "7.5"
	}
	return ""
}

func ResolveTorchMaxComputeCapForPersistence(archMax, dir string) string {
	norm := strings.ToLower(strings.TrimSpace(archMax))
	switch {
	case norm == "any":
		return MaxComputeCapAny
	case norm != "":
		if _, ok := parseComputeCap(norm); ok {
			return norm
		}
		if cap := archNameMaxComputeCap[normalizeArchName(norm)]; cap != "" {
			return cap
		}
		return ""
	}
	pin := ScanTorchPin(dir)
	if pin == nil {
		return MaxComputeCapAny
	}
	return TorchMaxComputeCap(pin.Version, pin.CudaVariant)
}

// ResolveJobTorchMaxComputeCapForPersistence resolves the persisted cap
// encoding (see ResolveTorchMaxComputeCapForPersistence) for a job command.
// Precedence: an explicit script [tool.weft] gpu-arch-max; then the most
// restrictive cap across the torch releases determined by the command's PEP
// 723 scripts (ScanCommandTorchEnvs), since `uv run script.py` imports torch
// from the script's own environment rather than the project lock (wb166); the
// project torch pin joins that minimum when any step may run
// project-environment Python. When no script determines a release, the
// project pin alone decides.
//
// Scripts count wherever the command references them, not only in parsed
// `uv run script.py` steps, so a misclassified step over-restricts rather than
// hiding a script's lower cap.
func ResolveJobTorchMaxComputeCapForPersistence(dir, command string, envVars []string) string {
	if archMax := scriptGPUArchMax(dir, command); strings.TrimSpace(archMax) != "" {
		return ResolveTorchMaxComputeCapForPersistence(archMax, dir)
	}
	envs := ScanCommandTorchEnvs(dir, command, envVars)
	scriptCap := scriptEnvTorchMaxComputeCap(envs.Scripts)
	if scriptCap == "" || envs.ProjectPython {
		projectCap := ResolveTorchMaxComputeCapForPersistence("", dir)
		if scriptCap == "" || lowerComputeCap(projectCap, scriptCap) {
			return projectCap
		}
	}
	return scriptCap
}

// ResolveScriptTorchMaxComputeCapForPersistence resolves the persisted cap
// from the command's own declared torch environments only: an explicit script
// [tool.weft] gpu-arch-max and the torch requirements of the command's PEP 723
// scripts. The project torch pin never contributes — this is the cap for a
// job that declared it owns its environment and whose command cannot be shown
// to import the project environment.
func ResolveScriptTorchMaxComputeCapForPersistence(dir, command string) (string, error) {
	archMax := ""
	var executed map[string]bool
	firstReadable := true
	for _, script := range ExtractPythonScriptsInDir(dir, command) {
		path, source, err := ReadScriptPEP723Source(dir, command, script)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				if executed == nil {
					executed = selectedPythonScripts(command)
				}
				if !executed[filepath.Clean(script)] {
					continue // Heuristic .py arguments need not name metadata sources.
				}
			}
			return "", err
		}
		meta, err := ParseScriptMeta(string(source))
		if err != nil {
			return "", fmt.Errorf("script metadata %s: %w", path, err)
		}
		if firstReadable {
			firstReadable = false
			if meta != nil {
				archMax = meta.GPUArchMax
			}
		}
	}
	if strings.TrimSpace(archMax) != "" {
		cap := ResolveTorchMaxComputeCapForPersistence(archMax, dir)
		if cap == "" {
			return "", fmt.Errorf("invalid script metadata gpu-arch-max %q", archMax)
		}
		return cap, nil
	}
	envs := ScanCommandTorchEnvs(dir, command, nil)
	return scriptEnvTorchMaxComputeCap(envs.Scripts), nil
}

// scriptGPUArchMax returns the command script's explicit [tool.weft]
// gpu-arch-max declaration, or "" when there is none or it cannot be read.
func scriptGPUArchMax(dir, command string) string {
	if meta, err := ScanScriptMeta(dir, command); err == nil && meta != nil {
		return meta.GPUArchMax
	}
	return ""
}

// scriptEnvTorchMaxComputeCap returns the most restrictive cap across the
// given PEP 723 script environments. Environments whose requirement does not
// determine a release contribute no bound. Returns "" when none yields a cap.
func scriptEnvTorchMaxComputeCap(envs []ScriptTorchEnv) string {
	best := ""
	for _, env := range envs {
		if env.Pin == nil {
			continue
		}
		if cap := TorchMaxComputeCap(env.Pin.Version, env.Pin.CudaVariant); best == "" || lowerComputeCap(cap, best) {
			best = cap
		}
	}
	return best
}

// lowerComputeCap reports whether a is a numeric cap below numeric cap b.
func lowerComputeCap(a, b string) bool {
	av, aok := parseComputeCap(a)
	bv, bok := parseComputeCap(b)
	return aok && bok && av < bv
}

func TorchMinComputeCapForDir(dir string) string {
	pin := ScanTorchPin(dir)
	if pin == nil {
		return ""
	}
	return TorchMinComputeCap(pin.Version, pin.CudaVariant)
}

func cudaVariantNumber(cu string) int {
	cu = strings.TrimPrefix(strings.ToLower(strings.TrimSpace(cu)), "cu")
	n, err := strconv.Atoi(cu)
	if err != nil {
		return 0
	}
	return n
}

func normalizeArchName(s string) string {
	return strings.NewReplacer("-", "", "_", "", " ", "").Replace(strings.ToLower(strings.TrimSpace(s)))
}

func parseTorchMajMin(version string) (maj, min int, ok bool) {
	v := strings.TrimSpace(version)
	if v == "" {
		return 0, 0, false
	}
	if idx := strings.Index(v, "+"); idx >= 0 {
		v = v[:idx]
	}
	for _, sep := range []string{"a", "b", "rc", ".dev", "-"} {
		if idx := strings.Index(v, sep); idx >= 0 {
			v = v[:idx]
		}
	}
	parts := strings.Split(v, ".")
	if len(parts) < 2 {
		return 0, 0, false
	}
	majN, err1 := strconv.Atoi(parts[0])
	minN, err2 := strconv.Atoi(parts[1])
	if err1 != nil || err2 != nil {
		return 0, 0, false
	}
	return majN, minN, true
}

func defaultTorchCudaVariant(maj, min int) string {
	if maj != 2 {
		return ""
	}
	switch min {
	case 0, 1:
		return "cu118"
	case 2, 3:
		return "cu121"
	case 4, 5, 6:
		return "cu124"
	case 7:
		return "cu126"
	case 8:
		return "cu128"
	}
	if min > 8 {
		return "cu128"
	}
	return ""
}

func parseComputeCap(s string) (float64, bool) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return 0, false
	}
	return v, true
}
