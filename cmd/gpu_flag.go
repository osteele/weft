package cmd

import (
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/gpucatalog"
)

// cpuGPUSelector is the explicit CPU-only spelling of the GPU selector
// (`--gpu cpu`, `--gpu-class cpu`, PEP 723 `gpu`/`gpu-class = "cpu"`). It is
// input syntax, not a GPU class: it resolves to the canonical no-GPU request
// (empty gpu_class, no GPU memory floor or ceiling, no GPU count, no device
// pin) before GPU memory estimation, torch runtime inference, persistence and
// placement. Only the raw submission selector in CLIResourceOverrides.GPU
// keeps the spelling, so retries replay CPU intent ahead of script metadata.
const cpuGPUSelector = "cpu"

func isCPUGPUSelector(value string) bool {
	return strings.EqualFold(strings.TrimSpace(value), cpuGPUSelector)
}

// cpuGPUSelection reports whether one input layer's selectors choose CPU-only
// execution. A layer that names CPU in one selector and a GPU in the other is
// contradictory and is rejected rather than resolved by guessing.
func cpuGPUSelection(gpu, gpuClass string) (bool, error) {
	gpuCPU, classCPU := isCPUGPUSelector(gpu), isCPUGPUSelector(gpuClass)
	switch {
	case !gpuCPU && !classCPU:
		return false, nil
	case gpuCPU && strings.TrimSpace(gpuClass) != "" && !classCPU:
		return false, fmt.Errorf("gpu %q selects CPU-only execution but gpu-class %q requests a GPU", gpu, gpuClass)
	case classCPU && strings.TrimSpace(gpu) != "" && !gpuCPU:
		return false, fmt.Errorf("gpu-class %q selects CPU-only execution but gpu %q requests a GPU", gpuClass, gpu)
	}
	return true, nil
}

// validateCPUOnlyRequest rejects GPU requirements that accompany an effective
// CPU-only selection. Zero values are absent requirements (implicit defaults or
// explicit zeroes) and are consistent with CPU intent; an empty
// CUDA_VISIBLE_DEVICES is the documented CPU execution mode.
func validateCPUOnlyRequest(gpuCount, gpuMemGB, gpuMemMaxGB int, devicePin string) error {
	var conflicts []string
	if gpuCount > 0 {
		conflicts = append(conflicts, fmt.Sprintf("gpus=%d", gpuCount))
	}
	if gpuMemGB > 0 {
		conflicts = append(conflicts, fmt.Sprintf("gpu-mem=%dGB", gpuMemGB))
	}
	if gpuMemMaxGB > 0 {
		conflicts = append(conflicts, fmt.Sprintf("gpu-mem-max=%dGB", gpuMemMaxGB))
	}
	if pin := strings.TrimSpace(devicePin); pin != "" {
		conflicts = append(conflicts, "CUDA_VISIBLE_DEVICES="+pin)
	}
	if len(conflicts) == 0 {
		return nil
	}
	return fmt.Errorf("gpu %q selects CPU-only execution but the request also declares %s; remove the GPU requirement or select a GPU",
		cpuGPUSelector, strings.Join(conflicts, ", "))
}

// scriptMetaCPUSelection applies the CPU-only contract to PEP 723 [tool.weft]
// metadata whose selector is in effect: CPU intent must not be combined with
// GPU requirements declared by the same script.
func scriptMetaCPUSelection(meta *dataloc.ScriptMeta) (bool, error) {
	if meta == nil {
		return false, nil
	}
	cpu, err := cpuGPUSelection(meta.GPU, meta.GPUClass)
	if err != nil {
		return false, fmt.Errorf("script metadata: %w", err)
	}
	if !cpu {
		return false, nil
	}
	gpuMemMaxGB := 0
	if meta.GPUMemMaxGB != nil {
		gpuMemMaxGB = *meta.GPUMemMaxGB
	}
	if err := validateCPUOnlyRequest(meta.GPUCount, meta.GPUMemGB, gpuMemMaxGB, meta.Env["CUDA_VISIBLE_DEVICES"]); err != nil {
		return false, fmt.Errorf("script metadata: %w", err)
	}
	return true, nil
}

// cliOverridesSelectCPU reports whether a persisted submission recorded
// explicit CPU-only intent.
func cliOverridesSelectCPU(o *db.CLIResourceOverrides) bool {
	return o != nil && (isCPUGPUSelector(o.GPU) || isCPUGPUSelector(o.GPUClass))
}

// rejectCPUSelectorEdit refuses CPU-only selection on commands that edit an
// existing job's GPU fields. Those paths would otherwise persist "cpu" as a GPU
// class or drop the request silently; CPU intent is a submission contract.
func rejectCPUSelectorEdit(flag, value string) error {
	if !isCPUGPUSelector(value) {
		return nil
	}
	return fmt.Errorf("%s %s: CPU-only selection is a submission-time contract; resubmit with `weft run --gpu cpu` (or PEP 723 gpu = \"cpu\")", flag, value)
}

// parseGPUFlag parses a combined GPU flag value like "nvidia>=24GB" into
// a GPU class spec and optional memory requirement in GB.
// If no ">=" separator is present, returns (value, 0, nil). The CPU-only
// selector resolves to the canonical no-GPU request: an empty class and no
// memory requirement.
func parseGPUFlag(value string) (gpuClass string, gpuMemGB int, err error) {
	if isCPUGPUSelector(value) {
		return "", 0, nil
	}
	parts := strings.SplitN(value, ">=", 2)
	if len(parts) == 1 {
		return value, 0, nil
	}

	gpuClass = parts[0]
	if gpuClass == "" {
		return "", 0, fmt.Errorf("missing GPU class before '>='")
	}
	if isCPUGPUSelector(gpuClass) {
		return "", 0, fmt.Errorf("%q selects CPU-only execution and cannot carry a GPU memory floor", cpuGPUSelector)
	}

	memStr := strings.TrimSpace(parts[1])
	if memStr == "" {
		return "", 0, fmt.Errorf("missing memory value after '>='")
	}

	// Strip optional "GB" suffix (case insensitive)
	memStr = strings.TrimSuffix(strings.TrimSuffix(memStr, "GB"), "gb")

	mem, err := strconv.Atoi(memStr)
	if err != nil {
		return "", 0, fmt.Errorf("invalid memory value %q: must be a number (optionally followed by GB)", parts[1])
	}
	if mem <= 0 {
		return "", 0, fmt.Errorf("memory value must be positive, got %d", mem)
	}

	return gpuClass, mem, nil
}

// expandGPUFlag splits a combined selector into class, optional independent
// physical capacity, and effective raw workload intent. Without a separate
// reservation, >= retains its historical one-knob memory requirement.
func expandGPUFlag(gpu, gpuClass string, gpuMemGB int, gpuMemSet bool) (string, string, int, int, bool, error) {
	if gpu == "" || isNumericGPU(gpu) {
		return gpu, gpuClass, gpuMemGB, 0, false, nil
	}
	parsedClass, parsedMem, err := parseGPUFlag(gpu)
	if err != nil {
		return "", "", 0, 0, false, err
	}
	if gpuClass == "" {
		gpuClass = parsedClass
	}
	if parsedMem > 0 {
		if gpuMemSet {
			return "", gpuClass, gpuMemGB, parsedMem, false, nil
		}
		return "", gpuClass, parsedMem, 0, true, nil
	}
	return "", gpuClass, gpuMemGB, 0, false, nil
}

// validateGPUSKUMemory rejects a class whose trailing memory token names a
// size the catalogue does not list for that part. A memory size inside a class
// name is an exact SKU selector, so `a100-sxm4-64gb` can never match anything
// — and once placement enforces that exactly, an unmatchable spec is
// indistinguishable at the blocker string from a market that happens to be
// empty. Fail at submit, where the user can still fix the typo.
//
// Uncatalogued classes pass. Weft cannot validate a part it has never heard
// of, and refusing one would make a stale catalogue look like a bad request.
//
// Deliberately not called from expandGPUFlag: restart applies that helper to
// script metadata and CLI overrides separately, before precedence merges them,
// so validating there would reject a bad script value the CLI legitimately
// overrides. Validate the resolved class instead.
func validateGPUSKUMemory(gpuClass string) error {
	base, requestedGB := gpucatalog.SplitTrailingMemorySuffix(gpuClass)
	if requestedGB == 0 {
		return nil
	}
	sizes, known := gpucatalog.MemorySizesGB(base)
	if !known {
		return nil
	}
	if slices.Contains(sizes, requestedGB) {
		return nil
	}
	// Order by capacity, not lexically: a string sort renders {8, 16} as
	// "16GB, 8GB".
	slices.Sort(sizes)
	labels := make([]string, len(sizes))
	for i, size := range sizes {
		labels[i] = fmt.Sprintf("%dGB", size)
	}
	return fmt.Errorf(
		"--gpu %s: %s does not ship in %dGB (known sizes: %s).\n"+
			"A memory size inside a GPU class names an exact part. For a floor instead, use --gpu %q",
		gpuClass, base, requestedGB, strings.Join(labels, ", "),
		fmt.Sprintf("%s>=%dGB", base, requestedGB))
}
