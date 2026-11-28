package dataloc

import (
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/osteele/weft/internal/compat"
	weftdb "github.com/osteele/weft/internal/db"
	toml "github.com/pelletier/go-toml"
)

// ScriptMeta holds weft resource requirements parsed from a PEP 723
// inline metadata block ([tool.weft] table).
type ScriptMeta struct {
	GPU           string // GPU constraint (e.g., "nvidia", "ampere+", "a100")
	GPUClass      string // GPU class/generation
	GPUCount      int    // Exact number of GPUs requested on one host
	GPUMemGB      int    // Requested GPU memory in GB (headroom may be applied by CLI)
	GPUMemMaxGB   *int   // Requested GPU memory upper bound in GB (nil = no ceiling)
	GPUMemStrict  *bool  // Exact gpu-mem matching (no headroom), when explicitly set
	Interconnect  string // Requested intra-host interconnect; see placement.InterconnectValues
	Platform      string // Required workload OS/architecture
	CPUCores      int    // Minimum effective CPU cores/vCPUs
	CPUMemGB      int    // Minimum workload RAM in GiB (headroom may be applied by CLI)
	CPUMemStrict  *bool  // Exact cpu-mem matching (no headroom), when explicitly set
	HostMemGB     int    // Minimum reported host RAM capacity in GiB, without headroom
	DiskGB        int    // Total rental disk floor in GB
	WallTime      string // Maximum job wall-clock time including setup (for example, "2h")
	DiskMaxGB     int    // Total rental disk ceiling in GB; caps the estimator (see below)
	RuntimeDiskGB int    // Extra scratch/cache disk headroom in GB
	// GPUArchMax bounds the GPU's CUDA compute capability from above. Accepted
	// values: a numeric cap ("9.0", "12.0"), a generation name ("ampere",
	// "hopper", "blackwell"), or "any" to disable inferred filtering. Empty
	// string means "auto-infer from the project's torch pin".
	GPUArchMax string
	// GPUIdleTimeout and StdoutSilenceTimeout override the agent's cost-tier
	// hang-watchdog thresholds (specs/job-lifecycle.allium rules
	// GPUIdleKillsJob/StdoutSilenceKillsJob). Go duration strings (e.g. "45m");
	// "0" or "off" disables that watchdog. Empty means "use the cost-tier
	// default".
	GPUIdleTimeout       string
	StdoutSilenceTimeout string
	Inputs               []string
	Outputs              []string
	Tags                 []string          // Job tags
	Image                string            // Docker image override (e.g., "pytorch/pytorch:2.1.0-cuda12.1-cudnn8-runtime")
	MinDriver            string            // Minimum NVIDIA driver version for the image (e.g., "535")
	MinCUDA              string            // Minimum CUDA compatibility for the provider (e.g., "12.8")
	ImagePullSecret      string            // Registry config key for pulling private images
	RunpodCloudType      string            // RunPod cloud type override ("community" or "secure")
	VastCapAdd           []string          // Vast.ai-only --cap-add values (e.g., ["SYS_ADMIN"])
	UvArgs               []string          // Extra arguments to inject into `uv run` commands (e.g., ["--system"])
	Env                  map[string]string // Environment variables to set when running the job
	PreInstall           string            // Shell command to run before the job (e.g., "apt-get install -y libnuma-dev")
	Isolated             bool              // Skip project-level uv sync; script runs in an isolated PEP 723 environment
	Preemptible          bool              // Allow interruptible cloud placement (also accepts legacy "preemptible" key)
	HFOffline            *bool             // Run the job with HF_HUB_OFFLINE=1 (declared inputs are pre-staged), when explicitly set
	// DuplicateRunRisk is the job's own duplicate-run-risk policy, "accept"
	// or "avoid" (canonical lowercase), overriding the global [autopilot]
	// duplicate_run_risk for this job. Empty means the key is absent. Any
	// other value is rejected when the metadata is parsed.
	DuplicateRunRisk string
}

// isEmpty reports whether the [tool.weft] block carries any user intent.
// Dependencies are intentionally excluded: they come from PEP 723's standard
// top-level `dependencies = [...]` field, not from [tool.weft], so a script
// that only declares standard PEP 723 deps must not look like "the user
// configured weft." Callers that use `meta == nil` as a proxy for "no
// [tool.weft] block" (e.g. cmd/restart.go applyScriptGPUDefaults) rely on
// this; counting Dependencies here would cause restart to clear GPU fields
// for any deps-only script.
func (m *ScriptMeta) isEmpty() bool {
	return m.GPU == "" && m.GPUClass == "" && m.GPUCount == 0 && m.GPUMemGB == 0 && m.GPUMemStrict == nil &&
		m.Interconnect == "" && m.Platform == "" && m.CPUCores == 0 && m.CPUMemGB == 0 && m.CPUMemStrict == nil && m.HostMemGB == 0 &&
		m.DiskGB == 0 && m.DiskMaxGB == 0 && m.RuntimeDiskGB == 0 && m.WallTime == "" &&
		m.GPUArchMax == "" && m.GPUIdleTimeout == "" && m.StdoutSilenceTimeout == "" && m.DuplicateRunRisk == "" &&
		len(m.Inputs) == 0 && len(m.Outputs) == 0 && len(m.Tags) == 0 && m.Image == "" &&
		m.MinDriver == "" && m.MinCUDA == "" && m.ImagePullSecret == "" && m.RunpodCloudType == "" &&
		len(m.VastCapAdd) == 0 && len(m.UvArgs) == 0 && len(m.Env) == 0 &&
		m.PreInstall == "" && !m.Isolated && !m.Preemptible && m.HFOffline == nil
}

var (
	pep723StartRe = regexp.MustCompile(`^# /// script\s*$`)
	pep723EndRe   = regexp.MustCompile(`^# ///\s*$`)
	pythonExecRe  = regexp.MustCompile(`^python([0-9]+(\.[0-9]+)?)?$`)
)

// ParseScriptMeta extracts [tool.weft] from a PEP 723 inline metadata block.
// Returns nil if no metadata block or no [tool.weft] table is found.
func ParseScriptMeta(content string) (*ScriptMeta, error) {
	block, err := extractPEP723Block(content)
	if err != nil {
		return nil, err
	}
	if block == "" {
		return nil, nil
	}

	tree, err := toml.Load(block)
	if err != nil {
		return nil, fmt.Errorf("parse script metadata TOML: %w", err)
	}

	meta := &ScriptMeta{}

	// Parse [tool.weft] settings.
	if weftTree := tree.Get("tool.weft"); weftTree != nil {
		if wt, ok := weftTree.(*toml.Tree); ok {
			// Project source composition belongs in .weft.toml; see
			// specs/source-data-sync.allium ResolveSourceRoots guidance.
			if firstPresent(wt, "sibling-roots", "sibling_roots") != nil {
				return nil, fmt.Errorf("sibling-roots in script metadata is not supported; move it to .weft.toml:\n\n    [sync]\n    sibling_roots = [\"../research-expkit\"]")
			}
			if v, ok := wt.Get("gpu").(string); ok {
				meta.GPU = v
			}
			if v, ok := wt.Get("gpu-class").(string); ok {
				meta.GPUClass = v
			}
			meta.GPUCount = parsePositiveInt(firstPresent(wt, "gpus", "gpu-count", "gpu_count"))
			meta.GPUMemGB = parseGPUMem(wt.Get("gpu-mem"))
			if v := parseGPUMem(firstPresent(wt, "gpu-mem-max", "gpu_mem_max")); v > 0 {
				meta.GPUMemMaxGB = &v
			}
			if v, ok := wt.Get("gpu-mem-strict").(bool); ok {
				meta.GPUMemStrict = &v
			}
			if v, ok := wt.Get("interconnect").(string); ok {
				meta.Interconnect = strings.TrimSpace(v)
			}
			if value := wt.Get("platform"); value != nil {
				raw, ok := value.(string)
				if !ok || strings.TrimSpace(raw) == "" {
					return nil, fmt.Errorf("script metadata platform must be a nonempty OS/architecture string")
				}
				meta.Platform, err = compat.NormalizePlatform(raw)
				if err != nil {
					return nil, fmt.Errorf("script metadata: %w", err)
				}
			}
			meta.CPUCores = parsePositiveInt(firstPresent(wt, "cpu-cores", "cpu_cores"))
			meta.CPUMemGB = parseDiskGB(firstPresent(wt, "cpu-mem", "cpu-mem-gb", "cpu_mem_gb"))
			meta.HostMemGB = parseDiskGB(firstPresent(wt, "host-mem", "host-mem-gb", "host_mem_gb"))
			meta.WallTime = firstStringValue(wt, "wall-time", "wall_time")
			if v, ok := wt.Get("cpu-mem-strict").(bool); ok {
				meta.CPUMemStrict = &v
			}
			meta.DiskGB = parseDiskGB(firstPresent(wt, "disk", "disk-gb", "disk_gb"))
			meta.DiskMaxGB = parseDiskGB(firstPresent(wt, "disk-max", "disk-max-gb", "disk_max_gb"))
			meta.RuntimeDiskGB = parseDiskGB(firstPresent(wt, "runtime-disk", "runtime-disk-gb", "runtime_disk_gb"))
			if value := wt.Get("gpu-arch-max"); value != nil {
				v, ok := value.(string)
				if !ok {
					return nil, fmt.Errorf("script metadata gpu-arch-max must be a string")
				}
				meta.GPUArchMax = v
			}
			meta.GPUIdleTimeout = firstStringValue(wt, "gpu-idle-timeout", "gpu_idle_timeout")
			meta.StdoutSilenceTimeout = firstStringValue(wt, "stdout-silence-timeout", "stdout_silence_timeout")
			if value := firstPresent(wt, "duplicate-run-risk", "duplicate_run_risk"); value != nil {
				raw, ok := value.(string)
				if !ok {
					return nil, fmt.Errorf("script metadata duplicate-run-risk must be the string \"accept\" or \"avoid\"; got %v", value)
				}
				policy, policyErr := weftdb.ParseJobDuplicateRunRisk(raw)
				if policyErr != nil {
					return nil, fmt.Errorf("script metadata: %w", policyErr)
				}
				meta.DuplicateRunRisk = string(policy)
			}
			meta.Inputs = tomlStringSlice(wt, "inputs")
			meta.Outputs = tomlStringSlice(wt, "outputs")
			meta.Tags = tomlStringSlice(wt, "tags")
			if v, ok := wt.Get("image").(string); ok {
				meta.Image = v
			}
			meta.MinDriver = firstStringValue(wt, "min-driver", "min_driver")
			// `cuda-driver-min` is the canonical key (matches the CLI flag);
			// `min-cuda` / `min_cuda` are accepted as legacy synonyms.
			meta.MinCUDA = firstStringValue(wt, "cuda-driver-min", "cuda_driver_min", "min-cuda", "min_cuda")
			meta.ImagePullSecret = firstStringValue(wt, "image-pull-secret", "image_pull_secret")
			meta.RunpodCloudType = firstStringValue(wt, "runpod-cloud-type", "runpod_cloud_type")
			meta.VastCapAdd = normalizeCaps(tomlStringSlice(wt, "vast-cap-add"))
			meta.UvArgs = tomlStringSlice(wt, "uv-args")
			meta.Env = tomlStringMap(wt, "env")
			if v, ok := wt.Get("pre-install").(string); ok {
				meta.PreInstall = v
			}
			if v, ok := wt.Get("isolated").(bool); ok {
				meta.Isolated = v
			}
			if v, ok := wt.Get("preemptible").(bool); ok {
				meta.Preemptible = v
			}
			if v, ok := wt.Get("interruptible").(bool); ok {
				meta.Preemptible = v
			}
			if v, ok := wt.Get("hf-offline").(bool); ok {
				meta.HFOffline = &v
			}
		} else {
			return nil, fmt.Errorf("script metadata tool.weft must be a table")
		}
	}

	// Parse [tool.uv] settings and convert to environment variables.
	// These have lower priority than explicit [tool.weft.env] entries.
	if uvTree := tree.Get("tool.uv"); uvTree != nil {
		if ut, ok := uvTree.(*toml.Tree); ok {
			uvEnv := extractUvEnvVars(ut)
			if len(uvEnv) > 0 {
				if meta.Env == nil {
					meta.Env = uvEnv
				} else {
					// [tool.weft.env] takes precedence over [tool.uv]
					for k, v := range uvEnv {
						if _, exists := meta.Env[k]; !exists {
							meta.Env[k] = v
						}
					}
				}
			}
		}
	}

	if meta.isEmpty() {
		return nil, nil
	}

	return meta, nil
}

func firstStringValue(tree *toml.Tree, keys ...string) string {
	for _, key := range keys {
		if v, ok := tree.Get(key).(string); ok {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func firstPresent(tree *toml.Tree, keys ...string) interface{} {
	for _, key := range keys {
		if v := tree.Get(key); v != nil {
			return v
		}
	}
	return nil
}

// ScanScriptMeta extracts PEP 723 [tool.weft] metadata from the first readable
// Python script referenced in a shell command. It is a best-effort discovery
// scan; callers replacing recorded architecture bounds must use
// ResolveScriptTorchMaxComputeCapForPersistence to distinguish unavailable
// metadata from a confirmed absence of a bound.
func ScanScriptMeta(dir, command string) (*ScriptMeta, error) {
	for _, script := range ExtractPythonScriptsInDir(dir, command) {
		path := resolveScriptPath(dir, command, script)
		content, err := os.ReadFile(path)
		if err != nil {
			continue
		}
		meta, err := ParseScriptMeta(string(content))
		if err != nil {
			return nil, fmt.Errorf("script metadata %s: %w", path, err)
		}
		return meta, nil
	}
	return nil, nil
}

// ScanScriptDependencies returns the PEP 723 standard top-level
// `dependencies = [...]` list, merged across EVERY Python script referenced
// in the shell command. Reading every script (not just the first) catches
// composite commands like `python preprocess.py && python serve.py` where
// only a later script declares the deps that determine the CUDA floor.
// Unlike ScanScriptMeta this does NOT short-circuit when the [tool.weft]
// block is empty — callers (e.g. ResolveJobImageSettings) specifically want
// the standard PEP 723 deps for CUDA-floor inference even when the script
// declares no weft-specific settings.
func ScanScriptDependencies(dir, command string) []string {
	var out []string
	for _, tree := range scanScriptPEP723Trees(dir, command) {
		deps, ok := tree.Get("dependencies").([]interface{})
		if !ok {
			continue
		}
		for _, d := range deps {
			if s, ok := d.(string); ok {
				if t := strings.TrimSpace(s); t != "" {
					out = append(out, t)
				}
			}
		}
	}
	return out
}

// ScanScriptRequiresPython returns the PEP 723 top-level `requires-python`
// bound, intersected across EVERY Python script referenced in the shell
// command. Clauses from separate scripts are comma-joined, which is how PEP
// 440 spells the intersection of two specifier sets; duplicate clauses are
// dropped so a repeated bound does not lengthen the request.
//
// The result constrains interpreter selection for a synthesized uv invocation
// that does not name the script itself; uv otherwise falls back to the image
// default, which on images whose default exceeds the script's ceiling resolves
// dependencies against an interpreter the job would never have used.
func ScanScriptRequiresPython(dir, command string) string {
	var clauses []string
	seen := map[string]bool{}
	for _, tree := range scanScriptPEP723Trees(dir, command) {
		spec := firstStringValue(tree, "requires-python")
		if spec == "" {
			continue
		}
		for _, clause := range strings.Split(spec, ",") {
			clause = strings.TrimSpace(clause)
			if clause == "" || seen[clause] {
				continue
			}
			seen[clause] = true
			clauses = append(clauses, clause)
		}
	}
	return strings.Join(clauses, ",")
}

// ScriptHasPEP723Metadata reports whether a referenced script contains a PEP
// 723 inline metadata block. command is used to resolve scripts after a leading
// `cd`; script is the path token from that command.
func ScriptHasPEP723Metadata(dir, command, script string) bool {
	abs := resolveScriptPath(dir, command, script)
	content, err := os.ReadFile(abs)
	if err != nil {
		return false
	}
	block, err := extractPEP723Block(string(content))
	return err == nil && block != ""
}

func ScanScriptTorchRequirement(dir, command string) *TorchRequirement {
	for _, tree := range scanScriptPEP723Trees(dir, command) {
		if req := scriptTorchRequirementFromTree(tree); req != nil {
			return req
		}
	}
	return nil
}

// ScriptTorchEnv is the torch a single PEP 723 script environment installs, as
// far as the script's own requirement determines it.
type ScriptTorchEnv struct {
	Script string
	Req    *TorchRequirement
	// Pin is the release and CUDA wheel variant the requirement resolves to:
	// the pinned version for `torch==X`, or the highest release line an upper
	// bound admits (`torch>=2.2,<2.7` -> 2.6), since uv resolves the newest
	// admitted release. Nil when the requirement does not determine a release
	// line (an open range), so the newest torch may resolve.
	Pin *TorchPin
}

// CUDAVersion returns the provider CUDA floor the environment's torch wheel
// needs: the pinned wheel's CUDA variant, OpenEndedTorchCUDAFloor when the
// release is not determined, or "" when the variant is unknown.
func (e ScriptTorchEnv) CUDAVersion() string {
	if e.Pin != nil {
		return CUDAVariantVersion(e.Pin.CudaVariant)
	}
	if e.Req != nil && !e.Req.Exact {
		return OpenEndedTorchCUDAFloor
	}
	return ""
}

// CommandTorchEnvs describes the environments that import torch for a shell
// command.
type CommandTorchEnvs struct {
	// Scripts has one entry per PEP 723 script declaring torch, in command
	// order. It is the union of every script the command references by token
	// (ExtractPythonScriptsInDir) and every script a parsed direct
	// `uv run X.py` step runs, so neither a misparse nor a reference the token
	// scan misses (such as `(uv run a.py)`) drops a script's constraints.
	Scripts []ScriptTorchEnv
	// ProjectPython reports that some step may run Python in the project
	// environment, which then imports the project lock's torch. True when the
	// command does not parse.
	ProjectPython bool
}

// ScanCommandTorchEnvs returns the torch environments of command's scripts
// and whether the project environment also runs Python.
func ScanCommandTorchEnvs(dir, command string, envVars []string) CommandTorchEnvs {
	parsed, projectPython, projectImports := scanShellPythonSteps(dir, command)
	out := CommandTorchEnvs{ProjectPython: projectPython || projectImports || declaresPythonEnvironment(envVars, nil)}
	seen := map[string]bool{}
	metadataRead := false
	for _, script := range append(ExtractPythonScriptsInDir(dir, command), parsed...) {
		key := filepath.Clean(script)
		if seen[key] {
			continue
		}
		seen[key] = true
		env, imports, readable := scriptTorchEnv(dir, command, script)
		if !metadataRead && readable {
			out.ProjectPython = out.ProjectPython || imports
			metadataRead = true
		}
		if env != nil {
			out.Scripts = append(out.Scripts, *env)
		}
	}
	return out
}

func scriptTorchEnv(dir, command, script string) (*ScriptTorchEnv, bool, bool) {
	tree, readable := scriptPEP723Tree(dir, command, script)
	if tree == nil {
		return nil, false, readable
	}
	imports := false
	if envTree, ok := tree.Get("tool.weft.env").(*toml.Tree); ok {
		for _, name := range pythonEnvironmentVariables {
			if envTree.Has(name) {
				imports = true
				break
			}
		}
	}
	req := scriptTorchRequirementFromTree(tree)
	if req == nil {
		return nil, imports, readable
	}
	env := &ScriptTorchEnv{Script: script, Req: req}
	version := req.Ceiling
	if req.Exact && !strings.Contains(req.Spec, "*") {
		version = req.Version
	}
	if version == "" {
		return env, imports, readable
	}
	cuda := ""
	if uvTree := tree.Get("tool.uv"); uvTree != nil {
		if ut, ok := uvTree.(*toml.Tree); ok {
			cuda = cudaVariantFromUvTree(ut)
		}
	}
	if cuda == "" {
		if maj, min, ok := parseTorchMajMin(version); ok {
			cuda = defaultTorchCudaVariant(maj, min)
		}
	}
	env.Pin = &TorchPin{Version: version, CudaVariant: cuda}
	return env, imports, readable
}

func ScriptUsesTorch(dir, command string) bool {
	return DepsUseTorch(ParseDepSpecs(ScanScriptDependencies(dir, command)))
}

// DepsUseTorch reports whether any parsed dependency names a torch-family
// package (torch, torchvision, pytorch-lightning, ...). Callers that already
// hold parsed deps should use this rather than re-scanning the script.
func DepsUseTorch(deps []DepSpec) bool {
	for _, dep := range deps {
		if torchFamilyDepName(dep.Name) {
			return true
		}
	}
	return false
}

func scanScriptPEP723Trees(dir, command string) []*toml.Tree {
	var out []*toml.Tree
	for _, script := range ExtractPythonScriptsInDir(dir, command) {
		if tree, _ := scriptPEP723Tree(dir, command, script); tree != nil {
			out = append(out, tree)
		}
	}
	return out
}

func scriptPEP723Tree(dir, command, script string) (*toml.Tree, bool) {
	content, err := os.ReadFile(resolveScriptPath(dir, command, script))
	if err != nil {
		return nil, false
	}
	block, err := extractPEP723Block(string(content))
	if err != nil || block == "" {
		return nil, true
	}
	tree, err := toml.Load(block)
	if err != nil {
		return nil, true
	}
	return tree, true
}

func scriptTorchRequirementFromTree(tree *toml.Tree) *TorchRequirement {
	deps, ok := tree.Get("dependencies").([]interface{})
	if !ok {
		return nil
	}
	for _, item := range deps {
		s, ok := item.(string)
		if !ok {
			continue
		}
		if req := parseTorchRequirementString(s); req != nil {
			return req
		}
	}
	return nil
}

// ReadScriptPEP723Source returns the resolved script path and its complete
// metadata comment block, preserving uv source, index and interpreter settings.
// The bytes exclude the experiment body; nil means no script metadata exists.
func ReadScriptPEP723Source(dir, command, script string) (string, []byte, error) {
	path := resolveScriptPath(dir, command, script)
	content, err := os.ReadFile(path)
	if err != nil {
		return path, nil, fmt.Errorf("read script metadata: %w", err)
	}
	blockStart := -1
	for lineStart := 0; lineStart < len(content); {
		lineEnd := lineStart
		for lineEnd < len(content) && content[lineEnd] != '\n' {
			lineEnd++
		}
		line := content[lineStart:lineEnd]
		if blockStart < 0 {
			if pep723StartRe.Match(line) {
				blockStart = lineStart
			}
		} else if pep723EndRe.Match(line) {
			if lineEnd < len(content) {
				lineEnd++
			}
			return path, content[blockStart:lineEnd], nil
		}
		lineStart = lineEnd + 1
	}
	if blockStart < 0 {
		return path, nil, nil
	}
	return path, nil, fmt.Errorf("script %s has no complete PEP 723 metadata block", script)
}

// extractPEP723Block returns the TOML content from a PEP 723 inline metadata
// block (between `# /// script` and `# ///`), stripping the `# ` prefix from
// each line.
func extractPEP723Block(content string) (string, error) {
	lines := strings.Split(content, "\n")
	var inBlock bool
	var blockLines []string

	for _, line := range lines {
		if !inBlock {
			if pep723StartRe.MatchString(line) {
				inBlock = true
			}
			continue
		}
		if pep723EndRe.MatchString(line) {
			inBlock = false
			break
		}
		// Strip "# " prefix (PEP 723 convention)
		if strings.HasPrefix(line, "# ") {
			blockLines = append(blockLines, line[2:])
		} else if line == "#" {
			blockLines = append(blockLines, "")
		}
	}
	if inBlock {
		return "", fmt.Errorf("incomplete PEP 723 script metadata block")
	}

	if len(blockLines) == 0 {
		return "", nil
	}
	return strings.Join(blockLines, "\n"), nil
}

// parseGPUMem interprets a gpu-mem value as an integer GB count.
// Accepts int64 or string formats like "40", "40GB", ">=80GB".
func parseGPUMem(v interface{}) int {
	return parseDiskGB(v)
}

func parsePositiveInt(v interface{}) int {
	switch val := v.(type) {
	case int64:
		if val > 0 {
			return int(val)
		}
	case string:
		var n int
		if _, err := fmt.Sscanf(strings.TrimSpace(val), "%d", &n); err == nil && n > 0 {
			return n
		}
	}
	return 0
}

// parseDiskGB interprets a disk size as an integer GB count.
// Accepts int64 or string formats like "80", "80GB", ">=80GB".
func parseDiskGB(v interface{}) int {
	switch val := v.(type) {
	case int64:
		return int(val)
	case string:
		s := strings.TrimPrefix(val, ">=")
		s = strings.TrimSuffix(strings.TrimSuffix(s, "GB"), "gb")
		var n int
		if _, err := fmt.Sscanf(s, "%d", &n); err == nil {
			return n
		}
	}
	return 0
}

// InjectUvArgs inserts extra arguments into a "uv run" command.
// For example, InjectUvArgs("uv run script.py", {"--system"}) returns
// "uv run --system script.py".
func InjectUvArgs(command string, uvArgs []string) string {
	if len(uvArgs) == 0 {
		return command
	}
	before, after, ok := strings.Cut(command, "uv run")
	if !ok {
		return command
	}
	return before + "uv run " + strings.Join(uvArgs, " ") + after
}

// ApplyUvArgs applies uv-args to a command.
// Behavior:
//   - If command already contains "uv run", inject uvArgs into that invocation.
//   - Otherwise, rewrite common direct Python forms (python/python3[.N] script.py)
//     to an equivalent "uv run <uvArgs> ..." command.
//   - Compound shell commands are left unchanged.
func ApplyUvArgs(command string, uvArgs []string) string {
	if len(uvArgs) == 0 {
		return command
	}

	injected := InjectUvArgs(command, uvArgs)
	if injected != command {
		return injected
	}

	if hasShellOperators(command) {
		return command
	}

	return rewritePythonCommandWithUv(command, uvArgs)
}

func hasShellOperators(command string) bool {
	for _, op := range []string{"&&", "||", "|", ";"} {
		if strings.Contains(command, op) {
			return true
		}
	}
	return false
}

func rewritePythonCommandWithUv(command string, uvArgs []string) string {
	tokens := strings.Fields(command)
	if len(tokens) == 0 {
		return command
	}

	pythonIdx := -1
	for i, tok := range tokens {
		if isPythonExecToken(tok) {
			pythonIdx = i
			break
		}
		// Allow leading env var assignments.
		if strings.Contains(tok, "=") && !strings.HasPrefix(tok, "-") {
			continue
		}
		return command
	}
	if pythonIdx == -1 {
		return command
	}

	scriptIdx := -1
	for i := pythonIdx + 1; i < len(tokens); i++ {
		tok := tokens[i]
		if strings.HasSuffix(tok, ".py") && !strings.Contains(tok, "=") {
			scriptIdx = i
			break
		}
	}
	if scriptIdx == -1 {
		return command
	}

	uvPrefix := "uv run " + strings.Join(uvArgs, " ")
	pythonFlags := tokens[pythonIdx+1 : scriptIdx]
	scriptAndArgs := strings.Join(tokens[scriptIdx:], " ")

	var rewritten string
	if len(pythonFlags) == 0 {
		rewritten = uvPrefix + " " + scriptAndArgs
	} else {
		rewritten = uvPrefix + " python " + strings.Join(pythonFlags, " ") + " " + scriptAndArgs
	}

	if pythonIdx > 0 {
		return strings.Join(tokens[:pythonIdx], " ") + " " + rewritten
	}
	return rewritten
}

func isPythonExecToken(token string) bool {
	base := filepath.Base(token)
	return pythonExecRe.MatchString(base)
}

// extractUvEnvVars converts [tool.uv] settings to environment variables.
// Supported keys: index-url → UV_INDEX_URL, extra-index-url → UV_EXTRA_INDEX_URL.
func extractUvEnvVars(ut *toml.Tree) map[string]string {
	var env map[string]string
	setEnv := func(k, v string) {
		if env == nil {
			env = make(map[string]string)
		}
		env[k] = v
	}
	if v, ok := ut.Get("index-url").(string); ok && v != "" {
		setEnv("UV_INDEX_URL", v)
	}
	if urls := tomlStringOrSlice(ut, "extra-index-url"); len(urls) > 0 {
		setEnv("UV_EXTRA_INDEX_URL", strings.Join(urls, " "))
	}
	return env
}

// tomlStringOrSlice extracts a TOML value that can be either a single string
// or an array of strings.
func tomlStringOrSlice(tree *toml.Tree, key string) []string {
	v := tree.Get(key)
	if v == nil {
		return nil
	}
	if s, ok := v.(string); ok {
		if s == "" {
			return nil
		}
		return []string{s}
	}
	arr, ok := v.([]interface{})
	if !ok {
		return nil
	}
	var result []string
	for _, item := range arr {
		if s, ok := item.(string); ok {
			result = append(result, s)
		}
	}
	return result
}

func tomlStringSlice(tree *toml.Tree, key string) []string {
	v := tree.Get(key)
	if v == nil {
		return nil
	}
	arr, ok := v.([]interface{})
	if !ok {
		return nil
	}
	var result []string
	for _, item := range arr {
		if s, ok := item.(string); ok {
			result = append(result, s)
		}
	}
	return result
}

func tomlStringMap(tree *toml.Tree, key string) map[string]string {
	v := tree.Get(key)
	if v == nil {
		return nil
	}
	sub, ok := v.(*toml.Tree)
	if !ok {
		return nil
	}
	result := make(map[string]string, len(sub.Keys()))
	for _, k := range sub.Keys() {
		if s, ok := sub.Get(k).(string); ok {
			result[k] = s
		}
	}
	if len(result) == 0 {
		return nil
	}
	return result
}

func normalizeCaps(caps []string) []string {
	if len(caps) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(caps))
	out := make([]string, 0, len(caps))
	for _, capVal := range caps {
		capVal = strings.ToUpper(strings.TrimSpace(capVal))
		if capVal == "" {
			continue
		}
		if _, ok := seen[capVal]; ok {
			continue
		}
		seen[capVal] = struct{}{}
		out = append(out, capVal)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}
