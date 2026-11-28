package dataloc

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestParseScriptMeta(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    *ScriptMeta
	}{
		{
			name: "full metadata",
			content: `#!/usr/bin/env python3
# /// script
# [tool.weft]
# gpu = "nvidia>=24GB"
# inputs = ["hf:gpt2", "hf:bert-base-uncased"]
# tags = ["benchmark-isolation"]
# ///

import torch
`,
			want: &ScriptMeta{
				GPU:    "nvidia>=24GB",
				Inputs: []string{"hf:gpt2", "hf:bert-base-uncased"},
				Tags:   []string{"benchmark-isolation"},
			},
		},
		{
			name: "watchdog timeout overrides",
			content: `# /// script
# [tool.weft]
# gpu-idle-timeout = "45m"
# stdout-silence-timeout = "off"
# ///
`,
			want: &ScriptMeta{
				GPUIdleTimeout:       "45m",
				StdoutSilenceTimeout: "off",
			},
		},
		{
			name: "gpu-mem integer",
			content: `# /// script
# [tool.weft]
# gpu-mem = 40
# ///
`,
			want: &ScriptMeta{GPUMemGB: 40},
		},
		{
			name: "gpu-mem string with >= and GB",
			content: `# /// script
# [tool.weft]
# gpu-mem = ">=80GB"
# ///
`,
			want: &ScriptMeta{GPUMemGB: 80},
		},
		{
			name: "gpu-mem strict",
			content: `# /// script
# [tool.weft]
# gpu-mem = 8
# gpu-mem-strict = true
# ///
`,
			want: &ScriptMeta{GPUMemGB: 8, GPUMemStrict: boolPtr(true)},
		},
		{
			name: "cpu-mem integer",
			content: `# /// script
# [tool.weft]
# cpu-mem = 32
# ///
`,
			want: &ScriptMeta{CPUMemGB: 32},
		},
		{
			name: "cpu-mem string with >= and GB, strict",
			content: `# /// script
# [tool.weft]
# cpu-mem = ">=64GB"
# cpu-mem-strict = true
# ///
`,
			want: &ScriptMeta{CPUMemGB: 64, CPUMemStrict: boolPtr(true)},
		},
		{
			name: "host-mem string with >= and GB",
			content: `# /// script
# [tool.weft]
# host-mem = ">=32GB"
# ///
`,
			want: &ScriptMeta{HostMemGB: 32},
		},
		{
			name: "wall time",
			content: `# /// script
# [tool.weft]
# wall-time = "2h30m"
# ///
`,
			want: &ScriptMeta{WallTime: "2h30m"},
		},
		{
			name: "hf-offline",
			content: `# /// script
# [tool.weft]
# hf-offline = true
# ///
`,
			want: &ScriptMeta{HFOffline: boolPtr(true)},
		},
		{
			name: "multi-gpu shape",
			content: `# /// script
# [tool.weft]
# gpu = "h100"
# gpus = 4
# gpu-mem = 80
# interconnect = "nvlink"
# cpu-cores = 32
# ///
`,
			want: &ScriptMeta{GPU: "h100", GPUCount: 4, GPUMemGB: 80, Interconnect: "nvlink", CPUCores: 32},
		},
		{
			name: "disk settings",
			content: `# /// script
# [tool.weft]
# disk = "120GB"
# runtime-disk = 24
# ///
`,
			want: &ScriptMeta{DiskGB: 120, RuntimeDiskGB: 24},
		},
		{
			// disk-max is a ceiling that can pull the estimate DOWN, unlike
			// disk which only raises it. Both may be declared together.
			name: "disk-max ceiling",
			content: `# /// script
# [tool.weft]
# disk-max = "90GB"
# ///
`,
			want: &ScriptMeta{DiskMaxGB: 90},
		},
		{
			name:    "no metadata block",
			content: `import torch\nprint("hello")\n`,
			want:    nil,
		},
		{
			name: "script block without tool.weft",
			content: `# /// script
# requires-python = ">=3.10"
# dependencies = ["torch"]
# ///
`,
			// PEP 723 top-level `dependencies` alone (no [tool.weft] block)
			// must not produce a non-nil meta — ScanScriptMeta returns nil
			// via isEmpty(), and dependency consumers go through
			// ScanScriptDependencies instead.
			want: nil,
		},
		{
			name: "gpu-class key",
			content: `# /// script
# [tool.weft]
# gpu-class = "ampere+"
# ///
`,
			want: &ScriptMeta{GPUClass: "ampere+"},
		},
		{
			name: "gpu-arch-max key",
			content: `# /// script
# [tool.weft]
# gpu-arch-max = "hopper"
# ///
`,
			want: &ScriptMeta{GPUArchMax: "hopper"},
		},
		{
			name: "gpu-arch-max any disables filter",
			content: `# /// script
# [tool.weft]
# gpu-arch-max = "any"
# ///
`,
			want: &ScriptMeta{GPUArchMax: "any"},
		},
		{
			name: "local: inputs with outputs",
			content: `# /// script
# [tool.weft]
# inputs = ["local:data/conllu/", "hf:gpt2"]
# outputs = ["local:cache/representations/"]
# ///
`,
			want: &ScriptMeta{
				Inputs:  []string{"local:data/conllu/", "hf:gpt2"},
				Outputs: []string{"local:cache/representations/"},
			},
		},
		{
			name: "corpus input",
			content: `# /// script
# [tool.weft]
# gpu-mem = 24
# inputs = ["hf:bert-base-uncased", "corpus:penn-treebank/conllu"]
# ///
`,
			want: &ScriptMeta{
				GPUMemGB: 24,
				Inputs:   []string{"hf:bert-base-uncased", "corpus:penn-treebank/conllu"},
			},
		},
		{
			name: "image field",
			content: `# /// script
# [tool.weft]
# image = "pytorch/pytorch:2.1.0-cuda12.1-cudnn8-runtime"
# ///
`,
			want: &ScriptMeta{Image: "pytorch/pytorch:2.1.0-cuda12.1-cudnn8-runtime"},
		},
		{
			name: "image requirements",
			content: `# /// script
# [tool.weft]
# image = "ghcr.io/example/train:cuda129"
# min-driver = "535"
# min-cuda = "12.9"
# image-pull-secret = "ghcr.io"
# ///
`,
			want: &ScriptMeta{
				Image:           "ghcr.io/example/train:cuda129",
				MinDriver:       "535",
				MinCUDA:         "12.9",
				ImagePullSecret: "ghcr.io",
			},
		},
		{
			name: "cuda-driver-min canonical key",
			content: `# /// script
# [tool.weft]
# cuda-driver-min = "12.4"
# ///
`,
			want: &ScriptMeta{MinCUDA: "12.4"},
		},
		{
			name: "cuda-driver-min wins over legacy min-cuda",
			content: `# /// script
# [tool.weft]
# cuda-driver-min = "12.8"
# min-cuda = "12.1"
# ///
`,
			want: &ScriptMeta{MinCUDA: "12.8"},
		},
		{
			name: "runpod cloud type",
			content: `# /// script
# [tool.weft]
# runpod-cloud-type = "secure"
# ///
`,
			want: &ScriptMeta{RunpodCloudType: "secure"},
		},
		{
			name: "image with gpu-mem",
			content: `# /// script
# [tool.weft]
# gpu-mem = 40
# image = "nvcr.io/nvidia/pytorch:23.10-py3"
# inputs = ["hf:gpt2"]
# ///
`,
			want: &ScriptMeta{
				GPUMemGB: 40,
				Image:    "nvcr.io/nvidia/pytorch:23.10-py3",
				Inputs:   []string{"hf:gpt2"},
			},
		},
		{
			name: "vast cap-add",
			content: `# /// script
# [tool.weft]
# vast-cap-add = ["sys_admin", "NET_ADMIN", "SYS_ADMIN", ""]
# ///
`,
			want: &ScriptMeta{VastCapAdd: []string{"SYS_ADMIN", "NET_ADMIN"}},
		},
		{
			name: "uv-args",
			content: `# /// script
# [tool.weft]
# uv-args = ["--system"]
# ///
`,
			want: &ScriptMeta{UvArgs: []string{"--system"}},
		},
		{
			name: "uv-args with gpu",
			content: `# /// script
# [tool.weft]
# gpu = "nvidia>=20GB"
# uv-args = ["--system", "--no-cache"]
# ///
`,
			want: &ScriptMeta{GPU: "nvidia>=20GB", UvArgs: []string{"--system", "--no-cache"}},
		},
		{
			name: "env vars",
			content: `# /// script
# [tool.weft]
# [tool.weft.env]
# UV_SYSTEM_PYTHON = "1"
# ///
`,
			want: &ScriptMeta{Env: map[string]string{"UV_SYSTEM_PYTHON": "1"}},
		},
		{
			name: "env vars with other fields",
			content: `# /// script
# [tool.weft]
# gpu-mem = 40
# image = "nvcr.io/nvidia/tensorrt-llm/release:1.3.0rc10"
# [tool.weft.env]
# UV_SYSTEM_PYTHON = "1"
# CUDA_HOME = "/usr/local/cuda"
# ///
`,
			want: &ScriptMeta{
				GPUMemGB: 40,
				Image:    "nvcr.io/nvidia/tensorrt-llm/release:1.3.0rc10",
				Env:      map[string]string{"UV_SYSTEM_PYTHON": "1", "CUDA_HOME": "/usr/local/cuda"},
			},
		},
		{
			name: "mixed with uv dependencies",
			content: `# /// script
# requires-python = ">=3.10"
# dependencies = ["torch", "numpy"]
#
# [tool.weft]
# gpu-mem = 24
# inputs = ["hf:gpt2"]
# ///
`,
			want: &ScriptMeta{
				GPUMemGB: 24,
				Inputs:   []string{"hf:gpt2"},
			},
		},
		{
			name: "pre-install",
			content: `# /// script
# [tool.weft]
# gpu = "nvidia>=20GB"
# pre-install = "apt-get update && apt-get install -y libnuma-dev"
# ///
`,
			want: &ScriptMeta{
				GPU:        "nvidia>=20GB",
				PreInstall: "apt-get update && apt-get install -y libnuma-dev",
			},
		},
		{
			name: "preemptible",
			content: `# /// script
# [tool.weft]
# preemptible = true
# ///
`,
			want: &ScriptMeta{
				Preemptible: true,
			},
		},
		{
			name: "interruptible",
			content: `# /// script
# [tool.weft]
# interruptible = true
# ///
`,
			want: &ScriptMeta{
				Preemptible: true,
			},
		},
		{
			name: "tool.uv index-url",
			content: `# /// script
# dependencies = ["sglang"]
# [tool.uv]
# index-url = "https://docs.sglang.ai/whl/cu124"
# ///
`,
			want: &ScriptMeta{
				Env: map[string]string{"UV_INDEX_URL": "https://docs.sglang.ai/whl/cu124"},
			},
		},
		{
			name: "tool.uv extra-index-url array",
			content: `# /// script
# dependencies = ["sglang"]
# [tool.uv]
# index-url = "https://docs.sglang.ai/whl/cu124"
# extra-index-url = ["https://pypi.org/simple", "https://flashinfer.ai/whl/cu124"]
# ///
`,
			want: &ScriptMeta{
				Env: map[string]string{
					"UV_INDEX_URL":       "https://docs.sglang.ai/whl/cu124",
					"UV_EXTRA_INDEX_URL": "https://pypi.org/simple https://flashinfer.ai/whl/cu124",
				},
			},
		},
		{
			name: "tool.uv extra-index-url string",
			content: `# /// script
# dependencies = ["sglang"]
# [tool.uv]
# extra-index-url = "https://pypi.org/simple"
# ///
`,
			want: &ScriptMeta{
				Env: map[string]string{"UV_EXTRA_INDEX_URL": "https://pypi.org/simple"},
			},
		},
		{
			name: "tool.weft.env overrides tool.uv",
			content: `# /// script
# dependencies = ["sglang"]
# [tool.uv]
# index-url = "https://docs.sglang.ai/whl/cu124"
# [tool.weft]
# gpu = "nvidia"
# [tool.weft.env]
# UV_INDEX_URL = "https://custom.example.com/simple"
# ///
`,
			want: &ScriptMeta{
				GPU: "nvidia",
				Env: map[string]string{"UV_INDEX_URL": "https://custom.example.com/simple"},
			},
		},
		{
			name: "tool.uv only (no tool.weft)",
			content: `# /// script
# dependencies = ["sglang"]
# [tool.uv]
# index-url = "https://docs.sglang.ai/whl/cu124"
# ///
`,
			want: &ScriptMeta{
				Env: map[string]string{"UV_INDEX_URL": "https://docs.sglang.ai/whl/cu124"},
			},
		},
		{
			name: "full sglang-style script",
			content: `# /// script
# requires-python = ">=3.10,<3.13"
# dependencies = ["sglang[srt]>=0.4", "pynvml>=12.0"]
# [tool.uv]
# index-url = "https://docs.sglang.ai/whl/cu124"
# extra-index-url = ["https://pypi.org/simple", "https://flashinfer.ai/whl/cu124/torch2.5/flashinfer-python"]
# [tool.weft]
# gpu = "nvidia>=20GB"
# image = "nvidia/cuda:12.4.1-devel-ubuntu22.04"
# inputs = ["hf:gpt2"]
# pre-install = "apt-get update && apt-get install -y libnuma-dev"
# ///
`,
			want: &ScriptMeta{
				GPU:        "nvidia>=20GB",
				Image:      "nvidia/cuda:12.4.1-devel-ubuntu22.04",
				Inputs:     []string{"hf:gpt2"},
				PreInstall: "apt-get update && apt-get install -y libnuma-dev",
				Env: map[string]string{
					"UV_INDEX_URL":       "https://docs.sglang.ai/whl/cu124",
					"UV_EXTRA_INDEX_URL": "https://pypi.org/simple https://flashinfer.ai/whl/cu124/torch2.5/flashinfer-python",
				},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseScriptMeta(tt.content)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if tt.want == nil {
				if got != nil {
					t.Fatalf("expected nil, got %+v", got)
				}
				return
			}
			if got == nil {
				t.Fatalf("expected %+v, got nil", tt.want)
			}
			if got.GPU != tt.want.GPU {
				t.Errorf("GPU: got %q, want %q", got.GPU, tt.want.GPU)
			}
			if got.GPUClass != tt.want.GPUClass {
				t.Errorf("GPUClass: got %q, want %q", got.GPUClass, tt.want.GPUClass)
			}
			if got.GPUCount != tt.want.GPUCount {
				t.Errorf("GPUCount: got %d, want %d", got.GPUCount, tt.want.GPUCount)
			}
			if got.GPUMemGB != tt.want.GPUMemGB {
				t.Errorf("GPUMemGB: got %d, want %d", got.GPUMemGB, tt.want.GPUMemGB)
			}
			if got.Interconnect != tt.want.Interconnect {
				t.Errorf("Interconnect: got %q, want %q", got.Interconnect, tt.want.Interconnect)
			}
			if got.CPUCores != tt.want.CPUCores {
				t.Errorf("CPUCores: got %d, want %d", got.CPUCores, tt.want.CPUCores)
			}
			if got.DiskGB != tt.want.DiskGB {
				t.Errorf("DiskGB: got %d, want %d", got.DiskGB, tt.want.DiskGB)
			}
			if got.DiskMaxGB != tt.want.DiskMaxGB {
				t.Errorf("DiskMaxGB: got %d, want %d", got.DiskMaxGB, tt.want.DiskMaxGB)
			}
			if got.RuntimeDiskGB != tt.want.RuntimeDiskGB {
				t.Errorf("RuntimeDiskGB: got %d, want %d", got.RuntimeDiskGB, tt.want.RuntimeDiskGB)
			}
			if !equalBoolPtr(got.GPUMemStrict, tt.want.GPUMemStrict) {
				t.Errorf("GPUMemStrict: got %v, want %v", got.GPUMemStrict, tt.want.GPUMemStrict)
			}
			assertStringSlice(t, "Inputs", got.Inputs, tt.want.Inputs)
			assertStringSlice(t, "Outputs", got.Outputs, tt.want.Outputs)
			assertStringSlice(t, "Tags", got.Tags, tt.want.Tags)
			if got.Image != tt.want.Image {
				t.Errorf("Image: got %q, want %q", got.Image, tt.want.Image)
			}
			assertStringSlice(t, "VastCapAdd", got.VastCapAdd, tt.want.VastCapAdd)
			assertStringSlice(t, "UvArgs", got.UvArgs, tt.want.UvArgs)
			assertStringMap(t, "Env", got.Env, tt.want.Env)
			if got.PreInstall != tt.want.PreInstall {
				t.Errorf("PreInstall: got %q, want %q", got.PreInstall, tt.want.PreInstall)
			}
		})
	}
}

func TestParseScriptMetaRejectsSiblingRoots(t *testing.T) {
	content := `# /// script
# [tool.weft]
# sibling-roots = ["../research-expkit"]
# ///
`
	_, err := ParseScriptMeta(content)
	if err == nil {
		t.Fatal("ParseScriptMeta err = nil, want sibling-roots rejection")
	}
	if got := err.Error(); !strings.Contains(got, "sibling-roots in script metadata is not supported") ||
		!strings.Contains(got, "[sync]") ||
		!strings.Contains(got, "sibling_roots") {
		t.Fatalf("ParseScriptMeta err = %q, want relocation guidance", got)
	}
}

func TestScanScriptMeta(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "train.py")
	os.WriteFile(script, []byte(`# /// script
# [tool.weft]
# gpu-mem = 40
# inputs = ["hf:gpt2"]
# ///

import torch
`), 0o644)

	meta, err := ScanScriptMeta(dir, "uv run python train.py")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if meta == nil {
		t.Fatal("expected metadata, got nil")
	}
	if meta.GPUMemGB != 40 {
		t.Errorf("GPUMemGB: got %d, want 40", meta.GPUMemGB)
	}
	if len(meta.Inputs) != 1 || meta.Inputs[0] != "hf:gpt2" {
		t.Errorf("Inputs: got %v, want [hf:gpt2]", meta.Inputs)
	}
}

func TestScanScriptMetaResolvesThroughLeadingCD(t *testing.T) {
	// FR3: `weft run 'cd sub && uv run train.py'` must read the script's
	// [tool.weft] metadata even though the script lives in a cd'd subdirectory.
	dir := t.TempDir()
	subdir := filepath.Join(dir, "experiments", "probe")
	if err := os.MkdirAll(subdir, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(filepath.Join(subdir, "train.py"), []byte(`# /// script
# [tool.weft]
# gpu-mem = 80
# image = "vllm/vllm-openai:latest"
# inputs = ["hf:gpt2"]
# ///
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	meta, err := ScanScriptMeta(dir, "cd experiments/probe && uv run train.py --models gpt2")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if meta == nil {
		t.Fatal("expected metadata via cd-resolved path, got nil")
	}
	if meta.GPUMemGB != 80 {
		t.Errorf("GPUMemGB: got %d, want 80", meta.GPUMemGB)
	}
	if meta.Image != "vllm/vllm-openai:latest" {
		t.Errorf("Image: got %q, want vllm/vllm-openai:latest", meta.Image)
	}
	assertStringSlice(t, "Inputs", meta.Inputs, []string{"hf:gpt2"})
}

func TestCommandLeadingCD(t *testing.T) {
	cases := map[string]string{
		"cd sub && uv run train.py": "sub",
		"cd a/b/c && python x.py":   "a/b/c",
		"  cd sub ; python x.py":    "sub",
		`cd "sub" && python x.py`:   "sub",
		"uv run train.py":           "",
		"python cd.py":              "",
		"cd $HOME && python x.py":   "",
		"cd - && python x.py":       "",
		"cd":                        "",
	}
	for command, want := range cases {
		if got := commandLeadingCD(command); got != want {
			t.Errorf("commandLeadingCD(%q) = %q, want %q", command, got, want)
		}
	}
}

func TestScanScriptMetaModuleForm(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "scripts", "exp032_gpt2_medium_probe_sweep.py")
	if err := os.MkdirAll(filepath.Dir(script), 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	if err := os.WriteFile(script, []byte(`# /// script
# [tool.weft]
# gpu = "nvidia"
# gpu-mem = 16
# inputs = ["hf:gpt2-medium"]
# outputs = ["local:output/gpt2-medium_layer_sweep_distance.json"]
# tags = ["compute-intensive", "exp-032", "rq33"]
# ///
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	meta, err := ScanScriptMeta(dir, "uv run python -m scripts.exp032_gpt2_medium_probe_sweep")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if meta == nil {
		t.Fatal("expected metadata, got nil")
	}
	if meta.GPU != "nvidia" {
		t.Errorf("GPU: got %q, want nvidia", meta.GPU)
	}
	if meta.GPUMemGB != 16 {
		t.Errorf("GPUMemGB: got %d, want 16", meta.GPUMemGB)
	}
	assertStringSlice(t, "Inputs", meta.Inputs, []string{"hf:gpt2-medium"})
	assertStringSlice(t, "Outputs", meta.Outputs, []string{"local:output/gpt2-medium_layer_sweep_distance.json"})
	assertStringSlice(t, "Tags", meta.Tags, []string{"compute-intensive", "exp-032", "rq33"})
}

func TestScanScriptMetaWithImage(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "train.py")
	os.WriteFile(script, []byte(`# /// script
# [tool.weft]
# gpu-mem = 40
# image = "pytorch/pytorch:2.1.0-cuda12.1-cudnn8-runtime"
# ///
`), 0o644)

	meta, err := ScanScriptMeta(dir, "uv run train.py")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if meta == nil {
		t.Fatal("expected metadata, got nil")
	}
	if meta.Image != "pytorch/pytorch:2.1.0-cuda12.1-cudnn8-runtime" {
		t.Errorf("Image: got %q, want %q", meta.Image, "pytorch/pytorch:2.1.0-cuda12.1-cudnn8-runtime")
	}
	if meta.GPUMemGB != 40 {
		t.Errorf("GPUMemGB: got %d, want 40", meta.GPUMemGB)
	}
}

func TestScanScriptMetaNoScript(t *testing.T) {
	meta, err := ScanScriptMeta(t.TempDir(), "echo hello")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if meta != nil {
		t.Fatalf("expected nil, got %+v", meta)
	}
}

func TestScriptHasPEP723MetadataWithoutDependencies(t *testing.T) {
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "scripts"), 0o755); err != nil {
		t.Fatalf("mkdir scripts: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, "scripts", "train.py"), []byte(`# /// script
# requires-python = ">=3.12"
# ///
print("train")
`), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	command := "cd scripts && uv run python train.py"
	if !ScriptHasPEP723Metadata(dir, command, "train.py") {
		t.Fatal("expected PEP 723 metadata after resolving the leading cd")
	}
	if ScriptHasPEP723Metadata(dir, command, "missing.py") {
		t.Fatal("missing script reported PEP 723 metadata")
	}
}

func TestInjectUvArgs(t *testing.T) {
	tests := []struct {
		name    string
		command string
		uvArgs  []string
		want    string
	}{
		{
			name:    "basic injection",
			command: "uv run script.py",
			uvArgs:  []string{"--system"},
			want:    "uv run --system script.py",
		},
		{
			name:    "multiple args",
			command: "uv run script.py",
			uvArgs:  []string{"--system", "--no-cache"},
			want:    "uv run --system --no-cache script.py",
		},
		{
			name:    "no uv run",
			command: "python script.py",
			uvArgs:  []string{"--system"},
			want:    "python script.py",
		},
		{
			name:    "compound command",
			command: "pip install foo && uv run script.py",
			uvArgs:  []string{"--system"},
			want:    "pip install foo && uv run --system script.py",
		},
		{
			name:    "empty args",
			command: "uv run script.py",
			uvArgs:  nil,
			want:    "uv run script.py",
		},
		{
			name:    "uv run with existing flags",
			command: "uv run --python 3.11 script.py",
			uvArgs:  []string{"--system"},
			want:    "uv run --system --python 3.11 script.py",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := InjectUvArgs(tt.command, tt.uvArgs)
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestApplyUvArgs(t *testing.T) {
	tests := []struct {
		name    string
		command string
		uvArgs  []string
		want    string
	}{
		{
			name:    "existing uv run",
			command: "uv run script.py",
			uvArgs:  []string{"--system"},
			want:    "uv run --system script.py",
		},
		{
			name:    "python script rewritten",
			command: "python script.py",
			uvArgs:  []string{"--system"},
			want:    "uv run --system script.py",
		},
		{
			name:    "python with flags preserved",
			command: "python -u script.py --epochs 10",
			uvArgs:  []string{"--system"},
			want:    "uv run --system python -u script.py --epochs 10",
		},
		{
			name:    "python3 script rewritten",
			command: "python3 script.py",
			uvArgs:  []string{"--system"},
			want:    "uv run --system script.py",
		},
		{
			name:    "compound command unchanged",
			command: "pip install foo && python script.py",
			uvArgs:  []string{"--system"},
			want:    "pip install foo && python script.py",
		},
		{
			name:    "empty args unchanged",
			command: "python script.py",
			uvArgs:  nil,
			want:    "python script.py",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := ApplyUvArgs(tt.command, tt.uvArgs)
			if got != tt.want {
				t.Errorf("got %q, want %q", got, tt.want)
			}
		})
	}
}

func TestParseScriptMeta_Isolated(t *testing.T) {
	tests := []struct {
		name    string
		content string
		want    bool
	}{
		{
			name: "isolated true",
			content: `# /// script
# dependencies = ["vllm>=0.17"]
# [tool.weft]
# gpu = "nvidia>=20GB"
# isolated = true
# ///
`,
			want: true,
		},
		{
			name: "isolated false",
			content: `# /// script
# dependencies = ["torch"]
# [tool.weft]
# gpu = "nvidia"
# isolated = false
# ///
`,
			want: false,
		},
		{
			name: "no isolated key",
			content: `# /// script
# dependencies = ["torch"]
# [tool.weft]
# gpu = "nvidia"
# ///
`,
			want: false,
		},
		{
			name: "isolated only weft field",
			content: `# /// script
# [tool.weft]
# isolated = true
# ///
`,
			want: true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			meta, err := ParseScriptMeta(tt.content)
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if meta == nil {
				if tt.want {
					t.Fatal("got nil meta, want Isolated=true")
				}
				return
			}
			if meta.Isolated != tt.want {
				t.Errorf("Isolated = %v, want %v", meta.Isolated, tt.want)
			}
		})
	}
}

// Regression: ScanScriptDependencies must merge PEP 723 deps across EVERY
// script in a composite command, not just the first one. The wj2305 failure
// mode reappears whenever only a later script declares the deps that imply
// the CUDA floor (e.g. `python preprocess.py && python serve.py` where only
// serve.py imports vllm).
func TestScanScriptDependencies_MergesAcrossMultipleScripts(t *testing.T) {
	dir := t.TempDir()
	// First script has no PEP 723 block.
	if err := os.WriteFile(filepath.Join(dir, "preprocess.py"), []byte("import json\n"), 0o644); err != nil {
		t.Fatalf("write preprocess.py: %v", err)
	}
	// Second script declares the vllm dep that drives the CUDA floor.
	serveScript := `# /// script
# requires-python = ">=3.10"
# dependencies = ["vllm>=0.17", "pynvml>=12.0"]
# ///
import vllm
`
	if err := os.WriteFile(filepath.Join(dir, "serve.py"), []byte(serveScript), 0o644); err != nil {
		t.Fatalf("write serve.py: %v", err)
	}
	got := ScanScriptDependencies(dir, "python preprocess.py && python serve.py")
	want := []string{"vllm>=0.17", "pynvml>=12.0"}
	assertStringSlice(t, "deps", got, want)
}

func TestScanScriptTorchRequirement(t *testing.T) {
	dir := t.TempDir()
	script := `# /// script
# requires-python = ">=3.11"
# dependencies = ["torch>=2.2", "transformers>=4.44"]
# ///
import torch
`
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write train.py: %v", err)
	}

	req := ScanScriptTorchRequirement(dir, "uv run train.py")
	if req == nil {
		t.Fatal("ScanScriptTorchRequirement = nil, want torch requirement")
	}
	if req.Exact {
		t.Fatalf("Exact = true for %q, want false", req.Spec)
	}
	if req.Version != "2.2" {
		t.Fatalf("Version = %q, want 2.2", req.Version)
	}
	if !ScriptUsesTorch(dir, "uv run train.py") {
		t.Fatal("ScriptUsesTorch = false, want true")
	}
	envs := ScanCommandTorchEnvs(dir, "uv run train.py", nil).Scripts
	if len(envs) != 1 || envs[0].Pin != nil {
		t.Fatalf("ScanCommandTorchEnvs = %+v, want one env with no determined release", envs)
	}
	if got := envs[0].CUDAVersion(); got != OpenEndedTorchCUDAFloor {
		t.Fatalf("CUDAVersion = %q, want %q", got, OpenEndedTorchCUDAFloor)
	}
}

func TestScanCommandTorchEnvsUsesToolUV(t *testing.T) {
	dir := t.TempDir()
	script := `# /// script
# dependencies = ["torch==2.4.1"]
# [tool.uv]
# extra-index-url = ["https://download.pytorch.org/whl/cu121"]
# ///
import torch
`
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write train.py: %v", err)
	}

	envs := ScanCommandTorchEnvs(dir, "uv run train.py", nil).Scripts
	if len(envs) != 1 || envs[0].Pin == nil {
		t.Fatalf("ScanCommandTorchEnvs = %+v, want one pinned env", envs)
	}
	if pin := envs[0].Pin; pin.Version != "2.4.1" || pin.CudaVariant != "cu121" {
		t.Fatalf("pin = %+v, want version 2.4.1 cu121", pin)
	}
	if got := envs[0].CUDAVersion(); got != "12.1" {
		t.Fatalf("CUDAVersion = %q, want 12.1", got)
	}
}

func assertStringSlice(t *testing.T, name string, got, want []string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s: got %v, want %v", name, got, want)
		return
	}
	for i := range got {
		if got[i] != want[i] {
			t.Errorf("%s[%d]: got %q, want %q", name, i, got[i], want[i])
		}
	}
}

func boolPtr(v bool) *bool {
	return &v
}

func equalBoolPtr(a, b *bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func assertStringMap(t *testing.T, name string, got, want map[string]string) {
	t.Helper()
	if len(got) != len(want) {
		t.Errorf("%s: got %v, want %v", name, got, want)
		return
	}
	for k, wv := range want {
		if gv, ok := got[k]; !ok || gv != wv {
			t.Errorf("%s[%q]: got %q, want %q", name, k, gv, wv)
		}
	}
}

func TestScanScriptRequiresPythonIntersectsAcrossScripts(t *testing.T) {
	dir := t.TempDir()
	writeScript := func(name, spec string) {
		writePyFile(t, dir, name, "# /// script\n# requires-python = \""+spec+"\"\n# dependencies = [\"torch\"]\n# ///\n")
	}
	writeScript("prep.py", ">=3.11,<3.14")
	writeScript("run.py", ">=3.11")

	// Comma-joining is how PEP 440 spells specifier-set intersection; the
	// repeated >=3.11 clause must not be emitted twice.
	got := ScanScriptRequiresPython(dir, "python prep.py && python run.py")
	if got != ">=3.11,<3.14" {
		t.Fatalf("ScanScriptRequiresPython = %q, want %q", got, ">=3.11,<3.14")
	}
}

func TestScanScriptRequiresPythonEmptyWhenUndeclared(t *testing.T) {
	dir := t.TempDir()
	writePyFile(t, dir, "train.py", "# /// script\n# dependencies = [\"torch\"]\n# ///\n")
	if got := ScanScriptRequiresPython(dir, "uv run train.py"); got != "" {
		t.Fatalf("ScanScriptRequiresPython = %q, want empty", got)
	}
}
