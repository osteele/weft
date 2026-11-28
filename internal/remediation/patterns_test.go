package remediation

import "testing"

// patternByID is a position-independent lookup helper for tests. Pattern
// order in dataPatterns matters for runtime priority (first match wins),
// so tests should refer to patterns by ID rather than index.
func patternByID(ps []*pattern, id string) *pattern {
	for _, p := range ps {
		if p.patternID == id {
			return p
		}
	}
	return nil
}

func TestDataPatterns_HFGatedRepo_DiagnosesAuth(t *testing.T) {
	// Real wj2321 failure shape: huggingface_hub raises OSError /
	// GatedRepoError + 401 Client Error against the proxy URL. Before the
	// hf_gated_repo pattern existed, the matcher fell through to the
	// generic `timeout` rule (which matches loose "timed out" tokens that
	// can appear in nested urllib3 tracebacks) — surfacing the failure as
	// "Execution timed out" even though the job died in 3-4 minutes well
	// inside its time budget.
	log := `Traceback (most recent call last):
  ...
  File ".../huggingface_hub/utils/_errors.py", line 333, in hf_raise_for_status
    raise GatedRepoError(message, response) from e
huggingface_hub.errors.GatedRepoError: 401 Client Error. (Request ID: Root=1-abc)

Cannot access gated repo for url http://localhost:8080/meta-llama/Meta-Llama-3-8B/resolve/main/config.json.
Access to model meta-llama/Meta-Llama-3-8B is restricted. You must have access to it and be authenticated to access it. Please log in.

The above exception was the direct cause of the following exception:

  File "scripts/exp_xxx.py", line 42, in <module>
    config = AutoConfig.from_pretrained("meta-llama/Meta-Llama-3-8B")
OSError: You are trying to access a gated repo.`
	d := patternByID(dataPatterns, "hf_gated_repo").Match(log)
	if d == nil {
		t.Fatal("expected gated-repo diagnosis to match")
	}
	if d.Pattern != "hf_gated_repo" {
		t.Errorf("pattern = %q, want hf_gated_repo", d.Pattern)
	}
	if d.Category != "data" {
		t.Errorf("category = %q, want data", d.Category)
	}
	if d.Remediable {
		t.Error("gated-repo isn't remediable by weft — user must request access on huggingface.co")
	}
	// And: the higher-level DiagnoseFromLog should also pick this up,
	// not fall through to the timeout rule.
	if got := DiagnoseFromLog(log); got == nil || got.Pattern != "hf_gated_repo" {
		t.Fatalf("DiagnoseFromLog should classify gated-repo, got %+v", got)
	}
}

func TestDataPatterns_HFGatedRepo_DoesNotMatchBenignTimeout(t *testing.T) {
	// A plain timeout (no gated/401 mention) should still fall through to
	// the `timeout` pattern in failurePatternRules, not get mis-attributed
	// to gated-repo.
	log := `socket.timeout: The read operation timed out
ConnectionError: HTTPSConnectionPool(host='huggingface.co', port=443): Read timed out.`
	d := patternByID(dataPatterns, "hf_gated_repo").Match(log)
	if d != nil {
		t.Fatalf("gated-repo pattern should not match a plain timeout, got %+v", d)
	}
	if got := DiagnoseFromLog(log); got == nil || got.Pattern != "timeout" {
		t.Fatalf("plain timeout should classify as `timeout`, got %+v", got)
	}
}

// TestTimeoutRule_IgnoresWeftHarnessNarration guards wb68. weft narrates its
// own setup phase into the job log, and one of those lines carries a timeout
// token. On wj6237 it was the only such token in the log, so a job that
// exited 2 because a pre-registered gate reported its verdict was diagnosed
// "Execution timed out" — the harness's preflight attributed to the job body.
func TestTimeoutRule_IgnoresWeftHarnessNarration(t *testing.T) {
	log := `weft: torch preflight timed out after 30s; continuing
[PROGRESS] 38/38 (100%)
[RESULT] status=failed-prerequisite
=== END exit=2 ===`
	if got := DiagnoseFromLog(log); got != nil && got.Pattern == "timeout" {
		t.Fatalf("harness narration alone must not diagnose a timeout, got %+v", got)
	}

	// A timeout reported by the job body itself still classifies, even when
	// the same harness line is present.
	withReal := log + "\nTimeoutError: inference deadline exceeded"
	if got := DiagnoseFromLog(withReal); got == nil || got.Pattern != "timeout" {
		t.Fatalf("job-body timeout should still classify as `timeout`, got %+v", got)
	}
}

// TestCUDAImageWheelMismatchIgnoresWeftHarnessNarration: the torch
// preflight's narration names vllm, torch.cuda and "failed" in one line, so a
// preflight that failed for an unrelated reason must not read as a wheel
// mismatch (wb209).
func TestCUDAImageWheelMismatchIgnoresWeftHarnessNarration(t *testing.T) {
	log := `weft: torch preflight: uv run --isolated --with 'vllm==0.30.0' python -c "import torch; torch.cuda.init()"
Segmentation fault (core dumped)
weft: torch preflight failed during environment stage (exit 139): exit status 139`
	if got := DiagnoseFromLog(log); got != nil && got.Pattern == "cuda_image_wheel_mismatch" {
		t.Fatalf("harness narration alone must not diagnose a wheel mismatch, got %+v", got)
	}

	withReal := log + "\nvllm engine core failed to initialize: CUDA wheel cu128 is incompatible with image CUDA 12.4"
	if got := DiagnoseFromLog(withReal); got == nil || got.Pattern != "cuda_image_wheel_mismatch" {
		t.Fatalf("a job-body wheel mismatch should still classify, got %+v", got)
	}
}

func TestCUDAImageWheelMismatchRequiresIncompatibilityEvidence(t *testing.T) {
	cases := []struct {
		name string
		log  string
		want string
	}{
		{
			name: "CPU qualification",
			log: `Collecting vllm
Installed nvidia-cuda-runtime-cu12
AssertionError: fitted inverse fraction differs from expected bound
11 failed, 162 passed, 4 errors`,
			want: "unknown",
		},
		{
			name: "model revision metadata",
			log: ` Downloaded vllm
/workspace/site-packages/torch/cuda/__init__.py:65: FutureWarning: The pynvml package is deprecated.
weft: torch preflight ok
=== EXP-VBN-003a vLLM startup diagnostic ===
Traceback (most recent call last):
  File "/workspace/scripts/profile_inference_vllm.py", line 532, in _resolved_model_revision
    raise RuntimeError("Hugging Face config did not expose a resolved commit SHA")
RuntimeError: Hugging Face config did not expose a resolved commit SHA
FAILED: openbmb/MiniCPM-MoE-8x2B: Hugging Face config did not expose a resolved commit SHA`,
			want: "assert_failure",
		},
		{
			name: "engine failure without version conflict",
			log:  "RuntimeError: vllm CUDA initialization failed while reading model metadata",
			want: "unknown",
		},
		{
			name: "wheel and image conflict",
			log:  "vllm engine core failed to initialize: CUDA wheel cu128 is incompatible with image CUDA 12.4",
			want: "cuda_image_wheel_mismatch",
		},
		{
			name: "toolkit and torch build conflict",
			log:  "RuntimeError: The detected CUDA version (12.4) mismatches the version that was used to compile PyTorch (12.8).",
			want: "cuda_image_wheel_mismatch",
		},
		{
			name: "driver conflict is not an image conflict",
			log: `vllm uses CUDA wheels
RuntimeError: The NVIDIA driver on your system is too old (found version 11040)`,
			want: "cuda_driver_too_old",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := DiagnoseFailedAttemptFromLog(tc.log, "post")
			if got == nil || got.Pattern != tc.want {
				t.Fatalf("diagnosis = %+v, want %s", got, tc.want)
			}
		})
	}
}

func TestDataPatterns_HFRepoNotFoundDoesNotMatchGated(t *testing.T) {
	log := `Traceback (most recent call last):
huggingface_hub.errors.RepositoryNotFoundError: 401 Client Error. Repository Not Found for url: https://huggingface.co/llama-3.1-8b/resolve/main/config.json.
Please make sure you specified the correct repo_id and repo_type.
OSError: llama-3.1-8b is not a local folder and is not a valid model identifier listed on 'https://huggingface.co/models'`

	if d := patternByID(dataPatterns, "hf_gated_repo").Match(log); d != nil {
		t.Fatalf("gated-repo pattern should not match repo-not-found, got %+v", d)
	}
	d := DiagnoseFromLog(log)
	if d == nil {
		t.Fatal("expected repo-not-found diagnosis")
	}
	if d.Pattern != "hf_model_repo_not_found" {
		t.Fatalf("pattern = %q, want hf_model_repo_not_found", d.Pattern)
	}
	if d.Remediable {
		t.Fatal("repo-not-found should not be marked remediable")
	}
	if len(d.MissingAssets) != 1 || d.MissingAssets[0] != "hf:llama-3.1-8b" {
		t.Fatalf("missing assets = %v, want [hf:llama-3.1-8b]", d.MissingAssets)
	}
}

func TestDataPatterns_HFNetworkCacheMissBeatsSSHDisconnect(t *testing.T) {
	log := `'(ProtocolError('Connection aborted.', ConnectionResetError(54, 'Connection reset by peer')), '(Request ID: 47dbd0f3-eafa-494f-ae31-027b91043797)')' thrown while requesting HEAD https://huggingface.co/microsoft/phi-1/resolve/main/tokenizer_config.json
huggingface_hub.errors.LocalEntryNotFoundError: An error happened while trying to locate the file on the Hub and we cannot find the requested files in the local cache.
OSError: We couldn't connect to 'https://huggingface.co' to load the files, and couldn't find them in the cached files.`

	d := DiagnoseFromLog(log)
	if d == nil {
		t.Fatal("expected HF network/cache-miss diagnosis")
	}
	if d.Pattern != "hf_network_cache_miss" {
		t.Fatalf("pattern = %q, want hf_network_cache_miss", d.Pattern)
	}
	if d.Category != "data" {
		t.Errorf("category = %q, want data", d.Category)
	}
	if len(d.MissingAssets) != 1 || d.MissingAssets[0] != "hf:microsoft/phi-1" {
		t.Errorf("missing assets = %v, want [hf:microsoft/phi-1]", d.MissingAssets)
	}
	if d.Remediable {
		t.Error("network/cache miss should not auto-remediate; the retry may need network or explicit input declaration")
	}
}

func TestDataPatterns_HFTransientNetwork_DatasetRetryable(t *testing.T) {
	// A dataset live-fetch interrupted by a reset: the model-shaped
	// hf_network_cache_miss pattern does not match the dataset URL, so this
	// gets the remediable transient pattern.
	log := `ConnectionResetError(54, 'Connection reset by peer') thrown while requesting HEAD https://huggingface.co/datasets/google-research-datasets/mbpp/resolve/main/README.md
huggingface_hub.errors.LocalEntryNotFoundError: An error happened while trying to locate the file on the Hub.
datasets.exceptions.DatasetNotFoundError: ConnectionError: Couldn't reach 'google-research-datasets/mbpp' on the Hub`

	d := DiagnoseFromLog(log)
	if d == nil {
		t.Fatal("expected a transient-network diagnosis")
	}
	if d.Pattern != "hf_transient_network" {
		t.Fatalf("pattern = %q, want hf_transient_network", d.Pattern)
	}
	if d.Category != "data" {
		t.Errorf("category = %q, want data", d.Category)
	}
	if !d.Remediable {
		t.Error("transient HF network reset should auto-retry")
	}
}

func TestDataPatterns_HFTransientNetwork_RequiresReset(t *testing.T) {
	// No reset signal -> a genuinely missing/gated asset, which must NOT be
	// treated as transient-retryable (it would loop without helping).
	log := `huggingface_hub.errors.LocalEntryNotFoundError: cannot find the requested files in the local cache.
ConnectionError: Couldn't reach 'some/dataset' on the Hub`

	if d := DiagnoseFromLog(log); d != nil && d.Pattern == "hf_transient_network" {
		t.Errorf("no reset present; should not classify as hf_transient_network (remediable=%v)", d.Remediable)
	}
}

func TestDataPatterns_MissingHFModel(t *testing.T) {
	log := `Traceback (most recent call last):
  File "train.py", line 10, in <module>
    model = AutoModelForCausalLM.from_pretrained("meta-llama/Llama-3-8B")
FileNotFoundError: /home/user/.cache/huggingface/hub/models--meta-llama--Llama-3-8B/snapshots/abc123/model.safetensors`

	d := patternByID(dataPatterns, "missing_hf_model").Match(log)
	if d == nil {
		t.Fatal("expected match for missing HF model")
	}
	if d.Pattern != "missing_hf_model" {
		t.Errorf("expected pattern missing_hf_model, got %s", d.Pattern)
	}
	if d.Category != "data" {
		t.Errorf("expected category data, got %s", d.Category)
	}
	if !d.Remediable {
		t.Error("expected remediable=true")
	}
	if len(d.MissingAssets) != 1 || d.MissingAssets[0] != "hf:meta-llama/Llama-3-8B" {
		t.Errorf("expected missing asset hf:meta-llama/Llama-3-8B, got %v", d.MissingAssets)
	}
}

func TestDataPatterns_MissingHFDataset(t *testing.T) {
	log := `OSError: No such file or directory: /home/user/.cache/huggingface/hub/datasets--squad--squad/snapshots/abc/data.json`

	d := patternByID(dataPatterns, "missing_hf_dataset").Match(log)
	if d == nil {
		t.Fatal("expected match for missing HF dataset")
	}
	if d.Pattern != "missing_hf_dataset" {
		t.Errorf("expected pattern missing_hf_dataset, got %s", d.Pattern)
	}
	if len(d.MissingAssets) != 1 || d.MissingAssets[0] != "hf:squad/squad" {
		t.Errorf("expected missing asset hf:squad/squad, got %v", d.MissingAssets)
	}
}

func TestDataPatterns_MissingFile(t *testing.T) {
	log := `FileNotFoundError: No such file or directory: '/home/user/project/data/config.yaml'`

	d := patternByID(dataPatterns, "missing_file").Match(log)
	if d == nil {
		t.Fatal("expected match for missing file")
	}
	if d.Pattern != "missing_file" {
		t.Errorf("expected pattern missing_file, got %s", d.Pattern)
	}
	if d.MissingAssets != nil {
		t.Errorf("expected nil missing assets for generic file, got %v", d.MissingAssets)
	}
}

func TestCodePatterns_MissingImport(t *testing.T) {
	log := `Traceback (most recent call last):
  File "train.py", line 1, in <module>
    import transformers
ModuleNotFoundError: No module named 'transformers'`

	d := codePatterns[0].Match(log)
	if d == nil {
		t.Fatal("expected match for missing import")
	}
	if d.Pattern != "missing_import" {
		t.Errorf("expected pattern missing_import, got %s", d.Pattern)
	}
	if d.Category != "code" {
		t.Errorf("expected category code, got %s", d.Category)
	}
	if d.Remediable {
		t.Error("expected remediable=false for code patterns")
	}
}

func TestCodePatterns_AttributeError(t *testing.T) {
	log := `AttributeError: 'Model' object has no attribute 'generate_text'`

	d := codePatterns[2].Match(log)
	if d == nil {
		t.Fatal("expected match for attribute error")
	}
	if d.Pattern != "attribute_error" {
		t.Errorf("expected pattern attribute_error, got %s", d.Pattern)
	}
}

func TestCodePatterns_NameError(t *testing.T) {
	log := `NameError: name 'torch' is not defined`

	d := codePatterns[3].Match(log)
	if d == nil {
		t.Fatal("expected match for name error")
	}
	if d.Pattern != "name_error" {
		t.Errorf("expected pattern name_error, got %s", d.Pattern)
	}
}

func TestCodePatterns_SyntaxError(t *testing.T) {
	log := `SyntaxError: unexpected EOF while parsing`

	d := codePatterns[4].Match(log)
	if d == nil {
		t.Fatal("expected match for syntax error")
	}
	if d.Pattern != "syntax_error" {
		t.Errorf("expected pattern syntax_error, got %s", d.Pattern)
	}
}

func TestEnvPatterns_GPUOOM(t *testing.T) {
	log := `torch.cuda.OutOfMemoryError: CUDA out of memory. Tried to allocate 2.00 GiB`

	d := envPatterns[0].Match(log)
	if d == nil {
		t.Fatal("expected match for GPU OOM")
	}
	if d.Pattern != "gpu_oom" {
		t.Errorf("expected pattern gpu_oom, got %s", d.Pattern)
	}
	if d.Category != "environment" {
		t.Errorf("expected category environment, got %s", d.Category)
	}
}

func TestEnvPatterns_GPUOOMProcessAttribution(t *testing.T) {
	log := `torch.cuda.OutOfMemoryError: CUDA out of memory.
Process 1886134 has 9.18 GiB in use.
Process 1887281 has 2.53 GiB in use.`

	d := envPatterns[0].Match(log)
	if d == nil {
		t.Fatal("expected match for GPU OOM")
	}
	if len(d.GPUOOMProcesses) != 2 {
		t.Fatalf("expected 2 gpu_oom_processes, got %d", len(d.GPUOOMProcesses))
	}
	if d.GPUOOMMainPID != 1886134 {
		t.Errorf("GPUOOMMainPID = %d, want 1886134", d.GPUOOMMainPID)
	}
	if d.GPUOOMExtraPID != 1887281 {
		t.Errorf("GPUOOMExtraPID = %d, want 1887281", d.GPUOOMExtraPID)
	}
	if d.GPUOOMExtraGiB != 2.53 {
		t.Errorf("GPUOOMExtraGiB = %.2f, want 2.53", d.GPUOOMExtraGiB)
	}
	if d.GPUOOMHintDeltaGB != 4 {
		t.Errorf("GPUOOMHintDeltaGB = %d, want 4", d.GPUOOMHintDeltaGB)
	}
	if d.GPUOOMNotes == "" {
		t.Error("expected GPUOOMNotes to be populated")
	}
}

func TestEnvPatterns_CUDAError(t *testing.T) {
	log := `RuntimeError: CUDA error: device-side assert triggered`

	d := envPatternByID(t, "cuda_error").Match(log)
	if d == nil {
		t.Fatal("expected match for CUDA error")
	}
	if d.Pattern != "cuda_error" {
		t.Errorf("expected pattern cuda_error, got %s", d.Pattern)
	}
}

func TestEnvPatterns_DiskFull_ENOSPC(t *testing.T) {
	log := `write /tmp/output/model.bin: ENOSPC`

	d := envPatternByID(t, "disk_full").Match(log)
	if d == nil {
		t.Fatal("expected match for ENOSPC")
	}
	if d.Pattern != "disk_full" {
		t.Errorf("expected pattern disk_full, got %s", d.Pattern)
	}
	if d.Category != "environment" {
		t.Errorf("expected category environment, got %s", d.Category)
	}
}

func TestEnvPatterns_DiskFull_NoSpaceLeft(t *testing.T) {
	log := `OSError: [Errno 28] No space left on device: '/tmp/model/config.json'`

	d := envPatternByID(t, "disk_full").Match(log)
	if d == nil {
		t.Fatal("expected match for No space left on device")
	}
	if d.Pattern != "disk_full" {
		t.Errorf("expected pattern disk_full, got %s", d.Pattern)
	}
}

func envPatternByID(t *testing.T, id string) *pattern {
	t.Helper()
	for _, p := range envPatterns {
		if p.patternID == id {
			return p
		}
	}
	t.Fatalf("env pattern %q not found", id)
	return nil
}

func TestDiagnoseFailedAttempt_RuntimeGuidance(t *testing.T) {
	cases := []struct {
		name        string
		log         string
		wantPattern string
	}{
		{
			name:        "unusable temp dir",
			log:         "FileNotFoundError: No usable temporary directory found in ['/tmp', '/var/tmp', '/workspace/project']",
			wantPattern: "tempdir_unusable",
		},
		{
			name:        "sglang setup",
			log:         "ImportError: libnuma.so.1: cannot open shared object file while importing sglang",
			wantPattern: "sglang_setup",
		},
		{
			name:        "vllm setup",
			log:         "ModuleNotFoundError: No module named 'vllm'",
			wantPattern: "vllm_setup",
		},
		{
			name: "pep723 console script missing",
			log: `+ uv run python serve.py
Traceback (most recent call last):
  File "serve.py", line 17, in <module>
    subprocess.run(["vllm", "serve"], check=True)
FileNotFoundError: [Errno 2] No such file or directory: 'vllm'`,
			wantPattern: "pep723_console_script_missing",
		},
		{
			name:        "cli argument drift",
			log:         "usage: vllm serve [-h]\nvllm: error: unrecognized arguments: --guided-decoding-backend",
			wantPattern: "cli_argument_drift",
		},
		{
			name: "attribute version mismatch",
			log: `Traceback (most recent call last):
  File "bench.py", line 12, in <module>
    tokenizer = AutoTokenizer.from_pretrained(model)
AttributeError: 'LlamaTokenizerFast' object has no attribute 'tokenizer_config'`,
			wantPattern: "python_attribute_version_mismatch",
		},
		{
			name:        "cuda image wheel mismatch",
			log:         "vllm engine core failed to initialize: CUDA wheel cu128 is incompatible with image CUDA 12.4",
			wantPattern: "cuda_image_wheel_mismatch",
		},
		{
			// wb209: the preflight narration names vllm, torch.cuda and
			// "failed", which must not read as a wheel mismatch when the
			// real failure is a missing uv.
			name: "missing uv in torch preflight is not a wheel mismatch",
			log: `weft: torch preflight: uv run --isolated --python '>=3.11,<3.14' --with 'vllm==0.30.0' python -c "import torch; sys.exit('torch.cuda.is_available() is false') if not torch.cuda.is_available() else None; torch.cuda.init()"
bash: line 1: uv: command not found
weft: torch preflight failed during environment stage (exit 127): exit status 127`,
			wantPattern: "command_not_found",
		},
		{
			name: "disk full beats broad vllm cuda preflight",
			log: `weft: torch preflight: uv run --isolated --with 'vllm==0.19.1' python -c "import torch; torch.cuda.init()"
error: Failed to install: torch-2.10.0.whl
  Caused by: Failed to clone /workspace/.cache/uv/archive-v0/torch/lib/libtorch_cuda_linalg.so
  Caused by: No space left on device (os error 28)`,
			wantPattern: "disk_full",
		},
		{
			name: "cuda driver too old",
			log: `RuntimeError: The NVIDIA driver on your system is too old (found version 12040).
Please update your GPU driver by downloading and installing a new version from the URL: http://www.nvidia.com/Download/index.aspx`,
			wantPattern: "cuda_driver_too_old",
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			d := DiagnoseFailedAttemptFromLog(tc.log, "post")
			if d == nil {
				t.Fatal("expected diagnosis")
			}
			if d.Pattern != tc.wantPattern {
				t.Fatalf("pattern = %q, want %q", d.Pattern, tc.wantPattern)
			}
			if d.Solution == "" {
				t.Fatal("expected solution guidance")
			}
			if tc.wantPattern == "cuda_driver_too_old" && d.StructuredDetails["found_cuda_compatibility"] != "12.4" {
				t.Fatalf("found_cuda_compatibility = %#v, want 12.4", d.StructuredDetails["found_cuda_compatibility"])
			}
		})
	}
}

func TestNoMatch(t *testing.T) {
	log := `Training completed successfully in 3h 42m`

	for _, p := range dataPatterns {
		if d := p.Match(log); d != nil {
			t.Errorf("unexpected match from data pattern %s", p.patternID)
		}
	}
	for _, p := range codePatterns {
		if d := p.Match(log); d != nil {
			t.Errorf("unexpected match from code pattern %s", p.patternID)
		}
	}
	for _, p := range envPatterns {
		if d := p.Match(log); d != nil {
			t.Errorf("unexpected match from env pattern %s", p.patternID)
		}
	}
}
