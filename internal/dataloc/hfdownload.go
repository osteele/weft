package dataloc

import (
	"strings"
)

// HFModelDownloadExcludes are the glob patterns skipped when weft downloads
// a model repository for a job. weft runs PyTorch and vLLM jobs, which load
// safetensors or pytorch_model.bin; many repos also carry the same weights
// for TensorFlow, Flax, Rust, ONNX, TFLite, CoreML and OpenVINO, plus Meta's
// native original/ checkpoints. openai-community/gpt2-xl holds about 32 GB
// across five weight formats, of which these patterns keep 12.9 GB. The
// extra formats only lengthen the download, which is time a slow host spends
// inside the prewarm stall window (wb188).
var HFModelDownloadExcludes = []string{
	"original/*",
	"*.h5",
	"*.msgpack",
	"*.ot",
	"*.tflite",
	"*.onnx",
	"onnx/*",
	"coreml/*",
	"openvino/*",
}

// HFDownloadShellFunc returns the shell function `hf_download REPO_TYPE
// REPO_ID`, shared by the bootstrap script and the agent's input prewarm.
//
// The two CLIs take excludes differently, so each gets its own argument
// order. `hf` (huggingface_hub 1.x and later) repeats `--exclude PATTERN`.
// The legacy `huggingface-cli` declares `--exclude [EXCLUDE ...]`, which
// consumes every following word, so the repo id comes first and all
// patterns follow a single flag; a repo id after the flag would be read as
// a pattern. Without either CLI it falls back to snapshot_download.
func HFDownloadShellFunc() string {
	var hfArgs, legacyArgs, pyList []string
	for _, p := range HFModelDownloadExcludes {
		hfArgs = append(hfArgs, "--exclude "+singleQuoted(p))
		legacyArgs = append(legacyArgs, singleQuoted(p))
		pyList = append(pyList, `"`+p+`"`)
	}
	py := "import sys; from huggingface_hub import snapshot_download; snapshot_download(repo_id=sys.argv[1], repo_type=sys.argv[2]"
	var b strings.Builder
	b.WriteString("hf_download() {\n")
	b.WriteString("  _repo_type=\"$1\"; _repo_id=\"$2\"\n")
	b.WriteString("  if command -v hf >/dev/null 2>&1; then\n")
	b.WriteString("    if [ \"$_repo_type\" = model ]; then hf download \"$_repo_id\" --repo-type model " + strings.Join(hfArgs, " ") + " 2>&1\n")
	b.WriteString("    else hf download \"$_repo_id\" --repo-type \"$_repo_type\" 2>&1; fi\n")
	b.WriteString("  elif command -v huggingface-cli >/dev/null 2>&1; then\n")
	b.WriteString("    if [ \"$_repo_type\" = model ]; then huggingface-cli download \"$_repo_id\" --repo-type model --exclude " + strings.Join(legacyArgs, " ") + " 2>&1\n")
	b.WriteString("    else huggingface-cli download \"$_repo_id\" --repo-type \"$_repo_type\" 2>&1; fi\n")
	b.WriteString("  elif [ \"$_repo_type\" = model ]; then\n")
	b.WriteString("    python3 -c '" + py + ", ignore_patterns=[" + strings.Join(pyList, ", ") + "])' \"$_repo_id\" \"$_repo_type\"\n")
	b.WriteString("  else\n")
	b.WriteString("    python3 -c '" + py + ")' \"$_repo_id\" \"$_repo_type\"\n")
	b.WriteString("  fi\n")
	b.WriteString("  _hf_download_status=$?\n")
	b.WriteString("  [ \"$_hf_download_status\" -eq 0 ] || return \"$_hf_download_status\"\n")
	b.WriteString("  " + ResolveHFCacheDirShellVar() + "\n")
	b.WriteString("  _hf_repo_name=\"$_repo_id\"\n")
	b.WriteString("  case \"$_repo_id\" in */*) _hf_repo_name=\"${_repo_id%/*}--${_repo_id##*/}\";; esac\n")
	b.WriteString("  _hf_repo_dir=\"$_hf_cache/models--$_hf_repo_name\"\n")
	b.WriteString("  if [ \"$_repo_type\" = model ] && [ -e \"$_hf_repo_dir/" + hfFileOnlyMarker + "\" ]; then\n")
	b.WriteString("    rm -f \"$_hf_repo_dir/" + hfFileOnlyMarker + "\" || return $?\n")
	b.WriteString("  fi\n")
	b.WriteString("}\n")
	return b.String()
}

// singleQuoted always quotes: the patterns are globs, which an unquoted word
// would let the shell expand against the working directory.
func singleQuoted(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}

// uvToolBinPathExport is the shell fragment that follows a successful
// `uv tool install`. The install lands in an isolated tool environment whose
// executables live in uv's tool bin directory — $HOME/.local/bin only when
// UV_TOOL_BIN_DIR and the XDG variables are unset — so the directory is
// resolved from uv itself, keeping the historical default as the fallback for
// uv builds without `uv tool dir --bin`. Without this repair the tool is
// installed but the download shell can neither run its CLI nor import the
// module from the system python3 (wb307).
const uvToolBinPathExport = `_hf_uv_tool_bin=$(uv tool dir --bin 2>/dev/null) || _hf_uv_tool_bin=; export PATH="${_hf_uv_tool_bin:-$HOME/.local/bin}:$PATH"`

// HFDownloadSetupShellFunc returns the shell functions that guarantee a
// usable huggingface-hub before hf_download runs, shared by the cloud
// bootstrap script and the agent's input prewarm:
//
//   - _hf_download_route_reachable reports whether one of the three download
//     routes below is usable from the current shell;
//   - ensure_hf_download_tool installs huggingface-hub only when no route is
//     reachable, and afterwards verifies the install actually landed in a
//     reachable environment: `uv tool install` is idempotent, but its
//     executables land in uv's tool bin directory, which is not necessarily
//     on PATH, and the isolated tool environment is never importable from the
//     system python3 (wb307). An install that leaves no usable route is a
//     hard failure — the download that follows would otherwise die in
//     ModuleNotFoundError;
//   - hf_validate_token pings /whoami once when HF_TOKEN is set.
//     huggingface-hub v1.x surfaces 401/403 on token-bearing requests as a
//     misleading "not found" error per model; this gives an honest single
//     diagnostic and drops a bad token so anonymous downloads of public
//     models can still succeed.
func HFDownloadSetupShellFunc() string {
	return `_hf_download_route_reachable() {
  command -v hf >/dev/null 2>&1 && return 0
  command -v huggingface-cli >/dev/null 2>&1 && return 0
  command -v python3 >/dev/null 2>&1 && python3 -c 'import huggingface_hub' >/dev/null 2>&1
}

ensure_hf_download_tool() {
  if _hf_download_route_reachable; then
    return 0
  fi
  if command -v uv >/dev/null 2>&1; then
    uv tool install 'huggingface-hub[hf_xet]' >/dev/null
    ` + uvToolBinPathExport + `
  elif command -v python3 >/dev/null 2>&1; then
    python3 -m pip install --quiet 'huggingface-hub[hf_xet]'
  else
    echo 'no uv or python3 available to install huggingface-hub' >&2
    return 127
  fi
  if ! _hf_download_route_reachable; then
    echo 'weft: huggingface-hub is installed but unreachable from this shell: neither hf nor huggingface-cli is on PATH and python3 cannot import huggingface_hub; PATH='"$PATH" >&2
    return 1
  fi
}

hf_validate_token() {
  if [ -z "${HF_TOKEN:-}" ]; then
    return 0
  fi
  export HF_DEBUG=1
  local _ok=0
  if command -v hf >/dev/null 2>&1; then
    if hf auth whoami >/dev/null 2>&1; then _ok=1; fi
  elif command -v huggingface-cli >/dev/null 2>&1; then
    if huggingface-cli whoami >/dev/null 2>&1; then _ok=1; fi
  else
    return 0
  fi
  if [ "$_ok" -ne 1 ]; then
    echo 'weft: HF_TOKEN is set but rejected by the Hub — check expiry/scope. Unsetting HF_TOKEN and retrying anonymously.' >&2
    unset HF_TOKEN HUGGING_FACE_HUB_TOKEN HF_HUB_TOKEN
  fi
}
`
}
