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
	b.WriteString("}\n")
	return b.String()
}

// singleQuoted always quotes: the patterns are globs, which an unquoted word
// would let the shell expand against the working directory.
func singleQuoted(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
