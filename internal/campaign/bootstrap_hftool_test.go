package campaign

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

// ===========================================================================
// wb307 bootstrap regressions: the bootstrap's HF section must download
// through the same dependency environment it installs into. These tests
// execute the actual writeHFDownloadHelpers + writeHFDownloads output under
// bash against genuinely disjoint boundaries: a fake uv whose
// huggingface-hub tool environment lives in a non-default bin directory that
// is never on PATH, and a system python3 that cannot import huggingface_hub.
// Only the external boundaries are faked; assertions are on the exit code,
// the stage markers, and the cache bytes the download leaves behind.
// ===========================================================================

// writeUVToolBoundaries builds the disjoint wb307 boundaries and pre-installs
// the `hf` CLI stub into the tool environment, mirroring a prior
// `uv tool install huggingface-hub`. Returns the stub bin dir (placed first
// on PATH), the tool bin dir (never on PATH), and the hub dir.
func writeUVToolBoundaries(t *testing.T, realPython string) (stubBin, toolBin, hub string) {
	t.Helper()
	dir := t.TempDir()
	stubBin = filepath.Join(dir, "stubbin")
	toolBin = filepath.Join(dir, "uv", "tool-bin")
	hub = filepath.Join(dir, "hub")
	for _, d := range []string{stubBin, toolBin, hub} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	// System interpreter without huggingface_hub: the import probe and the
	// snapshot_download fallback fail exactly as on the reported image;
	// every other invocation is the real interpreter.
	pythonShim := "#!/bin/sh\n" +
		"if [ \"$1\" = -c ] && [ \"$2\" = \"import huggingface_hub\" ]; then\n" +
		"  echo \"ModuleNotFoundError: No module named 'huggingface_hub'\" >&2\n" +
		"  exit 1\n" +
		"fi\n" +
		"exec " + realPython + " \"$@\"\n"
	if err := os.WriteFile(filepath.Join(stubBin, "python3"), []byte(pythonShim), 0o755); err != nil {
		t.Fatal(err)
	}
	uvStub := "#!/bin/sh\ncase \"$1 $2\" in\n" +
		"  \"tool install\") echo '`huggingface-hub[hf-xet]` is already installed' >&2; exit 0 ;;\n" +
		"  \"tool dir\") printf '%s\\n' \"" + toolBin + "\" ;;\n" +
		"  *) exit 64 ;;\nesac\n"
	if err := os.WriteFile(filepath.Join(stubBin, "uv"), []byte(uvStub), 0o755); err != nil {
		t.Fatal(err)
	}
	// huggingface-hub is already installed into the tool environment, whose
	// executables the generated PATH does not contain up front (wb307).
	if err := os.WriteFile(filepath.Join(toolBin, "hf"), []byte(testBootstrapHFCLIStub), 0o755); err != nil {
		t.Fatal(err)
	}
	return stubBin, toolBin, hub
}

// TestWriteHFDownloads_AlreadyInstalledUVToolEnvIsUsed executes the actual
// bootstrap HF section on the wb307 boundary state: the tool environment is
// installed but isolated from PATH and the system python3 cannot import
// huggingface_hub. The section must still stage the whole repository, with
// the same stage markers as a healthy bootstrap.
func TestWriteHFDownloads_AlreadyInstalledUVToolEnvIsUsed(t *testing.T) {
	for _, tool := range []string{"bash", "python3"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is required to execute the generated bootstrap section", tool)
		}
	}
	realPython, err := exec.LookPath("python3")
	if err != nil {
		t.Fatal(err)
	}
	stubBin, _, hub := writeUVToolBoundaries(t, realPython)
	dir := filepath.Dir(stubBin)
	stagesPath := filepath.Join(dir, "stages")
	hfLog := filepath.Join(dir, "hf-invocations")

	var b strings.Builder
	b.WriteString("set -e\n")
	b.WriteString("_weft_mark_stage() { printf '%s\\n' \"$2\" >> \"$WEFT_TEST_STAGES\"; }\n")
	writeHFDownloadHelpers(&b)
	writeHFDownloads(&b, []string{testWriteHFRepo}, nil, nil, 1)

	cmd := exec.Command("bash", "-c", b.String())
	cmd.Env = envWithOverrides(
		"HOME="+dir,
		"PATH="+stubBin+":/usr/bin:/bin",
		"HF_HUB_CACHE="+hub,
		"HF_HOME="+hub,
		"PYTHONPATH=",
		"HF_TOKEN=",
		"WEFT_TEST_STAGES="+stagesPath,
		"WEFT_TEST_HF_LOG="+hfLog,
		"WEFT_TEST_REPO_REV="+testWriteHFFullRev,
	)
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("bootstrap HF section failed with the tool environment isolated from PATH (wb307): %v\n%s", err, out)
	}
	data, err := os.ReadFile(stagesPath)
	if err != nil {
		t.Fatalf("read stage markers: %v\nscript output:\n%s", err, out)
	}
	var stages []string
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line != "" {
			stages = append(stages, line)
		}
	}
	wantStages := []string{
		"hf_tool_installing",
		"hf_tool_installed",
		"downloading_hf:0/1",
		"downloading_hf:1/1",
	}
	if !reflect.DeepEqual(stages, wantStages) {
		t.Fatalf("stage markers = %v, want %v\nscript output:\n%s", stages, wantStages, out)
	}
	repoDir := filepath.Join(hub, "models--org--selected")
	got, err := os.ReadFile(filepath.Join(repoDir, "snapshots", testWriteHFFullRev, "config.json"))
	if err != nil || string(got) != "whole-repo config for "+testWriteHFRepo+" at "+testWriteHFFullRev+"\n" {
		t.Fatalf("staged config.json = (%q, %v)", got, err)
	}
	got, err = os.ReadFile(filepath.Join(repoDir, "snapshots", testWriteHFFullRev, "model.safetensors"))
	if err != nil || string(got) != "whole-repo weights for "+testWriteHFRepo+" at "+testWriteHFFullRev+"\n" {
		t.Fatalf("staged model.safetensors = (%q, %v)", got, err)
	}
	if refs, err := os.ReadFile(filepath.Join(repoDir, "refs", "main")); err != nil || string(refs) != testWriteHFFullRev+"\n" {
		t.Fatalf("refs/main = (%q, %v), want the resolved revision", refs, err)
	}
	// Nothing may stage the file-only scope marker on this path: a whole-
	// repository download is broad readiness evidence.
	if _, err := os.Lstat(filepath.Join(repoDir, hfFileOnlyMarkerName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("isolated-tool bootstrap left the file-only scope marker: %v", err)
	}
}
