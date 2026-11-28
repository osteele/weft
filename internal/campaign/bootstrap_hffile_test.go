package campaign

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
)

const (
	testHFFileCampaignRepo     = "google/gemma-scope-9b-it-res"
	testHFFileCampaignRevision = "e86af97a5b6fbbccca28ab654f2fda1b0768f770"
)

// hfFileOnlyMarkerName mirrors the dataloc scope marker constant. The dataloc
// tests cover the constant itself and the scan mapping; the bootstrap tests
// assert the marker state the readiness scan keys on.
const hfFileOnlyMarkerName = ".weft-hf-file-only"

const (
	testWriteHFRepo    = "org/selected"
	testWriteHFFullRev = "1111111111111111111111111111111111111111"
	testWriteHFFileRev = "2222222222222222222222222222222222222222"
)

func TestCollectHFFiles(t *testing.T) {
	layer9 := testHFFileCampaignRepo + "@" + testHFFileCampaignRevision + "/layer_9/width_16k/params.npz"
	layer20 := testHFFileCampaignRepo + "@" + testHFFileCampaignRevision + "/layer_20/width_16k/params.npz"
	groups := []InstanceGroup{{
		Jobs: []*db.Job{
			{Inputs: []string{"hf-file:" + layer9, "hf-file:" + layer20, "hf:org/model", "checkpoint:x"}},
			// The same pinned file with uppercase revision hex canonicalizes to one entry.
			{Inputs: []string{"hf-file:" + testHFFileCampaignRepo + "@" + strings.ToUpper(testHFFileCampaignRevision) + "/layer_9/width_16k/params.npz"}},
		},
	}}
	files := collectHFFiles(groups)
	if len(files) != 2 {
		t.Fatalf("collectHFFiles = %v, want the two distinct pinned files", files)
	}
	if files[0] != layer9 {
		t.Fatalf("first file = %q, want the canonical ID %q", files[0], layer9)
	}
	if collectHFFiles(nil) != nil {
		t.Fatal("no groups must yield no files")
	}
}

// ===========================================================================
// writeHFDownloads execution regressions.
//
// These run the actual generated script fragment — the real
// writeHFDownloadHelpers (ensure_hf_download_tool, hf_validate_token,
// hf_download, hf_file_download) and the real stage-marker sequence — under
// bash against a local fixture HF cache, and assert the resulting filesystem
// bytes. Only the external boundaries are faked: the `hf` CLI is a stub that
// materializes the snapshot layout `hf download` leaves behind, and the
// huggingface_hub Python package behind hf_file_download is a stub module on
// PYTHONPATH mirroring hf_hub_download's blob/symlink cache layout. No Weft
// code is faked.
// ===========================================================================

// envWithOverrides returns os.Environ() with the given KEY=VALUE entries
// replacing any inherited duplicates, so a host PYTHONPATH or HF_HUB_CACHE
// cannot leak into the harness.
func envWithOverrides(overrides ...string) []string {
	drop := make(map[string]bool, len(overrides))
	for _, kv := range overrides {
		drop[strings.SplitN(kv, "=", 2)[0]] = true
	}
	env := make([]string, 0, len(os.Environ())+len(overrides))
	for _, kv := range os.Environ() {
		if !drop[strings.SplitN(kv, "=", 2)[0]] {
			env = append(env, kv)
		}
	}
	return append(env, overrides...)
}

// testBootstrapHFCLIStub is the `hf` CLI stand-in for the executable
// bootstrap sections: a whole-repository download materializes the snapshot
// layout `hf download` leaves behind and records its invocation.
const testBootstrapHFCLIStub = `#!/bin/sh
set -e
for _a in "$@"; do printf '%s ' "$_a" >> "$WEFT_TEST_HF_LOG"; done
printf '\n' >> "$WEFT_TEST_HF_LOG"
[ $# -ge 2 ] || { echo 'stub hf: expected download REPO_ID' >&2; exit 64; }
_cache=${HF_HUB_CACHE:?HF_HUB_CACHE must be set}
_repo_id=$2
_repo=$_cache/models--${_repo_id%%/*}--${_repo_id##*/}
_rev=${WEFT_TEST_REPO_REV:?WEFT_TEST_REPO_REV must be set}
mkdir -p "$_repo/blobs" "$_repo/snapshots/$_rev" "$_repo/refs"
printf '%s\n' "$_rev" > "$_repo/refs/main"
_blob=$_repo/blobs/$_rev-config.json
printf 'whole-repo config for %s at %s\n' "$_repo_id" "$_rev" > "$_blob"
ln -sf "$_blob" "$_repo/snapshots/$_rev/config.json"
_blob=$_repo/blobs/$_rev-model.safetensors
printf 'whole-repo weights for %s at %s\n' "$_repo_id" "$_rev" > "$_blob"
ln -sf "$_blob" "$_repo/snapshots/$_rev/model.safetensors"
`

// writeBootstrapHFStubHub writes the two external-boundary stand-ins: the `hf`
// CLI stub (whole-repository download) and the huggingface_hub stub module
// (exact-file download), and returns the stub bin dir and PYTHONPATH dir.
func writeBootstrapHFStubHub(t *testing.T) (bin, pythonpath string) {
	t.Helper()
	dir := t.TempDir()
	bin = filepath.Join(dir, "bin")
	if err := os.MkdirAll(bin, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(bin, "hf"), []byte(testBootstrapHFCLIStub), 0o755); err != nil {
		t.Fatal(err)
	}
	pkg := filepath.Join(dir, "pyfakes", "huggingface_hub")
	if err := os.MkdirAll(pkg, 0o755); err != nil {
		t.Fatal(err)
	}
	constants := `import os


def _hub_cache():
    if os.environ.get("HF_HUB_CACHE"):
        return os.path.expanduser(os.environ["HF_HUB_CACHE"])
    if os.environ.get("HF_HOME"):
        return os.path.join(os.path.expanduser(os.environ["HF_HOME"]), "hub")
    return os.path.join(os.path.expanduser("~"), ".cache", "huggingface", "hub")


HF_HUB_CACHE = _hub_cache()
`
	download := `import hashlib
import os

from .constants import HF_HUB_CACHE


def hf_hub_download(repo_id=None, filename=None, revision=None, **kwargs):
    if not repo_id or not filename or not revision:
        raise ValueError("repo_id, filename and revision are required")
    repo_dir = os.path.join(HF_HUB_CACHE, "models--" + repo_id.replace("/", "--"))
    blob_dir = os.path.join(repo_dir, "blobs")
    snap_dir = os.path.join(repo_dir, "snapshots", revision)
    os.makedirs(blob_dir, exist_ok=True)
    os.makedirs(os.path.dirname(os.path.join(snap_dir, filename)), exist_ok=True)
    payload = ("stub-hub:%s@%s/%s\n" % (repo_id, revision, filename)).encode()
    blob = os.path.join(blob_dir, hashlib.sha256(payload).hexdigest())
    if not os.path.exists(blob):
        with open(blob, "wb") as handle:
            handle.write(payload)
    target = os.path.join(snap_dir, filename)
    if os.path.lexists(target):
        os.remove(target)
    os.symlink(blob, target)
    return target
`
	if err := os.WriteFile(filepath.Join(pkg, "constants.py"), []byte(constants), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(pkg, "__init__.py"), []byte(download), 0o644); err != nil {
		t.Fatal(err)
	}
	return bin, filepath.Dir(pkg)
}

// runWriteHFDownloads executes the actual writeHFDownloads output (plus its
// real helper functions) under bash with a recorded stage-marker stub, and
// returns the fixture hub dir, the script output, and the stage markers in
// order.
func runWriteHFDownloads(t *testing.T, models, datasets, files []string) (hub, output string, stages []string) {
	t.Helper()
	for _, tool := range []string{"bash", "python3"} {
		if _, err := exec.LookPath(tool); err != nil {
			t.Skipf("%s is required to execute the generated bootstrap section", tool)
		}
	}
	dir := t.TempDir()
	hub = filepath.Join(dir, "hub")
	if err := os.MkdirAll(hub, 0o755); err != nil {
		t.Fatal(err)
	}
	bin, pythonpath := writeBootstrapHFStubHub(t)
	stagesPath := filepath.Join(dir, "stages")
	hfLog := filepath.Join(dir, "hf-invocations")

	var b strings.Builder
	b.WriteString("set -e\n")
	b.WriteString("_weft_mark_stage() { printf '%s\\n' \"$2\" >> \"$WEFT_TEST_STAGES\"; }\n")
	writeHFDownloadHelpers(&b)
	writeHFDownloads(&b, models, datasets, files, 1)

	cmd := exec.Command("bash", "-c", b.String())
	cmd.Env = envWithOverrides(
		"HOME="+dir,
		"PATH="+bin+":"+os.Getenv("PATH"),
		"HF_HUB_CACHE="+hub,
		"HF_HOME="+hub,
		"PYTHONPATH="+pythonpath,
		"HF_TOKEN=",
		"WEFT_TEST_STAGES="+stagesPath,
		"WEFT_TEST_HF_LOG="+hfLog,
		"WEFT_TEST_REPO_REV="+testWriteHFFullRev,
	)
	out, err := cmd.CombinedOutput()
	output = string(out)
	if err != nil {
		t.Fatalf("generated bootstrap HF download section failed: %v\n%s", err, out)
	}
	data, err := os.ReadFile(stagesPath)
	if err != nil {
		t.Fatalf("read stage markers: %v\nscript output:\n%s", err, output)
	}
	for _, line := range strings.Split(strings.TrimSpace(string(data)), "\n") {
		if line != "" {
			stages = append(stages, line)
		}
	}
	return hub, output, stages
}

// TestWriteHFDownloads_MixedRepoAndFile_PreservesWholeRepositoryReadiness
// executes the actual mixed-input bootstrap section (whole repo first, exact
// file last, as writeHFDownloads emits them) and asserts the resulting cache
// bytes: the whole-repository snapshot survives, the pinned file lands at its
// pinned revision, and — the defect — file staging must not re-add the
// file-only scope marker, which would demote the staged repository to
// file-only and end the bootstrap with wrong broad readiness.
func TestWriteHFDownloads_MixedRepoAndFile_PreservesWholeRepositoryReadiness(t *testing.T) {
	fileID := testWriteHFRepo + "@" + testWriteHFFileRev + "/config.json"
	hub, output, stages := runWriteHFDownloads(t, []string{testWriteHFRepo}, nil, []string{fileID})

	// Whole repositories stage first, exact files last, each observed by a
	// stage marker.
	wantStages := []string{
		"hf_tool_installing",
		"hf_tool_installed",
		"downloading_hf:0/2",
		"downloading_hf:1/2", // whole repository
		"downloading_hf:2/2", // exact pinned file
	}
	if !reflect.DeepEqual(stages, wantStages) {
		t.Fatalf("stage markers = %v, want %v\nscript output:\n%s", stages, wantStages, output)
	}
	if !strings.Contains(output, "Downloading HF model: "+testWriteHFRepo) {
		t.Fatalf("whole-repository download never ran; output:\n%s", output)
	}

	repoDir := filepath.Join(hub, "models--org--selected")
	// The whole-repository snapshot materialized and survived file staging.
	got, err := os.ReadFile(filepath.Join(repoDir, "snapshots", testWriteHFFullRev, "config.json"))
	if err != nil || string(got) != "whole-repo config for "+testWriteHFRepo+" at "+testWriteHFFullRev+"\n" {
		t.Fatalf("whole-repo config.json = (%q, %v)", got, err)
	}
	got, err = os.ReadFile(filepath.Join(repoDir, "snapshots", testWriteHFFullRev, "model.safetensors"))
	if err != nil || string(got) != "whole-repo weights for "+testWriteHFRepo+" at "+testWriteHFFullRev+"\n" {
		t.Fatalf("whole-repo model.safetensors = (%q, %v)", got, err)
	}
	if refs, err := os.ReadFile(filepath.Join(repoDir, "refs", "main")); err != nil || string(refs) != testWriteHFFullRev+"\n" {
		t.Fatalf("refs/main = (%q, %v), want the resolved revision", refs, err)
	}
	// The exact pinned file landed at its pinned revision with exact bytes.
	filePath := filepath.Join(repoDir, "snapshots", testWriteHFFileRev, "config.json")
	got, err = os.ReadFile(filePath)
	if err != nil || string(got) != "stub-hub:"+testWriteHFRepo+"@"+testWriteHFFileRev+"/config.json\n" {
		t.Fatalf("pinned file = (%q, %v)", got, err)
	}
	if !strings.Contains(output, "staged: "+filePath) {
		t.Fatalf("bootstrap did not report the staged pinned path %q; output:\n%s", filePath, output)
	}
	// The decisive assertion: the file-only scope marker must be absent, or
	// the scan reports the whole repository as file-only (not ready).
	if _, err := os.Lstat(filepath.Join(repoDir, hfFileOnlyMarkerName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("mixed hf: + hf-file: bootstrap left the file-only scope marker; whole-repository readiness is poisoned: %v", err)
	}
}

// TestWriteHFDownloads_FileOnlyInputs_StayFileOnly executes the actual
// file-only bootstrap section into a fresh cache: the pinned file must be
// staged, and the fresh repo entry must carry the file-only scope marker — a
// fresh exact-file cache is never evidence of whole-repository readiness, and
// only a successful whole-repository hf_download removes that marker.
func TestWriteHFDownloads_FileOnlyInputs_StayFileOnly(t *testing.T) {
	fileID := testWriteHFRepo + "@" + testWriteHFFileRev + "/adapter.safetensors"
	hub, output, stages := runWriteHFDownloads(t, nil, nil, []string{fileID})

	wantStages := []string{
		"hf_tool_installing",
		"hf_tool_installed",
		"downloading_hf:0/1",
		"downloading_hf:1/1",
	}
	if !reflect.DeepEqual(stages, wantStages) {
		t.Fatalf("stage markers = %v, want %v\nscript output:\n%s", stages, wantStages, output)
	}
	if strings.Contains(output, "Downloading HF model") {
		t.Fatalf("file-only inputs must not stage a whole repository; output:\n%s", output)
	}

	repoDir := filepath.Join(hub, "models--org--selected")
	got, err := os.ReadFile(filepath.Join(repoDir, "snapshots", testWriteHFFileRev, "adapter.safetensors"))
	if err != nil || string(got) != "stub-hub:"+testWriteHFRepo+"@"+testWriteHFFileRev+"/adapter.safetensors\n" {
		t.Fatalf("pinned file = (%q, %v)", got, err)
	}
	if _, err := os.Stat(filepath.Join(repoDir, hfFileOnlyMarkerName)); err != nil {
		t.Fatalf("fresh exact-file staging lost the file-only scope marker: %v", err)
	}
}
