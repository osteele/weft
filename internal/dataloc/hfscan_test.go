package dataloc

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestScanHFCacheDetailedContext_CarriesUnreadableEntry guards the regression
// where an "unreadable"-but-present cached model was dropped from the entry set,
// so its last_seen was never refreshed and the subsequent prune deleted the row —
// forcing a future job to re-download a multi-GB model. An unreadable directory
// is "unknown" (bytes on disk, permission blocked the scan), not "absent": it
// must survive the prune. Confirmed-malformed entries (no-snapshots/nested) are
// still dropped — the scan looked inside and determined they are not usable.
func TestScanHFCacheDetailedContext_CarriesUnreadableEntry(t *testing.T) {
	orig := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = orig })
	hostCommandRunner = func(_ context.Context, _ string, _ string) (string, string, error) {
		out := "1000\tok\t/home/u/.cache/huggingface/hub/models--org--good\n" +
			"0\tunreadable\t/home/u/.cache/huggingface/hub/models--org--locked\n" +
			"0\tno-snapshots\t/home/u/.cache/huggingface/hub/models--org--broken\n"
		return out, "", nil
	}
	entries, err := ScanHFCacheDetailedContext(context.Background(), "host-x")
	if err != nil {
		t.Fatalf("ScanHFCacheDetailedContext: %v", err)
	}
	got := map[string]bool{}
	for _, e := range entries {
		got[e.Asset.ID] = true
	}
	if !got["org/good"] {
		t.Errorf("readable model missing from entries")
	}
	if !got["org/locked"] {
		t.Errorf("unreadable model was dropped; its row would be pruned and the model re-downloaded")
	}
	if got["org/broken"] {
		t.Errorf("malformed (no-snapshots) model should be dropped so its stale row can be pruned")
	}
}

// TestScanHFCacheDetailedContext_BaseDirUnavailableMapsToSentinelError verifies
// the scan surfaces a distinguishable error (not empty success) when the HF cache
// base directory is missing/unreadable, so callers skip pruning.
func TestScanHFCacheDetailedContext_BaseDirUnavailableMapsToSentinelError(t *testing.T) {
	orig := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = orig })
	hostCommandRunner = func(_ context.Context, _ string, _ string) (string, string, error) {
		return "", scanBaseDirSentinel + " /home/u/.cache/huggingface/hub", fmt.Errorf("exit status 3")
	}
	if _, err := ScanHFCacheDetailedContext(context.Background(), "host-x"); !errors.Is(err, ErrScanBaseDirUnavailable) {
		t.Fatalf("err = %v, want ErrScanBaseDirUnavailable", err)
	}
}

// TestHFCacheScanCommand_MissingBaseDirIsError checks the shell script itself:
// a missing base dir must exit non-zero with the sentinel rather than exit 0 with
// empty output (which would look like "no models present").
func TestHFCacheScanCommand_MissingBaseDirIsError(t *testing.T) {
	missing := filepath.Join(t.TempDir(), "does-not-exist")
	cmd := exec.Command("sh", "-c", hfCacheScanCommand())
	cmd.Env = append(os.Environ(), "HF_HUB_CACHE="+missing)
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Fatalf("expected non-zero exit for missing HF cache base dir; output=%q", out)
	}
	if !strings.Contains(string(out), scanBaseDirSentinel) {
		t.Fatalf("output = %q, want base-dir sentinel %q", out, scanBaseDirSentinel)
	}
}

func TestParseHFDirName(t *testing.T) {
	tests := []struct {
		name   string
		want   DataAsset
		wantOK bool
	}{
		{"models--meta-llama--Llama-3-8B", DataAsset{AssetHFModel, "meta-llama/Llama-3-8B"}, true},
		{"models--bert-base-uncased", DataAsset{AssetHFModel, "bert-base-uncased"}, true},
		{"models--google--gemma-2b", DataAsset{AssetHFModel, "google/gemma-2b"}, true},
		{"datasets--wikitext", DataAsset{AssetHFDataset, "wikitext"}, true},
		{"datasets--allenai--c4", DataAsset{AssetHFDataset, "allenai/c4"}, true},
		{"datasets--HuggingFaceFW--fineweb", DataAsset{AssetHFDataset, "HuggingFaceFW/fineweb"}, true},
		// Invalid
		{"snapshots", DataAsset{}, false},
		{"", DataAsset{}, false},
		{"refs", DataAsset{}, false},
		{".locks", DataAsset{}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := ParseHFDirName(tt.name)
			if ok != tt.wantOK {
				t.Errorf("ParseHFDirName(%q) ok = %v, want %v", tt.name, ok, tt.wantOK)
				return
			}
			if ok && (got.Kind != tt.want.Kind || got.ID != tt.want.ID) {
				t.Errorf("ParseHFDirName(%q) = %v, want %v", tt.name, got, tt.want)
			}
		})
	}
}

// TestHFCacheScanCommand_ClassifiesUnreadableEntry is a regression test for the
// cool30 failure where a shared NAS HF cache entry owned by another user
// (root:root, mode 770, created by a root-context container download) was
// misreported as "no-snapshots". The scanner needs search permission on the
// entry dir to stat snapshots/; without it, the snapshot is invisible and the
// entry must be classified "unreadable", not "no-snapshots".
func TestHFCacheScanCommand_ClassifiesUnreadableEntry(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("running as root bypasses permission bits")
	}
	hub := filepath.Join(t.TempDir(), "hub")

	// A normal, readable entry (control) and one the user cannot search into.
	for _, name := range []string{"datasets--readable--ok", "datasets--locked--ent"} {
		snap := filepath.Join(hub, name, "snapshots", "rev")
		if err := os.MkdirAll(snap, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(snap, "README.md"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	locked := filepath.Join(hub, "datasets--locked--ent")
	if err := os.Chmod(locked, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(locked, 0o755) }) // restore so TempDir cleanup can recurse

	cmd := exec.Command("sh", "-c", hfCacheScanCommand())
	// HF_HUB_CACHE wins over HF_HOME/$HOME in ResolveHFCacheDirShellVar.
	cmd.Env = append(os.Environ(), "HF_HUB_CACHE="+hub)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("scan command failed: %v", err)
	}
	byID := map[string]string{}
	for _, r := range parseHFCacheDetailedOutput(string(out)) {
		byID[r.Asset.ID] = r.Status
	}
	if got := byID["readable/ok"]; got != "ok" {
		t.Errorf("readable entry status = %q, want ok", got)
	}
	if got := byID["locked/ent"]; got != "unreadable" {
		t.Errorf("unreadable entry status = %q, want unreadable", got)
	}
}

func TestHFCacheScanCommand_AllowsValidEntryWithNestedDebris(t *testing.T) {
	hub := filepath.Join(t.TempDir(), "hub")
	entry := filepath.Join(hub, "models--meta-llama--Llama-3.2-3B")
	for _, dir := range []string{
		filepath.Join(entry, "snapshots", "rev"),
		filepath.Join(entry, "blobs"),
		filepath.Join(entry, "models--meta-llama--Llama-3.2-3B", "snapshots", "rev"),
		filepath.Join(entry, "models--meta-llama--Llama-3.2-3B", "blobs"),
	} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.WriteFile(filepath.Join(entry, "blobs", "top"), []byte("top"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(entry, "models--meta-llama--Llama-3.2-3B", "blobs", "nested.incomplete"), []byte("partial"), 0o644); err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command("sh", "-c", hfCacheScanCommand())
	cmd.Env = append(os.Environ(), "HF_HUB_CACHE="+hub)
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("scan command failed: %v", err)
	}
	results := parseHFCacheDetailedOutput(string(out))
	if len(results) != 1 {
		t.Fatalf("got %d results, want 1: %s", len(results), out)
	}
	if got := results[0].Status; got != "ok" {
		t.Fatalf("status = %q, want ok for valid top-level cache with stale nested debris; output:\n%s", got, out)
	}
}

func TestHfDirToID(t *testing.T) {
	tests := []struct {
		dir  string
		want string
	}{
		{"meta-llama--Llama-3-8B", "meta-llama/Llama-3-8B"},
		{"bert-base-uncased", "bert-base-uncased"},
		{"google--gemma-2b", "google/gemma-2b"},
		{"wikitext", "wikitext"},
	}
	for _, tt := range tests {
		t.Run(tt.dir, func(t *testing.T) {
			got := hfDirToID(tt.dir)
			if got != tt.want {
				t.Errorf("hfDirToID(%q) = %q, want %q", tt.dir, got, tt.want)
			}
		})
	}
}

func TestParseHFCacheDetailedOutput(t *testing.T) {
	output := "16284561408\tok\t/home/user/.cache/huggingface/hub/models--meta-llama--Llama-3-8B\n" +
		"5500000000\tincomplete\t/home/user/.cache/huggingface/hub/models--EleutherAI--pythia-1.4b\n" +
		"30000000000\tnested\t/home/user/.cache/huggingface/hub/models--EleutherAI--pythia-410m\n" +
		"0\tno-snapshots\t/home/user/.cache/huggingface/hub/models--broken\n" +
		"123\tnested,incomplete\t/home/user/.cache/huggingface/hub/datasets--bad\n" +
		"1048576000\tok\t/home/user/.cache/huggingface/hub/datasets--wikitext\n"

	results := parseHFCacheDetailedOutput(output)
	if len(results) != 6 {
		t.Fatalf("got %d results, want 6", len(results))
	}

	cases := []struct {
		i      int
		kind   AssetKind
		id     string
		size   int64
		status string
	}{
		{0, AssetHFModel, "meta-llama/Llama-3-8B", 16284561408, "ok"},
		{1, AssetHFModel, "EleutherAI/pythia-1.4b", 5500000000, "incomplete"},
		{2, AssetHFModel, "EleutherAI/pythia-410m", 30000000000, "nested"},
		{3, AssetHFModel, "broken", 0, "no-snapshots"},
		{4, AssetHFDataset, "bad", 123, "nested,incomplete"},
		{5, AssetHFDataset, "wikitext", 1048576000, "ok"},
	}
	for _, c := range cases {
		r := results[c.i]
		if r.Asset.Kind != c.kind || r.Asset.ID != c.id {
			t.Errorf("result[%d] asset: got %v, want %s/%s", c.i, r.Asset, c.kind, c.id)
		}
		if r.SizeBytes != c.size {
			t.Errorf("result[%d] size: got %d, want %d", c.i, r.SizeBytes, c.size)
		}
		if r.Status != c.status {
			t.Errorf("result[%d] status: got %q, want %q", c.i, r.Status, c.status)
		}
	}
}

func TestParseHFCacheDetailedOutput_Empty(t *testing.T) {
	if got := parseHFCacheDetailedOutput(""); len(got) != 0 {
		t.Errorf("expected empty, got %d", len(got))
	}
}

func TestParseHFCacheDetailedOutput_SkipsBlankAndMalformedLines(t *testing.T) {
	output := "\n" +
		"\r\n" +
		"   \n" +
		"not enough columns\n" +
		"123\tok\n" + // only 2 fields
		"123\tok\t/home/user/.cache/huggingface/hub/snapshots\n" + // not an HF dir
		"42\tok\t/home/user/.cache/huggingface/hub/models--keep-me\n"

	results := parseHFCacheDetailedOutput(output)
	if len(results) != 1 {
		t.Fatalf("got %d results, want 1", len(results))
	}
	if results[0].Asset.ID != "keep-me" {
		t.Errorf("got %q, want keep-me", results[0].Asset.ID)
	}
}

func TestFileOnlyCacheRequiresSuccessfulWholeRepositoryDownload(t *testing.T) {
	cache := t.TempDir()
	t.Setenv("HF_HUB_CACHE", cache)
	repo := filepath.Join(cache, "models--org--selected")
	if err := os.MkdirAll(filepath.Join(repo, "snapshots", "rev"), 0o755); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(repo, hfFileOnlyMarker)
	if err := os.WriteFile(marker, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(repo, "snapshots", "rev", "config.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	original := hostCommandRunner
	t.Cleanup(func() { hostCommandRunner = original })
	hostCommandRunner = func(ctx context.Context, _ string, command string) (string, string, error) {
		output, err := exec.CommandContext(ctx, "sh", "-c", command).CombinedOutput()
		return string(output), "", err
	}
	checkReady := func(want bool) {
		t.Helper()
		entries, err := ScanHFCacheDetailedContext(t.Context(), "host-alpha")
		if err != nil {
			t.Fatal(err)
		}
		if want {
			if len(entries) != 1 || entries[0].Asset.Ref() != "hf:org/selected" {
				t.Fatalf("whole-repository readiness = %v, want hf:org/selected", entries)
			}
		} else if len(entries) != 0 {
			t.Fatalf("selected file certified whole-repository readiness: %v", entries)
		}
	}
	checkReady(false)
	bin := t.TempDir()
	if err := os.WriteFile(filepath.Join(bin, "hf"), []byte("#!/bin/sh\nexit \"${WEFT_TEST_HF_EXIT:-0}\"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	download := func(exitCode string) error {
		cmd := exec.CommandContext(t.Context(), "sh", "-c", HFDownloadShellFunc()+"hf_download model org/selected")
		cmd.Env = append(os.Environ(), "PATH="+bin+":"+os.Getenv("PATH"), "WEFT_TEST_HF_EXIT="+exitCode)
		output, err := cmd.CombinedOutput()
		if err != nil {
			t.Logf("whole-repository downloader: %s", output)
		}
		return err
	}
	if err := download("17"); err == nil {
		t.Fatal("failed repository downloader reported success")
	}
	if _, err := os.Stat(marker); err != nil {
		t.Fatalf("failed repository download lost scope marker: %v", err)
	}
	checkReady(false)
	if err := download("0"); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("successful repository download retained scope marker: %v", err)
	}
	checkReady(true)
}
