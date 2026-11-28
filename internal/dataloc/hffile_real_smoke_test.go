package dataloc

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestHFFileRealHubSmoke is an opt-in qualification for the real Hub API and
// hf_hub_download path. It uses a tiny public config file, pinned to a full
// commit, and keeps all downloaded bytes in a test-owned HF cache.
func TestHFFileRealHubSmoke(t *testing.T) {
	if os.Getenv("WEFT_HF_FILE_SMOKE") != "1" {
		t.Skip("set WEFT_HF_FILE_SMOKE=1 for the bounded public-Hub smoke")
	}
	const (
		repo     = "sshleifer/tiny-gpt2"
		revision = "5f91d94bd9cd7190a9f3216ff93cd1dd95f2c7be"
		name     = "config.json"
	)
	hfHome, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Setenv("HOME", hfHome)
	t.Setenv("HF_HOME", hfHome)
	t.Setenv("HF_HUB_CACHE", filepath.Join(hfHome, "hub"))
	t.Setenv("HF_XET_CACHE", filepath.Join(hfHome, "xet"))
	t.Setenv("PYTHONUSERBASE", filepath.Join(hfHome, "python-user"))
	t.Setenv("PIP_CACHE_DIR", filepath.Join(hfHome, "pip-cache"))
	ref, err := ParseHFFileRef(repo + "@" + revision + "/" + name)
	if err != nil {
		t.Fatal(err)
	}
	size, err := FetchHFFileSize(context.Background(), ref)
	if err != nil {
		t.Fatalf("fetch pinned file size: %v", err)
	}
	if size <= 0 || size > 1<<20 {
		t.Fatalf("public smoke file size = %d bytes; want 1..1048576", size)
	}
	ClearHFModelSizeCache()
	cacheFile := filepath.Join(hfHome, ".cache", "weft", "hf-file-sizes.json")
	if _, err := os.Stat(cacheFile); err != nil {
		t.Fatalf("persistent pinned-file size cache missing: %v", err)
	}
	if cached, ok := LookupCachedHFFileSize(ref.ID()); !ok || cached != size {
		t.Fatalf("reloaded exact-ref size cache = (%d, %t), want (%d, true)", cached, ok, size)
	}

	command := HFFileDownloadShellFunc() + "\nhf_file_download " +
		ShellQuoteSingle(ref.RepoID) + " " + ShellQuoteSingle(ref.Path) + " " + ShellQuoteSingle(ref.Revision) + "\n"
	for run := 1; run <= 2; run++ {
		cmd := exec.Command("bash", "-c", command)
		var stderr bytes.Buffer
		cmd.Stderr = &stderr
		output, err := cmd.Output()
		if err != nil {
			t.Fatalf("hf_hub_download run %d failed: %v\n%s", run, err, stderr.String())
		}
		if stderr.Len() > 0 {
			t.Logf("hf_hub_download diagnostics: %s", strings.TrimSpace(stderr.String()))
		}
		gotPath := strings.TrimSpace(string(output))
		wantPath := filepath.Join(hfHome, "hub", ref.CacheRepoDirName(), "snapshots", ref.Revision, name)
		if gotPath != wantPath {
			t.Fatalf("hf_hub_download path = %q, want exact pinned cache path %q", gotPath, wantPath)
		}
		info, err := os.Stat(gotPath)
		if err != nil {
			t.Fatalf("stat selected file: %v", err)
		}
		if info.Size() != size {
			t.Fatalf("staged file size = %d, metadata size = %d", info.Size(), size)
		}
	}

	snapshotDir := filepath.Dir(wantCachePath(hfHome, ref))
	entries, err := os.ReadDir(snapshotDir)
	if err != nil {
		t.Fatalf("read pinned snapshot: %v", err)
	}
	if len(entries) != 1 || entries[0].Name() != name || entries[0].IsDir() {
		t.Fatalf("pinned snapshot contains %v; want only %q (no repository snapshot download)", entryNames(entries), name)
	}
	scan := exec.CommandContext(t.Context(), "sh", "-c", hfCacheScanCommand())
	output, err := scan.Output()
	if err != nil {
		t.Fatalf("scan selected-file cache: %v", err)
	}
	results := parseHFCacheDetailedOutput(string(output))
	if len(results) != 1 || results[0].Asset.ID != repo || hfScanPresenceOf(results[0].Status) != hfScanAbsent {
		t.Fatalf("selected file must not certify whole-repository readiness: %+v", results)
	}
	fmt.Printf("HF_FILE_SMOKE ref=%s size=%d path=%s snapshot_files=%v runs=2\n", ref.Ref(), size, wantCachePath(hfHome, ref), entryNames(entries))
}

func wantCachePath(hfHome string, ref HFFileRef) string {
	return filepath.Join(hfHome, "hub", ref.CacheRepoDirName(), ref.CacheSnapshotRelPath())
}

func entryNames(entries []os.DirEntry) []string {
	names := make([]string, 0, len(entries))
	for _, entry := range entries {
		names = append(names, entry.Name())
	}
	return names
}
