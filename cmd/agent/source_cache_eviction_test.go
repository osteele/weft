package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func useSourceCacheDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	prev := sourceCacheDirOverride
	sourceCacheDirOverride = dir
	t.Cleanup(func() { sourceCacheDirOverride = prev })
	return dir
}

func writeCachedFile(t *testing.T, path string, modTime time.Time) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, []byte("tarball"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chtimes(path, modTime, modTime); err != nil {
		t.Fatal(err)
	}
}

// Eviction removes only cache tarballs unused for longer than the retention,
// and leaves temporary downloads, blobs and other files alone.
func TestEvictStaleSourceCacheRemovesOnlyUnusedTarballs(t *testing.T) {
	dir := useSourceCacheDir(t)
	now := time.Now()
	stale := sourceCachePath("sources/stale.tar.gz")
	recent := sourceCachePath("sources/recent.tar.gz")
	writeCachedFile(t, stale, now.Add(-8*24*time.Hour))
	writeCachedFile(t, recent, now.Add(-6*24*time.Hour))
	download := filepath.Join(dir, ".source-download-123")
	blob := filepath.Join(dir, "blobs", strings.Repeat("a", 64))
	writeCachedFile(t, download, now.Add(-30*24*time.Hour))
	writeCachedFile(t, blob, now.Add(-30*24*time.Hour))
	if err := os.WriteFile(filepath.Join(dir, sourceCacheLockName), nil, 0o644); err != nil {
		t.Fatal(err)
	}

	result, err := evictStaleSourceCache(now, sourceCacheRetention)
	if err != nil {
		t.Fatal(err)
	}
	if result.Busy || result.Removed != 1 || result.Bytes != int64(len("tarball")) {
		t.Fatalf("eviction = %+v, want one tarball removed", result)
	}
	if _, err := os.Stat(stale); !os.IsNotExist(err) {
		t.Fatalf("stale tarball survived eviction: %v", err)
	}
	for _, kept := range []string{recent, download, blob} {
		if _, err := os.Stat(kept); err != nil {
			t.Fatalf("%s removed: %v", kept, err)
		}
	}
}

// A preparation holding the cache blocks eviction entirely; a recorded use
// renews a tarball's retention.
func TestEvictStaleSourceCacheYieldsToUsesAndUseRenewsRetention(t *testing.T) {
	useSourceCacheDir(t)
	now := time.Now()
	tarball := sourceCachePath("sources/in-use.tar.gz")
	writeCachedFile(t, tarball, now.Add(-30*24*time.Hour))

	release, err := holdSourceCacheShared()
	if err != nil {
		t.Fatal(err)
	}
	result, err := evictStaleSourceCache(now, sourceCacheRetention)
	if err != nil {
		t.Fatal(err)
	}
	if !result.Busy || result.Removed != 0 {
		t.Fatalf("eviction while held = %+v, want busy with nothing removed", result)
	}
	markSourceCacheUse(tarball, now)
	release()

	result, err = evictStaleSourceCache(now.Add(time.Hour), sourceCacheRetention)
	if err != nil {
		t.Fatal(err)
	}
	if result.Busy || result.Removed != 0 {
		t.Fatalf("eviction after a fresh use = %+v, want nothing removed", result)
	}
	if _, err := os.Stat(tarball); err != nil {
		t.Fatalf("recently used tarball removed: %v", err)
	}
}
