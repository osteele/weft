package artifacts

import (
	"errors"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"testing"
)

// A pre-cutover client locks only <data>/artifacts/.cache.lock. Current
// clients take that durable lock first, so an old reader or capture still
// blocks new exclusive maintenance of either root.
func TestCacheLockSerializesWithPreCutoverDataRootLock(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	dataRoot, err := LocalArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dataRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	legacy, err := os.OpenFile(filepath.Join(dataRoot, ".cache.lock"), os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.Close()
	if err := syscall.Flock(int(legacy.Fd()), syscall.LOCK_SH); err != nil {
		t.Fatal(err)
	}
	ran := false
	acquired, err := WithCacheTryLock(true, func(string) error { ran = true; return nil })
	if err != nil || acquired || ran {
		t.Fatalf("exclusive cache lock ignored an old client's data-root lock: acquired=%v ran=%v err=%v", acquired, ran, err)
	}
	if err := syscall.Flock(int(legacy.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatal(err)
	}
	acquired, err = WithCacheTryLock(true, func(string) error { ran = true; return nil })
	if err != nil || !acquired || !ran {
		t.Fatalf("exclusive cache lock after old client released: acquired=%v ran=%v err=%v", acquired, ran, err)
	}
}

// A symlink can make the client cache root the durable data root, even before
// the data root exists. One process must not conflict with its own lock, and
// another holder of the durable lock must still exclude it.
func TestCacheLockWithAliasedRootsDoesNotSelfConflict(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())
	dataRoot, err := LocalArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	cacheRoot, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(dataRoot, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(cacheRoot), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(dataRoot, cacheRoot); err != nil {
		t.Fatal(err)
	}
	acquired, err := WithCacheTryLock(true, func(string) error { return nil })
	if err != nil || !acquired {
		t.Fatalf("aliased roots: acquired=%v err=%v", acquired, err)
	}
	other, err := os.OpenFile(filepath.Join(dataRoot, ".cache.lock"), os.O_RDWR, 0o600)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	if err := syscall.Flock(int(other.Fd()), syscall.LOCK_SH); err != nil {
		t.Fatal(err)
	}
	ran := false
	acquired, err = WithCacheTryLock(true, func(string) error { ran = true; return nil })
	if err != nil || acquired || ran {
		t.Fatalf("aliased roots ignored another holder: acquired=%v ran=%v err=%v", acquired, ran, err)
	}
}

func TestWithCacheTryLockDefersWhileReaderHoldsCache(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	t.Setenv("XDG_DATA_HOME", t.TempDir())
	t.Setenv("XDG_CACHE_HOME", t.TempDir())

	readerInside := make(chan struct{})
	releaseReader := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		err := WithCacheLock(false, func(root string) error {
			close(readerInside)
			<-releaseReader
			return nil
		})
		if err != nil {
			t.Errorf("shared reader lock: %v", err)
		}
	}()
	<-readerInside

	ran := false
	acquired, err := WithCacheTryLock(true, func(root string) error {
		ran = true
		return nil
	})
	if err != nil {
		t.Fatalf("try lock: %v", err)
	}
	if acquired || ran {
		t.Fatal("exclusive maintenance ran while a reader held the cache")
	}

	close(releaseReader)
	wg.Wait()

	acquired, err = WithCacheTryLock(true, func(root string) error {
		ran = true
		return nil
	})
	if err != nil {
		t.Fatalf("try lock after release: %v", err)
	}
	if !acquired || !ran {
		t.Fatal("maintenance did not run after the reader released the cache")
	}
}

// If a symlink (or override) lands the client cache on this machine's
// producer snapshot namespace, captures refuse before writing anything there,
// readers see an ordinary cache miss, and the producer snapshot is untouched.
func TestCacheAliasedOntoProducerStorageRefusesCaptureAndReadsMiss(t *testing.T) {
	home := t.TempDir()
	t.Setenv("HOME", home)
	t.Setenv("XDG_DATA_HOME", filepath.Join(home, ".local", "share"))
	t.Setenv("XDG_CACHE_HOME", filepath.Join(home, ".cache"))
	producer, err := LocalProducerArtifactsDir()
	if err != nil {
		t.Fatal(err)
	}
	snapshot := expandTildeWithEnv(RemoteOutputSnapshotPath(7, 3, "result.bin"), nil)
	if err := os.MkdirAll(filepath.Dir(snapshot), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(snapshot, []byte("producer snapshot"), 0o600); err != nil {
		t.Fatal(err)
	}
	cacheRoot, err := ArtifactCacheDir()
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(producer, cacheRoot); err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(t.TempDir(), "result.bin")
	if err := os.WriteFile(source, []byte("client copy"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := StoreLocalArtifactForRun(nil, 7, 3, "result.bin", source); !errors.Is(err, ErrClientCacheNotIsolated) {
		t.Fatalf("capture into producer storage: %v", err)
	}
	ran := false
	err = WithCacheLock(false, func(string) error { ran = true; return nil })
	if ran || !errors.Is(err, os.ErrNotExist) || !errors.Is(err, ErrClientCacheNotIsolated) {
		t.Fatalf("reader on unisolated cache: ran=%v err=%v", ran, err)
	}
	if got, err := os.ReadFile(snapshot); err != nil || string(got) != "producer snapshot" {
		t.Fatalf("producer snapshot changed: %q, %v", got, err)
	}
	entries, err := os.ReadDir(filepath.Join(producer, "7"))
	if err != nil || len(entries) != 1 || entries[0].Name() != "3" {
		t.Fatalf("client capture wrote into producer storage: %v, %v", entries, err)
	}
	if _, err := os.Lstat(filepath.Join(producer, cacheLockName)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("cache lock created in producer storage: %v", err)
	}
}
