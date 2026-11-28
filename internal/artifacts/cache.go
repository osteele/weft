package artifacts

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
)

// cacheLockName is the lock file shared by every client-output cache reader,
// capture, and maintenance pass. Earlier clients created it in the durable
// data artifact root; current clients still take that lock first.
const cacheLockName = ".cache.lock"

// WithCacheLock serializes garbage collection against captures and readers.
// Readers hold a shared lock for the full duration of opening/streaming bytes;
// eviction holds the exclusive lock through unlink.
//
// Two locks are taken in a fixed order: first the lock file in the durable
// data artifact root (the lock every earlier client also takes, and one that
// the OS never purges), then the lock file in the OS-evictable client cache
// root. The durable lock is the authoritative one: the OS may delete files
// under the cache root, including a lock file another process still holds, so
// the cache-root lock alone cannot guarantee exclusion. Clients that used the
// previous OS-cache root (PreviousArtifactCacheDir) also took the durable lock
// first, so exclusion holds across the root change; nothing is created in the
// previous root, which may be producer storage.
//
// The callback never runs against a client cache root that is not isolated
// from producer storage (ClientCacheIsolation). Exclusive callers get that
// error; shared readers get it wrapped with os.ErrNotExist so they take their
// ordinary cache-miss path and recover the exact recorded attempt.
func WithCacheLock(exclusive bool, fn func(string) error) error {
	_, err := withCacheLock(exclusive, false, fn)
	return err
}

// WithCacheTryLock defers maintenance while a reader or capture holds the
// cache. A false result with no error means the callback was not run.
func WithCacheTryLock(exclusive bool, fn func(string) error) (bool, error) {
	return withCacheLock(exclusive, true, fn)
}

func withCacheLock(exclusive, nonblocking bool, fn func(string) error) (bool, error) {
	dataRoot, err := LocalArtifactsDir()
	if err != nil {
		return false, err
	}
	cacheRoot, err := ArtifactCacheDir()
	if err != nil {
		return false, err
	}
	if err := ClientCacheIsolation(); err != nil {
		if !exclusive {
			return false, fmt.Errorf("%w; cached body treated as a miss: %w", err, os.ErrNotExist)
		}
		return false, err
	}
	paths := []string{filepath.Join(dataRoot, cacheLockName), filepath.Join(cacheRoot, cacheLockName)}
	var held []*os.File
	defer func() {
		for i := len(held) - 1; i >= 0; i-- {
			_ = syscall.Flock(int(held[i].Fd()), syscall.LOCK_UN)
			_ = held[i].Close()
		}
	}()
	for _, path := range paths {
		lock, err := openCacheLockFile(path)
		if err != nil {
			return false, err
		}
		// Overrides or symlinks can make both roots one directory. Flock
		// locks belong to open file descriptions, so locking the same file
		// twice from one process would make an exclusive request conflict
		// with itself. Compare the opened files, which is exact even when
		// the alias was created moments ago.
		alias, err := sameLockFileAsHeld(lock, held)
		if err != nil || alias {
			_ = lock.Close()
			if err != nil {
				return false, err
			}
			continue
		}
		acquired, err := flockCacheLock(lock, exclusive, nonblocking)
		if err != nil || !acquired {
			_ = lock.Close()
			return false, err
		}
		held = append(held, lock)
	}
	return true, fn(cacheRoot)
}

func openCacheLockFile(path string) (*os.File, error) {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return nil, err
	}
	return os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
}

func flockCacheLock(lock *os.File, exclusive, nonblocking bool) (bool, error) {
	mode := syscall.LOCK_SH
	if exclusive {
		mode = syscall.LOCK_EX
	}
	if nonblocking {
		mode |= syscall.LOCK_NB
	}
	if err := syscall.Flock(int(lock.Fd()), mode); err != nil {
		if nonblocking && errors.Is(err, syscall.EWOULDBLOCK) {
			return false, nil
		}
		return false, fmt.Errorf("lock artifact cache: %w", err)
	}
	return true, nil
}

func sameLockFileAsHeld(lock *os.File, held []*os.File) (bool, error) {
	if len(held) == 0 {
		return false, nil
	}
	info, err := lock.Stat()
	if err != nil {
		return false, fmt.Errorf("inspect artifact cache lock %s: %w", lock.Name(), err)
	}
	for _, prior := range held {
		priorInfo, err := prior.Stat()
		if err != nil {
			return false, fmt.Errorf("inspect artifact cache lock %s: %w", prior.Name(), err)
		}
		if os.SameFile(info, priorInfo) {
			return true, nil
		}
	}
	return false, nil
}

// CacheMaintenanceLockPath is the throttle/serialization file for automatic
// maintenance. It lives beside the durable cache lock so OS cache purging
// cannot reset it while a pass is running.
func CacheMaintenanceLockPath() (string, error) {
	dataRoot, err := LocalArtifactsDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dataRoot, ".cache-maintenance.lock"), nil
}
