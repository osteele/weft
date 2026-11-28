package main

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"regexp"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

// Source tarball cache retention.
//
// The cache holds immutable, content-addressed copies of source objects that
// remain in R2, so a removed tarball is re-downloaded the next time a job
// needs it. Eviction removes tarballs not used within sourceCacheRetention.
// A use advances the tarball's modification time; every use holds the cache
// lock shared from lookup through extraction, and eviction takes it
// exclusively without waiting, so a tarball is never removed between a
// preparation's lookup and its extraction.
const (
	sourceCacheRetention        = 7 * 24 * time.Hour
	sourceCacheEvictionInterval = time.Hour
	sourceCacheLockName         = ".cache.lock"
)

// sourceCacheTarballName matches the cache's own tarball names
// (sourceCachePath): temporary downloads, blobs/ and the lock never match.
var sourceCacheTarballName = regexp.MustCompile(`^[0-9a-f]{64}\.tar\.gz$`)

// holdSourceCacheShared holds the source cache lock shared for one use of
// the cache. The returned release is idempotent.
func holdSourceCacheShared() (func(), error) {
	dir := sourceCacheDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("mkdir source cache: %w", err)
	}
	lock, err := os.OpenFile(filepath.Join(dir, sourceCacheLockName), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open source cache lock: %w", err)
	}
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_SH); err != nil {
		_ = lock.Close()
		return nil, fmt.Errorf("lock source cache: %w", err)
	}
	var once sync.Once
	return func() {
		once.Do(func() {
			_ = unix.Flock(int(lock.Fd()), unix.LOCK_UN)
			_ = lock.Close()
		})
	}, nil
}

// markSourceCacheUse records a use of a cached tarball. Eviction measures age
// from the last use, so a failure to record it only makes the tarball older
// to eviction; it is logged, not fatal.
func markSourceCacheUse(path string, now time.Time) {
	if err := os.Chtimes(path, now, now); err != nil {
		slog.Warn("record source cache use", "component", "agent", "path", path, "error", err)
	}
}

// sourceCacheEviction reports one eviction round.
type sourceCacheEviction struct {
	// Busy is true when a preparation held the cache, so nothing was examined.
	Busy    bool
	Removed int
	Bytes   int64
}

// evictStaleSourceCache removes cached source tarballs last used before
// now-retention. While any use holds the cache it removes nothing and reports
// Busy; the next round retries.
func evictStaleSourceCache(now time.Time, retention time.Duration) (sourceCacheEviction, error) {
	var result sourceCacheEviction
	dir := sourceCacheDir()
	lock, err := os.OpenFile(filepath.Join(dir, sourceCacheLockName), os.O_CREATE|os.O_RDWR, 0o644)
	if errors.Is(err, os.ErrNotExist) {
		return result, nil
	}
	if err != nil {
		return result, fmt.Errorf("open source cache lock: %w", err)
	}
	defer lock.Close()
	if err := unix.Flock(int(lock.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		if errors.Is(err, unix.EWOULDBLOCK) {
			result.Busy = true
			return result, nil
		}
		return result, fmt.Errorf("lock source cache: %w", err)
	}
	defer unix.Flock(int(lock.Fd()), unix.LOCK_UN)

	entries, err := os.ReadDir(dir)
	if err != nil {
		return result, fmt.Errorf("list source cache: %w", err)
	}
	cutoff := now.Add(-retention)
	var errs []error
	for _, entry := range entries {
		if !sourceCacheTarballName.MatchString(entry.Name()) || !entry.Type().IsRegular() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
			continue
		}
		if !info.ModTime().Before(cutoff) {
			continue
		}
		if err := os.Remove(filepath.Join(dir, entry.Name())); err != nil {
			if !errors.Is(err, os.ErrNotExist) {
				errs = append(errs, err)
			}
			continue
		}
		result.Removed++
		result.Bytes += info.Size()
	}
	return result, errors.Join(errs...)
}

// startSourceCacheEviction runs an eviction round now and then every
// interval until the returned stop is called.
func startSourceCacheEviction(retention, interval time.Duration) (stop func()) {
	done := make(chan struct{})
	finished := make(chan struct{})
	round := func() {
		result, err := evictStaleSourceCache(time.Now(), retention)
		switch {
		case err != nil:
			slog.Warn("source cache eviction incomplete", "component", "agent",
				"removed", result.Removed, "bytes", result.Bytes, "error", err)
		case result.Busy:
			slog.Info("source cache in use; eviction deferred", "component", "agent")
		case result.Removed > 0:
			slog.Info("evicted unused source tarballs", "component", "agent",
				"removed", result.Removed, "bytes", result.Bytes, "retention", retention)
		}
	}
	go func() {
		defer close(finished)
		round()
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				round()
			}
		}
	}()
	var once sync.Once
	return func() {
		once.Do(func() {
			close(done)
			<-finished
		})
	}
}
