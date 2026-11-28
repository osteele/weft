// Package logcache provides persistent local caching of completed job log files.
// This is distinct from TUI's in-memory cache which is for partial results
// of running jobs (offline fallback). This file cache stores complete logs
// of finished jobs for faster access without SSH.
package logcache

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"github.com/osteele/weft/internal/ssh"
)

// DefaultMaxAge is the default time to keep cached logs
const DefaultMaxAge = 7 * 24 * time.Hour // 7 days

// DefaultMaxSize is the default maximum log size to cache (1MB)
const DefaultMaxSize = 1 * 1024 * 1024

type cacheMeta struct {
	Complete bool `json:"complete"`
}

// CacheDir returns the local cache directory for log files
func CacheDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return ""
	}
	return filepath.Join(home, ".cache", "weft", "logs")
}

// CachePath returns the path to the unscoped legacy cache for a job.
func CachePath(jobID int64) string {
	return filepath.Join(CacheDir(), fmt.Sprintf("%d.log", jobID))
}

// CachePathForRun returns the path to a cached log for an exact run.
func CachePathForRun(jobID, runID int64) string {
	return filepath.Join(CacheDir(), fmt.Sprintf("%d.%d.log", jobID, runID))
}

func metaPath(jobID int64) string {
	return CachePath(jobID) + ".meta"
}

func metaPathForRun(jobID, runID int64) string {
	return CachePathForRun(jobID, runID) + ".meta"
}

// Exists checks whether a legacy unscoped log is cached locally.
func Exists(jobID int64) bool {
	_, err := os.Stat(CachePath(jobID))
	return err == nil
}

// ExistsForRun checks whether the exact run's log is cached locally.
func ExistsForRun(jobID, runID int64) bool {
	_, err := os.Stat(CachePathForRun(jobID, runID))
	return err == nil
}

// Read returns cached legacy unscoped log content, or an error if unavailable.
func Read(jobID int64) (string, error) {
	return readPath(CachePath(jobID))
}

// ReadForRun returns cached content for exactly runID, without fallback.
func ReadForRun(jobID, runID int64) (string, error) {
	return readPath(CachePathForRun(jobID, runID))
}

func readPath(path string) (string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return "", err
	}
	return string(data), nil
}

// Write caches log content for a job, marking it as a complete legacy log.
func Write(jobID int64, content string) error {
	return WriteWithMeta(jobID, content, true)
}

// WriteWithMeta caches legacy log content with explicit completeness metadata.
func WriteWithMeta(jobID int64, content string, isComplete bool) error {
	return writeWithMeta(jobID, content, isComplete)
}

// WriteForRun caches content for a specific run, marking it complete.
func WriteForRun(jobID, runID int64, content string) error {
	return WriteWithMetaForRun(jobID, &runID, content, true)
}

// WriteWithMetaForRun caches content for a specific run. A nil run ID writes
// the legacy unscoped cache.
func WriteWithMetaForRun(jobID int64, runID *int64, content string, isComplete bool) error {
	if runID == nil {
		return WriteWithMeta(jobID, content, isComplete)
	}
	return writePath(CachePathForRun(jobID, *runID), metaPathForRun(jobID, *runID), content, isComplete)
}

func writeWithMeta(jobID int64, content string, isComplete bool) error {
	return writePath(CachePath(jobID), metaPath(jobID), content, isComplete)
}

func writePath(logPath, metadataPath, content string, isComplete bool) error {
	cacheDir := CacheDir()
	if cacheDir == "" {
		return fmt.Errorf("unable to determine cache directory")
	}
	if err := os.MkdirAll(cacheDir, 0755); err != nil {
		return fmt.Errorf("create cache directory: %w", err)
	}
	if err := os.WriteFile(logPath, []byte(content), 0644); err != nil {
		return err
	}
	data, err := json.Marshal(cacheMeta{Complete: isComplete})
	if err != nil {
		return err
	}
	return os.WriteFile(metadataPath, data, 0644)
}

// IsComplete reports whether the legacy unscoped cache is a full log.
func IsComplete(jobID int64) bool {
	return isComplete(metaPath(jobID))
}

// IsCompleteForRun reports whether the exact run's cache is complete.
func IsCompleteForRun(jobID, runID int64) bool {
	return isComplete(metaPathForRun(jobID, runID))
}

func isComplete(path string) bool {
	data, err := os.ReadFile(path)
	if err != nil {
		return false
	}
	var meta cacheMeta
	return json.Unmarshal(data, &meta) == nil && meta.Complete
}

// Delete removes the unscoped cache and every attempt-scoped cache for a job.
func Delete(jobID int64) error {
	entries, err := os.ReadDir(CacheDir())
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	prefix := fmt.Sprintf("%d.", jobID)
	for _, entry := range entries {
		name := entry.Name()
		if name == fmt.Sprintf("%d.log", jobID) || name == fmt.Sprintf("%d.log.meta", jobID) ||
			strings.HasPrefix(name, prefix) && strings.HasSuffix(name, ".log") ||
			strings.HasPrefix(name, prefix) && strings.HasSuffix(name, ".log.meta") {
			if err := os.Remove(filepath.Join(CacheDir(), name)); err != nil && !os.IsNotExist(err) {
				return err
			}
		}
	}
	return nil
}

// CacheFromRemote fetches a legacy unscoped log file from a remote host and
// caches it if it is under the size limit.
func CacheFromRemote(host string, remotePath string, jobID int64, maxSize int, timeout time.Duration) (bool, error) {
	return cacheFromRemote(host, remotePath, jobID, nil, maxSize, timeout)
}

// CacheFromRemoteForRun fetches and caches a log for exactly runID.
func CacheFromRemoteForRun(host string, remotePath string, jobID, runID int64, maxSize int, timeout time.Duration) (bool, error) {
	return cacheFromRemote(host, remotePath, jobID, &runID, maxSize, timeout)
}

func cacheFromRemote(host, remotePath string, jobID int64, runID *int64, maxSize int, timeout time.Duration) (bool, error) {
	if maxSize <= 0 {
		maxSize = DefaultMaxSize
	}
	run := func(host, cmd string) (string, string, error) {
		if timeout > 0 {
			return ssh.RunWithTimeout(host, cmd, timeout)
		}
		return ssh.Run(host, cmd)
	}
	sizeCmd := fmt.Sprintf("stat -c %%s %s 2>/dev/null || stat -f %%z %s 2>/dev/null", remotePath, remotePath)
	stdout, _, err := run(host, sizeCmd)
	if err != nil {
		return false, nil
	}
	size, err := strconv.ParseInt(strings.TrimSpace(stdout), 10, 64)
	if err != nil || size > int64(maxSize) {
		return false, nil
	}
	content, _, err := run(host, fmt.Sprintf("cat %s", remotePath))
	if err != nil {
		return false, nil
	}
	if err := WriteWithMetaForRun(jobID, runID, content, true); err != nil {
		return false, err
	}
	return true, nil
}

// Prune deletes legacy and run-scoped cached logs older than maxAge.
// Returns the number of log files deleted.
func Prune(maxAge time.Duration) (int, error) {
	cacheDir := CacheDir()
	if cacheDir == "" {
		return 0, nil
	}
	entries, err := os.ReadDir(cacheDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, err
	}
	cutoff := time.Now().Add(-maxAge)
	pruned := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".log") {
			continue
		}
		info, err := entry.Info()
		if err != nil || !info.ModTime().Before(cutoff) {
			continue
		}
		logPath := filepath.Join(cacheDir, entry.Name())
		if err := os.Remove(logPath); err == nil {
			pruned++
		}
		_ = os.Remove(logPath + ".meta")
	}
	return pruned, nil
}
