// Package timeseriescache is a bounded, OS-evictable cache of raw telemetry
// objects whose durable copy is in R2. Entries are keyed by attempt, kind and
// content digest and verified through an open descriptor on every read, so a
// stale, truncated or tampered file is discarded rather than served. Losing
// the cache directory costs a refetch, never data.
package timeseriescache

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"
)

const defaultMaxBytes int64 = 2 << 30

func cacheDir() string {
	base, err := os.UserCacheDir()
	if err != nil || base == "" {
		base = os.TempDir()
	}
	return filepath.Join(base, "weft", "timeseries")
}

// Entry identifies one cached raw telemetry object by its exact content.
type Entry struct {
	JobID  int64
	RunID  int64
	Kind   string
	SHA256 string
	Size   int64
}

func (e Entry) valid() bool {
	return e.JobID > 0 && e.RunID > 0 && e.Kind != "" && len(e.SHA256) == 64 && e.Size > 0
}

// Path returns the cache path for one object. The digest in the name keeps a
// rewritten object from ever matching an older entry.
func Path(e Entry) string {
	return filepath.Join(cacheDir(), fmt.Sprintf("%d-%d-%s-%s.jsonl", e.JobID, e.RunID, sanitize(e.Kind), sanitize(e.SHA256)))
}

// Open returns the cache entry as an open, seekable descriptor positioned at
// the start of the object, after verifying the entry's exact size and digest
// by streaming that descriptor in bounded chunks. The descriptor stays valid
// even if the OS or a later prune evicts the entry's name. A missing entry
// returns (nil, false). A stale, truncated or tampered file is removed so the
// next read refetches; it is never served.
func Open(e Entry) (*os.File, bool) {
	if !e.valid() {
		return nil, false
	}
	path := Path(e)
	file, err := os.Open(path)
	if err != nil {
		return nil, false
	}
	if err := verify(file, e); err != nil {
		_ = file.Close()
		_ = os.Remove(path)
		return nil, false
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		_ = file.Close()
		return nil, false
	}
	now := time.Now()
	_ = os.Chtimes(path, now, now)
	return file, true
}

// Fill stores a verified stream and prunes the cache to its size budget. The
// stream is hashed while it is copied in bounded chunks, and nothing is
// published unless the copied bytes match the entry's size and digest, so a
// truncated or mismatching fill never becomes a servable cache entry.
func Fill(e Entry, src io.Reader) error {
	if !e.valid() {
		return fmt.Errorf("telemetry cache entry for job %d attempt %d %s lacks a verified identity", e.JobID, e.RunID, e.Kind)
	}
	dir := cacheDir()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".fill-*")
	if err != nil {
		return err
	}
	tmpPath := tmp.Name()
	hash := sha256.New()
	n, copyErr := io.Copy(io.MultiWriter(tmp, hash), src)
	if copyErr == nil {
		copyErr = tmp.Close()
	} else {
		_ = tmp.Close()
	}
	if copyErr != nil {
		_ = os.Remove(tmpPath)
		return copyErr
	}
	if got := hex.EncodeToString(hash.Sum(nil)); n != e.Size || got != e.SHA256 {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("telemetry cache refused %d bytes sha256 %s for job %d attempt %d %s: the entry records %d bytes sha256 %s", n, got, e.JobID, e.RunID, e.Kind, e.Size, e.SHA256)
	}
	if err := os.Rename(tmpPath, Path(e)); err != nil {
		_ = os.Remove(tmpPath)
		return err
	}
	return Prune(defaultMaxBytes)
}

// verify checks an open descriptor against the entry without materializing
// the body: the size comes from the descriptor's own stat and the digest from
// a bounded-chunk streaming pass.
func verify(file *os.File, e Entry) error {
	info, err := file.Stat()
	if err != nil {
		return err
	}
	if info.Size() != e.Size {
		return fmt.Errorf("cached telemetry for job %d attempt %d %s is %d bytes, not the recorded %d", e.JobID, e.RunID, e.Kind, info.Size(), e.Size)
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, file); err != nil {
		return err
	}
	if got := hex.EncodeToString(hash.Sum(nil)); got != e.SHA256 {
		return fmt.Errorf("cached telemetry for job %d attempt %d %s has sha256 %s, not the recorded %s", e.JobID, e.RunID, e.Kind, got, e.SHA256)
	}
	return nil
}

// Prune evicts least-recently-used entries until the cache fits maxBytes.
func Prune(maxBytes int64) error {
	if maxBytes <= 0 {
		maxBytes = defaultMaxBytes
	}
	entries, err := os.ReadDir(cacheDir())
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	type item struct {
		path    string
		size    int64
		modTime time.Time
	}
	items := make([]item, 0, len(entries))
	var total int64
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		it := item{path: filepath.Join(cacheDir(), entry.Name()), size: info.Size(), modTime: info.ModTime()}
		items = append(items, it)
		total += it.size
	}
	for total > maxBytes && len(items) > 0 {
		oldest := 0
		for i := 1; i < len(items); i++ {
			if items[i].modTime.Before(items[oldest].modTime) {
				oldest = i
			}
		}
		_ = os.Remove(items[oldest].path)
		total -= items[oldest].size
		items = append(items[:oldest], items[oldest+1:]...)
	}
	return nil
}

func sanitize(s string) string {
	out := make([]rune, 0, len(s))
	for _, r := range s {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
			out = append(out, r)
		default:
			out = append(out, '_')
		}
	}
	return string(out)
}
