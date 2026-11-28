package timeseriescache

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func isolateCacheRoot(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	t.Setenv("XDG_CACHE_HOME", root)
	t.Setenv("HOME", root)
	return root
}

func entryFor(payload []byte) Entry {
	sum := sha256.Sum256(payload)
	return Entry{JobID: 7, RunID: 42, Kind: "timeseries", SHA256: hex.EncodeToString(sum[:]), Size: int64(len(payload))}
}

func TestFillThenOpenServesVerifiedDescriptor(t *testing.T) {
	isolateCacheRoot(t)
	payload := []byte("{\"ts\":1,\"cpu_pct\":5}\n{\"ts\":2,\"cpu_pct\":6}\n")
	entry := entryFor(payload)

	if err := Fill(entry, bytes.NewReader(payload)); err != nil {
		t.Fatalf("fill: %v", err)
	}
	if _, err := os.Stat(Path(entry)); err != nil {
		t.Fatalf("cache entry after fill: %v", err)
	}
	file, ok := Open(entry)
	if !ok {
		t.Fatal("verified entry did not open")
	}
	got, err := io.ReadAll(file)
	if err != nil {
		t.Fatalf("read descriptor: %v", err)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("descriptor bytes = %q", got)
	}
	if _, err := file.Seek(0, 0); err != nil {
		t.Fatalf("rewind descriptor: %v", err)
	}
	if err := file.Close(); err != nil {
		t.Fatalf("close descriptor: %v", err)
	}
}

// The descriptor, not the name, carries the cached bytes: a stale, truncated
// or tampered file is removed and never served.
func TestOpenRefusesAndDiscardsUnverifiedEntries(t *testing.T) {
	isolateCacheRoot(t)
	payload := []byte("{\"ts\":1,\"cpu_pct\":5}\n")
	entry := entryFor(payload)
	path := Path(entry)

	if err := Fill(entry, bytes.NewReader(payload)); err != nil {
		t.Fatalf("fill: %v", err)
	}

	// Tampered in place, same size: only the digest detects it.
	if err := os.WriteFile(path, []byte("{\"ts\":1,\"cpu_pct\":9}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if file, ok := Open(entry); ok || file != nil {
		t.Fatalf("tampered entry opened: %+v", file)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("tampered entry was kept: %v", err)
	}

	// Truncated.
	if err := Fill(entry, bytes.NewReader(payload)); err != nil {
		t.Fatalf("refill: %v", err)
	}
	if err := os.Truncate(path, int64(len(payload)-2)); err != nil {
		t.Fatal(err)
	}
	if file, ok := Open(entry); ok || file != nil {
		t.Fatalf("truncated entry opened: %+v", file)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("truncated entry was kept: %v", err)
	}

	// A missing entry is a miss, not an error.
	if file, ok := Open(entry); ok || file != nil {
		t.Fatalf("missing entry opened: %+v", file)
	}
}

func TestFillRefusesBytesThatDoNotMatchTheEntry(t *testing.T) {
	isolateCacheRoot(t)
	payload := []byte("{\"ts\":1,\"cpu_pct\":5}\n")
	entry := entryFor(payload)

	if err := Fill(entry, strings.NewReader("{\"ts\":1,\"cpu_pct\":6}\n")); err == nil {
		t.Fatal("fill accepted bytes with the wrong digest")
	}
	if err := Fill(entry, bytes.NewReader(payload[:len(payload)-1])); err == nil {
		t.Fatal("fill accepted truncated bytes")
	}
	if _, err := os.Stat(Path(entry)); !os.IsNotExist(err) {
		t.Fatalf("refused fill published an entry: %v", err)
	}
	// No scratch file survives a refused fill.
	dir := filepath.Dir(Path(entry))
	leftovers, err := os.ReadDir(dir)
	if err != nil && !os.IsNotExist(err) {
		t.Fatalf("read cache dir: %v", err)
	}
	for _, leftover := range leftovers {
		if strings.HasPrefix(leftover.Name(), ".fill-") {
			t.Fatalf("refused fill left scratch file %s", leftover.Name())
		}
	}
}

func TestFillWithoutVerifiedIdentityIsRefused(t *testing.T) {
	isolateCacheRoot(t)
	entry := Entry{JobID: 7, RunID: 42, Kind: "timeseries", SHA256: "no-digest", Size: 3}
	if err := Fill(entry, strings.NewReader("abc")); err == nil {
		t.Fatal("fill accepted an entry without a verified identity")
	}
	if file, ok := Open(entry); ok || file != nil {
		t.Fatalf("invalid entry opened: %+v", file)
	}
}

func TestPruneEvictsLeastRecentlyUsedEntries(t *testing.T) {
	isolateCacheRoot(t)
	oldPayload := []byte("{\"ts\":1}\n")
	newPayload := []byte("{\"ts\":2}\n")
	oldEntry, newEntry := entryFor(oldPayload), entryFor(newPayload)
	if err := Fill(oldEntry, bytes.NewReader(oldPayload)); err != nil {
		t.Fatal(err)
	}
	// Age the first entry below the second so eviction order is observable.
	past := time.Now().Add(-time.Hour)
	if err := os.Chtimes(Path(oldEntry), past, past); err != nil {
		t.Fatal(err)
	}
	if err := Fill(newEntry, bytes.NewReader(newPayload)); err != nil {
		t.Fatal(err)
	}
	if err := Prune(int64(len(oldPayload) + len(newPayload) - 1)); err != nil {
		t.Fatalf("prune: %v", err)
	}
	if _, err := os.Stat(Path(oldEntry)); !os.IsNotExist(err) {
		t.Fatalf("oldest entry survived the prune: %v", err)
	}
	if _, err := os.Stat(Path(newEntry)); err != nil {
		t.Fatalf("newest entry was evicted: %v", err)
	}
}
