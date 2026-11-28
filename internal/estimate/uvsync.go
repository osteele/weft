package estimate

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/r2"
)

// UVManifestRef is a minimal copy of runner.UVManifest for deserialization.
// We duplicate the type here to avoid a dependency cycle (estimate → runner).
type UVManifestRef struct {
	LockfileHash string         `json:"lockfile_hash"`
	Platform     string         `json:"platform"`
	CollectedAt  time.Time      `json:"collected_at"`
	Packages     []UVPackageRef `json:"packages"`
}

// UVPackageRef mirrors runner.UVPackage.
type UVPackageRef struct {
	Name           string `json:"name"`
	Version        string `json:"version"`
	InstalledBytes int64  `json:"installed_bytes,omitempty"`
	// SizeBytes is the original wheel/download size when the producer could
	// establish it through a supported public boundary, and absent otherwise.
	// Older manifests recorded uv cache internals here; positive legacy
	// values remain consumable as facts, and absence means unknown — never
	// zero and never a re-labeled installed size.
	SizeBytes *int64 `json:"size_bytes,omitempty"`
}

// knownEnvBytes returns the size evidence one package entry carries: the
// installed size when present, else a positive legacy wheel size. A zero
// result means unknown, never a measured zero.
func (p UVPackageRef) knownEnvBytes() int64 {
	if p.InstalledBytes > 0 {
		return p.InstalledBytes
	}
	if p.SizeBytes != nil && *p.SizeBytes > 0 {
		return *p.SizeBytes
	}
	return 0
}

// manifestHasKnownSizes reports whether any package entry carries size
// evidence. A manifest whose entries are all unknown would estimate a
// zero-byte environment, so callers treat it as missing.
func manifestHasKnownSizes(packages []UVPackageRef) bool {
	for _, p := range packages {
		if p.knownEnvBytes() > 0 {
			return true
		}
	}
	return false
}

// CountLockfilePackages counts [[package]] blocks in a uv.lock TOML file.
// Returns 0 on any error or when the file is missing.
func CountLockfilePackages(path string) int {
	f, err := os.Open(path)
	if err != nil {
		return 0
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	count := 0
	for scanner.Scan() {
		if strings.TrimSpace(scanner.Text()) == "[[package]]" {
			count++
		}
	}
	return count
}

// LockfileHash computes SHA256 hashes for uv.lock files found in the given
// source directories. Returns a map of dir → "sha256:<hex>".
func LockfileHash(sourceDirs []string) map[string]string {
	result := make(map[string]string)
	for _, dir := range sourceDirs {
		lockPath := filepath.Join(dir, "uv.lock")
		data, err := os.ReadFile(lockPath)
		if err != nil {
			continue
		}
		h := sha256.Sum256(data)
		result[dir] = "sha256:" + hex.EncodeToString(h[:])
	}
	return result
}

// FetchUVManifests retrieves UV manifests, using a local cache at
// ~/.cache/weft/uv-manifests/ and falling back to R2 when a client is provided.
// Returns dir → manifest for each dir that has a matching cached or remote
// manifest for the requested platform.
func FetchUVManifests(ctx context.Context, r2Client *r2.Client, lockfileHashes map[string]string, platform string) map[string]*UVManifestRef {
	if ctx.Err() != nil || len(lockfileHashes) == 0 {
		return nil
	}

	cacheBase := uvManifestCacheDir()
	var mu sync.Mutex
	var wg sync.WaitGroup
	result := make(map[string]*UVManifestRef)

	for dir, hash := range lockfileHashes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			manifest := fetchOneManifest(ctx, r2Client, hash, platform, cacheBase)
			if manifest != nil {
				mu.Lock()
				result[dir] = manifest
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return result
}

func fetchOneManifest(ctx context.Context, r2Client *r2.Client, lockHash, platform, cacheBase string) *UVManifestRef {
	if ctx.Err() != nil {
		return nil
	}
	// Strip "sha256:" prefix for the cache path
	hashHex, _ := strings.CutPrefix(lockHash, "sha256:")

	// Check local cache first. A non-empty manifest is content-addressable and
	// safe to treat as immutable. Manifests without usable size evidence
	// (zero packages, or entries whose sizes are all unknown) can result from
	// agent runs that measured nothing; treat them as missing and remove so
	// the next call can refetch.
	cachePath := filepath.Join(cacheBase, hashHex, platform+".json")
	if data, err := os.ReadFile(cachePath); err == nil {
		var m UVManifestRef
		if json.Unmarshal(data, &m) == nil {
			if manifestHasKnownSizes(m.Packages) {
				return &m
			}
			os.Remove(cachePath)
		}
	}

	if r2Client == nil {
		return nil
	}

	// Fetch from R2
	r2Key := dataplane.UVManifest(lockHash, platform)
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	data, err := r2Client.GetObject(ctx, r2Key)
	if err != nil {
		if !r2.IsNotFound(err) {
			slog.Warn("uv manifest fetch failed", "component", "estimate", "r2_key", r2Key, "error", err)
		}
		return nil
	}

	var m UVManifestRef
	if err := json.Unmarshal(data, &m); err != nil {
		slog.Warn("uv manifest parse failed", "component", "estimate", "r2_key", r2Key, "error", err)
		return nil
	}
	if !manifestHasKnownSizes(m.Packages) {
		slog.Debug("skipping uv manifest without any known package size", "component", "estimate", "r2_key", r2Key)
		return nil
	}

	// Cache locally
	os.MkdirAll(filepath.Dir(cachePath), 0755)
	os.WriteFile(cachePath, data, 0644)

	return &m
}

// EstimateUVSyncBytes computes the total bytes needed for a cold uv sync disk
// footprint across all manifests. Each package contributes its known size:
// installed_bytes when present, else a positive legacy wheel size. Entries
// with no known size contribute nothing here, and callers treat a manifest
// whose entries are all unknown as missing so their conservative fallbacks
// apply instead of a free zero-byte environment. Packages are deduplicated
// by (name, version), so shared dependencies are only counted once.
func EstimateUVSyncBytes(manifests map[string]*UVManifestRef) int64 {
	type pkgKey struct{ name, version string }
	seen := make(map[pkgKey]int64)

	for _, m := range manifests {
		if m == nil {
			continue
		}
		for _, pkg := range m.Packages {
			k := pkgKey{pkg.Name, pkg.Version}
			if sz := pkg.knownEnvBytes(); sz > seen[k] {
				seen[k] = sz
			}
		}
	}

	var total int64
	for _, sz := range seen {
		total += sz
	}
	return total
}

func uvManifestCacheDir() string {
	home, _ := os.UserHomeDir()
	return filepath.Join(home, ".cache", "weft", "uv-manifests")
}
