package artifacts

import (
	"database/sql"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/db"
)

// LegacyCacheDiscard describes one pass over the pre-cutover client-output
// cache: positive numbered job directories directly under the durable data
// artifact root (LocalArtifactsDir). Those bodies were a disposable cache and
// are unreachable after the cutover, because every stored_path now resolves
// against ArtifactCacheDir. Named stores such as payloads/ and system/, and any
// other non-numbered entry, are never touched.
//
// Only the data root is ever discarded. The previous OS-cache root
// (PreviousArtifactCacheDir) is never cleaned: on Linux it is the producer
// snapshot namespace, and numbered names alone do not prove client ownership.
type LegacyCacheDiscard struct {
	Root      string   // legacy data artifact root that was inspected
	Entries   []string // numbered directories removed (or, in a dry run, removable)
	Remaining int      // numbered directories left for a later bounded pass
	Skipped   []string // numbered names left in place: not plain directories, or containing another store
	// Preserved is nonempty when the whole data root was left untouched
	// because its custody is ambiguous: it is, contains, or lies inside the
	// producer snapshot namespace, the previous OS-cache root, or the client
	// cache root.
	Preserved string
}

// LegacyOutputCacheEntries lists the numbered legacy cache directories without
// changing anything. It is safe to call without the cache lock; the answer is
// only a snapshot.
func LegacyOutputCacheEntries() (LegacyCacheDiscard, error) {
	return discardLegacyOutputCache(false, 0)
}

// DiscardLegacyOutputCache removes up to limit (0 = all) numbered legacy cache
// directories. The caller must hold the exclusive cache lock (WithCacheLock),
// which also holds the durable data-root lock that pre-cutover clients use, so
// no old or new reader, capture, or eviction can observe a half-removed entry.
//
// Removal is a plain unlink of disposable bytes: nothing is copied, hashed, or
// moved across volumes. Interruption leaves a smaller legacy tree that a later
// pass resumes. Lineage rows, attempt identity, digests, and remote locators
// live in the database and are not modified here.
func DiscardLegacyOutputCache(apply bool, limit int) (LegacyCacheDiscard, error) {
	return discardLegacyOutputCache(apply, limit)
}

type protectedRoot struct {
	role string
	path string
}

func discardLegacyOutputCache(apply bool, limit int) (LegacyCacheDiscard, error) {
	dataRoot, err := LocalArtifactsDir()
	if err != nil {
		return LegacyCacheDiscard{}, err
	}
	result := LegacyCacheDiscard{Root: dataRoot}
	cacheRoot, err := ArtifactCacheDir()
	if err != nil {
		return result, err
	}
	producerRoot, err := LocalProducerArtifactsDir()
	if err != nil {
		result.Preserved = "producer snapshot location unknown"
		return result, fmt.Errorf("legacy cache custody unknown: %w", err)
	}
	previousRoot, err := PreviousArtifactCacheDir()
	if err != nil {
		return result, err
	}
	// The data root must not be, contain, or sit inside producer storage or
	// the previous OS-cache root: numbered entries there may be producer
	// snapshots or bodies of unknown custody.
	for _, other := range []protectedRoot{{"producer snapshot storage", producerRoot}, {"the previous OS-cache root", previousRoot}} {
		overlap, err := pathsOverlap(dataRoot, other.path)
		if err != nil {
			result.Preserved = fmt.Sprintf("cannot observe whether it overlaps %s %s", other.role, other.path)
			return result, fmt.Errorf("legacy cache custody unknown for %s: %w", dataRoot, err)
		}
		if overlap {
			result.Preserved = fmt.Sprintf("it overlaps %s %s", other.role, other.path)
			return result, nil
		}
	}
	// A data root that is (or lies inside) the client cache root holds the
	// current cache, not legacy residue.
	inside, err := physicallyContains(cacheRoot, dataRoot)
	if err != nil {
		result.Preserved = fmt.Sprintf("cannot observe whether it lies inside the client cache %s", cacheRoot)
		return result, fmt.Errorf("legacy cache custody unknown for %s: %w", dataRoot, err)
	}
	if inside {
		result.Preserved = fmt.Sprintf("it is or lies inside the client cache %s", cacheRoot)
		return result, nil
	}
	root, err := os.OpenRoot(dataRoot)
	if errors.Is(err, os.ErrNotExist) {
		return result, nil
	}
	if err != nil {
		return result, err
	}
	defer root.Close()
	directory, err := root.Open(".")
	if err != nil {
		return result, err
	}
	defer directory.Close()
	type numbered struct {
		id   int64
		name string
	}
	var dirs []numbered
	var failures []error
	for {
		entries, readErr := directory.ReadDir(128)
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return result, readErr
		}
		for _, entry := range entries {
			name := entry.Name()
			id, parseErr := strconv.ParseInt(name, 10, 64)
			if parseErr != nil || id <= 0 || strconv.FormatInt(id, 10) != name {
				continue // payloads/, system/, lock files, backups, and anything else stay
			}
			info, statErr := root.Lstat(name)
			if statErr != nil {
				if !errors.Is(statErr, os.ErrNotExist) {
					result.Skipped = append(result.Skipped, name)
					failures = append(failures, fmt.Errorf("inspect legacy cache entry %s: %w", filepath.Join(dataRoot, name), statErr))
				}
				continue
			}
			if !info.IsDir() {
				// A symlink or file with a numbered name is not a cache body this
				// layout created; never follow or remove it.
				result.Skipped = append(result.Skipped, name)
				continue
			}
			// An XDG_CACHE_HOME override (or symlink) can place the client cache
			// under a numbered legacy entry; that entry is not legacy residue.
			nested, nestErr := physicallyContains(filepath.Join(dataRoot, name), cacheRoot)
			if nestErr != nil || nested {
				result.Skipped = append(result.Skipped, name)
				if nestErr != nil {
					failures = append(failures, fmt.Errorf("inspect legacy cache entry %s: %w", filepath.Join(dataRoot, name), nestErr))
				}
				continue
			}
			if limit <= 0 || len(dirs) < limit {
				dirs = append(dirs, numbered{id: id, name: name})
			} else {
				result.Remaining++
			}
		}
		if errors.Is(readErr, io.EOF) {
			break
		}
	}
	sort.Slice(dirs, func(i, j int) bool { return dirs[i].id < dirs[j].id })
	selected := dirs
	for _, dir := range selected {
		if apply {
			// Root.RemoveAll never follows symlinks out of the opened root,
			// and removes a symlinked member rather than its target.
			if err := root.RemoveAll(dir.name); err != nil {
				failures = append(failures, fmt.Errorf("discard legacy cache entry %s: %w", filepath.Join(dataRoot, dir.name), err))
				result.Remaining++
				continue
			}
		}
		result.Entries = append(result.Entries, dir.name)
	}
	return result, errors.Join(failures...)
}

func containsPath(parent, child string) bool {
	rel, err := filepath.Rel(filepath.Clean(parent), filepath.Clean(child))
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) && !filepath.IsAbs(rel)
}

// CacheResidencyReconcile reports one residency reconciliation pass.
type CacheResidencyReconcile struct {
	Total   int // central cache bindings recorded when the pass started
	Checked int // bindings that received a filesystem observation in this pass
	Stale   int // observed bindings whose bodies are confirmed absent
	Cleared int // stale bindings whose stored_path was cleared (apply only)
	Unknown int // observed bindings whose state could not be determined; kept
}

// Complete reports whether every recorded binding received a definite
// observation in this pass. A bounded pass over a larger cache is never
// complete, whatever it found.
func (r CacheResidencyReconcile) Complete() bool {
	return r.Checked == r.Total && r.Unknown == 0
}

// reconcileSampleIndex chooses a reservoir index while scanning binding metadata.
// Sampling across the whole scan reaches beyond a fixed prefix without keeping
// every path in memory or persisting a cursor.
var reconcileSampleIndex = func(n int) int { return rand.IntN(n) }

// ReconcileCacheResidency observes up to limit (0 = all) client cache
// bindings and clears those whose body is confirmed absent from the client
// cache root. An absent body is an ordinary cache miss (OS eviction, the move
// to a separate client root, or manual removal), never evidence that the
// output itself is missing: only stored_path changes, so readers recover the
// exact recorded attempt from its remote locator. Bindings whose state cannot
// be observed (permission or I/O errors, escaping symlinks, an unopenable
// root) are kept, counted as Unknown, and reported.
//
// A bounded pass scans metadata with bounded path storage and observes at most
// limit filesystem bindings, sampled across the full set. It reports partial
// coverage even when the whole cache root is absent; only the selected bindings
// are cleared in that pass.
//
// With apply false it only counts. With apply true the caller must hold the
// exclusive cache lock so a concurrent capture cannot publish between the
// observation and the update.
func ReconcileCacheResidency(database *sql.DB, apply bool, limit int) (CacheResidencyReconcile, error) {
	var result CacheResidencyReconcile
	if database == nil {
		return result, nil
	}
	bindings, total, err := db.SampleArtifactCacheBindings(database, limit, reconcileSampleIndex)
	if err != nil {
		return result, err
	}
	result.Total = total
	if len(bindings) == 0 {
		return result, nil
	}
	cacheRoot, err := ArtifactCacheDir()
	if err != nil {
		return result, err
	}
	var missing []string
	var failures []error
	_, statErr := os.Lstat(cacheRoot)
	switch {
	case errors.Is(statErr, fs.ErrNotExist):
		// Never created on this machine, or purged whole by the OS.
		result.Checked = len(bindings)
		missing = bindings
	case statErr != nil:
		return result, fmt.Errorf("inspect client cache root %s: %w", cacheRoot, statErr)
	default:
		root, err := os.OpenRoot(cacheRoot)
		if err != nil {
			// The root exists but cannot be opened (dangling symlink,
			// permissions): every binding is unknown, not absent.
			return result, fmt.Errorf("open client cache root %s: %w", cacheRoot, err)
		}
		defer root.Close()
		for _, stored := range bindings {
			result.Checked++
			_, err := root.Lstat(stored)
			switch {
			case err == nil:
			case errors.Is(err, fs.ErrNotExist):
				missing = append(missing, stored)
			default:
				result.Unknown++
				if len(failures) < 20 {
					failures = append(failures, fmt.Errorf("inspect cache binding %s: %w", stored, err))
				}
			}
		}
		if result.Unknown > len(failures) {
			failures = append(failures, fmt.Errorf("%d more cache bindings could not be inspected", result.Unknown-len(failures)))
		}
	}
	result.Stale = len(missing)
	if apply && len(missing) > 0 {
		if err := db.ClearArtifactCacheBindings(database, missing); err != nil {
			return result, errors.Join(append(failures, err)...)
		}
		result.Cleared = len(missing)
	}
	return result, errors.Join(failures...)
}
