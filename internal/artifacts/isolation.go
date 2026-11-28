package artifacts

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
)

// ErrClientCacheNotIsolated means the client job-output cache root cannot be
// shown to be physically separate from this machine's producer snapshot
// namespace. Captures and maintenance refuse to run; readers treat bodies as
// cache misses and recover the exact recorded attempt from its locator.
var ErrClientCacheNotIsolated = errors.New("client artifact cache is not isolated from producer snapshot storage")

// ClientCacheIsolation checks that ArtifactCacheDir and
// LocalProducerArtifactsDir are disjoint: neither is the other, and neither
// contains the other, lexically, after resolving symlinks in their existing
// prefixes, or by device/inode identity of existing ancestors (bind mounts,
// case-insensitive spellings). An observation that cannot be made is
// reported as non-isolation: unknown custody is not permission to write or
// delete there.
func ClientCacheIsolation() error {
	cacheRoot, err := ArtifactCacheDir()
	if err != nil {
		return err
	}
	producerRoot, err := LocalProducerArtifactsDir()
	if err != nil {
		return fmt.Errorf("%w: %w", ErrClientCacheNotIsolated, err)
	}
	overlap, err := pathsOverlap(cacheRoot, producerRoot)
	if err != nil {
		return fmt.Errorf("%w: cannot observe whether %s and producer storage %s overlap: %w", ErrClientCacheNotIsolated, cacheRoot, producerRoot, err)
	}
	if overlap {
		return fmt.Errorf("%w: %s and producer storage %s are the same directory or nested (check XDG_CACHE_HOME and symlinks)", ErrClientCacheNotIsolated, cacheRoot, producerRoot)
	}
	return nil
}

// pathsOverlap reports whether a and b are one directory or nested in either
// direction. On error the answer is unknown and callers must fail closed.
func pathsOverlap(a, b string) (bool, error) {
	inside, err := physicallyContains(a, b)
	if err != nil || inside {
		return true, err
	}
	inside, err = physicallyContains(b, a)
	if err != nil || inside {
		return true, err
	}
	return false, nil
}

// physicallyContains reports whether child is parent or lies beneath it.
// Nonexistent suffixes are compared lexically after their existing prefix is
// resolved, so a root that will be created later is still judged by where it
// will land.
func physicallyContains(parent, child string) (bool, error) {
	parent, child = filepath.Clean(parent), filepath.Clean(child)
	if containsPath(parent, child) {
		return true, nil
	}
	resolvedParent, err := resolveExistingPrefix(parent)
	if err != nil {
		return false, err
	}
	resolvedChild, err := resolveExistingPrefix(child)
	if err != nil {
		return false, err
	}
	if containsPath(resolvedParent, resolvedChild) {
		return true, nil
	}
	return existingAncestorIs(child, parent)
}

// resolveExistingPrefix resolves symlinks in the longest existing prefix of p
// and re-appends the missing remainder. A component that exists but cannot be
// resolved (a dangling symlink) is an unknown location, not an absent one.
func resolveExistingPrefix(p string) (string, error) {
	current, rest := filepath.Clean(p), ""
	for {
		resolved, err := filepath.EvalSymlinks(current)
		if err == nil {
			return filepath.Join(resolved, rest), nil
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return "", err
		}
		if _, lstatErr := os.Lstat(current); lstatErr == nil {
			return "", fmt.Errorf("%s exists but does not resolve (dangling symlink?): %w", current, err)
		} else if !errors.Is(lstatErr, fs.ErrNotExist) {
			return "", lstatErr
		}
		next := filepath.Dir(current)
		if next == current {
			return filepath.Clean(p), nil
		}
		rest = filepath.Join(filepath.Base(current), rest)
		current = next
	}
}

// existingAncestorIs reports whether child, or any existing ancestor of it,
// is the same directory as parent by device/inode. A parent that does not
// exist has no physical identity yet; the lexical checks already covered it.
func existingAncestorIs(child, parent string) (bool, error) {
	parentInfo, err := os.Stat(parent)
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	current := filepath.Clean(child)
	for {
		info, err := os.Stat(current)
		switch {
		case err == nil:
			if os.SameFile(info, parentInfo) {
				return true, nil
			}
		case !errors.Is(err, fs.ErrNotExist):
			return false, err
		}
		next := filepath.Dir(current)
		if next == current {
			return false, nil
		}
		current = next
	}
}
