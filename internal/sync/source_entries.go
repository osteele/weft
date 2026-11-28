package sync

import (
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
)

// sourceEntry describes a selected archive entry before its bytes are read.
// External entries have been dereferenced; internal links retain linkTarget.
type sourceEntry struct {
	path       string
	name       string
	info       os.FileInfo
	linkTarget string
	external   bool
}

func walkSourceEntries(localDir string, excludes []string, omittedPaths map[string]struct{}, visit func(sourceEntry) error) error {
	return walkSourceRoot(localDir, func(filename string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			if os.IsPermission(walkErr) {
				slog.Debug("skipping unreadable path in source tarball", "component", "sync", "path", filename, "error", walkErr)
				if info != nil && info.IsDir() {
					return filepath.SkipDir
				}
				return nil
			}
			return walkErr
		}
		rel, err := filepath.Rel(localDir, filename)
		if err != nil {
			return err
		}
		if shouldExclude(rel, info, excludes) {
			if info.IsDir() {
				return filepath.SkipDir
			}
			return nil
		}
		name := filepath.ToSlash(rel)
		if _, omitted := omittedPaths[name]; omitted {
			return nil
		}
		entry := sourceEntry{path: filename, name: name, info: info}
		if info.Mode()&os.ModeSymlink != 0 {
			entry.linkTarget, err = os.Readlink(filename)
			if err != nil {
				return fmt.Errorf("read symlink %s: %w", rel, err)
			}
			if !symlinkTargetWithinRoot(name, filepath.ToSlash(entry.linkTarget)) {
				externalInfo, err := os.Stat(filename)
				if err != nil {
					return fmt.Errorf("symlink %s -> %s: %w (out-of-tree symlink targets must exist to be snapshotted)", rel, entry.linkTarget, err)
				}
				return walkExternalSourceEntries(filename, name, externalInfo, map[string]struct{}{}, 1, excludes, visit)
			}
		} else if !info.Mode().IsRegular() && !info.IsDir() {
			return nil
		}
		return visit(entry)
	})
}

// Everything behind an external link is flattened, with exclusions matched
// against archive-relative names. Only the active ancestry detects cycles:
// two independent links to the same tree still produce two archive subtrees.
func walkExternalSourceEntries(filename, name string, info os.FileInfo, active map[string]struct{}, depth int, excludes []string, visit func(sourceEntry) error) error {
	switch {
	case info.Mode().IsRegular():
		return visit(sourceEntry{path: filename, name: name, info: info, external: true})
	case info.IsDir():
		if err := visit(sourceEntry{path: filename, name: name, info: info, external: true}); err != nil {
			if err == filepath.SkipDir {
				return nil
			}
			return err
		}
		if depth > maxExternalSnapshotDepth {
			return fmt.Errorf("symlink chain under %s exceeds %d levels; refusing to snapshot a probable cycle", filename, maxExternalSnapshotDepth)
		}
		resolved, err := filepath.EvalSymlinks(filename)
		if err != nil {
			return fmt.Errorf("resolve %s: %w", filename, err)
		}
		if _, cyclic := active[resolved]; cyclic {
			return fmt.Errorf("symlink cycle through %s", resolved)
		}
		active[resolved] = struct{}{}
		defer delete(active, resolved)
		entries, err := os.ReadDir(filename)
		if err != nil {
			return fmt.Errorf("read directory %s: %w", filename, err)
		}
		for _, child := range entries {
			childName := name + "/" + child.Name()
			childPath := filepath.Join(filename, child.Name())
			childInfo, err := os.Stat(childPath)
			if err != nil {
				slog.Warn("skipping unreadable entry behind external symlink", "component", "sync", "path", childPath, "error", err)
				continue
			}
			if shouldExclude(childName, childInfo, excludes) {
				slog.Debug("skipping excluded entry behind external symlink", "component", "sync", "path", childPath)
				continue
			}
			if err := walkExternalSourceEntries(childPath, childName, childInfo, active, depth+1, excludes, visit); err != nil {
				return err
			}
		}
		return nil
	default:
		slog.Debug("skipping non-regular entry behind external symlink", "component", "sync", "path", filename, "mode", info.Mode())
		return nil
	}
}
