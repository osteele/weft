package sync

import (
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"syscall"
)

// Reuse the excluded source-provenance namespace, including for concurrent
// builds' holders. Adding an exclude would change existing source identities.
const captureHolderPattern = ".weft-source.capture-*.sha256"

// A capture owns every file read by hashing and upload. Logical modes retain
// source archive identity while private copies remain owner-readable/writable.
type sourceCapture struct {
	dir           string
	holder        string
	modes         map[string]os.FileMode
	externalFiles map[string]struct{}
	cleanupDirs   []string
}

func newSourceCapture(localDir string) (*sourceCapture, error) {
	if err := checkSourceRoot(localDir); err != nil {
		return nil, err
	}
	parent := filepath.Dir(localDir)
	rootInfo, err := os.Stat(localDir)
	if err != nil {
		return nil, err
	}
	parentInfo, err := os.Stat(parent)
	if err != nil {
		return nil, err
	}
	// A mount root's parent is on another filesystem. In that case use the
	// source directory; the reserved holder namespace is excluded there too.
	if rootStat, ok := rootInfo.Sys().(*syscall.Stat_t); ok {
		if parentStat, ok := parentInfo.Sys().(*syscall.Stat_t); ok && rootStat.Dev != parentStat.Dev {
			parent = localDir
		}
	}
	holder, err := os.MkdirTemp(parent, captureHolderPattern)
	if errors.Is(err, os.ErrPermission) || errors.Is(err, syscall.EROFS) {
		// Location selection must not require write access to a readable source
		// volume. This is not fallback from a failed data-copy operation.
		holder, err = os.MkdirTemp("", captureHolderPattern)
	}
	if err != nil {
		return nil, fmt.Errorf("create source capture: %w", err)
	}
	capture := &sourceCapture{holder: holder, dir: filepath.Join(holder, "tree")}
	if err := os.Mkdir(capture.dir, 0700); err != nil {
		capture.cleanup()
		return nil, err
	}
	return capture, nil
}

func (capture *sourceCapture) cleanup() {
	// Overlay directory creation preserves CopyPath's modes. Make private-tree
	// directories removable even when an overlay supplied restrictive modes.
	for _, dir := range capture.cleanupDirs {
		if err := os.Chmod(dir, 0700); err != nil && !os.IsNotExist(err) {
			slog.Warn("make source capture removable", "component", "sync", "path", dir, "error", err)
		}
	}
	if err := os.RemoveAll(capture.holder); err != nil {
		slog.Warn("remove source capture", "component", "sync", "path", capture.holder, "error", err)
	}
}

func isCaptureHolder(info os.FileInfo) bool {
	if !info.IsDir() {
		return false
	}
	// The constant pattern is valid; this reserved namespace is private even
	// when an explicit overlay bypasses the ordinary source excludes.
	matched, _ := filepath.Match(captureHolderPattern, info.Name())
	return matched
}

func (capture *sourceCapture) collect(localDir string, normalizeModes bool, maxBytes int64) error {
	excludes := sourceExcludes(localDir)
	var totalBytes int64
	return walkSourceEntries(localDir, excludes, nil, func(entry sourceEntry) error {
		if isCaptureHolder(entry.info) {
			return filepath.SkipDir
		}
		target, err := safeExtractTarget(capture.dir, entry.name)
		if err != nil {
			return err
		}
		logicalMode := entry.info.Mode()
		switch {
		case entry.info.IsDir():
			if normalizeModes {
				logicalMode = ownerWritableDirMode(logicalMode) | os.ModeDir
			}
			physicalMode := ownerWritableDirMode(logicalMode)
			if err := os.MkdirAll(target, 0700); err != nil {
				return err
			}
			if err := os.Chmod(target, physicalMode); err != nil {
				return err
			}
			if logicalMode.Perm() != physicalMode || logicalMode&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 {
				capture.setMode(entry.name, logicalMode)
			}
		case entry.info.Mode()&os.ModeSymlink != 0:
			if err := os.Symlink(entry.linkTarget, target); err != nil {
				return err
			}
			if !normalizeModes {
				capture.setMode(entry.name, logicalMode)
			}
			return nil
		default:
			totalBytes += entry.info.Size()
			if maxBytes > 0 && totalBytes > maxBytes {
				return fmt.Errorf("%w: source directory exceeds %s limit\n%s\n%s", ErrSourceTooLarge, formatSize(maxBytes), collectSizeReport(localDir, excludes, nil), sizeLimitAdvice(nil, false))
			}
			if normalizeModes {
				logicalMode = ownerWritableFileMode(logicalMode)
			}
			physicalMode := ownerWritableFileMode(logicalMode)
			filename := entry.path
			if entry.external {
				filename, err = filepath.EvalSymlinks(filename)
				if err != nil {
					return err
				}
				if capture.externalFiles == nil {
					capture.externalFiles = make(map[string]struct{})
				}
				capture.externalFiles[entry.name] = struct{}{}
			}
			if err := captureRegularFile(filename, target, physicalMode); err != nil {
				return fmt.Errorf("capture %s: %w", entry.name, err)
			}
			if logicalMode.Perm() != physicalMode || logicalMode&(os.ModeSetuid|os.ModeSetgid|os.ModeSticky) != 0 {
				capture.setMode(entry.name, logicalMode)
			}
		}
		return nil
	})
}

func (capture *sourceCapture) setMode(name string, mode os.FileMode) {
	if capture.modes == nil {
		capture.modes = make(map[string]os.FileMode)
	}
	capture.modes[name] = mode
}

func (capture *sourceCapture) overlay(overlay LocalOverlay) error {
	info, err := os.Stat(overlay.Abs)
	if err != nil {
		return err
	}
	target := filepath.Join(capture.dir, overlay.Rel)
	if !info.IsDir() {
		return capture.overlayFile(overlay.Abs, target)
	}
	return walkSourceRoot(overlay.Abs, func(filename string, info os.FileInfo, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if isCaptureHolder(info) {
			return filepath.SkipDir
		}
		rel, err := filepath.Rel(overlay.Abs, filename)
		if err != nil {
			return err
		}
		destination := filepath.Join(target, rel)
		if info.IsDir() {
			if err := os.MkdirAll(destination, info.Mode()); err != nil {
				return err
			}
			createdInfo, err := os.Stat(destination)
			if err != nil {
				return err
			}
			if createdInfo.Mode().Perm()&0700 != 0700 {
				capture.cleanupDirs = append(capture.cleanupDirs, destination)
			}
			return nil
		}
		return capture.overlayFile(filename, destination)
	})
}

func (capture *sourceCapture) overlayFile(src, dst string) error {
	resolved, err := filepath.EvalSymlinks(src)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dst), 0755); err != nil {
		return err
	}
	// Opening as CopyPath does preserves its creation umask and overwrite-mode
	// semantics. Bytes are supplied only from a captured source descriptor.
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0644)
	if err != nil {
		return err
	}
	info, statErr := out.Stat()
	closeErr := out.Close()
	if statErr != nil {
		return statErr
	}
	if closeErr != nil {
		return closeErr
	}
	// Resolve existing internal destination links rather than replacing them.
	resolvedDst, err := filepath.EvalSymlinks(dst)
	if err != nil {
		return err
	}
	if err := os.Remove(resolvedDst); err != nil {
		return err
	}
	return captureRegularFile(resolved, resolvedDst, info.Mode())
}
