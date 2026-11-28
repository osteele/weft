package sync

import (
	"errors"
	"fmt"
	"io"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// cloneLeaf isolates the platform syscall for deterministic failure injection.
var cloneLeaf = platformCloneFile

// captureRegularFile opens src once, refuses non-regular or symlink leaves,
// and captures that descriptor into an absent dst. Intended source symlinks
// must be resolved by the caller. Both clone and streaming create distinct
// inodes; only unsupported/cross-volume clone failures permit streaming.
func captureRegularFile(src, dst string, mode os.FileMode) error {
	in, err := openCaptureSource(src)
	if err != nil {
		return err
	}
	defer in.Close()

	cloneErr := cloneLeaf(int(in.Fd()), unix.AT_FDCWD, dst, 0)
	if cloneErr == nil {
		// Capture modes may differ from source modes, notably for overlays.
		return applyCapturedMode(dst, mode)
	}
	if !isCloneFallbackErr(cloneErr) {
		return fmt.Errorf("clone %s to %s: %w", src, dst, cloneErr)
	}
	return streamCapture(in, dst, mode)
}

// O_NONBLOCK prevents FIFO open hangs before regular-file validation.
func openCaptureSource(src string) (*os.File, error) {
	in, err := os.OpenFile(src, os.O_RDONLY|syscall.O_NOFOLLOW|syscall.O_NONBLOCK|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open capture source %s: %w", src, err)
	}
	info, err := in.Stat()
	if err != nil {
		in.Close()
		return nil, fmt.Errorf("stat capture source %s: %w", src, err)
	}
	if !info.Mode().IsRegular() {
		in.Close()
		return nil, fmt.Errorf("capture source %s: not a regular file (%s)", src, info.Mode())
	}
	return in, nil
}

// Never hide permission, disk-full, I/O, or invalid-argument failures.
func isCloneFallbackErr(err error) bool {
	return errors.Is(err, syscall.EOPNOTSUPP) ||
		errors.Is(err, syscall.ENOSYS) ||
		errors.Is(err, syscall.EXDEV)
}

// A successful clone is owned by this call, including cleanup on mode failure.
func applyCapturedMode(dst string, mode os.FileMode) error {
	if err := os.Chmod(dst, mode); err != nil {
		os.Remove(dst)
		return fmt.Errorf("set mode on cloned destination %s: %w", dst, err)
	}
	return nil
}

// O_EXCL protects existing entries, including dangling symlinks. fchmod
// preserves the requested mode independently of the process umask.
func streamCapture(in *os.File, dst string, mode os.FileMode) error {
	out, err := os.OpenFile(dst, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return fmt.Errorf("create capture destination %s: %w", dst, err)
	}
	if err := out.Chmod(mode); err != nil {
		out.Close()
		os.Remove(dst)
		return fmt.Errorf("set mode on capture destination %s: %w", dst, err)
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(dst)
		return fmt.Errorf("copy capture source into %s: %w", dst, err)
	}
	if err := out.Close(); err != nil {
		os.Remove(dst)
		return fmt.Errorf("close capture destination %s: %w", dst, err)
	}
	return nil
}
