package sync

import (
	"bytes"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// captureWriteFile writes path with body and pins mode exactly (os.WriteFile
// filters the mode through the process umask).
func captureWriteFile(t *testing.T, path string, body []byte, mode os.FileMode) {
	t.Helper()
	if err := os.WriteFile(path, body, mode); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

// captureTree stages the owner-private destination directory the caller is
// required to provide; captureRegularFile never creates parents.
func captureTree(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "capture-tree")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	return dir
}

// swapCloneLeaf installs leaf at the syscall boundary and returns a restore
// func. This injects deterministic kernel failures at the leaf only; the
// capture implementation itself is always the production code.
func swapCloneLeaf(leaf func(srcFd, dstDirFd int, dst string, flags int) error) (restore func()) {
	orig := cloneLeaf
	cloneLeaf = leaf
	return func() { cloneLeaf = orig }
}

func TestCaptureRegularFileCopiesBytesAndPreservesMode(t *testing.T) {
	base := t.TempDir()
	src := filepath.Join(base, "src")
	body := []byte("capture me\n")
	captureWriteFile(t, src, body, 0o600)

	// A mask that would strip the requested bits at create time; the final
	// mode must still match exactly.
	old := syscall.Umask(0o077)
	defer syscall.Umask(old)

	dst := filepath.Join(captureTree(t), "dst")
	if err := captureRegularFile(src, dst, 0o754); err != nil {
		t.Fatal(err)
	}

	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Errorf("captured bytes = %q, want %q", got, body)
	}
	info, err := os.Stat(dst)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o754 {
		t.Errorf("captured mode = %v, want 0754 (requested mode must survive the umask, exec bits included)", info.Mode().Perm())
	}
}

func TestCaptureRegularFileDistinctInodeNoHardlink(t *testing.T) {
	base := t.TempDir()
	src := filepath.Join(base, "src")
	captureWriteFile(t, src, []byte("not a link\n"), 0o644)
	dst := filepath.Join(captureTree(t), "dst")

	if err := captureRegularFile(src, dst, 0o644); err != nil {
		t.Fatal(err)
	}

	srcInfo, err := os.Stat(src)
	if err != nil {
		t.Fatal(err)
	}
	dstInfo, err := os.Stat(dst)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(srcInfo, dstInfo) {
		t.Fatal("destination is the same inode as the source: capture must not hardlink")
	}
	dstStat, ok := dstInfo.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("dst Sys() = %T, want *syscall.Stat_t", dstInfo.Sys())
	}
	if dstStat.Nlink != 1 {
		t.Errorf("destination link count = %d, want 1 (no hardlink)", dstStat.Nlink)
	}
	srcStat, ok := srcInfo.Sys().(*syscall.Stat_t)
	if !ok {
		t.Fatalf("src Sys() = %T, want *syscall.Stat_t", srcInfo.Sys())
	}
	if srcStat.Nlink != 1 {
		t.Errorf("source link count = %d, want 1 (capture must not link the source)", srcStat.Nlink)
	}
}

// TestCaptureRegularFileRetainsOldBytesAfterSourceChanges pins the
// capture-once guarantee after success: later edits to the source, in place
// or via a replacement inode, must not leak into the capture.
func TestCaptureRegularFileRetainsOldBytesAfterSourceChanges(t *testing.T) {
	base := t.TempDir()
	src := filepath.Join(base, "src")
	body := []byte("original contents\n")
	captureWriteFile(t, src, body, 0o644)
	dst := filepath.Join(captureTree(t), "dst")

	if err := captureRegularFile(src, dst, 0o644); err != nil {
		t.Fatal(err)
	}

	// In-place modification of the source.
	if err := os.WriteFile(src, []byte("overwritten in place\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	// Replacement of the source path with a different inode.
	replacement := filepath.Join(base, "replacement")
	captureWriteFile(t, replacement, []byte("new inode\n"), 0o644)
	if err := os.Rename(replacement, src); err != nil {
		t.Fatal(err)
	}

	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Errorf("captured bytes = %q, want %q (source edits must not leak into a completed capture)", got, body)
	}
}

// TestCaptureRegularFileFallbackUsesDescriptorNotPath forces the streaming
// fallback while the source path is being replaced. The fallback must copy
// from the descriptor captured before the clone attempt; reopening src by
// pathname would copy the replacement's bytes.
func TestCaptureRegularFileFallbackUsesDescriptorNotPath(t *testing.T) {
	base := t.TempDir()
	src := filepath.Join(base, "src")
	body := []byte("descriptor-bound bytes\n")
	captureWriteFile(t, src, body, 0o644)
	replacement := filepath.Join(base, "replacement")
	captureWriteFile(t, replacement, []byte("replacement bytes\n"), 0o644)

	var swapErr error
	restore := swapCloneLeaf(func(srcFd, dstDirFd int, dst string, flags int) error {
		// Runs after the source descriptor is already open.
		swapErr = os.Rename(replacement, src)
		// ENOTSUP is the same errno as EOPNOTSUPP on Darwin/BSD.
		return syscall.EOPNOTSUPP
	})
	defer restore()

	dst := filepath.Join(captureTree(t), "dst")
	if err := captureRegularFile(src, dst, 0o644); err != nil {
		t.Fatal(err)
	}
	if swapErr != nil {
		t.Fatalf("injected source replacement failed: %v", swapErr)
	}

	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Errorf("captured bytes = %q, want %q (fallback must use the opened descriptor, not a fresh open of the replaced path)", got, body)
	}
}

func TestCaptureRegularFileRefusesSymlinkedSourceLeaf(t *testing.T) {
	base := t.TempDir()
	target := filepath.Join(base, "target")
	captureWriteFile(t, target, []byte("behind the link\n"), 0o644)
	src := filepath.Join(base, "link")
	if err := os.Symlink(target, src); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(captureTree(t), "dst")

	err := captureRegularFile(src, dst, 0o644)
	if err == nil {
		t.Fatal("capture followed a symlink at the source leaf; callers resolve intended links, so it must be refused")
	}
	if !errors.Is(err, syscall.ELOOP) {
		t.Errorf("err = %v, want ELOOP from O_NOFOLLOW", err)
	}
	if _, statErr := os.Lstat(dst); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("destination created despite refusing the source: %v", statErr)
	}
	// The link itself must be untouched.
	if info, statErr := os.Lstat(src); statErr != nil || info.Mode()&fs.ModeSymlink == 0 {
		t.Errorf("source leaf link damaged: info=%v err=%v", info, statErr)
	}
}

// TestCaptureRegularFileRefusesNonRegularSource checks that FIFOs and devices
// are refused without being opened for reading — a FIFO read would block
// forever. The FIFO case is guarded with a timeout so a regression fails the
// test instead of hanging the run.
func TestCaptureRegularFileRefusesNonRegularSource(t *testing.T) {
	base := t.TempDir()
	fifo := filepath.Join(base, "fifo")
	if err := unix.Mkfifo(fifo, 0o644); err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join(captureTree(t), "dst")

	done := make(chan error, 1)
	go func() { done <- captureRegularFile(fifo, dst, 0o644) }()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("capture accepted a FIFO source")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("capture blocked on a FIFO source; non-regular sources must be refused without opening them for reading")
	}

	if _, err := os.Lstat(dst); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("non-regular source created destination: %v", err)
	}
	if _, err := os.Stat(os.DevNull); err != nil {
		t.Fatal(err)
	}
	if err := captureRegularFile(os.DevNull, filepath.Join(captureTree(t), "dst2"), 0o644); err == nil {
		t.Fatal("capture accepted a character device source")
	}
}

func TestCaptureRegularFileNeverTouchesPreexistingDestination(t *testing.T) {
	base := t.TempDir()
	src := filepath.Join(base, "src")
	captureWriteFile(t, src, []byte("fresh capture\n"), 0o644)

	tree := captureTree(t)
	dst := filepath.Join(tree, "dst")
	sentinel := []byte("sentinel\n")
	captureWriteFile(t, dst, sentinel, 0o600)

	err := captureRegularFile(src, dst, 0o644)
	if err == nil {
		t.Fatal("capture overwrote a preexisting destination")
	}
	if !errors.Is(err, syscall.EEXIST) {
		t.Errorf("err = %v, want EEXIST", err)
	}
	got, readErr := os.ReadFile(dst)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if !bytes.Equal(got, sentinel) {
		t.Errorf("preexisting destination bytes = %q, want %q", got, sentinel)
	}
	if info, statErr := os.Stat(dst); statErr != nil || info.Mode().Perm() != 0o600 {
		t.Errorf("preexisting destination mode = %v err=%v, want 0600 preserved", info, statErr)
	}

	// A dangling symlink occupying the path counts as a preexisting
	// destination too: refuse it and leave the link exactly as found. The
	// specific errno for this shape is kernel-dependent (EEXIST either way),
	// so only the refusal and non-destruction are asserted.
	dangle := filepath.Join(tree, "dangle")
	if err := os.Symlink(filepath.Join(base, "nowhere"), dangle); err != nil {
		t.Fatal(err)
	}
	err = captureRegularFile(src, dangle, 0o644)
	if err == nil {
		t.Fatal("capture replaced a dangling symlink at the destination path")
	}
	if info, statErr := os.Lstat(dangle); statErr != nil || info.Mode()&fs.ModeSymlink == 0 {
		t.Errorf("dangling symlink replaced: info=%v err=%v", info, statErr)
	}
	if _, statErr := os.Stat(filepath.Join(base, "nowhere")); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("capture created through the dangling symlink: %v", statErr)
	}
}

// TestCaptureRegularFileCloneFallbackErrnoBoundary pins the fallback allow
// list: only clone-unavailable errnos (ENOTSUP/EOPNOTSUPP, ENOSYS, EXDEV) may
// downgrade to streaming; everything else surfaces and leaves no destination.
func TestCaptureRegularFileCloneFallbackErrnoBoundary(t *testing.T) {
	fallbackErrnos := []error{syscall.EOPNOTSUPP, syscall.ENOSYS, syscall.EXDEV}
	surfaceErrnos := []error{syscall.EACCES, syscall.EIO, syscall.ENOSPC, syscall.EINVAL, syscall.EPERM, syscall.EROFS}

	for _, inject := range fallbackErrnos {
		t.Run("fallback/"+inject.Error(), func(t *testing.T) {
			base := t.TempDir()
			src := filepath.Join(base, "src")
			body := []byte("streamed after clone refused\n")
			captureWriteFile(t, src, body, 0o644)
			restore := swapCloneLeaf(func(int, int, string, int) error { return inject })
			defer restore()

			dst := filepath.Join(captureTree(t), "dst")
			if err := captureRegularFile(src, dst, 0o644); err != nil {
				t.Fatalf("err = %v, want streaming fallback to succeed for %v", err, inject)
			}
			got, err := os.ReadFile(dst)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got, body) {
				t.Errorf("captured bytes = %q, want %q", got, body)
			}
		})
	}

	for _, inject := range surfaceErrnos {
		t.Run("surface/"+inject.Error(), func(t *testing.T) {
			base := t.TempDir()
			src := filepath.Join(base, "src")
			captureWriteFile(t, src, []byte("must not be copied\n"), 0o644)
			restore := swapCloneLeaf(func(int, int, string, int) error { return inject })
			defer restore()

			dst := filepath.Join(captureTree(t), "dst")
			err := captureRegularFile(src, dst, 0o644)
			if !errors.Is(err, inject) {
				t.Fatalf("err = %v, want %v surfaced", err, inject)
			}
			if _, statErr := os.Lstat(dst); !errors.Is(statErr, fs.ErrNotExist) {
				t.Errorf("destination exists after surfaced clone failure: %v", statErr)
			}
		})
	}
}

func TestCaptureRegularFileMissingSource(t *testing.T) {
	base := t.TempDir()
	dst := filepath.Join(captureTree(t), "dst")

	err := captureRegularFile(filepath.Join(base, "absent"), dst, 0o644)
	if !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("err = %v, want a not-exist error for the missing source", err)
	}
	if _, statErr := os.Lstat(dst); !errors.Is(statErr, fs.ErrNotExist) {
		t.Errorf("destination created despite missing source: %v", statErr)
	}
}

func TestCaptureRegularFileCreatePermissionSurfaces(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root bypasses directory permissions")
	}
	base := t.TempDir()
	src := filepath.Join(base, "src")
	captureWriteFile(t, src, []byte("unreadable destination dir\n"), 0o644)

	tree := captureTree(t)
	if err := os.Chmod(tree, 0o500); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(tree, 0o755)

	err := captureRegularFile(src, filepath.Join(tree, "dst"), 0o644)
	if !errors.Is(err, syscall.EACCES) {
		t.Fatalf("err = %v, want EACCES surfaced, not swallowed by a fallback", err)
	}
}
