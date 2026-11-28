//go:build darwin

package sync

import (
	"bytes"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// Verify a successful real kernel clone, not merely copy-equivalent bytes.
func TestCaptureRegularFileNativeDarwinClone(t *testing.T) {
	base := t.TempDir()
	src := filepath.Join(base, "src")
	body := []byte("cloned by fclonefileat\n")
	captureWriteFile(t, src, body, 0o600) // source mode differs from the requested mode below

	var leafErr error
	called := false
	nativeClone := cloneLeaf
	restore := swapCloneLeaf(func(srcFd, dstDirFd int, dst string, flags int) error {
		called = true
		leafErr = nativeClone(srcFd, dstDirFd, dst, flags)
		return leafErr
	})
	defer restore()

	dst := filepath.Join(captureTree(t), "dst")
	if err := captureRegularFile(src, dst, 0o741); err != nil {
		if leafErr != nil && isCloneFallbackErr(leafErr) {
			t.Skipf("filesystem does not support clones; not a native clone proof: %v", leafErr)
		}
		t.Fatal(err)
	}
	if !called {
		t.Fatal("capture bypassed the native clone syscall")
	}
	if leafErr != nil {
		t.Fatalf("clone leaf reported %v but capture succeeded", leafErr)
	}

	got, err := os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Errorf("cloned bytes = %q, want %q", got, body)
	}

	info, err := os.Stat(dst)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o741 {
		t.Errorf("cloned mode = %v, want 0741 (fclonefileat copies the source mode; capture must apply the requested mode on top)", info.Mode().Perm())
	}

	srcInfo, err := os.Stat(src)
	if err != nil {
		t.Fatal(err)
	}
	if os.SameFile(srcInfo, info) {
		t.Fatal("clone result shares the source inode; fclonefileat must produce a distinct inode, not a hardlink")
	}
	if dstStat, ok := info.Sys().(*syscall.Stat_t); ok && dstStat.Nlink != 1 {
		t.Errorf("clone destination link count = %d, want 1 (no hardlink)", dstStat.Nlink)
	}

	// The clone is a copy-on-write snapshot: later in-place source writes
	// must not alter the captured bytes.
	if err := os.WriteFile(src, []byte("mutated after capture\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err = os.ReadFile(dst)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, body) {
		t.Errorf("cloned bytes after in-place source edit = %q, want %q", got, body)
	}
}
