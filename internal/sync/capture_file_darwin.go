//go:build darwin

package sync

import (
	"errors"
	"os"

	"golang.org/x/sys/unix"
)

func platformCloneFile(srcFD, dstDirFD int, dst string, flags int) error {
	// Darwin can follow a dangling destination symlink. The destination
	// namespace is caller-owned and private; reject any existing leaf.
	if _, err := os.Lstat(dst); !errors.Is(err, os.ErrNotExist) {
		if err == nil {
			return unix.EEXIST
		}
		return err
	}
	return unix.Fclonefileat(srcFD, dstDirFD, dst, flags|unix.CLONE_NOOWNERCOPY)
}
