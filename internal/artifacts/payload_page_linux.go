//go:build linux

package artifacts

import (
	"os"

	"golang.org/x/sys/unix"
)

func readPayloadDirectoryNative(file *os.File, buffer []byte) (int, error) {
	return unix.ReadDirent(int(file.Fd()), buffer)
}
