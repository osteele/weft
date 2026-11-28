//go:build darwin

package artifacts

import (
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

// The kernel exposes seekable directory cookies. x/sys's compatibility
// Getdirentries instead skips from the start in userspace, which is O(n).
func readPayloadDirectoryNative(file *os.File, buffer []byte) (int, error) {
	var base uintptr
	n, _, errno := unix.Syscall6(unix.SYS_GETDIRENTRIES64, file.Fd(), uintptr(unsafe.Pointer(&buffer[0])), uintptr(len(buffer)), uintptr(unsafe.Pointer(&base)), 0, 0)
	if errno != 0 {
		return 0, errno
	}
	return int(n), nil
}
