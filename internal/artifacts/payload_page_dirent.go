//go:build darwin || linux

package artifacts

import (
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"unsafe"

	"golang.org/x/sys/unix"
)

func getPayloadDirectoryPage(file *os.File, offset int64, limit int) (payloadDirectoryPage, error) {
	var page payloadDirectoryPage
	if limit < 16 {
		return page, fmt.Errorf("payload directory enumeration budget must be at least 16")
	}
	if _, err := unix.Seek(int(file.Fd()), offset, io.SeekStart); err != nil {
		return page, err
	}
	var buffer [8192]byte
	const recordLengthOffset = int(unsafe.Offsetof(unix.Dirent{}.Reclen))
	const minimumRecordSize = (int(unsafe.Offsetof(unix.Dirent{}.Name)) + 2 + 7) &^ 7
	size := min(len(buffer), min(limit, automaticPayloadMaxEnumerated)*minimumRecordSize)
	n, err := readPayloadDirectoryNative(file, buffer[:size])
	if err != nil {
		return page, err
	}
	for position := 0; position < n; {
		if position+recordLengthOffset+2 > n {
			return page, fmt.Errorf("truncated native directory record")
		}
		length := int(binary.NativeEndian.Uint16(buffer[position+recordLengthOffset:]))
		if length < minimumRecordSize || length > n-position {
			return page, fmt.Errorf("invalid native directory record size")
		}
		page.Enumerated++
		position += length
	}
	if page.Enumerated > limit {
		return page, fmt.Errorf("native directory enumeration exceeded its budget")
	}
	_, _, page.Names = unix.ParseDirent(buffer[:n], -1, make([]string, 0, page.Enumerated))
	next, err := unix.Seek(int(file.Fd()), 0, io.SeekCurrent)
	if err != nil {
		return page, err
	}
	if n > 0 && next == offset {
		return page, fmt.Errorf("native directory cookie did not advance")
	}
	page.Next = next
	page.End = n == 0
	return page, nil
}
