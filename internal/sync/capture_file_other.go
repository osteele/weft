//go:build !darwin

package sync

import "syscall"

func platformCloneFile(int, int, string, int) error {
	return syscall.ENOSYS
}
