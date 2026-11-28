package db

// Kernel-owned publication lease locks.
//
// POSIX advisory locks (flock) are the retained custody evidence for a
// publication fence or use lease: the lock on the exact retained lease file
// is acquired BEFORE the durable row is registered and the file is held
// until explicit completion, so registration is serialized and the custody
// trail stays inspectable across crashes. The kernel reclaims the lock on
// process death, but a freed lock, a missing file, or PID absence is never
// treated as proof that a consumer is gone: the durable row is the liveness
// observation, and only an explicit Close completes a read or a sealed
// capture (unknown custody keeps a matching fence held). This is the same
// mechanism the migration lock in backup.go uses; like that lock file, a
// fence's lease file is retained and never deleted, so two holders can
// never lock different inodes.

import (
	"errors"
	"syscall"
)

// lockPublicationLeaseFile takes an exclusive non-blocking advisory lock on
// an open lease file. EWOULDBLOCK means another live holder owns it.
func lockPublicationLeaseFile(fd uintptr) error {
	return flockPublicationFile(int(fd), syscall.LOCK_EX|syscall.LOCK_NB)
}

// unlockPublicationLeaseFile releases an exclusive advisory lock.
func unlockPublicationLeaseFile(fd uintptr) error {
	return flockPublicationFile(int(fd), syscall.LOCK_UN)
}

func flockPublicationFile(fd, flags int) error {
	for {
		err := syscall.Flock(fd, flags)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}
