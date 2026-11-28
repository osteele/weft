package cmd

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"github.com/osteele/weft/internal/secrets"
)

const (
	secretStoreLockTimeout = 2 * time.Minute
	secretStoreLockPoll    = 25 * time.Millisecond
)

// secretStoreLock serializes every Weft writer of one secret store: env
// imports from admission through commit or rollback, weft secret set/remove,
// and secret migrate. The flock belongs to one open file description, so a
// holder must not acquire it again.
type secretStoreLock struct {
	file *os.File
}

func acquireSecretStoreLockForImports(imports []pendingSecretImport) (*secretStoreLock, error) {
	if len(imports) == 0 {
		return nil, nil
	}
	return acquireSecretStoreLockFor(secretStoreLockTimeout)
}

// withSecretStoreLock runs one store mutation under the store lock.
func withSecretStoreLock(mutate func() error) error {
	lock, err := acquireSecretStoreLockFor(secretStoreLockTimeout)
	if err != nil {
		return err
	}
	mutateErr := mutate()
	if closeErr := lock.Close(); closeErr != nil {
		return errors.Join(mutateErr, fmt.Errorf("release secret store lock: %w", closeErr))
	}
	return mutateErr
}

func acquireSecretStoreLockFor(timeout time.Duration) (*secretStoreLock, error) {
	path, err := secrets.StoreLockPath()
	if err != nil {
		return nil, fmt.Errorf("resolve secret store lock: %w", err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("create secret store lock directory: %w", err)
	}
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open secret store lock: %w", err)
	}

	deadline := time.Now().Add(timeout)
	for {
		err = syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if err == nil {
			return &secretStoreLock{file: file}, nil
		}
		if !errors.Is(err, syscall.EWOULDBLOCK) && !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EINTR) {
			_ = file.Close()
			return nil, fmt.Errorf("acquire secret store lock: %w", err)
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			_ = file.Close()
			return nil, fmt.Errorf("another weft process is writing secrets: timed out waiting for the secret store lock after %s", timeout)
		}
		delay := secretStoreLockPoll
		if remaining < delay {
			delay = remaining
		}
		time.Sleep(delay)
	}
}

func (l *secretStoreLock) Close() error {
	if l == nil || l.file == nil {
		return nil
	}
	err := syscall.Flock(int(l.file.Fd()), syscall.LOCK_UN)
	if closeErr := l.file.Close(); err == nil {
		err = closeErr
	}
	l.file = nil
	return err
}
