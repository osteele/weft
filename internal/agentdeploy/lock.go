package agentdeploy

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"

	"github.com/osteele/weft/internal/appdirs"
)

// ErrDeploymentInProgress means another operation holds this host's deployment lock.
var ErrDeploymentInProgress = errors.New("agent deploy already in progress")

// DeploymentLock serializes deployment through runner restart. Closing it or
// exiting the process releases ownership; elapsed time never does.
type DeploymentLock struct {
	file *os.File
}

// AcquireDeploymentLock attempts nonblocking admission in the shared CLI/daemon
// namespace. The caller must close the lock after deployment and runner recovery.
func AcquireDeploymentLock(host string) (*DeploymentLock, error) {
	stateDir, err := appdirs.StateDir()
	if err != nil {
		return nil, fmt.Errorf("agent deploy lock: %w", err)
	}
	dir := filepath.Join(stateDir, "agent-deploy")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("create agent deploy lock directory: %w", err)
	}
	// Hash the complete host identity so separators and traversal components
	// cannot escape the directory or alias another host's sanitized name.
	path := filepath.Join(dir, fmt.Sprintf("%x.lock", sha256.Sum256([]byte(host))))
	file, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("open agent deploy lock for %s: %w", host, err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = file.Close()
		if errors.Is(err, syscall.EWOULDBLOCK) {
			return nil, fmt.Errorf("%w for %s", ErrDeploymentInProgress, host)
		}
		return nil, fmt.Errorf("lock agent deployment for %s: %w", host, err)
	}
	return &DeploymentLock{file: file}, nil
}

// Close releases ownership but keeps the file: unlinking would let a new caller
// lock a different inode while another process still holds the original one.
func (l *DeploymentLock) Close() error {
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
