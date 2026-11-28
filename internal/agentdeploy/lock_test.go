package agentdeploy

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/osteele/weft/internal/appdirs"
)

func TestDeploymentLockLifetimeAndHostIdentity(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	const host = "../../host/alpha"
	lock, err := AcquireDeploymentLock(host)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()
	stateDir, err := appdirs.StateDir()
	if err != nil {
		t.Fatal(err)
	}
	if filepath.Dir(lock.file.Name()) != filepath.Join(stateDir, "agent-deploy") {
		t.Fatalf("host escaped the lock directory: %s", lock.file.Name())
	}
	old := time.Now().Add(-time.Hour)
	if err := os.Chtimes(lock.file.Name(), old, old); err != nil {
		t.Fatal(err)
	}
	contender, err := AcquireDeploymentLock(host)
	if contender != nil {
		_ = contender.Close()
	}
	if !errors.Is(err, ErrDeploymentInProgress) {
		t.Fatalf("aged ongoing deployment admitted contender: %v", err)
	}
	other, err := AcquireDeploymentLock("../../host_alpha")
	if err != nil {
		t.Fatalf("distinct host identity contended: %v", err)
	}
	defer other.Close()

	// A contender can already have an open descriptor when the owner exits.
	// Releasing must keep that descriptor and later arrivals on the same inode.
	waitingFile, err := os.OpenFile(lock.file.Name(), os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer waitingFile.Close()
	if err := lock.Close(); err != nil {
		t.Fatal(err)
	}
	if err := syscall.Flock(int(waitingFile.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("waiter could not acquire released lock: %v", err)
	}
	contender, err = AcquireDeploymentLock(host)
	if contender != nil {
		_ = contender.Close()
	}
	if !errors.Is(err, ErrDeploymentInProgress) {
		t.Fatalf("new arrival bypassed original inode's owner: %v", err)
	}
	if err := waitingFile.Close(); err != nil {
		t.Fatal(err)
	}
	retry, err := AcquireDeploymentLock(host)
	if err != nil {
		t.Fatalf("retry after release: %v", err)
	}
	defer retry.Close()
}
