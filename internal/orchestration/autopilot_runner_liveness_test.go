package orchestration

import (
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func TestAutopilotRunnerProcessState(t *testing.T) {
	self, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	pid := os.Getpid()

	if got := autopilotRunnerProcessState(pid, db.BinaryIdentity{Path: self}); got != db.RunnerProcessAlive {
		t.Errorf("live runner running its recorded binary = %v, want alive", got)
	}
	if got := autopilotRunnerProcessState(pid, db.BinaryIdentity{}); got != db.RunnerProcessAlive {
		t.Errorf("live runner with no recorded binary = %v, want alive (cannot tell reuse)", got)
	}
	// The pid exists but now runs a different program: it was reused after
	// the recorded runner exited.
	if got := autopilotRunnerProcessState(pid, db.BinaryIdentity{Path: "/opt/weft/some-other-binary"}); got != db.RunnerProcessGone {
		t.Errorf("reused pid = %v, want gone", got)
	}
}

func TestAutopilotRunnerProcessStateExitedProcessIsGone(t *testing.T) {
	cmd := exec.Command("true")
	if err := cmd.Run(); err != nil {
		t.Skipf("cannot run true: %v", err)
	}
	pid := cmd.Process.Pid
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if autopilotRunnerProcessState(pid, db.BinaryIdentity{Path: "/bin/true"}) == db.RunnerProcessGone {
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("exited pid %d was not reported gone", pid)
}
