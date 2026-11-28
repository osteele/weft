package cmd

import (
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/spf13/cobra"
)

func TestFinishAgentDeployRecoveryRetriesFailedRestart(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "host-alpha"
	if err := db.RecordHostAgentDeployFailure(database, host, "version-a", "old restart failed", time.Now()); err != nil {
		t.Fatal(err)
	}
	expected, err := db.GetHostAgentState(t.Context(), database, host)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.RecordHostAgentDeployment(database, host, "version-b", time.Now()); err != nil {
		t.Fatal(err)
	}

	// The binary is already installed, but an existing tmux session still
	// requires a restart. Failure must retain a diagnostic for the new target.
	restartErr := errors.New("restart transport unavailable")
	err = finishAgentDeployRecovery(database, host, "version-b", expected, false, false, func() error {
		return restartErr
	})
	if !errors.Is(err, restartErr) {
		t.Fatalf("recovery error = %v, want restart failure", err)
	}
	failed, err := db.GetHostAgentState(t.Context(), database, host)
	if err != nil {
		t.Fatal(err)
	}
	if failed.DeployLastError != restartErr.Error() || failed.DeployTargetVersion != "version-b" {
		t.Fatalf("restart failure was lost: %+v", failed)
	}

	// An explicit manual retry is immediate, even while automatic retry is
	// backed off. Recovery must actually signal the existing runner.
	restarted := false
	if err := finishAgentDeployRecovery(database, host, "version-b", failed, false, false, func() error {
		restarted = true
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	state, err := db.GetHostAgentState(t.Context(), database, host)
	if err != nil {
		t.Fatal(err)
	}
	if !restarted || state.DeployLastError != "" || state.DeployNextRetryAt != 0 {
		t.Fatalf("manual retry did not recover: restarted=%v state=%+v", restarted, state)
	}
}

func TestFinishAgentDeployRecoveryClearsCapturedOlderTarget(t *testing.T) {
	for _, started := range []bool{false, true} {
		name := "existing-runner"
		if started {
			name = "newly-started-runner"
		}
		t.Run(name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			const host = "host-alpha"
			if err := db.RecordHostAgentDeployFailure(database, host, "version-a", "restart failed", time.Now()); err != nil {
				t.Fatal(err)
			}
			expected, err := db.GetHostAgentState(t.Context(), database, host)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.RecordHostAgentDeployment(database, host, "version-b", time.Now()); err != nil {
				t.Fatal(err)
			}
			restarted := false
			if err := finishAgentDeployRecovery(database, host, "version-b", expected, true, started, func() error {
				restarted = true
				return nil
			}); err != nil {
				t.Fatal(err)
			}
			state, err := db.GetHostAgentState(t.Context(), database, host)
			if err != nil {
				t.Fatal(err)
			}
			if restarted == started || state.DeployLastError != "" || state.DeployedVersion != "version-b" {
				t.Fatalf("recovery failed: started=%v restarted=%v state=%+v", started, restarted, state)
			}
		})
	}
}

func TestFinishAgentDeployRecoveryPreservesNewerFailure(t *testing.T) {
	database := db.SetupTestDB(t)
	const host = "host-alpha"
	when := time.Now()
	if err := db.RecordHostAgentDeployFailure(database, host, "version-a", "restart failed", when); err != nil {
		t.Fatal(err)
	}
	expected, err := db.GetHostAgentState(t.Context(), database, host)
	if err != nil {
		t.Fatal(err)
	}
	if err := finishAgentDeployRecovery(database, host, "version-a", expected, false, false, func() error {
		// Same target, error, and timestamp, but a newer failure generation.
		return db.RecordHostAgentDeployFailure(database, host, "version-a", "restart failed", when)
	}); err != nil {
		t.Fatal(err)
	}
	state, err := db.GetHostAgentState(t.Context(), database, host)
	if err != nil {
		t.Fatal(err)
	}
	if state.DeployLastError != "restart failed" || state.DeployAttempts != expected.DeployAttempts+1 {
		t.Fatalf("newer failure was erased: %+v", state)
	}
}

func TestFinishAgentDeployRecoveryRestartsNewBinaryWithoutPriorFailure(t *testing.T) {
	restartErr := errors.New("restart failed")
	if err := finishAgentDeployRecovery(nil, "host-alpha", "version-b", nil, true, false, func() error {
		return restartErr
	}); !errors.Is(err, restartErr) {
		t.Fatalf("new binary did not require restart: %v", err)
	}
	if err := finishAgentDeployRecovery(nil, "host-alpha", "version-b", nil, false, false, func() error {
		t.Fatal("unchanged healthy runner should not restart")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}

func TestQueueUpdateHonorsSharedDeploymentLock(t *testing.T) {
	t.Setenv("XDG_STATE_HOME", t.TempDir())
	inventory.UseTestHosts(t)
	database := setupDaemonTestDB(t)
	const host = "host-alpha"
	when := time.Now().Add(-time.Hour)
	if err := db.RecordHostAgentDeployFailure(database, host, "", "old deployment failure", when); err != nil {
		t.Fatal(err)
	}
	lock, err := agentdeploy.AcquireDeploymentLock(host)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Close()

	// Admission must fail before source discovery or SSH, even when the prior
	// failure and its retry boundary are older than the former lease lifetime.
	if err := runQueueUpdate(&cobra.Command{}, []string{host}); !errors.Is(err, agentdeploy.ErrDeploymentInProgress) {
		t.Fatalf("queue update bypassed shared deployment lock: %v", err)
	}
	state, err := db.GetHostAgentState(t.Context(), database, host)
	if err != nil || state == nil || state.DeployAttempts != 1 || state.DeployLastError != "old deployment failure" {
		t.Fatalf("manual contention changed failure state: %+v, err=%v", state, err)
	}
}
