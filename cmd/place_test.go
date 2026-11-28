package cmd

import (
	"errors"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/orchestration"
	"github.com/spf13/cobra"
)

func TestPlaceCommandsExposeMinSurvival(t *testing.T) {
	for _, args := range [][]string{
		{"place", "--help"},
		{"job", "place", "--help"},
	} {
		cmd, _, err := rootCmd.Find(args)
		if err != nil {
			t.Fatalf("find %v: %v", args, err)
		}
		if cmd == nil {
			t.Fatalf("find %v returned nil command", args)
		}
		if cmd.Flags().Lookup("min-survival") == nil {
			t.Fatalf("%q missing --min-survival", cmd.CommandPath())
		}
	}
}

func TestJobPlaceMinSurvivalFeedsLaunchOptions(t *testing.T) {
	oldMinSurvival := instanceLaunchMinSurvival
	defer func() { instanceLaunchMinSurvival = oldMinSurvival }()

	cmd, _, err := rootCmd.Find([]string{"job", "place", "--help"})
	if err != nil {
		t.Fatalf("find job place: %v", err)
	}
	if err := cmd.Flags().Set("min-survival", "0"); err != nil {
		t.Fatalf("set min-survival: %v", err)
	}

	opts := parseLaunchOpts()
	if opts.MinSurvival != 0 {
		t.Fatalf("MinSurvival = %v, want 0", opts.MinSurvival)
	}
}

func TestPlaceLeaseRunsWhileAutopilotPaused(t *testing.T) {
	database := db.SetupTestDB(t)
	if _, err := db.PauseAutopilot(database, "tester", "manual hold"); err != nil {
		t.Fatalf("PauseAutopilot: %v", err)
	}
	called := false
	if err := runPlaceWithAutopilotLease(nil, func() error {
		called = true
		return nil
	}); err != nil {
		t.Fatalf("runPlaceWithAutopilotLease: %v", err)
	}
	if !called {
		t.Fatal("manual place body was not called")
	}
	paused, err := db.IsAutopilotPaused(database)
	if err != nil {
		t.Fatalf("IsAutopilotPaused: %v", err)
	}
	if !paused {
		t.Fatal("manual place must not clear sticky autopilot pause")
	}
}

func TestPlaceLeaseRejectsActiveAutopilotPass(t *testing.T) {
	database := db.SetupTestDB(t)
	runner := orchestration.NewAutopilotRunner(database, "test-autopilot")
	if err := runner.TryAcquire(); err != nil {
		t.Fatalf("seed autopilot acquire: %v", err)
	}
	defer runner.Release(0, "", nil)

	err := runPlaceWithAutopilotLease(nil, func() error {
		t.Fatal("manual place body should not run while autopilot owns the pass slot")
		return nil
	})
	if err == nil {
		t.Fatal("runPlaceWithAutopilotLease succeeded, want busy error")
	}
	if !strings.Contains(err.Error(), "autopilot is placing") {
		t.Fatalf("error = %q, want autopilot busy message", err)
	}
	if !strings.Contains(err.Error(), "test-autopilot") {
		t.Fatalf("error = %q, want active runner label", err)
	}
}

func TestInstanceLaunchDryRunDoesNotClaimPlacementSlot(t *testing.T) {
	database := db.SetupTestDB(t)
	runner := orchestration.NewAutopilotRunner(database, "test-autopilot")
	if err := runner.TryAcquire(); err != nil {
		t.Fatalf("seed autopilot acquire: %v", err)
	}
	defer runner.Release(0, "", nil)

	oldDryRun := instanceLaunchDryRun
	oldRun := runInstanceLaunchFunc
	t.Cleanup(func() {
		instanceLaunchDryRun = oldDryRun
		runInstanceLaunchFunc = oldRun
	})
	instanceLaunchDryRun = true
	called := false
	runInstanceLaunchFunc = func(*cobra.Command, []string) (launchWatch, error) {
		called = true
		return nil, nil
	}

	if err := runInstanceLaunchWithManualLease(nil, nil); err != nil {
		t.Fatalf("runInstanceLaunchWithManualLease dry-run: %v", err)
	}
	if !called {
		t.Fatal("dry-run launch did not reach plan preview body")
	}
}

func TestInstanceLaunchNoWaitReturnsBusyWithoutRunning(t *testing.T) {
	database := db.SetupTestDB(t)
	runner := orchestration.NewAutopilotRunner(database, "test-autopilot")
	if err := runner.TryAcquire(); err != nil {
		t.Fatalf("seed autopilot acquire: %v", err)
	}
	defer runner.Release(0, "", nil)

	oldDryRun := instanceLaunchDryRun
	oldNoWait := instanceLaunchNoWait
	oldRun := runInstanceLaunchFunc
	t.Cleanup(func() {
		instanceLaunchDryRun = oldDryRun
		instanceLaunchNoWait = oldNoWait
		runInstanceLaunchFunc = oldRun
	})
	instanceLaunchDryRun = false
	instanceLaunchNoWait = true
	runInstanceLaunchFunc = func(*cobra.Command, []string) (launchWatch, error) {
		t.Fatal("mutating launch body should not run while placement slot is busy")
		return nil, nil
	}

	err := runInstanceLaunchWithManualLease(nil, nil)
	if err == nil {
		t.Fatal("runInstanceLaunchWithManualLease succeeded, want busy error")
	}
	if !strings.Contains(err.Error(), "placement slot is idle") {
		t.Fatalf("error = %q, want no-wait busy hint", err)
	}
}

// wb358: a slot claim that times out on database lock contention while a pass
// is writing is waited out like a busy slot, not reported as a failure.
func TestPlaceLeaseWaitsThroughDatabaseLockContention(t *testing.T) {
	db.SetupTestDB(t)
	prev := acquirePlacementSlot
	t.Cleanup(func() { acquirePlacementSlot = prev })
	attempts := 0
	acquirePlacementSlot = func(*orchestration.AutopilotRunner) error {
		attempts++
		if attempts == 1 {
			return errors.New("claim autopilot pass: database remained locked: context deadline exceeded (last error: database is locked (5) (SQLITE_BUSY))")
		}
		return nil
	}
	called := false
	if err := runPlacementWithAutopilotLease(nil, "manual-test", "", false, func() error {
		called = true
		return nil
	}); err != nil {
		t.Fatalf("placement failed on transient lock contention: %v", err)
	}
	if !called || attempts != 2 {
		t.Fatalf("called=%v attempts=%d, want the body to run after one retry", called, attempts)
	}
}

// The post-launch watch places nothing: it runs after the placement slot is
// released, so autopilot can place while a launched instance is watched.
func TestInstanceLaunchWatchRunsAfterPlacementSlotRelease(t *testing.T) {
	database := db.SetupTestDB(t)
	oldDryRun, oldNoWait, oldRun := instanceLaunchDryRun, instanceLaunchNoWait, runInstanceLaunchFunc
	t.Cleanup(func() {
		instanceLaunchDryRun, instanceLaunchNoWait, runInstanceLaunchFunc = oldDryRun, oldNoWait, oldRun
	})
	instanceLaunchDryRun, instanceLaunchNoWait = false, true
	watched := false
	runInstanceLaunchFunc = func(*cobra.Command, []string) (launchWatch, error) {
		return func() error {
			watched = true
			other := orchestration.NewAutopilotRunner(database, "test-autopilot")
			if err := other.TryAcquire(); err != nil {
				t.Errorf("placement slot still held during the post-launch watch: %v", err)
				return nil
			}
			return other.Release(0, "", nil)
		}, nil
	}
	if err := runInstanceLaunchWithManualLease(nil, nil); err != nil {
		t.Fatalf("launch: %v", err)
	}
	if !watched {
		t.Fatal("fixture: the post-launch watch did not run")
	}
}
