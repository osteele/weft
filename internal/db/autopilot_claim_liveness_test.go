package db

import (
	"database/sql"
	"testing"
	"time"
)

// seedStaleClaim records runner pid on host with a heartbeat two minutes old.
func seedStaleClaim(t *testing.T, pid int, host string) *sql.DB {
	t.Helper()
	database := setupTestDB(t)
	if claimed, _, _, err := TryClaimAutopilotPass(database, pid, "runner", host, 30*time.Second, BinaryIdentity{Path: "/bin/weft"}); err != nil || !claimed {
		t.Fatalf("seed claim: %v / %v", err, claimed)
	}
	stale := time.Now().Add(-2 * time.Minute).Unix()
	if _, err := database.Exec(`UPDATE autopilot_state SET pass_started_at=?, last_heartbeat=? WHERE id=1`, stale, stale); err != nil {
		t.Fatalf("age heartbeat: %v", err)
	}
	return database
}

func claimWith(t *testing.T, database *sql.DB, pid int, host string, state RunnerProcessState, seen *int) bool {
	t.Helper()
	claimed, _, _, err := TryClaimAutopilotPassWithOptions(database, pid, "challenger", host, 30*time.Second, BinaryIdentity{}, AutopilotClaimOptions{
		RunnerProcessState: func(p int, _ BinaryIdentity) RunnerProcessState {
			if seen != nil {
				*seen = p
			}
			return state
		},
	})
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	return claimed
}

// wb396: a heartbeat that is late is not proof the runner is gone. A live
// same-host runner keeps its claim however old the heartbeat looks.
func TestAutopilotClaimKeepsStaleClaimOfLiveSameHostRunner(t *testing.T) {
	database := seedStaleClaim(t, 100, "host-a")
	var checked int
	if claimWith(t, database, 200, "host-a", RunnerProcessAlive, &checked) {
		t.Fatal("took over a live runner's claim on heartbeat age alone")
	}
	if checked != 100 {
		t.Fatalf("liveness consulted for pid %d, want the recorded runner 100", checked)
	}
	state, err := LoadAutopilotState(database)
	if err != nil {
		t.Fatal(err)
	}
	if state.ActiveRunnerPID != 100 {
		t.Fatalf("ActiveRunnerPID = %d, want 100 retained", state.ActiveRunnerPID)
	}
}

// An unobserved runner is unknown, and taking over is an overwrite that needs
// positive evidence.
func TestAutopilotClaimKeepsStaleClaimWhenRunnerStateUnknown(t *testing.T) {
	database := seedStaleClaim(t, 100, "host-a")
	if claimWith(t, database, 200, "host-a", RunnerProcessUnknown, nil) {
		t.Fatal("took over a claim whose runner could not be observed")
	}
}

func TestAutopilotClaimTakesOverWhenRunnerConfirmedGone(t *testing.T) {
	database := seedStaleClaim(t, 100, "host-a")
	if !claimWith(t, database, 200, "host-a", RunnerProcessGone, nil) {
		t.Fatal("did not take over a claim whose runner is confirmed gone")
	}
	state, err := LoadAutopilotState(database)
	if err != nil {
		t.Fatal(err)
	}
	if state.ActiveRunnerPID != 200 {
		t.Fatalf("ActiveRunnerPID = %d, want 200", state.ActiveRunnerPID)
	}
}

// A runner recorded on another host cannot be probed from here, so its claim
// is still reclaimed on the age bound and the probe is not consulted.
func TestAutopilotClaimOtherHostRunnerStillTimeBounded(t *testing.T) {
	database := seedStaleClaim(t, 100, "host-b")
	var checked int
	if !claimWith(t, database, 200, "host-a", RunnerProcessAlive, &checked) {
		t.Fatal("did not reclaim a stale claim recorded on another host")
	}
	if checked != 0 {
		t.Fatalf("probed pid %d for a runner on another host", checked)
	}
}

// A fresh claim is never taken over, whatever the probe says.
func TestAutopilotClaimFreshClaimNotConsultedOrTaken(t *testing.T) {
	database := setupTestDB(t)
	if claimed, _, _, err := TryClaimAutopilotPass(database, 100, "runner", "host-a", 30*time.Second, BinaryIdentity{}); err != nil || !claimed {
		t.Fatalf("seed claim: %v / %v", err, claimed)
	}
	consulted := false
	claimed, _, _, err := TryClaimAutopilotPassWithOptions(database, 200, "challenger", "host-a", 30*time.Second, BinaryIdentity{}, AutopilotClaimOptions{
		RunnerProcessState: func(int, BinaryIdentity) RunnerProcessState { consulted = true; return RunnerProcessGone },
	})
	if err != nil || claimed || consulted {
		t.Fatalf("claimed=%v consulted=%v err=%v, want a held fresh claim and no probe", claimed, consulted, err)
	}
}

func ageHeartbeat(t *testing.T, database *sql.DB, age time.Duration) {
	t.Helper()
	stale := time.Now().Add(-age).Unix()
	if _, err := database.Exec(`UPDATE autopilot_state SET pass_started_at=?, last_heartbeat=? WHERE id=1`, stale, stale); err != nil {
		t.Fatalf("age heartbeat: %v", err)
	}
}

// A runner whose release failed stays alive and never heartbeats again. Its
// claim is held while the silence is within the ceiling and reclaimed from
// the living process once it is past it, so the slot cannot be blocked until
// the process exits.
func TestAutopilotClaimLiveRunnerHoldHasACeiling(t *testing.T) {
	const staleAfter = 30 * time.Second
	ceiling := liveRunnerHoldFactor * staleAfter

	for _, state := range []RunnerProcessState{RunnerProcessAlive, RunnerProcessUnknown} {
		database := seedStaleClaim(t, 100, "host-a")

		ageHeartbeat(t, database, ceiling-time.Minute)
		if claimWith(t, database, 200, "host-a", state, nil) {
			t.Fatalf("state %v: reclaimed inside the ceiling", state)
		}

		ageHeartbeat(t, database, ceiling+time.Minute)
		if !claimWith(t, database, 200, "host-a", state, nil) {
			t.Fatalf("state %v: still held past the ceiling by a runner that cannot heartbeat", state)
		}
		loaded, err := LoadAutopilotState(database)
		if err != nil {
			t.Fatal(err)
		}
		if loaded.ActiveRunnerPID != 200 {
			t.Fatalf("state %v: ActiveRunnerPID = %d, want 200", state, loaded.ActiveRunnerPID)
		}
	}
}
