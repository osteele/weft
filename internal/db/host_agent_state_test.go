package db

import (
	"strings"
	"testing"
	"time"
)

func TestHostAgentStatePreservesIndependentObservations(t *testing.T) {
	database := SetupTestDB(t)
	deployedAt := time.Unix(100, 0)
	runningAt := time.Unix(200, 0)

	if err := RecordHostAgentDeployment(database, "host-alpha", "deploy-v1", deployedAt); err != nil {
		t.Fatal(err)
	}
	if err := RecordHostAgentRuntime(database, "host-alpha", "running-v1", 1, runningAt); err != nil {
		t.Fatal(err)
	}
	if err := RecordHostAgentDeployment(database, "host-alpha", "deploy-v2", time.Unix(300, 0)); err != nil {
		t.Fatal(err)
	}

	states, err := ListHostAgentStates(database)
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 1 {
		t.Fatalf("states = %#v, want one", states)
	}
	got := states[0]
	if got.DeployedVersion != "deploy-v2" || got.DeployedObservedAt != 300 {
		t.Errorf("deployed observation = %q at %d", got.DeployedVersion, got.DeployedObservedAt)
	}
	if got.RunningVersion != "running-v1" || got.QueueProtocolVersion != 1 || got.RunningObservedAt != 200 {
		t.Errorf("running observation = %q protocol %d at %d", got.RunningVersion, got.QueueProtocolVersion, got.RunningObservedAt)
	}
}

func TestHostAgentStateRecordsLegacyRuntimeIdentity(t *testing.T) {
	database := SetupTestDB(t)
	if err := RecordHostAgentRuntime(database, "host-alpha", "", 0, time.Unix(200, 0)); err != nil {
		t.Fatal(err)
	}

	states, err := ListHostAgentStates(database)
	if err != nil {
		t.Fatal(err)
	}
	if len(states) != 1 || states[0].RunningObservedAt != 200 || states[0].QueueProtocolVersion != 0 {
		t.Fatalf("legacy observation = %#v", states)
	}
}

func TestHostAgentDeployFailurePersistsLatestBoundedRetry(t *testing.T) {
	database := SetupTestDB(t)
	longDetail := strings.Repeat("build exploded ", 120)
	if err := RecordHostAgentDeployment(database, "host-alpha", "deploy-v1", time.Unix(100, 0)); err != nil {
		t.Fatal(err)
	}
	if err := RecordHostAgentRuntime(database, "host-alpha", "running-v1", 1, time.Unix(200, 0)); err != nil {
		t.Fatal(err)
	}
	if err := RecordHostAgentDeployFailure(database, "host-alpha", "target-v2", longDetail, time.Unix(300, 0)); err != nil {
		t.Fatal(err)
	}

	state, err := GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state.DeployedVersion != "deploy-v1" || state.RunningVersion != "running-v1" {
		t.Fatalf("failure overwrote identity evidence: %#v", state)
	}
	if state.DeployTargetVersion != "target-v2" || state.DeployAttempts != 1 || state.DeployFailedAt != 300 {
		t.Fatalf("failure metadata = %#v", state)
	}
	if len(state.DeployLastError) > maxHostAgentDeployErrorBytes {
		t.Fatalf("deploy error length = %d, want <= %d", len(state.DeployLastError), maxHostAgentDeployErrorBytes)
	}
	if state.DeployNextRetryAt != 330 {
		t.Fatalf("next retry = %d, want 330", state.DeployNextRetryAt)
	}
	reopened, err := OpenForReading()
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.Close()
	reopenedState, err := GetHostAgentState(t.Context(), reopened, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if reopenedState == nil || reopenedState.DeployLastError != state.DeployLastError || reopenedState.DeployNextRetryAt != 330 {
		t.Fatalf("reopened deploy failure = %#v", reopenedState)
	}
}

func TestHostAgentDeployBackoffAndSourceChangeEligibility(t *testing.T) {
	database := SetupTestDB(t)
	if err := RecordHostAgentDeployFailure(database, "host-alpha", "target-v1", "compile failed", time.Unix(300, 0)); err != nil {
		t.Fatal(err)
	}
	if err := RecordHostAgentDeployFailure(database, "host-alpha", "target-v1", "still failed", time.Unix(330, 0)); err != nil {
		t.Fatal(err)
	}

	due, err := HostAgentDeployRetryDue(t.Context(), database, "host-alpha", "target-v1", time.Unix(389, 0))
	if err != nil {
		t.Fatal(err)
	}
	if due {
		t.Fatal("retry should remain in backoff before its boundary")
	}
	due, err = HostAgentDeployRetryDue(t.Context(), database, "host-alpha", "target-v1", time.Unix(390, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !due {
		t.Fatal("retry should become due at its boundary")
	}
	due, err = HostAgentDeployRetryDue(t.Context(), database, "host-alpha", "target-v2", time.Unix(331, 0))
	if err != nil {
		t.Fatal(err)
	}
	if !due {
		t.Fatal("changed desired source should be retry-eligible immediately")
	}
}

func TestClearHostAgentDeployFailureResetsBackoffWithoutErasingIdentity(t *testing.T) {
	database := SetupTestDB(t)
	if err := RecordHostAgentDeployment(database, "host-alpha", "deploy-v1", time.Unix(100, 0)); err != nil {
		t.Fatal(err)
	}
	if err := RecordHostAgentRuntime(database, "host-alpha", "running-v1", 1, time.Unix(200, 0)); err != nil {
		t.Fatal(err)
	}
	if err := RecordHostAgentDeployFailure(database, "host-alpha", "target-v2", "compile failed", time.Unix(300, 0)); err != nil {
		t.Fatal(err)
	}
	expected, err := GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if err := ClearHostAgentDeployFailure(database, "host-alpha", expected, time.Unix(400, 0)); err != nil {
		t.Fatal(err)
	}

	state, err := GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state.DeployedVersion != "deploy-v1" || state.DeployedObservedAt != 100 ||
		state.RunningVersion != "running-v1" || state.RunningObservedAt != 200 || state.QueueProtocolVersion != 1 {
		t.Fatalf("clear erased identity evidence: %#v", state)
	}
	if state.DeployTargetVersion != "" || state.DeployAttempts != 0 || state.DeployLastError != "" ||
		state.DeployFailedAt != 0 || state.DeployNextRetryAt != 0 {
		t.Fatalf("deploy failure not cleared: %#v", state)
	}
	due, err := HostAgentDeployRetryDue(t.Context(), database, "host-alpha", "target-v2", time.Unix(500, 0))
	if err != nil {
		t.Fatal(err)
	}
	if due {
		t.Fatal("recovered deployment should not remain eligible for failure retry")
	}
}

func TestClearHostAgentDeployFailureAfterInstallingDifferentTarget(t *testing.T) {
	for _, failedTarget := range []string{"target-a", ""} {
		t.Run("failed-target="+failedTarget, func(t *testing.T) {
			database := SetupTestDB(t)
			if err := RecordHostAgentDeployFailure(database, "host-alpha", failedTarget, "compile failed", time.Unix(300, 0)); err != nil {
				t.Fatal(err)
			}
			expected, err := GetHostAgentState(t.Context(), database, "host-alpha")
			if err != nil {
				t.Fatal(err)
			}
			if err := RecordHostAgentDeployment(database, "host-alpha", "target-b", time.Unix(400, 0)); err != nil {
				t.Fatal(err)
			}
			if err := ClearHostAgentDeployFailure(database, "host-alpha", expected, time.Unix(410, 0)); err != nil {
				t.Fatal(err)
			}
			state, err := GetHostAgentState(t.Context(), database, "host-alpha")
			if err != nil {
				t.Fatal(err)
			}
			if state.DeployLastError != "" || state.DeployAttempts != 0 || state.DeployNextRetryAt != 0 {
				t.Fatalf("prior target failure survived successful recovery: %#v", state)
			}
			if state.DeployedVersion != "target-b" || state.DeployedObservedAt != 400 {
				t.Fatalf("recovery erased newly installed identity: %#v", state)
			}
		})
	}
}

func TestClearHostAgentDeployFailureDoesNotEraseNewerFailure(t *testing.T) {
	for _, tc := range []struct {
		name        string
		target      string
		detail      string
		at          int64
		clearBefore bool
	}{
		{name: "same-target-new-attempt", target: "target-a", detail: "compile failed", at: 300},
		{name: "different-target", target: "target-b", detail: "compile failed", at: 300},
		{name: "same-target-after-recovery", target: "target-a", detail: "compile failed", at: 400, clearBefore: true},
		{name: "different-error-after-recovery", target: "target-a", detail: "restart failed", at: 300, clearBefore: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := SetupTestDB(t)
			if err := RecordHostAgentDeployFailure(database, "host-alpha", "target-a", "compile failed", time.Unix(300, 0)); err != nil {
				t.Fatal(err)
			}
			expected, err := GetHostAgentState(t.Context(), database, "host-alpha")
			if err != nil {
				t.Fatal(err)
			}
			if tc.clearBefore {
				if err := ClearHostAgentDeployFailure(database, "host-alpha", expected, time.Unix(300, 0)); err != nil {
					t.Fatal(err)
				}
			}
			if err := RecordHostAgentDeployFailure(database, "host-alpha", tc.target, tc.detail, time.Unix(tc.at, 0)); err != nil {
				t.Fatal(err)
			}
			newer, err := GetHostAgentState(t.Context(), database, "host-alpha")
			if err != nil {
				t.Fatal(err)
			}
			if err := ClearHostAgentDeployFailure(database, "host-alpha", expected, time.Unix(500, 0)); err != nil {
				t.Fatal(err)
			}
			state, err := GetHostAgentState(t.Context(), database, "host-alpha")
			if err != nil {
				t.Fatal(err)
			}
			if state == nil || *state != *newer {
				t.Fatalf("newer failure changed: got %#v, want %#v", state, newer)
			}
		})
	}
}

func TestClearHostAgentDeployFailureWithoutCapturedFailureDoesNothing(t *testing.T) {
	database := SetupTestDB(t)
	expected, err := GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if err := ClearHostAgentDeployFailure(database, "host-alpha", expected, time.Unix(100, 0)); err != nil {
		t.Fatal(err)
	}
	state, err := GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state != nil {
		t.Fatalf("success created a spurious state row: %#v", state)
	}
	if err := RecordHostAgentDeployment(database, "host-alpha", "target-a", time.Unix(200, 0)); err != nil {
		t.Fatal(err)
	}
	expected, err = GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if err := RecordHostAgentDeployFailure(database, "host-alpha", "target-a", "compile failed", time.Unix(300, 0)); err != nil {
		t.Fatal(err)
	}
	newer, err := GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	for _, captured := range []*HostAgentState{nil, expected} {
		if err := ClearHostAgentDeployFailure(database, "host-alpha", captured, time.Unix(400, 0)); err != nil {
			t.Fatal(err)
		}
		state, err = GetHostAgentState(t.Context(), database, "host-alpha")
		if err != nil {
			t.Fatal(err)
		}
		if state == nil || *state != *newer {
			t.Fatalf("success without captured failure changed state: got %#v, want %#v", state, newer)
		}
	}
}

func TestRecordHostQueueSupervisorObservation(t *testing.T) {
	database := SetupTestDB(t)
	observed := time.Unix(1234, 0)
	if err := RecordHostQueueSupervisor(database, "host-alpha", HostQueueSupervisorNotInstalled, "", observed); err != nil {
		t.Fatal(err)
	}
	state, err := GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state.QueueSupervisorState != HostQueueSupervisorNotInstalled || state.QueueSupervisorObservedAt != observed.Unix() || state.QueueSupervisorDetail != "" {
		t.Fatalf("supervisor observation = %q at %d detail %q", state.QueueSupervisorState, state.QueueSupervisorObservedAt, state.QueueSupervisorDetail)
	}
	if err := RecordHostQueueSupervisor(database, "host-alpha", HostQueueSupervisorNeedsGUI, "agent", observed.Add(time.Minute)); err != nil {
		t.Fatal(err)
	}
	state, err = GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state.QueueSupervisorState != HostQueueSupervisorNeedsGUI || state.QueueSupervisorDetail != "agent" {
		t.Fatalf("GUI-required observation = %+v", state)
	}
	if err := RecordHostQueueSupervisor(database, "host-alpha", HostQueueSupervisorUnknown, "agent", observed.Add(2*time.Minute)); err != nil {
		t.Fatal(err)
	}
	state, err = GetHostAgentState(t.Context(), database, "host-alpha")
	if err != nil {
		t.Fatal(err)
	}
	if state.QueueSupervisorState != HostQueueSupervisorUnknown || state.QueueSupervisorDetail != "" {
		t.Fatalf("unknown probe retained false install evidence: %+v", state)
	}
}
