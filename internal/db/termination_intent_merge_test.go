package db

import (
	"database/sql"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/instanceintent"
)

// Focused tests for the DB writer's observed-termination-intent merge
// policy. The sync path must be able to persist an agent's R2 marker without
// letting it erase, rebind, or regress a provider-qualified destroy receipt;
// see MergeObservedLaunchTerminationIntent for the authority policy.

func seedMergeLaunch(t *testing.T, database *sql.DB, providerID string) int64 {
	t.Helper()
	id, err := CreateLaunch(database, &Launch{Status: LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX 4090"})
	if err != nil {
		t.Fatal(err)
	}
	if providerID != "" {
		if err := SetLaunchProviderID(database, id, providerID); err != nil {
			t.Fatal(err)
		}
	}
	return id
}

func TestMergeObservedTerminationIntentAdoption(t *testing.T) {
	t.Run("binds row identity and stamps request time", func(t *testing.T) {
		database := setupTestDB(t)
		defer database.Close()
		id := seedMergeLaunch(t, database, "billable")
		requestedAt := time.Now().Add(-time.Minute).Unix()
		receipt, applied, err := MergeObservedLaunchTerminationIntent(database, id, &instanceintent.Marker{
			TerminalStatus: LaunchStatusFailed, TerminationReason: TerminationReasonDiskFull,
			State: instanceintent.StateOpen, RequestedAtUnix: requestedAt,
		})
		if err != nil || !applied {
			t.Fatalf("merge = applied %v, err %v; want adoption", applied, err)
		}
		if receipt.Provider != "vastai" || receipt.ProviderInstanceID != "billable" {
			t.Fatalf("adopted receipt identity = %q/%q, want vastai/billable", receipt.Provider, receipt.ProviderInstanceID)
		}
		stored, err := GetLaunch(database, id)
		if err != nil {
			t.Fatal(err)
		}
		if stored.TerminationIntent == nil || *stored.TerminationIntent != *receipt {
			t.Fatalf("persisted receipt = %+v, want %+v", stored.TerminationIntent, receipt)
		}
		if stored.TerminationRequestedAt == nil || *stored.TerminationRequestedAt != requestedAt {
			t.Fatalf("termination_requested_at = %v, want %d", stored.TerminationRequestedAt, requestedAt)
		}
	})

	t.Run("unbound row adopts without inventing identity", func(t *testing.T) {
		database := setupTestDB(t)
		defer database.Close()
		id := seedMergeLaunch(t, database, "")
		receipt, applied, err := MergeObservedLaunchTerminationIntent(database, id, &instanceintent.Marker{
			TerminalStatus: LaunchStatusFailed, State: instanceintent.StateOpen, RequestedAtUnix: time.Now().Unix(),
		})
		if err != nil || !applied {
			t.Fatalf("merge = applied %v, err %v; want adoption", applied, err)
		}
		if receipt.Provider != "vastai" || receipt.ProviderInstanceID != "" {
			t.Fatalf("adopted receipt identity = %q/%q, want vastai with no invented instance ID", receipt.Provider, receipt.ProviderInstanceID)
		}
	})

	t.Run("conflicting claim against bound row is refused", func(t *testing.T) {
		database := setupTestDB(t)
		defer database.Close()
		id := seedMergeLaunch(t, database, "billable")
		_, applied, err := MergeObservedLaunchTerminationIntent(database, id, &instanceintent.Marker{
			TerminalStatus: LaunchStatusFailed, Provider: "runpod",
			State: instanceintent.StateOpen, RequestedAtUnix: time.Now().Unix(),
		})
		if !errors.Is(err, ErrTerminationIntentIdentityConflict) {
			t.Fatalf("merge error = %v, want identity conflict", err)
		}
		if applied {
			t.Fatal("conflicting observation was applied")
		}
		stored, err := GetLaunch(database, id)
		if err != nil {
			t.Fatal(err)
		}
		if stored.TerminationIntent != nil {
			t.Fatalf("refused observation was persisted: %+v", stored.TerminationIntent)
		}
	})

	t.Run("terminal launch adopts nothing", func(t *testing.T) {
		database := setupTestDB(t)
		defer database.Close()
		id := seedMergeLaunch(t, database, "billable")
		if err := UpdateLaunchStatus(database, id, LaunchStatusFailed, TerminationReasonJobFailure); err != nil {
			t.Fatal(err)
		}
		_, applied, err := MergeObservedLaunchTerminationIntent(database, id, &instanceintent.Marker{
			TerminalStatus: LaunchStatusFailed, State: instanceintent.StateOpen, RequestedAtUnix: time.Now().Unix(),
		})
		if err != nil || applied {
			t.Fatalf("terminal adoption = applied %v, err %v; want deferred", applied, err)
		}
		stored, err := GetLaunch(database, id)
		if err != nil {
			t.Fatal(err)
		}
		if stored.TerminationIntent != nil {
			t.Fatalf("terminal launch grew a receipt: %+v", stored.TerminationIntent)
		}
	})
}

func TestMergeObservedTerminationIntentKeepsPersistedReceipt(t *testing.T) {
	seed := func(t *testing.T, database *sql.DB) (int64, instanceintent.Marker) {
		t.Helper()
		id := seedMergeLaunch(t, database, "billable")
		// Absolute unix seconds derived from one base so subtests can pin
		// stale/tie/newer observations without second-boundary flake.
		base := time.Now().Add(-10 * time.Minute).Unix()
		receipt := instanceintent.Marker{
			TerminalStatus: LaunchStatusFailed, TerminationReason: TerminationReasonInfraFailure,
			Provider: "vastai", ProviderInstanceID: "billable",
			State:           instanceintent.StateDestroying,
			RequestedAtUnix: base + 120, DestroyStartedAtUnix: base + 120,
			DestroyAttempts: 1,
		}
		if err := UpdateLaunchTerminationIntent(database, id, &receipt); err != nil {
			t.Fatal(err)
		}
		return id, receipt
	}

	t.Run("regressing generation is deferred", func(t *testing.T) {
		database := setupTestDB(t)
		defer database.Close()
		id, receipt := seed(t, database)
		returned, applied, err := MergeObservedLaunchTerminationIntent(database, id, &instanceintent.Marker{
			TerminalStatus: LaunchStatusFailed, State: instanceintent.StateOpen, RequestedAtUnix: time.Now().Unix(),
		})
		if err != nil || applied {
			t.Fatalf("merge = applied %v, err %v; want deferred", applied, err)
		}
		if returned == nil || *returned != receipt {
			t.Fatalf("returned receipt = %+v, want unchanged %+v", returned, receipt)
		}
		stored, err := GetLaunch(database, id)
		if err != nil {
			t.Fatal(err)
		}
		if *stored.TerminationIntent != receipt {
			t.Fatalf("receipt regressed: %+v", stored.TerminationIntent)
		}
	})

	t.Run("stale and tied observations are deferred", func(t *testing.T) {
		for _, tc := range []struct {
			name          string
			observedAt    int64
			observedState instanceintent.State
		}{
			{name: "stale", observedAt: 0, observedState: instanceintent.StateOpen},
			{name: "tie", observedAt: 120, observedState: instanceintent.StateDestroying},
		} {
			t.Run(tc.name, func(t *testing.T) {
				database := setupTestDB(t)
				defer database.Close()
				id, receipt := seed(t, database)
				_, applied, err := MergeObservedLaunchTerminationIntent(database, id, &instanceintent.Marker{
					TerminalStatus: LaunchStatusFailed, State: tc.observedState,
					RequestedAtUnix: receipt.RequestedAtUnix + tc.observedAt - 120,
				})
				if err != nil || applied {
					t.Fatalf("merge = applied %v, err %v; want deferred", applied, err)
				}
				stored, err := GetLaunch(database, id)
				if err != nil {
					t.Fatal(err)
				}
				if *stored.TerminationIntent != receipt {
					t.Fatalf("receipt changed: %+v", stored.TerminationIntent)
				}
			})
		}
	})

	t.Run("conflicting identity against receipt is refused", func(t *testing.T) {
		database := setupTestDB(t)
		defer database.Close()
		id, receipt := seed(t, database)
		returned, applied, err := MergeObservedLaunchTerminationIntent(database, id, &instanceintent.Marker{
			TerminalStatus: LaunchStatusFailed, ProviderInstanceID: "other-instance",
			State: instanceintent.StateOpen, RequestedAtUnix: time.Now().Unix(),
		})
		if !errors.Is(err, ErrTerminationIntentIdentityConflict) {
			t.Fatalf("merge error = %v, want identity conflict", err)
		}
		if applied {
			t.Fatal("conflicting observation was applied")
		}
		if returned == nil || *returned != receipt {
			t.Fatalf("conflict did not return the persisted receipt: %+v", returned)
		}
	})

	t.Run("conflicting identity against row when receipt unqualified is refused", func(t *testing.T) {
		database := setupTestDB(t)
		defer database.Close()
		id := seedMergeLaunch(t, database, "billable")
		receipt := instanceintent.Marker{
			TerminalStatus: LaunchStatusFailed, State: instanceintent.StateOpen,
			RequestedAtUnix: time.Now().Add(-time.Minute).Unix(),
		}
		if err := UpdateLaunchTerminationIntent(database, id, &receipt); err != nil {
			t.Fatal(err)
		}
		if _, applied, err := MergeObservedLaunchTerminationIntent(database, id, &instanceintent.Marker{
			TerminalStatus: LaunchStatusFailed, Provider: "runpod",
			State: instanceintent.StateOpen, RequestedAtUnix: time.Now().Unix(),
		}); !errors.Is(err, ErrTerminationIntentIdentityConflict) || applied {
			t.Fatalf("merge = applied %v, err %v; want identity conflict", applied, err)
		}
		stored, err := GetLaunch(database, id)
		if err != nil {
			t.Fatal(err)
		}
		if *stored.TerminationIntent != receipt {
			t.Fatalf("receipt changed: %+v", stored.TerminationIntent)
		}
	})
}

func TestMergeObservedTerminationIntentTracksSameDecisionProgress(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	id := seedMergeLaunch(t, database, "billable")
	requestedAt := time.Now().Add(-2 * time.Minute).Unix()
	observation := instanceintent.Marker{
		TerminalStatus: LaunchStatusFailed, TerminationReason: TerminationReasonDiskFull,
		Phase: "grace", JobID: 7, State: instanceintent.StateOpen, RequestedAtUnix: requestedAt,
	}
	if _, _, err := MergeObservedLaunchTerminationIntent(database, id, &observation); err != nil {
		t.Fatal(err)
	}
	for _, state := range []instanceintent.State{instanceintent.StateDestroying, instanceintent.StateSucceeded} {
		observation.State = state
		observation.DestroyStartedAtUnix = requestedAt + 5
		observation.DestroyAttempts = 1
		observation.LastAttemptAtUnix = requestedAt + 5
		if state == instanceintent.StateSucceeded {
			observation.DestroySucceededAtUnix = requestedAt + 30
		}
		if _, _, err := MergeObservedLaunchTerminationIntent(database, id, &observation); err != nil {
			t.Fatal(err)
		}
		stored, err := GetLaunch(database, id)
		if err != nil {
			t.Fatal(err)
		}
		receipt := stored.TerminationIntent
		if receipt == nil || receipt.EffectiveState() != state {
			t.Fatalf("same-decision self-destruct progress was lost: got %+v, want %s", receipt, state)
		}
		if receipt.Provider != "vastai" || receipt.ProviderInstanceID != "billable" ||
			receipt.RequestedAtUnix != requestedAt || receipt.DestroyStartedAtUnix != requestedAt+5 ||
			receipt.DestroySucceededAtUnix != observation.DestroySucceededAtUnix {
			t.Fatalf("same-decision receipt lost identity, generation or destroy event time: %+v", receipt)
		}
		if state == instanceintent.StateDestroying {
			localFailure := *receipt
			localFailure.DestroyAttempts = 2
			localFailure.LastAttemptAtUnix = requestedAt + 20
			localFailure.LastError = "temporary provider failure"
			if err := UpdateLaunchTerminationIntent(database, id, &localFailure); err != nil {
				t.Fatal(err)
			}
		} else if receipt.LastError != "" || receipt.DestroyAttempts != 2 || receipt.LastAttemptAtUnix != requestedAt+20 {
			t.Fatalf("successful observation retained an obsolete error or regressed local attempts: %+v", receipt)
		}
	}
}

func TestMergeObservedTerminationIntentPreservesInFlightGeneration(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	id := seedMergeLaunch(t, database, "billable")
	requestedAt := time.Now().Add(-2 * time.Minute).Unix()
	receipt := instanceintent.Marker{
		TerminalStatus: LaunchStatusFailed, TerminationReason: TerminationReasonDiskFull,
		Provider: "vastai", ProviderInstanceID: "billable",
		Phase: "grace", JobID: 7, State: instanceintent.StateDestroying,
		RequestedAtUnix: requestedAt, DestroyStartedAtUnix: requestedAt + 5, DestroyAttempts: 1,
	}
	if err := UpdateLaunchTerminationIntent(database, id, &receipt); err != nil {
		t.Fatal(err)
	}
	otherDecision := receipt
	otherDecision.Provider, otherDecision.ProviderInstanceID = "", ""
	otherDecision.RequestedAtUnix = requestedAt + 30
	otherDecision.State = instanceintent.StateSucceeded
	otherDecision.DestroySucceededAtUnix = requestedAt + 40
	if _, _, err := MergeObservedLaunchTerminationIntent(database, id, &otherDecision); err != nil {
		t.Fatal(err)
	}
	stored, err := GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if stored.TerminationIntent == nil || *stored.TerminationIntent != receipt {
		t.Fatalf("another decision replaced the in-flight destroy generation: got %+v, want %+v", stored.TerminationIntent, receipt)
	}
}

func TestTerminalTransitionRejectsDifferentDecisionAtSameTimestamp(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	id := seedMergeLaunch(t, database, "billable")
	observed := instanceintent.Marker{
		Provider: "vastai", ProviderInstanceID: "billable", State: instanceintent.StateSucceeded,
		TerminalStatus: LaunchStatusFailed, TerminationReason: TerminationReasonDiskFull,
		RequestedAtUnix: time.Now().Add(-time.Minute).Unix(), DestroyAttempts: 1,
	}
	current := observed
	current.TerminationReason = TerminationReasonInfraFailure
	if err := UpdateLaunchTerminationIntent(database, id, &current); err != nil {
		t.Fatal(err)
	}
	_, err := ApplyLaunchTerminalTransition(database, id, LaunchTerminalTransition{
		Status: LaunchStatusFailed, TerminationReason: observed.TerminationReason,
		TerminationIntent: &observed,
	})
	if !errors.Is(err, ErrTerminationIntentIdentityConflict) {
		t.Fatalf("terminal transition accepted a different decision at the same timestamp: %v", err)
	}
	stored, err := GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if stored.IsTerminal() || stored.TerminationIntent == nil || *stored.TerminationIntent != current {
		t.Fatalf("rejected transition altered the current decision: status=%s receipt=%+v", stored.Status, stored.TerminationIntent)
	}
}
