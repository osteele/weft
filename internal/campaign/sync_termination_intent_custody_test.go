package campaign

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
	"github.com/osteele/weft/internal/r2"
)

// Termination-intent custody regressions: the sync path persists an R2
// termination-intent observation through the DB writer's merge policy
// (db.MergeObservedLaunchTerminationIntent) instead of blindly overwriting
// launches.termination_intent_json. Agent self-destruct markers
// (gracewait.go, ballast.go) omit provider and provider-instance identity,
// so an unqualified observation must not erase or rebind a provider-qualified
// destroy receipt or regress its destroy generation, while a first agent
// intent must still be adopted (ADR 0029).

// stubSyncMarkerHooks replaces every R2 marker fetch SyncInstanceState makes
// with deterministic empties; individual tests then set the termination
// intent observation. The OnStart probe reports present so the dud window
// never reaches for the container.
func stubSyncMarkerHooks(t *testing.T) {
	t.Helper()
	origPhase := syncFetchInstancePhase
	origBootstrap := syncFetchBootstrapStage
	origOnStartStage := syncFetchOnStartStage
	origHeartbeat := syncFetchHeartbeat
	origProgress := syncFetchJobProgress
	origIntent := syncFetchTermIntent
	origGrace := syncCheckR2GraceStatus
	origProbe := syncCheckOnStartProbe
	t.Cleanup(func() {
		syncFetchInstancePhase = origPhase
		syncFetchBootstrapStage = origBootstrap
		syncFetchOnStartStage = origOnStartStage
		syncFetchHeartbeat = origHeartbeat
		syncFetchJobProgress = origProgress
		syncFetchTermIntent = origIntent
		syncCheckR2GraceStatus = origGrace
		syncCheckOnStartProbe = origProbe
	})

	syncFetchInstancePhase = func(_ context.Context, _ *r2.Client, _ int64) string { return "" }
	syncFetchBootstrapStage = func(_ context.Context, _ *r2.Client, _ int64) string { return "" }
	syncFetchOnStartStage = func(_ context.Context, _ *r2.Client, _ int64) (string, *time.Time) { return "", nil }
	syncFetchHeartbeat = func(_ context.Context, _ *r2.Client, _ int64) (*HeartbeatSample, time.Duration) { return nil, 0 }
	syncFetchJobProgress = func(_ context.Context, _ *r2.Client, _ string, _ []*db.Job) (int64, int, int) { return 0, -1, 0 }
	syncCheckOnStartProbe = func(_ context.Context, _ *r2.Client, _ string) (bool, error) { return true, nil }
}

func seedCustodySyncLaunch(t *testing.T, database *sql.DB, providerID string) (*db.Launch, int64) {
	t.Helper()
	id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX 4090"})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if providerID != "" {
		if err := db.SetLaunchProviderID(database, id, providerID); err != nil {
			t.Fatalf("set provider id: %v", err)
		}
	}
	launch, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatalf("get launch: %v", err)
	}
	return launch, id
}

func seedCustodyDestroyReceipt(t *testing.T, database *sql.DB, instanceID int64, requestedAt time.Time) instanceintent.Marker {
	t.Helper()
	receipt := instanceintent.Marker{
		TerminalStatus:       db.LaunchStatusFailed,
		TerminationReason:    db.TerminationReasonInfraFailure,
		Provider:             "vastai",
		ProviderInstanceID:   "billable",
		State:                instanceintent.StateDestroying,
		RequestedAtUnix:      requestedAt.Unix(),
		DestroyStartedAtUnix: requestedAt.Unix(),
		DestroyAttempts:      1,
	}
	if err := db.UpdateLaunchTerminationIntent(database, instanceID, &receipt); err != nil {
		t.Fatalf("seed destroy receipt: %v", err)
	}
	return receipt
}

// TestSyncInstanceState_PreservesQualifiedDestroyReceipt: a provider-less
// agent marker must not overwrite a persisted provider-qualified destroy
// receipt, even when the observation is newer. Destroying must not regress
// to open, and the destroy generation (started time, attempts, identity)
// must survive intact.
func TestSyncInstanceState_PreservesQualifiedDestroyReceiptOverProviderlessMarker(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	stubSyncMarkerHooks(t)

	ci, id := seedCustodySyncLaunch(t, database, "billable")
	receipt := seedCustodyDestroyReceipt(t, database, id, time.Now().Add(-2*time.Minute))

	// The agent re-announced its own self-destruct decision after the
	// reconciler had already claimed the destroy and stamped the receipt.
	syncFetchTermIntent = func(_ context.Context, _ *r2.Client, _ int64) (*instanceintent.Marker, error) {
		return &instanceintent.Marker{
			TerminalStatus:    db.LaunchStatusFailed,
			TerminationReason: db.TerminationReasonPhaseStall,
			Phase:             "grace",
			JobID:             7,
			State:             instanceintent.StateOpen,
			RequestedAtUnix:   time.Now().Unix(),
		}, nil
	}

	synced := SyncInstanceState(context.Background(), database, ci, nil, &r2.Client{}, nil, JobState{}, SyncInstanceStateOpts{})

	stored, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if stored.TerminationIntent == nil {
		t.Fatal("persisted receipt was erased")
	}
	if *stored.TerminationIntent != receipt {
		t.Fatalf("observation overwrote the persisted receipt:\n got %+v\nwant %+v", *stored.TerminationIntent, receipt)
	}
	if synced.TerminationIntent == nil || *synced.TerminationIntent != receipt {
		t.Fatalf("synced view shows the observation, not the persisted receipt: %+v", synced.TerminationIntent)
	}
	if ci.TerminationIntent == nil || *ci.TerminationIntent != receipt {
		t.Fatalf("in-memory launch view shows the observation, not the persisted receipt: %+v", ci.TerminationIntent)
	}
}

// TestSyncInstanceState_RefusesConflictingIdentityObservation: an observation
// that positively names a different provider or provider instance than the
// bound receipt is refused with a diagnostic; the receipt is untouched.
func TestSyncInstanceState_RefusesConflictingIdentityObservation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		provider   string
		instanceID string
	}{
		{name: "different provider", provider: "runpod", instanceID: "billable"},
		{name: "different instance", provider: "vastai", instanceID: "other-instance"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			stubSyncMarkerHooks(t)

			ci, id := seedCustodySyncLaunch(t, database, "billable")
			receipt := seedCustodyDestroyReceipt(t, database, id, time.Now().Add(-2*time.Minute))

			syncFetchTermIntent = func(_ context.Context, _ *r2.Client, _ int64) (*instanceintent.Marker, error) {
				return &instanceintent.Marker{
					TerminalStatus:     db.LaunchStatusFailed,
					TerminationReason:  db.TerminationReasonPhaseStall,
					Provider:           tc.provider,
					ProviderInstanceID: tc.instanceID,
					State:              instanceintent.StateOpen,
					RequestedAtUnix:    time.Now().Unix(),
				}, nil
			}

			synced := SyncInstanceState(context.Background(), database, ci, nil, &r2.Client{}, nil, JobState{}, SyncInstanceStateOpts{})

			stored, err := db.GetLaunch(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if stored.TerminationIntent == nil || *stored.TerminationIntent != receipt {
				t.Fatalf("conflicting observation changed the persisted receipt: %+v", stored.TerminationIntent)
			}
			if synced.TerminationIntent == nil || *synced.TerminationIntent != receipt {
				t.Fatalf("synced view adopted the conflicting observation: %+v", synced.TerminationIntent)
			}
		})
	}
}

// TestSyncInstanceState_NewerReceiptWinsOverStaleObservation: an observation
// fetched before a newer receipt was written must not displace it — the
// persisted receipt (even unqualified) wins ties and stale observations.
func TestSyncInstanceState_NewerReceiptWinsOverStaleObservation(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	stubSyncMarkerHooks(t)

	ci, id := seedCustodySyncLaunch(t, database, "billable")
	receipt := instanceintent.Marker{
		TerminalStatus:       db.LaunchStatusCancelled,
		TerminationReason:    db.TerminationReasonCancelled,
		Provider:             "vastai",
		ProviderInstanceID:   "billable",
		State:                instanceintent.StateOpen,
		RequestedAtUnix:      time.Now().Add(-30 * time.Second).Unix(),
		DestroyStartedAtUnix: time.Now().Add(-25 * time.Second).Unix(),
	}
	if err := db.UpdateLaunchTerminationIntent(database, id, &receipt); err != nil {
		t.Fatalf("seed newer receipt: %v", err)
	}

	// Stale observation: fetched before the receipt above was persisted.
	syncFetchTermIntent = func(_ context.Context, _ *r2.Client, _ int64) (*instanceintent.Marker, error) {
		return &instanceintent.Marker{
			TerminalStatus:    db.LaunchStatusFailed,
			TerminationReason: db.TerminationReasonDiskFull,
			State:             instanceintent.StateOpen,
			RequestedAtUnix:   time.Now().Add(-90 * time.Second).Unix(),
		}, nil
	}

	synced := SyncInstanceState(context.Background(), database, ci, nil, &r2.Client{}, nil, JobState{}, SyncInstanceStateOpts{})

	stored, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if stored.TerminationIntent == nil || *stored.TerminationIntent != receipt {
		t.Fatalf("stale observation displaced the newer persisted receipt:\n got %+v\nwant %+v", stored.TerminationIntent, receipt)
	}
	if synced.TerminationIntent == nil || *synced.TerminationIntent != receipt {
		t.Fatalf("synced view shows the stale observation, not the persisted receipt: %+v", synced.TerminationIntent)
	}
}

// TestSyncInstanceState_AdoptsInitialAgentIntent: with no receipt yet, the
// first agent marker is adopted (ADR 0029 autonomous lifecycle) and bound to
// the launch's positively-bound provider identity. A launch row without a
// bound provider instance adopts the marker without inventing one.
func TestSyncInstanceState_AdoptsInitialAgentIntent(t *testing.T) {
	for _, tc := range []struct {
		name               string
		rowProviderID      string
		wantProviderID     string
		wantRequestedStamp bool
	}{
		{name: "bound row", rowProviderID: "billable", wantProviderID: "billable", wantRequestedStamp: true},
		{name: "unbound row", rowProviderID: "", wantProviderID: "", wantRequestedStamp: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			stubSyncMarkerHooks(t)

			ci, id := seedCustodySyncLaunch(t, database, tc.rowProviderID)

			// Exactly the shape gracewait.go/ballast.go write: decision
			// facts, no provider identity.
			requestedAt := time.Now().Add(-time.Minute)
			syncFetchTermIntent = func(_ context.Context, _ *r2.Client, _ int64) (*instanceintent.Marker, error) {
				return &instanceintent.Marker{
					TerminalStatus:    db.LaunchStatusFailed,
					TerminationReason: db.TerminationReasonDiskFull,
					Phase:             "running:7",
					JobID:             7,
					State:             instanceintent.StateOpen,
					RequestedAtUnix:   requestedAt.Unix(),
				}, nil
			}

			synced := SyncInstanceState(context.Background(), database, ci, nil, &r2.Client{}, nil, JobState{}, SyncInstanceStateOpts{})

			stored, err := db.GetLaunch(database, id)
			if err != nil {
				t.Fatal(err)
			}
			adopted := stored.TerminationIntent
			if adopted == nil || adopted.EffectiveState() != instanceintent.StateOpen {
				t.Fatalf("agent intent was not adopted: %+v", stored.TerminationIntent)
			}
			if adopted.Provider != "vastai" || adopted.ProviderInstanceID != tc.wantProviderID {
				t.Fatalf("adopted intent identity = %q/%q, want vastai/%q", adopted.Provider, adopted.ProviderInstanceID, tc.wantProviderID)
			}
			if adopted.TerminalStatus != db.LaunchStatusFailed || adopted.TerminationReason != db.TerminationReasonDiskFull ||
				adopted.Phase != "running:7" || adopted.JobID != 7 || adopted.RequestedAtUnix != requestedAt.Unix() {
				t.Fatalf("adopted intent lost the agent's decision facts: %+v", adopted)
			}
			if tc.wantRequestedStamp && stored.TerminationRequestedAt == nil {
				t.Fatal("adoption did not stamp termination_requested_at")
			}
			if synced.TerminationIntent == nil || *synced.TerminationIntent != *adopted {
				t.Fatalf("synced view does not match the adopted receipt: %+v vs %+v", synced.TerminationIntent, adopted)
			}
		})
	}
}
