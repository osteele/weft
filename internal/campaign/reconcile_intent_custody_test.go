package campaign

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
)

func TestSafetyNetDoesNotSettleCrossProviderSameIDReceipt(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	id := seedCustodyTerminalLaunch(t, database, "same-id", &instanceintent.Marker{
		Provider: "runpod", ProviderInstanceID: "same-id", State: instanceintent.StateDestroying,
		RequestedAtUnix: time.Now().Add(-time.Minute).Unix(),
	})
	var destroys int
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc:    func(string) (*cloud.Instance, error) { return nil, cloud.ErrInstanceNotFound },
		DestroyInstanceFunc: func(string) error { destroys++; return nil },
	}
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if destroys != 0 {
		t.Fatalf("destroy calls = %d, want 0", destroys)
	}
	if result.Reconciled != 0 {
		t.Fatalf("reconciled = %d, want 0", result.Reconciled)
	}
	launch, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if launch.TerminationIntent.Provider != "runpod" || launch.TerminationIntent.DestroySucceededAtUnix != 0 {
		t.Fatalf("conflicting receipt was changed: %+v", launch.TerminationIntent)
	}
}

func seedCustodyTerminalLaunch(t *testing.T, database *sql.DB, providerID string, marker *instanceintent.Marker) int64 {
	t.Helper()
	id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX 4090"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, id, providerID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchStatus(database, id, db.LaunchStatusFailed, db.TerminationReasonJobFailure); err != nil {
		t.Fatal(err)
	}
	if marker != nil {
		if err := db.UpdateLaunchTerminationIntent(database, id, marker); err != nil {
			t.Fatal(err)
		}
	}
	return id
}

func TestSafetyNetFailedTerminalDestroyRemainsPending(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	id := seedCustodyTerminalLaunch(t, database, "billable", &instanceintent.Marker{
		Provider: "vastai", ProviderInstanceID: "billable", State: instanceintent.StateDestroying,
		RequestedAtUnix: time.Now().Add(-time.Minute).Unix(),
	})
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc:    func(string) (*cloud.Instance, error) { return &cloud.Instance{Status: cloud.ProviderStatusExited}, nil },
		DestroyInstanceFunc: func(string) error { return context.DeadlineExceeded },
	}
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Reconciled != 0 {
		t.Fatalf("reconciled = %d, want 0", result.Reconciled)
	}
	launch, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if launch.TerminationIntent.DestroySucceededAtUnix != 0 || launch.TerminationIntent.EffectiveState() != instanceintent.StateDestroying {
		t.Fatalf("intent = %+v, want pending", launch.TerminationIntent)
	}
}

func TestSafetyNetUnknownAndNilLookupDoNotSettle(t *testing.T) {
	for _, tc := range []struct {
		name string
		show func(string) (*cloud.Instance, error)
	}{
		{name: "network", show: func(string) (*cloud.Instance, error) { return nil, context.DeadlineExceeded }},
		{name: "nil nil", show: func(string) (*cloud.Instance, error) { return nil, nil }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			id := seedCustodyTerminalLaunch(t, database, "unknown", &instanceintent.Marker{Provider: "vastai", ProviderInstanceID: "unknown", State: instanceintent.StateDestroying})
			client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ShowInstanceFunc: tc.show,
				DestroyInstanceFunc: func(string) error { t.Error("destroy called on unknown observation"); return nil }}
			result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if result.Reconciled != 0 {
				t.Fatalf("reconciled = %d, want 0", result.Reconciled)
			}
			launch, err := db.GetLaunch(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if launch.TerminationIntent.DestroySucceededAtUnix != 0 {
				t.Fatal("unknown observation stamped success")
			}
		})
	}
}

// seedCustodyLiveLaunch creates a nonterminal running launch with an attached
// queued job and the given receipt, so an entry-path reconcile pass reaches
// checkTerminationIntent with live jobs and budget still at stake.
func seedCustodyLiveLaunch(t *testing.T, database *sql.DB, providerID string, marker *instanceintent.Marker) (int64, int64) {
	t.Helper()
	id, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX 4090"})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, id, providerID); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "custody", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, id); err != nil {
		t.Fatal(err)
	}
	if marker != nil {
		if err := db.UpdateLaunchTerminationIntent(database, id, marker); err != nil {
			t.Fatal(err)
		}
	}
	return id, jobID
}

// The entry path (reconcileOneInstance) must not settle a launch on a
// confirmed-absent provider observation when the persisted receipt names
// another provider with the same text ID: the vastai ID going absent is not
// authority to stamp the runpod receipt, transition the launch's jobs, or
// release its rental budget.
func TestReconcileEntryPathDoesNotSettleCrossProviderReceipt(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()

	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "custody-budget", "")
	if err != nil {
		t.Fatal(err)
	}
	budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_750_000, 250_000)
	if err != nil {
		t.Fatal(err)
	}
	const providerID = "shared-id-4711"
	id, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusRunning, Provider: "vastai", GPUSpec: "RTX 4090", RentalBudgetID: budget.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetLaunchProviderID(database, id, providerID); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobLaunchID(database, jobID, id); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchTerminationIntent(database, id, &instanceintent.Marker{
		Provider: "runpod", ProviderInstanceID: providerID,
		TerminalStatus: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonDiskFull,
		State:           instanceintent.StateDestroying,
		RequestedAtUnix: time.Now().Add(-time.Minute).Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	attemptID, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
		BudgetID: budget.ID, LaunchID: id,
		ReservationKey: "custody-reservation", Label: "custody-reservation",
		Provider: "vastai", ReservationMicros: 300_000, HourlyRateMicros: 140_000,
		CreatedAt: time.Now().UTC().Truncate(time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptAllocation(database, attemptID, providerID); err != nil {
		t.Fatal(err)
	}

	var destroys int
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) { return nil, nil },
		ShowInstanceFunc:     func(string) (*cloud.Instance, error) { return nil, cloud.ErrInstanceNotFound },
		DestroyInstanceFunc:  func(string) error { destroys++; return nil },
	}
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if destroys != 0 {
		t.Fatalf("destroy calls = %d, want 0", destroys)
	}
	if result.Reconciled != 0 {
		t.Fatalf("reconciled = %d, want 0 (custody refusal defers the action)", result.Reconciled)
	}
	launch, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if launch.Status != db.LaunchStatusRunning {
		t.Fatalf("launch status = %q, want still %q", launch.Status, db.LaunchStatusRunning)
	}
	if launch.TerminationIntent == nil || launch.TerminationIntent.Provider != "runpod" || launch.TerminationIntent.DestroySucceededAtUnix != 0 {
		t.Fatalf("conflicting receipt was changed: %+v", launch.TerminationIntent)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LaunchID == nil || *job.LaunchID != id || job.Status != db.StatusQueued {
		t.Fatalf("job = status %s, launch %v; want queued and still attached to launch %d", job.Status, job.LaunchID, id)
	}
	attempt, err := db.GetRentalCreateAttempt(database, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if attempt.State != db.RentalAttemptAllocated {
		t.Fatalf("rental attempt state = %q, want retained %q", attempt.State, db.RentalAttemptAllocated)
	}
}

// A receipt generation replaced while the provider is being observed must
// refuse the reconcile pass's stale expectation: the CAS declines, and the
// terminal transition is deferred instead of executing against whichever
// generation the pass happened to load.
func TestReconcileEntryPathDefersOnReplacedReceiptGeneration(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	id, jobID := seedCustodyLiveLaunch(t, database, "gen-race-1", &instanceintent.Marker{
		Provider: "vastai", ProviderInstanceID: "gen-race-1",
		TerminalStatus: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonDiskFull,
		State:           instanceintent.StateDestroying,
		RequestedAtUnix: time.Now().Add(-time.Minute).Unix(),
	})

	replaced := false
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) { return nil, nil },
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			if !replaced {
				replaced = true
				// Another writer replaces the receipt generation during the
				// provider observation window.
				if err := db.UpdateLaunchTerminationIntent(database, id, &instanceintent.Marker{
					Provider: "vastai", ProviderInstanceID: "gen-race-1",
					TerminalStatus: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonInfraFailure,
					State:           instanceintent.StateDestroying,
					RequestedAtUnix: time.Now().Unix(),
				}); err != nil {
					t.Error(err)
				}
			}
			return nil, cloud.ErrInstanceNotFound
		},
		DestroyInstanceFunc: func(string) error {
			t.Error("destroy must not run against a replaced receipt generation")
			return nil
		},
	}
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Reconciled != 0 {
		t.Fatalf("reconciled = %d, want 0 (CAS refusal defers the action)", result.Reconciled)
	}
	launch, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if launch.Status != db.LaunchStatusRunning {
		t.Fatalf("launch status = %q, want still %q", launch.Status, db.LaunchStatusRunning)
	}
	if launch.TerminationIntent == nil ||
		launch.TerminationIntent.TerminationReason != db.TerminationReasonInfraFailure ||
		launch.TerminationIntent.DestroySucceededAtUnix != 0 {
		t.Fatalf("replaced receipt generation was mutated by reconcile: %+v", launch.TerminationIntent)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LaunchID == nil || *job.LaunchID != id {
		t.Fatalf("job launch = %v, want still attached to launch %d", job.LaunchID, id)
	}
}

// Ordinary confirmed absence over a matching active receipt still settles:
// the launch transitions terminal, the receipt stamps succeeded, and the
// pass is counted exactly once — the safety net must not recount the launch
// it saw transitioned earlier in the same pass.
func TestReconcileEntryPathMatchingConfirmedAbsenceSettles(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	id, jobID := seedCustodyLiveLaunch(t, database, "settle-ok-1", &instanceintent.Marker{
		Provider: "vastai", ProviderInstanceID: "settle-ok-1",
		TerminalStatus: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonDiskFull,
		State:           instanceintent.StateDestroying,
		RequestedAtUnix: time.Now().Add(-time.Minute).Unix(),
	})

	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) { return nil, nil },
		ShowInstanceFunc:     func(string) (*cloud.Instance, error) { return nil, cloud.ErrInstanceNotFound },
		DestroyInstanceFunc: func(string) error {
			t.Error("confirmed-absent resource must not be destroyed again")
			return nil
		},
	}
	result, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if result.Reconciled != 1 {
		t.Fatalf("reconciled = %d, want exactly 1 (settle once; no safety-net recount)", result.Reconciled)
	}
	launch, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if launch.Status != db.LaunchStatusFailed {
		t.Fatalf("launch status = %q, want %q", launch.Status, db.LaunchStatusFailed)
	}
	if launch.TerminationIntent == nil || launch.TerminationIntent.DestroySucceededAtUnix == 0 ||
		launch.TerminationIntent.EffectiveState() != instanceintent.StateSucceeded {
		t.Fatalf("receipt = %+v, want succeeded", launch.TerminationIntent)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LaunchID != nil {
		t.Fatalf("job launch = %d, want detached after settlement", *job.LaunchID)
	}
	if job.Status != db.StatusQueued {
		t.Fatalf("job status = %q, want requeued", job.Status)
	}
}

func TestReconcileLaunches_RecoversRentalSettlementAfterDestroyStamp(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "settlement-recovery", "")
	if err != nil {
		t.Fatal(err)
	}
	budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_750_000, 250_000)
	if err != nil {
		t.Fatal(err)
	}
	// The create is reserved while the launch is launching; it fails after.
	id, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusLaunching, Provider: "vastai", GPUSpec: "RTX 4090", RentalBudgetID: budget.ID,
	})
	if err != nil {
		t.Fatal(err)
	}
	const providerID = "settlement-recovery"
	if err := db.SetLaunchProviderID(database, id, providerID); err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateLaunchTerminationIntent(database, id, &instanceintent.Marker{
		Provider: "vastai", ProviderInstanceID: providerID, State: instanceintent.StateSucceeded,
		TerminalStatus: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonInfraFailure,
		RequestedAtUnix:        time.Now().Add(-2 * time.Minute).Unix(),
		DestroySucceededAtUnix: time.Now().Add(-time.Minute).Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	attemptID, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
		BudgetID: budget.ID, LaunchID: id, Provider: "vastai",
		ReservationKey: "settlement-recovery", Label: "settlement-recovery",
		ReservationMicros: 300_000, HourlyRateMicros: 140_000,
		CreatedAt: time.Now().UTC().Truncate(time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptAllocation(database, attemptID, providerID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE launches SET status = ? WHERE id = ?`, db.LaunchStatusFailed, id); err != nil {
		t.Fatal(err)
	}
	client := &cloud.MockClient{
		ProviderVal:          cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) { return nil, nil },
		ShowInstanceFunc:     func(string) (*cloud.Instance, error) { return nil, cloud.ErrInstanceNotFound },
	}
	if _, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil); err != nil {
		t.Fatal(err)
	}
	attempt, err := db.GetRentalCreateAttempt(database, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if attempt.State != db.RentalAttemptGone {
		t.Fatalf("confirmed-gone rental reservation retained after its destroy stamp: state=%s", attempt.State)
	}
}

func TestReconcileEntryPathDefersOnReplacedSucceededReceipt(t *testing.T) {
	database := setupTestDB(t)
	defer database.Close()
	id, jobID := seedCustodyLiveLaunch(t, database, "settled-generation", &instanceintent.Marker{
		Provider: "vastai", ProviderInstanceID: "settled-generation",
		TerminalStatus: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonDiskFull,
		State: instanceintent.StateSucceeded, RequestedAtUnix: time.Now().Add(-time.Minute).Unix(),
		DestroySucceededAtUnix: time.Now().Add(-30 * time.Second).Unix(),
	})
	client := &cloud.MockClient{
		ProviderVal:          cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) { return nil, nil },
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			err := db.UpdateLaunchTerminationIntent(database, id, &instanceintent.Marker{
				Provider: "vastai", ProviderInstanceID: "settled-generation",
				TerminalStatus: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonInfraFailure,
				State: instanceintent.StateDestroying, RequestedAtUnix: time.Now().Unix(),
			})
			if err != nil {
				t.Error(err)
			}
			return nil, cloud.ErrInstanceNotFound
		},
	}
	if _, err := NewReconciler().ReconcileLaunches(context.Background(), database, []cloud.Client{client}, nil); err != nil {
		t.Fatal(err)
	}
	launch, err := db.GetLaunch(database, id)
	if err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if launch.IsTerminal() || job.LaunchID == nil || *job.LaunchID != id {
		t.Fatalf("stale succeeded receipt finalized a replaced decision: launch=%s job_launch=%v", launch.Status, job.LaunchID)
	}
}

func TestTerminationIntentActionRefusesForeignObservation(t *testing.T) {
	launch := &db.Launch{Provider: "vastai", ProviderInstanceID: "same-text-id"}
	for _, observed := range []instanceintent.Marker{
		{Provider: "runpod", ProviderInstanceID: "same-text-id"},
		{Provider: "vastai", ProviderInstanceID: "other-resource"},
	} {
		observed.TerminalStatus = db.LaunchStatusFailed
		observed.State = instanceintent.StateSucceeded
		action := NewReconciler().checkTerminationIntent(launch, nil, &observed, false)
		if action.Kind != ActionNone {
			t.Fatalf("foreign termination observation authorized action %v: %+v", action.Kind, observed)
		}
	}
}

func TestTerminationIntentActionPreservesWriteAheadResourceBinding(t *testing.T) {
	launch := &db.Launch{
		Provider: "vastai",
		TerminationIntent: &instanceintent.Marker{
			Provider: "vastai", ProviderInstanceID: "write-ahead-resource",
		},
	}
	observed := &instanceintent.Marker{
		TerminalStatus: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonInfraFailure,
		State: instanceintent.StateSucceeded,
	}
	action := NewReconciler().checkTerminationIntent(launch, nil, observed, false)
	if action.Kind != ActionTerminationIntent || action.DestroyProvider {
		t.Fatalf("unqualified observation lost the known write-ahead resource binding: %+v", action)
	}
}
