package campaign

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
)

// All identifiers in this file are synthetic. They intentionally do not name
// or edit the production launch, attempt, source, or financial-cap rows.
type failedCreateCustodyFixture struct {
	database   *sql.DB
	launchID   int64
	jobID      int64
	attemptID  int64
	providerID string
	label      string
	created    time.Time
	dispatched time.Time
	destroyed  time.Time
	absent     time.Time
}

func newFailedCreateCustodyFixture(t *testing.T, withJob, withGoneReceipt bool) *failedCreateCustodyFixture {
	t.Helper()
	database := setupTestDB(t)
	t.Cleanup(func() { database.Close() })
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusLaunching, Provider: string(cloud.ProviderVastai), GPUSpec: "synthetic-gpu",
	})
	if err != nil {
		t.Fatal(err)
	}
	f := &failedCreateCustodyFixture{
		database: database, launchID: launchID, providerID: "synthetic-provider-allocation",
		label: "weft/synthetic-failed-create", created: time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Microsecond),
	}
	if withJob {
		jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo synthetic", "synthetic-custody-job", "")
		if err != nil {
			t.Fatal(err)
		}
		f.jobID = jobID
		if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
			t.Fatal(err)
		}
	}
	if withGoneReceipt {
		f.dispatched = f.created.Add(time.Minute)
		f.destroyed = f.dispatched.Add(time.Minute)
		f.absent = f.destroyed.Add(time.Second)
		attemptID, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
			BudgetID: 0, LaunchID: launchID, ReservationKey: "synthetic-budget-zero",
			Provider: string(cloud.ProviderVastai), Label: f.label, ProviderInstanceID: "",
			ReservationMicros: 0, HourlyRateMicros: 3_600_000, CreatedAt: f.created,
			LastError: "synthetic provider create error",
		})
		if err != nil {
			t.Fatal(err)
		}
		f.attemptID = attemptID
		if err := db.MarkRentalAttemptDispatched(database, attemptID, f.dispatched); err != nil {
			t.Fatal(err)
		}
		if err := db.RecordRentalAttemptAllocation(database, attemptID, f.providerID); err != nil {
			t.Fatal(err)
		}
		if err := db.RecordRentalAttemptGone(database, attemptID, f.destroyed, f.absent, 1234); err != nil {
			t.Fatal(err)
		}
	}
	// The create attempt was reserved before the launch failed, as in
	// production; a terminal launch refuses a first reservation.
	if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed, db.TerminationReasonInfraFailure, "synthetic original create failure"); err != nil {
		t.Fatal(err)
	}
	return f
}

// reserveBeforeFailure records a create attempt on the fixture's failed
// launch as if it had been reserved before the launch failed: a terminal
// launch with no attempt refuses a first reservation.
func (f *failedCreateCustodyFixture) reserveBeforeFailure(t *testing.T, a *db.RentalCreateAttempt) (int64, error) {
	t.Helper()
	if _, err := f.database.Exec(`UPDATE launches SET status = ? WHERE id = ?`, db.LaunchStatusLaunching, f.launchID); err != nil {
		t.Fatal(err)
	}
	id, err := db.ReserveRentalCreateAttempt(f.database, a)
	if _, restoreErr := f.database.Exec(`UPDATE launches SET status = ? WHERE id = ?`, db.LaunchStatusFailed, f.launchID); restoreErr != nil {
		t.Fatal(restoreErr)
	}
	return id, err
}

func (f *failedCreateCustodyFixture) launch(t *testing.T) *db.Launch {
	t.Helper()
	launch, err := db.GetLaunch(f.database, f.launchID)
	if err != nil {
		t.Fatal(err)
	}
	return launch
}

func (f *failedCreateCustodyFixture) attempt(t *testing.T) *db.RentalCreateAttempt {
	t.Helper()
	attempt, err := db.GetRentalCreateAttempt(f.database, f.attemptID)
	if err != nil {
		t.Fatal(err)
	}
	return attempt
}

func (f *failedCreateCustodyFixture) makeAllocated(t *testing.T) {
	t.Helper()
	if _, err := f.database.Exec(`UPDATE rental_create_attempts
		SET state='unknown',destroy_succeeded_at=NULL,absent_observed_at=NULL,provisional_micros=NULL
		WHERE id=?`, f.attemptID); err != nil {
		t.Fatal(err)
	}
}

func failedCreateJobSnapshot(t *testing.T, database *sql.DB) string {
	t.Helper()
	var snapshot strings.Builder
	rows, err := database.Query(`SELECT id,COALESCE(requested_status,''),COALESCE(placement_reasons,''),COALESCE(placement_blocked,'') FROM jobs ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		var id int64
		var requested, reasons, blocked string
		if err := rows.Scan(&id, &requested, &reasons, &blocked); err != nil {
			rows.Close()
			t.Fatal(err)
		}
		fmt.Fprintf(&snapshot, "job:%d:%q:%q:%q\n", id, requested, reasons, blocked)
	}
	if err := rows.Close(); err != nil {
		t.Fatal(err)
	}
	attemptRows, err := database.Query(`SELECT id,job_id,status,COALESCE(start_time,0),COALESCE(end_time,0),
		COALESCE(exit_code,-2147483648),COALESCE(cloud_outcome,''),COALESCE(launch_id,0),COALESCE(abandoned_at,0)
		FROM job_attempts ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	defer attemptRows.Close()
	for attemptRows.Next() {
		var id, jobID, start, end, launch, abandoned int64
		var exit int
		var status, outcome string
		if err := attemptRows.Scan(&id, &jobID, &status, &start, &end, &exit, &outcome, &launch, &abandoned); err != nil {
			t.Fatal(err)
		}
		fmt.Fprintf(&snapshot, "attempt:%d:%d:%q:%d:%d:%d:%q:%d:%d\n", id, jobID, status, start, end, exit, outcome, launch, abandoned)
	}
	if err := attemptRows.Err(); err != nil {
		t.Fatal(err)
	}
	return snapshot.String()
}

func absentSyntheticClient(f *failedCreateCustodyFixture, shows, destroys *int) *cloud.MockClient {
	return &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			*shows = *shows + 1
			if id != f.providerID {
				return nil, fmt.Errorf("unexpected synthetic provider id %q", id)
			}
			return nil, cloud.ErrInstanceNotFound
		},
		DestroyInstanceFunc: func(string) error {
			*destroys = *destroys + 1
			return nil
		},
	}
}

func TestFailedCreateCustodyBudgetZeroAlreadyGoneDryRunApplyAndRepeat(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, true, true)
	shows, destroys := 0, 0
	client := absentSyntheticClient(f, &shows, &destroys)
	jobsBefore := failedCreateJobSnapshot(t, f.database)
	launchBefore := f.launch(t)
	attemptBefore := f.attempt(t)
	if launchBefore.RentalBudgetID != 0 || attemptBefore.BudgetID != 0 {
		t.Fatal("synthetic regression requires the valid unbudgeted/zero-budget shape")
	}

	dry, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, false)
	if err != nil {
		t.Fatal(err)
	}
	if dry.Resource != "gone" || dry.Applied || dry.ProviderInstanceID != f.providerID {
		t.Fatalf("dry-run report = %+v", dry)
	}
	if got := f.launch(t); !reflect.DeepEqual(got, launchBefore) {
		t.Fatalf("dry-run changed launch:\nbefore=%+v\nafter=%+v", launchBefore, got)
	}
	if got := f.attempt(t); !reflect.DeepEqual(got, attemptBefore) {
		t.Fatalf("dry-run changed attempt: before=%+v after=%+v", attemptBefore, got)
	}
	if got := failedCreateJobSnapshot(t, f.database); got != jobsBefore {
		t.Fatalf("dry-run changed jobs:\nbefore=%s\nafter=%s", jobsBefore, got)
	}
	if destroys != 0 || shows != 1 {
		t.Fatalf("dry-run destroys/shows = %d/%d, want 0/1", destroys, shows)
	}

	applied, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if !applied.Applied || applied.Resource != "gone" || applied.ProviderInstanceID != f.providerID {
		t.Fatalf("apply report = %+v", applied)
	}
	launch := f.launch(t)
	if launch.EffectiveProviderID() != f.providerID || launch.TerminationIntent == nil {
		t.Fatalf("apply did not bind exact launch proof: %+v", launch)
	}
	marker := launch.TerminationIntent
	if marker.EffectiveState() != instanceintent.StateSucceeded || marker.Provider != string(cloud.ProviderVastai) ||
		marker.ProviderInstanceID != f.providerID || marker.RequestedAtUnix != f.created.Unix() ||
		marker.DestroyStartedAtUnix != f.destroyed.Unix() || marker.DestroySucceededAtUnix != f.destroyed.Unix() ||
		!strings.Contains(marker.Detail, fmt.Sprintf("attempt %d", f.attemptID)) {
		t.Fatalf("marker is not bound to canonical attempt: %+v", marker)
	}
	if launch.TerminationRequestedAt == nil || *launch.TerminationRequestedAt != f.created.Unix() {
		t.Fatalf("termination request = %v, want %d", launch.TerminationRequestedAt, f.created.Unix())
	}
	if got := f.attempt(t); !reflect.DeepEqual(got, attemptBefore) {
		t.Fatalf("apply rewrote settled financial/teardown evidence: before=%+v after=%+v", attemptBefore, got)
	}
	if got := failedCreateJobSnapshot(t, f.database); got != jobsBefore {
		t.Fatalf("repair changed associated jobs:\nbefore=%s\nafter=%s", jobsBefore, got)
	}
	if destroys != 0 || shows != 2 {
		t.Fatalf("apply redundantly destroyed or failed to reobserve: destroys/shows=%d/%d", destroys, shows)
	}
	markerBeforeRepeat := *marker

	repeated, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if !repeated.Applied || repeated.Resource != "gone" {
		t.Fatalf("repeat report = %+v", repeated)
	}
	repeatedLaunch := f.launch(t)
	if repeatedLaunch.TerminationIntent == nil || !reflect.DeepEqual(*repeatedLaunch.TerminationIntent, markerBeforeRepeat) {
		t.Fatalf("idempotent apply rewrote canonical marker: before=%+v after=%+v", markerBeforeRepeat, repeatedLaunch.TerminationIntent)
	}
	if got := failedCreateJobSnapshot(t, f.database); got != jobsBefore {
		t.Fatalf("repeat changed associated jobs")
	}
	if destroys != 0 || shows != 3 {
		t.Fatalf("repeat destroys/shows = %d/%d, want 0/3", destroys, shows)
	}
}

func TestFailedCreateCustodySuccessfulCleanupComputesGoneFromSettledEvidence(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	f.makeAllocated(t)
	shows := 0
	destroys := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			shows++
			if shows == 1 {
				return &cloud.Instance{Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: f.label}, nil
			}
			return nil, cloud.ErrInstanceNotFound
		},
		DestroyInstanceFunc: func(id string) error {
			destroys++
			if id != f.providerID {
				t.Fatalf("destroy id = %q", id)
			}
			return nil
		},
	}
	report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Resource != "gone" || !report.Applied || destroys != 1 || shows != 2 {
		t.Fatalf("post-cleanup report=%+v destroys/shows=%d/%d", report, destroys, shows)
	}
	attempt := f.attempt(t)
	if attempt.State != db.RentalAttemptGone || attempt.ProvisionalMicros == nil || attempt.AbsentObservedAt.Before(attempt.DestroySucceededAt) {
		t.Fatalf("cleanup did not settle exact cumulative exposure: %+v", attempt)
	}
	if got := f.launch(t); got.EffectiveProviderID() != f.providerID || got.TerminationIntent == nil {
		t.Fatalf("cleaned allocation was not projected: %+v", got)
	}
}

func TestFailedCreateCustodyDryRunPresentAllocationIsRemainingAndReadOnly(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	f.makeAllocated(t)
	beforeLaunch := f.launch(t)
	beforeAttempt := f.attempt(t)
	destroys := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			return &cloud.Instance{Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: f.label}, nil
		},
		DestroyInstanceFunc: func(string) error { destroys++; return nil },
	}
	report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, false)
	if err != nil {
		t.Fatal(err)
	}
	if report.Resource != "remaining" || report.Applied || destroys != 0 {
		t.Fatalf("report=%+v destroys=%d", report, destroys)
	}
	if !reflect.DeepEqual(f.launch(t), beforeLaunch) || !reflect.DeepEqual(f.attempt(t), beforeAttempt) {
		t.Fatal("present-allocation dry-run wrote durable state")
	}
}

func TestFailedCreateCustodyRefusalsPreserveCanonicalState(t *testing.T) {
	tests := []struct {
		name       string
		allocated  bool
		show       func(*failedCreateCustodyFixture) (*cloud.Instance, error)
		prepare    func(*testing.T, *failedCreateCustodyFixture)
		noProvider bool
	}{
		{name: "provider timeout", show: func(*failedCreateCustodyFixture) (*cloud.Instance, error) {
			return nil, cloud.ErrProviderCommandTimeout
		}},
		{name: "nil observation", show: func(*failedCreateCustodyFixture) (*cloud.Instance, error) {
			return nil, nil
		}},
		{name: "instance returned after recorded gone", show: func(f *failedCreateCustodyFixture) (*cloud.Instance, error) {
			return &cloud.Instance{Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: f.label}, nil
		}},
		{name: "non-nil observation contradicts absence", show: func(f *failedCreateCustodyFixture) (*cloud.Instance, error) {
			return &cloud.Instance{Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: f.label}, cloud.ErrInstanceNotFound
		}},
		{name: "wrong provider id", allocated: true, show: func(f *failedCreateCustodyFixture) (*cloud.Instance, error) {
			return &cloud.Instance{Provider: cloud.ProviderVastai, ProviderID: "synthetic-wrong-id", Label: f.label}, nil
		}},
		{name: "wrong provider", allocated: true, show: func(f *failedCreateCustodyFixture) (*cloud.Instance, error) {
			return &cloud.Instance{Provider: cloud.ProviderRunpod, ProviderID: f.providerID, Label: f.label}, nil
		}},
		{name: "wrong label", allocated: true, show: func(f *failedCreateCustodyFixture) (*cloud.Instance, error) {
			return &cloud.Instance{Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: "synthetic-wrong-label"}, nil
		}},
		{name: "missing provider client", noProvider: true},
		{name: "destroy precedes dispatch", prepare: func(t *testing.T, f *failedCreateCustodyFixture) {
			destroyed := f.dispatched.Add(-time.Second)
			if _, err := f.database.Exec(`UPDATE rental_create_attempts SET destroy_succeeded_at=?,absent_observed_at=? WHERE id=?`, destroyed, destroyed.Add(time.Second), f.attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "absence timestamp in future", prepare: func(t *testing.T, f *failedCreateCustodyFixture) {
			if _, err := f.database.Exec(`UPDATE rental_create_attempts SET absent_observed_at=? WHERE id=?`, time.Now().UTC().Add(time.Hour), f.attemptID); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "conflicting launch identity", prepare: func(t *testing.T, f *failedCreateCustodyFixture) {
			if _, err := f.database.Exec(`UPDATE launches SET provider_instance_id='synthetic-other-owner' WHERE id=?`, f.launchID); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "conflicting termination marker", prepare: func(t *testing.T, f *failedCreateCustodyFixture) {
			if err := db.UpdateLaunchTerminationIntent(f.database, f.launchID, &instanceintent.Marker{
				TerminalStatus: db.LaunchStatusFailed, Provider: string(cloud.ProviderVastai),
				ProviderInstanceID: "synthetic-marker-other-id", State: instanceintent.StateSucceeded,
				RequestedAtUnix: f.created.Unix(), DestroySucceededAtUnix: f.destroyed.Unix(),
			}); err != nil {
				t.Fatal(err)
			}
		}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			f := newFailedCreateCustodyFixture(t, false, true)
			if tc.allocated {
				f.makeAllocated(t)
			}
			if tc.prepare != nil {
				tc.prepare(t, f)
			}
			beforeLaunch := f.launch(t)
			beforeAttempt := f.attempt(t)
			destroys := 0
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				ShowInstanceFunc: func(string) (*cloud.Instance, error) {
					if tc.show == nil {
						return nil, cloud.ErrInstanceNotFound
					}
					return tc.show(f)
				},
				DestroyInstanceFunc: func(string) error { destroys++; return nil },
			}
			clients := []cloud.Client{client}
			if tc.noProvider {
				clients = nil
			}
			report, err := ReconcileFailedCreateCustody(context.Background(), f.database, clients, f.launchID, true)
			if err != nil {
				t.Fatal(err)
			}
			if report.Resource != "unknown" || report.Applied {
				t.Fatalf("refusal report = %+v", report)
			}
			if destroys != 0 {
				t.Fatalf("refusal destructively acted %d times", destroys)
			}
			if !reflect.DeepEqual(f.launch(t), beforeLaunch) || !reflect.DeepEqual(f.attempt(t), beforeAttempt) {
				t.Fatalf("refusal changed canonical state: launch=%+v attempt=%+v", f.launch(t), f.attempt(t))
			}
		})
	}
}

func TestFailedCreateCustodyNoLedgerAndUnknownAreNotNoAllocation(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, false)
	report, err := ReconcileFailedCreateCustody(context.Background(), f.database, nil, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Resource != "unknown" || report.Applied {
		t.Fatalf("no-ledger report = %+v", report)
	}
	attemptID, err := f.reserveBeforeFailure(t, &db.RentalCreateAttempt{
		LaunchID: f.launchID, ReservationKey: "synthetic-unknown", Provider: string(cloud.ProviderVastai),
		Label: "weft/synthetic-unknown", CreatedAt: time.Now().UTC().Add(-time.Minute),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptUnknown(f.database, attemptID, "synthetic timeout without identity"); err != nil {
		t.Fatal(err)
	}
	report, err = ReconcileFailedCreateCustody(context.Background(), f.database, nil, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Resource != "unknown" || report.Applied {
		t.Fatalf("identity-less unknown was released: %+v", report)
	}
}

func TestFailedCreateCustodyPositiveNoAllocationNeedsReceipt(t *testing.T) {
	for _, withReason := range []bool{true, false} {
		t.Run(fmt.Sprint("receipt-", withReason), func(t *testing.T) {
			f := newFailedCreateCustodyFixture(t, false, false)
			attemptID, err := f.reserveBeforeFailure(t, &db.RentalCreateAttempt{
				LaunchID: f.launchID, ReservationKey: "synthetic-pre-dispatch", Provider: string(cloud.ProviderVastai),
				Label: "weft/synthetic-pre-dispatch", CreatedAt: time.Now().UTC().Add(-time.Minute),
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.ReleaseRentalAttemptNoAllocation(f.database, attemptID, "synthetic pre-dispatch cancellation"); err != nil {
				t.Fatal(err)
			}
			if !withReason {
				if _, err := f.database.Exec(`UPDATE rental_create_attempts SET last_error=NULL WHERE id=?`, attemptID); err != nil {
					t.Fatal(err)
				}
			}
			before := f.launch(t)
			report, err := ReconcileFailedCreateCustody(context.Background(), f.database, nil, f.launchID, true)
			if err != nil {
				t.Fatal(err)
			}
			if withReason {
				if report.Resource != "gone" || !report.Applied || report.ProviderInstanceID != "" {
					t.Fatalf("positive no-allocation report = %+v", report)
				}
				if !reflect.DeepEqual(f.launch(t), before) {
					t.Fatal("no-allocation repair manufactured a launch identity or marker")
				}
			} else if report.Resource != "unknown" || report.Applied {
				t.Fatalf("missing positive receipt was treated as no allocation: %+v", report)
			}
		})
	}
}

func TestFailedCreateCustodyMultipleAllocationsUseAggregateOrRefuse(t *testing.T) {
	t.Run("fully settled aggregate has no manufactured primary", func(t *testing.T) {
		f := newFailedCreateCustodyFixture(t, false, true)
		secondCreated := f.created.Add(time.Second)
		secondID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
			LaunchID: f.launchID, ReservationKey: "synthetic-second", Provider: string(cloud.ProviderRunpod),
			Label: "weft/synthetic-second", HourlyRateMicros: 1000, CreatedAt: secondCreated,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.MarkRentalAttemptDispatched(f.database, secondID, secondCreated.Add(time.Second)); err != nil {
			t.Fatal(err)
		}
		if err := db.RecordRentalAttemptAllocation(f.database, secondID, "synthetic-runpod-allocation"); err != nil {
			t.Fatal(err)
		}
		if err := db.RecordRentalAttemptGone(f.database, secondID, secondCreated.Add(2*time.Second), secondCreated.Add(3*time.Second), 1); err != nil {
			t.Fatal(err)
		}
		runpod := &cloud.MockClient{ProviderVal: cloud.ProviderRunpod, ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			return nil, cloud.ErrInstanceNotFound
		}}
		shows, destroys := 0, 0
		vast := absentSyntheticClient(f, &shows, &destroys)
		report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{vast, runpod}, f.launchID, true)
		if err != nil {
			t.Fatal(err)
		}
		if report.Resource != "gone" || !report.Applied || report.ProviderInstanceID != "" || !strings.Contains(report.Detail, "aggregate") {
			t.Fatalf("aggregate report = %+v", report)
		}
		launch := f.launch(t)
		if launch.EffectiveProviderID() != "" || launch.TerminationIntent != nil {
			t.Fatalf("aggregate manufactured a primary projection: %+v", launch)
		}
		if destroys != 0 {
			t.Fatal("settled aggregate was destroyed again")
		}
	})

	t.Run("known and unknown mixture cannot become gone", func(t *testing.T) {
		f := newFailedCreateCustodyFixture(t, false, true)
		unknownID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
			LaunchID: f.launchID, ReservationKey: "synthetic-unresolved", Provider: string(cloud.ProviderRunpod),
			Label: "weft/synthetic-unresolved", CreatedAt: time.Now().UTC().Add(-time.Minute),
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := db.RecordRentalAttemptUnknown(f.database, unknownID, "synthetic unresolved earlier partial allocation"); err != nil {
			t.Fatal(err)
		}
		shows, destroys := 0, 0
		vast := absentSyntheticClient(f, &shows, &destroys)
		before := f.launch(t)
		report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{vast}, f.launchID, true)
		if err != nil {
			t.Fatal(err)
		}
		if report.Resource != "unknown" || report.Applied || report.ProviderInstanceID != "" {
			t.Fatalf("mixed-evidence report = %+v", report)
		}
		if !reflect.DeepEqual(f.launch(t), before) {
			t.Fatal("mixed evidence wrote a terminal launch proof")
		}
	})
}

func TestFailedCreateCustodyExecutionAndAcceptanceFence(t *testing.T) {
	for _, kind := range []string{"started attempt", "launch admission timestamp"} {
		t.Run(kind, func(t *testing.T) {
			f := newFailedCreateCustodyFixture(t, true, true)
			if kind == "started attempt" {
				if _, err := f.database.Exec(`UPDATE job_attempts SET start_time=? WHERE job_id=? AND launch_id=?`, time.Now().Unix(), f.jobID, f.launchID); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := f.database.Exec(`UPDATE launches SET launched_at=? WHERE id=?`, time.Now().Unix(), f.launchID); err != nil {
					t.Fatal(err)
				}
			}
			before := f.launch(t)
			shows := 0
			client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ShowInstanceFunc: func(string) (*cloud.Instance, error) {
				shows++
				return nil, cloud.ErrInstanceNotFound
			}}
			report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
			if err != nil {
				t.Fatal(err)
			}
			if report.Resource != "unknown" || report.Applied || shows != 0 || !reflect.DeepEqual(f.launch(t), before) {
				t.Fatalf("execution fence report=%+v shows=%d", report, shows)
			}
		})
	}
}

func TestFailedCreateCustodyConcurrentExecutionFenceRollsBackProjection(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, true, true)
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ShowInstanceFunc: func(string) (*cloud.Instance, error) {
		if _, err := f.database.Exec(`UPDATE job_attempts SET start_time=? WHERE job_id=? AND launch_id=?`, time.Now().Unix(), f.jobID, f.launchID); err != nil {
			t.Fatal(err)
		}
		return nil, cloud.ErrInstanceNotFound
	}}
	report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Resource != "unknown" || report.Applied {
		t.Fatalf("race report = %+v", report)
	}
	launch := f.launch(t)
	if launch.EffectiveProviderID() != "" || launch.TerminationIntent != nil {
		t.Fatalf("execution race wrote launch proof: %+v", launch)
	}
}

func TestFailedCreateCustodyAtomicMarkerFailureRollsBackIdentity(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	before := f.launch(t)
	if _, err := f.database.Exec(`CREATE TRIGGER synthetic_reject_failed_create_marker
		BEFORE UPDATE OF termination_intent_json ON launches
		WHEN NEW.id=` + fmt.Sprint(f.launchID) + `
		BEGIN SELECT RAISE(ABORT, 'synthetic injected marker failure'); END`); err != nil {
		t.Fatal(err)
	}
	shows, destroys := 0, 0
	client := absentSyntheticClient(f, &shows, &destroys)
	report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err == nil || !strings.Contains(err.Error(), "synthetic injected marker failure") {
		t.Fatalf("apply error = %v, want injected failure", err)
	}
	if report.Applied {
		t.Fatalf("failed transaction reported applied: %+v", report)
	}
	if got := f.launch(t); !reflect.DeepEqual(got, before) {
		t.Fatalf("identity escaped marker rollback:\nbefore=%+v\nafter=%+v", before, got)
	}
}

func TestFailedCreateCustodyLaunchConflictDuringObservationDoesNotProject(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ShowInstanceFunc: func(string) (*cloud.Instance, error) {
		if _, err := f.database.Exec(`UPDATE launches SET termination_detail='synthetic concurrent disposition' WHERE id=?`, f.launchID); err != nil {
			t.Fatal(err)
		}
		return nil, cloud.ErrInstanceNotFound
	}}
	report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Resource != "unknown" || report.Applied {
		t.Fatalf("conflict report = %+v", report)
	}
	launch := f.launch(t)
	if launch.TerminationDetail != "synthetic concurrent disposition" || launch.EffectiveProviderID() != "" || launch.TerminationIntent != nil {
		t.Fatalf("conflicting launch was overwritten or partially projected: %+v", launch)
	}
}

func TestFailedCreateCustodyAttemptConflictDuringObservationDoesNotProject(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ShowInstanceFunc: func(string) (*cloud.Instance, error) {
		if _, err := f.database.Exec(`UPDATE rental_create_attempts SET last_error='synthetic concurrent attempt change' WHERE id=?`, f.attemptID); err != nil {
			t.Fatal(err)
		}
		return nil, cloud.ErrInstanceNotFound
	}}
	report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Resource != "unknown" || report.Applied {
		t.Fatalf("attempt-conflict report = %+v", report)
	}
	launch := f.launch(t)
	if launch.EffectiveProviderID() != "" || launch.TerminationIntent != nil {
		t.Fatalf("stale attempt proof wrote launch state: %+v", launch)
	}
	if got := f.attempt(t).LastError; got != "synthetic concurrent attempt change" {
		t.Fatalf("concurrent attempt update was overwritten: %q", got)
	}
}

func TestFailedCreateCustodyHealthyLaunchIsUntouched(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	if err := db.UpdateLaunchStatus(f.database, f.launchID, db.LaunchStatusRunning); err == nil {
		// Terminal launches are sticky. Use a separate healthy launch instead of
		// weakening that production guard for this regression.
		t.Fatal("test unexpectedly changed a terminal launch to running")
	}
	healthyID, err := db.CreateLaunch(f.database, &db.Launch{Status: db.LaunchStatusRunning, Provider: string(cloud.ProviderVastai)})
	if err != nil {
		t.Fatal(err)
	}
	shows := 0
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ShowInstanceFunc: func(string) (*cloud.Instance, error) {
		shows++
		return nil, cloud.ErrInstanceNotFound
	}}
	before, err := db.GetLaunch(f.database, healthyID)
	if err != nil {
		t.Fatal(err)
	}
	report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, healthyID, true)
	if err != nil {
		t.Fatal(err)
	}
	after, err := db.GetLaunch(f.database, healthyID)
	if err != nil {
		t.Fatal(err)
	}
	if report.Resource != "unknown" || report.Applied || shows != 0 || !reflect.DeepEqual(before, after) {
		t.Fatalf("healthy launch was inspected or changed: report=%+v shows=%d", report, shows)
	}
}

func TestLaunchInstanceAutomaticFailedCreateCustody(t *testing.T) {
	for _, replacement := range []bool{false, true} {
		name := "direct partial allocation"
		if replacement {
			name = "no-allocation then replacement partial allocation"
		}
		t.Run(name, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo synthetic automatic", "synthetic-automatic", "")
			if err != nil {
				t.Fatal(err)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			originalErr := errors.New("synthetic provider create failed after allocation")
			providerID := "synthetic-automatic-provider-id"
			creates, destroys, shows := 0, 0, 0
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				CreateInstanceFunc: func(_ string, opts cloud.CreateOpts) (*cloud.Instance, error) {
					creates++
					if replacement && creates == 1 {
						return nil, &cloud.CreateError{Disposition: cloud.CreateAllocationNone, Err: cloud.ErrOfferUnavailable}
					}
					if opts.Label == "" {
						t.Fatal("provider create lost its exact durable attempt label")
					}
					return &cloud.Instance{Provider: cloud.ProviderVastai, ProviderID: providerID, Label: opts.Label}, originalErr
				},
				DestroyInstanceFunc: func(id string) error {
					destroys++
					if id != providerID {
						t.Fatalf("destroy id = %q", id)
					}
					return nil
				},
				ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
					shows++
					if id != providerID {
						t.Fatalf("show id = %q", id)
					}
					return nil, cloud.ErrInstanceNotFound
				},
			}
			group := InstanceGroup{GPUClass: "RTX_4090", GPUMemGB: 24, Jobs: []*db.Job{job}}
			offer := cloud.Offer{ProviderID: "synthetic-offer-1", Provider: cloud.ProviderVastai, GPUName: "RTX 4090", GPUMemGB: 24, NumGPUs: 1, CostPerHour: .06}
			var replacementOffer replacementOfferFunc
			if replacement {
				replacementOffer = func(map[string]struct{}) (*cloud.Offer, error) {
					next := offer
					next.ProviderID = "synthetic-offer-2"
					return &next, nil
				}
			}
			launchID, launchErr := LaunchInstance(
				context.Background(), client, nil, database, nil, group, offer,
				LaunchOpts{BudgetTargetMicros: 2_000_000, BillingSlopMicros: 100_000},
				cloud.R2Config{Bucket: "synthetic", AccountID: "synthetic"},
				cloud.CreateOpts{Image: "nvidia/cuda:12.2-devel-ubuntu22.04"},
				R2Assets{Client: newBootstrapTestStore(t, "").client}, replacementOffer, func(string) {}, nil,
			)
			if launchID <= 0 || !errors.Is(launchErr, originalErr) || !strings.Contains(launchErr.Error(), originalErr.Error()) {
				t.Fatalf("LaunchInstance id=%d error=%v; original provider error must remain visible", launchID, launchErr)
			}
			wantCreates := 1
			wantAttempts := 1
			if replacement {
				wantCreates, wantAttempts = 2, 2
			}
			if creates != wantCreates || destroys != 1 {
				t.Fatalf("creates/destroys=%d/%d, want %d/1", creates, destroys, wantCreates)
			}
			launch, err := db.GetLaunch(database, launchID)
			if err != nil {
				t.Fatal(err)
			}
			if launch.Status != db.LaunchStatusFailed || launch.EffectiveProviderID() != providerID || launch.TerminationIntent == nil ||
				launch.TerminationIntent.EffectiveState() != instanceintent.StateSucceeded {
				t.Fatalf("automatic failure path did not reconcile custody: %+v", launch)
			}
			attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: launchID})
			if err != nil {
				t.Fatal(err)
			}
			if len(attempts) != wantAttempts {
				t.Fatalf("attempts = %d, want %d", len(attempts), wantAttempts)
			}
			for i, attempt := range attempts {
				if replacement && i == 0 {
					if attempt.State != db.RentalAttemptNoAllocation || attempt.LastError == "" {
						t.Fatalf("healthy no-allocation replacement evidence changed: %+v", attempt)
					}
					continue
				}
				if attempt.State != db.RentalAttemptGone || attempt.ProviderInstanceID != providerID || attempt.ProvisionalMicros == nil ||
					!strings.Contains(attempt.LastError, originalErr.Error()) {
					t.Fatalf("partial allocation/create error not preserved and settled: %+v", attempt)
				}
			}
			if shows < 2 {
				t.Fatalf("automatic path did not freshly observe settled absence: shows=%d", shows)
			}
			markerBeforeRepeat := *launch.TerminationIntent
			repeated, err := ReconcileFailedCreateCustody(context.Background(), database, []cloud.Client{client}, launchID, true)
			if err != nil {
				t.Fatal(err)
			}
			if !repeated.Applied || repeated.Resource != "gone" || destroys != 1 {
				t.Fatalf("post-reset repeat report=%+v destroys=%d", repeated, destroys)
			}
			launchAfterRepeat, err := db.GetLaunch(database, launchID)
			if err != nil {
				t.Fatal(err)
			}
			if launchAfterRepeat.TerminationIntent == nil || !reflect.DeepEqual(*launchAfterRepeat.TerminationIntent, markerBeforeRepeat) {
				t.Fatal("post-reset repeat rewrote the canonical teardown marker")
			}
			var openAccepted int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE launch_id=? AND end_time IS NULL`, launchID).Scan(&openAccepted); err != nil {
				t.Fatal(err)
			}
			if openAccepted != 0 {
				t.Fatalf("failed launch retained %d open pre-acceptance attempts", openAccepted)
			}
		})
	}
}
