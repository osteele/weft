package campaign

import (
	"context"
	"database/sql"
	"errors"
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

type launchingCustodyFixture struct {
	database   *sql.DB
	launchID   int64
	attemptID  int64
	providerID string
	label      string
	created    time.Time
	dispatched time.Time
}

func newLaunchingCreateCustodyFixture(t *testing.T, provider cloud.Provider) *launchingCustodyFixture {
	t.Helper()
	database := setupTestDB(t)
	t.Cleanup(func() { database.Close() })
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status: db.LaunchStatusLaunching, Provider: string(provider), GPUSpec: "synthetic-gpu",
	})
	if err != nil {
		t.Fatal(err)
	}
	created := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Microsecond)
	return &launchingCustodyFixture{
		database: database, launchID: launchID, providerID: "synthetic-launching-allocation",
		label: "weft/synthetic-launching-recovery", created: created, dispatched: created.Add(time.Minute),
	}
}

func (f *launchingCustodyFixture) addDispatchedAttempt(t *testing.T) {
	t.Helper()
	attemptID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
		BudgetID: 0, LaunchID: f.launchID, ReservationKey: f.label + "-key",
		Provider: string(cloud.ProviderVastai), Label: f.label, ProviderInstanceID: "",
		ReservationMicros: 0, HourlyRateMicros: 3_600_000, CreatedAt: f.created,
	})
	if err != nil {
		t.Fatal(err)
	}
	f.attemptID = attemptID
	if err := db.MarkRentalAttemptDispatched(f.database, attemptID, f.dispatched); err != nil {
		t.Fatal(err)
	}
}

func (f *launchingCustodyFixture) launch(t *testing.T) *db.Launch {
	t.Helper()
	launch, err := db.GetLaunch(f.database, f.launchID)
	if err != nil {
		t.Fatal(err)
	}
	return launch
}

func (f *launchingCustodyFixture) attempt(t *testing.T) *db.RentalCreateAttempt {
	t.Helper()
	attempt, err := db.GetRentalCreateAttempt(f.database, f.attemptID)
	if err != nil {
		t.Fatal(err)
	}
	return attempt
}

func TestLaunchingCreateCustodyRecoversExactLabelIdentity(t *testing.T) {
	f := newLaunchingCreateCustodyFixture(t, cloud.ProviderVastai)
	f.addDispatchedAttempt(t)
	lists, shows, destroys := 0, 0, 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			lists++
			return []cloud.Instance{{
				Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: f.label, Status: "loading",
			}}, nil
		},
		ShowInstanceFunc: func(string) (*cloud.Instance, error) {
			shows++
			return nil, errors.New("synthetic: identity-less recovery must not show by id")
		},
		DestroyInstanceFunc: func(string) error { destroys++; return nil },
	}
	clients := []cloud.Client{client}
	launchBefore := f.launch(t)
	attemptBefore := f.attempt(t)

	dry, err := ReconcileFailedCreateCustody(context.Background(), f.database, clients, f.launchID, false)
	if err != nil {
		t.Fatal(err)
	}
	if dry.Resource != "remaining" || dry.Applied || dry.ProviderInstanceID != f.providerID {
		t.Fatalf("dry-run report = %+v", dry)
	}
	if got := f.launch(t); !reflect.DeepEqual(got, launchBefore) {
		t.Fatal("dry-run changed the launch")
	}
	if got := f.attempt(t); !reflect.DeepEqual(got, attemptBefore) {
		t.Fatal("dry-run changed the attempt")
	}
	if lists != 1 || shows != 0 || destroys != 0 {
		t.Fatalf("dry-run provider calls lists/shows/destroys=%d/%d/%d", lists, shows, destroys)
	}

	applied, err := ReconcileFailedCreateCustody(context.Background(), f.database, clients, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if applied.Resource != "remaining" || !applied.Applied || applied.ProviderInstanceID != f.providerID {
		t.Fatalf("apply report = %+v", applied)
	}
	launch := f.launch(t)
	if launch.Status != db.LaunchStatusLaunching || launch.EffectiveProviderID() != f.providerID || launch.TerminationIntent != nil {
		t.Fatalf("apply did not bind identity without launch custody change: %+v", launch)
	}
	attempt := f.attempt(t)
	if attempt.State != db.RentalAttemptAllocated || attempt.ProviderInstanceID != f.providerID ||
		!attempt.DestroySucceededAt.IsZero() || !attempt.AbsentObservedAt.IsZero() {
		t.Fatalf("apply wrote non-custody attempt evidence: %+v", attempt)
	}
	if lists != 2 || shows != 0 || destroys != 0 {
		t.Fatalf("apply provider calls lists/shows/destroys=%d/%d/%d", lists, shows, destroys)
	}
}

func TestLaunchingCreateCustodyRefusesRejectedIdentity(t *testing.T) {
	f := newLaunchingCreateCustodyFixture(t, cloud.ProviderVastai)
	f.addDispatchedAttempt(t)
	if err := db.RecordRentalAttemptAllocation(f.database, f.attemptID, f.providerID); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptUnknown(f.database, f.attemptID, "provider contract rejected; cleanup remains owned"); err != nil {
		t.Fatal(err)
	}
	launchBefore, attemptBefore := f.launch(t), f.attempt(t)
	destroys := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			if id != f.providerID {
				t.Fatalf("unexpected allocation %q", id)
			}
			return &cloud.Instance{Provider: cloud.ProviderVastai, ProviderID: id, Label: f.label, Status: "running"}, nil
		},
		DestroyInstanceFunc: func(string) error { destroys++; return nil },
	}
	report, err := ReconcileFailedCreateCustody(t.Context(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Applied || report.ProviderInstanceID != "" {
		t.Fatalf("rejected allocation was adopted as primary custody: %+v", report)
	}
	if destroys != 0 || !reflect.DeepEqual(f.launch(t), launchBefore) || !reflect.DeepEqual(f.attempt(t), attemptBefore) {
		t.Fatal("identity-only recovery interfered with rejected-create cleanup")
	}
}

func TestLaunchingCreateCustodyRepeatAfterBindingRefusesWithoutProviderCalls(t *testing.T) {
	f := newLaunchingCreateCustodyFixture(t, cloud.ProviderVastai)
	f.addDispatchedAttempt(t)
	lists, destroys := 0, 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			lists++
			return []cloud.Instance{{Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: f.label}}, nil
		},
		DestroyInstanceFunc: func(string) error { destroys++; return nil },
	}
	if _, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true); err != nil {
		t.Fatal(err)
	}
	lists = 0
	before := f.launch(t)
	repeated, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if repeated.Resource != "unknown" || repeated.Applied {
		t.Fatalf("repeat report = %+v", repeated)
	}
	if got := f.launch(t); !reflect.DeepEqual(got, before) {
		t.Fatal("repeat rewrote bound custody")
	}
	if lists != 0 || destroys != 0 {
		t.Fatalf("repeat touched the provider: lists/destroys=%d/%d", lists, destroys)
	}
}

func TestLaunchingCreateCustodyBindsDurableAttemptIdentity(t *testing.T) {
	f := newLaunchingCreateCustodyFixture(t, cloud.ProviderVastai)
	f.addDispatchedAttempt(t)
	if err := db.RecordRentalAttemptAllocation(f.database, f.attemptID, f.providerID); err != nil {
		t.Fatal(err)
	}
	shows, destroys := 0, 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ShowInstanceFunc: func(id string) (*cloud.Instance, error) {
			shows++
			if id != f.providerID {
				t.Fatalf("show id = %q", id)
			}
			return &cloud.Instance{Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: f.label, Status: "loading"}, nil
		},
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			t.Fatal("durable attempt identity must not need inventory discovery")
			return nil, nil
		},
		DestroyInstanceFunc: func(string) error { destroys++; return nil },
	}
	clients := []cloud.Client{client}
	attemptBefore := f.attempt(t)

	dry, err := ReconcileFailedCreateCustody(context.Background(), f.database, clients, f.launchID, false)
	if err != nil {
		t.Fatal(err)
	}
	if dry.Resource != "remaining" || dry.Applied || dry.ProviderInstanceID != f.providerID || shows != 1 {
		t.Fatalf("dry-run report = %+v shows=%d", dry, shows)
	}
	if got := f.attempt(t); !reflect.DeepEqual(got, attemptBefore) {
		t.Fatal("dry-run changed the attempt")
	}

	applied, err := ReconcileFailedCreateCustody(context.Background(), f.database, clients, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if applied.Resource != "remaining" || !applied.Applied || applied.ProviderInstanceID != f.providerID {
		t.Fatalf("apply report = %+v", applied)
	}
	launch := f.launch(t)
	if launch.Status != db.LaunchStatusLaunching || launch.EffectiveProviderID() != f.providerID || launch.TerminationIntent != nil {
		t.Fatalf("apply did not bind identity without launch custody change: %+v", launch)
	}
	if got := f.attempt(t); !reflect.DeepEqual(got, attemptBefore) {
		t.Fatal("apply rewrote settled attempt evidence")
	}
	if destroys != 0 {
		t.Fatalf("recovery destructively acted %d times", destroys)
	}
}

// Absence from an inventory listing is never absence: an active or unknown
// creator keeps custody, and nothing may be destroyed or settled.
func TestLaunchingCreateCustodyInventoryAbsenceAndErrorsStayUnknown(t *testing.T) {
	for _, tc := range []struct {
		name      string
		inventory func() ([]cloud.Instance, error)
	}{
		{name: "empty listing", inventory: func() ([]cloud.Instance, error) { return nil, nil }},
		{name: "failed listing", inventory: func() ([]cloud.Instance, error) {
			return nil, errors.New("synthetic inventory outage")
		}},
		{name: "listing without exact label", inventory: func() ([]cloud.Instance, error) {
			return []cloud.Instance{{Provider: cloud.ProviderVastai, ProviderID: "synthetic-other", Label: "weft/synthetic-unrelated"}}, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLaunchingCreateCustodyFixture(t, cloud.ProviderVastai)
			f.addDispatchedAttempt(t)
			destroys := 0
			client := &cloud.MockClient{
				ProviderVal:          cloud.ProviderVastai,
				ListAllInstancesFunc: func() ([]cloud.Instance, error) { return tc.inventory() },
				DestroyInstanceFunc:  func(string) error { destroys++; return nil },
			}
			launchBefore := f.launch(t)
			attemptBefore := f.attempt(t)
			report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
			if err != nil {
				t.Fatal(err)
			}
			if report.Resource != "unknown" || report.Applied {
				t.Fatalf("report = %+v", report)
			}
			if destroys != 0 {
				t.Fatalf("unknown custody was destroyed %d times", destroys)
			}
			if got := f.launch(t); !reflect.DeepEqual(got, launchBefore) {
				t.Fatal("unknown custody changed the launch")
			}
			if got := f.attempt(t); !reflect.DeepEqual(got, attemptBefore) {
				t.Fatal("unknown custody changed the attempt")
			}
		})
	}
}

func TestLaunchingCreateCustodyMultipleLiveAllocationsRefuseWithoutSingularBinding(t *testing.T) {
	f := newLaunchingCreateCustodyFixture(t, cloud.ProviderVastai)
	f.addDispatchedAttempt(t)
	secondCreated := f.created.Add(time.Second)
	secondID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
		BudgetID: 0, LaunchID: f.launchID, ReservationKey: "synthetic-second-launching",
		Provider: string(cloud.ProviderVastai), Label: "weft/synthetic-launching-second",
		ReservationMicros: 0, HourlyRateMicros: 3_600_000, CreatedAt: secondCreated,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkRentalAttemptDispatched(f.database, secondID, secondCreated.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	destroys := 0
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{
				{Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: f.label},
				{Provider: cloud.ProviderVastai, ProviderID: "synthetic-second-allocation", Label: "weft/synthetic-launching-second"},
			}, nil
		},
		DestroyInstanceFunc: func(string) error { destroys++; return nil },
	}
	before := f.launch(t)
	report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Resource != "unknown" || report.Applied {
		t.Fatalf("aggregate report = %+v", report)
	}
	if destroys != 0 {
		t.Fatal("aggregate refusal destroyed allocations")
	}
	if got := f.launch(t); !reflect.DeepEqual(got, before) {
		t.Fatal("aggregate refusal changed the launch")
	}
}

func TestLaunchingCreateCustodyUnresolvedSiblingPreventsSingularBinding(t *testing.T) {
	f := newLaunchingCreateCustodyFixture(t, cloud.ProviderVastai)
	f.addDispatchedAttempt(t)
	secondID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
		LaunchID: f.launchID, ReservationKey: "synthetic-unresolved-sibling",
		Provider: string(cloud.ProviderVastai), Label: "weft/synthetic-unresolved-sibling",
		HourlyRateMicros: 3_600_000, CreatedAt: f.created,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkRentalAttemptDispatched(f.database, secondID, f.dispatched); err != nil {
		t.Fatal(err)
	}
	launchBefore := f.launch(t)
	attemptsBefore, err := db.ListRentalCreateAttempts(f.database, db.RentalCreateAttemptFilter{LaunchID: f.launchID})
	if err != nil {
		t.Fatal(err)
	}
	client := &cloud.MockClient{
		ProviderVal: cloud.ProviderVastai,
		ListAllInstancesFunc: func() ([]cloud.Instance, error) {
			return []cloud.Instance{{Provider: cloud.ProviderVastai, ProviderID: f.providerID, Label: f.label}}, nil
		},
		DestroyInstanceFunc: func(string) error {
			t.Fatal("identity recovery destroyed an allocation")
			return nil
		},
	}
	report, err := ReconcileFailedCreateCustody(t.Context(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Applied || report.ProviderInstanceID != "" {
		t.Fatalf("one observed allocation plus an unresolved sibling was projected as singular custody: %+v", report)
	}
	attemptsAfter, err := db.ListRentalCreateAttempts(f.database, db.RentalCreateAttemptFilter{LaunchID: f.launchID})
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(f.launch(t), launchBefore) || !reflect.DeepEqual(attemptsAfter, attemptsBefore) {
		t.Fatal("ambiguous primary identity changed durable launch or attempt custody")
	}
}

func TestLaunchingCreateCustodyFences(t *testing.T) {
	for _, tc := range []struct {
		name  string
		fence func(t *testing.T, f *launchingCustodyFixture)
	}{
		{name: "started attempt", fence: func(t *testing.T, f *launchingCustodyFixture) {
			jobID, err := db.RecordQueuedWithGPU(f.database, "", t.TempDir(), "echo synthetic", "synthetic-launching-fence", "")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobLaunchID(f.database, jobID, f.launchID); err != nil {
				t.Fatal(err)
			}
			if _, err := f.database.Exec(`UPDATE job_attempts SET start_time=? WHERE job_id=? AND launch_id=?`,
				time.Now().Unix(), jobID, f.launchID); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "termination marker", fence: func(t *testing.T, f *launchingCustodyFixture) {
			if err := db.UpdateLaunchTerminationIntent(f.database, f.launchID, &instanceintent.Marker{
				TerminalStatus:    db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonCancelled,
				State:             instanceintent.StateOpen,
			}); err != nil {
				t.Fatal(err)
			}
		}},
		{name: "already bound identity", fence: func(t *testing.T, f *launchingCustodyFixture) {
			if err := db.SetLaunchProviderID(f.database, f.launchID, "synthetic-already-bound"); err != nil {
				t.Fatal(err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newLaunchingCreateCustodyFixture(t, cloud.ProviderVastai)
			f.addDispatchedAttempt(t)
			tc.fence(t, f)
			providerTouched := 0
			client := &cloud.MockClient{
				ProviderVal: cloud.ProviderVastai,
				ListAllInstancesFunc: func() ([]cloud.Instance, error) {
					providerTouched++
					return nil, nil
				},
				ShowInstanceFunc: func(string) (*cloud.Instance, error) {
					providerTouched++
					return nil, nil
				},
				DestroyInstanceFunc: func(string) error {
					providerTouched++
					return nil
				},
			}
			before := f.launch(t)
			report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
			if err != nil {
				t.Fatal(err)
			}
			if report.Resource != "unknown" || report.Applied {
				t.Fatalf("fence report = %+v", report)
			}
			if providerTouched != 0 {
				t.Fatalf("fenced custody inspected the provider %d times", providerTouched)
			}
			if got := f.launch(t); !reflect.DeepEqual(got, before) {
				t.Fatal("fenced custody changed the launch")
			}
		})
	}
}

// Retained typed provider rejections settle an identity-less unknown attempt
// through the canonical no-allocation surface; ambiguous, timeout, post-create,
// server-error, and wrong-provider receipts stay unknown.
func TestFailedCreateCustodyTypedRejectionSettlement(t *testing.T) {
	const soldOutReceipt = "offer unavailable: runpod v2 HTTP400: There are no longer any instances available with the requested specifications. Please refresh and try again."
	for _, tc := range []struct {
		name        string
		provider    cloud.Provider
		receipt     string
		wantDryRun  string
		wantApplied bool
	}{
		{
			name:        "explicit runpod rejection settles",
			provider:    cloud.ProviderRunpod,
			receipt:     soldOutReceipt,
			wantDryRun:  "retained typed provider create rejection",
			wantApplied: true,
		},
		{
			name:     "timeout stays unknown",
			provider: cloud.ProviderRunpod,
			receipt:  "transport timeout without provider response",
		},
		{
			name:     "post-create conflict stays unknown",
			provider: cloud.ProviderRunpod,
			receipt:  "offer unavailable: sampled duplicate machine m-1",
		},
		{
			name:     "server problem stays unknown",
			provider: cloud.ProviderRunpod,
			receipt:  "runpod v2 HTTP 503: upstream unavailable",
		},
		{
			name:     "request-timeout envelope stays unknown",
			provider: cloud.ProviderRunpod,
			receipt:  "create pod: runpod v2 HTTP 408: request timeout",
		},
		{
			name:     "envelope on another provider stays unknown",
			provider: cloud.ProviderVastai,
			receipt:  soldOutReceipt,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			launchID, err := db.CreateLaunch(database, &db.Launch{
				Status: db.LaunchStatusLaunching, Provider: string(tc.provider), GPUSpec: "synthetic-gpu",
			})
			if err != nil {
				t.Fatal(err)
			}
			created := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Microsecond)
			attemptID, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
				BudgetID: 0, LaunchID: launchID, ReservationKey: "synthetic-typed-rejection",
				Provider: string(tc.provider), Label: "weft/synthetic-typed-rejection",
				ReservationMicros: 0, HourlyRateMicros: 3_600_000, CreatedAt: created,
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.MarkRentalAttemptDispatched(database, attemptID, created.Add(time.Minute)); err != nil {
				t.Fatal(err)
			}
			// The create was reserved before it failed, as in production.
			if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed, db.TerminationReasonInfraFailure, "synthetic original create failure"); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordRentalAttemptUnknown(database, attemptID, tc.receipt); err != nil {
				t.Fatal(err)
			}
			providerTouched := 0
			client := &cloud.MockClient{
				ProviderVal: tc.provider,
				ShowInstanceFunc: func(string) (*cloud.Instance, error) {
					providerTouched++
					return nil, cloud.ErrInstanceNotFound
				},
				DestroyInstanceFunc: func(string) error {
					providerTouched++
					return nil
				},
			}
			clients := []cloud.Client{client}
			launchBefore, err := db.GetLaunch(database, launchID)
			if err != nil {
				t.Fatal(err)
			}

			dry, err := ReconcileFailedCreateCustody(context.Background(), database, clients, launchID, false)
			if err != nil {
				t.Fatal(err)
			}
			if dry.Resource != "unknown" || dry.Applied {
				t.Fatalf("dry-run report = %+v", dry)
			}
			if tc.wantApplied && !strings.Contains(dry.Detail, tc.wantDryRun) {
				t.Fatalf("dry-run detail %q does not report the settleable receipt", dry.Detail)
			}
			dryAttempt, err := db.GetRentalCreateAttempt(database, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			if dryAttempt.State != db.RentalAttemptUnknown || dryAttempt.ProviderInstanceID != "" || dryAttempt.LastError != tc.receipt {
				t.Fatalf("dry-run rewrote the retained receipt: %+v", dryAttempt)
			}
			if providerTouched != 0 {
				t.Fatalf("dry-run touched the provider %d times", providerTouched)
			}

			applied, err := ReconcileFailedCreateCustody(context.Background(), database, clients, launchID, true)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantApplied {
				if applied.Resource != "gone" || !applied.Applied || applied.ProviderInstanceID != "" {
					t.Fatalf("apply report = %+v", applied)
				}
				if providerTouched != 0 {
					t.Fatalf("no-allocation settlement touched the provider %d times", providerTouched)
				}
				settled, err := db.GetRentalCreateAttempt(database, attemptID)
				if err != nil {
					t.Fatal(err)
				}
				if settled.State != db.RentalAttemptNoAllocation || settled.LastError != tc.receipt ||
					settled.ProviderInstanceID != "" || !settled.DestroySucceededAt.IsZero() || !settled.AbsentObservedAt.IsZero() {
					t.Fatalf("settlement receipt = %+v", settled)
				}
				launchAfter, err := db.GetLaunch(database, launchID)
				if err != nil {
					t.Fatal(err)
				}
				if !reflect.DeepEqual(launchAfter, launchBefore) {
					t.Fatalf("no-allocation settlement rewrote the launch:\nbefore=%+v\nafter=%+v", launchBefore, launchAfter)
				}
				// Repeat is a no-op over the settled receipt.
				repeated, err := ReconcileFailedCreateCustody(context.Background(), database, clients, launchID, true)
				if err != nil {
					t.Fatal(err)
				}
				if repeated.Resource != "gone" || !repeated.Applied || providerTouched != 0 {
					t.Fatalf("repeat report = %+v touched=%d", repeated, providerTouched)
				}
				return
			}
			if applied.Resource != "unknown" || applied.Applied {
				t.Fatalf("ambiguous receipt applied: %+v", applied)
			}
			settled, err := db.GetRentalCreateAttempt(database, attemptID)
			if err != nil {
				t.Fatal(err)
			}
			if settled.State != db.RentalAttemptUnknown || settled.LastError != tc.receipt {
				t.Fatalf("unknown receipt was released: %+v", settled)
			}
		})
	}
}

// A settled typed rejection coexists with a distinct gone allocation: the
// singular canonical receipt still projects, and the rejection attempt settles
// as no-allocation beside it.
func TestFailedCreateCustodyTypedRejectionBesideGoneSibling(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	created := f.created.Add(time.Second)
	runpodAttemptID, err := db.ReserveRentalCreateAttempt(f.database, &db.RentalCreateAttempt{
		BudgetID: 0, LaunchID: f.launchID, ReservationKey: "synthetic-typed-sibling",
		Provider: string(cloud.ProviderRunpod), Label: "weft/synthetic-typed-sibling",
		ReservationMicros: 0, HourlyRateMicros: 3_600_000, CreatedAt: created,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkRentalAttemptDispatched(f.database, runpodAttemptID, created.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptUnknown(f.database, runpodAttemptID, "offer unavailable: runpod v2 HTTP400: There are no longer any instances available with the requested specifications. Please refresh and try again."); err != nil {
		t.Fatal(err)
	}
	shows, destroys := 0, 0
	vast := absentSyntheticClient(f, &shows, &destroys)
	report, err := ReconcileFailedCreateCustody(context.Background(), f.database, []cloud.Client{vast}, f.launchID, true)
	if err != nil {
		t.Fatal(err)
	}
	if report.Resource != "gone" || !report.Applied || report.ProviderInstanceID != f.providerID {
		t.Fatalf("report = %+v", report)
	}
	if destroys != 0 {
		t.Fatalf("settled sibling was destroyed %d times", destroys)
	}
	sibling, err := db.GetRentalCreateAttempt(f.database, runpodAttemptID)
	if err != nil {
		t.Fatal(err)
	}
	if sibling.State != db.RentalAttemptNoAllocation || sibling.ProviderInstanceID != "" {
		t.Fatalf("typed rejection sibling did not settle: %+v", sibling)
	}
	launch := f.launch(t)
	if launch.TerminationIntent == nil || launch.TerminationIntent.ProviderInstanceID != f.providerID {
		t.Fatalf("singular canonical receipt was not projected: %+v", launch)
	}
}
