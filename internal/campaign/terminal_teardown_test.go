package campaign

import (
	"context"
	"reflect"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/instanceintent"
)

func terminalTeardownMarker(f *failedCreateCustodyFixture) *instanceintent.Marker {
	return &instanceintent.Marker{TerminalStatus: db.LaunchStatusFailed, TerminationReason: db.TerminationReasonInfraFailure, Detail: "original completed teardown decision", State: instanceintent.StateSucceeded, RequestedAtUnix: f.dispatched.Unix() + 10, DestroyStartedAtUnix: f.dispatched.Unix() + 20, DestroySucceededAtUnix: f.dispatched.Unix() + 30, DestroyAttempts: 1}
}

func TestReconcileTerminalTeardownBindsOnlyIdentityAndPreservesHistory(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, true, true)
	marker := terminalTeardownMarker(f)
	if _, err := f.database.Exec(`UPDATE job_attempts SET status=?,start_time=?,end_time=?,exit_code=1,cloud_outcome=? WHERE job_id=?`, db.StatusFailed, f.dispatched.Unix(), marker.RequestedAtUnix-1, db.AttemptOutcomeFailed, f.jobID); err != nil {
		t.Fatal(err)
	}
	jobsBefore := failedCreateJobSnapshot(t, f.database)
	if err := db.UpdateLaunchTerminationIntent(f.database, f.launchID, marker); err != nil {
		t.Fatal(err)
	}
	launchBefore, err := db.GetLaunch(f.database, f.launchID)
	if err != nil {
		t.Fatal(err)
	}
	attemptBefore, err := db.GetRentalCreateAttempt(f.database, f.attemptID)
	if err != nil {
		t.Fatal(err)
	}
	shows, destroys := 0, 0
	client := absentSyntheticClient(f, &shows, &destroys)
	dry, err := ReconcileTerminalTeardown(context.Background(), f.database, []cloud.Client{client}, f.launchID, false)
	if err != nil || dry.Resource != "gone" || dry.Applied {
		t.Fatalf("dry reconciliation = %+v, %v", dry, err)
	}
	unchanged, _ := db.GetLaunch(f.database, f.launchID)
	if !reflect.DeepEqual(launchBefore, unchanged) {
		t.Fatal("dry-run changed launch")
	}
	applied, err := ReconcileTerminalTeardown(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil || applied.Resource != "gone" || !applied.Applied {
		t.Fatalf("apply = %+v, %v", applied, err)
	}
	stored, err := db.GetLaunch(f.database, f.launchID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.EffectiveProviderID() != f.providerID || stored.TerminationIntent.Provider != string(cloud.ProviderVastai) || stored.TerminationIntent.ProviderInstanceID != f.providerID {
		t.Fatalf("identity not bound: %+v", stored)
	}
	want := *marker
	want.Provider = string(cloud.ProviderVastai)
	want.ProviderInstanceID = f.providerID
	if !reflect.DeepEqual(stored.TerminationIntent, &want) {
		t.Fatalf("marker history changed: got %+v want %+v", stored.TerminationIntent, &want)
	}
	attemptAfter, err := db.GetRentalCreateAttempt(f.database, f.attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(attemptBefore, attemptAfter) {
		t.Fatal("canonical allocation/accounting receipt changed")
	}
	if got := failedCreateJobSnapshot(t, f.database); got != jobsBefore {
		t.Fatalf("historical job/attempt evidence changed: got %q want %q", got, jobsBefore)
	}
	repeated, err := ReconcileTerminalTeardown(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil || repeated.Resource != "gone" || !repeated.Applied {
		t.Fatalf("repeat = %+v, %v", repeated, err)
	}
	if destroys != 0 || shows != 3 {
		t.Fatalf("provider calls: shows=%d destroys=%d; want 3 reads and no destroy", shows, destroys)
	}
}

func TestReconcileTerminalTeardownRefusesContradictoryAbsence(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	if err := db.UpdateLaunchTerminationIntent(f.database, f.launchID, terminalTeardownMarker(f)); err != nil {
		t.Fatal(err)
	}
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ShowInstanceFunc: func(string) (*cloud.Instance, error) {
		return &cloud.Instance{ProviderID: f.providerID}, cloud.ErrInstanceNotFound
	}}
	before, _ := db.GetLaunch(f.database, f.launchID)
	report, err := ReconcileTerminalTeardown(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil || report.Resource != "unknown" || report.Applied {
		t.Fatalf("contradictory absence = %+v, %v", report, err)
	}
	after, _ := db.GetLaunch(f.database, f.launchID)
	if !reflect.DeepEqual(before, after) {
		t.Fatal("refusal changed launch")
	}
}

func TestReconcileTerminalTeardownRefusesActiveWorkWithoutProviderCall(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, true, true)
	if err := db.UpdateLaunchTerminationIntent(f.database, f.launchID, terminalTeardownMarker(f)); err != nil {
		t.Fatal(err)
	}
	shows := 0
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ShowInstanceFunc: func(string) (*cloud.Instance, error) { shows++; return nil, cloud.ErrInstanceNotFound }}
	report, err := ReconcileTerminalTeardown(context.Background(), f.database, []cloud.Client{client}, f.launchID, false)
	if err != nil || report.Resource != "unknown" || report.Applied || shows != 0 {
		t.Fatalf("active work = %+v, err=%v, provider calls=%d", report, err, shows)
	}
}

func TestReconcileTerminalTeardownCASRefusesChangedLaunch(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	if err := db.UpdateLaunchTerminationIntent(f.database, f.launchID, terminalTeardownMarker(f)); err != nil {
		t.Fatal(err)
	}
	client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ShowInstanceFunc: func(string) (*cloud.Instance, error) {
		if _, err := f.database.Exec(`UPDATE launches SET termination_detail='concurrent durable change' WHERE id=?`, f.launchID); err != nil {
			t.Fatal(err)
		}
		return nil, cloud.ErrInstanceNotFound
	}}
	report, err := ReconcileTerminalTeardown(context.Background(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil || report.Resource != "unknown" || report.Applied {
		t.Fatalf("CAS refusal = %+v, %v", report, err)
	}
	stored, _ := db.GetLaunch(f.database, f.launchID)
	if stored.EffectiveProviderID() == f.providerID || stored.TerminationIntent.ProviderInstanceID != "" {
		t.Fatal("stale proof changed launch identity")
	}
}

func TestReconcileTerminalTeardownAlreadyBoundStillChecksCAS(t *testing.T) {
	f := newFailedCreateCustodyFixture(t, false, true)
	if err := db.UpdateLaunchTerminationIntent(f.database, f.launchID, terminalTeardownMarker(f)); err != nil {
		t.Fatal(err)
	}
	shows, destroys := 0, 0
	client := absentSyntheticClient(f, &shows, &destroys)
	applied, err := ReconcileTerminalTeardown(t.Context(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil || !applied.Applied {
		t.Fatalf("initial identity binding failed: report=%+v error=%v", applied, err)
	}
	client.ShowInstanceFunc = func(string) (*cloud.Instance, error) {
		if _, err := f.database.Exec(`UPDATE launches SET termination_detail='concurrent bound-marker change' WHERE id=?`, f.launchID); err != nil {
			t.Fatal(err)
		}
		return nil, cloud.ErrInstanceNotFound
	}
	repeated, err := ReconcileTerminalTeardown(t.Context(), f.database, []cloud.Client{client}, f.launchID, true)
	if err != nil || repeated.Resource != "unknown" || repeated.Applied {
		t.Fatalf("already-bound identity bypassed current custody fence: report=%+v error=%v", repeated, err)
	}
}
