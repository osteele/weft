package orchestration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func recordSourceDispatch(t *testing.T, f *automaticMoveFixture) {
	t.Helper()
	if err := db.InsertLifecycleEvent(f.database, &db.LifecycleEvent{
		EventKind:  db.EventQueueDispatchOK,
		JobID:      f.job.ID,
		OccurredAt: time.Now().Unix() + 1,
	}); err != nil {
		t.Fatalf("record dispatch: %v", err)
	}
}

// A pool job the cordon kept from ever reaching its source runner has nothing
// to retire there. A handoff could never arm, so it is re-placed directly. The
// job is created the way production creates it, with queued_at set at attempt
// creation: that field is not a dispatch time.
func TestRelocateReplacesAPoolJobTheSourceRunnerNeverReceived(t *testing.T) {
	f := newAutomaticMoveFixture(t)
	if f.job.QueuedAt == 0 {
		t.Fatal("fixture attempt has no queued_at; production sets it at attempt creation")
	}
	sourceAbsenceObserver = func(host string, jobID int64, _ time.Duration) (bool, error) {
		if host != autoMoveSource || jobID != f.job.ID {
			t.Fatalf("observed %s job %d, want the source %s job %d", host, jobID, autoMoveSource, f.job.ID)
		}
		return true, nil
	}

	target, err := ExecuteAutomaticPoolMove(context.Background(), f.database, nil, nil, f.job.ID)
	if err != nil {
		t.Fatalf("ExecuteAutomaticPoolMove: %v", err)
	}
	if target != autoMoveTarget {
		t.Fatalf("target = %q, want %q", target, autoMoveTarget)
	}
	after, err := db.GetJobByID(f.database, f.job.ID)
	if err != nil || after == nil {
		t.Fatalf("reload job: %+v, %v", after, err)
	}
	if after.Host != autoMoveTarget {
		t.Fatalf("job host = %q, want %q", after.Host, autoMoveTarget)
	}
	if after.CLIResourceOverrides == nil || after.CLIResourceOverrides.HostPlacementIntent == nil {
		t.Fatal("the re-placement lost the job's immutable pool authority")
	}
	if intent, err := db.GetOpenMoveIntent(f.database, f.job.ID); err != nil || intent != nil {
		t.Fatalf("a handoff opened for a job the source never held: %+v, %v", intent, err)
	}
	f.requireNoStop()
}

func TestRelocateKeepsTheHandoffWhenSourceDispatchIsRecordedOrUnproven(t *testing.T) {
	for _, tc := range []struct {
		name       string
		dispatched bool
		absent     bool
		err        error
	}{
		{name: "a queue dispatch was recorded", dispatched: true, absent: true},
		{name: "the runner still lists the job", absent: false},
		{name: "the runner state is unreadable", err: errors.New("no fresh observation")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newAutomaticMoveFixture(t)
			if tc.dispatched {
				recordSourceDispatch(t, f)
			}
			sourceAbsenceObserver = func(string, int64, time.Duration) (bool, error) { return tc.absent, tc.err }

			target, err := ExecuteAutomaticPoolMove(context.Background(), f.database, nil, nil, f.job.ID)
			if err != nil {
				t.Fatalf("ExecuteAutomaticPoolMove: %v", err)
			}
			if target != autoMoveTarget {
				t.Fatalf("target = %q, want %q", target, autoMoveTarget)
			}
			intent, err := db.GetOpenMoveIntent(f.database, f.job.ID)
			if err != nil || intent == nil {
				t.Fatalf("no handoff opened although source custody is not proven absent: %+v, %v", intent, err)
			}
			after, err := db.GetJobByID(f.database, f.job.ID)
			if err != nil || after == nil || after.Host != autoMoveSource {
				t.Fatalf("source authority changed before the destination held the job: %+v, %v", after, err)
			}
		})
	}
}
