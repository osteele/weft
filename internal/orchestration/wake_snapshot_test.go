package orchestration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// A deadline-bounded snapshot must return while other readers hold the pool.
func TestReadWakeSnapshotReturnsWhilePoolIsHeld(t *testing.T) {
	database := db.SetupTestDB(t)
	if _, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "held", "A100"); err != nil {
		t.Fatal(err)
	}
	live, err := ReadWakeSnapshot(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	if live.UnplacedJobs != 1 || live.ActiveJobs != 1 {
		t.Fatalf("live snapshot = %+v, want one unplaced queued job", live)
	}

	database.SetMaxOpenConns(1)
	held, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	// Release a context-blind implementation eventually so the regression
	// fails instead of hanging the suite.
	released := make(chan struct{})
	release := time.AfterFunc(10*time.Second, func() {
		close(released)
		_ = held.Close()
	})
	defer release.Stop()

	before := database.Stats().WaitCount
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	snapshot, err := ReadWakeSnapshot(ctx, database)
	select {
	case <-released:
		t.Fatal("snapshot read waited until the held connection was released")
	default:
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("held-pool snapshot error = %v, want context.DeadlineExceeded", err)
	}
	if snapshot != (WakeSnapshot{}) {
		t.Fatalf("held-pool snapshot = %+v, want no state alongside the error", snapshot)
	}
	if database.Stats().WaitCount <= before {
		t.Fatal("fixture did not exercise a pool wait")
	}
}

// A read abandoned by cancellation reports the cancellation and no state, and
// leaves no connection checked out.
func TestReadWakeSnapshotCanceledReportsNoState(t *testing.T) {
	database := db.SetupTestDB(t)
	if _, err := db.RecordQueuedWithGPU(database, "host-alpha", t.TempDir(), "python train.py", "queued", "A100"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, CostPerHourCents: 90}); err != nil {
		t.Fatal(err)
	}
	live, err := ReadWakeSnapshot(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	if live.ActiveJobs != 1 || live.LiveLaunches != 1 || live.RunRateCentsPerHour != 90 {
		t.Fatalf("live snapshot = %+v, want one active job and one 90c/h launch", live)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	snapshot, err := ReadWakeSnapshot(ctx, database)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled snapshot error = %v, want context.Canceled", err)
	}
	if snapshot != (WakeSnapshot{}) {
		t.Fatalf("canceled snapshot = %+v, want no state alongside the error", snapshot)
	}
	if inUse := database.Stats().InUse; inUse != 0 {
		t.Fatalf("connections in use after canceled snapshot = %d, want 0", inUse)
	}
}

// An inventory job whose attempt closes with an orphaned cloud outcome and is
// requeued keeps its historical host, but job_status classifies it unplaced.
// The wake snapshot must follow that authority: the job becomes placement
// input and stops being an inventory dispatch-backoff subject, so the
// dispatch history it accumulated on the host no longer makes it quiet.
func TestReadWakeSnapshotFollowsCanonicalTargetAcrossOrphanedRequeue(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "host-alpha", t.TempDir(), "python train.py", "orphaned requeue", "A100")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	runStart := now.Add(-6 * time.Minute)
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, runStart.Unix(), jobID); err != nil {
		t.Fatal(err)
	}
	for _, at := range []time.Time{runStart, now.Add(-5 * time.Second)} {
		if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
			OccurredAt: at.Unix(),
			EventKind:  db.EventQueueDispatchFailed,
			JobID:      jobID,
			Detail:     "source sync failed: rsync exited 23",
		}); err != nil {
			t.Fatal(err)
		}
	}
	onHost, err := ReadWakeSnapshot(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	if onHost.UnplacedJobs != 0 || onHost.ActiveJobs != 1 || onHost.DispatchBackoffJobs != 1 || !onHost.Quiet() {
		t.Fatalf("on-host snapshot = %+v, want one active inventory job backing off (quiet)", onHost)
	}

	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, end_time = ?, cloud_outcome = ?, pending_status = NULL WHERE job_id = ?`,
		db.StatusFailed, now.Add(-time.Second).Unix(), db.AttemptOutcomeOrphaned, jobID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, db.StatusQueued, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if !job.IsUnplacedQueued() {
		t.Fatalf("canonical job = status %q kind %q; fixture no longer reaches the orphaned-requeue boundary", job.EffectiveStatus(), job.TargetKind())
	}
	requeued, err := ReadWakeSnapshot(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	if requeued.UnplacedJobs != 1 || requeued.ActiveJobs != 1 || requeued.DispatchBackoffJobs != 0 || requeued.Quiet() {
		t.Fatalf("requeued snapshot = %+v, want one unplaced active job outside dispatch backoff (not quiet)", requeued)
	}
}

// The wait passes its own context to the read. When that context ends during
// the read, nothing is unknown to a runner that is stopping: the wait ends as
// done, not as an error that schedules a pass.
func TestWaitForInvalidationAbandonedReadEndsDone(t *testing.T) {
	abandon := func(t *testing.T, cancel context.CancelFunc) func(context.Context) (WakeSnapshot, error) {
		return func(readCtx context.Context) (WakeSnapshot, error) {
			cancel()
			select {
			case <-readCtx.Done():
				return WakeSnapshot{}, readCtx.Err()
			case <-time.After(5 * time.Second):
				t.Error("ReadSnapshot did not receive the wait's context")
				return WakeSnapshot{}, errors.New("wait context not propagated")
			}
		}
	}

	t.Run("change notification", func(t *testing.T) {
		clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
		baseline := WakeSnapshot{LifecycleID: 7}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		reported := 0
		snapshot, reason := WaitForInvalidation(ctx, InvalidationOptions{
			Waiter:           &scriptedWaiter{clock: clock, steps: []waiterStep{{after: time.Second, changed: true}}},
			ReadSnapshot:     abandon(t, cancel),
			Baseline:         baseline,
			Wait:             AutopilotCooldownIdle,
			PlanningDeadline: clock.now.Add(AutopilotQuietBackstop),
			Debounce:         2 * time.Second,
			Now:              clock.Now,
			OnError:          func(error) { reported++ },
		})
		if reason != WakeDone || snapshot != baseline || reported != 0 {
			t.Fatalf("abandoned read = (%+v, %q, %d errors), want (baseline, %q, 0)", snapshot, reason, reported, WakeDone)
		}
	})

	t.Run("quiet-timeout probe", func(t *testing.T) {
		clock := &fakeClock{now: time.Unix(1_700_000_000, 0)}
		baseline := WakeSnapshot{LifecycleID: 7}
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		reported := 0
		snapshot, reason := WaitForInvalidation(ctx, InvalidationOptions{
			Waiter:           &scriptedWaiter{clock: clock},
			ReadSnapshot:     abandon(t, cancel),
			Baseline:         baseline,
			Wait:             AutopilotCooldownIdle,
			PlanningDeadline: clock.now.Add(AutopilotQuietBackstop),
			Debounce:         2 * time.Second,
			Now:              clock.Now,
			OnQuietTimeout:   func(context.Context) bool { return true },
			OnError:          func(error) { reported++ },
		})
		if reason != WakeDone || snapshot != baseline || reported != 0 {
			t.Fatalf("abandoned probe read = (%+v, %q, %d errors), want (baseline, %q, 0)", snapshot, reason, reported, WakeDone)
		}
	})
}
