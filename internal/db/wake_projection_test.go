package db

import (
	"cmp"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"
)

// wakeFixture names jobs whose canonical job_status classification sits on a
// latest-authoritative-attempt boundary the wake projection must not
// approximate.
type wakeFixture struct {
	unplacedQueued        int64 // no attempt; requested_status queued
	inventoryQueued       int64 // open queued attempt on an inventory host
	completed             int64 // terminal attempt
	pendingOverTerminal   int64 // terminal attempt carrying pending_status queued
	zeroEndRunning        int64 // end_time = 0 with a non-terminal status: still open
	zeroEndCompleted      int64 // end_time = 0 with a terminal status: closed
	canceledOpen          int64 // requested cancel over an open attempt
	canceledPendingQueued int64 // requested cancel, attempt pending_status queued
	tombstonedQueued      int64 // queued but tombstoned
	orphanedRequeue       int64 // orphaned closure on an inventory host, requeued
	abandonedLatest       int64 // newest attempt abandoned; older terminal attempt rules
	moveHiddenRunning     int64 // paused source; running move target hidden by open intent
}

func seedWakeProjectionFixture(t *testing.T, database *sql.DB) wakeFixture {
	t.Helper()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := database.Exec(query, args...); err != nil {
			t.Fatalf("%s: %v", query, err)
		}
	}
	record := func(host, description string) int64 {
		t.Helper()
		id, err := RecordQueuedWithGPU(database, host, t.TempDir(), "python train.py", description, "A100")
		if err != nil {
			t.Fatalf("RecordQueuedWithGPU(%q): %v", description, err)
		}
		return id
	}
	// Status first, so the terminal auto-stamp trigger supplies end_time.
	complete := func(jobID int64) {
		t.Helper()
		exec(`UPDATE job_attempts SET status = ?, exit_code = 0, pending_status = NULL WHERE job_id = ? AND end_time IS NULL`, StatusCompleted, jobID)
	}

	var f wakeFixture
	f.unplacedQueued = record("", "unplaced")
	f.inventoryQueued = record("host-alpha", "inventory")

	f.completed = record("host-alpha", "completed")
	complete(f.completed)

	f.pendingOverTerminal = record("host-alpha", "pending over terminal")
	complete(f.pendingOverTerminal)
	exec(`UPDATE job_attempts SET pending_status = ? WHERE job_id = ?`, StatusQueued, f.pendingOverTerminal)

	f.zeroEndRunning = record("host-alpha", "zero end running")
	exec(`UPDATE job_attempts SET status = ?, start_time = 1000, end_time = 0, pending_status = NULL WHERE job_id = ?`, StatusRunning, f.zeroEndRunning)

	f.zeroEndCompleted = record("host-alpha", "zero end completed")
	complete(f.zeroEndCompleted)
	exec(`UPDATE job_attempts SET end_time = 0 WHERE job_id = ?`, f.zeroEndCompleted)

	f.canceledOpen = record("host-alpha", "canceled open")
	exec(`UPDATE job_attempts SET pending_status = NULL WHERE job_id = ?`, f.canceledOpen)
	exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusCanceled, f.canceledOpen)

	f.canceledPendingQueued = record("host-alpha", "canceled pending queued")
	exec(`UPDATE job_attempts SET pending_status = ? WHERE job_id = ?`, StatusQueued, f.canceledPendingQueued)
	exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusCanceled, f.canceledPendingQueued)

	f.tombstonedQueued = record("", "tombstoned")
	exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, f.tombstonedQueued)

	f.orphanedRequeue = record("host-alpha", "orphaned requeue")
	exec(`UPDATE job_attempts SET status = ?, end_time = 1000, cloud_outcome = ?, pending_status = NULL WHERE job_id = ?`, StatusFailed, AttemptOutcomeOrphaned, f.orphanedRequeue)
	exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, StatusQueued, f.orphanedRequeue)

	f.abandonedLatest = record("host-alpha", "abandoned latest")
	complete(f.abandonedLatest)
	newest, err := CreateAttempt(database, f.abandonedLatest, "host-alpha", nil, StatusQueued)
	if err != nil {
		t.Fatalf("create newest attempt: %v", err)
	}
	exec(`UPDATE job_attempts SET abandoned_at = 1500, abandoned_reason = ? WHERE id = ?`, AttemptAbandonedDuplicateSuperseded, newest)

	f.moveHiddenRunning = record("host-alpha", "move hidden running")
	exec(`UPDATE job_attempts SET status = ?, pending_status = NULL WHERE job_id = ?`, StatusPaused, f.moveHiddenRunning)
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{JobID: f.moveHiddenRunning, TargetKind: MoveTargetExisting, TargetHost: "host-beta"})
	if err != nil {
		t.Fatalf("CreateMoveIntent: %v", err)
	}
	if intent.State != MoveIntentStateOpen {
		t.Fatalf("move intent state = %q, want open (fixture needs an open intent)", intent.State)
	}
	if _, err := CreateMoveTargetAttempt(database, intent.ID, f.moveHiddenRunning, "host-beta", nil, StatusRunning); err != nil {
		t.Fatalf("CreateMoveTargetAttempt: %v", err)
	}
	return f
}

// canonicalWakeJobOracle independently counts each canonical predicate and
// selects dispatch subjects through ListAllQueued and HasInventoryHost.
func canonicalWakeJobOracle(t *testing.T, database *sql.DB) WakeJobProjection {
	t.Helper()
	var out WakeJobProjection
	if err := database.QueryRow(`
		SELECT COUNT(*) FROM job_status
		 WHERE tombstoned = 0 AND effective_target_kind = ? AND COALESCE(pending_status, status) IN (?, ?)`,
		string(JobTargetUnplaced), StatusQueued, StatusPendingPlacement,
	).Scan(&out.UnplacedJobs); err != nil {
		t.Fatalf("oracle unplaced: %v", err)
	}
	if err := database.QueryRow(`
		SELECT COUNT(*) FROM job_status
		 WHERE tombstoned = 0 AND COALESCE(pending_status, status) IN (?, ?)`,
		StatusQueued, StatusRunning,
	).Scan(&out.ActiveJobs); err != nil {
		t.Fatalf("oracle active: %v", err)
	}
	queued, err := ListAllQueued(database)
	if err != nil {
		t.Fatalf("oracle ListAllQueued: %v", err)
	}
	for _, job := range queued {
		if job != nil && job.HasInventoryHost() {
			out.QueuedInventoryJobs = append(out.QueuedInventoryJobs, DispatchRunSubject{JobID: job.ID, Floor: DispatchRunFloor(job)})
		}
	}
	slices.SortFunc(out.QueuedInventoryJobs, func(a, b DispatchRunSubject) int { return cmp.Compare(a.JobID, b.JobID) })
	return out
}

func assertSameWakeProjection(t *testing.T, label string, got, want WakeJobProjection) {
	t.Helper()
	if got.UnplacedJobs != want.UnplacedJobs || got.ActiveJobs != want.ActiveJobs {
		t.Fatalf("%s: counts unplaced=%d active=%d, canonical unplaced=%d active=%d",
			label, got.UnplacedJobs, got.ActiveJobs, want.UnplacedJobs, want.ActiveJobs)
	}
	if !slices.Equal(got.QueuedInventoryJobs, want.QueuedInventoryJobs) {
		t.Fatalf("%s: queued inventory subjects = %+v, canonical %+v", label, got.QueuedInventoryJobs, want.QueuedInventoryJobs)
	}
}

func jobStatusFlags(t *testing.T, database *sql.DB, jobID int64) (active, queuedInventory bool) {
	t.Helper()
	var activeN, queuedN int
	if err := database.QueryRow(`
		SELECT CASE WHEN tombstoned = 0 AND COALESCE(pending_status, status) IN (?, ?) THEN 1 ELSE 0 END,
		       CASE WHEN tombstoned = 0 AND status = ? AND effective_target_kind = ? THEN 1 ELSE 0 END
		  FROM job_status WHERE id = ?`,
		StatusQueued, StatusRunning, StatusQueued, string(JobTargetInventoryHost), jobID,
	).Scan(&activeN, &queuedN); err != nil {
		t.Fatalf("job_status flags for job %d: %v", jobID, err)
	}
	return activeN == 1, queuedN == 1
}

// The projection reads each job through the canonical view exactly once, so
// at every chunk size it must agree with the per-predicate canonical queries,
// including on rows whose classification depends on move and abandonment
// exclusions, requested and pending status precedence, zero terminal
// timestamps, and orphaned-closure target precedence.
func TestReadWakeJobProjectionMatchesCanonicalStatus(t *testing.T) {
	database := SetupTestDB(t)
	f := seedWakeProjectionFixture(t, database)

	// Positive controls: the fixture must actually reach the boundaries it
	// names, or agreement with the oracle proves nothing.
	controls := []struct {
		name            string
		jobID           int64
		active, queued  bool
		reasonIfFailing string
	}{
		{"inventory queued", f.inventoryQueued, true, true, "an open queued inventory attempt is a dispatch subject"},
		{"completed", f.completed, false, false, "a terminal attempt is not work in flight"},
		{"pending over terminal", f.pendingOverTerminal, true, false, "pending_status outranks status for activity but not for the queued-status backoff set"},
		{"zero end running", f.zeroEndRunning, true, false, "end_time = 0 with a running status is not terminal"},
		{"zero end completed", f.zeroEndCompleted, false, false, "end_time = 0 with a terminal status is terminal"},
		{"canceled open", f.canceledOpen, false, false, "a requested cancel outranks the open attempt"},
		{"canceled pending queued", f.canceledPendingQueued, true, false, "pending_status outranks the requested cancel for activity"},
		{"tombstoned", f.tombstonedQueued, false, false, "tombstoned jobs are excluded"},
		{"orphaned requeue", f.orphanedRequeue, true, false, "an orphaned closure is unplaced despite its inventory host"},
		{"abandoned latest", f.abandonedLatest, false, false, "an abandoned newest attempt does not drive status"},
		{"move hidden running", f.moveHiddenRunning, false, false, "an open move target attempt is hidden from status"},
	}
	for _, c := range controls {
		active, queued := jobStatusFlags(t, database, c.jobID)
		if active != c.active || queued != c.queued {
			t.Fatalf("fixture %s: job_status active=%v queued-inventory=%v, want active=%v queued-inventory=%v (%s)",
				c.name, active, queued, c.active, c.queued, c.reasonIfFailing)
		}
	}

	want := canonicalWakeJobOracle(t, database)
	if want.UnplacedJobs < 2 || want.ActiveJobs < 5 || len(want.QueuedInventoryJobs) != 1 {
		t.Fatalf("canonical oracle = %+v; fixture lost its unplaced/active/queued-inventory coverage", want)
	}
	for _, chunk := range []int64{1, 2, 3} {
		got, err := readWakeJobProjection(t.Context(), database, chunk)
		if err != nil {
			t.Fatalf("chunk %d: %v", chunk, err)
		}
		assertSameWakeProjection(t, fmt.Sprintf("chunk size %d", chunk), got, want)
	}
	got, err := ReadWakeJobProjection(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	assertSameWakeProjection(t, "ReadWakeJobProjection", got, want)
}

// Launch count and rate must agree with the live set and run-rate gate.
func TestLiveLaunchLoadMatchesRunRateGate(t *testing.T) {
	database := SetupTestDB(t)
	for _, launch := range []*Launch{
		{Status: LaunchStatusRunning, CostPerHourCents: 150},
		{Status: LaunchStatusLaunching, CostPerHourCents: 25},
		{Status: LaunchStatusPaused, CostPerHourCents: 40},
		{Status: LaunchStatusCancelled, CostPerHourCents: 900},
	} {
		if _, err := CreateLaunch(database, launch); err != nil {
			t.Fatalf("CreateLaunch(%s): %v", launch.Status, err)
		}
	}
	count, rate, err := LiveLaunchLoad(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	gateRate, err := SumActiveLaunchCostPerHourCents(database)
	if err != nil {
		t.Fatal(err)
	}
	live, err := ListRunningLaunches(database)
	if err != nil {
		t.Fatal(err)
	}
	if count != len(live) || rate != gateRate {
		t.Fatalf("LiveLaunchLoad = (%d, %d), run-rate gate sees (%d, %d)", count, rate, len(live), gateRate)
	}
	if count != 3 || rate != 215 {
		t.Fatalf("LiveLaunchLoad = (%d, %d), want (3, 215): the canceled launch must not count", count, rate)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if count, rate, err := LiveLaunchLoad(ctx, database); !errors.Is(err, context.Canceled) || count != 0 || rate != 0 {
		t.Fatalf("canceled LiveLaunchLoad = (%d, %d, %v), want (0, 0, context.Canceled)", count, rate, err)
	}
}

// The empty fingerprint means "no queued work holds a budget". A read that
// could not finish must say so rather than collapse into that value.
func TestPendingRentalBudgetFingerprintReportsCancellation(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "echo funded", "funded", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 1_750_000, 250_000); err != nil {
		t.Fatal(err)
	}
	live, err := PendingRentalBudgetFingerprint(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	if live == ([32]byte{}) {
		t.Fatal("budget-bound queued work produced the empty fingerprint; fixture is not exercising headroom")
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got, err := PendingRentalBudgetFingerprint(ctx, database)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled fingerprint error = %v, want context.Canceled", err)
	}
	if got != ([32]byte{}) {
		t.Fatalf("canceled fingerprint = %x, want zero alongside the error", got)
	}
}

// A canceled dispatch-history lookup is unknown, not a confirmed absence.
func TestLatestDispatchAttemptRunReportsCancellation(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueuedWithGPU(database, "host-alpha", t.TempDir(), "python train.py", "dispatch", "A100")
	if err != nil {
		t.Fatal(err)
	}
	if err := InsertLifecycleEvent(database, &LifecycleEvent{OccurredAt: 2_000, EventKind: EventQueueDispatchFailed, JobID: jobID, Detail: "rsync failed"}); err != nil {
		t.Fatal(err)
	}
	run, ok := LatestDispatchAttemptRun(t.Context(), database, jobID, 1_000, time.Unix(3_000, 0))
	if !ok || run.LookupError != nil || run.Detail != "rsync failed" || run.RetryCount != 1 {
		t.Fatalf("live run = (%+v, %v), want the recorded failure run", run, ok)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if run, ok := LatestDispatchAttemptRun(ctx, database, jobID, 1_000, time.Unix(3_000, 0)); !errors.Is(run.LookupError, context.Canceled) || ok {
		t.Fatalf("canceled run = (%+v, %v), want a canceled lookup error and no confirmed run", run, ok)
	}
}
