package cmd

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/explain"
	"github.com/osteele/weft/internal/ids"
)

// The host name must not contain "cordon": diagnoses print it as the target.
const cordonTestHost = "host-delta"

// isDaemonDispatchReason reports today's queue reason for an inventory job
// that has not reached its host's runner; which variant applies depends on
// the local daemon status files of the machine running the test.
func isDaemonDispatchReason(reason string) bool {
	switch reason {
	case "waiting for daemon dispatch",
		"waiting for daemon dispatch; daemon status unavailable",
		"waiting for daemon dispatch; daemon stale",
		"waiting for daemon dispatch; daemon stopped":
		return true
	default:
		return false
	}
}

// queueCordonTestJob queues a job on host and returns it as not yet on the
// host's runner queue, the state in which status prints the daemon reason.
func queueCordonTestJob(t *testing.T, database *sql.DB, host string) *db.Job {
	t.Helper()
	if err := db.UpsertInventoryExecutionTarget(database, host); err != nil {
		t.Fatalf("UpsertInventoryExecutionTarget: %v", err)
	}
	id, err := db.RecordQueuedWithGPU(database, host, t.TempDir(), "python train.py", "name", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.TargetKind() != db.JobTargetInventoryHost {
		t.Fatalf("job target kind = %q, want inventory host", job.TargetKind())
	}
	job.LastSyncedStatus = ""
	return job
}

func cordonTestMonitor(job *db.Job) string {
	return "monitor with weft status " + ids.FormatJobID(job.ID) + " --wait"
}

func TestQueueReasonNamesCurrentCordonInsteadOfDaemonDispatch(t *testing.T) {
	database := db.SetupTestDB(t)
	job := queueCordonTestJob(t, database, cordonTestHost)
	if err := db.SetInventoryExecutionTargetCordoned(database, cordonTestHost, true, "planned reboot"); err != nil {
		t.Fatalf("SetInventoryExecutionTargetCordoned: %v", err)
	}

	want := "waiting: host host-delta is cordoned: planned reboot; policy hold, not a dispatch delay or daemon problem"
	reason := queueReasonSummary(t.Context(), database, job)
	if reason != want {
		t.Fatalf("queue reason = %q, want %q", reason, want)
	}
	if strings.Contains(reason, "waiting for daemon dispatch") {
		t.Fatalf("cordoned host reported as a daemon dispatch wait: %q", reason)
	}
	if got, wantAction := queuedAction(t.Context(), database, job), "wait; "+want+", "+cordonTestMonitor(job); got != wantAction {
		t.Fatalf("action = %q, want %q", got, wantAction)
	}
}

func TestQueueReasonLabelsScheduledCordonEndAsCordonEndOnly(t *testing.T) {
	const blackout = "scheduled blackout (Wednesday 09:00-16:00 Asia/Shanghai)"
	now := time.Now()
	end := now.Add(3 * time.Hour).Truncate(time.Second)
	endText := end.UTC().Format(time.RFC3339)

	t.Run("schedule owns the cordon", func(t *testing.T) {
		database := db.SetupTestDB(t)
		job := queueCordonTestJob(t, database, cordonTestHost)
		if err := db.SetInventoryExecutionTargetCordoned(database, cordonTestHost, true, blackout); err != nil {
			t.Fatalf("SetInventoryExecutionTargetCordoned: %v", err)
		}
		if err := db.SetInventoryCordonScheduleState(t.Context(), database, cordonTestHost, db.InventoryCordonScheduleState{
			Start: now.Add(-time.Hour).Unix(), End: end.Unix(), Restore: true, Reason: blackout,
		}); err != nil {
			t.Fatalf("SetInventoryCordonScheduleState: %v", err)
		}

		reason := queueReasonSummary(t.Context(), database, job)
		wantPrefix := "waiting: host host-delta is cordoned: " + blackout + "; scheduled hold, cordon scheduled to end " + endText + " (in "
		if !strings.HasPrefix(reason, wantPrefix) {
			t.Fatalf("queue reason = %q, want prefix %q", reason, wantPrefix)
		}
		wantSuffix := "; cordon end only: not a dispatch ETA, and it clears no other hold); policy hold, not a dispatch delay or daemon problem"
		if !strings.HasSuffix(reason, wantSuffix) {
			t.Fatalf("queue reason = %q, want suffix %q", reason, wantSuffix)
		}
		if n := strings.Count(reason, endText); n != 1 {
			t.Fatalf("scheduled end appears %d times, want once and only as the cordon end: %q", n, reason)
		}

		x := explain.ForJob(t.Context(), database, job, now)
		wantEvidence := "Evidence:   cordon schedule: cordon ends " + endText + " (cordon end only; not a dispatch ETA)"
		if diag := explain.DiagnoseText(x); !strings.Contains(diag, wantEvidence) {
			t.Fatalf("diagnosis missing %q:\n%s", wantEvidence, diag)
		}
	})

	t.Run("cordon recorded before the window is not released by it", func(t *testing.T) {
		database := db.SetupTestDB(t)
		job := queueCordonTestJob(t, database, cordonTestHost)
		if err := db.SetInventoryExecutionTargetCordoned(database, cordonTestHost, true, "operator maintenance"); err != nil {
			t.Fatalf("SetInventoryExecutionTargetCordoned: %v", err)
		}
		if err := db.SetInventoryCordonScheduleState(t.Context(), database, cordonTestHost, db.InventoryCordonScheduleState{
			Start: now.Add(-time.Hour).Unix(), End: end.Unix(), Restore: false, Reason: blackout,
		}); err != nil {
			t.Fatalf("SetInventoryCordonScheduleState: %v", err)
		}

		want := "waiting: host host-delta is cordoned: operator maintenance; scheduled hold; policy hold, not a dispatch delay or daemon problem"
		if reason := queueReasonSummary(t.Context(), database, job); reason != want {
			t.Fatalf("queue reason = %q, want %q (no release time for a cordon the schedule does not own)", reason, want)
		}
	})
}

func TestQueueReasonUncordonedHostKeepsDaemonDispatchReason(t *testing.T) {
	database := db.SetupTestDB(t)
	job := queueCordonTestJob(t, database, cordonTestHost)
	if err := db.SetInventoryExecutionTargetCordoned(database, cordonTestHost, false, ""); err != nil {
		t.Fatalf("SetInventoryExecutionTargetCordoned: %v", err)
	}

	reason := queueReasonSummary(t.Context(), database, job)
	if !isDaemonDispatchReason(reason) {
		t.Fatalf("queue reason = %q, want today's daemon dispatch reason", reason)
	}
	if got, want := queuedAction(t.Context(), database, job), "wait; no manual retry or kill indicated, "+cordonTestMonitor(job); got != want {
		t.Fatalf("action = %q, want %q", got, want)
	}
	if diag := explain.DiagnoseText(explain.ForJob(t.Context(), database, job, time.Now())); strings.Contains(diag, "cordon") {
		t.Fatalf("uncordoned host diagnosis mentions a cordon:\n%s", diag)
	}
}

// forgetInventoryTargetRow deletes host's execution-target row while the
// job's attempt still references it, reproducing a host with no row.
func forgetInventoryTargetRow(t *testing.T, database *sql.DB, host string) {
	t.Helper()
	ctx := context.Background()
	conn, err := database.Conn(ctx)
	if err != nil {
		t.Fatalf("conn: %v", err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, `PRAGMA foreign_keys = OFF`); err != nil {
		t.Fatalf("disable foreign keys: %v", err)
	}
	defer func() {
		if _, err := conn.ExecContext(ctx, `PRAGMA foreign_keys = ON`); err != nil {
			t.Errorf("re-enable foreign keys: %v", err)
		}
	}()
	res, err := conn.ExecContext(ctx, `DELETE FROM execution_targets WHERE kind = 'inventory_host' AND host = ?`, host)
	if err != nil {
		t.Fatalf("delete execution target: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n != 1 {
		t.Fatalf("deleted %d execution-target rows for %s (err %v), want 1", n, host, err)
	}
}

func TestQueueReasonHostWithoutTargetRowKeepsTodaysText(t *testing.T) {
	database := db.SetupTestDB(t)
	queued := queueCordonTestJob(t, database, cordonTestHost)
	forgetInventoryTargetRow(t, database, cordonTestHost)
	job, err := db.GetJobByID(database, queued.ID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.TargetKind() != db.JobTargetInventoryHost {
		t.Fatalf("job target kind = %q after row removal, want inventory host", job.TargetKind())
	}
	job.LastSyncedStatus = ""
	targets, err := db.ListExecutionTargetsCached(database)
	if err != nil {
		t.Fatalf("ListExecutionTargetsCached: %v", err)
	}
	for _, target := range targets {
		if target.Kind == db.ExecutionTargetInventoryHost && target.Host == cordonTestHost {
			t.Fatalf("execution-target row for %s still present", cordonTestHost)
		}
	}

	if _, ok, err := explain.InventoryCordonHoldForJob(t.Context(), database, job, time.Now()); ok || err != nil {
		t.Fatalf("InventoryCordonHoldForJob = ok %v, err %v; want no confirmed cordon and no error", ok, err)
	}
	reason := queueReasonSummary(t.Context(), database, job)
	if !isDaemonDispatchReason(reason) {
		t.Fatalf("queue reason = %q, want today's daemon dispatch reason", reason)
	}
	action := queuedAction(t.Context(), database, job)
	if want := "wait; no manual retry or kill indicated, " + cordonTestMonitor(job); action != want {
		t.Fatalf("action = %q, want %q", action, want)
	}
	diag := explain.DiagnoseText(explain.ForJob(t.Context(), database, job, time.Now()))
	for _, text := range []string{reason, action, diag} {
		// Neither "cordoned" nor "not cordoned": the state is unknown.
		if strings.Contains(strings.ToLower(text), "cordon") {
			t.Fatalf("unknown cordon state was rendered as a fact: %q", text)
		}
	}
}

// A per-job recorded blocker is more specific than the host-wide cordon and
// takes precedence over it.
func TestQueueReasonRecordedBlockerOutranksCordon(t *testing.T) {
	database := db.SetupTestDB(t)
	job := queueCordonTestJob(t, database, cordonTestHost)
	if err := db.SetInventoryExecutionTargetCordoned(database, cordonTestHost, true, "planned reboot"); err != nil {
		t.Fatalf("SetInventoryExecutionTargetCordoned: %v", err)
	}
	job.QueueBlockedReason = "remote publication failed: ssh timeout"

	blocker := queueBlockedReasonSummary(job)
	if !strings.Contains(blocker, "remote publication failed: ssh timeout") {
		t.Fatalf("recorded blocker = %q, want the job's queue-block reason", blocker)
	}
	if got := queueReasonSummary(t.Context(), database, job); got != blocker {
		t.Fatalf("queue reason = %q, want the recorded blocker %q", got, blocker)
	}
	if got, want := queuedAction(t.Context(), database, job), "wait; "+blocker+", "+cordonTestMonitor(job); got != want {
		t.Fatalf("action = %q, want %q", got, want)
	}
	x := explain.ForJob(t.Context(), database, job, time.Now())
	if !strings.Contains(x.PrimaryReason, "remote publication failed: ssh timeout") || strings.Contains(x.PrimaryReason, "cordon") {
		t.Fatalf("explanation reason = %q, want the recorded blocker and not the cordon", x.PrimaryReason)
	}
}

func TestCordonAgreesAcrossStatusAndDiagnose(t *testing.T) {
	database := db.SetupTestDB(t)
	job := queueCordonTestJob(t, database, cordonTestHost)
	if err := db.SetInventoryExecutionTargetCordoned(database, cordonTestHost, true, "planned reboot"); err != nil {
		t.Fatalf("SetInventoryExecutionTargetCordoned: %v", err)
	}
	const summary = "host host-delta is cordoned: planned reboot; policy hold, not a dispatch delay or daemon problem"

	values := map[string]string{}
	for _, line := range queuedPlacementLines(t.Context(), database, job) {
		values[line.Label] = line.Value
	}
	if got, want := values["Queue reason"], "waiting: "+summary; got != want {
		t.Fatalf("status queue reason = %q, want %q", got, want)
	}
	if got, want := values["Action"], "wait; waiting: "+summary+", "+cordonTestMonitor(job); got != want {
		t.Fatalf("status action = %q, want %q", got, want)
	}

	x := explain.ForJob(t.Context(), database, job, time.Now())
	if !explanationHasHighConfidenceBlocker(x) || explanationBlockerSummary(x) != values["Queue reason"] {
		t.Fatalf("explanation blocker %q (confidence %q) disagrees with status %q",
			explanationBlockerSummary(x), x.Confidence, values["Queue reason"])
	}
	diag := explain.DiagnoseText(x)
	for _, want := range []string{
		"State:      waiting",
		"Why:        " + summary,
		"Evidence:   cordon: host-delta cordoned: planned reboot",
		"Suggested:  wait: policy hold until host-delta is uncordoned; no manual retry or kill indicated",
	} {
		if !strings.Contains(diag, want) {
			t.Fatalf("diagnosis missing %q:\n%s", want, diag)
		}
	}
	if strings.Contains(diag, "waiting for daemon dispatch") {
		t.Fatalf("diagnosis reports the cordon as a daemon dispatch wait:\n%s", diag)
	}
}
