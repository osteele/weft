package ops

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func observeRunner(t *testing.T, database *sql.DB, host string, at time.Time) {
	t.Helper()
	if err := db.RecordHostAgentRuntime(database, host, "v1", 5, at); err != nil {
		t.Fatalf("record runtime %s: %v", host, err)
	}
}

func cordonState(t *testing.T, database *sql.DB, host string) (bool, string) {
	t.Helper()
	cordoned, reason, err := db.IsInventoryExecutionTargetCordoned(context.Background(), database, host)
	if err != nil {
		t.Fatalf("cordon lookup: %v", err)
	}
	return cordoned, reason
}

// queueOn gives host waiting work, which is what makes a stale observation
// meaningful: only hosts with work are synced and so observed.
func queueOn(t *testing.T, database *sql.DB, host string) {
	t.Helper()
	queueOnSince(t, database, host, time.Now().Add(-6*time.Hour))
}

// queueOnSince queues a job on host whose current attempt was queued there at
// queuedAt. The job itself is old: creation time must not matter.
func queueOnSince(t *testing.T, database *sql.DB, host string, queuedAt time.Time) int64 {
	t.Helper()
	id, err := db.RecordQueued(database, host, "/tmp", "echo hi", "job on "+host)
	if err != nil {
		t.Fatalf("record queued on %s: %v", host, err)
	}
	if _, err := database.Exec(`UPDATE jobs SET created_at = ? WHERE id = ?`, time.Now().Add(-6*time.Hour).Unix(), id); err != nil {
		t.Fatalf("age job %d: %v", id, err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, queuedAt.Unix(), id); err != nil {
		t.Fatalf("set queue time of job %d: %v", id, err)
	}
	return id
}

// With the runner unobserved, a job the database lists as queued may already be
// running there. The duplicate_run_risk policy decides what to do about that:
// under "avoid" only a job that was never dispatched is returned to the pool and
// a dispatched one stays and says why; under "accept" both are returned.
func TestConnectivityCordonHonorsTheDuplicateRunRiskPolicy(t *testing.T) {
	for _, tc := range []struct {
		name           string
		avoid          bool
		wantDispatched bool // the dispatched job is returned to the pool
	}{
		{name: "avoid keeps a possibly running job in place", avoid: true, wantDispatched: false},
		{name: "accept returns it to the pool", avoid: false, wantDispatched: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			previous := avoidDuplicateRuns
			avoidDuplicateRuns = func() bool { return tc.avoid }
			t.Cleanup(func() { avoidDuplicateRuns = previous })

			database := db.SetupTestDB(t)
			now := time.Now()
			observeRunner(t, database, "ref-host", now.Add(-time.Minute))
			observeRunner(t, database, "gone-host", now.Add(-45*time.Minute))
			neverDispatched := queueOnSince(t, database, "gone-host", now.Add(-6*time.Hour))
			dispatched := queueOnSince(t, database, "gone-host", now.Add(-6*time.Hour))
			if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
				EventKind:  db.EventQueueDispatchOK,
				JobID:      dispatched,
				OccurredAt: now.Add(-5 * time.Hour).Unix(),
			}); err != nil {
				t.Fatal(err)
			}

			if _, err := HandleHostConnectivity(context.Background(), database, now); err != nil {
				t.Fatal(err)
			}

			moved, err := db.GetJobByID(database, neverDispatched)
			if err != nil || moved == nil || moved.HasInventoryHost() {
				t.Fatalf("never-dispatched job = %+v, %v; want it returned to the pool under either policy", moved, err)
			}
			job, err := db.GetJobByID(database, dispatched)
			if err != nil || job == nil {
				t.Fatalf("reload dispatched job: %+v, %v", job, err)
			}
			if returned := !job.HasInventoryHost(); returned != tc.wantDispatched {
				t.Fatalf("dispatched job returned to the pool = %t, want %t (host %q)", returned, tc.wantDispatched, job.Host)
			}
			if !tc.wantDispatched {
				if held := strings.Join(job.PlacementReasons, "\n"); !strings.Contains(held, "duplicate_run_risk is avoid") {
					t.Fatalf("placement reasons %q do not name the policy that kept the job", held)
				}
			}
		})
	}
}

// A job that waited elsewhere or in the pool keeps its creation time; only the
// time it was queued on this host says how long the host has had work.
func TestConnectivityCordonWaitsOutReplacedWorkOnAnIdleHost(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	observeRunner(t, database, "ref-host", now.Add(-time.Minute))
	observeRunner(t, database, "idle-then-busy", now.Add(-3*time.Hour))
	queueOnSince(t, database, "idle-then-busy", now.Add(-30*time.Second))
	report, err := HandleHostConnectivity(context.Background(), database, now)
	if err != nil {
		t.Fatal(err)
	}
	if report.Cordoned != 0 {
		t.Fatalf("cordoned = %d, want 0: a re-placed job gives the host no history of work", report.Cordoned)
	}
}

func TestConnectivityCordonShortDropoutRestartsTheStableWindow(t *testing.T) {
	database := db.SetupTestDB(t)
	base := time.Now()
	observeRunner(t, database, "ref-host", base.Add(-time.Minute))
	observeRunner(t, database, "gone-host", base.Add(-45*time.Minute))
	queueOn(t, database, "gone-host")
	if _, err := HandleHostConnectivity(context.Background(), database, base); err != nil {
		t.Fatal(err)
	}

	// Back for a while, then silent for 20 minutes (under the cordon bound).
	t1 := base.Add(12 * time.Minute)
	observeRunner(t, database, "ref-host", t1)
	observeRunner(t, database, "gone-host", t1)
	if _, err := HandleHostConnectivity(context.Background(), database, t1); err != nil {
		t.Fatal(err)
	}
	t2 := t1.Add(20 * time.Minute)
	observeRunner(t, database, "ref-host", t2)
	if _, err := HandleHostConnectivity(context.Background(), database, t2); err != nil {
		t.Fatal(err)
	}
	// It reports again; the dropout at t2 must hold the cordon for a full window.
	t3 := t2.Add(5 * time.Minute)
	observeRunner(t, database, "ref-host", t3)
	observeRunner(t, database, "gone-host", t3)
	report, err := HandleHostConnectivity(context.Background(), database, t3)
	if err != nil {
		t.Fatal(err)
	}
	if report.Lifted != 0 {
		t.Fatal("cordon lifted although the host had just dropped out")
	}
}

func TestConnectivityCordonWaitsOutNewWorkOnAnIdleHost(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	observeRunner(t, database, "ref-host", now.Add(-time.Minute))
	// The observation aged while the host sat idle; work lands just now.
	observeRunner(t, database, "idle-then-busy", now.Add(-3*time.Hour))
	queueOnSince(t, database, "idle-then-busy", now)
	report, err := HandleHostConnectivity(context.Background(), database, now)
	if err != nil {
		t.Fatal(err)
	}
	if report.Cordoned != 0 {
		t.Fatalf("cordoned = %d, want 0: the host has had work for only moments", report.Cordoned)
	}
	if c, _ := cordonState(t, database, "idle-then-busy"); c {
		t.Fatal("a host that only just received work was cordoned")
	}
}

func TestConnectivityCordonIgnoresIdleHostsWithOldObservations(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	observeRunner(t, database, "ref-host", now.Add(-time.Minute))
	queueOn(t, database, "ref-host")
	// Healthy but idle: nothing syncs it, so its observation simply ages.
	observeRunner(t, database, "idle-host", now.Add(-3*time.Hour))

	report, err := HandleHostConnectivity(context.Background(), database, now)
	if err != nil {
		t.Fatal(err)
	}
	if report.Cordoned != 0 {
		t.Fatalf("cordoned = %d, want 0 for an idle host", report.Cordoned)
	}
	if c, _ := cordonState(t, database, "idle-host"); c {
		t.Fatal("an idle host with an old observation was cordoned")
	}
}

func TestConnectivityCordonedHostsAreSyncedToObserveRecovery(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.SetInventoryExecutionTargetCordoned(database, "lost", true, connectivityAutoCordonReason+": test"); err != nil {
		t.Fatal(err)
	}
	if err := db.SetInventoryExecutionTargetCordoned(database, "ops", true, "operator maintenance"); err != nil {
		t.Fatal(err)
	}
	hosts, err := HostsWithConnectivityCordon(context.Background(), database)
	if err != nil {
		t.Fatal(err)
	}
	if len(hosts) != 1 || hosts[0] != "lost" {
		t.Fatalf("hosts = %v, want only the connectivity-cordoned host", hosts)
	}
}

func TestConnectivityCordonAppliesAfterSustainedStaleness(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	observeRunner(t, database, "ref-host", now.Add(-time.Minute))
	observeRunner(t, database, "lost-host", now.Add(-20*time.Minute))
	observeRunner(t, database, "gone-host", now.Add(-45*time.Minute))
	queueOn(t, database, "gone-host")

	report, err := HandleHostConnectivity(context.Background(), database, now)
	if err != nil {
		t.Fatal(err)
	}
	if report.Cordoned != 1 {
		t.Fatalf("cordoned = %d, want 1 (only the host stale beyond the bound)", report.Cordoned)
	}
	if c, reason := cordonState(t, database, "gone-host"); !c || !strings.HasPrefix(reason, connectivityAutoCordonReason) {
		t.Fatalf("gone-host cordon = %v %q", c, reason)
	}
	if c, _ := cordonState(t, database, "lost-host"); c {
		t.Fatal("host stale for less than the bound was cordoned")
	}
	if c, _ := cordonState(t, database, "ref-host"); c {
		t.Fatal("fresh host was cordoned")
	}
}

func TestConnectivityCordonSuppressedWithoutAReferenceObservation(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	observeRunner(t, database, "a", now.Add(-2*time.Hour))
	observeRunner(t, database, "b", now.Add(-3*time.Hour))
	queueOn(t, database, "a")
	queueOn(t, database, "b")

	report, err := HandleHostConnectivity(context.Background(), database, now)
	if err != nil {
		t.Fatal(err)
	}
	if report.Cordoned != 0 || !report.Suppressed {
		t.Fatalf("report = %+v, want suppressed with no cordon", report)
	}
	if c, _ := cordonState(t, database, "a"); c {
		t.Fatal("host cordoned although this machine may be the one offline")
	}
}

func TestConnectivityCordonLiftsOnlyAfterStableObservation(t *testing.T) {
	database := db.SetupTestDB(t)
	base := time.Now()
	observeRunner(t, database, "ref-host", base.Add(-time.Minute))
	observeRunner(t, database, "gone-host", base.Add(-45*time.Minute))
	queueOn(t, database, "gone-host")
	if _, err := HandleHostConnectivity(context.Background(), database, base); err != nil {
		t.Fatal(err)
	}

	// The host reports again, but has not been stable for the full window.
	soon := base.Add(10 * time.Minute)
	observeRunner(t, database, "ref-host", soon)
	observeRunner(t, database, "gone-host", soon)
	report, err := HandleHostConnectivity(context.Background(), database, soon)
	if err != nil {
		t.Fatal(err)
	}
	if report.Lifted != 0 {
		t.Fatal("cordon lifted before the stable window elapsed")
	}

	later := base.Add(20 * time.Minute)
	observeRunner(t, database, "ref-host", later)
	observeRunner(t, database, "gone-host", later)
	report, err = HandleHostConnectivity(context.Background(), database, later)
	if err != nil {
		t.Fatal(err)
	}
	if report.Lifted != 1 {
		t.Fatalf("lifted = %d, want 1", report.Lifted)
	}
	if c, _ := cordonState(t, database, "gone-host"); c {
		t.Fatal("stable host stayed cordoned")
	}
}

func TestConnectivityCordonNeverTouchesOtherCordons(t *testing.T) {
	database := db.SetupTestDB(t)
	base := time.Now()
	observeRunner(t, database, "ref-host", base.Add(-time.Minute))
	observeRunner(t, database, "gone-host", base.Add(-45*time.Minute))
	queueOn(t, database, "gone-host")
	if _, err := HandleHostConnectivity(context.Background(), database, base); err != nil {
		t.Fatal(err)
	}

	// An explicit cordon replaces the automatic one's reason.
	if err := db.SetInventoryExecutionTargetCordoned(database, "gone-host", true, "operator maintenance"); err != nil {
		t.Fatal(err)
	}
	later := base.Add(time.Hour)
	observeRunner(t, database, "ref-host", later)
	observeRunner(t, database, "gone-host", later)
	report, err := HandleHostConnectivity(context.Background(), database, later)
	if err != nil {
		t.Fatal(err)
	}
	if report.Lifted != 0 {
		t.Fatal("operator cordon was lifted automatically")
	}
	if c, reason := cordonState(t, database, "gone-host"); !c || reason != "operator maintenance" {
		t.Fatalf("cordon = %v %q, want the operator's untouched", c, reason)
	}
}

func TestConnectivityCordonIgnoresNeverObservedHosts(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	observeRunner(t, database, "ref-host", now.Add(-time.Minute))
	if err := db.UpsertInventoryExecutionTarget(database, "never-seen"); err != nil {
		t.Fatal(err)
	}
	if _, err := HandleHostConnectivity(context.Background(), database, now); err != nil {
		t.Fatal(err)
	}
	if c, _ := cordonState(t, database, "never-seen"); c {
		t.Fatal("a host that was never observed was treated as lost")
	}
}

func TestConnectivityCordonLiftsForAHostWhoseClockRunsSlightlyAhead(t *testing.T) {
	database := db.SetupTestDB(t)
	base := time.Now()
	observeRunner(t, database, "ref-host", base.Add(-time.Minute))
	observeRunner(t, database, "gone-host", base.Add(-45*time.Minute))
	queueOn(t, database, "gone-host")
	if _, err := HandleHostConnectivity(context.Background(), database, base); err != nil {
		t.Fatal(err)
	}

	later := base.Add(20 * time.Minute)
	observeRunner(t, database, "ref-host", later)
	// The host's own heartbeat stamp is two minutes ahead of this machine.
	observeRunner(t, database, "gone-host", later.Add(2*time.Minute))
	report, err := HandleHostConnectivity(context.Background(), database, later)
	if err != nil {
		t.Fatal(err)
	}
	if report.Lifted != 1 {
		t.Fatalf("lifted = %d, want 1: a small clock skew must not hold the cordon", report.Lifted)
	}
}
