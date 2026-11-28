package ops

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/placementintent"
)

// duplicateRunRiskDrain is one of the two automatic drains of a host Weft
// cannot observe. Both go through unplaceQueuedInventoryJobsOnHostFor.
type duplicateRunRiskDrain struct {
	name string
	run  func(t *testing.T, database *sql.DB, host string)
}

var duplicateRunRiskDrains = []duplicateRunRiskDrain{
	{name: "connectivity cordon", run: func(t *testing.T, database *sql.DB, host string) {
		t.Helper()
		now := time.Now()
		observeRunner(t, database, "ref-host", now.Add(-time.Minute))
		observeRunner(t, database, host, now.Add(-45*time.Minute))
		if _, err := HandleHostConnectivity(context.Background(), database, now); err != nil {
			t.Fatal(err)
		}
		if c, reason := cordonState(t, database, host); !c || !strings.HasPrefix(reason, connectivityAutoCordonReason) {
			t.Fatalf("%s cordon = %v %q; the connectivity drain did not run", host, c, reason)
		}
	}},
	{name: "source-sync wedge drain", run: func(t *testing.T, database *sql.DB, host string) {
		t.Helper()
		recordWedgeStreak(t, database, host, sourceSyncWedgeThreshold)
		maybeHandleSourceSyncWedge(database, host, slog.Default())
		if c, _ := cordonState(t, database, host); !c {
			t.Fatalf("%s was not cordoned; the wedge drain did not run", host)
		}
	}},
}

// setGlobalDuplicateRunRisk replaces the single test seam for the global
// policy for the duration of the test.
func setGlobalDuplicateRunRisk(t *testing.T, read func() bool) {
	t.Helper()
	previous := avoidDuplicateRuns
	avoidDuplicateRuns = read
	t.Cleanup(func() { avoidDuplicateRuns = previous })
}

// queueDispatchedOn queues a job on host whose current attempt has a recorded
// successful dispatch: it may already be running there.
func queueDispatchedOn(t *testing.T, database *sql.DB, host string) int64 {
	t.Helper()
	now := time.Now()
	id := queueOnSince(t, database, host, now.Add(-6*time.Hour))
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventQueueDispatchOK,
		JobID:      id,
		OccurredAt: now.Add(-5 * time.Hour).Unix(),
	}); err != nil {
		t.Fatal(err)
	}
	return id
}

func storeJobDuplicateRunRisk(value string) func(*testing.T, *sql.DB, int64) {
	return func(t *testing.T, database *sql.DB, id int64) {
		t.Helper()
		if err := db.SetJobMetadata(database, id, &db.JobMetadata{DuplicateRunRisk: db.JobDuplicateRunRisk(value)}); err != nil {
			t.Fatalf("store duplicate-run-risk %q on job %d: %v", value, id, err)
		}
	}
}

func storeRawJobMetadata(raw string) func(*testing.T, *sql.DB, int64) {
	return func(t *testing.T, database *sql.DB, id int64) {
		t.Helper()
		if _, err := database.Exec(`UPDATE job_attempts SET job_metadata = ? WHERE job_id = ?`, raw, id); err != nil {
			t.Fatalf("store raw metadata on job %d: %v", id, err)
		}
	}
}

func placementReasons(t *testing.T, database *sql.DB, id int64) (*db.Job, string) {
	t.Helper()
	job, err := db.GetJobByID(database, id)
	if err != nil || job == nil {
		t.Fatalf("reload job %d: %+v, %v", id, job, err)
	}
	return job, strings.Join(job.PlacementReasons, "\n")
}

// A job's own duplicate-run-risk decides for that job; the global setting
// decides only for a job with none. An override that cannot be read as accept
// or avoid holds the job. Both drains honor it, and the held job's placement
// reason says which policy kept it.
func TestDrainsResolveDuplicateRunRiskPerJob(t *testing.T) {
	const (
		jobSource    = "(job setting"
		globalSource = "(global [autopilot] setting"
	)
	cases := []struct {
		name        string
		globalAvoid bool
		store       func(*testing.T, *sql.DB, int64) // nil: no per-job value
		// companion also stores the value on a never-dispatched job, which no
		// policy holds: avoid only keeps a job that may already be running.
		companion    bool
		wantReplaced bool
		wantReason   string // held only: substring naming the policy
		wantSource   string // held only
		wantKept     db.JobDuplicateRunRisk
	}{
		{name: "per-job avoid beats global accept", globalAvoid: false, store: storeJobDuplicateRunRisk("avoid"), companion: true,
			wantReason: "its own duplicate-run-risk is avoid", wantSource: jobSource},
		{name: "per-job accept beats global avoid", globalAvoid: true, store: storeJobDuplicateRunRisk("accept"), companion: true,
			wantReplaced: true, wantKept: db.JobDuplicateRunRiskAccept},
		{name: "no override follows global avoid", globalAvoid: true, companion: true,
			wantReason: "duplicate_run_risk is avoid", wantSource: globalSource},
		{name: "no override follows global accept", globalAvoid: false, companion: true, wantReplaced: true},
		{name: "per-job avoid with global avoid names the job", globalAvoid: true, store: storeJobDuplicateRunRisk("avoid"),
			wantReason: "its own duplicate-run-risk is avoid", wantSource: jobSource},
		{name: "invalid stored value avoids", globalAvoid: false, store: storeJobDuplicateRunRisk("sometimes"), companion: true,
			wantReason: `stored duplicate-run-risk "sometimes" is not accept or avoid`, wantSource: jobSource},
		{name: "non-string stored value avoids", globalAvoid: false, store: storeRawJobMetadata(`{"duplicate_run_risk": 5}`),
			wantReason: `stored duplicate-run-risk "5" is not accept or avoid`, wantSource: jobSource},
		{name: "unreadable job metadata avoids", globalAvoid: false, store: storeRawJobMetadata(`{not json`),
			wantReason: "job metadata cannot be read", wantSource: jobSource},
	}
	for _, drain := range duplicateRunRiskDrains {
		for _, tc := range cases {
			t.Run(drain.name+"/"+tc.name, func(t *testing.T) {
				setGlobalDuplicateRunRisk(t, func() bool { return tc.globalAvoid })
				mockSSHFunc(t, func(_, _ string) (string, string, int) { return "", "", 0 })
				database := db.SetupTestDB(t)
				const host = "gone-host"

				dispatched := queueDispatchedOn(t, database, host)
				neverDispatched := queueOnSince(t, database, host, time.Now().Add(-6*time.Hour))
				if tc.store != nil {
					tc.store(t, database, dispatched)
					if tc.companion {
						tc.store(t, database, neverDispatched)
					}
				}

				drain.run(t, database, host)

				if moved, _ := placementReasons(t, database, neverDispatched); moved.HasInventoryHost() {
					t.Fatalf("never-dispatched job stayed on %q; no policy holds a job that cannot be running", moved.Host)
				}
				job, held := placementReasons(t, database, dispatched)
				if returned := !job.HasInventoryHost(); returned != tc.wantReplaced {
					t.Fatalf("dispatched job returned to the pool = %t, want %t (host %q, reasons %q)", returned, tc.wantReplaced, job.Host, held)
				}
				if tc.wantReplaced {
					if strings.Contains(held, "was not re-placed") {
						t.Fatalf("re-placed job carries a held reason: %q", held)
					}
					if tc.wantKept != "" {
						if value, set, valid := job.DuplicateRunRiskOverride(); !set || !valid || value != tc.wantKept {
							t.Fatalf("after re-placement the job's policy = %q (set %t, valid %t), want %q kept", value, set, valid, tc.wantKept)
						}
					}
					return
				}
				if job.Host != host {
					t.Fatalf("held job host = %q, want %q", job.Host, host)
				}
				if !strings.Contains(held, "held on "+host) || !strings.Contains(held, tc.wantReason) {
					t.Fatalf("placement reasons %q do not say %q kept the job on %s", held, tc.wantReason, host)
				}
				if !strings.Contains(held, tc.wantSource) {
					t.Fatalf("placement reasons %q do not name the policy source %q", held, tc.wantSource)
				}
				other := globalSource
				if tc.wantSource == globalSource {
					other = jobSource
				}
				if strings.Contains(held, other) {
					t.Fatalf("placement reasons %q name the wrong policy source %q", held, other)
				}
			})
		}
	}
}

// The global setting is read only for a job without its own policy, and at
// most once per drain however many such jobs there are.
func TestDrainReadsTheGlobalDuplicateRunRiskOnlyWhenNeeded(t *testing.T) {
	mockSSHFunc(t, func(_, _ string) (string, string, int) { return "", "", 0 })
	const host = "gone-host"

	t.Run("every job carries its own policy", func(t *testing.T) {
		setGlobalDuplicateRunRisk(t, func() bool {
			t.Error("global duplicate_run_risk read although every job carries its own policy")
			return true
		})
		database := db.SetupTestDB(t)
		id := queueDispatchedOn(t, database, host)
		storeJobDuplicateRunRisk("accept")(t, database, id)
		if moved := unplaceQueuedInventoryJobsOnHostFor(database, host, slog.Default(), "test drain", "test"); moved != 1 {
			t.Fatalf("moved = %d, want 1", moved)
		}
	})

	t.Run("several jobs without a policy", func(t *testing.T) {
		reads := 0
		setGlobalDuplicateRunRisk(t, func() bool { reads++; return false })
		database := db.SetupTestDB(t)
		queueDispatchedOn(t, database, host)
		queueDispatchedOn(t, database, host)
		if moved := unplaceQueuedInventoryJobsOnHostFor(database, host, slog.Default(), "test drain", "test"); moved != 2 {
			t.Fatalf("moved = %d, want 2", moved)
		}
		if reads != 1 {
			t.Fatalf("global policy read %d times in one drain, want 1", reads)
		}
	})
}

// A pool-bound job is moved only by the qualified relocation. Neither drain
// returns it to the pool, under either global value, whatever the job's own
// policy says, and whether or not it may already be running.
func TestDrainsNeverReplacePoolBoundJobsWhateverTheDuplicateRunRisk(t *testing.T) {
	for _, drain := range duplicateRunRiskDrains {
		for _, globalAvoid := range []bool{false, true} {
			for _, own := range []string{"", "accept", "avoid"} {
				name := fmt.Sprintf("%s/global avoid=%t/job=%q", drain.name, globalAvoid, own)
				t.Run(name, func(t *testing.T) {
					setGlobalDuplicateRunRisk(t, func() bool { return globalAvoid })
					mockSSHFunc(t, func(_, _ string) (string, string, int) { return "", "", 0 })
					database := db.SetupTestDB(t)
					const host = "gone-host"

					poolDispatched := queueDispatchedOn(t, database, host)
					poolIdle := queueOnSince(t, database, host, time.Now().Add(-6*time.Hour))
					for _, id := range []int64{poolDispatched, poolIdle} {
						overrides := &db.CLIResourceOverrides{HostPlacementIntent: &placementintent.Intent{Mode: "pool"}}
						if err := db.SetJobCLIResourceOverrides(database, id, overrides); err != nil {
							t.Fatalf("attach intent: %v", err)
						}
						if own != "" {
							storeJobDuplicateRunRisk(own)(t, database, id)
						}
					}
					plain := queueOnSince(t, database, host, time.Now().Add(-6*time.Hour))

					drain.run(t, database, host)

					for _, id := range []int64{poolDispatched, poolIdle} {
						job, reasons := placementReasons(t, database, id)
						if !job.HasInventoryHost() || job.Host != host {
							t.Fatalf("pool-bound job %d was re-placed off %s (host %q)", id, host, job.Host)
						}
						if !strings.Contains(reasons, "held on "+host) {
							t.Fatalf("pool-bound job %d reasons %q do not say why it stayed", id, reasons)
						}
						if strings.Contains(reasons, "duplicate") {
							t.Fatalf("pool-bound job %d reasons %q blame the duplicate-run policy; pool authority kept it", id, reasons)
						}
					}
					if job, _ := placementReasons(t, database, plain); job.HasInventoryHost() {
						t.Fatalf("ordinary never-dispatched job stayed on %q; the drain did not run", job.Host)
					}
				})
			}
		}
	}
}

func TestResolveDuplicateRunRisk(t *testing.T) {
	never := &globalDuplicateRunRisk{read: func() bool {
		t.Error("global policy read for a job with its own policy")
		return false
	}}
	withPolicy := func(v db.JobDuplicateRunRisk) *db.Job {
		return &db.Job{Metadata: &db.JobMetadata{DuplicateRunRisk: v}}
	}
	if got := resolveDuplicateRunRisk(withPolicy("avoid"), never); !got.avoid || got.source != duplicateRunRiskFromJob {
		t.Fatalf("job avoid = %+v", got)
	}
	if got := resolveDuplicateRunRisk(withPolicy(" Accept "), never); got.avoid || got.source != duplicateRunRiskFromJob {
		t.Fatalf("job accept (case and spacing ignored) = %+v", got)
	}
	if got := resolveDuplicateRunRisk(withPolicy("sometimes"), never); !got.avoid || got.source != duplicateRunRiskFromJob {
		t.Fatalf("invalid job value = %+v, want avoid from the job", got)
	}
	globalAvoid := &globalDuplicateRunRisk{read: func() bool { return true }}
	if got := resolveDuplicateRunRisk(&db.Job{}, globalAvoid); !got.avoid || got.source != duplicateRunRiskFromGlobal {
		t.Fatalf("no override under global avoid = %+v", got)
	}
	globalAccept := &globalDuplicateRunRisk{read: func() bool { return false }}
	if got := resolveDuplicateRunRisk(&db.Job{Metadata: &db.JobMetadata{}}, globalAccept); got.avoid || got.source != duplicateRunRiskFromGlobal {
		t.Fatalf("no override under global accept = %+v", got)
	}
}
