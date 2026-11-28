package localmutate

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemonapi"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
)

// TestSetProcessedTagSurvivesRealWriterContention is the wb254 regression. A
// separate connection owns the SQLite writer, holding its own uncommitted
// change to the same tags, until the processed mutation has received a real
// SQLITE_BUSY; only then does it commit. The mutation, through the daemon
// handler or the direct fallback, must then apply exactly once to the tags
// current at its commit.
func TestSetProcessedTagSurvivesRealWriterContention(t *testing.T) {
	for _, route := range []string{"daemon", "direct"} {
		for _, tc := range []struct {
			name      string
			processed bool
			initial   []string
			want      []string
		}{
			{name: "mark", processed: true, initial: []string{"unrelated"}, want: []string{"unrelated", "concurrent", db.ProcessedTag}},
			{name: "unmark", processed: false, initial: []string{"unrelated", db.ProcessedTag}, want: []string{"unrelated", "concurrent"}},
		} {
			t.Run(route+"/"+tc.name, func(t *testing.T) {
				database := db.SetupTestDB(t)
				jobID := recordTaggedJob(t, database, tc.initial)
				db.UseWALWriterForTest(t, database)
				holder, err := database.Begin()
				if err != nil {
					t.Fatalf("hold competing writer: %v", err)
				}
				if err := db.SetJobTags(holder, jobID, append(slices.Clone(tc.initial), "concurrent")); err != nil {
					t.Fatalf("competing tag change: %v", err)
				}
				var busy atomic.Int64
				var once sync.Once
				released := make(chan error, 1)
				release := func(commit bool) {
					once.Do(func() {
						if commit {
							released <- holder.Commit()
						} else {
							released <- holder.Rollback()
						}
					})
				}
				claimant := db.OpenSQLiteBusyObserverForTest(t, database, 1, func() {
					busy.Add(1)
					release(true)
				})
				claimant.SetMaxOpenConns(1)
				if route == "daemon" {
					startTagDaemon(t, claimant)
				} else {
					withNoDaemon(t)
				}

				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				err = SetProcessedTag(ctx, claimant, jobID, tc.processed)
				release(false)
				if releaseErr := <-released; releaseErr != nil {
					t.Fatalf("release competing writer: %v", releaseErr)
				}
				if busy.Load() == 0 {
					t.Fatalf("processed mutation never received a real SQLITE_BUSY (err=%v); contention was not exercised", err)
				}
				if err != nil {
					t.Fatalf("SetProcessedTag(%v) after transient writer contention: %v", tc.processed, err)
				}
				if got := jobTags(t, database, jobID); !slices.Equal(got, tc.want) {
					t.Fatalf("tags = %q, want %q", got, tc.want)
				}
				var busyTimeout int
				if err := claimant.QueryRowContext(ctx, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil || busyTimeout != 1 {
					t.Fatalf("pooled claimant busy timeout = %d (err %v), want restored 1", busyTimeout, err)
				}
			})
		}
	}
}

// TestSetProcessedTagCallerDeadlineWhileBlocked pins that the caller's
// deadline bounds the processed mutation even though the claimant's SQLite
// busy handler would wait 30s for the writer, and that a one-connection pool
// wait is bounded too. The call returns promptly, never writes after the
// caller gave up, and leaves the claimant's single pooled connection usable
// with its original busy timeout.
func TestSetProcessedTagCallerDeadlineWhileBlocked(t *testing.T) {
	const claimantBusyTimeoutMS = 30000
	for _, tc := range []struct {
		name       string
		daemon     bool
		poolWait   bool
		wantFinal  []string
		wantClient func(error) bool
	}{
		{
			name: "direct writer held", wantFinal: []string{"unrelated", "held", "after"},
			wantClient: func(err error) bool { return errors.Is(err, context.DeadlineExceeded) },
		},
		{
			name: "direct pool exhausted", poolWait: true, wantFinal: []string{"unrelated", "after"},
			wantClient: func(err error) bool { return errors.Is(err, context.DeadlineExceeded) },
		},
		{
			// The client side times out on its socket deadline; what matters is
			// that the daemon abandons the write once its client has gone.
			name: "daemon writer held", daemon: true, wantFinal: []string{"unrelated", "held", "after"},
			wantClient: func(err error) bool {
				return errors.Is(err, os.ErrDeadlineExceeded) || errors.Is(err, context.DeadlineExceeded)
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID := recordTaggedJob(t, database, []string{"unrelated"})
			db.UseWALWriterForTest(t, database)
			claimant, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=busy_timeout(%d)&_pragma=foreign_keys(ON)&_txlock=immediate", db.Path(), claimantBusyTimeoutMS))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { claimant.Close() })
			claimant.SetMaxOpenConns(1)
			var socketPath string
			if tc.daemon {
				socketPath = startTagDaemon(t, claimant)
			} else {
				withNoDaemon(t)
			}

			var unblock func() error
			if tc.poolWait {
				lease, err := claimant.Conn(t.Context())
				if err != nil {
					t.Fatal(err)
				}
				if stats := claimant.Stats(); stats.OpenConnections != 1 || stats.InUse != 1 {
					t.Fatalf("claimant pool is not exhausted: %+v", stats)
				}
				unblock = lease.Close
			} else {
				holder, err := database.Begin()
				if err != nil {
					t.Fatal(err)
				}
				if err := db.SetJobTags(holder, jobID, []string{"unrelated", "held"}); err != nil {
					t.Fatal(err)
				}
				if err := db.CheckSQLiteWriterHeld(); err != nil {
					_ = holder.Rollback()
					t.Fatalf("competing writer is not held: %v", err)
				}
				unblock = holder.Commit
			}
			var unblockOnce sync.Once
			var unblockErr error
			release := func() { unblockOnce.Do(func() { unblockErr = unblock() }) }
			t.Cleanup(release)

			ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer cancel()
			started := time.Now()
			done := make(chan error, 1)
			go func() { done <- SetProcessedTag(ctx, claimant, jobID, true) }()
			var callErr error
			select {
			case callErr = <-done:
			case <-time.After(5 * time.Second):
				release()
				select {
				case callErr = <-done:
				case <-time.After(5 * time.Second):
				}
				t.Fatalf("processed mutation ignored its deadline while blocked; after release it returned %v", callErr)
			}
			if elapsed := time.Since(started); elapsed > 2*time.Second {
				t.Fatalf("processed mutation returned after %v, want prompt deadline", elapsed)
			}
			if !tc.wantClient(callErr) {
				t.Fatalf("processed mutation error = %v, want the caller deadline", callErr)
			}
			if tc.daemon {
				// The daemon serializes mutations through one writer; a reply to
				// a later request proves the abandoned handler has returned.
				probeCtx, stopProbe := context.WithTimeout(t.Context(), 5*time.Second)
				probeErr := daemonapi.DialMutation(probeCtx, socketPath, "serialization-probe", struct{}{}, nil)
				stopProbe()
				if probeErr == nil || !strings.Contains(probeErr.Error(), "unsupported mutation op") {
					release()
					t.Fatalf("daemon writer stayed blocked after its client gave up: probe %v", probeErr)
				}
			}

			release()
			if unblockErr != nil {
				t.Fatalf("release blocker: %v", unblockErr)
			}
			guard, stopGuard := context.WithTimeout(t.Context(), 5*time.Second)
			defer stopGuard()
			var busyTimeout int
			if err := claimant.QueryRowContext(guard, "PRAGMA busy_timeout").Scan(&busyTimeout); err != nil || busyTimeout != claimantBusyTimeoutMS {
				t.Fatalf("pooled claimant busy timeout = %d (err %v), want restored %d", busyTimeout, err, claimantBusyTimeoutMS)
			}
			// A later write through the same one-connection pool proceeds, and
			// the abandoned processed mutation never lands behind it.
			if err := SetJobTag(guard, claimant, jobID, "after", true); err != nil {
				t.Fatalf("write after abandoned mutation: %v", err)
			}
			if got := jobTags(t, database, jobID); !slices.Equal(got, tc.wantFinal) {
				t.Fatalf("tags = %q, want %q without %q", got, tc.wantFinal, db.ProcessedTag)
			}
		})
	}
}

func recordTaggedJob(t *testing.T, database *sql.DB, tags []string) int64 {
	t.Helper()
	jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		WorkingDir: "/tmp/project",
		Command:    "echo consumed",
	})
	if err != nil {
		t.Fatalf("RecordQueuedJob: %v", err)
	}
	if err := db.SetJobTags(database, jobID, tags); err != nil {
		t.Fatalf("SetJobTags: %v", err)
	}
	if got := jobTags(t, database, jobID); !slices.Equal(got, tags) {
		t.Fatalf("fixture tags = %q, want %q", got, tags)
	}
	return jobID
}

func jobTags(t *testing.T, database *sql.DB, jobID int64) []string {
	t.Helper()
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID(%d): job=%+v err=%v", jobID, job, err)
	}
	return job.Tags
}

func startTagDaemon(t *testing.T, database *sql.DB) string {
	t.Helper()
	socketPath := testDaemonSocketPath(t)
	server, err := daemonapi.StartServerWithOptions(t.Context(), database, socketPath, daemonapi.ServerOptions{
		Mutate: Handler,
	})
	if err != nil {
		t.Fatalf("StartServerWithOptions: %v", err)
	}
	t.Cleanup(func() { server.Close() })
	withTestDaemon(t, socketPath)
	return socketPath
}
