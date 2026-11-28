package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/cloudproviders"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/processguard"
)

func openMigratedTestDB(t *testing.T) *sql.DB {
	database, _ := openMigratedTestDBAtPath(t)
	return database
}

// openMigratedTestDBAtPath is openMigratedTestDB that also returns the database
// file path, so lifecycle tests can open an independent SQLite writer against
// the same file.
func openMigratedTestDBAtPath(t *testing.T) (*sql.DB, string) {
	t.Helper()
	tmp, err := os.CreateTemp(t.TempDir(), "weft-orch-test-*.db")
	if err != nil {
		t.Fatalf("CreateTemp: %v", err)
	}
	tmp.Close()
	cleanup := db.SetDBPath(tmp.Name())
	t.Cleanup(func() {
		cleanup()
		os.Remove(tmp.Name())
	})
	database, err := db.Open()
	if err != nil {
		t.Fatalf("db.Open: %v", err)
	}
	t.Cleanup(func() { database.Close() })
	return database, tmp.Name()
}

// waitFor polls cond until it holds or the deadline passes. Conditions on
// concurrent runner state (heartbeat loss, goroutine exit) become deterministic
// without long sleeps.
func waitFor(t *testing.T, within time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("condition not met within %s", within)
}

// holdAutopilotWriterLock opens an independent writer on path, takes the real
// SQLite writer with a transaction, and returns a func that releases it. The
// test fails unless an independent no-busy-handler probe confirms the writer
// is genuinely held, so the contention in these tests is not simulated.
func holdAutopilotWriterLock(t *testing.T, path string) (unblock func()) {
	t.Helper()
	blocker, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_txlock=immediate", path))
	if err != nil {
		t.Fatalf("open writer blocker: %v", err)
	}
	t.Cleanup(func() { blocker.Close() })
	tx, err := blocker.Begin()
	if err != nil {
		t.Fatalf("begin writer lock: %v", err)
	}
	if _, err := tx.Exec(`UPDATE autopilot_state SET paused = paused WHERE id = 1`); err != nil {
		t.Fatalf("take writer lock: %v", err)
	}
	if err := db.CheckSQLiteWriterHeld(); err != nil {
		t.Fatalf("writer lock not held: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	var once sync.Once
	return func() {
		once.Do(func() {
			if err := tx.Rollback(); err != nil {
				t.Errorf("release writer lock: %v", err)
			}
		})
	}
}

func TestAutopilotRunner_AcquireReleaseHappyPath(t *testing.T) {
	database := openMigratedTestDB(t)
	r := NewAutopilotRunner(database, "test")
	if err := r.TryAcquire(); err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}
	state, err := db.LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state.PassStartedAt.IsZero() {
		t.Fatal("expected PassStartedAt to be set after acquire")
	}
	if err := r.Release(time.Millisecond, "ok", nil); err != nil {
		t.Fatalf("Release: %v", err)
	}
	state, err = db.LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState after release: %v", err)
	}
	if !state.PassStartedAt.IsZero() {
		t.Error("PassStartedAt should clear on Release")
	}
	if state.LastPassSummary != "ok" {
		t.Errorf("LastPassSummary = %q, want %q", state.LastPassSummary, "ok")
	}
}

func TestAutopilotRunner_BusyOnSecondAcquire(t *testing.T) {
	database := openMigratedTestDB(t)
	r1 := NewAutopilotRunner(database, "first")
	if err := r1.TryAcquire(); err != nil {
		t.Fatalf("first acquire: %v", err)
	}
	defer r1.Release(0, "", nil)

	r2 := NewAutopilotRunner(database, "second")
	err := r2.TryAcquire()
	if !errors.Is(err, ErrAutopilotBusy) {
		t.Fatalf("expected ErrAutopilotBusy, got %v", err)
	}
}

func TestAutopilotRunner_PausedReturnsErr(t *testing.T) {
	database := openMigratedTestDB(t)
	if _, err := db.PauseAutopilot(database, "tester", "test"); err != nil {
		t.Fatalf("PauseAutopilot: %v", err)
	}
	r := NewAutopilotRunner(database, "test")
	err := r.TryAcquire()
	if !errors.Is(err, ErrAutopilotPaused) {
		t.Fatalf("expected ErrAutopilotPaused, got %v", err)
	}
}

func TestAutopilotRunner_IgnorePausedAllowsManualClaim(t *testing.T) {
	database := openMigratedTestDB(t)
	if _, err := db.PauseAutopilot(database, "tester", "test"); err != nil {
		t.Fatalf("PauseAutopilot: %v", err)
	}
	r := NewAutopilotRunnerWithOptions(database, "manual-place", AutopilotRunnerOptions{
		IgnorePaused: true,
	})
	if err := r.TryAcquire(); err != nil {
		t.Fatalf("TryAcquire with IgnorePaused: %v", err)
	}
	if err := r.Release(time.Millisecond, "manual place", nil); err != nil {
		t.Fatalf("Release: %v", err)
	}
	paused, err := IsAutopilotPaused(database)
	if err != nil {
		t.Fatalf("IsAutopilotPaused: %v", err)
	}
	if !paused {
		t.Fatal("manual claim must not clear sticky autopilot pause")
	}
}

func TestAutopilotRunner_StaleBinaryEnforcedByDefault(t *testing.T) {
	database := openMigratedTestDB(t)
	oldEnsureCurrentBinary := ensureCurrentBinary
	ensureCurrentBinary = func() error { return processguard.ErrBinaryChanged }
	t.Cleanup(func() { ensureCurrentBinary = oldEnsureCurrentBinary })

	r := NewAutopilotRunner(database, "test")
	err := r.TryAcquire()
	if !errors.Is(err, processguard.ErrBinaryChanged) {
		t.Fatalf("expected ErrBinaryChanged, got %v", err)
	}
}

func TestAutopilotRunner_BinaryChangeYieldsAfterCurrentPass(t *testing.T) {
	database := openMigratedTestDB(t)
	oldEnsureCurrentBinary := ensureCurrentBinary
	current := true
	ensureCurrentBinary = func() error {
		if current {
			return nil
		}
		return processguard.ErrBinaryChanged
	}
	t.Cleanup(func() { ensureCurrentBinary = oldEnsureCurrentBinary })

	r := NewAutopilotRunner(database, "list-tui")
	if err := r.TryAcquire(); err != nil {
		t.Fatalf("initial TryAcquire: %v", err)
	}
	current = false
	if err := r.Release(time.Millisecond, "ok", nil); err != nil {
		t.Fatalf("release in-flight pass after binary change: %v", err)
	}
	if err := r.TryAcquire(); !errors.Is(err, processguard.ErrBinaryChanged) {
		t.Fatalf("stale runner reacquire = %v, want ErrBinaryChanged", err)
	}

	state, err := db.LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state.ActiveRunnerPID != 0 {
		t.Fatalf("active runner PID = %d, want yielded slot", state.ActiveRunnerPID)
	}

	current = true // Models the replacement daemon running the installed binary.
	replacement := NewAutopilotRunner(database, "daemon/replacement")
	if err := replacement.TryAcquire(); err != nil {
		t.Fatalf("replacement TryAcquire: %v", err)
	}
	if err := replacement.Release(time.Millisecond, "replacement", nil); err != nil {
		t.Fatalf("replacement Release: %v", err)
	}
}

func TestIsAutopilotPaused(t *testing.T) {
	database := openMigratedTestDB(t)
	if paused, err := IsAutopilotPaused(database); err != nil || paused {
		t.Fatalf("IsAutopilotPaused initial: %v %v", paused, err)
	}
	if _, err := db.PauseAutopilot(database, "", ""); err != nil {
		t.Fatalf("PauseAutopilot: %v", err)
	}
	if paused, err := IsAutopilotPaused(database); err != nil || !paused {
		t.Fatalf("IsAutopilotPaused after pause: %v %v", paused, err)
	}
}

func TestAutopilotPassErrorKind(t *testing.T) {
	providers := cloudproviders.Discovery{Unavailable: []cloudproviders.UnavailableProvider{{
		Provider: cloud.ProviderVastai,
		Err:      fmt.Errorf("vastai show instances timed out after 1m30s"),
	}}}.UnavailableError()
	for _, tc := range []struct {
		err  error
		want string
	}{
		{nil, ""},
		{fmt.Errorf("relaunch: %w", providers), db.AutopilotPassErrorProviderUnavailable},
		{fmt.Errorf("pass: %w", context.Canceled), db.AutopilotPassErrorCanceled},
		{errors.New("UNIQUE constraint failed"), db.AutopilotPassErrorInternal},
	} {
		if got := AutopilotPassErrorKind(tc.err); got != tc.want {
			t.Fatalf("AutopilotPassErrorKind(%v) = %q, want %q", tc.err, got, tc.want)
		}
	}
}

// holdEveryPoolConn checks that want ordinary pool connections are obtainable
// right now — the consumer-visible form of "no reservation leaked". An
// unreturned reservation would strand the pool below want until the process
// exits.
func holdEveryPoolConn(t *testing.T, database *sql.DB, want int) []*sql.Conn {
	t.Helper()
	var held []*sql.Conn
	for len(held) < want {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		conn, err := database.Conn(ctx)
		cancel()
		if err != nil {
			for _, c := range held {
				c.Close()
			}
			t.Fatalf("pool capacity unusable (got %d/%d connections): %v", len(held), want, err)
		}
		held = append(held, conn)
	}
	return held
}

func closeTestConns(conns []*sql.Conn) {
	for _, conn := range conns {
		conn.Close()
	}
}

// Acquiring must secure heartbeat/release capacity on a reserved connection:
// with every ordinary pool connection occupied, the persisted heartbeat must
// still advance. Without the reservation the heartbeat waits behind the held
// capacity in database/sql pool queue and the persisted value never moves.
func TestAutopilotRunner_HeartbeatPersistsWhilePoolCapacityHeld(t *testing.T) {
	database, _ := openMigratedTestDBAtPath(t)
	r := NewAutopilotRunner(database, "starved-pool")
	r.heartbeatInterval = 20 * time.Millisecond
	if err := r.TryAcquire(); err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}

	// Backdate the persisted liveness columns so any committed heartbeat is
	// observable despite second-granularity timestamps.
	frozen := time.Now().Add(-time.Hour).Unix()
	if _, err := database.Exec(
		`UPDATE autopilot_state SET pass_started_at = ?, last_heartbeat = ? WHERE id = 1`,
		frozen, frozen,
	); err != nil {
		t.Fatalf("backdate heartbeat: %v", err)
	}

	// One ordinary connection stays in hand for the assertion read; the rest
	// of the pool is occupied, like the production snapshot/breaker/reconcile/
	// opslog reads that starved the daemon heartbeat.
	readCtx, cancelRead := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancelRead()
	reader, err := database.Conn(readCtx)
	if err != nil {
		t.Fatalf("take reader connection: %v", err)
	}
	maxConns := database.Stats().MaxOpenConnections
	// InUse counts the reservation and the reader; hold everything else so
	// no ordinary pool connection remains for the heartbeat.
	held := holdEveryPoolConn(t, database, maxConns-database.Stats().InUse)
	defer closeTestConns(held)
	defer reader.Close()

	time.Sleep(120 * time.Millisecond) // several heartbeat ticks, all capacity held

	var passStartedAt, lastHeartbeat sql.NullInt64
	if err := reader.QueryRowContext(readCtx,
		`SELECT pass_started_at, last_heartbeat FROM autopilot_state WHERE id = 1`,
	).Scan(&passStartedAt, &lastHeartbeat); err != nil {
		t.Fatalf("read autopilot state while pool capacity held: %v", err)
	}
	if !passStartedAt.Valid || !lastHeartbeat.Valid {
		t.Fatal("expected persisted claim and heartbeat columns")
	}
	if lastHeartbeat.Int64 <= frozen {
		t.Fatalf("last_heartbeat = %d did not advance past %d while all ordinary pool capacity was held",
			lastHeartbeat.Int64, frozen)
	}

	if err := r.Release(time.Millisecond, "starved-pool", nil); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

// Every acquisition failure must return the reservation: paused, a failed
// claim, and a busy claim must each leave full ordinary pool capacity usable.
func TestAutopilotRunner_FailedAcquireLeavesPoolCapacityUsable(t *testing.T) {
	t.Run("paused", func(t *testing.T) {
		database, _ := openMigratedTestDBAtPath(t)
		if _, err := db.PauseAutopilot(database, "tester", "capacity check"); err != nil {
			t.Fatalf("PauseAutopilot: %v", err)
		}
		r := NewAutopilotRunner(database, "paused-acquire")
		if err := r.TryAcquire(); !errors.Is(err, ErrAutopilotPaused) {
			t.Fatalf("TryAcquire = %v, want ErrAutopilotPaused", err)
		}
		maxConns := database.Stats().MaxOpenConnections
		closeTestConns(holdEveryPoolConn(t, database, maxConns))
	})

	t.Run("claim error", func(t *testing.T) {
		database, _ := openMigratedTestDBAtPath(t)
		if _, err := database.Exec(`DROP TABLE autopilot_state`); err != nil {
			t.Fatalf("drop autopilot_state: %v", err)
		}
		r := NewAutopilotRunner(database, "failing-acquire")
		if err := r.TryAcquire(); err == nil {
			t.Fatal("TryAcquire = nil, want claim failure")
		}
		maxConns := database.Stats().MaxOpenConnections
		closeTestConns(holdEveryPoolConn(t, database, maxConns))
	})

	t.Run("busy", func(t *testing.T) {
		database, _ := openMigratedTestDBAtPath(t)
		holder := NewAutopilotRunner(database, "holder")
		if err := holder.TryAcquire(); err != nil {
			t.Fatalf("holder TryAcquire: %v", err)
		}
		second := NewAutopilotRunner(database, "second")
		if err := second.TryAcquire(); !errors.Is(err, ErrAutopilotBusy) {
			t.Fatalf("second TryAcquire = %v, want ErrAutopilotBusy", err)
		}
		maxConns := database.Stats().MaxOpenConnections
		// The holder legitimately keeps its reservation; the failed claimer
		// must not have leaked a second one.
		closeTestConns(holdEveryPoolConn(t, database, maxConns-1))
		if err := holder.Release(time.Millisecond, "done", nil); err != nil {
			t.Fatalf("holder Release: %v", err)
		}
		closeTestConns(holdEveryPoolConn(t, database, maxConns))
	})
}

// A displaced runner's heartbeat must observe genuine loss, stop refreshing,
// and its Release must propagate the loss without clearing the new owner.
func TestAutopilotRunner_ReleaseAfterLossDoesNotClearNewOwner(t *testing.T) {
	database, _ := openMigratedTestDBAtPath(t)
	r := NewAutopilotRunner(database, "displaced")
	r.heartbeatInterval = 5 * time.Millisecond
	if err := r.TryAcquire(); err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}

	// Another process takes the slot outright (deterministic stand-in for the
	// stale-takeover path covered at the db layer).
	now := time.Now().Unix()
	if _, err := database.Exec(`
		UPDATE autopilot_state
		   SET active_runner_pid = 424242, active_runner_label = 'other-runner',
		       active_runner_host = 'other-host', pass_started_at = ?, last_heartbeat = ?
		 WHERE id = 1
	`, now, now); err != nil {
		t.Fatalf("take over slot: %v", err)
	}

	waitFor(t, 2*time.Second, func() bool {
		r.mu.Lock()
		defer r.mu.Unlock()
		return errors.Is(r.hbErr, db.ErrAutopilotPassLost)
	})

	releaseErr := r.Release(time.Millisecond, "displaced", nil)
	if !errors.Is(releaseErr, db.ErrAutopilotPassLost) {
		t.Fatalf("Release after loss = %v, want ErrAutopilotPassLost propagated", releaseErr)
	}
	state, err := db.LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state.ActiveRunnerPID != 424242 || state.PassStartedAt.IsZero() {
		t.Fatalf("new owner clobbered by displaced runner: pid=%d started=%v",
			state.ActiveRunnerPID, state.PassStartedAt)
	}
}

// While a genuine SQLite writer lock blocks the heartbeat, Release must still
// complete boundedly and record the pass once the lock clears.
func TestAutopilotRunner_ReleaseBoundedWhileWriterLockBlocksHeartbeat(t *testing.T) {
	database, path := openMigratedTestDBAtPath(t)
	r := NewAutopilotRunner(database, "locked-release")
	r.heartbeatInterval = 5 * time.Millisecond
	r.opTimeout = 2 * time.Second
	r.heartbeatStopWait = 2 * time.Second
	if err := r.TryAcquire(); err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}
	time.Sleep(50 * time.Millisecond) // several committed heartbeats

	unblock := holdAutopilotWriterLock(t, path)
	releaseDone := make(chan error, 1)
	go func() { releaseDone <- r.Release(time.Millisecond, "bounded-release", nil) }()

	select {
	case err := <-releaseDone:
		t.Fatalf("Release finished while the writer lock was still held: %v", err)
	case <-time.After(100 * time.Millisecond):
	}
	// The heartbeat is now genuinely wedged behind the writer lock. Free it
	// and require bounded completion with the pass recorded.
	unblock()
	select {
	case err := <-releaseDone:
		if err != nil {
			t.Fatalf("Release after unlock = %v, want nil", err)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("Release did not complete boundedly after the writer lock was released")
	}
	state, err := db.LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state.ActiveRunnerPID != 0 || state.LastPassSummary != "bounded-release" {
		t.Fatalf("release not recorded: pid=%d summary=%q", state.ActiveRunnerPID, state.LastPassSummary)
	}
}

// If the writer lock is sustained, Release must return a genuine bounded error
// — not hang and not fake a clean release — while leaving the slot untouched.
func TestAutopilotRunner_ReleaseReturnsBoundedErrorWhileWriterLockSustained(t *testing.T) {
	database, path := openMigratedTestDBAtPath(t)
	r := NewAutopilotRunner(database, "sustained-lock")
	r.heartbeatInterval = 5 * time.Millisecond
	r.opTimeout = 500 * time.Millisecond
	r.heartbeatStopWait = time.Second
	if err := r.TryAcquire(); err != nil {
		t.Fatalf("TryAcquire: %v", err)
	}
	time.Sleep(50 * time.Millisecond)

	unblock := holdAutopilotWriterLock(t, path)
	defer unblock()

	type releaseResult struct {
		err     error
		elapsed time.Duration
	}
	started := time.Now()
	releaseDone := make(chan releaseResult, 1)
	go func() {
		releaseDone <- releaseResult{r.Release(time.Millisecond, "sustained", nil), time.Since(started)}
	}()
	select {
	case res := <-releaseDone:
		if res.err == nil {
			t.Fatal("Release = nil while the SQLite writer lock was sustained; want bounded lock error")
		}
		if res.elapsed > 4*time.Second {
			t.Fatalf("Release took %s; want bounded completion", res.elapsed)
		}
	case <-time.After(8 * time.Second):
		t.Fatal("Release did not return boundedly under a sustained writer lock")
	}

	// The release never committed, so the slot must still be ours — and the
	// heartbeat goroutine is stopped, so nothing else refreshes it.
	state, err := db.LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state.ActiveRunnerPID != os.Getpid() {
		t.Fatalf("ActiveRunnerPID = %d, want %d (a failed release must not half-clear the slot)",
			state.ActiveRunnerPID, os.Getpid())
	}
}

func TestAutopilotRunner_DoesNotClaimPoolNeededByPassWork(t *testing.T) {
	database := openMigratedTestDB(t)
	database.SetMaxOpenConns(1)
	runner := NewAutopilotRunner(database, "single-connection")
	if err := runner.TryAcquire(); err == nil {
		_ = runner.Release(0, "", nil)
		t.Fatal("claimed the only connection, leaving no capacity for pass work")
	}
	state, err := db.LoadAutopilotState(database)
	if err != nil {
		t.Fatal(err)
	}
	if state.ActiveRunnerPID != 0 {
		t.Fatalf("unusable pass announced ownership: pid=%d", state.ActiveRunnerPID)
	}
}
