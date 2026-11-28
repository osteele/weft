package db

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

func TestAutopilotState_LoadInitializesSingleton(t *testing.T) {
	database := setupTestDB(t)

	state, err := LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state == nil {
		t.Fatal("LoadAutopilotState returned nil")
	}
	if state.Paused {
		t.Error("fresh state should not be paused")
	}
	if state.ActiveRunnerPID != 0 {
		t.Errorf("ActiveRunnerPID = %d, want 0", state.ActiveRunnerPID)
	}
	if !state.PassStartedAt.IsZero() {
		t.Error("PassStartedAt should be zero on fresh row")
	}
}

func TestAutopilotState_PauseAndResume(t *testing.T) {
	database := setupTestDB(t)

	state, err := PauseAutopilot(database, "alice", "manual launch")
	if err != nil {
		t.Fatalf("PauseAutopilot: %v", err)
	}
	if !state.Paused {
		t.Fatal("expected Paused=true after PauseAutopilot")
	}
	if state.PausedBy != "alice" {
		t.Errorf("PausedBy = %q, want %q", state.PausedBy, "alice")
	}
	if state.PausedReason != "manual launch" {
		t.Errorf("PausedReason = %q, want %q", state.PausedReason, "manual launch")
	}
	if state.PausedAt.IsZero() {
		t.Error("PausedAt should be set")
	}

	state, err = ResumeAutopilot(database)
	if err != nil {
		t.Fatalf("ResumeAutopilot: %v", err)
	}
	if state.Paused {
		t.Fatal("expected Paused=false after ResumeAutopilot")
	}
}

func TestAutopilotState_TryClaimContention(t *testing.T) {
	database := setupTestDB(t)
	binary := BinaryIdentity{Path: "/tmp/weft", Size: 42, ModTimeUnix: 123, Dev: 7, Ino: 9}

	claimed, paused, _, err := TryClaimAutopilotPass(database, 100, "list-tui", "host-a", 30*time.Second, binary)
	if err != nil {
		t.Fatalf("first claim: %v", err)
	}
	if !claimed {
		t.Fatal("first claim should succeed")
	}
	if paused {
		t.Fatal("first claim returned paused=true unexpectedly")
	}

	claimed, paused, existing, err := TryClaimAutopilotPass(database, 200, "watch-tui", "host-a", 30*time.Second, BinaryIdentity{})
	if err != nil {
		t.Fatalf("second claim: %v", err)
	}
	if claimed {
		t.Fatal("second claim should fail while first holds")
	}
	if paused {
		t.Fatal("second claim returned paused=true unexpectedly")
	}
	if existing == nil {
		t.Fatal("expected existing state on contention")
	}
	if existing.ActiveRunnerPID != 100 {
		t.Errorf("existing.ActiveRunnerPID = %d, want 100", existing.ActiveRunnerPID)
	}
	if existing.ActiveBinary != binary {
		t.Errorf("existing.ActiveBinary = %+v, want %+v", existing.ActiveBinary, binary)
	}
}

func TestAutopilotState_TryClaimRespectsPause(t *testing.T) {
	database := setupTestDB(t)

	if _, err := PauseAutopilot(database, "alice", ""); err != nil {
		t.Fatalf("PauseAutopilot: %v", err)
	}
	claimed, paused, state, err := TryClaimAutopilotPass(database, 100, "list-tui", "host-a", 30*time.Second, BinaryIdentity{})
	if err != nil {
		t.Fatalf("TryClaim while paused: %v", err)
	}
	if claimed {
		t.Fatal("claim should fail while paused")
	}
	if !paused {
		t.Fatal("claim should report paused=true")
	}
	if state == nil || !state.Paused {
		t.Fatal("expected returned state to reflect Paused=true")
	}
}

func TestAutopilotState_StaleClaimReclaimable(t *testing.T) {
	database := setupTestDB(t)

	// Take a claim.
	claimed, _, _, err := TryClaimAutopilotPass(database, 100, "list-tui", "host-a", 30*time.Second, BinaryIdentity{})
	if err != nil || !claimed {
		t.Fatalf("seed claim: %v / %v", err, claimed)
	}
	// Manually age the heartbeat past the threshold.
	staleTS := time.Now().Add(-2 * time.Minute).Unix()
	if _, err := database.Exec(`UPDATE autopilot_state SET pass_started_at=?, last_heartbeat=? WHERE id=1`, staleTS, staleTS); err != nil {
		t.Fatalf("age heartbeat: %v", err)
	}

	claimed, _, _, err = TryClaimAutopilotPass(database, 200, "watch-tui", "host-b", 30*time.Second, BinaryIdentity{})
	if err != nil {
		t.Fatalf("reclaim: %v", err)
	}
	if !claimed {
		t.Fatal("expected reclaim after stale heartbeat")
	}
	state, err := LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state.ActiveRunnerPID != 200 {
		t.Errorf("ActiveRunnerPID = %d, want 200", state.ActiveRunnerPID)
	}
}

func TestAutopilotState_HeartbeatRequiresOwnership(t *testing.T) {
	database := setupTestDB(t)

	if _, _, _, err := TryClaimAutopilotPass(database, 100, "list-tui", "host-a", 30*time.Second, BinaryIdentity{}); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := HeartbeatAutopilotPass(database, 100); err != nil {
		t.Fatalf("heartbeat owner: %v", err)
	}
	err := HeartbeatAutopilotPass(database, 999)
	if !errors.Is(err, ErrAutopilotPassLost) {
		t.Fatalf("expected ErrAutopilotPassLost for non-owner heartbeat, got %v", err)
	}
}

func TestAutopilotState_ReleaseRecordsSummary(t *testing.T) {
	database := setupTestDB(t)

	if _, _, _, err := TryClaimAutopilotPass(database, 100, "list-tui", "host-a", 30*time.Second, BinaryIdentity{}); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := ReleaseAutopilotPass(database, 100, 1500*time.Millisecond, "placed=2 launched=1", nil, ""); err != nil {
		t.Fatalf("release: %v", err)
	}
	state, err := LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state.ActiveRunnerPID != 0 {
		t.Error("ActiveRunnerPID should be cleared after release")
	}
	if state.ActiveBinary.Path != "" {
		t.Errorf("ActiveBinary.Path = %q, want cleared", state.ActiveBinary.Path)
	}
	if !state.PassStartedAt.IsZero() {
		t.Error("PassStartedAt should be cleared after release")
	}
	if state.LastPassDurationMS != 1500 {
		t.Errorf("LastPassDurationMS = %d, want 1500", state.LastPassDurationMS)
	}
	if state.LastPassSummary != "placed=2 launched=1" {
		t.Errorf("LastPassSummary = %q", state.LastPassSummary)
	}
	if state.LastPassFinishedAt.IsZero() {
		t.Error("LastPassFinishedAt should be set after release")
	}
}

func TestAutopilotState_IsActiveAndIsStale(t *testing.T) {
	now := time.Unix(1_700_000_000, 0)
	stale := 30 * time.Second

	cases := []struct {
		name    string
		started time.Time
		hb      time.Time
		active  bool
		isStale bool
	}{
		{"empty", time.Time{}, time.Time{}, false, false},
		{"fresh", now.Add(-5 * time.Second), now.Add(-2 * time.Second), true, false},
		{"stale heartbeat", now.Add(-90 * time.Second), now.Add(-60 * time.Second), false, true},
		{"started no heartbeat fresh", now.Add(-5 * time.Second), time.Time{}, false, false},
		{"started no heartbeat stale", now.Add(-90 * time.Second), time.Time{}, false, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s := &AutopilotState{PassStartedAt: tc.started, LastHeartbeat: tc.hb}
			if got := s.IsActive(now, stale); got != tc.active {
				t.Errorf("IsActive = %v, want %v", got, tc.active)
			}
			if got := s.IsStale(now, stale); got != tc.isStale {
				t.Errorf("IsStale = %v, want %v", got, tc.isStale)
			}
		})
	}
}

func TestAutopilotState_ReleaseRecordsErrorKindAndClaimClearsIt(t *testing.T) {
	database := setupTestDB(t)
	if _, _, _, err := TryClaimAutopilotPass(database, 100, "daemon", "host-a", 30*time.Second, BinaryIdentity{}); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if err := ReleaseAutopilotPass(database, 100, time.Second, "blocked=4", errors.New("cloud provider checks timed out"), AutopilotPassErrorProviderUnavailable); err != nil {
		t.Fatalf("release: %v", err)
	}
	state, err := LoadAutopilotState(database)
	if err != nil {
		t.Fatal(err)
	}
	if state.LastPassErrorKind != AutopilotPassErrorProviderUnavailable {
		t.Fatalf("kind = %q", state.LastPassErrorKind)
	}
	if _, _, _, err := TryClaimAutopilotPass(database, 101, "daemon", "host-a", 30*time.Second, BinaryIdentity{}); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if state, err = LoadAutopilotState(database); err != nil || state.LastPassError != "" || state.LastPassErrorKind != "" {
		t.Fatalf("claim left error %q kind %q (err %v)", state.LastPassError, state.LastPassErrorKind, err)
	}
}

// The failed-pass count grows with each pass that returns an error, survives
// the next claim (a pass in flight has not succeeded yet), and resets only when
// a pass returns no error.
func TestAutopilotState_ConsecutiveFailedPasses(t *testing.T) {
	database := setupTestDB(t)
	pass := func(pid int, passErr error, kind string) {
		t.Helper()
		if _, _, _, err := TryClaimAutopilotPass(database, pid, "daemon", "host-a", 30*time.Second, BinaryIdentity{}); err != nil {
			t.Fatalf("claim: %v", err)
		}
		if err := ReleaseAutopilotPass(database, pid, time.Second, "", passErr, kind); err != nil {
			t.Fatalf("release: %v", err)
		}
	}
	count := func() int {
		t.Helper()
		state, err := LoadAutopilotState(database)
		if err != nil {
			t.Fatal(err)
		}
		return state.ConsecutiveFailedPasses
	}
	deadline := errors.New("prepare placement offers: context deadline exceeded")
	pass(100, deadline, AutopilotPassErrorCanceled)
	pass(101, errors.New("boom"), AutopilotPassErrorInternal)
	if got := count(); got != 2 {
		t.Fatalf("after two failed passes count = %d, want 2", got)
	}
	if _, _, _, err := TryClaimAutopilotPass(database, 102, "daemon", "host-a", 30*time.Second, BinaryIdentity{}); err != nil {
		t.Fatalf("claim: %v", err)
	}
	if got := count(); got != 2 {
		t.Fatalf("claim changed count to %d, want 2", got)
	}
	if err := ReleaseAutopilotPass(database, 102, time.Second, "placed=1", nil, ""); err != nil {
		t.Fatalf("release: %v", err)
	}
	if got := count(); got != 0 {
		t.Fatalf("after a successful pass count = %d, want 0", got)
	}
	pass(103, deadline, AutopilotPassErrorCanceled)
	if got := count(); got != 1 {
		t.Fatalf("after a new failure count = %d, want 1", got)
	}
}

// The full pass-slot lifecycle must work end to end on one reserved
// connection — claim, heartbeat, loss detection, release — with the busy
// handler disabled while reserved and restored before the connection returns
// to the pool.
func TestReserveAutopilotConnPassSlotLifecycle(t *testing.T) {
	database := SetupTestDBWithOpen(t) // production Open path: busy_timeout(30000)

	conn, restore, err := ReserveAutopilotConn(context.Background(), database)
	if err != nil {
		t.Fatalf("ReserveAutopilotConn: %v", err)
	}
	var reserved int
	if err := conn.QueryRowContext(context.Background(), "PRAGMA busy_timeout").Scan(&reserved); err != nil {
		t.Fatalf("read reserved busy_timeout: %v", err)
	}
	if reserved != 0 {
		t.Fatalf("reserved connection busy_timeout = %d, want 0", reserved)
	}

	ctx := context.Background()
	claimed, paused, _, err := TryClaimAutopilotPassOnConn(ctx, conn, 100, "reserved", "host-a", 30*time.Second, BinaryIdentity{}, AutopilotClaimOptions{})
	if err != nil || !claimed || paused {
		t.Fatalf("claim on reserved connection: claimed=%v paused=%v err=%v", claimed, paused, err)
	}
	// The claim on the reserved connection must be visible to ordinary pool
	// readers: it targets the caller's database, not an unrelated handle.
	claimedState, err := LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("pool read of reserved-conn claim: %v", err)
	}
	if claimedState.ActiveRunnerPID != 100 {
		t.Fatalf("pool read of reserved-conn claim = pid %d, want 100", claimedState.ActiveRunnerPID)
	}

	if err := HeartbeatAutopilotPassOnConn(ctx, conn, 100); err != nil {
		t.Fatalf("heartbeat on reserved connection: %v", err)
	}
	if err := HeartbeatAutopilotPassOnConn(ctx, conn, 999); !errors.Is(err, ErrAutopilotPassLost) {
		t.Fatalf("non-owner heartbeat = %v, want ErrAutopilotPassLost", err)
	}
	if err := ReleaseAutopilotPassOnConn(ctx, conn, 100, 1500*time.Millisecond, "reserved pass", nil, ""); err != nil {
		t.Fatalf("release on reserved connection: %v", err)
	}
	state, err := LoadAutopilotState(database)
	if err != nil {
		t.Fatalf("LoadAutopilotState: %v", err)
	}
	if state.ActiveRunnerPID != 0 || !state.PassStartedAt.IsZero() || state.LastPassDurationMS != 1500 || state.LastPassSummary != "reserved pass" {
		t.Fatalf("release state = pid=%d started=%v duration=%d summary=%q",
			state.ActiveRunnerPID, state.PassStartedAt, state.LastPassDurationMS, state.LastPassSummary)
	}

	if err := restore(); err != nil {
		t.Fatalf("restore busy timeout: %v", err)
	}
	var busy int
	if err := conn.QueryRowContext(context.Background(), "PRAGMA busy_timeout").Scan(&busy); err != nil {
		t.Fatalf("read restored busy_timeout: %v", err)
	}
	if busy != 30000 {
		t.Fatalf("restored connection busy_timeout = %d, want 30000", busy)
	}
	if err := conn.Close(); err != nil {
		t.Fatalf("close reserved connection: %v", err)
	}
}

// On a reserved connection the busy handler is disabled, so a claim held
// behind a genuine SQLite writer returns SQLITE_BUSY immediately and the
// context bounds the total wait — it can neither hang nor wait on the
// per-connection busy handler.
func TestAutopilotClaimOnConnBoundedWhenWriterHeld(t *testing.T) {
	database := setupTestDB(t)
	UseWALWriterForTest(t, database)
	var busyCount atomic.Int64
	claimant := OpenSQLiteBusyObserverForTest(t, database, 0, func() { busyCount.Add(1) })

	tx, err := database.Begin()
	if err != nil {
		t.Fatalf("hold writer: %v", err)
	}
	if _, err := tx.Exec(`UPDATE autopilot_state SET paused = paused WHERE id = 1`); err != nil {
		t.Fatalf("take writer: %v", err)
	}
	t.Cleanup(func() { _ = tx.Rollback() })
	if err := CheckSQLiteWriterHeld(); err != nil {
		t.Fatalf("writer lock not held: %v", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	conn, restore, err := ReserveAutopilotConn(ctx, claimant)
	if err != nil {
		t.Fatalf("ReserveAutopilotConn: %v", err)
	}
	defer func() {
		_ = restore()
		_ = conn.Close()
	}()

	started := time.Now()
	_, _, _, err = TryClaimAutopilotPassOnConn(ctx, conn, 100, "bounded", "host-a", 30*time.Second, BinaryIdentity{}, AutopilotClaimOptions{})
	elapsed := time.Since(started)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("claim under sustained writer = %v, want deadline exceeded", err)
	}
	if elapsed > 4*time.Second {
		t.Fatalf("claim waited %s; want bounded lock wait", elapsed)
	}
	if busyCount.Load() == 0 {
		t.Fatal("claim never observed SQLITE_BUSY; the writer lock was not exercised")
	}
}
