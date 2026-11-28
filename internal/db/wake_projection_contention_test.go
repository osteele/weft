package db

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

// wakeContentionTimeout bounds every wait in the contention fixture. It is a
// generous failure deadline, not a production timing assumption: every normal
// transition below is a channel handoff completed inside a driver call, and
// only a broken invariant can keep a wait pending until this deadline.
const wakeContentionTimeout = 15 * time.Second

// Stable SQL fragments used to observe how often the wake reader compiles its
// statements and which physical connection serves the overflow tail. They
// count compiles and connections; they never assert full SQL text.
const (
	wakeBoundsSQLMarker  = "SELECT MIN(id) FROM jobs"
	wakeViewSQLMarker    = "FROM job_status"
	wakeChunkBoundMarker = "AND id <"
	wakeTailColumnMarker = "wake_unplaced"
	wakeScratchTable     = "wake_contention_scratch"
)

// wakeDriverFixture wraps the real registered SQLite driver with exactly two
// observable physical connections and adds no SQL behavior of its own: every
// call forwards after recording which connection served it. Two hooks can
// pause a call inside its driver mutex so the test coordinates pool handoffs
// by channel instead of timing:
//
//   - the read gate pauses the reader's first statement compile while its
//     connection is provably in use, which forces an unrelated borrower
//     started in that window to queue behind the full pool, confirmed through
//     sql.DBStats WaitCount, the pool's own counter of served waits;
//   - the borrower gate parks an unrelated INSERT inside the driver mutex of
//     whichever connection the pool hands it, until the test releases it.
type wakeDriverFixture struct {
	mu              sync.Mutex
	nextConnID      int64
	callsAfterArm   map[int64]int
	prepares        []string
	tailConns       []int64
	borrowerRelease sync.Once

	seekArmed       bool
	seekFired       bool
	seekStarted     chan int64
	seekGate        chan struct{}
	borrowerArmed   bool
	borrowerFired   bool
	borrowerEntered chan int64
	borrowerBlock   chan struct{}
}

func newWakeDriverFixture() *wakeDriverFixture {
	return &wakeDriverFixture{
		callsAfterArm:   make(map[int64]int),
		seekStarted:     make(chan int64, 1),
		seekGate:        make(chan struct{}),
		borrowerEntered: make(chan int64, 1),
		borrowerBlock:   make(chan struct{}),
	}
}

// armReadGate arms the reader's first-statement-compile pause.
func (f *wakeDriverFixture) armReadGate() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.seekArmed = true
}

// armBorrower arms the unrelated borrower's driver-mutex park.
func (f *wakeDriverFixture) armBorrower() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.borrowerArmed = true
}

// openGate lets the paused reader statement compile continue.
func (f *wakeDriverFixture) openGate() {
	close(f.seekGate)
}

// releaseBorrower lets the parked unrelated query continue. Idempotent so
// failure paths can also call it while every fixture goroutine still finishes.
func (f *wakeDriverFixture) releaseBorrower() {
	f.borrowerRelease.Do(func() { close(f.borrowerBlock) })
}

// connectionCount reports how many physical connections the pool ever opened.
func (f *wakeDriverFixture) connectionCount() int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.nextConnID
}

// noteActivity records a driver call per connection once the read gate is
// armed. The reserved connection must never serve any of them.
func (f *wakeDriverFixture) noteActivity(connID int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.seekArmed {
		f.callsAfterArm[connID]++
	}
}

// notePrepare records statement compiles after arming and reports whether
// this call is the reader's first compile. The caller then fires seekStarted
// once and pauses on seekGate while its connection stays inside the driver
// mutex.
func (f *wakeDriverFixture) notePrepare(connID int64, query string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.seekArmed {
		return false
	}
	f.callsAfterArm[connID]++
	f.prepares = append(f.prepares, query)
	if f.seekFired {
		return false
	}
	f.seekFired = true
	return true
}

// pauseBorrower reports whether this call is the armed unrelated borrower.
func (f *wakeDriverFixture) pauseBorrower(connID int64, query string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.borrowerArmed || f.borrowerFired {
		return false
	}
	if !strings.Contains(query, wakeScratchTable) {
		return false
	}
	f.borrowerFired = true
	return true
}

// noteTail records the physical connection that served the reader's
// overflow-tail query: the wake-column select without the chunk bound.
func (f *wakeDriverFixture) noteTail(connID int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.tailConns = append(f.tailConns, connID)
}

// wakeFixtureObservation is the fixture's post-run record.
type wakeFixtureObservation struct {
	Connections   int64
	CallsAfterArm map[int64]int
	Prepares      []string
	TailConns     []int64
}

func (f *wakeDriverFixture) observe() wakeFixtureObservation {
	f.mu.Lock()
	defer f.mu.Unlock()
	obs := wakeFixtureObservation{
		Connections:   f.nextConnID,
		CallsAfterArm: make(map[int64]int, len(f.callsAfterArm)),
		Prepares:      append([]string(nil), f.prepares...),
		TailConns:     append([]int64(nil), f.tailConns...),
	}
	for connID, calls := range f.callsAfterArm {
		obs.CallsAfterArm[connID] = calls
	}
	return obs
}

// wakeFixtureConnector opens the real SQLite driver against the private
// ledger DSN and hands out tracked connections.
type wakeFixtureConnector struct {
	driver  driver.Driver
	dsn     string
	fixture *wakeDriverFixture
}

func (c *wakeFixtureConnector) Connect(ctx context.Context) (driver.Conn, error) {
	inner, err := c.driver.Open(c.dsn)
	if err != nil {
		return nil, err
	}
	c.fixture.mu.Lock()
	c.fixture.nextConnID++
	id := c.fixture.nextConnID
	c.fixture.mu.Unlock()
	return &wakeFixtureConn{Conn: inner, fixture: c.fixture, id: id}, nil
}

func (c *wakeFixtureConnector) Driver() driver.Driver { return c.driver }

// wakeFixtureConn forwards to one real SQLite connection, recording which
// connection served each driver call and applying the fixture's two pauses.
type wakeFixtureConn struct {
	driver.Conn
	fixture *wakeDriverFixture
	id      int64
}

// PrepareContext forwards after the read gate: the reader's first statement
// compile pauses here while its connection is provably in use, so a borrower
// started in that window can only queue for the pool.
func (c *wakeFixtureConn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	fire := c.fixture.notePrepare(c.id, query)
	if fire {
		select {
		case c.fixture.seekStarted <- c.id:
		default:
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.fixture.seekGate:
		}
	}
	if prep, ok := c.Conn.(driver.ConnPrepareContext); ok {
		stmt, err := prep.PrepareContext(ctx, query)
		if err != nil {
			return nil, err
		}
		return newWakeFixtureStmt(stmt), nil
	}
	stmt, err := c.Conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	return newWakeFixtureStmt(stmt), nil
}

// ExecContext forwards after the borrower gate: the unrelated INSERT parks
// here, inside the driver mutex of the connection the pool handed it, until
// the test releases it.
func (c *wakeFixtureConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	c.fixture.noteActivity(c.id)
	if c.fixture.pauseBorrower(c.id, query) {
		select {
		case c.fixture.borrowerEntered <- c.id:
		default:
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-c.fixture.borrowerBlock:
		}
	}
	if execer, ok := c.Conn.(driver.ExecerContext); ok {
		return execer.ExecContext(ctx, query, args)
	}
	stmt, err := c.Conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	defer stmt.Close()
	return stmt.Exec(namedDriverValues(args))
}

// QueryContext forwards, recording the connection that served the reader's
// overflow-tail query.
func (c *wakeFixtureConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.fixture.noteActivity(c.id)
	if strings.Contains(query, wakeTailColumnMarker) && !strings.Contains(query, wakeChunkBoundMarker) {
		c.fixture.noteTail(c.id)
	}
	if queryer, ok := c.Conn.(driver.QueryerContext); ok {
		return queryer.QueryContext(ctx, query, args)
	}
	stmt, err := c.Conn.Prepare(query)
	if err != nil {
		return nil, err
	}
	rows, err := stmt.Query(namedDriverValues(args))
	if err != nil {
		_ = stmt.Close()
		return nil, err
	}
	return &wakeFixturePreparedRows{Rows: rows, stmt: stmt}, nil
}

// BeginTx forwards so transactions keep the real driver's semantics.
func (c *wakeFixtureConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	beginner, ok := c.Conn.(driver.ConnBeginTx)
	if !ok {
		return nil, fmt.Errorf("wake contention fixture: driver connection does not implement BeginTx")
	}
	return beginner.BeginTx(ctx, opts)
}

// wakeFixtureStmt forwards to a real statement and preserves its Context
// methods, so the fixture never changes how statements execute.
type wakeFixtureStmt struct {
	driver.Stmt
	queryCtx driver.StmtQueryContext
	execCtx  driver.StmtExecContext
}

func newWakeFixtureStmt(inner driver.Stmt) *wakeFixtureStmt {
	stmt := &wakeFixtureStmt{Stmt: inner}
	stmt.queryCtx, _ = inner.(driver.StmtQueryContext)
	stmt.execCtx, _ = inner.(driver.StmtExecContext)
	return stmt
}

func (s *wakeFixtureStmt) QueryContext(ctx context.Context, args []driver.NamedValue) (driver.Rows, error) {
	if s.queryCtx != nil {
		return s.queryCtx.QueryContext(ctx, args)
	}
	return s.Stmt.Query(namedDriverValues(args))
}

func (s *wakeFixtureStmt) ExecContext(ctx context.Context, args []driver.NamedValue) (driver.Result, error) {
	if s.execCtx != nil {
		return s.execCtx.ExecContext(ctx, args)
	}
	return s.Stmt.Exec(namedDriverValues(args))
}

func namedDriverValues(args []driver.NamedValue) []driver.Value {
	values := make([]driver.Value, len(args))
	for i, arg := range args {
		values[i] = arg.Value
	}
	return values
}

// wakeFixturePreparedRows closes a statement compiled for a fallback
// non-Context query together with its rows, matching the QueryerContext
// contract database/sql relies on.
type wakeFixturePreparedRows struct {
	driver.Rows
	stmt      driver.Stmt
	closeOnce sync.Once
	closeErr  error
}

func (r *wakeFixturePreparedRows) Close() error {
	err := r.Rows.Close()
	r.closeOnce.Do(func() {
		r.closeErr = r.stmt.Close()
	})
	if r.closeErr != nil {
		return errors.Join(err, r.closeErr)
	}
	return err
}

var (
	_ driver.Connector          = (*wakeFixtureConnector)(nil)
	_ driver.ConnPrepareContext = (*wakeFixtureConn)(nil)
	_ driver.ExecerContext      = (*wakeFixtureConn)(nil)
	_ driver.QueryerContext     = (*wakeFixtureConn)(nil)
	_ driver.ConnBeginTx        = (*wakeFixtureConn)(nil)
	_ driver.StmtQueryContext   = (*wakeFixtureStmt)(nil)
	_ driver.StmtExecContext    = (*wakeFixtureStmt)(nil)
)

// waitWakeFixtureConn waits for a fixture handoff. Every normal handoff is a
// channel send from inside a driver call; the deadline only bounds failure.
func waitWakeFixtureConn(t *testing.T, desc string, ch <-chan int64) int64 {
	t.Helper()
	select {
	case conn := <-ch:
		return conn
	case <-time.After(wakeContentionTimeout):
		t.Fatalf("timed out waiting for %s", desc)
		return 0
	}
}

// waitWakeFixtureCondition polls a monotonic pool counter until it moves.
// Pool queueing has no channel, so sql.DBStats WaitCount is the concrete
// queued-waiter signal; the condition itself is forced by two held
// connections, not by timing.
func waitWakeFixtureCondition(t *testing.T, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(wakeContentionTimeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", desc)
		}
		time.Sleep(200 * time.Microsecond)
	}
}

// countWakeStatementCompiles counts recorded compiles by stable SQL fragment.
func countWakeStatementCompiles(prepares []string) (bounds, view int) {
	for _, query := range prepares {
		if strings.Contains(query, wakeBoundsSQLMarker) {
			bounds++
		}
		if strings.Contains(query, wakeViewSQLMarker) {
			view++
		}
	}
	return bounds, view
}

// TestReadWakeJobProjectionFinishesWhileBorrowedConnectionBlocked pins the
// statement ownership of the bounded wake read.
//
// The fixture serves a private seeded ledger through the real SQLite driver
// with exactly two observable connections. One connection is reserved for the
// whole choreography, so the public reader must run entirely on the other
// one. The reader's first statement compile is paused inside its driver mutex
// while an unrelated borrower queues behind the full pool, confirmed by the
// pool's own WaitCount, and only then does the read continue.
//
// With pool-scoped statements, the first seek hands its connection straight
// to the queued borrower; the borrower then parks inside that connection's
// driver mutex, and the read's deferred pool-wide statement cleanup can only
// finish behind it — the production goroutine profile this regression
// encodes. With statements owned by a reserved connection, the borrower
// cannot receive a connection until the reader has returned its result and
// released the connection, so the read finishes while the unrelated query is
// still parked.
func TestReadWakeJobProjectionFinishesWhileBorrowedConnectionBlocked(t *testing.T) {
	path := filepath.Join(t.TempDir(), "wake-contention-ledger.db")
	seedCurrentTestDBFile(t, path)

	// The registered real SQLite driver, borrowed from a handle that never
	// connects. The fixture wraps only the choreography; every call forwards.
	driverSource, err := sql.Open("sqlite", "")
	if err != nil {
		t.Fatalf("open real driver: %v", err)
	}
	realDriver := driverSource.Driver()
	if err := driverSource.Close(); err != nil {
		t.Fatalf("close real driver: %v", err)
	}

	fixture := newWakeDriverFixture()
	database := sql.OpenDB(&wakeFixtureConnector{
		driver:  realDriver,
		dsn:     fmt.Sprintf("file:%s?_pragma=journal_mode(OFF)&_pragma=synchronous(OFF)&_pragma=foreign_keys(ON)&_txlock=immediate", path),
		fixture: fixture,
	})
	database.SetMaxOpenConns(2)
	database.SetMaxIdleConns(2)
	t.Cleanup(func() { database.Close() })

	// Reserve the first physical connection for the whole choreography: the
	// deliberate ownership tradeoff of the correction, not extra capacity.
	// Connection identity is creation order, so this reservation is
	// connection 1 and every other actor shares connection 2.
	reservedConn := int64(1)
	reserved, err := database.Conn(t.Context())
	if err != nil {
		t.Fatalf("reserve connection: %v", err)
	}
	reservedReleased := false
	releaseReserved := func() {
		if reservedReleased {
			return
		}
		reservedReleased = true
		if err := reserved.Close(); err != nil {
			t.Errorf("release reserved connection: %v", err)
		}
	}
	defer releaseReserved()
	if got := fixture.connectionCount(); got != 1 {
		t.Fatalf("reservation opened %d physical connections, want exactly 1", got)
	}

	// Seed a ledger that forces the full read shape through the public
	// reader: a sparse id gap between two bounded chunks served by one
	// compiled job_status statement, and an integer-overflow open tail past
	// math.MaxInt64 - wakeJobChunkSize.
	dir := t.TempDir()
	seed := func(id int64, host, description string) {
		t.Helper()
		if err := RecordQueuedWithGPUAndID(database, id, host, dir, "python train.py", description, "A100"); err != nil {
			t.Fatalf("seed job %d: %v", id, err)
		}
	}
	seed(5, "", "unplaced chunk one")
	seed(600, "host-alpha", "inventory chunk two")
	seed(math.MaxInt64, "", "overflow tail")
	if got := fixture.connectionCount(); got != 2 {
		t.Fatalf("seeded ledger opened %d physical connections, want exactly 2", got)
	}

	// A scratch table only the unrelated borrower writes to; its row is
	// invisible to the projection.
	if _, err := database.Exec(`CREATE TABLE ` + wakeScratchTable + ` (note TEXT)`); err != nil {
		t.Fatalf("create scratch table: %v", err)
	}

	// The oracle reads the same ledger through the canonical per-predicate
	// queries, independently of the reader under test.
	want := canonicalWakeJobOracle(t, database)
	if want.UnplacedJobs != 2 || want.ActiveJobs != 3 ||
		len(want.QueuedInventoryJobs) != 1 || want.QueuedInventoryJobs[0].JobID != 600 {
		t.Fatalf("canonical oracle = %+v; fixture lost its sparse, chunked, overflow-tail coverage", want)
	}

	// Arm the read gate and start the public reader. Its first statement
	// compile parks inside the driver mutex of its connection.
	fixture.armReadGate()
	type wakeReadResult struct {
		projection WakeJobProjection
		err        error
	}
	readDone := make(chan wakeReadResult, 1)
	go func() {
		projection, err := ReadWakeJobProjection(t.Context(), database)
		readDone <- wakeReadResult{projection: projection, err: err}
	}()
	seekConn := waitWakeFixtureConn(t, "the reader's first statement compile", fixture.seekStarted)
	if seekConn == reservedConn {
		t.Fatalf("reader compiled its bounds statement on reserved connection %d", seekConn)
	}

	// Start the unrelated borrower while the reader holds its connection and
	// require it to queue: with both slots held, queueing is forced, and
	// WaitCount is the pool's own counter of served waits.
	fixture.armBorrower()
	baseline := database.Stats().WaitCount
	borrowerDone := make(chan error, 1)
	go func() {
		_, err := database.ExecContext(t.Context(), `INSERT INTO `+wakeScratchTable+` (note) VALUES ('unrelated borrower')`)
		borrowerDone <- err
	}()
	waitWakeFixtureCondition(t, "the unrelated borrower to queue behind the full pool", func() bool {
		return database.Stats().WaitCount > baseline
	})

	// Only now let the first seek finish. From here the two designs diverge:
	// pool-scoped statements hand the seek's connection straight to the
	// queued borrower, while owned statements keep it reserved until the read
	// has returned its result.
	fixture.openGate()

	// The borrower must eventually park inside a driver call on the reader's
	// connection. Under owned statements that can only happen after the read
	// released it, so this handoff alone shows the read finished first.
	borrowerConn := waitWakeFixtureConn(t, "the unrelated borrower to enter a driver call", fixture.borrowerEntered)
	if borrowerConn != seekConn {
		t.Fatalf("borrower parked on connection %d, want the reader's connection %d", borrowerConn, seekConn)
	}
	releaseReserved()

	// The discriminating assertion: the public reader returns its complete
	// projection while the unrelated borrower is still parked. Under
	// pool-wide statement cleanup the read can only finish after this
	// release, so the timeout path below reproduces the reported stuck
	// cleanup before failing.
	select {
	case got := <-readDone:
		if got.err != nil {
			t.Fatalf("contended wake read: %v", got.err)
		}
		// The borrower's query is still parked: the read did not wait for it.
		select {
		case err := <-borrowerDone:
			t.Fatalf("borrower finished (%v) before its query was released; the read waited for unrelated work", err)
		default:
		}
		assertSameWakeProjection(t, "contended wake read", got.projection, want)
	case <-time.After(wakeContentionTimeout):
		// Reproduced: release the parked query so every fixture goroutine
		// finishes, confirm the read only then completes, and fail.
		fixture.releaseBorrower()
		select {
		case got := <-readDone:
			t.Fatalf("wake read stayed stuck behind the unrelated borrower and finished only after its release (err %v, projection %+v): statement cleanup contended on the reused pool connection", got.err, got.projection)
		case <-time.After(wakeContentionTimeout):
			t.Fatal("wake read never finished even after the unrelated borrower was released")
		}
	}

	// Release the parked query and confirm the borrower completes cleanly.
	fixture.releaseBorrower()
	select {
	case err := <-borrowerDone:
		if err != nil {
			t.Fatalf("unrelated borrower: %v", err)
		}
	case <-time.After(wakeContentionTimeout):
		t.Fatal("unrelated borrower never finished after release")
	}

	// Ownership and compile invariants observed during the read: exactly two
	// physical connections ever existed, the reserved one served nothing
	// after arming, each authoritative statement compiled exactly once for
	// both bounded chunks, and the overflow tail ran on the reader's own
	// connection instead of asking the pool, where the parked borrower could
	// otherwise hold it behind a one-slot queue.
	obs := fixture.observe()
	if obs.Connections != 2 {
		t.Fatalf("fixture opened %d physical connections, want exactly 2", obs.Connections)
	}
	if obs.CallsAfterArm[reservedConn] != 0 {
		t.Fatalf("reserved connection served %d calls after arming, want 0", obs.CallsAfterArm[reservedConn])
	}
	bounds, view := countWakeStatementCompiles(obs.Prepares)
	if bounds != 1 || view != 1 {
		t.Fatalf("read compiled the bounds statement %d times and the job_status statement %d times, want one compile of each per read (prepares %q)", bounds, view, obs.Prepares)
	}
	if len(obs.TailConns) != 1 || obs.TailConns[0] != seekConn {
		t.Fatalf("overflow tail ran on connections %v, want once on the reader's connection %d", obs.TailConns, seekConn)
	}
}

// A wake read that cannot run must refuse nil handles and report cancellation
// with the zero projection, never a partial count or a silently empty
// success.
func TestReadWakeJobProjectionRefusalAndCancellationReportZeroProjection(t *testing.T) {
	if _, err := ReadWakeJobProjection(t.Context(), nil); err == nil {
		t.Fatal("nil database accepted; want refusal")
	}

	database := SetupTestDB(t)
	if err := RecordQueuedWithGPUAndID(database, 11, "host-alpha", t.TempDir(), "python train.py", "queued", "A100"); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	got, err := ReadWakeJobProjection(ctx, database)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled wake read error = %v, want context.Canceled", err)
	}
	if got.UnplacedJobs != 0 || got.ActiveJobs != 0 || got.QueuedInventoryJobs != nil {
		t.Fatalf("canceled wake read = %+v, want the zero projection", got)
	}
}
