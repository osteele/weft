package orchestration

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"modernc.org/sqlite"
)

type producerCancellationDriver struct {
	beforeQuery func([]driver.NamedValue)
}

func (d *producerCancellationDriver) Open(name string) (driver.Conn, error) {
	connection, err := (&sqlite.Driver{}).Open(name)
	if err != nil {
		return nil, err
	}
	return &producerCancellationConn{Conn: connection, beforeQuery: d.beforeQuery}, nil
}

type producerCancellationConn struct {
	driver.Conn
	beforeQuery func([]driver.NamedValue)
}

func (c *producerCancellationConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	c.beforeQuery(args)
	queryer, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	return queryer.QueryContext(ctx, query, args)
}

func TestRelaunchEventsDropCanceledProducerObservation(t *testing.T) {
	seed := db.SetupTestDB(t)
	const producerID, consumerID int64 = 610, 620
	for _, id := range []int64{producerID, consumerID} {
		if err := db.RecordQueuedWithGPUAndID(seed, id, "", t.TempDir(), "true", "producer cancellation", "A100"); err != nil {
			t.Fatal(err)
		}
	}
	need := fmt.Sprintf("output/model:%d", producerID)
	if err := db.SetJobProduces(seed, producerID, []string{need}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobNeeds(seed, consumerID, []string{need}); err != nil {
		t.Fatal(err)
	}
	if err := db.InsertLifecycleEvent(seed, &db.LifecycleEvent{
		EventKind: db.EventRelaunchSkippedWaitingOnProducer,
		JobID:     consumerID,
		Detail:    "historic producer wait",
	}); err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var armed, observed atomic.Bool
	observer := &producerCancellationDriver{beforeQuery: func(args []driver.NamedValue) {
		if !armed.Load() {
			return
		}
		for _, argument := range args {
			if argument.Value == producerID {
				observed.Store(true)
				cancel()
				return
			}
		}
	}}
	name := fmt.Sprintf("weft-producer-cancellation-%p", observer)
	sql.Register(name, observer)
	database, err := sql.Open(name, "file:"+db.Path()+"?_pragma=foreign_keys(ON)")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { database.Close() })

	floor := map[int64]int64{consumerID: 0}
	control := RelaunchBlockedReasonsFromEventsWithFloor(t.Context(), database, floor)
	if !strings.Contains(control[consumerID], ids.FormatJobID(producerID)) {
		t.Fatalf("positive producer observation missing: %v", control)
	}
	armed.Store(true)
	reasons := RelaunchBlockedReasonsFromEventsWithFloor(ctx, database, floor)
	if !observed.Load() || !errors.Is(ctx.Err(), context.Canceled) {
		t.Fatal("fixture did not cancel during the real producer read")
	}
	if reason := reasons[consumerID]; reason != "" {
		t.Fatalf("canceled producer observation became a current blocker: %q", reason)
	}
}
