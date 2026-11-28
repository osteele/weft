package daemonapi

import (
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func TestScopedJobsRemainAvailableWhenPlacementPoolIsBusy(t *testing.T) {
	database := db.SetupTestDB(t)
	const session, root = "pool-isolation", "/projects/placement"
	mine := recordScopedTestJob(t, database, session, root)
	recordScopedTestJob(t, database, "another-session", root)
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	socketPath := fmt.Sprintf("/tmp/weft-scoped-pool-%d-%d.sock", os.Getpid(), time.Now().UnixNano())
	server, err := StartServer(ctx, database, socketPath)
	if err != nil {
		t.Fatal(err)
	}
	defer server.Close()

	// Reserve every connection in the pool used by placement and writes.
	// A status subscriber must still read its attributed jobs over the socket.
	database.SetMaxOpenConns(1)
	occupied, err := database.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	sub, err := DialSubscribe(ctx, socketPath, SubscriptionRequest{
		Resource: ResourceScopedJobs, SubmitterSession: session, ProjectRoot: root,
	}, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer sub.Close()
	event, err := sub.Next()
	if err != nil {
		t.Fatal(err)
	}
	if event.Type != EventSubscriptionSnapshot || event.ScopedJobs == nil || !slices.Equal(event.ScopedJobs.JobIDs, []int64{mine}) {
		t.Fatalf("scoped snapshot while placement pool is occupied = %+v", event)
	}
}
