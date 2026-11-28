package campaign

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func TestEstimateGroupDisksDeadlineDiscardsPartialEstimates(t *testing.T) {
	database := db.SetupTestDB(t)
	database.SetMaxOpenConns(1)
	occupied, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	// Bound the failing-before case too: a background-context query would
	// otherwise wait forever for the connection this test deliberately holds.
	release := time.AfterFunc(2*time.Second, func() { _ = occupied.Close() })
	defer release.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	groups, err := EstimateGroupDisks(ctx, []InstanceGroup{{
		Jobs: []*db.Job{{ID: 1, Command: "true"}},
	}}, database, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("blocked disk estimate error = %v, want deadline exceeded", err)
	}
	if groups != nil {
		t.Fatalf("canceled estimation returned usable groups: %+v", groups)
	}
}
