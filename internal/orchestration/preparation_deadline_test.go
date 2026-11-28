package orchestration

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
)

func TestOfferPreparationDeadlineWhileDatabasePoolIsBusy(t *testing.T) {
	database := db.SetupTestDB(t)
	database.SetMaxOpenConns(1)
	occupied, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	release := time.AfterFunc(2*time.Second, func() { _ = occupied.Close() })
	defer release.Stop()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	_, err = buildAutoPilotCachedOfferOptions(ctx, database, &config.Config{}, nil)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("offer preparation error = %v, want deadline exceeded", err)
	}
}

func TestCanceledPreparationDoesNotRetainAutopilotLease(t *testing.T) {
	database := db.SetupTestDB(t)
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := RunGroupedAutoPilotPassGated(ctx, database, nil, "canceled-preparation", campaign.AwaitNeeds())
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled preparation error = %v, want context canceled", err)
	}
	next := NewAutopilotRunner(database, "next-pass")
	if err := next.TryAcquire(); err != nil {
		t.Fatalf("canceled preparation retained the autopilot lease: %v", err)
	}
	defer next.Release(0, "verified available after cancellation", nil)
}
