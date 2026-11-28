package db

import (
	"context"
	"testing"
	"time"
)

// A kept lease stays exclusive past its ttl, and a renewal that finds another
// owner reports the loss.
func TestKeepAutoLeaseHoldsPastTTLAndReportsLoss(t *testing.T) {
	database := SetupTestDB(t)
	ctx := t.Context()
	const scope, ttl = "test:keep", 3 * time.Second
	if held, err := AcquireAutoLease(ctx, database, scope, "first", ttl); err != nil || !held {
		t.Fatalf("acquire: %v %v", held, err)
	}
	lost := make(chan struct{}, 1)
	stop := KeepAutoLease(ctx, database, scope, "first", ttl, func() { lost <- struct{}{} })
	defer stop()

	time.Sleep(ttl + 1500*time.Millisecond)
	if held, err := AcquireAutoLease(ctx, database, scope, "second", ttl); err != nil || held {
		t.Fatalf("another owner acquired a kept lease after its ttl: held=%v err=%v", held, err)
	}

	// Another owner takes the lease (as after an expiry the keeper missed).
	if _, err := database.ExecContext(context.Background(), `UPDATE auto_leases SET owner = 'second', expires_at = ? WHERE scope = ?`, time.Now().Add(time.Hour).Unix(), scope); err != nil {
		t.Fatal(err)
	}
	select {
	case <-lost:
	case <-time.After(10 * time.Second):
		t.Fatal("a renewal that found another owner did not report the loss")
	}
}
