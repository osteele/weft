package db

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"
)

func TestResolveArtifactProducerDeclarations(t *testing.T) {
	database := SetupTestDB(t)
	create := func(produces []string) int64 {
		t.Helper()
		id, err := RecordQueued(database, "host-fictional", "/tmp/project", "produce", "")
		if err != nil {
			t.Fatal(err)
		}
		if err := SetJobProduces(database, id, produces); err != nil {
			t.Fatal(err)
		}
		return id
	}
	original := create([]string{"output/model", "output/bank/"})
	assertPublisher := func(p string, want int64) {
		t.Helper()
		got, err := ResolveArtifactProducer(context.Background(), database, p, original)
		if err != nil || got == nil || got.ID != want {
			t.Fatalf("%q:%d publisher = %+v, %v; want %d", p, original, got, err, want)
		}
	}
	assertPublisher("output/model", original)
	assertPublisher("output/bank/weights.bin", original)
	assertPublisher("output/convention.json", original)
	first := create([]string{fmt.Sprintf("./output/model:%d", original)})
	assertPublisher("/output/model", first)
	second := create([]string{fmt.Sprintf("output/model:+%03d", original), fmt.Sprintf("output/bank:%d", original)})
	// Job-ID submission order, not readiness or edit order, is authority.
	if err := SetJobProduces(database, first, []string{fmt.Sprintf("output/model:%d", original)}); err != nil {
		t.Fatal(err)
	}
	assertPublisher("output/model", second)
	assertPublisher("output/bank/weights.bin", second)
	assertPublisher("output/bank-backup/weights.bin", original)
	create([]string{fmt.Sprintf("output/other:%d", original), "output/model:999999"})
	assertPublisher("output/model", second)
	if _, err := database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, second); err != nil {
		t.Fatal(err)
	}
	if got, err := ResolveArtifactProducer(context.Background(), database, "output/model", original); err == nil || got != nil {
		t.Fatalf("tombstone resurrected older publisher: %+v %v", got, err)
	}
	third := create([]string{fmt.Sprintf("output/model:%d", original)})
	assertPublisher("output/model", third)
}

// A job whose produces column was never set (NULL) is excluded from the
// declaration scan by the partial declaration index, but it must still remain
// the convention fallback publisher for its own version: candidate membership
// may not change when the scan narrows to declared rows only.
func TestResolveArtifactProducerConventionFallbackWithoutDeclaration(t *testing.T) {
	database := SetupTestDB(t)
	id, err := RecordQueued(database, "host-fictional", "/tmp/project", "produce", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobProduces(database, id, nil); err != nil {
		t.Fatal(err)
	}
	got, err := ResolveArtifactProducer(context.Background(), database, "output/convention.json", id)
	if err != nil || got == nil || got.ID != id {
		t.Fatalf("undeclared convention fallback = %+v, %v; want wj%d", got, err, id)
	}
}

// A declaration row that is not valid JSON contributes no candidate. The
// newest publisher with an unparseable declaration must not shadow an older
// valid one.
func TestResolveArtifactProducerUnparseableDeclarationIsNotACandidate(t *testing.T) {
	database := SetupTestDB(t)
	create := func(produces []string) int64 {
		t.Helper()
		id, err := RecordQueued(database, "host-fictional", "/tmp/project", "produce", "")
		if err != nil {
			t.Fatal(err)
		}
		if err := SetJobProduces(database, id, produces); err != nil {
			t.Fatal(err)
		}
		return id
	}
	original := create([]string{"output/model"})
	corrupt := create([]string{fmt.Sprintf("output/model:%d", original)})
	if _, err := database.Exec(`UPDATE jobs SET produces = ? WHERE id = ?`, "not-json", corrupt); err != nil {
		t.Fatal(err)
	}
	got, err := ResolveArtifactProducer(context.Background(), database, "output/model", original)
	if err != nil || got == nil || got.ID != original {
		t.Fatalf("unparseable declaration shadowed publisher = %+v, %v; want wj%d", got, err, original)
	}
}

// A canceled owning pass must surface the cancellation as an error, never as
// confirmed producer absence.
func TestResolveArtifactProducerRespectsCanceledContext(t *testing.T) {
	database := SetupTestDB(t)
	id, err := RecordQueued(database, "host-fictional", "/tmp/project", "produce", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobProduces(database, id, []string{"output/model"}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	got, err := ResolveArtifactProducer(ctx, database, "output/model", id)
	if got != nil {
		t.Fatalf("canceled lookup returned producer %+v", got)
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled lookup error = %v; want context.Canceled", err)
	}
}

// With the pool's only connection held elsewhere, a deadline-bounded lookup
// returns the deadline instead of blocking on the pool or the SQLite writer.
func TestResolveArtifactProducerDeadlineWithHeldConnection(t *testing.T) {
	database := SetupTestDB(t)
	id, err := RecordQueued(database, "host-fictional", "/tmp/project", "produce", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobProduces(database, id, []string{"output/model"}); err != nil {
		t.Fatal(err)
	}
	database.SetMaxOpenConns(1)
	held, err := database.Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	released := make(chan struct{})
	release := time.AfterFunc(5*time.Second, func() {
		close(released)
		_ = held.Close()
	})
	defer release.Stop()
	ctx, cancel := context.WithTimeout(context.Background(), 250*time.Millisecond)
	defer cancel()
	got, err := ResolveArtifactProducer(ctx, database, "output/model", id)
	select {
	case <-released:
		t.Fatal("lookup waited until the held connection was released")
	default:
	}
	if got != nil {
		t.Fatalf("deadline lookup returned producer %+v", got)
	}
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("held-connection lookup error = %v; want context.DeadlineExceeded", err)
	}
}

// The declaration rows must be released before the selected-job read so a
// single-connection pool can progress: holding the scan's rows across the
// authoritative read would deadlock a one-connection database.
func TestResolveArtifactProducerSingleConnectionPoolProgresses(t *testing.T) {
	database := SetupTestDB(t)
	id, err := RecordQueued(database, "host-fictional", "/tmp/project", "produce", "")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobProduces(database, id, []string{"output/model"}); err != nil {
		t.Fatal(err)
	}
	database.SetMaxOpenConns(1)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got, err := ResolveArtifactProducer(ctx, database, "output/model", id)
	if err != nil || got == nil || got.ID != id {
		t.Fatalf("single-connection lookup = %+v, %v; want wj%d", got, err, id)
	}
}
