package queueblock

import (
	"context"
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func setProducerNeeds(t *testing.T, database *sql.DB, jobID int64, needs string) {
	t.Helper()
	if _, err := database.Exec(`UPDATE jobs SET needs = ? WHERE id = ?`, needs, jobID); err != nil {
		t.Fatalf("set needs: %v", err)
	}
}

// ensureRentalLaunch inserts a launches row referenced by attempts so the
// job_status view's cloud-jobs branch fires (which produces stable status
// derivations for terminal rental jobs).
func ensureRentalLaunch(t *testing.T, database *sql.DB, launchID int64, status string) {
	t.Helper()
	if _, err := database.Exec(
		`INSERT OR IGNORE INTO launches (id, status, provider, created_at) VALUES (?, ?, 'vastai', ?)`,
		launchID, status, time.Now().Unix(),
	); err != nil {
		t.Fatalf("insert launch: %v", err)
	}
}

// upsertAttempt creates or replaces the latest attempt row for a job so the
// job_status view yields the desired effective status. RecordQueuedWithGPUAndID
// with host="" does not create an attempt, so we always start by inserting one.
// When launchID > 0, the attempt references that launches row (cloud-job branch
// in the view); otherwise the on-prem branch fires.
func upsertAttempt(t *testing.T, database *sql.DB, jobID int64, status, host string, launchID int64, terminal bool) {
	t.Helper()
	if _, err := database.Exec(`DELETE FROM job_attempts WHERE job_id = ?`, jobID); err != nil {
		t.Fatalf("clear attempts: %v", err)
	}
	now := time.Now().Unix()
	var (
		startTime *int64
		endTime   *int64
		exitCode  sql.NullInt64
		launchPtr *int64
	)
	if launchID > 0 {
		launchPtr = &launchID
	}
	if status == db.StatusRunning || db.IsTerminalStatus(status) {
		s := now - 10
		startTime = &s
	}
	if terminal {
		e := now
		endTime = &e
		switch status {
		case db.StatusCompleted:
			exitCode = sql.NullInt64{Int64: 0, Valid: true}
		case db.StatusFailed:
			exitCode = sql.NullInt64{Int64: 1, Valid: true}
		}
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, host, launch_id, status, queued_at, start_time, end_time, exit_code)
		 VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?)`,
		jobID, host, launchPtr, status, now-20, startTime, endTime, exitCode,
	); err != nil {
		t.Fatalf("insert attempt: %v", err)
	}
}

func makeConsumer(needs ...string) *db.Job {
	return &db.Job{ID: 9999, Needs: needs}
}

// rentalHost returns the legacy synthetic rental host name. We use this in
// tests instead of inserting launches rows because TargetKind() recognises
// the "vastai:N" pattern as a rental target without requiring a foreign-key
// match in the launches table.
func rentalHost() string { return db.LaunchHost(1) }

func TestWaitingOnProducer_RunningRentalProducer(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 100, "", "/tmp/p", "python p.py", "producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID: %v", err)
	}
	ensureRentalLaunch(t, database, 1, "running")
	upsertAttempt(t, database, 100, db.StatusRunning, rentalHost(), 1, false)

	reason, blocked := WaitingOnProducerReason(t.Context(), database, makeConsumer("output/m.pt:100"))
	if !blocked {
		t.Fatalf("expected blocked, got reason=%q", reason)
	}
	if !strings.Contains(reason, "(running)") {
		t.Errorf("reason missing (running): %q", reason)
	}
	if !strings.Contains(reason, `"output/m.pt"`) {
		t.Errorf("reason missing quoted path: %q", reason)
	}
	if !strings.Contains(reason, "wj100") {
		t.Errorf("reason missing wj100: %q", reason)
	}
}

func TestWaitingOnProducer_QueuedUnplacedProducer(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 101, "", "/tmp/p", "python p.py", "producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID: %v", err)
	}

	reason, blocked := WaitingOnProducerReason(t.Context(), database, makeConsumer("output/m.pt:101"))
	if !blocked {
		t.Fatalf("expected blocked, got reason=%q", reason)
	}
	if !strings.Contains(reason, "(queued)") {
		t.Errorf("reason missing (queued): %q", reason)
	}
}

func TestWaitingOnProducer_CompletedRentalProducer(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 102, "", "/tmp/p", "python p.py", "producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID: %v", err)
	}
	ensureRentalLaunch(t, database, 2, "completed")
	upsertAttempt(t, database, 102, db.StatusCompleted, rentalHost(), 2, true)

	reason, blocked := WaitingOnProducerReason(t.Context(), database, makeConsumer("output/m.pt:102"))
	if blocked {
		t.Fatalf("expected not blocked, got reason=%q", reason)
	}
}

func TestWaitingOnProducer_FailedRentalProducer(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 104, "", "/tmp/p", "python p.py", "producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID: %v", err)
	}
	ensureRentalLaunch(t, database, 4, "failed")
	upsertAttempt(t, database, 104, db.StatusFailed, rentalHost(), 4, true)

	reason, blocked := WaitingOnProducerReason(t.Context(), database, makeConsumer("output/m.pt:104"))
	if !blocked {
		t.Fatalf("expected blocked, got reason=%q", reason)
	}
	if !strings.Contains(reason, "failed") {
		t.Errorf("reason missing failed status: %q", reason)
	}
}

func TestWaitingOnProducer_MissingProducer(t *testing.T) {
	database := db.SetupTestDB(t)

	reason, blocked := WaitingOnProducerReason(t.Context(), database, makeConsumer("output/m.pt:9001"))
	if !blocked {
		t.Fatalf("expected blocked, got reason=%q", reason)
	}
	if !strings.Contains(reason, "producer not found") {
		t.Errorf("reason missing missing-producer note: %q", reason)
	}
}

func TestWaitingOnProducer_FirstSatisfiedSecondBlocked(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 105, "", "/tmp/p", "python p.py", "producer-a", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 105: %v", err)
	}
	ensureRentalLaunch(t, database, 5, "completed")
	upsertAttempt(t, database, 105, db.StatusCompleted, rentalHost(), 5, true)
	if err := db.RecordQueuedWithGPUAndID(database, 106, "", "/tmp/p", "python p.py", "producer-b", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 106: %v", err)
	}
	ensureRentalLaunch(t, database, 6, "running")
	upsertAttempt(t, database, 106, db.StatusRunning, rentalHost(), 6, false)

	reason, blocked := WaitingOnProducerReason(t.Context(), database, makeConsumer("a.pt:105", "b.pt:106"))
	if !blocked {
		t.Fatalf("expected blocked, got reason=%q", reason)
	}
	if !strings.Contains(reason, "wj106") || !strings.Contains(reason, `"b.pt"`) {
		t.Errorf("expected reason about wj106/b.pt, got %q", reason)
	}
}

func TestWaitingOnProducerFollowsReplacementDeclaration(t *testing.T) {
	database := db.SetupTestDB(t)
	for _, id := range []int64{400, 401, 402} {
		if err := db.RecordQueuedWithGPUAndID(database, id, "", "/tmp/p", "produce", "", ""); err != nil {
			t.Fatal(err)
		}
	}
	ensureRentalLaunch(t, database, 40, "running")
	upsertAttempt(t, database, 400, db.StatusCanceled, db.LaunchHost(40), 40, true)
	upsertAttempt(t, database, 401, db.StatusFailed, db.LaunchHost(40), 40, true)
	upsertAttempt(t, database, 402, db.StatusRunning, db.LaunchHost(40), 40, false)
	for _, id := range []int64{401, 402} {
		if err := db.SetJobProduces(database, id, []string{"output/model:400"}); err != nil {
			t.Fatal(err)
		}
	}
	chain := TraceWaitingOnProducer(t.Context(), database, makeConsumer("output/model:400"))
	if len(chain) != 1 || chain[0].ProducerID != 402 || chain[0].ProducerStatus != db.StatusRunning {
		t.Fatalf("waiting diagnosis did not follow latest replacement: %+v", chain)
	}
}

func TestWaitingOnProducer_NoNeeds(t *testing.T) {
	database := db.SetupTestDB(t)

	reason, blocked := WaitingOnProducerReason(t.Context(), database, &db.Job{ID: 1})
	if blocked {
		t.Fatalf("expected not blocked, got %q", reason)
	}
}

func TestWaitingOnProducer_NeedsRoundTripFromDB(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 200, "", "/tmp/c", "python c.py", "consumer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 200: %v", err)
	}
	if err := db.RecordQueuedWithGPUAndID(database, 201, "", "/tmp/p", "python p.py", "producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 201: %v", err)
	}
	ensureRentalLaunch(t, database, 201, "running")
	upsertAttempt(t, database, 201, db.StatusRunning, rentalHost(), 201, false)
	setProducerNeeds(t, database, 200, `["output/m.pt:201"]`)

	consumer, err := db.GetJobByID(database, 200)
	if err != nil || consumer == nil {
		t.Fatalf("GetJobByID(200): %v %v", consumer, err)
	}
	reason, blocked := WaitingOnProducerReason(t.Context(), database, consumer)
	if !blocked || !strings.Contains(reason, "wj201") {
		t.Fatalf("expected blocked on wj201, got blocked=%v reason=%q", blocked, reason)
	}
}

func TestTraceWaitingOnProducer_FollowsQueuedIntermediateToRunningRoot(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 300, "", "/tmp/root", "python root.py", "root producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 300: %v", err)
	}
	ensureRentalLaunch(t, database, 300, "running")
	upsertAttempt(t, database, 300, db.StatusRunning, db.LaunchHost(300), 300, false)
	if err := db.RecordQueuedWithGPUAndID(database, 301, "", "/tmp/mid", "python mid.py", "intermediate", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 301: %v", err)
	}
	if err := db.SetJobNeeds(database, 301, []string{"output/root.pt:300"}); err != nil {
		t.Fatalf("SetJobNeeds 301: %v", err)
	}
	if err := db.RecordQueuedWithGPUAndID(database, 302, "", "/tmp/consumer", "python consumer.py", "consumer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 302: %v", err)
	}
	if err := db.SetJobNeeds(database, 302, []string{"output/mid.pt:301"}); err != nil {
		t.Fatalf("SetJobNeeds 302: %v", err)
	}
	consumer, err := db.GetJobByID(database, 302)
	if err != nil || consumer == nil {
		t.Fatalf("GetJobByID(302): %v %v", consumer, err)
	}

	chain := TraceWaitingOnProducer(t.Context(), database, consumer)
	if len(chain) != 2 {
		t.Fatalf("chain len = %d, want 2: %#v", len(chain), chain)
	}
	if chain[0].ProducerID != 301 || chain[0].ProducerStatus != db.StatusQueued {
		t.Fatalf("first edge = %#v, want queued wj301", chain[0])
	}
	if chain[1].ProducerID != 300 || chain[1].ProducerStatus != db.StatusRunning {
		t.Fatalf("root edge = %#v, want running wj300", chain[1])
	}
}

// A canceled observation is not evidence of absence: when the owning
// context is canceled, the producer resolution stops (it does not keep
// reading declarations) and the diagnosis must say the producer status is
// unknown — never "producer not found", which would present a failed
// lookup as a confirmed missing declaration.
func TestTraceWaitingOnProducer_CanceledObservationIsUnknownNotMissing(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 500, "", "/tmp/p", "python p.py", "producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID: %v", err)
	}
	ensureRentalLaunch(t, database, 500, "running")
	upsertAttempt(t, database, 500, db.StatusRunning, db.LaunchHost(500), 500, false)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	chain := TraceWaitingOnProducer(ctx, database, makeConsumer("output/m.pt:500"))
	if len(chain) != 1 {
		t.Fatalf("chain = %#v, want one unknown-state edge", chain)
	}
	if got := chain[0].ProducerStatus; !strings.Contains(got, "producer status unknown") {
		t.Fatalf("producer status = %q, want an unknown-status observation", got)
	}
	if strings.Contains(chain[0].Reason(), "producer not found") {
		t.Fatalf("canceled observation rendered as missing producer: %q", chain[0].Reason())
	}
}

// A failed observation (here: the ledger handle is closed) is likewise not
// evidence of absence. Only an empty resolution result may read as
// "producer not found".
func TestTraceWaitingOnProducer_FailedObservationIsUnknownNotMissing(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 501, "", "/tmp/p", "python p.py", "producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID: %v", err)
	}
	ensureRentalLaunch(t, database, 501, "running")
	upsertAttempt(t, database, 501, db.StatusRunning, db.LaunchHost(501), 501, false)
	if err := database.Close(); err != nil {
		t.Fatalf("close ledger: %v", err)
	}

	chain := TraceWaitingOnProducer(t.Context(), database, makeConsumer("output/m.pt:501"))
	if len(chain) != 1 {
		t.Fatalf("chain = %#v, want one unknown-state edge", chain)
	}
	if got := chain[0].ProducerStatus; !strings.Contains(got, "producer status unknown") {
		t.Fatalf("producer status = %q, want an unknown-status observation", got)
	}
	if strings.Contains(chain[0].Reason(), "producer not found") {
		t.Fatalf("failed observation rendered as missing producer: %q", chain[0].Reason())
	}
}

// Hydration must stop when the owning pass is canceled: a canceled producer
// observation reads as "status unknown", which is not evidence a job is
// blocked, so a canceled pass records nothing instead of writing an
// unknown-state reason onto jobs.
func TestHydrateWaitingOnProducerReasons_CanceledPassRecordsNothing(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 502, "", "/tmp/c", "python c.py", "consumer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID: %v", err)
	}
	if err := db.SetJobNeeds(database, 502, []string{"output/m.pt:503"}); err != nil {
		t.Fatalf("SetJobNeeds: %v", err)
	}
	if err := db.RecordQueuedWithGPUAndID(database, 503, "", "/tmp/p", "python p.py", "producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID: %v", err)
	}
	ensureRentalLaunch(t, database, 503, "running")
	upsertAttempt(t, database, 503, db.StatusRunning, db.LaunchHost(503), 503, false)
	consumer, err := db.GetJobByID(database, 502)
	if err != nil || consumer == nil {
		t.Fatalf("GetJobByID(502): %v %v", consumer, err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	HydrateWaitingOnProducerReasons(ctx, database, []*db.Job{consumer})
	if strings.TrimSpace(consumer.QueueBlockedReason) != "" {
		t.Fatalf("canceled pass recorded %q; hydration must stop instead of recording an unknown observation", consumer.QueueBlockedReason)
	}
}

func TestProducerObservationCancellationInterruptsInFlightPoolWait(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 610, "", t.TempDir(), "true", "producer", ""); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobProduces(database, 610, []string{"output/model:610"}); err != nil {
		t.Fatal(err)
	}
	consumer := makeConsumer("output/model:610")
	control := TraceWaitingOnProducer(t.Context(), database, consumer)
	if len(control) != 1 || control[0].ProducerID != 610 {
		t.Fatalf("producer positive control: %+v", control)
	}
	database.SetMaxOpenConns(1)
	held, err := database.Conn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer held.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	baseline := database.Stats().WaitCount
	done := make(chan []ProducerWait, 1)
	go func() { done <- TraceWaitingOnProducer(ctx, database, consumer) }()
	deadline := time.After(5 * time.Second)
	for database.Stats().WaitCount == baseline {
		select {
		case <-deadline:
			t.Fatal("producer reader did not enter the occupied pool")
		case <-time.After(time.Millisecond):
		}
	}
	cancel()
	select {
	case chain := <-done:
		if len(chain) != 1 || chain[0].ProducerID != 610 ||
			!strings.Contains(chain[0].ProducerStatus, context.Canceled.Error()) {
			t.Fatalf("canceled in-flight observation lost its unknown cause: %+v", chain)
		}
	case <-time.After(5 * time.Second):
		_ = held.Close()
		select {
		case <-done:
		case <-time.After(5 * time.Second):
			t.Fatal("producer reader did not finish after fixture release")
		}
		t.Fatal("producer observation ignored cancellation while waiting for a connection")
	}
}
