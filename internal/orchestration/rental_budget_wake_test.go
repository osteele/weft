package orchestration

import (
	"database/sql"
	"strconv"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

func newQueuedWakeBudgetAttempt(t *testing.T, database *sql.DB) int64 {
	t.Helper()
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo funded", "funded", "")
	if err != nil {
		t.Fatal(err)
	}
	budget, err := db.CreateOrReuseRentalBudget(database, []int64{jobID}, 1_750_000, 250_000)
	if err != nil {
		t.Fatal(err)
	}
	// The create is reserved while the launch is launching; it is canceled
	// after, as in production.
	launchID, err := db.CreateLaunch(database, &db.Launch{RentalBudgetID: budget.ID, Status: db.LaunchStatusLaunching, Provider: "vastai"})
	if err != nil {
		t.Fatal(err)
	}
	key := "wake-resource-" + strconv.FormatInt(launchID, 10)
	started := time.Now().UTC().Add(-time.Hour)
	id, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: key, Provider: "vastai", Label: key, ReservationMicros: 1_500_000, HourlyRateMicros: 60_000, CreatedAt: started})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkRentalAttemptDispatched(database, id, started); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordRentalAttemptAllocation(database, id, key); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE launches SET status = ? WHERE id = ?`, db.LaunchStatusCancelled, launchID); err != nil {
		t.Fatal(err)
	}
	return id
}

func readBudgetWake(t *testing.T, database *sql.DB) WakeSnapshot {
	t.Helper()
	snapshot, err := ReadWakeSnapshot(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	return snapshot
}

func settleWakeAttempt(t *testing.T, database *sql.DB, id, provisional int64) {
	t.Helper()
	destroyed := time.Now().UTC().Add(-time.Second)
	if err := db.RecordRentalAttemptGone(database, id, destroyed, destroyed.Add(time.Millisecond), provisional); err != nil {
		t.Fatal(err)
	}
}

func TestRentalBudgetSettlementWakesHeldWork(t *testing.T) {
	database := db.SetupTestDB(t)
	attemptID := newQueuedWakeBudgetAttempt(t, database)
	reserved := readBudgetWake(t, database)
	settleWakeAttempt(t, database, attemptID, 200_000)
	settled := readBudgetWake(t, database)
	if settled == reserved {
		t.Fatal("positive teardown released admission funds without waking held queued work")
	}
	observed := time.Now().UTC()
	if err := db.SetRentalAttemptActualBilling(database, attemptID, 250_000, "vastai.invoices-v1", observed, false); err != nil {
		t.Fatal(err)
	}
	if got := readBudgetWake(t, database); got != settled {
		t.Fatal("billing correction within shared slop changed no admission headroom but woke dispatch")
	}
	if err := db.SetRentalAttemptActualBilling(database, attemptID, 250_000, "vastai.invoices-v1", observed.Add(time.Second), false); err != nil {
		t.Fatal(err)
	}
	if got := readBudgetWake(t, database); got != settled {
		t.Fatal("identical billing refresh woke dispatch")
	}
	if err := db.SetRentalAttemptActualBilling(database, attemptID, 600_000, "vastai.invoices-v1", observed.Add(2*time.Second), false); err != nil {
		t.Fatal(err)
	}
	if got := readBudgetWake(t, database); got == settled {
		t.Fatal("late billing exhausted shared slop without waking admission policy")
	}
}

func TestRentalBudgetWakeDoesNotCollapseIndependentScopes(t *testing.T) {
	database := db.SetupTestDB(t)
	first := newQueuedWakeBudgetAttempt(t, database)
	second := newQueuedWakeBudgetAttempt(t, database)
	settleWakeAttempt(t, database, second, 450_000)
	before := readBudgetWake(t, database)
	// First gains $1.30 while second loses $1.30. Aggregate funds are unchanged,
	// but the jobs admitted by their independent durable scopes have changed.
	settleWakeAttempt(t, database, first, 200_000)
	if err := db.SetRentalAttemptActualBilling(database, second, 750_001, "vastai.invoices-v1", time.Now().UTC(), false); err != nil {
		t.Fatal(err)
	}
	if after := readBudgetWake(t, database); after == before {
		t.Fatal("offsetting headroom changes in distinct budget scopes disappeared from wake state")
	}
}
