package db

import (
	"database/sql"
	"errors"
	"sync"
	"testing"
	"time"
)

func TestRentalBudgetReservationIsSharedAndIdempotent(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil || job == nil || job.RentalBudgetID != budget.ID {
		t.Fatalf("hydrated rental budget: job=%+v err=%v", job, err)
	}
	launchID := insertRentalBudgetLaunch(t, database, budget.ID)
	mk := func(key string, amount int64) *RentalCreateAttempt {
		return &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: key, Provider: "vastai", Label: "launch-" + key, ReservationMicros: amount, HourlyRateMicros: 10}
	}
	if _, err = ReserveRentalCreateAttempt(database, &RentalCreateAttempt{LaunchID: launchID, ReservationKey: "wrong-scope", Provider: "vastai", Label: "wrong-scope", ReservationMicros: 1}); !errors.Is(err, ErrRentalBudgetConflict) {
		t.Fatalf("unbudgeted attempt accepted on budgeted launch: %v", err)
	}
	id, err := ReserveRentalCreateAttempt(database, mk("one", 60))
	if err != nil {
		t.Fatal(err)
	}
	id2, err := ReserveRentalCreateAttempt(database, mk("one", 60))
	if err != nil || id2 != id {
		t.Fatalf("idempotent retry: %d %d %v", id, id2, err)
	}
	if err = MarkRentalAttemptDispatched(database, id, time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	if _, err = ReserveRentalCreateAttempt(database, mk("two", 41)); !errors.Is(err, ErrRentalBudgetExceeded) {
		t.Fatalf("oversubscription error=%v", err)
	}
	for i := range 4 {
		key := string(rune('c' + i))
		if _, err = ReserveRentalCreateAttempt(database, mk(key, 10)); err != nil {
			t.Fatalf("cheap retry %d: %v", i, err)
		}
	}
	if _, err = ReserveRentalCreateAttempt(database, mk("last", 1)); !errors.Is(err, ErrRentalBudgetExceeded) {
		t.Fatalf("target exceeded: %v", err)
	}
	bal, err := GetRentalBudgetBalance(database, budget.ID)
	if err != nil || bal.ReservedMicros != 100 || bal.AvailableMicros != 0 {
		t.Fatalf("balance=%+v err=%v", bal, err)
	}
}

func TestRentalBudgetReservationsSerializeAcrossConnections(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 0)
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, budget.ID)
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i := range 2 {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			key := string(rune('a' + i))
			a := &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: key, Provider: "vastai", Label: "parallel-" + key, ReservationMicros: 60}
			_, e := ReserveRentalCreateAttempt(database, a)
			errs <- e
		}(i)
	}
	wg.Wait()
	close(errs)
	success, denied := 0, 0
	for err := range errs {
		if err == nil {
			success++
		} else if errors.Is(err, ErrRentalBudgetExceeded) {
			denied++
		} else {
			t.Fatal(err)
		}
	}
	if success != 1 || denied != 1 {
		t.Fatalf("success=%d denied=%d", success, denied)
	}
}

func TestRentalBudgetTeardownAndBillingReplacement(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	b, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, b.ID)
	a := &RentalCreateAttempt{BudgetID: b.ID, LaunchID: launchID, ReservationKey: "settle", Provider: "vastai", Label: "settle-label", ReservationMicros: 80, HourlyRateMicros: 1}
	id, err := ReserveRentalCreateAttempt(database, a)
	if err != nil {
		t.Fatal(err)
	}
	if err = RecordRentalAttemptUnknown(database, id, "timeout"); err != nil {
		t.Fatal(err)
	}
	if _, err = ReserveRentalCreateAttempt(database, &RentalCreateAttempt{BudgetID: b.ID, LaunchID: launchID, ReservationKey: "not-affordable", Provider: "vastai", Label: "not-affordable", ReservationMicros: 21}); !errors.Is(err, ErrRentalBudgetExceeded) {
		t.Fatalf("unknown reservation did not constrain admission: %v", err)
	}
	if err = RecordRentalAttemptGone(database, id, time.Now(), time.Now().Add(time.Second), 80); err == nil {
		t.Fatal("unknown attempt accepted as destroyed")
	}
	if _, err = ReserveRentalCreateAttempt(database, &RentalCreateAttempt{BudgetID: b.ID, LaunchID: launchID, ReservationKey: "affordable", Provider: "vastai", Label: "affordable", ReservationMicros: 20}); err != nil {
		t.Fatalf("affordable retry blocked by unknown reservation: %v", err)
	}
	if err = RecordRentalAttemptAllocation(database, id, "provider-id"); err != nil {
		t.Fatal(err)
	}
	if err = ReleaseRentalAttemptNoAllocation(database, id, "contradictory no-allocation"); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("known allocation released as zero: %v", err)
	}
	if err = RecordRentalAttemptUnknown(database, id, "cleanup response lost"); err != nil {
		t.Fatal(err)
	}
	destroyed := time.Now().UTC()
	absent := destroyed.Add(time.Second)
	if err = RecordRentalAttemptGone(database, id, destroyed, absent, 80); err != nil {
		t.Fatal(err)
	}
	if err = RecordRentalAttemptGone(database, id, destroyed.Add(2*time.Second), absent.Add(3*time.Second), 20); err != nil {
		t.Fatalf("later positive-gone evidence: %v", err)
	}
	landed, err := GetRentalCreateAttempt(database, id)
	if err != nil || landed.ProvisionalMicros == nil || *landed.ProvisionalMicros != 80 || !landed.DestroySucceededAt.Equal(destroyed) {
		t.Fatalf("later teardown replaced first settlement: %+v err=%v", landed, err)
	}
	observed := absent.Add(time.Second)
	if err = SetRentalAttemptActualBilling(database, id, 110, "invoice", observed, false); err != nil {
		t.Fatal(err)
	}
	bal, err := GetRentalBudgetBalance(database, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if bal.AdmissionUsedMicros != 100 || bal.ActualMicros != 110 || bal.BillingCorrectionMicros != 30 || bal.ExposureMicros != 130 || bal.AvailableMicros != 0 {
		t.Fatalf("balance=%+v", bal)
	}
	if err = SetRentalAttemptActualBilling(database, id, 60, "final invoice", observed.Add(time.Second), true); err != nil {
		t.Fatal(err)
	}
	bal, err = GetRentalBudgetBalance(database, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if bal.ActualMicros != 60 || bal.AdmissionUsedMicros != 80 || bal.ExposureMicros != 80 || bal.AvailableMicros != 20 {
		t.Fatalf("final lower billing balance=%+v", bal)
	}
	if err = SetRentalAttemptActualBilling(database, id, -5, "provider credit", observed.Add(2*time.Second), true); err != nil {
		t.Fatal(err)
	}
	bal, err = GetRentalBudgetBalance(database, b.ID)
	if err != nil {
		t.Fatal(err)
	}
	if bal.ActualMicros != -5 || bal.AdmissionUsedMicros != 20 || bal.ExposureMicros != 20 {
		t.Fatalf("credit balance=%+v", bal)
	}
}
func TestRentalBudgetFinalOverrunDoesNotGrowAdmissionBase(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, budget.ID)
	attemptID, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "final-overrun", Provider: "vastai", Label: "final-overrun", ReservationMicros: 80})
	if err != nil {
		t.Fatal(err)
	}
	if err = RecordRentalAttemptAllocation(database, attemptID, "final-overrun-instance"); err != nil {
		t.Fatal(err)
	}
	destroyed := time.Now().UTC()
	absent := destroyed.Add(time.Second)
	if err = RecordRentalAttemptGone(database, attemptID, destroyed, absent, 80); err != nil {
		t.Fatal(err)
	}
	if err = SetRentalAttemptActualBilling(database, attemptID, 90, "final invoice", absent.Add(time.Second), true); err != nil {
		t.Fatal(err)
	}
	balance, err := GetRentalBudgetBalance(database, budget.ID)
	if err != nil {
		t.Fatal(err)
	}
	if balance.AdmissionUsedMicros != 80 || balance.ExposureMicros != 90 || balance.BillingCorrectionMicros != 10 {
		t.Fatalf("final overrun balance=%+v", balance)
	}
	_, err = ReserveRentalCreateAttempt(database, &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "after-overrun", Provider: "vastai", Label: "after-overrun", ReservationMicros: 20})
	if err != nil {
		t.Fatalf("remaining base and total headroom should admit retry: %v", err)
	}
	balance, err = GetRentalBudgetBalance(database, budget.ID)
	if err != nil {
		t.Fatal(err)
	}
	if balance.AdmissionUsedMicros != 100 || balance.ExposureMicros != 110 || balance.BillingCorrectionMicros != 10 {
		t.Fatalf("post-retry balance=%+v", balance)
	}
}

func TestRentalBudgetGoneWithoutCostFailsClosed(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, budget.ID)
	attemptID, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "missing-settlement", Provider: "vastai", Label: "missing-settlement", ReservationMicros: 10})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = database.Exec(`UPDATE rental_create_attempts SET state='gone' WHERE id=?`, attemptID); err != nil {
		t.Fatal(err)
	}
	if _, err = GetRentalBudgetBalance(database, budget.ID); err == nil {
		t.Fatal("gone attempt with no provisional or actual amount silently released reservation")
	}
}

func TestRentalBudgetRejectsConflictingScopes(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	a := insertRentalBudgetJob(t, database)
	b := insertRentalBudgetJob(t, database)
	first, err := CreateOrReuseRentalBudget(database, []int64{a}, 100, 5)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = CreateOrReuseRentalBudget(database, []int64{a}, 101, 5); !errors.Is(err, ErrRentalBudgetConflict) {
		t.Fatalf("changed budget accepted: %v", err)
	}
	if _, err = CreateOrReuseRentalBudget(database, []int64{a, b}, 100, 5); !errors.Is(err, ErrRentalBudgetConflict) {
		t.Fatalf("mixed scope accepted: %v", err)
	}
	again, err := CreateOrReuseRentalBudget(database, []int64{a}, 100, 5)
	if err != nil || again.ID != first.ID {
		t.Fatalf("budget not reused: %+v err=%v", again, err)
	}
}

func TestRentalBudgetSurvivesDatabaseReopen(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, budget.ID)
	attempt := &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "persisted", Provider: "vastai", Label: "persisted-label", ReservationMicros: 30}
	attemptID, err := ReserveRentalCreateAttempt(database, attempt)
	if err != nil {
		t.Fatal(err)
	}
	if err = database.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { reopened.Close() })
	job, err := GetJobByID(reopened, jobID)
	if err != nil || job == nil || job.RentalBudgetID != budget.ID {
		t.Fatalf("reopened job=%+v err=%v", job, err)
	}
	launch, err := GetLaunch(reopened, launchID)
	if err != nil || launch == nil || launch.RentalBudgetID != budget.ID {
		t.Fatalf("reopened launch=%+v err=%v", launch, err)
	}
	loaded, err := GetRentalCreateAttempt(reopened, attemptID)
	if err != nil || loaded == nil || loaded.ReservationKey != attempt.ReservationKey {
		t.Fatalf("reopened attempt=%+v err=%v", loaded, err)
	}
	balance, err := GetRentalBudgetBalance(reopened, budget.ID)
	if err != nil || balance.ReservedMicros != 30 {
		t.Fatalf("reopened balance=%+v err=%v", balance, err)
	}
	snapshot, err := GetRentalBudgetSnapshot(reopened, budget.ID)
	if err != nil || snapshot == nil || snapshot.Balance.ReservedMicros != 30 || len(snapshot.JobIDs) != 1 || snapshot.JobIDs[0] != jobID || len(snapshot.Attempts) != 1 || snapshot.Attempts[0].ID != attemptID {
		t.Fatalf("reopened snapshot=%+v err=%v", snapshot, err)
	}
}

func TestRentalBudgetBillingSlopIsSharedAcrossAttempts(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 150, 25)
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, budget.ID)
	for i := range 2 {
		key := string(rune('a' + i))
		attempt := &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: key, Provider: "vastai", Label: "slop-" + key, ReservationMicros: 20}
		id, err := ReserveRentalCreateAttempt(database, attempt)
		if err != nil {
			t.Fatal(err)
		}
		if err = RecordRentalAttemptAllocation(database, id, "provider-"+key); err != nil {
			t.Fatal(err)
		}
		destroyed := time.Now().UTC()
		absent := destroyed.Add(time.Second)
		if err = RecordRentalAttemptGone(database, id, destroyed, absent, 20); err != nil {
			t.Fatal(err)
		}
		if err = SetRentalAttemptActualBilling(database, id, 35, "invoice", absent.Add(time.Second), false); err != nil {
			t.Fatal(err)
		}
	}
	balance, err := GetRentalBudgetBalance(database, budget.ID)
	if err != nil {
		t.Fatal(err)
	}
	if balance.BillingCorrectionMicros != 30 || balance.AdmissionUsedMicros != 40 || balance.ExposureMicros != 70 || balance.AvailableMicros != 0 {
		t.Fatalf("shared slop balance=%+v", balance)
	}
	_, err = ReserveRentalCreateAttempt(database, &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "blocked", Provider: "vastai", Label: "slop-blocked", ReservationMicros: 30})
	if !errors.Is(err, ErrRentalBudgetExceeded) {
		t.Fatalf("shared correction allowance was refreshed per attempt: %v", err)
	}
}
func TestRentalAttemptProviderResourceHasSingleAttribution(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, budget.ID)
	reserve := func(key string) int64 {
		id, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: key, Provider: "vastai", Label: key, ReservationMicros: 10})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	first, second := reserve("resource-first"), reserve("resource-second")
	if err = RecordRentalAttemptAllocation(database, first, "provider-shared"); err != nil {
		t.Fatal(err)
	}
	if err = RecordRentalAttemptAllocation(database, first, "provider-shared"); err != nil {
		t.Fatalf("same attempt allocation was not idempotent: %v", err)
	}
	if err = RecordRentalAttemptAllocation(database, second, "provider-shared"); !errors.Is(err, ErrRentalAttemptResourceConflict) {
		t.Fatalf("provider resource was attributed twice: %v", err)
	}
}

func insertRentalBudgetJob(t *testing.T, database *sql.DB) int64 {

	t.Helper()
	res, err := database.Exec(`INSERT INTO jobs(working_dir,command,tombstoned,requested_status) VALUES('/tmp','true',0,?)`, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}
func TestRentalBudgetBindingRejectsActiveUnbudgetedRentalClaim(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID, err := RecordQueuedWithGPU(database, "", t.TempDir(), "true", "scope-binding", "")
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, 0)
	if err := SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	_, err = ReserveRentalCreateAttempt(database, &RentalCreateAttempt{LaunchID: launchID, ReservationKey: "active-unbudgeted", Provider: "vastai", Label: "active-unbudgeted", ReservationMicros: 0})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25); !errors.Is(err, ErrRentalBudgetConflict) {
		t.Fatalf("budget binding crossed an active unbudgeted claim: %v", err)
	}
}

func insertRentalBudgetLaunch(t *testing.T, database *sql.DB, budgetID int64) int64 {
	t.Helper()
	res, err := database.Exec(`INSERT INTO launches(status,provider,created_at,rental_budget_id) VALUES(?,?,?,?)`, LaunchStatusPlanned, "vastai", time.Now().Unix(), nullZero(budgetID))
	if err != nil {
		t.Fatal(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func TestRentalBudgetTeardownAtClockResolutionReleasesReservation(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, budget.ID)
	at := time.Now().UTC()
	id, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "equal-tick", Provider: "vastai", Label: "equal-tick", ReservationMicros: 80, HourlyRateMicros: 60_000, CreatedAt: at})
	if err != nil {
		t.Fatal(err)
	}
	if err := MarkRentalAttemptDispatched(database, id, at); err != nil {
		t.Fatal(err)
	}
	if err := RecordRentalAttemptAllocation(database, id, "equal-tick-resource"); err != nil {
		t.Fatal(err)
	}
	if err := RecordRentalAttemptGone(database, id, at, at.Add(-time.Nanosecond), 3); err == nil {
		t.Fatal("backward absence evidence released funds")
	}
	balance, err := GetRentalBudgetBalance(database, budget.ID)
	if err != nil || balance.ReservedMicros != 80 {
		t.Fatalf("backward observation changed reservation: %+v, %v", balance, err)
	}
	if err := RecordRentalAttemptGone(database, id, at, at, 3); err != nil {
		t.Fatal(err)
	}
	balance, err = GetRentalBudgetBalance(database, budget.ID)
	if err != nil || balance.ReservedMicros != 0 || balance.ProvisionalMicros != 3 || balance.AvailableMicros != 97 {
		t.Fatalf("same-tick sequential evidence did not settle exact provisional cost: %+v, %v", balance, err)
	}
}

func TestRentalBudgetEvidenceUsesChronologicalInstantsAcrossTimezones(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 1_000_000, 250_000)
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, budget.ID)
	started := time.Now().UTC()
	east := time.FixedZone("east", 8*60*60)
	id, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "timezone", Provider: "vastai", Label: "timezone", ReservationMicros: 800_000, HourlyRateMicros: 60_000, CreatedAt: started.In(east)})
	if err != nil {
		t.Fatal(err)
	}
	if err := MarkRentalAttemptDispatched(database, id, started.Add(time.Second)); err != nil {
		t.Fatalf("later dispatch rejected because creation used another timezone: %v", err)
	}
	if err := RecordRentalAttemptAllocation(database, id, "timezone-resource"); err != nil {
		t.Fatal(err)
	}
	destroyed := started.Add(2 * time.Second)
	if err := RecordRentalAttemptGone(database, id, destroyed.In(east), destroyed.Add(time.Second), 100_000); err != nil {
		t.Fatal(err)
	}
	observed := destroyed.Add(2 * time.Second)
	if err := SetRentalAttemptActualBilling(database, id, 150_000, "provider.billing", observed.In(east), false); err != nil {
		t.Fatal(err)
	}
	if err := SetRentalAttemptActualBilling(database, id, 200_000, "provider.billing", observed.Add(time.Second), false); err != nil {
		t.Fatalf("newer billing observation was rejected after timezone change: %v", err)
	}
	attempt, err := GetRentalCreateAttempt(database, id)
	if err != nil {
		t.Fatal(err)
	}
	if attempt.ActualMicros == nil || *attempt.ActualMicros != 200_000 || !attempt.ActualObservedAt.Equal(observed.Add(time.Second)) {
		t.Fatalf("newer actual charge was lost: %+v", attempt)
	}
}

func TestRentalAttemptProviderObservationRequiresUnambiguousCustody(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	reserve := func(provider, label, providerID string, amount int64) int64 {
		t.Helper()
		launchID := insertRentalBudgetLaunch(t, database, budget.ID)
		id, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{
			BudgetID: budget.ID, LaunchID: launchID, ReservationKey: label,
			Provider: provider, Label: label, ReservationMicros: amount,
		})
		if err != nil {
			t.Fatal(err)
		}
		if providerID != "" {
			if err := MarkRentalAttemptDispatched(database, id, time.Now().UTC()); err != nil {
				t.Fatal(err)
			}
			if err := RecordRentalAttemptAllocation(database, id, providerID); err != nil {
				t.Fatal(err)
			}
		}
		return id
	}
	allocated := reserve("vastai", "allocated-label", "provider-id-a", 40)
	unresolved := reserve("vastai", "unresolved-label", "", 40)
	otherProvider := reserve("runpod", "other-provider-label", "provider-id-a", 10)
	for _, tc := range []struct {
		name, provider, providerID, label string
		wantID                            int64
		conflict                          bool
	}{
		{"allocated", "vastai", "provider-id-a", "allocated-label", allocated, false},
		{"recovered-label", "vastai", "new-provider-id", "unresolved-label", unresolved, false},
		{"provider-namespace", "runpod", "provider-id-a", "other-provider-label", otherProvider, false},
		{"wrong-provider", "unknown", "provider-id-a", "allocated-label", 0, false},
		{"conflicting-label", "vastai", "provider-id-b", "allocated-label", 0, true},
		{"conflicting-keys", "vastai", "provider-id-a", "unresolved-label", 0, true},
		{"missing", "vastai", "", "missing-label", 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			attempt, err := FindRentalCreateAttemptForProviderInstance(database, tc.provider, tc.providerID, tc.label)
			if tc.conflict {
				if !errors.Is(err, ErrRentalAttemptResourceConflict) || attempt != nil {
					t.Fatalf("ambiguous observation became authoritative: attempt=%+v error=%v", attempt, err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantID == 0 {
				if attempt != nil {
					t.Fatalf("unmatched observation acquired custody: %+v", attempt)
				}
			} else if attempt == nil || attempt.ID != tc.wantID {
				t.Fatalf("observation matched wrong custody: attempt=%+v want=%d", attempt, tc.wantID)
			}
		})
	}
}

func TestRentalBudgetPositiveAllocationRestoresReleasedAuthorizationAfterReuse(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	jobID := insertRentalBudgetJob(t, database)
	budget, err := CreateOrReuseRentalBudget(database, []int64{jobID}, 100, 25)
	if err != nil {
		t.Fatal(err)
	}
	launchID := insertRentalBudgetLaunch(t, database, budget.ID)
	reserve := func(key string) int64 {
		t.Helper()
		id, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{
			BudgetID: budget.ID, LaunchID: launchID, ReservationKey: key,
			Provider: "vastai", Label: key, ReservationMicros: 80, HourlyRateMicros: 1,
		})
		if err != nil {
			t.Fatal(err)
		}
		return id
	}
	original := reserve("rejected-original")
	if err := ReleaseRentalAttemptNoAllocation(database, original, "provider explicitly rejected allocation"); err != nil {
		t.Fatal(err)
	}
	replacement := reserve("funded-replacement")
	if err := RecordRentalAttemptAllocation(database, original, "contradicting-positive-allocation"); err != nil {
		t.Fatalf("positive allocation was rejected because its released headroom was reused: %v", err)
	}
	observed, err := GetRentalCreateAttempt(database, original)
	if err != nil {
		t.Fatal(err)
	}
	other, err := GetRentalCreateAttempt(database, replacement)
	if err != nil {
		t.Fatal(err)
	}
	balance, err := GetRentalBudgetBalance(database, budget.ID)
	if err != nil {
		t.Fatal(err)
	}
	if observed.State != RentalAttemptAllocated || observed.ProviderInstanceID != "contradicting-positive-allocation" || other.State != RentalAttemptReserved {
		t.Fatalf("positive evidence lost allocation custody or changed the replacement: observed=%+v replacement=%+v", observed, other)
	}
	if balance.ReservedMicros != 160 || balance.AdmissionUsedMicros != 160 || balance.ExposureMicros != 160 || balance.AvailableMicros != 0 {
		t.Fatalf("restored authorization hid or clamped the exposure overrun: %+v", balance)
	}
	if _, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{
		BudgetID: budget.ID, LaunchID: launchID, ReservationKey: "unfunded-after-discovery",
		Provider: "vastai", Label: "unfunded-after-discovery", ReservationMicros: 1,
	}); !errors.Is(err, ErrRentalBudgetExceeded) {
		t.Fatalf("positive allocation overrun admitted another paid attempt: %v", err)
	}
}
