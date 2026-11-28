package db

import (
	"database/sql"
	"encoding/json"
	"github.com/osteele/weft/internal/jobspend"
	"sync"
	"testing"
	"time"
)

func jobSpendFixture(t *testing.T, database *sql.DB) (int64, int64, int64) {
	t.Helper()
	launch := insertRentalBudgetLaunch(t, database, 0)
	if _, err := database.Exec(`UPDATE launches SET status='running',cost_per_hour_cents=360,provider_instance_id='accounting-fixture',max_spend_cents=100,launched_at=? WHERE id=?`, time.Now().Unix(), launch); err != nil {
		t.Fatal(err)
	}
	job := insertRentalBudgetJob(t, database)
	cap := 100
	if err := SetJobCLIResourceOverrides(database, job, &CLIResourceOverrides{MaxSpendCents: &cap}); err != nil {
		t.Fatal(err)
	}
	return job, jobSpendAttempt(t, database, job, launch, 1), launch
}
func jobSpendAttempt(t *testing.T, database *sql.DB, job, launch int64, number int) int64 {
	t.Helper()
	res, err := database.Exec(`INSERT INTO job_attempts(job_id,launch_id,attempt_number,status,queued_at) VALUES(?,?,?,'queued',?)`, job, launch, number, time.Now().Unix())
	if err != nil {
		t.Fatal(err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}
func spendRequest(t *testing.T, g *jobspend.Grant, seconds int64) *jobspend.RenewalRequest {
	t.Helper()
	started := time.Unix(1800000000, 0)
	amount, err := jobspend.Charge(g.HourlyRateMicros, time.Duration(seconds)*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	return &jobspend.RenewalRequest{Grant: *g, StartedUnixNano: started.UnixNano(), ObservedUnixNano: started.Add(time.Duration(seconds) * time.Second).UnixNano(), Micros: amount}
}
func fundTo(t *testing.T, database *sql.DB, g *jobspend.Grant, micros int64) *jobspend.Grant {
	t.Helper()
	seconds := int64(1)
	for g.ReservationMicros < micros {
		request := spendRequest(t, g, seconds)
		for request.Micros > g.ReservationMicros {
			seconds = 1
			request = spendRequest(t, g, seconds)
		}
		next, err := RenewJobRentalSpend(database, request)
		if err != nil {
			t.Fatal(err)
		}
		g = next
		seconds++
	}
	return g
}
func TestJobSpendRenewableAndConcurrentEscrow(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	job, first, launch := jobSpendFixture(t, database)
	if err := BeginJobRentalAdmission(database, job, first); err != nil {
		t.Fatal(err)
	}
	g, err := AuthorizeJobRentalSpend(database, job, first, 0)
	if err != nil {
		t.Fatal(err)
	}
	if g.ReservationMicros <= 0 || g.ReservationMicros >= *g.CapMicros {
		t.Fatalf("initial quantum %+v", g)
	}
	second := jobSpendAttempt(t, database, job, launch, 2)
	if err := BeginJobRentalAdmission(database, job, second); err != nil {
		t.Fatal(err)
	}
	h, err := AuthorizeJobRentalSpend(database, job, second, 0)
	if err != nil {
		t.Fatal(err)
	}
	if g.ReservationMicros+h.ReservationMicros > *g.CapMicros {
		t.Fatal("two hedge grants overallocated")
	}
	if err := MarkJobRentalAdmissionOffered(database, job, first); err != nil {
		t.Fatal(err)
	}
	if err := CloseJobRentalAdmissionNeverOffered(database, job, first); err == nil {
		t.Fatal("offered grant refunded without finality")
	}
	// A positive never-started journal releases only its own reservation.
	if err := CloseJobRentalAdmissionNeverOffered(database, job, second); err != nil {
		t.Fatal(err)
	}
	old := *g
	g = fundTo(t, database, g, 850_000)
	if g.ReservationMicros <= *g.CapMicros/2 {
		t.Fatalf("renewable allowance stopped at a fraction: %+v", g)
	}
	if _, err := RenewJobRentalSpend(database, spendRequest(t, &old, 1)); err == nil {
		t.Fatal("stale lower observation reset high-water")
	}
	current, err := JobRentalGrantGeneration(database, first, g.Generation)
	if err != nil || current.ReservationMicros != g.ReservationMicros {
		t.Fatalf("stale request reallocated: %+v %v", current, err)
	}
	// A final metered receipt releases only unspent funds, not observed costs.
	start := time.Unix(1800000000, 0)
	charge, _ := jobspend.Charge(g.HourlyRateMicros, 850*time.Second)
	r := &jobspend.Receipt{Grant: *g, Outcome: jobspend.ReceiptMetered, StartedUnixNano: start.UnixNano(), EndedUnixNano: start.Add(850 * time.Second).UnixNano(), Micros: charge}
	if err := RecordJobRentalReceipt(database, job, first, r); err != nil {
		t.Fatal(err)
	}
	if err := RecordJobRentalReceipt(database, job, first, r); err != nil {
		t.Fatal("exact replay", err)
	}
	next := jobSpendAttempt(t, database, job, launch, 3)
	if err := BeginJobRentalAdmission(database, job, next); err != nil {
		t.Fatal(err)
	}
	if err := CheckJobRentalSpend(database, job, g.HourlyRateMicros); err != nil {
		t.Fatal(err)
	}
	if _, err := AuthorizeJobRentalSpend(database, job, next, 0); err != nil {
		t.Fatal("unused funds not released", err)
	}
}
func TestJobSpendConcurrentRenewalReplayAndForgery(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	job, attempt, _ := jobSpendFixture(t, database)
	if err := BeginJobRentalAdmission(database, job, attempt); err != nil {
		t.Fatal(err)
	}
	g, err := AuthorizeJobRentalSpend(database, job, attempt, 0)
	if err != nil {
		t.Fatal(err)
	}
	req := spendRequest(t, g, 1)
	var wg sync.WaitGroup
	out := make(chan *jobspend.Grant, 8)
	fail := make(chan error, 8)
	for range 8 {
		wg.Add(1)
		go func() { defer wg.Done(); v, e := RenewJobRentalSpend(database, req); out <- v; fail <- e }()
	}
	wg.Wait()
	close(out)
	close(fail)
	for e := range fail {
		if e != nil {
			t.Fatal(e)
		}
	}
	for v := range out {
		if v.Generation != 2 {
			t.Fatalf("replay minted twice: %+v", v)
		}
	}
	rogue := *req
	rogue.Grant.Generation = 3
	if _, err := RenewJobRentalSpend(database, &rogue); err == nil {
		t.Fatal("forged future generation")
	}
	rogue = *req
	rogue.Grant.HourlyRateMicros++
	if _, err := RenewJobRentalSpend(database, &rogue); err == nil {
		t.Fatal("foreign rate accepted")
	}
	rogue = *req
	rogue.StartedUnixNano++
	if _, err := RenewJobRentalSpend(database, &rogue); err == nil {
		t.Fatal("altered meter start accepted")
	}
	rogue = *req
	rogue.Micros++
	if _, err := RenewJobRentalSpend(database, &rogue); err == nil {
		t.Fatal("dishonest charge accepted")
	}
}
func TestJobSpendAdmissionUnknownVersusNoAllocation(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	job, first, launch := jobSpendFixture(t, database)
	if err := CloseJobRentalAdmissionNeverOffered(database, job, first); err == nil {
		t.Fatal("missing admission was treated as no start")
	}
	if err := BeginJobRentalAdmission(database, job, first); err != nil {
		t.Fatal(err)
	}
	if err := BeginJobRentalAdmission(database, job, first); err != nil {
		t.Fatal("same ID claim", err)
	}
	if err := CloseJobRentalAdmissionNoAllocation(database, job, first); err == nil {
		t.Fatal("missing provider journal was treated as no allocation")
	}
	if err := CloseJobRentalAdmissionNeverOffered(database, job, first); err != nil {
		t.Fatal(err)
	}
	if err := BeginJobRentalAdmission(database, job, first); err == nil {
		t.Fatal("closed attempt reclaimed")
	}
	second := jobSpendAttempt(t, database, job, launch, 2)
	if err := BeginJobRentalAdmission(database, job, second); err != nil {
		t.Fatal(err)
	}
	create, err := ReserveRentalCreateAttempt(database, &RentalCreateAttempt{LaunchID: launch, ReservationKey: "admission-positive", Provider: "vastai", Label: "admission-positive"})
	if err != nil {
		t.Fatal(err)
	}
	if err = ReleaseRentalAttemptNoAllocation(database, create, "provider confirmed no allocation"); err != nil {
		t.Fatal(err)
	}
	if _, err = database.Exec(`UPDATE launches SET provider_instance_id='' WHERE id=?`, launch); err != nil {
		t.Fatal(err)
	}
	if err = CloseJobRentalAdmissionNoAllocation(database, job, second); err != nil {
		t.Fatal(err)
	}
}
func TestJobSpendHistoricalTargetAndReadOnlyPreflight(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	job, first, launch := jobSpendFixture(t, database)
	if _, err := database.Exec(`UPDATE job_attempts SET status='completed',end_time=?,exit_code=0,cost=0.21 WHERE id=?`, time.Now().Unix(), first); err != nil {
		t.Fatal(err)
	}
	next := jobSpendAttempt(t, database, job, launch, 2)
	if err := BeginJobRentalAdmission(database, job, next); err != nil {
		t.Fatal(err)
	}
	if err := CheckJobRentalSpend(database, job, 3_600_000); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := database.QueryRow(`SELECT count(*) FROM job_rental_accounting WHERE grant_json IS NOT NULL`).Scan(&n); err != nil || n != 0 {
		t.Fatalf("preflight minted a grant: %d %v", n, err)
	}
	g, err := AuthorizeJobRentalSpend(database, job, next, 0)
	if err != nil || g.PriorMicros != 210_000 {
		t.Fatalf("prior cost erased: %+v %v", g, err)
	}
	third := jobSpendAttempt(t, database, job, launch, 3)
	if _, err := database.Exec(`UPDATE job_attempts SET status='failed',end_time=? WHERE id=?`, time.Now().Unix(), third); err != nil {
		t.Fatal(err)
	}
	if err := CheckJobRentalSpend(database, job, 3_600_000); err == nil {
		t.Fatal("unknown historical attempt free in read-only preflight")
	}
}
func TestJobSpendUncappedNoNewEscrow(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	job, attempt, _ := jobSpendFixture(t, database)
	if err := SetJobCLIResourceOverrides(database, job, &CLIResourceOverrides{}); err != nil {
		t.Fatal(err)
	}
	if err := CheckJobRentalSpend(database, job, 0); err != nil {
		t.Fatal(err)
	}
	if err := BeginJobRentalAdmission(database, job, attempt); err != nil {
		t.Fatal(err)
	}
	g, err := AuthorizeJobRentalSpend(database, job, attempt, 0)
	if err != nil || g != nil {
		t.Fatalf("uncapped job restricted by new escrow: %+v %v", g, err)
	}
	var count int
	database.QueryRow(`SELECT COUNT(*) FROM job_rental_accounting WHERE attempt_id=?`, attempt).Scan(&count)
	if count != 0 {
		t.Fatal("uncapped job acquired restrictive admission")
	}
}
func TestJobSpendReceiptOldGenerationAndObservation(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	job, attempt, _ := jobSpendFixture(t, database)
	if err := BeginJobRentalAdmission(database, job, attempt); err != nil {
		t.Fatal(err)
	}
	initial, err := AuthorizeJobRentalSpend(database, job, attempt, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := MarkJobRentalAdmissionOffered(database, job, attempt); err != nil {
		t.Fatal(err)
	}
	if _, err = RenewJobRentalSpend(database, spendRequest(t, initial, 1)); err != nil {
		t.Fatal(err)
	}
	start := time.Unix(1800000000, 0)
	v, _ := jobspend.Charge(initial.HourlyRateMicros, time.Second)
	old := &jobspend.Receipt{Grant: *initial, Outcome: jobspend.ReceiptMetered, StartedUnixNano: start.UnixNano(), EndedUnixNano: start.Add(time.Second).UnixNano(), Micros: v}
	if err := RecordJobRentalReceipt(database, job, attempt, old); err != nil {
		t.Fatal("old exact final authority", err)
	}
	zero := &jobspend.Receipt{Grant: *initial, Outcome: jobspend.ReceiptNeverStarted}
	if err := RecordJobRentalReceipt(database, job, attempt, zero); err == nil {
		t.Fatal("metered finality converted to zero")
	}
	if _, err := RenewJobRentalSpend(database, spendRequest(t, initial, 1)); err == nil {
		t.Fatal("finality renewed")
	}
	var saved string
	if err := database.QueryRow(`SELECT receipt_json FROM job_rental_accounting WHERE attempt_id=?`, attempt).Scan(&saved); err != nil {
		t.Fatal(err)
	}
	var actual jobspend.Receipt
	if err := json.Unmarshal([]byte(saved), &actual); err != nil || actual.Micros != v {
		t.Fatalf("finality changed: %+v %v", actual, err)
	}
}
