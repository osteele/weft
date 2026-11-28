package db

import (
	"database/sql"
	"errors"
	"testing"
	"time"
)

// The actual rental-claim writer closes the unassigned queue slot and creates
// the target-bound physical attempt in one transaction, before any dispatch.
func administrativeRentalClaimFixture(t *testing.T) (*sql.DB, int64, int64, int64) {
	t.Helper()
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "", t.TempDir(), "echo controlled", "administrative queue slot")
	if err != nil {
		t.Fatal(err)
	}
	slotID, err := CreateAttempt(database, jobID, "", nil, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	queued, err := GetJobByID(database, jobID)
	if err != nil || queued == nil || queued.LatestRunID == nil || *queued.LatestRunID != slotID {
		t.Fatalf("queue fixture: %+v %v", queued, err)
	}
	launchID := insertRetrySourceLaunchRow(t, database)
	if err := ClaimJobForLaunch(database, jobID, launchID); err != nil {
		t.Fatal(err)
	}
	claimed, err := GetJobByID(database, jobID)
	if err != nil || claimed == nil || claimed.LatestRunID == nil || *claimed.LatestRunID == slotID {
		t.Fatalf("physical claim: %+v %v", claimed, err)
	}
	runID := *claimed.LatestRunID
	if _, err := RecordAttemptCompletionWithTransition(database, jobID, runID, 1, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	observed, err := ObserveRetrySourceBorrower(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if observed.Job.EffectiveStatus() != StatusFailed {
		t.Fatalf("fixture status %q, want failed", observed.Job.EffectiveStatus())
	}
	if len(observed.Custody.Attempts) != 2 || observed.Custody.Attempts[0].ID != runID || observed.Custody.Attempts[1].ID != slotID {
		t.Fatalf("fixture attempt chain: %+v", observed.Custody.Attempts)
	}
	if !observed.Custody.Attempts[0].DecisivelyClosed() || observed.Custody.Attempts[1].DecisivelyClosed() {
		t.Fatalf("fixture conflates physical completion and administrative closure: %+v", observed.Custody.Attempts)
	}
	return database, jobID, slotID, runID
}

func TestRetrySourceAdministrativeRentalClaimSlot(t *testing.T) {
	database, jobID, _, _ := administrativeRentalClaimFixture(t)
	borrower, err := ObserveRetrySourceBorrower(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := borrower.ValidateDonorSourceRetryEligibility(); err != nil {
		t.Fatalf("native claim-superseded slot refused: %v", err)
	}
	tx, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := CheckRetrySourceCustodyTx(tx, borrower.Custody); err != nil {
		t.Fatalf("unchanged custody refused: %v", err)
	}
}

func TestRetrySourceAdministrativeSlotRetainsPhysicalUncertainty(t *testing.T) {
	cases := []struct {
		name, query string
		value       any
	}{
		{"inventory host", `UPDATE job_attempts SET host = ? WHERE id = ?`, "host-alpha"},
		{"published queue work", `UPDATE job_attempts SET last_synced_status = ? WHERE id = ?`, StatusQueued},
		{"pending delivery", `UPDATE job_attempts SET pending_status = ? WHERE id = ?`, StatusQueued},
		{"execution session", `UPDATE job_attempts SET session_name = ? WHERE id = ?`, "owned-session"},
		{"observed start", `UPDATE job_attempts SET start_time = ? WHERE id = ?`, int64(1)},
		{"external backend", `UPDATE job_attempts SET backend = ? WHERE id = ?`, "external-executor"},
		{"bookkeeping cancel", `UPDATE job_attempts SET status = ? WHERE id = ?`, StatusCanceled},
		{"unpaired close", `UPDATE job_attempts SET end_time = ? WHERE id = ?`, int64(1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database, jobID, slotID, _ := administrativeRentalClaimFixture(t)
			if _, err := database.Exec(tc.query, tc.value, slotID); err != nil {
				t.Fatal(err)
			}
			borrower, err := ObserveRetrySourceBorrower(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if err := borrower.ValidateDonorSourceRetryEligibility(); err == nil {
				t.Fatal("uncertain prior physical custody admitted")
			}
		})
	}
}

func TestRetrySourceAdministrativeSlotRejectsPhysicalAllocation(t *testing.T) {
	for _, query := range []string{
		`UPDATE job_attempts SET launch_id = (SELECT launch_id FROM job_attempts WHERE id = ?) WHERE id = ?`,
		`UPDATE job_attempts SET target_id = (SELECT target_id FROM job_attempts WHERE id = ?) WHERE id = ?`,
	} {
		database, jobID, slotID, runID := administrativeRentalClaimFixture(t)
		if _, err := database.Exec(query, runID, slotID); err != nil {
			t.Fatal(err)
		}
		borrower, err := ObserveRetrySourceBorrower(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		if err := borrower.ValidateDonorSourceRetryEligibility(); err == nil {
			t.Fatalf("physical allocation mistaken for an administrative slot: %s", query)
		}
	}
}

func TestRetrySourceAdministrativeSlotRequiresBoundRentalSuccessor(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "", t.TempDir(), "echo controlled", "unassigned chain")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CreateAttempt(database, jobID, "", nil, StatusQueued); err != nil {
		t.Fatal(err)
	}
	runID, err := CreateAttempt(database, jobID, "", nil, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := RecordAttemptCompletionWithTransition(database, jobID, runID, 1, 0, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	borrower, err := ObserveRetrySourceBorrower(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if borrower.Job.EffectiveStatus() != StatusFailed {
		t.Fatalf("fixture status = %q", borrower.Job.EffectiveStatus())
	}
	if err := borrower.ValidateDonorSourceRetryEligibility(); err == nil {
		t.Fatal("mere adjacent bookkeeping timestamps accepted without a physical rental claim")
	}
}

func TestRetrySourceAdministrativeClaimEvidenceIsCASBound(t *testing.T) {
	database, jobID, _, runID := administrativeRentalClaimFixture(t)
	borrower, err := ObserveRetrySourceBorrower(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := borrower.ValidateDonorSourceRetryEligibility(); err != nil {
		t.Fatal(err)
	}
	// Invalidate only the relational claim evidence; the attempt's ordinary
	// custody fields and the logical job remain unchanged.
	if _, err := database.Exec(`UPDATE job_attempts SET predecessor_attempt_id = NULL WHERE id = ?`, runID); err != nil {
		t.Fatal(err)
	}
	changed, err := ObserveRetrySourceBorrower(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if err := changed.ValidateDonorSourceRetryEligibility(); err == nil {
		t.Fatal("missing native predecessor claim admitted")
	}
	tx, err := database.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if err := CheckRetrySourceCustodyTx(tx, borrower.Custody); !errors.Is(err, ErrRetrySourceCustodyChanged) {
		t.Fatalf("changed claim evidence did not fence commit: %v", err)
	}
}
