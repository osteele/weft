package db

import (
	"testing"
	"time"
)

func TestJobSpendTargetOnlyPaidHistoryAndUnknownCreate(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	job, original, launch := jobSpendFixture(t, database)
	if err := BeginJobRentalAdmission(database, job, original); err != nil {
		t.Fatal(err)
	}
	if err := CloseJobRentalAdmissionNeverOffered(database, job, original); err != nil {
		t.Fatal(err)
	}
	// CreateAttempt binds both an immutable rental target and its launch. Old
	// target-only attempts retained the target while their launch_id was NULL.
	first, err := CreateAttempt(database, job, "", &launch, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = database.Exec(`UPDATE job_attempts SET launch_id=NULL,status='completed',end_time=?,exit_code=0,cost=0.21 WHERE id=?`, time.Now().Unix(), first); err != nil {
		t.Fatal(err)
	}
	next, err := CreateAttempt(database, job, "", &launch, StatusQueued)
	if err != nil {
		t.Fatal(err)
	}
	if err = BeginJobRentalAdmission(database, job, next); err != nil {
		t.Fatal(err)
	}
	grant, err := AuthorizeJobRentalSpend(database, job, next, 0)
	if err != nil || grant.PriorMicros != 210_000 {
		t.Fatalf("target-only charge forgotten: %+v %v", grant, err)
	}
}
