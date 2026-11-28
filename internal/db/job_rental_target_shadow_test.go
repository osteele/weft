package db

import (
	"database/sql"
	"testing"
	"time"
)

func TestJobSpendTargetRentalCountsWhenLaunchShadowIsNull(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	job, prior, launch := jobSpendFixture(t, database)
	if err := EnsureRentalExecutionTarget(database, launch); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET target_id=(SELECT id FROM execution_targets WHERE kind='rental_instance' AND launch_id=?),status='completed',end_time=?,exit_code=0,cost=0.21 WHERE id=?`, launch, time.Now().Unix(), prior); err != nil {
		t.Fatal(err)
	}
	// Updating the nullable shadow alone does not fire the target_id mirror.
	// The schema preserves the rental target as positive allocation evidence.
	if _, err := database.Exec(`UPDATE job_attempts SET launch_id=NULL WHERE id=?`, prior); err != nil {
		t.Fatal(err)
	}
	var shadow, target sql.NullInt64
	if err := database.QueryRow(`SELECT launch_id,target_id FROM job_attempts WHERE id=?`, prior).Scan(&shadow, &target); err != nil || shadow.Valid || !target.Valid {
		t.Fatalf("target-only fixture was normalized away: shadow=%+v target=%+v %v", shadow, target, err)
	}
	next := jobSpendAttempt(t, database, job, launch, 2)
	if err := BeginJobRentalAdmission(database, job, next); err != nil {
		t.Fatal(err)
	}
	grant, err := AuthorizeJobRentalSpend(database, job, next, 0)
	if err != nil || grant == nil || grant.PriorMicros != 210_000 {
		t.Fatalf("positive rental target lost cumulative charge: %+v %v", grant, err)
	}
}
