package db

import (
	"database/sql"
	"testing"
)

func TestJobRentalAdmissionPreservesSQLFailureIdentity(t *testing.T) {
	for _, operation := range []struct {
		name string
		run  func(*sql.DB, int64, int64) error
	}{
		{"authorize", func(database *sql.DB, job, attempt int64) error {
			_, err := AuthorizeJobRentalSpend(database, job, attempt, 0)
			return err
		}},
		{"offer", MarkJobRentalAdmissionOffered},
		{"close", CloseJobRentalAdmissionNeverOffered},
	} {
		for _, fault := range []string{"healthy", "missing-generation", "unreadable-history"} {
			t.Run(operation.name+"/"+fault, func(t *testing.T) {
				database := SetupTestDBWithOpen(t)
				job, attempt, _ := jobSpendFixture(t, database)
				if err := BeginJobRentalAdmission(database, job, attempt); err != nil {
					t.Fatal(err)
				}
				if _, err := AuthorizeJobRentalSpend(database, job, attempt, 0); err != nil {
					t.Fatal(err)
				}
				var authority string
				if err := database.QueryRow(`SELECT grant_json FROM job_rental_accounting WHERE attempt_id=?`, attempt).Scan(&authority); err != nil {
					t.Fatal(err)
				}
				switch fault {
				case "missing-generation":
					if _, err := database.Exec(`DELETE FROM job_rental_grant_history WHERE attempt_id=?`, attempt); err != nil {
						t.Fatal(err)
					}
				case "unreadable-history":
					if _, err := database.Exec(`DROP TABLE job_rental_grant_history`); err != nil {
						t.Fatal(err)
					}
				}
				err := operation.run(database, job, attempt)
				_, policy := JobRentalSpendRefusalReason(err)
				if fault == "healthy" {
					if err != nil {
						t.Fatal("positive admission control:", err)
					}
				} else if err == nil || policy != (fault == "missing-generation") {
					t.Fatalf("fault=%s policy=%v err=%v", fault, policy, err)
				}
				var settled bool
				var admission, retained string
				if err := database.QueryRow(`SELECT settled,admission_state,grant_json FROM job_rental_accounting WHERE attempt_id=?`, attempt).Scan(&settled, &admission, &retained); err != nil {
					t.Fatal(err)
				}
				wantSettled := fault == "healthy" && operation.name == "close"
				wantAdmission := "unoffered"
				if fault == "healthy" && operation.name == "offer" {
					wantAdmission = "offered"
				}
				if settled != wantSettled || admission != wantAdmission || retained != authority {
					t.Fatalf("funding custody changed incorrectly: settled=%v admission=%s retained=%s", settled, admission, retained)
				}
			})
		}
	}
}

func TestJobRentalOfferWithoutFundingIsPolicyHold(t *testing.T) {
	database := SetupTestDBWithOpen(t)
	job, attempt, _ := jobSpendFixture(t, database)
	if err := BeginJobRentalAdmission(database, job, attempt); err != nil {
		t.Fatal(err)
	}
	err := MarkJobRentalAdmissionOffered(database, job, attempt)
	if _, policy := JobRentalSpendRefusalReason(err); !policy {
		t.Fatalf("unfunded admission was not a monetary hold: %v", err)
	}
	var admission string
	var settled bool
	if err := database.QueryRow(`SELECT admission_state,settled FROM job_rental_accounting WHERE attempt_id=?`, attempt).Scan(&admission, &settled); err != nil {
		t.Fatal(err)
	}
	if admission != "unoffered" || settled {
		t.Fatalf("unfunded offer changed custody: state=%s settled=%v", admission, settled)
	}
}
