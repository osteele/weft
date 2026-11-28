package db

import (
	"testing"
	"time"

	"github.com/osteele/weft/internal/jobspend"
)

func TestJobSpendPhysicalOverrunRecordsActualWithoutMintingCredit(t *testing.T) {
	for _, seconds := range []int64{121, 1201} {
		t.Run(time.Duration(seconds*time.Second.Nanoseconds()).String(), func(t *testing.T) {
			database := SetupTestDBWithOpen(t)
			job, attempt, _ := jobSpendFixture(t, database)
			if err := BeginJobRentalAdmission(database, job, attempt); err != nil {
				t.Fatal(err)
			}
			grant, err := AuthorizeJobRentalSpend(database, job, attempt, 0)
			if err != nil {
				t.Fatal(err)
			}
			if err := MarkJobRentalAdmissionOffered(database, job, attempt); err != nil {
				t.Fatal(err)
			}
			started := time.Unix(1800000000, 0)
			elapsed := time.Duration(seconds) * time.Second
			actual, err := jobspend.Charge(grant.HourlyRateMicros, elapsed)
			if err != nil || actual <= grant.ReservationMicros {
				t.Fatalf("fixture does not exceed funded time: %d %+v %v", actual, grant, err)
			}
			receipt := &jobspend.Receipt{Grant: *grant, Outcome: jobspend.ReceiptMetered, StartedUnixNano: started.UnixNano(), EndedUnixNano: started.Add(elapsed).UnixNano(), Micros: actual}
			if err := RecordJobRentalReceipt(database, job, attempt, receipt); err != nil {
				t.Fatal("physical finality must retain the actual stop overrun:", err)
			}
			charge, known, recorded, err := JobRentalCharge(database, attempt)
			if err != nil || !known || !recorded || charge != actual {
				t.Fatalf("actual charge lost: %d known=%v recorded=%v err=%v", charge, known, recorded, err)
			}
			err = CheckJobRentalSpend(database, job, grant.HourlyRateMicros)
			if actual >= *grant.CapMicros {
				if _, policy := JobRentalSpendRefusalReason(err); !policy {
					t.Fatalf("actual over-cap cost did not withhold new funding: %v", err)
				}
			} else if err != nil {
				t.Fatal("recording an overrun must not erase remaining logical credit:", err)
			}
		})
	}
}
