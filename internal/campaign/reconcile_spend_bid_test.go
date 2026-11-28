package campaign

import (
	"context"
	"database/sql"
	"testing"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// Exercise the provider-facing bid path with a real open accounting grant,
// rather than treating mere presence of a grant as a job-spend ceiling.
func TestPausedBidRecoveryWithJobAccounting(t *testing.T) {
	for _, tc := range []struct {
		name, observation string
		capped            bool
		wantRaise         bool
	}{
		{"ordinary uncapped job", "open", false, true},
		{"funded capped job", "open", true, false},
		{"missing grant", "null", true, false},
		{"malformed grant", "malformed", true, false},
		{"incomplete grant", "incomplete", true, false},
		{"unreadable accounting", "failed-read", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			defer database.Close()
			jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "echo recover", "recover", "")
			if err != nil {
				t.Fatal(err)
			}
			if tc.capped {
				capCents := 100
				if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxSpendCents: &capCents}); err != nil {
					t.Fatal(err)
				}
			}
			bid, target := 14, 20
			launchID, err := db.CreateLaunch(database, &db.Launch{
				Status: db.LaunchStatusRunning, Provider: "vastai", CostPerHourCents: bid,
				InstanceType: cloud.InstanceTypeInterruptible, MaxBidPriceCents: &bid, OnDemandRefCents: &target,
			})
			if err != nil {
				t.Fatal(err)
			}
			const providerID = "paused-accounting-rental"
			if err := db.SetLaunchProviderID(database, launchID, providerID); err != nil {
				t.Fatal(err)
			}
			attemptID, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusQueued)
			if err != nil {
				t.Fatal(err)
			}
			if tc.capped {
				if err := db.BeginJobRentalAdmission(database, jobID, attemptID); err != nil {
					t.Fatal(err)
				}
			}
			grant, err := db.AuthorizeJobRentalSpend(database, jobID, attemptID, 0)
			if err != nil || (grant != nil) != tc.capped {
				t.Fatalf("unexpected accounting authorization: grant=%+v err=%v", grant, err)
			}
			switch tc.observation {
			case "null":
				_, err = database.Exec(`UPDATE job_rental_accounting SET grant_json=NULL WHERE attempt_id=?`, attemptID)
			case "malformed":
				_, err = database.Exec(`UPDATE job_rental_accounting SET grant_json='not-json' WHERE attempt_id=?`, attemptID)
			case "incomplete":
				_, err = database.Exec(`UPDATE job_rental_accounting SET grant_json='{}' WHERE attempt_id=?`, attemptID)
			case "failed-read":
				_, err = database.Exec(`DROP TABLE job_rental_accounting`)
			}
			if err != nil {
				t.Fatal(err)
			}
			calls := 0
			client := &cloud.MockClient{ProviderVal: cloud.ProviderVastai, ChangeBidFunc: func(id string, price float64) error {
				calls++
				if id != providerID || price != .20 {
					t.Fatalf("ChangeBid(%q, %v), want owned rental at $0.20", id, price)
				}
				return nil
			}}
			launch, err := db.GetLaunch(database, launchID)
			if err != nil {
				t.Fatal(err)
			}
			raised := maybeRaiseInterruptibleBid(context.Background(), database, client, launch, &cloud.Instance{ProviderID: providerID, Status: cloud.ProviderStatusStopped})
			wantCalls := 0
			if tc.wantRaise {
				wantCalls = 1
			}
			if raised != tc.wantRaise || calls != wantCalls {
				t.Fatalf("paused bid raised=%v provider calls=%d, want raised=%v calls=%d", raised, calls, tc.wantRaise, wantCalls)
			}
			var stored sql.NullInt64
			if err := database.QueryRow(`SELECT max_bid_price_cents FROM launches WHERE id=?`, launchID).Scan(&stored); err != nil {
				t.Fatal(err)
			}
			wantBid := int64(bid)
			if tc.wantRaise {
				wantBid = int64(target)
			}
			if !stored.Valid || stored.Int64 != wantBid {
				t.Fatalf("persisted bid = %v, want %d", stored, wantBid)
			}
		})
	}
}
