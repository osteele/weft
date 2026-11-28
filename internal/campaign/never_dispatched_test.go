package campaign

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// A launch left launching with no provider ID ends only on positive evidence
// that its create was never dispatched; any missing or unknown piece of that
// evidence keeps it waiting.
func TestReconcileActionSettlesOnlyNeverDispatchedLaunchesWithoutProviderID(t *testing.T) {
	for _, tc := range []struct {
		name        string
		journalAge  time.Duration
		launchAge   time.Duration
		attempt     bool
		inventory   []cloud.Instance
		listErr     error
		wantSettled bool
	}{
		{name: "never dispatched", journalAge: 48 * time.Hour, launchAge: 2 * time.Hour, wantSettled: true},
		{name: "other launches listed", journalAge: 48 * time.Hour, launchAge: 2 * time.Hour,
			inventory: []cloud.Instance{{ProviderID: "7", Label: "weft/i999999"}}, wantSettled: true},
		{name: "create attempt recorded", journalAge: 48 * time.Hour, launchAge: 2 * time.Hour, attempt: true},
		{name: "predates journal", journalAge: time.Hour, launchAge: 2 * time.Hour},
		{name: "too recent", journalAge: 48 * time.Hour, launchAge: 10 * time.Minute},
		{name: "provider lists the launch", journalAge: 48 * time.Hour, launchAge: 2 * time.Hour, inventory: []cloud.Instance{{ProviderID: "9"}}},
		{name: "inventory unavailable", journalAge: 48 * time.Hour, launchAge: 2 * time.Hour, listErr: errors.New("provider timeout")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := setupTestDB(t)
			now := time.Now().UTC()
			if _, err := database.Exec(`UPDATE goose_db_version SET tstamp = ? WHERE version_id = 84`,
				now.Add(-tc.journalAge).Format("2006-01-02 15:04:05")); err != nil {
				t.Fatal(err)
			}
			launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusLaunching, Provider: "vastai", GPUSpec: "RTX 3060"})
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE launches SET created_at = ? WHERE id = ?`, now.Add(-tc.launchAge).Unix(), launchID); err != nil {
				t.Fatal(err)
			}
			if tc.attempt {
				if _, err := db.ReserveRentalCreateAttempt(database, &db.RentalCreateAttempt{
					LaunchID: launchID, ReservationKey: "dispatched", Label: launchProviderLabel(launchID) + "-adispatched",
					Provider: "vastai", HourlyRateMicros: 100_000, CreatedAt: now.Add(-tc.launchAge),
				}); err != nil {
					t.Fatal(err)
				}
			}
			inventory := tc.inventory
			for i := range inventory {
				if inventory[i].Label == "" {
					inventory[i].Label = launchProviderLabel(launchID)
				}
			}
			destroyed := false
			client := &cloud.MockClient{
				ProviderVal:          cloud.ProviderVastai,
				ListAllInstancesFunc: func() ([]cloud.Instance, error) { return inventory, tc.listErr },
				DestroyInstanceFunc:  func(string) error { destroyed = true; return nil },
			}
			launch, err := db.GetLaunch(database, launchID)
			if err != nil {
				t.Fatal(err)
			}
			reconciled, terminated := executeReconcileAction(context.Background(), database, client, nil, launch, InstanceAction{
				Kind:              ActionRunningStalled,
				TerminalStatus:    db.LaunchStatusFailed,
				TerminationReason: db.TerminationReasonInfraFailure,
				DestroyProvider:   true,
				ResetJobs:         true,
				AttemptOutcome:    db.AttemptOutcomeOrphaned,
			})
			if destroyed {
				t.Fatal("a launch with no provider ID reached a destroy call")
			}
			launch, err = db.GetLaunch(database, launchID)
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantSettled {
				if !reconciled || !terminated || launch.Status != db.LaunchStatusFailed {
					t.Fatalf("never-dispatched launch: ExecuteAction = (%v, %v), status %q; want settled failed", reconciled, terminated, launch.Status)
				}
				return
			}
			if reconciled || terminated || launch.Status != db.LaunchStatusLaunching {
				t.Fatalf("ExecuteAction = (%v, %v), status %q; want the launch kept launching without positive never-dispatched evidence", reconciled, terminated, launch.Status)
			}
		})
	}
}
