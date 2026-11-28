package campaign

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
)

// neverDispatchedMinAge is how long a launch must have existed before missing
// create evidence counts as a create that never happened. A live launcher
// reserves its create attempt moments after marking the launch launching; an
// hour leaves no plausible in-flight reservation.
const neverDispatchedMinAge = time.Hour

// neverDispatchedEvidence reports whether a launch with no recorded provider
// instance ID was never sent to its provider, so it can reach a terminal
// status without a destroy call. Every provider create since the create-attempt
// journal reserves its row before dispatch, so it requires positive evidence on
// each axis and returns the reason when any is missing or unknown:
//
//   - the launch was created after the journal existed, at least
//     neverDispatchedMinAge ago, and has no create-attempt rows;
//   - nothing executed on or was accepted by the launch;
//   - a complete provider inventory, read through this launch's provider
//     client, holds no instance labeled for the launch.
func neverDispatchedEvidence(ctx context.Context, database *sql.DB, client cloud.Client, ci *db.Launch, now time.Time) (string, bool) {
	if ci == nil || ci.EffectiveProviderID() != "" {
		return "launch binds a provider instance", false
	}
	created := time.Unix(ci.CreatedAt, 0)
	if ci.CreatedAt <= 0 || now.Sub(created) < neverDispatchedMinAge {
		return "launch is too recent to rule out an in-flight create", false
	}
	journalSince, ok, err := db.RentalCreateJournalSince(ctx, database)
	if err != nil {
		return fmt.Sprintf("create-attempt journal start unknown: %v", err), false
	}
	if !ok || !created.After(journalSince) {
		return "launch predates the create-attempt journal, so missing attempts prove nothing", false
	}
	attempts, err := db.ListRentalCreateAttempts(database, db.RentalCreateAttemptFilter{LaunchID: ci.ID})
	if err != nil {
		return fmt.Sprintf("create attempts unknown: %v", err), false
	}
	if len(attempts) > 0 {
		return fmt.Sprintf("launch has %d create attempt(s); failed-create custody governs it", len(attempts)), false
	}
	executed, err := db.FailedCreateExecutionEvidence(ctx, database, ci)
	if err != nil {
		return fmt.Sprintf("execution evidence unknown: %v", err), false
	}
	if executed {
		return "launch has execution or destination-acceptance evidence", false
	}
	if client == nil || string(client.Provider()) != ci.Provider {
		return "no client for the launch's provider to confirm absence", false
	}
	inventory, err := listInstancesForOrphanSweep(ctx, client)
	if err != nil {
		return fmt.Sprintf("provider inventory unavailable: %v", err), false
	}
	for _, inst := range inventory {
		if id, ok := extractLaunchID(inst.Label); ok && id == ci.ID {
			return fmt.Sprintf("provider lists instance %s labeled %q for this launch", inst.ProviderID, inst.Label), false
		}
	}
	return fmt.Sprintf("never dispatched: no create attempt since the journal began at %s, no execution evidence, and %s lists no instance labeled %s",
		journalSince.UTC().Format(time.RFC3339), ci.Provider, launchProviderLabel(ci.ID)), true
}
