package orchestration

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
)

// The source refresh reads the runner over the network and records its
// acknowledgment with the clock at the end of that read. Arming must judge
// freshness with a clock taken after the refresh, not before it.
func TestAutomaticMoveArmsWhenTheSourceRefreshOutlastsASecond(t *testing.T) {
	f := newAutomaticMoveFixture(t)
	refreshed := false
	deps := f.deps()
	refresh := deps.RefreshSourceAdmission
	deps.RefreshSourceAdmission = func(ctx context.Context, database *sql.DB, host string, timeout time.Duration) error {
		err := refresh(ctx, database, host, timeout)
		refreshed = true
		return err
	}
	// Until the refresh returns, the controller's clock lags the machine's by
	// seconds, as when the read itself took that long.
	deps.Now = func() time.Time {
		if refreshed {
			return time.Now().Add(time.Second)
		}
		return time.Now().Add(-3 * time.Second)
	}

	report, err := RelocateCordonedPoolJobs(context.Background(), deps, nil, nil, nil)
	if err != nil || report.Opened != 1 {
		t.Fatalf("opening pass = %+v, %v", report, err)
	}
	intent, err := db.GetOpenMoveIntent(f.database, f.job.ID)
	if err != nil || intent == nil {
		t.Fatalf("open intent = %+v, %v", intent, err)
	}
	f.receivers.targetRun, f.receivers.intentID = f.handoff(intent.ID).TargetRunID, intent.ID
	f.receivers.deliver()

	if _, err := RelocateCordonedPoolJobs(context.Background(), deps, nil, nil, nil); err != nil {
		t.Fatalf("arming pass: %v", err)
	}
	if phase := f.handoff(intent.ID).Phase; phase != db.AutomaticMovePhaseRetirementArmed {
		t.Fatalf("phase = %s, want retirement_armed: the ledger judged the refreshed acknowledgment stale", phase)
	}
}
