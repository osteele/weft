package terminal

import (
	"context"
	"testing"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/orchestration"
)

func TestNeedsObservationSurvivesAttemptDrilldown(t *testing.T) {
	database := db.SetupTestDB(t)
	snapshot, err := orchestration.ReadWakeSnapshot(t.Context(), database)
	if err != nil {
		t.Fatal(err)
	}
	list := listTUIModel{ctx: t.Context(), database: database, autoLastPassAt: time.Now(), autoWakeSnapshot: snapshot}
	if list.shouldRunAutoPilotPass() {
		t.Fatal("quiet unchanged list unexpectedly replans")
	}
	router := watchRouterModel{active: routerLoadingModel{message: "Attempts"}, attemptsPrev: list}
	// Publication readiness can change without a SQLite write while the user
	// inspects attempts. Returning to jobs must not wait for the quiet backstop.
	next, _ := router.Update(listNeedsObservedMsg{})
	next, _ = next.(watchRouterModel).Update(switchBackFromAttemptsMsg{})
	resumed := next.(watchRouterModel).active.(listTUIModel)
	if !resumed.shouldRunAutoPilotPass() {
		t.Fatal("publication wake was lost while inspecting attempts")
	}
}

func TestNeedsListenerStopsWhenProgramClosesObserver(t *testing.T) {
	observer := campaign.NewNeedsObserver(context.Background(), campaign.NeedsObserverOptions{})
	t.Cleanup(observer.Close)
	router := watchRouterModel{needs: observer}
	done := make(chan struct{})
	go func() {
		defer close(done)
		if msg := router.waitForNeedsObservation()(); msg != nil {
			t.Errorf("closed observer emitted a readiness event: %T", msg)
		}
	}()
	observer.Close()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("program shutdown left its readiness listener blocked")
	}
}
