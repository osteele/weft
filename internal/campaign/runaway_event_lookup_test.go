package campaign

import (
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestLatestRunawayEventByIDFindsGlobalBeyondScopedPage(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayTripped,
		OccurredAt: 100,
		Detail:     "project=<all>; global trip",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`
		WITH RECURSIVE numbers(n) AS (
			SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < 501
		)
		INSERT INTO lifecycle_events(occurred_at, event_kind, detail)
		SELECT 200 + n, ?, 'project=other; scoped trip' FROM numbers`, db.EventRelaunchRunawayTripped); err != nil {
		t.Fatal(err)
	}
	event, err := latestRunawayEventByID(database, db.EventRelaunchRunawayTripped, true)
	if err != nil {
		t.Fatal(err)
	}
	if event == nil || event.Detail != "project=<all>; global trip" {
		t.Fatalf("global trip hidden behind scoped history: got %+v", event)
	}
}

func TestLatestRunawayEventByIDUsesInsertionOrderAcrossImportedTimes(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayResumed,
		OccurredAt: 100,
		Detail:     "project=<all>; latest inserted reset",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`
		WITH RECURSIVE numbers(n) AS (
			SELECT 1 UNION ALL SELECT n + 1 FROM numbers WHERE n < 501
		)
		INSERT INTO lifecycle_events(id, occurred_at, event_kind, detail)
		SELECT -n, 1000 + n, ?, 'project=<all>; imported older reset' FROM numbers`, db.EventRelaunchRunawayResumed); err != nil {
		t.Fatal(err)
	}
	event, err := latestRunawayEventByID(database, db.EventRelaunchRunawayResumed, true)
	if err != nil {
		t.Fatal(err)
	}
	if event == nil || event.Detail != "project=<all>; latest inserted reset" {
		t.Fatalf("event time displaced latest inserted reset: got %+v", event)
	}
}
