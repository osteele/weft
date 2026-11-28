package db

import (
	"strings"
	"testing"
)

func TestMoveInventorySourceMissingHostIsUnknown(t *testing.T) {
	for _, missing := range []string{"null", "empty"} {
		t.Run(missing, func(t *testing.T) {
			database := SetupTestDB(t)
			insertTestJob(t, database, 8801, "echo source", "/tmp", StatusQueued, withHost("host-alpha"))
			intent, err := CreateMoveIntent(database, CreateMoveIntentParams{JobID: 8801, TargetKind: MoveTargetExisting, TargetHost: "host-beta"})
			if err != nil {
				t.Fatal(err)
			}
			stop, err := GetMoveInventorySourceStop(database, intent.ID)
			if err != nil || stop == nil || stop.Host != "host-alpha" || stop.RunID <= 0 {
				t.Fatalf("known inventory source refused: %+v %v", stop, err)
			}
			// Legacy intents can lack the immutable host snapshot. Current
			// logical placement must not turn that missing custody into no source.
			var host any
			if missing == "empty" {
				host = ""
			}
			if _, err := database.Exec(`UPDATE move_intents SET source_inventory_host=? WHERE id=?`, host, intent.ID); err != nil {
				t.Fatal(err)
			}
			stop, err = GetMoveInventorySourceStop(database, intent.ID)
			if err == nil || !strings.Contains(err.Error(), "source host unknown") || stop != nil {
				t.Fatalf("missing source custody became confirmed absence: %+v %v", stop, err)
			}
		})
	}
}
