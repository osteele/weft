package db

import "testing"

func TestMoveInventorySourceStopPinnedBeforeDestinationAndNeverOnRejection(t *testing.T) {
	database := SetupTestDB(t)
	insertTestJob(t, database, 8101, "echo source", "/tmp", StatusQueued, withHost("host-alpha"))
	sourceID, err := GetLatestAttemptID(database, 8101)
	if err != nil || sourceID <= 0 {
		t.Fatalf("source attempt: %d, %v", sourceID, err)
	}
	intent, err := CreateMoveIntent(database, CreateMoveIntentParams{JobID: 8101, TargetKind: MoveTargetExisting, TargetHost: "host-beta"})
	if err != nil {
		t.Fatal(err)
	}
	stop, err := GetMoveInventorySourceStop(database, intent.ID)
	if err != nil || stop == nil || stop.JobID != 8101 || stop.RunID != sourceID || stop.Host != "host-alpha" {
		t.Fatalf("source snapshot = %+v, %v", stop, err)
	}
	pending, err := ListPendingMoveInventorySourceStops(database, "host-alpha")
	if err != nil || len(pending) != 0 {
		t.Fatalf("open intent must not stop source: %+v, %v", pending, err)
	}
	targetID, err := CreateMoveTargetAttempt(database, intent.ID, 8101, "host-beta", nil, StatusQueued)
	if err != nil || targetID == sourceID {
		t.Fatalf("destination attempt: %d, %v", targetID, err)
	}
	if err := ConfirmMoveTargetAccepted(database, intent.ID, "destination accepted"); err != nil {
		t.Fatal(err)
	}
	pending, err = ListPendingMoveInventorySourceStops(database, "host-alpha")
	if err != nil || len(pending) != 1 || pending[0].RunID != sourceID || pending[0].Host != "host-alpha" {
		t.Fatalf("accepted destination changed source identity: %+v, %v", pending, err)
	}
	if err := RecordMoveInventorySourceObservation(database, pending[0], true, false, false); err != nil {
		t.Fatal(err)
	}
	pending, err = ListPendingMoveInventorySourceStops(database, "host-alpha")
	if err != nil || len(pending) != 1 || pending[0].PublishedAt == nil || pending[0].FenceObservedAt != nil {
		t.Fatalf("publication must not acknowledge stop: %+v, %v", pending, err)
	}
	if err := RecordMoveInventorySourceObservation(database, pending[0], false, true, false); err != nil {
		t.Fatal(err)
	}
	pending, err = ListPendingMoveInventorySourceStops(database, "host-alpha")
	if err != nil || len(pending) != 1 || pending[0].RunningAbsentAt != nil {
		t.Fatalf("fence must not claim running stopped: %+v, %v", pending, err)
	}
	if err := RecordMoveInventorySourceObservation(database, pending[0], false, true, true); err != nil {
		t.Fatal(err)
	}
	pending, err = ListPendingMoveInventorySourceStops(database, "host-alpha")
	if err != nil || len(pending) != 0 {
		t.Fatalf("observed quiescence should complete retry: %+v, %v", pending, err)
	}

	insertTestJob(t, database, 8102, "echo rejected", "/tmp", StatusQueued, withHost("host-alpha"))
	rejected, err := CreateMoveIntent(database, CreateMoveIntentParams{JobID: 8102, TargetKind: MoveTargetExisting, TargetHost: "host-beta"})
	if err != nil {
		t.Fatal(err)
	}
	if err := ResolveMoveIntent(database, rejected.ID, MoveIntentStateCanceled, "destination rejected"); err != nil {
		t.Fatal(err)
	}
	pending, err = ListPendingMoveInventorySourceStops(database, "host-alpha")
	if err != nil || len(pending) != 0 {
		t.Fatalf("rejection must leave source authoritative: %+v, %v", pending, err)
	}
}
