package db

import (
	"testing"
	"time"
)

func TestTelemetryStreamStatePersistsSettlementAndGrowingBackoff(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", "/tmp", "true", "telemetry state")
	if err != nil {
		t.Fatal(err)
	}
	if err := UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := GetJobByID(database, jobID)
	if err != nil || job.LatestRunID == nil {
		t.Fatalf("job attempt = %+v, %v", job, err)
	}
	runID := *job.LatestRunID
	now := time.Unix(1_800_000_000, 0)
	first, err := DeferTelemetryStreamAbsence(database, runID, TimeseriesRawKind, now)
	if err != nil || !first.Equal(now.Add(30*time.Second)) {
		t.Fatalf("first retry = %v, %v", first, err)
	}
	second, err := DeferTelemetryStreamAbsence(database, runID, TimeseriesRawKind, first)
	if err != nil || !second.Equal(first.Add(time.Minute)) {
		t.Fatalf("second retry = %v, %v", second, err)
	}
	if err := SetTelemetryStreamAbsent(database, runID, TimeseriesRawKind, now); err != nil {
		t.Fatal(err)
	}
	state, err := GetTelemetryStreamState(database, runID, TimeseriesRawKind)
	if err != nil || state == nil || state.SettledAbsentAt != now.Unix() || state.SettleReason == "" || state.RetryAfter != 0 {
		t.Fatalf("settled state = %+v, %v", state, err)
	}
}
