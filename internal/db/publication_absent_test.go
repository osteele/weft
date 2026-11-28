package db

import "testing"

// wb394: the agent reports an excused optional artifact as state absent. The
// report must be stored (the table's CHECK constraint accepts it), come back
// intact, and keep the attempt's ready facets ready.
func TestAttemptPublicationStoresAbsentOptionalArtifact(t *testing.T) {
	database := setupTestDB(t)
	const jobID = int64(4301)
	insertTestJob(t, database, jobID, "echo test", "/tmp", StatusQueued)
	attemptID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	report := &AttemptPublicationState{
		AttemptID: attemptID, JobID: jobID, Sequence: 1, ObservedAt: 100,
		ExecutionState:         PublicationExecutionComplete,
		RequiredArtifactsState: PublicationStateReady,
		DrainState:             PublicationStateReady,
		Artifacts: []AttemptPublicationArtifact{
			{Name: "model", Path: "output/model.pt", State: PublicationStateReady, PayloadKey: "k"},
			{Name: "log", Path: "logs/aux.log", State: PublicationStateAbsent, Detail: "optional artifact not produced"},
		},
	}

	if updated, err := UpsertAttemptPublicationState(database, report); err != nil || !updated {
		t.Fatalf("upsert with an absent artifact = %v, %v", updated, err)
	}

	got, err := GetAttemptPublicationState(database, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	if got == nil || got.RequiredArtifactsState != PublicationStateReady || got.DrainState != PublicationStateReady {
		t.Fatalf("state = %+v, want ready facets", got)
	}
	states := map[string]string{}
	for _, a := range got.Artifacts {
		states[a.Path] = a.State
	}
	if states["output/model.pt"] != PublicationStateReady || states["logs/aux.log"] != PublicationStateAbsent {
		t.Fatalf("artifact states = %+v", states)
	}

	// Absent is terminal: a later report cannot turn it into something else.
	later := *report
	later.Sequence = 2
	later.Artifacts = []AttemptPublicationArtifact{
		{Name: "model", Path: "output/model.pt", State: PublicationStateReady, PayloadKey: "k"},
		{Name: "log", Path: "logs/aux.log", State: PublicationStatePending},
	}
	if _, err := UpsertAttemptPublicationState(database, &later); err != nil {
		t.Fatal(err)
	}
	got, err = GetAttemptPublicationState(database, attemptID)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range got.Artifacts {
		if a.Path == "logs/aux.log" && a.State != PublicationStateAbsent {
			t.Fatalf("absent artifact downgraded to %q", a.State)
		}
	}
}

// A facet may not carry absent: it is a per-artifact state only.
func TestAttemptPublicationRejectsAbsentFacet(t *testing.T) {
	database := setupTestDB(t)
	const jobID = int64(4302)
	insertTestJob(t, database, jobID, "echo test", "/tmp", StatusQueued)
	attemptID, err := GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	_, err = UpsertAttemptPublicationState(database, &AttemptPublicationState{
		AttemptID: attemptID, JobID: jobID, Sequence: 1, ObservedAt: 100,
		ExecutionState:         PublicationExecutionComplete,
		RequiredArtifactsState: PublicationStateAbsent,
		DrainState:             PublicationStateReady,
	})
	if err == nil {
		t.Fatal("upsert accepted absent as a facet state")
	}
}
