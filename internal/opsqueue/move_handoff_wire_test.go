package opsqueue

import (
	"encoding/json"
	"testing"
)

// decodeObject renders v through its JSON wire form.
func decodeObject(t *testing.T, v any) map[string]any {
	t.Helper()
	data, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var object map[string]any
	if err := json.Unmarshal(data, &object); err != nil {
		t.Fatal(err)
	}
	return object
}

// The automatic-handoff commands use the exact shared wire names, are
// stamped with protocol 7 (never a higher, advertised version), and carry
// exactly the identities the receiver requires.
func TestMoveHandoffCommandsUseTheSharedProtocolSevenWireNames(t *testing.T) {
	if QueueProtocolVersion != 7 || QueueProtocolVersionMoveHandoff != 7 {
		t.Fatalf("highest protocol = %d, move handoff = %d; both must remain 7", QueueProtocolVersion, QueueProtocolVersionMoveHandoff)
	}

	held := decodeObject(t, NewHeldMoveTargetAddCommand(QueueEntry{JobID: 11, RunID: 22, Command: "true"}, 33))
	if held["op"] != OpAdd || held["protocol_version"] != float64(7) || held["move_intent_id"] != float64(33) {
		t.Fatalf("held add = %v", held)
	}
	job, _ := held["job"].(map[string]any)
	if job["held_for_move_intent_id"] != float64(33) || job["id"] != float64(11) || job["run_id"] != float64(22) {
		t.Fatalf("held add job payload = %v", job)
	}
	if ordinary := decodeObject(t, NewAddCommand(QueueEntry{JobID: 11, RunID: 22, Command: "true"})); ordinary["move_intent_id"] != nil {
		t.Fatalf("ordinary add carries a move intent: %v", ordinary)
	} else if job, _ := ordinary["job"].(map[string]any); job["held_for_move_intent_id"] != nil {
		t.Fatalf("ordinary add carries a move hold: %v", job)
	}

	release := decodeObject(t, NewReleaseMoveAttemptCommand(11, 22, 33))
	if release["op"] != "release_move_attempt" || release["protocol_version"] != float64(7) ||
		release["job_id"] != float64(11) || release["run_id"] != float64(22) || release["move_intent_id"] != float64(33) ||
		release["job"] != nil || release["admission_generation"] != nil {
		t.Fatalf("release = %v", release)
	}

	retire := decodeObject(t, NewRetireQueuedMoveSourceCommand(11, 22, 33, 44))
	if retire["op"] != "retire_queued_move_source" || retire["protocol_version"] != float64(7) ||
		retire["job_id"] != float64(11) || retire["run_id"] != float64(22) || retire["move_intent_id"] != float64(33) ||
		retire["admission_generation"] != float64(44) || retire["admission_cordoned"] != nil || retire["job"] != nil {
		t.Fatalf("retire = %v", retire)
	}
}

// Receiver observations keep full identity under the shared names and
// decode back to the typed records.
func TestMoveHandoffObservationsRoundTripWithFullIdentity(t *testing.T) {
	state := RunnerState{
		MoveAdmissions: map[string]RunnerMoveAdmission{
			"22": {JobID: 11, RunID: 22, MoveIntentID: 33, State: MoveAdmissionHeld},
		},
		MoveSourceRetirements: map[string]RunnerMoveSourceRetirement{
			"55": {JobID: 44, RunID: 55, MoveIntentID: 66, AdmissionGeneration: 7, Outcome: MoveSourceRetired, Detail: "fenced"},
		},
	}
	object := decodeObject(t, state)
	admissions, _ := object["move_admissions"].(map[string]any)
	admission, _ := admissions["22"].(map[string]any)
	if admission["job_id"] != float64(11) || admission["run_id"] != float64(22) || admission["move_intent_id"] != float64(33) || admission["state"] != "held" {
		t.Fatalf("move_admissions = %v", object["move_admissions"])
	}
	retirements, _ := object["move_source_retirements"].(map[string]any)
	retirement, _ := retirements["55"].(map[string]any)
	if retirement["job_id"] != float64(44) || retirement["run_id"] != float64(55) || retirement["move_intent_id"] != float64(66) ||
		retirement["admission_generation"] != float64(7) || retirement["outcome"] != "retired" {
		t.Fatalf("move_source_retirements = %v", object["move_source_retirements"])
	}

	data, err := json.Marshal(state)
	if err != nil {
		t.Fatal(err)
	}
	var decoded RunnerState
	if err := json.Unmarshal(data, &decoded); err != nil {
		t.Fatal(err)
	}
	if !decoded.MoveAdmissions["22"].Matches(11, 22, 33) || decoded.MoveAdmissions["22"].Matches(11, 22, 34) ||
		decoded.MoveAdmissions["22"].Matches(12, 22, 33) {
		t.Fatal("move admission identity does not round-trip exactly")
	}
	receipt := decoded.MoveSourceRetirements["55"]
	if !receipt.Matches(44, 55, 66, 7) || receipt.Matches(44, 55, 66, 8) || receipt.Matches(44, 55, 67, 7) || receipt.Matches(44, 56, 66, 7) {
		t.Fatal("retirement identity does not round-trip exactly")
	}
	for _, outcome := range []MoveSourceRetirementOutcome{MoveSourceRetired, MoveSourceStarted, MoveSourceAdmissionChanged, MoveSourceUnknownAttempt} {
		if !outcome.Valid() {
			t.Fatalf("%s is not a valid outcome", outcome)
		}
	}
	if MoveSourceRetirementOutcome("unknown").Valid() || MoveAdmissionState("unknown").Valid() {
		t.Fatal("an unknown observation is a receiver outcome")
	}
	if !MoveSourceRetired.Final() || !MoveSourceStarted.Final() || MoveSourceAdmissionChanged.Final() || MoveSourceUnknownAttempt.Final() {
		t.Fatal("final outcomes are wrong")
	}
}
