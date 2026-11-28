package runner

import "testing"

func TestPreparationPhaseCannotOverwriteSuccessorOrWithdrawnReason(t *testing.T) {
	for _, scenario := range []string{"replaced", "withdrawn"} {
		t.Run(scenario, func(t *testing.T) {
			state := NewState()
			const jobID, oldToken = int64(7), int64(11)
			state.AddPendingWithReason(jobID, preparationPendingReason(PreparationPhaseCustody))
			if !state.BeginPreparing(jobID, PreparingJobState{RunID: 1, Token: oldToken, Phase: PreparationPhaseCustody}) {
				t.Fatal("initial pending preparation was not admitted")
			}
			switch scenario {
			case "replaced":
				if !state.BeginPreparing(jobID, PreparingJobState{RunID: 2, Token: 12, Phase: PreparationPhaseReady}) {
					t.Fatal("successor preparation was not admitted")
				}
				state.SetPendingReason(jobID, "resource gate: waiting for CPU")
			case "withdrawn":
				state.RemovePending(jobID)
			}
			before, beforePresent := state.PreparingRecord(jobID)
			reason := state.PendingReason(jobID)
			if state.SetPreparingPhase(jobID, oldToken, PreparationPhaseStaging, preparationPendingReason(PreparationPhaseStaging)) {
				t.Fatal("old worker advanced a replaced or withdrawn preparation")
			}
			after, afterPresent := state.PreparingRecord(jobID)
			if beforePresent != afterPresent || before.RunID != after.RunID || before.Token != after.Token || before.Phase != after.Phase || state.PendingReason(jobID) != reason {
				t.Fatalf("old worker changed successor state or reason: before=%+v, after=%+v, reason=%q", before, after, state.PendingReason(jobID))
			}
			if scenario == "withdrawn" && state.IsPending(jobID) {
				t.Fatal("old worker restored a withdrawn queue entry")
			}
		})
	}
}
