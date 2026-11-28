package db

import (
	"slices"
	"testing"
)

// A condition observed on every pass must show once, while a different reason
// and the reasons already on the job are kept.
func TestAppendJobPlacementReasonRecordsEachReasonOnce(t *testing.T) {
	database := SetupTestDB(t)
	jobID, err := RecordQueued(database, "host-alpha", t.TempDir(), "echo hi", "reasons")
	if err != nil {
		t.Fatal(err)
	}
	if err := SetJobPlacementReasons(database, jobID, []string{"earlier reason"}); err != nil {
		t.Fatal(err)
	}
	held := PoolIntentHeldReason("host-alpha", "source sync wedged")
	for _, reason := range []string{held, held, "  " + held + "  ", "", "another reason"} {
		if err := AppendJobPlacementReason(database, jobID, reason); err != nil {
			t.Fatal(err)
		}
	}
	got, err := GetJobPlacementReasons(t.Context(), database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"earlier reason", held, "another reason"}
	if !slices.Equal(got, want) {
		t.Fatalf("placement reasons = %q, want %q", got, want)
	}
}
