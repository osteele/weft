package main

import (
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
)

// Settled roots are retired whether or not a generation record owns them. A
// root whose job this host still holds (pending or finished), whose root
// changed recently, or whose generation was prepared recently is kept.
func TestRetireSettledRuntimeRoots(t *testing.T) {
	const legacyID, heldID, recordedID, recentID, heldRecordedID, finishedID = 8918, 8919, 8920, 8921, 8922, 8923
	f := newLegacyRuntimeFixture(t, legacyID)
	for _, id := range []int64{heldID, recentID, finishedID} {
		if err := writeLegacyRuntimeTree(runner.PerJobRuntimeRoot(id), f.external); err != nil {
			t.Fatal(err)
		}
	}
	for _, id := range []int64{recordedID, heldRecordedID} {
		if err := runner.PrepareRuntimeGeneration(id, 3, func() error {
			return os.MkdirAll(filepath.Join(runner.PerJobRuntimeRoot(id), "source"), 0o755)
		}); err != nil {
			t.Fatal(err)
		}
	}
	realNow := time.Now()
	old := realNow.Add(-2 * time.Hour)
	for _, id := range []int64{legacyID, heldID, recordedID, heldRecordedID, finishedID} {
		if err := os.Chtimes(runner.PerJobRuntimeRoot(id), old, old); err != nil {
			t.Fatal(err)
		}
	}
	state := runner.NewState()
	state.AddPending(heldID)
	state.AddPending(heldRecordedID)
	state.Finished[strconv.FormatInt(finishedID, 10)] = runner.FinishedJobState{RunID: 1, FinishedAt: old.Unix()}
	if err := state.Save(filepath.Join(f.queueDir, opsqueue.StateFileName())); err != nil {
		t.Fatal(err)
	}
	jobsDir := filepath.Dir(runner.PerJobRuntimeRoot(1))
	assertRoots := func(phase string, want map[int64]bool) {
		t.Helper()
		for id, wantGone := range want {
			_, statErr := os.Lstat(runner.PerJobRuntimeRoot(id))
			if gone := os.IsNotExist(statErr); gone != wantGone {
				t.Errorf("%s: job %d root removed = %v, want %v (stat err %v)", phase, id, gone, wantGone, statErr)
			}
		}
	}

	// Thirty minutes on, the recorded generation (prepared now) is too new.
	if _, err := retireSettledRuntimeRoots(jobsDir, f.queueDir, realNow.Add(30*time.Minute), settledRuntimeMinAge); err != nil {
		t.Fatal(err)
	}
	assertRoots("generation too new", map[int64]bool{
		legacyID: true, recordedID: false, heldID: false, heldRecordedID: false, recentID: false, finishedID: false,
	})

	// Two hours on, the recorded generation has settled; holds still keep roots.
	if _, err := retireSettledRuntimeRoots(jobsDir, f.queueDir, realNow.Add(2*time.Hour), settledRuntimeMinAge); err != nil {
		t.Fatal(err)
	}
	assertRoots("settled", map[int64]bool{
		recordedID: true, heldID: false, heldRecordedID: false, recentID: true, finishedID: false,
	})
	if _, recorded, err := runner.ReadRuntimeGeneration(recordedID); recorded || err != nil {
		t.Errorf("retired generation still recorded: %v, %v", recorded, err)
	}
}
