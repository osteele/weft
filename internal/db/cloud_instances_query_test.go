package db

import (
	"reflect"
	"testing"
)

func TestNonTerminalLaunchSelectionPreservesLiveStatesAndOrdering(t *testing.T) {
	database := SetupTestDB(t)
	states := []string{LaunchStatusPlanned, LaunchStatusCompleted, LaunchStatusLaunching, LaunchStatusFailed, LaunchStatusRunning, LaunchStatusCancelled, LaunchStatusPaused, LaunchStatusGrace}
	var expected []int64
	for index, state := range states {
		id, err := CreateLaunch(database, &Launch{Status: state, Provider: "vastai", GPUSpec: "private selection fixture"})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`UPDATE launches SET created_at=? WHERE id=?`, 100+index, id); err != nil {
			t.Fatal(err)
		}
		if state != LaunchStatusCompleted && state != LaunchStatusFailed && state != LaunchStatusCancelled {
			expected = append([]int64{id}, expected...)
		}
	}
	selected, err := ListNonTerminalLaunches(database)
	if err != nil {
		t.Fatal(err)
	}
	actual := make([]int64, 0, len(selected))
	for _, launch := range selected {
		actual = append(actual, launch.ID)
	}
	if !reflect.DeepEqual(actual, expected) {
		t.Fatalf("live launch custody or newest-first ordering lost: got%v want%v", actual, expected)
	}
}
