package orchestration

import (
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestIsMoveAdmissibleStatus(t *testing.T) {
	cases := []struct {
		status string
		force  bool
		want   bool
	}{
		{db.StatusQueued, false, true},
		{db.StatusQueued, true, true},
		{db.StatusPendingPlacement, false, true},
		{db.StatusRunning, false, false},
		{db.StatusRunning, true, true},
		{db.StatusStarting, false, false},
		{db.StatusStarting, true, true},
		{db.StatusPaused, false, false},
		{db.StatusPaused, true, true},
		{db.StatusCompleted, false, false},
		{db.StatusCompleted, true, false},
		{db.StatusFailed, true, false},
		{db.StatusKilled, true, false},
	}
	for _, c := range cases {
		got := isMoveAdmissibleStatus(c.status, c.force)
		if got != c.want {
			t.Errorf("isMoveAdmissibleStatus(%q, force=%v) = %v, want %v", c.status, c.force, got, c.want)
		}
	}
}
