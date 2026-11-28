package jobview

import (
	"testing"

	"github.com/osteele/weft/internal/db"
)

func TestQueueWaitFor(t *testing.T) {
	launch := int64(42)
	cases := []struct {
		name string
		job  *db.Job
		want QueueWait
	}{
		{"unplaced queued", &db.Job{Status: db.StatusQueued}, QueueWaitUnplaced},
		{"unplaced pending placement", &db.Job{Status: db.StatusPendingPlacement}, QueueWaitUnplaced},
		{"inventory gated", &db.Job{Status: db.StatusQueued, Host: "studio", LastSyncedStatus: db.StatusQueued, QueueBlockedReason: "cpu gate: 76% + 58% > 80% target"}, QueueWaitTargetGated},
		{"inventory gated before dispatch is observed", &db.Job{Status: db.StatusQueued, Host: "studio", QueueBlockedReason: "cpu gate"}, QueueWaitTargetGated},
		{"inventory not yet dispatched", &db.Job{Status: db.StatusQueued, Host: "studio"}, QueueWaitAwaitingDispatch},
		{"inventory held by host", &db.Job{Status: db.StatusQueued, Host: "studio", LastSyncedStatus: db.StatusQueued}, QueueWaitAwaitingStart},
		{"rental", &db.Job{Status: db.StatusQueued, LaunchID: &launch}, QueueWaitAwaitingStart},
		{"rental gated", &db.Job{Status: db.StatusQueued, LaunchID: &launch, QueueBlockedReason: "memory gate"}, QueueWaitTargetGated},
		{"external", &db.Job{Status: db.StatusQueued, Backend: db.BackendSkyPilot}, QueueWaitExternal},
		{"running", &db.Job{Status: db.StatusRunning, Host: "studio", LastSyncedStatus: db.StatusRunning}, ""},
		{"completed", &db.Job{Status: db.StatusCompleted, Host: "studio"}, ""},
	}
	for _, tc := range cases {
		if got := QueueWaitFor(tc.job); got != tc.want {
			t.Errorf("%s: QueueWaitFor = %q, want %q", tc.name, got, tc.want)
		}
	}
}
