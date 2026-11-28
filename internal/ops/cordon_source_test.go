package ops

import "testing"

// A cordon is attributed to the detector that applied it by the reason prefix
// that detector writes, and every other reason, including none, is manual.
// The prefixes are the ones the detectors and their lift logic key on, so a
// change to either is caught here.
func TestCordonSourceForReason(t *testing.T) {
	for _, tc := range []struct {
		name, reason, want string
	}{
		{"connectivity prefix", connectivityAutoCordonReason + ": runner state unobserved for 30m0s", CordonSourceConnectivity},
		{"wedge prefix", sourceSyncAutoCordonReason + ": 3 source-sync timeouts", CordonSourceSourceSyncWedge},
		{"operator reason", "maintenance", CordonSourceManual},
		{"no reason", "", CordonSourceManual},
		{"mentions but does not start with a prefix", "was " + connectivityAutoCordonReason, CordonSourceManual},
	} {
		if got := CordonSourceForReason(tc.reason); got != tc.want {
			t.Errorf("%s: CordonSourceForReason(%q) = %q, want %q", tc.name, tc.reason, got, tc.want)
		}
	}
}
