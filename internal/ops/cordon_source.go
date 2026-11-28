package ops

import "strings"

// What put a host under a cordon, as published by `weft host list --json`.
const (
	// CordonSourceManual is a cordon an operator set, with any reason or none.
	CordonSourceManual = "manual"
	// CordonSourceSchedule is a blackout window the schedule evaluator applied.
	CordonSourceSchedule = "schedule"
	// CordonSourceConnectivity is the automatic cordon on a host whose runner
	// state has gone unobserved.
	CordonSourceConnectivity = "connectivity"
	// CordonSourceSourceSyncWedge is the automatic cordon on a host whose
	// source sync is wedged.
	CordonSourceSourceSyncWedge = "source_sync_wedge"
)

// CordonSourceForReason classifies a standing cordon by its recorded reason.
// The automatic cordons carry a fixed reason prefix; a cordon owned by the
// schedule is recognized separately, from the schedule state, because its
// reason names the window. Anything else was set by hand.
func CordonSourceForReason(reason string) string {
	switch {
	case strings.HasPrefix(reason, connectivityAutoCordonReason):
		return CordonSourceConnectivity
	case strings.HasPrefix(reason, sourceSyncAutoCordonReason):
		return CordonSourceSourceSyncWedge
	default:
		return CordonSourceManual
	}
}
