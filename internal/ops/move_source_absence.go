package ops

import (
	"fmt"
	"time"
)

// ObserveJobAbsentFromSourceRunner reports whether the source host's runner,
// read fresh now, holds no entry for jobID in any state (pending, current,
// running, rejected or finished). An unreadable, stale or never-published
// runner state is an error, never absence: only a fresh exact read that omits
// the job proves the runner never received it.
func ObserveJobAbsentFromSourceRunner(host string, jobID int64, timeout time.Duration) (bool, error) {
	if host == "" {
		return false, fmt.Errorf("inventory source host is unknown")
	}
	transport, err := queueTransportForHost(host)
	if err != nil {
		return false, fmt.Errorf("observe source runner %s: %w", host, err)
	}
	state, err := queueStateForUpdate(host, transport, timeout)
	if err != nil {
		return false, fmt.Errorf("observe source runner %s: %w", host, err)
	}
	if state == nil {
		return false, fmt.Errorf("source runner on %s has not published state", host)
	}
	return !isJobInRunnerState(jobID, state), nil
}
