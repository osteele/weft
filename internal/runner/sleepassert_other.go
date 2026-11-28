//go:build !darwin

package runner

import (
	"errors"
	"os/exec"
)

// sleepAssertionSupported reports that this platform has no idle-sleep
// assertion mechanism to hold. Non-Darwin execution keeps its existing
// behavior: no holder process is started, nothing is required, and no
// protection is claimed.
const sleepAssertionSupported = false

// prepareSleepAssertionHelper is unreachable on this platform — acquire gates
// on sleepAssertionSupported first — and fails loudly if it is ever called
// directly.
func prepareSleepAssertionHelper() (*exec.Cmd, error) {
	return nil, errors.New("idle-sleep assertion unsupported on this platform")
}
