//go:build darwin

package runner

import (
	"os"
	"os/exec"
	"strconv"
)

// sleepAssertionSupported reports that this platform has a native idle-sleep
// assertion mechanism Weft can hold for active work.
const sleepAssertionSupported = true

// sleepAssertionBinary is the standard macOS assertion holder. A running
// caffeinate creates a real IOPMAssertion
// (kIOPMAssertionTypePreventUserIdleSystemSleep) for its process lifetime;
// it is visible in `pmset -g assertions` while held, and it disappears when
// the holder exits.
const sleepAssertionBinary = "/usr/bin/caffeinate"

// prepareSleepAssertionHelper builds the assertion holder command. `-i`
// prevents system idle sleep; `-w` pins the holder's lifetime to the runner
// process, so a crashed or SIGKILLed runner can never leave the assertion
// behind for an otherwise idle agent.
func prepareSleepAssertionHelper() (*exec.Cmd, error) {
	return exec.Command(sleepAssertionBinary, "-i", "-w", strconv.Itoa(os.Getpid())), nil
}
