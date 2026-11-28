package runner

import (
	"errors"
	"fmt"
	"time"

	"golang.org/x/sys/unix"
)

const (
	// exitingChildRetryBound is how long a child that is present but not yet a
	// zombie is given to finish exiting before its exit stays unverified.
	exitingChildRetryBound = 500 * time.Millisecond
	// exitingChildRetryInterval is the pause between probes of that child.
	exitingChildRetryInterval = 5 * time.Millisecond
)

// childProcState is what a process-table probe says about a pid.
type childProcState int

const (
	// childProcAbsent: no process with this pid. It was reaped or never
	// existed; neither is proof the owned child exited.
	childProcAbsent childProcState = iota
	// childProcRunning: the pid is present and not a zombie. During a child's
	// exit this is the brief window before it becomes a zombie.
	childProcRunning
	// childProcZombie: the child exited and awaits collection by its parent.
	childProcZombie
)

// Seams overridden only by tests.
var (
	registerOwnedExitWatch = func(queue, pid int) error {
		change := unix.Kevent_t{Ident: uint64(pid), Filter: unix.EVFILT_PROC, Flags: unix.EV_ADD | unix.EV_ONESHOT, Fflags: unix.NOTE_EXIT}
		_, err := unix.Kevent(queue, []unix.Kevent_t{change}, nil, nil)
		return err
	}
	probeChildProc = func(pid int) (childProcState, error) {
		info, err := unix.SysctlKinfoProc("kern.proc.pid", pid)
		if err != nil {
			return childProcAbsent, err
		}
		if info == nil || info.Proc.P_pid != int32(pid) {
			return childProcAbsent, nil
		}
		// sys/proc.h: SZOMB (5) is awaiting collection by its parent.
		if info.Proc.P_stat == 5 {
			return childProcZombie, nil
		}
		return childProcRunning, nil
	}
	retrySleep = time.Sleep
	retryNow   = time.Now
)

func waitForOwnedExit(pid int) error {
	queue, err := unix.Kqueue()
	if err != nil {
		return err
	}
	defer unix.Close(queue)
	if err := registerOwnedExitWatch(queue, pid); err != nil {
		// A directly owned child can exit before registration. Darwin refuses
		// EVFILT_PROC for that zombie, even though it remains waitable. No
		// waiter or recovery path may reap this child while waitOwned is true.
		if !errors.Is(err, unix.ESRCH) {
			return err
		}
		exited, retryErr := settleRefusedRegistration(queue, pid, err)
		if retryErr != nil {
			return retryErr
		}
		if exited {
			return nil
		}
	}
	var event [1]unix.Kevent_t
	for {
		n, err := unix.Kevent(queue, nil, event[:], nil)
		if errors.Is(err, unix.EINTR) {
			continue
		}
		if err != nil {
			return err
		}
		if n != 1 || event[0].Ident != uint64(pid) || event[0].Filter != unix.EVFILT_PROC || event[0].Flags&unix.EV_ERROR != 0 || event[0].Fflags&unix.NOTE_EXIT == 0 {
			return fmt.Errorf("unrecognized owned-child exit event for %d", pid)
		}
		return nil
	}
}

// settleRefusedRegistration resolves an ESRCH from registering the exit watch.
// It returns exited=true when the child is positively a zombie, and
// exited=false with a nil error once a retried registration succeeded and the
// caller should wait for the event.
//
// A child that is present but not yet a zombie is exiting: ESRCH is transient,
// so it is probed again, and its registration retried, for a short bound. A pid
// that is absent is never read as an exit, and neither is a probe failure or a
// child still not a zombie at the bound: each leaves the exit unverified.
func settleRefusedRegistration(queue, pid int, registrationErr error) (exited bool, err error) {
	deadline := retryNow().Add(exitingChildRetryBound)
	for {
		state, probeErr := probeChildProc(pid)
		if probeErr != nil {
			return false, fmt.Errorf("observe unreaped child %d: %w", pid, probeErr)
		}
		switch state {
		case childProcZombie:
			return true, nil
		case childProcAbsent:
			return false, registrationErr
		}
		if !retryNow().Before(deadline) {
			return false, registrationErr
		}
		retrySleep(exitingChildRetryInterval)
		switch err := registerOwnedExitWatch(queue, pid); {
		case err == nil:
			return false, nil
		case !errors.Is(err, unix.ESRCH):
			return false, err
		}
	}
}
