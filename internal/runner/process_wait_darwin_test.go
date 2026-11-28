package runner

import (
	"errors"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// probeScript replays process-table observations and a fake clock that only
// advances when the code under test sleeps, so no test waits in real time.
type probeScript struct {
	states   []childProcState
	probes   int
	probeErr error
	regErrs  []error // results of retried registrations, in order
	regCalls int
	slept    time.Duration
	clock    time.Time
}

func (s *probeScript) install(t *testing.T) {
	t.Helper()
	prevProbe, prevRegister, prevSleep, prevNow := probeChildProc, registerOwnedExitWatch, retrySleep, retryNow
	t.Cleanup(func() {
		probeChildProc, registerOwnedExitWatch, retrySleep, retryNow = prevProbe, prevRegister, prevSleep, prevNow
	})
	s.clock = time.Unix(1_000_000, 0)
	probeChildProc = func(int) (childProcState, error) {
		if s.probeErr != nil {
			return childProcAbsent, s.probeErr
		}
		i := s.probes
		if i >= len(s.states) {
			i = len(s.states) - 1
		}
		s.probes++
		return s.states[i], nil
	}
	registerOwnedExitWatch = func(int, int) error {
		i := s.regCalls
		s.regCalls++
		if i >= len(s.regErrs) {
			return unix.ESRCH
		}
		return s.regErrs[i]
	}
	retrySleep = func(d time.Duration) { s.slept += d; s.clock = s.clock.Add(d) }
	retryNow = func() time.Time { return s.clock }
}

// A child that has exited but is not yet a zombie when the watch is refused is
// given a moment, and is then seen as the zombie it becomes.
func TestRefusedRegistrationWaitsForAnExitingChildToBecomeAZombie(t *testing.T) {
	s := &probeScript{states: []childProcState{childProcRunning, childProcRunning, childProcRunning, childProcZombie}}
	s.install(t)

	exited, err := settleRefusedRegistration(0, 4242, unix.ESRCH)
	if err != nil || !exited {
		t.Fatalf("settleRefusedRegistration = %t, %v; want the child seen as exited", exited, err)
	}
	if s.slept == 0 || s.slept > exitingChildRetryBound {
		t.Fatalf("slept %s, want a pause within the bound %s", s.slept, exitingChildRetryBound)
	}
}

// If the watch can be registered on a retry, the exit event itself is awaited.
func TestRefusedRegistrationRetryCanRegisterTheWatch(t *testing.T) {
	s := &probeScript{states: []childProcState{childProcRunning}, regErrs: []error{unix.ESRCH, nil}}
	s.install(t)

	exited, err := settleRefusedRegistration(0, 4242, unix.ESRCH)
	if err != nil || exited {
		t.Fatalf("settleRefusedRegistration = %t, %v; want a registered watch to wait on", exited, err)
	}
}

// An exit that stays unobserved at the bound remains unverified: the original
// refusal is returned, never a conclusion that the child exited.
func TestRefusedRegistrationLeavesAChildStillRunningAtTheBoundUnverified(t *testing.T) {
	s := &probeScript{states: []childProcState{childProcRunning}}
	s.install(t)

	exited, err := settleRefusedRegistration(0, 4242, unix.ESRCH)
	if exited || !errors.Is(err, unix.ESRCH) {
		t.Fatalf("settleRefusedRegistration = %t, %v; want unverified with the original ESRCH", exited, err)
	}
	if s.slept < exitingChildRetryBound-exitingChildRetryInterval {
		t.Fatalf("gave up after %s, well before the bound %s", s.slept, exitingChildRetryBound)
	}
}

// An absent pid was reaped or never existed. It is never read as an exit and is
// not worth waiting on.
func TestRefusedRegistrationNeverReadsAbsenceAsExit(t *testing.T) {
	s := &probeScript{states: []childProcState{childProcAbsent}}
	s.install(t)

	exited, err := settleRefusedRegistration(0, 4242, unix.ESRCH)
	if exited || !errors.Is(err, unix.ESRCH) {
		t.Fatalf("settleRefusedRegistration = %t, %v; want unverified with the original ESRCH", exited, err)
	}
	if s.slept != 0 {
		t.Fatalf("waited %s for a pid that is not there", s.slept)
	}
}

func TestRefusedRegistrationReportsAProbeFailureAsUnverified(t *testing.T) {
	probeFailure := errors.New("sysctl failed")
	s := &probeScript{states: []childProcState{childProcZombie}, probeErr: probeFailure}
	s.install(t)

	exited, err := settleRefusedRegistration(0, 4242, unix.ESRCH)
	if exited || !errors.Is(err, probeFailure) {
		t.Fatalf("settleRefusedRegistration = %t, %v; want the probe failure", exited, err)
	}
}

func TestRefusedRegistrationRetryFailureOtherThanESRCHIsReturned(t *testing.T) {
	s := &probeScript{states: []childProcState{childProcRunning}, regErrs: []error{unix.EPERM}}
	s.install(t)

	exited, err := settleRefusedRegistration(0, 4242, unix.ESRCH)
	if exited || !errors.Is(err, unix.EPERM) {
		t.Fatalf("settleRefusedRegistration = %t, %v; want EPERM", exited, err)
	}
}
