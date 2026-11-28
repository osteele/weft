package runner

import (
	"context"
	"syscall"
	"time"
)

func fundedDeadlineExpired(deadline func() time.Time) bool {
	if deadline == nil {
		return false
	}
	d := deadline()
	return !d.IsZero() && !time.Now().Before(d)
}

// The caller joins the blocking operation before returning; this watcher alone
// cannot establish physical finality.
func watchFundedPhase(ctx context.Context, deadline func() time.Time, cancel context.CancelFunc) <-chan struct{} {
	done := make(chan struct{})
	if deadline == nil {
		close(done)
		return done
	}
	go func() {
		defer close(done)
		ticker := time.NewTicker(25 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if fundedDeadlineExpired(deadline) {
					cancel()
					return
				}
			}
		}
	}()
	return done
}

func finishOwnedProcess(p *Process) error {
	if p.observeGroup() != processGroupAbsent {
		return ErrPhysicalStopUnknown
	}
	return nil
}

// The waiter retains the unreaped leader through TERM grace and post-KILL
// drainage. Once.Do joins concurrent cancellation/watchdog/exit stop requests.
func stopOwnedProcess(p *Process) {
	p.stopOnce.Do(func() {
		if !p.waitOwned.Load() {
			return
		}
		if err := p.Signal(syscall.SIGTERM); err != nil {
			return
		}
		grace := time.NewTimer(DefaultKillGrace)
		defer grace.Stop()
		if p.observeGroup() == processGroupAbsent {
			return
		}
		check := time.NewTicker(100 * time.Millisecond)
		defer check.Stop()
		for {
			select {
			case <-grace.C:
				_ = p.Signal(syscall.SIGKILL)
				waitOwnedPostKillDrain(p, check.C)
				return
			case <-check.C:
				if p.observeGroup() == processGroupAbsent {
					return
				}
			}
		}
	})
}

func waitOwnedPostKillDrain(p *Process, check <-chan time.Time) {
	deadline := time.NewTimer(postKillDrainGrace)
	defer deadline.Stop()
	for {
		// An expired bound wins over a pending tick before another census.
		select {
		case <-deadline.C:
			return
		default:
		}
		if p.observeGroup() == processGroupAbsent {
			return
		}
		select {
		case <-deadline.C:
			return
		case <-check:
		}
	}
}
