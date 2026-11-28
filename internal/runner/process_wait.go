package runner

import (
	"fmt"
)

// Wait retains the direct child's kernel PID through all group termination
// work. Reaping is the final step: no delayed signal may target the numeric
// group after that PID can be reused. Callers still verify physical group
// finality before publishing completion or releasing its workdir.
func (p *Process) Wait() error {
	if p.cmd == nil || p.cmd.Process == nil || p.PID <= 0 || p.PID != p.PGID {
		return ErrPhysicalStopUnknown
	}
	if err := p.awaitOwnedExit(); err != nil {
		return err
	}
	p.signalMu.Lock()
	defer p.signalMu.Unlock()
	p.waitOwned.Store(false)
	return p.cmd.Wait()
}

func (p *Process) awaitOwnedExit() error {
	if p.PID <= 0 || p.PID != p.PGID {
		return ErrPhysicalStopUnknown
	}
	if err := waitForOwnedExit(p.PID); err != nil {
		// No observer error authorizes a numeric group signal or a reap.
		p.signalMu.Lock()
		p.waitOwned.Store(false)
		p.signalMu.Unlock()
		return fmt.Errorf("%w: owned child exit unverified: %v", ErrPhysicalStopUnknown, err)
	}
	stopOwnedProcess(p)
	return nil
}
