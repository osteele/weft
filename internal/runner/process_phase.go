package runner

import (
	"bytes"
	"context"
	"errors"
	"os/exec"
	"syscall"
)

// runOwnedPhase joins cancellation and the group's ordinary termination grace
// before returning. A context cancellation never substitutes for physical stop.
func runOwnedPhase(ctx context.Context, command *exec.Cmd) error {
	if err := ctx.Err(); err != nil {
		return context.Cause(ctx)
	}
	if command.SysProcAttr == nil {
		command.SysProcAttr = &syscall.SysProcAttr{}
	}
	command.SysProcAttr.Setpgid = true
	command.SysProcAttr.Pgid = 0
	if err := command.Start(); err != nil {
		return err
	}
	process := newOwnedProcess(command)
	var stopped chan struct{}
	var stop func() bool
	if ctx.Done() != nil {
		stopped = make(chan struct{})
		stop = context.AfterFunc(ctx, func() {
			defer close(stopped)
			stopOwnedProcess(process)
		})
	}
	err := process.Wait()
	if stop != nil && !stop() {
		<-stopped
	}
	if errors.Is(err, ErrPhysicalStopUnknown) {
		return err
	}
	if stopErr := finishOwnedProcess(process); stopErr != nil {
		return stopErr
	}
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return err
}

func runOwnedOutput(ctx context.Context, command *exec.Cmd, combined bool) ([]byte, error) {
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	if combined {
		command.Stderr = &stdout
	} else {
		command.Stderr = &stderr
	}
	err := runOwnedPhase(ctx, command)
	var exitErr *exec.ExitError
	if !combined && errors.As(err, &exitErr) {
		exitErr.Stderr = stderr.Bytes()
	}
	return stdout.Bytes(), err
}
