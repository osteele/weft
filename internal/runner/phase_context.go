package runner

import (
	"context"
	"errors"
	"time"
)

// ErrJobSpendAllowanceExpired identifies the funded monetary boundary, not a
// setup/wall timeout and not proof that the whole logical-job cap was spent.
var ErrJobSpendAllowanceExpired = errors.New("job rental funding allowance expired")

// WithPhaseLimits applies a phase timeout and a live funded deadline. Callers
// join owned work before finishing; finishing joins the funding observer but
// does not itself establish physical finality.
func WithPhaseLimits(parent context.Context, timeout time.Duration, fundedDeadline func() time.Time) (context.Context, func()) {
	if timeout <= 0 && fundedDeadline == nil {
		return parent, func() {}
	}
	ctx, cancel := context.WithCancelCause(parent)
	var timer *time.Timer
	if timeout > 0 {
		timer = time.AfterFunc(timeout, func() { cancel(context.DeadlineExceeded) })
	}
	if fundedDeadlineExpired(fundedDeadline) {
		cancel(ErrJobSpendAllowanceExpired)
	}
	var moneyDone <-chan struct{}
	if fundedDeadline != nil {
		moneyDone = watchFundedPhase(ctx, fundedDeadline, func() { cancel(ErrJobSpendAllowanceExpired) })
	}
	return ctx, func() {
		if timer != nil {
			timer.Stop()
		}
		cancel(context.Canceled)
		if moneyDone != nil {
			<-moneyDone
		}
	}
}

func phaseExit(ctx context.Context) (ExitInfo, error) {
	cause := context.Cause(ctx)
	code := 143
	if errors.Is(cause, context.DeadlineExceeded) || errors.Is(cause, ErrJobSpendAllowanceExpired) {
		code = 124
	}
	return ExitInfo{ExitCode: code}, cause
}
