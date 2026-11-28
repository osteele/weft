package main

import (
	"context"
	"time"
)

// The transport scope outlives a positive cancellation long enough to ack it;
// stopping the owner cancels remote I/O and joins the observer before cleanup.
func watchAttemptCancellation(parent context.Context, poll func(context.Context, func()) bool) (context.Context, func()) {
	execCtx, cancelExecution := context.WithCancelCause(parent)
	pollCtx, cancelPoll := context.WithCancel(parent)
	done := make(chan struct{})
	cancelAttempt := func() { cancelExecution(errHedgeAttemptCanceled) }
	go func() {
		defer close(done)
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			if poll(pollCtx, cancelAttempt) {
				cancelAttempt()
				return
			}
			select {
			case <-pollCtx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	return execCtx, func() {
		cancelPoll()
		cancelExecution(context.Canceled)
		<-done
	}
}
