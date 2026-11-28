package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"syscall"
	"time"
)

// rcloneDownloadStopGrace bounds how long a cancelled rclone download may
// spend shutting down after SIGTERM before it is killed. It applies only
// after the caller's context has ended; it never limits a running transfer.
const rcloneDownloadStopGrace = 10 * time.Second

// runRcloneDownload runs one rclone invocation that downloads input bytes
// (artifact needs, payloads, source tarballs and blobs) under ctx.
//
// No elapsed-time limit is applied: a transfer that keeps making progress
// runs until it completes, however large the object or slow the link.
// Stalls are bounded by rclone's own transport policy — its idle I/O
// timeout (--timeout, default 5m) and connection timeout (--contimeout,
// default 1m), with its low-level retries. No flag for those is passed
// here, so rclone's standard configuration (for example RCLONE_TIMEOUT and
// RCLONE_CONTIMEOUT in the environment) stays in effect.
//
// The caller owns cancellation. When ctx ends, rclone receives SIGTERM, is
// killed if it has not exited within rcloneDownloadStopGrace, and is reaped
// before this returns; no goroutine or process outlives the call. The
// returned error then wraps the context's error and cause, so callers can
// tell cancellation or a caller deadline from a transport failure.
func runRcloneDownload(ctx context.Context, args ...string) error {
	cmd := exec.CommandContext(ctx, "rclone", args...)
	// An *os.File stderr is handed to the child directly, so Wait does not
	// depend on a copying goroutine.
	cmd.Stderr = os.Stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = rcloneDownloadStopGrace
	err := cmd.Run()
	if err != nil && ctx.Err() != nil {
		return fmt.Errorf("%w (rclone: %v)", contextStopError(ctx), err)
	}
	return err
}

// contextStopError returns ctx's error, wrapping its cause as well when the
// canceller supplied one, so both errors.Is(err, context.Canceled) and
// errors.Is(err, cause) hold.
func contextStopError(ctx context.Context) error {
	err := ctx.Err()
	if err == nil {
		return nil
	}
	if cause := context.Cause(ctx); cause != nil && !errors.Is(cause, err) {
		return fmt.Errorf("%w: %w", err, cause)
	}
	return err
}

// contextReader makes local reads (archive extraction, digest
// verification) stop once ctx has ended.
type contextReader struct {
	ctx context.Context
	r   io.Reader
}

func (c contextReader) Read(p []byte) (int, error) {
	if c.ctx.Err() != nil {
		return 0, contextStopError(c.ctx)
	}
	return c.r.Read(p)
}
