package cmd

import (
	"context"
	"fmt"
	"io"
	"time"
)

// sourceTimeoutStore bounds metadata requests and blocked stream reads. Archive
// traversal and a transfer making progress do not consume a total time budget.
type sourceTimeoutStore struct {
	sourceObjectStore
	timeout time.Duration
}

func (s sourceTimeoutStore) GetObject(parent context.Context, key string) ([]byte, error) {
	ctx, cancel := context.WithTimeout(parent, s.timeout)
	defer cancel()
	return s.sourceObjectStore.GetObject(ctx, key)
}

func (s sourceTimeoutStore) GetObjectReader(parent context.Context, key string) (io.ReadCloser, error) {
	ctx, cancel := context.WithCancelCause(parent)
	expire := func() {
		cancel(fmt.Errorf("source I/O stalled for %s: %w", s.timeout, context.DeadlineExceeded))
	}
	timer := time.AfterFunc(s.timeout, expire)
	body, err := s.sourceObjectStore.GetObjectReader(ctx, key)
	if !timer.Stop() {
		expire()
	}
	if err != nil || ctx.Err() != nil {
		if body != nil {
			body.Close()
		}
		if cause := context.Cause(ctx); cause != nil {
			err = cause
		}
		cancel(nil)
		return nil, err
	}
	return &sourceTimeoutReader{ReadCloser: body, ctx: ctx, cancel: cancel, timer: timer, timeout: s.timeout, expire: expire}, nil
}

type sourceTimeoutReader struct {
	io.ReadCloser
	ctx     context.Context
	cancel  context.CancelCauseFunc
	timer   *time.Timer
	timeout time.Duration
	expire  func()
}

func (r *sourceTimeoutReader) Read(buf []byte) (int, error) {
	if cause := context.Cause(r.ctx); cause != nil {
		return 0, cause
	}
	r.timer.Reset(r.timeout)
	n, err := r.ReadCloser.Read(buf)
	if !r.timer.Stop() {
		r.expire()
	}
	if cause := context.Cause(r.ctx); cause != nil {
		err = cause
	}
	return n, err
}

func (r *sourceTimeoutReader) Close() error {
	r.timer.Stop()
	r.cancel(nil)
	return r.ReadCloser.Close()
}
