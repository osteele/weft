package runner

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// File handshakes confirm that the actual shell has entered the blocking
// phase before the test changes the authority or cancels it.
func waitReady(t *testing.T, name string) {
	t.Helper()
	deadline := time.After(5 * time.Second)
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-deadline:
			t.Fatalf("process never created %s", name)
		case <-tick.C:
			if _, err := os.Stat(name); err == nil {
				return
			}
		}
	}
}
func awaitSetup(t *testing.T, results <-chan error) error {
	t.Helper()
	select {
	case err := <-results:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("setup did not terminate")
		return nil
	}
}
func TestLiveSetupDeadlineStopsChildTree(t *testing.T) {
	dir := t.TempDir()
	paths := NewJobPaths(t.TempDir(), 88)
	ready := filepath.Join(dir, "ready")
	child := filepath.Join(dir, "child")
	deadline := atomic.Int64{}
	deadline.Store(time.Now().Add(time.Hour).UnixNano())
	results := make(chan error, 1)
	go func() {
		_, err := RunSetupCommandWithProgress(context.Background(), "sleep 100 & echo $! > child; touch ready; wait", 88, dir, nil, paths, time.Minute, 0, nil,
			func() time.Time { return time.Unix(0, deadline.Load()) }, "true")
		results <- err
	}()
	waitReady(t, ready)
	waitReady(t, child)
	deadline.Store(time.Now().Add(-time.Second).UnixNano())
	if err := awaitSetup(t, results); err == nil {
		t.Fatal("funded deadline did not stop setup")
	} else if errors.Is(err, ErrPhysicalStopUnknown) {
		t.Fatalf("owned setup group was not stopped: %v", err)
	}
}
func TestLiveSetupRenewalDoesNotExtendSetupBudget(t *testing.T) {
	dir := t.TempDir()
	paths := NewJobPaths(t.TempDir(), 89)
	ready := filepath.Join(dir, "ready")
	release := filepath.Join(dir, "release")
	deadline := atomic.Int64{}
	deadline.Store(time.Now().Add(300 * time.Millisecond).UnixNano())
	results := make(chan error, 1)
	go func() {
		_, err := RunSetupCommandWithProgress(context.Background(), "touch ready; while [ ! -f release ]; do sleep 0.02; done", 89, dir, nil, paths, 700*time.Millisecond, 0, nil,
			func() time.Time { return time.Unix(0, deadline.Load()) }, "true")
		results <- err
	}()
	waitReady(t, ready)
	deadline.Store(time.Now().Add(time.Hour).UnixNano())
	if err := awaitSetup(t, results); err == nil {
		t.Fatal("renewal extended the setup timeout")
	}
	_ = os.WriteFile(release, nil, 0600)
}
func TestLiveSetupZeroDeadlineMeansUncapped(t *testing.T) {
	dir := t.TempDir()
	paths := NewJobPaths(t.TempDir(), 90)
	ready := filepath.Join(dir, "ready")
	release := filepath.Join(dir, "release")
	results := make(chan error, 1)
	go func() {
		_, err := RunSetupCommandWithProgress(context.Background(), "touch ready; while [ ! -f release ]; do sleep 0.02; done", 90, dir, nil, paths, 3*time.Second, 0, nil, func() time.Time { return time.Time{} }, "true")
		results <- err
	}()
	waitReady(t, ready)
	if err := os.WriteFile(release, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := awaitSetup(t, results); err != nil {
		t.Fatal(err)
	}
}
func TestLiveSetupContextCancelStopsChildTree(t *testing.T) {
	dir := t.TempDir()
	paths := NewJobPaths(t.TempDir(), 91)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ready := filepath.Join(dir, "ready")
	results := make(chan error, 1)
	go func() {
		_, err := RunSetupCommandWithProgress(ctx, "sleep 100 & touch ready; wait", 91, dir, nil, paths, time.Minute, 0, nil, nil, "true")
		results <- err
	}()
	waitReady(t, ready)
	if err := ctx.Err(); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := awaitSetup(t, results); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancel result: %v", err)
	}
}
