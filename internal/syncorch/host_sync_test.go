package syncorch

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/ops"
)

func withHostSyncFn(t *testing.T, fn func(context.Context, *sql.DB, string, time.Duration, time.Duration, bool, func(string) (bool, error)) (ops.HostSyncResult, error)) {
	t.Helper()
	prev := hostSyncFn
	hostSyncFn = fn
	t.Cleanup(func() { hostSyncFn = prev })
}

func TestSyncHosts_ConnectionErrorClassifiesAsUnreachable(t *testing.T) {
	withHostSyncFn(t, func(_ context.Context, _ *sql.DB, host string, _, _ time.Duration, _ bool, _ func(string) (bool, error)) (ops.HostSyncResult, error) {
		return ops.HostSyncResult{}, errors.New("ssh: connect to host " + host + " port 22: Operation timed out")
	})

	res := SyncHosts(nil, SyncOptions{Hosts: []string{"alpha"}, HostTimeout: 5 * time.Second})

	if got, want := res.Unreachable, []string{"alpha"}; !reflect.DeepEqual(got, want) {
		t.Errorf("Unreachable = %v, want %v", got, want)
	}
	if len(res.Slow) != 0 {
		t.Errorf("Slow = %v, want empty", res.Slow)
	}
	if res.Completed {
		t.Errorf("Completed = true, want false")
	}
}

func TestSyncHosts_NonConnectionErrorClassifiesAsSlow(t *testing.T) {
	withHostSyncFn(t, func(_ context.Context, _ *sql.DB, _ string, _, _ time.Duration, _ bool, _ func(string) (bool, error)) (ops.HostSyncResult, error) {
		return ops.HostSyncResult{}, errors.New("parse output: unexpected token")
	})

	res := SyncHosts(nil, SyncOptions{Hosts: []string{"beta"}, HostTimeout: 5 * time.Second})

	if got, want := res.Slow, []string{"beta"}; !reflect.DeepEqual(got, want) {
		t.Errorf("Slow = %v, want %v", got, want)
	}
	if len(res.Unreachable) != 0 {
		t.Errorf("Unreachable = %v, want empty", res.Unreachable)
	}
	if res.Completed {
		t.Errorf("Completed = true, want false")
	}
}

func TestSyncHosts_DeadlineClassifiesAsSlow(t *testing.T) {
	withHostSyncFn(t, func(_ context.Context, _ *sql.DB, _ string, _, _ time.Duration, _ bool, _ func(string) (bool, error)) (ops.HostSyncResult, error) {
		time.Sleep(200 * time.Millisecond)
		return ops.HostSyncResult{}, nil
	})

	res := SyncHosts(nil, SyncOptions{Hosts: []string{"gamma"}, HostTimeout: 50 * time.Millisecond})

	if got, want := res.Slow, []string{"gamma"}; !reflect.DeepEqual(got, want) {
		t.Errorf("Slow = %v, want %v", got, want)
	}
	if len(res.Unreachable) != 0 {
		t.Errorf("Unreachable = %v, want empty", res.Unreachable)
	}
	if res.Completed {
		t.Errorf("Completed = true, want false")
	}
}

func TestSyncHosts_SuccessClassifiesAsReached(t *testing.T) {
	withHostSyncFn(t, func(_ context.Context, _ *sql.DB, _ string, _, _ time.Duration, _ bool, _ func(string) (bool, error)) (ops.HostSyncResult, error) {
		return ops.HostSyncResult{Updated: 3}, nil
	})

	res := SyncHosts(nil, SyncOptions{Hosts: []string{"delta"}, HostTimeout: 5 * time.Second})

	if !res.Completed {
		t.Errorf("Completed = false, want true")
	}
	if res.Reached != 1 {
		t.Errorf("Reached = %d, want 1", res.Reached)
	}
	if res.Updated != 3 {
		t.Errorf("Updated = %d, want 3", res.Updated)
	}
	if len(res.Unreachable)+len(res.Slow) != 0 {
		t.Errorf("Unreachable=%v Slow=%v, both want empty", res.Unreachable, res.Slow)
	}
}

func TestSyncHostsPassesHostTimeoutAsSourceTimeout(t *testing.T) {
	var gotSSHTimeout, gotSourceTimeout time.Duration
	withHostSyncFn(t, func(_ context.Context, _ *sql.DB, _ string, sshTimeout, sourceTimeout time.Duration, _ bool, _ func(string) (bool, error)) (ops.HostSyncResult, error) {
		gotSSHTimeout = sshTimeout
		gotSourceTimeout = sourceTimeout
		return ops.HostSyncResult{}, nil
	})

	res := SyncHosts(nil, SyncOptions{
		Hosts:       []string{"epsilon"},
		SSHTimeout:  5 * time.Second,
		HostTimeout: 10 * time.Minute,
	})

	if !res.Completed {
		t.Fatalf("Completed = false, want true")
	}
	if gotSSHTimeout != 5*time.Second {
		t.Fatalf("ssh timeout = %s, want 5s", gotSSHTimeout)
	}
	if gotSourceTimeout != 10*time.Minute {
		t.Fatalf("source timeout = %s, want 10m", gotSourceTimeout)
	}
}

// A per-host sync whose wait budget expires is reported as unknown, its
// context is canceled when its lifetime bound expires, and later passes do not
// start an overlapping sync of the same host until it has actually returned. Before this guard each pass
// started another uncancelable sync while the previous one still held its
// database work, so the host's runner observation was never reached.
func TestSyncHostsDoesNotOverlapUnfinishedHostSync(t *testing.T) {
	const host = "overlap-host"
	previousLifetime := hostSyncLifetime
	hostSyncLifetime = 100 * time.Millisecond
	t.Cleanup(func() { hostSyncLifetime = previousLifetime })
	var mu sync.Mutex
	var calls, active, maxActive int
	stall := true
	canceled := make(chan struct{})
	release := make(chan struct{})
	var cancelOnce, releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	withHostSyncFn(t, func(ctx context.Context, _ *sql.DB, _ string, _, _ time.Duration, _ bool, _ func(string) (bool, error)) (ops.HostSyncResult, error) {
		mu.Lock()
		calls++
		active++
		if active > maxActive {
			maxActive = active
		}
		stalled := stall
		mu.Unlock()
		defer func() {
			mu.Lock()
			active--
			mu.Unlock()
		}()
		if !stalled {
			return ops.HostSyncResult{Updated: 1}, nil
		}
		// A stalled dependency: it observes cancellation, but the statement
		// already in progress finishes only later.
		<-ctx.Done()
		cancelOnce.Do(func() { close(canceled) })
		<-release
		return ops.HostSyncResult{}, ctx.Err()
	})
	snapshot := func() (int, int, int) {
		mu.Lock()
		defer mu.Unlock()
		return calls, active, maxActive
	}

	first := SyncHosts(nil, SyncOptions{Hosts: []string{host}, HostTimeout: 50 * time.Millisecond})
	if first.Completed || !reflect.DeepEqual(first.Slow, []string{host}) || len(first.Unreachable) != 0 {
		t.Fatalf("stalled sync = %+v, want incomplete slow (unknown), not unreachable", first)
	}
	select {
	case <-canceled:
	case <-time.After(5 * time.Second):
		t.Fatal("expired sync lifetime never canceled the per-host sync")
	}

	second := SyncHosts(nil, SyncOptions{Hosts: []string{host}, HostTimeout: 50 * time.Millisecond})
	if second.Completed || !reflect.DeepEqual(second.Slow, []string{host}) || len(second.Unreachable) != 0 {
		t.Fatalf("pass during unfinished sync = %+v, want incomplete slow (unknown)", second)
	}
	if calls, active, _ := snapshot(); calls != 1 || active != 1 {
		t.Fatalf("pass during unfinished sync started another: calls=%d active=%d", calls, active)
	}

	mu.Lock()
	stall = false
	mu.Unlock()
	releaseOnce.Do(func() { close(release) })
	deadline := time.Now().Add(5 * time.Second)
	for {
		if _, active, _ := snapshot(); active == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("released sync did not return")
		}
		time.Sleep(5 * time.Millisecond)
	}
	// The abandoned sync's claim is released by its own return; give the
	// deferred release a moment after the stub's own bookkeeping.
	var third HostSyncResult
	for {
		third = SyncHosts(nil, SyncOptions{Hosts: []string{host}, HostTimeout: 5 * time.Second})
		if third.Completed || time.Now().After(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if !third.Completed || third.Reached != 1 || third.Updated != 1 {
		t.Fatalf("sync after the stalled one returned = %+v, want a completed observation", third)
	}
	if calls, _, maxActive := snapshot(); calls != 2 || maxActive != 1 {
		t.Fatalf("calls=%d maxActive=%d, want 2 sequential syncs with no overlap", calls, maxActive)
	}
}

func TestSyncHostsPassEndDoesNotCancelWorkerOwnedByLifetime(t *testing.T) {
	const host = "pass-end-host"
	previousLifetime := hostSyncLifetime
	hostSyncLifetime = time.Second
	t.Cleanup(func() { hostSyncLifetime = previousLifetime })
	lifetime, cancelLifetime := context.WithCancel(context.Background())
	defer cancelLifetime()
	started := make(chan struct{})
	canceled := make(chan struct{})
	release := make(chan struct{})
	withHostSyncFn(t, func(ctx context.Context, _ *sql.DB, _ string, _, _ time.Duration, _ bool, _ func(string) (bool, error)) (ops.HostSyncResult, error) {
		close(started)
		<-ctx.Done()
		close(canceled)
		return ops.HostSyncResult{}, ctx.Err()
	})
	passCtx, cancelPass := context.WithCancel(context.Background())
	result := SyncHosts(nil, SyncOptions{Context: passCtx, Lifetime: lifetime, Hosts: []string{host}, HostTimeout: 25 * time.Millisecond})
	if result.Completed {
		t.Fatal("expired pass unexpectedly completed")
	}
	cancelPass()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	select {
	case <-canceled:
		t.Fatal("ending the pass canceled its worker")
	case <-time.After(50 * time.Millisecond):
	}
	close(release)
	cancelLifetime()
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("ending the owner lifetime did not cancel its worker")
	}
}

func TestSyncHostsExplicitContextCancellationStopsWorkerWithoutLifetime(t *testing.T) {
	const host = "explicit-cancel-host"
	previousLifetime := hostSyncLifetime
	hostSyncLifetime = time.Second
	t.Cleanup(func() { hostSyncLifetime = previousLifetime })
	started := make(chan struct{})
	canceled := make(chan struct{})
	withHostSyncFn(t, func(ctx context.Context, _ *sql.DB, _ string, _, _ time.Duration, _ bool, _ func(string) (bool, error)) (ops.HostSyncResult, error) {
		close(started)
		<-ctx.Done()
		close(canceled)
		return ops.HostSyncResult{}, ctx.Err()
	})
	passCtx, cancelPass := context.WithCancel(context.Background())
	result := SyncHosts(nil, SyncOptions{Context: passCtx, Hosts: []string{host}, HostTimeout: 25 * time.Millisecond})
	if result.Completed {
		t.Fatal("expired pass unexpectedly completed")
	}
	cancelPass()
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("worker did not start")
	}
	select {
	case <-canceled:
	case <-time.After(time.Second):
		t.Fatal("explicit cancellation did not stop worker")
	}
}
