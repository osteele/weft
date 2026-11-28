package cmd

import (
	"context"
	"database/sql"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/r2"
)

const daemonJobSpendTestWait = 5 * time.Second

// stubDaemonJobSpend replaces the renewal service's collaborators and
// restores them when the test ends.
func stubDaemonJobSpend(
	t *testing.T,
	retryMin, retryMax time.Duration,
	resolve func(*config.Config) (r2.Config, error),
	runLoop func(context.Context, *sql.DB, *r2.Client),
) {
	t.Helper()
	origResolve, origNew, origRun := resolveDaemonJobSpendR2Config, newDaemonJobSpendR2Client, runDaemonJobSpendRenewalLoop
	origMin, origMax := daemonJobSpendInitRetryMin, daemonJobSpendInitRetryMax
	t.Cleanup(func() {
		resolveDaemonJobSpendR2Config, newDaemonJobSpendR2Client, runDaemonJobSpendRenewalLoop = origResolve, origNew, origRun
		daemonJobSpendInitRetryMin, daemonJobSpendInitRetryMax = origMin, origMax
	})
	resolveDaemonJobSpendR2Config = resolve
	newDaemonJobSpendR2Client = func(r2.Config) (*r2.Client, error) { return &r2.Client{}, nil }
	runDaemonJobSpendRenewalLoop = runLoop
	daemonJobSpendInitRetryMin, daemonJobSpendInitRetryMax = retryMin, retryMax
}

func daemonJobSpendConfig() *config.Config {
	cfg := &config.Config{}
	cfg.R2.Bucket = "results"
	return cfg
}

func stopWithin(t *testing.T, stop func(), what string) {
	t.Helper()
	stopped := make(chan struct{})
	go func() {
		stop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(daemonJobSpendTestWait):
		t.Fatalf("%s: stop did not return within %s", what, daemonJobSpendTestWait)
	}
}

// A secret that is unavailable at daemon start must not leave renewals disabled
// until the daemon restarts: initialization is retried until it succeeds.
func TestDaemonJobSpendRenewalsRetryUntilR2Resolves(t *testing.T) {
	var resolveCalls atomic.Int32
	started := make(chan struct{})
	stubDaemonJobSpend(t, time.Millisecond, 2*time.Millisecond,
		func(*config.Config) (r2.Config, error) {
			if resolveCalls.Add(1) <= 2 {
				return r2.Config{}, errors.New("secret reference unavailable")
			}
			return r2.Config{}, nil
		},
		func(ctx context.Context, _ *sql.DB, _ *r2.Client) {
			close(started)
			<-ctx.Done()
		},
	)
	stop := startDaemonJobSpendRenewals(context.Background(), nil, daemonJobSpendConfig())
	select {
	case <-started:
	case <-time.After(daemonJobSpendTestWait):
		t.Fatal("renewal loop never started after R2 configuration became available")
	}
	if got := resolveCalls.Load(); got != 3 {
		t.Fatalf("R2 configuration resolved %d times, want 3 (two failures, then success)", got)
	}
	stopWithin(t, stop, "running renewal loop")
}

// Shutdown joins only the renewal service, and cancellation interrupts a retry
// wait, so a stop never waits out the backoff.
func TestDaemonJobSpendRenewalsStopInterruptsRetryBackoff(t *testing.T) {
	attempted := make(chan struct{}, 1)
	var loopStarted atomic.Bool
	stubDaemonJobSpend(t, time.Hour, time.Hour,
		func(*config.Config) (r2.Config, error) {
			select {
			case attempted <- struct{}{}:
			default:
			}
			return r2.Config{}, errors.New("secret reference unavailable")
		},
		func(context.Context, *sql.DB, *r2.Client) { loopStarted.Store(true) },
	)
	stop := startDaemonJobSpendRenewals(context.Background(), nil, daemonJobSpendConfig())
	select {
	case <-attempted:
	case <-time.After(daemonJobSpendTestWait):
		t.Fatal("renewal service never attempted initialization")
	}
	stopWithin(t, stop, "service waiting in its retry backoff")
	if loopStarted.Load() {
		t.Fatal("renewal loop ran although R2 initialization never succeeded")
	}
}

func TestDaemonJobSpendRenewalsDisabledWithoutBucket(t *testing.T) {
	var resolveCalls atomic.Int32
	var loopStarted atomic.Bool
	stubDaemonJobSpend(t, time.Millisecond, time.Millisecond,
		func(*config.Config) (r2.Config, error) {
			resolveCalls.Add(1)
			return r2.Config{}, nil
		},
		func(context.Context, *sql.DB, *r2.Client) { loopStarted.Store(true) },
	)
	stop := startDaemonJobSpendRenewals(context.Background(), nil, &config.Config{})
	stopWithin(t, stop, "disabled service")
	if resolveCalls.Load() != 0 || loopStarted.Load() {
		t.Fatalf("service without a results bucket touched R2 (resolve calls=%d, loop started=%t)", resolveCalls.Load(), loopStarted.Load())
	}
}
