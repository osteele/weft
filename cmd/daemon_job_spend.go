package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/secrets"
	"github.com/osteele/weft/internal/syncorch"
)

var (
	// daemonJobSpendInitRetryMin is the first wait after the renewal service
	// fails to resolve its R2 configuration or build its client.
	daemonJobSpendInitRetryMin = 15 * time.Second
	// daemonJobSpendInitRetryMax caps the backoff. R2 settings resolve through
	// mutable secret references that can become available at any time, so the
	// service keeps retrying for the life of the daemon.
	daemonJobSpendInitRetryMax = 5 * time.Minute

	resolveDaemonJobSpendR2Config = syncorch.R2Config
	newDaemonJobSpendR2Client     = r2.New
	runDaemonJobSpendRenewalLoop  = campaign.RunJobSpendRenewals
)

// startDaemonJobSpendRenewals runs the job rental renewal service on its own
// goroutine, independent of provider reconciliation and of the daemon's other
// loops. The returned stop function cancels the service and joins only that
// goroutine, which honors cancellation, so shutdown never waits on provider
// calls that cannot be interrupted. Callers must stop it before closing the
// database.
func startDaemonJobSpendRenewals(parent context.Context, database *sql.DB, cfg *config.Config) func() {
	ctx, cancel := context.WithCancel(parent)
	done := make(chan struct{})
	go func() {
		defer close(done)
		superviseDaemonJobSpendRenewals(ctx, database, cfg)
	}()
	return func() {
		cancel()
		<-done
	}
}

// superviseDaemonJobSpendRenewals builds the R2 client and then runs the
// renewal loop until ctx is cancelled. A failure to resolve the R2
// configuration or to build the client is retried with capped exponential
// backoff, so a secret that is unavailable at startup does not leave funding
// renewals disabled until the daemon restarts.
func superviseDaemonJobSpendRenewals(ctx context.Context, database *sql.DB, cfg *config.Config) {
	if cfg.R2Settings().Bucket == "" {
		slog.Info("job rental renewal service disabled", "reason", "R2 results bucket is not configured")
		return
	}
	delay := daemonJobSpendInitRetryMin
	for {
		objects, err := openDaemonJobSpendR2Client(cfg)
		if err == nil {
			runDaemonJobSpendRenewalLoop(ctx, database, objects)
			return
		}
		slog.Error("job rental renewal service unavailable; will retry",
			"error", secrets.RedactText(err.Error()), "retry_in", delay)
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
		delay = min(delay*2, daemonJobSpendInitRetryMax)
	}
}

func openDaemonJobSpendR2Client(cfg *config.Config) (*r2.Client, error) {
	resolved, err := resolveDaemonJobSpendR2Config(cfg)
	if err != nil {
		return nil, fmt.Errorf("resolve job rental renewal R2 configuration: %w", err)
	}
	objects, err := newDaemonJobSpendR2Client(resolved)
	if err != nil {
		return nil, fmt.Errorf("create job rental renewal R2 client: %w", err)
	}
	return objects, nil
}
