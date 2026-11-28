package syncorch

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/cloudproviders"
	"github.com/osteele/weft/internal/cloudsync"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/degraded"
	"github.com/osteele/weft/internal/r2"
)

type CloudSyncOptions struct {
	// Context bounds the work. If nil, context.Background() is used. When
	// Timeout is also set, an inner ctx with that deadline is derived.
	Context     context.Context
	Timeout     time.Duration
	Verbose     bool
	Reconciler  any
	Clients     []any
	R2Client    any
	SyncResults bool
	SkipOpslogs bool

	LeaseScope string
	LeaseOwner string
	LeaseTTL   time.Duration
	// DisableLease bypasses the default cloud reconcile lease. This is for
	// tests and narrow maintenance paths; normal callers should share the
	// global lease so only one process contacts providers at a time.
	DisableLease bool
}

type CloudSyncResult struct {
	Updated         int
	ReconcileResult *campaign.ReconcileResult
	Completed       bool
	Warnings        []string
}

var (
	leaseOwnerOnce sync.Once
	leaseOwnerVal  string
)

const (
	DefaultCloudSyncLeaseScope = "sync:cloud:reconcile"
	DefaultCloudSyncLeaseTTL   = 180 * time.Second
)

// cloudSyncLeaseMu prevents this process from reacquiring its own live lease
// while a timed-out worker is still draining in-flight provider calls.
var cloudSyncLeaseMu sync.Mutex

func SyncCloud(cfg *config.Config, database *sql.DB, opts CloudSyncOptions) CloudSyncResult {
	parent := opts.Context
	if parent == nil {
		parent = context.Background()
	}
	if opts.Timeout <= 0 {
		result := syncCloud(parent, cfg, database, opts)
		result.Completed = true
		return result
	}
	ctx, cancel := context.WithTimeout(parent, opts.Timeout)
	done := make(chan CloudSyncResult, 1)
	go func() {
		defer cancel()
		done <- syncCloud(ctx, cfg, database, opts)
	}()
	select {
	case result := <-done:
		result.Completed = true
		return result
	case <-ctx.Done():
		// Caller is unblocked immediately; the worker drains in the background
		// once it observes ctx cancellation.
		return CloudSyncResult{
			Completed: false,
			Warnings:  []string{degraded.CloudSyncTimedOutWaitingForDB(opts.Timeout.String())},
		}
	}
}

func syncCloud(ctx context.Context, cfg *config.Config, database *sql.DB, opts CloudSyncOptions) CloudSyncResult {
	leaseScope := opts.LeaseScope
	if leaseScope == "" && !opts.DisableLease && database != nil {
		leaseScope = DefaultCloudSyncLeaseScope
	}
	if leaseScope != "" {
		if !cloudSyncLeaseMu.TryLock() {
			return CloudSyncResult{
				Completed: true,
				Warnings:  []string{"cloud sync skipped while a previous lease-owning pass is draining"},
			}
		}
		defer cloudSyncLeaseMu.Unlock()
	}

	if cfg == nil {
		cfg = &config.Config{}
	}
	reconciler, _ := opts.Reconciler.(*campaign.Reconciler)
	if reconciler == nil {
		reconciler = campaign.NewReconciler()
	}

	clients := cloudClients(opts.Clients)
	r2Client, _ := opts.R2Client.(*r2.Client)
	if len(clients) == 0 {
		discovery := cloudproviders.Discover(cfg)
		clients = discovery.Clients
		// Discovery builds fresh clients each pass; the reconciler's last-good
		// listings are keyed by account identity, and only providers the
		// configuration no longer attempts are retired. Unreachable ones stay
		// unknown with their original observation age.
		reconciler.ForgetUnconfiguredProviderListings(discovery.ConfiguredProviders())
	}
	// r2Warnings carry an explicit broken-reference or unreadable-credential
	// failure out of this function: silent nilR2Client fallback hid a
	// configured-but-broken R2 source from every nonverbose daemon/status
	// caller, while unrelated providers kept syncing as though nothing
	// referenced R2 evidence.
	var r2Warnings []string
	if r2Client == nil && cfg.R2Settings().Bucket != "" && cfg.R2Settings().AccessKeyID != "" {
		r2Cfg, err := R2Config(cfg)
		if err != nil {
			if opts.Verbose {
				fmt.Fprintf(os.Stderr, "Warning: %v\n", err)
			}
			r2Warnings = append(r2Warnings, fmt.Sprintf("R2 credentials: %v", err))
			slog.Warn("R2 credential resolution failed; results sync disabled this round", "component", "sync", "error", err)
		} else {
			c, err := r2.New(r2Cfg)
			if err == nil {
				r2Client = c
			} else {
				if opts.Verbose {
					fmt.Fprintf(os.Stderr, "Warning: R2 client: %v\n", err)
				}
				r2Warnings = append(r2Warnings, fmt.Sprintf("R2 client: %v", err))
				slog.Warn("R2 client build failed; results sync disabled this round", "component", "sync", "error", err)
			}
		}
	}

	if leaseScope != "" {
		owner := opts.LeaseOwner
		if owner == "" {
			owner = cloudSyncOwner()
		}
		ttl := opts.LeaseTTL
		if ttl <= 0 {
			ttl = DefaultCloudSyncLeaseTTL
		}
		ok, err := db.AcquireAutoLease(ctx, database, leaseScope, owner, ttl)
		if err != nil {
			slog.Warn("cloud sync lease error; running database-only fallback", "component", "sync", "scope", leaseScope, "error", err)
			warnings := []string{fmt.Sprintf("cloud sync lease error: %v", err)}
			res := syncCloudWithClients(ctx, database, reconciler, nil, nil, opts, cfg)
			res.Warnings = append(res.Warnings, warnings...)
			res.Warnings = append(res.Warnings, r2Warnings...)
			return res
		}
		if !ok {
			// Another process holding the lease is the ordinary steady state
			// whenever the daemon is up, and this runs once per sync tick, so
			// it belongs below the level that reaches a foreground terminal.
			slog.Debug("cloud sync lease held; running database-only fallback", "component", "sync", "scope", leaseScope)
			res := syncCloudWithClients(ctx, database, reconciler, nil, nil, opts, cfg)
			res.Warnings = append(res.Warnings, r2Warnings...)
			return res
		}
		// Calls already in flight cannot be interrupted: cloud.Client has no
		// context parameter. Each subsequent provider operation checks passCtx.
		// Renewal is detached from the pass deadline and remains active until
		// the worker joins; only then is the lease released.
		passCtx, cancelPass := context.WithCancel(ctx)
		renewCtx, cancelRenewal := context.WithCancel(context.WithoutCancel(ctx))
		stopRenewal := db.KeepAutoLease(renewCtx, database, leaseScope, owner, ttl, func() {
			slog.Warn("cloud sync lease lost; stopping the pass", "component", "sync", "scope", leaseScope)
			cancelPass()
		})
		defer func() {
			stopRenewal()
			cancelRenewal()
			cancelPass()
			_ = db.ReleaseAutoLease(database, leaseScope, owner)
		}()
		ctx = passCtx
	}

	res := syncCloudWithClients(ctx, database, reconciler, clients, r2Client, opts, cfg)
	res.Warnings = append(res.Warnings, r2Warnings...)
	// A reconcile canceled by its deadline returns too, having skipped the
	// instance checks it had not reached. Recording it would make the last
	// cloud sync look fresh while no watchdog ran.
	if res.Completed && ctx.Err() == nil && database != nil {
		if err := db.RecordCloudSync(database, time.Now()); err != nil {
			slog.Debug("failed to record cloud sync time", "component", "sync", "error", err)
		}
	}
	return res
}

func syncCloudWithClients(ctx context.Context, database *sql.DB, reconciler *campaign.Reconciler, clients []cloud.Client, r2Client *r2.Client, opts CloudSyncOptions, cfg *config.Config) CloudSyncResult {
	syncResults := func(context.Context) int { return 0 }
	if opts.SyncResults {
		syncResults = func(ctx context.Context) int {
			return SyncCloudJobResultsWithOptions(ctx, cfg, database, opts.Verbose, CloudJobResultsOptions{
				SyncOpslogs: !opts.SkipOpslogs,
			})
		}
	}
	result := cloudsync.SyncState(ctx, database, reconciler, clients, r2Client, syncResults)
	if opts.Verbose && result.ReconcileResult != nil && result.ReconcileResult.Reconciled > 0 {
		fmt.Printf("Reconciled %d cloud instance(s)\n", result.ReconcileResult.Reconciled)
	}
	return CloudSyncResult{Updated: result.Updated, ReconcileResult: result.ReconcileResult, Completed: true}
}

func cloudClients(in []any) []cloud.Client {
	if len(in) == 0 {
		return nil
	}
	out := make([]cloud.Client, 0, len(in))
	for _, v := range in {
		client, ok := v.(cloud.Client)
		if ok {
			out = append(out, client)
		}
	}
	return out
}

func cloudSyncOwner() string {
	leaseOwnerOnce.Do(func() {
		host, _ := os.Hostname()
		if host == "" {
			host = "unknown-host"
		}
		leaseOwnerVal = fmt.Sprintf("%s:%d:%d", host, os.Getpid(), time.Now().UnixNano())
	})
	return leaseOwnerVal
}
