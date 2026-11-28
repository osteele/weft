package syncorch

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/ssh"
)

type HostSyncResult struct {
	Updated     int
	Reached     int
	Unreachable []string // hosts that produced a hard connection failure (offline)
	Slow        []string // hosts that produced a non-connection error or hit our deadline (alive but unresponsive within budget)
	Warnings    []string
	Completed   bool
}

// hostSyncFn is the per-host sync entry point. Overridden in tests. ctx ends
// when the per-host budget expires or the caller cancels; the sync stops at
// its next cancellation point.
var hostSyncFn = syncHostWithTimeoutDetailed

// hostSyncLifetime bounds how long a per-host sync may run. The caller's
// host budget only ends its wait: dispatch work already under way may finish
// within this longer, existing full-sync bound, while the per-host claim
// keeps later passes from overlapping it. Tests shorten it.
var hostSyncLifetime = NormalHostTimeout

// hostDiscoveryLifetime bounds the scans that choose which hosts a pass
// syncs. Like each host's sync, discovery does not spend the caller's wait
// budget: on a loaded controller the scans alone can outlast it, and a pass
// that stopped at discovery would sync no host at all for as long as the load
// lasted. Explicit cancellation still stops discovery. Tests shorten it.
var hostDiscoveryLifetime = NormalHostTimeout

// hostSyncKey identifies one host's sync against one database handle.
type hostSyncKey struct {
	database *sql.DB
	host     string
}

// hostSyncsInFlight holds the per-host syncs that have not returned yet. A
// sync whose budget expired is reported as unknown immediately, but a
// statement or remote call it already started finishes before the sync
// observes its canceled context. Until then a later pass must not start a
// second sync of the same host: overlapping abandoned syncs accumulate,
// compete with placement and the next observation for the same database
// pool, and none of them reaches the runner observation.
var hostSyncsInFlight = struct {
	mu      sync.Mutex
	running map[hostSyncKey]struct{}
}{running: make(map[hostSyncKey]struct{})}

// claimHostSync reserves host for one sync on database. ok is false while an
// earlier sync of the same host is still running.
func claimHostSync(database *sql.DB, host string) (release func(), ok bool) {
	key := hostSyncKey{database: database, host: host}
	hostSyncsInFlight.mu.Lock()
	defer hostSyncsInFlight.mu.Unlock()
	if _, running := hostSyncsInFlight.running[key]; running {
		return nil, false
	}
	hostSyncsInFlight.running[key] = struct{}{}
	return func() {
		hostSyncsInFlight.mu.Lock()
		delete(hostSyncsInFlight.running, key)
		hostSyncsInFlight.mu.Unlock()
	}, true
}

func SyncHosts(database *sql.DB, opts SyncOptions) HostSyncResult {
	ctx := opts.Context
	if ctx == nil {
		ctx = context.Background()
	}
	result := HostSyncResult{Completed: true}
	hosts := uniqueHosts(opts.Hosts)
	if len(hosts) == 0 {
		discoveryCtx, cancelDiscovery := hostDiscoveryContext(ctx, opts.Lifetime)
		var err error
		hosts, err = DefaultSyncHosts(discoveryCtx, database)
		cancelDiscovery()
		if err != nil {
			result.Completed = false
			result.Warnings = append(result.Warnings, fmt.Sprintf("Warning: host discovery incomplete; unobserved hosts remain unknown: %v", err))
			if errors.Is(ctx.Err(), context.Canceled) || (opts.Lifetime != nil && opts.Lifetime.Err() != nil) {
				return result
			}
		}
	}
	if len(hosts) == 0 {
		return result
	}

	sshTimeout := opts.SSHTimeout
	if sshTimeout <= 0 {
		sshTimeout = FastSSHTimeout
	}
	hostTimeout := opts.HostTimeout
	if hostTimeout <= 0 {
		if opts.StartQueueRunner {
			hostTimeout = NormalHostTimeout
		} else {
			hostTimeout = FastHostTimeout
		}
	}

	var mu sync.Mutex
	var wg sync.WaitGroup

	for _, host := range hosts {
		host := host
		wg.Add(1)
		go func() {
			defer wg.Done()
			release, claimed := claimHostSync(database, host)
			if !claimed {
				// The previous sync of this host has not stopped. Its state
				// stays unknown rather than being reported as unreachable,
				// and no second sync competes with it.
				mu.Lock()
				result.Completed = false
				result.Slow = append(result.Slow, host)
				if opts.Verbose {
					result.Warnings = append(result.Warnings, fmt.Sprintf("Warning: previous sync of %s is still finishing; its state remains unknown", host))
				}
				mu.Unlock()
				return
			}
			// The sync's lifetime starts with its own work, so slow host
			// discovery cannot consume it. The caller's budget and deadline
			// end only this pass's wait; explicit cancellation (shutdown)
			// also stops the sync itself.
			lifetime := max(hostTimeout, hostSyncLifetime)
			hostCtx, cancelHost := context.WithTimeout(context.WithoutCancel(ctx), lifetime)
			lifetimeCtx := opts.Lifetime
			cancelOnlyOnExplicit := false
			if lifetimeCtx == nil {
				lifetimeCtx = ctx
				cancelOnlyOnExplicit = true
			}
			stopCancelPropagation := context.AfterFunc(lifetimeCtx, func() {
				if !cancelOnlyOnExplicit || errors.Is(lifetimeCtx.Err(), context.Canceled) {
					cancelHost()
				}
			})
			done := make(chan struct {
				res ops.HostSyncResult
				err error
			}, 1)
			// Read the seam once, here: the worker can outlive this pass, and must
			// not observe a later reassignment of hostSyncFn.
			syncFn := hostSyncFn
			go func() {
				// The claim is released only when the sync itself returns,
				// not when this pass stops waiting for it.
				defer release()
				defer cancelHost()
				defer stopCancelPropagation()
				res, err := syncFn(hostCtx, database, host, sshTimeout, hostTimeout, opts.StartQueueRunner, opts.EnsureQueueRunner)
				done <- struct {
					res ops.HostSyncResult
					err error
				}{res: res, err: err}
			}()

			wait := time.NewTimer(hostTimeout)
			defer wait.Stop()
			select {
			case out := <-done:
				mu.Lock()
				defer mu.Unlock()
				if out.err != nil {
					result.Completed = false
					if ssh.IsConnectionError(out.err.Error()) {
						result.Unreachable = append(result.Unreachable, host)
					} else {
						result.Slow = append(result.Slow, host)
						if opts.Verbose {
							result.Warnings = append(result.Warnings, fmt.Sprintf("Warning: quick sync %s failed: %v", host, out.err))
						}
					}
					return
				}
				result.Updated += out.res.Updated
				result.Reached++
				result.Warnings = append(result.Warnings, HostSyncWarnings(host, out.res)...)
			case <-wait.C:
				// The host budget expired: its state is unknown for this
				// pass. The sync continues within its lifetime bound and
				// keeps its claim until it returns.
				mu.Lock()
				result.Completed = false
				result.Slow = append(result.Slow, host)
				mu.Unlock()
			case <-ctx.Done():
				// The caller stopped waiting (deadline or cancellation).
				mu.Lock()
				result.Completed = false
				result.Slow = append(result.Slow, host)
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return result
}

func syncHostWithTimeoutDetailed(ctx context.Context, database *sql.DB, host string, timeout, sourceTimeout time.Duration, startQueueRunner bool, ensureQueueRunner func(string) (bool, error)) (ops.HostSyncResult, error) {
	onQueueStart := func(string) (bool, error) { return false, nil }
	if startQueueRunner && ensureQueueRunner != nil {
		onQueueStart = ensureQueueRunner
	}
	return ops.SyncHost(database, host, ops.HostSyncOptions{
		Context:       ctx,
		Timeout:       timeout,
		SourceTimeout: sourceTimeout,
		SkipSamples:   true,
		UseBatchSync:  true,
		NoQueueStart:  !startQueueRunner,
		Logger:        ops.NewSilentSyncLogger(),
	}, onQueueStart)
}

// HostSyncWarnings formats recoverable host-sync errors for every CLI entry point.
func HostSyncWarnings(host string, result ops.HostSyncResult) []string {
	var warnings []string
	if result.QueueDispatchError != "" {
		warnings = append(warnings, fmt.Sprintf("Warning: some queued jobs could not be dispatched on %s: %s", host, result.QueueDispatchError))
	}
	if result.QueueRunnerError != "" {
		warnings = append(warnings, fmt.Sprintf("Warning: queue runner error on %s: %s", host, result.QueueRunnerError))
	}
	return warnings
}

// DefaultSyncHosts returns the hosts a sync pass visits when none are named:
// hosts with active jobs, R2-pull hosts whose finished jobs' publication may
// still settle, and cordoned hosts whose cordon is due for delivery to their
// runner (see ops.HostsAwaitingAdmissionDelivery). Independent scans retain
// confirmed hosts alongside an error when another scan fails; callers must not
// treat that set as exhaustive.
func DefaultSyncHosts(ctx context.Context, database *sql.DB) ([]string, error) {
	hosts, activeErr := db.ListUniqueActiveHosts(ctx, database)
	if ctx.Err() != nil {
		return uniqueHosts(hosts), errors.Join(activeErr, ctx.Err())
	}
	now := time.Now()
	settling, settlingErr := ops.HostsWithSettlingPublication(ctx, database, now)
	hosts = append(hosts, settling...)
	admitting, admissionErr := ops.HostsAwaitingAdmissionDelivery(ctx, database, now)
	connectivity, connectivityErr := ops.HostsWithConnectivityCordon(ctx, database)
	return uniqueHosts(append(append(hosts, admitting...), connectivity...)), errors.Join(activeErr, settlingErr, admissionErr, connectivityErr)
}

func uniqueHosts(hosts []string) []string {
	seen := make(map[string]struct{}, len(hosts))
	out := make([]string, 0, len(hosts))
	for _, host := range hosts {
		if host == "" {
			continue
		}
		if _, ok := seen[host]; ok {
			continue
		}
		seen[host] = struct{}{}
		out = append(out, host)
	}
	return out
}

// hostDiscoveryContext bounds host discovery by hostDiscoveryLifetime rather
// than the caller's wait budget. It ends early when the owner's lifetime ends
// or the caller explicitly cancels; the cancellation watch on the caller's
// context stays armed only until that context's deadline, so a lifetime that
// outlives the pass is what stops discovery during a later shutdown.
func hostDiscoveryContext(ctx, lifetime context.Context) (context.Context, context.CancelFunc) {
	parent := context.WithoutCancel(ctx)
	if lifetime != nil {
		parent = lifetime
	}
	discoveryCtx, cancel := context.WithTimeout(parent, hostDiscoveryLifetime)
	stop := context.AfterFunc(ctx, func() {
		if errors.Is(ctx.Err(), context.Canceled) {
			cancel()
		}
	})
	return discoveryCtx, func() {
		stop()
		cancel()
	}
}
