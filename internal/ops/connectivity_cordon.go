package ops

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/oplog"
)

// Connectivity cordon.
//
// An inventory host whose runner state has gone unobserved for a sustained
// period cannot dispatch (its capabilities are unknown), so work queued on it
// waits indefinitely. This pass cordons such a host and returns its queued
// non-pool jobs to the unplaced pool; the cordon lifts on its own once the host
// has been observed continuously for a stable period.
//
// Only a cordon this pass applied (reason prefix connectivityAutoCordonReason)
// is ever lifted. An operator's cordon, or any other writer's, carries another
// reason and is left alone, so an explicit `weft instance cordon` issued while
// this cordon is active replaces its reason and ends automatic control.

const (
	// connectivityCordonAfter is how long a host that was observed before must
	// stay unobserved before it is cordoned.
	connectivityCordonAfter = 30 * time.Minute

	// connectivityFreshness is the age under which a runner observation counts
	// as current.
	connectivityFreshness = 10 * time.Minute

	// connectivityStableFor is how long a host must remain fresh, with no stale
	// pass in between, before its connectivity cordon lifts. A host that flaps
	// restarts the clock.
	connectivityStableFor = 15 * time.Minute

	// connectivityStaleRecordEvery throttles the stale-pass record that drives
	// the flap clock.
	connectivityStaleRecordEvery = time.Minute

	// connectivityClockSkew is how far ahead of this machine a host's own
	// heartbeat stamp may be and still count as an observation. A larger skew
	// is a host clock fault and is not handled.
	connectivityClockSkew = 5 * time.Minute

	// connectivityAutoCordonReason prefixes cordons this pass applied.
	connectivityAutoCordonReason = "host unreachable (auto)"
)

// ConnectivityCordonReport counts what one connectivity pass did.
type ConnectivityCordonReport struct {
	Cordoned   int
	Lifted     int
	Suppressed bool
}

// HandleHostConnectivity cordons inventory hosts whose runner observation has
// been stale beyond connectivityCordonAfter and lifts connectivity cordons
// whose host has been stable for connectivityStableFor.
//
// A host never observed is unknown, not lost, and is not cordoned. When no
// other host has a current observation, this machine's own network is the more
// likely failure, so cordoning is suppressed and no stale evidence is recorded.
func HandleHostConnectivity(ctx context.Context, database *sql.DB, now time.Time) (ConnectivityCordonReport, error) {
	var report ConnectivityCordonReport
	if database == nil {
		return report, nil
	}
	states, err := db.ListHostAgentStates(database)
	if err != nil {
		return report, fmt.Errorf("list host agent states: %w", err)
	}
	fresh := func(observedAt int64) bool {
		if observedAt == 0 {
			return false
		}
		age := now.Sub(time.Unix(observedAt, 0))
		return age >= -connectivityClockSkew && age <= connectivityFreshness
	}
	freshHosts := 0
	for _, s := range states {
		if fresh(s.RunningObservedAt) {
			freshHosts++
		}
	}
	// The runner observation advances only while a host is being synced, which
	// the daemon does for hosts with work waiting. An idle host's old
	// observation is not evidence of loss, so only a host with active work (or
	// one this pass already cordoned, which is synced to observe recovery) is
	// judged.
	activeHosts, err := db.ListUniqueActiveHosts(ctx, database)
	if err != nil {
		return report, fmt.Errorf("list active hosts: %w", err)
	}
	active := make(map[string]bool, len(activeHosts))
	for _, h := range activeHosts {
		active[h] = true
	}
	log := slog.Default()
	var errs []error
	for _, s := range states {
		if err := ctx.Err(); err != nil {
			return report, err
		}
		host := strings.TrimSpace(s.Host)
		if host == "" || s.RunningObservedAt == 0 {
			continue
		}
		cordoned, reason, err := db.IsInventoryExecutionTargetCordoned(ctx, database, host)
		if err != nil {
			errs = append(errs, fmt.Errorf("cordon lookup %s: %w", host, err))
			continue
		}
		ours := cordoned && strings.HasPrefix(reason, connectivityAutoCordonReason)
		if !ours && !active[host] {
			continue
		}
		isFresh := fresh(s.RunningObservedAt)
		age := now.Sub(time.Unix(s.RunningObservedAt, 0))
		if !ours {
			// An observation is only expected to advance while the host has had
			// work to sync. A host that just received work may hold an old
			// observation from its idle period, so staleness is measured from
			// the older of the observation and the time the host's longest-
			// waiting active job was queued on it (per attempt, so a re-placed
			// job counts from its placement here, not its creation).
			workAge, known, err := oldestActiveJobAge(ctx, database, host, now)
			if err != nil {
				errs = append(errs, fmt.Errorf("active jobs %s: %w", host, err))
				continue
			}
			if !known {
				continue
			}
			if workAge < age {
				age = workAge
			}
		}

		if isFresh {
			if !ours {
				continue
			}
			lastStale, err := db.LastHostEventAt(database, db.EventHostConnectivityStale, host)
			if err != nil {
				errs = append(errs, fmt.Errorf("stale clock %s: %w", host, err))
				continue
			}
			since := lastStale
			if targets, err := db.ListExecutionTargetsCached(database); err == nil {
				for _, t := range targets {
					if t != nil && t.Host == host && t.Kind == db.ExecutionTargetInventoryHost && t.CordonedAt != nil && *t.CordonedAt > since {
						since = *t.CordonedAt
					}
				}
			}
			if now.Unix()-since < int64(connectivityStableFor/time.Second) {
				continue
			}
			if err := db.SetInventoryExecutionTargetCordoned(database, host, false, ""); err != nil {
				errs = append(errs, fmt.Errorf("lift connectivity cordon %s: %w", host, err))
				continue
			}
			report.Lifted++
			oplog.Log("host.connectivity_uncordon", oplog.WithHost(host), oplog.WithDetail("observed continuously"))
			continue
		}

		if age < connectivityCordonAfter {
			// A host under this cordon that drops out for less than the cordon
			// bound is still evidence against lifting it: record it so the
			// stable window restarts.
			if ours && freshHosts > 0 {
				if err := recordConnectivityStale(database, host, now); err != nil {
					errs = append(errs, err)
				}
			}
			continue
		}
		// Suspect the observer first: with no current observation of any host,
		// the stale reading says nothing about this one.
		if freshHosts == 0 {
			report.Suppressed = true
			oplog.Log("host.connectivity_suppressed", oplog.WithHost(host), oplog.WithDetail("no host has a current observation; suspecting local network"))
			continue
		}
		if err := recordConnectivityStale(database, host, now); err != nil {
			errs = append(errs, err)
		}
		if !cordoned {
			why := fmt.Sprintf("%s: runner state unobserved for %s; re-placing queued jobs", connectivityAutoCordonReason, age.Truncate(time.Minute))
			if err := db.SetInventoryExecutionTargetCordoned(database, host, true, why); err != nil {
				errs = append(errs, fmt.Errorf("connectivity cordon %s: %w", host, err))
				continue
			}
			report.Cordoned++
			oplog.Log("host.connectivity_cordon", oplog.WithHost(host), oplog.WithDetailf("runner state unobserved for %s", age.Truncate(time.Minute)))
		}
		if moved := unplaceQueuedInventoryJobsOnHostFor(database, host, log, "host unreachable", "runner state unobserved"); moved > 0 {
			oplog.Log("host.connectivity_replan", oplog.WithHost(host), oplog.WithDetailf("re-placed %d queued job(s)", moved))
		}
	}
	if len(errs) > 0 {
		return report, fmt.Errorf("connectivity cordon: %v", errs)
	}
	return report, nil
}

// recordConnectivityStale records that host was found unobserved, at most once
// per connectivityStaleRecordEvery.
func recordConnectivityStale(database *sql.DB, host string, now time.Time) error {
	lastStale, err := db.LastHostEventAt(database, db.EventHostConnectivityStale, host)
	if err != nil {
		return fmt.Errorf("stale clock %s: %w", host, err)
	}
	if now.Unix()-lastStale < int64(connectivityStaleRecordEvery/time.Second) {
		return nil
	}
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		OccurredAt: now.Unix(),
		EventKind:  db.EventHostConnectivityStale,
		Detail:     host,
	}); err != nil {
		return fmt.Errorf("record stale %s: %w", host, err)
	}
	return nil
}

// HostsWithConnectivityCordon returns the hosts under a connectivity cordon.
// They must be synced even with no work assigned: the sync is what publishes
// the runner observation that lets the cordon lift.
func HostsWithConnectivityCordon(ctx context.Context, database *sql.DB) ([]string, error) {
	rows, err := database.QueryContext(ctx,
		`SELECT host FROM execution_targets
		  WHERE kind = ? AND cordoned = 1 AND substr(COALESCE(cordon_reason, ''), 1, ?) = ?`,
		string(db.ExecutionTargetInventoryHost), len(connectivityAutoCordonReason), connectivityAutoCordonReason)
	if err != nil {
		return nil, fmt.Errorf("list connectivity-cordoned hosts: %w", err)
	}
	defer rows.Close()
	var hosts []string
	for rows.Next() {
		var host string
		if err := rows.Scan(&host); err != nil {
			return nil, fmt.Errorf("scan connectivity-cordoned host: %w", err)
		}
		hosts = append(hosts, host)
	}
	return hosts, rows.Err()
}

// oldestActiveJobAge returns how long the host's longest-waiting active job
// has been queued on it. known is false when no active job carries a queue time, in which case no
// evidence about how long the host has had work is available.
func oldestActiveJobAge(ctx context.Context, database *sql.DB, host string, now time.Time) (age time.Duration, known bool, err error) {
	jobs, err := db.ListJobsForReconciliation(ctx, database, host)
	if err != nil {
		return 0, false, err
	}
	for _, job := range jobs {
		if job == nil || job.QueuedAt <= 0 {
			continue
		}
		a := now.Sub(time.Unix(job.QueuedAt, 0))
		if !known || a > age {
			age, known = a, true
		}
	}
	return age, known, nil
}
