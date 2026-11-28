package orchestration

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/oplog"
)

const (
	// maxAutomaticPoolMovesPerPass bounds how many queued jobs one pass asks
	// ExecuteAutomaticPoolMove to relocate; each call may run the SDK and
	// consumer qualification for several candidates.
	maxAutomaticPoolMovesPerPass = 2
	// automaticPoolMoveFailureCooldown keeps a job whose move recently failed
	// out of relocation, so a refusing destination is not retried every pass.
	automaticPoolMoveFailureCooldown = 30 * time.Minute
)

// AutomaticPoolPassReport summarizes one RelocateCordonedPoolJobs pass.
type AutomaticPoolPassReport struct {
	Recovery RecoveryReport
	// DrainingHosts counts inventory hosts whose cordon is positively
	// acknowledged at its current generation.
	DrainingHosts int
	// Attempted counts ExecuteAutomaticPoolMove calls; Opened those that
	// opened a handoff; Refused those that did not.
	Attempted int
	Opened    int
	Refused   int
}

// Progress is the number of durable changes the pass made: handoffs that
// advanced during recovery plus handoffs opened.
func (r AutomaticPoolPassReport) Progress() int {
	return r.Recovery.Advanced + r.Opened
}

// RelocateCordonedPoolJobs is one bounded automatic pool relocation pass. It
// first resumes every outstanding handoff (RecoverAutomaticMoves). Then, for
// each inventory host whose cordon is positively acknowledged at its current
// generation, it selects queued (never running) jobs that carry a host
// placement intent and are not already moving, and asks
// ExecuteAutomaticPoolMove (the placement gate plus the acknowledged source
// generation) to open a handoff for at most maxAutomaticPoolMovesPerPass of
// them. Each opened handoff is advanced once so its held destination add is
// published in the same pass. Nothing here stops or kills any work.
func RelocateCordonedPoolJobs(ctx context.Context, deps AutomaticMoveDeps, cfg *config.Config, scoped, moving map[int64]struct{}) (AutomaticPoolPassReport, error) {
	var report AutomaticPoolPassReport
	recovery, recoveryErr := RecoverAutomaticMoves(ctx, deps)
	report.Recovery = recovery
	if errors.Is(recoveryErr, ErrAutomaticMoveDepsIncomplete) {
		return report, recoveryErr
	}
	errs := []error{recoveryErr}
	hosts, err := acknowledgedDrainHosts(ctx, deps.DB)
	if err != nil {
		return report, errors.Join(append(errs, err)...)
	}
	report.DrainingHosts = len(hosts)
	if len(hosts) == 0 {
		return report, errors.Join(errs...)
	}
	cooling, err := db.JobIDsWithRecentFailedMoveIntents(deps.DB, deps.Now().Add(-automaticPoolMoveFailureCooldown), 1)
	if err != nil {
		return report, errors.Join(append(errs, fmt.Errorf("list recently failed moves: %w", err))...)
	}
	refused, err := db.JobIDsWithRecentEvent(deps.DB, db.EventAutomaticPoolMoveRefused, deps.Now().Add(-automaticPoolMoveFailureCooldown))
	if err != nil {
		return report, errors.Join(append(errs, fmt.Errorf("list recently refused moves: %w", err))...)
	}
	for id := range refused {
		cooling[id] = struct{}{}
	}
	// Recovery may have resolved handoffs since the caller computed moving;
	// jobs with an open move intent now are read again.
	open, err := db.JobIDsWithOpenMoveIntents(deps.DB)
	if err != nil {
		return report, errors.Join(append(errs, fmt.Errorf("list open move intents: %w", err))...)
	}
	for _, host := range hosts {
		if report.Attempted >= maxAutomaticPoolMovesPerPass {
			break
		}
		jobs, err := db.ListJobsByStatuses(deps.DB, []string{db.StatusQueued}, host, "", 0, nil, "")
		if err != nil {
			errs = append(errs, fmt.Errorf("list queued jobs on draining host %s: %w", host, err))
			continue
		}
		for _, job := range jobs {
			if report.Attempted >= maxAutomaticPoolMovesPerPass {
				break
			}
			if !automaticPoolCandidate(job, host, scoped, moving, open, cooling) {
				continue
			}
			if err := ctx.Err(); err != nil {
				return report, errors.Join(append(errs, err)...)
			}
			report.Attempted++
			target, err := ExecuteAutomaticPoolMove(ctx, deps.DB, nil, cfg, job.ID)
			if err != nil {
				report.Refused++
				if recordErr := db.InsertLifecycleEvent(deps.DB, &db.LifecycleEvent{
					OccurredAt: deps.Now().Unix(),
					EventKind:  db.EventAutomaticPoolMoveRefused,
					JobID:      job.ID,
					Detail:     host,
					ErrorText:  err.Error(),
				}); recordErr != nil {
					errs = append(errs, fmt.Errorf("record refused move for job %d: %w", job.ID, recordErr))
				}
				oplog.LogJob("auto_pilot.pool_relocation.skip", job.ID, host, oplog.WithError(err))
				continue
			}
			report.Opened++
			oplog.LogJob("auto_pilot.pool_relocation.opened", job.ID, host,
				oplog.WithDetail("automatic handoff opened toward held destination "+target))
			if err := advanceOpenedAutomaticMove(ctx, deps, job.ID); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return report, errors.Join(errs...)
}

// advanceOpenedAutomaticMove takes the first step of the handoff just opened
// for jobID (publishing its held destination add). A failure leaves the
// handoff to the next recovery pass.
func advanceOpenedAutomaticMove(ctx context.Context, deps AutomaticMoveDeps, jobID int64) error {
	intent, err := db.GetOpenMoveIntent(deps.DB, jobID)
	if err != nil {
		return fmt.Errorf("read opened move intent for job %d: %w", jobID, err)
	}
	if intent == nil || intent.CutoverPolicy != db.MoveCutoverAutomaticDrain {
		return nil
	}
	if _, err := AdvanceAutomaticMove(ctx, deps, intent.ID); err != nil {
		return fmt.Errorf("advance opened automatic move intent %d: %w", intent.ID, err)
	}
	return nil
}

// acknowledgedDrainHosts returns, sorted, every inventory host whose
// recorded cordon is positively acknowledged at its current generation.
func acknowledgedDrainHosts(ctx context.Context, database *sql.DB) ([]string, error) {
	admissions, err := db.ListInventoryHostAdmissions(ctx, database)
	if err != nil {
		return nil, fmt.Errorf("list host admission policies: %w", err)
	}
	hosts := make([]string, 0, len(admissions))
	for host, admission := range admissions {
		if admission.RemoteDrainAcknowledged() {
			hosts = append(hosts, host)
		}
	}
	sort.Strings(hosts)
	return hosts, nil
}

// automaticPoolCandidate reports whether job is a queued job on host with
// pool authority that no other path is moving, with no open move intent, and
// whose last move did not recently fail.
func automaticPoolCandidate(job *db.Job, host string, scoped, moving, open, cooling map[int64]struct{}) bool {
	if job == nil || strings.TrimSpace(job.Host) != host {
		return false
	}
	if job.Status != db.StatusQueued || job.EffectiveStatus() != db.StatusQueued {
		return false
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.HostPlacementIntent == nil {
		return false
	}
	for _, excluded := range []map[int64]struct{}{moving, open, cooling} {
		if _, ok := excluded[job.ID]; ok {
			return false
		}
	}
	if len(scoped) > 0 {
		if _, ok := scoped[job.ID]; !ok {
			return false
		}
	}
	return true
}

// relocateCordonedPoolJobsForPass is the autopilot pass's automatic pool
// relocation step with production receivers.
func relocateCordonedPoolJobsForPass(ctx context.Context, database *sql.DB, cfg *config.Config, scoped, moving map[int64]struct{}) (int, error) {
	report, err := RelocateCordonedPoolJobs(ctx, DefaultAutomaticMoveDeps(database, cfg), cfg, scoped, moving)
	if report.Recovery.Handoffs > 0 || report.Attempted > 0 {
		oplog.Log("auto_pilot.pool_relocation", oplog.WithDetailf(
			"handoffs=%d advanced=%d waiting=%d terminal=%d conflicted=%d wait_bound_exceeded=%d draining_hosts=%d attempted=%d opened=%d refused=%d",
			report.Recovery.Handoffs, report.Recovery.Advanced, report.Recovery.Waiting, report.Recovery.Terminal,
			report.Recovery.Conflicted, report.Recovery.WaitBoundExceeded, report.DrainingHosts,
			report.Attempted, report.Opened, report.Refused))
	}
	return report.Progress(), err
}
