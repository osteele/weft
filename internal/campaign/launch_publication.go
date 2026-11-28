package campaign

import (
	"database/sql"
	"fmt"
	"strings"

	"github.com/osteele/weft/internal/db"
)

// LaunchPublicationVerdict classifies the aggregated exact-attempt
// publication and drain evidence for the physical attempts that ran on one
// launch. It is produced only by collectLaunchPublicationEvidence, the
// shared collector SyncedState.CheckParams feeds to every CheckInstance
// caller; no consumer may synthesize a verdict from phase or progress text.
type LaunchPublicationVerdict int

const (
	// LaunchPublicationUnsettled is the zero value. Absent, pending, legacy
	// unknown, unreadable, or identity-ambiguous evidence defers the
	// terminal-job cleanup shortcut (rule 6); it never counts as absence or
	// readiness, and it never authorizes destroying a provider.
	LaunchPublicationUnsettled LaunchPublicationVerdict = iota
	// LaunchPublicationReady means every deciding attempt on the launch
	// positively reported both its required-artifact publication and its
	// drain terminally ready.
	LaunchPublicationReady
	// LaunchPublicationFailed means the deciding attempts settled, and at
	// least one reported a terminal publication or drain failure. Cleanup
	// stays bounded — waiting cannot resurrect a failed upload — but the
	// failure is carried in the evidence detail and never treated as
	// success.
	LaunchPublicationFailed
)

// String returns a stable name for diagnostics.
func (v LaunchPublicationVerdict) String() string {
	switch v {
	case LaunchPublicationReady:
		return "ready"
	case LaunchPublicationFailed:
		return "terminal_failure"
	default:
		return "unsettled"
	}
}

// LaunchPublicationEvidence is the shared exact-attempt publication/drain
// verdict for one launch. The zero value defers: rule 6 (SelfDestructFailed)
// requires positive evidence before it may destroy a lingering instance.
type LaunchPublicationEvidence struct {
	Verdict LaunchPublicationVerdict
	// Detail summarizes the underlying per-attempt evidence — or why the
	// evidence is unusable — for stall messages and post-mortems.
	Detail string
}

// collectLaunchPublicationEvidence gathers the exact-attempt publication and
// drain states of the physical attempts that ran on launchID and aggregates
// them into one verdict. It reads db.GetAttemptPublicationState — the
// canonical representation written by agent publication reports — and never
// derives readiness from phase markers, progress text, or elapsed time.
func collectLaunchPublicationEvidence(database *sql.DB, launchID int64) LaunchPublicationEvidence {
	// Select the latest authoritative attempt per job on this launch.
	// Abandoned and unselected attempts are excluded before ranking, so
	// they cannot hide an earlier publication that is still unsettled.
	rows, err := database.Query(`
		WITH ranked AS (
			SELECT ja.job_id, ja.id AS attempt_id,
			       COALESCE(ja.cloud_outcome, '') AS cloud_outcome,
			       ROW_NUMBER() OVER (PARTITION BY ja.job_id ORDER BY ja.attempt_number DESC, ja.id DESC) AS rn
			FROM authoritative_job_attempts ja
			WHERE ja.launch_id = ?
		)
		SELECT job_id, attempt_id, cloud_outcome
		FROM ranked
		WHERE rn = 1`, launchID)
	if err != nil {
		return LaunchPublicationEvidence{
			Verdict: LaunchPublicationUnsettled,
			Detail:  fmt.Sprintf("launch attempt lookup failed: %v", err),
		}
	}
	defer rows.Close()

	type launchAttempt struct {
		jobID     int64
		attemptID int64
		outcome   string
	}
	var deciding []launchAttempt
	neutral := 0
	for rows.Next() {
		var a launchAttempt
		if err := rows.Scan(&a.jobID, &a.attemptID, &a.outcome); err != nil {
			return LaunchPublicationEvidence{
				Verdict: LaunchPublicationUnsettled,
				Detail:  fmt.Sprintf("launch attempt scan failed: %v", err),
			}
		}
		// Superseded attempts are terminal-neutral for the launch verdict:
		// ComputeJobState excludes superseded outcomes, and their outcome —
		// and their publication — belongs to the newer attempt elsewhere.
		if a.outcome == db.AttemptOutcomeSuperseded {
			neutral++
			continue
		}
		deciding = append(deciding, a)
	}
	if err := rows.Err(); err != nil {
		return LaunchPublicationEvidence{
			Verdict: LaunchPublicationUnsettled,
			Detail:  fmt.Sprintf("launch attempt scan failed: %v", err),
		}
	}

	// Superseded and non-authoritative attempts owe no publication. Require
	// positive physical-attempt records; an empty lookup alone proves nothing.
	if len(deciding) == 0 {
		if neutral > 0 {
			return LaunchPublicationEvidence{
				Verdict: LaunchPublicationReady,
			}
		}
		var physical, authoritative int
		if err := database.QueryRow(`
			SELECT COUNT(*), COUNT(authoritative.id)
			FROM job_attempts physical
			LEFT JOIN authoritative_job_attempts authoritative ON authoritative.id = physical.id
			WHERE physical.launch_id = ?`, launchID).Scan(&physical, &authoritative); err != nil {
			return LaunchPublicationEvidence{
				Verdict: LaunchPublicationUnsettled,
				Detail:  fmt.Sprintf("physical attempt ownership lookup failed: %v", err),
			}
		}
		if physical > 0 && authoritative == 0 {
			return LaunchPublicationEvidence{Verdict: LaunchPublicationReady}
		}
		return LaunchPublicationEvidence{
			Verdict: LaunchPublicationUnsettled,
			Detail:  "no attempt identity recorded for this launch's execution",
		}
	}

	anyFailed := false
	var failedParts []string
	for _, a := range deciding {
		state, err := db.GetAttemptPublicationState(database, a.attemptID)
		if err != nil {
			return LaunchPublicationEvidence{
				Verdict: LaunchPublicationUnsettled,
				Detail:  fmt.Sprintf("publication lookup for wj%d attempt %d failed: %v", a.jobID, a.attemptID, err),
			}
		}
		// A report naming another attempt (or an attempt row that vanished)
		// is ambiguous identity; it must not authorize this launch's cleanup.
		if state == nil || state.JobID != a.jobID || state.AttemptID != a.attemptID {
			return LaunchPublicationEvidence{
				Verdict: LaunchPublicationUnsettled,
				Detail:  fmt.Sprintf("publication evidence for wj%d attempt %d is absent or names a different attempt", a.jobID, a.attemptID),
			}
		}
		required, drain := state.RequiredArtifactsState, state.DrainState
		if required == db.PublicationStateReady && drain == db.PublicationStateReady {
			continue
		}
		if (required != db.PublicationStateReady && required != db.PublicationStateFailed) ||
			(drain != db.PublicationStateReady && drain != db.PublicationStateFailed) {
			// Pending or unknown (including the explicit legacy-unknown
			// derived state) defers the shortcut: the agent may still be
			// uploading, and absence of a report is not absence of work.
			return LaunchPublicationEvidence{
				Verdict: LaunchPublicationUnsettled,
				Detail: fmt.Sprintf("wj%d attempt %d publication not settled: required_artifacts=%s drain=%s%s",
					a.jobID, a.attemptID, required, drain, publicationPressureSuffix(state)),
			}
		}
		// Both facets are terminal and at least one failed. Destructive
		// cleanup stays bounded instead of leaking the rental, and the
		// failure is preserved verbatim rather than relabeled success.
		anyFailed = true
		failedParts = append(failedParts, fmt.Sprintf("wj%d attempt %d required_artifacts=%s drain=%s",
			a.jobID, a.attemptID, required, drain))
	}
	if anyFailed {
		return LaunchPublicationEvidence{
			Verdict: LaunchPublicationFailed,
			Detail:  strings.Join(failedParts, "; "),
		}
	}
	return LaunchPublicationEvidence{
		Verdict: LaunchPublicationReady,
	}
}

// publicationPressureSuffix summarizes the backlog a pending or unknown
// report carries, so deferral diagnostics show what the agent is still
// publishing instead of a bare state word.
func publicationPressureSuffix(state *db.AttemptPublicationState) string {
	var parts []string
	if state.InflightItems != nil {
		parts = append(parts, fmt.Sprintf("%d item(s) in flight", *state.InflightItems))
	}
	if state.InflightBytes != nil && *state.InflightBytes > 0 {
		parts = append(parts, fmt.Sprintf("%d bytes in flight", *state.InflightBytes))
	}
	if state.WorkersBusy != nil {
		parts = append(parts, fmt.Sprintf("%d worker(s) busy", *state.WorkersBusy))
	}
	if reason := strings.TrimSpace(state.UnknownReason); reason != "" {
		parts = append(parts, reason)
	}
	if len(parts) == 0 {
		return ""
	}
	return " (" + strings.Join(parts, ", ") + ")"
}

// populateLaunchPublicationEvidence attaches the shared publication verdict
// to params when rule 6's terminal-job cleanup shortcut can arm. Keep this
// arming guard in lockstep with rule 6 in instance_check.go: anywhere else
// the zero (unsettled) verdict is left in place, which defers the shortcut
// if it is ever reached.
func populateLaunchPublicationEvidence(database *sql.DB, params *CheckInstanceParams, ci *db.Launch, jobState JobState) {
	if params == nil || database == nil || ci == nil {
		return
	}
	if ci.Status != db.LaunchStatusRunning ||
		!jobState.HasStartedJob || !jobState.AllJobsTerminal ||
		params.RunningPhaseJobTerminalSince != nil {
		return
	}
	params.LaunchPublication = collectLaunchPublicationEvidence(database, ci.ID)
}
