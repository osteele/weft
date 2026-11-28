package db

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
)

// A distinct group is the persisted per-job anti-affinity of
// `weft run --distinct-group KEY` (CLIResourceOverrides.DistinctGroup). Every
// job carrying the same nonempty key in this ledger must run on a different
// provider-qualified physical machine (ProviderMachineKey), whichever path
// places it: autopilot, an explicit launch, reuse, a move or a retry.
//
// A machine is held for a group by another member job that has
//   - an open, unabandoned attempt on a non-terminal launch on that machine
//     (in-flight, including a launch reserved before provider create), or
//   - a completed attempt on a launch on that machine (accepted coverage,
//     matching CampaignCoveredMachineIDs for --distinct-machines).
//
// Failed, orphaned or superseded attempts release the machine: they produced
// no datapoint there. A job's own attempts never block it. Two members bound
// to the same launch always conflict, whatever the launch's identity.
//
// Unknown identity is never distinct. The claim transaction admits an
// unidentified launch only while it is still awaiting provider create (the
// RunPod readback path); VerifyDistinctGroupLaunch must then confirm the
// observed machine before the launch is accepted. Every other unidentified
// target — a created launch reporting no machine, any inventory host — is
// refused.

// ErrDistinctGroupMachineConflict reports that binding a job would put two
// jobs of one distinct group on the same physical machine.
var ErrDistinctGroupMachineConflict = errors.New("distinct-group job would share a physical machine with another job in its group")

// ErrDistinctGroupMachineUnknown reports that a target's physical machine
// cannot be verified, so it cannot be shown distinct.
var ErrDistinctGroupMachineUnknown = errors.New("distinct-group job requires a verified provider physical machine")

// DistinctGroupViolation is the structured refusal behind both sentinels.
// HolderJobID is zero when the refusal is unknown identity.
type DistinctGroupViolation struct {
	JobID          int64
	Group          string
	LaunchID       int64
	Host           string
	MachineKey     string
	HolderJobID    int64
	HolderLaunchID int64
}

func (v *DistinctGroupViolation) Error() string {
	if v.HolderJobID == 0 {
		where := fmt.Sprintf("launch %d reports no machine", v.LaunchID)
		if v.LaunchID == 0 {
			where = fmt.Sprintf("host %q has no provider machine identity", v.Host)
		}
		return fmt.Sprintf("job %d in distinct group %q: %s: %s", v.JobID, v.Group, where, ErrDistinctGroupMachineUnknown)
	}
	if v.HolderLaunchID == v.LaunchID {
		return fmt.Sprintf("job %d in distinct group %q: launch %d already carries group member job %d: %s",
			v.JobID, v.Group, v.LaunchID, v.HolderJobID, ErrDistinctGroupMachineConflict)
	}
	return fmt.Sprintf("job %d in distinct group %q: machine %s already held by group member job %d (launch %d): %s",
		v.JobID, v.Group, v.MachineKey, v.HolderJobID, v.HolderLaunchID, ErrDistinctGroupMachineConflict)
}

func (v *DistinctGroupViolation) Unwrap() error {
	if v.HolderJobID == 0 {
		return ErrDistinctGroupMachineUnknown
	}
	return ErrDistinctGroupMachineConflict
}

// IsDistinctGroupViolation reports whether err is a distinct-group refusal:
// another member holds the machine, or the machine cannot be identified.
func IsDistinctGroupViolation(err error) bool {
	return errors.Is(err, ErrDistinctGroupMachineConflict) || errors.Is(err, ErrDistinctGroupMachineUnknown)
}

// NormalizeDistinctGroup is the canonical form of a distinct-group key. The
// key is otherwise opaque; only surrounding whitespace is insignificant.
func NormalizeDistinctGroup(group string) string {
	return strings.TrimSpace(group)
}

type rowsQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// distinctGroupSQL extracts the persisted key from jobs.cli_overrides (alias j).
const distinctGroupSQL = `TRIM(COALESCE(json_extract(CASE WHEN json_valid(j.cli_overrides) THEN j.cli_overrides END, '$.distinct_group'), ''))`

// distinctGroupHoldPredicate selects attempts (alias ja, launch alias l) that
// hold their machine for the job's group; see the package comment above.
const distinctGroupHoldPredicate = `(
		(ja.end_time IS NULL AND ja.abandoned_at IS NULL AND l.status NOT IN (?, ?, ?))
		OR ja.cloud_outcome = ?
	)`

func distinctGroupHoldArgs() []any {
	return []any{LaunchStatusCompleted, LaunchStatusFailed, LaunchStatusCancelled, AttemptOutcomeCompleted}
}

type distinctGroupHolding struct {
	JobID      int64
	LaunchID   int64
	MachineKey string
}

func distinctGroupHoldings(ctx context.Context, q rowsQuerier, group string, excludeJobID int64) ([]distinctGroupHolding, error) {
	group = NormalizeDistinctGroup(group)
	if group == "" {
		return nil, nil
	}
	args := []any{group, excludeJobID}
	args = append(args, distinctGroupHoldArgs()...)
	rows, err := q.QueryContext(ctx, `
		SELECT ja.job_id, ja.launch_id, COALESCE(l.provider, ''), COALESCE(l.machine_id, '')
		  FROM job_attempts ja
		  JOIN jobs j ON j.id = ja.job_id
		  JOIN launches l ON l.id = ja.launch_id
		 WHERE `+distinctGroupSQL+` = ?
		   AND ja.job_id != ?
		   AND `+distinctGroupHoldPredicate+`
		 ORDER BY ja.id`, args...)
	if err != nil {
		return nil, fmt.Errorf("read distinct group %q holdings: %w", group, err)
	}
	defer rows.Close()
	var out []distinctGroupHolding
	for rows.Next() {
		var h distinctGroupHolding
		var provider, machineID string
		if err := rows.Scan(&h.JobID, &h.LaunchID, &provider, &machineID); err != nil {
			return nil, err
		}
		h.MachineKey = ProviderMachineKey(provider, machineID)
		out = append(out, h)
	}
	return out, rows.Err()
}

// DistinctGroupHeldMachineKeys returns the provider-qualified machines held
// for group by jobs other than excludeJobID. Planning excludes them; the claim
// transaction re-checks them atomically.
func DistinctGroupHeldMachineKeys(ctx context.Context, database *sql.DB, group string, excludeJobID int64) (map[string]struct{}, error) {
	out := map[string]struct{}{}
	holdings, err := distinctGroupHoldings(ctx, database, group, excludeJobID)
	if err != nil {
		return nil, err
	}
	for _, h := range holdings {
		if h.MachineKey != "" {
			out[h.MachineKey] = struct{}{}
		}
	}
	return out, nil
}

// DistinctGroupHoldersOnMachine returns, for one provider machine, each
// distinct group held there and the member jobs holding it. Missing ledger or
// machine identity is unknown, not a confirmed empty set of holders.
func DistinctGroupHoldersOnMachine(ctx context.Context, database *sql.DB, provider, machineID string) (map[string][]int64, error) {
	out := map[string][]int64{}
	provider = strings.TrimSpace(provider)
	machineID = strings.TrimSpace(machineID)
	if database == nil {
		return nil, fmt.Errorf("read distinct group holders: job ledger unavailable")
	}
	if provider == "" || machineID == "" {
		return nil, ErrDistinctGroupMachineUnknown
	}
	args := []any{provider, machineID}
	args = append(args, distinctGroupHoldArgs()...)
	rows, err := database.QueryContext(ctx, `
		SELECT DISTINCT `+distinctGroupSQL+`, ja.job_id
		  FROM job_attempts ja
		  JOIN jobs j ON j.id = ja.job_id
		  JOIN launches l ON l.id = ja.launch_id
		 WHERE l.provider = ? AND l.machine_id = ?
		   AND `+distinctGroupHoldPredicate+`
		 ORDER BY ja.job_id`, args...)
	if err != nil {
		return nil, fmt.Errorf("read distinct groups on %s: %w", ProviderMachineKey(provider, machineID), err)
	}
	defer rows.Close()
	for rows.Next() {
		var group string
		var jobID int64
		if err := rows.Scan(&group, &jobID); err != nil {
			return nil, err
		}
		if group == "" {
			continue
		}
		out[group] = append(out[group], jobID)
	}
	return out, rows.Err()
}

func jobDistinctGroup(q rowQuerier, jobID int64) (string, error) {
	var overridesJSON sql.NullString
	if err := q.QueryRow(`SELECT cli_overrides FROM jobs WHERE id = ?`, jobID).Scan(&overridesJSON); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return "", nil
		}
		return "", err
	}
	if overrides := decodeCLIResourceOverrides(overridesJSON); overrides != nil {
		return NormalizeDistinctGroup(overrides.DistinctGroup), nil
	}
	return "", nil
}

// launchAwaitsMachineReadback reports whether an unidentified launch is still
// a pre-create reservation whose machine is learned from provider readback.
func launchAwaitsMachineReadback(status, providerInstanceID string) bool {
	if strings.TrimSpace(providerInstanceID) != "" {
		return false
	}
	return status == LaunchStatusPlanned || status == LaunchStatusLaunching
}

// assertDistinctGroupSatisfied is the claim-side backstop, run inside every
// transaction that binds a job's open attempt to a launch (setJobLaunchIDOnce,
// createHedgeAttemptOnce, CreateMoveTargetAttempt, and the late-phase
// re-link AttachOpenAttemptToLaunch). Database transactions begin immediate,
// so the read of other members' holdings and the attempt write that follows
// are one serialized step: two bindings cannot both take the same known
// machine for a group. Completed-attempt attribution records where finished
// work ran and is not a binding.
func assertDistinctGroupSatisfied(tx *sql.Tx, jobID, launchID int64) error {
	group, err := jobDistinctGroup(tx, jobID)
	if err != nil || group == "" {
		return err
	}
	var provider, machineID, providerInstanceID, status sql.NullString
	if err := tx.QueryRow(`SELECT provider, machine_id, provider_instance_id, status FROM launches WHERE id = ?`, launchID).
		Scan(&provider, &machineID, &providerInstanceID, &status); err != nil {
		return err
	}
	key := ProviderMachineKey(provider.String, machineID.String)
	if key == "" && !launchAwaitsMachineReadback(status.String, providerInstanceID.String) {
		return &DistinctGroupViolation{JobID: jobID, Group: group, LaunchID: launchID}
	}
	return distinctGroupConflict(context.Background(), tx, jobID, group, launchID, key)
}

func distinctGroupConflict(ctx context.Context, q rowsQuerier, jobID int64, group string, launchID int64, key string) error {
	holdings, err := distinctGroupHoldings(ctx, q, group, jobID)
	if err != nil {
		return err
	}
	for _, h := range holdings {
		if h.LaunchID == launchID || (key != "" && h.MachineKey == key) {
			return &DistinctGroupViolation{
				JobID: jobID, Group: group, LaunchID: launchID, MachineKey: key,
				HolderJobID: h.JobID, HolderLaunchID: h.LaunchID,
			}
		}
	}
	return nil
}

// assertNoDistinctGroupForHost refuses to bind a grouped job to a non-launch
// destination: an inventory host has no provider machine identity, so it can
// never be shown distinct from the group's other machines.
func assertNoDistinctGroupForHost(q rowQuerier, jobID int64, host string) error {
	group, err := jobDistinctGroup(q, jobID)
	if err != nil || group == "" {
		return err
	}
	return &DistinctGroupViolation{JobID: jobID, Group: group, Host: host}
}

// VerifyDistinctGroupLaunch re-checks every grouped job bound to launchID
// against the machine the launch now reports. Launch paths call it after
// provider create and readback have recorded the observed machine and before
// the launch is accepted, so a target learned only from readback (RunPod) or
// changed by a replacement offer is never accepted on trust. It returns a
// *DistinctGroupViolation when the machine is unknown or held by another
// member; the caller must reject the launch.
//
// Readback writes the machine before this check runs, so two launches racing
// onto one machine both see each other or the later one sees the earlier:
// at least one is refused, never neither.
func VerifyDistinctGroupLaunch(ctx context.Context, database *sql.DB, launchID int64) error {
	return RetryOnDatabaseLocked(ctx, "verify distinct group launch", func() error {
		tx, err := database.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer tx.Rollback()
		var provider, machineID sql.NullString
		if err := tx.QueryRowContext(ctx, `SELECT provider, machine_id FROM launches WHERE id = ?`, launchID).Scan(&provider, &machineID); err != nil {
			return err
		}
		key := ProviderMachineKey(provider.String, machineID.String)
		rows, err := tx.QueryContext(ctx, `
			SELECT DISTINCT ja.job_id, j.cli_overrides
			  FROM job_attempts ja
			  JOIN jobs j ON j.id = ja.job_id
			 WHERE ja.launch_id = ?
			   AND ja.end_time IS NULL
			   AND ja.abandoned_at IS NULL
			 ORDER BY ja.job_id`, launchID)
		if err != nil {
			return err
		}
		type member struct {
			jobID int64
			group string
		}
		var members []member
		for rows.Next() {
			var jobID int64
			var overridesJSON sql.NullString
			if err := rows.Scan(&jobID, &overridesJSON); err != nil {
				rows.Close()
				return err
			}
			if overrides := decodeCLIResourceOverrides(overridesJSON); overrides != nil {
				if group := NormalizeDistinctGroup(overrides.DistinctGroup); group != "" {
					members = append(members, member{jobID: jobID, group: group})
				}
			}
		}
		if err := rows.Err(); err != nil {
			rows.Close()
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		for _, m := range members {
			if key == "" {
				return &DistinctGroupViolation{JobID: m.jobID, Group: m.group, LaunchID: launchID}
			}
			if err := distinctGroupConflict(ctx, tx, m.jobID, m.group, launchID, key); err != nil {
				return err
			}
		}
		return tx.Commit()
	})
}
