package db

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

const maxHostAgentDeployErrorBytes = 1024

// HostAgentState is the latest independently observed deployment and runtime
// identity for one inventory host. Zero timestamps mean that source has never
// produced an observation.
type HostAgentState struct {
	Host                      string
	DeployedVersion           string
	DeployedObservedAt        int64
	RunningVersion            string
	QueueProtocolVersion      int
	RunningObservedAt         int64
	DeployTargetVersion       string
	DeployAttempts            int
	DeployLastAttemptAt       int64
	DeployLastError           string
	DeployFailedAt            int64
	DeployNextRetryAt         int64
	QueueSupervisorState      string
	QueueSupervisorObservedAt int64
	QueueSupervisorDetail     string
}

const (
	HostQueueSupervisorLoadedCurrent  = "loaded-current"
	HostQueueSupervisorLoadedOutdated = "loaded-outdated"
	HostQueueSupervisorNotInstalled   = "not-installed"
	HostQueueSupervisorNeedsGUI       = "needs-gui-session"
	HostQueueSupervisorUnknown        = "unknown"
)

// RecordHostQueueSupervisor records the latest positive or unknown remote
// supervisor observation. A failed probe must be recorded as unknown, never as
// not-installed.
func RecordHostQueueSupervisor(database *sql.DB, host, state, detail string, observedAt time.Time) error {
	if host == "" {
		return fmt.Errorf("host is required")
	}
	switch state {
	case HostQueueSupervisorLoadedCurrent, HostQueueSupervisorLoadedOutdated, HostQueueSupervisorNotInstalled, HostQueueSupervisorNeedsGUI, HostQueueSupervisorUnknown:
	default:
		return fmt.Errorf("invalid queue supervisor state %q", state)
	}
	if state != HostQueueSupervisorNeedsGUI {
		detail = ""
	}
	_, err := database.Exec(`
		INSERT INTO host_agent_state (host, queue_supervisor_state, queue_supervisor_observed_at, queue_supervisor_detail)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(host) DO UPDATE SET
			queue_supervisor_state=excluded.queue_supervisor_state,
			queue_supervisor_observed_at=excluded.queue_supervisor_observed_at,
			queue_supervisor_detail=excluded.queue_supervisor_detail`,
		host, state, observedAt.Unix(), nullString(detail))
	return err
}

// RecordHostAgentDeployment records a successfully verified installed binary.
// A failed or unknown probe must not call this function, because it must not
// erase the last positive observation.
func RecordHostAgentDeployment(database *sql.DB, host, version string, observedAt time.Time) error {
	if host == "" || version == "" {
		return fmt.Errorf("host and deployed agent version are required")
	}
	_, err := database.Exec(`
		INSERT INTO host_agent_state (host, deployed_version, deployed_observed_at)
		VALUES (?, ?, ?)
		ON CONFLICT(host) DO UPDATE SET
			deployed_version=excluded.deployed_version,
			deployed_observed_at=excluded.deployed_observed_at`,
		host, version, observedAt.Unix())
	return err
}

// RecordHostAgentDeployFailure records the latest failed deployment attempt for
// a host and schedules the next automatic retry. If the desired target version
// changed since the stored failure, the failure streak starts over for the new
// target instead of inheriting stale backoff.
func RecordHostAgentDeployFailure(database *sql.DB, host, targetVersion, detail string, observedAt time.Time) error {
	if host == "" {
		return fmt.Errorf("host is required")
	}
	detail = boundHostAgentDeployError(detail)
	if detail == "" {
		detail = "agent deployment failed"
	}
	now := observedAt.Unix()
	return RetryOnDatabaseLocked(context.Background(), "record host agent deploy failure", func() error {
		tx, err := database.Begin()
		if err != nil {
			return err
		}
		defer tx.Rollback()

		var priorTarget sql.NullString
		var priorAttempts sql.NullInt64
		row := tx.QueryRow(`SELECT deploy_target_version, deploy_attempts FROM host_agent_state WHERE host = ?`, host)
		switch err := row.Scan(&priorTarget, &priorAttempts); {
		case err == nil:
		case err == sql.ErrNoRows:
		default:
			return err
		}

		attempts := int(priorAttempts.Int64) + 1
		if targetVersion != "" && priorTarget.Valid && priorTarget.String != "" && priorTarget.String != targetVersion {
			attempts = 1
		}
		nextRetry := observedAt.Add(HostAgentDeployBackoff(attempts)).Unix()

		_, err = tx.Exec(`
			INSERT INTO host_agent_state (
				host, deploy_target_version, deploy_attempts, deploy_last_attempt_at,
				deploy_last_error, deploy_failed_at, deploy_next_retry_at
			)
			VALUES (?, ?, ?, ?, ?, ?, ?)
			ON CONFLICT(host) DO UPDATE SET
				deploy_target_version=excluded.deploy_target_version,
				deploy_attempts=excluded.deploy_attempts,
				deploy_last_attempt_at=excluded.deploy_last_attempt_at,
				deploy_last_error=excluded.deploy_last_error,
				deploy_failed_at=excluded.deploy_failed_at,
				deploy_next_retry_at=excluded.deploy_next_retry_at`,
			host, nullString(targetVersion), attempts, now, detail, now, nextRetry)
		if err != nil {
			return err
		}
		return tx.Commit()
	})
}

// ClearHostAgentDeployFailure clears the failure captured before recovery,
// regardless of the successfully installed target. A newer failure is left
// intact, including another failed attempt for the same target.
func ClearHostAgentDeployFailure(database *sql.DB, host string, expected *HostAgentState, observedAt time.Time) error {
	if host == "" {
		return fmt.Errorf("host is required")
	}
	if expected == nil || expected.DeployLastError == "" {
		return nil
	}
	_, err := database.Exec(`
		UPDATE host_agent_state
		SET deploy_target_version=NULL,
			deploy_attempts=0,
			deploy_last_attempt_at=?,
			deploy_last_error=NULL,
			deploy_failed_at=NULL,
			deploy_next_retry_at=NULL
		WHERE host = ?
		  AND COALESCE(deploy_target_version, '') = ?
		  AND deploy_attempts = ?
		  AND deploy_last_attempt_at = ?
		  AND deploy_last_error = ?`,
		observedAt.Unix(), host, expected.DeployTargetVersion, expected.DeployAttempts,
		expected.DeployLastAttemptAt, expected.DeployLastError)
	return err
}

// HostAgentDeployRetryDue reports whether a stored deployment failure is
// eligible for automatic retry. A changed desired target version is immediately
// eligible even if the old target is still in backoff.
func HostAgentDeployRetryDue(ctx context.Context, database *sql.DB, host, desiredVersion string, now time.Time) (bool, error) {
	state, err := GetHostAgentState(ctx, database, host)
	if err != nil {
		return false, err
	}
	if state == nil || state.DeployLastError == "" {
		return false, nil
	}
	if desiredVersion != "" && state.DeployTargetVersion != "" && desiredVersion != state.DeployTargetVersion {
		return true, nil
	}
	return state.DeployNextRetryAt == 0 || now.Unix() >= state.DeployNextRetryAt, nil
}

// HostAgentDeployBackoff returns bounded exponential backoff for automatic
// deployment retries.
func HostAgentDeployBackoff(attempts int) time.Duration {
	if attempts < 1 {
		attempts = 1
	}
	delay := 30 * time.Second
	for i := 1; i < attempts && delay < 30*time.Minute; i++ {
		delay *= 2
	}
	if delay > 30*time.Minute {
		return 30 * time.Minute
	}
	return delay
}

// RecordHostAgentRuntime records identity published by a runner state snapshot.
// Empty version and protocol zero are valid positive observations of a legacy
// runner that does not publish those fields.
func RecordHostAgentRuntime(database *sql.DB, host, version string, protocolVersion int, observedAt time.Time) error {
	if host == "" {
		return fmt.Errorf("host is required")
	}
	_, err := database.Exec(`
		INSERT INTO host_agent_state (host, running_version, queue_protocol_version, running_observed_at)
		VALUES (?, ?, ?, ?)
		ON CONFLICT(host) DO UPDATE SET
			running_version=excluded.running_version,
			queue_protocol_version=excluded.queue_protocol_version,
			running_observed_at=excluded.running_observed_at`,
		host, version, protocolVersion, observedAt.Unix())
	return err
}

// GetHostAgentState returns the cached state for a single host.
func GetHostAgentState(ctx context.Context, database *sql.DB, host string) (*HostAgentState, error) {
	row := database.QueryRowContext(ctx, `
		SELECT host, deployed_version, deployed_observed_at,
		       running_version, queue_protocol_version, running_observed_at,
		       deploy_target_version, deploy_attempts, deploy_last_attempt_at,
		       deploy_last_error, deploy_failed_at, deploy_next_retry_at,
		       queue_supervisor_state, queue_supervisor_observed_at, queue_supervisor_detail
		FROM host_agent_state
		WHERE host = ?`, host)
	state, err := scanHostAgentState(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return state, err
}

// ListHostAgentStates returns the cached inventory-agent observations ordered
// by host. It performs no network access.
func ListHostAgentStates(database *sql.DB) ([]HostAgentState, error) {
	rows, err := database.Query(`
		SELECT host, deployed_version, deployed_observed_at,
		       running_version, queue_protocol_version, running_observed_at,
		       deploy_target_version, deploy_attempts, deploy_last_attempt_at,
		       deploy_last_error, deploy_failed_at, deploy_next_retry_at,
		       queue_supervisor_state, queue_supervisor_observed_at, queue_supervisor_detail
		FROM host_agent_state
		ORDER BY host`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var states []HostAgentState
	for rows.Next() {
		state, err := scanHostAgentState(rows)
		if err != nil {
			return nil, err
		}
		states = append(states, *state)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return states, nil
}

type hostAgentStateScanner interface {
	Scan(dest ...any) error
}

func scanHostAgentState(scanner hostAgentStateScanner) (*HostAgentState, error) {
	var state HostAgentState
	var deployedVersion, runningVersion, deployTargetVersion, deployLastError sql.NullString
	var supervisorState, supervisorDetail sql.NullString
	var deployedAt, runningAt, protocol, deployAttempts, deployLastAttemptAt, deployFailedAt, deployNextRetryAt, supervisorObservedAt sql.NullInt64
	if err := scanner.Scan(
		&state.Host, &deployedVersion, &deployedAt,
		&runningVersion, &protocol, &runningAt,
		&deployTargetVersion, &deployAttempts, &deployLastAttemptAt,
		&deployLastError, &deployFailedAt, &deployNextRetryAt,
		&supervisorState, &supervisorObservedAt, &supervisorDetail,
	); err != nil {
		return nil, err
	}
	state.DeployedVersion = deployedVersion.String
	state.DeployedObservedAt = deployedAt.Int64
	state.RunningVersion = runningVersion.String
	state.QueueProtocolVersion = int(protocol.Int64)
	state.RunningObservedAt = runningAt.Int64
	state.DeployTargetVersion = deployTargetVersion.String
	state.DeployAttempts = int(deployAttempts.Int64)
	state.DeployLastAttemptAt = deployLastAttemptAt.Int64
	state.DeployLastError = deployLastError.String
	state.DeployFailedAt = deployFailedAt.Int64
	state.DeployNextRetryAt = deployNextRetryAt.Int64
	state.QueueSupervisorState = supervisorState.String
	state.QueueSupervisorObservedAt = supervisorObservedAt.Int64
	state.QueueSupervisorDetail = supervisorDetail.String
	return &state, nil
}

func boundHostAgentDeployError(detail string) string {
	detail = strings.Join(strings.Fields(detail), " ")
	if len(detail) <= maxHostAgentDeployErrorBytes {
		return detail
	}
	return detail[:maxHostAgentDeployErrorBytes]
}
