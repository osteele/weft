package db

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"
)

type ExecutionTargetKind string

const (
	ExecutionTargetInventoryHost  ExecutionTargetKind = "inventory_host"
	ExecutionTargetRentalInstance ExecutionTargetKind = "rental_instance"
)

type ExecutionTargetStatus string

const (
	ExecutionTargetProvisioning ExecutionTargetStatus = "provisioning"
	ExecutionTargetReady        ExecutionTargetStatus = "ready"
	ExecutionTargetRunning      ExecutionTargetStatus = "running"
	ExecutionTargetDraining     ExecutionTargetStatus = "draining"
	ExecutionTargetTerminated   ExecutionTargetStatus = "terminated"
)

type ExecutionTarget struct {
	ID             int64
	Kind           ExecutionTargetKind
	Host           string
	LaunchID       *int64
	Status         ExecutionTargetStatus
	GPUClass       string
	GPUMemGB       int
	NumGPUs        int
	Cordoned       bool
	CordonReason   string
	CordonedAt     *int64
	DeadlineUnix   *int64
	CurrentJobID   *int64
	QueueDepth     int
	CreatedAt      int64
	UpdatedAt      int64
	LastObservedAt *int64
}

const executionTargetSelectColumns = `id, kind, host, launch_id, status, gpu_class, gpu_mem_gb, num_gpus,
	cordoned, cordon_reason, cordoned_at, deadline_unix, current_job_id, queue_depth,
	created_at, updated_at, last_observed_at`

func executionTargetStatusValues() []string {
	return []string{
		string(ExecutionTargetProvisioning),
		string(ExecutionTargetReady),
		string(ExecutionTargetRunning),
		string(ExecutionTargetDraining),
		string(ExecutionTargetTerminated),
	}
}

func executionTargetKindValues() []string {
	return []string{
		string(ExecutionTargetInventoryHost),
		string(ExecutionTargetRentalInstance),
	}
}

func createExecutionTargetsTableSQL(ifNotExists bool) string {
	ifClause := ""
	if ifNotExists {
		ifClause = "IF NOT EXISTS "
	}
	return fmt.Sprintf(`CREATE TABLE %sexecution_targets (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		kind TEXT NOT NULL,
		host TEXT NOT NULL DEFAULT '',
		launch_id INTEGER REFERENCES launches(id),
		status TEXT NOT NULL DEFAULT 'ready',
		gpu_class TEXT,
		gpu_mem_gb INTEGER NOT NULL DEFAULT 0,
		num_gpus INTEGER NOT NULL DEFAULT 0,
		cordoned INTEGER NOT NULL DEFAULT 0,
		cordon_reason TEXT,
		cordoned_at INTEGER,
		deadline_unix INTEGER,
		current_job_id INTEGER REFERENCES jobs(id),
		queue_depth INTEGER NOT NULL DEFAULT 0,
		created_at INTEGER NOT NULL,
		updated_at INTEGER NOT NULL,
		last_observed_at INTEGER,
		CONSTRAINT execution_targets_kind_check CHECK (%s),
		CONSTRAINT execution_targets_status_check CHECK (%s),
		CONSTRAINT execution_targets_shape_check CHECK (
			(kind = 'inventory_host' AND host != '' AND launch_id IS NULL)
			OR (kind = 'rental_instance' AND launch_id IS NOT NULL)
		)
	)`, ifClause,
		statusCheckConstraintSQL("kind", executionTargetKindValues(), false),
		statusCheckConstraintSQL("status", executionTargetStatusValues(), false))
}

func initExecutionTargetsSchema(database *sql.DB) error {
	if _, err := database.Exec(createExecutionTargetsTableSQL(true)); err != nil {
		return err
	}
	for _, stmt := range []string{
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_execution_targets_inventory_host ON execution_targets(host) WHERE kind = 'inventory_host'`,
		`CREATE UNIQUE INDEX IF NOT EXISTS idx_execution_targets_launch ON execution_targets(launch_id) WHERE kind = 'rental_instance'`,
		`CREATE INDEX IF NOT EXISTS idx_execution_targets_kind_status ON execution_targets(kind, status)`,
		`CREATE INDEX IF NOT EXISTS idx_execution_targets_cordoned ON execution_targets(cordoned)`,
	} {
		if _, err := database.Exec(stmt); err != nil {
			return err
		}
	}
	return SyncExecutionTargets(database)
}

func ensureExecutionTargetForAttempt(execer dbExecer, host string, launchID *int64) (any, error) {
	if launchID != nil && *launchID > 0 {
		if _, err := execer.Exec(`
			INSERT INTO execution_targets
				(kind, host, launch_id, status, gpu_class, gpu_mem_gb, num_gpus, cordoned, cordon_reason, cordoned_at,
				 deadline_unix, created_at, updated_at, last_observed_at)
			SELECT 'rental_instance',
			       'rental:' || l.id,
			       l.id,
			       CASE
			         WHEN l.status IN ('planned','launching') THEN 'provisioning'
			         WHEN l.status IN ('running','grace') THEN 'running'
			         WHEN l.status = 'paused' THEN 'draining'
			         ELSE 'terminated'
			       END,
			       l.gpu_class,
			       COALESCE(l.gpu_mem_gb, 0),
			       COALESCE(l.num_gpus, 0),
			       COALESCE(l.cordoned, 0),
			       l.cordon_reason,
			       l.cordoned_at,
			       l.grace_deadline,
			       l.created_at,
			       strftime('%s','now'),
			       COALESCE(l.agent_ready_at_unix, l.ready_at, l.launched_at, l.created_at)
			  FROM launches l
			 WHERE l.id = ?
			ON CONFLICT(launch_id) WHERE kind = 'rental_instance' DO UPDATE SET
				status = excluded.status,
				gpu_class = excluded.gpu_class,
				gpu_mem_gb = excluded.gpu_mem_gb,
				num_gpus = excluded.num_gpus,
				cordoned = excluded.cordoned,
				cordon_reason = excluded.cordon_reason,
				cordoned_at = excluded.cordoned_at,
				deadline_unix = excluded.deadline_unix,
				updated_at = excluded.updated_at,
				last_observed_at = excluded.last_observed_at`, *launchID); err != nil {
			return nil, err
		}
		var targetID int64
		if err := execer.QueryRow(
			`SELECT id FROM execution_targets WHERE kind = 'rental_instance' AND launch_id = ?`,
			*launchID,
		).Scan(&targetID); err != nil {
			return nil, err
		}
		return targetID, nil
	}
	host = strings.TrimSpace(host)
	if host == "" || IsLaunchHost(host) {
		return nil, nil
	}
	now := time.Now().Unix()
	if _, err := execer.Exec(`
		INSERT INTO execution_targets (kind, host, status, created_at, updated_at, last_observed_at)
		VALUES ('inventory_host', ?, 'ready', ?, ?, ?)
		ON CONFLICT(host) WHERE kind = 'inventory_host' DO UPDATE SET
			updated_at = excluded.updated_at,
			last_observed_at = excluded.last_observed_at`,
		host, now, now, now); err != nil {
		return nil, err
	}
	var targetID int64
	if err := execer.QueryRow(
		`SELECT id FROM execution_targets WHERE kind = 'inventory_host' AND host = ?`,
		host,
	).Scan(&targetID); err != nil {
		return nil, err
	}
	return targetID, nil
}

func SyncExecutionTargets(database *sql.DB) error {
	if database == nil {
		return nil
	}
	now := time.Now().Unix()
	if _, err := database.Exec(`
		INSERT INTO execution_targets (kind, host, status, created_at, updated_at, last_observed_at)
		SELECT 'inventory_host', hic.name, 'ready', ?, ?, hic.last_updated
		  FROM host_info_cache hic
		 WHERE hic.name != ''
		   AND hic.name NOT LIKE 'vastai:%'
		   AND hic.name NOT LIKE 'runpod:%'
		ON CONFLICT(host) WHERE kind = 'inventory_host' DO UPDATE SET
			updated_at = excluded.updated_at,
			last_observed_at = excluded.last_observed_at
	`, now, now); err != nil {
		return err
	}
	if _, err := database.Exec(`
		INSERT INTO execution_targets
			(kind, host, launch_id, status, gpu_class, gpu_mem_gb, num_gpus, cordoned, cordon_reason, cordoned_at,
			 deadline_unix, created_at, updated_at, last_observed_at)
		SELECT 'rental_instance',
		       'rental:' || l.id,
		       l.id,
		       CASE
		         WHEN l.status IN ('planned','launching') THEN 'provisioning'
		         WHEN l.status IN ('running','grace') THEN 'running'
		         WHEN l.status = 'paused' THEN 'draining'
		         ELSE 'terminated'
		       END,
		       l.gpu_class,
		       COALESCE(l.gpu_mem_gb, 0),
		       COALESCE(l.num_gpus, 0),
		       COALESCE(l.cordoned, 0),
		       l.cordon_reason,
		       l.cordoned_at,
		       l.grace_deadline,
		       l.created_at,
		       ?,
		       COALESCE(l.agent_ready_at_unix, l.ready_at, l.launched_at, l.created_at)
		  FROM launches l
		 WHERE true
		ON CONFLICT(launch_id) WHERE kind = 'rental_instance' DO UPDATE SET
			status = excluded.status,
			gpu_class = excluded.gpu_class,
			gpu_mem_gb = excluded.gpu_mem_gb,
			num_gpus = excluded.num_gpus,
			cordoned = excluded.cordoned,
			cordon_reason = excluded.cordon_reason,
			cordoned_at = excluded.cordoned_at,
			deadline_unix = excluded.deadline_unix,
			updated_at = excluded.updated_at,
			last_observed_at = excluded.last_observed_at
	`, now); err != nil {
		return err
	}
	if _, err := database.Exec(`
		UPDATE launches
		   SET target_id = (
		       SELECT et.id
		         FROM execution_targets et
		        WHERE et.kind = 'rental_instance'
		          AND et.launch_id = launches.id
		   )
		 WHERE target_id IS NULL
		   AND EXISTS (
		       SELECT 1
		         FROM execution_targets et
		        WHERE et.kind = 'rental_instance'
		          AND et.launch_id = launches.id
		   )`); err != nil {
		return err
	}
	return refreshExecutionTargetOccupancy(database)
}

// Physical attempt state only narrows candidates: an ended preflight failure
// can still be canonically queued. The view decides the actual count and route.
const occupancyCandidateAttemptPredicate = `(
	ja.end_time IS NULL OR ja.end_time = 0
	OR (ja.start_time IS NULL AND ja.exit_code IS NULL AND COALESCE(ja.failure_reason, '') != '')
)`

func refreshExecutionTargetOccupancy(database dbExecer) error {
	if ok, err := relationExists(database, "job_status"); err != nil || !ok {
		return err
	}
	if _, err := database.Exec(`
		UPDATE execution_targets
		   SET current_job_id = NULL,
		       queue_depth = 0
		 WHERE status = 'terminated'
		   AND (current_job_id IS NOT NULL OR queue_depth != 0)`); err != nil {
		return err
	}
	_, err := database.Exec(`
		WITH live_targets AS MATERIALIZED (
			SELECT id, kind, host, launch_id
			  FROM execution_targets
			 WHERE status != 'terminated'
		), candidate_jobs AS MATERIALIZED (
			SELECT ja.job_id AS id
			  FROM job_attempts ja
			 WHERE ja.target_id IN (SELECT id FROM live_targets)
			   AND ` + occupancyCandidateAttemptPredicate + `
			UNION
			SELECT ja.job_id
			  FROM job_attempts ja
			 WHERE ja.target_id IS NULL
			   AND ` + occupancyCandidateAttemptPredicate + `
			   AND (ja.host IN (SELECT host FROM live_targets WHERE kind = 'inventory_host')
			        OR ja.launch_id IN (SELECT launch_id FROM live_targets WHERE kind = 'rental_instance'))
			UNION
			SELECT ja.job_id
			  FROM job_attempts ja
			 WHERE ja.target_id IN (
			           SELECT target_id FROM job_attempts
			           EXCEPT
			           SELECT id FROM execution_targets WHERE kind IN ('inventory_host', 'rental_instance')
			       )
			   AND ` + occupancyCandidateAttemptPredicate + `
		), agg AS MATERIALIZED (
			SELECT js.effective_target_kind AS kind,
			       js.host AS host,
			       js.launch_id AS launch_id,
			       MIN(CASE WHEN js.status = 'running' THEN js.id END) AS running_job_id,
			       SUM(CASE WHEN js.status IN ('queued', 'pending_placement') THEN 1 ELSE 0 END) AS queue_depth
			  FROM candidate_jobs c CROSS JOIN job_status js ON js.id = c.id
			 WHERE js.status IN ('running', 'queued', 'pending_placement')
			 GROUP BY js.effective_target_kind, js.host, js.launch_id
		)
		UPDATE execution_targets
		   SET current_job_id = (
		           SELECT MIN(a.running_job_id)
		             FROM agg a
		            WHERE a.kind = execution_targets.kind
		              AND ((execution_targets.kind = 'inventory_host' AND a.host = execution_targets.host)
		                   OR (execution_targets.kind = 'rental_instance' AND a.launch_id = execution_targets.launch_id))
		       ),
		       queue_depth = COALESCE((
		           SELECT SUM(a.queue_depth)
		             FROM agg a
		            WHERE a.kind = execution_targets.kind
		              AND ((execution_targets.kind = 'inventory_host' AND a.host = execution_targets.host)
		                   OR (execution_targets.kind = 'rental_instance' AND a.launch_id = execution_targets.launch_id))
		       ), 0)
		 WHERE status != 'terminated'`)
	return err
}

func relationExists(database dbExecer, name string) (bool, error) {
	var count int
	err := database.QueryRow(
		`SELECT COUNT(*) FROM sqlite_master WHERE name = ? AND type IN ('table','view')`,
		name,
	).Scan(&count)
	return count > 0, err
}

func UpsertInventoryExecutionTarget(database *sql.DB, host string) error {
	host = strings.TrimSpace(host)
	if database == nil || host == "" || IsLaunchHost(host) {
		return nil
	}
	now := time.Now().Unix()
	_, err := database.Exec(`
		INSERT INTO execution_targets (kind, host, status, created_at, updated_at, last_observed_at)
		VALUES ('inventory_host', ?, 'ready', ?, ?, ?)
		ON CONFLICT(host) WHERE kind = 'inventory_host' DO UPDATE SET
			updated_at = excluded.updated_at,
			last_observed_at = excluded.last_observed_at`,
		host, now, now, now)
	return err
}

func EnsureRentalExecutionTarget(database *sql.DB, launchID int64) error {
	if database == nil || launchID <= 0 {
		return nil
	}
	return ensureRentalExecutionTarget(database, launchID)
}

func ensureRentalExecutionTarget(database dbExecer, launchID int64) error {
	_, err := database.Exec(`
		INSERT INTO execution_targets
			(kind, host, launch_id, status, gpu_class, gpu_mem_gb, num_gpus, cordoned, cordon_reason, cordoned_at,
			 deadline_unix, created_at, updated_at, last_observed_at)
		SELECT 'rental_instance',
		       'rental:' || l.id,
		       l.id,
		       CASE
		         WHEN l.status IN ('planned','launching') THEN 'provisioning'
		         WHEN l.status IN ('running','grace') THEN 'running'
		         WHEN l.status = 'paused' THEN 'draining'
		         ELSE 'terminated'
		       END,
		       l.gpu_class,
		       COALESCE(l.gpu_mem_gb, 0),
		       COALESCE(l.num_gpus, 0),
		       COALESCE(l.cordoned, 0),
		       l.cordon_reason,
		       l.cordoned_at,
		       l.grace_deadline,
		       l.created_at,
		       strftime('%s','now'),
		       COALESCE(l.agent_ready_at_unix, l.ready_at, l.launched_at, l.created_at)
		  FROM launches l
		 WHERE l.id = ?
		ON CONFLICT(launch_id) WHERE kind = 'rental_instance' DO UPDATE SET
			status = excluded.status,
			gpu_class = excluded.gpu_class,
			gpu_mem_gb = excluded.gpu_mem_gb,
			num_gpus = excluded.num_gpus,
			cordoned = excluded.cordoned,
			cordon_reason = excluded.cordon_reason,
			cordoned_at = excluded.cordoned_at,
			deadline_unix = excluded.deadline_unix,
			updated_at = excluded.updated_at,
			last_observed_at = excluded.last_observed_at`, launchID)
	if err != nil {
		return err
	}
	_, err = database.Exec(`
		UPDATE launches
		   SET target_id = (
		       SELECT id FROM execution_targets
		        WHERE kind = 'rental_instance' AND launch_id = ?
		   )
		 WHERE id = ?`, launchID, launchID)
	return err
}

func SetExecutionTargetCordoned(database *sql.DB, targetID int64, cordoned bool, reason string) error {
	var kind string
	var launchID sql.NullInt64
	if err := database.QueryRow(`SELECT kind, launch_id FROM execution_targets WHERE id = ?`, targetID).Scan(&kind, &launchID); err != nil {
		return err
	}
	if kind == string(ExecutionTargetRentalInstance) && launchID.Valid {
		return SetLaunchCordoned(database, launchID.Int64, cordoned, reason)
	}
	return setInventoryExecutionTargetCordoned(database, targetID, cordoned, reason, false)
}

// SetInventoryExecutionTargetCordoned is the native inventory cordon write:
// placement eligibility, cordon reason, and the versioned admission policy the
// host's queue runner must acknowledge all change in one transaction.
func SetInventoryExecutionTargetCordoned(database *sql.DB, host string, cordoned bool, reason string) error {
	return setInventoryHostCordon(database, host, cordoned, reason, false)
}

// SetInventoryExecutionTargetCordonedManually records an operator's explicit
// uncordon as a tombstone for the active schedule occurrence, in the same
// transaction as the cordon flag and admission policy.
func SetInventoryExecutionTargetCordonedManually(database *sql.DB, host string, cordoned bool, reason string) error {
	return setInventoryHostCordon(database, host, cordoned, reason, true)
}

func setInventoryHostCordon(database *sql.DB, host string, cordoned bool, reason string, operator bool) error {
	if err := UpsertInventoryExecutionTarget(database, host); err != nil {
		return err
	}
	var id int64
	if err := database.QueryRow(`SELECT id FROM execution_targets WHERE kind = 'inventory_host' AND host = ?`, host).Scan(&id); err != nil {
		return err
	}
	return setInventoryExecutionTargetCordoned(database, id, cordoned, reason, operator)
}

// setInventoryExecutionTargetCordoned is the shared persistence path for every
// inventory cordon writer (operator, schedule, source-sync health). The
// admission generation advances only when the policy actually flips, so a
// retry or routine refresh republishes the identical generation.
func setInventoryExecutionTargetCordoned(database *sql.DB, targetID int64, cordoned bool, reason string, operator bool) error {
	flag := 0
	status := ExecutionTargetReady
	var reasonArg, cordonedAtArg any
	now := time.Now().Unix()
	if cordoned {
		flag = 1
		status = ExecutionTargetDraining
		if reason != "" {
			reasonArg = reason
		}
		cordonedAtArg = now
	}
	tx, err := database.Begin()
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var host string
	var prior int
	if err := tx.QueryRow(
		`SELECT host, cordoned FROM execution_targets WHERE id = ? AND kind = 'inventory_host'`,
		targetID).Scan(&host, &prior); err != nil {
		return err
	}
	if _, err := tx.Exec(
		`UPDATE execution_targets SET cordoned = ?, cordon_reason = ?, cordoned_at = ?, status = ?, updated_at = ? WHERE id = ? AND kind = 'inventory_host'`,
		flag, reasonArg, cordonedAtArg, string(status), now, targetID); err != nil {
		return err
	}
	if err := recordInventoryHostAdmissionPolicy(tx, host, cordoned, prior != 0, now); err != nil {
		return fmt.Errorf("record admission policy for host %s: %w", host, err)
	}
	if operator && !cordoned {
		if _, err := tx.Exec(`UPDATE inventory_cordon_schedule_state SET restore_on_exit = 2 WHERE host = ?`, host); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// InventoryCordonScheduleState records the occurrence currently applied to a host.
type InventoryCordonScheduleState struct {
	Start     int64
	End       int64
	Restore   bool
	Tombstone bool
	Reason    string
}

func GetInventoryCordonScheduleState(ctx context.Context, database *sql.DB, host string) (*InventoryCordonScheduleState, error) {
	var state InventoryCordonScheduleState
	var restore int
	err := database.QueryRowContext(ctx, `SELECT occurrence_start, occurrence_end, restore_on_exit, reason FROM inventory_cordon_schedule_state WHERE host = ?`, host).Scan(&state.Start, &state.End, &restore, &state.Reason)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	state.Restore = restore == 1
	state.Tombstone = restore == 2
	return &state, nil
}

// ListInventoryCordonScheduleStates returns every persisted occurrence keyed by host.
func ListInventoryCordonScheduleStates(ctx context.Context, database *sql.DB) (map[string]InventoryCordonScheduleState, error) {
	rows, err := database.QueryContext(ctx, `SELECT host, occurrence_start, occurrence_end, restore_on_exit, reason FROM inventory_cordon_schedule_state`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := make(map[string]InventoryCordonScheduleState)
	for rows.Next() {
		var host string
		var state InventoryCordonScheduleState
		var restore int
		if err := rows.Scan(&host, &state.Start, &state.End, &restore, &state.Reason); err != nil {
			return nil, err
		}
		state.Restore = restore == 1
		state.Tombstone = restore == 2
		states[host] = state
	}
	return states, rows.Err()
}

func SetInventoryCordonScheduleState(ctx context.Context, database *sql.DB, host string, state InventoryCordonScheduleState) error {
	_, err := database.ExecContext(ctx, `INSERT INTO inventory_cordon_schedule_state(host, occurrence_start, occurrence_end, restore_on_exit, reason) VALUES(?,?,?,?,?) ON CONFLICT(host) DO UPDATE SET occurrence_start=excluded.occurrence_start, occurrence_end=excluded.occurrence_end, restore_on_exit=excluded.restore_on_exit, reason=excluded.reason`, host, state.Start, state.End, state.Restore, state.Reason)
	return err
}

func ClearInventoryCordonScheduleState(ctx context.Context, database *sql.DB, host string) error {
	_, err := database.ExecContext(ctx, `DELETE FROM inventory_cordon_schedule_state WHERE host = ?`, host)
	return err
}

func IsInventoryExecutionTargetCordoned(ctx context.Context, database *sql.DB, host string) (bool, string, error) {
	host = strings.TrimSpace(host)
	if database == nil || host == "" || IsLaunchHost(host) {
		return false, "", nil
	}
	var cordoned int
	var reason sql.NullString
	err := database.QueryRowContext(ctx,
		`SELECT cordoned, cordon_reason FROM execution_targets WHERE kind = 'inventory_host' AND host = ?`,
		host).Scan(&cordoned, &reason)
	if err == sql.ErrNoRows {
		return false, "", nil
	}
	if err != nil {
		return false, "", err
	}
	if reason.Valid {
		return cordoned != 0, reason.String, nil
	}
	return cordoned != 0, "", nil
}

func ListExecutionTargets(database *sql.DB) ([]*ExecutionTarget, error) {
	if err := SyncExecutionTargets(database); err != nil {
		return nil, err
	}
	return ListExecutionTargetsCached(database)
}

// ListExecutionTargetsCached reads execution target rows without first running
// the backfill/occupancy refresh. Use this from display paths that must stay
// responsive and can tolerate the already-maintained cached counters.
func ListExecutionTargetsCached(database *sql.DB) ([]*ExecutionTarget, error) {
	rows, err := database.Query(`SELECT ` + executionTargetSelectColumns + ` FROM execution_targets ORDER BY kind ASC, updated_at DESC, id DESC`)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var targets []*ExecutionTarget
	for rows.Next() {
		t, err := scanExecutionTarget(rows)
		if err != nil {
			return nil, err
		}
		targets = append(targets, t)
	}
	return targets, rows.Err()
}

func GetExecutionTarget(database *sql.DB, id int64) (*ExecutionTarget, error) {
	if err := SyncExecutionTargets(database); err != nil {
		return nil, err
	}
	row := database.QueryRow(`SELECT `+executionTargetSelectColumns+` FROM execution_targets WHERE id = ?`, id)
	t, err := scanExecutionTarget(row)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return t, err
}

type executionTargetScanner interface {
	Scan(dest ...any) error
}

func scanExecutionTarget(row executionTargetScanner) (*ExecutionTarget, error) {
	var t ExecutionTarget
	var launchID, cordonedAt, deadline, currentJob, lastObserved sql.NullInt64
	var gpuClass, reason sql.NullString
	var cordoned int
	if err := row.Scan(
		&t.ID, &t.Kind, &t.Host, &launchID, &t.Status, &gpuClass, &t.GPUMemGB, &t.NumGPUs,
		&cordoned, &reason, &cordonedAt, &deadline, &currentJob, &t.QueueDepth,
		&t.CreatedAt, &t.UpdatedAt, &lastObserved,
	); err != nil {
		return nil, err
	}
	if launchID.Valid {
		t.LaunchID = &launchID.Int64
	}
	if gpuClass.Valid {
		t.GPUClass = gpuClass.String
	}
	t.Cordoned = cordoned != 0
	if reason.Valid {
		t.CordonReason = reason.String
	}
	if cordonedAt.Valid {
		t.CordonedAt = &cordonedAt.Int64
	}
	if deadline.Valid {
		t.DeadlineUnix = &deadline.Int64
	}
	if currentJob.Valid {
		t.CurrentJobID = &currentJob.Int64
	}
	if lastObserved.Valid {
		t.LastObservedAt = &lastObserved.Int64
	}
	return &t, nil
}
