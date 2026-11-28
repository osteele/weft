// Package migrations owns weft's database schema evolution. It uses goose
// (github.com/pressly/goose) as the migration runner.
//
// History before this package was a hand-rolled two-tier system (a monolithic
// idempotent initSchema body plus an append-only versionedMigrations list).
// That history has been squashed: the entire schema as of the squash is the
// single v1 baseline below, applied as a goose Go migration. New schema
// changes are added as ordinary goose SQL files under sql/ (NNNNN_name.sql).
package migrations

import (
	"context"
	"database/sql"
	"embed"
	"fmt"
	"io/fs"
	"strconv"
	"strings"

	"github.com/pressly/goose/v3"
)

// baselineSchema is the complete schema as of the squash — every table,
// index, trigger and view. Extracted verbatim from the live database with
// `sqlite3 .schema`, then normalized so every statement is idempotent
// (CREATE ... IF NOT EXISTS). It is therefore safe to apply to the one
// pre-goose database, where every statement is a no-op.
//
//go:embed baseline_schema.sql
var baselineSchema string

// sqlMigrations holds versioned .sql migrations (v2 onward). goose scans it
// for files matching NNNNN_name.sql; non-matching files (README.md) are
// ignored.
//
//go:embed sql
var sqlMigrations embed.FS

// newProvider builds a goose provider over weft's schema: the squashed v1
// baseline (a Go migration) plus any versioned .sql migrations under sql/.
func newProvider(db *sql.DB) (*goose.Provider, error) {
	sub, err := fs.Sub(sqlMigrations, "sql")
	if err != nil {
		return nil, fmt.Errorf("migrations sub-fs: %w", err)
	}
	baseline := goose.NewGoMigration(
		1,
		&goose.GoFunc{RunDB: applyBaseline},
		&goose.GoFunc{RunDB: dropBaseline},
	)
	// Go-only at version 9: the squashed pre-goose baseline already contains
	// this column, so the one-time pre-goose upgrade path needs a conditional
	// ALTER TABLE.
	addProbeSeen := goose.NewGoMigration(
		9,
		&goose.GoFunc{RunDB: applyAddOnStartProbeSeenColumn},
		&goose.GoFunc{RunDB: dropAddOnStartProbeSeenColumn},
	)
	addAbandonedAttempts := goose.NewGoMigration(
		18,
		&goose.GoFunc{RunDB: applyAddAbandonedAttemptFields},
		&goose.GoFunc{RunDB: dropAddAbandonedAttemptFields},
	)
	addMoveIntentTargetHost := goose.NewGoMigration(
		19,
		&goose.GoFunc{RunDB: applyAddMoveIntentTargetHost},
		&goose.GoFunc{RunDB: dropAddMoveIntentTargetHost},
	)
	addMoveTargetAttempts := goose.NewGoMigration(
		20,
		&goose.GoFunc{RunDB: applyAddMoveTargetAttempts},
		&goose.GoFunc{RunDB: dropAddMoveTargetAttempts},
	)
	addMoveIntentTargetRequest := goose.NewGoMigration(
		21,
		&goose.GoFunc{RunDB: applyAddMoveIntentTargetRequest},
		&goose.GoFunc{RunDB: dropAddMoveIntentTargetRequest},
	)
	repairMoveIntentLaunchConfirmTrigger := goose.NewGoMigration(
		22,
		&goose.GoFunc{RunDB: applyRepairMoveIntentLaunchConfirmTrigger},
		&goose.GoFunc{RunDB: dropRepairMoveIntentLaunchConfirmTrigger},
	)
	addResultsVerifyDetail := goose.NewGoMigration(
		23,
		&goose.GoFunc{RunDB: applyAddResultsVerifyDetailColumn},
		&goose.GoFunc{RunDB: dropAddResultsVerifyDetailColumn},
	)
	addCampaignMachineAntiAffinity := goose.NewGoMigration(
		24,
		&goose.GoFunc{RunDB: applyAddCampaignMachineAntiAffinity},
		&goose.GoFunc{RunDB: dropAddCampaignMachineAntiAffinity},
	)
	repairCampaignAffinityMachines := goose.NewGoMigration(
		26,
		&goose.GoFunc{RunDB: applyRepairCampaignAffinityMachinesColumn},
		&goose.GoFunc{RunDB: dropRepairCampaignAffinityMachinesColumn},
	)
	addLaunchRunpodCloudType := goose.NewGoMigration(
		27,
		&goose.GoFunc{RunDB: applyAddLaunchRunpodCloudTypeColumn},
		&goose.GoFunc{RunDB: dropAddLaunchRunpodCloudTypeColumn},
	)
	addCheckpointAssetMetadata := goose.NewGoMigration(
		28,
		&goose.GoFunc{RunDB: applyAddCheckpointAssetMetadataColumns},
		&goose.GoFunc{RunDB: dropAddCheckpointAssetMetadataColumns},
	)
	addJobSubmitToken := goose.NewGoMigration(
		30,
		&goose.GoFunc{RunDB: applyAddJobSubmitToken},
		&goose.GoFunc{RunDB: dropAddJobSubmitToken},
	)
	repairCloudStartingJobStatus := goose.NewGoMigration(
		31,
		&goose.GoFunc{RunDB: applyRepairCloudStartingJobStatus},
		&goose.GoFunc{RunDB: dropRepairCloudStartingJobStatus},
	)
	optimizeJobStatusLatestAttempt := goose.NewGoMigration(
		32,
		&goose.GoFunc{RunDB: applyOptimizeJobStatusLatestAttempt},
		&goose.GoFunc{RunDB: dropOptimizeJobStatusLatestAttempt},
	)
	addExternalSyncWarning := goose.NewGoMigration(
		35,
		&goose.GoFunc{RunDB: applyAddExternalSyncWarningColumns},
		&goose.GoFunc{RunDB: dropAddExternalSyncWarningColumns},
	)
	dropSpeculativeHostRegistry := goose.NewGoMigration(
		37,
		&goose.GoFunc{RunDB: applyDropSpeculativeHostRegistry},
		&goose.GoFunc{RunDB: undoDropSpeculativeHostRegistry},
	)
	addLaunchDriverVersion := goose.NewGoMigration(
		39,
		&goose.GoFunc{RunDB: applyAddLaunchDriverVersionColumn},
		&goose.GoFunc{RunDB: dropAddLaunchDriverVersionColumn},
	)
	addAgentProtocol := goose.NewGoMigration(
		40,
		&goose.GoFunc{RunDB: applyAddAgentProtocolColumn},
		&goose.GoFunc{RunDB: dropAddAgentProtocolColumn},
	)
	addLaunchNVLinkBandwidth := goose.NewGoMigration(
		43,
		&goose.GoFunc{RunDB: applyAddLaunchNVLinkBandwidthColumn},
		&goose.GoFunc{RunDB: dropAddLaunchNVLinkBandwidthColumn},
	)
	addJobProgressChangedAt := goose.NewGoMigration(
		44,
		&goose.GoFunc{RunDB: applyAddJobProgressChangedAtColumn},
		&goose.GoFunc{RunDB: dropAddJobProgressChangedAtColumn},
	)
	addExternalCancelIntent := goose.NewGoMigration(
		45,
		&goose.GoFunc{RunTx: applyAddExternalCancelIntentColumn},
		&goose.GoFunc{RunTx: dropAddExternalCancelIntentColumn},
	)
	// Go-only: guarded column add, per the addResultsVerifyDetail note above.
	addCancelRequestedAt := goose.NewGoMigration(
		48,
		&goose.GoFunc{RunDB: applyAddCancelRequestedAt},
		&goose.GoFunc{RunDB: dropAddCancelRequestedAt},
	)
	// Go-only: guarded column add, per the addResultsVerifyDetail note above.
	addJobSubmitterSession := goose.NewGoMigration(
		49,
		&goose.GoFunc{RunDB: applyAddJobSubmitterSession},
		&goose.GoFunc{RunDB: dropAddJobSubmitterSession},
	)
	// Go-only: guarded column add, per the addResultsVerifyDetail note above.
	addJobProjectRoot := goose.NewGoMigration(
		52,
		&goose.GoFunc{RunDB: applyAddJobProjectRoot},
		&goose.GoFunc{RunDB: dropAddJobProjectRoot},
	)
	// Go-only: these columns may already exist in a current-schema fixture
	// whose goose version was rewound to exercise upgrade recovery.
	addHFPrewarmTransferMetrics := goose.NewGoMigration(
		55,
		&goose.GoFunc{RunDB: applyAddHFPrewarmTransferMetrics},
		&goose.GoFunc{RunDB: dropAddHFPrewarmTransferMetrics},
	)
	refreshJobStatusForDependencySkips := goose.NewGoMigration(
		56,
		&goose.GoFunc{RunDB: applyRefreshJobStatusForDependencySkips},
		&goose.GoFunc{RunDB: applyRefreshJobStatusForDependencySkips},
	)
	addRawTelemetryStorage := goose.NewGoMigration(
		58,
		&goose.GoFunc{RunDB: applyAddRawTelemetryStorage},
		&goose.GoFunc{RunDB: dropAddRawTelemetryStorage},
	)
	addEdgeSubmissionProvenance := goose.NewGoMigration(
		60,
		&goose.GoFunc{RunDB: applyAddEdgeSubmissionProvenance},
		&goose.GoFunc{RunDB: dropAddEdgeSubmissionProvenance},
	)
	addEdgeAuthorizedTargets := goose.NewGoMigration(
		61,
		&goose.GoFunc{RunDB: applyAddEdgeAuthorizedTargets},
		&goose.GoFunc{RunDB: dropAddEdgeAuthorizedTargets},
	)
	addBugRecurrenceColumns := goose.NewGoMigration(
		63,
		&goose.GoFunc{RunDB: applyAddBugRecurrenceColumns},
		&goose.GoFunc{RunDB: dropAddBugRecurrenceColumns},
	)
	addJobKillAttribution := goose.NewGoMigration(
		64,
		&goose.GoFunc{RunDB: applyAddJobKillAttribution},
		&goose.GoFunc{RunDB: dropAddJobKillAttribution},
	)
	addJobCPUReserveCores := goose.NewGoMigration(
		67,
		&goose.GoFunc{RunDB: applyAddJobCPUReserveCores},
		&goose.GoFunc{RunDB: dropAddJobCPUReserveCores},
	)
	addJobSetupPolicy := goose.NewGoMigration(
		68,
		&goose.GoFunc{RunDB: applyAddJobSetupPolicy},
		&goose.GoFunc{RunDB: dropAddJobSetupPolicy},
	)
	addAutopilotLastPassErrorKind := goose.NewGoMigration(
		72,
		&goose.GoFunc{RunDB: applyAddAutopilotLastPassErrorKind},
		&goose.GoFunc{RunDB: dropAddAutopilotLastPassErrorKind},
	)
	addLifecycleHookFailedAttempts := goose.NewGoMigration(
		75,
		&goose.GoFunc{RunDB: applyAddLifecycleHookFailedAttempts},
		&goose.GoFunc{RunDB: dropAddLifecycleHookFailedAttempts},
	)
	addLaunchGPUProbe := goose.NewGoMigration(
		77,
		&goose.GoFunc{RunDB: applyAddLaunchGPUProbeColumn},
		&goose.GoFunc{RunDB: dropAddLaunchGPUProbeColumn},
	)
	refreshHedgeAuthorityViews := goose.NewGoMigration(
		79,
		&goose.GoFunc{RunDB: applyRefreshHedgeAuthorityViews},
		&goose.GoFunc{RunDB: applyRefreshHedgeAuthorityViews},
	)
	addHostTelemetry := goose.NewGoMigration(
		81,
		&goose.GoFunc{RunDB: applyAddHostTelemetry},
		&goose.GoFunc{RunDB: dropAddHostTelemetry},
	)
	repairWorkerSemanticJobStatus := goose.NewGoMigration(
		83,
		&goose.GoFunc{RunDB: applyRepairWorkerSemanticJobStatus},
		&goose.GoFunc{RunDB: applyRepairWorkerSemanticJobStatus},
	)
	addRentalBudgetLedger := goose.NewGoMigration(
		84,
		&goose.GoFunc{RunDB: applyRentalBudgetLedger},
		&goose.GoFunc{RunDB: dropRentalBudgetLedger},
	)
	refreshOpenAttemptTargetViews := goose.NewGoMigration(
		87,
		&goose.GoFunc{RunDB: recreateAuthoritativeJobStatusView},
		&goose.GoFunc{RunDB: recreateAuthoritativeJobStatusView},
	)
	boundLaunchMembership := goose.NewGoMigration(
		90,
		&goose.GoFunc{RunTx: applyBoundLaunchMembership},
		&goose.GoFunc{RunTx: undoBoundLaunchMembership},
	)
	return goose.NewProvider(
		goose.DialectSQLite3,
		db,
		sub,
		goose.WithGoMigrations(baseline, addProbeSeen, addAbandonedAttempts, addMoveIntentTargetHost, addMoveTargetAttempts, addMoveIntentTargetRequest, repairMoveIntentLaunchConfirmTrigger, addResultsVerifyDetail, addCampaignMachineAntiAffinity, repairCampaignAffinityMachines, addLaunchRunpodCloudType, addCheckpointAssetMetadata, addJobSubmitToken, repairCloudStartingJobStatus, optimizeJobStatusLatestAttempt, addExternalSyncWarning, dropSpeculativeHostRegistry, addLaunchDriverVersion, addAgentProtocol, addLaunchNVLinkBandwidth, addJobProgressChangedAt, addExternalCancelIntent, addCancelRequestedAt, addJobSubmitterSession, addJobProjectRoot, addHFPrewarmTransferMetrics, refreshJobStatusForDependencySkips, addRawTelemetryStorage, addEdgeSubmissionProvenance, addEdgeAuthorizedTargets, addBugRecurrenceColumns, addJobKillAttribution, addJobCPUReserveCores, addJobSetupPolicy, addAutopilotLastPassErrorKind, addLifecycleHookFailedAttempts, addLaunchGPUProbe, refreshHedgeAuthorityViews, addHostTelemetry, repairWorkerSemanticJobStatus, addRentalBudgetLedger, refreshOpenAttemptTargetViews, boundLaunchMembership),
		goose.WithDisableGlobalRegistry(true),
	)
}

func applyRefreshJobStatusForDependencySkips(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `DROP VIEW IF EXISTS job_status; DROP VIEW IF EXISTS authoritative_job_attempts`); err != nil {
		return fmt.Errorf("drop authoritative views: %w", err)
	}
	sqlBytes, err := fs.ReadFile(sqlMigrations, "sql/current_authoritative_views.sql")
	if err != nil {
		return fmt.Errorf("read authoritative views: %w", err)
	}
	if _, err := db.ExecContext(ctx, string(sqlBytes)); err != nil {
		return fmt.Errorf("refresh authoritative views: %w", err)
	}
	return nil
}

func applyRefreshHedgeAuthorityViews(ctx context.Context, db *sql.DB) error {
	return recreateAuthoritativeJobStatusView(ctx, db)
}

func applyRepairWorkerSemanticJobStatus(ctx context.Context, db *sql.DB) error {
	return recreateAuthoritativeJobStatusView(ctx, db)
}

func applyRentalBudgetLedger(ctx context.Context, db *sql.DB) error {
	for _, statement := range []string{
		`CREATE TABLE rental_budgets (
			id INTEGER PRIMARY KEY,
			target_micros INTEGER NOT NULL CHECK (target_micros > 0),
			billing_slop_micros INTEGER NOT NULL CHECK (billing_slop_micros >= 0),
			created_at TIMESTAMP NOT NULL
		)`,
		`ALTER TABLE launches ADD COLUMN rental_budget_id INTEGER REFERENCES rental_budgets(id)`,
		`ALTER TABLE jobs ADD COLUMN rental_budget_id INTEGER REFERENCES rental_budgets(id)`,
		`CREATE INDEX jobs_rental_budget_id_idx ON jobs(rental_budget_id) WHERE rental_budget_id IS NOT NULL`,
		`CREATE TABLE rental_create_attempts (
			id INTEGER PRIMARY KEY,
			budget_id INTEGER REFERENCES rental_budgets(id),
			launch_id INTEGER NOT NULL,
			reservation_key TEXT NOT NULL UNIQUE,
			provider TEXT NOT NULL,
			label TEXT NOT NULL UNIQUE,
			provider_instance_id TEXT,
			reservation_micros INTEGER NOT NULL CHECK (reservation_micros >= 0),
			hourly_rate_micros INTEGER NOT NULL CHECK (hourly_rate_micros >= 0),
			created_at TIMESTAMP NOT NULL,
			dispatched_at TIMESTAMP,
			destroy_succeeded_at TIMESTAMP,
			absent_observed_at TIMESTAMP,
			provisional_micros INTEGER CHECK (provisional_micros >= 0),
			actual_micros INTEGER,
			actual_source TEXT,
			actual_observed_at TIMESTAMP,
			actual_final BOOLEAN NOT NULL DEFAULT FALSE,
			last_error TEXT,
			state TEXT NOT NULL CHECK (state IN ('reserved','unknown','allocated','confirmed_no_allocation','gone')),
			CHECK (absent_observed_at IS NULL OR (destroy_succeeded_at IS NOT NULL AND absent_observed_at >= destroy_succeeded_at))
		)`,
		`CREATE TRIGGER rental_budget_job_scope_update
			BEFORE UPDATE OF rental_budget_id ON jobs
			WHEN NEW.rental_budget_id IS NOT OLD.rental_budget_id
			 AND EXISTS (
				SELECT 1 FROM job_open_attempts jo
				JOIN authoritative_job_attempts ja ON ja.id=jo.attempt_id
				JOIN launches l ON l.id=ja.launch_id
				WHERE jo.job_id=NEW.id AND ja.end_time IS NULL AND ja.abandoned_at IS NULL
				  AND ja.launch_id IS NOT NULL
				  AND COALESCE(l.rental_budget_id,0) != COALESCE(NEW.rental_budget_id,0)
			 )
			BEGIN SELECT RAISE(ABORT, 'rental budget scope conflict'); END`,
		`CREATE TRIGGER rental_budget_launch_scope_update
			BEFORE UPDATE OF rental_budget_id ON launches
			WHEN NEW.rental_budget_id IS NOT OLD.rental_budget_id
			 AND EXISTS (
				SELECT 1 FROM job_open_attempts jo
				JOIN authoritative_job_attempts ja ON ja.id=jo.attempt_id
				JOIN jobs j ON j.id=ja.job_id
				WHERE ja.launch_id=OLD.id AND ja.end_time IS NULL AND ja.abandoned_at IS NULL
				  AND COALESCE(j.rental_budget_id,0) != COALESCE(NEW.rental_budget_id,0)
			 )
			BEGIN SELECT RAISE(ABORT, 'rental budget scope conflict'); END`,
		`CREATE TRIGGER rental_budget_attempt_scope_insert
			BEFORE INSERT ON job_attempts
			WHEN NEW.launch_id IS NOT NULL
			 AND COALESCE((SELECT rental_budget_id FROM jobs WHERE id=NEW.job_id),0)
			     != COALESCE((SELECT rental_budget_id FROM launches WHERE id=NEW.launch_id),0)
			BEGIN SELECT RAISE(ABORT, 'rental budget scope conflict'); END`,
		`CREATE TRIGGER rental_budget_attempt_scope_update
			BEFORE UPDATE OF job_id, launch_id ON job_attempts
			WHEN NEW.launch_id IS NOT NULL
			 AND COALESCE((SELECT rental_budget_id FROM jobs WHERE id=NEW.job_id),0)
			     != COALESCE((SELECT rental_budget_id FROM launches WHERE id=NEW.launch_id),0)
			BEGIN SELECT RAISE(ABORT, 'rental budget scope conflict'); END`,
		`CREATE UNIQUE INDEX rental_attempt_provider_instance_unique ON rental_create_attempts(provider,provider_instance_id) WHERE provider_instance_id IS NOT NULL`,
		`CREATE INDEX rental_attempts_budget_state_idx ON rental_create_attempts(budget_id,state)`,
		`CREATE INDEX rental_attempts_launch_idx ON rental_create_attempts(launch_id)`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("apply rental budget ledger migration: %w", err)
		}
	}
	return recreateAuthoritativeJobStatusView(ctx, db)
}

func dropRentalBudgetLedger(ctx context.Context, db *sql.DB) error {
	var jobStatusSQL string
	if err := db.QueryRowContext(ctx, `SELECT sql FROM sqlite_master WHERE type='view' AND name='job_status'`).Scan(&jobStatusSQL); err != nil {
		return fmt.Errorf("read job_status before removing rental budget columns: %w", err)
	}
	const budgetProjection = "\tj.rental_budget_id,\n"
	if strings.Count(jobStatusSQL, budgetProjection) != 1 {
		return fmt.Errorf("job_status has an unexpected rental budget projection")
	}
	jobStatusSQL = strings.Replace(jobStatusSQL, budgetProjection, "", 1)
	for _, statement := range []string{
		// Keep dependent views valid while ALTER TABLE reparses the schema.
		`DROP TRIGGER IF EXISTS rental_budget_attempt_scope_update`,
		`DROP TRIGGER IF EXISTS rental_budget_attempt_scope_insert`,
		`DROP TRIGGER IF EXISTS rental_budget_launch_scope_update`,
		`DROP TRIGGER IF EXISTS rental_budget_job_scope_update`,
		`DROP VIEW job_status; ` + jobStatusSQL,
		`DROP TABLE rental_create_attempts`,
		`ALTER TABLE launches DROP COLUMN rental_budget_id`,
		`DROP INDEX jobs_rental_budget_id_idx`,
		`ALTER TABLE jobs DROP COLUMN rental_budget_id`,
		`DROP TABLE rental_budgets`,
	} {
		if _, err := db.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("revert rental budget ledger migration: %w", err)
		}
	}
	return recreateAuthoritativeJobStatusView(ctx, db)
}

// applyAddOnStartProbeSeenColumn adds launches.first_onstart_probe_seen_unix
// and its partial index. SQLite has no ALTER TABLE ... ADD COLUMN IF NOT
// EXISTS, so we ask pragma_table_info first and skip the ALTER if the column
// is already there (true for any DB that picked up the column from the
// baseline). This keeps the one existing pre-goose upgrade path harmless while
// goose records version 9.
func applyAddOnStartProbeSeenColumn(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "launches", "first_onstart_probe_seen_unix")
	if err != nil {
		return fmt.Errorf("inspect launches columns: %w", err)
	}
	if !exists {
		if _, err := db.ExecContext(ctx,
			`ALTER TABLE launches ADD COLUMN first_onstart_probe_seen_unix INTEGER`,
		); err != nil {
			return fmt.Errorf("add first_onstart_probe_seen_unix column: %w", err)
		}
	}
	if _, err := db.ExecContext(ctx,
		`CREATE INDEX IF NOT EXISTS idx_launches_first_onstart_probe_seen
		    ON launches(first_onstart_probe_seen_unix)
		    WHERE first_onstart_probe_seen_unix IS NOT NULL`,
	); err != nil {
		return fmt.Errorf("create first_onstart_probe_seen index: %w", err)
	}
	return nil
}

func dropAddOnStartProbeSeenColumn(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx,
		`DROP INDEX IF EXISTS idx_launches_first_onstart_probe_seen`,
	); err != nil {
		return err
	}
	// SQLite ALTER TABLE DROP COLUMN exists since 3.35 but is brittle in
	// the presence of indexes and FKs. Down is best-effort; the index
	// drop above is the load-bearing part for a clean re-up.
	_, _ = db.ExecContext(ctx, `ALTER TABLE launches DROP COLUMN first_onstart_probe_seen_unix`)
	return nil
}

// applyAddBugRecurrenceColumns adds the post-close recurrence counters to the
// legacy bugs table in this database. SQLite has no ALTER TABLE ... ADD COLUMN
// IF NOT EXISTS, so the ALTER is guarded by a pragma_table_info check — the
// standalone bug ledger adds the same columns through the equivalent check in
// initBugSchema, and the two schemas stay shaped alike.
func applyAddBugRecurrenceColumns(ctx context.Context, db *sql.DB) error {
	for _, col := range []struct{ name, ddl string }{
		{"recurrences", `ALTER TABLE bugs ADD COLUMN recurrences INTEGER NOT NULL DEFAULT 0`},
		{"last_recurrence_at", `ALTER TABLE bugs ADD COLUMN last_recurrence_at INTEGER NOT NULL DEFAULT 0`},
	} {
		exists, err := columnExists(ctx, db, "bugs", col.name)
		if err != nil {
			return fmt.Errorf("inspect bugs columns: %w", err)
		}
		if exists {
			continue
		}
		if _, err := db.ExecContext(ctx, col.ddl); err != nil {
			return fmt.Errorf("add bugs.%s column: %w", col.name, err)
		}
	}
	return nil
}

func dropAddBugRecurrenceColumns(ctx context.Context, db *sql.DB) error {
	for _, col := range []string{"last_recurrence_at", "recurrences"} {
		if _, err := db.ExecContext(ctx, fmt.Sprintf(`ALTER TABLE bugs DROP COLUMN %s`, col)); err != nil {
			return err
		}
	}
	return nil
}

func applyAddAbandonedAttemptFields(ctx context.Context, db *sql.DB) error {
	for _, col := range []struct {
		name string
		ddl  string
	}{
		{"abandoned_at", `ALTER TABLE job_attempts ADD COLUMN abandoned_at INTEGER`},
		{"abandoned_reason", `ALTER TABLE job_attempts ADD COLUMN abandoned_reason TEXT`},
		{"abandoned_by_intent_id", `ALTER TABLE job_attempts ADD COLUMN abandoned_by_intent_id INTEGER REFERENCES move_intents(id)`},
	} {
		exists, err := columnExists(ctx, db, "job_attempts", col.name)
		if err != nil {
			return fmt.Errorf("inspect job_attempts.%s: %w", col.name, err)
		}
		if !exists {
			if _, err := db.ExecContext(ctx, col.ddl); err != nil {
				return fmt.Errorf("add job_attempts.%s: %w", col.name, err)
			}
		}
	}
	sqlBytes, err := fs.ReadFile(sqlMigrations, "sql/abandoned_attempts_v18.sql")
	if err != nil {
		return fmt.Errorf("read abandoned-attempt migration SQL: %w", err)
	}
	if _, err := db.ExecContext(ctx, string(sqlBytes)); err != nil {
		return fmt.Errorf("apply abandoned-attempt migration SQL: %w", err)
	}
	return nil
}

func dropAddAbandonedAttemptFields(ctx context.Context, db *sql.DB) error {
	for _, stmt := range []string{
		`DROP VIEW IF EXISTS job_status`,
		`DROP VIEW IF EXISTS authoritative_job_attempts`,
		`DROP INDEX IF EXISTS idx_job_attempts_authoritative`,
		`ALTER TABLE job_attempts DROP COLUMN abandoned_by_intent_id`,
		`ALTER TABLE job_attempts DROP COLUMN abandoned_reason`,
		`ALTER TABLE job_attempts DROP COLUMN abandoned_at`,
	} {
		_, _ = db.ExecContext(ctx, stmt)
	}
	return nil
}

// applyAddResultsVerifyDetailColumn adds launches.results_verify_detail, a
// reason code recorded when results_verified is set false so the display can
// distinguish an upload failure from a completion manifest that omits a job.
func applyAddResultsVerifyDetailColumn(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "launches", "results_verify_detail")
	if err != nil {
		return fmt.Errorf("inspect launches.results_verify_detail: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx,
		`ALTER TABLE launches ADD COLUMN results_verify_detail TEXT`,
	); err != nil {
		return fmt.Errorf("add launches.results_verify_detail: %w", err)
	}
	return nil
}

func dropAddResultsVerifyDetailColumn(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE launches DROP COLUMN results_verify_detail`)
	return nil
}

func applyAddLaunchRunpodCloudTypeColumn(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "launches", "runpod_cloud_type")
	if err != nil {
		return fmt.Errorf("inspect launches.runpod_cloud_type: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx,
		`ALTER TABLE launches ADD COLUMN runpod_cloud_type TEXT`,
	); err != nil {
		return fmt.Errorf("add launches.runpod_cloud_type: %w", err)
	}
	return nil
}

func dropAddLaunchRunpodCloudTypeColumn(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE launches DROP COLUMN runpod_cloud_type`)
	return nil
}

// applyAddLaunchDriverVersionColumn adds launches.driver_version: the offer's
// NVIDIA driver version (dotted string; "" = unknown), so reuse admission can
// re-check a job's driver-major floor against the instance it would share.
func applyAddLaunchDriverVersionColumn(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "launches", "driver_version")
	if err != nil {
		return fmt.Errorf("inspect launches.driver_version: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx,
		`ALTER TABLE launches ADD COLUMN driver_version TEXT NOT NULL DEFAULT ''`,
	); err != nil {
		return fmt.Errorf("add launches.driver_version: %w", err)
	}
	return nil
}

func dropAddLaunchDriverVersionColumn(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE launches DROP COLUMN driver_version`)
	return nil
}

// applyAddLaunchGPUProbeColumn records the bootstrap GPU probe (driver, CUDA
// driver API, model and compute capability per GPU) on each launch. NULL means
// no probe was recorded. Guarded because SQLite has no ADD COLUMN IF NOT EXISTS
// and the migration tests replay versions against a schema that has it.
func applyAddLaunchGPUProbeColumn(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "launches", "gpu_probe_json")
	if err != nil {
		return fmt.Errorf("inspect launches.gpu_probe_json: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE launches ADD COLUMN gpu_probe_json TEXT`); err != nil {
		return fmt.Errorf("add launches.gpu_probe_json: %w", err)
	}
	return nil
}

func dropAddLaunchGPUProbeColumn(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE launches DROP COLUMN gpu_probe_json`)
	return nil
}

// applyAddLaunchNVLinkBandwidthColumn preserves provider-measured topology
// evidence for reuse. NULL is unknown; zero is a reported absence.
func applyAddLaunchNVLinkBandwidthColumn(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "launches", "nvlink_bandwidth")
	if err != nil {
		return fmt.Errorf("inspect launches.nvlink_bandwidth: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx,
		`ALTER TABLE launches ADD COLUMN nvlink_bandwidth REAL`,
	); err != nil {
		return fmt.Errorf("add launches.nvlink_bandwidth: %w", err)
	}
	return nil
}

func dropAddLaunchNVLinkBandwidthColumn(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE launches DROP COLUMN nvlink_bandwidth`)
	return nil
}

func applyAddJobProgressChangedAtColumn(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "launch_live_state", "job_progress_changed_at")
	if err != nil {
		return fmt.Errorf("inspect launch_live_state.job_progress_changed_at: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx,
		`ALTER TABLE launch_live_state ADD COLUMN job_progress_changed_at INTEGER`,
	); err != nil {
		return fmt.Errorf("add launch_live_state.job_progress_changed_at: %w", err)
	}
	return nil
}

func dropAddJobProgressChangedAtColumn(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE launch_live_state DROP COLUMN job_progress_changed_at`)
	return nil
}

func applyAddAgentProtocolColumn(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "launch_live_state", "agent_protocol")
	if err != nil {
		return fmt.Errorf("inspect launch_live_state.agent_protocol: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx,
		`ALTER TABLE launch_live_state ADD COLUMN agent_protocol INTEGER NOT NULL DEFAULT 0`,
	); err != nil {
		return fmt.Errorf("add launch_live_state.agent_protocol: %w", err)
	}
	return nil
}

func dropAddAgentProtocolColumn(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE launch_live_state DROP COLUMN agent_protocol`)
	return nil
}

func applyAddCheckpointAssetMetadataColumns(ctx context.Context, db *sql.DB) error {
	cols := []struct {
		table string
		name  string
		ddl   string
	}{
		{"host_data", "content_hash", `ALTER TABLE host_data ADD COLUMN content_hash TEXT DEFAULT ''`},
		{"host_data", "content_type", `ALTER TABLE host_data ADD COLUMN content_type TEXT DEFAULT ''`},
		{"named_assets", "content_type", `ALTER TABLE named_assets ADD COLUMN content_type TEXT NOT NULL DEFAULT 'file'`},
	}
	for _, col := range cols {
		exists, err := columnExists(ctx, db, col.table, col.name)
		if err != nil {
			return fmt.Errorf("inspect %s.%s: %w", col.table, col.name, err)
		}
		if exists {
			continue
		}
		if _, err := db.ExecContext(ctx, col.ddl); err != nil {
			return fmt.Errorf("add %s.%s: %w", col.table, col.name, err)
		}
	}
	return nil
}

func dropAddCheckpointAssetMetadataColumns(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE named_assets DROP COLUMN content_type`)
	_, _ = db.ExecContext(ctx, `ALTER TABLE host_data DROP COLUMN content_type`)
	_, _ = db.ExecContext(ctx, `ALTER TABLE host_data DROP COLUMN content_hash`)
	return nil
}

func applyAddJobSubmitToken(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "jobs", "submit_token")
	if err != nil {
		return fmt.Errorf("inspect jobs.submit_token: %w", err)
	}
	if !exists {
		if _, err := db.ExecContext(ctx, `ALTER TABLE jobs ADD COLUMN submit_token TEXT`); err != nil {
			return fmt.Errorf("add jobs.submit_token: %w", err)
		}
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_submit_token ON jobs(submit_token) WHERE submit_token IS NOT NULL AND submit_token != ''`); err != nil {
		return fmt.Errorf("create jobs submit_token index: %w", err)
	}
	return nil
}

func dropAddJobSubmitToken(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `DROP INDEX IF EXISTS idx_jobs_submit_token`)
	_, _ = db.ExecContext(ctx, `ALTER TABLE jobs DROP COLUMN submit_token`)
	return nil
}

// applyAddJobSubmitterSession adds jobs.submitter_session, the opaque id of the
// agent session that submitted the job.
func applyAddJobSubmitterSession(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "jobs", "submitter_session")
	if err != nil {
		return fmt.Errorf("inspect jobs.submitter_session: %w", err)
	}
	if !exists {
		if _, err := db.ExecContext(ctx, `ALTER TABLE jobs ADD COLUMN submitter_session TEXT`); err != nil {
			return fmt.Errorf("add jobs.submitter_session: %w", err)
		}
	}
	return nil
}

func dropAddJobSubmitterSession(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE jobs DROP COLUMN submitter_session`)
	return nil
}

// applyAddJobKillAttribution records the authenticated or local actor that
// requested a kill, the optional operator reason, and the request time. These
// fields describe intent even when remote reconciliation is deferred.
func applyAddJobKillAttribution(ctx context.Context, db *sql.DB) error {
	for _, column := range []struct {
		name string
		ddl  string
	}{
		{"kill_actor", `ALTER TABLE jobs ADD COLUMN kill_actor TEXT`},
		{"kill_reason", `ALTER TABLE jobs ADD COLUMN kill_reason TEXT`},
		{"killed_at", `ALTER TABLE jobs ADD COLUMN killed_at INTEGER`},
	} {
		exists, err := columnExists(ctx, db, "jobs", column.name)
		if err != nil {
			return fmt.Errorf("inspect jobs.%s: %w", column.name, err)
		}
		if !exists {
			if _, err := db.ExecContext(ctx, column.ddl); err != nil {
				return fmt.Errorf("add jobs.%s: %w", column.name, err)
			}
		}
	}
	return nil
}

func dropAddJobKillAttribution(ctx context.Context, db *sql.DB) error {
	for _, name := range []string{"killed_at", "kill_reason", "kill_actor"} {
		_, _ = db.ExecContext(ctx, `ALTER TABLE jobs DROP COLUMN `+name)
	}
	return nil
}

// applyAddJobProjectRoot adds jobs.project_root, the canonical absolute path
// of the logical owning project's root.
func applyAddJobProjectRoot(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "jobs", "project_root")
	if err != nil {
		return fmt.Errorf("inspect jobs.project_root: %w", err)
	}
	if !exists {
		if _, err := db.ExecContext(ctx, `ALTER TABLE jobs ADD COLUMN project_root TEXT`); err != nil {
			return fmt.Errorf("add jobs.project_root: %w", err)
		}
	}
	return nil
}

func dropAddJobProjectRoot(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE jobs DROP COLUMN project_root`)
	return nil
}

func applyAddHFPrewarmTransferMetrics(ctx context.Context, db *sql.DB) error {
	for _, col := range []struct {
		name string
		ddl  string
	}{
		{"hf_prewarm_download_bytes", `ALTER TABLE job_phase_timings ADD COLUMN hf_prewarm_download_bytes INTEGER`},
		{"hf_prewarm_download_duration_ms", `ALTER TABLE job_phase_timings ADD COLUMN hf_prewarm_download_duration_ms INTEGER`},
	} {
		exists, err := columnExists(ctx, db, "job_phase_timings", col.name)
		if err != nil {
			return fmt.Errorf("inspect job_phase_timings.%s: %w", col.name, err)
		}
		if !exists {
			if _, err := db.ExecContext(ctx, col.ddl); err != nil {
				return fmt.Errorf("add job_phase_timings.%s: %w", col.name, err)
			}
		}
	}
	return nil
}

func dropAddHFPrewarmTransferMetrics(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE job_phase_timings DROP COLUMN hf_prewarm_download_duration_ms`)
	_, _ = db.ExecContext(ctx, `ALTER TABLE job_phase_timings DROP COLUMN hf_prewarm_download_bytes`)
	return nil
}

func applyAddCampaignMachineAntiAffinity(ctx context.Context, db *sql.DB) error {
	for _, col := range []struct {
		name string
		ddl  string
	}{
		{"distinct_machines", `ALTER TABLE campaigns ADD COLUMN distinct_machines INTEGER NOT NULL DEFAULT 0`},
		{"avoid_machines", `ALTER TABLE campaigns ADD COLUMN avoid_machines TEXT`},
		{"affinity_machines", `ALTER TABLE campaigns ADD COLUMN affinity_machines TEXT`},
	} {
		exists, err := columnExists(ctx, db, "campaigns", col.name)
		if err != nil {
			return fmt.Errorf("inspect campaigns.%s: %w", col.name, err)
		}
		if !exists {
			if _, err := db.ExecContext(ctx, col.ddl); err != nil {
				return fmt.Errorf("add campaigns.%s: %w", col.name, err)
			}
		}
	}
	return nil
}

func dropAddCampaignMachineAntiAffinity(ctx context.Context, db *sql.DB) error {
	for _, stmt := range []string{
		`ALTER TABLE campaigns DROP COLUMN affinity_machines`,
		`ALTER TABLE campaigns DROP COLUMN avoid_machines`,
		`ALTER TABLE campaigns DROP COLUMN distinct_machines`,
	} {
		_, _ = db.ExecContext(ctx, stmt)
	}
	return nil
}

func applyRepairCampaignAffinityMachinesColumn(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "campaigns", "affinity_machines")
	if err != nil {
		return fmt.Errorf("inspect campaigns.affinity_machines: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE campaigns ADD COLUMN affinity_machines TEXT`); err != nil {
		return fmt.Errorf("add campaigns.affinity_machines: %w", err)
	}
	return nil
}

func dropRepairCampaignAffinityMachinesColumn(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE campaigns DROP COLUMN affinity_machines`)
	return nil
}

func applyAddMoveIntentTargetHost(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "move_intents", "target_host")
	if err != nil {
		return fmt.Errorf("inspect move_intents.target_host: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE move_intents ADD COLUMN target_host TEXT`); err != nil {
		return fmt.Errorf("add move_intents.target_host: %w", err)
	}
	return nil
}

func dropAddMoveIntentTargetHost(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE move_intents DROP COLUMN target_host`)
	return nil
}

func applyAddMoveTargetAttempts(ctx context.Context, db *sql.DB) error {
	for _, col := range []struct {
		table string
		name  string
		ddl   string
	}{
		{"move_intents", "target_attempt_id", `ALTER TABLE move_intents ADD COLUMN target_attempt_id INTEGER REFERENCES job_attempts(id)`},
		{"job_attempts", "move_intent_id", `ALTER TABLE job_attempts ADD COLUMN move_intent_id INTEGER REFERENCES move_intents(id)`},
	} {
		exists, err := columnExists(ctx, db, col.table, col.name)
		if err != nil {
			return fmt.Errorf("inspect %s.%s: %w", col.table, col.name, err)
		}
		if !exists {
			if _, err := db.ExecContext(ctx, col.ddl); err != nil {
				return fmt.Errorf("add %s.%s: %w", col.table, col.name, err)
			}
		}
	}
	if _, err := db.ExecContext(ctx, moveTargetAttemptsSQL); err != nil {
		return fmt.Errorf("apply move target attempts schema: %w", err)
	}
	if err := recreateAuthoritativeJobStatusView(ctx, db); err != nil {
		return fmt.Errorf("recreate authoritative job status view: %w", err)
	}
	return nil
}

func dropAddMoveTargetAttempts(ctx context.Context, db *sql.DB) error {
	for _, stmt := range []string{
		`ALTER TABLE move_intents DROP COLUMN target_attempt_id`,
		`ALTER TABLE job_attempts DROP COLUMN move_intent_id`,
	} {
		_, _ = db.ExecContext(ctx, stmt)
	}
	return nil
}

func applyAddMoveIntentTargetRequest(ctx context.Context, db *sql.DB) error {
	for _, col := range []struct {
		name string
		ddl  string
	}{
		{"target_request_id", `ALTER TABLE move_intents ADD COLUMN target_request_id TEXT`},
		{"target_request_kind", `ALTER TABLE move_intents ADD COLUMN target_request_kind TEXT`},
		{"target_request_created_at", `ALTER TABLE move_intents ADD COLUMN target_request_created_at INTEGER`},
	} {
		exists, err := columnExists(ctx, db, "move_intents", col.name)
		if err != nil {
			return fmt.Errorf("inspect move_intents.%s: %w", col.name, err)
		}
		if !exists {
			if _, err := db.ExecContext(ctx, col.ddl); err != nil {
				return fmt.Errorf("add move_intents.%s: %w", col.name, err)
			}
		}
	}
	if _, err := db.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_move_intents_target_request ON move_intents(target_launch_id, target_request_id) WHERE state = 'open' AND target_request_id IS NOT NULL`); err != nil {
		return fmt.Errorf("index move_intents target request: %w", err)
	}
	return nil
}

func dropAddMoveIntentTargetRequest(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `DROP INDEX IF EXISTS idx_move_intents_target_request`)
	for _, stmt := range []string{
		`ALTER TABLE move_intents DROP COLUMN target_request_created_at`,
		`ALTER TABLE move_intents DROP COLUMN target_request_kind`,
		`ALTER TABLE move_intents DROP COLUMN target_request_id`,
	} {
		_, _ = db.ExecContext(ctx, stmt)
	}
	return nil
}

func applyRepairMoveIntentLaunchConfirmTrigger(ctx context.Context, db *sql.DB) error {
	for _, stmt := range []string{
		`DROP TRIGGER IF EXISTS intents_auto_confirm_on_launch_becomes_live`,
		`CREATE TRIGGER IF NOT EXISTS intents_auto_confirm_on_launch_becomes_live
AFTER UPDATE OF status ON launches
WHEN NEW.status IN ('running','grace','completed')
  AND (OLD.status IS NULL OR OLD.status != NEW.status)
BEGIN
    UPDATE placement_intents
       SET state = 'confirmed',
           resolved_at = strftime('%s','now'),
           resolution = 'auto-canceled by launch ' || NEW.id || ' becoming ' || NEW.status
     WHERE state = 'open'
       AND EXISTS (
           SELECT 1 FROM job_attempts ja
            WHERE ja.job_id = placement_intents.job_id AND ja.launch_id = NEW.id
       );
END`,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("repair move-intent launch confirmation trigger: %w", err)
		}
	}
	return nil
}

func dropRepairMoveIntentLaunchConfirmTrigger(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `DROP TRIGGER IF EXISTS intents_auto_confirm_on_launch_becomes_live`)
	return nil
}

const moveTargetAttemptsSQL = `
DROP INDEX IF EXISTS idx_job_attempts_one_open;
CREATE INDEX IF NOT EXISTS idx_job_attempts_open_by_job ON job_attempts(job_id, attempt_number DESC) WHERE end_time IS NULL;
CREATE INDEX IF NOT EXISTS idx_job_attempts_move_intent ON job_attempts(move_intent_id) WHERE move_intent_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_move_intents_target_attempt ON move_intents(target_attempt_id) WHERE target_attempt_id IS NOT NULL;

DROP TRIGGER IF EXISTS job_open_attempts_validate_insert;
DROP TRIGGER IF EXISTS job_open_attempts_validate_update;
DROP TRIGGER IF EXISTS job_attempts_open_state_insert;
DROP TRIGGER IF EXISTS job_attempts_open_state_close_or_move;
DROP TRIGGER IF EXISTS job_attempts_open_state_open_or_move;
DROP TRIGGER IF EXISTS job_attempts_open_state_delete;
DROP TRIGGER IF EXISTS job_attempts_terminal_auto_stamp_end_time_insert;
DROP TRIGGER IF EXISTS job_attempts_terminal_auto_stamp_end_time_update;

CREATE TABLE IF NOT EXISTS job_open_attempts_v20 (
	job_id INTEGER NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
	attempt_id INTEGER NOT NULL PRIMARY KEY REFERENCES job_attempts(id) ON DELETE CASCADE
);
INSERT OR IGNORE INTO job_open_attempts_v20(job_id, attempt_id)
	SELECT job_id, attempt_id FROM job_open_attempts;
DROP TABLE IF EXISTS job_open_attempts;
ALTER TABLE job_open_attempts_v20 RENAME TO job_open_attempts;
CREATE INDEX IF NOT EXISTS idx_job_open_attempts_job ON job_open_attempts(job_id);
CREATE INDEX IF NOT EXISTS idx_job_open_attempts_attempt ON job_open_attempts(attempt_id);

CREATE TRIGGER IF NOT EXISTS job_open_attempts_validate_insert
BEFORE INSERT ON job_open_attempts
FOR EACH ROW
WHEN NOT EXISTS (
	SELECT 1 FROM job_attempts
	 WHERE id = NEW.attempt_id
	   AND job_id = NEW.job_id
	   AND end_time IS NULL
)
BEGIN
	SELECT RAISE(ABORT, 'job_open_attempts must reference an open attempt owned by the job');
END;

CREATE TRIGGER IF NOT EXISTS job_open_attempts_validate_update
BEFORE UPDATE OF job_id, attempt_id ON job_open_attempts
FOR EACH ROW
WHEN NOT EXISTS (
	SELECT 1 FROM job_attempts
	 WHERE id = NEW.attempt_id
	   AND job_id = NEW.job_id
	   AND end_time IS NULL
)
BEGIN
	SELECT RAISE(ABORT, 'job_open_attempts must reference an open attempt owned by the job');
END;

CREATE TRIGGER IF NOT EXISTS job_attempts_open_state_insert
AFTER INSERT ON job_attempts
FOR EACH ROW
WHEN NEW.end_time IS NULL
BEGIN
	INSERT OR IGNORE INTO job_open_attempts(job_id, attempt_id) VALUES (NEW.job_id, NEW.id);
END;

CREATE TRIGGER IF NOT EXISTS job_attempts_open_state_close_or_move
AFTER UPDATE OF job_id, end_time ON job_attempts
FOR EACH ROW
WHEN OLD.end_time IS NULL
     AND (NEW.end_time IS NOT NULL OR NEW.job_id != OLD.job_id)
BEGIN
	DELETE FROM job_open_attempts WHERE attempt_id = OLD.id;
END;

CREATE TRIGGER IF NOT EXISTS job_attempts_open_state_open_or_move
AFTER UPDATE OF job_id, end_time ON job_attempts
FOR EACH ROW
WHEN NEW.end_time IS NULL
     AND (OLD.end_time IS NOT NULL OR NEW.job_id != OLD.job_id)
BEGIN
	INSERT OR IGNORE INTO job_open_attempts(job_id, attempt_id) VALUES (NEW.job_id, NEW.id);
END;

CREATE TRIGGER IF NOT EXISTS job_attempts_open_state_delete
AFTER DELETE ON job_attempts
FOR EACH ROW
WHEN OLD.end_time IS NULL
BEGIN
	DELETE FROM job_open_attempts WHERE attempt_id = OLD.id;
END;

CREATE TRIGGER IF NOT EXISTS job_attempts_terminal_auto_stamp_end_time_insert
AFTER INSERT ON job_attempts
WHEN NEW.status IN ('completed','failed','dead','killed','canceled')
  AND (NEW.end_time IS NULL OR NEW.end_time = 0)
  AND NOT (NEW.launch_id IS NOT NULL AND NEW.last_synced_status IS NULL)
BEGIN
	UPDATE job_attempts
	   SET end_time = strftime('%s','now')
	 WHERE id = NEW.id;
	DELETE FROM job_open_attempts WHERE attempt_id = NEW.id;
END;

CREATE TRIGGER IF NOT EXISTS job_attempts_terminal_auto_stamp_end_time_update
AFTER UPDATE OF status ON job_attempts
WHEN NEW.status IN ('completed','failed','dead','killed','canceled')
  AND OLD.status != NEW.status
  AND (NEW.end_time IS NULL OR NEW.end_time = 0)
  AND NOT (NEW.launch_id IS NOT NULL AND NEW.last_synced_status IS NULL)
BEGIN
	UPDATE job_attempts
	   SET end_time = strftime('%s','now')
	 WHERE id = NEW.id;
	DELETE FROM job_open_attempts WHERE attempt_id = NEW.id;
END;

DROP TRIGGER IF EXISTS move_intents_auto_confirm_on_attempt_insert;
DROP TRIGGER IF EXISTS move_intents_auto_confirm_on_attempt_launch_update;
DROP TRIGGER IF EXISTS move_intents_auto_obsolete_on_source_attempt_end;
DROP TRIGGER IF EXISTS move_intents_auto_obsolete_on_source_attempt_status_terminal;

CREATE TRIGGER IF NOT EXISTS move_intents_auto_confirm_on_attempt_insert
AFTER INSERT ON job_attempts
WHEN NEW.launch_id IS NOT NULL
 AND NEW.move_intent_id IS NULL
 AND EXISTS (
	SELECT 1 FROM launches l
	 WHERE l.id = NEW.launch_id
	   AND l.status IN ('planned','launching','running','paused','grace','completed')
 )
BEGIN
	UPDATE move_intents
	   SET state = 'confirmed',
	       resolved_at = strftime('%s','now'),
	       resolution = 'auto-confirmed by job_attempts insert on live launch ' || NEW.launch_id,
	       target_launch_id = COALESCE(target_launch_id, NEW.launch_id)
	 WHERE job_id = NEW.job_id
	   AND state = 'open'
	   AND (target_launch_id IS NULL OR target_launch_id = NEW.launch_id);
END;

CREATE TRIGGER IF NOT EXISTS move_intents_auto_confirm_on_attempt_launch_update
AFTER UPDATE OF launch_id ON job_attempts
WHEN NEW.launch_id IS NOT NULL
 AND NEW.move_intent_id IS NULL
 AND (OLD.launch_id IS NULL OR OLD.launch_id != NEW.launch_id)
 AND EXISTS (
	SELECT 1 FROM launches l
	 WHERE l.id = NEW.launch_id
	   AND l.status IN ('planned','launching','running','paused','grace','completed')
 )
BEGIN
	UPDATE move_intents
	   SET state = 'confirmed',
	       resolved_at = strftime('%s','now'),
	       resolution = 'auto-confirmed by job_attempts.launch_id update to live launch ' || NEW.launch_id,
	       target_launch_id = COALESCE(target_launch_id, NEW.launch_id)
	 WHERE job_id = NEW.job_id
	   AND state = 'open'
	   AND (target_launch_id IS NULL OR target_launch_id = NEW.launch_id);
END;

CREATE TRIGGER IF NOT EXISTS move_intents_auto_obsolete_on_source_attempt_end
AFTER UPDATE OF end_time ON job_attempts
WHEN NEW.end_time IS NOT NULL
 AND OLD.end_time IS NULL
 AND NEW.status IN ('completed','failed')
BEGIN
	UPDATE job_attempts
	   SET abandoned_at = COALESCE(abandoned_at, strftime('%s','now')),
	       abandoned_reason = COALESCE(NULLIF(abandoned_reason, ''), 'move_source_won'),
	       abandoned_by_intent_id = COALESCE(abandoned_by_intent_id, (
	           SELECT id FROM move_intents
	            WHERE source_attempt_id = NEW.id
	              AND state = 'open'
	            LIMIT 1
	       ))
	 WHERE id IN (
	       SELECT target_attempt_id FROM move_intents
	        WHERE source_attempt_id = NEW.id
	          AND state = 'open'
	          AND target_attempt_id IS NOT NULL
	 );
	UPDATE move_intents
	   SET state = 'obsoleted',
	       resolved_at = strftime('%s','now'),
	       resolution = 'source attempt finished before target won (status=' || NEW.status || ')'
	 WHERE source_attempt_id = NEW.id
	   AND state = 'open';
END;

CREATE TRIGGER IF NOT EXISTS move_intents_auto_obsolete_on_source_attempt_status_terminal
AFTER UPDATE OF status ON job_attempts
WHEN NEW.status IN ('completed','failed')
 AND OLD.status != NEW.status
 AND NEW.end_time IS NOT NULL
BEGIN
	UPDATE job_attempts
	   SET abandoned_at = COALESCE(abandoned_at, strftime('%s','now')),
	       abandoned_reason = COALESCE(NULLIF(abandoned_reason, ''), 'move_source_won'),
	       abandoned_by_intent_id = COALESCE(abandoned_by_intent_id, (
	           SELECT id FROM move_intents
	            WHERE source_attempt_id = NEW.id
	              AND state = 'open'
	            LIMIT 1
	       ))
	 WHERE id IN (
	       SELECT target_attempt_id FROM move_intents
	        WHERE source_attempt_id = NEW.id
	          AND state = 'open'
	          AND target_attempt_id IS NOT NULL
	 );
	UPDATE move_intents
	   SET state = 'obsoleted',
	       resolved_at = strftime('%s','now'),
	       resolution = 'source attempt finished before target won (status=' || NEW.status || ')'
	 WHERE source_attempt_id = NEW.id
	   AND state = 'open';
END;

CREATE TRIGGER IF NOT EXISTS move_intents_auto_confirm_on_target_attempt_end
AFTER UPDATE OF end_time ON job_attempts
WHEN NEW.end_time IS NOT NULL
 AND OLD.end_time IS NULL
 AND NEW.status IN ('completed','failed')
 AND NEW.move_intent_id IS NOT NULL
BEGIN
	UPDATE job_attempts
	   SET abandoned_at = COALESCE(abandoned_at, strftime('%s','now')),
	       abandoned_reason = COALESCE(NULLIF(abandoned_reason, ''), 'move_target_won'),
	       abandoned_by_intent_id = COALESCE(abandoned_by_intent_id, NEW.move_intent_id)
	 WHERE id IN (
	       SELECT source_attempt_id FROM move_intents
	        WHERE id = NEW.move_intent_id
	          AND state = 'open'
	          AND source_attempt_id IS NOT NULL
	 );
	UPDATE move_intents
	   SET state = 'confirmed',
	       resolved_at = strftime('%s','now'),
	       resolution = 'target attempt finished first (status=' || NEW.status || ')',
	       target_attempt_id = COALESCE(target_attempt_id, NEW.id),
	       target_launch_id = COALESCE(target_launch_id, NEW.launch_id)
	 WHERE id = NEW.move_intent_id
	   AND state = 'open';
END;
`

func recreateAuthoritativeJobStatusView(ctx context.Context, db *sql.DB) error {
	sqlBytes, err := fs.ReadFile(sqlMigrations, "sql/current_authoritative_views.sql")
	if err != nil {
		return fmt.Errorf("read current authoritative view SQL: %w", err)
	}
	viewSQL := string(sqlBytes)
	rentalBudgetColumnExists, err := columnExists(ctx, db, "jobs", "rental_budget_id")
	if err != nil {
		return fmt.Errorf("inspect jobs.rental_budget_id before refreshing views: %w", err)
	}
	if !rentalBudgetColumnExists {
		viewSQL = strings.ReplaceAll(viewSQL, "\tj.rental_budget_id,\n", "")
	}
	var hedgeSchemaExists int
	if err := db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='hedge_attempts')`).Scan(&hedgeSchemaExists); err != nil {
		return fmt.Errorf("inspect hedge schema before refreshing views: %w", err)
	}
	if hedgeSchemaExists != 0 {
		const previous = "/* HEDGE_AUTHORITY_FILTER */"
		const hedgeAuthority = `AND (
      NOT EXISTS (SELECT 1 FROM hedge_attempts ha WHERE ha.attempt_id = ja.id)
      OR EXISTS (
          SELECT 1 FROM hedge_job_authority hja
           WHERE hja.job_id = ja.job_id
             AND hja.selected_attempt_id = ja.id
      )
  )`
		if strings.Count(viewSQL, previous) != 2 {
			return fmt.Errorf("authoritative view SQL has unexpected hedge insertion anchors")
		}
		viewSQL = strings.ReplaceAll(viewSQL, previous, hedgeAuthority)
	}
	for _, stmt := range []string{
		`DROP VIEW IF EXISTS job_status`,
		`DROP VIEW IF EXISTS authoritative_job_attempts`,
		viewSQL,
	} {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return err
		}
	}
	return nil
}

func applyRepairCloudStartingJobStatus(ctx context.Context, db *sql.DB) error {
	return recreateAuthoritativeJobStatusView(ctx, db)
}

func dropRepairCloudStartingJobStatus(context.Context, *sql.DB) error {
	return nil
}

// applyOptimizeJobStatusLatestAttempt recreates job_status with the
// latest-attempt lookup rewritten from a ROW_NUMBER() window CTE to an
// index-probed scalar subquery (idx_job_attempts_authoritative). The window
// form forced SQLite to materialize the full attempt history for every query
// against the view, so single-job lookups cost O(total attempts) and joins
// against the view multiplied that per outer row (autopilot passes spent
// minutes in ResetJobsOnTerminalLaunches candidate discovery alone).
func applyOptimizeJobStatusLatestAttempt(ctx context.Context, db *sql.DB) error {
	return recreateAuthoritativeJobStatusView(ctx, db)
}

func dropOptimizeJobStatusLatestAttempt(context.Context, *sql.DB) error {
	return nil
}

func columnExists(ctx context.Context, db *sql.DB, table, column string) (bool, error) {
	var exists int
	err := db.QueryRowContext(ctx,
		`SELECT count(*) FROM pragma_table_info(?) WHERE name = ?`,
		table, column,
	).Scan(&exists)
	return exists > 0, err
}

func applyAddRawTelemetryStorage(ctx context.Context, db *sql.DB) error {
	for _, column := range []struct {
		name string
		sql  string
	}{
		{"stored_path", `ALTER TABLE job_timeseries_raw_objects ADD COLUMN stored_path TEXT`},
		{"sha256", `ALTER TABLE job_timeseries_raw_objects ADD COLUMN sha256 TEXT`},
		{"schema_version", `ALTER TABLE job_timeseries_raw_objects ADD COLUMN schema_version INTEGER NOT NULL DEFAULT 1`},
	} {
		exists, err := columnExists(ctx, db, "job_timeseries_raw_objects", column.name)
		if err != nil {
			return err
		}
		if !exists {
			if _, err := db.ExecContext(ctx, column.sql); err != nil {
				return fmt.Errorf("add job_timeseries_raw_objects.%s: %w", column.name, err)
			}
		}
	}
	if _, err := db.ExecContext(ctx, `
		CREATE TABLE IF NOT EXISTS job_telemetry_summaries (
			job_id INTEGER NOT NULL,
			attempt_id INTEGER NOT NULL PRIMARY KEY,
			sample_count INTEGER NOT NULL DEFAULT 0,
			ts_min INTEGER NOT NULL DEFAULT 0,
			ts_max INTEGER NOT NULL DEFAULT 0,
			summary_json TEXT NOT NULL,
			gpu_stats_json TEXT,
			updated_at INTEGER NOT NULL,
			FOREIGN KEY (attempt_id) REFERENCES job_attempts(id)
		);
		CREATE INDEX IF NOT EXISTS idx_job_telemetry_summaries_job
			ON job_telemetry_summaries(job_id)`); err != nil {
		return fmt.Errorf("create rich telemetry summaries: %w", err)
	}
	return nil
}

func dropAddRawTelemetryStorage(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `
		DROP INDEX IF EXISTS idx_job_telemetry_summaries_job;
		DROP TABLE IF EXISTS job_telemetry_summaries`); err != nil {
		return err
	}
	for _, name := range []string{"schema_version", "sha256", "stored_path"} {
		exists, err := columnExists(ctx, db, "job_timeseries_raw_objects", name)
		if err != nil {
			return err
		}
		if exists {
			if _, err := db.ExecContext(ctx, `ALTER TABLE job_timeseries_raw_objects DROP COLUMN `+name); err != nil {
				return err
			}
		}
	}
	return nil
}

func applyAddEdgeSubmissionProvenance(ctx context.Context, db *sql.DB) error {
	columns := []struct {
		name string
		ddl  string
	}{
		{"edge_submitter_host", `ALTER TABLE jobs ADD COLUMN edge_submitter_host TEXT`},
		{"edge_signing_key_id", `ALTER TABLE jobs ADD COLUMN edge_signing_key_id TEXT`},
		{"edge_deployment_source_digest", `ALTER TABLE jobs ADD COLUMN edge_deployment_source_digest TEXT`},
		{"edge_submission_nonce", `ALTER TABLE jobs ADD COLUMN edge_submission_nonce TEXT`},
	}
	for _, column := range columns {
		exists, err := columnExists(ctx, db, "jobs", column.name)
		if err != nil {
			return fmt.Errorf("inspect jobs.%s: %w", column.name, err)
		}
		if exists {
			continue
		}
		if _, err := db.ExecContext(ctx, column.ddl); err != nil {
			return fmt.Errorf("add jobs.%s: %w", column.name, err)
		}
	}
	if _, err := db.ExecContext(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS idx_jobs_edge_submission_nonce ON jobs(edge_submission_nonce) WHERE edge_submission_nonce IS NOT NULL AND edge_submission_nonce != ''`); err != nil {
		return fmt.Errorf("create edge submission nonce index: %w", err)
	}
	return nil
}

func dropAddEdgeSubmissionProvenance(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `DROP INDEX IF EXISTS idx_jobs_edge_submission_nonce`); err != nil {
		return fmt.Errorf("drop edge submission nonce index: %w", err)
	}
	for _, column := range []string{
		"edge_submission_nonce",
		"edge_deployment_source_digest",
		"edge_signing_key_id",
		"edge_submitter_host",
	} {
		exists, err := columnExists(ctx, db, "jobs", column)
		if err != nil {
			return fmt.Errorf("inspect jobs.%s: %w", column, err)
		}
		if !exists {
			continue
		}
		if _, err := db.ExecContext(ctx, `ALTER TABLE jobs DROP COLUMN `+column); err != nil {
			return fmt.Errorf("drop jobs.%s: %w", column, err)
		}
	}
	return nil
}

func applyAddEdgeAuthorizedTargets(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "jobs", "edge_authorized_targets")
	if err != nil {
		return fmt.Errorf("inspect jobs.edge_authorized_targets: %w", err)
	}
	if !exists {
		if _, err := db.ExecContext(ctx, `ALTER TABLE jobs ADD COLUMN edge_authorized_targets TEXT`); err != nil {
			return fmt.Errorf("add jobs.edge_authorized_targets: %w", err)
		}
	}
	if err := recreateAuthoritativeJobStatusView(ctx, db); err != nil {
		return fmt.Errorf("refresh job status for edge authorized targets: %w", err)
	}
	return nil
}

func dropAddEdgeAuthorizedTargets(context.Context, *sql.DB) error {
	return nil
}

func applyAddJobCPUReserveCores(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "jobs", "cpu_reserve_cores")
	if err != nil {
		return fmt.Errorf("inspect jobs.cpu_reserve_cores: %w", err)
	}
	if !exists {
		if _, err := db.ExecContext(ctx, `ALTER TABLE jobs ADD COLUMN cpu_reserve_cores INTEGER`); err != nil {
			return fmt.Errorf("add jobs.cpu_reserve_cores: %w", err)
		}
	}
	if err := recreateAuthoritativeJobStatusView(ctx, db); err != nil {
		return fmt.Errorf("refresh job status for cpu_reserve_cores: %w", err)
	}
	return nil
}

func dropAddJobCPUReserveCores(context.Context, *sql.DB) error {
	return nil
}

func applyAddJobSetupPolicy(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "jobs", "setup_policy")
	if err != nil {
		return fmt.Errorf("inspect jobs.setup_policy: %w", err)
	}
	if !exists {
		if _, err := db.ExecContext(ctx, `ALTER TABLE jobs ADD COLUMN setup_policy TEXT`); err != nil {
			return fmt.Errorf("add jobs.setup_policy: %w", err)
		}
	}
	if err := recreateAuthoritativeJobStatusView(ctx, db); err != nil {
		return fmt.Errorf("refresh job status for setup_policy: %w", err)
	}
	return nil
}

func dropAddJobSetupPolicy(context.Context, *sql.DB) error {
	return nil
}

// applyAddAutopilotLastPassErrorKind classifies the recorded autopilot pass
// error so a display can tell a provider problem from an internal failure
// without parsing last_pass_error. A crashed runner records no error; its
// slot goes stale instead.
func applyAddAutopilotLastPassErrorKind(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "autopilot_state", "last_pass_error_kind")
	if err != nil {
		return fmt.Errorf("inspect autopilot_state.last_pass_error_kind: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE autopilot_state ADD COLUMN last_pass_error_kind TEXT`); err != nil {
		return fmt.Errorf("add autopilot_state.last_pass_error_kind: %w", err)
	}
	return nil
}

func dropAddAutopilotLastPassErrorKind(context.Context, *sql.DB) error {
	return nil
}

// applyAddLifecycleHookFailedAttempts counts consecutive failed hook
// invocations separately from total claims. A failure is an invocation that
// exited nonzero, timed out, or returned no valid acknowledgement; an
// acknowledged retry resets the count. Existing rows start at zero because
// their history does not record which attempts failed.
func applyAddLifecycleHookFailedAttempts(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "lifecycle_hook_deliveries", "failed_attempts")
	if err != nil {
		return fmt.Errorf("inspect lifecycle_hook_deliveries.failed_attempts: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE lifecycle_hook_deliveries ADD COLUMN failed_attempts INTEGER NOT NULL DEFAULT 0`); err != nil {
		return fmt.Errorf("add lifecycle_hook_deliveries.failed_attempts: %w", err)
	}
	return nil
}

func dropAddLifecycleHookFailedAttempts(context.Context, *sql.DB) error {
	return nil
}

// HasPending reports whether any migration has not yet been applied to db.
func HasPending(ctx context.Context, db *sql.DB) (bool, error) {
	p, err := newProvider(db)
	if err != nil {
		return false, err
	}
	return p.HasPending(ctx)
}

// Version returns the highest applied migration version, or zero when no
// migration has been applied. Read failures are not a known version.
func Version(ctx context.Context, db *sql.DB) (int64, error) {
	var hasVersionTable bool
	if err := db.QueryRowContext(ctx,
		`SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='goose_db_version')`,
	).Scan(&hasVersionTable); err != nil {
		return 0, err
	}
	if !hasVersionTable {
		return 0, nil
	}
	p, err := newProvider(db)
	if err != nil {
		return 0, err
	}
	return p.GetDBVersion(ctx)
}

// goMigrationVersions enumerates versions implemented as Go migrations.
// Keep in sync with the goose.WithGoMigrations call in newProvider.
var goMigrationVersions = []int64{9, 18, 19, 20, 21, 22, 23, 24, 26, 27, 28, 30, 31, 32, 35, 37, 39, 40, 43, 44, 45, 48, 49, 52, 55, 56, 58, 60, 61, 63, 64, 67, 68, 72, 75, 77, 79, 81, 83, 84, 87, 90}

// Target returns the highest migration version this binary knows about — the
// version a fully-migrated database should report. It is the v1 baseline plus
// any higher-numbered .sql migration under sql/ and any Go-migration version
// registered in goMigrationVersions.
func Target() int64 {
	target := int64(1) // the squashed baseline
	entries, err := fs.ReadDir(sqlMigrations, "sql")
	if err != nil {
		// Fall through to Go-migration scan; baseline + goMigrationVersions
		// still gives a meaningful Target even without the embed.
	}
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		prefix, _, ok := strings.Cut(e.Name(), "_")
		if !ok {
			continue
		}
		if v, err := strconv.ParseInt(prefix, 10, 64); err == nil && v > target {
			target = v
		}
	}
	for _, v := range goMigrationVersions {
		if v > target {
			target = v
		}
	}
	return target
}

// Up applies every pending migration to db.
func Up(ctx context.Context, db *sql.DB) error {
	p, err := newProvider(db)
	if err != nil {
		return err
	}
	if _, err := p.Up(ctx); err != nil {
		return err
	}
	return nil
}

// UpTo applies pending migrations through the specified version.
func UpTo(ctx context.Context, db *sql.DB, version int64) error {
	p, err := newProvider(db)
	if err != nil {
		return err
	}
	_, err = p.UpTo(ctx, version)
	return err
}

// DownTo reverts migrations newer than the specified version.
func DownTo(ctx context.Context, db *sql.DB, version int64) error {
	p, err := newProvider(db)
	if err != nil {
		return err
	}
	_, err = p.DownTo(ctx, version)
	return err
}

// applyBaseline creates the entire current schema. It is the v1 migration —
// the squash of the pre-goose migration history. Every statement is
// CREATE ... IF NOT EXISTS, so applying it to the existing pre-goose database
// is a no-op that simply lets goose record v1.
func applyBaseline(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, baselineSchema); err != nil {
		return fmt.Errorf("apply baseline schema: %w", err)
	}
	// Seed singleton rows the schema requires but a .schema dump does not
	// carry. INSERT OR IGNORE keeps this a no-op on the existing database.
	if _, err := db.ExecContext(ctx,
		`INSERT OR IGNORE INTO autopilot_state(id, paused) VALUES (1, 0)`,
	); err != nil {
		return fmt.Errorf("seed autopilot_state singleton: %w", err)
	}
	return nil
}

// dropBaseline is the down migration for the baseline. A squashed baseline has
// no meaningful down step; reset by deleting the database file.
func dropBaseline(ctx context.Context, db *sql.DB) error {
	return fmt.Errorf("the v1 baseline cannot be reverted; delete the database file to reset")
}

// applyAddExternalSyncWarningColumns gives weft's own observation failures a
// channel separate from raw_status_message, which belongs to the executor. The
// warning was previously written over that column, so a transport blip deleted
// the most recent thing actually known about the job. See
// external-executor.allium ExternalObservationLeavesStateAlone.
func applyAddExternalSyncWarningColumns(ctx context.Context, db *sql.DB) error {
	cols := []struct {
		name string
		ddl  string
	}{
		{"sync_warning", `ALTER TABLE external_job_bindings ADD COLUMN sync_warning TEXT`},
		{"sync_warning_at", `ALTER TABLE external_job_bindings ADD COLUMN sync_warning_at INTEGER`},
	}
	for _, col := range cols {
		exists, err := columnExists(ctx, db, "external_job_bindings", col.name)
		if err != nil {
			return fmt.Errorf("inspect external_job_bindings.%s: %w", col.name, err)
		}
		if exists {
			continue
		}
		if _, err := db.ExecContext(ctx, col.ddl); err != nil {
			return fmt.Errorf("add external_job_bindings.%s: %w", col.name, err)
		}
	}
	return nil
}

func dropAddExternalSyncWarningColumns(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE external_job_bindings DROP COLUMN sync_warning`)
	_, _ = db.ExecContext(ctx, `ALTER TABLE external_job_bindings DROP COLUMN sync_warning_at`)
	return nil
}

func applyAddExternalCancelIntentColumn(ctx context.Context, tx *sql.Tx) error {
	exists, err := columnExistsTx(ctx, tx, "external_job_bindings", "cancel_requested_at")
	if err != nil {
		return fmt.Errorf("inspect external_job_bindings.cancel_requested_at: %w", err)
	}
	if !exists {
		if _, err := tx.ExecContext(ctx, `ALTER TABLE external_job_bindings ADD COLUMN cancel_requested_at INTEGER`); err != nil {
			return fmt.Errorf("add external_job_bindings.cancel_requested_at: %w", err)
		}
	}
	// Older code defensively selected the newest binding when more than one
	// identity pointed at a job. Preserve that established winner while making
	// the one-binding-per-job invariant enforceable by SQLite.
	if _, err := tx.ExecContext(ctx, `
		DELETE FROM external_job_bindings
		WHERE id NOT IN (SELECT MAX(id) FROM external_job_bindings GROUP BY job_id)`); err != nil {
		return fmt.Errorf("deduplicate external job bindings: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `DROP INDEX IF EXISTS idx_external_job_bindings_job`); err != nil {
		return fmt.Errorf("drop non-unique external binding job index: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `CREATE UNIQUE INDEX IF NOT EXISTS idx_external_job_bindings_job ON external_job_bindings(job_id)`); err != nil {
		return fmt.Errorf("enforce one external binding per job: %w", err)
	}
	return nil
}

func dropAddExternalCancelIntentColumn(ctx context.Context, tx *sql.Tx) error {
	_, _ = tx.ExecContext(ctx, `DROP INDEX IF EXISTS idx_external_job_bindings_job`)
	_, _ = tx.ExecContext(ctx, `CREATE INDEX IF NOT EXISTS idx_external_job_bindings_job ON external_job_bindings(job_id)`)
	_, _ = tx.ExecContext(ctx, `ALTER TABLE external_job_bindings DROP COLUMN cancel_requested_at`)
	return nil
}

func columnExistsTx(ctx context.Context, tx *sql.Tx, table, column string) (bool, error) {
	var exists int
	err := tx.QueryRowContext(ctx,
		`SELECT count(*) FROM pragma_table_info(?) WHERE name = ?`,
		table, column,
	).Scan(&exists)
	return exists > 0, err
}

// applyDropSpeculativeHostRegistry removes launches.host_id and the hosts
// table. Both were speculative: never written, never read.
//
// launches.host_id held no value in 6,261 rows while machine_id beside it held
// 5,648. That adjacency is the hazard — a user looking for machine identity
// checked host_id, found it empty, and concluded weft did not record which
// physical machine ran a job. It does.
//
// The hosts table (name, provider, provider_machine_id, first_seen_at) reads
// as a machine registry, but weft already has two identity mechanisms and
// needs no third: on-prem hosts are files under ~/.config/weft/hosts, and
// cloud machines are launches.machine_id. What a registry would have added is
// derivable — first-seen, last-seen and usage count come from one GROUP BY
// over launches — and per-machine reliability already lives in the survival
// model's MachineStats, keyed on the same id. If per-machine measurements ever
// need storing, that table should be designed against the need rather than
// inherited from this guess.
func applyDropSpeculativeHostRegistry(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "launches", "host_id")
	if err != nil {
		return fmt.Errorf("inspect launches.host_id: %w", err)
	}
	if exists {
		if _, err := db.ExecContext(ctx, `ALTER TABLE launches DROP COLUMN host_id`); err != nil {
			return fmt.Errorf("drop launches.host_id: %w", err)
		}
	}
	if _, err := db.ExecContext(ctx, `DROP TABLE IF EXISTS hosts`); err != nil {
		return fmt.Errorf("drop hosts: %w", err)
	}
	return nil
}

func undoDropSpeculativeHostRegistry(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE launches ADD COLUMN host_id INTEGER`)
	_, _ = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS hosts (
		id INTEGER PRIMARY KEY AUTOINCREMENT,
		name TEXT NOT NULL UNIQUE,
		provider TEXT,
		provider_machine_id TEXT,
		first_seen_at INTEGER NOT NULL,
		UNIQUE(provider, provider_machine_id)
	)`)
	return nil
}

// applyAddCancelRequestedAt records when a user's cancel intent was expressed,
// so a later start can be recognised as one the user already asked not to
// happen.
//
// requested_status alone cannot support that judgement: it says a cancel was
// requested but not when, so an attempt starting afterwards is
// indistinguishable from one already running when the cancel landed (wb72).
// Terminating the wrong one kills live work, so the reconciler needs a cancel
// time strictly before the observed start.
//
// Guarded rather than a plain SQL migration: a database seeded from the
// current schema and then rewound to replay migrations already has the
// column, and an unconditional ALTER fails on it.
//
// The column stays nullable and unset for existing rows. A job cancelled
// before it existed has an unknown cancel time, which must read as "no
// evidence" and leave the job alone — never as "cancelled at epoch", which
// would place it before every attempt.
func applyAddCancelRequestedAt(ctx context.Context, db *sql.DB) error {
	exists, err := columnExists(ctx, db, "jobs", "cancel_requested_at")
	if err != nil {
		return fmt.Errorf("inspect jobs columns: %w", err)
	}
	if exists {
		return nil
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE jobs ADD COLUMN cancel_requested_at INTEGER`); err != nil {
		return fmt.Errorf("add jobs.cancel_requested_at: %w", err)
	}
	return nil
}

func dropAddCancelRequestedAt(ctx context.Context, db *sql.DB) error {
	_, _ = db.ExecContext(ctx, `ALTER TABLE jobs DROP COLUMN cancel_requested_at`)
	return nil
}

var hostTelemetryGPUColumns = []struct{ name, kind string }{
	{"gpu_throttle_reasons_active", "TEXT"},
	{"gpu_ecc_corrected_volatile", "TEXT"},
	{"gpu_ecc_uncorrected_volatile", "TEXT"},
	{"gpu_pcie_replay_counter", "TEXT"},
	{"gpu_xid_errors_observed", "TEXT"},
	{"gpu_last_xid", "TEXT"},
	{"gpu_xid_observed_since_unix_nano", "INTEGER"},
	{"gpu_observations_json", "TEXT"},
}

func applyAddHostTelemetry(ctx context.Context, db *sql.DB) error {
	for _, column := range hostTelemetryGPUColumns {
		exists, err := columnExists(ctx, db, "job_telemetry_gpus", column.name)
		if err != nil {
			return fmt.Errorf("inspect GPU telemetry column %s: %w", column.name, err)
		}
		if !exists {
			if _, err := db.ExecContext(ctx, "ALTER TABLE job_telemetry_gpus ADD COLUMN "+column.name+" "+column.kind); err != nil {
				return fmt.Errorf("add GPU telemetry column %s: %w", column.name, err)
			}
		}
	}
	tables, err := fs.ReadFile(sqlMigrations, "sql/host_telemetry.sql")
	if err != nil {
		return fmt.Errorf("read host telemetry schema: %w", err)
	}
	if _, err := db.ExecContext(ctx, string(tables)); err != nil {
		return fmt.Errorf("create host telemetry tables: %w", err)
	}
	return nil
}

func dropAddHostTelemetry(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, "DROP TABLE IF EXISTS job_host_telemetry_summaries; DROP TABLE IF EXISTS job_host_telemetry_samples"); err != nil {
		return err
	}
	for _, column := range hostTelemetryGPUColumns {
		exists, err := columnExists(ctx, db, "job_telemetry_gpus", column.name)
		if err != nil {
			return err
		}
		if exists {
			if _, err := db.ExecContext(ctx, "ALTER TABLE job_telemetry_gpus DROP COLUMN "+column.name); err != nil {
				return err
			}
		}
	}
	return nil
}
