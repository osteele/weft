package migrations

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	_ "modernc.org/sqlite"
)

func TestUpAppliesBaseline(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()

	pending, err := HasPending(ctx, db)
	if err != nil {
		t.Fatalf("HasPending: %v", err)
	}
	if !pending {
		t.Fatal("fresh DB should have pending migrations")
	}

	if err := Up(ctx, db); err != nil {
		t.Fatalf("Up: %v", err)
	}

	pending, err = HasPending(ctx, db)
	if err != nil {
		t.Fatalf("HasPending after Up: %v", err)
	}
	if pending {
		t.Fatal("no migrations should be pending after Up")
	}
	if got, err := Version(ctx, db); err != nil || got != Target() {
		t.Fatalf("Version = %d (%v), want %d (Target)", got, err, Target())
	}

	// The fully migrated schema contains the baseline and host telemetry additions.
	for _, table := range []string{"jobs", "launches", "job_attempts", "execution_targets", "job_host_telemetry_samples", "job_host_telemetry_summaries"} {
		var n int
		if err := db.QueryRow(
			`SELECT count(*) FROM sqlite_master WHERE type='table' AND name=?`, table,
		).Scan(&n); err != nil {
			t.Fatalf("query %s: %v", table, err)
		}
		if n != 1 {
			t.Fatalf("table %s not created by baseline", table)
		}
	}
	for _, column := range []string{
		"gpu_throttle_reasons_active", "gpu_ecc_corrected_volatile", "gpu_ecc_uncorrected_volatile",
		"gpu_pcie_replay_counter", "gpu_xid_errors_observed", "gpu_last_xid",
		"gpu_xid_observed_since_unix_nano", "gpu_observations_json",
	} {
		exists, err := columnExists(ctx, db, "job_telemetry_gpus", column)
		if err != nil || !exists {
			t.Fatalf("job_telemetry_gpus.%s exists = %v, %v", column, exists, err)
		}
	}

	// Re-running Up is a no-op.
	if err := Up(ctx, db); err != nil {
		t.Fatalf("second Up: %v", err)
	}
}

// TestUpRecordsDataRequestRunCustody verifies migration 00097: a data request
// row can persist the exact remote execution it owns (host + run id, bound at
// the running transition), and rows written without those columns — the
// preserved pre-custody shape — read back as unbound rather than null.
func TestUpRecordsDataRequestRunCustody(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "custody.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()
	if err := UpTo(ctx, db, 96); err != nil {
		t.Fatalf("Up: %v", err)
	}

	if _, err := db.ExecContext(ctx, `
		INSERT INTO data_requests (host, asset_kind, asset_id, revision, status, requested_at)
		VALUES ('host-alpha', 'hf-model', 'org/name', 'main', 'running', 1794550360)
	`); err != nil {
		t.Fatalf("insert legacy-shaped request: %v", err)
	}
	if err := Up(ctx, db); err != nil {
		t.Fatalf("upgrade legacy request: %v", err)
	}
	var remoteHost, remoteRunID string
	var boundAt sql.NullInt64
	if err := db.QueryRowContext(ctx, `
		SELECT remote_host, remote_run_id, bound_at FROM data_requests WHERE host = 'host-alpha'
	`).Scan(&remoteHost, &remoteRunID, &boundAt); err != nil {
		t.Fatalf("read legacy-shaped request: %v", err)
	}
	if remoteHost != "" || remoteRunID != "" || boundAt.Valid {
		t.Fatalf("legacy row reads as bound (host=%q run=%q bound=%v), want unbound ''/''/NULL", remoteHost, remoteRunID, boundAt)
	}
}

func TestUpgradePreservesOpenZeroEndsAndLegacyRentalKinds(t *testing.T) {
	database, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "upgrade.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	ctx := context.Background()
	if err := UpTo(ctx, database, 86); err != nil {
		t.Fatal(err)
	}
	previousViews, err := os.ReadFile("testdata/pre87_authoritative_views.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.ExecContext(ctx, "DROP VIEW job_status; DROP VIEW authoritative_job_attempts;\n"+string(previousViews)); err != nil {
		t.Fatal(err)
	}
	if _, err := database.ExecContext(ctx, `
		INSERT INTO jobs(id, working_dir, command, requested_status) VALUES
		    (1, '/tmp/project', 'true', 'queued'),
		    (2, '/tmp/project', 'true', 'queued');
		INSERT INTO job_attempts(job_id, attempt_number, host, status, end_time) VALUES
		    (1, 1, '', 'queued', 0),
		    (2, 1, 'rental:17', 'queued', NULL);`); err != nil {
		t.Fatal(err)
	}
	var previousStatus, previousKind string
	if err := database.QueryRowContext(ctx, `SELECT status FROM job_status WHERE id = 1`).Scan(&previousStatus); err != nil {
		t.Fatal(err)
	}
	if err := database.QueryRowContext(ctx, `SELECT effective_target_kind FROM job_status WHERE id = 2`).Scan(&previousKind); err != nil {
		t.Fatal(err)
	}
	if previousStatus != "dead" || previousKind != "inventory_host" {
		t.Fatalf("pre-upgrade counterexample = %s/%s, want dead/inventory_host", previousStatus, previousKind)
	}
	if err := Up(ctx, database); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		id   int
		kind string
	}{
		{id: 1, kind: "unplaced"},
		{id: 2, kind: "rental_instance"},
	} {
		var status, kind string
		var end sql.NullInt64
		if err := database.QueryRowContext(ctx, `SELECT status, effective_target_kind, end_time FROM job_status WHERE id = ?`, tc.id).Scan(&status, &kind, &end); err != nil {
			t.Fatal(err)
		}
		if status != "queued" || kind != tc.kind || end.Valid {
			t.Fatalf("upgraded job %d = %s/%s/end %v, want queued/%s/open", tc.id, status, kind, end, tc.kind)
		}
	}
	var retainedEnd int64
	if err := database.QueryRowContext(ctx, `SELECT end_time FROM job_attempts WHERE job_id = 1`).Scan(&retainedEnd); err != nil {
		t.Fatal(err)
	}
	if retainedEnd != 0 {
		t.Fatalf("migration rewrote physical attempt end_time to %d", retainedEnd)
	}
}

// TestUpIsIdempotentOnPopulatedSchema models the one existing pre-goose
// database: every table already exists, and applying the baseline must be a
// harmless no-op that simply records v1.
func TestUpIsIdempotentOnPopulatedSchema(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()

	// Pre-create the schema directly, as if this were the pre-goose DB.
	if _, err := db.ExecContext(ctx, baselineSchema); err != nil {
		t.Fatalf("pre-create schema: %v", err)
	}

	if err := Up(ctx, db); err != nil {
		t.Fatalf("Up on populated schema: %v", err)
	}
	if got, err := Version(ctx, db); err != nil || got != Target() {
		t.Fatalf("Version = %d (%v), want %d (Target)", got, err, Target())
	}
}

func TestEdgeSubmissionProvenanceMigrationIsReversibleAndIdempotent(t *testing.T) {
	database, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer database.Close()
	ctx := context.Background()
	if _, err := database.ExecContext(ctx, `CREATE TABLE jobs (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatalf("create jobs: %v", err)
	}
	if err := applyAddEdgeSubmissionProvenance(ctx, database); err != nil {
		t.Fatalf("first apply: %v", err)
	}
	if err := applyAddEdgeSubmissionProvenance(ctx, database); err != nil {
		t.Fatalf("second apply: %v", err)
	}
	for _, column := range []string{
		"edge_submitter_host", "edge_signing_key_id",
		"edge_deployment_source_digest", "edge_submission_nonce",
	} {
		exists, err := columnExists(ctx, database, "jobs", column)
		if err != nil {
			t.Fatalf("inspect %s: %v", column, err)
		}
		if !exists {
			t.Errorf("jobs.%s was not added", column)
		}
	}
	if err := dropAddEdgeSubmissionProvenance(ctx, database); err != nil {
		t.Fatalf("drop: %v", err)
	}
	for _, column := range []string{
		"edge_submitter_host", "edge_signing_key_id",
		"edge_deployment_source_digest", "edge_submission_nonce",
	} {
		exists, err := columnExists(ctx, database, "jobs", column)
		if err != nil {
			t.Fatalf("inspect dropped %s: %v", column, err)
		}
		if exists {
			t.Errorf("jobs.%s remains after drop", column)
		}
	}
}

// This kills the mutation that registers migration 61 without adding the
// durable edge-authorized target column to an existing jobs table.
func TestEdgeAuthorizedTargetsMigrationIsIdempotent(t *testing.T) {
	database, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer database.Close()
	ctx := context.Background()
	if _, err := database.ExecContext(ctx, `CREATE TABLE jobs (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatalf("create jobs: %v", err)
	}
	if err := applyAddEdgeAuthorizedTargets(ctx, database); err != nil {
		t.Fatalf("first apply: %v", err)
	}
	if err := applyAddEdgeAuthorizedTargets(ctx, database); err != nil {
		t.Fatalf("second apply: %v", err)
	}
	exists, err := columnExists(ctx, database, "jobs", "edge_authorized_targets")
	if err != nil {
		t.Fatal(err)
	}
	if !exists {
		t.Fatal("jobs.edge_authorized_targets was not added")
	}
}

func TestJobKillAttributionMigrationIsIdempotent(t *testing.T) {
	database, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer database.Close()
	ctx := context.Background()
	if _, err := database.ExecContext(ctx, `CREATE TABLE jobs (id INTEGER PRIMARY KEY)`); err != nil {
		t.Fatalf("create jobs: %v", err)
	}
	for range 2 {
		if err := applyAddJobKillAttribution(ctx, database); err != nil {
			t.Fatalf("apply: %v", err)
		}
	}
	for _, column := range []string{"kill_actor", "kill_reason", "killed_at"} {
		exists, err := columnExists(ctx, database, "jobs", column)
		if err != nil {
			t.Fatalf("inspect %s: %v", column, err)
		}
		if !exists {
			t.Fatalf("jobs.%s was not added", column)
		}
	}
}

func TestUpRepairsCampaignAffinityColumnAfterAppliedV24(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()

	if err := UpTo(ctx, db, 25); err != nil {
		t.Fatalf("initialize v25: %v", err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE campaigns DROP COLUMN affinity_machines`); err != nil {
		t.Fatalf("drop affinity_machines fixture: %v", err)
	}

	if err := Up(ctx, db); err != nil {
		t.Fatalf("repair Up: %v", err)
	}
	exists, err := columnExists(ctx, db, "campaigns", "affinity_machines")
	if err != nil {
		t.Fatalf("inspect repaired column: %v", err)
	}
	if !exists {
		t.Fatal("campaigns.affinity_machines was not restored")
	}
	if got, err := Version(ctx, db); err != nil || got != Target() {
		t.Fatalf("Version = %d (%v), want %d (Target)", got, err, Target())
	}
}

func TestUpBackfillsLateTerminationIntentEndTimes(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	db, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer db.Close()
	ctx := context.Background()

	if err := UpTo(ctx, db, 40); err != nil {
		t.Fatalf("initialize v40: %v", err)
	}

	fixtures := []struct {
		id         int
		endedAt    int64
		intentJSON string
		want       int64
	}{
		{1, 500, `{"state":"succeeded","destroy_succeeded_at_unix":200}`, 200},
		{2, 150, `{"state":"succeeded","destroy_succeeded_at_unix":200}`, 150},
		{3, 500, `{"state":"destroying","destroy_succeeded_at_unix":200}`, 500},
		{4, 500, `{malformed`, 500},
		{5, 500, `{"destroy_succeeded_at_unix":200}`, 200},
	}
	for _, fixture := range fixtures {
		if _, err := db.ExecContext(ctx, `
			INSERT INTO launches(id, status, provider, created_at, ended_at, termination_reason, termination_intent_json)
			VALUES (?, 'completed', 'vastai', 100, ?, 'completed', ?)`,
			fixture.id, fixture.endedAt, fixture.intentJSON,
		); err != nil {
			t.Fatalf("insert fixture %d: %v", fixture.id, err)
		}
	}

	if err := Up(ctx, db); err != nil {
		t.Fatalf("repair Up: %v", err)
	}
	for _, fixture := range fixtures {
		var got int64
		if err := db.QueryRowContext(ctx, `SELECT ended_at FROM launches WHERE id = ?`, fixture.id).Scan(&got); err != nil {
			t.Fatalf("query fixture %d: %v", fixture.id, err)
		}
		if got != fixture.want {
			t.Errorf("fixture %d ended_at = %d, want %d", fixture.id, got, fixture.want)
		}
	}
}

func TestUpToV45RepairsDuplicateExternalBindingsAndEnforcesOnePerJob(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	database, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer database.Close()
	ctx := context.Background()

	if err := UpTo(ctx, database, 44); err != nil {
		t.Fatalf("initialize v44: %v", err)
	}
	if _, err := database.ExecContext(ctx, `
		INSERT INTO jobs(id, working_dir, command, backend, created_at)
		VALUES (1, '/tmp', 'python train.py', 'skypilot', 100)`); err != nil {
		t.Fatalf("insert external job: %v", err)
	}
	if _, err := database.ExecContext(ctx, `DROP INDEX idx_external_job_bindings_job`); err != nil {
		t.Fatalf("restore legacy non-unique binding schema: %v", err)
	}
	if _, err := database.ExecContext(ctx, `CREATE INDEX idx_external_job_bindings_job ON external_job_bindings(job_id)`); err != nil {
		t.Fatalf("create legacy binding index: %v", err)
	}
	for _, fixture := range []struct {
		externalID string
		createdAt  int64
	}{
		{externalID: "41", createdAt: 100},
		{externalID: "42", createdAt: 200},
	} {
		if _, err := database.ExecContext(ctx, `
			INSERT INTO external_job_bindings(job_id, executor, external_job_id, created_at)
			VALUES (1, 'skypilot', ?, ?)`, fixture.externalID, fixture.createdAt); err != nil {
			t.Fatalf("insert legacy binding %s: %v", fixture.externalID, err)
		}
	}

	if err := Up(ctx, database); err != nil {
		t.Fatalf("upgrade to v45: %v", err)
	}
	var count int
	var externalID string
	if err := database.QueryRowContext(ctx, `
		SELECT COUNT(*), MAX(external_job_id)
		FROM external_job_bindings
		WHERE job_id = 1`).Scan(&count, &externalID); err != nil {
		t.Fatalf("inspect repaired bindings: %v", err)
	}
	if count != 1 || externalID != "42" {
		t.Fatalf("repaired bindings = count %d, id %q; want newest binding 42", count, externalID)
	}
	if _, err := database.ExecContext(ctx, `
		INSERT INTO external_job_bindings(job_id, executor, external_job_id, created_at)
		VALUES (1, 'skypilot', '43', 300)`); err == nil {
		t.Fatal("v45 schema accepted a second binding for one job")
	}
}

func TestV45RepairRollsBackDeduplicationAndIndexReplacementOnFailure(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	database, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer database.Close()
	ctx := context.Background()

	if err := Up(ctx, database); err != nil {
		t.Fatalf("initial Up: %v", err)
	}
	if _, err := database.ExecContext(ctx, `
		INSERT INTO jobs(id, working_dir, command, backend, created_at)
		VALUES (1, '/tmp', 'python train.py', 'skypilot', 100)`); err != nil {
		t.Fatalf("insert external job: %v", err)
	}
	if _, err := database.ExecContext(ctx, `DROP INDEX idx_external_job_bindings_job`); err != nil {
		t.Fatalf("drop unique binding index: %v", err)
	}
	if _, err := database.ExecContext(ctx, `CREATE INDEX idx_external_job_bindings_job ON external_job_bindings(job_id)`); err != nil {
		t.Fatalf("create legacy binding index: %v", err)
	}
	for _, externalID := range []string{"41", "42"} {
		if _, err := database.ExecContext(ctx, `
			INSERT INTO external_job_bindings(job_id, executor, external_job_id, created_at)
			VALUES (1, 'skypilot', ?, 100)`, externalID); err != nil {
			t.Fatalf("insert legacy binding %s: %v", externalID, err)
		}
	}
	if _, err := database.ExecContext(ctx, `
		CREATE TRIGGER reintroduce_external_binding
		AFTER DELETE ON external_job_bindings
		BEGIN
			INSERT INTO external_job_bindings(job_id, executor, external_job_id, created_at)
			VALUES (OLD.job_id, 'skypilot', 'reintroduced-' || OLD.id, 200);
		END`); err != nil {
		t.Fatalf("create failure trigger: %v", err)
	}
	if _, err := database.ExecContext(ctx, `DELETE FROM goose_db_version WHERE version_id > 44`); err != nil {
		t.Fatalf("rewind goose version: %v", err)
	}

	if err := Up(ctx, database); err == nil {
		t.Fatal("v45 upgrade unexpectedly succeeded")
	}
	var count int
	if err := database.QueryRowContext(ctx, `SELECT COUNT(*) FROM external_job_bindings WHERE job_id = 1`).Scan(&count); err != nil {
		t.Fatalf("count bindings after rollback: %v", err)
	}
	if count != 2 {
		t.Fatalf("binding count after failed migration = %d, want original 2", count)
	}
	rows, err := database.QueryContext(ctx, `PRAGMA index_list(external_job_bindings)`)
	if err != nil {
		t.Fatalf("list indexes: %v", err)
	}
	defer rows.Close()
	legacyIndexFound := false
	for rows.Next() {
		var seq, unique, partial int
		var name, origin string
		if err := rows.Scan(&seq, &name, &unique, &origin, &partial); err != nil {
			t.Fatalf("scan index: %v", err)
		}
		if name == "idx_external_job_bindings_job" {
			legacyIndexFound = true
			if unique != 0 {
				t.Fatal("failed migration left the replacement unique index installed")
			}
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("iterate indexes: %v", err)
	}
	if !legacyIndexFound {
		t.Fatal("failed migration did not restore the legacy binding index")
	}
}

func TestAttemptlessTerminalMigrationPreservesAttemptForeignKey(t *testing.T) {
	dbPath := filepath.Join(t.TempDir(), "test.db")
	database, err := sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	ctx := context.Background()
	if err := UpTo(ctx, database, 64); err != nil {
		t.Fatalf("initialize v64: %v", err)
	}

	if _, err := database.ExecContext(ctx, `PRAGMA writable_schema = ON`); err != nil {
		t.Fatalf("enable writable schema: %v", err)
	}
	result, err := database.ExecContext(ctx, `
		UPDATE sqlite_schema
		   SET sql = REPLACE(
		       sql,
		       'attempt_id        INTEGER REFERENCES job_attempts(id) ON DELETE CASCADE',
		       'attempt_id        INTEGER NOT NULL'
		   )
		 WHERE type = 'table' AND name = 'job_lifecycle_events'`)
	if err != nil {
		t.Fatalf("restore v64 lifecycle schema: %v", err)
	}
	if rows, err := result.RowsAffected(); err != nil || rows != 1 {
		t.Fatalf("restored lifecycle table rows = %d, err = %v; want 1", rows, err)
	}
	if _, err := database.ExecContext(ctx, `PRAGMA writable_schema = RESET`); err != nil {
		t.Fatalf("reset writable schema: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("close legacy database: %v", err)
	}

	database, err = sql.Open("sqlite", dbPath)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer database.Close()
	if err := Up(ctx, database); err != nil {
		t.Fatalf("upgrade from v64: %v", err)
	}

	var notNull int
	if err := database.QueryRowContext(ctx, `
		SELECT "notnull"
		  FROM pragma_table_info('job_lifecycle_events')
		 WHERE name = 'attempt_id'`).Scan(&notNull); err != nil {
		t.Fatalf("inspect attempt_id nullability: %v", err)
	}
	if notNull != 0 {
		t.Fatalf("attempt_id notnull = %d, want nullable", notNull)
	}

	var refTable, onDelete string
	if err := database.QueryRowContext(ctx, `
		SELECT "table", on_delete
		  FROM pragma_foreign_key_list('job_lifecycle_events')
		 WHERE "from" = 'attempt_id'`).Scan(&refTable, &onDelete); err != nil {
		t.Fatalf("inspect attempt_id foreign key: %v", err)
	}
	if refTable != "job_attempts" || onDelete != "CASCADE" {
		t.Fatalf("attempt_id foreign key = %s ON DELETE %s, want job_attempts ON DELETE CASCADE", refTable, onDelete)
	}
}

func TestDraftIntentRepairPreservesOtherLifecycleEvidence(t *testing.T) {
	database, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer database.Close()
	ctx := context.Background()
	if err := UpTo(ctx, database, 73); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name   string
		mutate string
		repair bool
	}{
		{name: "unstarted host draft", repair: true},
		{name: "explicit cancellation", mutate: `UPDATE jobs SET requested_status = 'canceled' WHERE id = ?`},
		{name: "explicit activation", mutate: `UPDATE jobs SET requested_status = 'queued' WHERE id = ?`},
		{name: "tombstoned", mutate: `UPDATE jobs SET tombstoned = 1 WHERE id = ?`},
		{name: "cancel requested", mutate: `UPDATE jobs SET cancel_requested_at = 150 WHERE id = ?`},
		{name: "started", mutate: `UPDATE job_attempts SET start_time = 110 WHERE job_id = ?`},
		{name: "exit recorded", mutate: `UPDATE job_attempts SET exit_code = 0 WHERE job_id = ?`},
		{name: "superseded", mutate: `UPDATE job_attempts SET cloud_outcome = 'superseded' WHERE job_id = ?`},
		{name: "pending activation", mutate: `UPDATE job_attempts SET pending_status = 'queued' WHERE job_id = ?`},
		{name: "abandoned", mutate: `UPDATE job_attempts SET abandoned_at = 150 WHERE job_id = ?`},
		{name: "hostless", mutate: `UPDATE job_attempts SET host = '' WHERE job_id = ?`},
		{name: "newer attempt", mutate: `INSERT INTO job_attempts(job_id, attempt_number, host, status, queued_at) VALUES (?, 2, 'host-alpha', 'queued', 160)`},
	}
	type snapshot struct {
		intent sql.NullString
		status string
	}
	before := make([]snapshot, len(cases))
	for i, tc := range cases {
		id := i + 1
		if _, err := database.Exec(`INSERT INTO jobs(id, working_dir, command, created_at, placement_host)
			VALUES (?, '/tmp', 'true', 100, 'host-alpha')`, id); err != nil {
			t.Fatal(err)
		}
		if _, err := database.Exec(`INSERT INTO job_attempts(job_id, attempt_number, host, status, queued_at, end_time)
			VALUES (?, 1, 'host-alpha', 'draft', 100, 100)`, id); err != nil {
			t.Fatal(err)
		}
		if tc.mutate != "" {
			if _, err := database.Exec(tc.mutate, id); err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
		}
		if err := database.QueryRow(`SELECT j.requested_status, s.status FROM jobs j JOIN job_status s ON s.id = j.id WHERE j.id = ?`, id).
			Scan(&before[i].intent, &before[i].status); err != nil {
			t.Fatal(err)
		}
	}
	if err := Up(ctx, database); err != nil {
		t.Fatal(err)
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			want := before[i]
			if tc.repair {
				want = snapshot{intent: sql.NullString{String: "draft", Valid: true}, status: "draft"}
			}
			var got snapshot
			if err := database.QueryRow(`SELECT j.requested_status, s.status FROM jobs j JOIN job_status s ON s.id = j.id WHERE j.id = ?`, i+1).
				Scan(&got.intent, &got.status); err != nil {
				t.Fatal(err)
			}
			if got != want {
				t.Fatalf("lifecycle = %+v, want %+v", got, want)
			}
		})
	}
}

func TestUpRepairsOrphanTriggersInExistingSchema(t *testing.T) {
	database, err := sql.Open("sqlite", filepath.Join(t.TempDir(), "test.db"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	defer database.Close()
	ctx := context.Background()
	if err := UpTo(ctx, database, 79); err != nil {
		t.Fatalf("initialize v79 schema: %v", err)
	}

	// Recreate the deployed legacy triggers on the v79 schema.
	for _, name := range []string{
		"launch_live_state_orphan_open_queued_attempts_on_insert",
		"launch_live_state_orphan_open_queued_attempts_on_update",
	} {
		if _, err := database.ExecContext(ctx, `DROP TRIGGER `+name); err != nil {
			t.Fatalf("drop %s: %v", name, err)
		}
	}
	for _, event := range []string{"AFTER INSERT", "AFTER UPDATE OF instance_phase"} {
		name := "launch_live_state_orphan_open_queued_attempts_on_insert"
		if strings.HasPrefix(event, "AFTER UPDATE") {
			name = "launch_live_state_orphan_open_queued_attempts_on_update"
		}
		_, err := database.ExecContext(ctx, fmt.Sprintf(`
			CREATE TRIGGER %s %s ON launch_live_state
			FOR EACH ROW
			WHEN lower(CASE WHEN instr(COALESCE(NEW.instance_phase, ''), ':') > 0
			                THEN substr(NEW.instance_phase, 1, instr(NEW.instance_phase, ':') - 1)
			                ELSE COALESCE(NEW.instance_phase, '') END) = 'destroying'
			BEGIN
				UPDATE jobs SET requested_status = 'queued'
				 WHERE id IN (SELECT job_id FROM job_attempts
				              WHERE launch_id = NEW.launch_id AND end_time IS NULL
				                AND status IN ('queued', 'pending_placement'));
				UPDATE job_attempts SET status = 'canceled', end_time = strftime('%%s','now'),
				                        cloud_outcome = 'orphaned', pending_status = NULL
				 WHERE launch_id = NEW.launch_id AND end_time IS NULL
				   AND status IN ('queued', 'pending_placement');
			END`, name, event))
		if err != nil {
			t.Fatalf("create old %s trigger: %v", event, err)
		}
	}

	insertFixture := func(launchID, jobID int64, intent string) {
		t.Helper()
		if _, err := database.ExecContext(ctx, `INSERT INTO launches(id, status, provider, created_at) VALUES (?, 'running', 'vastai', 1)`, launchID); err != nil {
			t.Fatalf("insert launch %d: %v", launchID, err)
		}
		if _, err := database.ExecContext(ctx, `INSERT INTO jobs(id, working_dir, command, requested_status) VALUES (?, '/tmp', 'echo test', ?)`, jobID, intent); err != nil {
			t.Fatalf("insert job %d: %v", jobID, err)
		}
		if _, err := database.ExecContext(ctx, `INSERT INTO job_attempts(job_id, attempt_number, launch_id, status) VALUES (?, 1, ?, 'queued')`, jobID, launchID); err != nil {
			t.Fatalf("insert attempt for job %d: %v", jobID, err)
		}
	}

	insertFixture(801, 801, "canceled")
	if _, err := database.ExecContext(ctx, `INSERT INTO launch_live_state(launch_id, instance_phase, updated_at) VALUES (801, 'destroying', 1)`); err != nil {
		t.Fatalf("trigger old insert behavior: %v", err)
	}
	var oldIntent string
	if err := database.QueryRowContext(ctx, `SELECT requested_status FROM jobs WHERE id = 801`).Scan(&oldIntent); err != nil {
		t.Fatal(err)
	}
	if oldIntent != "queued" {
		t.Fatalf("old insert trigger intent = %q, want queued to establish legacy behavior", oldIntent)
	}

	if err := Up(ctx, database); err != nil {
		t.Fatalf("upgrade existing schema: %v", err)
	}
	if got, err := Version(ctx, database); err != nil || got != Target() {
		t.Fatalf("Version = %d (%v), want %d (Target)", got, err, Target())
	}

	insertFixture(802, 802, "canceled")
	if _, err := database.ExecContext(ctx, `INSERT INTO launch_live_state(launch_id, instance_phase, updated_at) VALUES (802, 'destroying', 1)`); err != nil {
		t.Fatalf("trigger repaired insert behavior: %v", err)
	}
	insertFixture(803, 803, "killed")
	if _, err := database.ExecContext(ctx, `INSERT INTO launch_live_state(launch_id, instance_phase, updated_at) VALUES (803, 'running', 1)`); err != nil {
		t.Fatalf("seed update trigger state: %v", err)
	}
	if _, err := database.ExecContext(ctx, `UPDATE launch_live_state SET instance_phase = 'destroying' WHERE launch_id = 803`); err != nil {
		t.Fatalf("trigger repaired update behavior: %v", err)
	}

	for jobID, want := range map[int64]string{802: "canceled", 803: "killed"} {
		var got string
		if err := database.QueryRowContext(ctx, `SELECT requested_status FROM jobs WHERE id = ?`, jobID).Scan(&got); err != nil {
			t.Fatal(err)
		}
		if got != want {
			t.Errorf("job %d requested_status = %q, want %q", jobID, got, want)
		}
	}
}
