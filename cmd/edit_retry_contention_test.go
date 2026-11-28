package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

// TestRunEditRetryStoresRefreshedClosureAfterWriterContention is the wb256
// success property. A concurrent writer takes the SQLite writer while the
// pinned closure is being captured, so the retry admission transaction meets
// real contention. Once that writer commits, `weft edit --retry --command`
// must persist the refreshed closure and the edited command into exactly one
// fresh authoritative attempt — atomically, so the ended attempt keeps its
// recorded source history — capturing the closure only once.
func TestRunEditRetryStoresRefreshedClosureAfterWriterContention(t *testing.T) {
	database, jobID, dir := failedPinnedRetryJob(t)
	heldTx := make(chan *sql.Tx, 1)
	pinCalls := stubContendedSourcePin(t, database, jobID, dir, heldTx)

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	edit := newContendedRetryEdit(t)
	edit.SetContext(ctx)
	done := make(chan error, 1)
	captureStdout(t, func() {
		go func() { done <- runEdit(edit, []string{fmt.Sprint(jobID)}) }()
		var holder *sql.Tx
		select {
		case holder = <-heldTx:
		case err := <-done:
			t.Fatalf("edit returned before the admission transaction met a held writer: %v", err)
		case <-ctx.Done():
			t.Fatal("edit never captured the source closure")
		}
		defer holder.Rollback()
		select {
		case err := <-done:
			t.Fatalf("edit finished while a concurrent writer held SQLite: %v", err)
		case <-time.After(300 * time.Millisecond):
		}
		if err := holder.Commit(); err != nil {
			t.Fatalf("release concurrent writer: %v", err)
		}
		select {
		case err := <-done:
			if err != nil {
				t.Fatalf("runEdit after transient writer contention: %v", err)
			}
		case <-ctx.Done():
			t.Fatal("edit did not finish after the concurrent writer committed")
		}
	})

	if *pinCalls != 1 {
		t.Fatalf("source closure captured %d times, want once", *pinCalls)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("reload job: job=%+v err=%v", job, err)
	}
	if job.Status != db.StatusQueued || job.Command != "uv run new.py" || sourcePinHash(job) != "fresh" {
		t.Fatalf("retried job status=%q command=%q pin=%q, want queued fresh edited retry", job.Status, job.Command, sourcePinHash(job))
	}
	if job.Description != "concurrent writer" {
		t.Fatalf("description = %q, concurrent writer's commit was lost", job.Description)
	}
	var attempts, latest int
	if err := database.QueryRow(`SELECT COUNT(*), MAX(attempt_number) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts, &latest); err != nil {
		t.Fatal(err)
	}
	if attempts != 2 || latest != 2 {
		t.Fatalf("attempts = %d (latest %d), want the failed attempt plus one fresh attempt", attempts, latest)
	}
	// The refresh belongs to the new attempt only; the ended attempt keeps
	// the source metadata its own run recorded.
	var endedRaw []byte
	if err := database.QueryRow(
		`SELECT job_metadata FROM job_attempts WHERE job_id = ? AND attempt_number = 1`, jobID,
	).Scan(&endedRaw); err != nil {
		t.Fatal(err)
	}
	var endedMeta db.JobMetadata
	if err := json.Unmarshal(endedRaw, &endedMeta); err != nil {
		t.Fatal(err)
	}
	if got := sourcePinHash(&db.Job{Metadata: &endedMeta}); got != "stale" {
		t.Fatalf("ended attempt pin = %q, want the original stale pin", got)
	}
}

// TestRunEditRetryCancellationWhileClosureStoreBlockedAdmitsNothing is the
// wb256 cancellation property: the retry admission transaction is blocked by a
// held writer while the claimant's busy handler would wait 30s, and the caller
// cancels. The edit must return the cancellation promptly at that transaction,
// without capturing the closure again and without admitting a retry of either
// the stale or the edited command, even after the writer is released.
func TestRunEditRetryCancellationWhileClosureStoreBlockedAdmitsNothing(t *testing.T) {
	database, jobID, dir := failedPinnedRetryJob(t)
	heldTx := make(chan *sql.Tx, 1)
	pinCalls := stubContendedSourcePin(t, database, jobID, dir, heldTx)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	edit := newContendedRetryEdit(t)
	edit.SetContext(ctx)
	done := make(chan error, 1)
	var editErr error
	captureStdout(t, func() {
		go func() { done <- runEdit(edit, []string{fmt.Sprint(jobID)}) }()
		var holder *sql.Tx
		select {
		case holder = <-heldTx:
		case err := <-done:
			t.Fatalf("edit returned before the admission transaction met a held writer: %v", err)
		case <-time.After(20 * time.Second):
			t.Fatal("edit never captured the source closure")
		}
		defer holder.Rollback()
		time.AfterFunc(150*time.Millisecond, cancel)
		select {
		case editErr = <-done:
		case <-time.After(5 * time.Second):
			_ = holder.Rollback()
			select {
			case editErr = <-done:
			case <-time.After(10 * time.Second):
			}
			t.Fatalf("edit ignored cancellation while the retry admission transaction was blocked; after release it returned %v", editErr)
		}
		if err := holder.Rollback(); err != nil {
			t.Fatalf("release concurrent writer: %v", err)
		}
	})

	if !errors.Is(editErr, context.Canceled) {
		t.Fatalf("edit error = %v, want the caller cancellation at the retry admission transaction", editErr)
	}
	if *pinCalls != 1 {
		t.Fatalf("source closure captured %d times, want once", *pinCalls)
	}
	// The writer is free again; nothing from the canceled edit lands later.
	if _, err := database.Exec(`UPDATE jobs SET description = ? WHERE id = ?`, "after cancellation", jobID); err != nil {
		t.Fatalf("write after canceled edit: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("reload job: job=%+v err=%v", job, err)
	}
	if job.Status != db.StatusFailed || job.Command != "uv run old.py" || sourcePinHash(job) != "stale" {
		t.Fatalf("canceled edit left status=%q command=%q pin=%q, want the original failed job", job.Status, job.Command, sourcePinHash(job))
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, canceled edit admitted a retry", attempts)
	}
	// The ended attempt's recorded source history is untouched, including the
	// execution evidence the refresh would have erased.
	var endedRaw []byte
	if err := database.QueryRow(
		`SELECT job_metadata FROM job_attempts WHERE job_id = ? AND attempt_number = 1`, jobID,
	).Scan(&endedRaw); err != nil {
		t.Fatal(err)
	}
	var endedMeta db.JobMetadata
	if err := json.Unmarshal(endedRaw, &endedMeta); err != nil {
		t.Fatal(err)
	}
	if got := sourcePinHash(&db.Job{Metadata: &endedMeta}); got != "stale" {
		t.Fatalf("canceled edit left ended attempt pin = %q, want stale", got)
	}
	if exec := endedMeta.Source.Execution; exec == nil || exec.Verification != db.SourceVerificationVerified {
		t.Fatalf("canceled edit left ended attempt execution = %+v, want the recorded verification", exec)
	}
}

// failedPinnedRetryJob records a failed job with a stale submit-time source
// pin on a WAL test database whose writer the test can hold.
func failedPinnedRetryJob(t *testing.T) (*sql.DB, int64, string) {
	t.Helper()
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "new.py"), []byte("print(\"new\")\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	result, err := database.Exec(
		`INSERT INTO jobs (working_dir, command, description, tombstoned) VALUES (?, ?, ?, 0)`,
		dir, "uv run old.py", "retry",
	)
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := result.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(
		`INSERT INTO job_attempts (job_id, attempt_number, status, queued_at, start_time, end_time, exit_code) VALUES (?, 1, ?, 1000, 1100, 1234, 1)`,
		jobID, db.StatusFailed,
	); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{
		Pin: &db.JobSourcePinMetadata{Hash: "stale"},
		Execution: &db.JobSourceExecutionMetadata{
			IdentityKind:    db.SourceIdentityManifestV2,
			SubmittedSHA256: "stale-submitted",
			VerifiedSHA256:  "stale-verified",
			Verification:    db.SourceVerificationVerified,
			VerifiedAt:      1_234,
		},
	}}); err != nil {
		t.Fatal(err)
	}
	db.UseWALWriterForTest(t, database)
	return database, jobID, dir
}

// stubContendedSourcePin captures a fresh closure for the edited command and,
// before returning it, has a concurrent writer take the SQLite writer, proven
// held from an independent connection. The holder is handed to the test.
func stubContendedSourcePin(t *testing.T, database *sql.DB, jobID int64, dir string, heldTx chan<- *sql.Tx) *int {
	t.Helper()
	calls := new(int)
	original := pinRunSourceSnapshotFunc
	t.Cleanup(func() { pinRunSourceSnapshotFunc = original })
	pinRunSourceSnapshotFunc = func(_ context.Context, _ *sql.DB, localDir string, _ []string, commands []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
		*calls++
		if localDir != dir || strings.Join(commands, ",") != "uv run new.py" {
			return nil, nil, fmt.Errorf("closure requested for %q %q, want the edited command in %q", localDir, commands, dir)
		}
		holder, err := database.Begin()
		if err != nil {
			return nil, nil, fmt.Errorf("hold concurrent writer: %w", err)
		}
		if _, err := holder.Exec(`UPDATE jobs SET description = ? WHERE id = ?`, "concurrent writer", jobID); err != nil {
			_ = holder.Rollback()
			return nil, nil, fmt.Errorf("concurrent write: %w", err)
		}
		if err := db.CheckSQLiteWriterHeld(); err != nil {
			_ = holder.Rollback()
			return nil, nil, err
		}
		heldTx <- holder
		// The admitted closure must have the shape refreshRetrySource enforces:
		// a pin hash over at least one root.
		return &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{
			Hash:  "fresh",
			Roots: []db.JobSourcePinRootMetadata{{Hash: "fresh-root"}},
		}}, nil, nil
	}
	return calls
}

func newContendedRetryEdit(t *testing.T) *cobra.Command {
	t.Helper()
	// An admitted retry asks for a current daemon; keep tests off the real one.
	originalEnsure := ensureDaemonStartedFunc
	t.Cleanup(func() { ensureDaemonStartedFunc = originalEnsure })
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	resetEditState()
	t.Cleanup(resetEditState)
	edit := newEditTestCommand()
	if err := edit.Flags().Set("retry", "true"); err != nil {
		t.Fatal(err)
	}
	// The edit intentionally changes the command, i.e. the source-shaping part
	// of the submission; the retry must therefore refresh the closure rather
	// than replay the submitted one against a command that no longer matches.
	if err := edit.Flags().Set("refresh-source", "true"); err != nil {
		t.Fatal(err)
	}
	if err := edit.Flags().Set("command", "uv run new.py"); err != nil {
		t.Fatal(err)
	}
	return edit
}

func sourcePinHash(job *db.Job) string {
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil {
		return ""
	}
	return job.Metadata.Source.Pin.Hash
}
