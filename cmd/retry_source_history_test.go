package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
)

// These tests pin the source-history invariant for same-job retries that
// refresh the submitted closure (EXP304): the fresh queued attempt carries the
// new submitted pin and no execution evidence, while the ended attempt keeps
// the exact metadata its own run recorded — byte-identical JSON, original pin,
// roots, warnings, and verified execution — whether the retry succeeds, is
// rejected before admission, or is a plain unchanged-command requeue.

// endedRetrySourceMetadata is the source history recorded for the ended
// attempt: a distinct submitted pin plus the worker's verified execution.
func endedRetrySourceMetadata() *db.JobSourceMetadata {
	return &db.JobSourceMetadata{
		Hash:     "old-root-hash",
		Roots:    []db.JobSourceRootMetadata{{LocalPath: "project", Hash: "old-root-hash"}},
		Warnings: []string{"legacy .weftignore pattern skipped"},
		Pin: &db.JobSourcePinMetadata{
			Hash:  "old-pin-hash",
			Roots: []db.JobSourcePinRootMetadata{{Hash: "old-pin-root-hash", MountBasename: "project"}},
		},
		Execution: &db.JobSourceExecutionMetadata{
			SubmittedIdentityKind: db.SourceIdentityManifestV2,
			SubmittedSHA256:       "old-submitted-sha256",
			IdentityKind:          db.SourceIdentityManifestV2,
			DispatchedSHA256:      "old-dispatched-sha256",
			VerifiedSHA256:        "old-verified-sha256",
			Verification:          db.SourceVerificationVerified,
			VerifiedAt:            1_700_000_000,
			AgentVersion:          "agent-test",
			RootCount:             1,
		},
	}
}

// terminalPinnedRetryJob records a failed job whose single ended attempt
// carries endedRetrySourceMetadata, and returns the raw recorded metadata for
// byte-identity assertions.
func terminalPinnedRetryJob(t *testing.T) (*sql.DB, int64, string, []byte) {
	t.Helper()
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	for _, name := range []string{"old.py", "new.py"} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte("print(\""+strings.TrimSuffix(name, ".py")+"\")\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	result, err := database.Exec(
		`INSERT INTO jobs (working_dir, command, description, tombstoned) VALUES (?, ?, ?, 0)`,
		dir, "uv run old.py", "retry me",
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
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: endedRetrySourceMetadata()}); err != nil {
		t.Fatal(err)
	}
	return database, jobID, dir, endedAttemptMetadataRaw(t, database, jobID)
}

func endedAttemptMetadataRaw(t *testing.T, database *sql.DB, jobID int64) []byte {
	t.Helper()
	var raw []byte
	if err := database.QueryRow(
		`SELECT job_metadata FROM job_attempts WHERE job_id = ? AND attempt_number = 1`, jobID,
	).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

// assertEndedAttemptSourceUntouched pins the full recorded history of the
// ended attempt: the raw metadata is byte-identical and still carries the
// original pin, warnings, and verified execution.
func assertEndedAttemptSourceUntouched(t *testing.T, database *sql.DB, jobID int64, wantRaw []byte) {
	t.Helper()
	raw := endedAttemptMetadataRaw(t, database, jobID)
	if !bytes.Equal(raw, wantRaw) {
		t.Fatalf("ended attempt metadata was rewritten:\n got: %s\nwant: %s", raw, wantRaw)
	}
	var meta db.JobMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Source == nil || meta.Source.Pin == nil || meta.Source.Pin.Hash != "old-pin-hash" {
		t.Fatalf("ended attempt source = %+v, want the original submitted pin", meta.Source)
	}
	if len(meta.Source.Warnings) != 1 || meta.Source.Warnings[0] != "legacy .weftignore pattern skipped" {
		t.Fatalf("ended attempt source warnings = %v, want the recorded warnings", meta.Source.Warnings)
	}
	exec := meta.Source.Execution
	if exec == nil || exec.Verification != db.SourceVerificationVerified || exec.VerifiedSHA256 != "old-verified-sha256" {
		t.Fatalf("ended attempt execution evidence = %+v, want the recorded verification", exec)
	}
}

// assertFreshQueuedAttemptSource pins the successor attempt: queued, carrying
// the refreshed submitted pin, with no inherited execution evidence.
func assertFreshQueuedAttemptSource(t *testing.T, database *sql.DB, jobID int64) {
	t.Helper()
	var status string
	var raw []byte
	if err := database.QueryRow(
		`SELECT status, job_metadata FROM job_attempts WHERE job_id = ? AND attempt_number = 2`, jobID,
	).Scan(&status, &raw); err != nil {
		t.Fatal(err)
	}
	if status != db.StatusQueued {
		t.Fatalf("fresh attempt status = %q, want queued", status)
	}
	var meta db.JobMetadata
	if err := json.Unmarshal(raw, &meta); err != nil {
		t.Fatal(err)
	}
	if meta.Source == nil || meta.Source.Pin == nil || meta.Source.Pin.Hash != "fresh-pin-hash" {
		t.Fatalf("fresh attempt source = %+v, want the refreshed submitted pin", meta.Source)
	}
	if meta.Source.Execution != nil {
		t.Fatalf("fresh attempt inherited execution evidence: %+v", meta.Source.Execution)
	}
}

func assertAttemptCount(t *testing.T, database *sql.DB, jobID int64, want int) {
	t.Helper()
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != want {
		t.Fatalf("attempts = %d, want %d", attempts, want)
	}
}

// stubRetryRefreshedPin captures a fresh closure once for the expected
// command, without touching R2 or the working tree.
func stubRetryRefreshedPin(t *testing.T, dir, wantCommand string, calls *int) {
	t.Helper()
	original := pinRunSourceSnapshotFunc
	t.Cleanup(func() { pinRunSourceSnapshotFunc = original })
	pinRunSourceSnapshotFunc = func(_ context.Context, _ *sql.DB, localDir string, _ []string, commands []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
		*calls++
		if localDir != dir || strings.Join(commands, ",") != wantCommand {
			return nil, nil, fmt.Errorf("closure requested for %q %q, want %q in %q", localDir, commands, wantCommand, dir)
		}
		return &db.JobSourceMetadata{
			Pin: &db.JobSourcePinMetadata{
				Hash:  "fresh-pin-hash",
				Roots: []db.JobSourcePinRootMetadata{{Hash: "fresh-pin-root-hash", MountBasename: "project"}},
			},
		}, nil, nil
	}
}

// An explicit fresh-source retry writes its closure only to the successor.
func TestEditRetryRefreshPreservesEndedAttemptSourceHistory(t *testing.T) {
	database, jobID, dir, endedRaw := terminalPinnedRetryJob(t)
	calls := new(int)
	stubRetryRefreshedPin(t, dir, "uv run new.py", calls)

	edit := newContendedRetryEdit(t)
	captureStdout(t, func() {
		if err := runEdit(edit, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})

	if *calls != 1 {
		t.Fatalf("source closure captured %d times, want once", *calls)
	}
	assertEndedAttemptSourceUntouched(t, database, jobID, endedRaw)
	assertFreshQueuedAttemptSource(t, database, jobID)
	assertAttemptCount(t, database, jobID, 2)

	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("reload job: job=%+v err=%v", job, err)
	}
	if job.Status != db.StatusQueued || job.Command != "uv run new.py" || sourcePinHash(job) != "fresh-pin-hash" {
		t.Fatalf("retried job status=%q command=%q pin=%q, want the queued fresh-source retry", job.Status, job.Command, sourcePinHash(job))
	}
}

// Explicit refresh preserves history when the command itself is unchanged.
func TestEditRetryUnchangedCommandPreservesEndedAttemptSourceHistory(t *testing.T) {
	database, jobID, dir, endedRaw := terminalPinnedRetryJob(t)
	calls := new(int)
	stubRetryRefreshedPin(t, dir, "uv run old.py", calls)

	edit := newContendedRetryEdit(t)
	if err := edit.Flags().Set("command", "uv run old.py"); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := runEdit(edit, []string{fmt.Sprint(jobID)}); err != nil {
			t.Fatalf("runEdit: %v", err)
		}
	})

	if *calls != 1 {
		t.Fatalf("source closure captured %d times, want once", *calls)
	}
	assertEndedAttemptSourceUntouched(t, database, jobID, endedRaw)
	assertFreshQueuedAttemptSource(t, database, jobID)
	assertAttemptCount(t, database, jobID, 2)

	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("reload job: job=%+v err=%v", job, err)
	}
	if job.Status != db.StatusQueued || job.Command != "uv run old.py" || sourcePinHash(job) != "fresh-pin-hash" {
		t.Fatalf("retried job status=%q command=%q pin=%q, want the queued retry with the unchanged command", job.Status, job.Command, sourcePinHash(job))
	}
}

// TestEditRetryRejectedRefreshLeavesEndedAttemptSourceAndAttempts pins that a
// retry rejected while capturing the closure admits nothing and rewrites no
// source history: the ended attempt keeps its pin and verified execution and
// no successor attempt appears.
func TestEditRetryRejectedRefreshLeavesEndedAttemptSourceAndAttempts(t *testing.T) {
	database, jobID, _, endedRaw := terminalPinnedRetryJob(t)
	calls := new(int)
	original := pinRunSourceSnapshotFunc
	sourceErr := fmt.Errorf("source upload unavailable")
	t.Cleanup(func() { pinRunSourceSnapshotFunc = original })
	pinRunSourceSnapshotFunc = func(context.Context, *sql.DB, string, []string, []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
		*calls++
		return nil, nil, sourceErr
	}

	edit := newContendedRetryEdit(t)
	var editErr error
	captureStdout(t, func() {
		editErr = runEdit(edit, []string{fmt.Sprint(jobID)})
	})
	if !errors.Is(editErr, sourceErr) {
		t.Fatalf("edit error = %v, want the rejected source closure refresh", editErr)
	}
	if *calls != 1 {
		t.Fatalf("source closure captured %d times, want once", *calls)
	}

	assertEndedAttemptSourceUntouched(t, database, jobID, endedRaw)
	assertAttemptCount(t, database, jobID, 1)
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("reload job: job=%+v err=%v", job, err)
	}
	if job.Status != db.StatusFailed || job.Command != "uv run old.py" || sourcePinHash(job) != "old-pin-hash" {
		t.Fatalf("rejected retry left status=%q command=%q pin=%q, want the original failed job", job.Status, job.Command, sourcePinHash(job))
	}
}

func TestEditRetryAdmissionFailurePreservesEndedSourceHistory(t *testing.T) {
	database, jobID, dir, endedRaw := terminalPinnedRetryJob(t)
	calls := new(int)
	stubRetryRefreshedPin(t, dir, "uv run old.py", calls)
	_, err := database.Exec(fmt.Sprintf(`
		CREATE TRIGGER reject_retry_attempt BEFORE INSERT ON job_attempts
		WHEN NEW.job_id = %d AND NEW.attempt_number > 1
		BEGIN SELECT RAISE(ABORT, 'retry admission rejected'); END`, jobID))
	if err != nil {
		t.Fatal(err)
	}
	edit := newContendedRetryEdit(t)
	if err := edit.Flags().Set("command", "uv run old.py"); err != nil {
		t.Fatal(err)
	}
	var editErr error
	captureStdout(t, func() {
		editErr = runEdit(edit, []string{fmt.Sprint(jobID)})
	})
	if editErr == nil {
		t.Fatal("retry admission unexpectedly succeeded")
	}
	assertEndedAttemptSourceUntouched(t, database, jobID, endedRaw)
	assertAttemptCount(t, database, jobID, 1)
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusFailed || job.Command != "uv run old.py" {
		t.Fatalf("rejected admission changed job: status=%s command=%s", job.Status, job.Command)
	}
}

// TestRestartRefreshPreservesEndedAttemptSourceHistory pins the same
// source-history invariant across the restart retry writers: an unplaced
// terminal job resets to the unplaced queue, and an inventory job requeues on
// its pinned host. Both create exactly one fresh queued attempt carrying the
// refreshed pin, while the ended attempt's recorded history stays
// byte-identical.
func TestRestartRefreshPreservesEndedAttemptSourceHistory(t *testing.T) {
	for _, tc := range []struct {
		name string
		host string
	}{
		{name: "unplaced reset", host: ""},
		{name: "inventory host requeue", host: "host-alpha"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.host != "" {
				restore := inventory.SetHosts([]inventory.HostSpec{{Name: tc.host}})
				t.Cleanup(restore)
			}
			database := db.SetupTestDB(t)
			dir := t.TempDir()
			scriptPath := filepath.Join(dir, "train.py")
			script := "# /// script\n#\n# [tool.weft]\n# inputs = [\"hf:new-model\"]\n# ///\nprint(\"train\")\n"
			if err := os.WriteFile(scriptPath, []byte(script), 0o644); err != nil {
				t.Fatal(err)
			}
			jobID, err := db.RecordQueued(database, tc.host, dir, "python train.py", "retry me")
			if err != nil {
				t.Fatal(err)
			}
			if tc.host == "" {
				if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
					t.Fatal(err)
				}
			}
			if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: endedRetrySourceMetadata()}); err != nil {
				t.Fatal(err)
			}
			endedRaw := endedAttemptMetadataRaw(t, database, jobID)
			markRetryInputsJobTerminal(t, database, jobID)

			calls := new(int)
			stubRetryRefreshedPin(t, dir, "python train.py", calls)

			captureStdout(t, func() {
				if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
					t.Fatalf("restartJob: %v", err)
				}
			})

			if *calls != 1 {
				t.Fatalf("source closure captured %d times, want once", *calls)
			}
			assertEndedAttemptSourceUntouched(t, database, jobID, endedRaw)
			assertFreshQueuedAttemptSource(t, database, jobID)
			assertAttemptCount(t, database, jobID, 2)

			job, err := db.GetJobByID(database, jobID)
			if err != nil || job == nil {
				t.Fatalf("reload job: job=%+v err=%v", job, err)
			}
			if job.Status != db.StatusQueued || sourcePinHash(job) != "fresh-pin-hash" {
				t.Fatalf("restarted job status=%q pin=%q, want the queued fresh-source retry", job.Status, sourcePinHash(job))
			}
		})
	}
}
