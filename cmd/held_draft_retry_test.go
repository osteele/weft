package cmd

import (
	"errors"
	"fmt"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
)

func TestHeldDraftInventoryRetryCreatesFreshAttempt(t *testing.T) {
	for _, action := range []string{"retry", "edit-retry"} {
		t.Run(action, func(t *testing.T) {
			resetRunGlobals(t)
			t.Cleanup(func() { resetRunGlobals(t) })
			restore := inventory.SetHosts([]inventory.HostSpec{{Name: "host-alpha"}})
			t.Cleanup(restore)
			// Inventory transport failure retains the fresh local retry intent.
			t.Cleanup(ssh.SetRunner(func(string, string) (string, string, error) {
				return "", "", errors.New("private inventory transport unavailable")
			}))
			t.Cleanup(srcsync.SetSyncFunc(func(string, string, string, []string) error {
				return errors.New("private source transport unavailable")
			}))
			database, jobID, dir, _ := terminalPinnedRetryJob(t)
			source := endedRetrySourceMetadata()
			source.Pin.Roots[0].R2Key = "sources/retained-project.tar.gz"
			if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: source}); err != nil {
				t.Fatal(err)
			}
			endedRaw := endedAttemptMetadataRaw(t, database, jobID)
			if _, err := database.Exec(`UPDATE job_attempts SET host = ? WHERE job_id = ?`, "host-alpha", jobID); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordTerminalDraftIntent(database, jobID); err != nil {
				t.Fatal(err)
			}
			before, err := db.GetJobByID(database, jobID)
			if err != nil || before == nil || before.EffectiveStatus() != db.StatusDraft || before.LatestRunID == nil {
				t.Fatalf("held fixture: job=%+v err=%v", before, err)
			}
			var retryErr error
			captureStdout(t, func() {
				if action == "retry" {
					retryErr = restartJob(database, jobID, restartOverrides{})
				} else {
					edit := newContendedRetryEdit(t)
					stubRetryRefreshedPin(t, dir, "uv run new.py", new(int))
					retryErr = runEdit(edit, []string{fmt.Sprint(jobID)})
				}
			})
			if retryErr != nil {
				t.Fatalf("%s held inventory attempt: %v", action, retryErr)
			}
			assertAttemptCount(t, database, jobID, 2)
			assertEndedAttemptSourceUntouched(t, database, jobID, endedRaw)
			after, err := db.GetJobByID(database, jobID)
			if err != nil || after == nil || after.LatestRunID == nil || *after.LatestRunID == *before.LatestRunID || after.EffectiveStatus() != db.StatusQueued {
				t.Fatalf("retry did not create a fresh queued attempt: before=%+v after=%+v err=%v", before, after, err)
			}
			var status string
			var ended, exit int64
			if err := database.QueryRow(`SELECT status, end_time, exit_code FROM job_attempts WHERE id = ?`, *before.LatestRunID).Scan(&status, &ended, &exit); err != nil {
				t.Fatal(err)
			}
			if status != db.StatusFailed || ended != 1234 || exit != 1 {
				t.Fatalf("retry rewrote physical outcome: status=%s end=%d exit=%d", status, ended, exit)
			}
			if action == "edit-retry" {
				assertFreshQueuedAttemptSource(t, database, jobID)
			} else if sourcePinHash(after) != "old-pin-hash" || after.Metadata.Source.Execution != nil {
				t.Fatalf("plain retry lost retained source or inherited execution evidence: %+v", after.Metadata.Source)
			}
		})
	}
}

func TestOrdinaryInventoryDraftDoesNotBecomeRetry(t *testing.T) {
	database := db.SetupTestDB(t)
	id, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "undispatched draft")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, db.StatusDraft, id); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	eligible, err := canRetryJob(database, job)
	if err != nil || eligible {
		t.Fatalf("ordinary draft admitted as a physical retry: eligible=%v err=%v", eligible, err)
	}
	assertAttemptCount(t, database, id, 1)
}
