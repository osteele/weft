package cmd

import (
	"database/sql"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/placementintent"
)

// `weft edit --command` after pool authority is attached must be refused:
// accepting it would strand the immutable intent, bound to a command the job no
// longer has, so the job could never be relocated again.
func TestEditCommandRefusedWhileImmutablePoolAuthorityBindsTheCommand(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "worker --task original", "bound command")
	if err != nil {
		t.Fatal(err)
	}
	before, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	overrides := &db.CLIResourceOverrides{HostPlacementIntent: &placementintent.Intent{
		CommandSHA256: placementintent.CommandDigest(before.Command),
	}}
	if err := db.SetJobCLIResourceOverrides(database, jobID, overrides); err != nil {
		t.Fatal(err)
	}

	oldCheck := checkQueuedEditAttempt
	checkQueuedEditAttempt = func(*db.Job, time.Duration) error { return nil }
	t.Cleanup(func() { checkQueuedEditAttempt = oldCheck })
	oldSync := editSyncSourcesFunc
	editSyncSourcesFunc = func(*sql.DB, string, string, string, []string, []string, int64) error { return nil }
	t.Cleanup(func() { editSyncSourcesFunc = oldSync })
	oldHostSync := editSyncHostAfterQueueChangeFunc
	editSyncHostAfterQueueChangeFunc = func(*sql.DB, string) error { return nil }
	t.Cleanup(func() { editSyncHostAfterQueueChangeFunc = oldHostSync })
	resetEditState()
	t.Cleanup(resetEditState)

	command := newEditTestCommand()
	if err := command.Flags().Set("command", "echo prepared && worker --task original"); err != nil {
		t.Fatal(err)
	}
	var editErr error
	captureStdout(t, func() { editErr = runEdit(command, []string{fmt.Sprint(jobID)}) })
	if !errors.Is(editErr, db.ErrHostPlacementIntentBindsCommand) {
		t.Fatalf("edit --command error = %v, want ErrHostPlacementIntentBindsCommand", editErr)
	}
	after, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Command != before.Command {
		t.Fatalf("refused edit still changed the command: %q", after.Command)
	}
	if after.CLIResourceOverrides == nil || after.CLIResourceOverrides.HostPlacementIntent == nil {
		t.Fatal("refused edit lost the job's pool authority")
	}
}
