package db

import (
	"database/sql"
	"errors"
	"testing"

	"github.com/osteele/weft/internal/placementintent"
)

const placementIntentBoundCommand = "worker --task original"

// queuedJobWithCommand records a queued job and, when boundToIntent is set,
// gives it immutable placement authority bound to its current command.
func queuedJobWithCommand(t *testing.T, boundToIntent bool) (*sql.DB, int64) {
	t.Helper()
	database := SetupTestDB(t)
	jobID, err := RecordQueuedWithGPU(database, "host-alpha", t.TempDir(), placementIntentBoundCommand, "bound command", "")
	if err != nil {
		t.Fatal(err)
	}
	if boundToIntent {
		overrides := &CLIResourceOverrides{HostPlacementIntent: &placementintent.Intent{
			CommandSHA256: placementintent.CommandDigest(placementIntentBoundCommand),
		}}
		if err := SetJobCLIResourceOverrides(database, jobID, overrides); err != nil {
			t.Fatal(err)
		}
	}
	return database, jobID
}

func storedCommand(t *testing.T, database *sql.DB, jobID int64) string {
	t.Helper()
	job, err := GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	return job.Command
}

// A command change after attachment would leave the immutable intent describing
// a command the job no longer has, so no later qualification could succeed.
// Every command writer must refuse it, and must still change commands for jobs
// that carry no intent.
func TestCommandWritersRefuseToStrandPlacementIntent(t *testing.T) {
	writers := []struct {
		name  string
		write func(*sql.DB, int64, string) error
	}{
		{"UpdateJobCommand", func(database *sql.DB, id int64, command string) error { return UpdateJobCommand(database, id, command) }},
		{"SetJobCommand", func(database *sql.DB, id int64, command string) error { return SetJobCommand(database, id, command) }},
	}
	const rewritten = "echo prepared && worker --task original"
	for _, writer := range writers {
		t.Run(writer.name+" refuses a command the intent does not bind", func(t *testing.T) {
			database, jobID := queuedJobWithCommand(t, true)
			err := writer.write(database, jobID, rewritten)
			if !errors.Is(err, ErrHostPlacementIntentBindsCommand) {
				t.Fatalf("error = %v, want ErrHostPlacementIntentBindsCommand", err)
			}
			if got := storedCommand(t, database, jobID); got != placementIntentBoundCommand {
				t.Fatalf("refused change still altered the command: %q", got)
			}
		})
		t.Run(writer.name+" accepts the command the intent binds", func(t *testing.T) {
			database, jobID := queuedJobWithCommand(t, true)
			if err := writer.write(database, jobID, placementIntentBoundCommand); err != nil {
				t.Fatalf("rewriting the bound command to itself was refused: %v", err)
			}
		})
		t.Run(writer.name+" changes the command of a job without an intent", func(t *testing.T) {
			database, jobID := queuedJobWithCommand(t, false)
			if err := writer.write(database, jobID, rewritten); err != nil {
				t.Fatal(err)
			}
			if got := storedCommand(t, database, jobID); got != rewritten {
				t.Fatalf("command = %q, want %q", got, rewritten)
			}
		})
	}
}
