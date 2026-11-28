package ops

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ssh"
)

const currentRunnerStateJSON = `{"agent_version":"test-agent","queue_protocol_version":1,"updated_at":1700000000,"pending":[],"current":null,"capabilities":[]}`

// dispatchProjectDir returns a genuine repo-rooted project directory for
// dispatch fixtures. Dispatch-time source reads (fingerprint, rsync) acquire
// publication-use holds bound to the job, and the store refuses a job whose
// row has no verified canonical project_root, so fixtures must run from a
// real project identity, exactly as a production submission does.
func dispatchProjectDir(t *testing.T) string {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "project")
	if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.py"), []byte("print('ok')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// recordDispatchQueuedJob records a queued job from dir on host through the
// production queue recorder, so the row carries the project name and the
// verified canonical project_root the job-bound publication-use holds
// require.
func recordDispatchQueuedJob(t *testing.T, database *sql.DB, host, dir, command, description string) int64 {
	t.Helper()
	jobID, err := RecordQueuedJob(database, QueueJobParams{
		Host:        host,
		WorkingDir:  dir,
		Command:     command,
		Description: description,
		Project:     filepath.Base(dir),
	})
	if err != nil {
		t.Fatalf("record dispatched queued job: %v", err)
	}
	return jobID
}

type sshMockResponse struct {
	Contains string
	Stdout   string
	Stderr   string
	ExitCode int
}

// mockSSHCommands sets up SSH mocking for tests using the new SetRunner API.
// This doesn't spawn any processes - the mock returns results directly.
func mockSSHCommands(t *testing.T, responses []sshMockResponse) {
	cleanup := ssh.SetRunner(func(host, command string) (string, string, error) {
		for _, resp := range responses {
			if resp.Contains == "" || strings.Contains(command, resp.Contains) {
				var err error
				if resp.ExitCode != 0 {
					err = fmt.Errorf("exit status %d", resp.ExitCode)
				}
				return resp.Stdout, resp.Stderr, err
			}
		}
		return "", "", nil
	})
	t.Cleanup(cleanup)
}

// mockSSHFunc creates an SSH mock from a simple handler function.
// The handler returns (stdout, stderr, exitCode).
func mockSSHFunc(t *testing.T, handler func(host, command string) (string, string, int)) {
	cleanup := ssh.SetRunner(func(host, command string) (string, string, error) {
		stdout, stderr, exitCode := handler(host, command)
		var err error
		if exitCode != 0 {
			err = fmt.Errorf("exit status %d", exitCode)
		}
		return stdout, stderr, err
	})
	t.Cleanup(cleanup)
}

func mockQueueSourceSync(t *testing.T, sourceSHA256 string) {
	t.Helper()
	orig := queueSourceSync
	queueSourceSync = func(_ *sql.DB, job *db.Job, timeout time.Duration) (string, error) {
		return sourceSHA256, nil
	}
	t.Cleanup(func() {
		queueSourceSync = orig
	})
}
