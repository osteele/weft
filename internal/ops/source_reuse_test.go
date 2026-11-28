package ops

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
)

// configureSourceReuseHost points config at a private file. An empty
// backend leaves host-alpha without a configured backend.
func configureSourceReuseHost(t *testing.T, backend string) {
	t.Helper()
	body := ""
	if backend != "" {
		body = "[hosts.host-alpha]\nbackend = \"" + backend + "\"\n"
	}
	configPath := filepath.Join(t.TempDir(), "config.toml")
	if err := os.WriteFile(configPath, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(config.SetConfigPathsForTesting(configPath, ""))
	oldLoad := loadQueueConfig
	loadQueueConfig = config.Load
	t.Cleanup(func() { loadQueueConfig = oldLoad })
}

func sourceReuseProject(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	// A genuine repo-rooted project identity: a fresh-source dispatch syncs
	// the live tree under job-bound publication-use holds, which refuse a
	// job whose row has no verified canonical project_root. The refused
	// reuse cases never reach that boundary, but they must still submit
	// from a real project the way production does.
	if err := os.MkdirAll(filepath.Join(dir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "main.py"), []byte("print('current tree')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

// sourceReuseMetadata is a recorded closure. reused marks explicit reuse;
// without it the same Pin is an ordinary fresh capture.
func sourceReuseMetadata(reused bool) *db.JobMetadata {
	pin := &db.JobSourcePinMetadata{Hash: strings.Repeat("a", 64), Roots: []db.JobSourcePinRootMetadata{{
		MountBasename: "project", Hash: strings.Repeat("b", 64), R2Key: "sources/fixture-root",
	}}}
	source := &db.JobSourceMetadata{Hash: pin.Hash, Pin: pin}
	if reused {
		source.ReusedFrom = &db.JobSourceReuseMetadata{JobID: 7, AttemptID: 11, AttemptNumber: 2}
	}
	return &db.JobMetadata{Source: source}
}

// observeSourceSync records every local tree handed to rsync.
func observeSourceSync(t *testing.T) *[]string {
	t.Helper()
	var synced []string
	t.Cleanup(srcsync.SetSyncFunc(func(_, localDir, _ string, _ []string) error {
		synced = append(synced, filepath.Clean(localDir))
		return nil
	}))
	return &synced
}

func onlyJobOnHost(t *testing.T, database *sql.DB) *db.Job {
	t.Helper()
	var id int64
	if err := database.QueryRow(`SELECT id FROM job_status WHERE host = ?`, "host-alpha").Scan(&id); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	return job
}

func requireUntouchedQueuedJob(t *testing.T, job *db.Job) {
	t.Helper()
	if job.Status != db.StatusQueued || job.RemoteID != "" || job.PendingStatus != nil ||
		job.LastSyncedStatus != "" || job.EndTime != nil || job.Backend == db.BackendSlurm {
		t.Fatalf("refused source reuse mutated execution state: status=%s remote=%q pending=%v synced=%q backend=%q",
			job.Status, job.RemoteID, job.PendingStatus, job.LastSyncedStatus, job.Backend)
	}
}

func TestForegroundSourceReuseAdmissionFollowsDestinationBackend(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured string
		wantCause  string
	}{
		{"slurm destination", db.BackendSlurm, "slurm"},
		// No config and a host showing neither a weft-agent nor Slurm:
		// ordinary dispatch would assume a queue runner; reuse must not.
		{"unknown destination", "", "unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			t.Setenv("HOME", t.TempDir())
			configureSourceReuseHost(t, tc.configured)
			synced := observeSourceSync(t)
			var remote []string
			t.Cleanup(ssh.SetRunner(func(host, command string) (string, string, error) {
				remote = append(remote, command)
				// Probes find neither backend; nothing else may run.
				return "", "", fmt.Errorf("exit status 1")
			}))

			_, err := QueueJob(database, QueueJobParams{
				Host: "host-alpha", WorkingDir: sourceReuseProject(t), Command: "python main.py",
				Metadata: sourceReuseMetadata(true),
			}, ExecuteOptions{Timeout: time.Second})
			if !errors.Is(err, ErrSourceReuseUnsupported) || !strings.Contains(err.Error(), tc.wantCause) {
				t.Fatalf("QueueJob error = %v, want %s refusal", err, tc.wantCause)
			}
			if len(*synced) != 0 {
				t.Fatalf("refused source reuse synced current files: %v", *synced)
			}
			for _, command := range remote {
				if !strings.Contains(command, "weft-agent") && !strings.Contains(command, "command -v sbatch") {
					t.Fatalf("refused source reuse ran remote work: %q", command)
				}
			}
			requireUntouchedQueuedJob(t, onlyJobOnHost(t, database))
		})
	}

	t.Run("fresh pin keeps the slurm route", func(t *testing.T) {
		database := db.SetupTestDB(t)
		t.Setenv("HOME", t.TempDir())
		configureSourceReuseHost(t, db.BackendSlurm)
		dir := sourceReuseProject(t)
		synced := observeSourceSync(t)
		var submissions []string
		t.Cleanup(ssh.SetRunner(func(host, command string) (string, string, error) {
			if strings.HasPrefix(command, "sbatch ") {
				submissions = append(submissions, command)
				return "12345\n", "", nil
			}
			return "", "", nil
		}))
		if _, err := QueueJob(database, QueueJobParams{
			Host: "host-alpha", WorkingDir: dir, Command: "python main.py",
			Metadata: sourceReuseMetadata(false),
		}, ExecuteOptions{Timeout: time.Second}); err != nil {
			t.Fatalf("ordinary pinned Slurm admission: %v", err)
		}
		if len(submissions) != 1 || !slices.Contains(*synced, filepath.Clean(dir)) {
			t.Fatalf("ordinary Slurm route changed: submissions=%d synced=%v", len(submissions), *synced)
		}
	})

	t.Run("native destination admits the recorded manifest without rsync", func(t *testing.T) {
		database := db.SetupTestDB(t)
		t.Setenv("HOME", t.TempDir())
		configureSourceReuseHost(t, db.BackendQueueRunner)
		synced := observeSourceSync(t)
		mockSSHFunc(t, func(_, command string) (string, string, int) {
			if strings.Contains(command, "__WEFT_NO_STATE_FILE__") {
				return currentRunnerStateJSON + "\n", "", 0
			}
			if strings.Contains(command, "sbatch") {
				t.Errorf("native admission reached Slurm: %q", command)
			}
			return "", "", 0
		})
		var appended []opsqueue.QueueCommand
		oldAppend := appendQueueCommandSSH
		appendQueueCommandSSH = func(_ string, cmd opsqueue.QueueCommand, _ opsqueue.AppendCommandOptions) error {
			appended = append(appended, cmd)
			return nil
		}
		t.Cleanup(func() { appendQueueCommandSSH = oldAppend })

		meta := sourceReuseMetadata(true)
		result, err := QueueJob(database, QueueJobParams{
			Host: "host-alpha", WorkingDir: sourceReuseProject(t), Command: "python main.py", Metadata: meta,
		}, ExecuteOptions{Timeout: time.Second})
		if err != nil || !result.Success {
			t.Fatalf("native source-reuse admission: result=%+v err=%v", result, err)
		}
		if len(appended) != 1 || appended[0].Job == nil || appended[0].Job.SourceManifest == nil ||
			appended[0].Job.SourceManifest.SHA256 != meta.Source.Pin.Hash {
			t.Fatalf("queue runner did not receive the recorded closure: %+v", appended)
		}
		if len(*synced) != 0 {
			t.Fatalf("native source reuse synced current files: %v", *synced)
		}
	})
}

func TestDirectSourceReuseQueueRequestUsesDestinationNotStoredBackend(t *testing.T) {
	for _, tc := range []struct {
		name, stored, configured string
	}{
		{"queue-runner default row, host since configured for slurm", "", db.BackendSlurm},
		{"slurm row, host since configured for the queue runner", db.BackendSlurm, db.BackendQueueRunner},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			t.Setenv("HOME", t.TempDir())
			configureSourceReuseHost(t, "")
			id, err := RecordQueuedJob(database, QueueJobParams{
				Host: "host-alpha", WorkingDir: sourceReuseProject(t), Command: "python main.py",
				Metadata: sourceReuseMetadata(true),
			})
			if err != nil {
				t.Fatal(err)
			}
			if tc.stored != "" {
				if err := db.SetJobBackend(database, id, tc.stored); err != nil {
					t.Fatal(err)
				}
			}
			// The host's backend changes after the job was queued.
			configureSourceReuseHost(t, tc.configured)
			before, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if before.UsesSlurm() == (tc.configured == db.BackendSlurm) {
				t.Fatalf("fixture does not disagree: stored=%q configured=%q", before.Backend, tc.configured)
			}
			synced := observeSourceSync(t)
			mockSSHFunc(t, func(_, command string) (string, string, int) {
				t.Errorf("refused source reuse reached the destination: %q", command)
				return "", "", 1
			})

			err = QueueJobToRemote(database, before, time.Second)
			if !errors.Is(err, ErrSourceReuseUnsupported) {
				t.Fatalf("QueueJobToRemote error = %v, want source-reuse refusal", err)
			}
			if len(*synced) != 0 {
				t.Fatalf("refused source reuse synced current files: %v", *synced)
			}
			after, err := db.GetJobByID(database, id)
			if err != nil {
				t.Fatal(err)
			}
			if after.Backend != before.Backend || after.Status != db.StatusQueued || after.RemoteID != "" || after.LastSyncedStatus != "" {
				t.Fatalf("refused source reuse mutated execution state: %+v", after)
			}
		})
	}
}

func TestBackgroundDispatchHoldsSourceReuseOffSlurm(t *testing.T) {
	database := db.SetupTestDB(t)
	t.Setenv("HOME", t.TempDir())
	configureSourceReuseHost(t, db.BackendSlurm)
	reuseDir, freshDir := sourceReuseProject(t), sourceReuseProject(t)
	reuseID, err := RecordQueuedJob(database, QueueJobParams{
		Host: "host-alpha", WorkingDir: reuseDir, Command: "python main.py", Metadata: sourceReuseMetadata(true),
	})
	if err != nil {
		t.Fatal(err)
	}
	freshID, err := RecordQueuedJob(database, QueueJobParams{
		Host: "host-alpha", WorkingDir: freshDir, Command: "python main.py", Metadata: sourceReuseMetadata(false),
	})
	if err != nil {
		t.Fatal(err)
	}
	synced := observeSourceSync(t)
	var submissions []string
	mockSSHFunc(t, func(_, command string) (string, string, int) {
		if strings.Contains(command, "__WEFT_NO_STATE_FILE__") {
			return currentRunnerStateJSON + "\n", "", 0
		}
		if strings.HasPrefix(command, "sbatch ") {
			submissions = append(submissions, command)
			return "12345\n", "", 0
		}
		return "", "", 0
	})

	_, _, err = ensureQueuedJobsOnRemote(context.Background(), database, "host-alpha", time.Second, time.Second, slog.Default())
	if !errors.Is(err, ErrSourceReuseUnsupported) && (err == nil || !strings.Contains(err.Error(), "source reuse refused")) {
		t.Fatalf("background pass error = %v, want the source-reuse refusal reported", err)
	}
	if slices.Contains(*synced, filepath.Clean(reuseDir)) {
		t.Fatalf("source-reuse job's current tree was synced: %v", *synced)
	}
	reuseName, freshName := fmt.Sprintf("rj-%d", reuseID), fmt.Sprintf("rj-%d", freshID)
	freshSubmitted := false
	for _, command := range submissions {
		if strings.Contains(command, reuseName+" ") {
			t.Fatalf("source-reuse job reached sbatch: %q", command)
		}
		freshSubmitted = freshSubmitted || strings.Contains(command, freshName+" ")
	}
	if !freshSubmitted {
		t.Fatalf("ordinary pinned job lost its Slurm route: submissions=%q", submissions)
	}

	job, err := db.GetJobByID(database, reuseID)
	if err != nil {
		t.Fatal(err)
	}
	requireUntouchedQueuedJob(t, job)
	var detail string
	if err := database.QueryRow(`SELECT detail FROM lifecycle_events WHERE job_id = ? AND event_kind = ? ORDER BY id DESC LIMIT 1`,
		reuseID, db.EventQueueDispatchFailed).Scan(&detail); err != nil {
		t.Fatalf("refusal left no dispatch cause: %v", err)
	}
	if !strings.Contains(detail, "source reuse refused") || !strings.Contains(detail, "slurm") {
		t.Fatalf("dispatch cause = %q, want the slurm source-reuse refusal", detail)
	}
}
