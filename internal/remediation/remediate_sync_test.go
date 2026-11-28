package remediation

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/db"
	remotesync "github.com/osteele/weft/internal/sync"
)

// TestRemediateMissingFileReSyncsJobOwnedSources pins the broken-signature
// repair behaviorally: a missing_file diagnosis on a remote-host job must
// drive one job-bound re-sync of the job's own working directory through the
// sync boundary — with the caller-owned database and the job's ID — and then
// requeue the job. The sync boundary is stubbed at the same seam production
// rsync runs behind; no SSH is contacted.
func TestRemediateMissingFileReSyncsJobOwnedSources(t *testing.T) {
	database := db.SetupTestDB(t)
	// A genuine repo-rooted project: the job-bound re-sync acquires a
	// publication-use read hold, and the store refuses a job whose row has
	// no verified canonical project_root.
	workingDir := filepath.Join(t.TempDir(), "project")
	if err := os.MkdirAll(filepath.Join(workingDir, ".git"), 0o755); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "host-beta", workingDir, "python train.py", "missing file remediation")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobProject(database, jobID, filepath.Base(workingDir)); err != nil {
		t.Fatalf("record project identity: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("load job: job=%+v err=%v", job, err)
	}

	type syncCall struct {
		host      string
		localDir  string
		remoteDir string
	}
	var calls []syncCall
	restore := remotesync.SetSyncFunc(func(host, localDir, remoteDir string, _ []string) error {
		calls = append(calls, syncCall{host: host, localDir: localDir, remoteDir: remoteDir})
		return nil
	})
	defer restore()

	ctx := RemediationContext{
		DB:         database,
		Job:        job,
		LogContent: "FileNotFoundError: 'data/calib.db'",
		Logger:     slog.New(slog.NewTextHandler(os.Stderr, nil)),
	}
	result := AttemptRemediation(ctx)
	if result == nil {
		t.Fatal("expected a remediation result")
	}
	if !result.Retried {
		t.Fatalf("missing_file diagnosis did not retry: %+v", result)
	}
	if len(calls) != 1 {
		t.Fatalf("source re-sync calls = %d (%+v), want exactly one job-owned rsync", len(calls), calls)
	}
	if calls[0].host != "host-beta" {
		t.Fatalf("re-sync host = %q, want the job's own host", calls[0].host)
	}
	if calls[0].localDir != workingDir || calls[0].remoteDir != workingDir {
		t.Fatalf("re-sync dirs = %q -> %q, want the job working dir %q", calls[0].localDir, calls[0].remoteDir, workingDir)
	}

	refreshed, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if refreshed.Status != db.StatusQueued {
		t.Fatalf("job status after remediation = %q, want queued", refreshed.Status)
	}
}
