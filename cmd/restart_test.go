package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/spf13/cobra"
)

// An edge restart requires a named job; an empty target set must refuse.
func TestRunRestartEdgeRequiresJobID(t *testing.T) {
	previousRuntime := activeEdgeSubmit
	previousUnplaced := restartUnplaced
	t.Cleanup(func() {
		activeEdgeSubmit = previousRuntime
		restartUnplaced = previousUnplaced
	})
	activeEdgeSubmit = &edge.Runtime{Role: "edge"}
	restartUnplaced = false
	command := &cobra.Command{Use: "restart"}

	err := runRestart(command, nil)
	if err == nil || !isUsageError(err) {
		t.Fatalf("runRestart error = %v, want a usage error for the missing job ID", err)
	}
}

func TestEnsureDispatchAfterRestart(t *testing.T) {
	origStatus := daemonStatusFunc
	origEnsure := ensureDaemonStartedFunc
	origWait := restartWait
	t.Cleanup(func() {
		daemonStatusFunc = origStatus
		ensureDaemonStartedFunc = origEnsure
		restartWait = origWait
	})

	ensureStub := func(called *bool) func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
			*called = true
			return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
		}
	}

	t.Run("default live daemon returns fast without ensuring", func(t *testing.T) {
		restartWait = false
		daemonStatusFunc = func(daemoncontrol.Paths) (daemoncontrol.Status, error) {
			return daemoncontrol.Status{Live: true}, nil
		}
		ensured := false
		ensureDaemonStartedFunc = ensureStub(&ensured)
		var buf bytes.Buffer
		ensureDispatchAfterRestart(&buf)
		if ensured {
			t.Fatalf("did not expect a daemon ensure for a live daemon")
		}
		if buf.Len() != 0 {
			t.Fatalf("expected no output for a current live daemon, got %q", buf.String())
		}
	})

	t.Run("default live stale daemon hints without blocking", func(t *testing.T) {
		restartWait = false
		daemonStatusFunc = func(daemoncontrol.Paths) (daemoncontrol.Status, error) {
			return daemoncontrol.Status{Live: true, ActiveBinaryStale: true}, nil
		}
		ensured := false
		ensureDaemonStartedFunc = ensureStub(&ensured)
		var buf bytes.Buffer
		ensureDispatchAfterRestart(&buf)
		if ensured {
			t.Fatalf("did not expect a blocking daemon restart for a live stale daemon")
		}
		if !strings.Contains(buf.String(), "older binary") {
			t.Fatalf("expected a stale-daemon hint, got %q", buf.String())
		}
	})

	t.Run("default no live daemon starts one", func(t *testing.T) {
		restartWait = false
		daemonStatusFunc = func(daemoncontrol.Paths) (daemoncontrol.Status, error) {
			return daemoncontrol.Status{Live: false}, nil
		}
		ensured := false
		ensureDaemonStartedFunc = ensureStub(&ensured)
		var buf bytes.Buffer
		ensureDispatchAfterRestart(&buf)
		if !ensured {
			t.Fatalf("expected a daemon start when none is live")
		}
		if !strings.Contains(buf.String(), "Starting dispatch daemon") {
			t.Fatalf("expected a start message, got %q", buf.String())
		}
	})

	t.Run("wait ensures behind a visible line", func(t *testing.T) {
		restartWait = true
		statusProbed := false
		daemonStatusFunc = func(daemoncontrol.Paths) (daemoncontrol.Status, error) {
			statusProbed = true
			return daemoncontrol.Status{Live: true}, nil
		}
		ensured := false
		ensureDaemonStartedFunc = ensureStub(&ensured)
		var buf bytes.Buffer
		ensureDispatchAfterRestart(&buf)
		if !ensured {
			t.Fatalf("expected a daemon ensure with --wait")
		}
		if statusProbed {
			t.Fatalf("--wait should not consult the status probe")
		}
		if !strings.Contains(buf.String(), "Ensuring dispatch daemon is current") {
			t.Fatalf("expected a visible ensure line, got %q", buf.String())
		}
	})
}

func TestRestartSubmittedSourcePolicy(t *testing.T) {
	for _, refreshSource := range []bool{false, true} {
		t.Run(fmt.Sprintf("refresh-source=%t", refreshSource), func(t *testing.T) {
			database := db.SetupTestDB(t)
			resetRunGlobals(t)
			dir := t.TempDir()
			if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"old.txt", "new.txt"} {
				if err := os.WriteFile(filepath.Join(dir, "data", name), []byte(name), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			const oldInput = "local:data/old.txt"
			const newInput = "local:data/new.txt"
			const oldCommand = "uv run train.py"
			scriptPath := filepath.Join(dir, "train.py")
			oldScript := "# /// script\n# [tool.weft]\n# inputs = [\"" + oldInput + "\"]\n# ///\nprint('submitted')\n"
			if err := os.WriteFile(scriptPath, []byte(oldScript), 0o644); err != nil {
				t.Fatal(err)
			}
			source, _, err := pinRunSourceSnapshotFunc(context.Background(), database, dir, []string{oldInput}, []string{oldCommand})
			if err != nil {
				t.Fatal(err)
			}
			jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
				WorkingDir: dir, Command: oldCommand, Description: "source policy",
				Inputs: []string{oldInput}, Metadata: &db.JobMetadata{Source: source},
			})
			if err != nil {
				t.Fatal(err)
			}
			if err := db.RequeueFreshAttemptByID(database, jobID, ""); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordCompletionByID(database, jobID, 1, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			pinBefore, err := json.Marshal(source.Pin)
			if err != nil {
				t.Fatal(err)
			}
			newScript := "# /// script\n# [tool.weft]\n# inputs = [\"" + newInput + "\"]\n# uv-args = [\"--no-project\"]\n# ///\nprint('changed')\n"
			if err := os.WriteFile(scriptPath, []byte(newScript), 0o644); err != nil {
				t.Fatal(err)
			}
			if !refreshSource {
				if err := os.RemoveAll(dir); err != nil {
					t.Fatal(err)
				}
			}
			for _, name := range []string{"refresh-source", "from-scratch", "gpu-mem"} {
				flag := restartCmd.Flags().Lookup(name)
				if flag == nil {
					t.Fatalf("restart has no flag --%s", name)
				}
				value, changed := flag.Value.String(), flag.Changed
				t.Cleanup(func() {
					if err := flag.Value.Set(value); err != nil {
						t.Error(err)
					}
					flag.Changed = changed
				})
			}
			if err := restartCmd.Flags().Set("refresh-source", fmt.Sprint(refreshSource)); err != nil {
				t.Fatal(err)
			}
			if err := restartCmd.Flags().Set("from-scratch", "true"); err != nil {
				t.Fatal(err)
			}
			// An explicit resource override must work in both modes: retained
			// retries apply it against the submitted closure without a working
			// tree, refreshed retries apply it against the captured one.
			if err := restartCmd.Flags().Set("gpu-mem", "24"); err != nil {
				t.Fatal(err)
			}
			overrides, err := parseRestartOverrides(restartCmd)
			if err != nil {
				t.Fatal(err)
			}
			captureStdout(t, func() {
				if err := restartJob(database, jobID, overrides); err != nil {
					t.Fatalf("restartJob: %v", err)
				}
			})
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if job.ID != jobID || job.Status != db.StatusQueued {
				t.Fatalf("retry changed logical identity or failed to queue: %+v", job)
			}
			if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil {
				t.Fatalf("retry lost its submitted source closure: %+v", job.Metadata)
			}
			if !refreshSource {
				pinAfter, err := json.Marshal(job.Metadata.Source.Pin)
				if err != nil {
					t.Fatal(err)
				}
				if !bytes.Equal(pinAfter, pinBefore) || job.Command != oldCommand || !slices.Equal(job.Inputs, []string{oldInput}) {
					t.Fatalf("source-preserving retry changed closure, command or inputs: pin=%s command=%q inputs=%v", pinAfter, job.Command, job.Inputs)
				}
			} else {
				if job.Metadata.Source.Pin.Hash == source.Pin.Hash || !slices.Contains(job.Inputs, newInput) || job.Command != "uv run --no-project train.py" {
					t.Fatalf("explicit refresh did not capture the changed working tree: pin=%s command=%q inputs=%v", job.Metadata.Source.Pin.Hash, job.Command, job.Inputs)
				}
			}
			var attempts int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
				t.Fatal(err)
			}
			if attempts != 2 {
				t.Fatalf("same-job retry has %d attempts, want original plus retry", attempts)
			}
			if job.GPUMemGB == nil || *job.GPUMemGB != 26 {
				t.Fatalf("retry GPU override = %v, want 24 GB plus default headroom applied without live source", job.GPUMemGB)
			}
		})
	}
}

func TestRestartDefaultRefusesLegacyMutableSourceWithoutMutation(t *testing.T) {
	database := db.SetupTestDB(t)
	inventory.UseTestHosts(t)
	dir := t.TempDir()
	jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		Host: "host-alpha", WorkingDir: dir, Command: "python train.py", Description: "legacy source",
		Metadata: &db.JobMetadata{Source: &db.JobSourceMetadata{Hash: "legacy-mutable"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	markRetryInputsJobTerminal(t, database, jobID)
	if err := restartJob(database, jobID, restartOverrides{}); err == nil {
		t.Fatal("source-preserving retry accepted a legacy mutable source")
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusFailed || attempts != 1 || job.Metadata.Source.Pin != nil || job.Metadata.Source.Hash != "legacy-mutable" {
		t.Fatalf("refused retry changed the original attempt or source: job=%+v attempts=%d", job, attempts)
	}
}

func TestRestartUnresolvedJobCreatesFreshAttempt(t *testing.T) {
	restore := inventory.SetHosts([]inventory.HostSpec{{Name: "host-alpha"}})
	t.Cleanup(restore)

	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "true", "unknown outcome")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LatestRunID == nil {
		t.Fatal("running job has no attempt id")
	}
	previousAttemptID := *job.LatestRunID
	t0 := time.Unix(2_000_000, 0)
	if _, err := db.ObserveQueueWorkerAbsent(database, jobID, previousAttemptID, t0, 15*time.Minute, "worker absent"); err != nil {
		t.Fatal(err)
	}
	if becameUnresolved, err := db.ObserveQueueWorkerAbsent(database, jobID, previousAttemptID, t0.Add(15*time.Minute), 15*time.Minute, "worker absent"); err != nil {
		t.Fatal(err)
	} else if !becameUnresolved {
		t.Fatal("job did not become unresolved")
	}
	reconciliation := &db.JobReconciliationMetadata{StatusUnknownSince: time.Unix(2_000_000, 0).Unix()}
	submittedSource := staticSubmittedSourcePin(t, database)
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		Reconciliation: reconciliation,
		Source:         submittedSource,
	}); err != nil {
		t.Fatal(err)
	}

	captureStdout(t, func() {
		if err := restartJob(database, jobID, restartOverrides{}); err != nil {
			t.Fatalf("restartJob: %v", err)
		}
	})

	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusQueued {
		t.Fatalf("status = %q, want queued", job.Status)
	}
	if job.LatestRunID == nil || *job.LatestRunID == previousAttemptID {
		t.Fatalf("attempt id = %v, want a fresh attempt after %d", job.LatestRunID, previousAttemptID)
	}
	if job.Metadata != nil && job.Metadata.Reconciliation != nil {
		t.Fatalf("fresh attempt retained stale reconciliation metadata: %+v", job.Metadata.Reconciliation)
	}
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil || job.Metadata.Source.Pin.Hash != submittedSource.Pin.Hash {
		t.Fatalf("fresh attempt changed the submitted source pin: %+v", job.Metadata)
	}
}

func TestSetJobDiskMetadataPreservesReconciliation(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "true", "metadata preservation")
	if err != nil {
		t.Fatal(err)
	}
	reconciliation := &db.JobReconciliationMetadata{
		StatusUnknownSince: time.Unix(2_000_000, 0).Unix(),
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Reconciliation: reconciliation}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}

	if err := setJobDiskMetadata(database, job, nil); err != nil {
		t.Fatal(err)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Metadata == nil || job.Metadata.Reconciliation == nil || job.Metadata.Reconciliation.StatusUnknownSince != reconciliation.StatusUnknownSince {
		t.Fatalf("reconciliation metadata = %+v, want %+v", job.Metadata, reconciliation)
	}
}

func TestRestartSourcePinFailureDoesNotMutateJob(t *testing.T) {
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(`# /// script
#
# [tool.weft]
# inputs = ["hf:new-model"]
# ///
print("train")
`), 0o644); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "", dir, "uv run train.py", "retry")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobInputs(database, jobID, []string{"hf:old-model"}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{Source: &db.JobSourceMetadata{
		Pin: &db.JobSourcePinMetadata{Hash: "stale"},
	}}); err != nil {
		t.Fatal(err)
	}
	var attemptsBefore int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attemptsBefore); err != nil {
		t.Fatal(err)
	}

	originalPinSource := pinRunSourceSnapshotFunc
	originalFromScratch := restartFromScratch
	t.Cleanup(func() {
		pinRunSourceSnapshotFunc = originalPinSource
		restartFromScratch = originalFromScratch
	})
	pinRunSourceSnapshotFunc = func(_ context.Context, _ *sql.DB, _ string, _ []string, _ []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
		return nil, nil, fmt.Errorf("injected source pin failure")
	}
	restartFromScratch = true

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err == nil {
		t.Fatal("source capture failure was accepted")
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := strings.Join(job.Inputs, ","), "hf:old-model"; got != want {
		t.Fatalf("persisted inputs = %q after failed restart, want %q", got, want)
	}
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil || job.Metadata.Source.Pin.Hash != "stale" {
		t.Fatalf("source metadata = %+v after failed restart, want stale pin unchanged", job.Metadata)
	}
	var attemptsAfter int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attemptsAfter); err != nil {
		t.Fatal(err)
	}
	if attemptsAfter != attemptsBefore {
		t.Fatalf("attempts = %d after failed restart, want %d", attemptsAfter, attemptsBefore)
	}
}

func TestRestartJobRejectsSkyPilotWithoutMutation(t *testing.T) {
	database := db.SetupTestDB(t)
	binding, _, err := db.UpsertExternalJobFromObservation(database, db.ExternalJobObservation{
		Executor: db.ExternalExecutorSkyPilot, ExternalJobID: "42", ExternalTaskID: "task-a",
		RawStatus: "SUCCEEDED", NormalizedStatus: db.StatusCompleted, Command: "python train.py",
	})
	if err != nil {
		t.Fatalf("create external job: %v", err)
	}
	var attemptsBefore int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, binding.JobID).Scan(&attemptsBefore); err != nil {
		t.Fatalf("count attempts before: %v", err)
	}
	err = restartJob(database, binding.JobID, restartOverrides{})
	if err == nil || !strings.Contains(err.Error(), "cannot be restarted") {
		t.Fatalf("restartJob error = %v, want external-job refusal", err)
	}
	job, err := db.GetJobByID(database, binding.JobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	var attemptsAfter int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, binding.JobID).Scan(&attemptsAfter); err != nil {
		t.Fatalf("count attempts after: %v", err)
	}
	afterBinding, err := db.GetExternalJobBindingByJobID(database, binding.JobID)
	if err != nil {
		t.Fatalf("get binding: %v", err)
	}
	if job.Status != db.StatusCompleted || attemptsAfter != attemptsBefore || afterBinding == nil || afterBinding.ExternalTaskID != "task-a" {
		t.Fatalf("restart mutated external job: status=%q attempts=%d/%d binding=%+v", job.Status, attemptsAfter, attemptsBefore, afterBinding)
	}
}

func TestRestartCommandAliases(t *testing.T) {
	cmd, _, err := rootCmd.Find([]string{"retry"})
	if err != nil {
		t.Fatalf("find top-level retry: %v", err)
	}
	if cmd != restartCmd {
		t.Fatalf("top-level retry resolved to %q, want restart command", cmd.Name())
	}

	cmd, _, err = jobCmd.Find([]string{"retry"})
	if err != nil {
		t.Fatalf("find job retry: %v", err)
	}
	if cmd != jobRestartCmd {
		t.Fatalf("job retry resolved to %q, want job restart command", cmd.Name())
	}
}

func TestRestartCloudJob_RefreshesProjectMetadata(t *testing.T) {
	// Refreshing project/script metadata is an explicit opt-in now: the working
	// tree is only read for a retry that asks for --refresh-source.
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	cfg := "inputs = [\"hf:config-model\"]\n\n[outputs]\ndirs = [\"results/\"]\n"
	if err := os.WriteFile(filepath.Join(workDir, ".weft.toml"), []byte(cfg), 0o644); err != nil {
		t.Fatalf("write project config: %v", err)
	}
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte("print('train')\n"), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "cloud retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "H200",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set cloud instance id: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusFailed, jobID); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatalf("restartJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if len(job.Inputs) != 1 || job.Inputs[0] != "hf:config-model" {
		t.Fatalf("job inputs = %v, want [hf:config-model]", job.Inputs)
	}
	if len(job.OutputDirs) != 1 || job.OutputDirs[0] != "results/" {
		t.Fatalf("job output dirs = %v, want [results/]", job.OutputDirs)
	}
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil || job.Metadata.Source.Pin.Hash == "" {
		t.Fatalf("explicit refresh did not capture an immutable source closure: %+v", job.Metadata)
	}
	if job.LaunchID != nil {
		t.Fatalf("cloud instance id = %v, want nil", job.LaunchID)
	}
}

func TestRestartJob_RemovesProcessedTag(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "processed-retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	// Mark as cloud job so restart uses the ResetJobToUnplaced path (no SSH needed)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "H200",
	})
	if err != nil {
		t.Fatalf("create cloud instance: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set cloud instance id: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusFailed, jobID); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	if err := db.AddJobTag(database, jobID, db.ProcessedTag); err != nil {
		t.Fatalf("add processed tag: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.HasTag(db.ProcessedTag) {
		t.Fatalf("job still has processed tag after restart")
	}
	if job.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("status after restart = %q, want queued", job.EffectiveStatus())
	}
}

func TestResolveRestartTargetJobIDs_RequiresSelector(t *testing.T) {
	database := db.SetupTestDB(t)
	prev := restartUnplaced
	restartUnplaced = false
	t.Cleanup(func() { restartUnplaced = prev })

	_, err := resolveRestartTargetJobIDs(database, nil)
	if err == nil {
		t.Fatal("expected selector error")
	}
	if !strings.Contains(err.Error(), "use --unplaced") {
		t.Fatalf("error = %q, want mention of --unplaced", err.Error())
	}
}

func TestResolveRestartTargetJobIDs_UnplacedSelectsQueuedUnplacedJobs(t *testing.T) {
	database := db.SetupTestDB(t)
	queuedID, err := db.RecordQueued(database, "", t.TempDir(), "python queued.py", "queued")
	if err != nil {
		t.Fatalf("record queued: %v", err)
	}
	placedID, err := db.RecordQueued(database, "cool30", t.TempDir(), "python placed.py", "placed")
	if err != nil {
		t.Fatalf("record placed: %v", err)
	}

	prev := restartUnplaced
	restartUnplaced = true
	t.Cleanup(func() { restartUnplaced = prev })

	jobIDs, err := resolveRestartTargetJobIDs(database, nil)
	if err != nil {
		t.Fatalf("resolveRestartTargetJobIDs: %v", err)
	}
	slices.Sort(jobIDs)
	want := []int64{queuedID}
	if !slices.Equal(jobIDs, want) {
		t.Fatalf("jobIDs = %v, want %v (placed=%d excluded)", jobIDs, want, placedID)
	}
}

func TestResolveRestartTargetJobIDs_UnplacedRejectsExplicitIDs(t *testing.T) {
	database := db.SetupTestDB(t)
	prev := restartUnplaced
	restartUnplaced = true
	t.Cleanup(func() { restartUnplaced = prev })

	_, err := resolveRestartTargetJobIDs(database, []string{"wj1"})
	if err == nil {
		t.Fatal("expected argument conflict error")
	}
	if !strings.Contains(err.Error(), "cannot combine job IDs with --unplaced") {
		t.Fatalf("error = %q", err.Error())
	}
}

func TestRestartQueuedJob_NoChanges_ResumesRunawayBreakerFromProjectScope(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	project := "retry-scope"
	if err := db.SetJobProject(database, jobID, project); err != nil {
		t.Fatalf("set project: %v", err)
	}

	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayTripped,
		CampaignID: 77,
		Detail:     "project=retry-scope; no-progress runaway: chain=3 orphaned=8 spend=$5.00 window=24h",
	}); err != nil {
		t.Fatalf("insert runaway tripped event: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}

	events, err := db.ListLifecycleEvents(context.Background(), database, db.LifecycleEventFilter{
		Kind:       db.EventRelaunchRunawayResumed,
		CampaignID: 77,
	})
	if err != nil {
		t.Fatalf("list lifecycle events: %v", err)
	}
	found := false
	for _, event := range events {
		if strings.Contains(event.Detail, "project=retry-scope;") {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected relaunch runaway resumed event for campaign 77 project %q", project)
	}
}

func TestRestartQueuedJob_NoChanges_ResumesRunawayBreakerFromAllScopeBlocked(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	if err := db.SetJobProject(database, jobID, "role-encoding-injection"); err != nil {
		t.Fatalf("set project: %v", err)
	}

	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		EventKind:  db.EventRelaunchRunawayBlocked,
		CampaignID: 225,
		Detail:     "project=<all>; runaway breaker tripped for scope; manual resume required",
	}); err != nil {
		t.Fatalf("insert runaway blocked event: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}

	events, err := db.ListLifecycleEvents(context.Background(), database, db.LifecycleEventFilter{
		Kind:       db.EventRelaunchRunawayResumed,
		CampaignID: 225,
	})
	if err != nil {
		t.Fatalf("list lifecycle events: %v", err)
	}
	found := false
	for _, event := range events {
		if strings.Contains(event.Detail, "project=<all>;") {
			found = true
			break
		}
	}
	if !found {
		t.Fatal("expected relaunch runaway resumed event for <all> project scope")
	}
}

func TestRestartQueuedEndedLaunchJob_CreatesFreshAttemptAndRefreshesMetadata(t *testing.T) {
	// The command rewrite and GPU reservation come from re-reading the script,
	// so this is an explicit --refresh-source retry.
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# gpu-mem = 24
# uv-args = ["--system"]
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}

	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry reset")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "H200",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	attemptID, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusCanceled)
	if err != nil {
		t.Fatalf("create attempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET end_time = ?, status = ?, cloud_outcome = ?, pending_status = NULL, pending_at = NULL WHERE id = ?`,
		1_700_000_000, db.StatusCanceled, "canceled", attemptID); err != nil {
		t.Fatalf("mark attempt ended: %v", err)
	}
	oldMem := 8
	if err := db.SetJobGPUMemGB(database, jobID, &oldMem); err != nil {
		t.Fatalf("set initial gpu mem: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatalf("restartJob queued-ended failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 26 {
		t.Fatalf("GPUMemGB = %v, want 26 (24 + headroom)", job.GPUMemGB)
	}
	if job.Command != "uv run --system train.py" {
		t.Fatalf("Command = %q, want %q", job.Command, "uv run --system train.py")
	}

	var latestAttemptNumber int
	var latestHost string
	var latestLaunchID any
	var latestStatus string
	var latestEndTime any
	var latestPendingStatus any
	err = database.QueryRow(`
		SELECT attempt_number, host, launch_id, status, end_time, pending_status
		FROM job_attempts
		WHERE job_id = ?
		ORDER BY attempt_number DESC
		LIMIT 1`, jobID).Scan(&latestAttemptNumber, &latestHost, &latestLaunchID, &latestStatus, &latestEndTime, &latestPendingStatus)
	if err != nil {
		t.Fatalf("query latest attempt: %v", err)
	}
	if latestAttemptNumber != 2 {
		t.Fatalf("latest attempt number = %d, want 2", latestAttemptNumber)
	}
	if latestHost != "" {
		t.Fatalf("latest host = %q, want empty for unplaced retry", latestHost)
	}
	if latestLaunchID != nil {
		t.Fatalf("latest launch_id = %v, want nil", latestLaunchID)
	}
	if latestStatus != db.StatusQueued {
		t.Fatalf("latest status = %q, want queued", latestStatus)
	}
	if latestEndTime != nil {
		t.Fatalf("latest end_time = %v, want nil", latestEndTime)
	}
	if latestPendingStatus != db.StatusQueued {
		t.Fatalf("latest pending_status = %v, want queued", latestPendingStatus)
	}

	var priorOutcome string
	if err := database.QueryRow(`SELECT COALESCE(cloud_outcome, '') FROM job_attempts WHERE job_id = ? AND attempt_number = 1`, jobID).
		Scan(&priorOutcome); err != nil {
		t.Fatalf("query prior cloud_outcome: %v", err)
	}
	if priorOutcome != db.AttemptOutcomeSuperseded {
		t.Fatalf("prior cloud_outcome = %q, want %q", priorOutcome, db.AttemptOutcomeSuperseded)
	}
}

func TestRestartQueuedWithCloudHistory_CreatesFreshAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "queued retry reset")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)

	// Historical cloud attempt (not superseded yet): this should trigger fresh retry behavior.
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "H200",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	attempt1, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusCanceled)
	if err != nil {
		t.Fatalf("create cloud attempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ?, end_time = ?, status = ?, cloud_outcome = ? WHERE id = ?`,
		1_699_999_000, 1_700_000_000, db.StatusCanceled, db.AttemptOutcomeOrphaned, attempt1); err != nil {
		t.Fatalf("close cloud attempt: %v", err)
	}

	// Current queued open attempt (typical state after a previous retry/no-op path).
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatalf("create open queued attempt: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob queued-with-cloud-history failed: %v", err)
	}

	var latestAttemptNumber int
	var latestStatus string
	var latestEndTime any
	err = database.QueryRow(`
		SELECT attempt_number, status, end_time
		FROM job_attempts
		WHERE job_id = ?
		ORDER BY attempt_number DESC
		LIMIT 1`, jobID).Scan(&latestAttemptNumber, &latestStatus, &latestEndTime)
	if err != nil {
		t.Fatalf("query latest attempt: %v", err)
	}
	if latestAttemptNumber != 3 {
		t.Fatalf("latest attempt number = %d, want 3", latestAttemptNumber)
	}
	if latestStatus != db.StatusQueued {
		t.Fatalf("latest status = %q, want queued", latestStatus)
	}
	if latestEndTime != nil {
		t.Fatalf("latest end_time = %v, want nil", latestEndTime)
	}

	var priorOutcome string
	if err := database.QueryRow(`SELECT COALESCE(cloud_outcome, '') FROM job_attempts WHERE job_id = ? AND attempt_number = 1`, jobID).
		Scan(&priorOutcome); err != nil {
		t.Fatalf("query prior cloud_outcome: %v", err)
	}
	if priorOutcome != db.AttemptOutcomeSuperseded {
		t.Fatalf("prior cloud_outcome = %q, want %q", priorOutcome, db.AttemptOutcomeSuperseded)
	}
}

func TestRestartQueuedWithCloudHistoryRollsBackMetadataOnFreshAttemptFailure(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "queued retry reset")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	initialReasons := []string{"planner: previous blocker"}
	if err := db.SetJobPlacementReasons(database, jobID, initialReasons); err != nil {
		t.Fatalf("set placement reasons: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)

	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "H200",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	attempt1, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusCanceled)
	if err != nil {
		t.Fatalf("create cloud attempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ?, end_time = ?, status = ?, cloud_outcome = ? WHERE id = ?`,
		1_699_999_000, 1_700_000_000, db.StatusCanceled, db.AttemptOutcomeOrphaned, attempt1); err != nil {
		t.Fatalf("close cloud attempt: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatalf("create open queued attempt: %v", err)
	}
	if _, err := database.Exec(`
		CREATE TRIGGER fail_retry_attempt
		BEFORE INSERT ON job_attempts
		WHEN NEW.job_id = ` + fmt.Sprint(jobID) + ` AND NEW.attempt_number > 2
		BEGIN
			SELECT RAISE(FAIL, 'forced retry insert failure');
		END`); err != nil {
		t.Fatalf("create trigger: %v", err)
	}

	err = restartJob(database, jobID, restartOverrides{GPUClass: "a100", HasAny: true})
	if err == nil {
		t.Fatal("restartJob succeeded, want forced trigger failure")
	}
	if !strings.Contains(err.Error(), "forced retry insert failure") {
		t.Fatalf("error = %v, want forced trigger failure", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUClass != "" {
		t.Fatalf("GPUClass = %q, want rollback to empty", job.GPUClass)
	}
	if job.CLIResourceOverrides != nil {
		t.Fatalf("CLIResourceOverrides = %+v, want nil after rollback", job.CLIResourceOverrides)
	}
	if !slices.Equal(job.PlacementReasons, initialReasons) {
		t.Fatalf("PlacementReasons = %v, want %v", job.PlacementReasons, initialReasons)
	}

	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempt count = %d, want original two attempts", attempts)
	}
}

func TestRestartQueuedExplicitHostWithStaleRentalTagKeepsHost(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "studio", t.TempDir(), "python train.py", "queued retry reset")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.AddJobTag(database, jobID, db.TagRental); err != nil {
		t.Fatalf("add stale rental tag: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "H200",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusCanceled); err != nil {
		t.Fatalf("create historical cloud attempt: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "studio", nil, db.StatusQueued); err != nil {
		t.Fatalf("restore queued host attempt: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.TargetKind() != db.JobTargetInventoryHost {
		t.Fatalf("target kind = %q, want %q", job.TargetKind(), db.JobTargetInventoryHost)
	}
	if job.Host != "studio" {
		t.Fatalf("host = %q, want studio", job.Host)
	}
	if job.LaunchID != nil {
		t.Fatalf("launch_id = %v, want nil", job.LaunchID)
	}
	if job.PendingStatus == nil || *job.PendingStatus != db.StatusQueued {
		t.Fatalf("pending_status = %v, want queued", job.PendingStatus)
	}
}

func TestRestartLiveRentalJobKeepsLaunchTarget(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "live rental retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "H200",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("set launch: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ?, cloud_outcome = ? WHERE job_id = ? AND end_time IS NULL`,
		db.StatusFailed, int64(1000), db.AttemptOutcomeFailed, jobID,
	); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.TargetKind() != db.JobTargetRentalInstance {
		t.Fatalf("target kind = %q, want %q", job.TargetKind(), db.JobTargetRentalInstance)
	}
	if job.LaunchID == nil || *job.LaunchID != launchID {
		t.Fatalf("launch_id = %v, want %d", job.LaunchID, launchID)
	}
	if job.PendingStatus == nil || *job.PendingStatus != db.StatusQueued {
		t.Fatalf("pending_status = %v, want queued", job.PendingStatus)
	}
}

func TestResolveRetryTargetRejectsIncompatibleLiveRental(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "incompatible rental retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "A100",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("set launch: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ?, cloud_outcome = ?, failure_reason = ? WHERE job_id = ? AND end_time IS NULL`,
		db.StatusFailed, int64(1000), db.AttemptOutcomeFailed, db.FailureReasonCUDADriverTooOld, jobID,
	); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}

	host, gotLaunchID, err := resolveRetryTarget(database, job)
	if err != nil {
		t.Fatalf("resolveRetryTarget: %v", err)
	}
	if host != "" || gotLaunchID != nil {
		t.Fatalf("target = host %q launch %v, want unplaced", host, gotLaunchID)
	}
	job.FailureReason = db.FailureReasonTorchPreflightPlacementDefect
	host, gotLaunchID, err = resolveRetryTarget(database, job)
	if err != nil {
		t.Fatal(err)
	}
	if host != "" || gotLaunchID != nil {
		t.Fatalf("placement-defect restart reused incompatible target: host %q launch %v", host, gotLaunchID)
	}
}

func TestRestartLiveRentalJobWithStoredPlacementHostKeepsHost(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "studio", t.TempDir(), "python train.py", "live rental retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusRunning,
		Provider: "vastai",
		GPUSpec:  "H200",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("set launch: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = ?, cloud_outcome = ? WHERE job_id = ? AND end_time IS NULL`,
		db.StatusFailed, int64(1000), db.AttemptOutcomeFailed, jobID,
	); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.TargetKind() != db.JobTargetInventoryHost {
		t.Fatalf("target kind = %q, want %q", job.TargetKind(), db.JobTargetInventoryHost)
	}
	if job.Host != "studio" {
		t.Fatalf("host = %q, want studio", job.Host)
	}
	if job.LaunchID != nil {
		t.Fatalf("launch_id = %v, want nil", job.LaunchID)
	}
	if job.PendingStatus == nil || *job.PendingStatus != db.StatusQueued {
		t.Fatalf("pending_status = %v, want queued", job.PendingStatus)
	}
}

func TestRestartUnplacedAttemptPreservesStoredHost(t *testing.T) {
	restoreHosts := inventory.SetHosts([]inventory.HostSpec{{Name: "host-alpha"}})
	t.Cleanup(restoreHosts)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", t.TempDir(), "echo repaired", "retry lost host")
	if err != nil {
		t.Fatal(err)
	}
	// Reproduce the state left by the old edit --retry path: durable host
	// intent survives, but the canceled latest attempt has no target.
	if _, err := database.Exec(`UPDATE job_attempts SET host = '', status = ?, end_time = 1234 WHERE job_id = ?`, db.StatusCanceled, jobID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, db.StatusCanceled, jobID); err != nil {
		t.Fatal(err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Status != db.StatusQueued || job.Host != "host-alpha" || job.TargetKind() != db.JobTargetInventoryHost || job.LaunchID != nil {
		t.Fatalf("retry = status %q host %q target %s launch %v, want queued on stored inventory host", job.Status, job.Host, job.TargetKind(), job.LaunchID)
	}
}

func TestRestartJobRejectsDeterministicPinnedHostGateMismatch(t *testing.T) {
	restore := inventory.SetHosts([]inventory.HostSpec{
		{
			Name: "cool30",
			GPUs: []inventory.GPUSpec{
				{Name: "NVIDIA GeForce RTX 2080 Ti", Class: "rtx2080ti", Memory: "11GB", Indices: []int{0}},
			},
		},
	})
	t.Cleanup(restore)

	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "cool30", t.TempDir(), "python train.py", "retry mismatch")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobGPUClass(database, jobID, "ampere+"); err != nil {
		t.Fatalf("set gpu class: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusFailed, jobID); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	err = restartJob(database, jobID, restartOverrides{})
	if err == nil {
		t.Fatal("expected restart to be rejected")
	}
	if got, want := err.Error(), "gpu gate: no GPU matching class ampere+"; got != want {
		t.Fatalf("error = %q, want %q", got, want)
	}
}

func TestRestartJobRejectsMalformedNeeds(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python consume.py", "consumer")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobNeeds(database, jobID, []string{"output/nsweep_reps.tar:wj0"}); err != nil {
		t.Fatalf("seed malformed needs: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, end_time = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusFailed, time.Now().Unix(), jobID); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	if _, err := database.Exec(`UPDATE jobs SET requested_status = ? WHERE id = ?`, db.StatusFailed, jobID); err != nil {
		t.Fatalf("set failed request: %v", err)
	}

	err = restartJob(database, jobID, restartOverrides{})
	if err == nil {
		t.Fatal("expected malformed needs to be rejected")
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if job.Status != db.StatusFailed {
		t.Fatalf("invalid needs changed failed job status to %q", job.Status)
	}
}

func TestParseRestartOverrides_ParsesGPUAndMem(t *testing.T) {
	restartGPU = "nvidia>=24GB"
	restartGPUClass = ""
	restartGPUMem = 0
	restartGPUMemStrict = false

	cmd := &cobra.Command{Use: "retry"}
	addRestartFlags(cmd)
	if err := cmd.Flags().Set("gpu", "nvidia>=24GB"); err != nil {
		t.Fatalf("set gpu flag: %v", err)
	}

	overrides, err := parseRestartOverrides(cmd)
	if err != nil {
		t.Fatalf("parseRestartOverrides: %v", err)
	}
	if overrides.GPUClass != "nvidia" {
		t.Fatalf("GPUClass = %q, want nvidia", overrides.GPUClass)
	}
	if overrides.GPUMemGB == nil || *overrides.GPUMemGB != 24 {
		t.Fatalf("GPUMemGB = %v, want 24", overrides.GPUMemGB)
	}
	if !overrides.GPUMemHardwareFloor {
		t.Fatalf("GPUMemHardwareFloor = false, want true")
	}
}

func TestParseRestartOverrides_FloatableGPUMemHardwareFloor(t *testing.T) {
	restartGPU = ""
	restartGPUClass = "nvidia"
	restartGPUMem = 24
	restartGPUMemStrict = false

	cmd := &cobra.Command{Use: "retry"}
	addRestartFlags(cmd)
	if err := cmd.Flags().Set("gpu-class", "nvidia"); err != nil {
		t.Fatalf("set gpu-class flag: %v", err)
	}
	if err := cmd.Flags().Set("gpu-mem", "24"); err != nil {
		t.Fatalf("set gpu-mem flag: %v", err)
	}

	overrides, err := parseRestartOverrides(cmd)
	if err != nil {
		t.Fatalf("parseRestartOverrides: %v", err)
	}
	if overrides.GPUMemGB == nil || *overrides.GPUMemGB != 24 {
		t.Fatalf("GPUMemGB = %v, want 24 (hardware floor)", overrides.GPUMemGB)
	}
	if !overrides.GPUMemHardwareFloor {
		t.Fatalf("GPUMemHardwareFloor = false, want true")
	}
}

func TestParseRestartOverrides_StrictKeepsExactMem(t *testing.T) {
	restartGPU = "nvidia>=24GB"
	restartGPUClass = ""
	restartGPUMem = 0
	restartGPUMemStrict = true

	cmd := &cobra.Command{Use: "retry"}
	addRestartFlags(cmd)
	if err := cmd.Flags().Set("gpu", "nvidia>=24GB"); err != nil {
		t.Fatalf("set gpu flag: %v", err)
	}
	if err := cmd.Flags().Set("gpu-mem-strict", "true"); err != nil {
		t.Fatalf("set gpu-mem-strict flag: %v", err)
	}

	overrides, err := parseRestartOverrides(cmd)
	if err != nil {
		t.Fatalf("parseRestartOverrides: %v", err)
	}
	if !overrides.GPUMemStrict {
		t.Fatalf("GPUMemStrict = false, want true")
	}
	if overrides.GPUMemGB == nil || *overrides.GPUMemGB != 24 {
		t.Fatalf("GPUMemGB = %v, want 24", overrides.GPUMemGB)
	}
}

func TestParseRestartOverrides_MinSurvivalZero(t *testing.T) {
	restartGPU = ""
	restartGPUClass = ""
	restartGPUMem = 0

	cmd := &cobra.Command{Use: "retry"}
	addRestartFlags(cmd)
	if err := cmd.Flags().Set("min-survival", "0"); err != nil {
		t.Fatalf("set min-survival flag: %v", err)
	}

	overrides, err := parseRestartOverrides(cmd)
	if err != nil {
		t.Fatalf("parseRestartOverrides: %v", err)
	}
	if !overrides.HasMinSurvival {
		t.Fatalf("HasMinSurvival = false, want true")
	}
	if overrides.MinSurvival != 0 {
		t.Fatalf("MinSurvival = %v, want 0", overrides.MinSurvival)
	}
	if !overrides.HasAny {
		t.Fatalf("HasAny = false, want true")
	}
}

func TestParseRestartOverrides_RejectsInvalidMinSurvival(t *testing.T) {
	cmd := &cobra.Command{Use: "retry"}
	addRestartFlags(cmd)
	if err := cmd.Flags().Set("min-survival", "1.5"); err != nil {
		t.Fatalf("set min-survival flag: %v", err)
	}

	_, err := parseRestartOverrides(cmd)
	if err == nil {
		t.Fatal("parseRestartOverrides succeeded, want error")
	}
}
func TestParseRestartOverridesHostMemZeroAndNegative(t *testing.T) {
	cmd := &cobra.Command{Use: "retry"}
	addRestartFlags(cmd)
	if err := cmd.Flags().Set("host-mem", "0"); err != nil {
		t.Fatal(err)
	}
	overrides, err := parseRestartOverrides(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if !overrides.HasHostMem || overrides.HostMemGB == nil || *overrides.HostMemGB != 0 {
		t.Fatalf("zero host-mem override = %+v", overrides)
	}

	cmd = &cobra.Command{Use: "retry"}
	addRestartFlags(cmd)
	if err := cmd.Flags().Set("host-mem", "-1"); err != nil {
		t.Fatal(err)
	}
	if _, err := parseRestartOverrides(cmd); err == nil || !strings.Contains(err.Error(), "--host-mem") {
		t.Fatalf("negative host-mem error = %v, want --host-mem validation", err)
	}
}

func TestApplyRestartHostMemPreservesWorkloadRAM(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "retry RAM")
	if err != nil {
		t.Fatal(err)
	}
	cpuMem, originalHostMem := 20, 32
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{
		CPUMemGB:  &cpuMem,
		HostMemGB: &originalHostMem,
	}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	nextHostMem := 40
	if _, err := applyRestartOverrides(database, job, restartOverrides{
		HasAny:     true,
		HasHostMem: true,
		HostMemGB:  &nextHostMem,
	}); err != nil {
		t.Fatal(err)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if got := job.RequestedCPUWorkloadMemGB(); got != 20+db.CPUMemHeadroomGB {
		t.Fatalf("workload RAM after retry override = %d, want %d", got, 20+db.CPUMemHeadroomGB)
	}
	if got := job.RequestedHostMemGB(); got != 40 {
		t.Fatalf("host capacity after retry override = %d, want 40", got)
	}
	if got := job.RequestedCPUMemGB(); got != 40 {
		t.Fatalf("combined placement floor after retry = %d, want 40", got)
	}
}

func TestRestartHostMemConstraintsUseProspectiveCapacity(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("# /// script\n# [tool.weft]\n# host-mem = 64\n# ///\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cpuMem, hostMem := 20, 64
	job := &db.Job{
		WorkingDir:           dir,
		Command:              "uv run train.py",
		CLIResourceOverrides: &db.CLIResourceOverrides{CPUMemGB: &cpuMem, HostMemGB: &hostMem},
	}
	for _, capacity := range []int{32, 0} {
		got := restartPlacementConstraints(job, restartOverrides{HasHostMem: true, HostMemGB: &capacity}).CPUMemGB
		want := max(capacity, 22)
		if got != want {
			t.Fatalf("prospective host-mem %d: floor = %d, want %d", capacity, got, want)
		}
	}
	if job.RequestedHostMemGB() != 64 {
		t.Fatal("prospective validation mutated the stored capacity")
	}
}

func TestRestartQueuedJob_UpdatesGPUOverrides(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobPlacementReasons(database, jobID, []string{"planner: no offers from providers for gpu=A100 vram>=82GB"}); err != nil {
		t.Fatalf("set placement reasons: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	overrides := restartOverrides{
		GPUClass:  "nvidia",
		GPUMemGB:  intPtrRestart(24),
		HasAny:    true,
		HasGPUMem: true,
	}

	if err := restartJob(database, jobID, overrides); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if !strings.EqualFold(job.GPUClass, "nvidia") {
		t.Fatalf("GPUClass = %q, want nvidia", job.GPUClass)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 24 {
		t.Fatalf("GPUMemGB = %v, want 24", job.GPUMemGB)
	}
	if len(job.PlacementReasons) != 0 {
		t.Fatalf("PlacementReasons = %v, want cleared", job.PlacementReasons)
	}
}

func TestRestartQueuedJob_ReappliesScriptGPUMetadata(t *testing.T) {
	// Script GPU metadata is only re-read by an explicit --refresh-source
	// retry; a default retry retains the submitted reservation.
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# gpu = "ampere+"
# gpu-mem = 24
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	oldMem := 8
	if err := db.SetJobGPUMemGB(database, jobID, &oldMem); err != nil {
		t.Fatalf("set gpu mem: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUClass != "ampere+" {
		t.Fatalf("GPUClass = %q, want ampere+", job.GPUClass)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 24 {
		t.Fatalf("GPUMemGB = %v, want 24 (hardware floor)", job.GPUMemGB)
	}
}

func TestRestartQueuedJob_OverrideBeatsScriptMetadata(t *testing.T) {
	// Precedence (override over script) is a refresh-time merge, so this is an
	// explicit --refresh-source retry.
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# gpu-mem = 24
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	overrides := restartOverrides{
		GPUMemGB:      intPtrRestart(32),
		HasAny:        true,
		HasGPUMem:     true,
		RefreshSource: true,
	}

	if err := restartJob(database, jobID, overrides); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 32 {
		t.Fatalf("GPUMemGB = %v, want 34 (32 + headroom)", job.GPUMemGB)
	}
}

func TestRestartQueuedJob_StrictKeepsExactGPUMem(t *testing.T) {
	// gpu-mem-strict resolution against script metadata happens on an explicit
	// --refresh-source retry.
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# gpu-mem = 24
# gpu-mem-strict = true
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 24 {
		t.Fatalf("GPUMemGB = %v, want 24", job.GPUMemGB)
	}
}

func TestRestartUnplacedRentalJob_ResetsToQueued(t *testing.T) {
	database := db.SetupTestDB(t)

	// Create a rental job, assign it to an instance, then clear the instance
	// (simulating instance termination). Retry should reset to unplaced.
	jobID, err := db.RecordQueuedWithGPU(database, "", t.TempDir(), "python train.py", "orphan-retry", "nvidia")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.AddJobTag(database, jobID, db.TagRental); err != nil {
		t.Fatalf("add rental tag: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	instanceID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "RTX_4090",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, instanceID); err != nil {
		t.Fatalf("set launch: %v", err)
	}
	// Mark the attempt as failed
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, end_time = ? WHERE job_id = ? AND end_time IS NULL`,
		db.StatusFailed, 1000, jobID); err != nil {
		t.Fatalf("mark failed: %v", err)
	}
	// Clear the launch (simulates instance termination cleanup)
	if _, err := database.Exec(`UPDATE job_attempts SET launch_id = NULL WHERE job_id = ?`, jobID); err != nil {
		t.Fatalf("clear launch: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("status = %q, want %q", job.EffectiveStatus(), db.StatusQueued)
	}
	if job.Host != "" {
		t.Fatalf("host = %q, want empty", job.Host)
	}
	if job.LaunchID != nil {
		t.Fatalf("launch_id = %v, want nil", job.LaunchID)
	}
}

func TestRestartUnplacedFailedJobWithoutRentalTag_ResetsToQueued(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "orphan-retry-untagged")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, end_time = ? WHERE job_id = ? AND end_time IS NULL`,
		db.StatusFailed, 1000, jobID); err != nil {
		t.Fatalf("mark failed: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("status = %q, want %q", job.EffectiveStatus(), db.StatusQueued)
	}
	if job.Host != "" {
		t.Fatalf("host = %q, want empty", job.Host)
	}
}

func intPtrRestart(v int) *int {
	return &v
}

// TestRestartQueuedJob_ClearsGPUMemWhenScriptDropsIt regression-tests the bug
// where a job with gpu_mem inherited from the script's PEP 723 block would
// keep its stale value on retry after the script author removed the gpu-mem
// line. Re-reading the script is an explicit --refresh-source decision now;
// the default retry would have retained the submitted reservation untouched.
func TestRestartQueuedJob_ClearsGPUMemWhenScriptDropsIt(t *testing.T) {
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	// Script still has a [tool.weft] block (tags) so meta != nil, but no
	// longer declares gpu-mem.
	script := `# /// script
# [tool.weft]
# tags = ["benchmark-isolation"]
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	stale := 82
	if err := db.SetJobGPUMemGB(database, jobID, &stale); err != nil {
		t.Fatalf("set stale gpu mem: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUMemGB != nil {
		t.Fatalf("GPUMemGB = %v, want nil (script no longer declares gpu-mem)", *job.GPUMemGB)
	}
}

// TestRestartQueuedJob_PreservesStoredCLIOverride verifies that when the user
// submitted a job with an explicit --gpu-mem CLI flag, the recorded effective
// reservation survives a default (retained) retry: the submitted closure is
// kept as-is and the stored CLI intent is not re-merged against whatever the
// working tree now says.
func TestRestartQueuedJob_PreservesStoredCLIOverride(t *testing.T) {
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	// Script no longer declares gpu-mem.
	script := `# /// script
# [tool.weft]
# tags = ["benchmark-isolation"]
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	// The user originally passed --gpu-mem=40 on the CLI; post-headroom the
	// effective value was 42. Record both.
	eff := 42
	if err := db.SetJobGPUMemGB(database, jobID, &eff); err != nil {
		t.Fatalf("set gpu mem: %v", err)
	}
	raw := 40
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{
		GPUMemGB: &raw,
	}); err != nil {
		t.Fatalf("set cli overrides: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 42 {
		t.Fatalf("GPUMemGB = %v, want 42 (CLI override replayed)", job.GPUMemGB)
	}
}

// TestRestartQueuedJob_ReplaysCLIOverrideWithChangedScript verifies the
// refresh-time merge: when script gpu-mem changes and the user had a CLI
// override, the CLI override still wins.
func TestRestartQueuedJob_ReplaysCLIOverrideWithChangedScript(t *testing.T) {
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# gpu-mem = 16
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	// Stored CLI override: user passed --gpu-mem=40 at submission.
	raw := 40
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{
		GPUMemGB: &raw,
	}); err != nil {
		t.Fatalf("set cli overrides: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUMemGB == nil || *job.GPUMemGB != 42 {
		t.Fatalf("GPUMemGB = %v, want 42 (CLI 40 + headroom)", job.GPUMemGB)
	}
}

func TestRestartQueuedJob_ReplaysCLIDiskOverrideWithChangedScript(t *testing.T) {
	// The CLI-over-script disk merge reads the current script, so this is an
	// explicit --refresh-source retry.
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# disk = 80
# runtime-disk = 12
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatalf("create queued attempt: %v", err)
	}
	cliDisk := 200
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{
		DiskGB: &cliDisk,
	}); err != nil {
		t.Fatalf("set cli overrides: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Metadata == nil || job.Metadata.Disk == nil {
		t.Fatalf("disk metadata missing, want CLI disk plus script runtime")
	}
	if job.Metadata.Disk.DiskGB != 200 {
		t.Fatalf("DiskGB = %d, want 200 from CLI override", job.Metadata.Disk.DiskGB)
	}
	if job.Metadata.Disk.RuntimeDiskGB != 12 {
		t.Fatalf("RuntimeDiskGB = %d, want 12 from current script metadata", job.Metadata.Disk.RuntimeDiskGB)
	}
}

func TestRestartQueuedJob_RereadsScriptDiskWhenNoCLIOverride(t *testing.T) {
	// Reading the current script disk floor is an explicit --refresh-source
	// decision; the default retry retains the submitted floor (here 50).
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# disk = 96
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatalf("create queued attempt: %v", err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		Disk: &db.JobDiskMetadata{DiskGB: 50},
	}); err != nil {
		t.Fatalf("set stale disk metadata: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.Metadata == nil || job.Metadata.Disk == nil || job.Metadata.Disk.DiskGB != 96 {
		t.Fatalf("disk metadata = %+v, want current script disk 96", job.Metadata)
	}
}

func TestRestartQueuedWithCloudHistory_CarriesDiskToFreshAttempt(t *testing.T) {
	// The carried disk merges the CLI floor with the current script headroom,
	// which is refresh-time behavior.
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# runtime-disk = 8
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry reset")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	cliDisk := 200
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{
		DiskGB: &cliDisk,
	}); err != nil {
		t.Fatalf("set cli overrides: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusFailed,
		Provider: "vastai",
		GPUSpec:  "H200",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	attempt1, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusCanceled)
	if err != nil {
		t.Fatalf("create cloud attempt: %v", err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ?, end_time = ?, status = ?, cloud_outcome = ? WHERE id = ?`,
		1_699_999_000, 1_700_000_000, db.StatusCanceled, db.AttemptOutcomeOrphaned, attempt1); err != nil {
		t.Fatalf("close cloud attempt: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatalf("create open queued attempt: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatalf("restartJob queued-with-cloud-history failed: %v", err)
	}

	var raw string
	if err := database.QueryRow(`
		SELECT COALESCE(job_metadata, '')
		FROM job_attempts
		WHERE job_id = ?
		ORDER BY attempt_number DESC
		LIMIT 1`, jobID).Scan(&raw); err != nil {
		t.Fatalf("query latest metadata: %v", err)
	}
	if !strings.Contains(raw, `"disk_gb":200`) {
		t.Fatalf("latest metadata = %s, want disk_gb 200", raw)
	}
	if !strings.Contains(raw, `"runtime_disk_gb":8`) {
		t.Fatalf("latest metadata = %s, want runtime_disk_gb 8", raw)
	}
}

func TestRestartQueuedJob_PersistsRetryGPUClassOverride(t *testing.T) {
	database := db.SetupTestDB(t)
	workDir := t.TempDir()
	script := `# /// script
# [tool.weft]
# gpu-class = "4090"
# ///
print("train")
`
	if err := os.WriteFile(filepath.Join(workDir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", workDir, "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	if err := db.SetJobGPUClass(database, jobID, "4090"); err != nil {
		t.Fatalf("set gpu class: %v", err)
	}
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{
		GPUClass: "4090",
	}); err != nil {
		t.Fatalf("set cli overrides: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{GPUClass: "ampere+", HasAny: true}); err != nil {
		t.Fatalf("restartJob with override failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job after override: %v", err)
	}
	if job.GPUClass != "ampere+" {
		t.Fatalf("GPUClass = %q, want ampere+ after retry override", job.GPUClass)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.GPUClass != "ampere+" {
		t.Fatalf("CLI GPUClass override = %+v, want ampere+", job.CLIResourceOverrides)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob without override failed: %v", err)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job after second retry: %v", err)
	}
	if job.GPUClass != "ampere+" {
		t.Fatalf("GPUClass = %q, want ampere+ after later retry", job.GPUClass)
	}
}

func TestRestartQueuedJob_PersistsMinSurvivalOverride(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	if err := db.SetJobPlacementReasons(database, jobID, []string{"skipped A10 offers below survival threshold"}); err != nil {
		t.Fatalf("set placement reasons: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{
		HasAny:         true,
		HasMinSurvival: true,
		MinSurvival:    0,
	}); err != nil {
		t.Fatalf("restartJob with min-survival override failed: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.MinSurvival == nil {
		t.Fatalf("CLI min-survival override missing: %+v", job.CLIResourceOverrides)
	}
	if *job.CLIResourceOverrides.MinSurvival != 0 {
		t.Fatalf("MinSurvival = %v, want 0", *job.CLIResourceOverrides.MinSurvival)
	}
	if len(job.PlacementReasons) != 0 {
		t.Fatalf("PlacementReasons = %v, want cleared stale reasons", job.PlacementReasons)
	}
}

// TestRestartQueuedJob_NoScriptMetaLeavesFieldsAlone verifies that when the
// script has no PEP 723 block, retry does not clear existing resource fields.
// Protects against regressions where legacy jobs with pinned host/class get
// silently cleared.
func TestRestartQueuedJob_NoScriptMetaLeavesFieldsAlone(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	seedSubmittedSourcePin(t, database, jobID)
	if err := db.SetJobGPUClass(database, jobID, "ampere+"); err != nil {
		t.Fatalf("set gpu class: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUClass != "ampere+" {
		t.Fatalf("GPUClass = %q, want ampere+ (preserved when no script meta)", job.GPUClass)
	}
}

// Regression: a script with only PEP 723 `dependencies = [...]` (no
// [tool.weft] GPU block) must not clear the job's GPU fields on a
// --refresh-source retry. Before the fix, ScanScriptMeta returned a non-nil
// meta with empty GPU fields, and applyScriptGPUDefaults' `meta == nil` guard
// no longer fired, so the effective GPU values fell back to empty and the
// job's GPUClass was cleared. The scan itself only runs on an explicit
// refresh now.
func TestRestartQueuedJob_DepsOnlyMetaLeavesGPUAlone(t *testing.T) {
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	scriptPath := filepath.Join(dir, "train.py")
	script := `# /// script
# requires-python = ">=3.10"
# dependencies = ["torch"]
# ///
import torch
`
	if err := os.WriteFile(scriptPath, []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", dir, "python train.py", "queued retry")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobGPUClass(database, jobID, "ampere+"); err != nil {
		t.Fatalf("set gpu class: %v", err)
	}

	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatalf("restartJob queued failed: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job.GPUClass != "ampere+" {
		t.Fatalf("GPUClass = %q, want ampere+ (preserved when script has only PEP 723 dependencies)", job.GPUClass)
	}
}

// A ceiling declared only in PEP 723 metadata lives in Metadata.Disk with no
// CLI override behind it. If the persistence predicate ignores DiskMaxGB, the
// first restart drops it and the next placement runs uncapped.
func TestPersistentAttemptMetadata_KeepsCeilingOnlyDisk(t *testing.T) {
	meta := &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskMaxGB: 90}}
	out := persistentAttemptMetadata(meta)
	if out == nil || out.Disk == nil {
		t.Fatalf("persistentAttemptMetadata dropped a ceiling-only disk record: %+v", out)
	}
	if out.Disk.DiskMaxGB != 90 {
		t.Fatalf("DiskMaxGB = %d, want 90", out.Disk.DiskMaxGB)
	}
}

func TestRestartThenPlacementRetainsAcceptedWallTime(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", t.TempDir(), "python train.py", "bounded retry")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	maxTime := 1800
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxTimeSeconds: &maxTime}); err != nil {
		t.Fatalf("SetJobCLIResourceOverrides: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "host-alpha", nil, db.StatusFailed); err != nil {
		t.Fatalf("CreateAttempt initial: %v", err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		WallTimeSeconds: 1800,
		Source:          staticSubmittedSourcePin(t, database),
	}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}
	if err := restartJob(database, jobID, restartOverrides{}); err != nil {
		t.Fatalf("restartJob: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "host-beta", nil, db.StatusQueued); err != nil {
		t.Fatalf("CreateAttempt placement: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.Metadata == nil || job.Metadata.WallTimeSeconds != 1800 {
		t.Fatalf("placed job metadata = %+v, want 30-minute wall-time", job.Metadata)
	}
	if job.CLIResourceOverrides == nil || job.CLIResourceOverrides.MaxTimeSeconds == nil || *job.CLIResourceOverrides.MaxTimeSeconds != 1800 {
		t.Fatalf("rental max-time policy = %+v, want 1800 seconds", job.CLIResourceOverrides)
	}
}

func TestRestartThenPlacementPreservesClearedWallTime(t *testing.T) {
	// Every real submission now records an immutable source closure, so each
	// variant is what the attempt's metadata looks like after the wall-time was
	// accepted: the pinned closure alone, or the closure plus script-derived
	// disk facts with no CLI override behind them.
	cases := []struct {
		name     string
		metadata *db.JobMetadata
	}{
		{"pinned_source", &db.JobMetadata{}},
		{"pinned_source_plus_script_disk", &db.JobMetadata{Disk: &db.JobDiskMetadata{DiskGB: 20}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			submittedSource := staticSubmittedSourcePin(t, database)
			jobID, err := db.RecordQueued(database, "", t.TempDir(), "echo done", "cleared wall-time retry")
			if err != nil {
				t.Fatalf("RecordQueued: %v", err)
			}
			maxTime := 1800
			if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{MaxTimeSeconds: &maxTime}); err != nil {
				t.Fatalf("SetJobCLIResourceOverrides: %v", err)
			}
			if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{WallTimeSeconds: 1800, Source: submittedSource}); err != nil {
				t.Fatalf("SetJobMetadata submission: %v", err)
			}
			if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
				t.Fatalf("CreateAttempt initial: %v", err)
			}
			accepted := *tc.metadata
			accepted.Source = submittedSource
			accepted.WallTimeSeconds = 1800
			if err := db.SetJobMetadata(database, jobID, &accepted); err != nil {
				t.Fatalf("SetJobMetadata accepted: %v", err)
			}
			resetEditState()
			t.Cleanup(resetEditState)
			edit := newEditTestCommand()
			if err := edit.Flags().Set("wall-time", "0"); err != nil {
				t.Fatalf("set wall-time flag: %v", err)
			}
			if err := runEdit(edit, []string{fmt.Sprintf("%d", jobID)}); err != nil {
				t.Fatalf("runEdit clear: %v", err)
			}
			before, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID before restart: %v", err)
			}
			if before.WallTime() != 0 {
				t.Fatalf("clear was not accepted: wall time = %s", before.WallTime())
			}
			exitCode := 1
			if err := db.CloseAttempt(database, jobID, db.StatusFailed, &exitCode, time.Now().Unix()); err != nil {
				t.Fatalf("CloseAttempt: %v", err)
			}
			if err := restartJob(database, jobID, restartOverrides{}); err != nil {
				t.Fatalf("restartJob: %v", err)
			}
			restarted, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID after restart: %v", err)
			}
			if restarted.WallTime() != 0 {
				t.Fatalf("restart revived cleared wall time: %s", restarted.WallTime())
			}
			if _, err := db.CreateAttempt(database, jobID, "host-beta", nil, db.StatusQueued); err != nil {
				t.Fatalf("CreateAttempt placement: %v", err)
			}
			placed, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatalf("GetJobByID after placement: %v", err)
			}
			if placed.WallTime() != 0 {
				t.Fatalf("placement revived cleared wall time: %s", placed.WallTime())
			}
			if placed.CLIResourceOverrides == nil || placed.CLIResourceOverrides.MaxTimeSeconds == nil || *placed.CLIResourceOverrides.MaxTimeSeconds != maxTime {
				t.Fatalf("rental max-time policy = %+v, want %d seconds", placed.CLIResourceOverrides, maxTime)
			}
		})
	}
}

func TestRetryDriverFloorNote(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:        db.LaunchStatusFailed,
		DriverVersion: "550.90.07",
		CUDAVersion:   12.8,
	})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	job := func(reason string) *db.Job {
		return &db.Job{
			FailureReason:        reason,
			GPUClass:             "nvidia",
			LaunchID:             &launchID,
			CLIResourceOverrides: &db.CLIResourceOverrides{MinCUDAVersion: "12.4"},
		}
	}

	// The machine met the floor: re-placement selects by that same floor, so
	// warn that it can fail identically.
	for _, reason := range []string{
		db.FailureReasonCUDADriverTooOld,
		db.FailureReasonInfraTorchPreflightFailed,
	} {
		note := retryDriverFloorNote(database, job(reason))
		if note == "" {
			t.Errorf("%s: no note when the failed machine already met the floor", reason)
			continue
		}
		if !strings.Contains(note, "550.90.07") {
			t.Errorf("%s: note does not name the machine or the finding: %q", reason, note)
		}
	}

	// A different machine genuinely fixes these two, so no note.
	for _, reason := range []string{
		db.FailureReasonInfraCUDAHardwareFault,
		db.FailureReasonGPUCountPreflightFailed,
		db.FailureReasonTorchPreflightPlacementDefect,
	} {
		if note := retryDriverFloorNote(database, job(reason)); note != "" {
			t.Errorf("%s: warned where a fresh machine does help: %q", reason, note)
		}
	}

	// Below the floor: the floor was the story, replacement should help.
	if err := db.UpdateLaunchDriverVersion(database, launchID, "470.10.01"); err != nil {
		t.Fatalf("UpdateLaunchDriverVersion: %v", err)
	}
	if note := retryDriverFloorNote(database, job(db.FailureReasonCUDADriverTooOld)); note != "" {
		t.Errorf("warned for a machine below the floor: %q", note)
	}
}

func TestRestartQueuedJobKeepsGPUCapacityWhileReplayingMemoryPrecedence(t *testing.T) {
	// Explicit-zero-clears-script and script-selector refresh are merge
	// semantics over the current working tree, so every retry here asks for
	// --refresh-source explicitly.
	resetRunGlobals(t)
	database := db.SetupTestDB(t)
	dir := t.TempDir()
	script := filepath.Join(dir, "train.py")
	if err := os.WriteFile(script, []byte(`# /// script
# [tool.weft]
# gpu = "nvidia>=24GB"
# gpu-mem = 16
# ///
print("train")
`), 0o644); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "", dir, "python train.py", "replay")
	if err != nil {
		t.Fatal(err)
	}
	raw := 8
	capacity := 24
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{GPUMemGB: &raw, GPUCapacityGB: &capacity}); err != nil {
		t.Fatal(err)
	}
	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.RequestedGPUCapacityGB() != 24 || job.GPUMemGB == nil || *job.GPUMemGB != 10 {
		t.Fatalf("restarted job: capacity=%d effective reservation=%v", job.RequestedGPUCapacityGB(), job.GPUMemGB)
	}
	zero := 0
	if err := setJobCLIGPUMemOverride(database, job, &zero); err != nil {
		t.Fatal(err)
	}
	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatal(err)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.RequestedGPUCapacityGB() != 24 || job.GPUMemGB == nil || *job.GPUMemGB != 0 {
		t.Fatalf("explicit zero should suppress script workload without clearing hardware: capacity=%d reservation=%v", job.RequestedGPUCapacityGB(), job.GPUMemGB)
	}
	if err := os.WriteFile(script, []byte(`# /// script
# [tool.weft]
# gpu = "nvidia>=32GB"
# gpu-mem = 16
# ///
print("train")
`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
		t.Fatal(err)
	}
	job, err = db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.RequestedGPUCapacityGB() != 32 || job.GPUMemGB == nil || *job.GPUMemGB != 0 {
		t.Fatalf("script selector update lost or resurrected cleared CLI workload: capacity=%d reservation=%v", job.RequestedGPUCapacityGB(), job.GPUMemGB)
	}
}
