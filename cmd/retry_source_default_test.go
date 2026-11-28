package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/ops"
)

func TestRetryDefaultRetainsLiveEditedMetadata(t *testing.T) {
	database := db.SetupTestDB(t)
	resetRunGlobals(t)
	dir := t.TempDir()
	script := filepath.Join(dir, "train.py")
	if err := os.WriteFile(script, []byte("print('submitted')\n"), 0644); err != nil {
		t.Fatal(err)
	}
	source, _, err := pinRunSourceSnapshotFunc(context.Background(), database, dir, nil, []string{"uv run train.py"})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		WorkingDir: dir, Command: "uv run train.py", Description: "submitted metadata",
		Inputs: []string{"hf:org/advisory"}, BestEffortInputs: []string{"hf:org/advisory"},
		Metadata: &db.JobMetadata{Source: source, Disk: &db.JobDiskMetadata{RuntimeDiskGB: 2}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE jobs SET gpu_class = 'ampere+', env_vars = '["BOUND=submitted"]' WHERE id = ?`, jobID); err != nil {
		t.Fatal(err)
	}
	if err := db.RequeueFreshAttemptByID(database, jobID, ""); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordCompletionByID(database, jobID, 1, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		Source: source, Disk: &db.JobDiskMetadata{RuntimeDiskGB: 2},
		Agent:            &db.JobAgentMetadata{RequiredCapabilities: []string{"agent:omp"}},
		BestEffortInputs: []string{"hf:org/advisory"},
	}); err != nil {
		t.Fatal(err)
	}
	before, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if before.Metadata == nil || before.Metadata.Source == nil || before.Metadata.Source.Pin == nil || before.Metadata.Disk == nil || before.Metadata.Disk.RuntimeDiskGB != 2 {
		t.Fatalf("invalid submitted fixture: %+v", before.Metadata)
	}
	changed := "# /// script\n# [tool.weft]\n# gpu = \"hopper+\"\n# runtime-disk = 40\n# pre-install = \"echo changed\"\n# [tool.weft.env]\n# BOUND = \"changed\"\n# ///\nprint('changed')\n"
	if err := os.WriteFile(script, []byte(changed), 0644); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := restartJob(database, jobID, restartOverrides{}); err != nil {
			t.Fatal(err)
		}
	})
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil || job.Metadata.Disk == nil {
		t.Fatalf("retry lost submitted metadata: %+v", job.Metadata)
	}
	if job.Metadata.Source.Pin.Hash != source.Pin.Hash || job.Command != "uv run train.py" || job.GPUClass != "ampere+" || !slices.Equal(job.EnvVars, []string{"BOUND=submitted"}) || job.Metadata.Disk.RuntimeDiskGB != 2 {
		t.Fatalf("default retry changed submitted facts: source=%s command=%q gpu=%q env=%v disk=%+v", job.Metadata.Source.Pin.Hash, job.Command, job.GPUClass, job.EnvVars, job.Metadata.Disk)
	}
	if job.Metadata.Agent == nil || !slices.Equal(job.Metadata.Agent.RequiredCapabilities, []string{"agent:omp"}) || !slices.Equal(job.BestEffortInputs, []string{"hf:org/advisory"}) {
		t.Fatalf("retry lost worker eligibility or inferred-input intent: agent=%+v best-effort=%v", job.Metadata.Agent, job.BestEffortInputs)
	}
}

func TestRetainedRetryAllowsExplicitResourcesWithoutWorkingTree(t *testing.T) {
	database := db.SetupTestDB(t)
	resetRunGlobals(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("print('submitted')\n"), 0644); err != nil {
		t.Fatal(err)
	}
	source, _, err := pinRunSourceSnapshotFunc(context.Background(), database, dir, nil, []string{"python train.py"})
	if err != nil {
		t.Fatal(err)
	}
	jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		WorkingDir: dir, Command: "python train.py", Metadata: &db.JobMetadata{Source: source},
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
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := restartJob(database, jobID, restartOverrides{HasAny: true, GPUClass: "ada"}); err != nil {
			t.Fatal(err)
		}
	})
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil {
		t.Fatalf("retry lost its source: %+v", job.Metadata)
	}
	if job.Metadata.Source.Pin.Hash != source.Pin.Hash || job.Command != "python train.py" || job.GPUClass != "ada" || job.CLIResourceOverrides == nil || job.CLIResourceOverrides.GPUClass != "ada" {
		t.Fatalf("explicit override or retained source lost: %+v", job)
	}
}

func TestExplicitRefreshMakesLegacySourceRetriableWithoutWorkingTree(t *testing.T) {
	for _, tc := range []struct {
		name string
		meta *db.JobMetadata
	}{
		{"missing metadata", nil},
		{"legacy source", &db.JobMetadata{Source: &db.JobSourceMetadata{Hash: "mutable-legacy"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			resetRunGlobals(t)
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("print('captured')\n"), 0644); err != nil {
				t.Fatal(err)
			}
			jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
				WorkingDir: dir, Command: "python train.py", Metadata: tc.meta,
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
			captureStdout(t, func() {
				if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
					t.Fatal(err)
				}
			})
			captured, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if captured.Metadata == nil || captured.Metadata.Source == nil || captured.Metadata.Source.Pin == nil {
				t.Fatalf("explicit refresh left legacy source unpinned: %+v", captured.Metadata)
			}
			pin := captured.Metadata.Source.Pin.Hash
			if err := db.RequeueFreshAttemptByID(database, jobID, ""); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordCompletionByID(database, jobID, 1, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(dir); err != nil {
				t.Fatal(err)
			}
			captureStdout(t, func() {
				if err := restartJob(database, jobID, restartOverrides{}); err != nil {
					t.Fatal(err)
				}
			})
			retained, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if retained.Metadata.Source.Pin.Hash != pin || retained.Command != "python train.py" || retained.EffectiveStatus() != db.StatusQueued {
				t.Fatalf("captured legacy closure was not reusable: %+v", retained)
			}
		})
	}
}

func frozenRetryForPolicy(t *testing.T) (*sql.DB, *db.Job) {
	t.Helper()
	database := db.SetupTestDB(t)
	resetRunGlobals(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("print('submitted')\n"), 0644); err != nil {
		t.Fatal(err)
	}
	source, _, err := pinRunSourceSnapshotFunc(context.Background(), database, dir, nil, []string{"python train.py"})
	if err != nil {
		t.Fatal(err)
	}
	id, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		WorkingDir: dir, Command: "python train.py", Metadata: &db.JobMetadata{Source: source},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.RequeueFreshAttemptByID(database, id, ""); err != nil {
		t.Fatal(err)
	}
	if err := db.RecordCompletionByID(database, id, 1, time.Now().Unix()); err != nil {
		t.Fatal(err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatal(err)
	}
	return database, job
}

func TestEditRetryRetainsSourceWithAbsentWorkingTree(t *testing.T) {
	database, original := frozenRetryForPolicy(t)
	if err := os.RemoveAll(original.WorkingDir); err != nil {
		t.Fatal(err)
	}
	cmd := newEditTestCommand()
	for key, value := range map[string]string{"retry": "true", "gpu-class": "ada"} {
		if err := cmd.Flags().Set(key, value); err != nil {
			t.Fatal(err)
		}
	}
	captureStdout(t, func() {
		if err := runEdit(cmd, []string{ids.FormatJobID(original.ID)}); err != nil {
			t.Fatal(err)
		}
	})
	job, err := db.GetJobByID(database, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Metadata.Source.Pin.Hash != original.Metadata.Source.Pin.Hash || job.Command != original.Command || job.GPUClass != "ada" || job.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("edit retry lost retained source or explicit resource override: %+v", job)
	}
}

func TestEditRetrySourceChangeRequiresExplicitRefresh(t *testing.T) {
	database, original := frozenRetryForPolicy(t)
	cmd := newEditTestCommand()
	for key, value := range map[string]string{"retry": "true", "command": "python changed.py", "max-spend": "99"} {
		if err := cmd.Flags().Set(key, value); err != nil {
			t.Fatal(err)
		}
	}
	if err := runEdit(cmd, []string{ids.FormatJobID(original.ID)}); !errors.Is(err, errFlagConflict) {
		t.Fatalf("source-shaping edit was not refused: %v", err)
	}
	job, err := db.GetJobByID(database, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Metadata.Source.Pin.Hash != original.Metadata.Source.Pin.Hash || job.Command != original.Command || job.EffectiveStatus() != db.StatusFailed || job.CLIResourceOverrides != nil {
		t.Fatalf("refused retry changed source, state or budget: %+v", job)
	}
}

func TestDefaultRetryRefusesSlurmLiveTreeCompatibility(t *testing.T) {
	database, original := frozenRetryForPolicy(t)
	if _, err := database.Exec(`UPDATE job_attempts SET backend = ? WHERE job_id = ?`, db.BackendSlurm, original.ID); err != nil {
		t.Fatal(err)
	}
	before, err := db.GetJobByID(database, original.ID)
	if err != nil || before.Backend != db.BackendSlurm {
		t.Fatalf("invalid Slurm fixture: job=%+v err=%v", before, err)
	}
	if err := restartJob(database, original.ID, restartOverrides{}); err == nil {
		t.Fatal("retained-source retry admitted a backend without immutable materialization")
	}
	job, err := db.GetJobByID(database, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Metadata.Source.Pin.Hash != original.Metadata.Source.Pin.Hash || job.EffectiveStatus() != db.StatusFailed {
		t.Fatalf("refused Slurm retry changed the job: %+v", job)
	}
}

func TestQueuedSourceRefreshInvalidatesPlacementFromPreviousInputs(t *testing.T) {
	database, original := frozenRetryForPolicy(t)
	if err := db.RequeueFreshAttemptByID(database, original.ID, ""); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobPlacementBlocked(database, original.ID, "cached blocker from submitted inputs"); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobPlacementReasons(database, original.ID, []string{"cached previous-input diagnosis"}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(original.WorkingDir, "train.py"), []byte("print('replacement source')\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(original.WorkingDir, ".weft.toml"), []byte("inputs = [\"hf:org/replacement\"]\n"), 0644); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := restartJob(database, original.ID, restartOverrides{RefreshSource: true}); err != nil {
			t.Fatal(err)
		}
	})
	job, err := db.GetJobByID(database, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job.Metadata.Source.Pin.Hash == original.Metadata.Source.Pin.Hash || !slices.Equal(job.Inputs, []string{"hf:org/replacement"}) {
		t.Fatalf("explicit refresh did not bind replacement source/inputs: %+v", job)
	}
	var blocked string
	if err := database.QueryRow(`SELECT COALESCE(placement_blocked, '') FROM jobs WHERE id = ?`, job.ID).Scan(&blocked); err != nil {
		t.Fatal(err)
	}
	if blocked != "" || len(job.PlacementReasons) != 0 {
		t.Fatalf("refreshed inputs retained an old placement decision: blocked=%q reasons=%v", blocked, job.PlacementReasons)
	}
}

// TestRetainedRetryRefusesIncompleteSourceClosure pins the retained-retry
// admission contract: every recorded pin root must carry the full identity the
// cloud dispatch materializes from (safe unique mount basename, content hash,
// R2 key), checked with the same shared root validation the dispatch and
// inspection paths use. A refused retry leaves status, attempt count, command,
// and metadata exactly as they were.
func TestRetainedRetryRefusesIncompleteSourceClosure(t *testing.T) {
	damageCases := []struct {
		name   string
		damage func(pin *db.JobSourcePinMetadata)
	}{
		{"missing mount basename", func(pin *db.JobSourcePinMetadata) { pin.Roots[0].MountBasename = "" }},
		{"missing root hash", func(pin *db.JobSourcePinMetadata) { pin.Roots[0].Hash = "" }},
		{"missing r2 key", func(pin *db.JobSourcePinMetadata) { pin.Roots[0].R2Key = "" }},
		{"escaping mount basename", func(pin *db.JobSourcePinMetadata) { pin.Roots[0].MountBasename = "../escape" }},
		{"duplicate mount basename", func(pin *db.JobSourcePinMetadata) {
			pin.Roots = append(pin.Roots, pin.Roots[0])
		}},
	}
	for _, tc := range damageCases {
		t.Run(tc.name, func(t *testing.T) {
			database, original := frozenRetryForPolicy(t)
			job, err := db.GetJobByID(database, original.ID)
			if err != nil {
				t.Fatal(err)
			}
			if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil || len(job.Metadata.Source.Pin.Roots) == 0 {
				t.Fatalf("invalid fixture: job has no pinned closure: %+v", job.Metadata)
			}
			meta := cloneJobMetadata(job.Metadata)
			pin := *job.Metadata.Source.Pin
			pin.Roots = append([]db.JobSourcePinRootMetadata(nil), job.Metadata.Source.Pin.Roots...)
			tc.damage(&pin)
			meta.Source.Pin = &pin
			if err := db.SetJobMetadata(database, original.ID, meta); err != nil {
				t.Fatal(err)
			}
			damaged, err := db.GetJobByID(database, original.ID)
			if err != nil {
				t.Fatal(err)
			}
			metadataBefore, err := json.Marshal(damaged.Metadata)
			if err != nil {
				t.Fatal(err)
			}
			var attemptsBefore int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, original.ID).Scan(&attemptsBefore); err != nil {
				t.Fatal(err)
			}

			var retryErr error
			captureStdout(t, func() {
				retryErr = restartJob(database, original.ID, restartOverrides{})
			})
			if retryErr == nil {
				t.Fatal("retained retry admitted an incomplete source closure")
			}

			after, err := db.GetJobByID(database, original.ID)
			if err != nil {
				t.Fatal(err)
			}
			metadataAfter, err := json.Marshal(after.Metadata)
			if err != nil {
				t.Fatal(err)
			}
			if after.EffectiveStatus() != db.StatusFailed {
				t.Fatalf("refused retry changed status to %s", after.EffectiveStatus())
			}
			if string(metadataAfter) != string(metadataBefore) {
				t.Fatalf("refused retry changed metadata:\nbefore=%s\nafter=%s", metadataBefore, metadataAfter)
			}
			if after.Command != damaged.Command {
				t.Fatalf("refused retry changed command %q → %q", damaged.Command, after.Command)
			}
			var attemptsAfter int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, original.ID).Scan(&attemptsAfter); err != nil {
				t.Fatal(err)
			}
			if attemptsAfter != attemptsBefore {
				t.Fatalf("attempts = %d (before %d), refused retry created an attempt", attemptsAfter, attemptsBefore)
			}
		})
	}
}

// TestQueuedEditSourceRefreshInvalidatesCachedPlacementDecision is the queued
// source-only `--retry --refresh-source` regression: the successful refresh
// re-binds the closure and project/script metadata, so the cached placement
// blocker and reasons from the previous source must be dropped — without
// turning the queued edit into a new attempt.
func TestQueuedEditSourceRefreshInvalidatesCachedPlacementDecision(t *testing.T) {
	database, original := frozenRetryForPolicy(t)
	if err := db.RequeueFreshAttemptByID(database, original.ID, ""); err != nil {
		t.Fatal(err)
	}
	queued, err := db.GetJobByID(database, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	var attemptsBefore int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, original.ID).Scan(&attemptsBefore); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobPlacementBlocked(database, original.ID, "cached blocker from the previous source"); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobPlacementReasons(database, original.ID, []string{"cached previous-source diagnosis"}); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(original.WorkingDir, "train.py"), []byte("print('refreshed source')\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("retry", "true"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Flags().Set("refresh-source", "true"); err != nil {
		t.Fatal(err)
	}
	captureStdout(t, func() {
		if err := runEdit(cmd, []string{ids.FormatJobID(original.ID)}); err != nil {
			t.Fatalf("queued source-only refresh edit failed: %v", err)
		}
	})

	job, err := db.GetJobByID(database, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job.PlacementBlockedJSON != "" || len(job.PlacementReasons) != 0 {
		t.Fatalf("source-only refresh kept a stale placement decision: blocked=%q reasons=%v", job.PlacementBlockedJSON, job.PlacementReasons)
	}
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil || job.Metadata.Source.Pin.Hash == queued.Metadata.Source.Pin.Hash {
		t.Fatalf("source-only refresh did not re-bind the closure: %+v", job.Metadata)
	}
	if job.Command != queued.Command {
		t.Fatalf("source-only refresh changed command %q → %q", queued.Command, job.Command)
	}
	if job.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("status = %s, want queued", job.EffectiveStatus())
	}
	var attemptsAfter int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, original.ID).Scan(&attemptsAfter); err != nil {
		t.Fatal(err)
	}
	if attemptsAfter != attemptsBefore {
		t.Fatalf("attempts = %d (before %d), a queued edit must not create a new attempt", attemptsAfter, attemptsBefore)
	}
}

// TestQueuedEditSourceRefreshFailureKeepsPlacementDiagnosticsAndJob preserves
// the failure atomicity of the queued refresh: when the closure cannot be
// captured, the edit fails before anything is persisted, so the cached
// placement diagnostics, attempt count, status, command, and metadata all
// survive untouched.
func TestQueuedEditSourceRefreshFailureKeepsPlacementDiagnosticsAndJob(t *testing.T) {
	database, original := frozenRetryForPolicy(t)
	if err := db.RequeueFreshAttemptByID(database, original.ID, ""); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobPlacementBlocked(database, original.ID, "cached blocker stays until refresh succeeds"); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobPlacementReasons(database, original.ID, []string{"cached diagnosis stays until refresh succeeds"}); err != nil {
		t.Fatal(err)
	}
	queued, err := db.GetJobByID(database, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	metadataBefore, err := json.Marshal(queued.Metadata)
	if err != nil {
		t.Fatal(err)
	}
	var attemptsBefore int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, original.ID).Scan(&attemptsBefore); err != nil {
		t.Fatal(err)
	}
	if err := os.RemoveAll(original.WorkingDir); err != nil {
		t.Fatal(err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("retry", "true"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Flags().Set("refresh-source", "true"); err != nil {
		t.Fatal(err)
	}
	var editErr error
	captureStdout(t, func() {
		editErr = runEdit(cmd, []string{ids.FormatJobID(original.ID)})
	})
	if editErr == nil {
		t.Fatal("refresh with a missing working tree was accepted")
	}

	job, err := db.GetJobByID(database, original.ID)
	if err != nil {
		t.Fatal(err)
	}
	if job.PlacementBlockedJSON != "cached blocker stays until refresh succeeds" {
		t.Fatalf("failed refresh cleared the cached blocker: %q", job.PlacementBlockedJSON)
	}
	if !slices.Equal(job.PlacementReasons, []string{"cached diagnosis stays until refresh succeeds"}) {
		t.Fatalf("failed refresh cleared the cached reasons: %v", job.PlacementReasons)
	}
	metadataAfter, err := json.Marshal(job.Metadata)
	if err != nil {
		t.Fatal(err)
	}
	if string(metadataAfter) != string(metadataBefore) {
		t.Fatalf("failed refresh mutated metadata:\nbefore=%s\nafter=%s", metadataBefore, metadataAfter)
	}
	if job.Command != queued.Command {
		t.Fatalf("failed refresh changed command %q → %q", queued.Command, job.Command)
	}
	if job.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("status = %s, want queued", job.EffectiveStatus())
	}
	var attemptsAfter int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, original.ID).Scan(&attemptsAfter); err != nil {
		t.Fatal(err)
	}
	if attemptsAfter != attemptsBefore {
		t.Fatalf("attempts = %d (before %d), failed refresh created an attempt", attemptsAfter, attemptsBefore)
	}
}
