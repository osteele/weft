package cmd

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ops"
	"github.com/spf13/cobra"
)

// standaloneStrictRetryFixture records a retained-source job whose persisted
// raw CLI memory intent and effective reservation disagree the way a
// non-strict submission leaves them: the recorded override carries the raw
// intent while the job column carries the headroom-included reservation.
func standaloneStrictRetryFixture(t *testing.T, rawStrict *bool, effective int) (*sql.DB, int64, string, string) {
	t.Helper()
	database := db.SetupTestDB(t)
	resetRunGlobals(t)
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte("print('submitted')\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	source, _, err := pinRunSourceSnapshotFunc(context.Background(), database, dir, nil, []string{"python train.py"})
	if err != nil {
		t.Fatal(err)
	}
	rawIntent := 24
	jobID, err := ops.RecordQueuedJob(database, ops.QueueJobParams{
		WorkingDir: dir, Command: "python train.py", Description: "standalone gpu-mem-strict retry",
		Metadata: &db.JobMetadata{Source: source},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobCLIResourceOverrides(database, jobID, &db.CLIResourceOverrides{GPUMemGB: &rawIntent, GPUMemStrict: rawStrict}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobGPUMemGB(database, jobID, &effective); err != nil {
		t.Fatal(err)
	}
	return database, jobID, source.Pin.Hash, dir
}

func assertStandaloneStrictRetryOutcome(t *testing.T, job *db.Job, pinHash string, flagStrict bool, wantMem int, attempts, wantAttempts int) {
	t.Helper()
	if job.GPUMemGB == nil || *job.GPUMemGB != wantMem {
		t.Fatalf("GPUMemGB = %v, want %d recomputed from the recorded raw intent", job.GPUMemGB, wantMem)
	}
	overrides := job.CLIResourceOverrides
	if overrides == nil || overrides.GPUMemGB == nil || *overrides.GPUMemGB != 24 {
		t.Fatalf("recorded raw intent = %+v, want GPUMemGB 24 preserved", overrides)
	}
	if overrides.GPUMemStrict == nil || *overrides.GPUMemStrict != flagStrict {
		t.Fatalf("recorded strict intent = %v, want %v", overrides.GPUMemStrict, flagStrict)
	}
	if job.Metadata == nil || job.Metadata.Source == nil || job.Metadata.Source.Pin == nil || job.Metadata.Source.Pin.Hash != pinHash {
		t.Fatalf("retained source lost: %+v", job.Metadata)
	}
	if job.Command != "python train.py" {
		t.Fatalf("command = %q, want the retained submission command", job.Command)
	}
	if job.EffectiveStatus() != db.StatusQueued {
		t.Fatalf("status = %s, want queued", job.EffectiveStatus())
	}
	if attempts != wantAttempts {
		t.Fatalf("attempts = %d, want %d", attempts, wantAttempts)
	}
}

func countJobAttempts(t *testing.T, database *sql.DB, jobID int64) int {
	t.Helper()
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	return attempts
}

// TestTerminalRetainedRetryAppliesStandaloneGPUMemStrictWithoutWorkingTree
// proves a standalone --gpu-mem-strict retry of a terminal job recomputes the
// effective reservation from the persisted raw CLI memory intent — without the
// local working tree — while retaining the recorded source, command, and raw
// intent, and recording the strict flag.
func TestTerminalRetainedRetryAppliesStandaloneGPUMemStrictWithoutWorkingTree(t *testing.T) {
	strictOn := true
	for _, tc := range []struct {
		name       string
		rawStrict  *bool
		effective  int
		flagStrict bool
		wantMem    int
	}{
		{name: "strict drops recorded headroom", rawStrict: nil, effective: 26, flagStrict: true, wantMem: 24},
		{name: "clearing strict restores headroom", rawStrict: &strictOn, effective: 24, flagStrict: false, wantMem: 26},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database, jobID, pinHash, dir := standaloneStrictRetryFixture(t, tc.rawStrict, tc.effective)
			if err := db.RequeueFreshAttemptByID(database, jobID, ""); err != nil {
				t.Fatal(err)
			}
			if err := db.RecordCompletionByID(database, jobID, 1, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			if err := os.RemoveAll(dir); err != nil {
				t.Fatal(err)
			}
			before := countJobAttempts(t, database, jobID)

			captureStdout(t, func() {
				if err := restartJob(database, jobID, restartOverrides{HasAny: true, HasGPUMemStrict: true, GPUMemStrict: tc.flagStrict}); err != nil {
					t.Fatalf("terminal retained retry with --gpu-mem-strict failed: %v", err)
				}
			})
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			assertStandaloneStrictRetryOutcome(t, job, pinHash, tc.flagStrict, tc.wantMem, countJobAttempts(t, database, jobID), before+1)
		})
	}
}

// TestQueuedRetainedRetryAppliesStandaloneGPUMemStrictWithoutWorkingTree
// covers the same correction for an already-queued job: the strict override
// takes effect on the persisted reservation without the working tree, and the
// queued job is updated in place without a new attempt.
func TestQueuedRetainedRetryAppliesStandaloneGPUMemStrictWithoutWorkingTree(t *testing.T) {
	database, jobID, pinHash, dir := standaloneStrictRetryFixture(t, nil, 26)
	if err := os.RemoveAll(dir); err != nil {
		t.Fatal(err)
	}
	before := countJobAttempts(t, database, jobID)

	captureStdout(t, func() {
		if err := restartJob(database, jobID, restartOverrides{HasAny: true, HasGPUMemStrict: true, GPUMemStrict: true}); err != nil {
			t.Fatalf("queued retained retry with --gpu-mem-strict failed: %v", err)
		}
	})
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	assertStandaloneStrictRetryOutcome(t, job, pinHash, true, 24, countJobAttempts(t, database, jobID), before)
}

func TestRetryMemoryOverrideDoesNotCompoundHeadroom(t *testing.T) {
	database, jobID, pinHash, _ := standaloneStrictRetryFixture(t, nil, 26)
	before := countJobAttempts(t, database, jobID)
	cmd := &cobra.Command{Use: "retry"}
	addRestartFlags(cmd)
	if err := cmd.Flags().Set("gpu-mem", "24"); err != nil {
		t.Fatal(err)
	}
	overrides, err := parseRestartOverrides(cmd)
	if err != nil {
		t.Fatal(err)
	}
	if err := restartJob(database, jobID, overrides); err != nil {
		t.Fatal(err)
	}
	for _, strict := range []bool{false, true, false} {
		if err := restartJob(database, jobID, restartOverrides{
			HasAny: true, HasGPUMemStrict: true, GPUMemStrict: strict,
		}); err != nil {
			t.Fatal(err)
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			t.Fatal(err)
		}
		want := 26
		if strict {
			want = 24
		}
		assertStandaloneStrictRetryOutcome(t, job, pinHash, strict, want, countJobAttempts(t, database, jobID), before)
	}
}
