package cmd

import (
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ssh"
)

// recordClaimedRentalQueuedJob records a queued job whose script-derived
// selection was superseded, claims it onto a live rental launch the way the
// scheduler does, and returns the database handle.
func recordClaimedRentalQueuedJob(t *testing.T, supersededInput string) (*sql.DB, int64) {
	t.Helper()
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{
		Status:   db.LaunchStatusLaunching,
		Provider: "vastai",
		GPUSpec:  "A100",
		GPUClass: "A100",
	})
	if err != nil {
		t.Fatalf("create launch: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python train.py", "claimed rental edit")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobInputs(database, jobID, []string{supersededInput}); err != nil {
		t.Fatalf("record superseded inputs: %v", err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusQueued); err != nil {
		t.Fatalf("create claimed attempt: %v", err)
	}
	return database, jobID
}

// TestRunEditRefusesInputsOnClaimedRentalQueuedJob pins the truthful-refusal
// half of the queued-edit contract: once a launch has claimed a queued rental
// job, its manifest inputs and prewarm plan are already prepared from the
// claimed snapshot, so an input edit must be refused before any mutation
// instead of reporting an edit whose physical intent is lost. The recorded
// selection, needs, and replacement intent must survive untouched, and no
// deferred propagation may be queued behind the refusal.
func TestRunEditRefusesInputsOnClaimedRentalQueuedJob(t *testing.T) {
	database, jobID := recordClaimedRentalQueuedJob(t, "hf:openai-community/gpt2")

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("input", "hf:gpt2"); err != nil {
		t.Fatalf("set input flag: %v", err)
	}
	err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)})
	if err == nil {
		t.Fatal("input edit on a claimed rental job must be refused, not silently applied")
	}
	var decision *jobStateDecisionError
	if !errors.As(err, &decision) {
		t.Fatalf("refusal = %v, want a job-state decision error", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if strings.Join(job.Inputs, ",") != "hf:openai-community/gpt2" {
		t.Fatalf("inputs = %v, want the superseded selection untouched by the refused edit", job.Inputs)
	}
	if job.ScriptInputsReplacedByCLI() {
		t.Fatalf("refused edit must not record replacement intent: %+v", job.Metadata)
	}
	if len(job.BestEffortInputs) != 0 {
		t.Fatalf("best-effort inputs = %v, want untouched", job.BestEffortInputs)
	}
	if pending, err := db.HasPendingOperation(database, jobID, db.OpUpdateQueuedJob); err != nil || pending {
		t.Fatalf("refused edit queued a deferred update (pending=%v, err=%v)", pending, err)
	}
}

// TestRunEditRefusesNeedsOnClaimedRentalQueuedJob extends the same refusal to
// needs: they reach the claimed payload exactly like inputs do.
func TestRunEditRefusesNeedsOnClaimedRentalQueuedJob(t *testing.T) {
	database, jobID := recordClaimedRentalQueuedJob(t, "hf:openai-community/gpt2")
	if err := db.SetJobNeeds(database, jobID, []string{"output/old.pt:123"}); err != nil {
		t.Fatalf("record original needs: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("needs", "output/new.pt:456"); err != nil {
		t.Fatalf("set needs flag: %v", err)
	}
	err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)})
	var decision *jobStateDecisionError
	if !errors.As(err, &decision) {
		t.Fatalf("needs edit on a claimed rental job must be refused as a state decision, got %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if strings.Join(job.Needs, ",") != "output/old.pt:123" {
		t.Fatalf("needs = %v, want the original needs untouched by the refused edit", job.Needs)
	}
}

// TestRunEditStillAppliesInputsOnUnplacedQueuedJob guards against
// over-refusal: the same edit on an unplaced queued job must keep working —
// planning rebuilds the payload from the edited selection when it claims the
// job, including the replacement intent.
func TestRunEditStillAppliesInputsOnUnplacedQueuedJob(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python train.py", "unplaced queued edit")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.SetJobInputs(database, jobID, []string{"hf:openai-community/gpt2"}); err != nil {
		t.Fatalf("record superseded inputs: %v", err)
	}

	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("input", "hf:gpt2"); err != nil {
		t.Fatalf("set input flag: %v", err)
	}
	if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err != nil {
		t.Fatalf("unplaced queued edit must apply: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("reload job: %v", err)
	}
	if strings.Join(job.Inputs, ",") != "hf:gpt2" {
		t.Fatalf("inputs = %v, want the edited explicit selection", job.Inputs)
	}
	if !job.ScriptInputsReplacedByCLI() {
		t.Fatalf("accepted edit must record the replacement intent: %+v", job.Metadata)
	}
}

func TestRunEditClearInputsCommitsBeforePropagationFailure(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host-alpha", "", "true", "queued input propagation")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobInputs(database, jobID, []string{"hf:gpt2"}); err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobPlacementBlocked(database, jobID, "{}"); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(ssh.SetRunner(func(string, string) (string, string, error) {
		return "{malformed receiver state", "", nil
	}))
	oldCheck := checkQueuedEditAttempt
	checkQueuedEditAttempt = func(*db.Job, time.Duration) error { return nil }
	t.Cleanup(func() { checkQueuedEditAttempt = oldCheck })
	resetEditState()
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("clear-inputs", "true"); err != nil {
		t.Fatal(err)
	}
	if err := runEdit(cmd, []string{fmt.Sprintf("%d", jobID)}); err == nil {
		t.Fatal("malformed remote receiver state was reported as an applied update")
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if len(job.Inputs) != 0 || !job.ScriptInputsReplacedByCLI() {
		t.Fatalf("local clear was not retained: inputs=%v metadata=%+v", job.Inputs, job.Metadata)
	}
	var blocker sql.NullString
	if err := database.QueryRow("SELECT placement_blocked FROM jobs WHERE id = ?", jobID).Scan(&blocker); err != nil {
		t.Fatal(err)
	}
	if blocker.Valid && blocker.String != "" {
		t.Fatalf("local edit retained a superseded placement diagnosis: %q", blocker.String)
	}
	if pending, err := db.HasPendingOperation(database, jobID, db.OpUpdateQueuedJob); err != nil || !pending {
		t.Fatalf("unconfirmed publication lost its durable intent: pending=%v error=%v", pending, err)
	}
}

func TestRunEditInputOnlyDoesNotSyncProducerNeeds(t *testing.T) {
	inventory.UseTestHosts(t)
	for _, tc := range []struct {
		name  string
		flag  string
		value string
	}{
		{name: "replace", flag: "input", value: "hf:bert-base-uncased"},
		{name: "clear", flag: "clear-inputs", value: "true"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "true", "input-only edit")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobInputs(database, jobID, []string{"hf:gpt2"}); err != nil {
				t.Fatal(err)
			}
			if err := db.SetJobNeeds(database, jobID, []string{"output/model.pt:123"}); err != nil {
				t.Fatal(err)
			}

			oldCheck := checkQueuedEditAttempt
			checkQueuedEditAttempt = func(*db.Job, time.Duration) error { return nil }
			t.Cleanup(func() { checkQueuedEditAttempt = oldCheck })
			oldSourceSync := editSyncSourcesFunc
			editSyncSourcesFunc = func(*sql.DB, string, string, string, []string, []string, int64) error { return nil }
			t.Cleanup(func() { editSyncSourcesFunc = oldSourceSync })
			postEditSyncs := 0
			oldHostSync := editSyncHostAfterQueueChangeFunc
			editSyncHostAfterQueueChangeFunc = func(*sql.DB, string) error {
				postEditSyncs++
				return nil
			}
			t.Cleanup(func() { editSyncHostAfterQueueChangeFunc = oldHostSync })
			t.Cleanup(ssh.SetRunner(func(string, string) (string, string, error) {
				return "", "connection timed out", fmt.Errorf("exit status 255")
			}))
			resetEditState()
			t.Cleanup(resetEditState)
			cmd := newEditTestCommand()
			if err := cmd.Flags().Set(tc.flag, tc.value); err != nil {
				t.Fatal(err)
			}
			if err := runEdit(cmd, []string{fmt.Sprint(jobID)}); err != nil {
				t.Fatalf("runEdit: %v", err)
			}
			if postEditSyncs != 0 {
				t.Fatalf("input-only edit triggered %d full host syncs; producer needs must remain untouched", postEditSyncs)
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if len(job.Needs) != 1 || job.Needs[0] != "output/model.pt:123" {
				t.Fatalf("input-only edit changed producer needs: %v", job.Needs)
			}
			if pending, err := db.HasPendingOperation(database, jobID, db.OpUpdateQueuedJob); err != nil || !pending {
				t.Fatalf("offline input update lost its durable intent: pending=%v err=%v", pending, err)
			}
		})
	}
}
