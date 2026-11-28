package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
)

const (
	retryProjectInput     = "hf:weft-tests/project-dataset"
	retryCLIInput         = "hf:weft-tests/small-input"
	retryScriptInputFirst = "hf:weft-tests/large-script-model"
	retryScriptInputNext  = "hf:weft-tests/replacement-script-model"
)

// writeRetryInputsScript writes the PEP 723 script declaring its own input.
func writeRetryInputsScript(t *testing.T, dir, scriptInput string) {
	t.Helper()
	script := "# /// script\n#\n# [tool.weft]\n# inputs = [\"" + scriptInput + "\"]\n# ///\nprint(\"train\")\n"
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
}

// writeRetryInputsProject writes a real project directory: a .weft.toml with a
// mandatory project-level input plus a PEP 723 script declaring its own input.
func writeRetryInputsProject(t *testing.T, scriptInput string) string {
	t.Helper()
	dir := t.TempDir()
	writeRetryInputsScript(t, dir, scriptInput)
	if err := os.WriteFile(filepath.Join(dir, ".weft.toml"), []byte("inputs = [\""+retryProjectInput+"\"]\n"), 0o644); err != nil {
		t.Fatalf("write project config: %v", err)
	}
	return dir
}

// submitRetryInputsJob performs a real consumer-level `weft run` submission
// from dir, with an explicit --input when cliInput is non-empty. The job is
// recorded queued on an inventory test host without contacting it, so the
// accepted persisted job is observable offline.
func submitRetryInputsJob(t *testing.T, dir, cliInput string) int64 {
	t.Helper()
	resetRunGlobals(t)
	inventory.UseTestHosts(t)
	origEnsure := ensureDaemonStartedFunc
	t.Cleanup(func() { ensureDaemonStartedFunc = origEnsure })
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	origRecord := recordQueuedJobMutationFunc
	t.Cleanup(func() { recordQueuedJobMutationFunc = origRecord })
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}

	runHost = "host-alpha"
	runNoSync = true
	runDir = dir

	cmd := newRunTestCommand()
	if cliInput != "" {
		if err := cmd.Flags().Set("input", cliInput); err != nil {
			t.Fatalf("set explicit CLI input: %v", err)
		}
	}
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("runRun: %v\noutput:\n%s", err, out.String())
	}

	database, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer database.Close()
	jobs, err := db.ListJobsWithMaxAge(database, "", "", 100, 0, nil, "")
	if err != nil {
		t.Fatalf("list jobs: %v", err)
	}
	if len(jobs) != 1 {
		t.Fatalf("jobs len = %d, want the single submitted job", len(jobs))
	}
	return jobs[0].ID
}

// markRetryInputsJobTerminal fails the job's open attempt so the job is
// terminal and eligible for a same-job retry.
func markRetryInputsJobTerminal(t *testing.T, database *sql.DB, jobID int64) {
	t.Helper()
	res, err := database.Exec(`UPDATE job_attempts SET status = ?, end_time = ? WHERE job_id = ? AND end_time IS NULL`, db.StatusFailed, time.Now().Unix(), jobID)
	if err != nil {
		t.Fatalf("mark attempt failed: %v", err)
	}
	if n, err := res.RowsAffected(); err != nil || n == 0 {
		t.Fatalf("marked %d open attempts failed (err=%v), want 1", n, err)
	}
}

func assertRetryInputsPreserved(t *testing.T, job *db.Job, jobID int64, wantInputs []string) {
	t.Helper()
	if job.ID != jobID {
		t.Fatalf("job ID = %d, want the same job %d", job.ID, jobID)
	}
	if job.Status != db.StatusQueued {
		t.Fatalf("status = %q, want queued", job.Status)
	}
	if !reflect.DeepEqual(job.Inputs, wantInputs) {
		t.Fatalf("persisted inputs = %v, want %v", job.Inputs, wantInputs)
	}
	if slices.Contains(job.Inputs, retryScriptInputFirst) || slices.Contains(job.Inputs, retryScriptInputNext) {
		t.Fatalf("replaced script input leaked into persisted inputs %v", job.Inputs)
	}
}

// Consumer-level regression: an actual accepted submission with an explicit
// --input list (plus a separate mandatory project input) must persist
// CLI+project inputs without the replaced script input, and a terminal
// same-job retry through the real restart path must keep that exact set,
// including across a second attempt's metadata carry-forward.
func TestRunSubmissionThenRestartPreservesCLIInputReplacement(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeRetryInputsProject(t, retryScriptInputFirst)
	jobID := submitRetryInputsJob(t, dir, retryCLIInput)

	database, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer database.Close()

	submitted, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load submitted job: %v", err)
	}
	wantSubmitted := []string{retryProjectInput, retryCLIInput}
	assertRetryInputsPreserved(t, submitted, jobID, wantSubmitted)

	// Terminal same-job retry through the real restart path.
	markRetryInputsJobTerminal(t, database, jobID)
	captureStdout(t, func() {
		if err := restartJob(database, jobID, restartOverrides{}); err != nil {
			t.Fatalf("restartJob: %v", err)
		}
	})

	retried, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load retried job: %v", err)
	}
	assertRetryInputsPreserved(t, retried, jobID, wantSubmitted)
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want a fresh attempt after the retry", attempts)
	}

	// A second terminal retry proves the marker survives the
	// attempt-to-attempt carry-forward, not just the submission record.
	markRetryInputsJobTerminal(t, database, jobID)
	captureStdout(t, func() {
		if err := restartJob(database, jobID, restartOverrides{}); err != nil {
			t.Fatalf("second restartJob: %v", err)
		}
	})
	retriedAgain, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load second retry: %v", err)
	}
	assertRetryInputsPreserved(t, retriedAgain, jobID, wantSubmitted)
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want a fresh attempt after the second retry", attempts)
	}
}

// The same flow through the shared ops requeue path, where the refresh and
// the fresh-attempt creation diverge from the restart command.
func TestRunSubmissionThenOpsRequeuePreservesCLIInputReplacement(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeRetryInputsProject(t, retryScriptInputFirst)
	jobID := submitRetryInputsJob(t, dir, retryCLIInput)

	database, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer database.Close()

	markRetryInputsJobTerminal(t, database, jobID)
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load job: %v", err)
	}
	result, err := ops.RequeueJob(database, job, ops.ExecuteOptions{})
	if err != nil {
		t.Fatalf("RequeueJob: %v", err)
	}
	if !result.Success {
		t.Fatalf("RequeueJob result = %+v, want success", result)
	}

	requeued, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load requeued job: %v", err)
	}
	assertRetryInputsPreserved(t, requeued, jobID, []string{retryProjectInput, retryCLIInput})
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want a fresh attempt after the requeue", attempts)
	}
}

// Control: a submission without --input keeps the merged semantics — but the
// current script is only re-read by an explicit --refresh-source retry; the
// default retry retains the submitted closure verbatim.
func TestRunRestartWithoutCLIReplacementPicksUpScriptChanges(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeRetryInputsProject(t, retryScriptInputFirst)
	jobID := submitRetryInputsJob(t, dir, "")

	database, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer database.Close()

	submitted, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load submitted job: %v", err)
	}
	wantSubmitted := []string{retryProjectInput, retryScriptInputFirst}
	if !reflect.DeepEqual(submitted.Inputs, wantSubmitted) {
		t.Fatalf("accepted inputs = %v, want %v", submitted.Inputs, wantSubmitted)
	}
	if submitted.Metadata != nil && submitted.Metadata.InputsReplacedByCLI {
		t.Fatalf("submission without --input recorded a CLI replacement: %+v", submitted.Metadata)
	}

	// The script's PEP 723 block changes after submission; the explicit
	// refresh must pick the new declaration up.
	writeRetryInputsScript(t, dir, retryScriptInputNext)
	markRetryInputsJobTerminal(t, database, jobID)
	resetRunGlobals(t)
	captureStdout(t, func() {
		if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
			t.Fatalf("restartJob: %v", err)
		}
	})

	retried, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("load retried job: %v", err)
	}
	if !slices.Contains(retried.Inputs, retryScriptInputNext) {
		t.Fatalf("retried inputs = %v, want the changed script input %s picked up", retried.Inputs, retryScriptInputNext)
	}
	if retried.Metadata != nil && retried.Metadata.InputsReplacedByCLI {
		t.Fatalf("retry invented a CLI replacement marker: %+v", retried.Metadata)
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want a fresh attempt after the retry", attempts)
	}
}

func TestEditClearInputsSurvivesDiscoveryRefreshAndRetry(t *testing.T) {
	for _, tc := range []struct {
		state    string
		declared bool
	}{
		{db.StatusDraft, false},
		{db.StatusDraft, true},
		{db.StatusQueued, false},
		{db.StatusQueued, true},
	} {
		t.Run(fmt.Sprintf("%s/declared=%t", tc.state, tc.declared), func(t *testing.T) {
			state := tc.state
			database := db.SetupTestDB(t)
			dir := t.TempDir()
			script := "from huggingface_hub import snapshot_download\nsnapshot_download(\"weft-tests/tokenizer-only\", allow_patterns=[\"tokenizer*\"])\n"
			wantInputs := []string{"hf:weft-tests/tokenizer-only"}
			if tc.declared {
				dir = writeRetryInputsProject(t, retryScriptInputFirst)
				script = "# /// script\n# [tool.weft]\n# inputs = [\"" + retryScriptInputFirst + "\"]\n# ///\n" + script
				wantInputs = []string{retryProjectInput, retryScriptInputFirst}
			}
			if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
				t.Fatal(err)
			}
			var jobID int64
			var err error
			if state == db.StatusDraft {
				jobID, err = ops.RecordDraftJob(database, ops.QueueJobParams{WorkingDir: dir, Command: "python train.py"})
			} else {
				jobID, err = db.RecordQueued(database, "", dir, "python train.py", "clear inferred inputs")
			}
			if err != nil {
				t.Fatal(err)
			}
			if state == db.StatusQueued {
				if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
					t.Fatal(err)
				}
				// The retry under test is a default retained retry: it keeps the
				// cleared selection and must not rescan the working tree.
				seedSubmittedSourcePin(t, database, jobID)
			}
			needs := []string{"output/tokenizer.json:123"}
			if err := db.SetJobNeeds(database, jobID, needs); err != nil {
				t.Fatal(err)
			}
			load := func() *db.Job {
				t.Helper()
				job, err := db.GetJobByID(database, jobID)
				if err != nil || job == nil {
					t.Fatalf("load job %d: job=%v err=%v", jobID, job, err)
				}
				return job
			}
			if err := ops.RefreshProjectDerivedMetadata(database, load()); err != nil {
				t.Fatal(err)
			}
			if job := load(); !reflect.DeepEqual(job.Inputs, wantInputs) {
				t.Fatalf("fixture inputs = %v, want %v before clearing", job.Inputs, wantInputs)
			}
			resetEditState()
			t.Cleanup(resetEditState)
			cmd := newEditTestCommand()
			if err := cmd.Flags().Set("clear-inputs", "true"); err != nil {
				t.Fatal(err)
			}
			captureStdout(t, func() {
				if err := runEdit(cmd, []string{fmt.Sprint(jobID)}); err != nil {
					t.Fatal(err)
				}
			})
			assertCleared := func(wantStatus string) {
				t.Helper()
				job := load()
				if job.Status != wantStatus || len(job.Inputs) != 0 || len(job.BestEffortInputs) != 0 || !reflect.DeepEqual(job.Needs, needs) {
					t.Fatalf("clear changed status/needs or retained inputs: status=%s inputs=%v detected=%v needs=%v; want status=%s inputs=[] needs=%v", job.Status, job.Inputs, job.BestEffortInputs, job.Needs, wantStatus, needs)
				}
			}
			assertCleared(state)
			if err := ops.RefreshProjectDerivedMetadata(database, load()); err != nil {
				t.Fatal(err)
			}
			assertCleared(state)
			if state == db.StatusQueued {
				markRetryInputsJobTerminal(t, database, jobID)
				captureStdout(t, func() {
					if err := restartJob(database, jobID, restartOverrides{}); err != nil {
						t.Fatal(err)
					}
				})
				assertCleared(db.StatusQueued)
			}
		})
	}
}

// writeRetryInferredInputsFixture records a queued job over a script that only
// auto-detects its input, then refreshes metadata so the job carries the
// inferred input plus its best-effort provenance.
func writeRetryInferredInputsFixture(t *testing.T, database *sql.DB, description string) (*db.Job, func() *db.Job) {
	t.Helper()
	dir := t.TempDir()
	script := "from huggingface_hub import snapshot_download\nsnapshot_download(\"weft-tests/tokenizer-only\", allow_patterns=[\"tokenizer*\"])\n"
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatal(err)
	}
	jobID, err := db.RecordQueued(database, "", dir, "python train.py", description)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.CreateAttempt(database, jobID, "", nil, db.StatusQueued); err != nil {
		t.Fatal(err)
	}
	needs := []string{"output/tokenizer.json:123"}
	if err := db.SetJobNeeds(database, jobID, needs); err != nil {
		t.Fatal(err)
	}
	load := func() *db.Job {
		t.Helper()
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job == nil {
			t.Fatalf("load job %d: job=%v err=%v", jobID, job, err)
		}
		return job
	}
	if err := ops.RefreshProjectDerivedMetadata(database, load()); err != nil {
		t.Fatal(err)
	}
	return load(), load
}

// assertRetryInputsUnchanged pins the full recorded input state of a job whose
// edit was rejected: inferred inputs, best-effort provenance, no replacement
// intent, and untouched needs and status.
func assertRetryInputsUnchanged(t *testing.T, job *db.Job, inferred []string, needs []string, wantStatus string) {
	t.Helper()
	if !reflect.DeepEqual(job.Inputs, inferred) || !reflect.DeepEqual(job.BestEffortInputs, inferred) {
		t.Fatalf("inputs = %v, provenance = %v, want both %v", job.Inputs, job.BestEffortInputs, inferred)
	}
	if job.ScriptInputsReplacedByCLI() {
		t.Fatalf("rejected edit persisted a CLI replacement intent: %+v", job.Metadata)
	}
	if job.Status != wantStatus || !reflect.DeepEqual(job.Needs, needs) {
		t.Fatalf("status = %q needs = %v, want %q %v", job.Status, job.Needs, wantStatus, needs)
	}
}

// wb280 regression: `weft edit --clear-inputs --needs <malformed>` is rejected
// at needs validation, before the new selection is accepted. The edit must
// leave the recorded inferred inputs, their best-effort provenance, the absent
// replacement intent, the needs, and the attempt untouched, and a later
// metadata refresh must still infer the same inputs — proving no replacement
// marker was persisted by the rejected edit.
func TestEditRejectedMalformedNeedsPreservesInferredInputs(t *testing.T) {
	database := db.SetupTestDB(t)
	job, load := writeRetryInferredInputsFixture(t, database, "inferred inputs")
	jobID := job.ID
	inferred := []string{"hf:weft-tests/tokenizer-only"}
	assertRetryInputsUnchanged(t, load(), inferred, job.Needs, db.StatusQueued)

	resetEditState()
	t.Cleanup(resetEditState)
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("clear-inputs", "true"); err != nil {
		t.Fatal(err)
	}
	// No :version suffix: ValidateNeedsSpecs rejects the edit before the new
	// input selection is accepted.
	if err := cmd.Flags().Set("needs", "output/model.pt"); err != nil {
		t.Fatal(err)
	}
	if err := runEdit(cmd, []string{fmt.Sprint(jobID)}); err == nil || !strings.Contains(err.Error(), "--needs") {
		t.Fatalf("edit error = %v, want a malformed --needs rejection", err)
	}

	assertRetryInputsUnchanged(t, load(), inferred, job.Needs, db.StatusQueued)
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want the untouched single attempt", attempts)
	}

	// The refresh still infers the same inputs and provenance because the
	// rejected edit persisted no replacement intent.
	if err := ops.RefreshProjectDerivedMetadata(database, load()); err != nil {
		t.Fatal(err)
	}
	assertRetryInputsUnchanged(t, load(), inferred, job.Needs, db.StatusQueued)
}

// wb280 regression: a same-job retry rejected before admission — here because
// the pinned source closure cannot be captured — must neither create a fresh
// attempt nor persist the clear-inputs intent or the emptied inputs.
func TestEditRejectedRetryPreservesInputsIntentAndAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	job, load := writeRetryInferredInputsFixture(t, database, "retry me")
	jobID := job.ID
	inferred := []string{"hf:weft-tests/tokenizer-only"}
	needs := append([]string(nil), job.Needs...)

	// A refused explicit refresh must preserve the recorded incomplete pin.
	submitted := load()
	pinned := &db.JobMetadata{BestEffortInputs: append([]string(nil), submitted.BestEffortInputs...)}
	pinned.Source = &db.JobSourceMetadata{Pin: &db.JobSourcePinMetadata{Hash: "stale"}}
	if err := db.SetJobMetadata(database, jobID, pinned); err != nil {
		t.Fatal(err)
	}
	markRetryInputsJobTerminal(t, database, jobID)

	originalPin := pinRunSourceSnapshotFunc
	t.Cleanup(func() { pinRunSourceSnapshotFunc = originalPin })
	pinFailure := errors.New("source upload unavailable")
	pinRunSourceSnapshotFunc = func(context.Context, *sql.DB, string, []string, []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
		return nil, nil, pinFailure
	}

	resetEditState()
	t.Cleanup(resetEditState)
	cmd := newEditTestCommand()
	if err := cmd.Flags().Set("retry", "true"); err != nil {
		t.Fatal(err)
	}
	// Clearing input selection requires an explicit source refresh.
	if err := cmd.Flags().Set("refresh-source", "true"); err != nil {
		t.Fatal(err)
	}
	if err := cmd.Flags().Set("clear-inputs", "true"); err != nil {
		t.Fatal(err)
	}
	if err := runEdit(cmd, []string{fmt.Sprint(jobID)}); !errors.Is(err, pinFailure) {
		t.Fatalf("edit error = %v, want the capture failure", err)
	}

	assertRetryInputsUnchanged(t, load(), inferred, needs, db.StatusFailed)
	if sourcePinHash(load()) != "stale" {
		t.Fatalf("rejected retry disturbed the source pin: %+v", load().Metadata.Source)
	}
	var attempts, latest int
	if err := database.QueryRow(`SELECT COUNT(*), MAX(attempt_number) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts, &latest); err != nil {
		t.Fatal(err)
	}
	if attempts != 1 || latest != 1 {
		t.Fatalf("attempts = %d (latest %d), want the single untouched attempt", attempts, latest)
	}

	// A later refresh still infers the same inputs and provenance because the
	// rejected retry persisted no replacement intent.
	if err := ops.RefreshProjectDerivedMetadata(database, load()); err != nil {
		t.Fatal(err)
	}
	assertRetryInputsUnchanged(t, load(), inferred, needs, db.StatusFailed)
}

func TestEditRejectedInputSelectionPreservesRecordedState(t *testing.T) {
	for _, tc := range []struct {
		name     string
		retry    bool
		failSave bool
	}{
		{name: "late provider validation"},
		{name: "input selection write failure", failSave: true},
		{name: "retry selection write failure", retry: true, failSave: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.retry {
				resetRunGlobals(t)
			}
			database := db.SetupTestDB(t)
			job, load := writeRetryInferredInputsFixture(t, database, tc.name)
			status := db.StatusQueued
			if tc.retry {
				markRetryInputsJobTerminal(t, database, job.ID)
				status = db.StatusFailed
			}
			if tc.failSave {
				// Reject the second selection write to exercise real transaction rollback.
				if _, err := database.Exec(`CREATE TRIGGER reject_selection_needs BEFORE UPDATE OF needs ON jobs
					BEGIN SELECT RAISE(ABORT, 'selection store unavailable'); END`); err != nil {
					t.Fatal(err)
				}
			}
			resetEditState()
			t.Cleanup(resetEditState)
			cmd := newEditTestCommand()
			flags := map[string]string{"clear-inputs": "true"}
			wantError := "selection store unavailable"
			if tc.retry {
				flags["retry"] = "true"
				flags["refresh-source"] = "true"
			}
			if !tc.failSave {
				flags["wall-time"] = "1m"
				flags["provider"] = "not-a-provider"
				wantError = "--provider"
			}
			for name, value := range flags {
				if err := cmd.Flags().Set(name, value); err != nil {
					t.Fatal(err)
				}
			}
			if err := runEdit(cmd, []string{fmt.Sprint(job.ID)}); err == nil || !strings.Contains(err.Error(), wantError) {
				t.Fatalf("edit error = %v, want %q", err, wantError)
			}
			assertRetryInputsUnchanged(t, load(), []string{"hf:weft-tests/tokenizer-only"}, job.Needs, status)
			var attempts int
			if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, job.ID).Scan(&attempts); err != nil {
				t.Fatal(err)
			}
			if attempts != 1 {
				t.Fatalf("rejected selection created an attempt: count = %d", attempts)
			}
		})
	}
}
