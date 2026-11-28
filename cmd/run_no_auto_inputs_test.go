package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
)

const (
	// noAutoPinnedFileA/B are two explicit pinned hf-file inputs: exact
	// immutable files in a pinned model repo (full 40-hex revisions).
	noAutoPinnedFileA = "hf-file:weft-tests/tiny-repo@1111111111111111111111111111111111111111/tokenizer.json"
	noAutoPinnedFileB = "hf-file:weft-tests/tiny-repo@2222222222222222222222222222222222222222/config.json"
	// Unrelated statically inferred refs, one per scan source: a Python
	// snapshot_download call and a --base-model value in the command.
	noAutoScannedPythonRef  = "hf:weft-tests/tokenizer-only"
	noAutoScannedCommandID  = "weft-tests/unrelated-scan"
	noAutoScannedCommandRef = "hf:" + noAutoScannedCommandID
	noAutoProjectInput      = "hf:weft-tests/project-dataset"
)

// writeNoAutoInputsBareScript writes a Python script carrying only statically
// scanned HF refs: no project inputs, no PEP 723 [tool.weft] inputs.
func writeNoAutoInputsBareScript(t *testing.T, dir string) {
	t.Helper()
	script := "from huggingface_hub import snapshot_download\n" +
		"snapshot_download(\"weft-tests/tokenizer-only\", allow_patterns=[\"tokenizer*\"])\n" +
		"print(\"train\")\n"
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
}

// writeNoAutoInputsProject writes a real project directory: a .weft.toml with a
// mandatory project-level input plus a PEP 723 script declaring its own input
// and carrying the unrelated scanned ref.
func writeNoAutoInputsProject(t *testing.T, scriptInput string) string {
	t.Helper()
	dir := t.TempDir()
	script := "# /// script\n#\n# [tool.weft]\n# inputs = [\"" + scriptInput + "\"]\n# ///\n" +
		"from huggingface_hub import snapshot_download\n" +
		"snapshot_download(\"weft-tests/tokenizer-only\", allow_patterns=[\"tokenizer*\"])\n" +
		"print(\"train\")\n"
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("write script: %v", err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".weft.toml"), []byte("inputs = [\""+noAutoProjectInput+"\"]\n"), 0o644); err != nil {
		t.Fatalf("write project config: %v", err)
	}
	return dir
}

// submitNoAutoInputsJob records a real submission without contacting its host.
func submitNoAutoInputsJob(t *testing.T, dir string, suppress bool, cliInputs ...string) int64 {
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
	runNoAutoInputs = suppress

	cmd := newRunTestCommand()
	for _, input := range cliInputs {
		if err := cmd.Flags().Set("input", input); err != nil {
			t.Fatalf("set explicit CLI input: %v", err)
		}
	}
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&out)
	if err := runRun(cmd, []string{"python train.py --base-model " + noAutoScannedCommandID}); err != nil {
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

// assertNoAutoInputsSelection pins the accepted job's consumer-visible input
// contract: the exact declared selection (order included), no best-effort
// provenance (declared inputs stay required and suppressed inference must not
// reappear), and the recorded suppression intent.
func assertNoAutoInputsSelection(t *testing.T, job *db.Job, wantInputs []string) {
	t.Helper()
	if len(job.Inputs) != len(wantInputs) {
		t.Fatalf("persisted inputs = %v, want exactly %v", job.Inputs, wantInputs)
	}
	for i, want := range wantInputs {
		if job.Inputs[i] != want {
			t.Fatalf("persisted inputs = %v, want exactly %v (position %d = %q)", job.Inputs, wantInputs, i, want)
		}
	}
	if len(job.BestEffortInputs) != 0 {
		t.Fatalf("best-effort inputs = %v, want none: declared inputs stay required and suppressed inference must not gain best-effort provenance", job.BestEffortInputs)
	}
	if !job.AutoInputsSuppressed() {
		t.Fatalf("job lost the recorded --no-auto-inputs suppression marker: %+v", job.Metadata)
	}
}

// Consumer-level regression (wb348): an initial `weft run --no-auto-inputs`
// with two explicit pinned hf-file inputs stages exactly the declared
// selection — project declarations stay mandatory, the CLI list replaces the
// script's PEP 723 inputs — while the unrelated Python- and command-scanned
// refs are suppressed. The suppression survives the metadata refresh merge
// path and default plus refresh-source retries without re-inferring.
func TestRunNoAutoInputsPersistsExactDeclaredSelection(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := writeNoAutoInputsProject(t, "hf:weft-tests/large-script-model")
	jobID := submitNoAutoInputsJob(t, dir, true, noAutoPinnedFileA, noAutoPinnedFileB)

	database, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer database.Close()

	load := func() *db.Job {
		t.Helper()
		database, err := db.Open()
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer database.Close()
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job == nil {
			t.Fatalf("load job %d: job=%v err=%v", jobID, job, err)
		}
		return job
	}
	want := []string{noAutoProjectInput, noAutoPinnedFileA, noAutoPinnedFileB}

	submitted := load()
	assertNoAutoInputsSelection(t, submitted, want)
	if !submitted.ScriptInputsReplacedByCLI() {
		t.Fatalf("explicit --input submission lost its CLI replacement marker: %+v", submitted.Metadata)
	}

	// The shared refresh computation backs requeue, restart --refresh-source,
	// and queue edit refresh. It must keep the exact declared selection: no
	// scanned ref re-enters through the refresh merge path.
	if err := ops.RefreshProjectDerivedMetadata(database, submitted); err != nil {
		t.Fatalf("RefreshProjectDerivedMetadata: %v", err)
	}
	assertNoAutoInputsSelection(t, load(), want)

	// Default same-job retry: the suppression marker and selection survive
	// the attempt carry-forward.
	markRetryInputsJobTerminal(t, database, jobID)
	resetRunGlobals(t)
	captureStdout(t, func() {
		if err := restartJob(database, jobID, restartOverrides{}); err != nil {
			t.Fatalf("restartJob: %v", err)
		}
	})
	assertNoAutoInputsSelection(t, load(), want)

	// Refresh-source retry boundary: the job deliberately re-reads current
	// declarations — a changed script input must still stay replaced by the
	// CLI selection — but suppressed inference must not return, neither the
	// old scanned ref nor a newly added one.
	script := "# /// script\n#\n# [tool.weft]\n# inputs = [\"hf:weft-tests/replacement-script-model\"]\n# ///\n" +
		"from huggingface_hub import snapshot_download\n" +
		"snapshot_download(\"weft-tests/newly-added-scan\", allow_patterns=[\"tokenizer*\"])\n" +
		"print(\"train\")\n"
	if err := os.WriteFile(filepath.Join(dir, "train.py"), []byte(script), 0o644); err != nil {
		t.Fatalf("rewrite script: %v", err)
	}
	markRetryInputsJobTerminal(t, database, jobID)
	resetRunGlobals(t)
	captureStdout(t, func() {
		if err := restartJob(database, jobID, restartOverrides{RefreshSource: true}); err != nil {
			t.Fatalf("refresh-source restartJob: %v", err)
		}
	})
	assertNoAutoInputsSelection(t, load(), want)
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attempts != 3 {
		t.Fatalf("attempts = %d, want the submission plus two retries", attempts)
	}
}

// Control: without the flag, an initial run still infers inputs from the
// Python source and the command line, and they are classified best-effort
// (warn-and-continue staging) with the recorded provenance.
func TestRunDefaultInferenceStillAddsScannedRefs(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := t.TempDir()
	writeNoAutoInputsBareScript(t, dir)
	jobID := submitNoAutoInputsJob(t, dir, false)

	want := []string{noAutoScannedPythonRef, noAutoScannedCommandRef}
	database, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer database.Close()
	job, err := db.GetJobByID(database, jobID)
	if err != nil || job == nil {
		t.Fatalf("load job %d: job=%v err=%v", jobID, job, err)
	}
	if !reflect.DeepEqual(job.Inputs, want) {
		t.Fatalf("persisted inputs = %v, want %v", job.Inputs, want)
	}
	if !reflect.DeepEqual(job.BestEffortInputs, want) {
		t.Fatalf("best-effort provenance = %v, want %v", job.BestEffortInputs, want)
	}
	if job.AutoInputsSuppressed() {
		t.Fatalf("default submission recorded a suppression marker: %+v", job.Metadata)
	}
}

// Suppression without any declared inputs is the case the persisted marker
// exists for: the accepted selection is empty, and a later refresh or requeue
// — which rescans the same still-scannable tree — must not rejoin the refs
// the submission declined.
func TestRunNoAutoInputsKeepsEmptySelectionAcrossRefreshAndRequeue(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := t.TempDir()
	writeNoAutoInputsBareScript(t, dir)
	jobID := submitNoAutoInputsJob(t, dir, true)

	database, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer database.Close()

	load := func() *db.Job {
		t.Helper()
		database, err := db.Open()
		if err != nil {
			t.Fatalf("open db: %v", err)
		}
		defer database.Close()
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job == nil {
			t.Fatalf("load job %d: job=%v err=%v", jobID, job, err)
		}
		return job
	}
	assertNoAutoInputsSelection(t, load(), nil)

	// Refresh: the declaration refresh runs, but the tree is still scannable
	// and must stay suppressed.
	if err := ops.RefreshProjectDerivedMetadata(database, load()); err != nil {
		t.Fatalf("RefreshProjectDerivedMetadata: %v", err)
	}
	assertNoAutoInputsSelection(t, load(), nil)

	// Requeue: the same refresh plus a fresh attempt; the marker carries
	// forward and the selection stays empty.
	markRetryInputsJobTerminal(t, database, jobID)
	resetRunGlobals(t)
	result, err := ops.RequeueJob(database, load(), ops.ExecuteOptions{})
	if err != nil {
		t.Fatalf("RequeueJob: %v", err)
	}
	if !result.Success {
		t.Fatalf("RequeueJob result = %+v, want success", result)
	}
	requeued := load()
	assertNoAutoInputsSelection(t, requeued, nil)
	if requeued.Status != db.StatusQueued {
		t.Fatalf("requeued status = %q, want queued", requeued.Status)
	}
	var attempts int
	if err := database.QueryRow(`SELECT COUNT(*) FROM job_attempts WHERE job_id = ?`, jobID).Scan(&attempts); err != nil {
		t.Fatalf("count attempts: %v", err)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want a fresh attempt after the requeue", attempts)
	}
}
