package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/spf13/cobra"
)

var pendingIdentityTokenPattern = regexp.MustCompile(`submission identity: (\S+) `)

// useTempPendingSubmissionsDir points the durable pending-submission record at
// a scratch directory for the test's duration.
func useTempPendingSubmissionsDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	previous := pendingRunSubmissionsDir
	pendingRunSubmissionsDir = func() (string, error) { return dir, nil }
	t.Cleanup(func() { pendingRunSubmissionsDir = previous })
	return dir
}

// recordQueuedJobFunc mirrors the recordQueuedJobMutationFunc signature so
// tests can wrap the admission boundary.
type recordQueuedJobFunc func(context.Context, *sql.DB, ops.QueueJobParams) (int64, error)

// runUnkeyedHostSubmission performs a real unkeyed `weft run --host host-alpha
// --no-sync` submission and returns the command's stdout and stderr separately,
// so tests can pin the versioned-JSON stdout contract while the identity note
// travels on stderr. wrapRecord, when non-nil, wraps the admission boundary so
// tests can observe the moment a job is recorded.
func runUnkeyedHostSubmission(t *testing.T, jsonOutput bool, wrapRecord func(recordQueuedJobFunc) recordQueuedJobFunc) (string, string) {
	t.Helper()
	inventory.UseTestHosts(t)
	resetRunGlobals(t)
	origEnsure := ensureDaemonStartedFunc
	t.Cleanup(func() { ensureDaemonStartedFunc = origEnsure })
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	origRecord := recordQueuedJobMutationFunc
	t.Cleanup(func() { recordQueuedJobMutationFunc = origRecord })
	recordFn := recordQueuedJobFunc(func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	})
	if wrapRecord != nil {
		recordFn = wrapRecord(recordFn)
	}
	recordQueuedJobMutationFunc = recordFn
	previousKey, previousJSON := runIdempotencyKey, runJSON
	t.Cleanup(func() { runIdempotencyKey, runJSON = previousKey, previousJSON })
	runIdempotencyKey, runJSON = "", jsonOutput

	runHost = "host-alpha"
	runNoSync = true
	runDir = t.TempDir()

	cmd := newRunTestCommand()
	var out, errOut bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&errOut)
	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("unkeyed submission: %v\nstdout:\n%s\nstderr:\n%s", err, out.String(), errOut.String())
	}
	return out.String(), errOut.String()
}

// runSubmitTokenLookup drives `weft job lookup --submit-token TOKEN`.
func runSubmitTokenLookup(t *testing.T, token string) (jobLookupResult, string, error) {
	t.Helper()
	previousKey, previousToken := jobLookupIdempotencyKey, jobLookupSubmitToken
	jobLookupIdempotencyKey, jobLookupSubmitToken = "", token
	t.Cleanup(func() { jobLookupIdempotencyKey, jobLookupSubmitToken = previousKey, previousToken })
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	err := runJobLookup(cmd, nil)
	var result jobLookupResult
	if err == nil {
		if decodeErr := json.Unmarshal(out.Bytes(), &result); decodeErr != nil {
			t.Fatalf("lookup output is not JSON: %v\n%s", decodeErr, out.String())
		}
	}
	return result, out.String(), err
}

// pendingSubmissionRecordPaths lists the durable records currently on disk.
func pendingSubmissionRecordPaths(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("read pending submissions dir: %v", err)
	}
	var paths []string
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".json") {
			paths = append(paths, filepath.Join(dir, entry.Name()))
		}
	}
	return paths
}

// TestRunUnkeyedSubmissionExposesRecoverableIdentityBeforeAdmission is the
// wb247 regression: an unkeyed `weft run` must expose and persist its
// submission identity before the submission is admitted, so a client killed
// between "submitting" and the acknowledged job ID can reconcile custody from
// the ledger without replaying the original. A completed command removes the
// record and binds the exact token it printed.
func TestRunUnkeyedSubmissionExposesRecoverableIdentityBeforeAdmission(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	dir := useTempPendingSubmissionsDir(t)

	// Snapshot the durable record at the moment of admission: identity must
	// already be recoverable before anything is recorded.
	var recordsAtAdmission []pendingRunSubmissionRecord
	wrapRecord := func(next recordQueuedJobFunc) recordQueuedJobFunc {
		return func(ctx context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
			for _, path := range pendingSubmissionRecordPaths(t, dir) {
				data, readErr := os.ReadFile(path)
				if readErr != nil {
					t.Fatalf("read durable record at admission: %v", readErr)
				}
				var record pendingRunSubmissionRecord
				if decodeErr := json.Unmarshal(data, &record); decodeErr != nil {
					t.Fatalf("durable record at admission is not versioned JSON: %v", decodeErr)
				}
				recordsAtAdmission = append(recordsAtAdmission, record)
			}
			return next(ctx, database, params)
		}
	}

	_, errOut := runUnkeyedHostSubmission(t, false, wrapRecord)

	match := pendingIdentityTokenPattern.FindStringSubmatch(errOut)
	if match == nil {
		t.Fatalf("stderr carries no submission identity:\n%s", errOut)
	}
	token := match[1]
	if !strings.HasPrefix(token, "run-") {
		t.Fatalf("submission identity %q is not the auto-generated run token form", token)
	}
	if !strings.Contains(errOut, "weft job lookup --submit-token "+token) {
		t.Fatalf("stderr does not name the reconciliation surface:\n%s", errOut)
	}
	if len(recordsAtAdmission) != 1 {
		t.Fatalf("durable records at admission = %d, want exactly one written before admission", len(recordsAtAdmission))
	}
	if recordsAtAdmission[0].APIVersion != pendingSubmissionAPIVersion || recordsAtAdmission[0].SubmitToken != token {
		t.Fatalf("durable record at admission = %+v, want the versioned record for token %s", recordsAtAdmission[0], token)
	}

	// A completed command resolves custody: the record is gone and the ledger
	// binds the exact token that was preprinted.
	if remaining := pendingSubmissionRecordPaths(t, dir); len(remaining) != 0 {
		t.Fatalf("completed command left durable records behind: %v", remaining)
	}
	readDB, err := db.Open()
	if err != nil {
		t.Fatalf("open db: %v", err)
	}
	defer readDB.Close()
	jobID, found, err := db.FindJobIDBySubmitToken(readDB, token)
	if err != nil || !found {
		t.Fatalf("preprinted token is not bound in the ledger (found=%t, err=%v)", found, err)
	}
	var jobs int
	if err := readDB.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&jobs); err != nil {
		t.Fatal(err)
	}
	if jobs != 1 {
		t.Fatalf("jobs after unkeyed submission = %d, want creation exactly once", jobs)
	}

	// Identity recovery: the preprinted token reconciles to the admitted job.
	lookup, out, err := runSubmitTokenLookup(t, token)
	if err != nil {
		t.Fatalf("submit-token lookup: %v\n%s", err, out)
	}
	if !lookup.Found || lookup.Fenced || lookup.SubmitToken != token || lookup.IdempotencyKey != "" {
		t.Fatalf("lookup = %+v, want found for submit token %s only", lookup, token)
	}
	if lookup.Receipt == nil || lookup.Receipt.JobID != ids.FormatJobID(jobID) {
		t.Fatalf("lookup receipt = %+v, want the receipt for job %d", lookup.Receipt, jobID)
	}
}

// TestRunUnkeyedJSONSubmissionKeepsStdoutVersioned: the preprinted identity
// travels on stderr only; `weft run --json` stdout stays a single versioned
// receipt.
func TestRunUnkeyedJSONSubmissionKeepsStdoutVersioned(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	useTempPendingSubmissionsDir(t)

	stdout, errOut := runUnkeyedHostSubmission(t, true, nil)

	if strings.Contains(stdout, "submission identity") || strings.Contains(stdout, "submit-token") {
		t.Fatalf("identity note leaked into versioned JSON stdout:\n%s", stdout)
	}
	if !strings.Contains(errOut, "submission identity: run-") {
		t.Fatalf("stderr lost the preprinted identity:\n%s", errOut)
	}
	decoder := json.NewDecoder(strings.NewReader(stdout))
	var receipt runSubmissionReceipt
	if err := decoder.Decode(&receipt); err != nil {
		t.Fatalf("stdout is not a single versioned JSON receipt: %v\n%s", err, stdout)
	}
	if receipt.APIVersion != runReceiptAPIVersion || receipt.JobID == "" {
		t.Fatalf("receipt = %+v, want the versioned accepted receipt", receipt)
	}
}

// TestPendingSubmissionRecordLifecycle pins the record's custody semantics:
// it survives only a client that dies before a verdict, a resolve (normal
// completion or refusal) removes it, and recording failures never block the
// identity from being preprinted.
func TestPendingSubmissionRecordLifecycle(t *testing.T) {
	dir := useTempPendingSubmissionsDir(t)

	var notice bytes.Buffer
	pending := beginRunPendingSubmission(&notice, "run-test-token", "python train.py", "proj", "desc")
	if pending == nil {
		t.Fatal("beginRunPendingSubmission did not record the identity")
	}
	if !strings.Contains(notice.String(), "submission identity: run-test-token") ||
		!strings.Contains(notice.String(), "weft job lookup --submit-token run-test-token") {
		t.Fatalf("identity notice = %q", notice.String())
	}
	paths := pendingSubmissionRecordPaths(t, dir)
	if len(paths) != 1 {
		t.Fatalf("records on disk = %v, want the one pending record", paths)
	}
	data, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	var record pendingRunSubmissionRecord
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatalf("record is not JSON: %v", err)
	}
	if record.APIVersion != pendingSubmissionAPIVersion || record.SubmitToken != "run-test-token" || record.Command != "python train.py" {
		t.Fatalf("record = %+v", record)
	}

	// An interrupted client never reaches resolve: the record survives.
	// (No resolve call here — asserted by the file still existing above.)

	// Reaching a verdict resolves custody and removes the record, repeatedly
	// and from a nil receiver.
	pending.resolve()
	pending.resolve()
	if remaining := pendingSubmissionRecordPaths(t, dir); len(remaining) != 0 {
		t.Fatalf("resolved records remained: %v", remaining)
	}
	var nilPending *pendingRunSubmission
	nilPending.resolve()

	// A state directory that cannot hold the record must not block or swallow
	// the identity: the token is still preprinted, with the record marked
	// unavailable.
	blocked := t.TempDir()
	blocker := filepath.Join(blocked, "not-a-dir")
	if err := os.WriteFile(blocker, []byte("a file, not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}
	previous := pendingRunSubmissionsDir
	pendingRunSubmissionsDir = func() (string, error) { return filepath.Join(blocker, "pending-submissions"), nil }
	t.Cleanup(func() { pendingRunSubmissionsDir = previous })
	var fallback bytes.Buffer
	if pending := beginRunPendingSubmission(&fallback, "run-unstored", "cmd", "", ""); pending != nil {
		t.Fatal("unwritable record dir returned a record")
	}
	if !strings.Contains(fallback.String(), "submission identity: run-unstored") {
		t.Fatalf("fallback notice = %q", fallback.String())
	}
}

func TestKeyedRunIntakeLookupSurvivesInterruptionAndTracksVerdicts(t *testing.T) {
	db.SetupTestDB(t)
	useTempPendingSubmissionsDir(t)
	const key = "wb375/key-with-slash"
	token := idempotencySubmitToken(key)
	pending := beginKeyedRunIntake(io.Discard, token, "python train.py", "proj", "desc")
	if pending == nil {
		t.Fatal("keyed intake did not persist received")
	}
	lookup, _, err := runLookup(t, key)
	if err != nil || lookup.Intake == nil || lookup.Intake.Phase != "received" {
		t.Fatalf("lookup after interrupted received phase = %+v, err=%v", lookup, err)
	}

	pending.update("capturing_payload", "", 0)
	lookup, _, err = runLookup(t, key)
	if err != nil || lookup.Intake == nil || lookup.Intake.Phase != "capturing_payload" {
		t.Fatalf("lookup during payload capture = %+v, err=%v", lookup, err)
	}

	pending.update("admitted", "", 42)
	lookup, _, err = runLookup(t, key)
	if err != nil || lookup.Intake == nil || lookup.Intake.Phase != "admitted" || lookup.Intake.JobID != 42 {
		t.Fatalf("lookup after admission = %+v, err=%v", lookup, err)
	}

	const rejectedKey = "wb375-rejected"
	rejected := beginKeyedRunIntake(io.Discard, idempotencySubmitToken(rejectedKey), "python fail.py", "proj", "")
	rejected.update("rejected", "source_pin_failed", 0)
	lookup, _, err = runLookup(t, rejectedKey)
	if err != nil || lookup.Intake == nil || lookup.Intake.Phase != "rejected" || lookup.Intake.Rejection != "source_pin_failed" {
		t.Fatalf("lookup after rejection = %+v, err=%v", lookup, err)
	}
}

func TestKeyedRunSubmissionAdmitsAndDeduplicatesWithoutReplacingIntake(t *testing.T) {
	database := db.SetupTestDB(t)
	database.Close()
	intakeDir := useTempPendingSubmissionsDir(t)
	inventory.UseTestHosts(t)
	resetRunGlobals(t)
	origEnsure := ensureDaemonStartedFunc
	t.Cleanup(func() { ensureDaemonStartedFunc = origEnsure })
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	previousKey, previousJSON := runIdempotencyKey, runJSON
	t.Cleanup(func() { runIdempotencyKey, runJSON = previousKey, previousJSON })
	runIdempotencyKey, runJSON = "wb375-keyed-success", true
	runHost, runNoSync, runDir = "host-alpha", true, t.TempDir()
	cmd := newRunTestCommand()
	var out bytes.Buffer
	cmd.SetOut(&out)
	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("keyed submission: %v\n%s", err, out.String())
	}
	first := out.String()
	paths := pendingSubmissionRecordPaths(t, intakeDir)
	if len(paths) != 1 {
		t.Fatalf("keyed intake records = %v, want one", paths)
	}
	recordBytes, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	var stale pendingRunSubmissionRecord
	if err := json.Unmarshal(recordBytes, &stale); err != nil {
		t.Fatal(err)
	}
	stale.Phase, stale.JobID = "capturing_payload", 0
	recordBytes, err = json.Marshal(stale)
	if err != nil {
		t.Fatal(err)
	}
	if err := writePendingSubmissionFile(paths[0], recordBytes); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	cmd = newRunTestCommand()
	cmd.SetOut(&out)
	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("deduplicated keyed retry: %v\n%s", err, out.String())
	}
	var firstReceipt, retryReceipt runSubmissionReceipt
	if err := json.Unmarshal([]byte(first), &firstReceipt); err != nil {
		t.Fatalf("first receipt: %v\n%s", err, first)
	}
	if err := json.Unmarshal(out.Bytes(), &retryReceipt); err != nil {
		t.Fatalf("retry receipt: %v\n%s", err, out.String())
	}
	if !retryReceipt.Deduplicated || retryReceipt.JobID != firstReceipt.JobID {
		t.Fatalf("deduplicated retry receipt = %+v, first = %+v", retryReceipt, firstReceipt)
	}
	lookup, _, err := runLookup(t, "wb375-keyed-success")
	if err != nil || lookup.Intake == nil || lookup.Intake.Phase != "admitted" || lookup.Intake.JobID == 0 || ids.FormatJobID(lookup.Intake.JobID) != firstReceipt.JobID {
		t.Fatalf("keyed lookup intake = %+v, err=%v; receipt=%+v", lookup.Intake, err, firstReceipt)
	}
	// A terminal record from a different prior binding must still retain an
	// update handle so a ledger-confirmed dedup refreshes its authoritative ID.
	recordBytes, err = os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(recordBytes, &stale); err != nil {
		t.Fatal(err)
	}
	stale.Phase, stale.JobID = "admitted", 999
	recordBytes, err = json.Marshal(stale)
	if err != nil {
		t.Fatal(err)
	}
	if err := writePendingSubmissionFile(paths[0], recordBytes); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	cmd = newRunTestCommand()
	cmd.SetOut(&out)
	if err := runRun(cmd, []string{"python train.py"}); err != nil {
		t.Fatalf("deduplicated keyed retry after stale terminal record: %v\n%s", err, out.String())
	}
	var staleRetryReceipt runSubmissionReceipt
	if err := json.Unmarshal(out.Bytes(), &staleRetryReceipt); err != nil || !staleRetryReceipt.Deduplicated || staleRetryReceipt.JobID != firstReceipt.JobID {
		t.Fatalf("stale-terminal retry receipt = %+v, err=%v; want dedup of %s", staleRetryReceipt, err, firstReceipt.JobID)
	}
	lookup, _, err = runLookup(t, "wb375-keyed-success")
	if err != nil || lookup.Intake == nil || lookup.Intake.Phase != "admitted" || ids.FormatJobID(lookup.Intake.JobID) != firstReceipt.JobID {
		t.Fatalf("stale terminal keyed intake = %+v, err=%v; receipt=%+v", lookup.Intake, err, firstReceipt)
	}

	const fencedKey = "wb375-keyed-fenced"
	ledger, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	tx, err := ledger.Begin()
	if err != nil {
		ledger.Close()
		t.Fatal(err)
	}
	if _, _, err := db.FenceSubmitToken(tx, idempotencySubmitToken(fencedKey), time.Now()); err != nil {
		tx.Rollback()
		ledger.Close()
		t.Fatal(err)
	}
	if err := tx.Commit(); err != nil {
		ledger.Close()
		t.Fatal(err)
	}
	ledger.Close()
	runIdempotencyKey = fencedKey
	cmd = newRunTestCommand()
	out.Reset()
	cmd.SetOut(&out)
	if err := runRun(cmd, []string{"python rejected.py"}); err == nil || !strings.Contains(err.Error(), "fenced") {
		t.Fatalf("fenced keyed submission error = %v, want a fence refusal", err)
	}
	lookup, _, err = runLookup(t, fencedKey)
	if err != nil || lookup.Intake == nil || lookup.Intake.Phase != "rejected" || lookup.Intake.Rejection != "idempotency_key_fenced" {
		t.Fatalf("fenced keyed lookup intake = %+v, err=%v", lookup.Intake, err)
	}
}

func TestSubmitTokenLookupValidation(t *testing.T) {
	db.SetupTestDB(t)

	if _, _, err := runSubmitTokenLookup(t, ""); err == nil {
		t.Fatal("lookup without any identity succeeded")
	}
	previousKey, previousToken := jobLookupIdempotencyKey, jobLookupSubmitToken
	jobLookupIdempotencyKey, jobLookupSubmitToken = "some-key", "run-some-token"
	t.Cleanup(func() { jobLookupIdempotencyKey, jobLookupSubmitToken = previousKey, previousToken })
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	if err := runJobLookup(cmd, nil); err == nil {
		t.Fatal("lookup with both identities succeeded")
	}
	if out.Len() != 0 {
		t.Fatalf("invalid lookup printed a result: %q", out.String())
	}
}

// TestSubmitTokenLookupReportsConfirmedAbsence: an unknown token is a
// confirmed not-found from one ledger snapshot, never an assertion that an
// interrupted submission was rejected.
func TestSubmitTokenLookupReportsConfirmedAbsence(t *testing.T) {
	db.SetupTestDB(t)
	result, out, err := runSubmitTokenLookup(t, "run-never-minted")
	if err != nil {
		t.Fatalf("lookup: %v\n%s", err, out)
	}
	if result.Found || result.Fenced || result.Receipt != nil || result.SubmitToken != "run-never-minted" {
		t.Fatalf("lookup of an unknown token = %+v, want confirmed absence with no receipt", result)
	}
}
