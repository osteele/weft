package cmd

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/spf13/cobra"
)

func runLookup(t *testing.T, key string) (jobLookupResult, string, error) {
	t.Helper()
	previous := jobLookupIdempotencyKey
	jobLookupIdempotencyKey = key
	t.Cleanup(func() { jobLookupIdempotencyKey = previous })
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

func TestJobLookupFindsSubmissionByIdempotencyKey(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	const key = "task-6011eeab"
	jobID, err := db.RecordQueued(database, "studio", "/tmp/proj", "echo hi", "keyed")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobSubmitToken(database, jobID, idempotencySubmitToken(key)); err != nil {
		t.Fatal(err)
	}

	result, _, err := runLookup(t, key)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if result.APIVersion != jobLookupAPIVersion || !result.Found || result.IdempotencyKey != key {
		t.Fatalf("lookup result = %+v", result)
	}
	if result.Receipt == nil || result.Receipt.JobID != ids.FormatJobID(jobID) ||
		!result.Receipt.Deduplicated || result.Receipt.APIVersion != runReceiptAPIVersion {
		t.Fatalf("receipt = %+v, want the deduplicated run receipt for job %d", result.Receipt, jobID)
	}
}

func TestJobLookupReportsConfirmedAbsence(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	result, _, err := runLookup(t, "never-submitted")
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if result.Found || result.Receipt != nil || result.APIVersion != jobLookupAPIVersion {
		t.Fatalf("lookup of an unknown key = %+v, want found=false with no receipt", result)
	}
}

// TestJobLookupFailureIsNotAbsence: a lookup that cannot read the ledger must
// fail rather than report found=false, or a caller would resubmit or abandon
// a job that exists.
func TestJobLookupFailureIsNotAbsence(t *testing.T) {
	dir := t.TempDir()
	unreadable := filepath.Join(dir, "no-such-dir", "jobs.db")
	if err := os.WriteFile(filepath.Join(dir, "no-such-dir"), []byte("a file, not a directory"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(db.SetDBPath(unreadable))
	_, out, err := runLookup(t, "any")
	if err == nil {
		t.Fatalf("lookup against an unreadable ledger succeeded with %q", out)
	}
	if out != "" {
		t.Fatalf("failed lookup printed a result: %q", out)
	}
}

// TestRunRecordsTheTokenLookupSearches: `weft run --idempotency-key` and the
// lookup must agree on the stored token, or every lookup reports absence.
func TestRunRecordsTheTokenLookupSearches(t *testing.T) {
	source, err := os.ReadFile("run.go")
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(source, []byte("submitToken = idempotencySubmitToken(runIdempotencyKey)")) {
		t.Fatal("weft run no longer derives its submit token with idempotencySubmitToken")
	}
}

// TestJobLookupByTokenOmitsPhaselessIntake: an unkeyed in-flight submission
// records no intake phase, so token-mode lookup must not emit an intake object
// that contradicts the documented phase enum.
func TestJobLookupByTokenOmitsPhaselessIntake(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	useTempPendingSubmissionsDir(t)
	const token = "run-1d2c3a90-6b1e-4f0e-9f8a-5f3b2c1d0e9f"
	pending := beginRunPendingSubmission(io.Discard, token, "python train.py", "proj", "")
	t.Cleanup(pending.resolve)

	previous := jobLookupSubmitToken
	jobLookupSubmitToken = token
	t.Cleanup(func() { jobLookupSubmitToken = previous })
	result, out, err := runLookup(t, "")
	if err != nil {
		t.Fatalf("token lookup: %v", err)
	}
	if result.Intake != nil {
		t.Fatalf("token-mode lookup emitted intake %+v; want none for an unkeyed record\n%s", result.Intake, out)
	}
}
