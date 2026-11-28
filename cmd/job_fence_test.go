package cmd

import (
	"bytes"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/spf13/cobra"
)

func runFence(t *testing.T, key string) (jobFenceResult, string, error) {
	t.Helper()
	previous := jobFenceIdempotencyKey
	jobFenceIdempotencyKey = key
	t.Cleanup(func() { jobFenceIdempotencyKey = previous })
	var out bytes.Buffer
	cmd := &cobra.Command{}
	cmd.SetOut(&out)
	err := runJobFence(cmd, nil)
	var result jobFenceResult
	if err == nil {
		if decodeErr := json.Unmarshal(out.Bytes(), &result); decodeErr != nil {
			t.Fatalf("fence output is not JSON: %v\n%s", decodeErr, out.String())
		}
	}
	return result, out.String(), err
}

func TestJobFenceIncludesDurableKeyedIntake(t *testing.T) {
	db.SetupTestDB(t)
	useTempPendingSubmissionsDir(t)
	const key = "wb375-fence-intake"
	pending := beginKeyedRunIntake(io.Discard, idempotencySubmitToken(key), "python train.py", "proj", "")
	if pending == nil {
		t.Fatal("keyed intake was not recorded")
	}
	pending.update("rejected", "host_offline", 0)
	result, _, err := runFence(t, key)
	if err != nil {
		t.Fatal(err)
	}
	if result.APIVersion != jobFenceAPIVersion || result.Intake == nil || result.Intake.Phase != "rejected" || result.Intake.Rejection != "host_offline" {
		t.Fatalf("fence result = %+v, want versioned rejected intake", result)
	}
}

func TestJobFenceAndLookupSurviveUnreadableIntakeRecord(t *testing.T) {
	db.SetupTestDB(t)
	dir := useTempPendingSubmissionsDir(t)
	const key = "wb375-unreadable-intake"
	token := idempotencySubmitToken(key)
	name, ok := pendingSubmissionName(token, true)
	if !ok {
		t.Fatal("keyed intake filename was rejected")
	}
	if err := os.WriteFile(filepath.Join(dir, name+".json"), []byte("{invalid"), 0o600); err != nil {
		t.Fatal(err)
	}
	fenced, _, err := runFence(t, key)
	if err != nil {
		t.Fatalf("fence failed on unreadable intake: %v", err)
	}
	if !fenced.Fenced || fenced.Intake == nil || fenced.Intake.Phase != "unknown" || fenced.Intake.Error != "record_unreadable" {
		t.Fatalf("fence result = %+v, want ledger answer and explicit intake error", fenced)
	}
	lookup, _, err := runLookup(t, key)
	if err != nil || !lookup.Fenced || lookup.Intake == nil || lookup.Intake.Phase != "unknown" || lookup.Intake.Error != "record_unreadable" {
		t.Fatalf("lookup result = %+v, err=%v; want ledger answer and explicit intake error", lookup, err)
	}
}

func TestJobFenceFencesAnUnboundKeyIdempotently(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	const key = "never-submitted"
	for attempt := 1; attempt <= 2; attempt++ {
		result, out, err := runFence(t, key)
		if err != nil {
			t.Fatalf("fence attempt %d: %v", attempt, err)
		}
		if result.APIVersion != jobFenceAPIVersion || result.IdempotencyKey != key || !result.Fenced || result.Receipt != nil {
			t.Fatalf("fence attempt %d = %s, want fenced:true with no receipt", attempt, out)
		}
	}
	fenced, err := db.IsSubmitTokenFenced(database, idempotencySubmitToken(key))
	if err != nil || !fenced {
		t.Fatalf("IsSubmitTokenFenced = %t, %v; want true", fenced, err)
	}
	lookup, _, err := runLookup(t, key)
	if err != nil {
		t.Fatalf("lookup: %v", err)
	}
	if lookup.Found || !lookup.Fenced {
		t.Fatalf("lookup of a fenced key = %+v, want found=false fenced=true", lookup)
	}
}

func TestJobFenceReportsTheJobABoundKeyAlreadyHolds(t *testing.T) {
	database := db.SetupTestDBWithOpen(t)
	const key = "task-bound"
	jobID, err := db.RecordQueued(database, "studio", "/tmp/proj", "echo hi", "keyed")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.SetJobSubmitToken(database, jobID, idempotencySubmitToken(key)); err != nil {
		t.Fatal(err)
	}

	result, out, err := runFence(t, key)
	if err != nil {
		t.Fatalf("fence: %v", err)
	}
	if result.Fenced || result.Receipt == nil || result.Receipt.JobID != ids.FormatJobID(jobID) ||
		result.Receipt.APIVersion != runReceiptAPIVersion {
		t.Fatalf("fence of a bound key = %s, want fenced:false with job %d's receipt", out, jobID)
	}
	fenced, err := db.IsSubmitTokenFenced(database, idempotencySubmitToken(key))
	if err != nil || fenced {
		t.Fatalf("IsSubmitTokenFenced = %t, %v; a bound key must not be fenced", fenced, err)
	}
}

func TestJobFenceRejectsInvalidKeys(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	for _, key := range []string{"", "  ", strings.Repeat("k", 201), "two\nlines"} {
		if _, out, err := runFence(t, key); err == nil || out != "" {
			t.Fatalf("fence of %q: err=%v out=%q, want a usage error and no output", key, err, out)
		}
	}
}
func TestRunRejectsFencedIdempotencyKey(t *testing.T) {
	resetRunGlobals(t)
	database := db.SetupTestDBWithOpen(t)
	const key = "fenced-run-key"
	if _, found, err := db.FenceSubmitToken(database, idempotencySubmitToken(key), time.Now()); err != nil || found {
		t.Fatalf("FenceSubmitToken = found %t, err %v", found, err)
	}
	previousKey, previousJSON := runIdempotencyKey, runJSON
	t.Cleanup(func() { runIdempotencyKey, runJSON = previousKey, previousJSON })
	runIdempotencyKey = key
	runJSON = true
	cmd := newRunTestCommand()
	var out, progress bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&progress)
	err := runRun(cmd, []string{"echo fenced"})
	if err == nil {
		t.Fatal("runRun accepted a fenced idempotency key")
	}
	var receipt runSubmissionReceipt
	if decodeErr := json.Unmarshal(out.Bytes(), &receipt); decodeErr != nil {
		t.Fatalf("run output is not a JSON receipt: %v\n%s", decodeErr, out.String())
	}
	if receipt.PlacementDecision != "not_accepted" || receipt.Rejection == nil || receipt.Rejection.Code != "idempotency_key_fenced" {
		t.Fatalf("run receipt = %+v, want fenced not_accepted rejection", receipt)
	}
	var jobs int
	if err := database.QueryRow(`SELECT COUNT(*) FROM jobs`).Scan(&jobs); err != nil {
		t.Fatalf("count jobs: %v", err)
	}
	if jobs != 0 {
		t.Fatalf("jobs recorded = %d, want 0", jobs)
	}
}

// executeJobJSONCommand runs `weft job <sub> --idempotency-key key` through the
// root command, with --json appended when withJSON is set, and returns stdout.
func executeJobJSONCommand(t *testing.T, sub, key string, withJSON bool) string {
	t.Helper()
	args := []string{"job", sub, "--idempotency-key", key}
	if withJSON {
		args = append(args, "--json")
	}
	var out, errOut bytes.Buffer
	rootCmd.SetArgs(args)
	rootCmd.SetOut(&out)
	rootCmd.SetErr(&errOut)
	t.Cleanup(func() {
		rootCmd.SetArgs(nil)
		rootCmd.SetOut(nil)
		rootCmd.SetErr(nil)
		for _, cmd := range []*cobra.Command{jobFenceCmd, jobLookupCmd} {
			_ = cmd.Flags().Set("json", "false")
		}
	})
	if err := rootCmd.Execute(); err != nil {
		t.Fatalf("weft %s: %v\n%s", strings.Join(args, " "), err, errOut.String())
	}
	return out.String()
}

// TestJobFenceAndLookupAcceptJSONFlag: both commands always print JSON, and
// --json is accepted without changing a byte of it.
func TestJobFenceAndLookupAcceptJSONFlag(t *testing.T) {
	db.SetupTestDBWithOpen(t)
	const key = "json-flag-key"
	for _, sub := range []string{"fence", "lookup"} {
		plain := executeJobJSONCommand(t, sub, key, false)
		flagged := executeJobJSONCommand(t, sub, key, true)
		if plain == "" || plain != flagged {
			t.Fatalf("weft job %s output with --json = %q, without = %q; want identical JSON", sub, flagged, plain)
		}
	}
}
