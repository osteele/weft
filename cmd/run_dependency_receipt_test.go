package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/edge"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/queueblock"
)

// dependencyJSONSubmission drives `weft run --json --after` (or --after-any)
// against an isolated seeded ledger and returns the command's stdout and
// stderr separately, so tests can pin the one-native-receipt stdout contract
// while progress and recovery notes travel on stderr. host and tags select the
// admission route: host-alpha queues the dependent on the producer's host;
// the rental tag with no host records the dependent unplaced. Tests that
// submit without an idempotency key call useTempPendingSubmissionsDir
// themselves before this helper. An optional final writerOverride replaces
// the command's stdout writer (used to simulate acknowledgement failures).
func dependencyJSONSubmission(t *testing.T, key, afterFlag string, afterID int64, host string, tags []string, writerOverride ...io.Writer) (string, string, error) {
	t.Helper()
	inventory.UseTestHosts(t)
	resetRunGlobals(t)
	runDir = t.TempDir()
	runHost, runTags, runNoSync = host, tags, true
	previousJSON, previousKey := runJSON, runIdempotencyKey
	runJSON, runIdempotencyKey = true, key
	t.Cleanup(func() { runJSON, runIdempotencyKey = previousJSON, previousKey })
	switch afterFlag {
	case "after-any":
		runAfterAnyRaw = []string{strconv.FormatInt(afterID, 10)}
	default:
		runAfterRaw = []string{strconv.FormatInt(afterID, 10)}
	}
	previousProbe := validateRentalJobImageFunc
	validateRentalJobImageFunc = func(context.Context, *config.Config, string, string) error { return nil }
	t.Cleanup(func() { validateRentalJobImageFunc = previousProbe })

	command := newRunTestCommand()
	var stdout, stderr bytes.Buffer
	command.SetOut(&stdout)
	if len(writerOverride) > 0 && writerOverride[0] != nil {
		command.SetOut(writerOverride[0])
	}
	command.SetErr(&stderr)
	err := runRun(command, []string{"python train.py"})
	return stdout.String(), stderr.String(), err
}

// decodeSingleRunReceipt rejects progress text and multiple JSON documents.
func decodeSingleRunReceipt(t *testing.T, stdout string) runSubmissionReceipt {
	t.Helper()
	var receipt runSubmissionReceipt
	if err := json.Unmarshal([]byte(stdout), &receipt); err != nil {
		t.Fatalf("stdout is not a versioned JSON receipt: %v\n%s", err, stdout)
	}
	if receipt.APIVersion != runReceiptAPIVersion {
		t.Fatalf("receipt api_version = %q, want %q", receipt.APIVersion, runReceiptAPIVersion)
	}
	return receipt
}

// jsonSubmittedDependent reads the dependent a JSON submission admitted: the
// one ledger row beyond the seeded producer (job 123).
func jsonSubmittedDependent(t *testing.T, database *sql.DB) *db.Job {
	t.Helper()
	var dependentID int64
	if err := database.QueryRow(`SELECT id FROM jobs WHERE id <> 123`).Scan(&dependentID); err != nil {
		t.Fatalf("read dependent: %v", err)
	}
	job, err := db.GetJobByID(database, dependentID)
	if err != nil || job == nil {
		t.Fatalf("load dependent %d: job=%v err=%v", dependentID, job, err)
	}
	return job
}

// TestRunDependencyJSONReceiptNamesAdmittedDependent (wb347): a hub-local
// dependency submission with --json prints exactly one native receipt whose
// job identity, host, source pin and dispatch mode are read back from the
// persisted dependent — never from the in-flight request — and the recorded
// dependency keeps its requested semantics: --after stays wait-for-success
// and --after-any stays wait-for-completion.
func TestRunDependencyJSONReceiptNamesAdmittedDependent(t *testing.T) {
	const key = "dep-json-receipt"
	for _, route := range []string{"host-alpha", "unplaced"} {
		for _, tt := range []struct {
			name, afterFlag, wantDispatch string
			allowFailure                  bool
		}{
			{name: "after waits for success", afterFlag: "after", wantDispatch: "pinned_inventory_manifest"},
			{name: "after-any waits for completion", afterFlag: "after-any", wantDispatch: "pinned_inventory_manifest", allowFailure: true},
		} {
			t.Run(route+"/"+tt.name, func(t *testing.T) {
				database := dependencyQueueTestDB(t, 123)
				database.Close()

				host, tags := "host-alpha", []string(nil)
				if route == "unplaced" {
					host, tags = "", []string{db.TagRental}
					tt.wantDispatch = "pending_placement"
				}
				stdout, stderr, err := dependencyJSONSubmission(t, key, tt.afterFlag, 123, host, tags)
				if err != nil {
					t.Fatalf("dependency submission: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
				}
				receipt := decodeSingleRunReceipt(t, stdout)

				readDB, err := db.Open()
				if err != nil {
					t.Fatal(err)
				}
				defer readDB.Close()
				dependent := jsonSubmittedDependent(t, readDB)

				if receipt.JobID != ids.FormatJobID(dependent.ID) {
					t.Fatalf("receipt job %q, want the persisted dependent %s", receipt.JobID, ids.FormatJobID(dependent.ID))
				}
				if receipt.PlacementDecision != "queued" || receipt.AcceptedImmediately || receipt.Deduplicated || receipt.Rejection != nil {
					t.Fatalf("accepted dependent receipt = %+v", receipt)
				}
				if receipt.IdempotencyKey != key {
					t.Fatalf("receipt lost the caller key: %+v", receipt)
				}
				// The persisted dependency contract: exactly the requested
				// prerequisite with its requested completion semantics. No
				// after-any substitution into a success dependency.
				dependencies := queueblock.ParseJobDependencies(dependent.DepSpec)
				if len(dependencies) != 1 || dependencies[0].JobID != 123 || dependencies[0].AllowFailure != tt.allowFailure {
					t.Fatalf("dep_spec %q decoded %+v, want [123 allowFailure=%t]", dependent.DepSpec, dependencies, tt.allowFailure)
				}
				if route == "host-alpha" {
					if dependent.Host != "host-alpha" || receipt.SelectedHost != "host-alpha" {
						t.Fatalf("dependent host = %q, receipt host = %q, want host-alpha", dependent.Host, receipt.SelectedHost)
					}
				} else if dependent.Host != "" || receipt.SelectedHost != "" {
					t.Fatalf("unplaced dependent host = %q, receipt host = %q, want empty", dependent.Host, receipt.SelectedHost)
				}
				// Source facts come from the persisted pin.
				if dependent.Metadata == nil || dependent.Metadata.Source == nil || dependent.Metadata.Source.Pin == nil {
					t.Fatalf("dependent lost its pinned source: %+v", dependent.Metadata)
				}
				if receipt.SourcePin != dependent.Metadata.Source.Pin.Hash {
					t.Fatalf("receipt source pin %q, want persisted %q", receipt.SourcePin, dependent.Metadata.Source.Pin.Hash)
				}
				if receipt.SourceIdentityKind != db.SourceIdentityManifestV2 || receipt.ExecutionSource == nil {
					t.Fatalf("receipt lost the pinned source identity: %+v", receipt)
				}
				if receipt.ExecutionSource.DispatchMode != tt.wantDispatch {
					t.Fatalf("dispatch mode = %q, want %q for %s", receipt.ExecutionSource.DispatchMode, tt.wantDispatch, route)
				}
				if jobs := countJobs(t, readDB); jobs != 2 {
					t.Fatalf("jobs after submission = %d, want producer plus exactly one dependent", jobs)
				}
			})
		}
	}
}

// TestRunDependencyJSONDuplicateReceiptKeepsIdentity (wb347): resubmitting a
// dependency submission under the same idempotency key returns the recorded
// job in a deduplicated receipt instead of queueing a second dependent, and
// the recorded identity, dependency semantics and attempt count are untouched.
func TestRunDependencyJSONDuplicateReceiptKeepsIdentity(t *testing.T) {
	database := dependencyQueueTestDB(t, 123)
	database.Close()

	const key = "dep-json-duplicate"
	stdout, stderr, err := dependencyJSONSubmission(t, key, "after", 123, "host-alpha", nil)
	if err != nil {
		t.Fatalf("first submission: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	first := decodeSingleRunReceipt(t, stdout)

	stdout, stderr, err = dependencyJSONSubmission(t, key, "after", 123, "host-alpha", nil)
	if err != nil {
		t.Fatalf("duplicate submission: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	second := decodeSingleRunReceipt(t, stdout)

	if !second.Deduplicated || second.AcceptedImmediately || second.PlacementDecision != "deduplicated" || second.Rejection != nil {
		t.Fatalf("duplicate receipt = %+v, want deduplicated without a rejection", second)
	}
	if second.JobID != first.JobID || second.IdempotencyKey != key {
		t.Fatalf("duplicate receipt = %+v, want the recorded job %s under key %q", second, first.JobID, key)
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	jobID, depSpec, attempts := keyedDependencyJob(t, readDB, key)
	if ids.FormatJobID(jobID) != first.JobID {
		t.Fatalf("duplicate bound job %d, want the recorded %s", jobID, first.JobID)
	}
	if depSpec != "123" {
		t.Fatalf("dep_spec = %q, want 123", depSpec)
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want the single recorded attempt", attempts)
	}
	if jobs := countJobs(t, readDB); jobs != 2 {
		t.Fatalf("jobs after duplicate = %d, want no second child", jobs)
	}
}

// TestRunDependencyJSONRefusalsStayTruthful (wb347): real refusals keep their
// no-job and error semantics under --json. A missing prerequisite refuses
// before admission with an empty stdout and resolved custody, a cross-host
// prerequisite refuses without binding its key, and a fenced key prints its
// one not_accepted receipt while still failing and creating nothing.
func TestRunDependencyJSONRefusalsStayTruthful(t *testing.T) {
	t.Run("missing dependency", func(t *testing.T) {
		database := dependencyQueueTestDB(t, 123)
		database.Close()
		pendingDir := useTempPendingSubmissionsDir(t)

		stdout, stderr, err := dependencyJSONSubmission(t, "", "after", 987654, "host-alpha", nil)
		if err == nil {
			t.Fatalf("missing prerequisite was accepted\nstdout:\n%s", stdout)
		}
		if stdout != "" {
			t.Fatalf("pre-admission refusal wrote stdout: %q (stderr: %s)", stdout, stderr)
		}
		if remaining := pendingSubmissionRecordPaths(t, pendingDir); len(remaining) != 0 {
			t.Fatalf("confirmed no-job refusal kept custody: %v", remaining)
		}
		readDB, err := db.Open()
		if err != nil {
			t.Fatal(err)
		}
		defer readDB.Close()
		if jobs := countJobs(t, readDB); jobs != 1 {
			t.Fatalf("refused submission changed the ledger: %d jobs, want only the producer", jobs)
		}
	})

	t.Run("cross-host dependency", func(t *testing.T) {
		database := dependencyQueueTestDB(t, 123)
		if err := db.RecordQueuedWithGPUAndID(database, 124, "host-beta", "/tmp/dependency", "true", "", ""); err != nil {
			t.Fatal(err)
		}
		database.Close()

		const key = "dep-json-cross-host"
		stdout, stderr, err := dependencyJSONSubmission(t, key, "after", 124, "host-alpha", nil)
		if err == nil {
			t.Fatalf("cross-host prerequisite was accepted\nstdout:\n%s", stdout)
		}
		if stdout != "" {
			t.Fatalf("pre-admission refusal wrote stdout: %q (stderr: %s)", stdout, stderr)
		}
		readDB, err := db.Open()
		if err != nil {
			t.Fatal(err)
		}
		defer readDB.Close()
		if jobs := countJobs(t, readDB); jobs != 2 {
			t.Fatalf("refused submission changed the ledger: %d jobs, want the two producers", jobs)
		}
		if _, found, err := db.FindJobIDBySubmitToken(readDB, idempotencySubmitToken(key)); err != nil || found {
			t.Fatalf("refused submission bound its key: found %t, err %v", found, err)
		}
	})

	t.Run("fenced key", func(t *testing.T) {
		database := dependencyQueueTestDB(t, 123)
		const key = "dep-json-fenced"
		if _, found, err := db.FenceSubmitToken(database, idempotencySubmitToken(key), time.Now()); err != nil || found {
			t.Fatalf("FenceSubmitToken = found %t, err %v", found, err)
		}
		database.Close()

		stdout, stderr, err := dependencyJSONSubmission(t, key, "after", 123, "host-alpha", nil)
		if !errors.Is(err, db.ErrSubmitTokenFenced) {
			t.Fatalf("fenced dependency error = %v, want ErrSubmitTokenFenced\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
		}
		receipt := decodeSingleRunReceipt(t, stdout)
		if receipt.PlacementDecision != "not_accepted" || receipt.JobID != "" || receipt.AcceptedImmediately || receipt.Deduplicated {
			t.Fatalf("fenced receipt = %+v, want not_accepted naming no job", receipt)
		}
		if receipt.Rejection == nil || receipt.Rejection.Code != "idempotency_key_fenced" || receipt.IdempotencyKey != key {
			t.Fatalf("fenced receipt lost the refusal identity: %+v", receipt)
		}
		readDB, err := db.Open()
		if err != nil {
			t.Fatal(err)
		}
		defer readDB.Close()
		if jobs := countJobs(t, readDB); jobs != 1 {
			t.Fatalf("fenced submission admitted work: %d jobs, want only the producer", jobs)
		}
		if _, found, err := db.FindJobIDBySubmitToken(readDB, idempotencySubmitToken(key)); err != nil || found {
			t.Fatalf("fenced key bound a job: found %t, err %v", found, err)
		}
	})
}

// TestRunDependencyJSONUnkeyedResolvesCustodyOnDeliveredReceipt (wb347): an
// unkeyed --json dependency submission keeps its preprinted recovery identity
// on stderr, prints the one native receipt on stdout, and resolves the
// durable custody record only after that receipt is delivered; the preprinted
// token reconciles to exactly the receipt's job.
func TestRunDependencyJSONUnkeyedResolvesCustodyOnDeliveredReceipt(t *testing.T) {
	database := dependencyQueueTestDB(t, 123)
	database.Close()
	pendingDir := useTempPendingSubmissionsDir(t)

	stdout, stderr, err := dependencyJSONSubmission(t, "", "after", 123, "host-alpha", nil)
	if err != nil {
		t.Fatalf("unkeyed dependency submission: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	match := pendingIdentityTokenPattern.FindStringSubmatch(stderr)
	if match == nil {
		t.Fatalf("stderr lost the preprinted submission identity:\n%s", stderr)
	}
	if strings.Contains(stdout, "submission identity") {
		t.Fatalf("identity note leaked into stdout:\n%s", stdout)
	}
	receipt := decodeSingleRunReceipt(t, stdout)
	if receipt.IdempotencyKey != "" {
		t.Fatalf("unkeyed receipt carries a key: %+v", receipt)
	}
	if remaining := pendingSubmissionRecordPaths(t, pendingDir); len(remaining) != 0 {
		t.Fatalf("delivered receipt left custody unresolved: %v", remaining)
	}
	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	jobID, found, err := db.FindJobIDBySubmitToken(readDB, match[1])
	if err != nil || !found || ids.FormatJobID(jobID) != receipt.JobID {
		t.Fatalf("token lookup = (%s, %t, %v), want the receipt's job %s", ids.FormatJobID(jobID), found, err, receipt.JobID)
	}
}

// TestRunDependencyJSONUnkeyedKeepsCustodyWhenReceiptWriteFails (wb347): a
// failed receipt acknowledgement is not delivery. The submission fails, the
// durable recovery record stays, and the admitted dependent stays reachable
// through the preprinted token without any rerun.
func TestRunDependencyJSONUnkeyedKeepsCustodyWhenReceiptWriteFails(t *testing.T) {
	database := dependencyQueueTestDB(t, 123)
	database.Close()
	pendingDir := useTempPendingSubmissionsDir(t)

	stdout, stderr, err := dependencyJSONSubmission(t, "", "after", 123, "host-alpha", nil,
		failedSubmissionReceiptWriter{beforeWrite: func() {
			// Custody must still be held at the moment of the failed write.
			if remaining := pendingSubmissionRecordPaths(t, pendingDir); len(remaining) != 1 {
				t.Fatalf("recovery identity lost before acknowledgement: %v", remaining)
			}
		}})
	if !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("receipt error = %v, want closed-pipe acknowledgement failure\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	match := pendingIdentityTokenPattern.FindStringSubmatch(stderr)
	if match == nil {
		t.Fatalf("stderr lost the preprinted submission identity:\n%s", stderr)
	}
	if remaining := pendingSubmissionRecordPaths(t, pendingDir); len(remaining) != 1 {
		t.Fatalf("failed acknowledgement lost its recovery record: %v", remaining)
	}
	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	jobID, found, err := db.FindJobIDBySubmitToken(readDB, match[1])
	if err != nil || !found || countJobs(t, readDB) != 2 {
		t.Fatalf("admitted dependent not recoverable: job=%s found=%t err=%v", ids.FormatJobID(jobID), found, err)
	}
}

func TestRunDependencyJSONIncompatibleModesDoNotAdmit(t *testing.T) {
	for _, tt := range []struct {
		name  string
		setup func()
	}{
		{name: "wait", setup: func() { runWait = true }},
		{name: "follow", setup: func() { runFollow = true }},
		{name: "draft", setup: func() { runDraft = true }},
		{name: "dry-run", setup: func() { runDryRun = true }},
		{name: "kill", setup: func() { runKillJobIDRaw = "123" }},
		{name: "if-online", setup: func() { runIfOnline = true }},
		{name: "edge dependency", setup: func() { activeEdgeSubmit = &edge.Runtime{Role: "edge"} }},
	} {
		t.Run(tt.name, func(t *testing.T) {
			database := dependencyQueueTestDB(t, 123)
			database.Close()
			resetRunGlobals(t)
			previousJSON, previousOnline, previousKey := runJSON, runIfOnline, runIdempotencyKey
			t.Cleanup(func() {
				runJSON, runIfOnline, runIdempotencyKey = previousJSON, previousOnline, previousKey
			})
			runJSON, runIfOnline = true, false
			runIdempotencyKey = "incompatible-json-" + tt.name
			runAfterRaw = []string{"wj123"}
			tt.setup()
			command := newRunTestCommand()
			var stdout, stderr bytes.Buffer
			command.SetOut(&stdout)
			command.SetErr(&stderr)
			if err := runRun(command, []string{"python train.py"}); err == nil {
				t.Fatalf("incompatible mode %q was accepted", tt.name)
			}
			if stdout.Len() != 0 {
				t.Fatalf("refused mode emitted an admission receipt: %s", stdout.String())
			}
			readDB, err := db.Open()
			if err != nil {
				t.Fatal(err)
			}
			defer readDB.Close()
			if jobs := countJobs(t, readDB); jobs != 1 {
				t.Fatalf("refused mode admitted a dependent: %d jobs, want only the producer", jobs)
			}
		})
	}
}

// TestRunUnplacedDependencyJSONConcurrentSameKeyIsDeduplicated: when another
// submission under the same key wins the record between the pre-admission
// check and admission, the unplaced dependency route reports the winner's job
// in a deduplicated receipt, creates nothing, and leaves the winner's
// recorded nonce and placement reasons alone.
func TestRunUnplacedDependencyJSONConcurrentSameKeyIsDeduplicated(t *testing.T) {
	const key = "dep-json-unplaced-race"
	database := dependencyQueueTestDB(t, 123)
	database.Close()

	real := recordQueuedJobMutationFunc
	t.Cleanup(func() { recordQueuedJobMutationFunc = real })
	winnerID := int64(0)
	recordQueuedJobMutationFunc = func(ctx context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		winner := params
		meta := db.JobMetadata{}
		if params.Metadata != nil {
			meta = *params.Metadata
		}
		meta.SubmissionNonce = "concurrent-winner"
		winner.Metadata = &meta
		id, err := real(ctx, database, winner)
		if err != nil {
			return 0, err
		}
		winnerID = id
		return real(ctx, database, params)
	}

	stdout, stderr, err := dependencyJSONSubmission(t, key, "after", 123, "", []string{db.TagRental})
	if err != nil {
		t.Fatalf("dependency submission: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}
	receipt := decodeSingleRunReceipt(t, stdout)
	if receipt.PlacementDecision != "deduplicated" || !receipt.Deduplicated || receipt.AcceptedImmediately {
		t.Fatalf("receipt = %+v, want deduplicated onto the concurrent winner", receipt)
	}
	if receipt.JobID != ids.FormatJobID(winnerID) {
		t.Fatalf("receipt job = %s, want winner %s", receipt.JobID, ids.FormatJobID(winnerID))
	}

	readDB, err := db.Open()
	if err != nil {
		t.Fatal(err)
	}
	defer readDB.Close()
	if jobs := countJobs(t, readDB); jobs != 2 {
		t.Fatalf("%d jobs, want the producer and the one winning dependent", jobs)
	}
	winner := jsonSubmittedDependent(t, readDB)
	if winner.Metadata == nil || winner.Metadata.SubmissionNonce != "concurrent-winner" {
		t.Fatalf("winner metadata = %+v, want its own nonce kept", winner.Metadata)
	}
	reasons, err := db.GetJobPlacementReasons(context.Background(), readDB, winner.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(reasons) != 0 {
		t.Fatalf("deduplicated invocation wrote placement reasons %v onto the winner", reasons)
	}
}
