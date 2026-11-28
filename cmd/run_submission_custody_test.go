package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/ssh"
	"github.com/spf13/cobra"
)

func setupRunCustodyCommand(t *testing.T) (*sql.DB, *cobra.Command, *bytes.Buffer, *bytes.Buffer, string) {
	t.Helper()
	database := db.SetupTestDB(t)
	resetRunGlobals(t)
	inventory.UseTestHosts(t)
	dir := useTempPendingSubmissionsDir(t)
	oldEnsure, oldRecord, oldSync := ensureDaemonStartedFunc, recordQueuedJobMutationFunc, syncRunHostFunc
	oldImage := validateRentalJobImageFunc
	oldKey, oldJSON, oldOnline, oldAgent, oldCapabilities := runIdempotencyKey, runJSON, runIfOnline, runAgent, runCapabilities
	t.Cleanup(func() {
		ensureDaemonStartedFunc, recordQueuedJobMutationFunc, syncRunHostFunc = oldEnsure, oldRecord, oldSync
		validateRentalJobImageFunc = oldImage
		runIdempotencyKey, runJSON, runIfOnline, runAgent, runCapabilities = oldKey, oldJSON, oldOnline, oldAgent, oldCapabilities
	})
	runIdempotencyKey, runJSON, runIfOnline, runAgent, runCapabilities = "", false, false, "", nil
	runHost, runNoSync, runDir = "host-alpha", true, t.TempDir()
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		return daemoncontrol.Status{Live: true}, daemoncontrol.EnsureNoop, nil
	}
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		return ops.RecordQueuedJob(database, params)
	}
	validateRentalJobImageFunc = func(context.Context, *config.Config, string, string) error { return nil }
	t.Cleanup(ssh.SetRunner(func(_, _ string) (string, string, error) { return "", "", nil }))
	cmd := newRunTestCommand()
	out, notice := new(bytes.Buffer), new(bytes.Buffer)
	cmd.SetOut(out)
	cmd.SetErr(notice)
	return database, cmd, out, notice, dir
}

func custodyToken(t *testing.T, notice *bytes.Buffer) string {
	t.Helper()
	match := pendingIdentityTokenPattern.FindStringSubmatch(notice.String())
	if match == nil {
		t.Fatalf("no preprinted recovery identity: %s", notice)
	}
	return match[1]
}

func assertRunCustody(t *testing.T, dir, token string, retained bool) {
	t.Helper()
	paths := pendingSubmissionRecordPaths(t, dir)
	if !retained {
		if len(paths) != 0 {
			t.Fatalf("definitive outcome left pending custody: %v", paths)
		}
		return
	}
	if len(paths) != 1 {
		t.Fatalf("ambiguous outcome lost custody: %v", paths)
	}
	data, err := os.ReadFile(paths[0])
	if err != nil {
		t.Fatal(err)
	}
	var record pendingRunSubmissionRecord
	if err := json.Unmarshal(data, &record); err != nil {
		t.Fatal(err)
	}
	if record.SubmitToken != token || record.APIVersion != pendingSubmissionAPIVersion {
		t.Fatalf("retained record = %+v, want token %s", record, token)
	}
}

func TestRunCustodyClearsLocalValidationAndRefusal(t *testing.T) {
	for _, kind := range []string{"validation", "inventory-refusal", "source-pin", "dependency-refusal"} {
		t.Run(kind, func(t *testing.T) {
			database, cmd, _, notice, dir := setupRunCustodyCommand(t)
			called := false
			recordQueuedJobMutationFunc = func(context.Context, *sql.DB, ops.QueueJobParams) (int64, error) {
				called = true
				return 0, errors.New("unexpected admission")
			}
			switch kind {
			case "validation":
				runWait, runFollow = true, true
			case "inventory-refusal":
				runIfOnline, runJSON, runHost, runTags = true, true, "", []string{db.TagRental}
				runNoSync = false
			case "source-pin":
				pinRunSourceSnapshotFunc = func(context.Context, *sql.DB, string, []string, []string) (*db.JobSourceMetadata, *db.PublicationAdmissionMetadata, error) {
					return nil, nil, errors.New("source pin refused")
				}
			case "dependency-refusal":
				runAfterRaw = []string{"987654"}
			}
			if err := runRun(cmd, []string{"python train.py"}); err == nil {
				t.Fatal("expected refusal")
			}
			assertRunCustody(t, dir, custodyToken(t, notice), false)
			if called || countJobs(t, database) != 0 {
				t.Fatal("pre-admission refusal admitted work")
			}
		})
	}
}

func TestRunCustodyRetainsAmbiguousAdmissionEvenWhenLookupAbsent(t *testing.T) {
	for _, route := range []string{"host", "unplaced-dependency"} {
		for _, committed := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/committed=%t", route, committed), func(t *testing.T) {
				database, cmd, out, notice, dir := setupRunCustodyCommand(t)
				baselineJobs := 0
				if route == "unplaced-dependency" {
					if err := db.RecordQueuedWithGPUAndID(database, 123, "host-alpha", "/tmp/dependency", "true", "", ""); err != nil {
						t.Fatal(err)
					}
					baselineJobs = 1
					runHost, runTags, runAfterRaw = "", []string{db.TagRental}, []string{"123"}
				}
				lostAck := errors.New("admission acknowledgement lost")
				recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
					token := custodyToken(t, notice)
					assertRunCustody(t, dir, token, true)
					if token != params.SubmitToken {
						t.Fatal("admission changed the recovery token")
					}
					if committed {
						if _, err := ops.RecordQueuedJob(database, params); err != nil {
							t.Fatal(err)
						}
					}
					return 0, lostAck
				}
				if err := runRun(cmd, []string{"python train.py"}); !errors.Is(err, lostAck) {
					t.Fatalf("error = %v, want lost acknowledgement", err)
				}
				token := custodyToken(t, notice)
				lookup, _, err := runSubmitTokenLookup(t, token)
				if err != nil || lookup.Found != committed {
					t.Fatalf("lookup = %+v, error = %v", lookup, err)
				}
				assertRunCustody(t, dir, token, true)
				wantJobs := baselineJobs
				if committed {
					wantJobs++
				}
				if countJobs(t, database) != wantJobs || out.Len() != 0 {
					t.Fatalf("ambiguous admission altered work or emitted receipt: %s", out)
				}
			})
		}
	}
}

func TestRunCustodyFencedAdmissionClearsBeforeFailedRefusalReceipt(t *testing.T) {
	database, cmd, _, notice, dir := setupRunCustodyCommand(t)
	runJSON = true
	recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
		assertRunCustody(t, dir, custodyToken(t, notice), true)
		if _, found, err := db.FenceSubmitToken(database, params.SubmitToken, time.Now()); err != nil || found {
			t.Fatalf("fence before admission: found=%t err=%v", found, err)
		}
		return ops.RecordQueuedJob(database, params)
	}
	cmd.SetOut(failedSubmissionReceiptWriter{beforeWrite: func() {
		assertRunCustody(t, dir, custodyToken(t, notice), false)
	}})
	if err := runRun(cmd, []string{"python train.py"}); !errors.Is(err, io.ErrClosedPipe) {
		t.Fatalf("refusal receipt error = %v", err)
	}
	assertRunCustody(t, dir, custodyToken(t, notice), false)
	if countJobs(t, database) != 0 {
		t.Fatal("fenced admission created work")
	}
}

type shortCustodyReceiptWriter struct{}

func (shortCustodyReceiptWriter) Write(data []byte) (int, error) {
	return len(data) / 2, nil
}

func TestRunCustodyFailedTextReceiptDoesNotEnterWaitFollow(t *testing.T) {
	for _, follow := range []bool{false, true} {
		for _, short := range []bool{false, true} {
			t.Run(fmt.Sprintf("follow=%t/short=%t", follow, short), func(t *testing.T) {
				database, cmd, _, notice, dir := setupRunCustodyCommand(t)
				runWait, runFollow = !follow, follow
				oldWait, oldFollow := waitForRunJobCompletionFunc, followRunJobFunc
				t.Cleanup(func() { waitForRunJobCompletionFunc, followRunJobFunc = oldWait, oldFollow })
				waitForRunJobCompletionFunc = func(context.Context, *sql.DB, int64, bool) error {
					t.Fatal("entered wait without delivering receipt")
					return nil
				}
				followRunJobFunc = func(context.Context, *sql.DB, int64, string, bool) error {
					t.Fatal("entered follow without delivering receipt")
					return nil
				}
				wantErr := io.ErrClosedPipe
				cmd.SetOut(failedSubmissionReceiptWriter{beforeWrite: func() {
					assertRunCustody(t, dir, custodyToken(t, notice), true)
				}})
				if short {
					cmd.SetOut(shortCustodyReceiptWriter{})
					wantErr = io.ErrShortWrite
				}
				if err := runRun(cmd, []string{"python train.py"}); !errors.Is(err, wantErr) {
					t.Fatalf("receipt error = %v, want %v", err, wantErr)
				}
				token := custodyToken(t, notice)
				assertRunCustody(t, dir, token, true)
				if _, found, err := db.FindJobIDBySubmitToken(database, token); err != nil || !found || countJobs(t, database) != 1 {
					t.Fatalf("failed receipt lost admitted job: found=%t err=%v", found, err)
				}
			})
		}
	}
}

func TestRunCustodyConfirmedDeletionAndFailedCleanup(t *testing.T) {
	for _, race := range []bool{false, true} {
		for _, failDelete := range []bool{false, true} {
			t.Run(fmt.Sprintf("race=%t/fail-delete=%t", race, failDelete), func(t *testing.T) {
				database, cmd, out, notice, dir := setupRunCustodyCommand(t)
				runIfOnline, runJSON, runNoSync = true, true, false
				if failDelete {
					if _, err := database.Exec(`CREATE TRIGGER block_custody_cleanup BEFORE DELETE ON jobs BEGIN SELECT RAISE(ABORT, 'cleanup blocked'); END`); err != nil {
						t.Fatal(err)
					}
				}
				if race {
					runAgent = "codex"
					t.Cleanup(inventory.SetHosts([]inventory.HostSpec{{
						Name: "host-alpha", CPUCores: 8, Memory: "32GB",
						Capabilities: []string{"agent:codex"}, AgentConcurrency: map[string]int{"codex": 1},
					}}))
					recordQueuedJobMutationFunc = func(_ context.Context, database *sql.DB, params ops.QueueJobParams) (int64, error) {
						occupant, err := db.RecordQueued(database, "host-alpha", "/tmp/occupant", "true", "occupant")
						if err != nil {
							t.Fatal(err)
						}
						if err := db.SetJobMetadata(database, occupant, &db.JobMetadata{Agent: &db.JobAgentMetadata{RequiredCapabilities: []string{"agent:codex"}}}); err != nil {
							t.Fatal(err)
						}
						return ops.RecordQueuedJob(database, params)
					}
				}
				syncRunHostFunc = func(*sql.DB, string, ops.HostSyncOptions, ops.EnsureQueueRunnerFunc) (ops.HostSyncResult, error) {
					if race {
						t.Fatal("lost admission race reached dispatch")
					}
					return ops.HostSyncResult{HostContacted: true}, errors.New("dispatch refused")
				}
				if err := runRun(cmd, []string{"python train.py"}); err == nil {
					t.Fatal("expected admission/dispatch failure")
				}
				token := custodyToken(t, notice)
				assertRunCustody(t, dir, token, failDelete)
				_, found, err := db.FindJobIDBySubmitToken(database, token)
				if err != nil || found != failDelete {
					t.Fatalf("cleanup ledger result: found=%t err=%v", found, err)
				}
				if !failDelete {
					var receipt runSubmissionReceipt
					if err := json.Unmarshal(out.Bytes(), &receipt); err != nil || receipt.PlacementDecision != "not_accepted" || receipt.JobID != "" {
						t.Fatalf("confirmed refusal receipt = %+v, err=%v", receipt, err)
					}
				} else if out.Len() != 0 {
					t.Fatalf("ambiguous cleanup emitted a definitive receipt: %s", out)
				}
			})
		}
	}
}

// The child exits inside the wait/follow boundary, so runRun's defers cannot
// make this pass. No job status is overridden and no remote wait is performed.
func TestRunCustodyBeforeWaitFollowProcessExit(t *testing.T) {
	if mode := os.Getenv("WEFT_TEST_CUSTODY_EXIT"); mode != "" {
		_, cmd, out, notice, _ := setupRunCustodyCommand(t)
		dir := os.Getenv("WEFT_TEST_CUSTODY_DIR")
		pendingRunSubmissionsDir = func() (string, error) { return dir, nil }
		runWait = strings.HasPrefix(mode, "wait")
		runFollow = !runWait
		runIfOnline = strings.HasSuffix(mode, "immediate")
		runNoSync = !runIfOnline
		syncRunHostFunc = func(database *sql.DB, _ string, _ ops.HostSyncOptions, _ ops.EnsureQueueRunnerFunc) (ops.HostSyncResult, error) {
			id, found, err := db.FindJobIDBySubmitToken(database, custodyToken(t, notice))
			if err != nil || !found {
				t.Fatalf("missing admitted identity: %v", err)
			}
			return ops.HostSyncResult{HostContacted: true}, db.UpdateLastSyncedStatus(database, id, db.StatusQueued)
		}
		exitAtHandler := func(database *sql.DB, jobID int64) error {
			token := custodyToken(t, notice)
			id, found, err := db.FindJobIDBySubmitToken(database, token)
			if err != nil || !found || id != jobID || countJobs(t, database) != 1 || out.Len() == 0 {
				t.Fatalf("handler did not receive the admitted receipt: id=%d err=%v output=%s", id, err, out)
			}
			fmt.Fprint(os.Stdout, out.String())
			fmt.Fprint(os.Stderr, notice.String())
			os.Exit(23)
			return nil
		}
		waitForRunJobCompletionFunc = func(_ context.Context, database *sql.DB, jobID int64, _ bool) error {
			return exitAtHandler(database, jobID)
		}
		followRunJobFunc = func(_ context.Context, database *sql.DB, jobID int64, _ string, _ bool) error {
			return exitAtHandler(database, jobID)
		}
		err := runRun(cmd, []string{"python train.py"})
		t.Fatalf("process-exiting handler was not entered: %v", err)
	}
	for _, mode := range []string{"wait", "follow", "wait-immediate", "follow-immediate"} {
		t.Run(mode, func(t *testing.T) {
			dir := t.TempDir()
			ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
			child := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestRunCustodyBeforeWaitFollowProcessExit$")
			child.Env = append(os.Environ(), "WEFT_TEST_CUSTODY_EXIT="+mode, "WEFT_TEST_CUSTODY_DIR="+dir, "TMPDIR="+t.TempDir())
			output, err := child.CombinedOutput()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.ExitCode() != 23 {
				t.Fatalf("child did not exit at handler: %v\n%s", err, output)
			}
			match := pendingIdentityTokenPattern.FindStringSubmatch(string(output))
			if match == nil || !strings.Contains(string(output), "Job ") {
				t.Fatalf("child lost consumer receipt or recovery notice: %s", output)
			}
			assertRunCustody(t, dir, match[1], false)
		})
	}
}

func TestRunCustodyDependencyReceiptDelivery(t *testing.T) {
	for _, host := range []string{"host-alpha", ""} {
		for _, failWrite := range []bool{false, true} {
			t.Run(fmt.Sprintf("host=%s/fail=%t", host, failWrite), func(t *testing.T) {
				database, cmd, out, notice, dir := setupRunCustodyCommand(t)
				if err := db.RecordQueuedWithGPUAndID(database, 123, "host-alpha", "/tmp/dependency", "true", "", ""); err != nil {
					t.Fatal(err)
				}
				runHost, runAfterRaw = host, []string{"123"}
				if host == "" {
					runTags = []string{db.TagRental}
				}
				if failWrite {
					cmd.SetOut(failedSubmissionReceiptWriter{beforeWrite: func() {
						assertRunCustody(t, dir, custodyToken(t, notice), true)
					}})
				}
				err := runRun(cmd, []string{"python train.py"})
				if (failWrite && !errors.Is(err, io.ErrClosedPipe)) || (!failWrite && err != nil) {
					t.Fatalf("receipt result = %v", err)
				}
				token := custodyToken(t, notice)
				assertRunCustody(t, dir, token, failWrite)
				jobID, found, err := db.FindJobIDBySubmitToken(database, token)
				if err != nil || !found || countJobs(t, database) != 2 {
					t.Fatalf("dependency admission not recoverable: found=%t err=%v", found, err)
				}
				if !failWrite && !strings.Contains(out.String(), ids.FormatJobID(jobID)) {
					t.Fatalf("consumer did not receive admitted identity: %s", out)
				}
			})
		}
	}
}
