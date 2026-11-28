package main

import (
	"context"
	"encoding/json"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

// Completion and diagnostics use real child and transfer subprocesses; only
// the R2 boundary is replaced.

// installStallableFakeRclone records objects and invocations, and execs a
// long-lived child for the selected key. Its PID permits checking that cleanup
// reaped the transfer rather than merely abandoning the wait.
func installStallableFakeRclone(t *testing.T, stallPattern string) (objectsDir, invocationsLog, stallEntered string) {
	t.Helper()
	root := t.TempDir()
	binDir := filepath.Join(root, "bin")
	objectsDir = filepath.Join(root, "objects")
	invocationsLog = filepath.Join(root, "invocations.log")
	stallEntered = filepath.Join(root, "stall-entered")
	if err := os.MkdirAll(binDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(objectsDir, 0o755); err != nil {
		t.Fatal(err)
	}
	script := `#!/bin/sh
objects="$TEST_R2_OBJECTS"
log="$TEST_R2_INVOCATIONS"
cmd="$1"
stall_if_selected() {
  case "$1" in
    *"$TEST_R2_STALL_PATTERN"*)
      printf '%s\n' "$$" > "$TEST_R2_STALL_PID"
      touch "$TEST_R2_STALL_ENTERED"
      exec sleep 600
      ;;
  esac
}
case "$cmd" in
  cat)
    echo "ERROR : object not found" >&2
    exit 1
    ;;
  lsf)
    exit 0
    ;;
  deletefile|delete)
    dest="$2"
    key="${dest#r2:*/}"
    echo "$cmd $key" >> "$log"
    stall_if_selected "$key"
    exit 0
    ;;
  rcat)
    dest="$2"
    key="${dest#r2:*/}"
    if [ -z "$key" ] || [ "$key" = "$dest" ]; then
      exit 0
    fi
    mkdir -p "$objects/$(dirname "$key")"
    cat > "$objects/$key"
    echo "rcat $key" >> "$log"
    stall_if_selected "$key"
    case "$key" in
      */phase) cp "$objects/$key" "$TEST_R2_PHASE_COMPLETIONS" ;;
    esac
    exit 0
    ;;
  copy|copyto)
    shift
    while [ "$#" -gt 2 ]; do shift; done
    src="$1"
    dest="$2"
    key="${dest#r2:*/}"
    echo "$cmd $key" >> "$log"
    if [ -d "$src" ]; then
      mkdir -p "$objects/$key"
      cp -R "$src/." "$objects/$key/"
    else
      mkdir -p "$objects/$(dirname "$key")"
      cp "$src" "$objects/$key"
    fi
    exit 0
    ;;
  *)
    echo "unexpected rclone invocation: $*" >&2
    exit 2
    ;;
esac
`
	if err := os.WriteFile(filepath.Join(binDir, "rclone"), []byte(script), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	t.Setenv("TEST_R2_OBJECTS", objectsDir)
	t.Setenv("TEST_R2_INVOCATIONS", invocationsLog)
	t.Setenv("TEST_R2_STALL_ENTERED", stallEntered)
	t.Setenv("TEST_R2_STALL_PID", stallEntered+".pid")
	t.Setenv("TEST_R2_PHASE_COMPLETIONS", stallEntered+".phases")
	t.Setenv("TEST_R2_STALL_PATTERN", stallPattern)
	return objectsDir, invocationsLog, stallEntered
}

// readRecordedObject returns the payload the fake rclone received for key.
func readRecordedObject(t *testing.T, objectsDir, key string) string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(objectsDir, filepath.FromSlash(key)))
	if err != nil {
		t.Fatalf("no object recorded for %s: %v", key, err)
	}
	return string(data)
}

// invocationIndex returns the line index of the first invocation mentioning
// sub, or -1.
func invocationIndex(lines []string, sub string) int {
	for i, line := range lines {
		if strings.Contains(line, sub) {
			return i
		}
	}
	return -1
}

func assertStalledTransferReaped(t *testing.T, stallEntered string) {
	t.Helper()
	data, err := os.ReadFile(stallEntered + ".pid")
	if err != nil {
		t.Fatalf("read stalled transfer PID: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil || pid <= 0 {
		t.Fatalf("invalid stalled transfer PID %q: %v", data, err)
	}
	if !runner.CheckPIDAlive(os.Getpid()) {
		t.Fatal("process-liveness instrument cannot observe the test process")
	}
	if runner.CheckPIDAlive(pid) {
		t.Fatalf("cleanup returned with stalled transfer %d still alive or unreaped", pid)
	}
}

// Later optional uploaders may be canceled before starting when earlier
// cleanup consumes the aggregate budget. Host-stream publication is covered
// separately by TestStartHostTelemetryUploaderPublishesAttemptScopedStreamOnStop.
func TestRunJobSequencePublishesCompletionBeforeStalledDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name       string
		pattern    string
		holdOpslog bool
	}{
		{"live-log", "/live-log/part-", false},
		{"progress-delete", "/progress", false},
		{"opslog-lock", "/not-a-real-stall-key", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("HOME", t.TempDir())
			resetSourceUpdateState(t)
			objects, invocationsLog, stallEntered := installStallableFakeRclone(t, tc.pattern)
			prevList, prevMarkerDir, prevBudget := graceR2List, supervisorMarkerDir, jobDiagnosticsShutdownBudget
			supervisorMarkerDir = t.TempDir()
			jobDiagnosticsShutdownBudget = 400 * time.Millisecond
			t.Cleanup(func() {
				graceR2List, supervisorMarkerDir, jobDiagnosticsShutdownBudget = prevList, prevMarkerDir, prevBudget
			})
			graceR2List = func(_ context.Context, _, _ string) ([]string, error) { return nil, nil }
			if tc.holdOpslog {
				uploadOpslogGate <- struct{}{}
				t.Cleanup(func() { <-uploadOpslogGate })
			}

			const instanceID = int64(4242)
			const jobID, runID = int64(881), int64(8810)
			logDir := t.TempDir()
			if err := oplog.Init(filepath.Join(logDir, agentOpslogFile), 0); err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { oplog.Close() })
			// Await the final phase's transfer acknowledgment before restoring
			// the fixture environment; intermediate phases may be coalesced.
			var phaseMu sync.Mutex
			var lastPhase string
			var diagnosticsDrainedAt time.Time
			var diagnosticDrainElapsed time.Duration
			var diagnosticPublicationErr error
			t.Cleanup(func() {
				deadline := time.Now().Add(2 * time.Second)
				phaseMu.Lock()
				tail := lastPhase
				phaseMu.Unlock()
				if tail == "" {
					return
				}
				for {
					completed, err := os.ReadFile(stallEntered + ".phases")
					if err != nil && !os.IsNotExist(err) {
						t.Errorf("read phase transfer completions: %v", err)
						return
					}
					if err == nil && string(completed) == tail {
						return
					}
					if time.Now().After(deadline) {
						t.Errorf("phase transfers did not finish before fixture cleanup")
						return
					}
					time.Sleep(10 * time.Millisecond)
				}
			})
			workDir := filepath.Join(t.TempDir(), "workspace", "project")
			if err := os.MkdirAll(workDir, 0o755); err != nil {
				t.Fatal(err)
			}
			script := `mkdir -p outputs
printf 'real-output-bytes' > outputs/result.txt
echo wb236-log-line
exit 3
`
			if err := os.WriteFile(filepath.Join(workDir, "fixture.sh"), []byte(script), 0o600); err != nil {
				t.Fatal(err)
			}
			sources.record(workDir, "sources/wb236-completion-sequence.tar.gz")
			job := cloud.AgentJob{
				ID: jobID, RunID: runID, Dir: workDir, Command: "sh fixture.sh",
				OutputDirs: []string{"outputs"},
			}
			start := time.Now()
			result := runJobSequence([]cloud.AgentJob{job}, jobSequenceConfig{
				R2Bucket: "test-bucket", InstanceID: instanceID, PhaseKey: "instances/4242/phase",
				OnPhase: func(phase string) {
					phaseMu.Lock()
					lastPhase = phase
					if strings.HasPrefix(phase, "post_job_cleanup:") {
						diagnosticsDrainedAt = time.Now()
						// Required publication can rewrite this marker later.
						completionObject, err := os.Stat(filepath.Join(objects, filepath.FromSlash(r2keys.JobAttemptComplete(jobID, runID))))
						diagnosticPublicationErr = err
						if err == nil {
							diagnosticDrainElapsed = diagnosticsDrainedAt.Sub(completionObject.ModTime())
						}
					}
					phaseMu.Unlock()
				},
				LogDir: logDir, StartTime: time.Now(), DisableJobPolling: true, SkipWorkdirDeletion: true,
			})
			phaseMu.Lock()
			drainedAt, elapsed, publicationErr := diagnosticsDrainedAt, diagnosticDrainElapsed, diagnosticPublicationErr
			phaseMu.Unlock()
			if publicationErr != nil {
				t.Fatal(publicationErr)
			}
			if drainedAt.IsZero() || elapsed < 0 {
				t.Fatal("missing diagnostic-drain transition after published completion")
			}
			if elapsed > 10*time.Second {
				t.Fatalf("published completion waited %v for stalled diagnostics (whole sequence %v)", elapsed, time.Since(start))
			}
			if !result.AnyFailed || !slices.Contains(result.FailedJobs, jobID) || result.StartedJobCount != 1 {
				t.Fatalf("sequence result = %+v, want the exit-3 child recorded as failed", result)
			}
			if !tc.holdOpslog {
				if _, err := os.Stat(stallEntered); err != nil {
					t.Fatalf("selected diagnostic transfer never stalled: %v", err)
				}
				assertStalledTransferReaped(t, stallEntered)
			}
			marker, err := db.ParseJobCompletionMarker([]byte(readRecordedObject(t, objects, r2keys.JobAttemptComplete(jobID, runID))))
			if err != nil || marker.ExitCode != 3 || marker.RunID != runID {
				t.Fatalf(".complete marker = %+v, %v; want exit 3 run %d", marker, err, runID)
			}
			data, err := os.ReadFile(invocationsLog)
			if err != nil {
				t.Fatal(err)
			}
			lines := strings.Split(strings.TrimSpace(string(data)), "\n")
			completeIdx := invocationIndex(lines, r2keys.JobAttemptComplete(jobID, runID))
			if !tc.holdOpslog {
				stallIdx := invocationIndex(lines, tc.pattern)
				if completeIdx < 0 || stallIdx < 0 || completeIdx > stallIdx {
					t.Fatalf("invocations = %v, want .complete before the selected stalled diagnostic", lines)
				}
				decoder := json.NewDecoder(strings.NewReader(readRecordedObject(t, objects, r2keys.InstanceOpslog(instanceID))))
				foundFailure := false
				for {
					var entry oplog.Entry
					if err := decoder.Decode(&entry); err == io.EOF {
						break
					} else if err != nil {
						t.Fatalf("parse retained opslog: %v", err)
					}
					if entry.JobID == jobID && entry.Operation == oplog.OpJobFail {
						foundFailure = true
					}
				}
				if !foundFailure {
					t.Fatal("retained opslog lost the real child's failure event")
				}
			}
			output := readRecordedObject(t, objects, r2keys.JobAttemptOutputDir(jobID, runID, "outputs")+"/result.txt")
			if output != "real-output-bytes" {
				t.Fatalf("required output bytes = %q, want the attempt's real output", output)
			}
		})
	}
}

// TestRunJobWithProgressCleanupBoundsStalledDiagnostics exercises the exact
// jobloop ordering — runJobWithProgress, writeJobAttemptComplete, cleanup —
// with a real exit-3 child and a stalled live-log rclone subprocess. The
// marker must exist before the stall begins, and cleanup must cancel and
// join the blocked transfer process within the injected aggregate budget
// rather than waiting out the per-command r2Timeout.
func TestRunJobWithProgressCleanupBoundsStalledDiagnostics(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	objects, _, stallEntered := installStallableFakeRclone(t, "/live-log/part-")
	prevBudget := jobDiagnosticsShutdownBudget
	jobDiagnosticsShutdownBudget = 300 * time.Millisecond
	t.Cleanup(func() { jobDiagnosticsShutdownBudget = prevBudget })

	const instanceID = int64(4243)
	const jobID, runID = int64(882), int64(8820)
	logDir := t.TempDir()
	workDir := t.TempDir()
	cfg := runner.SingleJobConfig{
		JobID:  jobID,
		Job:    opsqueue.CommandJob{RunID: runID, Dir: workDir, Cmd: "echo wb236-real-child && exit 3"},
		LogDir: logDir, WorkingDir: workDir,
		SkipProbes: true,
	}

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	ei, err, stopDiagnostics := runJobWithProgress(context.Background(), ctx, "test-bucket", jobID, runID, instanceID, logDir, cfg, time.Now().Unix())
	cleanup := sync.OnceFunc(func() { finishJobDiagnostics(cancel, stopDiagnostics) })
	t.Cleanup(cleanup)
	if err != nil || ei.ExitCode != 3 {
		t.Fatalf("runJobWithProgress = (%+v, %v), want real exit 3", ei, err)
	}

	// Production order: the marker is published before diagnostics teardown.
	if err := writeJobAttemptComplete("test-bucket", logDir, jobID, runID, ei.ExitCode); err != nil {
		t.Fatalf("writeJobAttemptComplete: %v", err)
	}
	marker, err := db.ParseJobCompletionMarker([]byte(readRecordedObject(t, objects, r2keys.JobAttemptComplete(jobID, runID))))
	if err != nil || marker.ExitCode != 3 {
		t.Fatalf(".complete marker = %+v, %v; want real exit 3", marker, err)
	}
	if _, err := os.Stat(stallEntered); !os.IsNotExist(err) {
		t.Fatal("optional diagnostics transfer began before the marker was published")
	}

	start := time.Now()
	cleanup()
	elapsed := time.Since(start)

	// The budget — not the 15s per-command timeout, and not the 600s
	// subprocess stall — bounded the shutdown, and cleanup returned only
	// after the canceled transfer process was joined.
	if elapsed < jobDiagnosticsShutdownBudget {
		t.Fatalf("cleanup returned at %v before the budget forced cancellation", elapsed)
	}
	if elapsed > 10*time.Second {
		t.Fatalf("cleanup exceeded its aggregate bounded window: %v", elapsed)
	}
	if _, err := os.Stat(stallEntered); err != nil {
		t.Fatalf("stalled transfer never started: %v", err)
	}
	assertStalledTransferReaped(t, stallEntered)
}

// Required bytes remain available after optional cancellation and a failed
// publication. Safe workdir reuse after immutable retention must not cause a
// retry to publish the successor's bytes under the predecessor's identity.
func TestRetainedPublication_RequiredChainOwnsBytesAfterOptionalCancellation(t *testing.T) {
	t.Setenv("HOME", t.TempDir())
	fakes := installRetainedPublicationFakes(t)

	const scope = "test-wb236-cancel"
	const jobID, runID = int64(940001), int64(810004)
	const rel = ".agent-execution/offload/result.json"
	workDir := t.TempDir()
	attempt := newRetainedAttempt(t, jobID, runID, workDir, rel, "original attempt")

	// The bounded diagnostics window expired: the resilience uploader's
	// transfer scope is canceled before it ever ticks, and its stop must not
	// run a final sync — final bytes are the required chain's job.
	canceledCtx, cancel := context.WithCancel(context.Background())
	cancel()
	stopResilience := startOutputUploader(canceledCtx, "bucket", jobID, runID, workDir, attempt.start.Unix(), nil)
	stopResilience()
	if uploads := fakes.uploadsSnapshot(); len(uploads) != 0 {
		t.Fatalf("canceled resilience uploader published on stop: %+v", uploads)
	}

	// A failed required publication remains not-ready. Immutable custody
	// permits source reuse, but neither execution nor optional cancellation
	// permits a ready publication receipt.
	fakes.failUploads.Store(true)
	m := newBGWorkManagerForScope(nil, true, 1, 4, nil, scope, true)
	defer m.Close()
	m.StartPostJobWork(context.Background(), attempt.pw)
	m.Barrier()
	waitForWorkdirRelease(t, m, workDir)
	failed := fakes.lastReport(t, jobID, runID)
	if failed.Facets.RequiredArtifactsState == runner.PublicationReady || failed.Facets.DrainState == runner.PublicationReady {
		t.Fatalf("failed required publication reported ready: %+v", failed.Facets)
	}
	assertRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), "original attempt", attempt.outputMtime)
	if _, ok := tryReadRetainedDescriptor(t, scope, jobID, runID); !ok {
		t.Fatal("failed required publication left no durable descriptor")
	}

	// A successor can now replace the source. The retry must read the
	// original attempt's retained bytes rather than this replacement.
	writeRetainedFile(t, filepath.Join(workDir, filepath.FromSlash(rel)), "successor bytes", time.Now())
	before := len(fakes.uploadsSnapshot())
	fakes.failUploads.Store(false)
	m.StartPostJobWork(context.Background(), attempt.pw)
	m.Barrier()
	waitForWorkdirRelease(t, m, workDir)
	uploads := fakes.uploadsSnapshot()[before:]
	if len(uploads) != 1 || uploads[0].content != "original attempt" {
		t.Fatalf("required chain uploads after repair = %+v, want the attempt's original bytes exactly once", uploads)
	}
	report := fakes.lastReport(t, jobID, runID)
	if report.Facets.DrainState != runner.PublicationReady || report.Facets.RequiredArtifactsState != runner.PublicationReady {
		t.Fatalf("final facets = %+v, want ready after repair", report.Facets)
	}
}
