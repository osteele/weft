package cmd

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/daemonapi"
	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/watchevents"
)

// wb339/wb350 regressions. `weft status --wait --json` must emit one final
// versioned job-presentation document on machine-readable stdout, and an
// explicit --no-sync must stay authoritative under --wait: no remote sync,
// no runner or daemon startup, and no remote sync on the polling fallback.

const (
	statusWaitJSONSuccessEnv = "WEFT_STATUS_WAIT_JSON_SUCCESS_HELPER"
	statusWaitJSONMultiEnv   = "WEFT_STATUS_WAIT_JSON_MULTI_HELPER"
	statusWaitJSONMissingEnv = "WEFT_STATUS_WAIT_JSON_MISSING_HELPER"
	statusWaitDaemonJSONEnv  = "WEFT_STATUS_WAIT_DAEMON_JSON_HELPER"
	statusWaitNoSyncEnv      = "WEFT_STATUS_WAIT_NOSYNC_HELPER"
	statusWaitActiveEnv      = "WEFT_STATUS_WAIT_ACTIVE_HELPER"
	statusWaitRecordFileEnv  = "WEFT_STATUS_WAIT_RECORD_FILE"
)

// waitJSONView mirrors the machine-relevant fields of the existing
// jobPresentationView schema without redefining it.
type waitJSONView struct {
	Version int    `json:"version"`
	JobID   string `json:"job_id"`
	Host    string `json:"host"`
	Status  string `json:"status"`
	Text    string `json:"text"`
}

func TestStatusWaitJSONSuccessHelperProcess(t *testing.T) {
	if os.Getenv(statusWaitJSONSuccessEnv) != "1" {
		return
	}
	database := db.SetupTestDB(t)
	jobID := recordTerminalStatusWaitJob(t, database, "wait json success", db.StatusCompleted, 0)
	rootCmd.SetArgs([]string{"status", ids.FormatJobID(jobID), "--wait", "--json"})
	if _, err := rootCmd.ExecuteC(); err != nil {
		fmt.Fprintf(os.Stderr, "helper status: %v\n", err)
		os.Exit(1)
	}
}

func TestStatusWaitJSONMultiHelperProcess(t *testing.T) {
	if os.Getenv(statusWaitJSONMultiEnv) != "1" {
		return
	}
	database := db.SetupTestDB(t)
	completed := recordTerminalStatusWaitJob(t, database, "wait json multi ok", db.StatusCompleted, 0)
	failed := recordTerminalStatusWaitJob(t, database, "wait json multi bad", db.StatusFailed, 2)
	rootCmd.SetArgs([]string{"status", fmt.Sprintf("%d,%d", failed, completed), "--wait", "--json"})
	if _, err := rootCmd.ExecuteC(); err != nil {
		fmt.Fprintf(os.Stderr, "helper status: %v\n", err)
		os.Exit(1)
	}
}

func TestStatusWaitJSONMissingHelperProcess(t *testing.T) {
	if os.Getenv(statusWaitJSONMissingEnv) != "1" {
		return
	}
	database := db.SetupTestDB(t)
	completed := recordTerminalStatusWaitJob(t, database, "wait json missing survivor", db.StatusCompleted, 0)
	rootCmd.SetArgs([]string{"status", fmt.Sprintf("%d,987654", completed), "--wait", "--json"})
	if _, err := rootCmd.ExecuteC(); err != nil {
		fmt.Fprintf(os.Stderr, "helper status: %v\n", err)
		os.Exit(1)
	}
}

func TestStatusWaitDaemonJSONHelperProcess(t *testing.T) {
	if os.Getenv(statusWaitDaemonJSONEnv) != "1" {
		return
	}
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "python train.py", "wait json daemon", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("start job: %v", err)
	}
	statusWaitRecordStubHelper(t)

	paths := daemoncontrol.DefaultPaths()
	if err := os.MkdirAll(filepath.Dir(paths.SocketFile), 0o700); err != nil {
		t.Fatalf("create socket dir: %v", err)
	}
	listener, err := net.Listen("unix", paths.SocketFile)
	if err != nil {
		t.Fatalf("listen daemon socket: %v", err)
	}
	serverDone := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			serverDone <- err
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(15 * time.Second))
		var req daemonapi.Request
		if err := json.NewDecoder(conn).Decode(&req); err != nil {
			serverDone <- err
			return
		}
		exitCode := 0
		if err := db.CloseAttempt(database, jobID, db.StatusCompleted, &exitCode, time.Now().Unix()); err != nil {
			serverDone <- err
			return
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			serverDone <- err
			return
		}
		snapshot := watchevents.BuildSnapshotEvent([]*db.Job{job}, time.Now())
		encoder := json.NewEncoder(conn)
		if err := encoder.Encode(daemonapi.Event{Type: daemonapi.EventSubscriptionReady}); err != nil {
			serverDone <- err
			return
		}
		if err := encoder.Encode(daemonapi.Event{Type: daemonapi.EventSubscriptionSnapshot, Snapshot: &snapshot}); err != nil {
			serverDone <- err
			return
		}
		serverDone <- nil
	}()

	rootCmd.SetArgs([]string{"status", ids.FormatJobID(jobID), "--wait", "--wait-timeout", "15s", "--json"})
	if _, err := rootCmd.ExecuteC(); err != nil {
		fmt.Fprintf(os.Stderr, "helper status: %v\n", err)
		os.Exit(1)
	}
	if err := <-serverDone; err != nil {
		fmt.Fprintf(os.Stderr, "helper daemon server: %v\n", err)
		os.Exit(1)
	}
}

func TestStatusWaitNoSyncHelperProcess(t *testing.T) {
	if os.Getenv(statusWaitNoSyncEnv) != "1" {
		return
	}
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "python train.py", "wait nosync", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("start job: %v", err)
	}
	statusWaitRecordStubHelper(t)
	rootCmd.SetArgs([]string{"status", ids.FormatJobID(jobID), "--wait", "--no-sync", "--wait-timeout", "4s", "--json"})
	if _, err := rootCmd.ExecuteC(); err != nil {
		fmt.Fprintf(os.Stderr, "helper status: %v\n", err)
		os.Exit(1)
	}
}

func TestStatusWaitActiveHelperProcess(t *testing.T) {
	if os.Getenv(statusWaitActiveEnv) != "1" {
		return
	}
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "python train.py", "wait active", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("start job: %v", err)
	}
	statusWaitRecordStubHelper(t)
	rootCmd.SetArgs([]string{"status", ids.FormatJobID(jobID), "--wait", "--wait-timeout", "3s", "--json"})
	if _, err := rootCmd.ExecuteC(); err != nil {
		fmt.Fprintf(os.Stderr, "helper status: %v\n", err)
		os.Exit(1)
	}
}

// recordTerminalStatusWaitJob creates a job that has already reached the
// requested terminal status, so the wait resolves from the first observation.
func recordTerminalStatusWaitJob(t *testing.T, database *sql.DB, description, status string, exitCode int) int64 {
	t.Helper()
	jobID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "python train.py", description, "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("start job: %v", err)
	}
	if err := db.CloseAttempt(database, jobID, status, &exitCode, time.Now().Unix()); err != nil {
		t.Fatalf("close job as %s: %v", status, err)
	}
	return jobID
}

// statusWaitRecordStubHelper records every remote-progression seam. Its files
// live under the parent-owned subprocess directory, including after os.Exit.
func statusWaitRecordStubHelper(t *testing.T) {
	t.Helper()
	record := func(label string) {
		path := os.Getenv(statusWaitRecordFileEnv)
		if path == "" {
			return
		}
		f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o644)
		if err != nil {
			t.Fatalf("record remote progression: %v", err)
		}
		defer f.Close()
		if _, err := fmt.Fprintln(f, label); err != nil {
			t.Fatalf("write remote progression record: %v", err)
		}
	}
	statusSyncHostsFunc = func(_ *sql.DB, _ []string, _, _ time.Duration, _ bool) (bool, []string, []string) {
		record("host-sync")
		return true, nil, nil
	}
	syncRentalJobsStatusFunc = func(_ *sql.DB, _ time.Duration) (bool, error) {
		record("rental-cloud")
		return true, nil
	}
	syncJobForStatusWaitFunc = func(_ *sql.DB, _ *db.Job, _ ops.SyncOptions) (ops.SyncResult, error) {
		record("generic-ssh")
		return ops.SyncResult{}, nil
	}
	ensureDaemonStartedFunc = func(daemoncontrol.Paths, time.Duration) (daemoncontrol.Status, daemoncontrol.EnsureAction, error) {
		record("daemon-ensure")
		return daemoncontrol.Status{}, daemoncontrol.EnsureNoop, nil
	}
}

func runStatusWaitHelperSubprocess(t *testing.T, helperTestName, envKey string, extraEnv ...string) (string, string, int) {
	t.Helper()
	// A fresh short HOME keeps the daemon socket path isolated from any real
	// resident daemon and under the sockaddr length limit.
	home, err := os.MkdirTemp("/tmp", "weft-waitjson-")
	if err != nil {
		t.Fatalf("create helper home: %v", err)
	}
	t.Cleanup(func() { os.RemoveAll(home) })
	env := append(os.Environ(),
		"HOME="+home,
		"TMPDIR="+home,
		"XDG_CACHE_HOME="+filepath.Join(home, "cache"),
		"XDG_STATE_HOME="+filepath.Join(home, "state"),
		"XDG_CONFIG_HOME="+filepath.Join(home, "config"),
		envKey+"=1")
	env = append(env, extraEnv...)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	command := exec.CommandContext(ctx, os.Args[0], "-test.run=^"+helperTestName+"$")
	command.Env = env
	var stdout, stderr bytes.Buffer
	command.Stdout = &stdout
	command.Stderr = &stderr
	runErr := command.Run()
	exitCode := 0
	if runErr != nil {
		var exitErr *exec.ExitError
		if !errors.As(runErr, &exitErr) {
			t.Fatalf("run helper %s: %v\nstdout:\n%s\nstderr:\n%s", helperTestName, runErr, stdout.String(), stderr.String())
		}
		exitCode = exitErr.ExitCode()
	}
	return stdout.String(), stderr.String(), exitCode
}

func decodeWaitJSONDocument(t *testing.T, stdout string, wantArray bool) []waitJSONView {
	t.Helper()
	trimmed := strings.TrimSpace(stdout)
	if trimmed == "" {
		t.Fatalf("empty stdout, want one machine-readable JSON document")
	}
	if wantArray {
		var views []waitJSONView
		if err := json.Unmarshal([]byte(trimmed), &views); err != nil {
			t.Fatalf("stdout is not one JSON array document: %v\nstdout:\n%s", err, stdout)
		}
		return views
	}
	var single waitJSONView
	if err := json.Unmarshal([]byte(trimmed), &single); err != nil {
		t.Fatalf("stdout is not one JSON object document: %v\nstdout:\n%s", err, stdout)
	}
	return []waitJSONView{single}
}

func TestStatusWaitJSONEmitsFinalDocumentOnSuccess(t *testing.T) {
	if os.Getenv(statusWaitJSONSuccessEnv) == "1" {
		TestStatusWaitJSONSuccessHelperProcess(t)
		return
	}
	stdout, stderr, code := runStatusWaitHelperSubprocess(t, "TestStatusWaitJSONSuccessHelperProcess", statusWaitJSONSuccessEnv)
	if code != 0 {
		t.Fatalf("wait --json success exited %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	views := decodeWaitJSONDocument(t, stdout, false)
	if len(views) != 1 {
		t.Fatalf("document holds %d views, want 1: %+v", len(views), views)
	}
	view := views[0]
	if view.Version != 1 {
		t.Fatalf("view version = %d, want the existing job-presentation version 1", view.Version)
	}
	if view.Status != db.StatusCompleted {
		t.Fatalf("view status = %q, want completed", view.Status)
	}
	if view.Host != "host-alpha" {
		t.Fatalf("view host = %q, want host-alpha", view.Host)
	}
	if view.JobID == "" || !strings.HasPrefix(view.JobID, "wj") {
		t.Fatalf("view job_id = %q, want a canonical wj ID", view.JobID)
	}
}

func TestStatusWaitJSONMultiIDFailureKeepsOrderAndExit(t *testing.T) {
	if os.Getenv(statusWaitJSONMultiEnv) == "1" {
		TestStatusWaitJSONMultiHelperProcess(t)
		return
	}
	stdout, stderr, code := runStatusWaitHelperSubprocess(t, "TestStatusWaitJSONMultiHelperProcess", statusWaitJSONMultiEnv)
	if code != 1 {
		t.Fatalf("wait --json with an unsuccessful job exited %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	views := decodeWaitJSONDocument(t, stdout, true)
	if len(views) != 2 {
		t.Fatalf("document holds %d views, want 2: %+v", len(views), views)
	}
	statuses := []string{views[0].Status, views[1].Status}
	if statuses[0] != db.StatusFailed || statuses[1] != db.StatusCompleted {
		t.Fatalf("view statuses = %v, want [failed completed] in requested ID order", statuses)
	}
	for i, view := range views {
		if view.Version != 1 {
			t.Fatalf("view %d version = %d, want 1", i, view.Version)
		}
	}
	firstID, err := ids.ParseJobID(views[0].JobID)
	if err != nil {
		t.Fatalf("parse first job_id %q: %v", views[0].JobID, err)
	}
	secondID, err := ids.ParseJobID(views[1].JobID)
	if err != nil {
		t.Fatalf("parse second job_id %q: %v", views[1].JobID, err)
	}
	if firstID <= secondID {
		t.Fatalf("document order %s,%s does not preserve the requested descending ID order", views[0].JobID, views[1].JobID)
	}
}

func TestStatusWaitJSONMissingIDKeepsFailureExit(t *testing.T) {
	if os.Getenv(statusWaitJSONMissingEnv) == "1" {
		TestStatusWaitJSONMissingHelperProcess(t)
		return
	}
	stdout, stderr, code := runStatusWaitHelperSubprocess(t, "TestStatusWaitJSONMissingHelperProcess", statusWaitJSONMissingEnv)
	if code != 1 {
		t.Fatalf("wait --json with a missing ID exited %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	views := decodeWaitJSONDocument(t, stdout, false)
	if len(views) != 1 || views[0].Status != db.StatusCompleted {
		t.Fatalf("document = %+v, want exactly the one existing job, completed", views)
	}
}

func TestStatusWaitJSONDaemonObservationEmitsDocument(t *testing.T) {
	if os.Getenv(statusWaitDaemonJSONEnv) == "1" {
		TestStatusWaitDaemonJSONHelperProcess(t)
		return
	}
	stdout, stderr, code := runStatusWaitHelperSubprocess(t, "TestStatusWaitDaemonJSONHelperProcess", statusWaitDaemonJSONEnv)
	if code != 0 {
		t.Fatalf("daemon-observed wait --json exited %d\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	views := decodeWaitJSONDocument(t, stdout, false)
	if len(views) != 1 || views[0].Status != db.StatusCompleted || views[0].Version != 1 {
		t.Fatalf("document = %+v, want one version-1 completed view", views)
	}
}

func TestStatusWaitNoSyncNeverProgressesJobsRemotely(t *testing.T) {
	if os.Getenv(statusWaitNoSyncEnv) == "1" {
		TestStatusWaitNoSyncHelperProcess(t)
		return
	}
	records := filepath.Join(t.TempDir(), "remote-calls.log")
	stdout, stderr, code := runStatusWaitHelperSubprocess(t, "TestStatusWaitNoSyncHelperProcess", statusWaitNoSyncEnv,
		statusWaitRecordFileEnv+"="+records)
	if code != 1 {
		t.Fatalf("uncompleted no-sync wait exited %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	views := decodeWaitJSONDocument(t, stdout, false)
	if len(views) != 1 || views[0].Status != db.StatusRunning {
		t.Fatalf("document = %+v, want the still-running job reported truthfully", views)
	}
	if views[0].Version != 1 {
		t.Fatalf("view version = %d, want 1", views[0].Version)
	}
	if data, err := os.ReadFile(records); err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("read remote-call records: %v", err)
		}
	} else if len(bytes.TrimSpace(data)) != 0 {
		t.Fatalf("explicit --no-sync wait called remote progression seams: %s", data)
	}
	if !strings.Contains(stderr, "wait timeout") {
		t.Fatalf("stderr should report the truthful timeout outcome, got:\n%s", stderr)
	}
}

func TestStatusWaitDefaultPolicyStillRefreshes(t *testing.T) {
	if os.Getenv(statusWaitActiveEnv) == "1" {
		TestStatusWaitActiveHelperProcess(t)
		return
	}
	records := filepath.Join(t.TempDir(), "remote-calls.log")
	stdout, stderr, code := runStatusWaitHelperSubprocess(t, "TestStatusWaitActiveHelperProcess", statusWaitActiveEnv,
		statusWaitRecordFileEnv+"="+records)
	if code != 1 {
		t.Fatalf("uncompleted default wait exited %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout, stderr)
	}
	decodeWaitJSONDocument(t, stdout, false)
	data, err := os.ReadFile(records)
	if err != nil {
		t.Fatalf("read remote-call records: %v", err)
	}
	if !strings.Contains(string(data), "generic-ssh") {
		t.Fatalf("default --wait lost its active-refresh fallback; remote records:\n%s", data)
	}
}

// statusWaitCountingSkyRunner counts SkyPilot queue snapshots without
// contacting anything.
type statusWaitCountingSkyRunner struct {
	calls int
}

func (r *statusWaitCountingSkyRunner) Run(_ context.Context, _ ...string) ([]byte, error) {
	r.calls++
	return []byte("[]"), nil
}

// recordStatusWaitRemoteCounters stubs the remote-progression seams with
// in-process counters and returns a total.
func recordStatusWaitRemoteCounters(t *testing.T) func() int {
	t.Helper()
	calls := 0
	originalHostSync := statusSyncHostsFunc
	originalRental := syncRentalJobsStatusFunc
	originalGeneric := syncJobForStatusWaitFunc
	statusSyncHostsFunc = func(_ *sql.DB, _ []string, _, _ time.Duration, _ bool) (bool, []string, []string) {
		calls++
		return true, nil, nil
	}
	syncRentalJobsStatusFunc = func(_ *sql.DB, _ time.Duration) (bool, error) {
		calls++
		return true, nil
	}
	syncJobForStatusWaitFunc = func(_ *sql.DB, _ *db.Job, _ ops.SyncOptions) (ops.SyncResult, error) {
		calls++
		return ops.SyncResult{}, nil
	}
	t.Cleanup(func() {
		statusSyncHostsFunc = originalHostSync
		syncRentalJobsStatusFunc = originalRental
		syncJobForStatusWaitFunc = originalGeneric
	})
	return func() int { return calls }
}

func waitPollingFixture(t *testing.T, database *sql.DB, jobID int64) *db.Job {
	t.Helper()
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("get job: %v", err)
	}
	if job == nil {
		t.Fatalf("job %s missing", ids.FormatJobID(jobID))
	}
	return job
}

func TestStatusWaitPollingSyncPolicyPrecedence(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "python train.py", "polling precedence", "")
	if err != nil {
		t.Fatalf("record job: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("start job: %v", err)
	}

	t.Run("explicit no-sync never progresses remotely", func(t *testing.T) {
		restoreStatusFlags(t)
		statusNoSync = true
		job := waitPollingFixture(t, database, jobID)
		total := recordStatusWaitRemoteCounters(t)
		final, err := waitForJobsCompletionPolling(context.Background(), database,
			map[int64]*db.Job{jobID: job}, map[int64]struct{}{jobID: {}}, []int64{jobID},
			map[int64]string{}, 300*time.Millisecond, nil, io.Discard)
		if !errors.Is(err, errWaitTimeout) {
			t.Fatalf("wait error = %v, want wait timeout", err)
		}
		if final[jobID] == nil || final[jobID].Status != db.StatusRunning {
			t.Fatalf("timeout mutated the unobserved job: %+v", final[jobID])
		}
		if total() != 0 {
			t.Fatalf("explicit --no-sync fallback polled with %d remote progression calls, want 0", total())
		}
	})

	t.Run("default wait still refreshes remote status", func(t *testing.T) {
		restoreStatusFlags(t)
		job := waitPollingFixture(t, database, jobID)
		total := recordStatusWaitRemoteCounters(t)
		_, err := waitForJobsCompletionPolling(context.Background(), database,
			map[int64]*db.Job{jobID: job}, map[int64]struct{}{jobID: {}}, []int64{jobID},
			map[int64]string{}, 300*time.Millisecond, nil, io.Discard)
		if !errors.Is(err, errWaitTimeout) {
			t.Fatalf("wait error = %v, want wait timeout", err)
		}
		if total() == 0 {
			t.Fatal("default --wait lost its active-refresh fallback")
		}
	})
}

func TestStatusWaitPollingNoSyncSkipsRentalCloudSync(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID := createRentalQueuedJob(t, database)

	t.Run("explicit no-sync skips rental cloud sync", func(t *testing.T) {
		restoreStatusFlags(t)
		statusNoSync = true
		job := waitPollingFixture(t, database, jobID)
		total := recordStatusWaitRemoteCounters(t)
		final, err := waitForJobsCompletionPolling(context.Background(), database,
			map[int64]*db.Job{jobID: job}, map[int64]struct{}{jobID: {}}, []int64{jobID},
			map[int64]string{}, 300*time.Millisecond, nil, io.Discard)
		if !errors.Is(err, errWaitTimeout) {
			t.Fatalf("wait error = %v, want wait timeout", err)
		}
		if final[jobID] == nil || final[jobID].EffectiveStatus() != db.StatusQueued {
			t.Fatalf("timeout mutated the queued rental: %+v", final[jobID])
		}
		if total() != 0 {
			t.Fatalf("no-sync rental wait made %d remote progression calls, want 0", total())
		}
	})

	t.Run("default wait refreshes rental cloud state", func(t *testing.T) {
		restoreStatusFlags(t)
		job := waitPollingFixture(t, database, jobID)
		total := recordStatusWaitRemoteCounters(t)
		_, err := waitForJobsCompletionPolling(context.Background(), database,
			map[int64]*db.Job{jobID: job}, map[int64]struct{}{jobID: {}}, []int64{jobID},
			map[int64]string{}, 300*time.Millisecond, nil, io.Discard)
		if !errors.Is(err, errWaitTimeout) {
			t.Fatalf("wait error = %v, want wait timeout", err)
		}
		if total() == 0 {
			t.Fatal("default --wait never refreshed rental cloud state")
		}
	})
}

func TestStatusWaitPollingNoSyncSkipsSkyPilotQueue(t *testing.T) {
	database := db.SetupTestDB(t)
	binding, _, err := db.UpsertExternalJobFromObservation(database, db.ExternalJobObservation{
		Executor: db.ExternalExecutorSkyPilot, ExternalJobID: "4242",
		RawStatus: "RUNNING", NormalizedStatus: db.StatusRunning, Command: "python train.py",
	})
	if err != nil {
		t.Fatalf("create external job: %v", err)
	}
	restoreStatusFlags(t)
	statusNoSync = true
	job := waitPollingFixture(t, database, binding.JobID)
	runner := &statusWaitCountingSkyRunner{}
	useSkyTestClient(t, runner)
	final, err := waitForJobsCompletionPolling(context.Background(), database,
		map[int64]*db.Job{binding.JobID: job}, map[int64]struct{}{binding.JobID: {}}, []int64{binding.JobID},
		map[int64]string{}, 300*time.Millisecond, nil, io.Discard)
	if !errors.Is(err, errWaitTimeout) {
		t.Fatalf("wait error = %v, want wait timeout", err)
	}
	if runner.calls != 0 {
		t.Fatalf("no-sync wait polled the SkyPilot queue %d times, want 0", runner.calls)
	}
	if final[binding.JobID] == nil || final[binding.JobID].Status != db.StatusRunning {
		t.Fatalf("timeout mutated the unobserved external job: %+v", final[binding.JobID])
	}
}
