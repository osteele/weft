package cmd

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/ssh"
)

type reconcileReceiptView struct {
	APIVersion    string `json:"api_version"`
	RequestID     int64  `json:"request_id"`
	Host          string `json:"host"`
	Asset         string `json:"asset"`
	Outcome       string `json:"outcome"`
	RequestStatus string `json:"request_status"`
	SettledStatus string `json:"settled_status,omitempty"`
	Run           *struct {
		Host  string `json:"host"`
		RunID string `json:"run_id"`
	} `json:"run,omitempty"`
	ExitCode *int   `json:"exit_code,omitempty"`
	Detail   string `json:"detail"`
}

// reconcileTestSSH models the detached spawn/poll/scan boundary over the real
// ssh.SetRunner seam. It fails any spawn- or kill-shaped command issued while
// reconciliation runs, proving reconciliation never creates or kills work.
func reconcileTestSSH(t *testing.T, pollOut string, pollErr error, scanOut string) func() {
	t.Helper()
	return ssh.SetRunner(func(host, command string) (string, string, error) {
		if host != "host-alpha" {
			return "", "", fmt.Errorf("unexpected host %q", host)
		}
		switch {
		case strings.Contains(command, "nohup"),
			strings.Contains(command, "mkdir -p"),
			strings.Contains(command, "kill -TERM"):
			t.Errorf("reconciliation issued a work-spawning/killing command: %s", command)
			return "", "", fmt.Errorf("reconciliation must never spawn or kill work")
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			if pollErr != nil {
				return "", "", pollErr
			}
			return pollOut, "", nil
		case strings.Contains(command, "_hf_cache"):
			return scanOut, "", nil
		default:
			return "", "", fmt.Errorf("unexpected command %q", command)
		}
	})
}

// newBoundRunningRequestForCLI creates a request bound to a fresh remote run
// at its running transition, the state a fetch observer leaves behind when it
// dies mid-download.
func newBoundRunningRequestForCLI(t *testing.T, database *sql.DB, host string) (int64, dataloc.RemoteExecution) {
	t.Helper()
	request, err := dataloc.CreateDataRequest(database, dataloc.CreateRequestParams{
		Host:     host,
		Asset:    dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "meta-llama/Llama-3-8B"},
		Revision: "main",
	})
	if err != nil {
		t.Fatalf("CreateDataRequest: %v", err)
	}
	execution, err := dataloc.NewRemoteExecution(host)
	if err != nil {
		t.Fatalf("NewRemoteExecution: %v", err)
	}
	if err := dataloc.MarkDataRequestRunning(database, request.ID, execution); err != nil {
		t.Fatalf("MarkDataRequestRunning: %v", err)
	}
	return request.ID, execution
}

func TestRunDataRequestsReconcile_JSONReceiptReportsObservedFailure(t *testing.T) {
	database := db.SetupTestDB(t)
	requestID, execution := newBoundRunningRequestForCLI(t, database, "host-alpha")

	cleanupSSH := reconcileTestSSH(t,
		"STATUS=3\n---STDERR---\nERROR: something failed on the remote\n", nil, "")
	t.Cleanup(cleanupSSH)

	dataJSON = true
	t.Cleanup(func() { dataJSON = false })

	out := captureStdout(t, func() {
		if err := runDataRequestsReconcile(commandForTest(t), []string{fmt.Sprintf("%d", requestID)}); err != nil {
			t.Fatalf("runDataRequestsReconcile: %v", err)
		}
	})

	var receipt reconcileReceiptView
	if err := json.Unmarshal([]byte(out), &receipt); err != nil {
		t.Fatalf("receipt is not valid JSON (%v): %q", err, out)
	}
	if receipt.APIVersion != "weft.data.requests.reconcile.v1" {
		t.Fatalf("api_version = %q", receipt.APIVersion)
	}
	if receipt.RequestID != requestID {
		t.Fatalf("request_id = %d, want %d", receipt.RequestID, requestID)
	}
	if receipt.Outcome != "failed" {
		t.Fatalf("outcome = %q, want failed (detail: %q)", receipt.Outcome, receipt.Detail)
	}
	if receipt.RequestStatus != "failed" {
		t.Fatalf("request_status = %q, want failed", receipt.RequestStatus)
	}
	if receipt.ExitCode == nil || *receipt.ExitCode != 3 {
		t.Fatalf("exit_code = %v, want 3", receipt.ExitCode)
	}
	if receipt.Run == nil || receipt.Run.RunID != execution.RunID || receipt.Run.Host != "host-alpha" {
		t.Fatalf("receipt lost the recorded custody: %+v", receipt.Run)
	}

	got, err := dataloc.GetDataRequest(database, requestID)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != dataloc.RequestFailed {
		t.Fatalf("request status = %s, want failed", got.Status)
	}
	if got.RemoteRunID != execution.RunID {
		t.Fatalf("custody lost at settlement: %q, want %q", got.RemoteRunID, execution.RunID)
	}
}

func TestRunDataRequestsReconcile_LegacyUnboundReportsMissingBinding(t *testing.T) {
	database := db.SetupTestDB(t)

	request, err := dataloc.CreateDataRequest(database, dataloc.CreateRequestParams{
		Host:     "host-alpha",
		Asset:    dataloc.DataAsset{Kind: dataloc.AssetHFModel, ID: "stanford-crfm/expanse-gpt2-small-x777"},
		Revision: "1601b9af0ed61d95c8210950a692de5f05a4fd5e",
	})
	if err != nil {
		t.Fatalf("CreateDataRequest: %v", err)
	}
	// The preserved legacy shape: recorded running, no recorded run custody.
	if _, err := database.Exec(`UPDATE data_requests SET status = 'running', started_at = 1794550360 WHERE id = ?`, request.ID); err != nil {
		t.Fatalf("simulate legacy running row: %v", err)
	}

	// No remote evidence may be consulted, let alone joined, for an unbound
	// request: any host contact here would be manufacturing custody.
	cleanupSSH := ssh.SetRunner(func(host, command string) (string, string, error) {
		t.Errorf("reconciliation contacted host %q for an unbound request: %s", host, command)
		return "", "", fmt.Errorf("no observation is authorized")
	})
	t.Cleanup(cleanupSSH)

	dataJSON = true
	t.Cleanup(func() { dataJSON = false })

	out := captureStdout(t, func() {
		if err := runDataRequestsReconcile(commandForTest(t), []string{fmt.Sprintf("%d", request.ID)}); err != nil {
			t.Fatalf("runDataRequestsReconcile: %v", err)
		}
	})

	var receipt reconcileReceiptView
	if err := json.Unmarshal([]byte(out), &receipt); err != nil {
		t.Fatalf("receipt is not valid JSON (%v): %q", err, out)
	}
	if receipt.Outcome != "unknown" {
		t.Fatalf("outcome = %q, want unknown for an unbound legacy request (detail: %q)", receipt.Outcome, receipt.Detail)
	}
	if receipt.Run != nil {
		t.Fatalf("receipt manufactured a run binding: %+v", receipt.Run)
	}
	if !strings.Contains(receipt.Detail, "binding") {
		t.Fatalf("detail must name the missing binding explicitly: %q", receipt.Detail)
	}

	got, err := dataloc.GetDataRequest(database, request.ID)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != dataloc.RequestRunning {
		t.Fatalf("legacy request was settled: status = %s, want running", got.Status)
	}
}

func TestRunDataRequestsReconcile_RejectsInvalidID(t *testing.T) {
	db.SetupTestDB(t)
	dataJSON = true
	t.Cleanup(func() { dataJSON = false })
	if err := runDataRequestsReconcile(commandForTest(t), []string{"31abc"}); err == nil {
		t.Fatal("non-numeric request id accepted")
	}
	if err := runDataRequestsReconcile(commandForTest(t), []string{"0"}); err == nil {
		t.Fatal("non-positive request id accepted")
	}
	if err := runDataRequestsReconcile(commandForTest(t), []string{"424242"}); err == nil {
		t.Fatal("reconciling an unrecorded request id succeeded")
	}
}

// TestRunDataFetchUnconfirmedTerminationKeepsCustody: when the poll finds the
// run's pid gone with no status file, the fetch must not settle the request
// from that unknown — the request stays running bound to its recorded run,
// and the CLI points at reconciliation.
func TestRunDataFetchUnconfirmedTerminationKeepsCustody(t *testing.T) {
	database := db.SetupTestDB(t)

	cleanupHosts := inventory.SetHosts([]inventory.HostSpec{{
		Name:     "host-alpha",
		OS:       "linux",
		Arch:     "amd64",
		CPUCores: 16,
		Memory:   "64 GiB",
		GPUs: []inventory.GPUSpec{{
			Name:    "RTX 3090",
			Class:   "rtx3090",
			Memory:  "24 GiB",
			Indices: []int{0},
		}},
	}})
	t.Cleanup(cleanupHosts)

	var spawnedRunID string
	cleanupSSH := ssh.SetRunner(func(host, command string) (string, string, error) {
		if host != "host-alpha" {
			return "", "", fmt.Errorf("unexpected host %q", host)
		}
		switch {
		case strings.Contains(command, "df -Pk"):
			return "20971520\n", "", nil
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			spawnedRunID = runIDFromSpawnCommand(t, command)
			return "OK\n", "", nil
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			// pid gone, no status file: unconfirmed termination.
			return "ORPHANED\n---STDERR---\n", "", nil
		default:
			return "", "", fmt.Errorf("unexpected command %q", command)
		}
	})
	t.Cleanup(cleanupSSH)
	cleanupPoll := dataloc.SetDetachedPollIntervalForTest(1 * time.Millisecond)
	t.Cleanup(cleanupPoll)

	dataFetchHost = "host-alpha"
	dataFetchRev = "main"
	dataJSON = false
	t.Cleanup(func() {
		dataFetchHost = ""
		dataFetchRev = "main"
		dataJSON = false
	})

	stderr := captureStderr(t, func() {
		if err := runDataFetch(nil, []string{"hf:bert-base-uncased"}); err == nil {
			t.Fatal("unconfirmed termination must surface as an error")
		}
	})
	if !strings.Contains(stderr, "reconcile") {
		t.Fatalf("custody notice should point at reconciliation, got: %q", stderr)
	}

	if spawnedRunID == "" {
		t.Fatal("fetch never spawned a named run")
	}
	requests, err := dataloc.ListDataRequests(database, "host-alpha")
	if err != nil {
		t.Fatalf("ListDataRequests: %v", err)
	}
	if len(requests) != 1 {
		t.Fatalf("got %d requests, want 1", len(requests))
	}
	got := requests[0]
	if got.Status != dataloc.RequestRunning {
		t.Fatalf("status = %s, want running: unconfirmed termination must not settle the request", got.Status)
	}
	if got.RemoteRunID != spawnedRunID {
		t.Fatalf("custody = %q, want the spawned run %q", got.RemoteRunID, spawnedRunID)
	}

	// The recorded custody is exactly what a later reconciliation observes.
	cleanupReconcileSSH := reconcileTestSSH(t,
		"STATUS=0\n---STDERR---\n", nil,
		"2048\tok\t/home/test/.cache/huggingface/hub/models--bert-base-uncased\n")
	t.Cleanup(cleanupReconcileSSH)
	dataJSON = true

	reconciled := captureStdout(t, func() {
		if err := runDataRequestsReconcile(commandForTest(t), []string{fmt.Sprintf("%d", got.ID)}); err != nil {
			t.Fatalf("runDataRequestsReconcile: %v", err)
		}
	})
	var receipt reconcileReceiptView
	if err := json.Unmarshal([]byte(reconciled), &receipt); err != nil {
		t.Fatalf("reconcile receipt is not valid JSON (%v): %q", err, reconciled)
	}
	if receipt.Outcome != "completed" || receipt.RequestStatus != "completed" {
		t.Fatalf("reconcile outcome = (%q, %q), want completed from the preserved custody", receipt.Outcome, receipt.RequestStatus)
	}
	if receipt.Run == nil || receipt.Run.RunID != spawnedRunID {
		t.Fatalf("reconcile observed run %+v, want the preserved custody %q", receipt.Run, spawnedRunID)
	}
}

// runIDFromSpawnCommand extracts the run identity a spawn command was given:
// the first line pins the run directory D=$HOME/.cache/weft/data-fetch/<id>.
func runIDFromSpawnCommand(t *testing.T, command string) string {
	t.Helper()
	const marker = "D=$HOME/.cache/weft/data-fetch/"
	for _, line := range strings.Split(command, "\n") {
		if rest, ok := strings.CutPrefix(strings.TrimSpace(line), marker); ok {
			runID := strings.TrimSpace(rest)
			if runID == "" {
				t.Fatalf("spawn command names an empty run directory: %s", command)
			}
			return runID
		}
	}
	t.Fatalf("spawn command does not name a data-fetch run directory: %s", command)
	return ""
}

// TestRunDataFetchBindsRequestToSpawnedRunBeforeSpawn is the wb340 ordering
// proof at the live fetch boundary: by the time the detached run is spawned
// on the host, the request row already carries that exact run's identity, and
// the settled request keeps it.
func TestRunDataFetchBindsRequestToSpawnedRunBeforeSpawn(t *testing.T) {
	database := db.SetupTestDB(t)
	db.UseWALWriterForTest(t, database)

	cleanupHosts := inventory.SetHosts([]inventory.HostSpec{{
		Name:     "host-alpha",
		OS:       "linux",
		Arch:     "amd64",
		CPUCores: 16,
		Memory:   "64 GiB",
		GPUs: []inventory.GPUSpec{{
			Name:    "RTX 3090",
			Class:   "rtx3090",
			Memory:  "24 GiB",
			Indices: []int{0},
		}},
	}})
	t.Cleanup(cleanupHosts)

	var spawnedRunID string
	cleanupSSH := ssh.SetRunner(func(host, command string) (string, string, error) {
		if host != "host-alpha" {
			return "", "", fmt.Errorf("unexpected host %q", host)
		}
		switch {
		case strings.Contains(command, "df -Pk"):
			return "20971520\n", "", nil
		case strings.Contains(command, "nohup") && strings.Contains(command, "cmd.sh"):
			// Spawn instant: the exact run about to execute must already be
			// durably bound to a running request, or an observer dying here
			// would orphan the work.
			runID := runIDFromSpawnCommand(t, command)
			var boundID string
			err := database.QueryRow(
				`SELECT remote_run_id FROM data_requests WHERE status = 'running' AND remote_run_id != ''`,
			).Scan(&boundID)
			if err != nil {
				t.Errorf("no running request bound at spawn time: %v", err)
				return "OK\n", "", nil
			}
			if boundID != runID {
				t.Errorf("spawned run %q is not the persisted custody %q", runID, boundID)
			}
			spawnedRunID = runID
			return "OK\n", "", nil
		case strings.Contains(command, `if [ -f "$D/status" ]`):
			return "STATUS=0\n---STDERR---\n", "", nil
		case strings.Contains(command, "_hf_cache"):
			return "2048\tok\t/home/test/.cache/huggingface/hub/models--bert-base-uncased\n", "", nil
		default:
			return "", "", fmt.Errorf("unexpected command %q", command)
		}
	})
	t.Cleanup(cleanupSSH)
	cleanupPoll := dataloc.SetDetachedPollIntervalForTest(1 * time.Millisecond)
	t.Cleanup(cleanupPoll)

	dataFetchHost = "host-alpha"
	dataFetchRev = "main"
	dataJSON = false
	t.Cleanup(func() {
		dataFetchHost = ""
		dataFetchRev = "main"
		dataJSON = false
	})

	captureStdout(t, func() {
		if err := runDataFetch(commandForTest(t), []string{"hf:bert-base-uncased"}); err != nil {
			t.Fatalf("runDataFetch: %v", err)
		}
	})

	if spawnedRunID == "" {
		t.Fatal("fetch never spawned a named run")
	}
	requests, err := dataloc.ListDataRequests(database, "host-alpha")
	if err != nil {
		t.Fatalf("ListDataRequests: %v", err)
	}
	if len(requests) != 1 {
		t.Fatalf("got %d requests, want 1", len(requests))
	}
	got := requests[0]
	if got.Status != dataloc.RequestCompleted {
		t.Fatalf("status = %s, want completed", got.Status)
	}
	if got.RemoteRunID != spawnedRunID {
		t.Fatalf("settled custody %q does not match the spawned run %q", got.RemoteRunID, spawnedRunID)
	}
	if got.RemoteHost != "host-alpha" {
		t.Fatalf("custody host = %q, want cool30", got.RemoteHost)
	}
}
