package dataloc

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	weftdb "github.com/osteele/weft/internal/db"
)

const reconcileTestAssetID = "meta-llama/Llama-3-8B"

var reconcileTestAsset = DataAsset{Kind: AssetHFModel, ID: reconcileTestAssetID}

func reconcileScanRow(status string) string {
	return fmt.Sprintf("2048\t%s\t/home/test/.cache/huggingface/hub/models--meta-llama--Llama-3-8B\n", status)
}

// reconcileHostStub is the controlled external command boundary for
// reconciliation tests: it answers only the read-only run probe and the
// maintained readiness scan, records every command it was asked to run, and
// fails the test outright if reconciliation ever issues a spawn- or
// kill-shaped command — proving it never creates, restarts, or kills work.
type reconcileHostStub struct {
	t *testing.T

	mu       sync.Mutex
	commands []string

	pollOut string
	pollErr error
	polled  int

	scanOut string
	scanErr error
	scanned int
}

func newReconcileHostStub(t *testing.T, pollOut string, pollErr error, scanOut string, scanErr error) *reconcileHostStub {
	return &reconcileHostStub{t: t, pollOut: pollOut, pollErr: pollErr, scanOut: scanOut, scanErr: scanErr}
}

func (s *reconcileHostStub) runner() commandRunnerFunc {
	return s.run
}

func (s *reconcileHostStub) run(_ context.Context, host string, command string) (string, string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.commands = append(s.commands, command)
	switch {
	case strings.Contains(command, "nohup"),
		strings.Contains(command, `cat > "$D/cmd.sh"`),
		strings.Contains(command, "kill -TERM"),
		strings.Contains(command, `rm -f "$D/secrets.env"`),
		strings.Contains(command, "mkdir -p"):
		s.t.Errorf("reconciliation issued a work-spawning or killing command on %s: %s", host, command)
		return "", "", fmt.Errorf("reconciliation must never spawn, restart, or kill work")
	case strings.Contains(command, `if [ -f "$D/status" ]`):
		s.polled++
		if s.pollErr != nil {
			return "", "", s.pollErr
		}
		return s.pollOut, "", nil
	case strings.Contains(command, "_hf_cache"):
		s.scanned++
		if s.scanErr != nil {
			return "", "", s.scanErr
		}
		return s.scanOut, "", nil
	default:
		s.t.Errorf("unexpected command at the reconciliation boundary: %s", command)
		return "", "", fmt.Errorf("unexpected command")
	}
}

func (s *reconcileHostStub) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.commands)
}

// newBoundRunningRequest creates a request and binds it to a fresh remote
// execution at its running transition — exactly what a live `weft data fetch`
// observer does before spawning, and the state an observer leaves behind when
// it dies mid-download.
func newBoundRunningRequest(t *testing.T, database *sql.DB, host string) (int64, RemoteExecution) {
	t.Helper()
	request, err := CreateDataRequest(database, CreateRequestParams{
		Host:     host,
		Asset:    reconcileTestAsset,
		Revision: "1601b9af0ed61d95c8210950a692de5f05a4fd5e",
	})
	if err != nil {
		t.Fatalf("CreateDataRequest: %v", err)
	}
	execution, err := NewRemoteExecution(host)
	if err != nil {
		t.Fatalf("NewRemoteExecution: %v", err)
	}
	if err := MarkDataRequestRunning(database, request.ID, execution); err != nil {
		t.Fatalf("MarkDataRequestRunning: %v", err)
	}
	return request.ID, execution
}

// markRunningWithoutBinding turns a request into the preserved legacy shape:
// recorded running, but created before run custody was persisted, so its
// binding columns are empty. This is request 31's actual state.
func markRunningWithoutBinding(t *testing.T, database *sql.DB, host string) int64 {
	t.Helper()
	request, err := CreateDataRequest(database, CreateRequestParams{
		Host:     host,
		Asset:    reconcileTestAsset,
		Revision: "1601b9af0ed61d95c8210950a692de5f05a4fd5e",
	})
	if err != nil {
		t.Fatalf("CreateDataRequest: %v", err)
	}
	const startedAt = 1794550360 // a fixed instant; timestamps prove nothing
	if _, err := database.Exec(`
		UPDATE data_requests
		SET status = ?, started_at = ?
		WHERE id = ?
	`, string(RequestRunning), startedAt, request.ID); err != nil {
		t.Fatalf("simulate legacy running row: %v", err)
	}
	return request.ID
}

func requireStatus(t *testing.T, database *sql.DB, id int64, want RequestStatus) {
	t.Helper()
	got, err := GetDataRequest(database, id)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got == nil {
		t.Fatalf("request %d vanished", id)
	}
	if got.Status != want {
		t.Fatalf("request %d status = %s, want %s", id, got.Status, want)
	}
}

func TestMarkDataRequestRunning_PersistsCustodyBeforeSpawn(t *testing.T) {
	database := weftdb.SetupTestDB(t)

	request, err := CreateDataRequest(database, CreateRequestParams{
		Host:     "host-alpha",
		Asset:    reconcileTestAsset,
		Revision: "main",
	})
	if err != nil {
		t.Fatalf("CreateDataRequest: %v", err)
	}
	execution, err := NewRemoteExecution("host-alpha")
	if err != nil {
		t.Fatalf("NewRemoteExecution: %v", err)
	}
	if err := MarkDataRequestRunning(database, request.ID, execution); err != nil {
		t.Fatalf("MarkDataRequestRunning: %v", err)
	}

	got, err := GetDataRequest(database, request.ID)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != RequestRunning {
		t.Fatalf("status = %s, want running", got.Status)
	}
	if got.RemoteHost != "host-alpha" || got.RemoteRunID != execution.RunID {
		t.Fatalf("custody = %s/%s, want cool30/%s", got.RemoteHost, got.RemoteRunID, execution.RunID)
	}
	if got.BoundAt == nil {
		t.Fatal("bound_at was not recorded with the running transition")
	}
	bound, binding := got.Binding()
	if binding != BindingValid || bound != execution {
		t.Fatalf("binding = (%+v, %d), want (%+v, valid)", bound, binding, execution)
	}
}

func TestMarkDataRequestRunning_RefusesInvalidExecution(t *testing.T) {
	database := weftdb.SetupTestDB(t)

	request, err := CreateDataRequest(database, CreateRequestParams{
		Host:  "host-alpha",
		Asset: reconcileTestAsset,
	})
	if err != nil {
		t.Fatalf("CreateDataRequest: %v", err)
	}

	if err := MarkDataRequestRunning(database, request.ID, RemoteExecution{Host: "host-alpha", RunID: "not-a-run-id"}); err == nil {
		t.Fatal("malformed run id accepted at the running transition")
	}
	if err := MarkDataRequestRunning(database, request.ID, RemoteExecution{Host: "", RunID: "1700000000-0123456789abcdef"}); err == nil {
		t.Fatal("empty host accepted at the running transition")
	}

	// The refusal must leave the row untouched: still pending, still unbound.
	got, err := GetDataRequest(database, request.ID)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != RequestPending {
		t.Fatalf("status = %s, want pending after refused transitions", got.Status)
	}
	if got.RemoteHost != "" || got.RemoteRunID != "" {
		t.Fatalf("custody = %s/%s, want empty after refused transitions", got.RemoteHost, got.RemoteRunID)
	}
}

func TestSettleDataRequest_GuardedCompareAndSwap(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id, _ := newBoundRunningRequest(t, database, "host-alpha")

	entry := HostDataEntry{Host: "host-alpha", Asset: reconcileTestAsset, Path: "/cache/ok", SizeBytes: 2048}
	settled, err := SettleDataRequestCompleted(database, id, entry)
	if err != nil {
		t.Fatalf("SettleDataRequestCompleted: %v", err)
	}
	if !settled {
		t.Fatal("first settlement of a running request lost the compare-and-swap")
	}

	// A repeat must lose and must not overwrite the recorded outcome.
	overwrite := HostDataEntry{Host: "host-alpha", Asset: reconcileTestAsset, Path: "/cache/different", SizeBytes: 999}
	settled, err = SettleDataRequestCompleted(database, id, overwrite)
	if err != nil {
		t.Fatalf("repeat SettleDataRequestCompleted: %v", err)
	}
	if settled {
		t.Fatal("settling a completed request succeeded; compare-and-swap is not guarded")
	}
	failedSettled, err := SettleDataRequestFailed(database, id, "late contradictory evidence")
	if err != nil {
		t.Fatalf("SettleDataRequestFailed on completed request: %v", err)
	}
	if failedSettled {
		t.Fatal("failing a completed request succeeded; compare-and-swap is not guarded")
	}

	got, err := GetDataRequest(database, id)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != RequestCompleted {
		t.Fatalf("status = %s, want completed", got.Status)
	}
	if got.RemotePath != entry.Path || got.SizeBytes != entry.SizeBytes {
		t.Fatalf("settled request = %s/%d, want %s/%d (a losing settlement overwrote the outcome)",
			got.RemotePath, got.SizeBytes, entry.Path, entry.SizeBytes)
	}

	// A failure without a recorded reason is refused outright.
	runningID, _ := newBoundRunningRequest(t, database, "host-alpha")
	if _, err := SettleDataRequestFailed(database, runningID, ""); err == nil {
		t.Fatal("failure without a reason accepted")
	}
	requireStatus(t, database, runningID, RequestRunning)
}

func TestSettleDataRequest_ConcurrentWritersElectSingleWinner(t *testing.T) {
	base := weftdb.SetupTestDB(t)
	weftdb.UseWALWriterForTest(t, base)
	// The contending writers each get their own busy-tolerant pool, so the
	// race is over the SQLite writer lock, not over driver errors.
	poolA := weftdb.OpenSQLiteBusyObserverForTest(t, base, 5000, func() {})
	poolB := weftdb.OpenSQLiteBusyObserverForTest(t, base, 5000, func() {})

	id, _ := newBoundRunningRequest(t, base, "host-alpha")

	const writers = 6
	results := make([]bool, writers)
	var wg sync.WaitGroup
	for i := 0; i < writers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			pool := poolA
			if i%2 == 1 {
				pool = poolB
			}
			if i%3 == 0 {
				settled, err := SettleDataRequestCompleted(pool, id, HostDataEntry{Host: "host-alpha", Asset: reconcileTestAsset, Path: "/cache/ok", SizeBytes: 2048})
				if err != nil {
					t.Errorf("concurrent SettleDataRequestCompleted: %v", err)
					return
				}
				results[i] = settled
				return
			}
			settled, err := SettleDataRequestFailed(pool, id, "concurrent failure evidence")
			if err != nil {
				t.Errorf("concurrent SettleDataRequestFailed: %v", err)
				return
			}
			results[i] = settled
		}(i)
	}
	wg.Wait()

	winners := 0
	for _, settled := range results {
		if settled {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("%d concurrent settlements won the compare-and-swap, want exactly 1 (%v)", winners, results)
	}
	got, err := GetDataRequest(base, id)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != RequestCompleted && got.Status != RequestFailed {
		t.Fatalf("status = %s, want one terminal state", got.Status)
	}
	if got.Status == RequestCompleted && got.RemotePath != "/cache/ok" {
		t.Fatalf("completed remote_path = %q, want the winning settlement's path", got.RemotePath)
	}
	if got.Status == RequestFailed && got.Error != "concurrent failure evidence" {
		t.Fatalf("failed error = %q, want the winning settlement's reason", got.Error)
	}
}

func TestReconcileDataRequest_FailsOnPositiveNonzeroRunStatus(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id, execution := newBoundRunningRequest(t, database, "host-alpha")

	stub := newReconcileHostStub(t,
		"STATUS=3\n---STDERR---\nERROR: some huggingface download failure\n", nil, "", errors.New("readiness scan must not run for a nonzero status"))
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	result, err := ReconcileDataRequest(context.Background(), database, id)
	if err != nil {
		t.Fatalf("ReconcileDataRequest: %v", err)
	}
	if result.Outcome != ReconcileFailed {
		t.Fatalf("outcome = %s, want failed", result.Outcome)
	}
	if !result.HasExitCode || result.ExitCode != 3 {
		t.Fatalf("exit code = (%d, %v), want 3", result.ExitCode, result.HasExitCode)
	}
	if result.Status != RequestFailed {
		t.Fatalf("result status = %s, want failed", result.Status)
	}

	got, err := GetDataRequest(database, id)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != RequestFailed {
		t.Fatalf("request status = %s, want failed", got.Status)
	}
	if got.Error == "" {
		t.Fatal("settled failure recorded no reason")
	}
	if got.CompletedAt == nil {
		t.Fatal("settled failure recorded no completion time")
	}
	// Custody survives settlement: the exact run reference stays on the row.
	if got.RemoteRunID != execution.RunID || got.RemoteHost != execution.Host {
		t.Fatalf("custody after settlement = %s/%s, want %s/%s", got.RemoteHost, got.RemoteRunID, execution.Host, execution.RunID)
	}
	if stub.scanned != 0 {
		t.Fatalf("readiness probe ran %d times for a nonzero exit; exit evidence alone must not imply readiness", stub.scanned)
	}
	if stub.polled != 1 {
		t.Fatalf("poll count = %d, want exactly one observation", stub.polled)
	}
}

func TestReconcileDataRequest_CompletesOnlyWithVerifiedReadiness(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id, execution := newBoundRunningRequest(t, database, "host-alpha")

	stub := newReconcileHostStub(t,
		"STATUS=0\n---STDERR---\n", nil, reconcileScanRow("ok"), nil)
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	result, err := ReconcileDataRequest(context.Background(), database, id)
	if err != nil {
		t.Fatalf("ReconcileDataRequest: %v", err)
	}
	if result.Outcome != ReconcileCompleted {
		t.Fatalf("outcome = %s, want completed (detail: %s)", result.Outcome, result.Detail)
	}
	if result.Status != RequestCompleted {
		t.Fatalf("result status = %s, want completed", result.Status)
	}

	got, err := GetDataRequest(database, id)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != RequestCompleted {
		t.Fatalf("request status = %s, want completed", got.Status)
	}
	if got.RemotePath != "/home/test/.cache/huggingface/hub/models--meta-llama--Llama-3-8B" {
		t.Fatalf("remote_path = %q, want the verified cache path", got.RemotePath)
	}
	if got.SizeBytes != 2048 {
		t.Fatalf("size_bytes = %d, want 2048 from the verified scan", got.SizeBytes)
	}
	if got.RemoteRunID != execution.RunID {
		t.Fatalf("custody lost at completion: run = %q, want %q", got.RemoteRunID, execution.RunID)
	}

	entries, err := FindAssetHosts(context.Background(), database, reconcileTestAsset)
	if err != nil {
		t.Fatalf("FindAssetHosts: %v", err)
	}
	if len(entries) != 1 || entries[0].Host != "host-alpha" {
		t.Fatalf("verified readiness was not recorded in the asset inventory: %+v", entries)
	}
	if stub.scanned != 1 {
		t.Fatalf("readiness scan count = %d, want exactly one verified probe", stub.scanned)
	}
}

func TestReconcileDataRequest_ExitZeroWithoutReadinessStaysUnknown(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id, execution := newBoundRunningRequest(t, database, "host-alpha")

	stub := newReconcileHostStub(t,
		"STATUS=0\n---STDERR---\n", nil, reconcileScanRow("incomplete"), nil)
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	result, err := ReconcileDataRequest(context.Background(), database, id)
	if err != nil {
		t.Fatalf("ReconcileDataRequest: %v", err)
	}
	if result.Outcome != ReconcileUnknown {
		t.Fatalf("outcome = %s, want unknown: exit 0 alone must not mint readiness", result.Outcome)
	}
	if result.HasExitCode && result.ExitCode != 0 {
		t.Fatalf("exit code = %d, want 0", result.ExitCode)
	}

	requireStatus(t, database, id, RequestRunning)
	got, err := GetDataRequest(database, id)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.RemoteRunID != execution.RunID {
		t.Fatalf("custody changed: run = %q, want %q", got.RemoteRunID, execution.RunID)
	}
	entries, err := FindAssetHosts(context.Background(), database, reconcileTestAsset)
	if err != nil {
		t.Fatalf("FindAssetHosts: %v", err)
	}
	if len(entries) != 0 {
		t.Fatalf("unverified cache state was recorded as readiness: %+v", entries)
	}
}

func TestReconcileDataRequest_RunningWhileProcessAlive(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id, _ := newBoundRunningRequest(t, database, "host-alpha")

	stub := newReconcileHostStub(t, "RUNNING\n", nil, "", errors.New("no readiness probe should run"))
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	result, err := ReconcileDataRequest(context.Background(), database, id)
	if err != nil {
		t.Fatalf("ReconcileDataRequest: %v", err)
	}
	if result.Outcome != ReconcileRunning {
		t.Fatalf("outcome = %s, want running", result.Outcome)
	}
	if result.HasExitCode {
		t.Fatal("a live process must not report an exit code")
	}
	requireStatus(t, database, id, RequestRunning)
	if stub.scanned != 0 {
		t.Fatalf("readiness scan ran for a live process (%d times)", stub.scanned)
	}
}

func TestReconcileDataRequest_MissingStatusIsUnknown(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id, execution := newBoundRunningRequest(t, database, "host-alpha")

	// pid gone, no status file: the watchdog may have killed the process
	// before its EXIT trap wrote the status. Unconfirmed termination.
	stub := newReconcileHostStub(t,
		"ORPHANED\n---STDERR---\nKilled\n", nil, "", errors.New("no readiness probe should run"))
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	result, err := ReconcileDataRequest(context.Background(), database, id)
	if err != nil {
		t.Fatalf("ReconcileDataRequest: %v", err)
	}
	if result.Outcome != ReconcileUnknown {
		t.Fatalf("outcome = %s, want unknown for unconfirmed termination", result.Outcome)
	}
	requireStatus(t, database, id, RequestRunning)
	got, err := GetDataRequest(database, id)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.RemoteRunID != execution.RunID {
		t.Fatalf("custody changed on unknown: run = %q, want %q", got.RemoteRunID, execution.RunID)
	}
}

func TestReconcileDataRequest_MalformedStatusEvidenceIsUnknown(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id, _ := newBoundRunningRequest(t, database, "host-alpha")

	for name, pollOut := range map[string]string{
		"non-numeric status":     "STATUS=banana\n---STDERR---\n",
		"unrecognized poll body": "something unexpected\n",
	} {
		stub := newReconcileHostStub(t, pollOut, nil, "", errors.New("no readiness probe should run"))
		origRunner := hostCommandRunner
		hostCommandRunner = stub.runner()

		result, err := ReconcileDataRequest(context.Background(), database, id)
		if err != nil {
			t.Fatalf("%s: ReconcileDataRequest: %v", name, err)
		}
		if result.Outcome != ReconcileUnknown {
			t.Fatalf("%s: outcome = %s, want unknown for malformed evidence", name, result.Outcome)
		}
		requireStatus(t, database, id, RequestRunning)
		hostCommandRunner = origRunner
	}
}

func TestReconcileDataRequest_UnreachableHostIsUnknown(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id, _ := newBoundRunningRequest(t, database, "host-alpha")

	stub := newReconcileHostStub(t, "", errors.New("ssh: dial tcp: connection refused"), "", nil)
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	result, err := ReconcileDataRequest(context.Background(), database, id)
	if err != nil {
		t.Fatalf("ReconcileDataRequest: %v", err)
	}
	if result.Outcome != ReconcileUnknown {
		t.Fatalf("outcome = %s, want unknown for an unreachable host", result.Outcome)
	}
	if result.Detail == "" || !strings.Contains(result.Detail, "host-alpha") {
		t.Fatalf("detail should name the host reconciliation failed to reach: %q", result.Detail)
	}
	requireStatus(t, database, id, RequestRunning)
	if stub.scanned != 0 {
		t.Fatal("readiness scan ran even though the run could not be observed")
	}
}

func TestReconcileDataRequest_LegacyUnboundRefusesSettlement(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id := markRunningWithoutBinding(t, database, "host-alpha")

	// The boundary must never even be contacted: there is nothing this
	// request is recorded to own, and no timestamp or directory-shape
	// heuristic may manufacture a binding for it.
	stub := newReconcileHostStub(t,
		"STATUS=124\n---STDERR---\nstall evidence that looks conclusive\n", nil, "", nil)
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	result, err := ReconcileDataRequest(context.Background(), database, id)
	if err != nil {
		t.Fatalf("ReconcileDataRequest: %v", err)
	}
	if result.Outcome != ReconcileUnknown {
		t.Fatalf("outcome = %s, want unknown for an unbound legacy request", result.Outcome)
	}
	if result.Run != nil {
		t.Fatalf("receipt manufactured a run binding: %+v", result.Run)
	}
	if !strings.Contains(result.Detail, "no recorded remote execution binding") {
		t.Fatalf("detail must report the missing binding explicitly, got: %q", result.Detail)
	}
	if stub.callCount() != 0 {
		t.Fatalf("reconciliation contacted the host %d times for an unbound request; custody must not be joined from guesses", stub.callCount())
	}
	requireStatus(t, database, id, RequestRunning)
}

func TestReconcileDataRequest_MalformedBindingIsUnknownWithoutObservation(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id, _ := newBoundRunningRequest(t, database, "host-alpha")

	// Corrupt the persisted identity: it no longer names a real run
	// directory, so it must never be observed (and its shape must never
	// reach a shell).
	if _, err := database.Exec(`UPDATE data_requests SET remote_run_id = ? WHERE id = ?`,
		"../escape; rm -rf /", id); err != nil {
		t.Fatalf("corrupt binding: %v", err)
	}

	stub := newReconcileHostStub(t, "STATUS=0\n---STDERR---\n", nil, reconcileScanRow("ok"), nil)
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	result, err := ReconcileDataRequest(context.Background(), database, id)
	if err != nil {
		t.Fatalf("ReconcileDataRequest: %v", err)
	}
	if result.Outcome != ReconcileUnknown {
		t.Fatalf("outcome = %s, want unknown for a malformed binding", result.Outcome)
	}
	if stub.callCount() != 0 {
		t.Fatalf("malformed binding was observed at the host boundary (%d commands)", stub.callCount())
	}
	requireStatus(t, database, id, RequestRunning)
}

func TestReconcileDataRequest_PendingIsUnknownWithoutObservation(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	request, err := CreateDataRequest(database, CreateRequestParams{
		Host:  "host-alpha",
		Asset: reconcileTestAsset,
	})
	if err != nil {
		t.Fatalf("CreateDataRequest: %v", err)
	}

	stub := newReconcileHostStub(t, "STATUS=0\n---STDERR---\n", nil, reconcileScanRow("ok"), nil)
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	result, err := ReconcileDataRequest(context.Background(), database, request.ID)
	if err != nil {
		t.Fatalf("ReconcileDataRequest: %v", err)
	}
	if result.Outcome != ReconcileUnknown {
		t.Fatalf("outcome = %s, want unknown for a pending request", result.Outcome)
	}
	if stub.callCount() != 0 {
		t.Fatalf("reconciliation observed a run for a request that never started one (%d commands)", stub.callCount())
	}
	requireStatus(t, database, request.ID, RequestPending)
}

func TestReconcileDataRequest_AlreadySettledIsReportedNotOverwritten(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	id, _ := newBoundRunningRequest(t, database, "host-alpha")

	stub := newReconcileHostStub(t,
		"STATUS=7\n---STDERR---\nboom\n", nil, "", errors.New("no readiness probe should run"))
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	first, err := ReconcileDataRequest(context.Background(), database, id)
	if err != nil {
		t.Fatalf("first ReconcileDataRequest: %v", err)
	}
	if first.Outcome != ReconcileFailed {
		t.Fatalf("first outcome = %s, want failed", first.Outcome)
	}

	got, err := GetDataRequest(database, id)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	completedAt := got.CompletedAt
	recordedError := got.Error

	// Repeat: no new observation, no overwrite, settled outcome.
	calls := stub.callCount()
	second, err := ReconcileDataRequest(context.Background(), database, id)
	if err != nil {
		t.Fatalf("repeat ReconcileDataRequest: %v", err)
	}
	if second.Outcome != ReconcileSettled || second.SettledStatus != RequestFailed {
		t.Fatalf("repeat outcome = (%s, %s), want settled/failed", second.Outcome, second.SettledStatus)
	}
	if stub.callCount() != calls {
		t.Fatalf("repeated reconciliation contacted the host again (%d -> %d)", calls, stub.callCount())
	}
	after, err := GetDataRequest(database, id)
	if err != nil {
		t.Fatalf("reload after repeat: %v", err)
	}
	if after.Error != recordedError || !after.CompletedAt.Equal(*completedAt) {
		t.Fatalf("repeated reconciliation overwrote the settled request: error %q->%q, completed_at %v->%v",
			recordedError, after.Error, completedAt, after.CompletedAt)
	}
}

func TestReconcileDataRequest_ConcurrentReconciliationElectsSingleWinner(t *testing.T) {
	base := weftdb.SetupTestDB(t)
	weftdb.UseWALWriterForTest(t, base)
	// Each racing observer runs on its own busy-tolerant pool: the contest is
	// over the request's terminal settlement, not over driver lock errors.
	poolA := weftdb.OpenSQLiteBusyObserverForTest(t, base, 5000, func() {})
	poolB := weftdb.OpenSQLiteBusyObserverForTest(t, base, 5000, func() {})

	id, _ := newBoundRunningRequest(t, base, "host-alpha")

	stub := newReconcileHostStub(t,
		"STATUS=9\n---STDERR---\nremote failure\n", nil, "", errors.New("no readiness probe should run"))
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	const observers = 4
	outcomes := make([]ReconcileOutcome, observers)
	var wg sync.WaitGroup
	for i := 0; i < observers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			database := poolA
			if i%2 == 1 {
				database = poolB
			}
			result, err := ReconcileDataRequest(context.Background(), database, id)
			if err != nil {
				t.Errorf("observer %d: ReconcileDataRequest: %v", i, err)
				return
			}
			outcomes[i] = result.Outcome
		}(i)
	}
	wg.Wait()

	winners := 0
	for _, outcome := range outcomes {
		switch outcome {
		case ReconcileFailed:
			winners++
		case ReconcileSettled:
		case ReconcileUnknown:
			t.Errorf("unexpected unknown outcome during concurrent settlement: %v", outcomes)
		default:
			t.Errorf("unexpected outcome %q during concurrent settlement", outcome)
		}
	}
	if winners != 1 {
		t.Fatalf("%d observers settled the request, want exactly one (%v)", winners, outcomes)
	}
	requireStatus(t, base, id, RequestFailed)
}

// TestReconcileDataRequest_PreservesCustodyAcrossObserverInterruption is the
// wb340 lifecycle: the original CLI observer creates and binds the request,
// then dies mid-download; a brand-new observer process opens the same private
// SQLite state and settles the request from the recorded exact run's own
// evidence.
func TestReconcileDataRequest_PreservesCustodyAcrossObserverInterruption(t *testing.T) {
	original := weftdb.SetupTestDB(t)
	id, execution := newBoundRunningRequest(t, original, "host-alpha")

	// Observer loss: the original CLI process and its database pool are gone.
	if err := original.Close(); err != nil {
		t.Fatalf("close interrupted observer: %v", err)
	}

	// A new observer opens the persisted state afresh — a different pool on
	// the same isolated database file.
	replacement, err := sql.Open("sqlite", fmt.Sprintf("file:%s?_pragma=busy_timeout(5000)&_pragma=foreign_keys(ON)", weftdb.Path()))
	if err != nil {
		t.Fatalf("open replacement observer: %v", err)
	}
	t.Cleanup(func() { replacement.Close() })

	stub := newReconcileHostStub(t,
		"STATUS=0\n---STDERR---\n", nil, reconcileScanRow("ok"), nil)
	origRunner := hostCommandRunner
	hostCommandRunner = stub.runner()
	t.Cleanup(func() { hostCommandRunner = origRunner })

	result, err := ReconcileDataRequest(context.Background(), replacement, id)
	if err != nil {
		t.Fatalf("ReconcileDataRequest: %v", err)
	}
	if result.Outcome != ReconcileCompleted {
		t.Fatalf("outcome = %s, want completed (detail: %s)", result.Outcome, result.Detail)
	}
	if result.Run == nil || result.Run.RunID != execution.RunID || result.Run.Host != execution.Host {
		t.Fatalf("receipt lost the recorded custody: %+v, want %s/%s", result.Run, execution.Host, execution.RunID)
	}
	if result.BoundAt == nil {
		t.Fatal("receipt lost the recorded binding time")
	}

	got, err := GetDataRequest(replacement, id)
	if err != nil {
		t.Fatalf("GetDataRequest: %v", err)
	}
	if got.Status != RequestCompleted {
		t.Fatalf("status = %s, want completed", got.Status)
	}
	if got.RemoteRunID != execution.RunID || got.RemoteHost != execution.Host {
		t.Fatalf("custody after reconciliation = %s/%s, want %s/%s",
			got.RemoteHost, got.RemoteRunID, execution.Host, execution.RunID)
	}
}

func TestReconcileDataRequest_UnknownRequestIDIsAnError(t *testing.T) {
	database := weftdb.SetupTestDB(t)
	if _, err := ReconcileDataRequest(context.Background(), database, 424242); err == nil {
		t.Fatal("reconciling an unrecorded request id succeeded")
	}
}
