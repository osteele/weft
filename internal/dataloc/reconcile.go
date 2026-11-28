package dataloc

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// ReconcileOutcome separates what a reconciliation pass learned about a data
// request. Only two outcomes change the ledger — ReconcileFailed (a
// positively recorded nonzero exit of the request's own exact run) and
// ReconcileCompleted (exit 0 plus independently verified asset readiness).
// ReconcileRunning and ReconcileUnknown preserve custody untouched, and
// ReconcileSettled reports a request that was already terminal.
type ReconcileOutcome string

const (
	ReconcileCompleted ReconcileOutcome = "completed"
	ReconcileFailed    ReconcileOutcome = "failed"
	ReconcileRunning   ReconcileOutcome = "running"
	ReconcileUnknown   ReconcileOutcome = "unknown"
	ReconcileSettled   ReconcileOutcome = "settled"
)

// ReconcileResult is the outcome of one reconciliation pass. It carries the
// observed terminal evidence (ExitCode when HasExitCode), the binding it
// observed, and a Detail that always says why a request was or was not
// settled — so callers never have to infer.
type ReconcileResult struct {
	RequestID     int64
	Host          string
	Asset         DataAsset
	Revision      string
	Status        RequestStatus
	Outcome       ReconcileOutcome
	SettledStatus RequestStatus
	Run           *RemoteExecution
	BoundAt       *time.Time
	ExitCode      int
	HasExitCode   bool
	Detail        string
}

// ReconcileDataRequest observes the exact remote run recorded for request id
// and applies guarded terminal settlement from that evidence alone.
//
// It observes only the recorded host and run directory — never a timestamp,
// pid, or directory-shape guess — and it never spawns, restarts, or kills
// work. Missing status files, unreachable hosts, malformed evidence, missing
// or malformed bindings, and exit 0 without verified readiness all leave the
// request exactly as they found it (unknown, custody preserved). Terminal
// settlement goes through the guarded compare-and-swap, so repeating a
// reconciliation, or racing another observer, never overwrites a settled or
// concurrently changed request.
func ReconcileDataRequest(ctx context.Context, database *sql.DB, id int64) (*ReconcileResult, error) {
	request, err := GetDataRequest(database, id)
	if err != nil {
		return nil, fmt.Errorf("load data request %d: %w", id, err)
	}
	if request == nil {
		return nil, fmt.Errorf("no data request %d is recorded", id)
	}

	result := &ReconcileResult{
		RequestID: request.ID,
		Host:      request.Host,
		Asset:     request.Asset,
		Revision:  request.Revision,
		Status:    request.Status,
	}

	switch request.Status {
	case RequestCompleted, RequestFailed:
		result.Outcome = ReconcileSettled
		result.SettledStatus = request.Status
		result.Detail = fmt.Sprintf("request is already %s; reconciliation does not overwrite a settled request", request.Status)
		return result, nil
	case RequestPending:
		result.Outcome = ReconcileUnknown
		result.Detail = "request is pending and never started a remote run; there is nothing to observe"
		return result, nil
	}

	exec, binding := request.Binding()
	switch binding {
	case BindingUnbound:
		// A request created before run custody was persisted must refuse
		// authoritative settlement: there is no binding, and the remote
		// directory its original observer happened to use cannot be proven
		// to belong to this request from timestamps or shapes.
		result.Outcome = ReconcileUnknown
		result.Detail = "request has no recorded remote execution binding (created before run custody was persisted); reconciliation refuses to settle it from directory, pid, or time evidence — the missing binding is reported, not manufactured"
		return result, nil
	case BindingMalformed:
		result.Outcome = ReconcileUnknown
		result.Detail = fmt.Sprintf("recorded remote execution (host %q, run %q) is not a valid weft data-fetch run identity; the request stays running with custody preserved", request.RemoteHost, request.RemoteRunID)
		return result, nil
	}
	result.Run = &exec
	result.BoundAt = request.BoundAt

	observation := observeDetachedRun(ctx, exec)
	switch observation.State {
	case remoteRunUnreachable:
		result.Outcome = ReconcileUnknown
		result.Detail = fmt.Sprintf("could not observe run %s on %s: %v; the request stays running with custody preserved", exec.RunID, exec.Host, observation.Err)
		return result, nil
	case remoteRunRunning:
		result.Outcome = ReconcileRunning
		result.Detail = fmt.Sprintf("run %s on %s is still executing; the request stays running", exec.RunID, exec.Host)
		return result, nil
	case remoteRunOrphaned:
		// A gone pid with no status file is an unconfirmed termination: the
		// process may have been killed before its EXIT trap wrote the status.
		// That is never failure or completion evidence.
		result.Outcome = ReconcileUnknown
		result.Detail = fmt.Sprintf("run %s on %s has no live pid and no status file; termination is unconfirmed so the request stays running with custody preserved", exec.RunID, exec.Host)
		return result, nil
	case remoteRunMalformed:
		result.Outcome = ReconcileUnknown
		result.Detail = fmt.Sprintf("run %s on %s returned malformed evidence (%v); the request stays running with custody preserved", exec.RunID, exec.Host, observation.Err)
		return result, nil
	case remoteRunTerminal:
	}

	result.ExitCode = observation.ExitCode
	result.HasExitCode = true

	if observation.ExitCode != 0 {
		detail := remoteRunFailureDetail(exec, request.Asset, observation.ExitCode, observation.Stderr)
		settled, err := SettleDataRequestFailed(database, request.ID, detail)
		if err != nil {
			return nil, err
		}
		if !settled {
			return settledResultAfterLoss(database, result)
		}
		result.Outcome = ReconcileFailed
		result.Status = RequestFailed
		result.Detail = detail
		return result, nil
	}

	// Exit 0 alone does not mint readiness: the maintained downloader probe
	// must verify the asset on disk before the request may complete.
	entry, readyErr := inventoryEntryIfReady(ctx, exec.Host, request.Asset)
	if readyErr != nil {
		result.Outcome = ReconcileUnknown
		result.Detail = fmt.Sprintf("run %s on %s exited 0 but the asset is not verifiably ready, so completion is not settled: %v", exec.RunID, exec.Host, readyErr)
		return result, nil
	}
	entry.LastSeen = time.Now().UTC().Truncate(time.Second)
	if err := RecordAsset(database, entry); err != nil {
		return nil, fmt.Errorf("record verified asset for request %d: %w", request.ID, err)
	}
	settled, err := SettleDataRequestCompleted(database, request.ID, entry)
	if err != nil {
		return nil, err
	}
	if !settled {
		return settledResultAfterLoss(database, result)
	}
	result.Outcome = ReconcileCompleted
	result.Status = RequestCompleted
	result.Detail = fmt.Sprintf("run %s on %s exited 0 and %s verified ready on disk at %s (%s)", exec.RunID, exec.Host, request.Asset, entry.Path, formatByteSize(entry.SizeBytes))
	return result, nil
}

// remoteRunFailureDetail renders an observed nonzero exit through the
// downloader's own diagnosis, so a reconciled failure says the same thing the
// live path would have said about the same stderr.
func remoteRunFailureDetail(exec RemoteExecution, asset DataAsset, exitCode int, stderr string) string {
	runErr := fmt.Errorf("remote run %s exited %d", exec.RunID, exitCode)
	if exitCode == hfStallExitCode {
		return formatHFDownloadStallError(exec.Host, asset, stderr).Error()
	}
	return formatHFDownloadError(exec.Host, asset, stderr, runErr).Error()
}

// settledResultAfterLoss reports a request another observer settled between
// our observation and our compare-and-swap. The earlier outcome wins and is
// reported verbatim; nothing is overwritten.
func settledResultAfterLoss(database *sql.DB, result *ReconcileResult) (*ReconcileResult, error) {
	request, err := GetDataRequest(database, result.RequestID)
	if err != nil {
		return nil, fmt.Errorf("reload data request %d after lost settlement: %w", result.RequestID, err)
	}
	if request == nil {
		return nil, fmt.Errorf("data request %d disappeared during settlement", result.RequestID)
	}
	result.Status = request.Status
	result.Outcome = ReconcileSettled
	result.SettledStatus = request.Status
	result.Detail = fmt.Sprintf("another observer settled the request first (now %s); reconciliation does not overwrite it", request.Status)
	return result, nil
}

// --- exact-run observation -------------------------------------------------

type remoteRunState int

const (
	remoteRunUnreachable remoteRunState = iota
	remoteRunRunning
	remoteRunTerminal
	remoteRunOrphaned
	remoteRunMalformed
)

type remoteRunObservation struct {
	State    remoteRunState
	ExitCode int
	Stderr   string
	Err      error
}

// observeDetachedRun reads the exact recorded run directory once, through the
// same read-only probe the live poll loop uses. It classifies what the host
// reports; it never writes, spawns, restarts, or kills anything, and it never
// reads the run's retained secrets file.
func observeDetachedRun(ctx context.Context, exec RemoteExecution) remoteRunObservation {
	pollCtx, cancel := context.WithTimeout(ctx, detachedSpawnTimeout)
	defer cancel()
	stdout, stderr, err := hostCommandRunner(pollCtx, exec.Host, detachedPollCommand(detachedRunDir(exec.RunID)))
	if err != nil {
		wrapped := err
		if trimmed := strings.TrimSpace(stderr); trimmed != "" {
			wrapped = fmt.Errorf("%s: %w", trimmed, err)
		}
		return remoteRunObservation{State: remoteRunUnreachable, Err: wrapped}
	}

	head, capturedStderr := splitDetachedPoll(stdout)
	switch {
	case head == "RUNNING":
		return remoteRunObservation{State: remoteRunRunning}
	case head == "ORPHANED":
		return remoteRunObservation{State: remoteRunOrphaned, Stderr: capturedStderr}
	case strings.HasPrefix(head, "STATUS="):
		codeStr := strings.TrimSpace(strings.TrimPrefix(head, "STATUS="))
		code, perr := strconv.Atoi(codeStr)
		if perr != nil || code < 0 || code > 255 {
			return remoteRunObservation{
				State:  remoteRunMalformed,
				Err:    fmt.Errorf("run status %q is not an exit code", codeStr),
				Stderr: capturedStderr,
			}
		}
		return remoteRunObservation{State: remoteRunTerminal, ExitCode: code, Stderr: capturedStderr}
	default:
		return remoteRunObservation{
			State:  remoteRunMalformed,
			Err:    fmt.Errorf("unrecognized poll output %q", head),
			Stderr: capturedStderr,
		}
	}
}
