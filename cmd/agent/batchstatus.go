package main

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/runner"
)

// batchStatus reads job state files and runner state to produce batch status
// output for the given job IDs. Output format: one JOB|... line per job.
func batchStatus(jobIDs []int64) {
	homeDir, _ := os.UserHomeDir()
	if homeDir == "" {
		homeDir = "/tmp"
	}
	logDir := filepath.Join(homeDir, ".cache", "weft", "logs")
	stateFile := filepath.Join(homeDir, ".cache", "weft", "queue", opsqueue.StateFileName())

	// Load runner state
	state, err := runner.LoadState(stateFile)
	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: load state %s: %v\n", stateFile, err)
		state = runner.NewState()
	}

	pendingSet := make(map[int64]bool, len(state.Pending))
	for _, id := range state.Pending {
		pendingSet[id] = true
	}

	for _, jobID := range jobIDs {
		idStr := strconv.FormatInt(jobID, 10)

		// A matching completion record is authoritative even when the runner
		// has not yet released its persisted execution slot.
		if state.Current != nil && *state.Current == jobID {
			running := state.Running[idStr]
			if reportCompletedStatusFile(logDir, jobID, running.RunID) {
				continue
			}
			gpuDevs := gpuDevicesForJob(state, idStr)
			source := sourceExecutionStatus(logDir, jobID, running.RunID)
			runtime := runtimeObservationStatus(logDir, jobID, running.RunID)
			processState, processEvidence := inspectProcessState(logDir, jobID)
			switch processState {
			case "paused":
				fmt.Printf("JOB|%d|PAUSED|%s%s%s|run-v1|%d\n", jobID, gpuDevs, source, runtime, running.RunID)
			case "":
				if processEvidence == opsqueue.ObservationAbsent && statusFileObservation(logDir, jobID, running.RunID) == opsqueue.ObservationAbsent {
					fmt.Printf("JOB|%d|UNRESOLVED_CANDIDATE|%d\n", jobID, running.RunID)
					continue
				}
				fmt.Printf("JOB|%d|CURRENT|%s%s%s|run-v1|%d\n", jobID, gpuDevs, source, runtime, running.RunID)
			default:
				fmt.Printf("JOB|%d|CURRENT|%s%s%s|run-v1|%d\n", jobID, gpuDevs, source, runtime, running.RunID)
			}
			continue
		}

		// Check if pending. A pending entry with no payload cannot launch; if
		// terminal artifacts exist, surface those instead of hiding them behind
		// stale runner state.
		if pendingSet[jobID] && (jobPayloadExists(stateFile, jobID) || !terminalArtifactExists(logDir, jobID)) {
			reason := state.PendingReasons[idStr]
			if reason == "" {
				fmt.Printf("JOB|%d|QUEUED\n", jobID)
			} else {
				fmt.Printf("JOB|%d|QUEUED|%s\n", jobID, encodeBatchField(reason))
			}
			continue
		}

		// Check if running (in running map but not current)
		if running, ok := state.Running[idStr]; ok {
			if reportCompletedStatusFile(logDir, jobID, running.RunID) {
				continue
			}
			gpuDevs := gpuDevicesForJob(state, idStr)
			source := sourceExecutionStatus(logDir, jobID, running.RunID)
			runtime := runtimeObservationStatus(logDir, jobID, running.RunID)
			processState, processEvidence := inspectProcessState(logDir, jobID)
			switch processState {
			case "paused":
				fmt.Printf("JOB|%d|PAUSED|%s%s%s|run-v1|%d\n", jobID, gpuDevs, source, runtime, running.RunID)
			case "":
				if processEvidence == opsqueue.ObservationAbsent && statusFileObservation(logDir, jobID, running.RunID) == opsqueue.ObservationAbsent {
					fmt.Printf("JOB|%d|UNRESOLVED_CANDIDATE|%d\n", jobID, running.RunID)
					continue
				}
				fmt.Printf("JOB|%d|RUNNING|%s%s%s|run-v1|%d\n", jobID, gpuDevs, source, runtime, running.RunID)
			default:
				fmt.Printf("JOB|%d|RUNNING|%s%s%s|run-v1|%d\n", jobID, gpuDevs, source, runtime, running.RunID)
			}
			continue
		}

		if rejected, ok := state.Rejected[idStr]; ok && rejected.RunID > 0 {
			fmt.Printf("JOB|%d|PREFLIGHT_REJECTED|%d|%s|%s|%d\n", jobID, rejected.RejectedAt, rejected.FailureReason, version, rejected.RunID)
			continue
		}
		// Check for the preflight-rejected sentinel. This file is written by
		// the runner when a preflight check (currently: source provenance)
		// fails before the attempt was stamped with a startTime. We surface it
		// distinctly so local sync can record the attempt without a
		// misleading exit_code / start_time / end_time.
		preflightFile := filepath.Join(logDir, fmt.Sprintf("%d.preflight_rejected", jobID))
		if _, err := os.Stat(preflightFile); err == nil {
			ts := fileMtime(preflightFile)
			fr := readFailureReason(logDir, jobID)
			fmt.Printf("JOB|%d|PREFLIGHT_REJECTED|%d|%s|%s\n", jobID, ts, fr, version)
			continue
		}

		// Check status file
		if reportCompletedStatusFile(logDir, jobID, 0) {
			continue
		}

		// Fall back to finished state when the status file is unavailable.
		if finished, ok := state.Finished[idStr]; ok {
			reportCompletedStatus(logDir, jobID, 0, finished.ExitCode, finished.FinishedAt)
			continue
		}

		// Check if process exists (not in state but has pid file)
		processState, _ := inspectProcessState(logDir, jobID)
		switch processState {
		case "paused":
			fmt.Printf("JOB|%d|PAUSED|\n", jobID)
		case "running":
			fmt.Printf("JOB|%d|RUNNING|\n", jobID)
		default:
			fmt.Printf("JOB|%d|DEAD\n", jobID)
		}
	}
}

// encodeBatchField keeps arbitrary persisted text on one unambiguous protocol
// field, so pipes and line breaks cannot create or shift status records.
func encodeBatchField(value string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(value))
}

// batchRuntimeProtocolV1 marks the explicitly versioned runtime block the
// controller's queue-batch parser consumes. The block carries base64 of the
// JSON runtime observation and sits immediately before the line's versioned
// trailer, so existing source and run-v1 fields keep their positions.
const batchRuntimeProtocolV1 = "runtime-v1"

// runtimeObservationStatus reports the worker's own runtime evidence (worker
// hostname and setup clock) from the sidecar .meta record, only when that
// record names the same physical run as the worker state or completion
// capture. A legacy record without host and clock evidence, or one that
// fails its identity fence, emits nothing: missing evidence stays unknown
// and is never replaced by the requested placement or a controller clock.
func runtimeObservationStatus(logDir string, jobID, runID int64) string {
	return runtimeObservationBlock(logDir, jobID, runID, 0)
}

// runtimeObservationBlock builds the versioned runtime block. endTime, when
// positive, is the producer completion record's end clock — never a
// controller-side mtime.
func runtimeObservationBlock(logDir string, jobID, runID, endTime int64) string {
	if runID <= 0 {
		return ""
	}
	data, err := os.ReadFile(filepath.Join(logDir, fmt.Sprintf("%d.meta", jobID)))
	if err != nil {
		return ""
	}
	observed, err := readRuntimeMetaObservation(data, jobID, runID)
	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: runtime sidecar for job %d run %d: %v\n", jobID, runID, err)
		return ""
	}
	if observed == nil {
		return ""
	}
	if endTime > 0 {
		observed.EndTime = endTime
	}
	payload, err := json.Marshal(observed)
	if err != nil {
		return ""
	}
	return "|" + batchRuntimeProtocolV1 + "|" + base64.StdEncoding.EncodeToString(payload)
}

// readRuntimeMetaObservation extracts the runtime evidence the worker wrote
// into its .meta sidecar (host, start_time), refusing records that do not
// name this exact job and run, or that carry duplicate or malformed fields.
// A record with neither host nor clock evidence reports no observation.
func readRuntimeMetaObservation(data []byte, jobID, runID int64) (*db.AttemptRuntimeObservation, error) {
	var observed db.AttemptRuntimeObservation
	var recordedJob, recordedRun string
	var seen uint16
	for rest := string(data); rest != ""; {
		line, remaining, _ := strings.Cut(rest, "\n")
		rest = remaining
		key, value, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		value = strings.TrimSpace(value)
		var bit uint16
		switch key {
		case "job_id":
			bit, recordedJob = 1, value
		case "run_id":
			bit, recordedRun = 2, value
		case "host":
			bit = 4
			observed.Host = value
		case "start_time":
			bit = 8
			parsed, err := strconv.ParseInt(value, 10, 64)
			if err != nil || parsed <= 0 {
				return nil, fmt.Errorf("invalid runtime start timestamp")
			}
			observed.StartTime = parsed
		default:
			continue
		}
		if seen&bit != 0 {
			return nil, fmt.Errorf("duplicate runtime field %s", key)
		}
		seen |= bit
	}
	if observed.Host == "" && observed.StartTime == 0 {
		return nil, nil
	}
	parsedJob, err := strconv.ParseInt(recordedJob, 10, 64)
	if err != nil || parsedJob != jobID {
		return nil, fmt.Errorf("runtime sidecar job does not match")
	}
	parsedRun, err := strconv.ParseInt(recordedRun, 10, 64)
	if err != nil || parsedRun != runID {
		return nil, fmt.Errorf("runtime sidecar run does not match run %d", runID)
	}
	observed.SchemaVersion = db.AttemptRuntimeSchemaVersion
	return &observed, nil
}

// sourceExecutionStatus reports source evidence only when the sidecar names
// the same physical run as the worker state or completion capture.
func sourceExecutionStatus(logDir string, jobID, runID int64) string {
	if runID <= 0 {
		return ""
	}
	data, err := os.ReadFile(filepath.Join(logDir, fmt.Sprintf("%d.meta", jobID)))
	if err != nil {
		return ""
	}
	meta := make(map[string]string)
	for _, line := range strings.Split(string(data), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if ok {
			meta[key] = value
		}
	}
	recordedRunID, err := strconv.ParseInt(meta["run_id"], 10, 64)
	if err != nil || recordedRunID != runID {
		return ""
	}
	if meta["source_dispatch_mode"] == "" {
		return ""
	}
	return fmt.Sprintf("|%s|%s|%s|%s|%s|%s|%s|%s",
		meta["source_dispatch_mode"],
		meta["source_identity_kind"],
		meta["source_dispatched_sha256"],
		meta["source_verified_sha256"],
		meta["source_verification"],
		meta["source_verified_at"],
		meta["agent_version"],
		meta["source_root_count"],
	)
}

func jobPayloadExists(stateFile string, jobID int64) bool {
	queueDir := filepath.Dir(stateFile)
	path := filepath.Join(queueDir, fmt.Sprintf("job-%d.json", jobID))
	_, err := os.Stat(path)
	return err == nil
}

func terminalArtifactExists(logDir string, jobID int64) bool {
	paths := []string{
		filepath.Join(logDir, fmt.Sprintf("%d.preflight_rejected", jobID)),
		filepath.Join(logDir, fmt.Sprintf("%d.status", jobID)),
	}
	for _, path := range paths {
		if _, err := os.Stat(path); err == nil {
			return true
		}
	}
	return false
}

func readJobCompletionToken(metaPath string) (string, error) {
	data, err := os.ReadFile(metaPath)
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(data), "\n") {
		if token, ok := strings.CutPrefix(line, "completion_token="); ok {
			return token, nil
		}
	}
	return "", nil
}

func reportCompletedStatusFile(logDir string, jobID, expectedRunID int64) bool {
	statusFile := filepath.Join(logDir, fmt.Sprintf("%d.status", jobID))
	data, err := os.ReadFile(statusFile)
	if err != nil {
		return false
	}
	var exitCode int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &exitCode); err != nil {
		return false
	}
	return reportCompletedStatus(logDir, jobID, expectedRunID, exitCode, fileMtime(statusFile))
}

func reportCompletedStatus(logDir string, jobID, expectedRunID int64, exitCode int, mtime int64) bool {
	base := filepath.Join(logDir, strconv.FormatInt(jobID, 10))
	token, metaErr := readJobCompletionToken(base + ".meta")
	rec, recErr := runner.ReadCompletionRecord(runner.JobPaths{Completion: base + ".completion.json"})
	if recErr == nil && expectedRunID != 0 && rec.RunID != expectedRunID {
		return false
	}
	pending := (metaErr != nil && !errors.Is(metaErr, os.ErrNotExist)) ||
		(recErr != nil && (!errors.Is(recErr, os.ErrNotExist) || token != "")) ||
		(recErr == nil && (rec.ExitCode != exitCode || (token != "" && rec.CompletionToken != token)))
	if recErr == nil && token == "" {
		completionInfo, statErr := os.Stat(base + ".completion.json")
		_, statusErr := os.Stat(base + ".status")
		pending = pending || statErr != nil || (statusErr == nil && completionInfo.ModTime().Unix() < mtime)
	}
	if pending {
		fmt.Printf("JOB|%d|CAPTURE_PENDING\n", jobID)
		return true
	}
	runID := int64(0)
	var captured *runner.CompletionRecord
	if recErr == nil {
		runID = rec.RunID
		captured = &rec
	}
	if expectedRunID != 0 && runID != expectedRunID {
		return false
	}
	source := sourceExecutionStatus(logDir, jobID, runID)
	if source == "" {
		source = strings.Repeat("|", 8)
	}
	// The runtime block's end clock is the producer completion record's end —
	// never this status file's mtime, which only says when the controller
	// observed the exit.
	runtime := ""
	if captured != nil && captured.EndTime > 0 {
		runtime = runtimeObservationBlock(logDir, jobID, runID, captured.EndTime)
	}
	payload, err := json.Marshal(captured)
	if err != nil {
		return false
	}
	fmt.Printf("JOB|%d|COMPLETED|%d|%d|%d|%s%s%s|completion-v1|%s\n",
		jobID, exitCode, mtime, runID, readFailureReason(logDir, jobID), source, runtime, base64.StdEncoding.EncodeToString(payload))
	return true
}

func readFailureReason(logDir string, jobID int64) string {
	path := filepath.Join(logDir, fmt.Sprintf("%d.failure_reason", jobID))
	data, err := os.ReadFile(path)
	if err != nil {
		return ""
	}
	return db.SanitizeFailureReason(strings.TrimSpace(string(data)))
}

func completionRunID(logDir string, jobID int64) int64 {
	path := filepath.Join(logDir, fmt.Sprintf("%d.completion.json", jobID))
	data, err := os.ReadFile(path)
	if err != nil {
		return 0
	}
	var rec runner.CompletionRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return 0
	}
	return rec.RunID
}

func fileMtime(path string) int64 {
	info, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return info.ModTime().Unix()
}

func gpuDevicesForJob(state *runner.State, idStr string) string {
	if rs, ok := state.Running[idStr]; ok {
		return strings.Join(rs.GPUDevices, ",")
	}
	return ""
}

// checkProcessState reads the PID files and returns "running", "paused", or
// empty when no live process is confirmed.
func checkProcessState(logDir string, jobID int64) string {
	state, _ := inspectProcessState(logDir, jobID)
	return state
}

func statusFileObservation(logDir string, jobID, expectedRunID int64) string {
	path := filepath.Join(logDir, fmt.Sprintf("%d.status", jobID))
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return opsqueue.ObservationAbsent
		}
		return opsqueue.ObservationUnknown
	}
	var exitCode int
	if _, err := fmt.Sscanf(strings.TrimSpace(string(data)), "%d", &exitCode); err != nil {
		return opsqueue.ObservationUnknown
	}
	if expectedRunID != 0 && completionRunID(logDir, jobID) != expectedRunID {
		return opsqueue.ObservationUnknown
	}
	return opsqueue.ObservationPresent
}

func inspectProcessState(logDir string, jobID int64) (string, string) {
	unknown := false
	for _, suffix := range []string{"pgid", "pid"} {
		path := filepath.Join(logDir, fmt.Sprintf("%d.%s", jobID, suffix))
		pid, found, err := runner.ReadPIDFileDetailed(path)
		if err != nil {
			unknown = true
			continue
		}
		if !found || !runner.CheckPIDAlive(pid) || runner.CheckProcessZombie(pid) {
			continue
		}
		if runner.CheckProcessStopped(pid) {
			return "paused", opsqueue.ObservationPresent
		}
		return "running", opsqueue.ObservationPresent
	}
	if unknown {
		return "", opsqueue.ObservationUnknown
	}
	return "", opsqueue.ObservationAbsent
}

func processObservation(logDir string, jobID int64) string {
	_, observation := inspectProcessState(logDir, jobID)
	return observation
}

// parseBatchStatusArgs parses "batch-status id1 id2 ..." arguments.
// It still accepts "--queue default" for compatibility, but rejects any other queue.
func parseBatchStatusArgs(args []string) (jobIDs []int64, err error) {
	for i := 0; i < len(args); i++ {
		if args[i] == "--queue" && i+1 < len(args) {
			if args[i+1] != opsqueue.AgentLegacyQueueArg {
				return nil, fmt.Errorf("unsupported queue %q; only %q is supported", args[i+1], opsqueue.AgentLegacyQueueArg)
			}
			i++
			continue
		}
		if args[i] == "--queue" {
			return nil, errors.New("missing value after --queue")
		}
		if id, err := strconv.ParseInt(args[i], 10, 64); err == nil {
			jobIDs = append(jobIDs, id)
		}
	}
	return jobIDs, nil
}
