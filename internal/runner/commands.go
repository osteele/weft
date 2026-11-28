package runner

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"time"

	"github.com/osteele/weft/internal/commandintent"
	"github.com/osteele/weft/internal/dataplane"
	"github.com/osteele/weft/internal/opsqueue"
)

// CommandProcessor reads the append-only JSONL command log and processes
// new commands since the last cursor position.
type CommandProcessor struct {
	commandsFile string
	queueDir     string
	logDir       string
}

// CommandResult describes the outcome of processing all new commands.
type CommandResult struct {
	StopRequested         bool
	HandoverStopRequested bool
	RestartRequested      bool
	RestartEnv            []string
	RecoveredCompletions  []PostJobCapture
}

// NewCommandProcessor creates a processor for the given commands file.
// logDir is where job artifacts (.status, .log, .meta, …) live; it may be
// empty in tests that don't exercise the archive-on-add path.
func NewCommandProcessor(commandsFile, queueDir, logDir string) *CommandProcessor {
	return &CommandProcessor{
		commandsFile: commandsFile,
		queueDir:     queueDir,
		logDir:       logDir,
	}
}

// jobIsLive reports whether jobID is currently in Running or matches the
// Current job marker. Callers must already hold state.mu (read or write).
// Used by the OpAdd handler to avoid archiving in-flight artifacts of a
// running attempt when a duplicate OpAdd arrives.
func (cp *CommandProcessor) jobIsLive(state *State, jobID int64) bool {
	if _, ok := state.Running[strconv.FormatInt(jobID, 10)]; ok {
		return true
	}
	if state.Current != nil && *state.Current == jobID {
		return true
	}
	return false
}

// sameAttemptTerminalRecord returns durable completion evidence for a duplicate add.
func (cp *CommandProcessor) sameAttemptTerminalRecord(state *State, job *opsqueue.CommandJob) (CompletionRecord, bool) {
	if job == nil || job.RunID == 0 || cp.logDir == "" || cp.jobIsLive(state, job.ID) {
		return CompletionRecord{}, false
	}
	return ConfirmedTerminalCompletion(cp.logDir, job.ID, job.RunID)
}

// ConfirmedTerminalCompletion returns positive completion evidence for the exact
// attempt. False means unconfirmed, including unreadable or legacy evidence.
func ConfirmedTerminalCompletion(logDir string, jobID, runID int64) (CompletionRecord, bool) {
	if logDir == "" || jobID <= 0 || runID <= 0 {
		return CompletionRecord{}, false
	}
	completionFile := filepath.Join(logDir, fmt.Sprintf("%d.completion.json", jobID))
	data, err := os.ReadFile(completionFile)
	if err != nil {
		return CompletionRecord{}, false
	}
	var parsed struct {
		CompletionRecord
		ExitCode *int `json:"exit_code"`
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		return CompletionRecord{}, false
	}
	rec := parsed.CompletionRecord
	if rec.RunID != runID || rec.RunID == 0 || rec.EndTime <= 0 || parsed.ExitCode == nil {
		return CompletionRecord{}, false
	}
	rec.ExitCode = *parsed.ExitCode
	return rec, true
}

// The runner treats failed command/state atomic commits as fatal to this tick.
// Kept as the existing tick sentinel so deferred adds get the same protection
// as exact-run cancel fences.
var errCancelFencePersistence = errors.New("queue command persistence failed")

// ProcessCommands reads new lines from the commands file and applies them to the state.
// Returns a CommandResult indicating whether stop/restart was requested.
func (cp *CommandProcessor) ProcessCommands(state *State) (CommandResult, error) {
	result := CommandResult{}

	f, err := os.Open(cp.commandsFile)
	if os.IsNotExist(err) {
		return result, nil
	}
	if err != nil {
		return result, fmt.Errorf("open commands file: %w", err)
	}
	defer f.Close()

	lineNum := 0
	reader := bufio.NewReader(f)
	// Only uninterpretable commands hold the shared cursor. Conflicting adds
	// are captured in durable per-job state instead.
	var held error

	for {
		line, readErr := reader.ReadBytes('\n')
		if readErr != nil && !errors.Is(readErr, io.EOF) {
			return result, fmt.Errorf("read commands: %w", readErr)
		}
		if len(line) == 0 && errors.Is(readErr, io.EOF) {
			break
		}
		lineNum++

		// Skip already-processed lines
		if lineNum <= state.CursorLineValue() {
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}

		line = bytes.TrimRight(line, "\r\n")
		if len(line) == 0 {
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}

		var cmd opsqueue.QueueCommand
		if err := json.Unmarshal(line, &cmd); err != nil {
			fmt.Fprintf(os.Stderr, "warning: skip malformed queue command at line %d: %v\n", lineNum, err)
			if held == nil {
				state.SetCursorLine(lineNum)
			}
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}
		// A restart may cross a genuinely uninterpretable command; other
		// operations stay behind it until an upgraded agent replays the log.
		if held != nil {
			if cmd.Op == opsqueue.OpRestart && cmd.ProtocolVersion <= opsqueue.QueueProtocolVersion && lineNum > state.RestartHonoredLineValue() {
				state.SetRestartHonoredLine(lineNum)
				result.RestartRequested = true
				result.RestartEnv = append([]string(nil), cmd.Env...)
				return result, held
			}
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}
		// A command this agent cannot interpret stays ahead of the cursor so an
		// upgraded agent replays it. Senders stamp each command with the lowest
		// protocol that understands it, and queue update negotiates the live
		// runner's protocol before sending handover_stop, so a command is held
		// only when a newer client sends work this runner predates.
		if cmd.ProtocolVersion > opsqueue.QueueProtocolVersion {
			held = fmt.Errorf(
				"queue command at line %d requires protocol %d; this agent supports %d",
				lineNum, cmd.ProtocolVersion, opsqueue.QueueProtocolVersion)
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}

		if cmd.Op == opsqueue.OpCancelAttempt && (cmd.ProtocolVersion < opsqueue.QueueProtocolVersionCancelAttempt || cmd.JobID <= 0 || cmd.RunID <= 0 || cmd.Job != nil) {
			held = fmt.Errorf("cancel_attempt at line %d requires protocol 6 and positive job_id and run_id", lineNum)
			fmt.Fprintln(os.Stderr, held)
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}
		if cmd.Op == opsqueue.OpHostAdmission && (cmd.ProtocolVersion < opsqueue.QueueProtocolVersionHostAdmission || cmd.AdmissionGeneration <= 0 || cmd.Job != nil || cmd.JobID != 0 || cmd.RunID != 0) {
			// An unidentified policy is never applied, so it can neither open
			// nor close admission, and no later agent could interpret it
			// differently. Holding the cursor here would block add, cancel and
			// stop behind it forever; replaying the line refuses it again.
			fmt.Fprintf(os.Stderr, "warning: refuse host_admission at line %d: requires protocol %d, a positive generation, and no job identity\n",
				lineNum, opsqueue.QueueProtocolVersionHostAdmission)
			state.SetCursorLine(lineNum)
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}
		if (cmd.Op == opsqueue.OpReleaseMoveAttempt || cmd.Op == opsqueue.OpRetireQueuedMoveSource) && moveCommandMalformed(cmd) {
			// An unidentified release or retirement is never applied and no
			// receipt is written, so it can neither unblock a held target nor
			// authorize a cutover. Like an unidentified admission policy it
			// does not hold the shared cursor in front of later work.
			fmt.Fprintf(os.Stderr, "warning: refuse %s at line %d: requires protocol %d, positive job_id, run_id and move_intent_id (and admission_generation for retirement), and no job payload\n",
				cmd.Op, lineNum, opsqueue.QueueProtocolVersionMoveHandoff)
			state.SetCursorLine(lineNum)
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}
		unsupported := false
		durableAdd := false
		durableCancel := false
		var restoreAdmission func()
		// restoreMove undoes a move hold/retirement transition when its state
		// commit fails; afterCommit runs destructive file cleanup only after
		// the transition is durable with its cursor.
		var restoreMove, afterCommit func()

		state.mu.Lock()
		switch cmd.Op {
		case opsqueue.OpAdd:
			if cmd.Job != nil {
				if refusal := heldMoveAddRefusal(cmd); refusal != "" {
					// Never accepted unheld: an add that names a move intent but
					// cannot carry an exact hold is refused outright.
					fmt.Fprintf(os.Stderr, "warning: refuse held move add at line %d: %s\n", lineNum, refusal)
					break
				}
				if state.attemptCanceledLocked(cmd.Job.ID, cmd.Job.RunID) {
					break
				}
				jobIDStr := strconv.FormatInt(cmd.Job.ID, 10)
				if rejected, ok := state.Rejected[jobIDStr]; ok && cmd.Job.RunID > 0 && rejected.RunID == cmd.Job.RunID {
					if state.PendingRuns[jobIDStr] == cmd.Job.RunID {
						state.removePendingLocked(cmd.Job.ID)
					}
					break
				}
				if rec, dup := cp.sameAttemptTerminalRecord(state, cmd.Job); dup {
					if deferred, ok := state.DeferredAdds[jobIDStr]; ok && deferred.RunID != cmd.Job.RunID {
						break // do not let a late predecessor duplicate displace its successor
					}
					if pendingRun := state.PendingRuns[jobIDStr]; pendingRun > 0 && pendingRun != cmd.Job.RunID {
						break
					}
					if state.PendingRuns[jobIDStr] == cmd.Job.RunID {
						state.removePendingLocked(cmd.Job.ID)
					}
					state.Finished[jobIDStr] = FinishedJobState{
						RunID:    rec.RunID,
						ExitCode: rec.ExitCode, FinishedAt: rec.EndTime, ObservedAt: time.Now().Unix(),
					}
					if err := RecordDeclaredArtifacts(cmd.Job.ID, cmd.Job.Produces, cmd.Job.Outputs); err != nil {
						WriteManifestErrorFile(NewJobPaths(cp.logDir, cmd.Job.ID), "recovered duplicate dispatch: "+err.Error())
					}
					capture := recoveredCompletionCapture(cmd.Job.ID, RunningJobState{}, rec, cp.logDir)
					capture.OutputDirs = cmd.Job.OutputDirs
					if capture.WorkDir == "" {
						capture.WorkDir = cmd.Job.Dir
					}
					result.RecoveredCompletions = append(result.RecoveredCompletions, capture)
					break
				}
				if refusal := cp.moveHoldAddConflictLocked(state, cmd.Job); refusal != "" {
					fmt.Fprintf(os.Stderr, "warning: refuse add of job %d run %d at line %d: %s\n", cmd.Job.ID, cmd.Job.RunID, lineNum, refusal)
					break
				}
				heldFor := cmd.Job.HeldForMoveIntentID
				live := cp.jobIsLive(state, cmd.Job.ID)
				running, occupied := state.Running[jobIDStr]
				_, deferredExists := state.DeferredAdds[jobIDStr]
				if occupied && running.RunID != cmd.Job.RunID ||
					deferredExists && (!occupied || running.RunID != cmd.Job.RunID) ||
					live && !occupied {
					// Keep the predecessor's descriptor and primary artifacts intact.
					// The successor is persisted with the cursor, but is not Pending
					// (and cannot stage or start) until the slot is released.
					if previous, ok := state.DeferredAdds[jobIDStr]; ok && previous.RunID == cmd.Job.RunID {
						if previous.UpdateID > cmd.Job.UpdateID {
							*cmd.Job = previous
						} else {
							mergeResourceFields(cmd.Job, &previous)
						}
					}
					if state.DeferredAdds == nil {
						state.DeferredAdds = make(map[string]opsqueue.CommandJob)
					}
					if _, exists := state.DeferredAdds[jobIDStr]; !exists {
						state.DeferredOrder = append(state.DeferredOrder, cmd.Job.ID)
					}
					if heldFor > 0 {
						cmd.Job.HeldForMoveIntentID = heldFor
						state.recordMoveHoldLocked(cmd.Job.ID, cmd.Job.RunID, heldFor)
					}
					state.DeferredAdds[jobIDStr] = *cmd.Job
					state.StopRequested = false
					durableAdd = true
					break
				}
				// Write job data file first so a write failure leaves prior
				// artifacts intact (no archived-but-unrun limbo).
				if err := writeJobFile(cp.queueDir, cmd.Job); err != nil {
					state.mu.Unlock()
					return result, fmt.Errorf("write job file at line %d: %w", lineNum, err)
				} else {
					retireUpdateAcknowledgmentsForJob(state, cmd.Job.ID, cmd.Job.RunID)
					// Expose the exact queued run even when a legacy runner-state
					// snapshot already had this job in Pending.
					if slices.Contains(state.Pending, cmd.Job.ID) {
						if current, readErr := ReadJobFile(cp.queueDir, cmd.Job.ID); readErr == nil && current.RunID > 0 {
							if state.PendingRuns == nil {
								state.PendingRuns = make(map[string]int64)
							}
							state.PendingRuns[jobIDStr] = current.RunID
						}
					}
					// A duplicate dispatch of the attempt whose inputs are
					// being prepared keeps that preparation and its queue
					// position. A different attempt fences it: removing the
					// record makes the runner discard the old preparer's
					// result instead of starting it for the new run.
					if rec, preparing := state.Preparing[jobIDStr]; preparing {
						if rec.RunID == cmd.Job.RunID {
							live = true
						} else {
							delete(state.Preparing, jobIDStr)
						}
					}
					// Archive any prior on-host artifacts (.status, .log,
					// .meta, …) so a re-added job ID is treated as a fresh
					// attempt. Without this, a leftover primary .status from
					// a previous completed/failed run causes startJob() to
					// silently skip the job via JobCompleted.
					//
					// Skip when the job is currently running on this host:
					// archive would rename live .heartbeat/.timeseries/.pid
					// out from under the running monitor. A duplicate OpAdd
					// for a live job is legitimate (host_sync forward
					// reconcile, retry paths) — mergeResourceFields
					// in writeJobFile already covers that case.
					if cp.logDir != "" && !live {
						if err := ArchiveExistingFiles(cp.logDir, cmd.Job.ID); err != nil {
							state.mu.Unlock()
							return result, fmt.Errorf("archive prior artifacts for job %d at line %d: %w", cmd.Job.ID, lineNum, err)
						}
					}
					restoreMove = state.pruneSupersededMoveRecordsLocked(cmd.Job.ID, cmd.Job.RunID)
					if heldFor > 0 {
						// The descriptor (written above, carrying the field) and
						// the held record commit with the cursor. The attempt is
						// queue-accepted but is never prepared, set up or started
						// until the exact release is applied.
						state.recordMoveHoldLocked(cmd.Job.ID, cmd.Job.RunID, heldFor)
						durableAdd = true
					}
					// Each add starts a fresh hold history; earlier holds
					// remain in their queue.held entries.
					state.ResetHoldLocked(cmd.Job.ID)
					if !live {
						delete(state.Rejected, jobIDStr)
						if state.PendingRuns == nil {
							state.PendingRuns = make(map[string]int64)
						}
						state.PendingRuns[jobIDStr] = cmd.Job.RunID
						state.addPendingLocked(cmd.Job.ID)
						// Cancel any pending stop — new work arrived.
						state.StopRequested = false
					}
				}
			}

		case opsqueue.OpUpdate:
			if cmd.ProtocolVersion < opsqueue.QueueProtocolVersionQueuedUpdate {
				state.recordUpdateRefusalLocked(cmd.Job, fmt.Errorf("missing compatible operation version"))
				fmt.Fprintln(os.Stderr, "warning: queued update refused: missing compatible operation version")
				break
			}
			if err := cp.updateQueuedJob(state, cmd.Job, ""); err != nil {
				state.recordUpdateRefusalLocked(cmd.Job, err)
				fmt.Fprintf(os.Stderr, "warning: queued update refused: %v\n", err)
			} else {
				cp.recordAppliedUpdateLocked(state, cmd.Job)
			}

		case opsqueue.OpAdoptQueuedUpdate:
			if cmd.ProtocolVersion < opsqueue.QueueProtocolVersionQueuedAdoption || cmd.ExpectedSourceManifestSHA256 == "" {
				state.recordUpdateRefusalLocked(cmd.Job, fmt.Errorf("compatible version and expected source are required"))
				fmt.Fprintln(os.Stderr, "warning: queued adoption refused: compatible version and expected source are required")
				break
			}
			if err := cp.updateQueuedJob(state, cmd.Job, cmd.ExpectedSourceManifestSHA256); err != nil {
				state.recordUpdateRefusalLocked(cmd.Job, err)
				fmt.Fprintf(os.Stderr, "warning: queued adoption refused: %v\n", err)
			} else {
				cp.recordAppliedUpdateLocked(state, cmd.Job)
			}

		case opsqueue.OpPriority:
			if _, deferred := state.DeferredAdds[strconv.FormatInt(cmd.JobID, 10)]; deferred {
				state.DeferredOrder = slices.DeleteFunc(state.DeferredOrder, func(id int64) bool { return id == cmd.JobID })
				state.DeferredOrder = slices.Insert(state.DeferredOrder, 0, cmd.JobID)
			} else {
				state.priorityPendingLocked(cmd.JobID)
			}

		case opsqueue.OpCancelAttempt:
			key := strconv.FormatInt(cmd.RunID, 10)
			if prior, ok := state.CanceledAttempts[key]; ok && (prior.JobID != cmd.JobID || prior.RunID != cmd.RunID) {
				state.mu.Unlock()
				return result, fmt.Errorf("cancel_attempt at line %d conflicts with run %d bound to job %d", lineNum, cmd.RunID, prior.JobID)
			}
			if state.CanceledAttempts == nil {
				state.CanceledAttempts = make(map[string]opsqueue.RunnerCanceledAttempt)
			}
			state.CanceledAttempts[key] = opsqueue.RunnerCanceledAttempt{JobID: cmd.JobID, RunID: cmd.RunID}
			jobKey := strconv.FormatInt(cmd.JobID, 10)
			if deferred, ok := state.DeferredAdds[jobKey]; ok && deferred.RunID == cmd.RunID {
				delete(state.DeferredAdds, jobKey)
				state.DeferredOrder = slices.DeleteFunc(state.DeferredOrder, func(id int64) bool { return id == cmd.JobID })
			}
			// An unreadable descriptor is unknown, not permission to delete a
			// newer attempt. A matching pending run is withdrawn even when the
			// file is missing; a matching descriptor alone is safe to remove.
			descriptor, descriptorErr := ReadJobFile(cp.queueDir, cmd.JobID)
			matchesFile := descriptorErr == nil && descriptor.ID == cmd.JobID && descriptor.RunID == cmd.RunID
			pendingRun := state.PendingRuns[jobKey]
			if (pendingRun == cmd.RunID && (descriptorErr != nil || matchesFile)) ||
				(pendingRun == 0 && matchesFile && slices.Contains(state.Pending, cmd.JobID)) {
				state.removePendingLocked(cmd.JobID)
			}
			if preparing, ok := state.Preparing[jobKey]; ok && preparing.RunID == cmd.RunID {
				delete(state.Preparing, jobKey)
			}
			if matchesFile && !cp.jobIsLive(state, cmd.JobID) {
				removeJobFile(cp.queueDir, cmd.JobID)
			}
			durableCancel = true

		case opsqueue.OpCancel:
			delete(state.DeferredAdds, strconv.FormatInt(cmd.JobID, 10))
			state.DeferredOrder = slices.DeleteFunc(state.DeferredOrder, func(id int64) bool { return id == cmd.JobID })
			state.removePendingLocked(cmd.JobID)
			delete(state.Rejected, strconv.FormatInt(cmd.JobID, 10))
			// Fence an in-flight preparation; the runner cancels its context
			// and discards whatever it later returns.
			delete(state.Preparing, strconv.FormatInt(cmd.JobID, 10))
			if !cp.jobIsLive(state, cmd.JobID) {
				removeJobFile(cp.queueDir, cmd.JobID)
			}

		case opsqueue.OpHostAdmission:
			previousGeneration, previousCordoned := state.AdmissionGeneration, state.AdmissionCordoned
			switch {
			case cmd.AdmissionGeneration > state.AdmissionGeneration:
				state.AdmissionGeneration = cmd.AdmissionGeneration
				state.AdmissionCordoned = cmd.AdmissionCordoned
			case cmd.AdmissionGeneration == state.AdmissionGeneration && cmd.AdmissionCordoned != state.AdmissionCordoned:
				// One generation names one policy. A conflicting value can
				// only come from a controller that lost the generation it
				// issued; it fails closed and never reopens admission. The
				// controller observes the mismatch and re-issues its policy
				// above this generation.
				fmt.Fprintf(os.Stderr, "warning: host_admission at line %d conflicts with persisted generation %d; admission stays closed\n",
					lineNum, cmd.AdmissionGeneration)
				state.AdmissionCordoned = true
			default:
				// A replayed or delayed older generation changes nothing.
			}
			if previousCordoned && !state.AdmissionCordoned {
				state.clearAdmissionHoldReasonsLocked()
			}
			restoreAdmission = func() {
				state.AdmissionGeneration, state.AdmissionCordoned = previousGeneration, previousCordoned
			}
			// Persist policy and cursor in one state commit, including a
			// replay after an earlier failed save.
			durableCancel = true

		case opsqueue.OpReleaseMoveAttempt:
			restore, refusal := state.releaseMoveHoldLocked(cmd.JobID, cmd.RunID, cmd.MoveIntentID)
			if refusal != "" {
				// Nothing is released and no receipt changes; the exact hold,
				// if any, stays in force. The controller observes the record.
				fmt.Fprintf(os.Stderr, "warning: release_move_attempt at line %d for job %d run %d intent %d refused: %s\n",
					lineNum, cmd.JobID, cmd.RunID, cmd.MoveIntentID, refusal)
			}
			if restore != nil {
				restoreMove = restore
				// The release is observable only together with its cursor.
				durableCancel = true
			}

		case opsqueue.OpRetireQueuedMoveSource:
			restore, cleanup, changed := cp.retireQueuedMoveSourceLocked(state, cmd)
			if changed {
				restoreMove, afterCommit = restore, cleanup
				// The receipt and any fence commit with the cursor.
				durableCancel = true
			}

		case opsqueue.OpStop:
			if cmd.ExpectedRunnerPID != 0 && cmd.ExpectedRunnerPID != os.Getpid() {
				break
			}
			state.StopRequested = true
			result.StopRequested = true

		case opsqueue.OpHandoverStop:
			if cmd.ProtocolVersion < opsqueue.QueueProtocolVersionHandoverStop {
				state.mu.Unlock()
				return result, fmt.Errorf("handover stop requires queue protocol %d", opsqueue.QueueProtocolVersionHandoverStop)
			}
			if cmd.ExpectedRunnerPID != 0 && cmd.ExpectedRunnerPID != os.Getpid() {
				break
			}
			state.HandoverStopRequested = true
			result.HandoverStopRequested = true

		case opsqueue.OpRestart:
			state.Cursor = cmd.Timestamp
			state.CursorLine = lineNum
			if lineNum <= state.RestartHonoredLine {
				// Already taken while an earlier command was held.
				state.mu.Unlock()
				if errors.Is(readErr, io.EOF) {
					return result, nil
				}
				continue
			}
			state.mu.Unlock()
			result.RestartRequested = true
			result.RestartEnv = append([]string(nil), cmd.Env...)
			return result, nil

		default:
			unsupported = true
		}

		if unsupported {
			state.mu.Unlock()
			held = fmt.Errorf("unsupported queue command operation %q at line %d", cmd.Op, lineNum)
			if errors.Is(readErr, io.EOF) {
				break
			}
			continue
		}

		previousCursor, previousLine := state.Cursor, state.CursorLine
		state.Cursor = cmd.Timestamp
		state.CursorLine = lineNum
		if durableCancel || durableAdd {
			if err := state.saveLocked(filepath.Join(cp.queueDir, opsqueue.StateFileName()), time.Now()); err != nil {
				state.Cursor, state.CursorLine = previousCursor, previousLine
				if restoreAdmission != nil {
					// The policy must not be observable without its cursor.
					restoreAdmission()
				}
				if restoreMove != nil {
					// Neither a release nor a retirement receipt (nor the
					// retirement's fence) is observable without its cursor;
					// the old hold and queued custody are restored.
					restoreMove()
				}
				state.mu.Unlock()
				return result, fmt.Errorf("%w at line %d: %v", errCancelFencePersistence, lineNum, err)
			}
		}
		if afterCommit != nil {
			afterCommit()
		}
		state.mu.Unlock()

		if errors.Is(readErr, io.EOF) {
			break
		}
	}

	return result, held
}

// moveCommandMalformed reports whether a release_move_attempt or
// retire_queued_move_source lacks its exact protocol-7 identity.
func moveCommandMalformed(cmd opsqueue.QueueCommand) bool {
	if cmd.ProtocolVersion < opsqueue.QueueProtocolVersionMoveHandoff || cmd.Job != nil ||
		cmd.JobID <= 0 || cmd.RunID <= 0 || cmd.MoveIntentID <= 0 || cmd.AdmissionCordoned {
		return true
	}
	if cmd.Op == opsqueue.OpRetireQueuedMoveSource {
		return cmd.AdmissionGeneration <= 0
	}
	return cmd.AdmissionGeneration != 0
}

// heldMoveAddRefusal validates the move identity of an add. An ordinary add
// (no move intent anywhere) is not affected. An add that names a move intent
// must carry it as a positive held_for_move_intent_id on a protocol-7 command
// with exact job and run identities; otherwise it is refused rather than
// accepted unheld.
func heldMoveAddRefusal(cmd opsqueue.QueueCommand) string {
	held := cmd.Job.HeldForMoveIntentID
	switch {
	case held == 0 && cmd.MoveIntentID == 0:
		return ""
	case held <= 0:
		return fmt.Sprintf("move intent %d requires a positive held_for_move_intent_id, got %d", cmd.MoveIntentID, held)
	case cmd.MoveIntentID != 0 && cmd.MoveIntentID != held:
		return fmt.Sprintf("move_intent_id %d conflicts with held_for_move_intent_id %d", cmd.MoveIntentID, held)
	case cmd.ProtocolVersion < opsqueue.QueueProtocolVersionMoveHandoff:
		return fmt.Sprintf("held move add requires protocol %d, got %d", opsqueue.QueueProtocolVersionMoveHandoff, cmd.ProtocolVersion)
	case cmd.Job.ID <= 0 || cmd.Job.RunID <= 0:
		return "held move add requires positive job and run identities"
	}
	return ""
}

// moveHoldAddConflictLocked refuses adds that would rebind or bypass a move
// hold: a held add whose run is already bound to another job or intent, and
// any add of a different physical attempt while this job's queued or deferred
// attempt is still move-held. A held destination is displaced only after an
// exact cancel_attempt fences it.
func (cp *CommandProcessor) moveHoldAddConflictLocked(state *State, job *opsqueue.CommandJob) string {
	jobKey := strconv.FormatInt(job.ID, 10)
	if held := job.HeldForMoveIntentID; held > 0 {
		if rec, ok := state.MoveAdmissions[strconv.FormatInt(job.RunID, 10)]; ok && !rec.Matches(job.ID, job.RunID, held) {
			return fmt.Sprintf("run %d is already bound to job %d move intent %d", rec.RunID, rec.JobID, rec.MoveIntentID)
		}
		if deferred, ok := state.DeferredAdds[jobKey]; ok && deferred.RunID == job.RunID &&
			deferred.HeldForMoveIntentID != 0 && deferred.HeldForMoveIntentID != held {
			return fmt.Sprintf("deferred run %d is held for move intent %d", job.RunID, deferred.HeldForMoveIntentID)
		}
		if existing, err := ReadJobFile(cp.queueDir, job.ID); err == nil && existing.RunID == job.RunID &&
			existing.HeldForMoveIntentID != 0 && existing.HeldForMoveIntentID != held {
			return fmt.Sprintf("queued run %d is held for move intent %d", job.RunID, existing.HeldForMoveIntentID)
		}
	}
	if pendingRun := state.PendingRuns[jobKey]; pendingRun > 0 && pendingRun != job.RunID && slices.Contains(state.Pending, job.ID) {
		descriptorIntent := int64(0)
		if existing, err := ReadJobFile(cp.queueDir, job.ID); err == nil && existing.RunID == pendingRun {
			descriptorIntent = existing.HeldForMoveIntentID
		}
		if intent, held := state.moveHoldLocked(job.ID, pendingRun, descriptorIntent); held {
			return fmt.Sprintf("queued run %d is held for move intent %d; it must be canceled exactly first", pendingRun, intent)
		}
	}
	if deferred, ok := state.DeferredAdds[jobKey]; ok && deferred.RunID != job.RunID {
		if intent, held := state.moveHoldLocked(job.ID, deferred.RunID, deferred.HeldForMoveIntentID); held {
			return fmt.Sprintf("deferred run %d is held for move intent %d; it must be canceled exactly first", deferred.RunID, intent)
		}
	}
	return ""
}

// attemptStartEvidence classifies on-host worker evidence about whether one
// exact attempt has started.
type attemptStartEvidence int

const (
	startEvidenceNone attemptStartEvidence = iota
	startEvidenceStarted
	startEvidenceUnknown
)

// queuedAttemptStartEvidence reads the job's primary worker sidecars. A
// launch writes the exact attempt's .meta (naming its run) before it starts
// the process, so a sidecar naming this run, or its completion record, is
// positive start evidence (including after a lost state commit or restart).
// A sidecar naming another run belongs to that attempt. An unreadable or
// run-less sidecar, or process/status/heartbeat files with no sidecar, cannot
// exclude a start: unknown. Without a log directory nothing is verifiable.
func (cp *CommandProcessor) queuedAttemptStartEvidence(jobID, runID int64) attemptStartEvidence {
	if cp.logDir == "" {
		return startEvidenceUnknown
	}
	if _, ok := ConfirmedTerminalCompletion(cp.logDir, jobID, runID); ok {
		return startEvidenceStarted
	}
	paths := NewJobPaths(cp.logDir, jobID)
	if _, err := os.Stat(paths.Meta); err == nil {
		metaRun, parseErr := strconv.ParseInt(readMetaValue(paths.Meta, "run_id"), 10, 64)
		switch {
		case parseErr != nil || metaRun <= 0:
			return startEvidenceUnknown
		case metaRun == runID:
			return startEvidenceStarted
		default:
			return startEvidenceNone
		}
	} else if !os.IsNotExist(err) {
		return startEvidenceUnknown
	}
	for _, path := range []string{paths.PID, paths.PGID, paths.Status, paths.Heartbeat, paths.Completion} {
		if _, err := os.Stat(path); !os.IsNotExist(err) {
			return startEvidenceUnknown
		}
	}
	return startEvidenceNone
}

// evaluateQueuedMoveSourceLocked decides, under state.mu on the command loop
// (so no admission, preparation or launch can interleave), whether the exact
// source attempt may be retired. Start evidence is checked first and always
// wins; then the receiver's applied admission must be exactly the expected
// cordon generation; then the attempt must be definitely queued here and
// never started. It changes nothing.
func (cp *CommandProcessor) evaluateQueuedMoveSourceLocked(state *State, jobID, runID, generation int64) (outcome opsqueue.MoveSourceRetirementOutcome, detail string, removeDescriptor bool) {
	jobKey := strconv.FormatInt(jobID, 10)
	running, occupied := state.Running[jobKey]
	if occupied && running.RunID == runID {
		return opsqueue.MoveSourceStarted, "the exact attempt holds a running reservation", false
	}
	if occupied && running.RunID <= 0 {
		return opsqueue.MoveSourceUnknownAttempt, "the job slot holds an unfenced running attempt", false
	}
	if finished, ok := state.Finished[jobKey]; ok && finished.RunID == runID {
		return opsqueue.MoveSourceStarted, "the exact attempt finished on this host", false
	}
	switch cp.queuedAttemptStartEvidence(jobID, runID) {
	case startEvidenceStarted:
		return opsqueue.MoveSourceStarted, "worker evidence names the exact attempt", false
	case startEvidenceUnknown:
		return opsqueue.MoveSourceUnknownAttempt, "on-host worker evidence cannot exclude a start", false
	}
	if state.AdmissionGeneration != generation || !state.AdmissionCordoned {
		return opsqueue.MoveSourceAdmissionChanged, fmt.Sprintf("receiver admission is generation %d cordoned=%t, expected cordoned generation %d",
			state.AdmissionGeneration, state.AdmissionCordoned, generation), false
	}
	if prior, ok := state.CanceledAttempts[strconv.FormatInt(runID, 10)]; ok {
		if prior.JobID != jobID || prior.RunID != runID {
			return opsqueue.MoveSourceUnknownAttempt, fmt.Sprintf("run %d is fenced for job %d", runID, prior.JobID), false
		}
		return opsqueue.MoveSourceUnknownAttempt, "the exact attempt was already fenced by another cancel", false
	}
	if deferred, ok := state.DeferredAdds[jobKey]; ok && deferred.RunID == runID {
		// Deferred behind a running predecessor: queued, never started, and
		// its descriptor was never published (the job file is the
		// predecessor's and stays).
		return opsqueue.MoveSourceRetired, "the deferred attempt was withdrawn before it was queued", false
	}
	if occupied {
		return opsqueue.MoveSourceUnknownAttempt, fmt.Sprintf("the job slot is occupied by run %d", running.RunID), false
	}
	if state.Current != nil && *state.Current == jobID {
		return opsqueue.MoveSourceUnknownAttempt, "the job is the current marker without a running reservation", false
	}
	if state.PendingRuns[jobKey] != runID || !slices.Contains(state.Pending, jobID) {
		return opsqueue.MoveSourceUnknownAttempt, "the exact attempt is not queued on this host", false
	}
	descriptor, err := ReadJobFile(cp.queueDir, jobID)
	if err != nil {
		return opsqueue.MoveSourceUnknownAttempt, fmt.Sprintf("queue descriptor unreadable: %v", err), false
	}
	if descriptor.ID != jobID || descriptor.RunID != runID {
		return opsqueue.MoveSourceUnknownAttempt, fmt.Sprintf("queue descriptor names job %d run %d", descriptor.ID, descriptor.RunID), false
	}
	return opsqueue.MoveSourceRetired, "the queued attempt was fenced before it started", true
}

// retireQueuedMoveSourceLocked applies one conditional retirement and writes
// its receipt. It never touches a running attempt and never sends a signal:
// a retirement fences only an exact pending or deferred attempt through the
// native exact-attempt tombstone. Final receipts (retired, source_started)
// are kept for the physical attempt; a receipt for an older intent or
// generation never replaces a newer one. The descriptor is removed only after
// the commit succeeds (afterCommit), so a failed commit restores complete
// queued custody and a retry re-evaluates the same attempt.
func (cp *CommandProcessor) retireQueuedMoveSourceLocked(state *State, cmd opsqueue.QueueCommand) (restore, afterCommit func(), changed bool) {
	key := strconv.FormatInt(cmd.RunID, 10)
	prior, hadPrior := state.MoveSourceRetirements[key]
	if hadPrior {
		switch {
		case prior.JobID != cmd.JobID || prior.RunID != cmd.RunID:
			fmt.Fprintf(os.Stderr, "warning: retire_queued_move_source for job %d run %d conflicts with a receipt bound to job %d\n",
				cmd.JobID, cmd.RunID, prior.JobID)
			return nil, nil, false
		case prior.Outcome.Final():
			return nil, nil, false
		case cmd.MoveIntentID < prior.MoveIntentID ||
			cmd.MoveIntentID == prior.MoveIntentID && cmd.AdmissionGeneration < prior.AdmissionGeneration:
			return nil, nil, false
		}
	}
	outcome, detail, removeDescriptor := cp.evaluateQueuedMoveSourceLocked(state, cmd.JobID, cmd.RunID, cmd.AdmissionGeneration)
	restoreCustody := state.captureQueuedCustodyLocked(cmd.JobID, cmd.RunID)
	if outcome == opsqueue.MoveSourceRetired {
		state.fenceQueuedAttemptLocked(cmd.JobID, cmd.RunID)
	}
	if state.MoveSourceRetirements == nil {
		state.MoveSourceRetirements = make(map[string]opsqueue.RunnerMoveSourceRetirement)
	}
	state.MoveSourceRetirements[key] = opsqueue.RunnerMoveSourceRetirement{
		JobID: cmd.JobID, RunID: cmd.RunID, MoveIntentID: cmd.MoveIntentID,
		AdmissionGeneration: cmd.AdmissionGeneration, Outcome: outcome, Detail: detail,
	}
	fmt.Fprintf(os.Stderr, "retire_queued_move_source job %d run %d intent %d generation %d: %s (%s)\n",
		cmd.JobID, cmd.RunID, cmd.MoveIntentID, cmd.AdmissionGeneration, outcome, detail)
	restore = func() {
		restoreCustody()
		if hadPrior {
			state.MoveSourceRetirements[key] = prior
		} else {
			delete(state.MoveSourceRetirements, key)
		}
	}
	if removeDescriptor {
		jobID, runID := cmd.JobID, cmd.RunID
		afterCommit = func() {
			if descriptor, err := ReadJobFile(cp.queueDir, jobID); err == nil &&
				descriptor.ID == jobID && descriptor.RunID == runID && !cp.jobIsLive(state, jobID) {
				removeJobFile(cp.queueDir, jobID)
			}
		}
	}
	return restore, afterCommit, true
}

// writeJobFile writes job data to a JSON file in the queue directory.
// If the file already exists, GPU and other resource fields from the existing
// file are preserved when the new data is missing them (handles duplicate add
// commands where a second entry may lack fields present in the first).
func writeJobFile(queueDir string, job *opsqueue.CommandJob) error {
	path := fmt.Sprintf("%s/job-%d.json", queueDir, job.ID)
	heldFor := job.HeldForMoveIntentID
	if existingData, err := os.ReadFile(path); err == nil {
		var existing opsqueue.CommandJob
		if json.Unmarshal(existingData, &existing) == nil {
			if existing.RunID == job.RunID && existing.UpdateID > job.UpdateID {
				// A delayed duplicate dispatch cannot undo a queued update.
				*job = existing
			} else {
				mergeResourceFields(job, &existing)
			}
		}
	}
	if heldFor > 0 {
		// A held add never yields a descriptor without its hold; conflicting
		// intents for the same run were refused before this write.
		job.HeldForMoveIntentID = heldFor
	}
	return persistJobFile(path, job)
}

// updateQueuedJob runs under state.mu on the same command/admission loop.
// An attempt whose inputs are being prepared stays pending but is refused
// here, like a running attempt: its staged inputs and admission were derived
// from the descriptor it was admitted with. Source fields absent from a
// rebuilt legacy entry come from this exact attempt's existing descriptor,
// never a live checkout.
func retireUpdateAcknowledgmentsForJob(state *State, jobID, keepRunID int64) {
	for key, ack := range state.AppliedUpdates {
		if ack.JobID == jobID && ack.RunID != keepRunID {
			delete(state.AppliedUpdates, key)
		}
	}
	for key, ack := range state.RefusedUpdates {
		if ack.JobID == jobID && ack.RunID != keepRunID {
			delete(state.RefusedUpdates, key)
		}
	}
}

func (cp *CommandProcessor) recordAppliedUpdateLocked(state *State, update *opsqueue.CommandJob) {
	if update == nil || update.ID <= 0 || update.RunID <= 0 || update.UpdateID <= 0 {
		return
	}
	current, err := ReadJobFile(cp.queueDir, update.ID)
	if err != nil || current.RunID != update.RunID || current.UpdateID != update.UpdateID {
		return
	}
	key := strconv.FormatInt(update.UpdateID, 10)
	for oldKey, ack := range state.AppliedUpdates {
		if ack.JobID == update.ID && ack.RunID == update.RunID {
			delete(state.AppliedUpdates, oldKey)
		}
	}
	for oldKey, ack := range state.RefusedUpdates {
		if ack.JobID == update.ID && ack.RunID == update.RunID {
			delete(state.RefusedUpdates, oldKey)
		}
	}
	if state.AppliedUpdates == nil {
		state.AppliedUpdates = make(map[string]opsqueue.RunnerUpdateAcknowledgment)
	}
	state.AppliedUpdates[key] = opsqueue.RunnerUpdateAcknowledgment{JobID: update.ID, RunID: update.RunID, UpdateID: update.UpdateID}
}

func (cp *CommandProcessor) updateQueuedJob(state *State, update *opsqueue.CommandJob, expectedSource string) error {
	if update == nil || update.ID <= 0 || update.RunID <= 0 || update.UpdateID <= 0 {
		return fmt.Errorf("queued update requires job, physical attempt, and outbox identities")
	}
	if state.attemptCanceledLocked(update.ID, update.RunID) {
		return fmt.Errorf("job %d attempt %d is canceled", update.ID, update.RunID)
	}
	adopting := expectedSource != ""
	if !adopting && update.QueuedUpdateHeld {
		return fmt.Errorf("execution holds require a source-bound queued adoption")
	}
	if cp.jobIsLive(state, update.ID) || !slices.Contains(state.Pending, update.ID) {
		return fmt.Errorf("job %d attempt %d is not queued", update.ID, update.RunID)
	}
	if _, preparing := state.Preparing[strconv.FormatInt(update.ID, 10)]; preparing {
		return fmt.Errorf("job %d attempt %d is preparing its inputs", update.ID, update.RunID)
	}
	existing, err := ReadJobFile(cp.queueDir, update.ID)
	if err != nil {
		return fmt.Errorf("read job %d before update: %w", update.ID, err)
	}
	if existing.RunID != update.RunID {
		return fmt.Errorf("job %d holds attempt %d, not update attempt %d", update.ID, existing.RunID, update.RunID)
	}
	if update.HeldForMoveIntentID != 0 && update.HeldForMoveIntentID != existing.HeldForMoveIntentID {
		return fmt.Errorf("job %d attempt %d queued update cannot add or rebind a move hold", update.ID, update.RunID)
	}
	if finished, ok := state.Finished[strconv.FormatInt(update.ID, 10)]; ok && finished.RunID == update.RunID {
		return fmt.Errorf("job %d attempt %d already completed", update.ID, update.RunID)
	}
	if _, terminal := cp.sameAttemptTerminalRecord(state, update); terminal {
		return fmt.Errorf("job %d attempt %d already completed", update.ID, update.RunID)
	}
	if update.UpdateID < existing.UpdateID ||
		update.UpdateID == existing.UpdateID && (adopting || !existing.QueuedUpdateHeld) {
		return nil
	}
	if adopting {
		if existing.SourceManifest == nil || existing.SourceManifest.SHA256 != expectedSource {
			return fmt.Errorf("job %d queued source no longer matches the expected base", update.ID)
		}
		if update.SourceManifest == nil || len(update.SourceManifest.Roots) == 0 {
			return fmt.Errorf("queued adoption requires a complete pinned source manifest")
		}
		hash, err := dataplane.SourceManifestSHA256(update.SourceManifest.Roots)
		if err != nil || hash != update.SourceManifest.SHA256 {
			return fmt.Errorf("queued adoption manifest does not identify its recorded roots")
		}
		if update.SourceSHA != hash || update.SourceR2Key != dataplane.SourceClosureReceiptV2(hash) {
			return fmt.Errorf("queued adoption source identities do not match its pinned manifest")
		}
		if existing.Deps != update.Deps || !slices.Equal(existing.Needs, update.Needs) {
			return fmt.Errorf("queued adoption cannot change dependency edges")
		}
		update.QueuedUpdateHeld = true
		update.Cmd = commandintent.InventoryQueuedUpdateHoldGuard + commandintent.Submitted(update.Cmd)
	} else {
		if existing.SourceSHA != "" && update.SourceSHA != "" && existing.SourceSHA != update.SourceSHA ||
			existing.SourceR2Key != "" && update.SourceR2Key != "" && existing.SourceR2Key != update.SourceR2Key ||
			existing.SourceManifest != nil && update.SourceManifest != nil && existing.SourceManifest.SHA256 != update.SourceManifest.SHA256 {
			return fmt.Errorf("job %d attempt %d queued update changes its recorded source", update.ID, update.RunID)
		}
		if existing.QueuedUpdateHeld {
			if existing.Deps != update.Deps || !slices.Equal(existing.Needs, update.Needs) {
				return fmt.Errorf("held update cannot release different dependency edges")
			}
			for _, spec := range update.Needs {
				if !artifactNeedIsStageable(spec, update.ArtifactNeeds) {
					return fmt.Errorf("held update dependency %q has not been materialized", spec)
				}
			}
		}
	}
	mergeSourceFields(update, existing)
	// The move hold belongs to the accepted attempt; an update never lifts it
	// (only the exact release_move_attempt does, in the runner state).
	update.HeldForMoveIntentID = existing.HeldForMoveIntentID
	if state.PendingRuns == nil {
		state.PendingRuns = make(map[string]int64)
	}
	state.PendingRuns[strconv.FormatInt(update.ID, 10)] = update.RunID
	if len(update.ArtifactNeeds) == 0 && existing.SourceManifest == nil && existing.SourceR2Key != "" {
		update.ArtifactNeeds = existing.ArtifactNeeds
	}
	return persistJobFile(filepath.Join(cp.queueDir, fmt.Sprintf("job-%d.json", update.ID)), update)
}

func persistJobFile(path string, job *opsqueue.CommandJob) error {
	data, err := json.Marshal(job)
	if err != nil {
		return err
	}
	tmp, err := os.CreateTemp(filepath.Dir(path), ".job-update-*.json")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	if err := tmp.Chmod(0644); err != nil {
		tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

func mergeSourceFields(job, existing *opsqueue.CommandJob) {
	if job.SourceSHA == "" {
		job.SourceSHA = existing.SourceSHA
	}
	if job.SourceR2Key == "" {
		job.SourceR2Key = existing.SourceR2Key
	}
	if job.SourceManifest == nil {
		job.SourceManifest = existing.SourceManifest
	}
}

// mergeResourceFields preserves resource fields from existing when the new
// entry is missing them. This handles duplicate add commands where a second
// entry may lack fields present in the first.
func mergeResourceFields(job, existing *opsqueue.CommandJob) {
	mergeSourceFields(job, existing)
	if job.RunID == existing.RunID && job.HeldForMoveIntentID == 0 {
		// A duplicate dispatch of the same physical attempt never drops its
		// move hold from the descriptor.
		job.HeldForMoveIntentID = existing.HeldForMoveIntentID
	}
	if job.CPU == nil && existing.CPU != nil {
		job.CPU = existing.CPU
	}
	if job.GPU == "" && existing.GPU != "" {
		job.GPU = existing.GPU
	}
	if job.GPUClass == "" && existing.GPUClass != "" {
		job.GPUClass = existing.GPUClass
	}
	if job.GPUMem == nil && existing.GPUMem != nil {
		job.GPUMem = existing.GPUMem
	}
	if job.GPUCapacityGB == nil && existing.GPUCapacityGB != nil {
		job.GPUCapacityGB = existing.GPUCapacityGB
	}
	if len(job.OutputDirs) == 0 && len(existing.OutputDirs) > 0 {
		job.OutputDirs = existing.OutputDirs
	}
	if len(job.Outputs) == 0 && len(existing.Outputs) > 0 {
		job.Outputs = existing.Outputs
	}
	if len(job.Produces) == 0 && len(existing.Produces) > 0 {
		job.Produces = existing.Produces
	}
	if len(job.Needs) == 0 && len(existing.Needs) > 0 {
		job.Needs = existing.Needs
	}
	if len(job.ArtifactNeeds) == 0 && len(existing.ArtifactNeeds) > 0 {
		job.ArtifactNeeds = existing.ArtifactNeeds
	}
}

// removeJobFile removes the job data file from the queue directory.
func removeJobFile(queueDir string, jobID int64) {
	path := fmt.Sprintf("%s/job-%d.json", queueDir, jobID)
	os.Remove(path)
}

// ReadJobFile reads job data from the queue directory.
func ReadJobFile(queueDir string, jobID int64) (*opsqueue.CommandJob, error) {
	path := fmt.Sprintf("%s/job-%d.json", queueDir, jobID)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var job opsqueue.CommandJob
	if err := json.Unmarshal(data, &job); err != nil {
		return nil, err
	}
	return &job, nil
}
