package runner

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/opsqueue"
)

// State tracks the runner's persistent state, saved to {queue}.state.json.
// Compatible with the bash runner's state format.
type State struct {
	mu                                sync.RWMutex
	AgentVersion                      string   `json:"agent_version,omitempty"`
	QueueProtocolVersion              int      `json:"queue_protocol_version,omitempty"`
	QueuedUpdateAcknowledgmentVersion int      `json:"queued_update_acknowledgment_version,omitempty"`
	UpdatedAt                         int64    `json:"updated_at,omitempty"`
	Capabilities                      []string `json:"capabilities,omitempty"`
	ArtifactNeedVersion               int      `json:"artifact_need_version,omitempty"`
	Cursor                            string   `json:"cursor"`
	CursorLine                        int      `json:"cursor_line"`
	// RestartHonoredLine is the command-log line of a restart taken out of
	// order while the cursor was held at a command this agent could not
	// interpret. In-order processing treats that restart as already done.
	RestartHonoredLine int              `json:"restart_honored_line,omitempty"`
	Pending            []int64          `json:"pending"`
	PendingRuns        map[string]int64 `json:"pending_runs,omitempty"`
	// DeferredAdds hold successors outside Pending until their predecessor has
	// physically released Running. Their descriptors must not replace the live
	// attempt's job file (used by recovery and output attribution).
	DeferredAdds     map[string]opsqueue.CommandJob            `json:"deferred_adds,omitempty"`
	DeferredOrder    []int64                                   `json:"deferred_order,omitempty"`
	CanceledAttempts map[string]opsqueue.RunnerCanceledAttempt `json:"canceled_attempts,omitempty"`
	// Host admission is independent of operator stop. Uncordoning never clears
	// StopRequested. The generation and policy are committed with the command
	// cursor and are the receiver's durable acknowledgment; generations only
	// increase, and a conflicting value at the persisted generation can close
	// admission but never reopen it.
	AdmissionGeneration int64                       `json:"admission_generation,omitempty"`
	AdmissionCordoned   bool                        `json:"admission_cordoned,omitempty"`
	PendingReasons      map[string]string           `json:"pending_reasons,omitempty"`
	Current             *int64                      `json:"current"`
	Running             map[string]RunningJobState  `json:"running,omitempty"`
	Finished            map[string]FinishedJobState `json:"finished,omitempty"`
	// Keep rejection fences until cancellation or a newer attempt; age alone
	// does not prove the submitter observed the rejection.
	Rejected map[string]opsqueue.RunnerRejectedState `json:"rejected,omitempty"`
	// Preparing names the exact attempt whose inputs (workdir custody,
	// source, artifact needs, payloads) are being staged for each job that is
	// still listed in Pending. A record is an ownership fence, not execution
	// evidence: the user command has not started and no capacity is reserved.
	// Command processing removes the record when the attempt is cancelled or
	// replaced, which fences the preparer's late result.
	Preparing      map[string]PreparingJobState                   `json:"preparing,omitempty"`
	RefusedUpdates map[string]opsqueue.RunnerUpdateAcknowledgment `json:"refused_updates,omitempty"`
	AppliedUpdates map[string]opsqueue.RunnerUpdateAcknowledgment `json:"applied_updates,omitempty"`
	// MoveAdmissions holds automatic-move destination attempts, keyed by
	// decimal run ID and bound to the exact job and move intent. A held
	// record gates preparation and execution independently of host admission
	// and operator stop; only the exact release moves it to released. It is
	// committed with the cursor of the command that created or released it.
	MoveAdmissions map[string]opsqueue.RunnerMoveAdmission `json:"move_admissions,omitempty"`
	// MoveSourceRetirements are the receipts of conditional queued-source
	// retirements, keyed by decimal run ID and bound to the exact job, move
	// intent and expected cordon generation. Final outcomes (retired,
	// source_started) are never overwritten for the same physical attempt.
	MoveSourceRetirements map[string]opsqueue.RunnerMoveSourceRetirement `json:"move_source_retirements,omitempty"`

	// Stop flags are not persisted; each process reads them from the command log.
	StopRequested         bool `json:"-"`
	HandoverStopRequested bool `json:"-"`

	// holds records, per pending job, the current hold reason and when this
	// runner process first held it since the job was last added. It is not
	// persisted: after a restart the hold is re-observed and its duration
	// counts from then.
	holds map[int64]holdRecord
}

type holdRecord struct {
	reason string // latest full reason, reported at admission
	since  time.Time
}

// recordUpdateRefusalLocked retains the refusal for the exact job, run, and
// update so the controller can distinguish a rejected publication from an
// update that has not yet been applied.
func (s *State) recordUpdateRefusalLocked(update *opsqueue.CommandJob, refusal error) {
	if update == nil || update.ID <= 0 || update.RunID <= 0 || update.UpdateID <= 0 {
		return
	}
	if s.RefusedUpdates == nil {
		s.RefusedUpdates = make(map[string]opsqueue.RunnerUpdateAcknowledgment)
	}
	s.RefusedUpdates[strconv.FormatInt(update.UpdateID, 10)] = opsqueue.RunnerUpdateAcknowledgment{
		JobID: update.ID, RunID: update.RunID, UpdateID: update.UpdateID, Reason: refusal.Error(),
	}
}

// attemptCanceledLocked requires both persisted identities, not just the run key.
func (s *State) attemptCanceledLocked(jobID, runID int64) bool {
	if jobID <= 0 || runID <= 0 {
		return false
	}
	rec, ok := s.CanceledAttempts[strconv.FormatInt(runID, 10)]
	return ok && rec.JobID == jobID && rec.RunID == runID
}

func (s *State) AttemptCanceled(jobID, runID int64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.attemptCanceledLocked(jobID, runID)
}

// ResetHoldLocked starts a fresh hold history for jobID. Every add of a job
// calls it, whether a replacement attempt or a duplicate dispatch, so
// queue.admitted reports only holds observed since the latest add and never
// attributes another attempt's wait. A duplicate's earlier wait remains in its
// queue.held entries.
func (s *State) ResetHoldLocked(jobID int64) {
	delete(s.holds, jobID)
}

// hostAdmissionCordonedReason is the visible pending reason while the
// persisted host admission policy is cordoned. holdGate keys on the text
// before the colon, so hold history records the gate once per hold.
const hostAdmissionCordonedReason = "host admission gate: inventory host is cordoned"

// AdmissionCordonedValue reports the persisted host admission policy. While
// it is true no pending attempt begins preparation or execution; running
// attempts are unaffected.
func (s *State) AdmissionCordonedValue() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.AdmissionCordoned
}

// clearAdmissionHoldReasonsLocked removes only the host admission gate's
// reasons, leaving every other gate's visible reason in place.
func (s *State) clearAdmissionHoldReasonsLocked() {
	for key, reason := range s.PendingReasons {
		if reason == hostAdmissionCordonedReason {
			delete(s.PendingReasons, key)
		}
	}
}

// moveHoldGate prefixes the visible pending reason of a held automatic-move
// destination. holdGate keys hold history on the text before the colon.
const moveHoldGate = "move hold gate"

func moveHoldReason(moveIntentID int64) string {
	return fmt.Sprintf("%s: destination attempt is held for move intent %d until cutover", moveHoldGate, moveIntentID)
}

// moveHoldLocked reports whether the exact attempt must stay held for an
// automatic move, and for which intent. descriptorIntent is the queue
// descriptor's HeldForMoveIntentID. The state record is authoritative; the
// descriptor field keeps an attempt held whose job file was written while
// the state commit that recorded its hold was lost. Only an exact released
// record for the descriptor's intent lifts a held descriptor. A record bound
// to another job under the same run, or in a state this protocol does not
// define, fails closed.
func (s *State) moveHoldLocked(jobID, runID, descriptorIntent int64) (int64, bool) {
	if runID > 0 {
		if rec, ok := s.MoveAdmissions[strconv.FormatInt(runID, 10)]; ok {
			if rec.JobID != jobID || rec.RunID != runID || rec.State != opsqueue.MoveAdmissionReleased {
				return rec.MoveIntentID, true
			}
			if descriptorIntent != 0 && descriptorIntent != rec.MoveIntentID {
				return descriptorIntent, true
			}
			return 0, false
		}
	}
	if descriptorIntent != 0 {
		return descriptorIntent, true
	}
	return 0, false
}

// MoveHold reports whether the exact attempt is held for an automatic move.
func (s *State) MoveHold(jobID, runID, descriptorIntent int64) (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.moveHoldLocked(jobID, runID, descriptorIntent)
}

// MoveAdmission returns the durable move hold record for the exact attempt
// and intent. A missing or other-identity record reports false: unknown, never
// released.
func (s *State) MoveAdmission(jobID, runID, moveIntentID int64) (opsqueue.RunnerMoveAdmission, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.MoveAdmissions[strconv.FormatInt(runID, 10)]
	if !ok || !rec.Matches(jobID, runID, moveIntentID) {
		return opsqueue.RunnerMoveAdmission{}, false
	}
	return rec, true
}

// MoveSourceRetirement returns the durable retirement receipt for exactly
// this attempt, intent and expected generation. A missing or other-identity
// receipt reports false: unknown, never retired.
func (s *State) MoveSourceRetirement(jobID, runID, moveIntentID, admissionGeneration int64) (opsqueue.RunnerMoveSourceRetirement, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.MoveSourceRetirements[strconv.FormatInt(runID, 10)]
	if !ok || !rec.Matches(jobID, runID, moveIntentID, admissionGeneration) {
		return opsqueue.RunnerMoveSourceRetirement{}, false
	}
	return rec, true
}

// recordMoveHoldLocked records the hold of an accepted held add. An existing
// exact record, held or already released, is kept: a duplicate or replayed
// add can neither clear a hold nor re-hold a confirmed (released) attempt.
// Callers refuse adds whose run is bound to another job or intent first.
func (s *State) recordMoveHoldLocked(jobID, runID, moveIntentID int64) {
	if s.MoveAdmissions == nil {
		s.MoveAdmissions = make(map[string]opsqueue.RunnerMoveAdmission)
	}
	key := strconv.FormatInt(runID, 10)
	if rec, ok := s.MoveAdmissions[key]; ok && rec.Matches(jobID, runID, moveIntentID) && rec.State.Valid() {
		return
	}
	s.MoveAdmissions[key] = opsqueue.RunnerMoveAdmission{
		JobID: jobID, RunID: runID, MoveIntentID: moveIntentID, State: opsqueue.MoveAdmissionHeld,
	}
}

// releaseMoveHoldLocked applies the only transition, held -> released, for
// exactly this job, run and move intent. When it changes state it returns a
// restore function so a failed commit never exposes the release without its
// cursor and never loses the hold. A missing, mismatched or malformed record,
// or an attempt already fenced by an exact cancel, is refused with a reason
// and changes nothing. An already released exact record is an idempotent
// no-op. Host admission, operator stop and cancel fences are never touched.
func (s *State) releaseMoveHoldLocked(jobID, runID, moveIntentID int64) (restore func(), refusal string) {
	key := strconv.FormatInt(runID, 10)
	rec, ok := s.MoveAdmissions[key]
	switch {
	case !ok:
		return nil, fmt.Sprintf("no move hold is recorded for run %d", runID)
	case !rec.Matches(jobID, runID, moveIntentID):
		return nil, fmt.Sprintf("run %d is held for job %d move intent %d", rec.RunID, rec.JobID, rec.MoveIntentID)
	case rec.State == opsqueue.MoveAdmissionReleased:
		return nil, ""
	case rec.State != opsqueue.MoveAdmissionHeld:
		return nil, fmt.Sprintf("run %d has undefined move hold state %q", runID, rec.State)
	case s.attemptCanceledLocked(jobID, runID):
		return nil, fmt.Sprintf("job %d run %d is canceled", jobID, runID)
	}
	released := rec
	released.State = opsqueue.MoveAdmissionReleased
	s.MoveAdmissions[key] = released
	jobKey := strconv.FormatInt(jobID, 10)
	reason, hadReason := s.PendingReasons[jobKey]
	if hadReason && holdGate(reason) == moveHoldGate {
		delete(s.PendingReasons, jobKey)
	}
	return func() {
		s.MoveAdmissions[key] = rec
		if hadReason {
			s.PendingReasons[jobKey] = reason
		}
	}, ""
}

// pruneSupersededMoveRecordsLocked drops move records of older physical
// attempts of jobID once a newer attempt (higher run ID) of the same job is
// accepted here. That identity rule, never age, retires them: the controller
// creates a newer attempt only after it resolved the older move. A delayed
// add of an older run prunes nothing. The returned function restores what
// was dropped if the accepting commit fails.
func (s *State) pruneSupersededMoveRecordsLocked(jobID, newerRunID int64) (restore func()) {
	if jobID <= 0 || newerRunID <= 0 {
		return func() {}
	}
	admissions := make(map[string]opsqueue.RunnerMoveAdmission)
	for key, rec := range s.MoveAdmissions {
		if rec.JobID == jobID && rec.RunID > 0 && rec.RunID < newerRunID {
			admissions[key] = rec
			delete(s.MoveAdmissions, key)
		}
	}
	retirements := make(map[string]opsqueue.RunnerMoveSourceRetirement)
	for key, rec := range s.MoveSourceRetirements {
		if rec.JobID == jobID && rec.RunID > 0 && rec.RunID < newerRunID {
			retirements[key] = rec
			delete(s.MoveSourceRetirements, key)
		}
	}
	return func() {
		for key, rec := range admissions {
			s.MoveAdmissions[key] = rec
		}
		for key, rec := range retirements {
			s.MoveSourceRetirements[key] = rec
		}
	}
}

// captureQueuedCustodyLocked snapshots every record that fencing a queued
// attempt of jobID/runID changes, so a failed commit restores the attempt's
// exact queued custody (position, run binding, preparation, deferral, gate
// reason and cancel fence) instead of exposing a retirement without its
// cursor.
func (s *State) captureQueuedCustodyLocked(jobID, runID int64) (restore func()) {
	jobKey := strconv.FormatInt(jobID, 10)
	runKey := strconv.FormatInt(runID, 10)
	pending := slices.Clone(s.Pending)
	pendingRun, hadPendingRun := s.PendingRuns[jobKey]
	reason, hadReason := s.PendingReasons[jobKey]
	preparing, hadPreparing := s.Preparing[jobKey]
	deferred, hadDeferred := s.DeferredAdds[jobKey]
	deferredOrder := slices.Clone(s.DeferredOrder)
	canceled, hadCanceled := s.CanceledAttempts[runKey]
	hold, hadHold := s.holds[jobID]
	return func() {
		s.Pending = pending
		if hadPendingRun {
			if s.PendingRuns == nil {
				s.PendingRuns = make(map[string]int64)
			}
			s.PendingRuns[jobKey] = pendingRun
		} else {
			delete(s.PendingRuns, jobKey)
		}
		if hadReason {
			s.PendingReasons[jobKey] = reason
		} else {
			delete(s.PendingReasons, jobKey)
		}
		if hadPreparing {
			s.Preparing[jobKey] = preparing
		} else {
			delete(s.Preparing, jobKey)
		}
		if hadDeferred {
			if s.DeferredAdds == nil {
				s.DeferredAdds = make(map[string]opsqueue.CommandJob)
			}
			s.DeferredAdds[jobKey] = deferred
		} else {
			delete(s.DeferredAdds, jobKey)
		}
		s.DeferredOrder = deferredOrder
		if hadCanceled {
			s.CanceledAttempts[runKey] = canceled
		} else {
			delete(s.CanceledAttempts, runKey)
		}
		if hadHold {
			if s.holds == nil {
				s.holds = make(map[int64]holdRecord)
			}
			s.holds[jobID] = hold
		}
	}
}

// fenceQueuedAttemptLocked withdraws one exact attempt that the caller has
// verified is queued and never started: it records the native exact-attempt
// cancel tombstone (which refuses replayed adds, updates and deferred
// promotion of this run) and removes only this run's pending entry,
// preparation record and deferred successor. It never touches Running, so
// no process is signaled.
func (s *State) fenceQueuedAttemptLocked(jobID, runID int64) {
	jobKey := strconv.FormatInt(jobID, 10)
	if s.CanceledAttempts == nil {
		s.CanceledAttempts = make(map[string]opsqueue.RunnerCanceledAttempt)
	}
	s.CanceledAttempts[strconv.FormatInt(runID, 10)] = opsqueue.RunnerCanceledAttempt{JobID: jobID, RunID: runID}
	if deferred, ok := s.DeferredAdds[jobKey]; ok && deferred.RunID == runID {
		delete(s.DeferredAdds, jobKey)
		s.DeferredOrder = slices.DeleteFunc(s.DeferredOrder, func(id int64) bool { return id == jobID })
	}
	if s.PendingRuns[jobKey] == runID {
		s.removePendingLocked(jobID)
	}
	if preparing, ok := s.Preparing[jobKey]; ok && preparing.RunID == runID {
		delete(s.Preparing, jobKey)
	}
}

// Seams for tests; production uses the wall clock and the operation log.
var (
	holdClock          = time.Now
	logQueueTransition = oplog.LogJob
)

// holdGate names the gate a reason comes from: the text before its first
// colon ("host load gate", "ram gate"). Reasons embed live measurements that
// change on most scheduler passes, so the gate, not the full text, decides
// whether a hold changed.
func holdGate(reason string) string {
	gate, _, _ := strings.Cut(reason, ":")
	return gate
}

// recordHoldLocked keeps the hold history a live gate reason cannot: a change
// of gate is logged as queue.held with the full reason, so why a job waited
// survives after it starts. A new measurement under the same gate updates
// the remembered reason without logging.
func (s *State) recordHoldLocked(jobID int64, reason string) {
	if s.holds == nil {
		s.holds = make(map[int64]holdRecord)
	}
	rec, held := s.holds[jobID]
	if !held {
		rec.since = holdClock()
	}
	changed := !held || holdGate(rec.reason) != holdGate(reason)
	rec.reason = reason
	s.holds[jobID] = rec
	if changed {
		logQueueTransition("queue.held", jobID, "", oplog.WithDetail(reason))
	}
}

// Preparation phases recorded in PreparingJobState.Phase.
const (
	// PreparationPhaseCustody waits for prior post-job publication custody
	// of the workdir to resolve.
	PreparationPhaseCustody = "custody"
	// PreparationPhaseStaging materializes source, artifact needs and
	// payloads.
	PreparationPhaseStaging = "staging"
	// PreparationPhaseReady holds staged inputs until resource admission.
	PreparationPhaseReady = "ready"
)

// PreparingJobState is the durable record of one in-flight input
// preparation. Token distinguishes two preparations of the same attempt, so a
// cancelled-then-re-added attempt never adopts its predecessor's result.
type PreparingJobState struct {
	RunID   int64  `json:"run_id,omitempty"`
	Token   int64  `json:"token"`
	Phase   string `json:"phase"`
	Since   int64  `json:"since"`
	WorkDir string `json:"work_dir,omitempty"`
}

func (s *State) SetCapabilities(capabilities []string, artifactNeedVersion int) {
	s.mu.Lock()
	s.Capabilities = slices.Clone(capabilities)
	s.ArtifactNeedVersion = artifactNeedVersion
	s.mu.Unlock()
}

func (s *State) SetAgentIdentity(agentVersion string, queueProtocolVersion int) {
	s.mu.Lock()
	s.AgentVersion = agentVersion
	s.QueueProtocolVersion = queueProtocolVersion
	s.QueuedUpdateAcknowledgmentVersion = opsqueue.QueueUpdateAcknowledgmentVersionV1
	s.mu.Unlock()
}

// RunningJobState captures per-job runtime state for concurrent execution.
// Field names match the bash runner's JSON format for compatibility.
type RunningJobState struct {
	RunID            int64    `json:"run_id,omitempty"`
	StartedAt        int64    `json:"started_at"`
	WarmupUntil      int64    `json:"warmup_until"`
	LocalAllotment   int      `json:"local_allotment"`
	StagingBytes     int64    `json:"staging_bytes,omitempty"`
	StagingDuration  int64    `json:"staging_duration_ms,omitempty"`
	StagingOutcome   string   `json:"staging_outcome,omitempty"`
	Samples          []int    `json:"samples,omitempty"`
	OverCount        int      `json:"over_count"`
	UnderCount       int      `json:"under_count"`
	OverHist         []int    `json:"over_hist,omitempty"`
	UnderHist        []int    `json:"under_hist,omitempty"`
	GPUDevices       []string `json:"gpu_devices,omitempty"`
	GPUMemGB         int      `json:"gpu_mem_gb,omitempty"`
	RAMReservationKB int64    `json:"ram_reservation_kb,omitempty"`
	DiskPath         string   `json:"disk_path,omitempty"`
	OutputDirs       []string `json:"output_dirs,omitempty"`

	// Resource usage tracking (updated during sampling)
	RusageUserCPU string `json:"rusage_user_cpu,omitempty"`
	RusageSysCPU  string `json:"rusage_sys_cpu,omitempty"`
	RusagePeakRSS int64  `json:"rusage_peak_rss,omitempty"`
	RusageMaxGPU  int    `json:"rusage_max_gpu,omitempty"`

	// High-water marks (updated during sampling)
	PeakHostMemRatio float64          `json:"peak_host_mem_ratio,omitempty"`
	PeakRSSFromTS    int64            `json:"peak_rss_from_ts,omitempty"`
	FinalRSSKB       int64            `json:"final_rss_kb,omitempty"`
	PeakMemPressure  MemPressureLevel `json:"peak_mem_pressure,omitempty"`

	// Heartbeat / liveness (updated during sampling)
	LastHeartbeat int64 `json:"last_heartbeat,omitempty"`
	LastSample    int64 `json:"last_sample,omitempty"`

	// Previous counters for deriving per-sample throughput.
	TelemetryLastSampleAt      int64  `json:"telemetry_last_sample_at,omitempty"`
	TelemetryLastReadBytes     uint64 `json:"telemetry_last_read_bytes,omitempty"`
	TelemetryLastWriteBytes    uint64 `json:"telemetry_last_write_bytes,omitempty"`
	TelemetryIntervalSeconds   int64  `json:"telemetry_interval_seconds,omitempty"`
	TelemetryAdvancedGPU       bool   `json:"telemetry_advanced_gpu,omitempty"`
	HostTelemetryEnabled       bool   `json:"host_telemetry_enabled,omitempty"`
	HostTelemetryStartedAtNano int64  `json:"host_telemetry_started_at_nano,omitempty"`
}

// FinishedJobState records terminal state for deduplication.
type FinishedJobState struct {
	RunID      int64 `json:"run_id,omitempty"`
	ExitCode   int   `json:"exit_code"`
	FinishedAt int64 `json:"finished_at"`
	ObservedAt int64 `json:"observed_at,omitempty"`
}

// NewState creates an empty state.
func NewState() *State {
	return &State{
		Pending:          []int64{},
		DeferredAdds:     make(map[string]opsqueue.CommandJob),
		CanceledAttempts: make(map[string]opsqueue.RunnerCanceledAttempt),
		PendingReasons:   make(map[string]string),
		Running:          make(map[string]RunningJobState),
		Finished:         make(map[string]FinishedJobState),
		Rejected:         make(map[string]opsqueue.RunnerRejectedState),
		Preparing:        make(map[string]PreparingJobState),

		MoveAdmissions:        make(map[string]opsqueue.RunnerMoveAdmission),
		MoveSourceRetirements: make(map[string]opsqueue.RunnerMoveSourceRetirement),
	}
}

// LoadState reads state from a JSON file.
func LoadState(path string) (*State, error) {
	data, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return NewState(), nil
	}
	if err != nil {
		return nil, fmt.Errorf("read state: %w", err)
	}
	if len(data) == 0 {
		return NewState(), nil
	}

	s := NewState()
	if err := json.Unmarshal(data, s); err != nil {
		return nil, fmt.Errorf("parse state: %w", err)
	}
	if s.CanceledAttempts == nil {
		s.CanceledAttempts = make(map[string]opsqueue.RunnerCanceledAttempt)
	}
	if s.Running == nil {
		s.Running = make(map[string]RunningJobState)
	}
	if s.Finished == nil {
		s.Finished = make(map[string]FinishedJobState)
	}
	if s.Pending == nil {
		s.Pending = []int64{}
	}
	if s.PendingReasons == nil {
		s.PendingReasons = make(map[string]string)
	}
	if s.Rejected == nil {
		s.Rejected = make(map[string]opsqueue.RunnerRejectedState)
	}
	if s.Preparing == nil {
		s.Preparing = make(map[string]PreparingJobState)
	}
	if s.MoveAdmissions == nil {
		s.MoveAdmissions = make(map[string]opsqueue.RunnerMoveAdmission)
	}
	if s.MoveSourceRetirements == nil {
		s.MoveSourceRetirements = make(map[string]opsqueue.RunnerMoveSourceRetirement)
	}
	return s, nil
}

// Save writes state to a JSON file, pruning finished entries after the shared
// runner-state retention window.
func (s *State) Save(path string) error {
	return s.saveAt(path, time.Now())
}

// saveAt is Save with an explicit clock value. Runner-owned persistence uses
// the runner clock so terminal records and their retention cutoff share the
// same time domain.
func (s *State) saveAt(path string, now time.Time) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.saveLocked(path, now)
}

// saveLocked commits command cursor and attempt fences in the same state file.
// The caller holds mu, so neither admission nor a later command can interleave.
func (s *State) saveLocked(path string, now time.Time) error {
	s.pruneFinished(now)
	s.UpdatedAt = now.Unix()

	data, err := json.Marshal(s)
	if err != nil {
		return fmt.Errorf("marshal state: %w", err)
	}
	data = append(data, '\n')

	if err := os.MkdirAll(filepath.Dir(path), 0755); err != nil {
		return fmt.Errorf("create state dir: %w", err)
	}

	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp.*")
	if err != nil {
		return fmt.Errorf("create temp state: %w", err)
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)

	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		return fmt.Errorf("write temp state: %w", err)
	}
	if err := tmp.Chmod(0644); err != nil {
		tmp.Close()
		return fmt.Errorf("chmod temp state: %w", err)
	}
	if err := tmp.Close(); err != nil {
		return fmt.Errorf("close temp state: %w", err)
	}
	if err := os.Rename(tmpPath, path); err != nil {
		return fmt.Errorf("replace state: %w", err)
	}
	return nil
}

// pruneFinished removes entries older than the runner-state retention window.
func (s *State) pruneFinished(now time.Time) {
	cutoff := now.Add(-24 * time.Hour).Unix()
	for id, f := range s.Finished {
		if max(f.FinishedAt, f.ObservedAt) < cutoff {
			delete(s.Finished, id)
		}
	}
}

// CursorLineValue returns the last processed line from the command log.
func (s *State) CursorLineValue() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.CursorLine
}

// SetCursorLine updates the command-log cursor line without changing the timestamp.
func (s *State) SetCursorLine(line int) {
	s.mu.Lock()
	s.CursorLine = line
	s.mu.Unlock()
}

// SetCursor updates the command-log cursor timestamp and line number together.
func (s *State) SetCursor(cursor string, line int) {
	s.mu.Lock()
	s.Cursor = cursor
	s.CursorLine = line
	s.mu.Unlock()
}

// RestartHonoredLineValue returns the line of a restart taken out of order.
func (s *State) RestartHonoredLineValue() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.RestartHonoredLine
}

// SetRestartHonoredLine records a restart taken out of order.
func (s *State) SetRestartHonoredLine(line int) {
	s.mu.Lock()
	s.RestartHonoredLine = line
	s.mu.Unlock()
}

// AddPending adds a job ID to the end of the pending list.
// Removes any existing entry first to prevent duplicates.
func (s *State) AddPending(jobID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addPendingLocked(jobID)
}

// AddPendingWithReason adds a job ID to the end of the pending list and records
// a transient gate reason for UI surfaces.
func (s *State) AddPendingWithReason(jobID int64, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.addPendingWithReasonLocked(jobID, reason)
}

// SetPendingReason records a transient gate reason without changing queue order.
func (s *State) SetPendingReason(jobID int64, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	jobIDStr := fmt.Sprintf("%d", jobID)
	if !slices.Contains(s.Pending, jobID) {
		s.clearPendingReasonLocked(jobIDStr)
		return
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		s.clearPendingReasonLocked(jobIDStr)
		return
	}
	s.PendingReasons[jobIDStr] = reason
	s.recordHoldLocked(jobID, reason)
}

// PriorityPending moves a job to the front of the pending list.
func (s *State) PriorityPending(jobID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.priorityPendingLocked(jobID)
}

// RemovePending removes a job from the pending list.
func (s *State) RemovePending(jobID int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removePendingLocked(jobID)
}

// PendingReason returns the job's current gate reason, if any.
func (s *State) PendingReason(jobID int64) string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.PendingReasons[strconv.FormatInt(jobID, 10)]
}

// IsPending reports whether jobID is in the pending list.
func (s *State) IsPending(jobID int64) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Contains(s.Pending, jobID)
}

// RequeuePendingWithReason moves a still-pending job to the back of the
// pending list with a gate reason. It changes nothing and reports false when
// the job is no longer pending, so a command that cancelled the job meanwhile
// is never undone.
func (s *State) RequeuePendingWithReason(jobID int64, reason string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Contains(s.Pending, jobID) {
		return false
	}
	s.addPendingWithReasonLocked(jobID, reason)
	return true
}

// BeginPreparing records the preparation of a still-pending attempt. It
// reports false when the job is not pending.
func (s *State) BeginPreparing(jobID int64, rec PreparingJobState) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !slices.Contains(s.Pending, jobID) {
		return false
	}
	if s.Preparing == nil {
		s.Preparing = make(map[string]PreparingJobState)
	}
	s.Preparing[strconv.FormatInt(jobID, 10)] = rec
	return true
}

// PreparingRecord returns the job's preparation record.
func (s *State) PreparingRecord(jobID int64) (PreparingJobState, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rec, ok := s.Preparing[strconv.FormatInt(jobID, 10)]
	return rec, ok
}

// SetPreparingPhase atomically updates the phase and queue reason for the
// exact preparation token. Replaced or withdrawn attempts stay unchanged.
func (s *State) SetPreparingPhase(jobID, token int64, phase, reason string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := strconv.FormatInt(jobID, 10)
	rec, ok := s.Preparing[key]
	if !ok || rec.Token != token || !slices.Contains(s.Pending, jobID) {
		return false
	}
	rec.Phase = phase
	s.Preparing[key] = rec
	s.PendingReasons[key] = reason
	s.recordHoldLocked(jobID, reason)
	return true
}

// EndPreparing removes the job's preparation record only while it still
// names token.
func (s *State) EndPreparing(jobID, token int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := strconv.FormatInt(jobID, 10)
	if rec, ok := s.Preparing[key]; !ok || rec.Token != token {
		return false
	}
	delete(s.Preparing, key)
	return true
}

// AdmitRunningAttempt atomically moves a pending attempt into Running: the
// pending entry, its gate reason and the exact preparation record named by
// token (zero when none was needed) are removed in the same critical section
// that publishes the reservation, so no saved snapshot shows the attempt as
// both queued and running, or as neither. It refuses, changing nothing, when
// the job is no longer pending or its preparation record was fenced.
func (s *State) AdmitRunningAttempt(jobID, token int64, rs RunningJobState) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	key := strconv.FormatInt(jobID, 10)
	if !slices.Contains(s.Pending, jobID) {
		return false
	}
	rec, preparing := s.Preparing[key]
	if token != 0 && (!preparing || rec.Token != token) {
		return false
	}
	if preparing {
		delete(s.Preparing, key)
	}
	hold, held := s.holds[jobID]
	s.removePendingLocked(jobID)
	s.Running[key] = rs
	s.clearPendingReasonLocked(key)
	s.updateCurrentLocked()
	if held {
		logQueueTransition("queue.admitted", jobID, "",
			oplog.WithDuration(holdClock().Sub(hold.since)),
			oplog.WithDetail("last hold: "+hold.reason))
	}
	return true
}

// RecoverInterruptedPreparations clears preparation records left by a runner
// process that exited while staging inputs. No user command ran for those
// attempts and no capacity was reserved, so the attempt stays pending and is
// staged again; the returned job IDs are the interrupted preparations.
func (s *State) RecoverInterruptedPreparations() []int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	var interrupted []int64
	for key := range s.Preparing {
		delete(s.Preparing, key)
		jobID, err := strconv.ParseInt(key, 10, 64)
		if err != nil {
			continue
		}
		interrupted = append(interrupted, jobID)
		if slices.Contains(s.Pending, jobID) {
			reason := "staging interrupted by runner restart; inputs will be staged again"
			s.PendingReasons[key] = reason
			s.recordHoldLocked(jobID, reason)
		}
	}
	slices.Sort(interrupted)
	return interrupted
}

// PopPending removes and returns the first job from the pending list.
// Returns 0, false if the list is empty.
func (s *State) PopPending() (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.popPendingLocked()
}

// PeekPending returns the first pending job without changing queue order.
func (s *State) PeekPending() (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if len(s.Pending) == 0 {
		return 0, false
	}
	return s.Pending[0], true
}

// PendingSnapshot returns the current pending queue order.
func (s *State) PendingSnapshot() []int64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return slices.Clone(s.Pending)
}

func (s *State) popPendingLocked() (int64, bool) {
	if len(s.Pending) == 0 {
		return 0, false
	}
	jobID := s.Pending[0]
	s.Pending = s.Pending[1:]
	s.clearPendingReasonLocked(fmt.Sprintf("%d", jobID))
	return jobID, true
}

// PendingEmpty returns true only when neither runnable pending jobs nor
// deferred successors remain; a normal stop must not exit and strand one.
func (s *State) PendingEmpty() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.Pending) == 0 && len(s.DeferredAdds) == 0
}

// RunningCount returns the number of running jobs.
func (s *State) RunningCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.Running)
}

// RunningIDs returns the IDs of all running jobs.
func (s *State) RunningIDs() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.runningIDsLocked()
}

func (s *State) runningIDsLocked() []string {
	ids := make([]string, 0, len(s.Running))
	for id := range s.Running {
		ids = append(ids, id)
	}
	return ids
}

// RunningSnapshot returns a copy of the running jobs map for safe iteration.
func (s *State) RunningSnapshot() map[string]RunningJobState {
	s.mu.RLock()
	defer s.mu.RUnlock()

	snapshot := make(map[string]RunningJobState, len(s.Running))
	for id, rs := range s.Running {
		snapshot[id] = rs
	}
	return snapshot
}

// GetRunning returns the running-state entry for a job.
func (s *State) GetRunning(jobID string) (RunningJobState, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	rs, ok := s.Running[jobID]
	return rs, ok
}

// UpdateRunningAttempt updates runtime observations only while the same
// attempt still owns the scheduler slot. A sampler can race terminal cleanup;
// refusing a missing or different attempt prevents its stale snapshot from
// resurrecting released occupancy.
func (s *State) UpdateRunningAttempt(jobID string, expected, updated RunningJobState) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.Running[jobID]
	if !ok || !sameRunningAttemptForUpdate(current, expected) {
		return false
	}
	s.Running[jobID] = updated
	s.clearPendingReasonLocked(jobID)
	s.updateCurrentLocked()
	return true
}

func sameRunningAttemptForUpdate(current, expected RunningJobState) bool {
	if sameRunningAttempt(current, expected) {
		return true
	}
	// Legacy state predates attempt fencing. Permit observations to update an
	// existing unfenced entry, but never terminal release: only a nonzero fence
	// is strong enough for FinishRunningAttempt to release capacity.
	return current.RunID == 0 && expected.RunID == 0 &&
		current.StartedAt == 0 && expected.StartedAt == 0
}

// AddRunning adds a job to the running set.
func (s *State) AddRunning(jobID string, state RunningJobState) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.Running[jobID] = state
	s.clearPendingReasonLocked(jobID)
	s.updateCurrentLocked()
}

// RemoveRunning removes a job from the running set.
func (s *State) RemoveRunning(jobID string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.removeRunningLocked(jobID)
}

// FinishRunningAttempt atomically records terminal state and releases the
// scheduler slot, fenced by the attempt identity observed by the supervisor.
// A late waiter from an older attempt must never release a newer attempt.
func (s *State) FinishRunningAttempt(jobID string, expected RunningJobState, exitCode int, finishedAt int64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	current, ok := s.Running[jobID]
	if !ok || !sameRunningAttempt(current, expected) {
		return false
	}
	s.recordFinishedLocked(jobID, exitCode, finishedAt)
	s.removeRunningLocked(jobID)
	return true
}

func sameRunningAttempt(current, expected RunningJobState) bool {
	if current.RunID != 0 || expected.RunID != 0 {
		return current.RunID != 0 && current.RunID == expected.RunID
	}
	return current.StartedAt != 0 && current.StartedAt == expected.StartedAt
}

// RecordFinished records a job's terminal state.
func (s *State) RecordFinished(jobID string, exitCode int, finishedAt int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.recordFinishedLocked(jobID, exitCode, finishedAt)
}

// IsStopRequested reports whether the runner should stop after draining work.
func (s *State) IsStopRequested() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.StopRequested || s.HandoverStopRequested
}

func (s *State) IsRegularStopRequested() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.StopRequested
}

func (s *State) IsHandoverStopRequested() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.HandoverStopRequested
}

func (s *State) PreparingCount() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.Preparing)
}

// SetStopRequested updates the stop-requested flag.
func (s *State) SetStopRequested(requested bool) {
	s.mu.Lock()
	s.StopRequested = requested
	s.mu.Unlock()
}

// CurrentJobID returns the current job marker, if any.
func (s *State) CurrentJobID() (int64, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.Current == nil {
		return 0, false
	}
	return *s.Current, true
}

func (s *State) addPendingLocked(jobID int64) {
	s.queuePendingLocked(jobID)
	s.clearPendingReasonLocked(fmt.Sprintf("%d", jobID))
}

func (s *State) addPendingWithReasonLocked(jobID int64, reason string) {
	s.queuePendingLocked(jobID)
	jobIDStr := fmt.Sprintf("%d", jobID)
	reason = strings.TrimSpace(reason)
	if reason == "" {
		s.clearPendingReasonLocked(jobIDStr)
		return
	}
	s.PendingReasons[jobIDStr] = reason
	s.recordHoldLocked(jobID, reason)
}

func (s *State) priorityPendingLocked(jobID int64) {
	s.Pending = slices.DeleteFunc(s.Pending, func(id int64) bool { return id == jobID })
	s.Pending = slices.Insert(s.Pending, 0, jobID)
	s.clearFinishedLocked(fmt.Sprintf("%d", jobID))
	s.clearPendingReasonLocked(fmt.Sprintf("%d", jobID))
}

func (s *State) removePendingLocked(jobID int64) {
	s.Pending = slices.DeleteFunc(s.Pending, func(id int64) bool { return id == jobID })
	delete(s.PendingRuns, strconv.FormatInt(jobID, 10))
	s.clearPendingReasonLocked(fmt.Sprintf("%d", jobID))
	delete(s.holds, jobID)
}

func (s *State) removeRunningLocked(jobID string) {
	delete(s.Running, jobID)
	s.updateCurrentLocked()
}

func (s *State) recordFinishedLocked(jobID string, exitCode int, finishedAt int64) {
	s.Finished[jobID] = FinishedJobState{
		RunID:      s.Running[jobID].RunID,
		ExitCode:   exitCode,
		FinishedAt: finishedAt,
	}
	s.clearPendingReasonLocked(jobID)
}

func (s *State) clearFinishedLocked(jobID string) {
	delete(s.Finished, jobID)
}

func (s *State) clearPendingReasonLocked(jobID string) {
	delete(s.PendingReasons, jobID)
}

func (s *State) queuePendingLocked(jobID int64) {
	s.Pending = slices.DeleteFunc(s.Pending, func(id int64) bool { return id == jobID })
	s.Pending = append(s.Pending, jobID)
	s.clearFinishedLocked(fmt.Sprintf("%d", jobID))
}

// TotalAllotment returns the sum of all running jobs' local_allotment values.
func (s *State) TotalAllotment() int {
	s.mu.RLock()
	defer s.mu.RUnlock()
	total := 0
	for _, rs := range s.Running {
		total += rs.LocalAllotment
	}
	return total
}

// updateCurrent sets Current to the most recently started running job.
func (s *State) updateCurrentLocked() {
	if len(s.Running) == 0 {
		s.Current = nil
		return
	}
	var bestID string
	var bestStart int64
	for id, rs := range s.Running {
		if rs.StartedAt > bestStart {
			bestStart = rs.StartedAt
			bestID = id
		}
	}
	if bestID != "" {
		// Parse the ID back to int64 for the Current field
		var id int64
		if _, err := fmt.Sscanf(bestID, "%d", &id); err == nil {
			s.Current = &id
		}
	}
}
