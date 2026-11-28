package db

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/osteele/weft/internal/ids"
)

// ErrRetrySourceCustodyChanged reports that a borrower's custody no longer
// matches the state a same-ID donor-source retry observed before it verified
// the donor closure on the network. The job is left exactly as found: the
// refusal is a no-write outcome.
var ErrRetrySourceCustodyChanged = errors.New("job custody changed while preparing the donor-source retry")

// RetrySourceAttempt is the fenced physical state of one non-abandoned
// borrower attempt, read together with its execution target so rental custody
// bound through the target stays visible even when the attempt row's own
// launch_id is empty.
type RetrySourceAttempt struct {
	ID               int64
	AttemptNumber    int
	Backend          string
	Status           string
	Started          bool // observed start_time
	Ended            bool // non-zero end_time
	ExitCode         *int
	CloudOutcome     string
	Host             string
	LastSyncedStatus string
	PendingStatus    string
	SessionName      string
	LaunchID         int64  // launch assigned directly on the attempt; 0 when none
	TargetID         int64  // bound execution target row; 0 when none
	TargetKind       string // execution_targets.kind; "" when the attempt has no target
	TargetLaunchID   int64  // launch bound through the execution target; 0 when none
	// RentalClaimSuccessorID is the target-bound rental claim whose persisted
	// predecessor link names this administrative queue slot.
	RentalClaimSuccessorID int64
}

// MayHaveExecuted reports whether the attempt carries physical custody that a
// local close cannot dismiss: a rental assignment (directly on the attempt or
// through a rental execution target) or an observed start. It is the
// per-attempt mirror of StopCustody.MayHaveExecuted, and deliberately reads
// raw attempt facts rather than job_status: a requested status or a
// bookkeeping end timestamp is never evidence that no process can still
// execute or report.
func (a RetrySourceAttempt) MayHaveExecuted() bool {
	return a.LaunchID > 0 || a.TargetLaunchID > 0 || a.Started
}

// DecisivelyClosed reports whether the attempt closed with a physical result:
// an observed exit code, a worker-reported terminal status, or a detaching
// cloud outcome that removes the instance that could still report. A mere end
// timestamp written by requeue or stop bookkeeping does not qualify: such an
// attempt still owes its own completion record even though it reads closed
// (wb303, CloudAttemptAwaitsStopEvidence), and convergence repairs may still
// restamp it (attemptClosedWithoutDecisiveRecord).
func (a RetrySourceAttempt) DecisivelyClosed() bool {
	if !a.Ended {
		return false
	}
	if a.ExitCode != nil {
		return true
	}
	switch a.Status {
	case StatusCompleted, StatusFailed:
		return true
	}
	switch a.CloudOutcome {
	case AttemptOutcomeOrphaned, AttemptOutcomeCancelled, AttemptOutcomePreempted:
		// The launch detached or was destroyed: no instance can report onto
		// the attempt anymore. cloud_outcome='superseded' is deliberately not
		// accepted — it is retry-budget bookkeeping, not physical evidence.
		return true
	}
	return false
}

// supersededUnassignedQueueSlot recognizes the native claim-before-dispatch
// handoff, not a physical completion. Every supported rental dispatch uses the
// target-bound successor's RunID; an unassigned slot cannot carry that work.
// Host, target, publication, session, or start evidence defeats this proof.
func (a RetrySourceAttempt) supersededUnassignedQueueSlot() bool {
	return a.Ended && a.Status == StatusQueued && a.Backend == "" &&
		!a.Started && a.ExitCode == nil && a.CloudOutcome == "" &&
		a.Host == "" && a.LastSyncedStatus == "" && a.PendingStatus == "" &&
		a.SessionName == "" && a.LaunchID == 0 && a.TargetID == 0 &&
		a.TargetKind == "" && a.TargetLaunchID == 0 &&
		a.RentalClaimSuccessorID > a.ID
}

func (a RetrySourceAttempt) equal(other *RetrySourceAttempt) bool {
	return a.ID == other.ID &&
		a.AttemptNumber == other.AttemptNumber &&
		a.Backend == other.Backend &&
		a.Status == other.Status &&
		a.Started == other.Started &&
		a.Ended == other.Ended &&
		sameIntValue(a.ExitCode, other.ExitCode) &&
		a.CloudOutcome == other.CloudOutcome &&
		a.Host == other.Host &&
		a.LastSyncedStatus == other.LastSyncedStatus &&
		a.PendingStatus == other.PendingStatus &&
		a.SessionName == other.SessionName &&
		a.LaunchID == other.LaunchID &&
		a.TargetID == other.TargetID &&
		a.TargetKind == other.TargetKind &&
		a.TargetLaunchID == other.TargetLaunchID &&
		a.RentalClaimSuccessorID == other.RentalClaimSuccessorID
}

func sameIntValue(a, b *int) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// RetrySourceCustody is the complete observed custody of one logical job: the
// jobs row facts a `weft restart --source-of` commit validates against or
// overwrites, and every non-abandoned physical attempt. A donor-source retry
// observes this before verifying the donor closure on the network and
// compare-and-sets the whole record in the commit transaction, so a concurrent
// requeue, edit, cancel, placement change, or budget rebind refuses the whole
// retry instead of racing it.
type RetrySourceCustody struct {
	JobID int64

	// jobs row facts. Backend is the raw jobs.backend the attempt-creation
	// guard re-reads inside the commit; EffectiveBackend is the job_status
	// coalesce (COALESCE(la.backend, j.backend)) the up-front refusals and the
	// eligibility decision consume. EnvVars, Tags, Inputs and CLIOverrides are
	// the raw authority columns behind the parsed submission facts.
	Backend           string
	EffectiveBackend  string
	EffectiveHost     string
	Tombstoned        bool
	WorkingDir        string
	Command           string
	EnvVars           string
	Tags              string
	Inputs            string
	Project           string
	SetupPolicy       string
	AuthorizedTargets string
	ErrorDiagnosis    string
	FailureReason     string
	LaunchID          int64
	LaunchRecordID    int64
	LaunchStatus      string
	LaunchProvider    string
	RequestedStatus   string
	PlacementHost     string
	PlacementBlocked  string
	RentalBudgetID    int64
	CLIOverrides      string
	GPU               string
	GPUClass          string
	GPUMemGB          *int
	GPUMemMaxGB       *int
	MaxComputeCap     string
	// SubmissionMetadata is the raw jobs.job_metadata fallback;
	// InheritedMetadata is the job_status coalesce
	// (COALESCE(la.job_metadata, j.job_metadata)) the commit carries forward
	// onto the new attempt. Both are authority records: their bytes are
	// compared, never re-derived.
	SubmissionMetadata []byte
	InheritedMetadata  []byte

	// Every non-abandoned attempt, newest first — including hedge siblings
	// and hidden move targets, which are physical custody exactly as for a
	// user stop (StopCustodyForJob).
	Attempts []RetrySourceAttempt
}

// Equal reports whether two custody observations describe the same state.
func (c *RetrySourceCustody) Equal(other *RetrySourceCustody) bool {
	if c == nil || other == nil {
		return c == nil && other == nil
	}
	if c.JobID != other.JobID ||
		c.Backend != other.Backend ||
		c.EffectiveBackend != other.EffectiveBackend ||
		c.EffectiveHost != other.EffectiveHost ||
		c.Tombstoned != other.Tombstoned ||
		c.WorkingDir != other.WorkingDir ||
		c.Command != other.Command ||
		c.EnvVars != other.EnvVars ||
		c.Tags != other.Tags ||
		c.Inputs != other.Inputs ||
		c.Project != other.Project ||
		c.SetupPolicy != other.SetupPolicy ||
		c.AuthorizedTargets != other.AuthorizedTargets ||
		c.ErrorDiagnosis != other.ErrorDiagnosis ||
		c.FailureReason != other.FailureReason ||
		c.LaunchID != other.LaunchID ||
		c.LaunchRecordID != other.LaunchRecordID ||
		c.LaunchStatus != other.LaunchStatus ||
		c.LaunchProvider != other.LaunchProvider ||
		c.RequestedStatus != other.RequestedStatus ||
		c.PlacementHost != other.PlacementHost ||
		c.PlacementBlocked != other.PlacementBlocked ||
		c.RentalBudgetID != other.RentalBudgetID ||
		c.CLIOverrides != other.CLIOverrides ||
		c.GPU != other.GPU ||
		c.GPUClass != other.GPUClass ||
		!sameIntValue(c.GPUMemGB, other.GPUMemGB) ||
		!sameIntValue(c.GPUMemMaxGB, other.GPUMemMaxGB) ||
		c.MaxComputeCap != other.MaxComputeCap ||
		!bytes.Equal(c.SubmissionMetadata, other.SubmissionMetadata) ||
		!bytes.Equal(c.InheritedMetadata, other.InheritedMetadata) ||
		len(c.Attempts) != len(other.Attempts) {
		return false
	}
	for i := range c.Attempts {
		if !c.Attempts[i].equal(&other.Attempts[i]) {
			return false
		}
	}
	return true
}

// Describe renders one custody observation for refusal messages. It is stable
// diagnostic text, not an identity: callers must not parse it.
func (c *RetrySourceCustody) Describe() string {
	if c == nil {
		return "<nil custody>"
	}
	placement := fmt.Sprintf(" placement=%q", c.PlacementHost)
	if len(c.Attempts) == 0 {
		return fmt.Sprintf("job %d with no attempts (requested=%q%s)", c.JobID, c.RequestedStatus, placement)
	}
	latest := c.Attempts[0]
	ended := "open"
	if latest.Ended {
		ended = "ended"
	}
	return fmt.Sprintf("job %d attempt #%d (%s, %s, host=%q, launch=%d, backend=%q, requested=%q%s)",
		c.JobID, latest.AttemptNumber, latest.Status, ended, latest.Host, latest.LaunchID, c.EffectiveBackend, c.RequestedStatus, placement)
}

// RetrySourceBorrower is one consistent observation of the borrower: its job
// row (through the job_status view), all of its non-abandoned physical
// attempts, and the compare-and-set custody baseline derived from the same
// reads. Every eligibility, admission, and target decision the retry makes
// derives from this snapshot; the commit refuses unless the state still
// matches it exactly.
type RetrySourceBorrower struct {
	Custody  *RetrySourceCustody
	Job      *Job
	Attempts []JobAttempt
	Launch   *Launch
}

// ObserveRetrySourceBorrower reads the borrower's job, all of its
// non-abandoned attempts, and the custody baseline inside one immediate
// transaction, so the compare-and-set baseline and the state every decision
// replays cannot disagree. It fails for a missing job only; a job without
// attempts (an unplaced draft) is a valid custody of its own. All donor R2 and
// file work happens after this observation and outside any transaction.
func ObserveRetrySourceBorrower(database *sql.DB, jobID int64) (*RetrySourceBorrower, error) {
	tx, err := database.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	return readRetrySourceBorrowerTx(tx, jobID)
}

func readRetrySourceBorrowerTx(tx *sql.Tx, jobID int64) (*RetrySourceBorrower, error) {
	jobs, err := queryJobsTx(tx, fmt.Sprintf(`SELECT %s FROM job_status WHERE id = ?`, jobSelectColumns), jobID)
	if err != nil {
		return nil, fmt.Errorf("read borrower job %d: %w", jobID, err)
	}
	if len(jobs) == 0 || jobs[0] == nil {
		return nil, ErrJobNotFound
	}
	attempts, err := listAttemptsTx(tx, jobID)
	if err != nil {
		return nil, err
	}
	custody, err := readRetrySourceCustody(tx, jobID)
	if err != nil {
		return nil, err
	}
	borrower := &RetrySourceBorrower{Custody: custody, Job: jobs[0], Attempts: attempts}
	if custody.LaunchRecordID > 0 {
		borrower.Launch, err = scanLaunchFrom(tx.QueryRow(
			`SELECT `+launchSelectColumns+` FROM launches WHERE id = ?`, custody.LaunchRecordID))
		if err != nil {
			return nil, fmt.Errorf("read borrower rental %d: %w", custody.LaunchRecordID, err)
		}
	}
	return borrower, nil
}

// readRetrySourceCustody reads the complete custody inside a caller-owned
// transaction. Every fact the retry validates, inherits, or overwrites is
// selected here; anything not in this record is deliberately not consulted by
// the retry at all.
func readRetrySourceCustody(tx *sql.Tx, jobID int64) (*RetrySourceCustody, error) {
	c := &RetrySourceCustody{JobID: jobID}
	var (
		tombstoned                     int64
		envVars, tags, inputs          sql.NullString
		requested, placementHost       sql.NullString
		placementBlocked, cliOverrides sql.NullString
		gpu, gpuClass                  sql.NullString
		gpuMemGB, gpuMemMaxGB          sql.NullInt64
		budget                         sql.NullInt64
		submissionRaw                  sql.NullString
		effectiveBackend               string
		inheritedRaw                   sql.NullString
	)
	err := tx.QueryRow(
		`SELECT COALESCE(backend, ''), tombstoned, working_dir, command,
		        COALESCE(env_vars, ''), COALESCE(tags, ''), COALESCE(inputs, ''),
		        COALESCE(project, ''), COALESCE(setup_policy, ''), COALESCE(edge_authorized_targets, ''),
		        COALESCE(requested_status, ''), COALESCE(placement_host, ''),
		        COALESCE(placement_blocked, ''), COALESCE(rental_budget_id, 0),
		        COALESCE(cli_overrides, ''), COALESCE(gpu, ''), COALESCE(gpu_class, ''),
		        gpu_mem_gb, gpu_mem_max_gb, COALESCE(max_compute_cap, ''), COALESCE(job_metadata, '')
		 FROM jobs WHERE id = ?`, jobID,
	).Scan(&c.Backend, &tombstoned, &c.WorkingDir, &c.Command,
		&envVars, &tags, &inputs,
		&c.Project, &c.SetupPolicy, &c.AuthorizedTargets,
		&requested, &placementHost,
		&placementBlocked, &budget,
		&cliOverrides, &gpu, &gpuClass,
		&gpuMemGB, &gpuMemMaxGB, &c.MaxComputeCap, &submissionRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrJobNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read job %d custody: %w", jobID, err)
	}
	c.Tombstoned = tombstoned != 0
	c.EnvVars = envVars.String
	c.Tags = tags.String
	c.Inputs = inputs.String
	c.RequestedStatus = requested.String
	c.PlacementHost = placementHost.String
	c.PlacementBlocked = placementBlocked.String
	c.RentalBudgetID = budget.Int64
	c.CLIOverrides = cliOverrides.String
	c.GPU = gpu.String
	c.GPUClass = gpuClass.String
	c.GPUMemGB = nullRetrySourceInt(gpuMemGB)
	c.GPUMemMaxGB = nullRetrySourceInt(gpuMemMaxGB)
	c.SubmissionMetadata = []byte(submissionRaw.String)

	// The effective backend and the coalesced submission metadata the commit
	// inherits are derived state; read them from the same snapshot.
	err = tx.QueryRow(
		`SELECT COALESCE(js.backend, ''), COALESCE(js.job_metadata, ''), COALESCE(js.host, ''),
		        COALESCE(js.error_diagnosis, ''), COALESCE(js.failure_reason, ''),
		        COALESCE(js.launch_id, 0), COALESCE(l.id, 0), COALESCE(l.status, ''), COALESCE(l.provider, '')
		 FROM job_status js LEFT JOIN launches l ON l.id = js.launch_id WHERE js.id = ?`, jobID,
	).Scan(&effectiveBackend, &inheritedRaw, &c.EffectiveHost, &c.ErrorDiagnosis, &c.FailureReason,
		&c.LaunchID, &c.LaunchRecordID, &c.LaunchStatus, &c.LaunchProvider)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, ErrJobNotFound
	}
	if err != nil {
		return nil, fmt.Errorf("read job %d effective custody: %w", jobID, err)
	}
	c.EffectiveBackend = effectiveBackend
	c.InheritedMetadata = []byte(inheritedRaw.String)

	rows, err := tx.Query(
		`SELECT ja.id, ja.attempt_number, COALESCE(ja.backend, ''), ja.status,
		        COALESCE(ja.start_time, 0), COALESCE(ja.end_time, 0), ja.exit_code,
		        COALESCE(ja.cloud_outcome, ''), COALESCE(ja.host, ''),
		        COALESCE(ja.launch_id, 0), COALESCE(ja.target_id, 0),
		        COALESCE(et.kind, ''), COALESCE(et.launch_id, 0),
		        COALESCE(ja.last_synced_status, ''), COALESCE(ja.pending_status, ''), COALESCE(ja.session_name, ''),
		        COALESCE((
		            SELECT successor.id
		            FROM job_attempts successor
		            JOIN execution_targets successor_target ON successor_target.id = successor.target_id
		            WHERE successor.job_id = ja.job_id
		              AND successor.attempt_number = ja.attempt_number + 1
		              AND successor.id > ja.id
		              AND successor.predecessor_attempt_id = ja.id
		              AND ja.end_time >= ja.queued_at
		              AND successor.queued_at >= ja.end_time
		              AND successor.abandoned_at IS NULL
		              AND successor.launch_id > 0
		              AND successor_target.kind = 'rental_instance'
		              AND successor_target.launch_id = successor.launch_id
		        ), 0)
		 FROM job_attempts ja
		 LEFT JOIN execution_targets et ON et.id = ja.target_id
		 WHERE ja.job_id = ? AND ja.abandoned_at IS NULL
		 ORDER BY ja.attempt_number DESC`, jobID)
	if err != nil {
		return nil, fmt.Errorf("read job %d attempts: %w", jobID, err)
	}
	defer rows.Close()
	for rows.Next() {
		var (
			a       RetrySourceAttempt
			started int64
			ended   int64
			exit    sql.NullInt64
		)
		if err := rows.Scan(&a.ID, &a.AttemptNumber, &a.Backend, &a.Status,
			&started, &ended, &exit,
			&a.CloudOutcome, &a.Host,
			&a.LaunchID, &a.TargetID,
			&a.TargetKind, &a.TargetLaunchID,
			&a.LastSyncedStatus, &a.PendingStatus, &a.SessionName,
			&a.RentalClaimSuccessorID); err != nil {
			return nil, err
		}
		a.Started = started > 0
		a.Ended = ended > 0
		if exit.Valid {
			v := int(exit.Int64)
			a.ExitCode = &v
		}
		c.Attempts = append(c.Attempts, a)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return c, nil
}

func nullRetrySourceInt(v sql.NullInt64) *int {
	if !v.Valid {
		return nil
	}
	out := int(v.Int64)
	return &out
}

// ValidateDonorSourceRetryEligibility limits the same-ID donor-source retry to
// a borrower whose physical state is certain: a failed job whose physical
// attempts closed decisively and whose unassigned queue slots were superseded
// by a verified rental claim, or a draft proven never dispatched.
// Running, leased, queued, unresolved, and otherwise-terminal borrowers are
// refused: a donor-source retry must never
// race an attempt that may still claim a machine, still run, or still report a
// result. Physical closure uses the stop-custody evidence rules, applied to
// every attempt rather than only the latest; administrative queue slots
// instead require the persisted rental-claim handoff.
func (b *RetrySourceBorrower) ValidateDonorSourceRetryEligibility() error {
	if b == nil || b.Job == nil || b.Custody == nil {
		return fmt.Errorf("donor-source retry requires an observed borrower")
	}
	label := ids.FormatJobID(b.Job.ID)
	switch b.Job.EffectiveStatus() {
	case StatusFailed:
		if len(b.Custody.Attempts) == 0 {
			return fmt.Errorf("job %s is failed but has no attempt record to archive; sync the failure first", label)
		}
		for _, attempt := range b.Custody.Attempts {
			if !attempt.Ended {
				return fmt.Errorf("job %s has an open attempt #%d; a --source-of retry refuses physically uncertain attempts", label, attempt.AttemptNumber)
			}
			if !attempt.DecisivelyClosed() && !attempt.supersededUnassignedQueueSlot() {
				return fmt.Errorf("job %s attempt #%d closed without a decisive physical record (status %q, no exit code, outcome %q); its completion evidence may still arrive, so a --source-of retry refuses it", label, attempt.AttemptNumber, attempt.Status, attempt.CloudOutcome)
			}
		}
		return nil
	case StatusDraft:
		for _, attempt := range b.Custody.Attempts {
			if attempt.DecisivelyClosed() {
				continue
			}
			if attempt.Status != StatusDraft || attempt.LastSyncedStatus != "" ||
				attempt.PendingStatus != "" || attempt.SessionName != "" || attempt.MayHaveExecuted() {
				return fmt.Errorf("draft job %s attempt #%d holds physical custody (%s); a --source-of retry refuses attempts a process may still execute or report", label, attempt.AttemptNumber, attempt.custodyDescription())
			}
		}
		return nil
	case StatusRunning, StatusStarting, StatusQueued, StatusPaused,
		StatusUnresolved, StatusPendingPlacement:
		return fmt.Errorf("--source-of retry supports failed and draft jobs; job %s is %s, which may still claim or run an attempt", label, b.Job.EffectiveStatus())
	default:
		return fmt.Errorf("--source-of retry supports failed and draft jobs; job %s is %s", label, b.Job.EffectiveStatus())
	}
}

// custodyDescription names the physical custody an attempt holds, for
// refusal messages. It is diagnostic text, not an identity.
func (a RetrySourceAttempt) custodyDescription() string {
	switch {
	case a.TargetLaunchID > 0:
		return fmt.Sprintf("rental target launch %d", a.TargetLaunchID)
	case a.LaunchID > 0:
		return fmt.Sprintf("launch %d assigned", a.LaunchID)
	case a.Started:
		return "start observed"
	case a.Status != StatusDraft:
		return fmt.Sprintf("physical status %q", a.Status)
	case a.LastSyncedStatus != "":
		return fmt.Sprintf("published status %q", a.LastSyncedStatus)
	case a.PendingStatus != "":
		return fmt.Sprintf("pending status %q", a.PendingStatus)
	case a.SessionName != "":
		return "execution session recorded"
	default:
		return "no custody recorded"
	}
}

// CheckRetrySourceCustodyTx compares the borrower's complete custody inside a
// caller-owned transaction against the expectation observed earlier. It must
// be the first read of the donor-source retry transaction: the compare-and-set
// is what makes a concurrent custody change refuse the whole commit instead of
// half-updating the attempt or its source. Because the connection begins
// transactions immediately (write lock at BEGIN), no other writer can commit
// between this check and the writes that follow it in the same transaction.
func CheckRetrySourceCustodyTx(tx *sql.Tx, expected *RetrySourceCustody) error {
	if expected == nil || expected.JobID <= 0 {
		return fmt.Errorf("donor-source retry requires an observed custody to commit against")
	}
	current, err := readRetrySourceCustody(tx, expected.JobID)
	if err != nil {
		return err
	}
	if !current.Equal(expected) {
		return fmt.Errorf("%w: verified against %s, but the current state is %s",
			ErrRetrySourceCustodyChanged, expected.Describe(), current.Describe())
	}
	return nil
}

// CheckCumulativeRentalBudgetTx enforces the borrower's bound rental budget
// inside the donor-source retry transaction. A same-ID retry keeps spend
// accounting cumulative under the same logical job, so a budget with no
// remaining admission headroom refuses the retry rather than queuing a chain
// the cap would have to stop later. An unbound job (budgetID 0) passes.
func CheckCumulativeRentalBudgetTx(tx *sql.Tx, jobID, budgetID int64) error {
	if budgetID <= 0 {
		return nil
	}
	balance, err := rentalBalance(context.Background(), tx, budgetID)
	if err != nil {
		return fmt.Errorf("read cumulative rental budget for job %d: %w", jobID, err)
	}
	if balance == nil {
		return fmt.Errorf("rental budget %d bound to job %d not found", budgetID, jobID)
	}
	if balance.AvailableMicros <= 0 {
		return fmt.Errorf("%w: job %d's cumulative rental budget is exhausted (exposure $%.2f of $%.2f target); a same-ID donor-source retry keeps the cap and does not reset it",
			ErrRentalBudgetExceeded, jobID,
			float64(balance.ExposureMicros)/1e6, float64(balance.TargetMicros)/1e6)
	}
	return nil
}

// CreateRetryAttemptNoBudgetResetTx creates the next queued attempt of the
// same logical job inside a caller-owned transaction. Unlike
// RequeueFreshAttemptByTargetTx it never marks prior cloud attempts
// superseded: spend, time, and attempt-chain accounting stays cumulative
// under the same job ID, which is the contract the same-ID donor-source retry
// commits to. The caller writes the new attempt's source descriptor into the
// same transaction (SetJobAttemptMetadata) so no dispatcher can observe the
// attempt with the carried-forward previous source.
func CreateRetryAttemptNoBudgetResetTx(tx *sql.Tx, jobID int64, host string, launchID *int64) (attemptID, attemptNumber int64, err error) {
	var backend string
	if err = tx.QueryRow(`SELECT backend FROM jobs WHERE id = ?`, jobID).Scan(&backend); err != nil {
		return 0, 0, err
	}
	if backend == BackendSkyPilot {
		return 0, 0, fmt.Errorf("SkyPilot job %d cannot create a local retry attempt", jobID)
	}
	now := time.Now().Unix()
	// The requeue closes every attempt, so any open move intent no longer
	// describes an executable move (RequeueAbandonsOpenMoveIntent in
	// specs/job-move.allium). createAttemptTx below cancels superseded hedge
	// attempts and closes open attempts itself.
	if err = resolveOpenMoveIntentAbandonedTx(tx, jobID, now, "job requeued; move abandoned"); err != nil {
		return 0, 0, err
	}
	attemptID, err = createAttemptTx(tx, jobID, host, launchID, StatusQueued)
	if err != nil {
		return 0, 0, err
	}
	if _, err = tx.Exec(`UPDATE job_attempts SET pending_status = ?, pending_at = ?, last_synced_status = NULL WHERE id = ?`,
		StatusQueued, now, attemptID); err != nil {
		return 0, 0, err
	}
	// Mirror RequeueFreshAttemptByTargetTx's requested-status and placement
	// hygiene; unlike that path, no prior attempt row is rewritten.
	if _, err = tx.Exec(`UPDATE jobs SET requested_status = `+requeueRequestedStatusExpr+`, cancel_requested_at = NULL WHERE id = ?`, jobID); err != nil {
		return 0, 0, err
	}
	if _, err = tx.Exec(`UPDATE jobs SET placement_blocked = NULL WHERE id = ?`, jobID); err != nil {
		return 0, 0, err
	}
	if err = tx.QueryRow(`SELECT attempt_number FROM job_attempts WHERE id = ?`, attemptID).Scan(&attemptNumber); err != nil {
		return 0, 0, err
	}
	return attemptID, attemptNumber, nil
}
