package main

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/jobspend"
	"github.com/osteele/weft/internal/runner"
)

// Kept outside rotating logs and cleaned workdirs.
var jobSpendStateDir = "/var/run/weft-job-spend"
var spendJournalMu sync.Mutex

func spendStatePath(jobID, runID int64) string {
	return filepath.Join(jobSpendStateDir, fmt.Sprintf("%d-%d.json", jobID, runID))
}

func validateJobSpend(job cloud.AgentJob) error {
	if job.MaxSpendCents != nil && (*job.MaxSpendCents < 0 || int64(*job.MaxSpendCents) > math.MaxInt64/10000) {
		return fmt.Errorf("invalid job spend cap")
	}
	capped := job.MaxSpendCents != nil && *job.MaxSpendCents > 0
	if job.SpendGrant == nil {
		if capped {
			return fmt.Errorf("job spend authorization absent")
		}
		return nil
	}
	g := job.SpendGrant
	if err := g.Validate(); err != nil {
		return err
	}
	if g.JobID != job.ID || g.AttemptID != job.RunID {
		return fmt.Errorf("job spend authorization identity mismatch")
	}
	if capped && (g.CapMicros == nil || *g.CapMicros > int64(*job.MaxSpendCents)*10000) {
		return fmt.Errorf("job spend authorization exceeds declared ceiling")
	}
	return nil
}

func readSpendState(name string) (jobspend.Receipt, error) {
	var r jobspend.Receipt
	data, err := os.ReadFile(name)
	if err != nil {
		return r, err
	}
	err = json.Unmarshal(data, &r)
	return r, err
}

// A successful rename is not sufficient across power loss; sync the file and
// its parent directory before using any newly granted credit or refund proof.
func storeSpendState(name string, r jobspend.Receipt) error {
	data, err := json.Marshal(r)
	if err != nil {
		return err
	}
	f, err := os.OpenFile(name+".new", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if os.IsExist(err) {
		if err = os.Remove(name + ".new"); err == nil {
			f, err = os.OpenFile(name+".new", os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		}
	}
	if err != nil {
		return err
	}
	_, err = f.Write(data)
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return err
	}
	if closeErr != nil {
		return closeErr
	}
	if err = os.Rename(name+".new", name); err != nil {
		return err
	}
	dir, err := os.Open(filepath.Dir(name))
	if err != nil {
		return err
	}
	defer dir.Close()
	return dir.Sync()
}

// admitJobSpend is the positive no-meter proof. Absence of this journal is
// unknown, NEVER proof of a never-started attempt.
func admitJobSpend(job *cloud.AgentJob) error {
	if err := validateJobSpend(*job); err != nil {
		return err
	}
	if job.SpendGrant == nil {
		return nil
	}
	spendJournalMu.Lock()
	defer spendJournalMu.Unlock()
	if err := os.MkdirAll(jobSpendStateDir, 0700); err != nil {
		return err
	}
	name := spendStatePath(job.ID, job.RunID)
	r, err := readSpendState(name)
	if os.IsNotExist(err) {
		return storeSpendState(name, jobspend.Receipt{Grant: *job.SpendGrant})
	}
	if err != nil {
		return err
	}
	if r.Grant.CapMicros == nil {
		a, _ := json.Marshal(r.Grant)
		b, _ := json.Marshal(job.SpendGrant)
		if string(a) != string(b) {
			return fmt.Errorf("persisted uncapped meter authority mismatch")
		}
	} else if err := job.SpendGrant.ValidateRenewal(r.Grant); err != nil {
		return fmt.Errorf("persisted job spend authority mismatch: %w", err)
	}
	if r.Outcome != "" {
		return fmt.Errorf("job spend state already finalized")
	}
	job.SpendGrant = &r.Grant
	return nil
}

// Meter starts exactly once at charged setup, not at admission or staging.
func beginJobSpend(job *cloud.AgentJob, now time.Time) error {
	if err := admitJobSpend(job); err != nil {
		return err
	}
	if job.SpendGrant == nil {
		return nil
	}
	spendJournalMu.Lock()
	defer spendJournalMu.Unlock()
	name := spendStatePath(job.ID, job.RunID)
	r, err := readSpendState(name)
	if err != nil {
		return err
	}
	if r.Grant.JobID != job.ID || r.Grant.AttemptID != job.RunID {
		return fmt.Errorf("job spend journal identity mismatch")
	}
	if r.Outcome != "" {
		return fmt.Errorf("job spend already finalized")
	}
	if r.StartedUnixNano == 0 {
		r.StartedUnixNano = now.UnixNano()
		if err := storeSpendState(name, r); err != nil {
			return err
		}
	}
	deadline, err := r.Grant.Deadline(time.Unix(0, r.StartedUnixNano))
	if err != nil {
		return err
	}
	job.SpendGrant = &r.Grant
	if !deadline.IsZero() {
		job.SpendDeadline = deadline.UnixNano()
	}
	return nil
}

// Only callers with affirmative proof that no owned process is live may
// finalize. If physical stop is uncertain they MUST leave this journal open.
func finalizeSpendState(jobID, runID int64, now time.Time) error {
	spendJournalMu.Lock()
	defer spendJournalMu.Unlock()
	name := spendStatePath(jobID, runID)
	r, err := readSpendState(name)
	if os.IsNotExist(err) {
		return nil
	} // Legacy attempts cannot manufacture zero.
	if err != nil {
		return err
	}
	if r.Grant.JobID != jobID || r.Grant.AttemptID != runID {
		return fmt.Errorf("job spend journal identity mismatch")
	}
	if r.Outcome != "" {
		return r.Validate()
	}
	if r.StartedUnixNano == 0 {
		r.Outcome = jobspend.ReceiptNeverStarted
	} else {
		r.Outcome = jobspend.ReceiptMetered
		r.EndedUnixNano = now.UnixNano()
		r.Micros, err = jobspend.Charge(r.Grant.HourlyRateMicros, time.Duration(r.EndedUnixNano-r.StartedUnixNano))
		if err != nil {
			return err
		}
	}
	if err := r.Validate(); err != nil {
		return err
	}
	return storeSpendState(name, r)
}

func requireFinalSpendReceipt(job cloud.AgentJob) error {
	if job.SpendGrant == nil {
		return nil
	}
	spendJournalMu.Lock()
	defer spendJournalMu.Unlock()
	r, err := readSpendState(spendStatePath(job.ID, job.RunID))
	if err != nil {
		return fmt.Errorf("job spend receipt unavailable: %w", err)
	}
	if r.Grant.JobID != job.ID || r.Grant.AttemptID != job.RunID {
		return fmt.Errorf("job spend receipt identity mismatch")
	}
	if r.Outcome == "" {
		return fmt.Errorf("job spend receipt has no physical finality")
	}
	if err := r.Validate(); err != nil {
		return err
	}
	return nil
}

func finishJobSpend(logDir string, jobID, runID int64) error {
	if err := finalizeSpendState(jobID, runID, time.Now()); err != nil {
		return err
	}
	spendJournalMu.Lock()
	defer spendJournalMu.Unlock()
	receipt, err := readSpendState(spendStatePath(jobID, runID))
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	if err = receipt.Validate(); err != nil {
		return err
	}
	paths := runner.NewJobPaths(logDir, jobID)
	data, err := os.ReadFile(paths.Completion)
	if err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err = json.Unmarshal(data, &fields); err != nil {
		return err
	}
	fields["rental_spend"], err = json.Marshal(receipt)
	if err != nil {
		return err
	}
	data, err = json.Marshal(fields)
	if err != nil {
		return err
	}
	return os.WriteFile(paths.Completion, data, 0644)
}

var renewalGrantGet = r2GetContext
var renewalRequestPut = r2PutContext

// R2 IO occurs outside the journal lock. Finalization may win the race, in
// which case a late grant is never installed or used.
func renewJobSpend(ctx context.Context, bucket string, job *cloud.AgentJob, now time.Time) error {
	if job.SpendGrant == nil || job.SpendGrant.CapMicros == nil {
		return fmt.Errorf("job spend renewal requires capped grant")
	}
	spendJournalMu.Lock()
	r, err := readSpendState(spendStatePath(job.ID, job.RunID))
	spendJournalMu.Unlock()
	if err != nil {
		return err
	}
	if r.Outcome != "" || r.StartedUnixNano <= 0 {
		return fmt.Errorf("job spend attempt is not running")
	}
	if err = job.SpendGrant.ValidateRenewal(r.Grant); err != nil {
		return err
	}
	oldDeadline, err := r.Grant.Deadline(time.Unix(0, r.StartedUnixNano))
	if err != nil {
		return err
	}
	if !now.Before(oldDeadline) {
		return fmt.Errorf("previous funded deadline elapsed")
	}
	micros, err := jobspend.Charge(r.Grant.HourlyRateMicros, time.Duration(now.UnixNano()-r.StartedUnixNano))
	if err != nil {
		return err
	}
	request := jobspend.RenewalRequest{Grant: r.Grant, StartedUnixNano: r.StartedUnixNano, ObservedUnixNano: now.UnixNano(), Micros: micros}
	if err = request.Validate(); err != nil {
		return err
	}
	body, err := json.Marshal(request)
	if err != nil {
		return err
	}
	if err = renewalRequestPut(ctx, bucket, jobspend.RenewalKey(job.ID, job.RunID), string(body)); err != nil {
		return err
	}
	response, err := renewalGrantGet(ctx, bucket, jobspend.GrantKey(job.ID, job.RunID))
	if err != nil {
		return err
	}
	if response == "" {
		return fmt.Errorf("job spend renewal grant withheld or unavailable")
	}
	var next jobspend.Grant
	if err = json.Unmarshal([]byte(response), &next); err != nil {
		return err
	}
	if err = r.Grant.ValidateRenewal(next); err != nil {
		return err
	}
	spendJournalMu.Lock()
	defer spendJournalMu.Unlock()
	current, err := readSpendState(spendStatePath(job.ID, job.RunID))
	if err != nil {
		return err
	}
	if current.Outcome != "" || current.StartedUnixNano != r.StartedUnixNano {
		return fmt.Errorf("job spend meter finalized or anchor changed")
	}
	currentDeadline, err := current.Grant.Deadline(time.Unix(0, current.StartedUnixNano))
	if err != nil {
		return err
	}
	if !time.Now().Before(currentDeadline) {
		return fmt.Errorf("previous funded deadline elapsed")
	}
	if err = ctx.Err(); err != nil {
		return err
	}
	if err = current.Grant.ValidateRenewal(next); err != nil {
		return err
	}
	deadline, err := next.Deadline(time.Unix(0, current.StartedUnixNano))
	if err != nil {
		return err
	}
	current.Grant = next
	if err = storeSpendState(spendStatePath(job.ID, job.RunID), current); err != nil {
		return err
	}
	job.SpendGrant = &next
	job.SpendDeadline = deadline.UnixNano()
	return nil
}

// The supervisor reads only the atomic deadline; R2 IO can neither postpone
// its expiry nor extend it until the new generation has been synced to disk.
func startJobSpendRenewals(bucket string, job cloud.AgentJob, deadline *atomic.Int64) func() {
	if job.SpendGrant == nil || job.SpendGrant.CapMicros == nil {
		return func() {}
	}
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		nextTry := time.Time{}
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				now := time.Now()
				if now.Before(nextTry) || time.Until(time.Unix(0, deadline.Load())) > 30*time.Second || !now.Before(time.Unix(0, deadline.Load())) {
					continue
				}
				if err := renewJobSpend(ctx, bucket, &job, now); err == nil {
					deadline.Store(job.SpendDeadline)
				} else if ctx.Err() == nil {
					fmt.Fprintf(os.Stderr, "job spend renewal for %d/%d: %v\n", job.ID, job.RunID, err)
				}
				nextTry = time.Now().Add(250 * time.Millisecond)
			}
		}
	}()
	var once sync.Once
	return func() { once.Do(func() { cancel(); <-stopped }) }
}

func jobSpendExpired(job cloud.AgentJob, now time.Time) bool {
	return job.SpendDeadline > 0 && now.UnixNano() >= job.SpendDeadline
}
func spendPrewarmResult(job cloud.AgentJob, result setupPrewarmResult) setupPrewarmResult {
	if jobSpendExpired(job, time.Now()) && result.exitInfo.ExitCode == 124 {
		result.failureReason = db.FailureReasonJobSpendCap
		result.infraFailure = false
		result.err = fmt.Errorf("job attributed rental funding allowance expired")
	}
	return result
}
