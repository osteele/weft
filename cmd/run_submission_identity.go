package cmd

// Hub submissions use this on-disk record to carry their submit token across
// client death. Unkeyed records are removed after receipt delivery or a
// confirmed no-job outcome; keyed records retain intake phases for lookup.

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/osteele/weft/internal/appdirs"
)

const pendingSubmissionAPIVersion = "weft.run.pending-submission.v1"

// pendingRunSubmissionRecord carries a run submit token across a client death.
// Unkeyed submissions use it for custody; keyed submissions additionally retain
// intake progress next to the ledger fence.
type pendingRunSubmissionRecord struct {
	APIVersion  string `json:"api_version"`
	SubmitToken string `json:"submit_token"`
	Command     string `json:"command,omitempty"`
	Project     string `json:"project,omitempty"`
	Description string `json:"description,omitempty"`
	StartedAt   string `json:"started_at"`
	Phase       string `json:"phase,omitempty"`
	Rejection   string `json:"rejection,omitempty"`
	JobID       int64  `json:"job_id,omitempty"`
	Error       string `json:"error,omitempty"`
}

// pendingRunSubmission owns the on-disk record for this process. A nil
// pointer is a valid no-op: recording is best effort and must never block or
// fail a submission.
type pendingRunSubmission struct {
	path            string
	retain          bool
	admittedJobID   int64
	admissionUndone bool
}

// pendingRunSubmissionsDir is a variable so tests can point the durable
// record at a scratch directory.
var pendingRunSubmissionsDir = func() (string, error) {
	dir, err := appdirs.StateDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "pending-submissions"), nil
}

// beginRunPendingSubmission preprints and durably records the submission's
// recovery identity before anything is admitted. It returns nil when no
// record could be written; the preprinted identity still reaches stderr.

func pendingSubmissionName(token string, keyed bool) (string, bool) {
	token = strings.TrimSpace(token)
	if token == "" {
		return "", false
	}
	if keyed {
		sum := sha256.Sum256([]byte(token))
		return "key-" + hex.EncodeToString(sum[:]), true
	}
	name := filepath.Base(token)
	if name != token || strings.ContainsAny(name, `/\\`) {
		return "", false
	}
	return name, true
}

func beginRunPendingSubmission(notice io.Writer, token, command, project, description string) *pendingRunSubmission {
	return beginRunPendingSubmissionWithMode(notice, token, command, project, description, false)
}

func beginKeyedRunIntake(notice io.Writer, token, command, project, description string) *pendingRunSubmission {
	return beginRunPendingSubmissionWithMode(notice, token, command, project, description, true)
}

func beginRunPendingSubmissionWithMode(notice io.Writer, token, command, project, description string, retain bool) *pendingRunSubmission {
	token = strings.TrimSpace(token)
	name, ok := pendingSubmissionName(token, retain)
	if !ok {
		return nil
	}

	dir, err := pendingRunSubmissionsDir()
	var path string
	if err == nil {
		if err = os.MkdirAll(dir, 0o700); err == nil {
			data, marshalErr := json.Marshal(pendingRunSubmissionRecord{
				APIVersion:  pendingSubmissionAPIVersion,
				SubmitToken: token,
				Command:     command,
				Project:     project,
				Description: description,
				StartedAt:   time.Now().UTC().Format(time.RFC3339Nano),
			})
			if marshalErr == nil {
				path = filepath.Join(dir, name+".json")
				if retain {
					data, marshalErr = json.Marshal(pendingRunSubmissionRecord{APIVersion: pendingSubmissionAPIVersion, SubmitToken: token, Command: command, Project: project, Description: description, StartedAt: time.Now().UTC().Format(time.RFC3339Nano), Phase: "received"})
				}
				if marshalErr != nil {
					path = ""
				} else if retain {
					var old pendingRunSubmissionRecord
					oldData, readErr := os.ReadFile(path)
					if readErr != nil || json.Unmarshal(oldData, &old) != nil || old.Phase != "admitted" {
						if err = writePendingSubmissionFile(path, data); err != nil {
							path = ""
						}
					}
				} else if err = writePendingSubmissionFile(path, data); err != nil {
					path = ""
				}
			}
		}
	}
	if path != "" {
		fmt.Fprintf(notice, "submission identity: %s (durable record: %s)\n", token, path)
	} else {
		fmt.Fprintf(notice, "submission identity: %s (durable record unavailable: %v)\n", token, err)
	}
	fmt.Fprintf(notice, "recovery if this command is interrupted: weft job lookup --submit-token %s\n", token)

	if path == "" {
		return nil
	}
	return &pendingRunSubmission{path: path, retain: retain}
}

// writePendingSubmissionFile lands the record atomically so a kill mid-write
// can never leave a torn record behind.
func writePendingSubmissionFile(path string, data []byte) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func (p *pendingRunSubmission) update(phase, rejection string, jobID int64) {
	if p == nil || p.path == "" || !p.retain {
		return
	}
	data, err := os.ReadFile(p.path)
	if err != nil {
		return
	}
	var record pendingRunSubmissionRecord
	if json.Unmarshal(data, &record) != nil {
		return
	}
	wasAdmitted := record.Phase == "admitted"
	if wasAdmitted && phase != "admitted" && !(phase == "rejected" && p.admissionUndone && p.admittedJobID == record.JobID) {
		return
	}
	record.Phase = phase
	record.Rejection = rejection
	record.JobID = jobID
	if phase == "admitted" {
		p.admittedJobID = jobID
		p.admissionUndone = false
	} else if wasAdmitted && phase == "rejected" {
		p.admittedJobID = 0
		p.admissionUndone = false
	}
	encoded, err := json.Marshal(record)
	if err == nil {
		_ = writePendingSubmissionFile(p.path, encoded)
	}
}

// undoAdmission permits this submission to replace its own admitted record
// after the corresponding job row was successfully rolled back. Other
// processes' admitted records remain sticky across retries and refusals.
func (p *pendingRunSubmission) undoAdmission(jobID int64) {
	if p != nil && jobID != 0 && p.admittedJobID == jobID {
		p.admissionUndone = true
	}
}

func readPendingRunSubmissionBestEffort(token string) *pendingRunSubmissionRecord {
	record, err := readPendingRunSubmission(token)
	if err == nil {
		return record
	}
	return &pendingRunSubmissionRecord{
		APIVersion:  pendingSubmissionAPIVersion,
		SubmitToken: strings.TrimSpace(token),
		Phase:       "unknown",
		Error:       "record_unreadable",
	}
}

func readPendingRunSubmission(token string) (*pendingRunSubmissionRecord, error) {
	token = strings.TrimSpace(token)
	name, ok := pendingSubmissionName(token, strings.HasPrefix(token, "external:"))
	if !ok {
		return nil, nil
	}
	dir, err := pendingRunSubmissionsDir()
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(filepath.Join(dir, name+".json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var record pendingRunSubmissionRecord
	if err := json.Unmarshal(data, &record); err != nil {
		return nil, err
	}
	if record.SubmitToken != token {
		return nil, nil
	}
	return &record, nil
}

// runSubmissionReceiptWriter remembers even errors from human-readable receipt
// printers that do not return their write errors. A short write is not delivery.
// It wraps command stdout only, never progress or the pre-admission notice.
type runSubmissionReceiptWriter struct {
	io.Writer
	err error
}

func (w *runSubmissionReceiptWriter) Write(data []byte) (int, error) {
	n, err := w.Writer.Write(data)
	if err == nil && n != len(data) {
		err = io.ErrShortWrite
	}
	if w.err == nil {
		w.err = err
	}
	return n, err
}

// receiptDelivered must also run before entering a process-exiting wait/follow
// handler: a command-return defer alone cannot transfer custody there.
func (p *pendingRunSubmission) receiptDelivered(w *runSubmissionReceiptWriter) error {
	if w != nil && w.err != nil {
		return w.err
	}
	if p != nil && p.retain {
		return nil
	}
	p.resolve()
	return nil
}

// resolve removes the recovery record after delivery or a confirmed no-job verdict.
// It is safe to call on a nil receiver and repeatedly.
func (p *pendingRunSubmission) resolve() {
	if p == nil || p.path == "" || p.retain {
		return
	}
	_ = os.Remove(p.path)
	p.path = ""
}
