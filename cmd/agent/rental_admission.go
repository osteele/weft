package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"

	"github.com/osteele/weft/internal/appdirs"
	"github.com/osteele/weft/internal/db"
)

var errRentalAdmissionClosed = errors.New("rental retired after environment preflight deadline")

type rentalRetirement struct {
	Version    int    `json:"version"`
	Bucket     string `json:"bucket"`
	InstanceID int64  `json:"instance_id"`
	JobID      int64  `json:"job_id"`
	RunID      int64  `json:"run_id"`
	Reason     string `json:"failure_reason"`
}

func rentalRetirementPath(bucket string, instanceID int64) (string, error) {
	if instanceID <= 0 {
		return "", errors.New("rental admission requires a positive instance identity")
	}
	root, err := appdirs.StateDir()
	if err != nil {
		return "", err
	}
	scope := sha256.Sum256([]byte(bucket))
	return filepath.Join(root, "rental-retirement", hex.EncodeToString(scope[:]), strconv.FormatInt(instanceID, 10)+".json"), nil
}

// readRentalRetirementLocked distinguishes confirmed absence from unreadable or
// contradictory ownership. Callers serialize admission and retirement with graceJobsMu.
func readRentalRetirementLocked(bucket string, instanceID int64) (*rentalRetirement, error) {
	path, err := rentalRetirementPath(bucket, instanceID)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read rental retirement: %w", err)
	}
	var record rentalRetirement
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&record); err != nil {
		return nil, fmt.Errorf("decode rental retirement: %w", err)
	}
	if err := decoder.Decode(new(json.RawMessage)); !errors.Is(err, io.EOF) {
		return nil, errors.New("rental retirement has trailing data")
	}
	if record.Version != 1 || record.Bucket != bucket || record.InstanceID != instanceID || record.JobID <= 0 || record.RunID <= 0 || record.Reason != db.FailureReasonInfraTorchEnvironmentTimeout {
		return nil, errors.New("rental retirement identity or evidence is invalid")
	}
	return &record, nil
}

func rentalAdmissionFailure(bucket string, instanceID int64) error {
	graceJobsMu.Lock()
	defer graceJobsMu.Unlock()
	record, err := readRentalRetirementLocked(bucket, instanceID)
	if err != nil {
		return fmt.Errorf("rental admission ownership is unknown: %w", err)
	}
	if record != nil {
		return errRentalAdmissionClosed
	}
	return nil
}

// ensureRentalRetirementDir persists each new directory entry before a child
// can depend on it; syncing only the final record's parent is insufficient.
func ensureRentalRetirementDir(path string) error {
	info, err := os.Stat(path)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("rental retirement parent is not a directory: %s", path)
		}
		return nil
	}
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	parent := filepath.Dir(path)
	if parent == path {
		return err
	}
	if err := ensureRentalRetirementDir(parent); err != nil {
		return err
	}
	if err := os.Mkdir(path, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return err
	}
	dir, err := os.Open(parent)
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

// retireRentalAdmission records only a positively observed environment deadline.
// It never condemns the physical machine or changes a job's recorded outcome.
func retireRentalAdmission(bucket string, instanceID, jobID, runID int64, reason string) error {
	if reason != db.FailureReasonInfraTorchEnvironmentTimeout {
		return nil
	}
	if jobID <= 0 || runID <= 0 {
		return errors.New("rental retirement requires the exact positive job/run identity")
	}
	graceJobsMu.Lock()
	defer graceJobsMu.Unlock()
	existing, err := readRentalRetirementLocked(bucket, instanceID)
	if err != nil {
		return err
	}
	if existing != nil {
		return nil
	}
	path, err := rentalRetirementPath(bucket, instanceID)
	if err != nil {
		return err
	}
	if err := ensureRentalRetirementDir(filepath.Dir(path)); err != nil {
		return err
	}
	data, err := json.Marshal(rentalRetirement{Version: 1, Bucket: bucket, InstanceID: instanceID, JobID: jobID, RunID: runID, Reason: reason})
	if err != nil {
		return err
	}
	// Retirement is monotone: an incomplete record is retained and refuses
	// admission as unknown. Never replace another record or unlink partial evidence.
	file, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(data)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return fmt.Errorf("persist rental retirement: %w", err)
	}
	dir, err := os.Open(filepath.Dir(path))
	if err != nil {
		return err
	}
	return errors.Join(dir.Sync(), dir.Close())
}

func rentalSetupFailureHandler(bucket string, instanceID, jobID, runID int64, poller *jobRequestPoller) func(string) error {
	if instanceID <= 0 {
		return nil
	}
	return func(reason string) error {
		if reason != db.FailureReasonInfraTorchEnvironmentTimeout {
			return nil
		}
		// The closing boundary joins an admission already in flight before
		// terminal failure evidence becomes observable. Accepted work stays
		// buffered for the instance completion manifest.
		if poller != nil {
			poller.Stop()
		}
		return retireRentalAdmission(bucket, instanceID, jobID, runID, reason)
	}
}
