package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

// setupInventoryR2 wires OnJobStart/OnJobFinish hooks on the runner to upload
// logs and status to R2. This enables the CLI to fall back to R2 when SSH to
// inventory hosts is unavailable.
func setupInventoryR2(r *runner.Runner, r2Bucket string) {
	// Verify rclone is available
	if _, err := exec.LookPath("rclone"); err != nil {
		fmt.Println("Warning: rclone not found; R2 uploads disabled for inventory host")
		return
	}

	r.OnJobStart = func(jobID, runID int64, logPath string) func() {
		if runID <= 0 {
			oplog.Log(oplog.OpR2Put, oplog.WithJobID(jobID),
				oplog.WithDetail("inventory .started"), oplog.WithError(fmt.Errorf("missing run ID")))
			return nil
		}
		// Write .started marker asynchronously to avoid blocking job startup
		fatalAgentGo("inventory-started-marker", func() {
			ts := fmt.Sprintf("%d", time.Now().Unix())
			if err := r2Put(r2Bucket, r2keys.JobAttemptStarted(jobID, runID), ts); err != nil {
				oplog.Log(oplog.OpR2Put, oplog.WithJobID(jobID),
					oplog.WithDetail("inventory .started"), oplog.WithError(err))
			}
		})
		// The inventory runner owns this uploader's lifetime and stops it at
		// job finish; there is no agent diagnostics budget here, so transfers
		// run under the background context.
		return startLogUploader(context.Background(), r2Bucket, jobID, runID, logPath)
	}

	r.OnJobFinish = func(jobID, runID int64, logDir string, exitCode int) {
		if runID <= 0 {
			oplog.Log(oplog.OpR2Put, oplog.WithJobID(jobID),
				oplog.WithDetail("inventory .complete"), oplog.WithError(fmt.Errorf("missing run ID")))
			return
		}
		// Publish the captured attempt result without coupling semantic status
		// to output/result downloads.
		data, err := jobAttemptCompletionMarker(logDir, jobID, runID, exitCode)
		if err == nil {
			err = r2Put(r2Bucket, r2keys.JobAttemptComplete(jobID, runID), string(data))
		}
		if err != nil {
			oplog.Log(oplog.OpR2Put, oplog.WithJobID(jobID),
				oplog.WithDetail("inventory .complete"), oplog.WithError(err))
		}
	}
	r.PostJobManager = newInventoryPostJobManager(r2Bucket)
	r.RecoverJobPublication = func(ctx context.Context, capture runner.PostJobCapture) {
		recoverInventoryPublication(ctx, r2Bucket, r.PostJobManager, capture)
	}

	fmt.Printf("R2 uploads enabled (bucket=%s)\n", r2Bucket)
}

type inventoryPostJobManager struct {
	r2Bucket string
	bgm      *bgWorkManager
}

func newInventoryPostJobManager(r2Bucket string) *inventoryPostJobManager {
	return &inventoryPostJobManager{
		r2Bucket: r2Bucket,
		// The persistent inventory manager is the only construction with the
		// explicit retention policy: its descriptors and retained custody
		// outlive the process, so an incomplete publication can park for a
		// bounded restart retry.
		bgm: newBGWorkManagerForScope(
			nil, true, defaultPublicationWorkers, defaultPublicationQueueCapacity, nil, "inventory", true,
		),
	}
}

func (m *inventoryPostJobManager) WaitForWorkdir(workdir string) error {
	return m.bgm.WaitForUploadsInWorkdir(runner.ExpandTilde(workdir))
}

func (m *inventoryPostJobManager) WaitForAll() {
	m.bgm.Barrier()
}

func (m *inventoryPostJobManager) StartPostJob(ctx context.Context, capture runner.PostJobCapture) {
	if ctx.Err() != nil {
		return
	}
	if capture.RunID <= 0 {
		oplog.Log(oplog.OpR2Copy, oplog.WithJobID(capture.JobID),
			oplog.WithDetail("inventory post-job snapshot"), oplog.WithError(fmt.Errorf("missing run ID")))
		return
	}
	// An attempt that already has a chain owns its log snapshot (the same
	// job/run-keyed directory) and any retained custody. Re-snapshotting would
	// overwrite those logs from the shared log directory, which may now hold a
	// later attempt's files, and a rejected admission would delete them. A
	// parked chain is requeued instead: recovery retries publication only.
	if m.bgm.resumeKnownPublication(ctx, capture.JobID, capture.RunID) {
		return
	}
	logSnapshot, err := snapshotInventoryJobLogDir(capture.LogDir, capture.JobID, capture.RunID)
	if err != nil {
		oplog.Log(oplog.OpR2Copy, oplog.WithJobID(capture.JobID),
			oplog.WithDetail("inventory post-job snapshot"), oplog.WithError(err))
		return
	}
	var outputWindowEndUnixNano int64
	if !capture.OutputWindowEnd.IsZero() {
		outputWindowEndUnixNano = capture.OutputWindowEnd.UnixNano()
	}
	accepted := m.bgm.StartPostJobWork(ctx, postJobWork{
		r2Bucket:                m.r2Bucket,
		jobID:                   capture.JobID,
		runID:                   capture.RunID,
		exitCode:                capture.ExitCode,
		workDir:                 runner.ExpandTilde(capture.WorkDir),
		logSnapshot:             logSnapshot,
		phase:                   fmt.Sprintf("inventory_uploading:%d", capture.JobID),
		uploadStartedUnix:       time.Now().Unix(),
		outputWindowStartUnix:   capture.StartTime,
		outputWindowEndUnix:     capture.EndTime,
		outputWindowEndUnixNano: outputWindowEndUnixNano,
		skipOutputs:             capture.SkipOutputs,
		outputDirs:              capture.OutputDirs,
		outputFiles:             append([]runner.OutputFile(nil), capture.OutputFiles...),
		cleanupDir:              capture.CleanupDir,
	})
	if !accepted && !m.bgm.tracksPublication(capture.JobID, capture.RunID) {
		_ = os.RemoveAll(logSnapshot)
	}
}

var inventoryPublicationGet = r2GetContext
var inventoryPublicationPut = func(ctx context.Context, bucket, key, content string) error {
	return r2PutReaderContext(ctx, bucket, key, strings.NewReader(content))
}

// recoverInventoryPublication retries only the producer's attempt-scoped
// publication chain. A terminal execution marker is not publication evidence:
// only a ready drain report fences recovery. StartPostJob is idempotent by
// (job ID, run ID), so descriptor recovery and retained-completion recovery may
// safely race without executing the command again.
func recoverInventoryPublication(ctx context.Context, bucket string, manager runner.PostJobManager, capture runner.PostJobCapture) {
	if manager == nil || capture.RunID <= 0 {
		return
	}
	reportData, err := inventoryPublicationGet(ctx, bucket, r2keys.JobAttemptPublicationReport(capture.JobID, capture.RunID))
	if err == nil && reportData != "" {
		var report runner.PublicationReport
		if json.Unmarshal([]byte(reportData), &report) == nil &&
			report.Sequence > 0 && report.Facets.DrainState == runner.PublicationReady {
			return
		}
	}
	if capture.WorkDir != "" {
		manager.StartPostJob(ctx, capture)
	}
	marker, markerErr := jobAttemptCompletionMarker(capture.LogDir, capture.JobID, capture.RunID, capture.ExitCode)
	if markerErr == nil {
		markerErr = inventoryPublicationPut(ctx, bucket, r2keys.JobAttemptComplete(capture.JobID, capture.RunID), string(marker))
	}
	if markerErr != nil {
		oplog.Log(oplog.OpR2Put, oplog.WithJobID(capture.JobID),
			oplog.WithDetail("inventory completion recovery"), oplog.WithError(markerErr))
	}
}
