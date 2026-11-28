package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/runner"
)

const (
	// r2Timeout is the maximum time for any single rclone R2 operation.
	r2Timeout = 15 * time.Second

	// agentOpslogFile is the filename for the agent operations log.
	agentOpslogFile = "agent-ops.jsonl"
)

var uploadOpslogGate = make(chan struct{}, 1)

// r2Get reads the content of an R2 key via rclone. Returns ("", nil) if the key doesn't exist.
func r2Get(bucket, key string) (string, error) {
	return r2GetContext(context.Background(), bucket, key)
}

func r2GetContext(ctx context.Context, bucket, key string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, r2Timeout)
	defer cancel()
	start := time.Now()
	// Without --no-traverse, rclone lists the parent prefix, unbounded for per-request ack prefixes.
	cmd := exec.CommandContext(ctx, "rclone", "cat", "--no-traverse", fmt.Sprintf("r2:%s/%s", bucket, key))
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	err := cmd.Run()
	if err != nil {
		if ctx.Err() != nil {
			return "", fmt.Errorf("r2 get %s: %w", key, context.Cause(ctx))
		}
		errText := strings.TrimSpace(stderr.String())
		if isR2MissingKey(errText) {
			return "", nil
		}
		oplog.Log(oplog.OpR2Get, oplog.WithDetail(key),
			oplog.WithError(err), oplog.WithDuration(time.Since(start)))
		if errText != "" {
			return "", fmt.Errorf("r2 get %s: %w: %s", key, err, errText)
		}
		return "", fmt.Errorf("r2 get %s: %w", key, err)
	}
	return strings.TrimSpace(stdout.String()), nil
}

// r2Put writes content to an R2 key via rclone rcat.
func r2Put(bucket, key, content string) error {
	return r2PutReader(bucket, key, strings.NewReader(content))
}

var r2PutForAgent = r2Put

// r2PutContext is r2Put under a caller-scoped context: cancellation kills the
// rclone child (exec.CommandContext), so a bounded caller — e.g. the
// post-execution diagnostics window — is a real transfer deadline and not
// merely a stopped wait.
func r2PutContext(ctx context.Context, bucket, key, content string) error {
	return r2PutReaderContext(ctx, bucket, key, strings.NewReader(content))
}

func r2PutReader(bucket, key string, body io.Reader) error {
	return r2PutReaderContext(context.Background(), bucket, key, body)
}

func r2PutReaderContext(ctx context.Context, bucket, key string, body io.Reader) error {
	ctx, cancel := context.WithTimeout(ctx, r2Timeout)
	defer cancel()
	start := time.Now()
	cmd := exec.CommandContext(ctx, "rclone", "rcat", fmt.Sprintf("r2:%s/%s", bucket, key))
	cmd.Stdin = body
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		oplog.Log(oplog.OpR2Put, oplog.WithDetail(key),
			oplog.WithError(err), oplog.WithDuration(time.Since(start)))
		return err
	}
	return nil
}

// r2Delete removes an R2 key via rclone deletefile.
func r2Delete(bucket, key string) error {
	return r2DeleteContext(context.Background(), bucket, key)
}

func r2DeleteContext(ctx context.Context, bucket, key string) error {
	ctx, cancel := context.WithTimeout(ctx, r2Timeout)
	defer cancel()
	start := time.Now()
	cmd := exec.CommandContext(ctx, "rclone", "deletefile", fmt.Sprintf("r2:%s/%s", bucket, key))
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		oplog.Log(oplog.OpR2Delete, oplog.WithDetail(key),
			oplog.WithError(err), oplog.WithDuration(time.Since(start)))
		return err
	}
	return nil
}

var r2DeleteForAgent = r2Delete

// r2List returns file names under a prefix via rclone lsf. Missing prefixes are empty.
func r2List(bucket, prefix string) ([]string, error) {
	return r2ListContext(context.Background(), bucket, prefix)
}

func r2ListContext(ctx context.Context, bucket, prefix string) ([]string, error) {
	return r2ListFiles(ctx, bucket, prefix, false)
}

func r2ListRecursive(bucket, prefix string) ([]string, error) {
	return r2ListRecursiveContext(context.Background(), bucket, prefix)
}

func r2ListRecursiveContext(ctx context.Context, bucket, prefix string) ([]string, error) {
	return r2ListFiles(ctx, bucket, prefix, true)
}

func r2ListFiles(ctx context.Context, bucket, prefix string, recursive bool) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, r2Timeout)
	defer cancel()

	var cmd *exec.Cmd
	if recursive {
		cmd = exec.CommandContext(ctx, "rclone", "lsf", "--files-only", "--recursive", fmt.Sprintf("r2:%s/%s", bucket, prefix))
	} else {
		cmd = exec.CommandContext(ctx, "rclone", "lsf", "--files-only", fmt.Sprintf("r2:%s/%s", bucket, prefix))
	}
	var stdout bytes.Buffer
	var stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return nil, fmt.Errorf("r2 list %s: %w", prefix, context.Cause(ctx))
		}
		errText := strings.TrimSpace(stderr.String())
		if isR2MissingKey(errText) {
			return nil, nil
		}
		if errText != "" {
			return nil, fmt.Errorf("r2 list %s: %w: %s", prefix, err, errText)
		}
		return nil, fmt.Errorf("r2 list %s: %w", prefix, err)
	}

	lines := strings.Split(strings.TrimSpace(stdout.String()), "\n")
	var names []string
	for _, line := range lines {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		names = append(names, line)
	}
	sort.Strings(names)
	return names, nil
}

func isR2MissingKey(stderr string) bool {
	if stderr == "" {
		return false
	}
	msg := strings.ToLower(stderr)
	patterns := []string{
		"not found",
		"doesn't exist",
		"does not exist",
		"404",
		"directory not found",
		"object not found",
		"file not found",
	}
	for _, pattern := range patterns {
		if strings.Contains(msg, pattern) {
			return true
		}
	}
	return false
}

// uploadOpslog snapshots the current ops log and uploads it to R2.
func uploadOpslog(bucket string, instanceID int64, logDir string) {
	uploadOpslogContext(context.Background(), bucket, instanceID, logDir)
}

// uploadOpslogContext includes acquisition of the shared upload slot in the
// caller's deadline, so a periodic upload cannot hold up job teardown.
func uploadOpslogContext(ctx context.Context, bucket string, instanceID int64, logDir string) {
	select {
	case uploadOpslogGate <- struct{}{}:
		defer func() { <-uploadOpslogGate }()
	case <-ctx.Done():
		return
	}
	if ctx.Err() != nil {
		return
	}

	oplogPath := filepath.Join(logDir, agentOpslogFile)
	if err := oplog.Sync(); err != nil {
		fmt.Fprintf(os.Stderr, "warning: sync opslog before upload: %v\n", err)
	}

	key := r2keys.InstanceOpslog(instanceID)
	data, err := os.ReadFile(oplogPath)
	if err == nil && len(data) > 0 {
		if err := r2PutReaderContext(ctx, bucket, key, bytes.NewReader(data)); err != nil {
			fmt.Fprintf(os.Stderr, "upload opslog: %v\n", err)
		}
	}
}

// writeJobAttemptComplete publishes the attempt-scoped .complete marker: the
// captured process exit and semantic outcome. It performs exactly one
// bounded R2 PUT of locally captured completion evidence — it never uploads
// the opslog or waits on any optional diagnostic transfer, so a stalled
// uploader cannot delay completion publication (wb236).
func writeJobAttemptComplete(bucket, completionDir string, jobID, runID int64, exitCode int) error {
	if err := finishJobSpend(completionDir, jobID, runID); err != nil {
		return fmt.Errorf("retain job spend receipt: %w", err)
	}
	if bucket == "" {
		return nil
	}
	data, err := jobAttemptCompletionMarker(completionDir, jobID, runID, exitCode)
	if err != nil {
		return err
	}
	return r2PutForAgent(bucket, r2keys.JobAttemptComplete(jobID, runID), string(data))
}

func jobAttemptCompletionMarker(logDir string, jobID, runID int64, exitCode int) ([]byte, error) {
	paths := runner.NewJobPaths(logDir, jobID)
	token, err := readJobCompletionToken(paths.Meta)
	if err != nil && !os.IsNotExist(err) {
		return nil, fmt.Errorf("read capture token before marker for job %d: %w", jobID, err)
	}
	rec, err := runner.ReadCompletionRecord(paths)
	if err != nil {
		if exitCode != 0 && token == "" && os.IsNotExist(err) {
			return db.EncodeJobCompletionMarker(db.CompletionMarker{ExitCode: exitCode, RunID: runID})
		}
		return nil, fmt.Errorf("read completion before marker for job %d: %w", jobID, err)
	}
	if token != "" && rec.CompletionToken != token {
		return nil, fmt.Errorf("completion capture token mismatch for job %d run %d", jobID, runID)
	}
	if rec.RunID != 0 && rec.RunID != runID {
		return nil, fmt.Errorf("completion run mismatch for job %d: got %d, want %d", jobID, rec.RunID, runID)
	}
	if rec.ExitCode != exitCode {
		return nil, fmt.Errorf("completion exit mismatch for job %d: got %d, want %d", jobID, rec.ExitCode, exitCode)
	}
	return db.EncodeJobCompletionMarker(db.CompletionMarker{
		ExitCode: rec.ExitCode, RunID: rec.RunID, StartTime: rec.StartTime, EndTime: rec.EndTime,
		KillReason: rec.KillReason, WorkerResult: rec.WorkerResult,
		FailureReason: rec.FailureReason, RentalSpend: rec.RentalSpend,
	})
}
