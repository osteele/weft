package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/session"
	"github.com/osteele/weft/internal/ssh"
)

// waitForQueuedJobCompletion waits for a queued job to complete.
// It handles host offline scenarios by polling until connected.
// ctx is the owning CLI request context; the status line it prints resolves
// the job's recorded blocker under that context.
func waitForQueuedJobCompletion(ctx context.Context, database *sql.DB, jobID int64, deferred bool) error {
	tracker := newHostConnectionTracker()

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return err
	}
	if job == nil {
		return fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}

	if deferred {
		fmt.Printf("Job saved locally. Waiting for %s to come online...\n", job.Host)
	}

	// Use existing waitForJobCompletion with connection tracking
	finalJob, err := waitForJobCompletion(database, jobID, 0, tracker)
	if err != nil {
		return err
	}

	// Report final status
	printJobStatusLineWithContext(ctx, database, finalJob)

	// Exit with appropriate code based on job result
	if finalJob.ExitCode != nil && *finalJob.ExitCode == 0 {
		exitCLI(ExitSuccess)
	}
	if finalJob.Status == db.StatusCompleted {
		exitCLI(ExitSuccess)
	}
	exitCLI(ExitFailed)
	return nil // unreachable
}

// followQueuedJob follows a queued job's logs, waiting for the job to start first.
// It handles host offline scenarios by polling until connected.
// ctx is the owning CLI request context, observed by the status-line reads.
func followQueuedJob(ctx context.Context, database *sql.DB, jobID int64, host string, deferred bool) error {
	tracker := newHostConnectionTracker()

	if deferred {
		fmt.Printf("Job saved locally. Waiting for %s to come online...\n", host)
	}

	// Wait until job is running (or terminal)
	job, err := waitUntilJobRunning(ctx, database, jobID, tracker)
	if err != nil {
		return err
	}

	// Check if already terminal
	if isWaitTerminalStatus(job.Status) {
		fmt.Printf("Job #%d already completed with status: %s\n", jobID, job.Status)
		if job.ExitCode != nil {
			fmt.Printf("Exit code: %d\n", *job.ExitCode)
		}
		return nil
	}

	// Get log file path
	logFile := session.SimpleLogFile(job.ID)

	// Stream logs
	fmt.Printf("\nFollowing log output until job completes (Ctrl+C to stop)...\n\n")
	script := fmt.Sprintf("while [ ! -f %s ]; do sleep 1; done; tail -n 50 -F %s",
		shellQuote(logFile), shellQuote(logFile))
	remoteCmd := fmt.Sprintf("sh -c %s", shellQuote(script))
	sshCmd := ssh.Command(host, remoteCmd)
	sshCmd.Stdout = os.Stdout
	sshCmd.Stderr = os.Stderr
	return streamCommandUntilJobDone(database, jobID, sshCmd)
}

// waitUntilJobRunning polls until the job reaches running or terminal state.
func waitUntilJobRunning(ctx context.Context, database *sql.DB, jobID int64, tracker *hostConnectionTracker) (*db.Job, error) {
	ticker := time.NewTicker(3 * time.Second)
	defer ticker.Stop()

	lastStatus := ""

	for {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return nil, err
		}
		if job == nil {
			return nil, fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
		}

		// Report status changes
		if job.Status != lastStatus {
			printJobStatusLineWithContext(ctx, database, job)
			lastStatus = job.Status
		}

		// Terminal states - done
		if isWaitTerminalStatus(job.Status) {
			return job, nil
		}

		// Running - ready for streaming
		if job.Status == db.StatusRunning {
			return job, nil
		}

		// Try to sync to refresh status
		if shouldAttemptSync(job.Status) {
			if _, syncErr := ops.SyncJob(database, job, ops.DefaultSyncOptions()); syncErr != nil {
				if ssh.IsConnectionError(syncErr.Error()) {
					if tracker != nil {
						tracker.MarkDown(job.Host)
					}
				} else {
					return nil, syncErr
				}
			} else {
				if tracker != nil {
					tracker.MarkUp(job.Host, true)
				}
				// Re-fetch after sync
				job, err = db.GetJobByID(database, jobID)
				if err != nil {
					return nil, err
				}
				if job != nil {
					if isWaitTerminalStatus(job.Status) || job.Status == db.StatusRunning {
						return job, nil
					}
				}
			}
		}

		<-ticker.C
	}
}
