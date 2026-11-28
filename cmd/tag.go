package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"strings"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/localmutate"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/ops"
	"github.com/spf13/cobra"
)

var tagCmd = &cobra.Command{
	Use:   "tag",
	Short: "Manage job tags",
	Long: `Manage job tags stored in the local database.

Tags are free-form labels that help group jobs and track processing state.
Most tags are user-defined, but the following have special meaning to the
scheduler and runner:
  processed         Marks a job as processed; filtered by --processed /
                    --unprocessed on 'weft jobs list'. Set with
                    'weft mark-processed'.
  benchmark-isolation
                    Treat the job as a benchmark: requires an idle host,
                    enables strict GPU isolation, optional GPU warmup, and
                    blocks combination with 'interruptible'.
  exclusive         Requires the host to be idle while the job runs (like
                    'benchmark-isolation', without the timing-protection requirements).
  cpu-intensive     CPU-heavy job. Skips the queue-contention penalty in
                    run-time estimation and adds a placement bonus
                    proportional to the host's free CPU capacity (cores ×
                    cpu_factor × idle fraction).
  rental            Bind the job to a cloud rental instance (alias: 'cloud').
  inventory         Bind the job to an on-prem inventory host (alias:
                    'on-prem').
  interruptible     Job is preemptible / safe to run on spot instances
                    (alias: 'preemptible').
  provider:<name>   Pin to a specific cloud provider, e.g. 'provider:vastai'
                    or 'provider:runpod'.

  hedge-safe       Explicitly allows duplicate execution in a hedged rental.
                    Add only when repeating the job's side effects is safe.

Legacy aliases ('cloud', 'on-prem', 'preemptible', 'compute-intensive') are
accepted on input and canonicalized to the names above.

Changing a scheduling tag on a job that remains queued on an inventory host
also publishes an exact-attempt queue update. The tag and update intent are
saved atomically. Publication requires a fresh queue-protocol-3 receiver;
unreachable or incompatible hosts leave the intent pending for host sync.
Publication does not confirm runner application. Repeating the tag command
republishes its current value. Ordinary labels never contact the host; tags
on running and finished jobs change only locally.`,
}

var tagAddCmd = &cobra.Command{
	Use:   "add <job-id>... <tag>",
	Short: "Add a tag to a job",
	Args:  usageArgs(cobra.MinimumNArgs(2)),
	RunE:  runTagAdd,
}

var tagRemoveCmd = &cobra.Command{
	Use:     "rm <job-id>... <tag>",
	Aliases: []string{"remove", "delete"},
	Short:   "Remove a tag from a job",
	Args:    usageArgs(cobra.MinimumNArgs(2)),
	RunE:    runTagRemove,
}

func init() {
	rootCmd.AddCommand(tagCmd)
	tagCmd.AddCommand(tagAddCmd)
	tagCmd.AddCommand(tagRemoveCmd)
}

var setJobTagMutationFunc = localmutate.SetJobTag

func runTagAdd(cmd *cobra.Command, args []string) error {
	jobIDs, err := ParseJobIDsForJobCommand(args[:len(args)-1])
	if err != nil {
		return err
	}
	tag := args[len(args)-1]
	displayTag := db.CanonicalizeTag(tag)

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	var errorsList []string
	for _, jobID := range jobIDs {
		oplog.Log(oplog.OpCLICommand, oplog.WithDetailf("tag add %s", displayTag), oplog.WithJobID(jobID))
		if err := setJobTagSingleWriter(database, jobID, tag, true); err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
			continue
		}
		fmt.Printf("Added tag %q to job %s\n", displayTag, ids.FormatJobID(jobID))
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: reload: %v", ids.FormatJobID(jobID), err))
			continue
		}
		if job != nil && job.HasTagHostConflict() {
			oldHost := job.Host
			if result, err := ops.UnplaceQueuedJob(database, job, ops.DefaultOptions()); err != nil {
				errorsList = append(errorsList, fmt.Sprintf("job %s: unplace: %v", ids.FormatJobID(jobID), err))
			} else if result.Success {
				fmt.Printf("  Unplaced job %s from %s (rental tag conflicts with inventory host)\n", ids.FormatJobID(jobID), oldHost)
			}
			continue
		}
		if err := propagateQueuedTagChange(database, job, tag); err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
		}
	}

	if len(errorsList) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errorsList, "; "))
	}
	return nil
}

func runTagRemove(cmd *cobra.Command, args []string) error {
	jobIDs, err := ParseJobIDsForJobCommand(args[:len(args)-1])
	if err != nil {
		return err
	}
	tag := args[len(args)-1]
	displayTag := db.CanonicalizeTag(tag)

	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	var errorsList []string
	for _, jobID := range jobIDs {
		oplog.Log(oplog.OpCLICommand, oplog.WithDetailf("tag remove %s", displayTag), oplog.WithJobID(jobID))
		if err := setJobTagSingleWriter(database, jobID, tag, false); err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
			continue
		}
		fmt.Printf("Removed tag %q from job %s\n", displayTag, ids.FormatJobID(jobID))
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: reload: %v", ids.FormatJobID(jobID), err))
			continue
		}
		if err := propagateQueuedTagChange(database, job, tag); err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
		}
	}

	if len(errorsList) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errorsList, "; "))
	}
	return nil
}

func setJobTagSingleWriter(database *sql.DB, jobID int64, tag string, present bool) error {
	return setJobTagMutationFunc(context.Background(), database, jobID, tag, present)
}

// propagateQueuedTagChange brings the runner's copy of a queued inventory
// job's descriptor in line with its stored tags after execution-affecting
// tags change. The runner admits work from the descriptor on the host, so a tag
// that is only stored locally does not change admission. The rebuild goes
// through the same pending queue update that edits use: the operation is
// recorded before the host is contacted, an unreachable host leaves it for
// host sync, and the descriptor is rebuilt from the job's current row (tags,
// latest attempt run ID, pinned source and payloads), so no attempt is
// created and no source is synced.
//
// Display-only tags such as 'processed' never reach the host. Running,
// terminal and unplaced jobs have no queued descriptor to rewrite. The
// update also runs when the tag was already in the requested state, so
// repeating the command repairs a descriptor left stale by an earlier
// local-only change.
func propagateQueuedTagChange(database *sql.DB, job *db.Job, tag string) error {
	if job == nil || !db.IsExecutionAffectingTag(tag) {
		return nil
	}
	if job.EffectiveStatus() != db.StatusQueued || !job.HasInventoryHost() || !job.UsesQueueRunner() {
		return nil
	}
	result, err := ops.RequestQueueUpdate(database, job, ops.DefaultOptions())
	if err != nil {
		return fmt.Errorf("tag saved locally; its exact-attempt queue update remains pending and application is not confirmed: %w", err)
	}
	if result.Deferred {
		if result.Message != "" {
			fmt.Printf("  %s\n", result.Message)
		} else {
			fmt.Printf("  Queue update pending; application is not confirmed on %s.\n", job.TargetDisplay())
		}
		return nil
	}
	fmt.Printf("  Sent updated tags to the queued job on %s\n", job.Host)
	return nil
}
