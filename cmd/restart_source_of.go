package cmd

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/logcache"
	"github.com/osteele/weft/internal/oplog"
	"github.com/osteele/weft/internal/placement"
	"github.com/spf13/cobra"
)

// `weft job restart JOB --source-of DONOR [--source-attempt RUN]` retries the
// borrower under its own logical job ID with the complete immutable source
// closure recorded for the donor job's physical attempt. The selection and
// verification machinery is the one `weft run --source-of` uses
// (resolveRecordedSourceClosure + materialize/admit): the donor's exact pin,
// every sibling root archive, and its blobs are verified against R2 before
// anything is written, and nothing is captured from any working tree.
//
// Unlike `run --source-of` (which creates a new logical job), this route
// queues a new physical attempt of the SAME job: the borrower keeps its
// command, project, environment, constraints, tags, and full attempt history;
// prior attempts keep their own recorded source provenance; the new attempt's
// source descriptor carries the donor identity via the shared reused_from
// provenance field and starts unverified for execution. Spend, time, and
// attempt limits stay cumulative under the same ID: prior attempts are never
// superseded and no retry budget is reset.
//
// See specs/source-data-sync.allium ReuseSubmittedSourceClosure and
// specs/job-lifecycle.allium UserRequeuesJob.

var (
	restartSourceOfRaw      string
	restartSourceOf         int64
	restartSourceAttemptRaw string
	restartSourceAttempt    int
)

func addRestartSourceOfFlags(command *cobra.Command) {
	command.Flags().StringVar(&restartSourceOfRaw, "source-of", "", "Retry this same job with the complete immutable source closure recorded for another job attempt (same logical job ID; cumulative caps and attempt history are kept, no retry budget reset)")
	command.Flags().StringVar(&restartSourceAttemptRaw, "source-attempt", "", "With --source-of, adopt exactly this donor attempt's recorded closure (default 0: latest)")
}

// parseRestartSourceOfFlags validates the --source-attempt selector after
// --source-of has been parsed as a job ID, mirroring `weft run --source-of`:
// a selector is meaningless without a donor job, and attempt numbers are
// positive; 0 keeps the latest-attempt convention shared with `weft source`.
func parseRestartSourceOfFlags() error {
	id, err := parseOptionalJobIDFlag("source-of", restartSourceOfRaw)
	if err != nil {
		return err
	}
	restartSourceOf = id
	restartSourceAttempt = 0
	raw := strings.TrimSpace(restartSourceAttemptRaw)
	if raw == "" {
		return nil
	}
	if restartSourceOf <= 0 {
		return usageErrorf("--source-attempt requires --source-of")
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return usageErrorf("invalid --source-attempt %q: expected an attempt number (0 selects the latest)", raw)
	}
	if n < 0 {
		return usageErrorf("--source-attempt must be >= 0 (0 selects the latest attempt), got %d", n)
	}
	restartSourceAttempt = n
	return nil
}

// runRestartSourceOfRoute is the entry point when --source-of selects this
// route. Every incompatible flag combination is refused rather than silently
// combined; the route runs hub-local because donor selection is a hub job
// lookup.
func runRestartSourceOfRoute(args []string, overrides restartOverrides, spendCeilingCents *int) error {
	if activeEdgeSubmit != nil {
		return fmt.Errorf("--source-of requires a hub job and source-closure lookup and is not served by the edge path in this phase")
	}
	if overrides.RefreshSource {
		return usageErrorf("--refresh-source cannot be combined with --source-of: the retry adopts the donor's recorded closure and never captures the current tree")
	}
	if restartUnplaced {
		return usageErrorf("cannot combine --source-of with --unplaced; name the one job to retry")
	}
	if spendCeilingCents != nil {
		return usageErrorf("a spend-ceiling override cannot be combined with --source-of; the borrower's own cumulative caps apply unchanged")
	}
	if len(args) == 0 {
		return usageErrorf("--source-of requires the job ID to retry")
	}
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	return restartJobFromSourceOf(database, args, restartSourceOf, restartSourceAttempt, overrides)
}

func restartJobFromSourceOf(database *sql.DB, args []string, donorID int64, donorAttempt int, overrides restartOverrides) error {
	borrowers, err := ParseJobIDs(args)
	if err != nil {
		return err
	}
	if len(borrowers) != 1 {
		return usageErrorf("--source-of retries exactly one job; pass the borrower job ID")
	}
	borrowerID := borrowers[0]
	oplog.Log(oplog.OpCLICommand, oplog.WithDetail("restart --source-of"), oplog.WithJobID(borrowerID))
	if borrowerID == donorID {
		return fmt.Errorf("--source-of names the job being retried; `weft restart %s` already retries it with its own recorded source", ids.FormatJobID(borrowerID))
	}
	// One consistent observation of the borrower: its job row, every
	// non-abandoned physical attempt, and the compare-and-set custody
	// baseline, read inside a single transaction. Every refusal, eligibility
	// decision, admission input, and target resolution below replays exactly
	// this snapshot, and the commit refuses unless the state still matches it
	// field for field.
	borrower, err := db.ObserveRetrySourceBorrower(database, borrowerID)
	if err != nil {
		return err
	}
	job, expected := borrower.Job, borrower.Custody
	if job.Backend == db.BackendSkyPilot {
		return fmt.Errorf("SkyPilot job %s cannot be restarted by Weft; submit a new external job instead", ids.FormatJobID(borrowerID))
	}
	if job.Backend == db.BackendSlurm {
		return fmt.Errorf("Slurm cannot execute a retained immutable closure; a --source-of retry adopts the donor's closure and has no live-tree fallback")
	}
	if job.Command == "" {
		return fmt.Errorf("job missing command")
	}
	if err := borrower.ValidateDonorSourceRetryEligibility(); err != nil {
		return err
	}
	// Retry target resolution follows the shared restart precedence (stored
	// placement host, inventory host, live launch, otherwise unplaced); a
	// draft never retains a launch — only a genuine inventory pin.
	retryHost, retryLaunchID := resolveDonorSourceRetryTarget(borrower, overrides)

	// Select and verify the exact donor physical attempt's complete immutable
	// closure outside any transaction. A missing, failed, incomplete,
	// hash-mismatched or unknown lookup is an error; there is no fallback to
	// the current checkout, a newer donor attempt, or a source refresh.
	reuse, err := resolveRecordedSourceClosure(database, donorID, donorAttempt)
	if err != nil {
		return err
	}
	defer reuse.cleanup()
	sourceView, err := reuse.materialize(context.Background(), job.Command)
	if err != nil {
		return err
	}
	// admit re-checks the closure against the borrower's own command and
	// declared local inputs inside the verified materialization: the command's
	// source roots must be roots the closure carries, and declared local
	// inputs must already be inside it. It returns the source descriptor to
	// persist: an independent copy of the selected closure with execution
	// evidence cleared and the donor origin recorded.
	sourceMeta, err := reuse.admit(os.Stderr, job.Inputs, job.Command)
	if err != nil {
		return err
	}
	if err := validateDonorSourceRetryHost(retryHost, job, sourceView.ProjectDir); err != nil {
		return err
	}

	// One transaction: compare-and-set the complete observed custody, enforce
	// the borrower's cumulative rental cap, apply explicit retry resource
	// flags, create the new attempt WITHOUT resetting the retry budget, and
	// write the verified donor descriptor onto that attempt. Any refusal
	// leaves no half-updated attempt or source.
	var updates []string
	var attemptNumber int64
	if err := withRestartTx(database, func(tx *sql.Tx) error {
		if err := db.CheckRetrySourceCustodyTx(tx, expected); err != nil {
			return err
		}
		if err := db.CheckCumulativeRentalBudgetTx(tx, borrowerID, expected.RentalBudgetID); err != nil {
			return err
		}
		applied, applyErr := applyRestartOverrides(tx, job, overrides)
		if applyErr != nil {
			return applyErr
		}
		updates = applied
		if err := validateDonorSourceRetryHost(retryHost, job, sourceView.ProjectDir); err != nil {
			return err
		}
		// Normal restart semantics: the internal processed marker is
		// bookkeeping, not a user tag, and a fresh attempt clears it.
		if job.HasTag(db.ProcessedTag) {
			if err := removeJobTagFromLoaded(tx, job, db.ProcessedTag); err != nil {
				return fmt.Errorf("remove processed tag: %w", err)
			}
		}
		attemptID, number, err := db.CreateRetryAttemptNoBudgetResetTx(tx, borrowerID, retryHost, retryLaunchID)
		if err != nil {
			return err
		}
		// The borrower's submission facts travel to the new attempt (with
		// execution evidence cleared); the source is the verified donor
		// descriptor, never a donor execution setting. The publication
		// admission evidence is the EXACT SELECTED donor attempt's recorded
		// custody — it adopted the donor's immutable bytes, so it travels
		// with them. A legacy donor without recorded evidence stays nil:
		// unknown provenance is never invented for the borrowed closure.
		meta := persistentAttemptMetadata(job.Metadata)
		if meta == nil {
			meta = &db.JobMetadata{}
		}
		meta.Source = sourceMeta
		meta.Publication = reuse.publication
		if err := db.SetJobAttemptMetadata(tx, borrowerID, attemptID, meta); err != nil {
			return fmt.Errorf("record donor source on attempt: %w", err)
		}
		attemptNumber = number
		return nil
	}); err != nil {
		return err
	}

	_ = logcache.Delete(borrowerID)
	fmt.Printf("Restarted job %s (same logical ID) with %s source\n", ids.FormatJobID(borrowerID), reuse.label)
	fmt.Printf("  Attempt #%d queued with the donor's immutable source closure; execution starts unverified\n", attemptNumber)
	fmt.Printf("  Command, project, environment, constraints, tags and attempt history retained; cumulative spend/time/attempt caps kept (retry budget not reset)\n")
	for _, update := range updates {
		fmt.Printf("  %s\n", update)
	}
	ensureDispatchAfterRestart(os.Stderr)
	return nil
}

// resolveDonorSourceRetryTarget picks where the new attempt queues. Terminal
// borrowers use the shared restart precedence (resolveRetryTarget: stored
// placement host, inventory host, live launch, otherwise unplaced). A draft is
// queued into the placement pool, keeping only an attempt's actual inventory
// pin: a host is retained only when the attempt row carries it with no launch
// assignment and the shared target rules classify it as an inventory host
// (IsLaunchHost) — never a legacy synthetic rental alias, which is rental
// custody, not an inventory pin.
func resolveDonorSourceRetryTarget(borrower *db.RetrySourceBorrower, overrides restartOverrides) (string, *int64) {
	job, attempts := prospectiveRetryJob(borrower.Job, overrides), borrower.Attempts
	if job.EffectiveStatus() == db.StatusDraft {
		for _, attempt := range attempts {
			host := strings.TrimSpace(attempt.Host)
			if host == "" || db.IsLaunchHost(host) {
				continue
			}
			if attempt.LaunchID != nil && *attempt.LaunchID > 0 {
				continue
			}
			return host, nil
		}
		if job.HasInventoryHost() {
			return job.Host, nil
		}
		return "", nil
	}
	if host := strings.TrimSpace(borrower.Custody.PlacementHost); host != "" && !db.IsLaunchHost(host) {
		return host, nil
	}
	if job.HasInventoryHost() {
		return job.Host, nil
	}
	if db.IsRentalTargetIncompatibleFailureReason(job.FailureReason) {
		return "", nil
	}
	launch := borrower.Launch
	if launch == nil || !db.IsLiveLaunchStatus(launch.Status) {
		return "", nil
	}
	if platform := job.RequestedPlatform(); platform != "" {
		if verdict := placement.EvaluateEligibility(placement.Constraints{Platform: platform}, campaign.TargetSpecFromCloudInstance(*launch)); !verdict.Eligible {
			return "", nil
		}
	}
	launchID := launch.ID
	return "", &launchID
}

func validateDonorSourceRetryHost(host string, job *db.Job, sourceDir string) error {
	if strings.TrimSpace(host) == "" || db.IsLaunchHost(host) {
		return nil
	}
	source := placement.ConstraintSourceFromJob(job)
	source.LocalDir = sourceDir
	source.RequiresPinnedSource = true
	resolved, err := placement.ResolveConstraints(source)
	if err != nil {
		return fmt.Errorf("resolve donor-source constraints: %w", err)
	}
	return validatePinnedHostQueueGate(host, resolved.Constraints)
}
