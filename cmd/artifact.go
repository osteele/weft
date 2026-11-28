package cmd

import (
	"bufio"
	"cmp"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/charmbracelet/x/term"
	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/r2resolve"
	"github.com/osteele/weft/internal/runner"
	"github.com/osteele/weft/internal/ssh"
	srcsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/workdir"
	"github.com/spf13/cobra"
)

var artifactCmd = &cobra.Command{
	Use:     "artifact",
	Aliases: []string{"artifacts"},
	Short:   "Manage job artifacts",
	Long: `Manage job artifacts produced by jobs.

Synchronization records attempt-bound remote locators and optionally caches
small files. Retrieve bodies from the local cache or their recorded remote copy.`,
	// Error on an unknown subcommand (e.g. `weft artifact lsst`) instead of
	// silently printing this command's help, which reads like success.
	RunE: runArtifactRoot,
}

// runArtifactRoot shows help for a bare `weft artifact` and rejects an unknown
// subcommand token with an actionable error and a suggestion.
func runArtifactRoot(cmd *cobra.Command, args []string) error {
	if len(args) == 0 {
		return cmd.Help()
	}
	return unknownSubcommandError(cmd, args[0])
}

// unknownSubcommandError builds a usage-style error naming the bad subcommand
// and, when cobra can find a near match, suggesting it.
func unknownSubcommandError(parent *cobra.Command, name string) error {
	msg := fmt.Sprintf("unknown subcommand %q for %q", name, parent.CommandPath())
	if suggestions := parent.SuggestionsFor(name); len(suggestions) > 0 {
		quoted := make([]string, len(suggestions))
		for i, s := range suggestions {
			quoted[i] = strconv.Quote(s)
		}
		msg += "; did you mean " + strings.Join(quoted, " or ") + "?"
	}
	return usageErrorf("%s", msg)
}

var artifactSyncCmd = &cobra.Command{
	Use:   "sync [job-id]...",
	Short: "Register remote artifacts and optionally cache small files",
	Args:  usageArgs(cobra.MinimumNArgs(0)),
	RunE:  runArtifactSync,
}

var artifactListCmd = &cobra.Command{
	Use:     "list <job-id>...",
	Aliases: []string{"ls"},
	Short:   "List artifacts for a job",
	Args:    usageArgs(cobra.MinimumNArgs(1)),
	RunE:    runArtifactList,
}

var artifactGetCmd = &cobra.Command{
	Use:   "get <job-id>... <name-or-path>",
	Short: "Retrieve an artifact or output file",
	Long: `Retrieve an artifact or output file from the local cache or cloud storage.

Use --all to download all artifacts for a job.
Use --tag with --latest to resolve the job ID from tags.
Use --attempt N to retrieve exactly one recorded attempt's bytes; the
selection is a strict fence and never falls back to another attempt.`,
	Args: usageArgs(func(cmd *cobra.Command, args []string) error {
		if artifactAll {
			if len(artifactTag) > 0 {
				if !artifactLatest {
					return usageErrorf("use --latest when resolving by tag")
				}
				return cobra.ExactArgs(0)(cmd, args)
			}
			return cobra.MinimumNArgs(1)(cmd, args)
		}
		if len(artifactTag) > 0 {
			if !artifactLatest {
				return usageErrorf("use --latest when resolving by tag")
			}
			if len(args) != 1 {
				return usageErrorf("expected 1 arg (<name-or-path>) when using --tag")
			}
			return nil
		}
		return cobra.MinimumNArgs(2)(cmd, args)
	}),
	RunE: runArtifactGet,
}

var artifactAddCmd = &cobra.Command{
	Use:   "add <job-id> <path>",
	Short: "Add an artifact entry to the remote manifest",
	Args:  usageArgs(cobra.ExactArgs(2)),
	RunE:  runArtifactAdd,
}

var artifactPruneCmd = &cobra.Command{
	Use:     "prune",
	Aliases: []string{"prune-local"},
	Short:   "Delete local files that are restorable via weft commands",
	Long: `Delete local files that can be restored via weft artifact/sync workflows.

By default this command runs in dry-run mode and only prints what would be
deleted. Pass --apply to actually delete files, or --local to target local
files (the only supported mode today).`,
	Args: usageArgs(cobra.NoArgs),
	RunE: runArtifactPrune,
}

var artifactCatCmd = &cobra.Command{
	Use:   "cat <job-id> <name-or-path>",
	Short: "Write an artifact or output file to stdout",
	Long: `Write an artifact or output file from the local cache or cloud storage to stdout.

Use --tag with --latest to resolve the job ID from tags.
Use --attempt N to stream exactly one recorded attempt's bytes; the
selection is a strict fence and never falls back to another attempt.`,
	Args: usageArgs(func(cmd *cobra.Command, args []string) error {
		if len(artifactTag) > 0 {
			if !artifactLatest {
				return usageErrorf("use --latest when resolving by tag")
			}
			if len(args) != 1 {
				return usageErrorf("expected 1 arg (<name-or-path>) when using --tag")
			}
			return nil
		}
		return cobra.ExactArgs(2)(cmd, args)
	}),
	RunE: runArtifactCat,
}

var (
	artifactListSync bool
	artifactListJSON bool
	artifactOutput   string
	artifactName     string
	artifactOptional bool
	artifactTag      []string
	artifactLatest   bool
	artifactAll      bool
	artifactAttempt  int
	artifactTimeout  time.Duration
	artifactParallel int
	pruneLocal       bool
	pruneLocalApply  bool
	pruneLocalDryRun bool
	pruneLocalDir    string
	pruneOlderThan   string
	pruneSince       string
	pruneOutputs     bool
	pruneArtifacts   bool
	pruneRemoveEmpty bool
	pruneRecursive   string
)

const defaultArtifactTimeout = 2 * time.Minute

var openArtifactListDatabase = db.OpenForReading

func init() {
	rootCmd.AddCommand(artifactCmd)
	artifactCmd.AddCommand(artifactSyncCmd)
	artifactCmd.AddCommand(artifactListCmd)
	artifactCmd.AddCommand(artifactGetCmd)
	artifactCmd.AddCommand(artifactCatCmd)
	artifactCmd.AddCommand(artifactAddCmd)
	artifactCmd.AddCommand(artifactPruneCmd)

	addArtifactListFlags(artifactListCmd)
	artifactGetCmd.Flags().StringVarP(&artifactOutput, "output", "o", "", "Output path (default: current directory, use '-' for stdout)")
	artifactGetCmd.Flags().BoolVar(&artifactAll, "all", false, "Download all artifacts for the job")
	artifactGetCmd.Flags().DurationVar(&artifactTimeout, "timeout", defaultArtifactTimeout, "Fail after this much idle time during cloud metadata, response headers, or download; 0 disables")
	artifactGetCmd.Flags().IntVar(&artifactParallel, "parallel", 8, "Maximum concurrent downloads for --all")
	artifactGetCmd.Flags().StringSliceVar(&artifactTag, "tag", nil, "Resolve job ID by tag (can be repeated)")
	artifactGetCmd.Flags().BoolVar(&artifactLatest, "latest", false, "Use the latest job when resolving by tag")
	artifactGetCmd.Flags().IntVar(&artifactAttempt, "attempt", 0, "Retrieve from a specific attempt number (default: latest; see `weft info --all-attempts`)")
	artifactAddCmd.Flags().StringVar(&artifactName, "name", "", "Optional artifact name")
	artifactAddCmd.Flags().BoolVar(&artifactOptional, "optional", false, "Declare the artifact optional: if the job ends without producing it, the job's artifacts are still complete")
	artifactCatCmd.Flags().StringSliceVar(&artifactTag, "tag", nil, "Resolve job ID by tag (can be repeated)")
	artifactCatCmd.Flags().BoolVar(&artifactLatest, "latest", false, "Use the latest job when resolving by tag")
	artifactCatCmd.Flags().IntVar(&artifactAttempt, "attempt", 0, "Retrieve from a specific attempt number (default: latest; see `weft info --all-attempts`)")
	artifactPruneCmd.Flags().BoolVar(&pruneLocal, "local", false, "Target local restorable files (required; only local pruning is supported today)")
	artifactPruneCmd.Flags().BoolVar(&pruneLocalApply, "apply", false, "Delete files (without this flag, only preview)")
	artifactPruneCmd.Flags().BoolVar(&pruneLocalDryRun, "dry-run", false, "Preview deletions without deleting files")
	artifactPruneCmd.Flags().StringVar(&pruneLocalDir, "dir", ".", "Directory scope (default: current directory)")
	artifactPruneCmd.Flags().StringVar(&pruneOlderThan, "older-than", "", "Delete only files older than this duration (e.g. 7d, 48h, or 7)")
	artifactPruneCmd.Flags().StringVar(&pruneSince, "since", "", "Delete only files modified since this time (YYYY-MM-DD, RFC3339, or duration like \"24h ago\")")
	artifactPruneCmd.Flags().BoolVar(&pruneOutputs, "include-outputs", true, "Consider convention output files (output/, outputs/)")
	artifactPruneCmd.Flags().BoolVar(&pruneArtifacts, "include-artifacts", true, "Consider artifact-backed file paths")
	artifactPruneCmd.Flags().BoolVar(&pruneRemoveEmpty, "remove-empty-dirs", false, "Remove empty directories after deleting files")
	artifactPruneCmd.Flags().StringVar(&pruneRecursive, "recursive", "auto", "Recurse into project subdirectories: auto (default; on when --dir isn't itself a project), on, off")
}

func addArtifactListFlags(cmd *cobra.Command) {
	cmd.Flags().BoolVar(&artifactListSync, "sync", false, "Sync artifacts from remote before listing")
	cmd.Flags().IntVar(&artifactAttempt, "attempt", 0, "List one recorded attempt (default: all attempts)")
	cmd.Flags().BoolVar(&artifactListJSON, "json", false, "Emit exact-attempt artifact identities as JSON (requires --attempt)")
}

// syncDestinationNote reports actual cache captures separately from registered
// metadata. Metadata-only sync does not claim a local body or destination.
func syncDestinationNote(jobID int64, cached int) string {
	if cached == 0 {
		return "; cached 0 files"
	}
	dir, err := artifacts.LocalJobDir(jobID)
	if err != nil {
		return fmt.Sprintf("; cached %d files", cached)
	}
	return fmt.Sprintf("; cached %d files in %s", cached, workdir.ToTildeRelative(dir))
}

func runArtifactSync(cmd *cobra.Command, args []string) error {
	database, err := db.Open()
	if err != nil {
		return err
	}
	defer database.Close()

	if len(args) == 0 {
		return runArtifactSyncOutstanding(cmd, database)
	}

	jobIDs, err := ParseJobIDs(args)
	if err != nil {
		return err
	}

	// Build R2 client once for cloud job artifact sync (best-effort, nil if unconfigured)
	var r2Client *r2.Client
	if cfg, err := config.Load(); err == nil {
		r2Client, _ = buildR2Client(cfg)
	}

	var errorsList []string
	for _, jobID := range jobIDs {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: get job: %v", ids.FormatJobID(jobID), err))
			continue
		}
		if job == nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s not found", ids.FormatJobID(jobID)))
			continue
		}
		if job.Backend == db.BackendSkyPilot {
			errorsList = append(errorsList, fmt.Sprintf("job %s is managed by SkyPilot; use executor-managed storage instead of Weft artifact sync", ids.FormatJobID(jobID)))
			continue
		}
		if job.IsLaunchJob() {
			result, syncErr := syncCloudJobArtifactsFunc(database, r2Client, job)
			if syncErr != nil && result.Added > 0 {
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s: partially registered %d artifacts from R2%s (skipped %d)\n", ids.FormatJobID(jobID), result.Added, syncDestinationNote(jobID, result.Downloaded), result.Skipped)
			}
			if syncErr != nil {
				if errors.Is(syncErr, artifacts.ErrManifestMissing) {
					// No manifest in R2; try convention-based output sync
					outResult, outErr := syncJobOutputsFunc(database, job)
					if outErr == nil {
						fmt.Fprintf(cmd.OutOrStdout(), "Job %s: registered %d convention-based outputs%s\n", ids.FormatJobID(jobID), outResult.Added, syncDestinationNote(jobID, outResult.Downloaded))
						continue
					}
					if outResult.Downloaded > 0 {
						fmt.Fprintf(cmd.OutOrStdout(), "Job %s: partially downloaded %d cloud outputs (%d registered, %d bytes)\n", ids.FormatJobID(jobID), outResult.Downloaded, outResult.Added, outResult.DownloadedBytes)
					}
					// A missing manifest is expected for jobs without
					// --produces declarations.
					errorsList = append(errorsList, fmt.Sprintf("job %s: convention-based output sync failed: %v", ids.FormatJobID(jobID), outErr))
					continue
				}
				errorsList = append(errorsList, fmt.Sprintf("job %s: sync cloud artifacts: %v", ids.FormatJobID(jobID), syncErr))
				continue
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Job %s: registered %d artifacts from R2%s (skipped %d)\n", ids.FormatJobID(jobID), result.Added, syncDestinationNote(jobID, result.Downloaded), result.Skipped)
			continue
		}
		if jobUsesAttemptScopedSource(job) && r2Client != nil {
			result, syncErr := syncCloudJobArtifactsFunc(database, r2Client, job)
			if syncErr == nil {
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s: registered %d artifacts from R2%s (skipped %d)\n", ids.FormatJobID(jobID), result.Added, syncDestinationNote(jobID, result.Downloaded), result.Skipped)
				continue
			}
			if errors.Is(syncErr, errCloudArtifactSyncIncomplete) {
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s: partially registered %d artifacts from R2%s (skipped %d)\n", ids.FormatJobID(jobID), result.Added, syncDestinationNote(jobID, result.Downloaded), result.Skipped)
				errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), syncErr))
				continue
			}
			if !errors.Is(syncErr, artifacts.ErrManifestMissing) {
				syncOutputWarnf("warning: job %s: R2 artifact sync failed (%v); trying the host runtime directory\n",
					ids.FormatJobID(job.ID), syncErr)
			}
		}
		artifactJob, ok := hostArtifactJob(job)
		if !ok {
			outResult, syncErr := syncJobOutputsFunc(database, job)
			if syncErr != nil && outResult.Downloaded > 0 {
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s: partially downloaded %d cloud outputs (%d registered, %d bytes)\n", ids.FormatJobID(jobID), outResult.Downloaded, outResult.Added, outResult.DownloadedBytes)
			}
			if syncErr == nil {
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s: registered %d convention-based outputs%s\n", ids.FormatJobID(jobID), outResult.Added, syncDestinationNote(jobID, outResult.Downloaded))
				continue
			}
			errorsList = append(errorsList, fmt.Sprintf("job %s: convention-based output sync failed: %v", ids.FormatJobID(jobID), syncErr))
			continue
		}
		result, err := syncLocalJobArtifacts(database, artifactJob, NormalSyncTimeout)
		enforceArtifactCacheAfterSync(database, result)
		if err != nil {
			if errors.Is(err, artifacts.ErrManifestMissing) {
				// Try convention-based output sync instead
				outResult, syncErr := syncJobOutputsFunc(database, job)
				if syncErr != nil && outResult.Downloaded > 0 {
					fmt.Fprintf(cmd.OutOrStdout(), "Job %s: partially downloaded %d cloud outputs (%d registered, %d bytes)\n", ids.FormatJobID(jobID), outResult.Downloaded, outResult.Added, outResult.DownloadedBytes)
				}
				if syncErr == nil {
					fmt.Fprintf(cmd.OutOrStdout(), "Job %s: registered %d convention-based outputs%s\n", ids.FormatJobID(jobID), outResult.Added, syncDestinationNote(jobID, outResult.Downloaded))
					continue
				}
				// Surface the actual fallback failure rather than the misleading
				// "manifest not found": the manifest is expected to be absent for
				// on-prem jobs, so the fallback error is the informative one.
				errorsList = append(errorsList, fmt.Sprintf("job %s: convention-based output sync failed: %v", ids.FormatJobID(jobID), syncErr))
				continue
			}
			if !errors.Is(err, artifacts.ErrCustodyUnavailable) && hasFilesystemOutputDeclarations(job) {
				outResult, syncErr := syncJobOutputsFunc(database, job)
				if syncErr == nil && outResult.Added > 0 {
					fmt.Fprintf(cmd.OutOrStdout(), "Job %s: registered %d declared outputs%s\n", ids.FormatJobID(jobID), outResult.Added, syncDestinationNote(jobID, outResult.Downloaded))
					continue
				}
				if syncErr != nil {
					if outResult.Downloaded > 0 {
						fmt.Fprintf(cmd.OutOrStdout(), "Job %s: partially downloaded %d cloud outputs (%d registered, %d bytes)\n", ids.FormatJobID(jobID), outResult.Downloaded, outResult.Added, outResult.DownloadedBytes)
					}
					errorsList = append(errorsList, fmt.Sprintf("job %s: output sync failed: %v", ids.FormatJobID(jobID), errors.Join(err, syncErr)))
					continue
				}
			}
			if ssh.IsConnectionError(err.Error()) {
				errorsList = append(errorsList, fmt.Sprintf("host %s unreachable while syncing artifacts for job %s", job.Host, ids.FormatJobID(jobID)))
				continue
			}
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
			continue
		}
		if len(jobIDs) > 1 {
			fmt.Fprintf(cmd.OutOrStdout(), "Job %s: registered %d artifacts%s (skipped %d)\n", ids.FormatJobID(jobID), result.Added, syncDestinationNote(jobID, result.Downloaded), result.Skipped)
		} else {
			fmt.Fprintf(cmd.OutOrStdout(), "Registered %d artifacts%s (skipped %d)\n", result.Added, syncDestinationNote(jobID, result.Downloaded), result.Skipped)
		}
	}

	if len(errorsList) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errorsList, "; "))
	}
	return nil
}

func runArtifactSyncOutstanding(cmd *cobra.Command, database *sql.DB) error {
	jobs, err := db.ListJobs(database, "", "", 0, nil, "")
	if err != nil {
		return err
	}

	// Build R2 client once for cloud job artifact sync
	var r2Client *r2.Client
	if cfg, err := config.Load(); err == nil {
		r2Client, _ = buildR2Client(cfg)
	}

	var totalAdded int
	var totalSkipped int
	var syncedJobs int

	for _, job := range jobs {
		if job.Backend == db.BackendSkyPilot {
			continue
		}
		if job.IsLaunchJob() {
			cloudResult, syncErr := syncCloudJobArtifacts(database, r2Client, job)
			if syncErr != nil && !errors.Is(syncErr, artifacts.ErrManifestMissing) {
				fmt.Fprintf(os.Stderr, "Warning: failed to sync cloud artifacts for job %s: %v\n", ids.FormatJobID(job.ID), syncErr)
			}
			if cloudResult.Added > 0 {
				syncedJobs++
				totalAdded += cloudResult.Added
				totalSkipped += cloudResult.Skipped
			}
			continue
		}
		if jobUsesAttemptScopedSource(job) && r2Client != nil {
			cloudResult, syncErr := syncCloudJobArtifacts(database, r2Client, job)
			if syncErr == nil || errors.Is(syncErr, errCloudArtifactSyncIncomplete) {
				if syncErr != nil {
					fmt.Fprintf(os.Stderr, "Warning: failed to sync R2 artifacts for job %s: %v\n", ids.FormatJobID(job.ID), syncErr)
				}
				if cloudResult.Added > 0 {
					syncedJobs++
					totalAdded += cloudResult.Added
					totalSkipped += cloudResult.Skipped
				}
				continue
			}
			if !errors.Is(syncErr, artifacts.ErrManifestMissing) {
				fmt.Fprintf(os.Stderr, "Warning: failed to sync R2 artifacts for job %s: %v\n", ids.FormatJobID(job.ID), syncErr)
			}
		}
		artifactJob, ok := hostArtifactJob(job)
		if !ok {
			continue
		}
		result, err := syncOutstandingJobArtifacts(database, artifactJob, NormalSyncTimeout)
		enforceArtifactCacheAfterSync(database, result)
		if err != nil {
			if errors.Is(err, artifacts.ErrManifestMissing) {
				continue
			}
			if ssh.IsConnectionError(err.Error()) {
				fmt.Fprintf(os.Stderr, "Warning: host %s unreachable while syncing artifacts for job %s\n", job.Host, ids.FormatJobID(job.ID))
				continue
			}
			fmt.Fprintf(os.Stderr, "Warning: failed to sync artifacts for job %s: %v\n", ids.FormatJobID(job.ID), err)
			continue
		}
		if result.Added == 0 && result.Skipped == 0 {
			continue
		}
		syncedJobs++
		totalAdded += result.Added
		totalSkipped += result.Skipped
	}

	if totalAdded == 0 {
		fmt.Fprintln(cmd.OutOrStdout(), "No outstanding artifacts.")
		return nil
	}

	fmt.Fprintf(cmd.OutOrStdout(), "Registered %d artifacts across %d job(s) (skipped %d)\n", totalAdded, syncedJobs, totalSkipped)
	return nil
}

func runArtifactList(cmd *cobra.Command, args []string) error {
	if artifactAttempt < 0 {
		return usageErrorf("--attempt must be an attempt number (0 selects all attempts)")
	}
	if artifactAttempt > 0 && artifactListSync {
		return usageErrorf("--sync cannot be combined with --attempt; exact-attempt listing is read-only")
	}
	if artifactListJSON && artifactAttempt == 0 {
		return usageErrorf("--json requires --attempt")
	}
	jobIDs, err := ParseJobIDs(args)
	if err != nil {
		return err
	}
	database, err := openArtifactListDatabase()
	if err != nil {
		return err
	}
	defer database.Close()

	// Build R2 client once for --sync (best-effort, nil if unconfigured);
	// the resolver uses the same buildArtifactR2Client seam as get/cat.
	var r2Client *r2.Client
	if cfg, err := config.Load(); err == nil {
		r2Client, _ = buildR2Client(cfg)
	}
	store := buildArtifactR2Client()

	var errorsList []string
	for i, jobID := range jobIDs {
		if len(jobIDs) > 1 && !artifactListJSON {
			if i > 0 {
				fmt.Fprintln(cmd.OutOrStdout())
			}
			fmt.Fprintf(cmd.OutOrStdout(), "Job %s:\n", ids.FormatJobID(jobID))
		}

		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: get job: %v", ids.FormatJobID(jobID), err))
			continue
		}
		if job == nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s not found", ids.FormatJobID(jobID)))
			continue
		}
		if artifactAttempt > 0 {
			listing, listErr := listAttemptArtifacts(database, store, jobID, artifactAttempt)
			if artifactListJSON {
				if err := json.NewEncoder(cmd.OutOrStdout()).Encode(listing); err != nil {
					return fmt.Errorf("encode artifact list: %w", err)
				}
			} else {
				writeAttemptArtifactListing(cmd.OutOrStdout(), listing)
			}
			if listErr != nil {
				errorsList = append(errorsList, fmt.Sprintf("job %s attempt #%d: %v", ids.FormatJobID(jobID), artifactAttempt, listErr))
			}
			continue
		}

		// syncedThisRun records whether a host output sync actually completed
		// during this invocation (via --sync or the on-prem auto-sync below).
		// It gates the "no attributable outputs" conclusion: we only claim the
		// run window is empty when discovery actually ran.
		syncedThisRun := false
		if artifactListSync {
			if err := syncArtifactsForJob(database, job, r2Client, NormalSyncTimeout); err != nil {
				if db.IsDatabaseReadOnly(err) || db.IsDatabaseLocked(err) {
					fmt.Fprintf(cmd.ErrOrStderr(), "Warning: skipped artifact sync for job %s; database is not writable, showing cached artifacts\n", ids.FormatJobID(jobID))
				} else {
					errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
					continue
				}
			} else {
				syncedThisRun = true
			}
		}

		resolution, err := resolveJobArtifacts(database, store, job)
		if err != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), err))
			continue
		}

		if job.IsLaunchJob() {
			warnOnFailedCloudOutputUpload(cmd, job.ID)
		}
		if resolution.r2ListErr != nil {
			// The cloud listing failed: what we print may be missing cloud
			// artifacts. Warn so an incomplete list is never mistaken for the
			// full set.
			fmt.Fprintf(cmd.ErrOrStderr(), "Warning: job %s: R2 listing failed; cloud artifacts may be missing from this list: %v\n",
				ids.FormatJobID(jobID), resolution.r2ListErr)
		}

		if len(resolution.rows) == 0 {
			switch {
			case job.EffectiveStatus() == db.StatusQueued && job.StartTime == 0:
				fmt.Fprintln(cmd.OutOrStdout(), "No cached artifacts.")
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s has not started yet; no artifacts are available.\n", ids.FormatJobID(job.ID))
				for _, line := range queuedPlacementLines(cmd.Context(), database, job) {
					fmt.Fprintf(cmd.OutOrStdout(), "%-12s %s\n", line.Label+":", line.Value)
				}
			case resolution.r2ListErr != nil:
				fmt.Fprintln(cmd.OutOrStdout(), "No cached artifacts found; R2 listing failed, so cloud artifacts could not be checked.")
			case job.HasInventoryHost() && syncedThisRun:
				// Discovery ran and found nothing — state the accurate
				// conclusion instead of the misleading "run sync" hint.
				writeNoAttributableOutputsHint(cmd, job)
			case job.HasInventoryHost():
				fmt.Fprintln(cmd.OutOrStdout(), "No cached artifacts.")
				writeInventoryArtifactHint(cmd, job)
			case job.IsLaunchJob() && !db.IsTerminalStatus(job.Status):
				writeNoCloudArtifactsYetHint(cmd, job)
			default:
				fmt.Fprintln(cmd.OutOrStdout(), "No cached artifacts.")
			}
			continue
		}
		for _, art := range resolution.rows {
			fmt.Fprintln(cmd.OutOrStdout(), art.listLine())
		}
	}

	if len(errorsList) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errorsList, "; "))
	}
	if !artifactListJSON {
		writeSessionUnprocessedReminder(database, cmd.OutOrStdout())
	}
	return nil
}

type attemptArtifactList struct {
	Version          string                     `json:"version"`
	JobID            int64                      `json:"job_id"`
	AttemptNumber    int                        `json:"attempt_number"`
	RunID            int64                      `json:"run_id"`
	State            string                     `json:"state"`
	PublicationState string                     `json:"publication_state"`
	Error            string                     `json:"error,omitempty"`
	Artifacts        []attemptArtifactListEntry `json:"artifacts"`
	// OptionalNotProduced lists declarations marked optional whose source the
	// agent confirmed missing. They are neither published nor failed.
	OptionalNotProduced []string `json:"optional_not_produced,omitempty"`
}

type attemptArtifactListEntry struct {
	Path             string `json:"path"`
	Key              string `json:"key"`
	SizeBytes        int64  `json:"size_bytes"`
	SHA256           string `json:"sha256,omitempty"`
	PublicationState string `json:"publication_state"`
}

func listAttemptArtifacts(database *sql.DB, store cloudOutputStore, jobID int64, attemptNumber int) (attemptArtifactList, error) {
	listing := attemptArtifactList{
		Version: "weft.artifact.attempt-list.v1", JobID: jobID,
		AttemptNumber: attemptNumber, State: "unknown",
		PublicationState: db.PublicationStateUnknown,
		Artifacts:        []attemptArtifactListEntry{},
	}
	fence, err := artifactAttemptSelectionForJob(database, jobID, attemptNumber)
	if err != nil {
		listing.Error = err.Error()
		return listing, err
	}
	listing.RunID = fence.runID
	if store == nil {
		err = errR2NotConfigured
		listing.Error = err.Error()
		return listing, err
	}
	publication, publicationErr := db.GetAttemptPublicationState(database, fence.runID)
	if publicationErr == nil && publication != nil {
		if publication.JobID != jobID {
			publicationErr = fmt.Errorf("publication run %d does not belong to job %s", fence.runID, ids.FormatJobID(jobID))
		} else {
			listing.PublicationState = "unpublished"
		}
	}
	if publicationErr != nil {
		listing.Error = "read attempt publication: " + publicationErr.Error()
	}
	files, listErr := listCloudOutputFilesForRunsExact(store, jobID, []int64{fence.runID})
	if listErr != nil {
		if listing.Error != "" {
			listing.Error += "; "
		}
		listing.Error += "R2 listing failed: " + listErr.Error()
	}
	for _, file := range files {
		entry := attemptArtifactListEntry{
			Path: file.RelPath, Key: file.R2Key, SizeBytes: file.SizeBytes,
			PublicationState: db.PublicationStateUnknown,
		}
		if publicationErr == nil && publication != nil {
			entry.PublicationState = "unpublished"
		}
		if publicationErr == nil && publication != nil && publicationArtifactBacksObject(publication.Artifacts, file.R2Key) {
			entry.PublicationState = db.PublicationStateReady
		}
		hash := sha256.New()
		n, hashErr := store.DownloadObjectToWriterWithIdleTimeout(context.Background(), file.R2Key, hash, defaultArtifactTimeout)
		if hashErr != nil {
			if listing.Error != "" {
				listing.Error += "; "
			}
			listing.Error += fmt.Sprintf("hash %s: %v", file.R2Key, hashErr)
		} else if n != file.SizeBytes {
			if listing.Error != "" {
				listing.Error += "; "
			}
			listing.Error += fmt.Sprintf("hash %s: downloaded %d bytes, listing reported %d", file.R2Key, n, file.SizeBytes)
		} else {
			entry.SHA256 = fmt.Sprintf("%x", hash.Sum(nil))
		}
		listing.Artifacts = append(listing.Artifacts, entry)
	}
	if len(files) == 0 && listErr == nil {
		if listing.Error != "" {
			listing.Error += "; "
		}
		listing.Error += "R2 returned no objects for this attempt; output availability is unknown"
	}
	switch {
	case publicationErr != nil:
		listing.PublicationState = db.PublicationStateUnknown
	case publication != nil:
		for _, artifact := range publication.Artifacts {
			switch artifact.State {
			case db.PublicationStateReady:
				listing.PublicationState = db.PublicationStateReady
			case db.PublicationStateAbsent:
				path := artifact.Path
				if path == "" {
					path = artifact.Name
				}
				listing.OptionalNotProduced = append(listing.OptionalNotProduced, path)
			}
		}
	}
	if listing.Error == "" {
		listing.State = "known"
		return listing, nil
	}
	return listing, errors.New(listing.Error)
}

func writeAttemptArtifactListing(out io.Writer, listing attemptArtifactList) {
	fmt.Fprintf(out, "Attempt #%d (run %d): %s; publication %s\n",
		listing.AttemptNumber, listing.RunID, listing.State, listing.PublicationState)
	for _, artifact := range listing.Artifacts {
		fmt.Fprintf(out, "%s\t%s\t%d\t%s\t%s\n", artifact.Path, artifact.Key, artifact.SizeBytes, artifact.SHA256, artifact.PublicationState)
	}
	for _, path := range listing.OptionalNotProduced {
		fmt.Fprintf(out, "%s\toptional, not produced\n", path)
	}
	if listing.Error != "" {
		fmt.Fprintf(out, "Unknown: %s\n", listing.Error)
	}
}

func publicationArtifactBacksObject(publications []db.AttemptPublicationArtifact, objectKey string) bool {
	for _, publication := range publications {
		if publication.State != db.PublicationStateReady || publication.PayloadKey == "" {
			continue
		}
		// Publication rows do not record whether a payload is a file or a
		// directory. Exact-key equality is therefore the only supported proof;
		// treating an unknown payload as a directory could mark unrelated child
		// objects ready.
		if objectKey == strings.TrimSuffix(publication.PayloadKey, "/") {
			return true
		}
	}
	return false
}

func warnOnFailedCloudOutputUpload(cmd *cobra.Command, jobID int64) {
	home, err := os.UserHomeDir()
	if err != nil {
		return
	}
	logsDir := filepath.Join(home, ".cache", "weft", "logs")

	// Surface manifest_error even when completion.json is absent (e.g. job
	// killed before writing completion).
	manifestErrPath := filepath.Join(logsDir, fmt.Sprintf("%d.manifest_error", jobID))
	if data, err := os.ReadFile(manifestErrPath); err == nil {
		if msg := strings.TrimSpace(string(data)); msg != "" {
			fmt.Fprintf(cmd.ErrOrStderr(), "WARNING: artifact manifest update failed for this job: %s\n", msg)
		}
	}

	completionPath := filepath.Join(logsDir, fmt.Sprintf("%d.completion.json", jobID))
	data, err := os.ReadFile(completionPath)
	if err != nil {
		return
	}
	var rec runner.CompletionRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return
	}
	if rec.OutputUpload == nil {
		return
	}
	for _, d := range rec.OutputUpload.Dirs {
		if d.Status == runner.UploadStatusAbsent {
			fmt.Fprintf(cmd.ErrOrStderr(), "NOTE: optional artifact %s was not produced\n", d.Dir)
		}
	}
	if rec.OutputUpload.Status != runner.UploadStatusFailed && rec.OutputUpload.Status != runner.UploadStatusPartial {
		return
	}
	fmt.Fprintln(cmd.ErrOrStderr(), "WARNING: Output upload did not complete — some outputs may be missing from R2")
	for _, d := range rec.OutputUpload.Dirs {
		if d.Status != runner.UploadStatusFailed && d.Status != runner.UploadStatusPartial {
			continue
		}
		detail := fmt.Sprintf("  - %s (%d files, %d bytes): %s", d.Dir, d.FileCount, d.Bytes, d.Status)
		if d.Error != "" {
			detail += " — " + d.Error
		}
		fmt.Fprintln(cmd.ErrOrStderr(), detail)
	}
}

func runArtifactGet(cmd *cobra.Command, args []string) error {
	if artifactAttempt < 0 {
		return usageErrorf("--attempt must be an attempt number (0 selects the default)")
	}
	if artifactAll {
		var jobIDs []int64
		if len(artifactTag) > 0 {
			jobID, err := resolveArtifactJobID(args)
			if err != nil {
				return err
			}
			jobIDs = []int64{jobID}
		} else {
			var err error
			jobIDs, err = ParseJobIDs(args)
			if err != nil {
				return err
			}
		}
		return fetchAllArtifactsForJobs(cmd, jobIDs)
	}

	var token string
	if len(artifactTag) > 0 {
		jobID, err := resolveArtifactJobID(args)
		if err != nil {
			return err
		}
		token = args[0]
		return fetchArtifactForJobs(cmd, []int64{jobID}, token)
	} else {
		token = args[len(args)-1]
	}

	jobIDs, err := ParseJobIDs(args[:len(args)-1])
	if err != nil {
		return err
	}
	return fetchArtifactForJobs(cmd, jobIDs, token)
}

func fetchArtifactForJobs(cmd *cobra.Command, jobIDs []int64, token string) error {
	database, err := db.OpenForReading()
	if err != nil {
		return err
	}
	defer database.Close()
	tracker, ownsMaintenance := trackArtifactRetrievalAdmission(cmd)
	if ownsMaintenance {
		defer enforceArtifactCacheAfterRetrieval(database, tracker)
	}

	multiple := len(jobIDs) > 1
	var errorsList []string
	for _, jobID := range jobIDs {
		// A nil job (missing row or lookup error) still allows the cache
		// fast path inside deliverArtifactToken.
		job, _ := db.GetJobByID(database, jobID)
		fence, fenceErr := artifactAttemptSelectionForJob(database, jobID, artifactAttempt)
		if fenceErr != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), fenceErr))
			continue
		}
		setArtifactAttemptFence(cmd, fence)
		if err := deliverArtifactToken(cmd, database, jobID, job, token, multiple, false); err != nil {
			errorsList = append(errorsList, err.Error())
		}
	}

	if len(errorsList) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errorsList, "; "))
	}
	return nil
}

// errR2NotConfigured marks absent R2 config: fall back to host-side sources
// silently; any other R2 failure must be surfaced as a degradation warning
// (spec: Attribution in specs/job-lifecycle.allium).
var errR2NotConfigured = errors.New("R2 not configured")

// artifactSource identifies which store a resolved artifact row came from.
type artifactSource string

const (
	artifactSourceCache artifactSource = "cache"
	artifactSourceHost  artifactSource = "host"
	artifactSourceCloud artifactSource = "cloud"
)

// resolvedArtifact is one row of the shared list/get/cat resolution: the
// union of the local artifact cache, host_data job-output pointer records,
// and the job's live R2 output listing, materialized once per invocation.
// Every row carries the retrieval handle for exactly the bytes the listing
// described, so `get`/`cat` of anything `list` printed cannot resolve
// against a different store than the one that produced the row (the
// list/get mismatch class: bugs wb11, wb16, wb20, wb40).
type resolvedArtifact struct {
	Name        string // manifest artifact name ("" for outputs)
	DisplayPath string // the path `artifact list` prints for this row
	RelPath     string // relative path used for matching and destinations
	SizeBytes   int64
	SHA256      string
	Source      artifactSource
	RunID       *int64 // attempt/run ID that produced this artifact, when known

	// sizeKnown reports that a cloud row's SizeBytes was observed (listing
	// or HEAD probe). Only known-small objects are eligible for write-through
	// caching while streaming to stdout.
	sizeKnown bool

	// Retrieval handles; exactly one is non-nil, matching Source.
	cacheEntry *db.Artifact           // cache: bytes already in the local store
	hostEntry  *dataloc.HostDataEntry // host: pointer record; requires syncArtifactOnDemand
	cloudFile  *runner.OutputFile     // cloud: listed R2 object (R2Key set by the listing)
}

// resolveJobArtifacts materializes the union of the three artifact sources
// for a job — the local cache (`artifacts` table), host_data job-output
// pointer records, and the job's per-run R2 objects — in that order. It is
// the single resolution authority: `artifact list` prints these rows, and
// the `get`/`cat` paths retrieve through the same rows and the same
// matcher (resolvedArtifact.matchesToken).
//
// Pass a nil r2Client to skip the live R2 listing. host_data rows are
// best-effort: the pointer index is auxiliary and its absence (e.g. schema
// not initialized) must not hide cached or cloud artifacts.
// jobArtifactResolution is the outcome of resolveJobArtifacts: the union of
// cache, host-pointer, and cloud rows, plus whether the live R2 listing failed.
// A failed R2 listing is NOT fatal — cached and host rows still serve — but it
// means the cloud set is incomplete, so downstream "not found" messaging must
// read as "status unknown" and `get --all` must not report success (wb40).
type jobArtifactResolution struct {
	rows      []resolvedArtifact
	r2ListErr error // non-nil when the live R2 listing was attempted and (partly) failed
}

func resolveJobArtifacts(database *sql.DB, r2Client cloudOutputStore, job *db.Job) (jobArtifactResolution, error) {
	if err := externalArtifactUnsupported(job); err != nil {
		return jobArtifactResolution{}, err
	}
	entries, err := db.ListArtifactsByJob(database, job.ID)
	if err != nil {
		return jobArtifactResolution{}, err
	}
	resolved := cacheResolvedRows(entries)

	outputAssets, _ := listJobOutputAssets(database, job.ID)
	assetPrefix := fmt.Sprintf("%d/", job.ID)
	for i := range outputAssets {
		asset := outputAssets[i]
		resolved = append(resolved, resolvedArtifact{
			DisplayPath: asset.Path,
			RelPath:     strings.TrimPrefix(asset.Asset.ID, assetPrefix),
			SizeBytes:   asset.SizeBytes,
			Source:      artifactSourceHost,
			hostEntry:   &asset,
		})
	}

	// R2 output files exist for any job kind — inventory runners started
	// with --r2-bucket upload to the same per-run prefixes as rentals.
	var r2ListErr error
	if r2Client != nil {
		var files []runner.OutputFile
		files, r2ListErr = listCloudJobOutputFiles(database, r2Client, job)
		for _, f := range files {
			file := f
			var runID *int64
			if rid := r2keys.ExtractRunID(file.R2Key); rid > 0 {
				runID = &rid
			}
			resolved = append(resolved, resolvedArtifact{
				DisplayPath: file.RelPath,
				RelPath:     file.RelPath,
				SizeBytes:   file.SizeBytes,
				sizeKnown:   true,
				Source:      artifactSourceCloud,
				RunID:       runID,
				cloudFile:   &file,
			})
		}
	}
	return jobArtifactResolution{rows: resolved, r2ListErr: r2ListErr}, nil
}

// cacheResolvedRows materializes local artifact-cache entries as resolver rows.
func cacheResolvedRows(entries []db.Artifact) []resolvedArtifact {
	rows := make([]resolvedArtifact, 0, len(entries))
	for i := range entries {
		entry := entries[i]
		rows = append(rows, resolvedArtifact{
			Name:        entry.Name,
			DisplayPath: entry.Path,
			RelPath:     entry.Path,
			SizeBytes:   entry.SizeBytes,
			SHA256:      entry.SHA256,
			Source:      artifactSourceCache,
			RunID:       entry.JobRunID,
			cacheEntry:  &entry,
		})
	}
	return rows
}

// matchesToken reports whether a user-supplied token names this row. This is
// the one identity matcher shared by list-derived retrieval: it accepts the
// manifest name, the exact printed path, a basename, or a path suffix, with
// the "artifacts/" display prefix canonicalized on both sides — a superset
// of the SQL matching db.FindArtifactByNameOrPath applies to cache rows.
func (a resolvedArtifact) matchesToken(token string) bool {
	if token == "" {
		return false
	}
	if a.Name != "" && a.Name == token {
		return true
	}
	for _, path := range []string{a.RelPath, a.DisplayPath} {
		if path != "" && cloudFileMatchesToken(path, token) {
			return true
		}
	}
	return false
}

// listLine renders the row exactly as `weft artifact list` prints each
// source: cached rows as name/path/size/sha, host pointer rows and cloud
// rows as outputs with their location.
func (a resolvedArtifact) listLine() string {
	switch a.Source {
	case artifactSourceHost:
		return fmt.Sprintf("output\t%s\t%d\t%s", a.DisplayPath, a.SizeBytes, a.hostEntry.Host)
	case artifactSourceCloud:
		return fmt.Sprintf("output\t%s\t%d\tcloud", a.DisplayPath, a.SizeBytes)
	default:
		name := a.Name
		if name == "" {
			name = "-"
		}
		return fmt.Sprintf("%s\t%s\t%d\t%s", name, a.DisplayPath, a.SizeBytes, a.SHA256)
	}
}

// deliverResolvedArtifact writes one resolved row to the destination destFor
// yields ("-" streams to stdout). The row's handle defines retrieval: cache
// rows copy from the local store, cloud rows download the listed R2 object,
// and host rows synchronize registration before serving resident bytes or
// explicitly fetching their recorded frozen custody.
func deliverResolvedArtifact(cmd *cobra.Command, database *sql.DB, r2Client cloudOutputStore, job *db.Job, art resolvedArtifact, destFor func(string) (string, error)) error {
	switch art.Source {
	case artifactSourceCache:
		if art.cacheEntry == nil {
			return fmt.Errorf("resolved artifact %q has no cache identity", art.DisplayPath)
		}
		var err error
		if art.cacheEntry.StoredPath == "" {
			err = os.ErrNotExist
		} else {
			err = serveCachedArtifact(cmd, database, art.cacheEntry, destFor)
		}
		if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		return deliverRecordedArtifactCopy(cmd, database, r2Client, job, art.cacheEntry, destFor, err)
	case artifactSourceCloud:
		dest, err := destFor(art.cloudFile.RelPath)
		if err != nil {
			return err
		}
		if err := deliverCloudArtifactAndCache(cmd, database, r2Client, job, art, dest); err != nil {
			return err
		}
		if dest != "-" {
			fmt.Fprintf(cmd.OutOrStdout(), "Wrote %s\n", dest)
		}
		return nil
	case artifactSourceHost:
		synced, err := syncArtifactOnDemand(job, art.RelPath)
		if err != nil {
			return fmt.Errorf("sync from %s failed: %w", job.Host, err)
		}
		if synced == nil {
			return fmt.Errorf("%q: %w", art.RelPath, r2resolve.ErrArtifactMissing)
		}
		return deliverResolvedArtifact(cmd, database, r2Client, job, cacheResolvedRows([]db.Artifact{*synced})[0], destFor)
	}
	return fmt.Errorf("resolved artifact %q has no retrieval handle", art.DisplayPath)
}

// recordedArtifactCopyError marks that an exact registered locator was
// selected. Callers must surface its cause, not fall through to another attempt.
type recordedArtifactCopyError struct{ err error }

func (e *recordedArtifactCopyError) Error() string { return e.err.Error() }
func (e *recordedArtifactCopyError) Unwrap() error { return e.err }

// deliverRecordedArtifactCopy recovers the exact physical attempt and immutable
// locator recorded at registration. It deliberately does not re-resolve the
// job, inspect a newer attempt, or consult a reusable working directory.
func deliverRecordedArtifactCopy(cmd *cobra.Command, database *sql.DB, r2Client cloudOutputStore, job *db.Job, entry *db.Artifact, destFor func(string) (string, error), cacheErr error) error {
	if database == nil || entry == nil {
		return cacheErr
	}
	locator, err := db.ArtifactRemoteCopyForPath(database, entry.JobID, runIDValue(entry.JobRunID), entry.Path)
	if err != nil {
		return fmt.Errorf("load recorded remote copy for %s: %w", entry.Path, err)
	}
	if locator == nil {
		locator, err = recoverArtifactAttemptLocator(r2Client, entry)
		if err != nil {
			return &recordedArtifactCopyError{err: errors.Join(cacheErr, err)}
		}
	}
	var deliverErr error
	switch {
	case locator.R2Key != "":
		if r2Client == nil {
			deliverErr = fmt.Errorf("cached bytes for %s are absent and R2 is not configured", entry.Path)
		} else {
			deliverErr = deliverRecordedR2Copy(cmd, database, r2Client, job, entry, locator, destFor)
		}
	case locator.Host != "" && locator.RemotePath != "":
		deliverErr = deliverRecordedHostCopy(cmd, database, entry, locator, destFor)
		var started *artifactStreamStartedError
		if deliverErr != nil && r2Client != nil && !errors.As(deliverErr, &started) {
			r2Copy, recoveryErr := recoverArtifactAttemptLocator(r2Client, entry)
			if recoveryErr == nil {
				deliverErr = deliverRecordedR2Copy(cmd, database, r2Client, job, entry, r2Copy, destFor)
				if deliverErr == nil {
					locator = r2Copy
				}
			} else {
				deliverErr = errors.Join(deliverErr, recoveryErr)
			}
		}
	default:
		deliverErr = fmt.Errorf("recorded remote copy for %s has no complete locator", entry.Path)
	}
	if deliverErr != nil {
		return &recordedArtifactCopyError{err: deliverErr}
	}
	return nil
}

// recoverArtifactAttemptLocator probes only the row's physical namespace.
// Null attribution selects the documented pre-attempt namespace, never latest.
func recoverArtifactAttemptLocator(store cloudOutputStore, entry *db.Artifact) (*db.ArtifactRemoteCopy, error) {
	if store == nil {
		return nil, fmt.Errorf("exact artifact %s has no configured remote backing", entry.Path)
	}
	rel, ok := normalizeLocalRelPath(entry.Path)
	if !ok {
		return nil, fmt.Errorf("invalid recorded artifact path %q", entry.Path)
	}
	runID := runIDValue(entry.JobRunID)
	outputs := r2keys.JobAttemptOutputsPrefix(entry.JobID, runID)
	files := r2keys.JobAttemptArtifactFilesPrefix(entry.JobID, runID)
	ctx, cancel := boundedCloudMetaContext()
	defer cancel()
	shape, found, err := probeCloudArtifactKeys(ctx, store, []string{outputs + rel, files + rel})
	if err != nil {
		return nil, fmt.Errorf("probe exact artifact attempt: %w", err)
	}
	if !found {
		objects, err := store.ListObjects(ctx, outputs)
		if err != nil {
			return nil, fmt.Errorf("list exact artifact attempt: %w", err)
		}
		candidates := make(map[string]struct{})
		for _, object := range objects {
			if !strings.HasPrefix(object.Key, outputs) {
				return nil, fmt.Errorf("exact attempt listing escaped prefix %q", outputs)
			}
			listed := strings.TrimPrefix(object.Key, outputs)
			if strings.HasSuffix(listed, "/"+rel) {
				candidates[object.Key] = struct{}{}
			}
			if at := strings.Index("/"+listed, "/"+rel+"/"); at >= 0 {
				candidates[outputs+listed[:at+len(rel)]] = struct{}{}
			}
		}
		if len(candidates) != 1 {
			if len(candidates) == 0 {
				return nil, fmt.Errorf("artifact %s in physical attempt %d: %w", entry.Path, runID, r2resolve.ErrArtifactMissing)
			}
			return nil, fmt.Errorf("artifact %s has ambiguous backing within physical attempt %d", entry.Path, runID)
		}
		for key := range candidates {
			shape, found, err = probeCloudArtifactKeys(ctx, store, []string{key})
		}
		if err != nil {
			return nil, err
		}
		if !found {
			return nil, fmt.Errorf("artifact backing changed during exact-attempt lookup: %w", r2resolve.ErrArtifactMissing)
		}
	}
	locator := &db.ArtifactRemoteCopy{
		JobID: entry.JobID, AttemptID: runID, Path: entry.Path, Name: entry.Name,
		R2Key: shape.key, SizeBytes: shape.knownSize(),
	}
	return locator, nil
}

func deliverRecordedR2Copy(cmd *cobra.Command, database *sql.DB, store cloudOutputStore, job *db.Job, entry *db.Artifact, locator *db.ArtifactRemoteCopy, destFor func(string) (string, error)) error {
	listCtx, cancel := boundedCloudMetaContext()
	objects, err := store.ListObjects(listCtx, locator.R2Key)
	cancel()
	if err != nil {
		return fmt.Errorf("list recorded R2 locator %s: %w", locator.R2Key, err)
	}
	var exact *r2.ObjectInfo
	children := make([]r2.ObjectInfo, 0)
	prefix := strings.TrimSuffix(locator.R2Key, "/") + "/"
	for i := range objects {
		switch {
		case objects[i].Key == locator.R2Key:
			exact = &objects[i]
		case strings.HasPrefix(objects[i].Key, prefix):
			children = append(children, objects[i])
		}
	}
	if exact != nil {
		runID := locator.AttemptID
		var runRef *int64
		if runID > 0 {
			runRef = &runID
		}
		size, known := locator.SizeBytes, locator.SizeBytes >= 0
		if !known && exact.SizeBytes >= 0 {
			size, known = exact.SizeBytes, true
		}
		art := resolvedArtifact{
			Name: entry.Name, DisplayPath: entry.Path, RelPath: entry.Path,
			SizeBytes: size, sizeKnown: known, SHA256: entry.SHA256,
			Source: artifactSourceCache, RunID: runRef,
			cloudFile: &runner.OutputFile{RelPath: entry.Path, R2Key: locator.R2Key, SizeBytes: size},
		}
		// The delivery routine needs only the listed cloud handle; retaining the
		// cache source here would make its recovery branch recurse.
		art.Source = artifactSourceCloud
		return deliverResolvedArtifact(cmd, database, store, job, art, destFor)
	}
	if len(children) == 0 {
		return fmt.Errorf("recorded R2 locator %s: %w", locator.R2Key, r2resolve.ErrArtifactMissing)
	}
	dest, err := destFor(entry.Path)
	if err != nil {
		return err
	}
	if dest == "-" {
		return fmt.Errorf("cannot stream directory artifact %q to stdout", entry.Path)
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	staging, err := os.MkdirTemp(filepath.Dir(dest), "."+filepath.Base(dest)+".fetch-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	body := filepath.Join(staging, "body")
	if err := os.Mkdir(body, 0o755); err != nil {
		return err
	}
	for _, child := range children {
		rel, ok := normalizeLocalRelPath(strings.TrimPrefix(child.Key, prefix))
		if !ok {
			return fmt.Errorf("recorded directory locator returned unsafe key %q", child.Key)
		}
		member := filepath.Join(body, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(member), 0o755); err != nil {
			return err
		}
		file, err := os.Create(member)
		if err != nil {
			return err
		}
		n, downloadErr := store.DownloadObjectToWriterWithIdleTimeout(context.Background(), child.Key, file, artifactTimeout)
		if err := errors.Join(downloadErr, file.Close()); err != nil {
			return fmt.Errorf("download recorded directory member %s: %w", child.Key, err)
		}
		if child.SizeBytes >= 0 && n != child.SizeBytes {
			return fmt.Errorf("recorded directory member %s changed size during retrieval", child.Key)
		}
	}
	content, err := dataloc.DigestPath(body)
	if err != nil {
		return err
	}
	if err := verifyRecordedArtifactBytes(entry, locator, content.SizeBytes, content.Hash); err != nil {
		return err
	}
	if err := publishStagedArtifactPath(body, dest); err != nil {
		return err
	}
	entry.SizeBytes, entry.SHA256 = content.SizeBytes, content.Hash
	if err := db.UpsertArtifactExact(database, *entry); err != nil {
		fmt.Fprintf(cmd.ErrOrStderr(), "Warning: delivered artifact identity could not be recorded: %v\n", err)
	}
	locator.SizeBytes = content.SizeBytes
	if err := db.RecordArtifactRemoteCopy(database, *locator); err != nil {
		fmt.Fprintf(cmd.ErrOrStderr(), "Warning: delivered remote artifact provenance could not be recorded: %v\n", err)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Wrote %s\n", dest)
	return nil
}

var (
	copyHostArtifact   = ssh.CopyFromWithRetry
	streamHostArtifact = ssh.RunStreaming
)

type artifactByteCounter struct{ n int64 }

func (w *artifactByteCounter) Write(p []byte) (int, error) {
	w.n += int64(len(p))
	return len(p), nil
}

type artifactStreamStartedError struct{ err error }

func (e *artifactStreamStartedError) Error() string { return e.err.Error() }
func (e *artifactStreamStartedError) Unwrap() error { return e.err }

// Directory delivery merges verified members, preserving unrelated user files.
// A mismatched source is rejected before this function touches the destination.
func publishStagedArtifactPath(staged, dest string) error {
	source, err := os.Lstat(staged)
	if err != nil {
		return err
	}
	if !source.IsDir() {
		if !source.Mode().IsRegular() {
			return fmt.Errorf("artifact delivery contains a non-regular file %s", staged)
		}
		return os.Rename(staged, dest)
	}
	target, err := os.Lstat(dest)
	if errors.Is(err, os.ErrNotExist) {
		return os.Rename(staged, dest)
	}
	if err != nil {
		return err
	}
	if !target.IsDir() {
		return fmt.Errorf("directory artifact destination %s is not a directory", dest)
	}
	children, err := os.ReadDir(staged)
	if err != nil {
		return err
	}
	for _, child := range children {
		if err := publishStagedArtifactPath(filepath.Join(staged, child.Name()), filepath.Join(dest, child.Name())); err != nil {
			return err
		}
	}
	return os.Remove(staged)
}

func deliverRecordedHostCopy(cmd *cobra.Command, database *sql.DB, entry *db.Artifact, locator *db.ArtifactRemoteCopy, destFor func(string) (string, error)) error {
	dest, err := destFor(entry.Path)
	if err != nil {
		return err
	}
	var size int64
	var sha string
	if dest == "-" {
		h := sha256.New()
		counter := new(artifactByteCounter)
		remotePath := shellQuote(locator.RemotePath)
		if strings.HasPrefix(locator.RemotePath, "~/") {
			remotePath = `"$HOME"/` + shellQuote(strings.TrimPrefix(locator.RemotePath, "~/"))
		}
		command := "cat -- " + remotePath
		if err := streamHostArtifact(locator.Host, command, io.MultiWriter(cmd.OutOrStdout(), h, counter), cmd.ErrOrStderr()); err != nil {
			fetchErr := fmt.Errorf("fetch retained artifact %s from %s: %w", locator.RemotePath, locator.Host, err)
			if counter.n > 0 {
				return &artifactStreamStartedError{err: fetchErr}
			}
			return fetchErr
		}
		size = counter.n
		sha = fmt.Sprintf("%x", h.Sum(nil))
	} else {
		if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
			return err
		}
		staging, err := os.MkdirTemp(filepath.Dir(dest), "."+filepath.Base(dest)+".fetch-*")
		if err != nil {
			return err
		}
		defer os.RemoveAll(staging)
		tmp := filepath.Join(staging, "body")
		if err := copyHostArtifact(locator.RemotePath, locator.Host, tmp); err != nil {
			return fmt.Errorf("fetch retained artifact %s from %s: %w", locator.RemotePath, locator.Host, err)
		}
		info, err := os.Lstat(tmp)
		if err != nil {
			return err
		}
		if !info.IsDir() && !info.Mode().IsRegular() {
			return fmt.Errorf("retained artifact is not a regular file or directory")
		}
		content, err := dataloc.DigestPath(tmp)
		if err != nil {
			return err
		}
		size, sha = content.SizeBytes, content.Hash
		if err := verifyRecordedArtifactBytes(entry, locator, size, sha); err != nil {
			return err
		}
		if err := publishStagedArtifactPath(tmp, dest); err != nil {
			return err
		}
	}
	if dest == "-" {
		if err := verifyRecordedArtifactBytes(entry, locator, size, sha); err != nil {
			return &artifactStreamStartedError{err: err}
		}
	}
	if size >= 0 {
		entry.SizeBytes = size
	}
	entry.SHA256 = sha
	if err := db.UpsertArtifactExact(database, *entry); err != nil {
		fmt.Fprintf(cmd.ErrOrStderr(), "Warning: delivered artifact identity could not be recorded: %v\n", err)
	}
	if dest != "-" {
		fmt.Fprintf(cmd.OutOrStdout(), "Wrote %s\n", dest)
	}
	return nil
}

func verifyRecordedArtifactBytes(entry *db.Artifact, locator *db.ArtifactRemoteCopy, size int64, sha string) error {
	if locator.SizeBytes >= 0 && size >= 0 && size != locator.SizeBytes {
		return fmt.Errorf("retrieved artifact %s size mismatch: got %d bytes, recorded %d", entry.Path, size, locator.SizeBytes)
	}
	if entry.SHA256 != "" && !strings.EqualFold(entry.SHA256, sha) {
		return fmt.Errorf("retrieved artifact %s SHA-256 mismatch: got %s, recorded %s", entry.Path, sha, entry.SHA256)
	}
	return nil
}

// beginArtifactCacheStage opens an optional capture's owned staging body in
// the cache root's staging registry (artifacts.BeginCacheCaptureStage).
// Tests override this to exercise cache-write failures without disturbing
// stdout delivery.
var beginArtifactCacheStage = func() (*artifacts.CacheCaptureStage, *os.File, error) {
	stage, err := artifacts.BeginCacheCaptureStage()
	if err != nil {
		return nil, nil, err
	}
	body, err := stage.CreateBodyFile()
	if err != nil {
		return nil, nil, errors.Join(err, stage.Release())
	}
	return stage, body, nil
}

type artifactRetrievalAdmissionKey struct{}
type artifactRetrievalAdmission struct {
	policy       *artifacts.CacheAdmissionPolicy
	policyErr    error
	policyLoaded bool
}

// trackArtifactRetrievalAdmission shares one receipt across nested retrieval
// calls and all members of get --all. The outermost operation owns the single
// post-delivery maintenance pass.
func trackArtifactRetrievalAdmission(cmd *cobra.Command) (*artifactRetrievalAdmission, bool) {
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	if existing, ok := ctx.Value(artifactRetrievalAdmissionKey{}).(*artifactRetrievalAdmission); ok {
		return existing, false
	}
	tracker := new(artifactRetrievalAdmission)
	cmd.SetContext(context.WithValue(ctx, artifactRetrievalAdmissionKey{}, tracker))
	return tracker, true
}

func artifactRetrievalCachePolicy(cmd *cobra.Command, database *sql.DB) (*artifacts.CacheAdmissionPolicy, error) {
	tracker, _ := trackArtifactRetrievalAdmission(cmd)
	if !tracker.policyLoaded {
		tracker.policy, tracker.policyErr = artifacts.LoadCacheAdmissionPolicy(database)
		tracker.policyLoaded = true
	}
	return tracker.policy, tracker.policyErr
}

func enforceArtifactCacheAfterRetrieval(database *sql.DB, tracker *artifactRetrievalAdmission) {
	if tracker == nil || database == nil {
		return
	}
	if err := enforceArtifactCacheBudget(database); err != nil {
		syncOutputWarnf("warning: artifact cache retention deferred: %v\n", err)
	}
}

// artifactCacheWriter keeps optional cache failures from truncating stdout.
type artifactCacheWriter struct {
	file   *os.File
	failed bool
}

func (w *artifactCacheWriter) Write(p []byte) (int, error) {
	if !w.failed {
		n, err := w.file.Write(p)
		w.failed = err != nil || n != len(p)
	}
	return len(p), nil
}

func deliverCloudArtifactAndCache(cmd *cobra.Command, database *sql.DB, r2Client cloudOutputStore, job *db.Job, art resolvedArtifact, dest string) error {
	if art.RunID == nil && art.cloudFile != nil {
		if runID := r2keys.ExtractRunID(art.cloudFile.R2Key); runID > 0 {
			art.RunID = &runID
		}
	}
	policy, err := artifactRetrievalCachePolicy(cmd, database)
	if err != nil {
		return err
	}
	localRoot, rootErr := artifacts.ArtifactCacheDir()
	if rootErr == nil {
		// An unisolated client root disables only the optional capture; the
		// requested bytes are still delivered.
		if rootErr = artifacts.ClientCacheIsolation(); rootErr != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "Warning: optional artifact cache capture disabled: %v\n", rootErr)
		}
	}
	terminal := job != nil && db.IsTerminalStatus(job.Status)
	eligible := rootErr == nil && database != nil && job != nil && job.ID > 0 && terminal && art.sizeKnown
	canCache := eligible && policy.Admit(art.SizeBytes)
	if eligible && !canCache {
		fmt.Fprintf(cmd.ErrOrStderr(), "Note: optional central artifact cache capture skipped: %s; requested destination delivery continues\n", policy.Reason())
	}
	storedPath, cachePath := "", ""
	if canCache {
		storedPath = artifacts.LocalAttemptStoredPath(job.ID, runIDValue(art.RunID), art.RelPath)
		cachePath = filepath.Join(localRoot, storedPath)
	}

	deliver := func() error {
		writer := cmd.OutOrStdout()
		sameDestination := canCache && dest != "-" && filepath.Clean(dest) == filepath.Clean(cachePath)
		var destination *os.File
		if dest != "-" && !sameDestination {
			if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
				return err
			}
			destination, err = os.CreateTemp(filepath.Dir(dest), "."+filepath.Base(dest)+".fetch-*")
			if err != nil {
				return err
			}
			defer os.Remove(destination.Name())
			writer = destination
		}
		// The optional capture stages into an owned, lease-held entry of the
		// cache root's staging registry, never an anonymous temporary beside
		// the final cache path: an interrupted capture must stay positively
		// owned (its lease proves whose bytes they are) and natively
		// reclaimable once its owner is gone.
		var cacheStage *artifacts.CacheCaptureStage
		var cacheWriter *artifactCacheWriter
		if canCache {
			stage, body, stageErr := beginArtifactCacheStage()
			if stageErr != nil {
				fmt.Fprintf(cmd.ErrOrStderr(), "Warning: optional artifact cache capture deferred: %v\n", stageErr)
				if sameDestination {
					return fmt.Errorf("stage requested cache destination: %w", stageErr)
				}
			} else {
				cacheStage = stage
				defer cacheStage.Release()
				if sameDestination {
					// The requested destination is the cache body itself; its
					// write errors propagate like any destination failure.
					destination = body
					writer = destination
				} else {
					cacheWriter = &artifactCacheWriter{file: body}
					writer = io.MultiWriter(writer, cacheWriter)
				}
			}
		}
		var status *statusLine
		if dest != "-" && art.SizeBytes >= downloadProgressThresholdBytes {
			status = newStatusLine(cmd.ErrOrStderr())
			writer = &progressStatusWriter{dst: writer, status: status, label: art.RelPath, total: art.SizeBytes}
		}
		size, sha, downloadErr := downloadSingleCloudFileToWriterWithHash(database, r2Client, job, *art.cloudFile, writer)
		if status != nil {
			status.Clear()
		}
		if destination != nil {
			downloadErr = errors.Join(downloadErr, destination.Close())
		}
		var cacheCloseErr error
		if cacheWriter != nil {
			cacheCloseErr = cacheWriter.file.Close()
		}
		if downloadErr != nil {
			return downloadErr
		}
		if err := verifyDeliveredCloudArtifact(art, size, sha); err != nil {
			return err
		}
		// Write-ahead lineage: bind the row and its remote locator to the
		// stored path before any byte becomes resident there. Every
		// interruption window then lands in natively recoverable state —
		// leased staging bytes a later prune reclaims, or a bound row whose
		// body is absent (an ordinary cache miss whose stale residency
		// maintenance clears) — never an unregistered body in the numbered
		// cache tree.
		cacheBound := false
		if sameDestination {
			if err := artifacts.DiscardVerifiedCacheBody(database, job.ID, art.RunID, storedPath); err != nil {
				return err
			}
			if err := recordDeliveredArtifactInDB(database, job, art, storedPath, size, sha); err != nil {
				return fmt.Errorf("record requested cache destination: %w", err)
			}
			cacheBound = true
		}
		if sameDestination {
			if err := publishArtifactCacheTemp(cacheStage.Path, cachePath); err != nil {
				return err
			}
		} else if destination != nil {
			if err := os.Rename(destination.Name(), dest); err != nil {
				return err
			}
		}
		if !sameDestination && cacheStage != nil {
			if cacheWriter.failed || cacheCloseErr != nil {
				fmt.Fprintln(cmd.ErrOrStderr(), "Warning: optional artifact cache write failed; requested bytes were delivered")
			} else if err := artifacts.DiscardVerifiedCacheBody(database, job.ID, art.RunID, storedPath); err != nil {
				fmt.Fprintf(cmd.ErrOrStderr(), "Warning: optional artifact cache publication deferred: %v\n", err)
			} else if err := recordDeliveredArtifactInDB(database, job, art, storedPath, size, sha); err != nil {
				fmt.Fprintf(cmd.ErrOrStderr(), "Warning: delivered artifact identity could not be recorded: %v\n", err)
			} else {
				cacheBound = true
				if err := publishArtifactCacheTemp(cacheStage.Path, cachePath); err != nil {
					fmt.Fprintf(cmd.ErrOrStderr(), "Warning: optional artifact cache publication deferred: %v\n", err)
				}
			}
		}
		if !cacheBound && database != nil && job != nil && art.cloudFile.R2Key != "" {
			if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
				JobID: job.ID, AttemptID: runIDValue(art.RunID), Path: art.RelPath, Name: art.Name,
				R2Key: art.cloudFile.R2Key, SizeBytes: size,
			}); err != nil {
				fmt.Fprintf(cmd.ErrOrStderr(), "Warning: delivered remote artifact provenance could not be recorded: %v\n", err)
			}
		}
		return nil
	}
	if canCache {
		return artifacts.WithCacheLock(true, func(_ string) error { return deliver() })
	}
	return deliver()
}

// publishArtifactCacheTemp publishes a regular-file capture without
// overwriting another body. Lineage is bound first; Release removes the
// staging link, including after an interrupted publication.
var publishArtifactCacheTemp = func(staged, destination string) error {
	if err := os.MkdirAll(filepath.Dir(destination), 0o755); err != nil {
		return err
	}
	return os.Link(staged, destination)
}

func verifyDeliveredCloudArtifact(art resolvedArtifact, size int64, sha string) error {
	if art.sizeKnown && art.SizeBytes >= 0 && size != art.SizeBytes {
		return fmt.Errorf("downloaded artifact %s size mismatch: got %d bytes, recorded %d", art.RelPath, size, art.SizeBytes)
	}
	if art.SHA256 != "" && !strings.EqualFold(art.SHA256, sha) {
		return fmt.Errorf("downloaded artifact %s SHA-256 mismatch: got %s, recorded %s", art.RelPath, sha, art.SHA256)
	}
	return nil
}

// recordDeliveredArtifactInDB records an admitted cache fill, reusing the
// exact physical attempt's existing logical row and declaration identity.
func recordDeliveredArtifactInDB(database *sql.DB, job *db.Job, art resolvedArtifact, storedPath string, size int64, sha string) error {
	if database == nil || job == nil || storedPath == "" {
		return nil
	}
	runID := art.RunID
	if runID == nil && art.cloudFile != nil {
		if physicalID := r2keys.ExtractRunID(art.cloudFile.R2Key); physicalID > 0 {
			runID = &physicalID
		}
	}
	entry := db.Artifact{JobID: job.ID, JobRunID: runID, Name: art.Name, Path: art.RelPath}
	var existing *db.Artifact
	var err error
	if storedPath != "" {
		existing, err = db.FindArtifactByExactStoredPath(database, job.ID, runID, storedPath)
	}
	if existing == nil && (err == nil || errors.Is(err, sql.ErrNoRows)) {
		existing, err = db.FindArtifactByRunPath(database, job.ID, runID, art.RelPath, art.Name)
	}
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if existing != nil {
		entry = *existing
	}
	if storedPath != "" {
		entry.StoredPath = storedPath
	}
	entry.SizeBytes, entry.SHA256 = size, sha
	if err := db.UpsertArtifactExact(database, entry); err != nil {
		return err
	}
	if art.cloudFile != nil && art.cloudFile.R2Key != "" {
		return db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
			JobID: job.ID, AttemptID: runIDValue(runID), Path: entry.Path, Name: entry.Name,
			R2Key: art.cloudFile.R2Key, SizeBytes: size,
		})
	}
	return nil
}

// serveCachedArtifact writes a cached artifact row to its destination and
// reports the write on stdout (except when streaming). It holds a shared
// cache lock for the full duration of the copy, so cache maintenance cannot
// unlink bytes mid-read, and records the content's last-access time for
// least-recently-used eviction order.
func serveCachedArtifact(cmd *cobra.Command, database *sql.DB, entry *db.Artifact, destFor func(string) (string, error)) error {
	return artifacts.WithCacheLock(false, func(_ string) error {
		localPath, err := artifacts.LocalCachePathFromStored(entry.StoredPath)
		if err != nil {
			return err
		}
		info, err := os.Lstat(localPath)
		if errors.Is(err, os.ErrNotExist) {
			// An OS-evicted body is a cache miss. Only residency is cleared;
			// the caller recovers this row's exact attempt from its locator.
			if database != nil {
				if clearErr := db.ClearArtifactCacheBindings(database, []string{entry.StoredPath}); clearErr != nil {
					fmt.Fprintf(cmd.ErrOrStderr(), "Warning: missing artifact cache residency could not be reconciled: %v\n", clearErr)
				} else {
					entry.StoredPath = ""
				}
			}
			return err
		}
		if err != nil {
			return err
		}
		if !info.IsDir() && !info.Mode().IsRegular() {
			return fmt.Errorf("cached artifact is not a regular file or directory")
		}
		// A resident body must still describe the row it is bound to. A body
		// that contradicts its recorded identity is not the recorded output —
		// refusing it keeps a same-named file from another attempt (or any
		// external rewrite) from being served under this row's identity
		// (wb331). Unknown size (-1) and an absent digest stay distinct from
		// observed values: nothing is invented to force a verdict.
		if !info.IsDir() {
			if err := verifyCachedArtifactBody(entry, localPath, info); err != nil {
				return err
			}
		}
		dest, err := destFor(localPath)
		if err != nil {
			return err
		}
		if info.IsDir() {
			if dest == "-" {
				return fmt.Errorf("cannot stream directory artifact %q to stdout", entry.Path)
			}
			if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
				return err
			}
			staging, err := os.MkdirTemp(filepath.Dir(dest), "."+filepath.Base(dest)+".fetch-*")
			if err != nil {
				return err
			}
			defer os.RemoveAll(staging)
			body := filepath.Join(staging, "body")
			if err := artifacts.CopyLocalArtifactBody(localPath, body); err != nil {
				return err
			}
			content, err := dataloc.DigestPath(body)
			if err != nil {
				return err
			}
			if err := verifyRecordedArtifactBytes(entry, &db.ArtifactRemoteCopy{SizeBytes: -1}, content.SizeBytes, content.Hash); err != nil {
				return err
			}
			if err := publishStagedArtifactPath(body, dest); err != nil {
				return err
			}
		} else if dest == "-" {
			if err := copyToWriter(localPath, cmd.OutOrStdout()); err != nil {
				return err
			}
		} else if err := copyFile(localPath, dest); err != nil {
			return err
		}
		if database != nil && entry.SHA256 != "" {
			if err := db.RecordArtifactCacheAccess(database, entry.SHA256, time.Now().Unix()); err != nil {
				fmt.Fprintf(cmd.ErrOrStderr(), "Warning: artifact cache access could not be recorded: %v\n", err)
			}
		}
		if dest != "-" {
			fmt.Fprintf(cmd.OutOrStdout(), "Wrote %s\n", dest)
		}
		return nil
	})
}

// verifyCachedArtifactBody checks a resident regular-file body against the
// cache row's recorded size and digest before any byte reaches a destination.
// A row with no observed size (-1) or no digest skips that check rather than
// inventing one; zero means an observed empty body and is enforced.
func verifyCachedArtifactBody(entry *db.Artifact, localPath string, info os.FileInfo) error {
	if entry == nil {
		return nil
	}
	if entry.SizeBytes >= 0 && info.Size() != entry.SizeBytes {
		return fmt.Errorf("cached artifact %s identity mismatch: body is %d bytes, row recorded %d; refusing to serve bytes its own row does not describe",
			entry.Path, info.Size(), entry.SizeBytes)
	}
	if entry.SHA256 == "" {
		return nil
	}
	content, err := dataloc.DigestPath(localPath)
	if err != nil {
		return err
	}
	if !strings.EqualFold(entry.SHA256, content.Hash) {
		return fmt.Errorf("cached artifact %s identity mismatch: body digest %s differs from recorded %s; refusing to serve bytes its own row does not describe",
			entry.Path, content.Hash, entry.SHA256)
	}
	return nil
}

// sameArtifactRunID reports whether two optional run references name the same
// physical attempt. A nil reference is not interchangeable with a known one.
func sameArtifactRunID(a, b *int64) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return *a == *b
}

// artifactAttemptFence is the exact physical attempt an invocation selected
// with --attempt. runID is the job_attempts.id behind the attempt number, so
// every retrieval source can be fenced to one physical attempt; number is
// kept for messages. The zero value selects the default (unqualified)
// resolution policy.
type artifactAttemptFence struct {
	number int
	runID  int64
}

type artifactAttemptFenceKey struct{}

// withArtifactAttemptFence attaches a resolved --attempt selection to the
// command context, mirroring the shared retrieval-admission tracker: nested
// delivery calls and every member of `get --all` inherit one fence.
func withArtifactAttemptFence(ctx context.Context, fence artifactAttemptFence) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, artifactAttemptFenceKey{}, fence)
}

// artifactAttemptSelectionFrom reads the active fence from a command context.
func artifactAttemptSelectionFrom(ctx context.Context) artifactAttemptFence {
	if ctx == nil {
		return artifactAttemptFence{}
	}
	if fence, ok := ctx.Value(artifactAttemptFenceKey{}).(artifactAttemptFence); ok {
		return fence
	}
	return artifactAttemptFence{}
}

// setArtifactAttemptFence binds a resolved selection to cmd's context for the
// rest of the invocation.
func setArtifactAttemptFence(cmd *cobra.Command, fence artifactAttemptFence) {
	cmd.SetContext(withArtifactAttemptFence(cmd.Context(), fence))
}

// artifactAttemptSelectionForJob applies the same attempt-selection convention
// as `weft log`/`weft source`: attempt number 0 selects the default policy,
// a positive number selects exactly that recorded attempt (resolved to its
// physical run ID) and never falls back, and an unknown number is an error.
func artifactAttemptSelectionForJob(database *sql.DB, jobID int64, attemptNumber int) (artifactAttemptFence, error) {
	if attemptNumber < 0 {
		return artifactAttemptFence{}, usageErrorf("--attempt must be an attempt number (0 selects the default)")
	}
	if attemptNumber == 0 {
		return artifactAttemptFence{}, nil
	}
	attempts, err := db.ListAttempts(database, jobID)
	if err != nil {
		return artifactAttemptFence{}, fmt.Errorf("list attempts: %w", err)
	}
	if len(attempts) == 0 {
		return artifactAttemptFence{}, fmt.Errorf("job %s has no recorded attempts; --attempt %d cannot select one",
			ids.FormatJobID(jobID), attemptNumber)
	}
	for _, attempt := range attempts {
		if attempt.AttemptNumber == attemptNumber {
			return artifactAttemptFence{number: attemptNumber, runID: attempt.ID}, nil
		}
	}
	return artifactAttemptFence{}, fmt.Errorf("job %s has no attempt #%d (have attempts 1..%d); see `weft info %s --all-attempts`",
		ids.FormatJobID(jobID), attemptNumber, attempts[0].AttemptNumber, ids.FormatJobID(jobID))
}

// retrievalDestinationRunID selects the physical attempt a retrieval
// destination is scoped to: the explicit --attempt selection when present,
// otherwise the job's current recorded run.
func retrievalDestinationRunID(cmd *cobra.Command, job *db.Job) int64 {
	if fence := artifactAttemptSelectionFrom(cmd.Context()); fence.runID > 0 {
		return fence.runID
	}
	return artifactRunID(job)
}

// currentAttemptPublicationMatch resolves token against the job's current
// canonical attempt's publication manifest. Per-file readiness is the only
// evidence it needs: an individually ready artifact stays retrievable even
// when the attempt's overall drain later failed.
func currentAttemptPublicationMatch(database *sql.DB, job *db.Job, token string) attemptPublicationMatch {
	if database == nil || job == nil || job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return attemptPublicationMatch{}
	}
	cleaned := path.Clean(strings.TrimSpace(token))
	return recordedAttemptPublicationArtifact(database, job.ID, *job.LatestRunID, cleaned, cleaned)
}

// discloseSupersededArtifactProvenance announces on stderr — never on the
// raw stdout byte stream — that unqualified retrieval served bytes whose
// physical attempt is not the job's current canonical attempt. Explicit
// --attempt selection already names its attempt, so it is exempt.
func discloseSupersededArtifactProvenance(cmd *cobra.Command, job *db.Job, source artifactSource, runID *int64, relPath string) {
	if cmd == nil || job == nil || job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return
	}
	if artifactAttemptSelectionFrom(cmd.Context()).runID > 0 {
		return
	}
	if source == artifactSourceHost {
		// A pointer row dereferences into the completion-time snapshot of the
		// attempt that recorded it; the client-side row carries no attempt
		// identity, so claiming staleness would be speculation.
		return
	}
	if runID != nil && *runID == *job.LatestRunID {
		return
	}
	servedRun := "unknown"
	if runID != nil && *runID > 0 {
		servedRun = strconv.FormatInt(*runID, 10)
	}
	fmt.Fprintf(cmd.ErrOrStderr(),
		"Note: job %s artifact %q current_run=%d served_run=%s; default retrieval did not establish current-attempt provenance. Use --attempt to select an attempt explicitly.\n",
		ids.FormatJobID(job.ID), relPath, *job.LatestRunID, servedRun)
}

type attemptPublicationMatch struct {
	PayloadKey string
	Path       string
	Name       string
	RunID      int64
}

// recordedAttemptPublicationArtifact returns the ready publication row for a
// declared artifact of jobID (restricted to attempt runID when positive).
// Like the producer-need consumer in internal/ops, it accepts only rows whose
// state is ready and whose payload key lies under the producing attempt's
// own prefixes: pending/failed rows and foreign keys yield an empty match,
// so callers fall through to normal resolution instead of fetching a key
// that does not back this attempt's artifact (wb168).
func recordedAttemptPublicationArtifact(database *sql.DB, jobID, runID int64, artifactPath, name string) attemptPublicationMatch {
	if database == nil {
		return attemptPublicationMatch{}
	}
	cleanedRel := filepath.ToSlash(artifacts.LocalRelativePath(artifactPath))
	query := `
		SELECT apa.payload_key, COALESCE(apa.path, ''), COALESCE(apa.name, ''), ja.id
		FROM attempt_publication_artifacts apa
		JOIN job_attempts ja ON ja.id = apa.attempt_id
		WHERE ja.job_id = ?
		  AND (NOT EXISTS (
		    SELECT 1 FROM hedge_attempts ha
		    JOIN job_attempts hedged ON hedged.id = ha.attempt_id
		    WHERE hedged.job_id = ja.job_id
		  ) OR ja.id = (SELECT latest_run_id FROM job_status WHERE id = ja.job_id))`
	args := []any{jobID}
	if runID > 0 {
		query += ` AND ja.id = ?`
		args = append(args, runID)
	}
	query += `
		  AND (apa.name = ? OR apa.path = ? OR apa.path = ? OR apa.name = ?)
		  AND apa.state = ?
		  AND apa.payload_key IS NOT NULL AND apa.payload_key != ''
		ORDER BY apa.ready_at DESC, apa.sequence DESC LIMIT 1`
	args = append(args, name, artifactPath, cleanedRel, cleanedRel, db.PublicationStateReady)
	var match attemptPublicationMatch
	if err := database.QueryRow(query, args...).Scan(&match.PayloadKey, &match.Path, &match.Name, &match.RunID); err != nil {
		return attemptPublicationMatch{}
	}
	match.PayloadKey = strings.TrimSpace(match.PayloadKey)
	if !ops.PublishedKeyBelongsToAttempt(match.PayloadKey, jobID, match.RunID) {
		return attemptPublicationMatch{}
	}
	return match
}

func recordedAttemptPublicationPayloadKey(database *sql.DB, jobID, runID int64, artifactPath, name string) string {
	return recordedAttemptPublicationArtifact(database, jobID, runID, artifactPath, name).PayloadKey
}

// boundedCloudMetaContext applies the configured no-progress interval to one
// metadata request. Its failure leaves object presence and size unknown.
func boundedCloudMetaContext() (context.Context, context.CancelFunc) {
	if artifactTimeout <= 0 {
		return context.WithCancel(context.Background())
	}
	return context.WithTimeout(context.Background(), artifactTimeout)
}

// directCloudArtifactForToken resolves token to one R2 object without listing
// the job's prefixes: first through a ready, attempt-owned publication row,
// then through a declared output's convention key under the latest attempt.
// The object is HEAD-probed so the row carries its size; a confirmed-absent
// object yields no fast path, and a publication row whose probe fails keeps
// its key with an unknown size.
func directCloudArtifactForToken(database *sql.DB, store cloudOutputStore, job *db.Job, token string) (resolvedArtifact, bool) {
	if job == nil {
		return resolvedArtifact{}, false
	}
	cleaned := path.Clean(strings.TrimSpace(token))
	if database != nil && job.LatestRunID != nil {
		// The direct path may not let publication recency outrank attempt
		// authority. Older attempts remain eligible through the shared
		// resolver's normal candidate order if this attempt has no usable row.
		match := recordedAttemptPublicationArtifact(database, job.ID, *job.LatestRunID, cleaned, cleaned)
		if match.PayloadKey != "" {
			sizeCtx, sizeCancel := boundedCloudMetaContext()
			size, err := store.ObjectSize(sizeCtx, match.PayloadKey)
			sizeCancel()
			if err == nil && size < 0 {
				return resolvedArtifact{}, false
			}
			rel := match.Path
			if rel == "" {
				rel = cleaned
			}
			runID := match.RunID
			return directCloudRow(match.Name, rel, match.PayloadKey, &runID, size, err == nil), true
		}
	}

	hasDeclaration := false
	for _, ref := range runner.DeclaredOutputRefs(job.Outputs, job.Produces) {
		if p, ok := runner.FilesystemOutputRefPath(ref); ok {
			if path.Clean(strings.TrimSpace(p)) == cleaned {
				hasDeclaration = true
				break
			}
		}
	}
	if !hasDeclaration {
		return resolvedArtifact{}, false
	}

	runID := job.LatestRunID
	if runID == nil {
		return resolvedArtifact{}, false
	}

	keyCandidate := r2keys.JobAttemptOutputsPrefix(job.ID, *runID) + cleaned
	sizeCtx, sizeCancel := boundedCloudMetaContext()
	size, err := store.ObjectSize(sizeCtx, keyCandidate)
	sizeCancel()
	if err != nil || size < 0 {
		return resolvedArtifact{}, false
	}
	return directCloudRow("", cleaned, keyCandidate, runID, size, true), true
}

func directCloudRow(name, rel, key string, runID *int64, size int64, sizeKnown bool) resolvedArtifact {
	if !sizeKnown {
		size = -1
	}
	return resolvedArtifact{
		Name:        name,
		DisplayPath: rel,
		RelPath:     rel,
		SizeBytes:   size,
		sizeKnown:   sizeKnown,
		Source:      artifactSourceCloud,
		RunID:       runID,
		cloudFile: &runner.OutputFile{
			RelPath:   rel,
			R2Key:     key,
			SizeBytes: size,
		},
	}
}

// deliverArtifactToken retrieves the artifact named token for one job and
// writes it to its destination (stream forces stdout, as `cat` does).
//
// With an explicit --attempt selection (artifactAttemptFence on the command
// context), retrieval is fenced to exactly that physical attempt and a miss
// refuses; see deliverArtifactTokenForAttempt.
//
// Default (unqualified) resolution order:
//  1. The local artifact cache (db.FindArtifactByNameOrPath) — serving
//     cached bytes must not depend on R2 reachability. For terminal jobs, a
//     cache row captured before job end yields to a same-path cloud row so
//     final overwrites beat incremental snapshots. Cache rows from another
//     or unknown physical attempt yield to the current attempt's ready
//     publication, even if its global drain failed (wb331). The current
//     attempt's resident post-end copy remains usable offline. Superseded
//     bytes announce their provenance on stderr without changing raw stdout.
//  2. The shared resolver (resolveJobArtifacts): the same materialized rows
//     `artifact list` prints, matched with the same matcher, each carrying
//     its own retrieval handle — so any spelling list printed resolves here
//     identically.
//  3. An on-demand sync from the job's inventory host, for outputs no
//     listing source has recorded yet.
//
// A row that matches but whose transfer fails surfaces the transfer's real
// cause; "not found" is reported only when every source misses (wb20).
func deliverArtifactToken(cmd *cobra.Command, database *sql.DB, jobID int64, job *db.Job, token string, multiple, stream bool) error {
	if strings.HasPrefix(token, "payload:") {
		if artifactAttemptSelectionFrom(cmd.Context()).runID > 0 {
			return fmt.Errorf("payload %q is a logical-job-scoped input with no attempt identity; --attempt cannot select one",
				strings.TrimPrefix(token, "payload:"))
		}
		return deliverPayloadToken(cmd, database, jobID, strings.TrimPrefix(token, "payload:"), multiple, stream)
	}
	tracker, ownsMaintenance := trackArtifactRetrievalAdmission(cmd)
	if ownsMaintenance {
		defer enforceArtifactCacheAfterRetrieval(database, tracker)
	}
	if err := externalArtifactUnsupported(job); err != nil {
		return err
	}
	destFor := func(source string) (string, error) {
		if stream {
			return "-", nil
		}
		return resolveArtifactOutputPathForJob(source, artifactOutput, jobID, retrievalDestinationRunID(cmd, job), multiple)
	}

	// An explicit --attempt selection is a strict fence: registry, cache,
	// publication manifest, and R2 are all restricted to that one physical
	// attempt, and a miss refuses rather than falling back (wb331).
	if fence := artifactAttemptSelectionFrom(cmd.Context()); fence.runID > 0 {
		return deliverArtifactTokenForAttempt(cmd, database, jobID, job, token, destFor, fence)
	}

	var cachedEntry *db.Artifact
	var registeredEntry *db.Artifact
	if database != nil {
		entry, err := db.FindArtifactByNameOrPath(database, jobID, token)
		if err == nil {
			registeredEntry = entry
			if localPath, pathErr := artifacts.LocalCachePathFromStored(entry.StoredPath); pathErr == nil {
				if _, statErr := os.Stat(localPath); statErr == nil {
					cachedEntry = entry
				} else if !errors.Is(statErr, os.ErrNotExist) {
					return fmt.Errorf("job %s: %w", ids.FormatJobID(jobID), statErr)
				}
			}
		} else if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, sql.ErrNoRows) {
			return fmt.Errorf("job %s: %w", ids.FormatJobID(jobID), err)
		}
	}

	r2Client := buildArtifactR2Client()
	isLiveJob := job != nil && job.EndTime == nil && !db.IsTerminalStatus(job.Status)
	currentPublication := currentAttemptPublicationMatch(database, job, token)
	if currentPublication.PayloadKey != "" && r2Client == nil &&
		(cachedEntry == nil || job == nil || !sameArtifactRunID(cachedEntry.JobRunID, job.LatestRunID) ||
			cachedArtifactMayPredateFinalUpload(cachedEntry, job)) {
		return fmt.Errorf("job %s: current-attempt publication cannot be retrieved: %w", ids.FormatJobID(jobID), errR2NotConfigured)
	}
	if registeredEntry != nil && !isLiveJob {
		// Ready publication displaces other-attempt cache rows regardless of
		// capture time. The current attempt's own post-end cache retains the
		// offline fast path; pre-end captures still yield to final overwrites.
		differentPublishedAttempt := currentPublication.PayloadKey != "" &&
			!sameArtifactRunID(registeredEntry.JobRunID, job.LatestRunID)
		if (cachedEntry != nil && cachedArtifactMayPredateFinalUpload(cachedEntry, job) || differentPublishedAttempt) && r2Client != nil {
			if directArt, ok := directCloudArtifactForToken(database, r2Client, job, token); ok && canonicalArtifactRelPath(directArt.RelPath) == canonicalArtifactRelPath(registeredEntry.Path) {
				deliverErr := deliverResolvedArtifact(cmd, database, r2Client, job, directArt, destFor)
				if deliverErr == nil {
					return nil
				}
				if !errors.Is(deliverErr, r2resolve.ErrArtifactMissing) && !r2.IsNotFound(deliverErr) {
					return fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), deliverErr)
				}
			}
			resolution, err := resolveJobArtifacts(database, r2Client, job)
			if err != nil {
				return fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), err)
			}
			if cloudArt, ok := matchingSamePathCloudArtifact(resolution.rows, token, registeredEntry.Path); ok {
				deliverErr := deliverResolvedArtifact(cmd, database, r2Client, job, cloudArt, destFor)
				if deliverErr == nil {
					discloseSupersededArtifactProvenance(cmd, job, cloudArt.Source, cloudArt.RunID, cloudArt.RelPath)
					return nil
				}
				if !errors.Is(deliverErr, r2resolve.ErrArtifactMissing) && !r2.IsNotFound(deliverErr) {
					return fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), deliverErr)
				}
			}
		}
	}
	if cachedEntry != nil && !isLiveJob {
		if serveErr := serveCachedArtifactOrRecover(cmd, database, r2Client, job, cachedEntry, destFor); serveErr != nil {
			return fmt.Errorf("job %s: %w", ids.FormatJobID(jobID), serveErr)
		}
		discloseSupersededArtifactProvenance(cmd, job, artifactSourceCache, cachedEntry.JobRunID, cachedEntry.Path)
		return nil
	}
	if registeredEntry != nil && cachedEntry == nil {
		registered := cacheResolvedRows([]db.Artifact{*registeredEntry})[0]
		deliverErr := deliverResolvedArtifact(cmd, database, r2Client, job, registered, destFor)
		if deliverErr == nil {
			discloseSupersededArtifactProvenance(cmd, job, artifactSourceCache, registeredEntry.JobRunID, registeredEntry.Path)
			return nil
		}
		var recordedErr *recordedArtifactCopyError
		if errors.As(deliverErr, &recordedErr) {
			return fmt.Errorf("job %s: %w", ids.FormatJobID(jobID), deliverErr)
		}
		if !errors.Is(deliverErr, os.ErrNotExist) && !errors.Is(deliverErr, r2resolve.ErrArtifactMissing) && !r2.IsNotFound(deliverErr) {
			return fmt.Errorf("job %s: %w", ids.FormatJobID(jobID), deliverErr)
		}
	}
	if job == nil {
		return fmt.Errorf("artifact %q not found for job %s", token, ids.FormatJobID(jobID))
	}

	if r2Client != nil {
		if directArt, ok := directCloudArtifactForToken(database, r2Client, job, token); ok {
			deliverErr := deliverResolvedArtifact(cmd, database, r2Client, job, directArt, destFor)
			if deliverErr == nil {
				return nil
			}
			if !errors.Is(deliverErr, r2resolve.ErrArtifactMissing) && !r2.IsNotFound(deliverErr) {
				return fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), deliverErr)
			}
		}
	}

	resolution, err := resolveJobArtifacts(database, r2Client, job)
	if err != nil {
		return fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), err)
	}
	hostSyncRan := false
	for _, art := range resolution.rows {
		if !art.matchesToken(token) {
			continue
		}
		if art.Source == artifactSourceHost {
			hostSyncRan = true
		}
		deliverErr := deliverResolvedArtifact(cmd, database, r2Client, job, art, destFor)
		if deliverErr == nil {
			discloseSupersededArtifactProvenance(cmd, job, art.Source, art.RunID, art.RelPath)
			return nil
		}
		var recordedErr *recordedArtifactCopyError
		if errors.As(deliverErr, &recordedErr) {
			return fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), deliverErr)
		}
		if art.Source == artifactSourceCache && errors.Is(deliverErr, os.ErrNotExist) {
			continue // stale local cache row; try cloud/host matches
		}
		if errors.Is(deliverErr, r2resolve.ErrArtifactMissing) || r2.IsNotFound(deliverErr) {
			continue // the listing row went stale; try the next match
		}
		return fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), deliverErr)
	}

	if !hostSyncRan {
		synced, syncErr := syncArtifactOnDemand(job, token)
		if syncErr != nil {
			return fmt.Errorf("artifact %q not cached for job %s, and sync from %s failed: %w",
				token, ids.FormatJobID(job.ID), job.Host, syncErr)
		}
		if synced != nil {
			if serveErr := deliverResolvedArtifact(cmd, database, r2Client, job, cacheResolvedRows([]db.Artifact{*synced})[0], destFor); serveErr != nil {
				return fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), serveErr)
			}
			return nil
		}
	}
	if cachedEntry != nil {
		if serveErr := serveCachedArtifactOrRecover(cmd, database, r2Client, job, cachedEntry, destFor); serveErr != nil {
			return fmt.Errorf("job %s: %w", ids.FormatJobID(job.ID), serveErr)
		}
		discloseSupersededArtifactProvenance(cmd, job, artifactSourceCache, cachedEntry.JobRunID, cachedEntry.Path)
		return nil
	}
	return errors.New(artifactNotFoundMessage(job, token, r2Client != nil, resolution.r2ListErr != nil))
}

// serveCachedArtifactOrRecover serves a resident cache body. A body that the
// OS evicted after it was observed is a cache miss, not an absent output: the
// row's exact recorded attempt is recovered from its remote locator, and no
// other attempt or working directory is consulted.
func serveCachedArtifactOrRecover(cmd *cobra.Command, database *sql.DB, r2Client cloudOutputStore, job *db.Job, entry *db.Artifact, destFor func(string) (string, error)) error {
	err := serveCachedArtifact(cmd, database, entry, destFor)
	if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return deliverRecordedArtifactCopy(cmd, database, r2Client, job, entry, destFor, err)
}

// deliverArtifactTokenForAttempt retrieves token from exactly one physical
// attempt — the job_attempts row that --attempt N named. The selection is a
// strict fence across every retrieval source:
//
//  1. The attempt's own ready publication row, when its payload key lies
//     under the attempt's own prefixes (foreign keys never deliver, wb168).
//  2. The attempt's own registered cache rows (exact attempt attribution;
//     unknown-attribution rows cannot prove they belong to this attempt and
//     are excluded) and the attempt's own R2 prefixes, matched with the
//     shared matcher. Cache bodies are validated against their recorded
//     identity before any byte is served.
//  3. Nothing else. A miss refuses: retrieval never falls back to another
//     run, never fabricates success, and never runs the on-demand host sync,
//     which can only serve the job's selected recorded run (wb331).
//
// Cache-source rows also recover their exact recorded locator on a body miss
// (deliverRecordedArtifactCopy); that recovery stays inside the attempt by
// construction.
func deliverArtifactTokenForAttempt(cmd *cobra.Command, database *sql.DB, jobID int64, job *db.Job, token string, destFor func(string) (string, error), fence artifactAttemptFence) error {
	runID := fence.runID
	cleaned := path.Clean(strings.TrimSpace(token))

	// externalArtifactUnsupported already refused SkyPilot-backed jobs before
	// dispatch, so this store is the ordinary retrieval client.
	r2Client := buildArtifactR2Client()

	// 1. The attempt's own ready publication.
	if database != nil && r2Client != nil {
		if match := recordedAttemptPublicationArtifact(database, jobID, runID, cleaned, cleaned); match.PayloadKey != "" && match.RunID == runID {
			sizeCtx, sizeCancel := boundedCloudMetaContext()
			size, sizeErr := r2Client.ObjectSize(sizeCtx, match.PayloadKey)
			sizeCancel()
			// A confirmed-absent payload yields no fast path; a failed probe
			// keeps the key with an unknown size, mirroring the default route.
			if !(sizeErr == nil && size < 0) {
				rel := match.Path
				if rel == "" {
					rel = cleaned
				}
				run := runID
				direct := directCloudRow(match.Name, rel, match.PayloadKey, &run, size, sizeErr == nil)
				if deliverErr := deliverResolvedArtifact(cmd, database, r2Client, job, direct, destFor); deliverErr != nil {
					if !errors.Is(deliverErr, r2resolve.ErrArtifactMissing) && !r2.IsNotFound(deliverErr) {
						return fmt.Errorf("job %s attempt #%d: %w", ids.FormatJobID(jobID), fence.number, deliverErr)
					}
				} else {
					return nil
				}
			}
		}
	}

	// 2. The attempt's own cache rows and R2 prefixes.
	var rows []resolvedArtifact
	var r2ListErr error
	if database != nil {
		entries, err := db.ListArtifactsByRun(database, runID)
		if err != nil {
			return fmt.Errorf("list attempt #%d artifacts: %w", fence.number, err)
		}
		for _, entry := range entries {
			if entry.JobID != jobID {
				continue
			}
			rows = append(rows, cacheResolvedRows([]db.Artifact{entry})[0])
		}
	}
	if r2Client != nil {
		files, listErr := listCloudOutputFilesForRuns(r2Client, jobID, []int64{runID})
		r2ListErr = listErr
		for _, f := range files {
			file := f
			run := runID
			rows = append(rows, resolvedArtifact{
				DisplayPath: file.RelPath,
				RelPath:     file.RelPath,
				SizeBytes:   file.SizeBytes,
				sizeKnown:   true,
				Source:      artifactSourceCloud,
				RunID:       &run,
				cloudFile:   &file,
			})
		}
	}
	for _, art := range rows {
		if !art.matchesToken(token) {
			continue
		}
		deliverErr := deliverResolvedArtifact(cmd, database, r2Client, job, art, destFor)
		if deliverErr == nil {
			return nil
		}
		var recordedErr *recordedArtifactCopyError
		if errors.As(deliverErr, &recordedErr) {
			return fmt.Errorf("job %s attempt #%d: %w", ids.FormatJobID(jobID), fence.number, deliverErr)
		}
		if art.Source == artifactSourceCache && errors.Is(deliverErr, os.ErrNotExist) {
			continue // non-resident row; its locator recovery already failed fenced
		}
		if errors.Is(deliverErr, r2resolve.ErrArtifactMissing) || r2.IsNotFound(deliverErr) {
			continue // the listing row went stale within this attempt
		}
		return fmt.Errorf("job %s attempt #%d: %w", ids.FormatJobID(jobID), fence.number, deliverErr)
	}

	// 3. Refuse. Unqualified retrieval keeps its superseded-run recovery, but
	// an explicit selection never substitutes another attempt's bytes.
	checked := []string{"the attempt's registered cache rows"}
	if r2Client != nil {
		if r2ListErr != nil {
			checked = append(checked, "the attempt's R2 prefixes (listing failed; status unknown)")
		} else {
			checked = append(checked, "the attempt's R2 prefixes")
		}
	}
	msg := fmt.Sprintf("artifact %q not found in attempt #%d (run %d) of job %s (checked %s)",
		token, fence.number, runID, ids.FormatJobID(jobID), strings.Join(checked, ", "))
	if r2ListErr != nil {
		msg += "; the R2 listing failed, so availability within this attempt is unknown"
	}
	msg += "; --attempt never serves another attempt's bytes"
	if job != nil && job.HasInventoryHost() {
		msg += "; on-demand host sync serves only the job's selected recorded run, so it was not attempted here"
	}
	return errors.New(msg)
}

func deliverPayloadToken(cmd *cobra.Command, database *sql.DB, jobID int64, name string, multiple, stream bool) error {
	if err := artifacts.ValidatePayloadName(name); err != nil {
		return err
	}
	payload, err := db.GetJobPayload(database, jobID, name)
	if err != nil {
		if errors.Is(err, db.ErrJobPayloadNotFound) {
			return fmt.Errorf("payload %q not found for job %s", name, ids.FormatJobID(jobID))
		}
		return err
	}
	dest := "-"
	if !stream {
		job, err := db.GetJobByID(database, jobID)
		if err != nil {
			return err
		}
		dest, err = resolveArtifactOutputPathForJob(name, artifactOutput, jobID, artifactRunID(job), multiple)
		if err != nil {
			return err
		}
	}
	// An accepted packet's verified local body (a legacy capture or a
	// handed-off stage) remains a retrieval source: reading it needs no R2,
	// and retrieval never removes or rewrites it.
	local, localState := artifacts.OpenVerifiedPayloadBody(payload.StoredPath, payload.SizeBytes, payload.SHA256)
	if local != nil {
		defer local.Close()
		return deliverPayloadBody(cmd, local, dest)
	}
	store := buildArtifactR2Client()
	if store == nil {
		return fmt.Errorf("payload %q is not available locally (%s) and R2 is not configured", name, localState)
	}
	return deliverRemotePayload(cmd, database, store, payload, dest)
}

// deliverRemotePayload fetches a payload object into this retrieval's owned
// stage, verifies size and SHA-256 before any byte reaches the destination,
// and releases the stage on success, error, and writer failure. Nothing is
// kept in the data root afterwards: retrieval is not a cache.
func deliverRemotePayload(cmd *cobra.Command, database *sql.DB, store cloudOutputStore, payload *db.JobPayload, dest string) error {
	stage, body, err := artifacts.BeginPayloadStage(artifacts.PayloadStageDownload)
	if err != nil {
		return fmt.Errorf("stage payload %q download: %w", payload.Name, err)
	}
	// Staging accumulated, so this retrieval pays one bounded collection
	// pass (after its own stage is released; deferred calls run LIFO).
	remote, _ := store.(artifacts.PayloadRemote)
	defer runPayloadStagingSweep(context.Background(), database, remote, cmd.ErrOrStderr())
	defer func() {
		if releaseErr := stage.Release(); releaseErr != nil {
			fmt.Fprintf(cmd.ErrOrStderr(), "Warning: payload download staging was not removed: %v\n", releaseErr)
		}
	}()
	hash := sha256.New()
	limited := &payloadSizeLimitWriter{w: io.MultiWriter(body, hash), remaining: payload.SizeBytes}
	n, downloadErr := store.DownloadObjectToWriterWithIdleTimeout(context.Background(), payload.R2Key, limited, artifactTimeout)
	closeErr := body.Close()
	if limited.exceeded {
		return fmt.Errorf("payload %q failed size or SHA-256 verification", payload.Name)
	}
	if downloadErr != nil {
		return fmt.Errorf("download payload %q: %w", payload.Name, downloadErr)
	}
	if closeErr != nil {
		return fmt.Errorf("stage payload %q download: %w", payload.Name, closeErr)
	}
	if n != payload.SizeBytes || fmt.Sprintf("%x", hash.Sum(nil)) != payload.SHA256 {
		return fmt.Errorf("payload %q failed size or SHA-256 verification", payload.Name)
	}
	if dest == "-" {
		return copyToWriter(stage.Path, cmd.OutOrStdout())
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	// The verified stage becomes the destination without a second copy
	// when both are on one filesystem.
	if renameErr := os.Rename(stage.Path, dest); renameErr != nil {
		staged, openErr := os.Open(stage.Path)
		if openErr != nil {
			return openErr
		}
		defer staged.Close()
		return deliverPayloadBody(cmd, staged, dest)
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Wrote %s\n", dest)
	return nil
}

// deliverPayloadBody writes verified payload bytes to stdout ("-") or to an
// owner-private destination file, replacing it atomically.
func deliverPayloadBody(cmd *cobra.Command, body io.Reader, dest string) error {
	if dest == "-" {
		_, err := io.Copy(cmd.OutOrStdout(), body)
		return err
	}
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	tmp := dest + ".part"
	out, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, body)
	syncErr := error(nil)
	if copyErr == nil {
		syncErr = out.Sync()
	}
	closeErr := out.Close()
	if err := errors.Join(copyErr, syncErr, closeErr); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, dest); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Wrote %s\n", dest)
	return nil
}

// payloadSizeLimitWriter refuses bytes beyond the recorded payload size, so
// an oversized or wrong remote object is rejected without staging all of it.
type payloadSizeLimitWriter struct {
	w         io.Writer
	remaining int64
	exceeded  bool
}

func (l *payloadSizeLimitWriter) Write(p []byte) (int, error) {
	if int64(len(p)) > l.remaining {
		l.exceeded = true
		return 0, fmt.Errorf("payload object is larger than its recorded size")
	}
	n, err := l.w.Write(p)
	l.remaining -= int64(n)
	return n, err
}

// cachedArtifactMayPredateFinalUpload reports that a terminal job's cache row
// was captured at or before job end, so a same-path final upload may supersede
// it. Capture time is a heuristic, not physical-attempt identity: a row
// fetched after job end for a superseded attempt passes this check, which is
// why default precedence also consults the current attempt's publication
// manifest (wb331).
func cachedArtifactMayPredateFinalUpload(entry *db.Artifact, job *db.Job) bool {
	return entry != nil && job != nil && job.EndTime != nil && entry.CreatedAt > 0 && entry.CreatedAt <= *job.EndTime
}

func matchingSamePathCloudArtifact(rows []resolvedArtifact, token, cachedPath string) (resolvedArtifact, bool) {
	cachedCanon := canonicalArtifactRelPath(cachedPath)
	for _, art := range rows {
		if art.Source != artifactSourceCloud || !art.matchesToken(token) {
			continue
		}
		if canonicalArtifactRelPath(art.RelPath) == cachedCanon {
			return art, true
		}
	}
	return resolvedArtifact{}, false
}

// canonicalArtifactRelPath strips the ambiguous "artifacts/" display prefix:
// it normally marks the artifact-files prefix in listings, but a job can also
// write a literal artifacts/ directory under output/. Comparisons between
// listed paths, cached paths, and user tokens should compare this canonical
// form (in addition to the raw spelling where it matters).
func canonicalArtifactRelPath(relPath string) string {
	return strings.TrimPrefix(relPath, "artifacts/")
}

// cloudFileMatchesToken reports whether a listed cloud output file matches a
// user-supplied token: full path, basename, or path suffix, with the
// "artifacts/" display prefix stripped from both sides where applicable.
func cloudFileMatchesToken(relPath, token string) bool {
	canonPath := canonicalArtifactRelPath(relPath)
	canonToken := canonicalArtifactRelPath(token)
	if canonPath == canonToken {
		return true
	}
	if filepath.Base(relPath) == token {
		return true
	}
	return strings.HasSuffix(relPath, "/"+token) || strings.HasSuffix(canonPath, "/"+canonToken)
}

type cloudOutputDownloader interface {
	DownloadObjectToWriterWithIdleTimeout(context.Context, string, io.Writer, time.Duration) (int64, error)
	DownloadObjectToFileWithIdleTimeout(context.Context, string, string, time.Duration) (int64, error)
}

type cloudOutputLister interface {
	ListObjects(context.Context, string) ([]r2.ObjectInfo, error)
}

type cloudOutputStore interface {
	cloudOutputDownloader
	cloudOutputLister
	ObjectExists(context.Context, string) (bool, error)
	// ObjectSize HEADs key: its size when present, -1 when confirmed absent.
	ObjectSize(context.Context, string) (int64, error)
}

// downloadSingleCloudFileToPath resolves the listed file to a concrete R2 key
// and downloads it once. Resolution failures and transfer failures are
// distinct: a missing object surfaces as r2resolve.ErrArtifactMissing, while
// a stalled or interrupted transfer surfaces with its real cause (it must
// never be reported as "not found" — see wb20).
func downloadSingleCloudFileToPathWithHash(cmd *cobra.Command, database *sql.DB, r2Client cloudOutputStore, job *db.Job, f runner.OutputFile, dest string, showProgress bool) (int64, string, error) {
	key := f.R2Key
	if key == "" {
		keyCtx, keyCancel := boundedCloudMetaContext()
		var keyErr error
		key, keyErr = resolveCloudOutputKey(keyCtx, database, r2Client, job, f.RelPath)
		keyCancel()
		if keyErr != nil {
			return 0, "", keyErr
		}
	}
	if dest == "-" {
		return downloadCloudKeyToWriterWithHash(r2Client, key, cmd.OutOrStdout(), artifactTimeout)
	}
	var status *statusLine
	if showProgress && f.SizeBytes >= downloadProgressThresholdBytes {
		status = newStatusLine(cmd.ErrOrStderr())
	}
	h := sha256.New()
	n, err := downloadCloudKeyToPathAtomicWithHash(r2Client, key, dest, artifactTimeout, status, f.RelPath, f.SizeBytes, h)
	if err != nil {
		return 0, "", fmt.Errorf("download %s from R2: %w", key, err)
	}
	return n, fmt.Sprintf("%x", h.Sum(nil)), nil
}

func downloadSingleCloudFileToWriterWithHash(database *sql.DB, r2Client cloudOutputStore, job *db.Job, f runner.OutputFile, dst io.Writer) (int64, string, error) {
	key := f.R2Key
	if key == "" {
		keyCtx, keyCancel := boundedCloudMetaContext()
		var keyErr error
		key, keyErr = resolveCloudOutputKey(keyCtx, database, r2Client, job, f.RelPath)
		keyCancel()
		if keyErr != nil {
			return 0, "", keyErr
		}
	}
	return downloadCloudKeyToWriterWithHash(r2Client, key, dst, artifactTimeout)
}

func downloadCloudKeyToWriterWithHash(r2Client cloudOutputDownloader, key string, dst io.Writer, idleTimeout time.Duration) (int64, string, error) {
	h := sha256.New()
	n, err := r2Client.DownloadObjectToWriterWithIdleTimeout(context.Background(), key, io.MultiWriter(dst, h), idleTimeout)
	if err != nil {
		return n, "", fmt.Errorf("download %s from R2: %w", key, err)
	}
	return n, fmt.Sprintf("%x", h.Sum(nil)), nil
}

func downloadSingleCloudFileToPath(cmd *cobra.Command, database *sql.DB, r2Client cloudOutputStore, job *db.Job, f runner.OutputFile, dest string, showProgress bool) error {
	_, _, err := downloadSingleCloudFileToPathWithHash(cmd, database, r2Client, job, f, dest, showProgress)
	return err
}

// resolveCloudOutputKey maps a listed/display rel path to a concrete R2 key
// via the shared resolution policy (latest run, run zero, then runs
// discovered in R2 — the superseded-attempt case). The "artifacts/" display
// prefix is ambiguous: it normally marks the artifact-files prefix, but a
// job can also write a literal artifacts/ directory under output/. The
// trimmed spelling is probed first (the common case), then the raw one.
func resolveCloudOutputKey(ctx context.Context, database *sql.DB, store cloudOutputStore, job *db.Job, relPath string) (string, error) {
	rels := []string{relPath}
	if trimmed := canonicalArtifactRelPath(relPath); trimmed != relPath {
		rels = []string{trimmed, relPath}
	}
	var lastMissing error
	for _, rel := range rels {
		key, err := r2resolve.NeedR2Key(ctx, store, database, job.ID, job.LatestRunID, rel)
		if err == nil {
			return key, nil
		}
		if !errors.Is(err, r2resolve.ErrArtifactMissing) {
			return "", err
		}
		lastMissing = err
	}
	return "", lastMissing
}

// downloadCloudOutputFiles downloads all cloud output files for a job.
func downloadCloudOutputFiles(cmd *cobra.Command, database *sql.DB, r2Client cloudOutputStore, job *db.Job, files []runner.OutputFile, multiple bool) (int, error) {
	if len(files) == 0 {
		return 0, nil
	}
	if r2Client == nil {
		return 0, errR2NotConfigured
	}
	parallel := artifactParallel
	if parallel <= 0 {
		parallel = 1
	}
	if parallel > len(files) {
		parallel = len(files)
	}

	type result struct {
		file runner.OutputFile
		dest string
		err  error
	}
	jobs := make(chan runner.OutputFile)
	results := make(chan result, len(files))
	destRunID := retrievalDestinationRunID(cmd, job)
	for i := 0; i < parallel; i++ {
		go func() {
			for f := range jobs {
				dest, err := resolveArtifactOutputPathForAll(f.RelPath, artifactOutput, job.ID, destRunID, multiple)
				if err == nil {
					err = downloadSingleCloudFileToPath(cmd, database, r2Client, job, f, dest, false)
				}
				results <- result{file: f, dest: dest, err: err}
			}
		}()
	}
	go func() {
		for _, f := range files {
			jobs <- f
		}
		close(jobs)
	}()

	var errorsList []string
	var downloaded int
	for range files {
		res := <-results
		if res.err != nil {
			errorsList = append(errorsList, fmt.Sprintf("download %s: %v", res.file.RelPath, res.err))
			continue
		}
		downloaded++
		var servedRun *int64
		if runID := r2keys.ExtractRunID(res.file.R2Key); runID > 0 {
			servedRun = &runID
		}
		discloseSupersededArtifactProvenance(cmd, job, artifactSourceCloud, servedRun, res.file.RelPath)
		if res.dest != "-" {
			fmt.Fprintf(cmd.OutOrStdout(), "Wrote %s\n", res.dest)
		}
	}
	if len(errorsList) > 0 {
		return downloaded, errors.New(strings.Join(errorsList, "; "))
	}
	return downloaded, nil
}

// fetchAllArtifactsForJobs delivers every artifact `weft artifact list`
// would print for each job, through the same resolver (contract:
// ArtifactResolution / rule ArtifactListGetConsistency in
// specs/job-lifecycle.allium), deduplicated per dedupeResolvedForAll.
func fetchAllArtifactsForJobs(cmd *cobra.Command, jobIDs []int64) error {
	database, err := db.OpenForReading()
	if err != nil {
		return err
	}
	defer database.Close()
	tracker, ownsMaintenance := trackArtifactRetrievalAdmission(cmd)
	if ownsMaintenance {
		defer enforceArtifactCacheAfterRetrieval(database, tracker)
	}

	r2Client := buildArtifactR2Client()

	var errorsList []string
	for _, jobID := range jobIDs {
		job, jobErr := db.GetJobByID(database, jobID)
		if jobErr != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: get job: %v", ids.FormatJobID(jobID), jobErr))
			continue
		}
		fence, fenceErr := artifactAttemptSelectionForJob(database, jobID, artifactAttempt)
		if fenceErr != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), fenceErr))
			continue
		}
		setArtifactAttemptFence(cmd, fence)
		resolution, resolveErr := resolveAllArtifactRows(database, r2Client, jobID, job, fence)
		if resolveErr != nil {
			errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), resolveErr))
			continue
		}

		if fence.runID == 0 && job != nil && job.HasInventoryHost() && rowsNeedHostSync(resolution.rows) {
			// Outputs may exist only on the job's host: sync at most once per
			// job, then re-resolve so host-pointer rows become cache rows.
			// An explicit attempt fence skips this: the host route serves only
			// the job's selected recorded run and cannot prove the selected
			// attempt's identity.
			if _, syncErr := syncArtifactOnDemand(job, ""); syncErr != nil {
				errorsList = append(errorsList, fmt.Sprintf("job %s: sync from %s: %v", ids.FormatJobID(jobID), job.Host, syncErr))
				continue
			}
			if resolution, resolveErr = resolveAllArtifactRows(database, r2Client, jobID, job, fence); resolveErr != nil {
				errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), resolveErr))
				continue
			}
		}
		rows, r2ListErr := resolution.rows, resolution.r2ListErr
		if r2ListErr != nil {
			// R2 listing failed: the cloud file set is incomplete, so `get --all`
			// must not silently omit R2-only files and exit 0. Record the error
			// (which forces a non-zero exit) but still deliver what did resolve.
			errorsList = append(errorsList, fmt.Sprintf("job %s: R2 listing failed, some cloud artifacts may be missing: %v", ids.FormatJobID(jobID), r2ListErr))
		}

		if len(rows) == 0 {
			if r2ListErr != nil {
				// Already recorded in errorsList; don't claim a confident "none".
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s: R2 listing failed; artifact availability could not be confirmed\n", ids.FormatJobID(jobID))
			} else if fence.runID > 0 {
				errorsList = append(errorsList, fmt.Sprintf("job %s: no artifacts found in attempt #%d (run %d)", ids.FormatJobID(jobID), fence.number, fence.runID))
			} else {
				fmt.Fprintf(cmd.OutOrStdout(), "Job %s: no artifacts found\n", ids.FormatJobID(jobID))
			}
			continue
		}

		multiple := len(rows) > 1 || len(jobIDs) > 1
		destRunID := retrievalDestinationRunID(cmd, job)
		var cloudFiles []runner.OutputFile
		for _, art := range rows {
			if art.Source == artifactSourceCloud {
				cloudFiles = append(cloudFiles, *art.cloudFile)
				continue
			}
			dest, destErr := resolveArtifactOutputPathForAll(art.DisplayPath, artifactOutput, jobID, destRunID, multiple)
			if destErr != nil {
				return destErr
			}
			destFor := func(string) (string, error) { return dest, nil }
			if deliverErr := deliverResolvedArtifact(cmd, database, r2Client, job, art, destFor); deliverErr != nil {
				errorsList = append(errorsList, fmt.Sprintf("job %s artifact %q: %v", ids.FormatJobID(jobID), art.DisplayPath, deliverErr))
			} else {
				discloseSupersededArtifactProvenance(cmd, job, art.Source, art.RunID, art.RelPath)
			}
		}
		if len(cloudFiles) > 0 {
			if _, dlErr := downloadCloudOutputFiles(cmd, database, r2Client, job, cloudFiles, multiple); dlErr != nil {
				errorsList = append(errorsList, fmt.Sprintf("job %s: %v", ids.FormatJobID(jobID), dlErr))
			}
		}
	}

	if len(errorsList) > 0 {
		return fmt.Errorf("errors: %s", strings.Join(errorsList, "; "))
	}
	return nil
}

// rowsNeedHostSync reports whether `get --all` should run the one-per-job
// host output sync before delivering: nothing resolved at all, or some rows
// are still host-pointer records without cached bytes.
func rowsNeedHostSync(rows []resolvedArtifact) bool {
	if len(rows) == 0 {
		return true
	}
	for _, row := range rows {
		if row.Source == artifactSourceHost {
			return true
		}
	}
	return false
}

// resolveAllArtifactRows materializes the deduplicated row set `get --all`
// delivers for one job. A nil job row still serves the local cache. An
// explicit attempt fence restricts the row set to that attempt.
func resolveAllArtifactRows(database *sql.DB, r2Client cloudOutputStore, jobID int64, job *db.Job, fence artifactAttemptFence) (jobArtifactResolution, error) {
	if fence.runID == 0 && job == nil {
		entries, err := db.ListArtifactsByJob(database, jobID)
		if err != nil {
			return jobArtifactResolution{}, err
		}
		return jobArtifactResolution{rows: cacheResolvedRows(entries)}, nil
	}
	var resolution jobArtifactResolution
	var err error
	publicationRunID := fence.runID
	if fence.runID > 0 {
		resolution, err = resolveJobArtifactsForAttempt(database, r2Client, jobID, fence.runID)
	} else {
		resolution, err = resolveJobArtifacts(database, r2Client, job)
		publicationRunID = artifactRunID(job)
	}
	if err != nil {
		return jobArtifactResolution{}, err
	}
	if database != nil && publicationRunID > 0 && (r2Client != nil || fence.runID == 0) {
		publication, err := db.GetAttemptPublicationState(database, publicationRunID)
		if err != nil {
			return jobArtifactResolution{}, fmt.Errorf("read attempt publication: %w", err)
		}
		if publication != nil {
			if publication.JobID != jobID {
				return jobArtifactResolution{}, fmt.Errorf("publication run %d does not belong to job %s", publicationRunID, ids.FormatJobID(jobID))
			}
			for _, artifact := range publication.Artifacts {
				if artifact.State != db.PublicationStateReady {
					continue
				}
				match := recordedAttemptPublicationArtifact(database, jobID, publicationRunID, artifact.Path, artifact.Name)
				if match.PayloadKey == "" {
					continue
				}
				rel := match.Path
				if rel == "" {
					rel = match.Name
				}
				if rel == "" {
					continue
				}
				resolution.rows = append(resolution.rows, directCloudRow(match.Name, rel, match.PayloadKey, &publicationRunID, -1, false))
			}
		}
	}
	resolution.rows = dedupeResolvedForAll(database, job, resolution.rows, fence.runID)
	return resolution, nil
}

// resolveJobArtifactsForAttempt materializes the union for exactly one
// physical attempt: that attempt's registered cache rows and that attempt's
// own R2 prefixes. It deliberately omits host_data pointer rows and the
// on-demand host sync — a pointer record names no physical attempt, and the
// host custody route serves only the job's selected recorded run — so neither
// can be claimed as the explicitly selected attempt's bytes (wb331).
func resolveJobArtifactsForAttempt(database *sql.DB, r2Client cloudOutputStore, jobID, runID int64) (jobArtifactResolution, error) {
	var resolution jobArtifactResolution
	if database != nil {
		entries, err := db.ListArtifactsByRun(database, runID)
		if err != nil {
			return jobArtifactResolution{}, err
		}
		for _, entry := range entries {
			if entry.JobID != jobID {
				continue
			}
			resolution.rows = append(resolution.rows, cacheResolvedRows([]db.Artifact{entry})[0])
		}
	}
	if r2Client != nil {
		files, listErr := listCloudOutputFilesForRuns(r2Client, jobID, []int64{runID})
		resolution.r2ListErr = listErr
		for _, f := range files {
			file := f
			run := runID
			resolution.rows = append(resolution.rows, resolvedArtifact{
				DisplayPath: file.RelPath,
				RelPath:     file.RelPath,
				SizeBytes:   file.SizeBytes,
				sizeKnown:   true,
				Source:      artifactSourceCloud,
				RunID:       &run,
				cloudFile:   &file,
			})
		}
	}
	return resolution, nil
}

// dedupeResolvedForAll keeps one row per canonical path, preferring the
// local cache, then the cloud listing, then host-pointer records. Three
// exceptions, per rule ArtifactListGetConsistency
// (specs/job-lifecycle.allium): a terminal job's pre-end cache row yields
// to its same-path cloud row (wb57), and other-attempt cache rows yield
// to the current attempt's ready publication regardless of capture time
// (wb331). Default retrieval preserves a resident current-attempt post-end
// cache copy for offline use. An explicitly selected ready publication
// outranks other copies of its canonical path. Without that authority,
// same-source rows whose sizes disagree remain distinct objects.
func dedupeResolvedForAll(database *sql.DB, job *db.Job, rows []resolvedArtifact, selectedRunID int64) []resolvedArtifact {
	publicationRunID := artifactRunID(job)
	if selectedRunID > 0 {
		publicationRunID = selectedRunID
	}
	rank := func(row resolvedArtifact) int {
		var publication attemptPublicationMatch
		if job != nil && publicationRunID > 0 {
			publication = recordedAttemptPublicationArtifact(database, job.ID, publicationRunID, row.RelPath, row.Name)
		}
		switch row.Source {
		case artifactSourceCache:
			if selectedRunID == 0 && publication.PayloadKey != "" && row.RunID != nil &&
				*row.RunID == publicationRunID && row.cacheEntry != nil &&
				!cachedArtifactMayPredateFinalUpload(row.cacheEntry, job) {
				localPath, err := artifacts.LocalCachePathFromStored(row.cacheEntry.StoredPath)
				if err == nil {
					if info, err := os.Stat(localPath); err == nil && info.Mode().IsRegular() {
						return -2
					}
				}
			}
			if cachedArtifactMayPredateFinalUpload(row.cacheEntry, job) || publication.PayloadKey != "" {
				return 2
			}
			return 0
		case artifactSourceCloud:
			if publication.PayloadKey != "" && row.cloudFile != nil && row.cloudFile.R2Key == publication.PayloadKey {
				return -1
			}
			return 1
		default:
			return 3
		}
	}
	bestIdx := make(map[string]int, len(rows))
	out := make([]resolvedArtifact, 0, len(rows))
	// Ready publication rows follow listings; seed their declared paths first.
	// Older copies of those paths cannot become additional bulk writes.
	for i := len(rows) - 1; i >= 0; i-- {
		row := rows[i]
		if row.Source != artifactSourceCloud || rank(row) != -1 {
			continue
		}
		key := canonicalArtifactRelPath(row.RelPath)
		if _, exists := bestIdx[key]; !exists {
			bestIdx[key] = len(out)
			out = append(out, row)
		}
	}
	for _, row := range rows {
		key := canonicalArtifactRelPath(row.RelPath)
		i, ok := bestIdx[key]
		if !ok {
			bestIdx[key] = len(out)
			out = append(out, row)
			continue
		}
		rowRank, existingRank := rank(row), rank(out[i])
		if existingRank < 0 {
			if rowRank < existingRank {
				out[i] = row
				continue
			}
			sameObject := row.cloudFile != nil && out[i].cloudFile != nil &&
				row.cloudFile.R2Key == out[i].cloudFile.R2Key
			if row.RelPath != out[i].RelPath && row.SizeBytes != out[i].SizeBytes && !sameObject {
				out = append(out, row)
			}
			continue
		}
		if rowRank < 0 {
			out[i] = row
			continue
		}
		if row.Source == out[i].Source && row.SizeBytes != out[i].SizeBytes {
			out = append(out, row)
			continue
		}
		if rowRank < existingRank {
			out[i] = row
		}
	}
	return out
}

func runArtifactCat(cmd *cobra.Command, args []string) error {
	if artifactAttempt < 0 {
		return usageErrorf("--attempt must be an attempt number (0 selects the default)")
	}
	var token string
	jobID, err := resolveArtifactJobID(args)
	if err != nil {
		return err
	}
	if len(artifactTag) > 0 {
		token = args[0]
	} else {
		token = args[1]
	}

	database, err := db.OpenForReading()
	if err != nil {
		return err
	}
	defer database.Close()

	// An explicit --attempt N resolves through the same recorded-attempt
	// listing as `weft log --attempt`/`weft source --attempt`, then fences
	// every retrieval source to that one physical attempt.
	fence, err := artifactAttemptSelectionForJob(database, jobID, artifactAttempt)
	if err != nil {
		return err
	}
	setArtifactAttemptFence(cmd, fence)

	// A nil job (missing row or lookup error) still allows the cache fast
	// path inside deliverArtifactToken.
	job, _ := db.GetJobByID(database, jobID)
	return deliverArtifactToken(cmd, database, jobID, job, token, false, true)
}

func runArtifactAdd(cmd *cobra.Command, args []string) error {
	jobID, err := parseJobID(args[0])
	if err != nil {
		return err
	}
	artifactPath := strings.TrimSpace(args[1])
	if artifactPath == "" {
		return usageErrorf("artifact path is required")
	}

	database, err := db.Open()
	if err != nil {
		return err
	}
	defer database.Close()

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return fmt.Errorf("get job: %w", err)
	}
	if job == nil {
		return fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}
	if err := externalArtifactUnsupported(job); err != nil {
		return err
	}

	if err := ensureRemoteArtifactDir(job.Host); err != nil {
		return err
	}

	manifest, err := fetchOrInitManifest(job.Host, jobID)
	if err != nil {
		return err
	}

	manifest.Artifacts = upsertArtifactSpec(manifest.Artifacts, artifacts.ArtifactSpec{
		Name:     strings.TrimSpace(artifactName),
		Path:     artifactPath,
		Optional: artifactOptional,
	})

	if err := writeRemoteManifest(job.Host, manifest); err != nil {
		return err
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Added artifact to %s\n", artifacts.RemoteManifestPath(jobID))
	return nil
}

func parseJobID(raw string) (int64, error) {
	id, err := resolveJobID(raw)
	if err != nil || id <= 0 {
		return 0, usageErrorf("invalid job id %q", raw)
	}
	return id, nil
}

func resolveArtifactJobID(args []string) (int64, error) {
	if len(artifactTag) == 0 {
		return parseJobID(args[0])
	}

	database, err := db.OpenForReading()
	if err != nil {
		return 0, err
	}
	defer database.Close()

	jobs, err := db.ListJobsWithMaxAge(database, "", "", 0, 0, artifactTag, "")
	if err != nil {
		return 0, err
	}
	if len(jobs) == 0 {
		return 0, fmt.Errorf("no jobs found with tags: %s", strings.Join(artifactTag, ", "))
	}
	if !artifactLatest {
		return 0, usageErrorf("use --latest when resolving by tag")
	}
	var latestID int64
	for _, job := range jobs {
		if job.ID > latestID {
			latestID = job.ID
		}
	}
	if latestID == 0 {
		return 0, fmt.Errorf("no jobs found with tags: %s", strings.Join(artifactTag, ", "))
	}
	return latestID, nil
}

func resolveArtifactOutputPath(source, output string) (string, error) {
	if output == "" {
		return filepath.Base(source), nil
	}
	if output == "-" {
		return "-", nil
	}
	info, err := os.Stat(output)
	if err == nil && info.IsDir() {
		return filepath.Join(output, filepath.Base(source)), nil
	}
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return "", err
	}
	return output, nil
}

func resolveArtifactOutputPathForJob(source, output string, jobID, runID int64, multiple bool) (string, error) {
	if output == "" && !dirIsWritable(".") {
		name := filepath.Base(source)
		if multiple {
			name = fmt.Sprintf("%d-%s", jobID, name)
		}
		return attemptArtifactCachePath(jobID, runID, name)
	}
	if !multiple {
		return resolveArtifactOutputPath(source, output)
	}
	if output == "-" {
		return "", fmt.Errorf("cannot use stdout when retrieving multiple artifacts")
	}
	if output == "" {
		return fmt.Sprintf("%d-%s", jobID, filepath.Base(source)), nil
	}
	info, err := os.Stat(output)
	if err == nil && info.IsDir() {
		return filepath.Join(output, fmt.Sprintf("%d-%s", jobID, filepath.Base(source))), nil
	}
	if err == nil {
		return "", fmt.Errorf("output must be a directory when retrieving multiple artifacts")
	}
	if errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("output must be an existing directory when retrieving multiple artifacts")
	}
	return "", err
}

func resolveArtifactOutputPathForAll(source, output string, jobID, runID int64, multiple bool) (string, error) {
	rel, ok := normalizeLocalRelPath(source)
	if !ok {
		return "", fmt.Errorf("invalid artifact path %q", source)
	}
	if output == "-" {
		if multiple {
			return "", fmt.Errorf("cannot use stdout when retrieving multiple artifacts")
		}
		return "-", nil
	}
	base := "."
	if strings.TrimSpace(output) != "" {
		info, err := os.Stat(output)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return "", fmt.Errorf("output must be an existing directory when retrieving all artifacts")
			}
			return "", err
		}
		if !info.IsDir() {
			return "", fmt.Errorf("output must be a directory when retrieving all artifacts")
		}
		base = output
	} else if !dirIsWritable(base) {
		cacheRoot, err := attemptArtifactCacheRoot(jobID, runID)
		if err != nil {
			return "", err
		}
		base = cacheRoot
	}
	if multiple {
		base = filepath.Join(base, ids.FormatJobID(jobID))
	}
	return filepath.Join(base, filepath.FromSlash(rel)), nil
}

func artifactRunID(job *db.Job) int64 {
	if job == nil || job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return 0
	}
	return *job.LatestRunID
}

// attemptArtifactCacheRoot is the client-cache fallback destination used when
// the requested directory is not writable. It is never producer storage.
func attemptArtifactCacheRoot(jobID, runID int64) (string, error) {
	localRoot, err := artifacts.ArtifactCacheDir()
	if err != nil {
		return "", err
	}
	if err := artifacts.ClientCacheIsolation(); err != nil {
		return "", err
	}
	if runID > 0 {
		return filepath.Join(localRoot, fmt.Sprintf("%d", jobID), "attempts", fmt.Sprintf("%d", runID)), nil
	}
	return artifacts.LocalJobDir(jobID)
}

func attemptArtifactCachePath(jobID, runID int64, relPath string) (string, error) {
	root, err := attemptArtifactCacheRoot(jobID, runID)
	if err != nil {
		return "", err
	}
	return filepath.Join(root, filepath.FromSlash(artifacts.LocalRelativePath(relPath))), nil
}

// dirIsWritable probes actual create permission instead of inferring it from
// mode bits, which do not account for ACLs or read-only mounts.
func dirIsWritable(dir string) bool {
	f, err := os.CreateTemp(dir, ".weft-write-check-*")
	if err != nil {
		return false
	}
	name := f.Name()
	if err := f.Close(); err != nil {
		_ = os.Remove(name)
		return false
	}
	return os.Remove(name) == nil
}

func outputDestRoot(localDir string, jobID, runID int64) (string, bool, error) {
	if dirIsWritable(localDir) {
		return localDir, false, nil
	}
	cacheRoot, err := attemptArtifactCacheRoot(jobID, runID)
	if err != nil {
		return "", false, err
	}
	if err := os.MkdirAll(cacheRoot, 0o755); err != nil {
		return "", false, fmt.Errorf("create attempt artifact cache %s: %w", cacheRoot, err)
	}
	return cacheRoot, true, nil
}

// downloadProgressThresholdBytes is the payload size above which single-file
// downloads show a progress status line (TTY-only). Below it the transfer
// finishes faster than the line would be useful.
const downloadProgressThresholdBytes = 8 << 20

// progressStatusWriter counts bytes through to dst and reports transfer
// progress on a status line at most twice per second.
type progressStatusWriter struct {
	dst    io.Writer
	status *statusLine
	label  string
	total  int64
	done   int64
	lastAt time.Time
}

func (w *progressStatusWriter) Write(p []byte) (int, error) {
	n, err := w.dst.Write(p)
	w.done += int64(n)
	if now := time.Now(); now.Sub(w.lastAt) >= 500*time.Millisecond {
		w.lastAt = now
		if w.total > 0 {
			w.status.Update(fmt.Sprintf("%s: %s / %s", w.label, humanizeBytes(w.done), humanizeBytes(w.total)))
		} else {
			w.status.Update(fmt.Sprintf("%s: %s", w.label, humanizeBytes(w.done)))
		}
	}
	return n, err
}

// downloadCloudKeyToPathAtomic streams an R2 object to dest via a .part
// sibling, optionally reporting progress on status.
func downloadCloudKeyToPathAtomic(r2Client cloudOutputDownloader, key, dest string, idleTimeout time.Duration, status *statusLine, label string, totalBytes int64) error {
	_, err := downloadCloudKeyToPathAtomicWithHash(r2Client, key, dest, idleTimeout, status, label, totalBytes, nil)
	return err
}

func downloadCloudKeyToPathAtomicWithHash(r2Client cloudOutputDownloader, key, dest string, idleTimeout time.Duration, status *statusLine, label string, totalBytes int64, extra io.Writer) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return 0, err
	}
	tmpDest := dest + ".part"
	f, err := os.Create(tmpDest)
	if err != nil {
		return 0, err
	}
	var w io.Writer = f
	if extra != nil {
		w = io.MultiWriter(f, extra)
	}
	if status != nil {
		w = &progressStatusWriter{dst: w, status: status, label: label, total: totalBytes}
	}
	n, dlErr := r2Client.DownloadObjectToWriterWithIdleTimeout(context.Background(), key, w, idleTimeout)
	closeErr := f.Close()
	if status != nil {
		status.Clear()
	}
	if dlErr != nil {
		_ = os.Remove(tmpDest)
		return 0, dlErr
	}
	if closeErr != nil {
		_ = os.Remove(tmpDest)
		return 0, closeErr
	}
	if err := os.Rename(tmpDest, dest); err != nil {
		_ = os.Remove(tmpDest)
		return 0, err
	}
	return n, nil
}

func copyFile(src, dest string) error {
	tmpDest := dest + ".part"
	if err := copyFileDirect(src, tmpDest); err != nil {
		_ = os.Remove(tmpDest)
		return err
	}
	return os.Rename(tmpDest, dest)
}

func copyFileDirect(src, dest string) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	out, err := os.Create(dest)
	if err != nil {
		return err
	}
	defer out.Close()

	if _, err := io.Copy(out, in); err != nil {
		return err
	}
	return out.Sync()
}

func copyToWriter(src string, out io.Writer) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()

	_, err = io.Copy(out, in)
	return err
}

func ensureRemoteArtifactDir(host string) error {
	cmd := fmt.Sprintf("mkdir -p %s", artifacts.RemoteArtifactsDir)
	_, _, err := ssh.RunWithTimeout(host, cmd, NormalSyncTimeout)
	return err
}

func fetchOrInitManifest(host string, jobID int64) (artifacts.Manifest, error) {
	manifest, err := artifacts.FetchManifest(host, jobID, NormalSyncTimeout)
	if err != nil {
		if errors.Is(err, artifacts.ErrManifestMissing) {
			return artifacts.Manifest{JobID: jobID}, nil
		}
		return artifacts.Manifest{}, err
	}
	return manifest, nil
}

func writeRemoteManifest(host string, manifest artifacts.Manifest) error {
	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return err
	}
	content := string(append(data, '\n'))
	manifestPath := artifacts.RemoteManifestPath(manifest.JobID)
	cmd := fmt.Sprintf("cat > %s << 'ARTIFACT_EOF'\n%s\nARTIFACT_EOF", manifestPath, content)
	_, _, err = ssh.RunWithTimeout(host, cmd, NormalSyncTimeout)
	return err
}

func upsertArtifactSpec(specs []artifacts.ArtifactSpec, spec artifacts.ArtifactSpec) []artifacts.ArtifactSpec {
	if spec.Path == "" {
		return specs
	}
	for i, existing := range specs {
		if spec.Name != "" && existing.Name == spec.Name {
			specs[i] = spec
			return specs
		}
		if existing.Path == spec.Path {
			specs[i] = spec
			return specs
		}
	}
	return append(specs, spec)
}

type pruneTimeFilter struct {
	olderThan time.Duration
	since     time.Time
}

type localPruneCandidate struct {
	AbsPath string
	RelPath string
	Size    int64
	ModTime time.Time
	Info    fs.FileInfo
	Proof   *pruneRecoveryProof
}

type localPrunePlan struct {
	ScopeRoot              string
	ScannedCandidateFiles  int
	RestorableMatchedFiles int
	TimeFilteredFiles      int
	Files                  []localPruneCandidate
	Bytes                  int64
	Warnings               []string
}

func runArtifactPrune(cmd *cobra.Command, _ []string) error {
	if !pruneLocal && cmd.CalledAs() != "prune-local" {
		return usageErrorf("--local is required (only local pruning is supported today)")
	}
	if strings.TrimSpace(pruneOlderThan) != "" && strings.TrimSpace(pruneSince) != "" {
		return usageErrorf("--older-than and --since are mutually exclusive")
	}
	if !pruneOutputs && !pruneArtifacts {
		return usageErrorf("nothing selected: enable --include-outputs and/or --include-artifacts")
	}

	scopeRoot, err := resolveLocalPruneScope(pruneLocalDir)
	if err != nil {
		return err
	}

	filter, err := parsePruneTimeFilter(pruneOlderThan, pruneSince, time.Now())
	if err != nil {
		return err
	}

	database, err := db.OpenForReading()
	if err != nil {
		return err
	}
	defer database.Close()

	progress := newStatusLine(cmd.ErrOrStderr())
	defer progress.Clear()

	progress.Update("Loading jobs...")
	jobs, err := db.ListJobsByStatuses(database, nil, "", "", 0, nil, "")
	if err != nil {
		return fmt.Errorf("list jobs: %w", err)
	}

	scopes, err := resolvePruneScopes(jobs, scopeRoot, pruneRecursive)
	if err != nil {
		return err
	}

	effectiveDryRun := !pruneLocalApply || pruneLocalDryRun
	multiProject := len(scopes) > 1

	store, storeErr := pruneStoreFactory()
	if storeErr != nil {
		progress.Clear()
		fmt.Fprintf(cmd.ErrOrStderr(), "Warning: R2 recovery discovery unavailable: %v\n", storeErr)
	}
	planner := localPrunePlanner{
		database: database, jobs: jobs, store: store, scopes: scopes,
		includeOutputs: pruneOutputs, includeArtifacts: pruneArtifacts,
		filter: filter, now: time.Now(),
	}
	var prepared []localPrunePlan
	runPlans := func(dryRun, reuse bool) (int, int64, int, error) {
		totalDeleteFailures := 0
		var rollupFiles int
		var rollupBytes int64
		projectIndex := 0
		consume := func(plan localPrunePlan) error {
			progress.Clear()
			if multiProject {
				if projectIndex > 0 {
					fmt.Fprintln(cmd.OutOrStdout())
				}
				rel, _ := filepath.Rel(scopeRoot, plan.ScopeRoot)
				if rel == "" || rel == "." {
					rel = plan.ScopeRoot
				}
				fmt.Fprintf(cmd.OutOrStdout(), "== %s ==\n", rel)
			}
			projectIndex++
			if dryRun {
				prepared = append(prepared, plan)
			}
			result, err := pruneOneScope(cmd, plan, dryRun, store, scopes)
			if err != nil {
				return err
			}
			totalDeleteFailures += result.DeleteFailures
			rollupFiles += result.Files
			rollupBytes += result.Bytes
			if !reuse && projectIndex < len(scopes) {
				progress.Update("Scanning local files and recovery copies...")
			}
			return nil
		}
		if reuse {
			for _, plan := range prepared {
				if err := consume(plan); err != nil {
					return 0, 0, 0, err
				}
			}
		} else {
			progress.Update("Scanning local files and recovery copies...")
			if err := preparePrunePlans(cmd.Context(), scopes, planner.plan, consume); err != nil {
				return 0, 0, 0, err
			}
		}
		if multiProject {
			printPruneRollup(cmd, len(scopes), rollupFiles, rollupBytes, dryRun)
		}
		return rollupFiles, rollupBytes, totalDeleteFailures, nil
	}

	_, _, totalDeleteFailures, err := runPlans(effectiveDryRun, false)
	if err != nil {
		return err
	}

	if effectiveDryRun {
		confirmed, err := pruneConfirmApply(cmd)
		if err != nil {
			return err
		}
		if confirmed {
			fmt.Fprintln(cmd.OutOrStdout())
			_, _, totalDeleteFailures, err = runPlans(false, true)
			if err != nil {
				return err
			}
			if totalDeleteFailures > 0 {
				return fmt.Errorf("failed to delete %d file(s)", totalDeleteFailures)
			}
			return nil
		}
		fmt.Fprintf(cmd.OutOrStdout(), "To apply these deletions, run: %s\n", buildPruneLocalApplyCommand())
		return nil
	}

	if totalDeleteFailures > 0 {
		return fmt.Errorf("failed to delete %d file(s)", totalDeleteFailures)
	}
	return nil
}

// pruneConfirmApply asks the user whether to apply the previously displayed
// dry-run deletions. It returns true for yes/ye/y and false for no, empty, or
// EOF. The variable form lets tests inject deterministic responses.
var pruneConfirmApply = defaultPruneConfirmApply

func defaultPruneConfirmApply(cmd *cobra.Command) (bool, error) {
	if !hasTerminalIO() || inAgentContext() {
		return false, nil
	}
	return confirmPruneApply(cmd)
}

// confirmPruneApply prompts on cmd's output stream and reads an answer from
// cmd's input stream.
func confirmPruneApply(cmd *cobra.Command) (bool, error) {
	fmt.Fprint(cmd.OutOrStdout(), "Apply these deletions? [y/N] ")
	line, err := bufio.NewReader(cmd.InOrStdin()).ReadString('\n')
	if err != nil && !errors.Is(err, io.EOF) {
		return false, fmt.Errorf("read confirmation: %w", err)
	}
	answer := strings.ToLower(strings.TrimSpace(line))
	return answer == "y" || answer == "yes", nil
}

// printPruneRollup writes the cross-project total after per-scope output when
// prune-local ran over more than one project.
func printPruneRollup(cmd *cobra.Command, projects, files int, bytes int64, dryRun bool) {
	fmt.Fprintln(cmd.OutOrStdout())
	fmt.Fprintf(cmd.OutOrStdout(), "== Total (%d projects) ==\n", projects)
	if dryRun {
		fmt.Fprintf(
			cmd.OutOrStdout(),
			"Would free: %s (%s bytes) from %d file(s) across %d projects\n",
			humanizeBytes(bytes), formatIntWithCommas(bytes), files, projects,
		)
	} else {
		fmt.Fprintf(
			cmd.OutOrStdout(),
			"Deleted: %d file(s), reclaimed %s (%s bytes) across %d projects\n",
			files, humanizeBytes(bytes), formatIntWithCommas(bytes), projects,
		)
	}
}

func pruneOneScope(cmd *cobra.Command, plan localPrunePlan, effectiveDryRun bool, store pruneObjectStore, scopes []string) (pruneScopeResult, error) {

	for _, warning := range plan.Warnings {
		fmt.Fprintf(cmd.ErrOrStderr(), "Warning: %s\n", warning)
	}

	if len(plan.Files) == 0 {
		fmt.Fprintf(cmd.OutOrStdout(), "No restorable local files matched in %s\n", plan.ScopeRoot)
		printLocalPruneSummary(cmd, plan, effectiveDryRun, 0, 0)
		return pruneScopeResult{}, nil
	}
	var verifier *pruneVerifier
	if !effectiveDryRun {
		var err error
		verifier, err = newPruneVerifier(store, plan.ScopeRoot, scopes)
		if err != nil {
			return pruneScopeResult{}, err
		}
		defer verifier.Close()
	}

	sort.Slice(plan.Files, func(i, j int) bool {
		return plan.Files[i].RelPath < plan.Files[j].RelPath
	})
	for _, f := range plan.Files {
		verb := "Would delete"
		if !effectiveDryRun {
			verb = "Deleting"
		}
		fmt.Fprintf(cmd.OutOrStdout(), "%s %s (%s)\n", verb, f.RelPath, humanizeBytes(f.Size))
	}

	deleteFailures := 0
	deletedFiles := 0
	var deletedBytes int64
	if !effectiveDryRun {
		for _, f := range plan.Files {
			if err := verifier.remove(cmd.Context(), f); err != nil {
				deleteFailures++
				fmt.Fprintf(cmd.ErrOrStderr(), "Retained %s: %v\n", f.RelPath, err)
				continue
			}
			deletedFiles++
			deletedBytes += f.Size
		}
		if pruneRemoveEmpty {
			removed, err := removeEmptyOutputDirs(plan.ScopeRoot, verifier.root)
			if err != nil {
				fmt.Fprintf(cmd.ErrOrStderr(), "Warning: remove empty dirs: %v\n", err)
			} else if removed > 0 {
				fmt.Fprintf(cmd.OutOrStdout(), "Removed %d empty directories.\n", removed)
			}
		}
	}

	if effectiveDryRun {
		fmt.Fprintf(cmd.OutOrStdout(), "Would free: %s (%d bytes)\n", humanizeBytes(plan.Bytes), plan.Bytes)
		printLocalPruneSummary(cmd, plan, true, len(plan.Files), plan.Bytes)
		fmt.Fprintf(cmd.OutOrStdout(), "Dry run: no files deleted.\n")
		return pruneScopeResult{Files: len(plan.Files), Bytes: plan.Bytes}, nil
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Deleted: %d file(s), reclaimed %s (%d bytes)\n", deletedFiles, humanizeBytes(deletedBytes), deletedBytes)
	printLocalPruneSummary(cmd, plan, false, deletedFiles, deletedBytes)
	return pruneScopeResult{Files: deletedFiles, Bytes: deletedBytes, DeleteFailures: deleteFailures}, nil
}

// pruneScopeResult captures the per-scope outcome so the caller can accumulate
// a cross-project rollup. Files/Bytes are the effective totals: would-free in
// dry-run mode, actually-deleted in apply mode.
type pruneScopeResult struct {
	Files          int
	Bytes          int64
	DeleteFailures int
}

// resolvePruneScopes returns the set of scope roots to prune. When recursive
// mode is "auto" (default), it inspects the job list: if scopeRoot itself has
// no associated jobs but its child directories do, the child project dirs are
// returned instead. "on" forces child-only mode; "off" forces single-scope.
func resolvePruneScopes(jobs []*db.Job, scopeRoot, mode string) ([]string, error) {
	mode = strings.TrimSpace(strings.ToLower(mode))
	switch mode {
	case "", "auto", "on", "off":
	default:
		return nil, usageErrorf("--recursive must be one of: auto, on, off")
	}
	if mode == "off" {
		return []string{scopeRoot}, nil
	}
	subdirs, scopeIsProject := findProjectSubdirs(jobs, scopeRoot)
	if mode == "on" {
		if len(subdirs) == 0 {
			return []string{scopeRoot}, nil
		}
		return subdirs, nil
	}
	if scopeIsProject || len(subdirs) == 0 {
		return []string{scopeRoot}, nil
	}
	return subdirs, nil
}

// findProjectSubdirs returns the immediate child directories of scopeRoot that
// contain weft jobs (i.e. have been used as a job's working_dir, or contain a
// directory that has). scopeIsProject is true if scopeRoot itself is a job
// working_dir.
func findProjectSubdirs(jobs []*db.Job, scopeRoot string) ([]string, bool) {
	scopeIsProject := false
	seen := map[string]struct{}{}
	for _, job := range jobs {
		local := workdir.ResolveLocal(job.EffectiveWorkingDir())
		if local == "" {
			continue
		}
		rel, err := filepath.Rel(scopeRoot, local)
		if err != nil || strings.HasPrefix(rel, "..") || rel == ".." {
			continue
		}
		if rel == "." {
			scopeIsProject = true
			continue
		}
		first := strings.SplitN(rel, string(filepath.Separator), 2)[0]
		if first == "" || first == "." {
			continue
		}
		seen[filepath.Join(scopeRoot, first)] = struct{}{}
	}
	subdirs := make([]string, 0, len(seen))
	for d := range seen {
		subdirs = append(subdirs, d)
	}
	sort.Strings(subdirs)
	return subdirs, scopeIsProject
}

// statusLine writes a single overwriting status line to the given writer when
// it is a TTY. It is safe to call all methods on a nil receiver and on a
// non-TTY writer; both no-op.
type statusLine struct {
	w       io.Writer
	enabled bool
	lastLen int
}

func newStatusLine(w io.Writer) *statusLine {
	s := &statusLine{w: w}
	if f, ok := w.(*os.File); ok {
		s.enabled = term.IsTerminal(f.Fd())
	}
	return s
}

func (s *statusLine) Update(msg string) {
	if s == nil || !s.enabled {
		return
	}
	pad := ""
	if len(msg) < s.lastLen {
		pad = strings.Repeat(" ", s.lastLen-len(msg))
	}
	fmt.Fprintf(s.w, "\r%s%s", msg, pad)
	s.lastLen = len(msg)
}

func (s *statusLine) Clear() {
	if s == nil || !s.enabled || s.lastLen == 0 {
		return
	}
	fmt.Fprintf(s.w, "\r%s\r", strings.Repeat(" ", s.lastLen))
	s.lastLen = 0
}

func printLocalPruneSummary(cmd *cobra.Command, plan localPrunePlan, dryRun bool, effectiveFiles int, effectiveBytes int64) {
	mode := "dry-run"
	if !dryRun {
		mode = "apply"
	}
	bytesLabel := "would_free"
	if dryRun {
		bytesLabel = "would_free"
	} else {
		bytesLabel = "deleted"
	}
	bytesWithCommas := formatIntWithCommas(effectiveBytes)
	fmt.Fprintf(
		cmd.OutOrStdout(),
		"Summary (%s): scanned %d, restorable %d, time-filtered %d, selected %d, %s %s bytes (%s)\n",
		mode,
		plan.ScannedCandidateFiles,
		plan.RestorableMatchedFiles,
		plan.TimeFilteredFiles,
		effectiveFiles,
		bytesLabel,
		bytesWithCommas,
		humanizeBytes(effectiveBytes),
	)
}

func formatIntWithCommas(n int64) string {
	s := strconv.FormatInt(n, 10)
	if len(s) <= 3 {
		return s
	}
	negative := false
	if s[0] == '-' {
		negative = true
		s = s[1:]
	}
	rem := len(s) % 3
	var b strings.Builder
	if negative {
		b.WriteByte('-')
	}
	if rem > 0 {
		b.WriteString(s[:rem])
		if len(s) > rem {
			b.WriteByte(',')
		}
	}
	for i := rem; i < len(s); i += 3 {
		b.WriteString(s[i : i+3])
		if i+3 < len(s) {
			b.WriteByte(',')
		}
	}
	return b.String()
}

func buildPruneLocalApplyCommand() string {
	args := []string{"weft", "artifact", "prune", "--local", "--apply"}
	if strings.TrimSpace(pruneLocalDir) != "" && strings.TrimSpace(pruneLocalDir) != "." {
		args = append(args, "--dir", shellQuote(pruneLocalDir))
	}
	if strings.TrimSpace(pruneOlderThan) != "" {
		args = append(args, "--older-than", shellQuote(pruneOlderThan))
	}
	if strings.TrimSpace(pruneSince) != "" {
		args = append(args, "--since", shellQuote(pruneSince))
	}
	if !pruneOutputs {
		args = append(args, "--include-outputs=false")
	}
	if !pruneArtifacts {
		args = append(args, "--include-artifacts=false")
	}
	if pruneRemoveEmpty {
		args = append(args, "--remove-empty-dirs")
	}
	return strings.Join(args, " ")
}

func resolveLocalPruneScope(dir string) (string, error) {
	cleaned := strings.TrimSpace(dir)
	if cleaned == "" {
		cleaned = "."
	}
	abs, err := filepath.Abs(cleaned)
	if err != nil {
		return "", fmt.Errorf("resolve --dir %q: %w", dir, err)
	}
	return filepath.Clean(abs), nil
}

func parsePruneTimeFilter(olderThanRaw, sinceRaw string, now time.Time) (pruneTimeFilter, error) {
	var filter pruneTimeFilter
	if strings.TrimSpace(olderThanRaw) != "" && strings.TrimSpace(sinceRaw) != "" {
		return filter, usageErrorf("--older-than and --since are mutually exclusive")
	}
	if strings.TrimSpace(olderThanRaw) != "" {
		d, err := parseOlderThanDuration(olderThanRaw)
		if err != nil {
			return filter, err
		}
		filter.olderThan = d
	}
	if strings.TrimSpace(sinceRaw) != "" {
		cutoff, err := parseSinceCutoff(sinceRaw, now)
		if err != nil {
			return filter, err
		}
		filter.since = cutoff
	}
	return filter, nil
}

func parseOlderThanDuration(raw string) (time.Duration, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return 0, usageErrorf("--older-than requires a value")
	}
	if days, err := strconv.Atoi(trimmed); err == nil {
		if days <= 0 {
			return 0, usageErrorf("invalid --older-than %q (must be > 0)", raw)
		}
		return time.Duration(days) * 24 * time.Hour, nil
	}
	d, err := parseDuration(trimmed)
	if err != nil {
		return 0, usageErrorf("invalid --older-than %q (use duration like 7d, 48h, or integer days)", raw)
	}
	if d <= 0 {
		return 0, usageErrorf("invalid --older-than %q (must be > 0)", raw)
	}
	return d, nil
}

func filterJobsForScope(jobs []*db.Job, scopeRoot string, project string) []*db.Job {
	filtered := make([]*db.Job, 0, len(jobs))
	for _, job := range jobs {
		localDir := workdir.ResolveLocal(job.EffectiveWorkingDir())
		if localDir != "" && isWithinScope(scopeRoot, localDir) {
			filtered = append(filtered, job)
			continue
		}
		if project != "" && strings.TrimSpace(job.Project) == project {
			filtered = append(filtered, job)
		}
	}
	return filtered
}

func normalizeLocalRelPath(p string) (string, bool) {
	trimmed := strings.TrimSpace(p)
	if trimmed == "" {
		return "", false
	}
	cleaned := filepath.Clean(filepath.FromSlash(trimmed))
	if cleaned == "." || cleaned == "" {
		return "", false
	}
	slashed := filepath.ToSlash(cleaned)
	if strings.HasPrefix(slashed, "/") || strings.HasPrefix(slashed, "../") || slashed == ".." {
		return "", false
	}
	return slashed, true
}

func isWithinScope(scopeRoot, path string) bool {
	rel, err := filepath.Rel(scopeRoot, path)
	if err != nil {
		return false
	}
	rel = filepath.ToSlash(rel)
	return rel == "." || (rel != ".." && !strings.HasPrefix(rel, "../"))
}

func passesPruneTimeFilter(modTime time.Time, filter pruneTimeFilter, now time.Time) bool {
	if filter.olderThan > 0 {
		return modTime.Before(now.Add(-filter.olderThan))
	}
	if !filter.since.IsZero() {
		return !modTime.Before(filter.since)
	}
	return true
}

func removeEmptyOutputDirs(scopeRoot string, root *os.Root) (int, error) {
	outputDirs := config.ProjectOutputDirs(scopeRoot)
	removed := 0
	for _, dir := range outputDirs {
		dir = strings.TrimSuffix(strings.TrimSpace(dir), "/")
		if dir == "" {
			continue
		}
		if dir != "." {
			normalized, valid := normalizeLocalRelPath(dir)
			if !valid {
				return removed, fmt.Errorf("invalid output directory %q", dir)
			}
			dir = normalized
		}
		type emptyDir struct {
			path string
			info fs.FileInfo
		}
		var dirs []emptyDir
		if err := fs.WalkDir(root.FS(), dir, func(path string, d fs.DirEntry, err error) error {
			if errors.Is(err, os.ErrNotExist) {
				return nil
			}
			if err != nil {
				return err
			}
			if d.IsDir() && path != "." {
				info, err := d.Info()
				if err != nil {
					return err
				}
				dirs = append(dirs, emptyDir{path, info})
			}
			return nil
		}); err != nil {
			return removed, err
		}
		sort.Slice(dirs, func(i, j int) bool {
			return len(dirs[i].path) > len(dirs[j].path)
		})
		for _, d := range dirs {
			current, err := root.Lstat(d.path)
			if err != nil || !current.IsDir() || !os.SameFile(d.info, current) {
				continue
			}
			if err := root.Remove(d.path); err == nil {
				removed++
			}
		}
	}
	return removed, nil
}

func humanizeBytes(n int64) string {
	const (
		kb = 1024
		mb = 1024 * kb
		gb = 1024 * mb
	)
	switch {
	case n >= gb:
		return fmt.Sprintf("%.1f GiB", float64(n)/float64(gb))
	case n >= mb:
		return fmt.Sprintf("%.1f MiB", float64(n)/float64(mb))
	case n >= kb:
		return fmt.Sprintf("%.1f KiB", float64(n)/float64(kb))
	default:
		return fmt.Sprintf("%d B", n)
	}
}

// listJobOutputAssets returns job-output entries from the host_data table for a given job.
// Asset IDs have the format "<jobID>/<relative-path>".
func listJobOutputAssets(database *sql.DB, jobID int64) ([]dataloc.HostDataEntry, error) {
	hedged, err := db.IsHedgedJob(database, jobID)
	if err != nil {
		return nil, err
	}
	if hedged {
		// Host asset IDs carry no attempt provenance.
		return nil, nil
	}
	prefix := fmt.Sprintf("%d/", jobID)
	all, err := dataloc.ListAllAssets(database)
	if err != nil {
		return nil, err
	}
	var results []dataloc.HostDataEntry
	for _, entry := range all {
		if entry.Asset.Kind == dataloc.AssetJobOutput && strings.HasPrefix(entry.Asset.ID, prefix) {
			results = append(results, entry)
		}
	}
	return results, nil
}

// syncJobOutputs retrieves convention-based output directories from R2 or the
// remote attempt's recorded runtime directory. The result count is the number
// of files downloaded or copied.
//
// Attribution rule (spec: Attribution in specs/job-lifecycle.allium): files
// are registered as a job's outputs only on remote evidence — the runner's
// completion-record listing, or time-window discovery on the execution host.
// Files found in the submitter's LOCAL working tree are never attributed to a
// job (the local tree holds the user's own files and other jobs' synced
// outputs), except when the job actually executed on this machine.
func syncJobOutputs(database *sql.DB, job *db.Job) (result artifacts.SyncResult, resultErr error) {
	// A full cache still needs maintenance when every output stays metadata-only.
	// One bounded pass follows this registration operation, outside all captures.
	defer func() {
		if result.Added == 0 && result.Downloaded == 0 {
			return
		}
		if err := enforceArtifactCacheBudget(database); err != nil {
			syncOutputWarnf("warning: artifact cache retention deferred: %v\n", err)
		}
	}()
	if job.IsLaunchJob() {
		return syncCloudJobOutputsFunc(database, job)
	}

	cloudResult, cloudErr := syncCloudJobOutputsFunc(database, job)
	if cloudErr == nil && (cloudResult.Added > 0 || cloudResult.Downloaded > 0) {
		return cloudResult, nil
	}
	if cloudErr != nil && !errors.Is(cloudErr, errR2NotConfigured) {
		// A failed cloud read/registration is not evidence that the cloud
		// contains no outputs. In particular, do not replace its receipt with
		// files discovered in the mutable host working tree.
		return cloudResult, cloudErr
	}

	if !job.HasInventoryHost() || job.WorkingDir == "" {
		return artifacts.SyncResult{}, nil
	}

	localDir := workdir.ResolveLocal(job.WorkingDir)
	if localDir == "" {
		return artifacts.SyncResult{}, nil
	}

	// A confirmed-absent record leaves rec nil and lets discovery run below;
	// any other error is an unknown, and attributing on an unknown would drop
	// the runner's output_files list and widen the window to unbounded.
	rec, recErr := completionRecordFunc(job)
	if recErr != nil && !errors.Is(recErr, errCompletionRecordMissing) {
		syncOutputWarnf("warning: job %s: could not read completion record (%v); cannot attribute outputs by time window — skipping output discovery\n",
			ids.FormatJobID(job.ID), recErr)
		return artifacts.SyncResult{}, nil
	}

	// Backfill start_time from the host-side completion record when the DB
	// row lacks it. Missing start_time on a completed attempt is itself a bug
	// in the completion sync path — recover here so time-window attribution
	// still works for rows closed by older controllers.
	if job.StartTime == 0 && rec != nil && rec.StartTime > 0 {
		if err := db.UpdateStartTime(database, job.ID, rec.StartTime); err == nil {
			job.StartTime = rec.StartTime
		}
	}

	remoteDir := job.WorkingDir
	if rec != nil && strings.TrimSpace(rec.RuntimeWorkingDir) != "" {
		remoteDir = rec.RuntimeWorkingDir
	} else if jobUsesAttemptScopedSource(job) {
		syncOutputWarnf("warning: job %s used an attempt-scoped source, but its completion record does not identify the runtime directory; refusing to inspect the shared working directory\n",
			ids.FormatJobID(job.ID))
		return artifacts.SyncResult{}, nil
	}
	remoteJob := *job
	remoteJob.WorkingDir = remoteDir
	if result, err := syncRecordedJobOutputAssets(database, &remoteJob); err != nil {
		return artifacts.SyncResult{}, err
	} else if result.Added > 0 {
		return result, nil
	}

	lower := outputSyncThreshold(job)
	upper := outputSyncUpperBound(job, rec)
	var outputFiles []runner.OutputFile
	if rec != nil {
		outputFiles = rec.OutputFiles
	}
	if len(outputFiles) == 0 {
		// No runner-attributed file list: fall back to time-window discovery.
		// Discovery needs the attempt's window; a zero start time would match
		// everything in a shared output tree, so refuse rather than guess.
		if job.StartTime == 0 {
			syncOutputWarnf("warning: job %s has no recorded start time; cannot attribute outputs by time window — skipping output discovery\n", ids.FormatJobID(job.ID))
			return artifacts.SyncResult{}, nil
		}
		if isLocalJobHostFunc(job.Host) {
			// The job executed on this machine: the local working tree IS the
			// runner's working tree, so time-window discovery here is
			// first-party evidence, not a guess about the submitter's files.
			files, err := discoverLocalJobOutputFiles(job, localDir, lower, upper)
			if err != nil {
				return artifacts.SyncResult{}, err
			}
			return storeLocalOutputFiles(database, job.ID, artifactRunID(job), localDir, files, nil)
		}
		discovered, err := discoverRemoteJobOutputFilesFunc(&remoteJob, lower, upper)
		if err != nil {
			return artifacts.SyncResult{}, err
		}
		outputFiles = discovered
	}
	if len(outputFiles) == 0 {
		return artifacts.SyncResult{}, nil
	}
	totalMB := runner.TotalSizeMB(outputFiles)
	destDir, fellBack, err := outputDestRoot(localDir, job.ID, artifactRunID(job))
	if err != nil {
		return artifacts.SyncResult{}, err
	}
	if fellBack {
		syncOutputWarnf("note: job %s: working directory %s is not writable; writing outputs to %s instead\n",
			ids.FormatJobID(job.ID), localDir, destDir)
	}
	var capture *artifacts.CacheCaptureStage
	if fellBack {
		capture, err = artifacts.BeginCacheCaptureStage()
		if err != nil {
			return artifacts.SyncResult{}, err
		}
		defer capture.Release()
		destDir = capture.Path
		if err := os.Mkdir(destDir, 0o700); err != nil {
			return artifacts.SyncResult{}, err
		}
	}
	if err := syncOutputFilesBackFunc(job.Host, remoteDir, destDir, outputFilePaths(outputFiles), totalMB, 0); err != nil {
		return artifacts.SyncResult{}, err
	}
	// rsync -a preserves mtimes, so the synced copies carry the remote
	// attempt-window timestamps (spec: OutputDiscoveryUsesAttemptStartCutoff).
	sinceFiltered := runner.FilterOutputFilesSince(destDir, outputFiles, lower)
	windowed := runner.FilterOutputFilesUntil(destDir, sinceFiltered, upper)
	if dropped := len(sinceFiltered) - len(windowed); dropped > 0 {
		syncOutputWarnf("warning: job %s: %d output file(s) were modified after the attempt ended (likely overwritten by a later job in the same directory) and were not attributed\n",
			ids.FormatJobID(job.ID), dropped)
	}
	return storeLocalOutputFiles(database, job.ID, artifactRunID(job), destDir, windowed, capture)
}

func jobUsesAttemptScopedSource(job *db.Job) bool {
	if job == nil || job.Metadata == nil || job.Metadata.Source == nil {
		return false
	}
	source := job.Metadata.Source
	if source.Pin != nil {
		return true
	}
	if source.Execution == nil {
		return false
	}
	switch source.Execution.DispatchMode {
	case "pinned_inventory_manifest", "legacy_r2_tarball":
		return true
	default:
		return false
	}
}

func hostArtifactJob(job *db.Job) (*db.Job, bool) {
	if !jobUsesAttemptScopedSource(job) {
		return job, true
	}
	rec, err := completionRecordFunc(job)
	if err != nil || rec == nil || strings.TrimSpace(rec.RuntimeWorkingDir) == "" {
		return nil, false
	}
	copyJob := *job
	copyJob.WorkingDir = rec.RuntimeWorkingDir
	return &copyJob, true
}

func syncRecordedJobOutputAssets(database *sql.DB, job *db.Job) (artifacts.SyncResult, error) {
	result := artifacts.SyncResult{}
	entries, err := listJobOutputAssets(database, job.ID)
	if err != nil {
		return result, err
	}
	if len(entries) == 0 {
		return result, nil
	}
	prefix := fmt.Sprintf("%d/", job.ID)
	for _, entry := range entries {
		relPath := strings.TrimPrefix(entry.Asset.ID, prefix)
		relPath = strings.TrimSpace(relPath)
		if relPath == "" || strings.TrimSpace(entry.Path) == "" {
			result.Skipped++
			continue
		}
		remotePath := recordedJobOutputRemotePath(job, entry.Path)
		host := entry.Host
		if host == "" {
			host = job.Host
		}
		copyJob := *job
		copyJob.Host = host
		if err := storeRemoteJobOutputAssetFunc(database, &copyJob, relPath, remotePath, ssh.CopyFromWithRetry); err != nil {
			return result, err
		}
		result.Added++
		result.Downloaded++
		result.DownloadedBytes += entry.SizeBytes
	}
	return result, nil
}

func recordedJobOutputRemotePath(job *db.Job, recordedPath string) string {
	recordedPath = strings.TrimSpace(recordedPath)
	if strings.HasPrefix(recordedPath, "/") || strings.HasPrefix(recordedPath, "~") {
		return recordedPath
	}
	return artifacts.ResolveRemotePath(job.WorkingDir, recordedPath)
}

// syncCloudJobOutputs downloads convention-based outputs and artifact manifest
// entries from R2 for cloud jobs.
func syncCloudJobOutputs(database *sql.DB, job *db.Job) (artifacts.SyncResult, error) {
	localDir := workdir.ResolveLocal(job.WorkingDir)
	if localDir == "" {
		return artifacts.SyncResult{}, fmt.Errorf("cannot resolve local working directory for job %s", ids.FormatJobID(job.ID))
	}

	cfg, err := config.Load()
	if err != nil {
		return artifacts.SyncResult{}, fmt.Errorf("load config: %w", err)
	}
	r2Client, err := buildR2Client(cfg)
	if err != nil {
		return artifacts.SyncResult{}, fmt.Errorf("create R2 client: %w", err)
	}
	if r2Client == nil {
		return artifacts.SyncResult{}, fmt.Errorf("%w; cannot fetch cloud job outputs", errR2NotConfigured)
	}
	policy, err := artifacts.NewCacheAdmissionPolicy(database, cfg)
	if err != nil {
		return artifacts.SyncResult{}, err
	}

	var syncErrors []error
	syncRun := func(runID int64) artifacts.SyncResult {
		result := artifacts.SyncResult{}
		for _, prefix := range []string{
			r2keys.JobAttemptOutputsPrefix(job.ID, runID),
			r2keys.JobAttemptArtifactFilesPrefix(job.ID, runID),
		} {
			part, err := downloadCloudPrefixWithPolicy(database, r2Client, prefix, localDir, job.ID, runID, policy)
			result.Added += part.Added
			result.Downloaded += part.Downloaded
			result.DownloadedBytes += part.DownloadedBytes
			if err != nil {
				syncErrors = append(syncErrors, err)
			}
		}
		return result
	}
	// Probe recorded attempts even when discovery fails, retaining both their
	// known transfer receipts and the discovery error. An incomplete listing
	// cannot establish cloud absence or authorize mutable host fallback.
	runIDCandidates, candidateErr := artifactRunIDCandidates(database, r2Client, job)
	if candidateErr != nil && len(runIDCandidates) == 0 {
		return artifacts.SyncResult{}, candidateErr
	}
	var total artifacts.SyncResult
	for _, runID := range runIDCandidates {
		result := syncRun(runID)
		total.Added += result.Added
		total.Downloaded += result.Downloaded
		total.DownloadedBytes += result.DownloadedBytes
		// A transfer, registered receipt, or registration failure identifies
		// this attempt as the source. Never fall through to another run and
		// relabel its files as this run's outputs.
		if result.Downloaded > 0 || result.Added > 0 || len(syncErrors) > 0 {
			if candidateErr != nil {
				syncErrors = append(syncErrors, candidateErr)
			}
			return total, errors.Join(syncErrors...)
		}
	}
	if candidateErr != nil {
		return total, candidateErr
	}
	return total, errors.Join(syncErrors...)
}

// artifactRunIDCandidates returns the run IDs to probe for a job's R2
// objects: the recorded latest run, legacy run zero, then any runs/
// subdirectories discovered in R2 (superseded attempts whose uploads
// outlived latest_run_id).
//
// The returned error is non-nil when the R2 runs/ discovery listing failed: the
// recorded run IDs are still returned (so probing proceeds), but the candidate
// set may be missing superseded attempts. Callers that must not report a
// confident "absent" propagate this; download/sync callers may ignore it and
// proceed with the recorded runs.
func artifactRunIDCandidates(database *sql.DB, lister cloudOutputLister, job *db.Job) ([]int64, error) {
	hedged, err := db.IsHedgedJob(database, job.ID)
	if err != nil {
		return nil, fmt.Errorf("resolve artifact attempt authority: %w", err)
	}
	if hedged {
		if job.LatestRunID == nil || *job.LatestRunID <= 0 {
			return nil, fmt.Errorf("job %d has no selected artifact attempt", job.ID)
		}
		return []int64{*job.LatestRunID}, nil
	}
	runIDs := jobAttemptRunIDs(job)
	tried := make(map[int64]struct{}, len(runIDs))
	for _, id := range runIDs {
		tried[id] = struct{}{}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	discovered, err := r2resolve.ListRunIDsFunc(ctx, lister, job.ID)
	cancel()
	if err != nil {
		return runIDs, fmt.Errorf("list R2 runs for job %d: %w", job.ID, err)
	}
	for _, id := range discovered {
		if _, ok := tried[id]; ok {
			continue
		}
		tried[id] = struct{}{}
		runIDs = append(runIDs, id)
	}
	return runIDs, nil
}

var errCompletionRecordMissing = errors.New("completion record not found")

// completionRecordMissingSentinel is printed by the remote probe when the
// completion record is confirmed absent.
const completionRecordMissingSentinel = "__WEFT_COMPLETION_RECORD_MISSING__"

// fetchCompletionRecord reads the runner's completion record for a job from
// its host. errCompletionRecordMissing means the host was reached and the
// record is absent; any other error means the record could not be read at all
// (unreachable host, timeout, malformed JSON) and its contents stay unknown.
// The record is nil whenever the error is non-nil.
func fetchCompletionRecord(job *db.Job) (*runner.CompletionRecord, error) {
	completionPath := fmt.Sprintf("~/.cache/weft/logs/%d.completion.json", job.ID)
	cmd := fmt.Sprintf("if [ -f %[1]s ]; then cat %[1]s; else echo %[2]s; fi", completionPath, completionRecordMissingSentinel)
	stdout, stderr, err := ssh.RunWithTimeout(job.Host, cmd, NormalSyncTimeout)
	if err != nil {
		if msg := strings.TrimSpace(stderr); msg != "" {
			err = fmt.Errorf("%s: %w", msg, err)
		}
		return nil, fmt.Errorf("fetch completion record from %s: %w", job.Host, err)
	}
	if strings.TrimSpace(stdout) == completionRecordMissingSentinel {
		return nil, errCompletionRecordMissing
	}

	var rec runner.CompletionRecord
	if err := json.Unmarshal([]byte(stdout), &rec); err != nil {
		return nil, fmt.Errorf("parse completion record from %s: %w", job.Host, err)
	}
	return &rec, nil
}

func outputFilePaths(files []runner.OutputFile) []string {
	paths := make([]string, 0, len(files))
	for _, f := range files {
		if strings.TrimSpace(f.RelPath) == "" {
			continue
		}
		paths = append(paths, filepath.ToSlash(f.RelPath))
	}
	return paths
}

func outputSyncThreshold(job *db.Job) time.Time {
	if job == nil {
		return time.Time{}
	}
	return runner.AttemptOutputThreshold(job.StartTime)
}

// outputSyncUpperBound returns the end-of-attempt cap for discovery-based
// output attribution: end_time + artifacts.AttemptOutputEndSlack when the
// attempt end is known, zero (unbounded) otherwise. The cap narrows the
// cross-attribution window for sibling jobs sharing an output directory
// (spec: OutputDiscoveryUsesAttemptStartCutoff in specs/job-lifecycle.allium).
func outputSyncUpperBound(job *db.Job, rec *runner.CompletionRecord) time.Time {
	var end int64
	if rec != nil && rec.EndTime > 0 {
		end = rec.EndTime
	}
	if end == 0 && job != nil && job.EndTime != nil && *job.EndTime > 0 {
		end = *job.EndTime
	}
	if end == 0 {
		return time.Time{}
	}
	return time.Unix(end, 0).Add(artifacts.AttemptOutputEndSlack)
}

// jobOutputDiscoveryDirs returns the convention output directories for a job.
func jobOutputDiscoveryDirs(job *db.Job) []string {
	if len(job.OutputDirs) > 0 {
		return job.OutputDirs
	}
	return config.DefaultOutputDirs
}

// discoverLocalJobOutputFiles time-window-discovers output files in the local
// working tree. Only valid when the job executed on this machine — for remote
// jobs the local tree holds the submitter's own files, which must never be
// attributed to a job (spec: Attribution).
func discoverLocalJobOutputFiles(job *db.Job, localDir string, lower, upper time.Time) ([]runner.OutputFile, error) {
	files, err := runner.DiscoverJobOutputsSince(localDir, jobOutputDiscoveryDirs(job), runner.DeclaredOutputRefs(job.Outputs, job.Produces), lower)
	if err != nil {
		return nil, err
	}
	return runner.FilterOutputFilesUntil(localDir, files, upper), nil
}

// maxRemoteOutputDiscoveryEntries bounds the remote find so a huge shared
// output tree cannot stall the sync or flood the SSH channel.
const maxRemoteOutputDiscoveryEntries = 20000

// discoverRemoteJobOutputFiles lists files under the job's convention output
// directories (and declared filesystem output refs) inside job.WorkingDir on
// job.Host, keeping only files whose mtime falls inside [lower, upper]. Used
// when the completion record lacks an output_files listing (jobs that
// completed before the runner recorded outputs, or recovery paths). Mtimes
// are compared as unix epochs, so host/submitter timezone skew is irrelevant.
func discoverRemoteJobOutputFiles(job *db.Job, lower, upper time.Time) ([]runner.OutputFile, error) {
	var roots []string
	for _, dir := range jobOutputDiscoveryDirs(job) {
		dir = strings.TrimSuffix(strings.TrimSpace(dir), "/")
		if dir != "" {
			roots = append(roots, dir)
		}
	}
	for _, ref := range runner.DeclaredOutputRefs(job.Outputs, job.Produces) {
		if path, ok := runner.FilesystemOutputRefPath(ref); ok {
			if path = strings.TrimSuffix(path, "/"); path != "" {
				roots = append(roots, path)
			}
		}
	}
	if len(roots) == 0 {
		return nil, nil
	}
	quoted := make([]string, 0, len(roots))
	for _, root := range roots {
		quoted = append(quoted, "'"+strings.ReplaceAll(root, "'", `'\''`)+"'")
	}
	// stat -c is GNU coreutils, stat -f the BSD/macOS spelling (same dual
	// form as internal/ops probes).
	remoteCmd := fmt.Sprintf(
		`cd %s 2>/dev/null || exit 0; for d in %s; do [ -e "$d" ] || continue; find "$d" -type f 2>/dev/null; done | head -n %d | while IFS= read -r f; do m=$(stat -c %%Y "$f" 2>/dev/null || stat -f %%m "$f" 2>/dev/null); s=$(stat -c %%s "$f" 2>/dev/null || stat -f %%z "$f" 2>/dev/null); [ -n "$m" ] && [ -n "$s" ] && printf '%%s|%%s|%%s\n' "$m" "$s" "$f"; done`,
		remoteShellDir(job.WorkingDir), strings.Join(quoted, " "), maxRemoteOutputDiscoveryEntries)
	stdout, _, err := ssh.RunWithTimeout(job.Host, remoteCmd, NormalSyncTimeout)
	if err != nil {
		return nil, fmt.Errorf("discover outputs on %s: %w", job.Host, err)
	}

	var files []runner.OutputFile
	for _, line := range strings.Split(stdout, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "|", 3)
		if len(parts) != 3 {
			continue
		}
		mtime, mErr := strconv.ParseInt(parts[0], 10, 64)
		size, sErr := strconv.ParseInt(parts[1], 10, 64)
		relPath := strings.TrimPrefix(strings.TrimSpace(parts[2]), "./")
		if mErr != nil || sErr != nil || relPath == "" {
			continue
		}
		at := time.Unix(mtime, 0)
		if !lower.IsZero() && at.Before(lower) {
			continue
		}
		if !upper.IsZero() && at.After(upper) {
			continue
		}
		files = append(files, runner.OutputFile{RelPath: filepath.ToSlash(relPath), SizeBytes: size})
	}
	return dropRemoteUnchangedStagedInputs(job, files), nil
}

// dropRemoteUnchangedStagedInputs applies the runner's staged-input filter to
// a remote rediscovery: files whose current bytes still hash to the identity
// the remote attempt recorded at staging are inputs, not outputs. Declared
// outputs are kept. Any failure to read the manifest or a hash keeps the
// file, so a lookup problem errs toward publishing.
func dropRemoteUnchangedStagedInputs(job *db.Job, files []runner.OutputFile) []runner.OutputFile {
	if len(files) == 0 {
		return files
	}
	quotedDir := remoteShellDir(job.WorkingDir)
	manifestCmd := fmt.Sprintf(`cd %s 2>/dev/null || exit 0; cat %s 2>/dev/null || true`, quotedDir, runner.StagedInputIdentitiesRelPath)
	stdout, _, err := ssh.RunWithTimeout(job.Host, manifestCmd, NormalSyncTimeout)
	if err != nil {
		syncOutputWarnf("warning: cannot read staged-input identities for job %s on %s: %v; keeping discovered outputs\n", ids.FormatJobID(job.ID), job.Host, err)
		return files
	}
	if strings.TrimSpace(stdout) == "" {
		return files
	}
	var staged map[string]string
	if err := json.Unmarshal([]byte(stdout), &staged); err != nil {
		syncOutputWarnf("warning: unreadable staged-input identities for job %s on %s: %v; keeping discovered outputs\n", ids.FormatJobID(job.ID), job.Host, err)
		return files
	}
	declared := runner.DeclaredOutputRefs(job.Outputs, job.Produces)
	var candidates []string
	for _, f := range files {
		if identity := staged[f.RelPath]; identity != "" && !runner.OutputRefsContain(declared, f.RelPath) {
			candidates = append(candidates, "'"+strings.ReplaceAll(f.RelPath, "'", `'\''`)+"'")
		}
	}
	if len(candidates) == 0 {
		return files
	}
	hashCmd := fmt.Sprintf(`cd %s 2>/dev/null || exit 0; for f in %s; do h=$( (shasum -a 256 "$f" 2>/dev/null || sha256sum "$f" 2>/dev/null) | cut -d' ' -f1); [ -n "$h" ] && printf '%%s|%%s\n' "$h" "$f"; done`,
		quotedDir, strings.Join(candidates, " "))
	stdout, _, err = ssh.RunWithTimeout(job.Host, hashCmd, NormalSyncTimeout)
	if err != nil {
		syncOutputWarnf("warning: cannot hash staged inputs for job %s on %s: %v; keeping discovered outputs\n", ids.FormatJobID(job.ID), job.Host, err)
		return files
	}
	unchanged := map[string]bool{}
	for _, line := range strings.Split(stdout, "\n") {
		hash, rel, ok := strings.Cut(strings.TrimSpace(line), "|")
		if ok && hash != "" && staged[rel] == hash {
			unchanged[rel] = true
		}
	}
	kept := files[:0]
	for _, f := range files {
		if !unchanged[f.RelPath] {
			kept = append(kept, f)
		}
	}
	return kept
}

// remoteShellDir renders a remote working directory as one shell word. A
// leading "~" becomes "$HOME" so the remote shell expands it; the rest of the
// path stays single-quoted.
func remoteShellDir(dir string) string {
	switch {
	case dir == "~":
		return `"$HOME"`
	case strings.HasPrefix(dir, "~/"):
		return `"$HOME"/` + shellQuote(strings.TrimPrefix(dir, "~/"))
	default:
		return shellQuote(dir)
	}
}

func storeLocalOutputFiles(database *sql.DB, jobID, runID int64, localDir string, files []runner.OutputFile, capture *artifacts.CacheCaptureStage) (artifacts.SyncResult, error) {
	result := artifacts.SyncResult{}
	for _, f := range files {
		relPath := filepath.ToSlash(f.RelPath)
		sourcePath := filepath.Join(localDir, filepath.FromSlash(relPath))
		var err error
		if capture != nil {
			err = capture.StoreArtifactForRun(database, jobID, runID, relPath, sourcePath)
		} else {
			err = artifacts.StoreLocalArtifactForRun(database, jobID, runID, relPath, sourcePath)
		}
		if err != nil {
			return result, err
		}
		result.Added++
		result.Downloaded++
		result.DownloadedBytes += f.SizeBytes
	}
	return result, nil
}

func downloadCloudPrefix(database *sql.DB, r2Client *r2.Client, prefix, localDir string, jobID, runID int64) (artifacts.SyncResult, error) {
	policy, err := artifacts.LoadCacheAdmissionPolicy(database)
	if err != nil {
		return artifacts.SyncResult{}, err
	}
	return downloadCloudPrefixWithPolicy(database, r2Client, prefix, localDir, jobID, runID, policy)
}

func downloadCloudPrefixWithPolicy(database *sql.DB, r2Client *r2.Client, prefix, localDir string, jobID, runID int64, policy *artifacts.CacheAdmissionPolicy) (artifacts.SyncResult, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	files, err := r2Client.ListObjects(ctx, prefix)
	cancel()
	if err != nil {
		return artifacts.SyncResult{}, err
	}
	if len(files) == 0 {
		return artifacts.SyncResult{}, nil
	}

	result := artifacts.SyncResult{}
	var failures []error
	admissionReported := false
	for _, f := range files {
		rel := strings.TrimPrefix(f.Key, prefix)
		rel = strings.TrimPrefix(rel, "/")
		// Listing-derived paths must not escape the selected destination root.
		relPath, ok := normalizeLocalRelPath(rel)
		if !ok {
			continue
		}
		// Metadata-first: an over-limit or size-unknown body is registered
		// with its identity and locator and left in R2. `artifact get`
		// fetches it on demand; neither the output cache nor the working
		// directory is filled with bytes nobody asked for. The digest is
		// unknown until such a fetch hashes the exact bytes.
		if !policy.Admit(f.SizeBytes) {
			if !admissionReported {
				syncOutputWarnf("optional output cache admission skipped: %s; remote metadata remains available\n", policy.Reason())
				admissionReported = true
			}
			if err := registerRemoteOutputMetadata(database, jobID, runID, "", relPath, f.Key, f.SizeBytes); err != nil {
				failures = append(failures, fmt.Errorf("register %s: %w", f.Key, err))
				continue
			}
			result.Added++
			continue
		}
		destRoot, fellBack, err := outputDestRoot(localDir, jobID, runID)
		if err != nil {
			return result, err
		}
		if fellBack {
			syncOutputWarnf("note: job %s: working directory %s is not writable; writing outputs to %s instead\n",
				ids.FormatJobID(jobID), localDir, destRoot)
		}
		if err := db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
			JobID:     jobID,
			AttemptID: runID,
			Path:      relPath,
			R2Key:     f.Key,
			SizeBytes: f.SizeBytes,
		}); err != nil {
			failures = append(failures, fmt.Errorf("record locator %s: %w", f.Key, err))
			continue
		}
		err = func() error {
			localPath := filepath.Join(destRoot, filepath.FromSlash(relPath))
			var capture *artifacts.CacheCaptureStage
			if fellBack {
				capture, err = artifacts.BeginCacheCaptureStage()
				if err != nil {
					return err
				}
				defer capture.Release()
				localPath = capture.Path
			}
			if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
				return fmt.Errorf("prepare %s: %w", f.Key, err)
			}
			n, err := r2Client.DownloadObjectToFileWithIdleTimeout(context.Background(), f.Key, localPath, artifactTimeout)
			if err != nil {
				return fmt.Errorf("download %s: %w", f.Key, err)
			}
			result.Downloaded++
			result.DownloadedBytes += n
			if capture != nil {
				return capture.StoreArtifactForRun(database, jobID, runID, relPath, localPath)
			}
			return artifacts.StoreLocalArtifactForRun(database, jobID, runID, relPath, localPath)
		}()
		if err != nil {
			failures = append(failures, fmt.Errorf("capture %s: %w", f.Key, err))
			continue
		}
		result.Added++
	}
	return result, errors.Join(failures...)
}

func enforceArtifactCacheAfterSync(database *sql.DB, result artifacts.SyncResult) {
	if database == nil || (result.Added == 0 && result.Downloaded == 0) {
		return
	}
	if err := enforceArtifactCacheBudget(database); err != nil {
		syncOutputWarnf("warning: artifact cache retention deferred: %v\n", err)
	}
}

var (
	syncLocalJobArtifacts            = artifacts.SyncJob
	syncOutstandingJobArtifacts      = artifacts.SyncOutstandingJob
	syncCloudJobArtifactsFunc        = syncCloudJobArtifacts
	syncCloudJobOutputsFunc          = syncCloudJobOutputs
	completionRecordFunc             = fetchCompletionRecord
	discoverRemoteJobOutputFilesFunc = discoverRemoteJobOutputFiles
	isLocalJobHostFunc               = srcsync.IsLocalHost
	syncOutputFilesBackFunc          = srcsync.SyncOutputFilesBack
	syncJobOutputsFunc               = syncJobOutputs
	syncArtifactsForJobFunc          = syncArtifactsForJob
	storeRemoteJobOutputAssetFunc    = artifacts.StoreRemoteArtifact
	syncOutputWarnf                  = func(format string, args ...any) { fmt.Fprintf(os.Stderr, format, args...) }
	buildArtifactR2Client            = func() cloudOutputStore {
		cfg, err := config.Load()
		if err != nil {
			return nil
		}
		client, err := buildR2Client(cfg)
		if err != nil || client == nil {
			// The nil check matters: returning a nil *r2.Client through the
			// interface would make `!= nil` checks pass for a typed nil.
			return nil
		}
		return client
	}
)

// syncArtifactOnDemand materializes a job's artifacts into the local cache
// when a get/cat misses: outputs of jobs on inventory hosts are often only
// pointer records into the host's working directory until a sync copies
// them. Opens its own writable DB handle (get/cat read via OpenForReading).
// Returns the cache entry for token if the sync produced one, nil if the
// sync ran but the token still isn't cached.
func syncArtifactOnDemand(job *db.Job, token string) (*db.Artifact, error) {
	if job == nil || !job.HasInventoryHost() {
		return nil, nil
	}
	database, err := db.Open()
	if err != nil {
		return nil, fmt.Errorf("open database for artifact sync: %w", err)
	}
	defer database.Close()
	if err := syncArtifactsForJobFunc(database, job, nil, NormalSyncTimeout); err != nil {
		return nil, err
	}
	entry, err := db.FindArtifactByNameOrPath(database, job.ID, token)
	if errors.Is(err, sql.ErrNoRows) || errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return entry, nil
}

// artifactNotFoundMessage names everywhere the lookup checked so a missing
// artifact reads as a conclusion, not a shrug. When r2ListFailed is true the
// R2 listing was attempted but errored, so the artifact's absence from R2 is
// unconfirmed — the message says "could not be located" and "status unknown"
// rather than a definitive "not found" (wb40).
func artifactNotFoundMessage(job *db.Job, token string, r2Checked, r2ListFailed bool) string {
	checked := []string{"local cache"}
	if r2Checked {
		if r2ListFailed {
			checked = append(checked, "R2 (listing failed; status unknown)")
		} else {
			checked = append(checked, "R2")
		}
	}
	if job != nil && job.HasInventoryHost() {
		checked = append(checked, job.Host+" via artifact sync")
	}
	verb := "not found"
	if r2ListFailed {
		verb = "could not be located"
	}
	msg := fmt.Sprintf("artifact %q %s for job %s (checked %s)",
		token, verb, ids.FormatJobID(job.ID), strings.Join(checked, ", "))
	if r2ListFailed {
		msg += "; the R2 listing failed, so it may exist in R2 but could not be confirmed"
	}
	if job != nil && job.HasInventoryHost() {
		if locations := inventoryOutputLocations(job); len(locations) > 0 {
			msg += "; expected output locations include " + strings.Join(locations, ", ")
		}
	}
	return msg
}

func writeInventoryArtifactHint(cmd *cobra.Command, job *db.Job) {
	if locations := inventoryOutputLocations(job); len(locations) > 0 {
		fmt.Fprintf(cmd.OutOrStdout(), "Expected output locations include %s.\n", strings.Join(locations, ", "))
		fmt.Fprintln(cmd.OutOrStdout(), "Inspect those files over SSH if artifact sync cannot retrieve them.")
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Run `weft artifact sync %s` to retry R2 and host-backed retrieval.\n", ids.FormatJobID(job.ID))
}

func writeNoCloudArtifactsYetHint(cmd *cobra.Command, job *db.Job) {
	statusLabel := strings.TrimSpace(job.Status)
	if statusLabel == "" {
		statusLabel = job.EffectiveStatus()
	}
	fmt.Fprintln(cmd.OutOrStdout(), "No cached artifacts.")
	fmt.Fprintf(cmd.OutOrStdout(), "Job %s status is %s; artifacts are not available yet. This is normal before the job writes outputs or finishes.\n",
		ids.FormatJobID(job.ID), statusLabel)
}

// writeNoAttributableOutputsHint reports, accurately, that an on-prem job has no
// outputs after `list` already ran the same host discovery that get/cat perform
// on a cache miss. It deliberately omits the "run `weft artifact sync`" advice —
// that sync just ran and found nothing — and instead states the conclusion and
// where to look over SSH when the job used a shared working tree.
func writeNoAttributableOutputsHint(cmd *cobra.Command, job *db.Job) {
	fmt.Fprintf(cmd.OutOrStdout(), "No outputs attributable to job %s in its run window.\n", ids.FormatJobID(job.ID))
	if locations := inventoryOutputLocations(job); len(locations) > 0 {
		fmt.Fprintf(cmd.OutOrStdout(), "Expected output locations: %s.\n", strings.Join(locations, ", "))
		fmt.Fprintln(cmd.OutOrStdout(), "If files exist there, inspect them over SSH.")
	}
}

func inventoryOutputLocations(job *db.Job) []string {
	if job == nil || !job.HasInventoryHost() || jobUsesAttemptScopedSource(job) {
		return nil
	}
	root := strings.TrimSpace(job.EffectiveWorkingDir())
	if root == "" {
		return nil
	}
	var rels []string
	if len(job.OutputDirs) > 0 {
		rels = append(rels, job.OutputDirs...)
	} else {
		rels = append(rels, config.DefaultOutputDirs...)
	}
	for _, ref := range runner.DeclaredOutputRefs(job.Outputs, job.Produces) {
		if path, ok := runner.FilesystemOutputRefPath(ref); ok {
			rels = append(rels, path)
		}
	}
	seen := map[string]struct{}{}
	var locations []string
	for _, rel := range rels {
		rel = strings.TrimSpace(rel)
		if rel == "" {
			continue
		}
		remotePath := artifacts.ResolveRemotePath(root, rel)
		if strings.HasSuffix(rel, "/") && !strings.HasSuffix(remotePath, "/") {
			remotePath += "/"
		}
		location := job.Host + ":" + remotePath
		if _, ok := seen[location]; ok {
			continue
		}
		seen[location] = struct{}{}
		locations = append(locations, location)
		if len(locations) >= 3 {
			break
		}
	}
	return locations
}

func syncArtifactsForJob(database *sql.DB, job *db.Job, r2Client *r2.Client, timeout time.Duration) error {
	if err := externalArtifactUnsupported(job); err != nil {
		return err
	}
	if job.IsLaunchJob() {
		_, err := syncCloudJobArtifactsFunc(database, r2Client, job)
		if errors.Is(err, artifacts.ErrManifestMissing) {
			_, err = syncJobOutputsFunc(database, job)
		}
		if err != nil {
			return err
		}
		return nil
	}

	// Current inventory jobs run from pinned, attempt-scoped sources and
	// publish declared artifacts to the same R2 layout as rental jobs. Prefer
	// that durable copy before consulting the runtime directory.
	if jobUsesAttemptScopedSource(job) && r2Client != nil {
		if _, r2Err := syncCloudJobArtifactsFunc(database, r2Client, job); r2Err == nil {
			return nil
		} else if errors.Is(r2Err, errCloudArtifactSyncIncomplete) {
			return r2Err
		} else if !errors.Is(r2Err, artifacts.ErrManifestMissing) {
			syncOutputWarnf("warning: job %s: R2 artifact sync failed (%v); trying the host runtime directory\n",
				ids.FormatJobID(job.ID), r2Err)
		}
	}

	artifactJob, ok := hostArtifactJob(job)
	if !ok {
		_, err := syncJobOutputsFunc(database, job)
		return err
	}

	result, err := syncLocalJobArtifacts(database, artifactJob, timeout)
	enforceArtifactCacheAfterSync(database, result)
	if errors.Is(err, artifacts.ErrManifestMissing) {
		_, err = syncJobOutputsFunc(database, job)
	} else if err != nil && !errors.Is(err, artifacts.ErrCustodyUnavailable) && hasFilesystemOutputDeclarations(job) {
		if result, outputErr := syncJobOutputsFunc(database, job); outputErr == nil && result.Added > 0 {
			err = nil
		} else if outputErr != nil && result.Downloaded > 0 {
			// Do not hide a cloud transfer whose local receipt could not be
			// registered behind the earlier host-manifest error.
			err = outputErr
		}
	}
	if err != nil {
		return err
	}
	return nil
}

func externalArtifactUnsupported(job *db.Job) error {
	if job != nil && job.Backend == db.BackendSkyPilot {
		return fmt.Errorf("job %s is managed by SkyPilot; use executor-managed storage instead of Weft artifact commands", ids.FormatJobID(job.ID))
	}
	return nil
}

func hasFilesystemOutputDeclarations(job *db.Job) bool {
	if job == nil {
		return false
	}
	if len(job.OutputDirs) > 0 {
		return true
	}
	for _, ref := range runner.DeclaredOutputRefs(job.Outputs, job.Produces) {
		if _, ok := runner.FilesystemOutputRefPath(ref); ok {
			return true
		}
	}
	return false
}

// syncCloudJobArtifacts fetches the artifact manifest from R2, admits eligible
// bodies into the local artifact store, and registers all declared artifacts.
func syncCloudJobArtifacts(database *sql.DB, r2Client *r2.Client, job *db.Job) (artifacts.SyncResult, error) {
	return syncCloudJobArtifactsWithStore(database, r2Client, job)
}

// A declared payload whose availability or transfer failed is not confirmed
// absent. Keep partial progress, but do not turn that failure into success or
// fall back to a different source after selecting an attempt's manifest.
var errCloudArtifactSyncIncomplete = errors.New("cloud artifact sync incomplete")

type cloudArtifactObjectStore interface {
	GetObject(context.Context, string) ([]byte, error)
	GetObjectReader(context.Context, string) (io.ReadCloser, error)
	ListObjects(context.Context, string) ([]r2.ObjectInfo, error)
}

type progressWriter struct {
	w          io.Writer
	onProgress func()
}

func (w *progressWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	if n > 0 && w.onProgress != nil {
		w.onProgress()
	}
	return n, err
}

func syncCloudJobArtifactsWithStore(database *sql.DB, store cloudArtifactObjectStore, job *db.Job) (artifacts.SyncResult, error) {
	if store == nil {
		return artifacts.SyncResult{}, fmt.Errorf("R2 not configured; cannot fetch cloud job artifacts")
	}

	var (
		manifestData []byte
		runID        int64
		err          error
	)
	foundManifest := false
	candidateRunIDs, candidateErr := artifactRunIDCandidates(database, store, job)
	if candidateErr != nil && len(candidateRunIDs) == 0 {
		return artifacts.SyncResult{}, candidateErr
	}
	for _, candidateRunID := range candidateRunIDs {
		manifestKey := r2keys.JobAttemptArtifactManifest(job.ID, candidateRunID)
		ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		manifestData, err = store.GetObject(ctx, manifestKey)
		cancel()
		if err != nil {
			if r2.IsNotFound(err) {
				continue
			}
			return artifacts.SyncResult{}, fmt.Errorf("fetch manifest from R2: %w", err)
		}
		runID = candidateRunID
		foundManifest = true
		break
	}
	if !foundManifest {
		return artifacts.SyncResult{}, artifacts.ErrManifestMissing
	}

	manifest, err := artifacts.ParseManifest(string(manifestData), job.ID)
	if err != nil {
		return artifacts.SyncResult{}, err
	}

	localRoot, err := artifacts.ArtifactCacheDir()
	if err != nil {
		return artifacts.SyncResult{}, err
	}

	filesPrefix := r2keys.JobAttemptArtifactFilesPrefix(job.ID, runID)
	outputsPrefix := r2keys.JobAttemptOutputsPrefix(job.ID, runID)

	listCtx, listCancel := context.WithTimeout(context.Background(), 15*time.Second)
	listedOutputs, outputsListErr := store.ListObjects(listCtx, outputsPrefix)
	listCancel()

	policy, err := artifacts.LoadCacheAdmissionPolicy(database)
	if err != nil {
		return artifacts.SyncResult{}, err
	}
	defer func() {
		if err := enforceArtifactCacheBudget(database); err != nil {
			syncOutputWarnf("warning: artifact cache retention deferred: %v\n", err)
		}
	}()

	result := artifacts.SyncResult{}
	var failures []string
	var transferFailures []error
	// The outputs listing is this attempt's inventory, not only a mapping aid
	// for declarations (wb306). Record which keys the declaration loop probed
	// and which it refused as ambiguous, so the inventory pass below visits
	// only outputs that no declaration claimed.
	probedKeys := make(map[string]struct{})
	contestedKeys := make(map[string]struct{})
	// captureAttemptBody materializes one already-registered artifact's body
	// into the central cache under the shared admission rules: an owned,
	// lease-held staging copy, digest verification against the registered
	// row, and a single atomic publish after the row is bound to the stored
	// path. The declared and inventory passes share it so neither becomes a
	// second caching protocol.
	captureAttemptBody := func(name, effectivePath string, shape cloudArtifactShape, observedSize int64) (int64, error) {
		storedPath := artifacts.LocalAttemptStoredPath(job.ID, runID, effectivePath)
		localPath := filepath.Join(localRoot, storedPath)
		var downloaded int64
		err := artifacts.WithCacheLock(true, func(_ string) error {
			if _, err := os.Lstat(localPath); err == nil {
				return fmt.Errorf("preserving an existing untracked cache body at %s", localPath)
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			// The stage lives in the cache root's staging registry with a
			// flock-held lease, so an interrupted capture stays positively
			// owned and natively reclaimable instead of stranding an
			// anonymous temporary beside the final cache path.
			stage, err := artifacts.BeginCacheCaptureStage()
			if err != nil {
				return err
			}
			defer stage.Release()
			size, sha, err := downloadCloudArtifactShape(store, shape, stage.Path, artifactTimeout)
			if err != nil {
				return err
			}
			if size != observedSize {
				return fmt.Errorf("remote artifact size changed during cache capture")
			}
			known, err := db.FindArtifactByRunPath(database, job.ID, runIDPtr(runID), effectivePath, name)
			if err != nil {
				return err
			}
			if known.SHA256 != "" && !strings.EqualFold(known.SHA256, sha) {
				return fmt.Errorf("remote artifact differs from its recorded identity")
			}
			if err := os.MkdirAll(filepath.Dir(localPath), 0o755); err != nil {
				return err
			}
			if _, err := os.Lstat(localPath); err == nil {
				return fmt.Errorf("preserving an existing untracked cache body at %s", localPath)
			} else if !errors.Is(err, os.ErrNotExist) {
				return err
			}
			// Write-ahead residency: bind the row to the stored path before
			// any byte becomes resident there, so an interruption leaves a
			// bound row whose absent body is an ordinary cache miss, never an
			// unregistered body in the numbered tree.
			known.StoredPath, known.SizeBytes, known.SHA256 = storedPath, size, sha
			if err := db.UpsertArtifactExact(database, *known); err != nil {
				return err
			}
			if shape.isFile {
				if err := os.Link(stage.Path, localPath); err != nil {
					return err
				}
			} else if err := os.Rename(stage.Path, localPath); err != nil {
				return err
			}
			downloaded = size
			return nil
		})
		return downloaded, err
	}
	for _, spec := range manifest.Artifacts {
		if strings.TrimSpace(spec.Path) == "" {
			result.Skipped++
			continue
		}

		effectivePath := spec.Path
		if outputRel, ok := r2resolve.ConventionOutputRelPath(manifest, spec.Path, job.OutputDirs); ok {
			effectivePath = outputRel
		}

		ambiguousListedMatch := false
		var ambiguousListedSuffix string
		objectKeys := make([]string, 0, 4)
		if recordedKey := recordedAttemptPublicationPayloadKey(database, job.ID, runID, spec.Path, spec.Name); recordedKey != "" {
			objectKeys = append(objectKeys, recordedKey)
		}
		if outputRel, ok := r2resolve.ConventionOutputRelPath(manifest, spec.Path, job.OutputDirs); ok {
			candidate := outputsPrefix + outputRel
			if !slices.Contains(objectKeys, candidate) {
				objectKeys = append(objectKeys, candidate)
			}
		}
		// A workdir-relative declaration outside the configured output dirs
		// may still have been captured under outputs/ (the uploader's
		// captured-output mapping). Decide from the raw declaration: an
		// absolute or escaping path has no workdir-relative spelling, and
		// its sanitized basename must not probe an unrelated outputs/ object.
		if r2resolve.IsDefaultArtifactRoot(manifest.ArtifactRoot) {
			if workdirRel, ok := artifacts.DeclaredWorkdirRelPath(spec.Path); ok {
				candidate := outputsPrefix + workdirRel
				if !slices.Contains(objectKeys, candidate) {
					objectKeys = append(objectKeys, candidate)
				}
				// An exact path outranks suffix matches; a suffix must identify
				// one object before it can determine the downloaded payload.
				if len(listedOutputs) > 0 {
					var matchedKey, matchedRel string
					suffix := "/" + workdirRel
					for _, info := range listedOutputs {
						rel := strings.TrimPrefix(strings.TrimPrefix(info.Key, outputsPrefix), "/")
						if rel == effectivePath {
							matchedKey, matchedRel = info.Key, rel
							ambiguousListedMatch = false
							break
						}
						if strings.HasSuffix(rel, suffix) {
							if matchedKey != "" && matchedKey != info.Key {
								ambiguousListedMatch = true
							} else {
								matchedKey, matchedRel = info.Key, rel
							}
						}
					}
					if ambiguousListedMatch {
						ambiguousListedSuffix = suffix
					}
					if matchedKey != "" && !ambiguousListedMatch {
						effectivePath = matchedRel
						if !slices.Contains(objectKeys, matchedKey) {
							objectKeys = append([]string{matchedKey}, objectKeys...)
						}
					}
				}
			}
		}

		// Keep the artifact-files key as a compatibility fallback for runs
		// uploaded before convention-output declarations shared one backing.
		rawRel := artifacts.LocalRelativePath(spec.Path)
		if candidate := filesPrefix + rawRel; !slices.Contains(objectKeys, candidate) {
			objectKeys = append(objectKeys, candidate)
		}
		for _, candidate := range objectKeys {
			probedKeys[candidate] = struct{}{}
		}

		// Probe the candidates from listings before touching any body bytes:
		// the decision to materialize needs the observed size, and a listing
		// failure is an unknown, not a confirmed absence.
		shape, found, probeErr := probeCloudArtifactKeys(context.Background(), store, objectKeys)
		if ambiguousListedMatch && (probeErr != nil || !found) {
			for _, info := range listedOutputs {
				if strings.HasSuffix(info.Key, ambiguousListedSuffix) {
					contestedKeys[info.Key] = struct{}{}
				}
			}
		}
		if probeErr != nil {
			if ambiguousListedMatch {
				transferFailures = append(transferFailures, fmt.Errorf("%s: ambiguous R2 output mapping", spec.Path))
			}
			failures = append(failures, fmt.Sprintf("%s: %v", spec.Path, probeErr))
			transferFailures = append(transferFailures, fmt.Errorf("%s: %w", spec.Path, probeErr))
			result.Skipped++
			continue
		}
		if !found {
			if ambiguousListedMatch {
				transferFailures = append(transferFailures, fmt.Errorf("%s: ambiguous R2 output mapping", spec.Path))
			}
			if outputsListErr != nil {
				failures = append(failures, fmt.Sprintf("%s: output mapping status unknown: %v", spec.Path, outputsListErr))
				transferFailures = append(transferFailures, outputsListErr)
				result.Skipped++
				continue
			}
			// An optional declaration the producer never wrote is not a
			// failure: the same confirmed absence (a clean probe and a clean
			// outputs listing) that reports a required one as missing.
			if spec.Optional {
				result.Skipped++
				continue
			}
			// A declared output that was never written is a real thing to
			// report; it is confirmed absent, not an unavailable transfer.
			missing := fmt.Errorf("%w: artifact object %s not found", r2resolve.ErrArtifactMissing, spec.Path)
			failures = append(failures, fmt.Sprintf("%s: %v", spec.Path, missing))
			result.Skipped++
			continue
		}
		if !shape.isFile {
			for _, childKey := range shape.childKeys {
				probedKeys[childKey] = struct{}{}
			}
		}
		observedSize := shape.knownSize()

		prior, lookupErr := db.FindArtifactByRunPath(database, job.ID, runIDPtr(runID), effectivePath, spec.Name)
		if lookupErr != nil && !errors.Is(lookupErr, sql.ErrNoRows) {
			return result, lookupErr
		}
		if err := registerRemoteOutputMetadata(database, job.ID, runID, spec.Name, effectivePath, shape.key, observedSize); err != nil {
			return result, err
		}
		result.Added++

		// Registration never rehydrates an existing lineage row. Directories,
		// active producers, unknown sizes and large bodies stay on demand.
		if prior != nil || !shape.isFile || !db.IsTerminalStatus(job.Status) || !policy.Admit(observedSize) {
			continue
		}
		downloaded, captureErr := captureAttemptBody(spec.Name, effectivePath, shape, observedSize)
		if captureErr != nil {
			syncOutputWarnf("warning: job %s artifact %s metadata registered; optional cache capture deferred: %v\n", ids.FormatJobID(job.ID), effectivePath, captureErr)
			continue
		}
		result.Downloaded++
		result.DownloadedBytes += downloaded
	}

	// Union pass (wb306): a driver manifest snapshot can be older than the
	// attempt's final R2 inventory — each child's files land after the last
	// manifest save, so a completed result can exist only in R2. Every listed
	// output that no declaration probed, and that no declaration refused as
	// ambiguous, is still this exact attempt's output: register its remote
	// locator and admit its body under the same policy, so a partial manifest
	// cannot silently omit later R2 outputs. listedOutputs came from this
	// attempt's outputs prefix alone; no other attempt's objects are
	// consulted and no project file is substituted for them.
	var inventoryFailures []error
	for _, info := range listedOutputs {
		rel := strings.TrimPrefix(strings.TrimPrefix(info.Key, outputsPrefix), "/")
		if rel == "" {
			continue
		}
		if _, probed := probedKeys[info.Key]; probed {
			// The declaration pass owns this object's disposition: it is
			// registered under a resolved spelling, or its failure is
			// already reported. Revisiting it would double-count one body.
			continue
		}
		if _, contested := contestedKeys[info.Key]; contested {
			// An unresolved declaration could not choose a backing. Keep
			// that refusal visible even if another declaration succeeded.
			inventoryFailures = append(inventoryFailures, fmt.Errorf("output %s has an ambiguous declaration mapping", info.Key))
			result.Skipped++
			continue
		}
		// Listing-derived paths must never escape the attempt's cache root.
		safeRel, ok := normalizeLocalRelPath(rel)
		if !ok {
			// An unspellable listing entry is neither registrable nor
			// provably foreign; report it rather than skip it silently.
			inventoryFailures = append(inventoryFailures, fmt.Errorf("output %s has an unsafe backing key", info.Key))
			result.Skipped++
			continue
		}
		prior, lookupErr := db.FindArtifactByRunPath(database, job.ID, runIDPtr(runID), safeRel, "")
		if lookupErr != nil && !errors.Is(lookupErr, sql.ErrNoRows) {
			return result, lookupErr
		}
		if prior != nil {
			// Already synchronized under this exact attempt (under any alias
			// name): not a new inventory row, and never a rehydration of
			// evicted or on-demand bytes.
			continue
		}
		shape := cloudArtifactShape{key: info.Key, isFile: true, size: info.SizeBytes}
		observedSize := shape.knownSize()
		if err := registerRemoteOutputMetadata(database, job.ID, runID, "", safeRel, info.Key, observedSize); err != nil {
			return result, err
		}
		result.Added++
		// Large, unknown-size and nonterminal-producer bodies stay on demand
		// under the same admission policy as declared artifacts.
		if !db.IsTerminalStatus(job.Status) || !policy.Admit(observedSize) {
			continue
		}
		downloaded, captureErr := captureAttemptBody("", safeRel, shape, observedSize)
		if captureErr != nil {
			syncOutputWarnf("warning: job %s artifact %s metadata registered; optional cache capture deferred: %v\n", ids.FormatJobID(job.ID), safeRel, captureErr)
			continue
		}
		result.Downloaded++
		result.DownloadedBytes += downloaded
	}
	if len(inventoryFailures) > 0 {
		messages := make([]string, 0, len(inventoryFailures))
		for _, failure := range inventoryFailures {
			messages = append(messages, failure.Error())
		}
		syncOutputWarnf("warning: job %s: %d listed outputs could not be registered: %s\n",
			ids.FormatJobID(job.ID), len(inventoryFailures), strings.Join(messages, "; "))
	}
	if len(failures) > 0 {
		// Confirmed-missing declarations retain best-effort registration.
		// Failed discovery or registration leaves availability unknown.
		if len(transferFailures) > 0 {
			syncOutputWarnf("warning: job %s: %d of %d declared artifacts could not be resolved "+
				"and were skipped; the rest were registered: %s\n",
				ids.FormatJobID(job.ID), len(failures), len(manifest.Artifacts),
				strings.Join(failures, "; "))
			return result, fmt.Errorf("%w for job %s: registered %d, skipped %d: %w",
				errCloudArtifactSyncIncomplete, ids.FormatJobID(job.ID), result.Added, result.Skipped,
				errors.Join(transferFailures...))
		}
		if result.Added == 0 {
			return result, fmt.Errorf("no artifacts could be resolved for job %s: %s",
				ids.FormatJobID(job.ID), strings.Join(failures, "; "))
		}
		syncOutputWarnf("warning: job %s: %d of %d declared artifacts could not be resolved "+
			"and were skipped; the rest were registered: %s\n",
			ids.FormatJobID(job.ID), len(failures), len(manifest.Artifacts),
			strings.Join(failures, "; "))
	}
	if len(inventoryFailures) > 0 {
		// The union above is not complete when listed outputs had to be
		// refused; never report that as a clean success.
		return result, fmt.Errorf("%w for job %s: registered %d, skipped %d: %w",
			errCloudArtifactSyncIncomplete, ids.FormatJobID(job.ID), result.Added, result.Skipped,
			errors.Join(inventoryFailures...))
	}
	if outputsListErr != nil {
		// The attempt's outputs inventory is unknown, so unlisted late
		// outputs could not be enumerated: an incomplete union is an
		// incomplete sync, not a complete success.
		return result, fmt.Errorf("%w for job %s: registered %d, skipped %d: %w",
			errCloudArtifactSyncIncomplete, ids.FormatJobID(job.ID), result.Added, result.Skipped, outputsListErr)
	}
	return result, nil
}

func jobAttemptRunIDs(job *db.Job) []int64 {
	if job != nil && job.LatestRunID != nil && *job.LatestRunID != 0 {
		return []int64{*job.LatestRunID, 0}
	}
	return []int64{0}
}

// objectReaderWithFirstResponseBound bounds the initial response wait. Its
// timer stops before body copying, which has its own progress-based watchdog.
func objectReaderWithFirstResponseBound(ctx context.Context, cancel context.CancelFunc, store cloudArtifactObjectStore, key string, idleTimeout time.Duration) (io.ReadCloser, error) {
	if idleTimeout <= 0 {
		return store.GetObjectReader(ctx, key)
	}

	timer := time.AfterFunc(idleTimeout, cancel)
	body, err := store.GetObjectReader(ctx, key)
	if !timer.Stop() {
		if body != nil {
			body.Close()
		}
		return nil, fmt.Errorf("get object %s: no response headers within %s: %w", key, idleTimeout, context.DeadlineExceeded)
	}
	return body, err
}

func copyCloudObjectToWriterWithIdleTimeout(store cloudArtifactObjectStore, key string, dst io.Writer, idleTimeout time.Duration) (int64, error) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	body, err := objectReaderWithFirstResponseBound(ctx, cancel, store, key, idleTimeout)
	if err != nil {
		return 0, err
	}
	defer body.Close()

	if idleTimeout <= 0 {
		return io.Copy(dst, body)
	}

	progressCh := make(chan struct{}, 1)
	timeoutCh := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		timer := time.NewTimer(idleTimeout)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-progressCh:
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(idleTimeout)
			case <-timer.C:
				timeoutCh <- fmt.Errorf("download stalled: no progress for %s", idleTimeout)
				cancel()
				return
			}
		}
	}()

	pw := &progressWriter{
		w: dst,
		onProgress: func() {
			select {
			case progressCh <- struct{}{}:
			default:
			}
		},
	}

	n, copyErr := io.Copy(pw, body)
	cancel()
	<-done
	select {
	case stallErr := <-timeoutCh:
		return n, stallErr
	default:
	}
	if copyErr != nil {
		return n, copyErr
	}
	return n, nil
}

// downloadCloudObjectToPathAtomic streams an R2 object to dest via a .part
// sibling, teeing into extra when non-nil; dest is renamed into place only
// after a clean close (a failed close leaves incomplete bytes).
func downloadCloudObjectToPathAtomic(store cloudArtifactObjectStore, key, dest string, extra io.Writer, idleTimeout time.Duration) (int64, error) {
	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return 0, err
	}
	tmpDest := dest + ".part"
	f, err := os.Create(tmpDest)
	if err != nil {
		return 0, err
	}
	var w io.Writer = f
	if extra != nil {
		w = io.MultiWriter(f, extra)
	}
	n, copyErr := copyCloudObjectToWriterWithIdleTimeout(store, key, w, idleTimeout)
	closeErr := f.Close()
	if err := cmp.Or(copyErr, closeErr); err != nil {
		_ = os.Remove(tmpDest)
		return 0, err
	}
	if err := os.Rename(tmpDest, dest); err != nil {
		_ = os.Remove(tmpDest)
		return 0, err
	}
	return n, nil
}

func downloadCloudArtifact(store cloudArtifactObjectStore, filesPrefix, relPath, localPath string, idleTimeout time.Duration) (int64, string, error) {
	return downloadCloudArtifactKeys(store, []string{filesPrefix + relPath}, localPath, idleTimeout)
}

func downloadCloudArtifactKeys(store cloudArtifactObjectStore, objectKeys []string, localPath string, idleTimeout time.Duration) (int64, string, error) {
	shape, found, err := probeCloudArtifactKeys(context.Background(), store, objectKeys)
	if err != nil {
		return 0, "", err
	}
	if !found {
		return 0, "", fmt.Errorf("%w: artifact object %s not found", r2resolve.ErrArtifactMissing, strings.Join(objectKeys, ", "))
	}
	return downloadCloudArtifactShape(store, shape, localPath, idleTimeout)
}

// cloudArtifactShape reports what one candidate R2 key resolves to, decided
// from a listing probe alone: an exact object with its observed size, or a
// directory of child objects with their observed total. SizeBytes stays -1
// when the listing did not report a usable size; callers must treat unknown
// as over-limit, never as an empty body.
type cloudArtifactShape struct {
	key        string
	isFile     bool
	size       int64
	childKeys  []string
	childBytes int64
}

// knownSize returns the observed body size, or -1 when it is unknown. A
// negative size is never eligible for automatic admission.
func (s cloudArtifactShape) knownSize() int64 {
	if s.isFile {
		return s.size
	}
	return s.childBytes
}

// probeCloudArtifactShape lists one candidate key's prefix to decide whether
// it names a single object or a directory tree. This is metadata only: no
// body bytes are transferred.
func probeCloudArtifactShape(ctx context.Context, store cloudOutputLister, r2Key string) (cloudArtifactShape, error) {
	listCtx, listCancel := context.WithTimeout(ctx, 30*time.Second)
	objects, err := store.ListObjects(listCtx, r2Key)
	listCancel()
	if err != nil {
		return cloudArtifactShape{}, err
	}
	shape := cloudArtifactShape{key: r2Key, size: -1}
	dirPrefix := r2Key + "/"
	for _, obj := range objects {
		switch {
		case obj.Key == r2Key:
			shape.isFile = true
			shape.size = obj.SizeBytes
		case strings.HasPrefix(obj.Key, dirPrefix):
			shape.childKeys = append(shape.childKeys, obj.Key)
			if shape.childBytes >= 0 {
				if obj.SizeBytes < 0 {
					shape.childBytes = -1
				} else {
					shape.childBytes += obj.SizeBytes
				}
			}
		}
	}
	return shape, nil
}

// probeCloudArtifactKeys probes candidate keys in priority order and returns
// the first confirmed shape. found is false when every candidate is
// confirmed absent; a listing failure surfaces as its own error because an
// unknown listing cannot establish absence.
func probeCloudArtifactKeys(ctx context.Context, store cloudOutputLister, objectKeys []string) (cloudArtifactShape, bool, error) {
	for _, r2Key := range objectKeys {
		shape, err := probeCloudArtifactShape(ctx, store, r2Key)
		if err != nil {
			return cloudArtifactShape{}, false, err
		}
		if shape.isFile || len(shape.childKeys) > 0 {
			return shape, true, nil
		}
	}
	return cloudArtifactShape{}, false, nil
}

// downloadCloudArtifactShape materializes an already-probed object or
// directory into localPath and returns its byte count and digest. A
// directory has no single digest; its digest stays empty, exactly as before.
func downloadCloudArtifactShape(store cloudArtifactObjectStore, shape cloudArtifactShape, localPath string, idleTimeout time.Duration) (int64, string, error) {
	if shape.isFile {
		h := sha256.New()
		n, err := downloadCloudObjectToPathAtomic(store, shape.key, localPath, h, idleTimeout)
		if err != nil {
			return 0, "", err
		}
		return n, fmt.Sprintf("%x", h.Sum(nil)), nil
	}

	if err := os.MkdirAll(localPath, 0o755); err != nil {
		return 0, "", err
	}

	var totalSize int64
	for _, key := range shape.childKeys {
		// Listing-derived paths must not escape localPath.
		relChild, ok := normalizeLocalRelPath(strings.TrimPrefix(key, shape.key+"/"))
		if !ok {
			return 0, "", fmt.Errorf("directory artifact contains unsafe backing key %q", key)
		}
		childPath := filepath.Join(localPath, filepath.FromSlash(relChild))
		n, err := downloadCloudObjectToPathAtomic(store, key, childPath, nil, idleTimeout)
		if err != nil {
			return 0, "", err
		}
		totalSize += n
	}

	return totalSize, "", nil
}

// registerRemoteOutputMetadata records a remote-backed output's identity —
// job, physical attempt, logical path, observed size, and R2 locator —
// without fetching its body. The digest stays empty until an explicit fetch
// hashes the exact bytes; a size that was not observed is recorded as
// unknown (-1), never as an empty body. An existing lineage row keeps its
// digest, stored-path reference, and observed metadata: registration never
// downgrades a verified or legacy local-only row.
func registerRemoteOutputMetadata(database *sql.DB, jobID, runID int64, name, relPath, r2Key string, sizeBytes int64) error {
	if sizeBytes < 0 {
		sizeBytes = -1
	}
	_, err := db.FindArtifactByRunPath(database, jobID, runIDPtr(runID), relPath, name)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	if err == nil {
		// Never downgrade an existing lineage row, whether it holds verified
		// bytes, a legacy local-only path, or previously observed metadata.
		return db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
			JobID:     jobID,
			AttemptID: runID,
			Path:      relPath,
			Name:      name,
			R2Key:     r2Key,
			SizeBytes: sizeBytes,
		})
	}
	if err := db.UpsertArtifactExact(database, db.Artifact{
		JobID:      jobID,
		JobRunID:   runIDPtr(runID),
		Name:       name,
		Path:       relPath,
		StoredPath: "",
		SizeBytes:  sizeBytes,
	}); err != nil {
		return err
	}
	return db.RecordArtifactRemoteCopy(database, db.ArtifactRemoteCopy{
		JobID:     jobID,
		AttemptID: runID,
		Path:      relPath,
		Name:      name,
		R2Key:     r2Key,
		SizeBytes: sizeBytes,
	})
}

// runIDPtr preserves unknown attempt attribution as nil.
func runIDPtr(runID int64) *int64 {
	if runID <= 0 {
		return nil
	}
	return &runID
}

// listCloudJobOutputFiles lists output files for a job by checking R2 for
// both the outputs/ and artifacts/files/ prefixes. When the recorded runs
// yield nothing, it falls back to runs discovered in R2 — a superseded or
// canceled attempt's uploads outlive latest_run_id (see r2resolve.NeedR2Key).
//
// A non-nil error means at least one R2 operation (runs/ discovery or a prefix
// list) failed, so the returned file set may be incomplete — the caller must
// treat this as "cloud status unknown", never "confirmed absent" (wb40). The
// files that did list are still returned.
func listCloudJobOutputFiles(database *sql.DB, r2Client cloudOutputLister, job *db.Job) ([]runner.OutputFile, error) {
	runIDs, discErr := artifactRunIDCandidates(database, r2Client, job)
	result, listErr := listCloudOutputFilesForRuns(r2Client, job.ID, runIDs)
	result = dedupeArtifactSpellings(result)
	sort.Slice(result, func(i, j int) bool {
		return result[i].RelPath < result[j].RelPath
	})
	return result, errors.Join(discErr, listErr)
}

// listCloudOutputFilesForRuns lists each run's outputs and artifact-files
// prefixes concurrently, then merges them in runIDs order — newest attempt
// first, per artifactRunIDCandidates.
//
// The merge order is the whole point. A resumed job uploads one object per
// attempt under the same rel path, each attempt's longer than the last, so
// several runs legitimately offer the same path at different sizes, and every
// one of those objects is intact and self-consistent. Each listing therefore
// writes to its own slot, so the caller's precedence rather than arrival time
// decides which attempt's copy `weft artifact get` hands back (wb70).
func listCloudOutputFilesForRuns(r2Client cloudOutputLister, jobID int64, runIDs []int64) ([]runner.OutputFile, error) {
	files, err := listCloudOutputFilesForRunsExact(r2Client, jobID, runIDs)
	result := make([]runner.OutputFile, 0, len(files))
	seen := make(map[string]struct{}, len(files))
	for _, file := range files {
		if file.RelPath == "" {
			continue
		}
		if _, ok := seen[file.RelPath]; ok {
			continue
		}
		seen[file.RelPath] = struct{}{}
		result = append(result, file)
	}
	return result, err
}

func listCloudOutputFilesForRunsExact(r2Client cloudOutputLister, jobID int64, runIDs []int64) ([]runner.OutputFile, error) {
	// Two slots per run: outputs prefix first, then artifact files.
	slots := make([][]runner.OutputFile, 2*len(runIDs))
	var mu sync.Mutex
	var listErrs []error
	recordErr := func(err error) {
		if err == nil {
			return
		}
		mu.Lock()
		listErrs = append(listErrs, err)
		mu.Unlock()
	}
	listInto := func(slot int, prefix, displayPrefix string) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		files, err := r2Client.ListObjects(ctx, prefix)
		cancel()
		if err != nil {
			recordErr(fmt.Errorf("list %s: %w", prefix, err))
			return
		}
		out := make([]runner.OutputFile, 0, len(files))
		for _, f := range files {
			out = append(out, runner.OutputFile{
				RelPath:   displayPrefix + strings.TrimPrefix(f.Key, prefix),
				SizeBytes: f.SizeBytes,
				R2Key:     f.Key,
			})
		}
		slots[slot] = out
	}

	var wg sync.WaitGroup
	for i, runID := range runIDs {
		wg.Add(2)
		go func() {
			defer wg.Done()
			listInto(2*i, r2keys.JobAttemptOutputsPrefix(jobID, runID), "")
		}()
		go func() {
			defer wg.Done()
			listInto(2*i+1, r2keys.JobAttemptArtifactFilesPrefix(jobID, runID), "artifacts/")
		}()
	}
	wg.Wait()

	result := make([]runner.OutputFile, 0)
	for _, slot := range slots {
		for _, f := range slot {
			if f.RelPath != "" {
				result = append(result, f)
			}
		}
	}
	return result, errors.Join(listErrs...)
}

// dedupeArtifactSpellings collapses the legacy dual representation of
// declared artifacts under convention output dirs. Runs uploaded before
// single-backing publication may contain the same payload under the outputs
// prefix ("output/f") and artifact-files prefix (displayed
// "artifacts/output/f"). When sizes agree, keep one row,
// preferring the plain spelling. Size disagreement means genuinely different
// objects (e.g. a literal artifacts/ directory in the working dir), so both
// rows are kept.
func dedupeArtifactSpellings(files []runner.OutputFile) []runner.OutputFile {
	out := make([]runner.OutputFile, 0, len(files))
	canonIdx := make(map[string]int, len(files))
	for _, f := range files {
		canon := canonicalArtifactRelPath(f.RelPath)
		i, ok := canonIdx[canon]
		if !ok {
			canonIdx[canon] = len(out)
			out = append(out, f)
			continue
		}
		if out[i].SizeBytes == f.SizeBytes {
			if strings.HasPrefix(out[i].RelPath, "artifacts/") && !strings.HasPrefix(f.RelPath, "artifacts/") {
				out[i] = f
			}
			continue
		}
		out = append(out, f)
	}
	return out
}
