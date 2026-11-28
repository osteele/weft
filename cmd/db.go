package cmd

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/telemetryarchive"
	"github.com/spf13/cobra"
)

var dbCmd = &cobra.Command{
	Use:   "db",
	Short: "Manage the local jobs database",
	Long: `Manage $XDG_STATE_HOME/weft/jobs.db: take snapshots, archive terminal
raw telemetry, prune old snapshots, and inspect the schema.

Automatic snapshots are written to $XDG_STATE_HOME/weft/backups/ before any schema
migration. Manual snapshots can be taken at any time with "weft db snapshot".`,
}

var dbSnapshotCmd = &cobra.Command{
	Use:   "snapshot",
	Short: "Write a consistent snapshot of the jobs database",
	Long: `Take a consistent point-in-time snapshot of the jobs database using
SQLite's VACUUM INTO. The destination is a self-contained .db file with no
companion -wal/-shm; it can be opened directly by sqlite3 or by analysis tools.

Snapshots are written to $XDG_STATE_HOME/weft/backups/jobs.db.snapshot-<timestamp>.db
by default. Pass --out PATH to override.

Pass --replace-recovery to retain a verified snapshot of the current database
instead of the recorded pre-migration copy, retiring that older copy only after
the replacement and its ownership record are durable. Pending migrations and
unknown recovery state are refused; no migration is run. This cannot be combined
with --out. Archive an older recovery point first if it must remain recoverable.

Suitable for periodic backups (e.g. daily via launchd/cron) and ad-hoc dumps
for offline analysis.`,
	Args: usageArgs(cobra.NoArgs),
	RunE: runDBSnapshot,
}

var dbGCCmd = &cobra.Command{
	Use:   "gc",
	Short: "Prune old database snapshots",
	Long: `Delete old snapshots from $XDG_STATE_HOME/weft/backups/, keeping the N
most recent eligible standalone snapshots. Defaults to keeping the newest one.
Recorded retained and pending recovery copies are protected even with --keep 0.
Use "db snapshot --replace-recovery" to replace retained recovery ownership.

Only jobs.db.pre-migration-*.db and jobs.db.snapshot-*.db files are eligible.
Snapshots with SQLite -journal, -wal, or -shm companions are reported and
retained outside the keep count. Unrelated files are untouched.

Without --apply, the command runs in dry-run mode and only prints what would
be deleted.`,
	Args: usageArgs(cobra.NoArgs),
	RunE: runDBGC,
}

var dbArchiveTelemetryCmd = &cobra.Command{
	Use:   "archive-telemetry",
	Short: "Bank terminal raw telemetry in R2 and prune local copies",
	Long: `Publish terminal per-sample telemetry to its attempt-scoped R2 key, bind a
verified receipt (key, size, SHA-256, ETag), then prune the relational rows
and release legacy local copies under the data root. Compact per-attempt
summaries remain in SQLite. A source is removed only after R2 confirms the
exact bytes; failed or unverifiable uploads leave it in place and are listed
as pending. The command is resumable, bounded by --limit and --run, and runs
as a dry run unless --apply is passed.

Pass --compact to reclaim freed SQLite pages after archival; compaction may
need to wait for other database writers.`,
	Args: usageArgs(cobra.NoArgs),
	RunE: runDBArchiveTelemetry,
}

var (
	dbSnapshotOut             string
	dbSnapshotReplaceRecovery bool
	dbGCKeep                  int
	dbGCApply                 bool
	dbArchiveTelemetryApply   bool
	dbArchiveTelemetryCompact bool
	dbArchiveTelemetryLimit   int
	dbArchiveTelemetryRun     int64
)

func init() {
	rootCmd.AddCommand(dbCmd)
	dbCmd.AddCommand(dbSnapshotCmd)
	dbCmd.AddCommand(dbGCCmd)
	dbCmd.AddCommand(dbArchiveTelemetryCmd)

	dbSnapshotCmd.Flags().StringVar(&dbSnapshotOut, "out", "", "Destination path (default: $XDG_STATE_HOME/weft/backups/jobs.db.snapshot-<timestamp>.db)")
	dbSnapshotCmd.Flags().BoolVar(&dbSnapshotReplaceRecovery, "replace-recovery", false, "Replace retained recovery ownership with a verified current snapshot and retire the previous copy")
	dbSnapshotCmd.MarkFlagsMutuallyExclusive("out", "replace-recovery")
	dbGCCmd.Flags().IntVar(&dbGCKeep, "keep", 1, "Number of newest snapshots to keep in addition to recorded recovery ownership")
	dbGCCmd.Flags().BoolVar(&dbGCApply, "apply", false, "Delete files (without this flag, only preview)")
	dbArchiveTelemetryCmd.Flags().BoolVar(&dbArchiveTelemetryApply, "apply", false, "Publish to R2, bind receipts, then prune rows and release local copies (without this flag, only preview)")
	dbArchiveTelemetryCmd.Flags().BoolVar(&dbArchiveTelemetryCompact, "compact", false, "VACUUM the database after archival")
	dbArchiveTelemetryCmd.Flags().IntVar(&dbArchiveTelemetryLimit, "limit", 0, "Maximum attempts with relational rows, and maximum local copies, to process (0 means all)")
	dbArchiveTelemetryCmd.Flags().Int64Var(&dbArchiveTelemetryRun, "run", 0, "Process only this attempt ID")
}

func runDBArchiveTelemetry(cmd *cobra.Command, _ []string) error {
	if dbArchiveTelemetryLimit < 0 {
		return usageErrorf("--limit must be >= 0")
	}
	if dbArchiveTelemetryRun < 0 {
		return usageErrorf("--run must be a positive attempt ID")
	}
	if dbArchiveTelemetryCompact && !dbArchiveTelemetryApply {
		return usageErrorf("--compact requires --apply")
	}
	database, err := db.Open()
	if err != nil {
		return err
	}
	defer database.Close()
	out := cmd.OutOrStdout()
	candidates, err := db.ListTelemetryArchiveCandidatesForAttempt(database, dbArchiveTelemetryRun, dbArchiveTelemetryLimit)
	if err != nil {
		return err
	}
	local, err := db.ListLocalRawTelemetryObjects(database, dbArchiveTelemetryRun, dbArchiveTelemetryLimit)
	if err != nil {
		return err
	}
	summary, err := db.SummarizeLocalRawTelemetryObjects(database, dbArchiveTelemetryRun)
	if err != nil {
		return err
	}
	var timeseriesRows, richRows, hostRows int64
	for _, candidate := range candidates {
		timeseriesRows += candidate.TimeseriesSamples
		richRows += candidate.RichSamples
		hostRows += candidate.HostSamples
	}
	fmt.Fprintf(out, "Terminal attempts with relational rows: %d\nTimeseries rows: %d\nRich telemetry rows: %d\nHost telemetry rows: %d\n",
		len(candidates), timeseriesRows, richRows, hostRows)
	fmt.Fprintf(out, "Local raw archives pending R2 publication: %d (%s)\nLocal raw copies already covered by R2 receipts: %d (%s)\n",
		summary.PendingObjects, humanizeBytes(summary.PendingBytes), summary.SupersededObjects, humanizeBytes(summary.SupersededBytes))
	if !dbArchiveTelemetryApply {
		fmt.Fprintln(out, "Dry run: nothing changed. Pass --apply to publish to R2, bind receipts, prune rows and release local copies.")
		return nil
	}
	if len(candidates) == 0 && len(local) == 0 && !dbArchiveTelemetryCompact {
		return nil
	}
	var store telemetryarchive.ObjectStore
	if len(candidates) > 0 || len(local) > 0 {
		store, err = openTelemetryObjectStore()
		if err != nil {
			return fmt.Errorf("R2 is required to bank raw telemetry; nothing was changed: %w", err)
		}
	}
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	bankErr := applyTelemetryBanking(ctx, out, database, store, candidates, local)
	if dbArchiveTelemetryCompact {
		fmt.Fprintln(out, "Compacting database...")
		if err := db.Compact(database); err != nil {
			return errors.Join(bankErr, err)
		}
	}
	return bankErr
}

// applyTelemetryBanking processes each attempt, each raw kind within it, and
// each legacy local copy independently: one item's failure leaves that item's
// sources in place, is reported, and does not stop or hide the others.
// Verified snapshot custody permits eviction of covered cache rows; complete
// producer-source proof remains a separate backfill condition.
func applyTelemetryBanking(ctx context.Context, out io.Writer, database *sql.DB, store telemetryarchive.ObjectStore,
	candidates []db.TelemetryArchiveCandidate, local []db.RawTelemetryObject) error {
	pending, unreleased := 0, 0
	for i, candidate := range candidates {
		itemCtx, cancel := context.WithTimeout(ctx, telemetryItemTimeout)
		err := archiveTelemetryCandidate(itemCtx, database, store, candidate)
		cancel()
		for _, failure := range bankingFailures(err) {
			switch {
			case errors.Is(failure, telemetryarchive.ErrLocalReleaseFailed):
				unreleased++
				fmt.Fprintf(out, "Banked wj%d attempt %d, but release of the superseded local copy did not complete: %v\n", candidate.JobID, candidate.AttemptID, failure)
			default:
				pending++
				fmt.Fprintf(out, "Pending wj%d attempt %d (rows retained): %v\n", candidate.JobID, candidate.AttemptID, failure)
			}
		}
		if (i+1)%100 == 0 || i+1 == len(candidates) {
			fmt.Fprintf(out, "Processed %d/%d attempts with relational rows\n", i+1, len(candidates))
		}
	}
	for _, listed := range local {
		// The relational pass may already have banked this copy.
		obj, err := db.GetRawTelemetryObject(database, listed.AttemptID, listed.Kind)
		if err != nil {
			pending++
			fmt.Fprintf(out, "Pending wj%d attempt %d %s: %v\n", listed.JobID, listed.AttemptID, listed.Kind, err)
			continue
		}
		if obj == nil || obj.StoredPath == "" {
			continue
		}
		itemCtx, cancel := context.WithTimeout(ctx, telemetryItemTimeout)
		result, err := telemetryarchive.BankLocalObject(itemCtx, database, store, *obj)
		cancel()
		switch {
		case err == nil:
			fmt.Fprintf(out, "Banked wj%d attempt %d %s: %d bytes sha256 %s at %s; released %s\n",
				obj.JobID, obj.AttemptID, obj.Kind, result.Receipt.Size, result.Receipt.SHA256, result.Receipt.Key, releasedLabel(result.Released))
		case errors.Is(err, telemetryarchive.ErrLocalReleaseFailed):
			unreleased++
			fmt.Fprintf(out, "Banked wj%d attempt %d %s at %s, but release of the local copy did not complete: %v\n",
				obj.JobID, obj.AttemptID, obj.Kind, result.Receipt.Key, err)
		default:
			pending++
			fmt.Fprintf(out, "Pending wj%d attempt %d %s (local copy %s retained): %v\n",
				obj.JobID, obj.AttemptID, obj.Kind, obj.StoredPath, err)
		}
	}
	if pending > 0 || unreleased > 0 {
		return fmt.Errorf("%d raw telemetry item(s) remain pending with their sources retained, and %d superseded local copy(ies) were not fully released; rerun to resume",
			pending, unreleased)
	}
	return nil
}

// bankingFailures flattens the independent per-kind failures joined into err
// so each one is classified and reported on its own.
func bankingFailures(err error) []error {
	if err == nil {
		return nil
	}
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		var failures []error
		for _, inner := range joined.Unwrap() {
			failures = append(failures, bankingFailures(inner)...)
		}
		return failures
	}
	return []error{err}
}

func releasedLabel(storedPath string) string {
	if storedPath == "" {
		return "nothing (another record still references the local copy)"
	}
	return "local copy " + storedPath
}

// archiveTelemetryCandidate banks every relational raw stream of one
// terminal attempt. Kinds are independent: each is attempted, and every
// failure is returned joined so none hides another. Verified snapshots can
// release their covered cache rows while producer backfill remains eligible.
func archiveTelemetryCandidate(ctx context.Context, database *sql.DB, store telemetryarchive.ObjectStore, candidate db.TelemetryArchiveCandidate) error {
	var errs []error
	if candidate.TimeseriesSamples > 0 {
		if err := telemetryarchive.ArchiveTimeseriesRows(ctx, database, store, candidate.JobID, candidate.AttemptID); err != nil {
			errs = append(errs, err)
		}
	}
	if candidate.RichSamples > 0 {
		if err := telemetryarchive.ArchiveRichRows(ctx, database, store, candidate.JobID, candidate.AttemptID); err != nil {
			errs = append(errs, err)
		}
	}
	if candidate.HostSamples > 0 {
		if err := telemetryarchive.ArchiveHostRows(ctx, database, store, candidate.JobID, candidate.AttemptID); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func runDBSnapshot(cmd *cobra.Command, _ []string) error {
	if dbSnapshotReplaceRecovery {
		rotation, err := db.RotateRecoverySnapshot(cmd.Context())
		if err != nil {
			return err
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Retained recovery snapshot: %s (%s)\n", rotation.Path, humanizeBytes(rotation.Bytes))
		if rotation.PreviousPath != "" {
			fmt.Fprintf(cmd.OutOrStdout(), "Retired previous recovery copy: %s (%s)\n", rotation.PreviousPath, humanizeBytes(rotation.PreviousBytes))
		}
		return nil
	}

	database, err := db.Open()
	if err != nil {
		return err
	}
	defer database.Close()

	dest := dbSnapshotOut
	if dest == "" {
		dest = db.ManualSnapshotPath()
	} else {
		abs, err := filepath.Abs(dest)
		if err != nil {
			return fmt.Errorf("resolve --out %q: %w", dest, err)
		}
		dest = abs
	}

	if err := db.Snapshot(database, dest); err != nil {
		return err
	}
	info, _ := os.Stat(dest)
	if info != nil {
		fmt.Fprintf(cmd.OutOrStdout(), "Wrote snapshot: %s (%s)\n", dest, humanizeBytes(info.Size()))
	} else {
		fmt.Fprintf(cmd.OutOrStdout(), "Wrote snapshot: %s\n", dest)
	}
	return nil
}

func runDBGC(cmd *cobra.Command, _ []string) error {
	return pruneDBSnapshots(cmd, dbGCKeep, dbGCApply)
}

func pruneDBSnapshots(cmd *cobra.Command, keep int, apply bool) error {
	if keep < 0 {
		return usageErrorf("--keep must be >= 0")
	}

	toDelete, err := db.PlanSnapshotPrune(keep)
	if err != nil {
		return err
	}
	if len(toDelete) == 0 {
		fmt.Fprintf(cmd.OutOrStdout(), "Nothing to prune (keeping %d newest snapshot(s) and recorded migration recovery copies)\n", keep)
		return nil
	}
	var totalBytes int64
	for _, entry := range toDelete {
		totalBytes += entry.Bytes
		verb := "Would delete"
		if apply {
			verb = "Deleting"
		}
		fmt.Fprintf(cmd.OutOrStdout(), "%s %s\n", verb, entry.Path)
	}

	if !apply {
		fmt.Fprintf(cmd.OutOrStdout(), "Would free: %s (%d bytes)\n", humanizeBytes(totalBytes), totalBytes)
		fmt.Fprintf(cmd.OutOrStdout(), "Dry run: no files deleted. Pass --apply to delete.\n")
		return nil
	}

	deleted, err := db.PruneSnapshots(keep)
	var released int64
	for _, entry := range deleted {
		released += entry.Bytes
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Deleted %d snapshot(s), released %s of logical copies\n", len(deleted), humanizeBytes(released))
	if err != nil {
		return fmt.Errorf("prune: %w", err)
	}
	return nil
}
