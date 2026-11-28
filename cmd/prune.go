package cmd

import (
	"database/sql"
	"errors"
	"fmt"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/telemetryarchive"
	"github.com/spf13/cobra"
)

func init() {
	rootCmd.AddCommand(newPruneCmd())
}

func newPruneCmd() *cobra.Command {
	var apply bool
	cmd := &cobra.Command{
		Use:   "prune",
		Short: "Reclaim disposable local Weft storage",
		Long: `Preview cleanup of disposable local Weft storage. Pass --apply to
remove eligible files. Existing collectors retain their custody and concurrency
guards. Each collector runs independently, so a blocked store does not prevent
cleanup of another store.

The active jobs database, submission packets, producer outputs, research working
trees, and recovery evidence are not deleted. This command does not launch jobs,
upload unbanked telemetry, compact SQLite, or terminate processes. Logical bytes
removed are not a measurement of physical free space on copy-on-write filesystems.`,
		Args: usageArgs(cobra.NoArgs),
		RunE: func(cmd *cobra.Command, _ []string) error {
			return pruneLocalStorage(cmd, apply)
		},
	}
	cmd.Flags().BoolVar(&apply, "apply", false, "Remove eligible files (default is a preview)")
	return cmd
}

func pruneLocalStorage(cmd *cobra.Command, apply bool) error {
	if !apply {
		fmt.Fprintln(cmd.OutOrStdout(), "Dry run: no files will be deleted. Pass --apply to prune.")
	}
	var failures []error
	run := func(name string, collect func() error) {
		fmt.Fprintf(cmd.OutOrStdout(), "\n%s:\n", name)
		if err := collect(); err != nil {
			failures = append(failures, fmt.Errorf("%s: %w", name, err))
			fmt.Fprintf(cmd.ErrOrStderr(), "%s: %v\n", name, err)
		}
	}
	run("Payload staging", func() error {
		result, err := collectPayloadStagingForPrune(cmd.Context(), apply)
		printPayloadPruneText(cmd.OutOrStdout(), result, apply)
		if err != nil {
			return err
		}
		if result.Report != nil && len(result.Report.ErrorEntries()) > 0 {
			return fmt.Errorf("%d payload entries could not be classified or removed", len(result.Report.ErrorEntries()))
		}
		return nil
	})
	run("Job-output cache", func() error {
		database, err := openPruneDatabase(apply)
		if err != nil {
			return err
		}
		defer database.Close()
		return pruneArtifactCache(cmd, database, 0, apply, 0)
	})
	run("Agent executable cache", func() error {
		return pruneAgentBuildCache(cmd, apply)
	})
	run("Receipt-backed telemetry copies", func() error {
		return prunePublishedTelemetryCopies(cmd, apply)
	})
	run("Database recovery copies", func() error {
		return pruneDBSnapshots(cmd, 1, apply)
	})
	return errors.Join(failures...)
}

func prunePublishedTelemetryCopies(cmd *cobra.Command, apply bool) error {
	database, err := openPruneDatabase(apply)
	if err != nil {
		return err
	}
	defer database.Close()
	objects, err := db.ListLocalRawTelemetryObjects(database, 0, 0)
	if err != nil {
		return err
	}
	var failures []error
	var eligible, pending int
	var bytes int64
	for _, object := range objects {
		if err := cmd.Context().Err(); err != nil {
			return errors.Join(append(failures, err)...)
		}
		if !object.Durable() {
			pending++
			continue
		}
		eligible++
		if !apply {
			bytes += object.SizeBytes
			continue
		}
		// A durable registry receipt already names the exact published bytes.
		// Banking an already durable object only releases its superseded local
		// body and acknowledges removal; it does not need an object store.
		result, err := telemetryarchive.BankLocalObject(cmd.Context(), database, nil, object)
		if err != nil {
			failures = append(failures, fmt.Errorf("attempt %d %s: %w", object.AttemptID, object.Kind, err))
			continue
		}
		if result.Released != "" {
			bytes += result.Receipt.Size
		}
	}
	verb := "Would release"
	if apply {
		verb = "Released"
	}
	fmt.Fprintf(cmd.OutOrStdout(), "%s up to %d logical bytes across %d receipt-backed copies; retained %d copies awaiting publication.\n", verb, bytes, eligible, pending)
	return errors.Join(failures...)
}

func openPruneDatabase(apply bool) (*sql.DB, error) {
	if apply {
		return db.Open()
	}
	return db.OpenReadOnlyForReading()
}
