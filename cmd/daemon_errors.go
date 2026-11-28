package cmd

import (
	"encoding/json"
	"fmt"
	"sort"
	"time"

	"github.com/osteele/weft/internal/daemoncontrol"
	"github.com/osteele/weft/internal/logging"
	"github.com/spf13/cobra"
)

var daemonErrorsFile string
var daemonErrorsLines int
var daemonErrorsJSON bool

var daemonErrorsCmd = &cobra.Command{
	Use: "errors", Short: "Count repeated warnings and errors in daemon output",
	Args: cobra.NoArgs,
	RunE: runDaemonErrors,
}

func init() {
	daemonCmd.AddCommand(daemonErrorsCmd)
	daemonErrorsCmd.Flags().StringVar(&daemonErrorsFile, "file", "", "Read a specific daemon log file")
	daemonErrorsCmd.Flags().IntVar(&daemonErrorsLines, "lines", 200000, "Count only this many most recent lines")
	daemonErrorsCmd.Flags().BoolVar(&daemonErrorsJSON, "json", false, "Emit machine-readable JSON")
}

func runDaemonErrors(cmd *cobra.Command, _ []string) error {
	path := daemonErrorsFile
	if path == "" {
		path = daemoncontrol.DefaultPaths().StderrLog
	}
	result, readErr := logging.ReadCensus(cmd.Context(), path, daemonErrorsLines)
	if readErr != nil && result.Kind == "" {
		return fmt.Errorf("read daemon log census: %w", readErr)
	}
	if err := result.Validate(); err != nil {
		return fmt.Errorf("invalid daemon log census: %w", err)
	}
	if daemonErrorsJSON {
		enc := json.NewEncoder(cmd.OutOrStdout())
		enc.SetIndent("", "  ")
		if err := enc.Encode(result); err != nil {
			return err
		}
	} else {
		fmt.Fprintf(cmd.OutOrStdout(), "Daemon error census (%d recent lines; complete=%t)\nSource: %s\nAs of: %s\n", result.WindowLines, result.Complete, result.Source, result.AsOf.Format(time.RFC3339Nano))
		if result.WindowStart != nil && result.WindowEnd != nil {
			fmt.Fprintf(cmd.OutOrStdout(), "Byte window: %d-%d\n", *result.WindowStart, *result.WindowEnd)
		}
		if result.SourceAgeSeconds == nil {
			fmt.Fprintln(cmd.OutOrStdout(), "Source age: unknown")
		} else {
			fmt.Fprintf(cmd.OutOrStdout(), "Source age: %.3fs\n", *result.SourceAgeSeconds)
		}
		sort.SliceStable(result.Counts, func(i, j int) bool { return result.Counts[i].Count > result.Counts[j].Count })
		for _, c := range result.Counts {
			subject := c.Subject
			if subject != "" {
				subject = " [" + subject + "]"
			}
			fmt.Fprintf(cmd.OutOrStdout(), "%s%s: %d\n", c.Site, subject, c.Count)
		}
		fmt.Fprintf(cmd.OutOrStdout(), "warning/error lines: %d; unclassified: %d; malformed: %d\n", result.WarningErrorLines, result.Unclassified, result.Malformed)
		if result.Diagnostic != "" {
			fmt.Fprintf(cmd.OutOrStdout(), "diagnostic: %s\n", result.Diagnostic)
		}
	}
	if readErr != nil {
		return fmt.Errorf("read daemon log census: %w", readErr)
	}
	if !result.Complete {
		return fmt.Errorf("incomplete daemon error census: %s", result.Diagnostic)
	}
	return nil
}
