package cmd

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/ui/terminal"
	"github.com/spf13/cobra"
)

var watchCmd = &cobra.Command{
	Use:   "watch [job-id... | jobs | campaign | instance | system | project]",
	Short: "Watch jobs, instances, campaigns, or projects",
	Long: `Watch active system state.

With job IDs, watches those specific jobs until they reach a terminal state.
Without arguments, watches all cloud instances and on-prem jobs (same as
"weft watch instance" or "weft watch system"). Use a subcommand to watch a
specific resource type.

The system subcommand is an alias for instance.`,
	RunE: runWatchCommand,
}

var (
	watchTUI              bool
	watchPlain            bool
	watchFollow           bool
	watchTransitionsOnly  bool
	watchJSONLines        bool
	watchUntilAnyTerminal bool
)

func init() {
	rootCmd.AddCommand(watchCmd)
	configureWatchFlags(watchCmd)
}

func configureWatchFlags(cmd *cobra.Command) {
	cmd.Flags().BoolVar(&watchTUI, "tui", false, "Force interactive TUI mode")
	cmd.Flags().BoolVar(&watchPlain, "plain", false, "Force plain text mode")
	cmd.Flags().BoolVarP(&watchFollow, "follow", "f", false, "Keep printing summaries even when nothing is active")
	addWatchEventFlags(cmd)
	cmd.MarkFlagsMutuallyExclusive("tui", "plain")
}

// addWatchEventFlags registers the streaming/transition flags shared by all
// plain-mode watch commands and the related mutual-exclusivity rules.
// Callers must register --tui and --follow before calling this helper.
func addWatchEventFlags(cmd *cobra.Command) {
	cmd.Flags().BoolVar(&watchTransitionsOnly, "transitions-only", false, "Emit one line per status change instead of full snapshots")
	cmd.Flags().BoolVar(&watchJSONLines, "jsonl", false, "Emit JSON Lines output (one JSON object per line)")
	cmd.Flags().BoolVar(&watchUntilAnyTerminal, "until-any-terminal", false, "Exit on the first terminal status transition")
	cmd.MarkFlagsMutuallyExclusive("follow", "until-any-terminal")
	if cmd.Flags().Lookup("tui") != nil {
		cmd.MarkFlagsMutuallyExclusive("tui", "transitions-only")
		cmd.MarkFlagsMutuallyExclusive("tui", "jsonl")
	}
}

// watchPlainOptions assembles the plain-mode watch options from the shared
// flag globals.
func watchPlainOptions() terminal.WatchPlainOptions {
	return terminal.WatchPlainOptions{
		Follow:           watchFollow,
		TransitionsOnly:  watchTransitionsOnly,
		JSONLines:        watchJSONLines,
		UntilAnyTerminal: watchUntilAnyTerminal,
	}
}

func runWatchCommand(cmd *cobra.Command, args []string) error {
	// If args look like job IDs, watch those specific jobs instead of
	// showing system-wide state.
	if len(args) > 0 {
		jobIDs, err := ParseJobIDs(args)
		if err != nil {
			return err
		}
		database, err := db.OpenForReading()
		if err != nil {
			return fmt.Errorf("open database: %w", err)
		}
		defer database.Close()
		return terminal.WatchJobsPlain(database, jobIDs, watchPlainOptions())
	}

	useTUI, err := resolveTUIMode(watchTUI, watchPlain, hasTerminalIO(), inAgentContext())
	if err != nil {
		return err
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	agentdeploy.StartBackgroundPrewarm("linux", "amd64")

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	if useTUI {
		return runWatchLoop(cmd.Context(), database, cfg)
	}
	return terminal.WatchAllPlain(database, cfg, watchPlainOptions())
}

func runInstanceWatch(cmd *cobra.Command, args []string) error {
	useTUI, err := resolveTUIMode(watchTUI, watchPlain, hasTerminalIO(), inAgentContext())
	if err != nil {
		return err
	}

	instanceIDs, err := parseInstanceWatchIDs(args)
	if err != nil {
		return err
	}

	cfg, err := config.Load()
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	agentdeploy.StartBackgroundPrewarm("linux", "amd64")

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	if len(instanceIDs) > 0 {
		return watchAndReport(cmd.Context(), database, useTUI, terminal.ModeInstances, instanceIDs, nil, "")
	}
	if useTUI {
		return runWatchLoop(cmd.Context(), database, cfg)
	}
	return terminal.WatchAllPlain(database, cfg, watchPlainOptions())
}

func parseInstanceWatchIDs(args []string) ([]int64, error) {
	instanceIDs := make([]int64, 0, len(args))
	for _, arg := range args {
		id, err := ids.ParseInstanceID(arg)
		if err != nil {
			return nil, usageErrorf("invalid instance ID %q: %v", arg, err)
		}
		instanceIDs = append(instanceIDs, id)
	}
	return instanceIDs, nil
}

func runWatchLoop(ctx context.Context, database *sql.DB, cfg *config.Config) error {
	return terminal.RunWatchLoop(ctx, database, cfg)
}

func runLaunchProgram(ctx context.Context, database *sql.DB, cfg *config.Config, groups []campaign.InstanceGroup, opts campaign.LaunchOpts, gpuFilter string, jobIDFilter map[int64]bool, reconciling bool, fromWatch bool, inlineWatchEnabled bool) (terminal.LaunchResult, error) {
	return terminal.RunLaunchProgram(ctx, database, cfg, groups, opts, gpuFilter, jobIDFilter, reconciling, fromWatch, inlineWatchEnabled)
}
