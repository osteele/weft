package cmd

import (
	"errors"
	"fmt"

	"github.com/osteele/weft/internal/secretmigrate"
	"github.com/spf13/cobra"
)

var (
	migrateApply    bool
	migrateConflict string
)

var secretMigrateCmd = &cobra.Command{
	Use:   "migrate",
	Short: "Move plaintext Weft credentials into the secret store",
	Long: `Move plaintext Weft credentials into the secret store and replace them
with secret:NAME references.

Dry run by default: it inventories every supported location and prints what
would move, with values redacted. Pass --apply to perform the migration.

Locations covered (all Weft-owned):
  config.toml        [r2], [r2.rental], [r2.inventory], legacy [vastai.r2],
                     [edge.inbound], [edge.view] credential pairs, [llm] api_key
  config.yaml        the same credential fields in the legacy YAML config
                     (active when config.toml does not exist; both files are
                     covered when both exist)
  ~/.config/weft/config   ANTHROPIC_API_KEY, OPENROUTER_API_KEY (and CLAUDE/
                     CLAUDEM variants), TYPESAFE_API_KEY, SLACK_WEBHOOK lines
  fly-builder.env    credential-looking keys (WEFT_* and others)
  ~/.config/weft/vastai/vast_api_key   the weft-owned Vast.ai key file

[llm] api_key references the existing openrouter_api_key secret when that
name already holds the same value, instead of storing a duplicate.

Two Weft-owned sources that hold different values for the same target name
refuse the run and name the sources: keep/overwrite decide an existing STORE
value, never which input wins. External third-party files are never rewritten
or removed: the vastai CLI's own ~/.config/vastai/vast_api_key and
~/.vast_api_key are imported at most (labeled external); flyctl's
~/.fly/config.yml is entirely outside the migration.

Every value is written to the store and read back before any plaintext is
rewritten, and each source is verified unchanged since inventory before it is
rewritten, so a failed store write leaves the originals in place and usable.
Re-running is idempotent. Nothing is deleted but the weft-owned Vast.ai key
file, and only after its value is verified in the store.`,
	Args:                  usageArgs(cobra.NoArgs),
	DisableFlagsInUseLine: true,
	RunE: func(cmd *cobra.Command, args []string) error {
		switch migrateConflict {
		case "", "overwrite", "keep":
		default:
			return fmt.Errorf("unknown --conflict %q (expected overwrite or keep)", migrateConflict)
		}
		var report secretmigrate.Report
		migrate := func() error {
			var runErr error
			report, runErr = secretmigrate.Run(secretmigrate.Options{
				Apply:    migrateApply,
				Conflict: migrateConflict,
			})
			return runErr
		}
		var err error
		if migrateApply {
			err = withSecretStoreLock(migrate)
		} else {
			err = migrate()
		}
		printMigrateReport(cmd, report)
		if err != nil {
			var conflict *secretmigrate.ConflictError
			if errors.As(err, &conflict) {
				return err
			}
			var collision *secretmigrate.SourceCollisionError
			if errors.As(err, &collision) {
				return err
			}
			if report.Failed {
				return fmt.Errorf("migration failed; originals are preserved: %w", err)
			}
			return err
		}
		if report.Failed {
			return fmt.Errorf("migration failed; secrets already stored keep working, but some plaintext sources remain — re-run 'weft secret migrate' to repair")
		}
		return nil
	},
}

func printMigrateReport(cmd *cobra.Command, report secretmigrate.Report) {
	out := cmd.OutOrStdout()
	if report.DryRun {
		fmt.Fprintln(out, "Dry run (pass --apply to migrate); values are redacted:")
	} else {
		fmt.Fprintln(out, "Migration results:")
	}
	for _, item := range report.Items {
		line := fmt.Sprintf("  %-55s -> %s", item.Source, item.SecretName)
		switch {
		case item.Outcome == "failed":
			line += "  FAILED (" + item.Action + ")"
		case report.DryRun:
			switch item.Action {
			case secretmigrate.ActionStore:
				line += "  would store"
			case secretmigrate.ActionStored:
				line += "  already stored"
			case secretmigrate.ActionConflict:
				line += "  CONFLICT"
			}
		default:
			line += "  done"
		}
		if item.Detail != "" {
			line += "\n      " + item.Detail
		}
		if item.Err != "" {
			line += "\n      error: " + item.Err
		}
		fmt.Fprintln(out, line)
	}
	for _, note := range report.Notes {
		fmt.Fprintf(out, "  note: %s\n", note)
	}
}

func init() {
	secretCmd.AddCommand(secretMigrateCmd)
	secretMigrateCmd.Flags().BoolVar(&migrateApply, "apply", false,
		"perform the migration (the default is a redacted dry run)")
	secretMigrateCmd.Flags().StringVar(&migrateConflict, "conflict", "",
		"when a secret already exists with a different value: overwrite, or keep (reference the existing value)")
}
