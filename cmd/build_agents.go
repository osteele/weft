package cmd

import (
	"context"
	"fmt"
	"os"
	"runtime"
	"strings"
	"time"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/sysload"
	"github.com/spf13/cobra"
)

var (
	buildAgentsTargets                 string
	buildAgentsFromSource              bool
	buildAgentsRecordInstalledIdentity bool
	buildAgentsExportBundle            string
	buildAgentsBundleCLI               string
	buildAgentsImportBundle            string
	buildAgentsUpload                  bool
)

var buildAgentsCmd = &cobra.Command{
	Use:    "build-agents",
	Short:  "Prewarm agent binaries in the local cache",
	Hidden: true,
	RunE:   runBuildAgents,
}

func init() {
	buildAgentsCmd.Flags().StringVar(&buildAgentsTargets, "targets", "linux-amd64", "Comma-separated targets (os-arch)")
	buildAgentsCmd.Flags().BoolVar(
		&buildAgentsFromSource,
		"from-source",
		false,
		"Resolve the agent identity from the current Weft source checkout",
	)
	buildAgentsCmd.Flags().BoolVar(
		&buildAgentsRecordInstalledIdentity,
		"record-installed-identity",
		false,
		"Record this executable's prepared agent identity",
	)
	buildAgentsCmd.Flags().StringVar(&buildAgentsExportBundle, "export-bundle", "", "Export one prepared target as a CLI-bound agent bundle")
	buildAgentsCmd.Flags().StringVar(&buildAgentsBundleCLI, "bundle-cli", "", "CLI artifact bound to the exported bundle (default: this executable)")
	buildAgentsCmd.Flags().StringVar(&buildAgentsImportBundle, "import-bundle", "", "Verify and prepare a supplied native agent bundle without building")
	buildAgentsCmd.Flags().BoolVar(&buildAgentsUpload, "upload", false, "Upload the prepared linux-amd64 agent to configured R2")
	rootCmd.AddCommand(buildAgentsCmd)
}

func runBuildAgents(cmd *cobra.Command, args []string) error {
	for _, name := range []string{"import-bundle", "export-bundle", "bundle-cli"} {
		flag := cmd.Flags().Lookup(name)
		if flag.Changed && flag.Value.String() == "" {
			return fmt.Errorf("--%s requires a non-empty path", name)
		}
	}
	if buildAgentsImportBundle != "" {
		if buildAgentsFromSource || buildAgentsExportBundle != "" || buildAgentsUpload ||
			cmd.Flags().Changed("bundle-cli") || cmd.Flags().Changed("targets") {
			return fmt.Errorf("--import-bundle cannot be combined with --from-source, --export-bundle, --upload, --bundle-cli, or --targets")
		}
		version, err := agentdeploy.ImportNativeAgentBundle(buildAgentsImportBundle)
		if err != nil {
			return fmt.Errorf("import native agent bundle: %w", err)
		}
		target := runtime.GOOS + "-" + runtime.GOARCH
		if buildAgentsRecordInstalledIdentity {
			if err := agentdeploy.RecordInstalledAgentIdentity(version, []string{target}); err != nil {
				return fmt.Errorf("record installed agent identity: %w", err)
			}
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Prepared %s -> %s\n", target, agentdeploy.CachePath(version, runtime.GOOS, runtime.GOARCH))
		return nil
	}
	if cmd.Flags().Changed("bundle-cli") && buildAgentsExportBundle == "" {
		return fmt.Errorf("--bundle-cli requires --export-bundle")
	}
	if buildAgentsExportBundle != "" && !buildAgentsFromSource {
		return fmt.Errorf("--export-bundle requires --from-source")
	}
	if buildAgentsRecordInstalledIdentity && !buildAgentsFromSource {
		return fmt.Errorf("--record-installed-identity requires --from-source")
	}

	targets := make([]string, 0)
	for _, target := range strings.Split(buildAgentsTargets, ",") {
		if target = strings.TrimSpace(target); target != "" {
			targets = append(targets, target)
		}
	}
	if buildAgentsUpload && !containsAgentTarget(targets, "linux-amd64") {
		return fmt.Errorf("--upload requires the linux-amd64 target")
	}
	if buildAgentsUpload && buildAgentsRecordInstalledIdentity {
		return fmt.Errorf("--upload cannot be combined with --record-installed-identity")
	}
	if buildAgentsExportBundle != "" && len(targets) != 1 {
		return fmt.Errorf("--export-bundle requires exactly one target")
	}

	sourceVersion := ""
	if buildAgentsFromSource {
		var err error
		sourceVersion, err = agentdeploy.LocalAgentSourceVersion()
		if err != nil {
			return fmt.Errorf("determine source agent version: %w", err)
		}
	}

	builtTargets := make([]string, 0)
	uploadVersion := ""
	for _, target := range targets {
		parts := strings.SplitN(target, "-", 2)
		if len(parts) != 2 {
			return fmt.Errorf("invalid target %q (expected os-arch)", target)
		}
		version := sourceVersion
		if !buildAgentsFromSource {
			var err error
			version, err = agentdeploy.LocalAgentVersionForTarget(parts[0], parts[1])
			if err != nil {
				return fmt.Errorf("determine agent version for %s: %w", target, err)
			}
		}
		if buildAgentsUpload && target == "linux-amd64" {
			uploadVersion = version
			builtTargets = append(builtTargets, target)
			continue // EnsureAgentInR2 checks R2 before preparing a local cache entry.
		}
		path, err := agentdeploy.EnsureBuiltWithOutput(version, parts[0], parts[1], os.Stderr)
		if err != nil {
			return fmt.Errorf("build agent %s: %w", target, err)
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Built %s -> %s\n", target, path)
		builtTargets = append(builtTargets, target)
	}
	if buildAgentsUpload {
		if err := runAgentUpload(cmd, uploadVersion); err != nil {
			return err
		}
	}
	if buildAgentsExportBundle != "" {
		cliPath := buildAgentsBundleCLI
		if cliPath == "" {
			var err error
			cliPath, err = os.Executable()
			if err != nil {
				return fmt.Errorf("locate bundle CLI: %w", err)
			}
		}
		parts := strings.SplitN(targets[0], "-", 2)
		if err := agentdeploy.ExportAgentBundle(sourceVersion, parts[0], parts[1], cliPath, buildAgentsExportBundle); err != nil {
			return fmt.Errorf("export agent bundle: %w", err)
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Exported %s -> %s\n", targets[0], buildAgentsExportBundle)
	}
	if buildAgentsRecordInstalledIdentity {
		if len(builtTargets) == 0 {
			return fmt.Errorf("--record-installed-identity requires at least one build target")
		}
		if err := agentdeploy.RecordInstalledAgentIdentity(sourceVersion, builtTargets); err != nil {
			return fmt.Errorf("record installed agent identity: %w", err)
		}
	}
	return nil
}

const agentUploadIdleTimeout = 30 * time.Minute

var ensureAgentInR2 = agentdeploy.EnsureAgentInR2WithProgress
var agentUploadClient = configuredAgentUploadClient
var loadAgentUploadConfig = config.Load
var newAgentUploadR2Client = r2.New

func containsAgentTarget(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}

func runAgentUpload(cmd *cobra.Command, version string) error {
	client, configured, err := agentUploadClient()
	if err != nil {
		return err
	}
	if !configured {
		fmt.Fprintln(cmd.OutOrStdout(), "R2 is not configured; skipping agent upload")
		return nil
	}
	timeout := sysload.ScaleBudget(agentUploadIdleTimeout)
	parent := cmd.Context()
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel := context.WithTimeout(parent, timeout)
	defer cancel()
	key, err := ensureAgentInR2(ctx, client, version, "linux", "amd64", os.Stderr, func(phase string) {
		fmt.Fprintf(cmd.ErrOrStderr(), "Agent upload: %s\n", phase)
	})
	if err != nil {
		fmt.Fprintf(cmd.ErrOrStderr(), "warning: agent upload failed; rentals will upload lazily: %v\n", err)
		return err
	}
	fmt.Fprintf(cmd.OutOrStdout(), "Agent uploaded or already present: %s\n", key)
	return nil
}

func configuredAgentUploadClient() (*r2.Client, bool, error) {
	cfg, err := loadAgentUploadConfig()
	if err != nil {
		return nil, false, err
	}
	r2cfg, configured, err := agentUploadR2Config(cfg)
	if err != nil || !configured {
		return nil, configured, err
	}
	client, err := newAgentUploadR2Client(r2cfg)
	return client, true, err
}

// agentUploadR2Config uses the same effective settings and launcher credential
// pair as instance launch's R2AssetStager; WEFT_R2_* transfer overrides are
// for remote content commands and must not redirect agent publication.
func agentUploadR2Config(cfg *config.Config) (r2.Config, bool, error) {
	cloudCfg, err := cfg.R2Settings().ToCloudR2Config()
	if err != nil {
		return r2.Config{}, false, err
	}
	if cloudCfg.AccountID == "" && cloudCfg.AccessKeyID == "" && cloudCfg.SecretAccessKey == "" && cloudCfg.Bucket == "" &&
		cloudCfg.RentalAccessKeyID == "" && cloudCfg.RentalSecretAccessKey == "" &&
		cloudCfg.InventoryAccessKeyID == "" && cloudCfg.InventorySecretAccessKey == "" {
		return r2.Config{}, false, nil
	}
	if cloudCfg.AccountID == "" || cloudCfg.AccessKeyID == "" || cloudCfg.SecretAccessKey == "" || cloudCfg.Bucket == "" {
		return r2.Config{}, false, fmt.Errorf("R2 settings require account_id, access_key_id, secret_access_key, and bucket for agent publication")
	}
	return r2.Config{
		AccountID: cloudCfg.AccountID, AccessKeyID: cloudCfg.AccessKeyID,
		SecretAccessKey: cloudCfg.SecretAccessKey, Bucket: cloudCfg.Bucket,
	}, true, nil
}
