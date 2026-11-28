package cmd

import (
	"context"
	"debug/buildinfo"
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/osteele/weft/internal/agentdeploy"
	"github.com/osteele/weft/internal/releases"
	"github.com/spf13/cobra"
)

func defaultReleaseStore() (releases.Store, error) {
	home, err := os.UserHomeDir()
	if err != nil {
		return releases.Store{}, err
	}
	data := os.Getenv("XDG_DATA_HOME")
	if data == "" {
		data = filepath.Join(home, ".local", "share")
	}
	bin := os.Getenv("GOBIN")
	if bin == "" {
		gopath := filepath.SplitList(os.Getenv("GOPATH"))
		if len(gopath) > 0 && gopath[0] != "" {
			bin = filepath.Join(gopath[0], "bin")
		} else {
			bin = filepath.Join(home, "go", "bin")
		}
	}
	aliases := []string{filepath.Join(home, ".local", "bin", "weft")}
	if other := filepath.Join(bin, "weft"); other != aliases[0] {
		aliases = append(aliases, other)
	}
	base := filepath.Join(data, "weft")
	return releases.Store{Root: filepath.Join(base, "releases"), Aliases: aliases, Current: filepath.Join(base, "current")}, nil
}

func init() { rootCmd.AddCommand(newReleaseCommand()) }

func newReleaseCommand() *cobra.Command {
	parent := &cobra.Command{Use: "release", Short: "Install and retain the CLI plus one immediate rollback"}
	var binary string
	install := &cobra.Command{Use: "install", Short: "Publish and activate an immutable CLI release", Args: usageArgs(cobra.NoArgs), RunE: func(cmd *cobra.Command, _ []string) error {
		if binary == "" {
			var err error
			binary, err = os.Executable()
			if err != nil {
				return err
			}
		}
		binaryPath, err := filepath.Abs(binary)
		if err != nil {
			return err
		}
		binaryPath, err = filepath.EvalSymlinks(binaryPath)
		if err != nil {
			return err
		}
		info, err := buildinfo.ReadFile(binaryPath)
		if err != nil {
			return fmt.Errorf("inspect Weft executable: %w", err)
		}
		if info.Path != "github.com/osteele/weft" {
			return fmt.Errorf("source is not a Weft CLI executable")
		}
		if _, err := agentdeploy.PreparedIdentityForExecutable(binaryPath); err != nil {
			return fmt.Errorf("prepare this exact CLI with build-agents --from-source --record-installed-identity before publication: %w", err)
		}
		store, err := defaultReleaseStore()
		if err != nil {
			return err
		}
		if err := bootstrapInstalledRelease(cmd.Context(), store); err != nil {
			return err
		}
		id, err := store.Install(cmd.Context(), binaryPath)
		if err != nil {
			return err
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Activated release %s\n", id)
		return nil
	}}
	install.Flags().StringVar(&binary, "binary", "", "Weft executable to publish (default: this executable)")
	var active, rollback string
	adopt := &cobra.Command{Use: "adopt", Short: "Record verified legacy active and rollback versions", Args: usageArgs(cobra.NoArgs), RunE: func(cmd *cobra.Command, _ []string) error {
		store, err := defaultReleaseStore()
		if err != nil {
			return err
		}
		if err := store.Adopt(active, rollback); err != nil {
			return err
		}
		fmt.Fprintf(cmd.OutOrStdout(), "Recorded active %s; immediate rollback %s. No releases deleted.\n", active, rollback)
		return nil
	}}
	adopt.Flags().StringVar(&active, "active", "", "Verified active release directory name")
	adopt.Flags().StringVar(&rollback, "rollback", "", "Verified immediate predecessor, not a directory-age inference")
	_ = adopt.MarkFlagRequired("active")
	parent.AddCommand(install, adopt)
	return parent
}

func bootstrapInstalledRelease(ctx context.Context, store releases.Store) error {
	if _, err := os.Lstat(filepath.Join(store.Root, "state.json")); !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var source string
	for _, alias := range store.Aliases {
		path, err := filepath.EvalSymlinks(alias)
		if errors.Is(err, os.ErrNotExist) {
			continue
		}
		if err != nil {
			return err
		}
		info, err := buildinfo.ReadFile(path)
		if err != nil {
			return err
		}
		if info.Path != "github.com/osteele/weft" {
			return fmt.Errorf("existing command is not a Weft CLI: %s", alias)
		}
		source = path
		break
	}
	if source == "" {
		return nil
	}
	return store.BootstrapLegacy(ctx, source)
}
