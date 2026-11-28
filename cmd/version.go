package cmd

import (
	"encoding/json"
	"fmt"
	"io"
	"runtime"
	"runtime/debug"

	"github.com/osteele/weft/internal/db/migrations"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/placementintent"
	"github.com/spf13/cobra"
)

const versionJSONSchema = "weft.version.v1"

// versionCapabilityHostPlacementIntent is the capability key under which the
// SDK looks for the immutable original host-pool intent contract before it
// sends `weft run --host-placement-intent`.
const versionCapabilityHostPlacementIntent = "host_placement_intent"

// versionInfo describes this CLI binary. Agent versions are per target and
// belong to `weft host agent-status --json`, not here.
type versionInfo struct {
	Schema string `json:"schema"`
	// SourceRevision is the build-stamped source identity; "dev" means the
	// binary was built without a stamp.
	SourceRevision string `json:"source_revision"`
	Stamped        bool   `json:"stamped"`
	// SourceModified is the Go toolchain's VCS dirty flag. It is omitted when
	// the build recorded no VCS information (release builds disable it),
	// which means unknown, not clean.
	SourceModified *bool  `json:"source_modified,omitempty"`
	GoVersion      string `json:"go_version"`
	OS             string `json:"os"`
	Arch           string `json:"arch"`
	// DatabaseSchemaTarget is the migration version this binary migrates to.
	DatabaseSchemaTarget int64 `json:"database_schema_target"`
	// QueueProtocolVersion is the inventory command-queue schema it writes.
	QueueProtocolVersion int `json:"queue_protocol_version"`
	// Capabilities names the contracts this binary honors, keyed by capability
	// with the contract's schema identifier as the value. A consumer reads this
	// before sending anything a capability gates; an absent key means the binary
	// does not honor that contract.
	Capabilities map[string]string `json:"capabilities"`
}

var versionJSON bool

var versionCmd = &cobra.Command{
	Use:   "version",
	Short: "Print version information",
	Long: "Print the CLI's source revision. With --json, emit a versioned document that\n" +
		"also names the database schema target and queue protocol this binary uses.\n" +
		"Agent versions are per target: use `weft host agent-status --json`.",
	Args: usageArgs(cobra.NoArgs),
	RunE: func(cmd *cobra.Command, args []string) error {
		info := currentVersionInfo()
		if versionJSON {
			return writeVersionJSON(cmd.OutOrStdout(), info)
		}
		_, err := fmt.Fprintf(cmd.OutOrStdout(), "weft %s\n", info.SourceRevision)
		return err
	},
}

func init() {
	versionCmd.Flags().BoolVar(&versionJSON, "json", false, "Output a versioned JSON document")
}

func currentVersionInfo() versionInfo {
	info := versionInfo{
		Schema:               versionJSONSchema,
		SourceRevision:       Version,
		Stamped:              Version != "" && Version != "dev",
		GoVersion:            runtime.Version(),
		OS:                   runtime.GOOS,
		Arch:                 runtime.GOARCH,
		DatabaseSchemaTarget: migrations.Target(),
		QueueProtocolVersion: opsqueue.QueueProtocolVersion,
		Capabilities: map[string]string{
			versionCapabilityHostPlacementIntent: placementintent.Schema,
		},
	}
	if build, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range build.Settings {
			if setting.Key == "vcs.modified" {
				modified := setting.Value == "true"
				info.SourceModified = &modified
			}
		}
	}
	return info
}

func writeVersionJSON(w io.Writer, info versionInfo) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(info)
}
