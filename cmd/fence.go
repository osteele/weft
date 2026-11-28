package cmd

// `weft fence` — the native stop/status/release CLI over the durable scoped
// publication fence store in internal/db. Success output is one JSON object
// with schema_version weft.fence/v2; every typed refusal prints one JSON
// object with schema_version weft.fence-refusal/v2 to stdout and exits
// non-zero. --json is accepted for consistency: JSON is the only format.

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"

	"github.com/osteele/weft/internal/db"
	"github.com/spf13/cobra"
)

var (
	fenceJSON              bool
	fenceStopProject       string
	fenceStopPaths         []string
	fenceStopKey           string
	fenceStopHolder        string
	fenceStopOwner         string
	fenceStopAuthorizedBy  string
	fenceStopChangeFile    string
	fenceStatusToken       string
	fenceReleaseToken      string
	fenceReleaseGeneration int64
)

var fenceCmd = &cobra.Command{
	Use:   "fence",
	Short: "Scoped publication fences: stop admission, observe, release",
	Long: `User-authorized, project/file-scoped publication fences.

While a fence is held, new matching execution admission is refused at the
database boundary — direct, socket, edge, batch, and legacy writers included
— and existing accepted work drains naturally. Readiness is reported only
when every known and unknown observation is empty, and only an explicit
release with the exact token and generation lifts a fence. Fence records are
durable: no TTL, no expiry, no override.`,
}

var fenceStopCmd = &cobra.Command{
	Use:   "stop --project ROOT [--path REL]... --key KEY --holder LABEL --owner LABEL --authorized-by LABEL --change-file FILE",
	Short: "Establish or recover a publication fence (idempotent by key)",
	Args:  usageArgs(cobra.NoArgs),
	RunE:  runFenceStop,
}

var fenceStatusCmd = &cobra.Command{
	Use:   "status --token T",
	Short: "Observe a publication fence and report its honest state",
	Args:  usageArgs(cobra.NoArgs),
	RunE:  runFenceStatus,
}

var fenceReleaseCmd = &cobra.Command{
	Use:   "release --token T --generation G",
	Short: "Explicitly release a publication fence (token and generation must match exactly)",
	Args:  usageArgs(cobra.NoArgs),
	RunE:  runFenceRelease,
}

func init() {
	fenceStopCmd.Flags().StringVar(&fenceStopProject, "project", "", "Canonical project root directory to fence")
	fenceStopCmd.Flags().StringSliceVar(&fenceStopPaths, "path", nil,
		"Regular relative file path to fence (repeatable; omit for the whole project)")
	fenceStopCmd.Flags().StringVar(&fenceStopKey, "key", "", "Idempotency key: same key plus same payload recovers the original handle")
	fenceStopCmd.Flags().StringVar(&fenceStopHolder, "holder", "", "Opaque holder label recorded verbatim")
	fenceStopCmd.Flags().StringVar(&fenceStopOwner, "owner", "", "Opaque owner label recorded verbatim")
	fenceStopCmd.Flags().StringVar(&fenceStopAuthorizedBy, "authorized-by", "", "Opaque authorizer label recorded verbatim")
	fenceStopCmd.Flags().StringVar(&fenceStopChangeFile, "change-file", "",
		`JSON file: one {"path","base","target"} entry per --path; base/target are null or {"sha256","mode"}`)
	fenceStopCmd.Flags().BoolVar(&fenceJSON, "json", false, "Print JSON (the default and only output format; accepted for consistency)")
	for _, flag := range []string{"project", "key", "holder", "owner", "authorized-by", "change-file"} {
		_ = fenceStopCmd.MarkFlagRequired(flag)
	}
	fenceStatusCmd.Flags().StringVar(&fenceStatusToken, "token", "", "Fence token")
	fenceStatusCmd.Flags().BoolVar(&fenceJSON, "json", false, "Print JSON (the default and only output format; accepted for consistency)")
	_ = fenceStatusCmd.MarkFlagRequired("token")
	fenceReleaseCmd.Flags().StringVar(&fenceReleaseToken, "token", "", "Fence token")
	fenceReleaseCmd.Flags().Int64Var(&fenceReleaseGeneration, "generation", -1, "Exact current fence generation")
	fenceReleaseCmd.Flags().BoolVar(&fenceJSON, "json", false, "Print JSON (the default and only output format; accepted for consistency)")
	_ = fenceReleaseCmd.MarkFlagRequired("token")
	_ = fenceReleaseCmd.MarkFlagRequired("generation")

	fenceCmd.AddCommand(fenceStopCmd, fenceStatusCmd, fenceReleaseCmd)
	rootCmd.AddCommand(fenceCmd)
}

// readFenceChangeFile parses the declared base/target vectors. The document
// is untrusted input: unknown fields, trailing data, and non-canonical
// spellings are refused before anything is registered.
func readFenceChangeFile(path string) ([]db.PublicationPathChange, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, usageErrorf("--change-file is not readable: %v", err)
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	var entries []db.PublicationPathChange
	if err := decoder.Decode(&entries); err != nil {
		return nil, usageErrorf("--change-file is not a valid change document: %v", err)
	}
	if decoder.More() {
		return nil, usageErrorf("--change-file contains trailing data after the change array")
	}
	return entries, nil
}

func runFenceStop(cmd *cobra.Command, _ []string) error {
	change, err := readFenceChangeFile(fenceStopChangeFile)
	if err != nil {
		return err
	}
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	receipt, err := db.EstablishPublicationFence(context.Background(), database, db.PublicationFenceRequest{
		Key:          fenceStopKey,
		ProjectRoot:  fenceStopProject,
		Paths:        fenceStopPaths,
		Change:       change,
		Holder:       fenceStopHolder,
		Owner:        fenceStopOwner,
		AuthorizedBy: fenceStopAuthorizedBy,
	})
	return renderFenceResult(cmd, receipt, err)
}

func runFenceStatus(cmd *cobra.Command, _ []string) error {
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	receipt, err := db.PublicationFenceStatus(context.Background(), database, fenceStatusToken)
	return renderFenceResult(cmd, receipt, err)
}

func runFenceRelease(cmd *cobra.Command, _ []string) error {
	if fenceReleaseGeneration < 0 {
		return usageErrorf("--generation must be the exact nonnegative generation reported by the fence")
	}
	database, err := db.Open()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()
	receipt, err := db.ReleasePublicationFence(context.Background(), database, fenceReleaseToken, fenceReleaseGeneration)
	return renderFenceResult(cmd, receipt, err)
}

// renderFenceResult prints the one JSON envelope on stdout. A typed refusal
// prints weft.fence-refusal/v2 and returns a non-nil error so the process
// exits non-zero; the held token — when one is actually held — is in the
// refusal's fence field.
func renderFenceResult(cmd *cobra.Command, receipt *db.PublicationFenceReceipt, err error) error {
	if err != nil {
		var refusal *db.PublicationFenceRefusalError
		if errors.As(err, &refusal) {
			_ = json.NewEncoder(cmd.OutOrStdout()).Encode(refusal.Refusal)
			return fmt.Errorf("publication fence refusal %s: %s", refusal.Refusal.Code, refusal.Refusal.Message)
		}
		return err
	}
	return json.NewEncoder(cmd.OutOrStdout()).Encode(receipt)
}
