package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"strings"

	"github.com/osteele/weft/internal/artifacts"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/spf13/cobra"
)

var (
	artifactPayloadPruneApply bool
	artifactPayloadPruneJSON  bool

	artifactPayloadCmd = &cobra.Command{
		Use:   "payload",
		Short: "Inspect and reclaim transient submission-payload staging",
	}
	artifactPayloadPruneCmd = &cobra.Command{
		Use:   "prune",
		Short: "Reclaim abandoned or remote-backed payload staging (dry run unless --apply)",
		Long: `Classify every file under the data directory's payloads/ namespace and,
with --apply, remove the ones proven safe:

  - staging whose owning process is gone (pre-acceptance staging needs no
    R2 upload: submitting a workload is not archival);
  - bodies whose recorded R2 object is verified identical;
  - unreferenced, unowned bodies inactive past the grace period.

An accepted job's sole local packet is kept unless R2 identity is proven,
including finished jobs whose uploaded inputs remain needed for replication.
Explicitly published artifacts' sole local bytes are also preserved.
Every kept file is reported with its precise blocker. Byte totals are
logical sizes, not guaranteed physical free space.`,
		Args: cobra.NoArgs,
		RunE: runArtifactPayloadPrune,
	}
)

func init() {
	artifactCmd.AddCommand(artifactPayloadCmd)
	artifactPayloadCmd.AddCommand(artifactPayloadPruneCmd)
	artifactPayloadPruneCmd.Flags().BoolVar(&artifactPayloadPruneApply, "apply", false, "Remove eligible files (default is a dry run that changes nothing)")
	artifactPayloadPruneCmd.Flags().BoolVar(&artifactPayloadPruneJSON, "json", false, "Versioned JSON plan or result")
}

// buildPayloadPruneRemote is the R2 seam for payload collection; tests
// substitute an in-memory object store.
var buildPayloadPruneRemote = func() (artifacts.PayloadRemote, error) {
	cfg, err := config.Load()
	if err != nil {
		return nil, err
	}
	client, err := buildR2Client(cfg)
	if err != nil {
		return nil, err
	}
	if client == nil {
		return nil, nil
	}
	return client, nil
}

// openPayloadPruneDB opens the job database for association queries only:
// collection never writes the database, so it never takes the writer path.
var openPayloadPruneDB = db.OpenReadOnlyForReading

// payloadPruneResult is the full payload collection a prune performs,
// together with what its custody evidence could and could not consult.
// A top-level `weft prune` composes it via collectPayloadStagingForPrune.
type payloadPruneResult struct {
	Report        *artifacts.PayloadCollectReport
	DatabaseError error
	Remote        string // "configured", "not_configured", or "error"
	RemoteError   error
}

// collectPayloadStagingForPrune runs the complete (unbounded) payload
// collector. Without --apply nothing is mutated.
func collectPayloadStagingForPrune(ctx context.Context, apply bool) (payloadPruneResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var result payloadPruneResult
	var database *sql.DB
	opened, err := openPayloadPruneDB()
	if err != nil {
		result.DatabaseError = err
	} else {
		database = opened
		defer opened.Close()
	}
	remote, err := buildPayloadPruneRemote()
	switch {
	case err != nil:
		result.Remote, result.RemoteError = "error", err
		remote = nil
	case remote == nil:
		result.Remote = "not_configured"
	default:
		result.Remote = "configured"
	}
	report, err := artifacts.CollectPayloadStaging(ctx, artifacts.PayloadCollectOptions{
		Apply: apply, DB: database, Remote: remote,
	})
	result.Report = report
	return result, err
}

type payloadPruneJSONDocument struct {
	Version       int                             `json:"version"`
	Kind          string                          `json:"kind"`
	DryRun        bool                            `json:"dry_run"`
	Remote        string                          `json:"remote"`
	RemoteError   string                          `json:"remote_error,omitempty"`
	DatabaseError string                          `json:"database_error,omitempty"`
	Error         string                          `json:"error,omitempty"`
	Report        *artifacts.PayloadCollectReport `json:"report"`
}

func runArtifactPayloadPrune(cmd *cobra.Command, _ []string) error {
	ctx := cmd.Context()
	if ctx == nil {
		ctx = context.Background()
	}
	result, err := collectPayloadStagingForPrune(ctx, artifactPayloadPruneApply)
	if artifactPayloadPruneJSON {
		doc := payloadPruneJSONDocument{
			Version: 1, Kind: "payload_prune", DryRun: !artifactPayloadPruneApply,
			Remote: result.Remote, RemoteError: cacheErrorString(result.RemoteError),
			DatabaseError: cacheErrorString(result.DatabaseError), Error: cacheErrorString(err),
			Report: result.Report,
		}
		if encodeErr := json.NewEncoder(cmd.OutOrStdout()).Encode(doc); encodeErr != nil {
			return encodeErr
		}
	} else {
		printPayloadPruneText(cmd.OutOrStdout(), result, artifactPayloadPruneApply)
	}
	if err != nil {
		return fmt.Errorf("payload prune: %w", err)
	}
	if failures := result.Report.ErrorEntries(); len(failures) > 0 {
		return fmt.Errorf("payload prune: %d entr%s could not be classified or removed (see report)", len(failures), pluralY(len(failures)))
	}
	return nil
}

func pluralY(n int) string {
	if n == 1 {
		return "y"
	}
	return "ies"
}

func printPayloadPruneText(w io.Writer, result payloadPruneResult, apply bool) {
	report := result.Report
	if report == nil {
		return
	}
	fmt.Fprintf(w, "payload staging: %s\n", report.Root)
	if apply {
		fmt.Fprintln(w, "mode: applied")
	} else {
		fmt.Fprintln(w, "mode: dry run (nothing changed; pass --apply to remove eligible files)")
	}
	switch result.Remote {
	case "not_configured":
		fmt.Fprintln(w, "R2: not configured (bodies that need a verified remote copy are kept)")
	case "error":
		fmt.Fprintf(w, "R2: unavailable: %v (bodies that need a verified remote copy are kept)\n", result.RemoteError)
	}
	if result.DatabaseError != nil {
		fmt.Fprintf(w, "job database: unavailable: %v (bodies that may be an accepted packet are kept)\n", result.DatabaseError)
	}
	for _, entry := range report.Entries {
		fmt.Fprintf(w, "  %-8s %s (%d bytes, %s): %s", entry.Outcome, entry.Path, entry.Bytes, entry.Class, entry.Reason)
		var notes []string
		if len(entry.Jobs) > 0 {
			jobs := make([]string, 0, len(entry.Jobs))
			for _, ref := range entry.Jobs {
				jobs = append(jobs, fmt.Sprintf("%s:%s(%s)", ids.FormatJobID(ref.JobID), ref.Name, ref.Status))
			}
			notes = append(notes, "jobs "+strings.Join(jobs, ","))
		}
		if len(entry.NamedAssets) > 0 {
			notes = append(notes, "named assets "+strings.Join(entry.NamedAssets, ","))
		}
		if entry.Remote != "" {
			notes = append(notes, "remote "+entry.Remote)
		}
		if entry.Detail != "" {
			notes = append(notes, entry.Detail)
		}
		if len(notes) > 0 {
			fmt.Fprintf(w, " — %s", strings.Join(notes, "; "))
		}
		fmt.Fprintln(w)
	}
	verb := "eligible"
	if apply {
		verb = "removed"
	}
	removed := report.Counts[string(artifacts.PayloadOutcomeEligible)] + report.Counts[string(artifacts.PayloadOutcomeRemoved)]
	fmt.Fprintf(w, "%s: %d file(s), %d logical bytes; retained: %d file(s), %d logical bytes; errors: %d\n",
		verb, removed, eligibleOrReclaimed(report, apply),
		report.Counts[string(artifacts.PayloadOutcomeRetained)], report.RetainedBytes,
		report.Counts[string(artifacts.PayloadOutcomeError)])
	fmt.Fprintln(w, "note: byte totals are logical file sizes; physical free space can differ (clones, hardlinks, snapshots)")
}

func eligibleOrReclaimed(report *artifacts.PayloadCollectReport, apply bool) int64 {
	if apply {
		return report.ReclaimedBytes
	}
	return report.EligibleBytes
}
