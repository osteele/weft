package cmd

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/util"
	"github.com/spf13/cobra"
)

// The caller deadline reaches HF and R2 requests; each remote lookup also has
// a finite timeout. Cancellation returns an error without a partial estimate.
const jobDiskEstimateTimeout = 2 * time.Minute

var jobDiskEstimateJSON bool

var jobDiskEstimateCmd = &cobra.Command{
	Use:   "disk-estimate <job-id>",
	Short: "Recompute this job's disk estimate with the shared placement estimator",
	Long: `Compute the current disk requirement for one job using the placement calculator.

Reports HF inputs and fallbacks, environment sizing, source, payloads, needs,
image/CUDA overhead, command dependencies, runtime scratch, history, and the
floor or ceiling that determines the requirement. GB are decimal (1e9 bytes).

Reads the database and HF/R2 metadata with a two-minute context deadline.
Only this job's declared and signature-matched observed inputs are resolved.
Job and placement records remain unchanged; metadata caches may be populated.
Use inspect, info, or diff for recorded metadata without running an estimate.

Earlier placement reasons are included verbatim. Grouped queries can merge
inputs or upgrade the image, so their components cannot be reconstructed from
this singleton computation.

Examples:
  weft job disk-estimate wj123
  weft job disk-estimate wj123 --json`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runJobDiskEstimate,
}

func init() {
	jobDiskEstimateCmd.Flags().BoolVar(&jobDiskEstimateJSON, "json", false, "Print the breakdown as versioned JSON (weft.job-disk-estimate/v1)")
	jobCmd.AddCommand(jobDiskEstimateCmd)
}

// jobDiskEstimateReport is the command's versioned JSON envelope: the
// estimator's own DiskEstimate plus the recorded placement-time disk
// references copied verbatim from the job's metadata.
type jobDiskEstimateReport struct {
	Schema   string                 `json:"schema"`
	Estimate *campaign.DiskEstimate `json:"estimate"`
	// RecordedDiskQueries lists the job's placement reasons that mention
	// disk, verbatim. They come from earlier grouped/provider placement
	// passes with different job sets and filters; they are not this
	// computation and do not decompose into components.
	RecordedDiskQueries []string `json:"recorded_disk_queries,omitempty"`
	// RecordedQueriesNote says what the recorded queries are and are not.
	RecordedQueriesNote string `json:"recorded_queries_note,omitempty"`
}

func runJobDiskEstimate(cmd *cobra.Command, args []string) error {
	jobID, err := parseSingleJobID(args[0])
	if err != nil {
		return err
	}
	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	r2Client, r2Note := jobDiskEstimateR2Client()

	ctx, cancel := context.WithTimeout(cmd.Context(), jobDiskEstimateTimeout)
	defer cancel()

	report, err := buildJobDiskEstimateReport(ctx, database, jobID, r2Client, r2Note)
	if err != nil {
		return err
	}
	if jobDiskEstimateJSON {
		return writeJSON(cmd.OutOrStdout(), report)
	}
	printJobDiskEstimate(cmd.OutOrStdout(), report)
	return nil
}

// jobDiskEstimateR2Client returns a best-effort R2 client for published-need
// and uv-manifest sizing, or nil plus a note naming why the view degrades.
// An unconfigured R2 is an expected degraded state, not an error.
func jobDiskEstimateR2Client() (*r2.Client, string) {
	client, err := newR2ClientFromEnvOrConfig()
	if err != nil {
		return nil, fmt.Sprintf("R2 unavailable (%v): remote need sizes and uncached uv manifests cannot be fetched; local manifests remain usable", err)
	}
	if client == nil || !client.IsConfigured() {
		return nil, "R2 not configured: remote need sizes and uncached uv manifests cannot be fetched; local manifests remain usable"
	}
	return client, ""
}

func buildJobDiskEstimateReport(ctx context.Context, database *sql.DB, jobID int64, r2Client *r2.Client, r2Note string) (*jobDiskEstimateReport, error) {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return nil, fmt.Errorf("get job %s: %w", ids.FormatJobID(jobID), err)
	}
	if job == nil {
		return nil, fmt.Errorf("job %s not found", ids.FormatJobID(jobID))
	}

	estimate, err := campaign.EstimateJobDiskBreakdown(ctx, job, database, r2Client)
	if err != nil {
		if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
			return nil, fmt.Errorf("disk estimate for %s did not finish within its %s bound; no partial estimate is reported: %w", ids.FormatJobID(jobID), jobDiskEstimateTimeout, err)
		}
		return nil, fmt.Errorf("disk estimate for %s: %w", ids.FormatJobID(jobID), err)
	}
	if r2Note != "" {
		estimate.Notes = append(estimate.Notes, r2Note)
	}

	report := &jobDiskEstimateReport{
		Schema:              "weft.job-disk-estimate/v1",
		Estimate:            estimate,
		RecordedQueriesNote: "placement-time evidence from earlier grouped/provider queries (different job sets and filters); recorded verbatim, not recomputed, and not decomposable into components by this command",
	}
	for _, reason := range job.PlacementReasons {
		if strings.Contains(strings.ToLower(reason), "disk") {
			report.RecordedDiskQueries = append(report.RecordedDiskQueries, reason)
		}
	}
	return report, nil
}

func printJobDiskEstimate(w io.Writer, report *jobDiskEstimateReport) {
	est := report.Estimate
	fmt.Fprintf(w, "Disk estimate for %s (%s, computed %s)\n",
		strings.Join(est.Scope.JobIDs, ", "), est.Scope.Kind,
		util.FormatCLITime(est.ComputedAt, "2006-01-02 15:04:05"))
	if est.Scope.Project != "" {
		fmt.Fprintf(w, "Project: %s\n", est.Scope.Project)
	}
	if est.Scope.LaunchID != "" {
		fmt.Fprintf(w, "Recorded rental: %s (placement-time context)\n", est.Scope.LaunchID)
	}
	if est.Image != "" {
		fmt.Fprintf(w, "Image: %s\n", est.Image)
	} else {
		fmt.Fprintln(w, "Image: (default, included in base overhead)")
	}
	fmt.Fprintln(w)
	fmt.Fprintf(w, "Components (GB are decimal, 1e9-byte GB — the estimator's sizing unit):\n")
	fmt.Fprintf(w, "  %-22s %5d GB   %s\n", "hf inputs", est.HF.GB, describeHFEstimate(&est.HF))
	fmt.Fprintf(w, "  %-22s %5d GB   %s\n", "environment", est.Environment.GB, describeEnvironmentEstimate(&est.Environment))
	fmt.Fprintf(w, "  %-22s %5d GB   %s\n", "source tree", est.Source.GB, describeSourceEstimate(&est.Source))
	fmt.Fprintf(w, "  %-22s %5d GB   %s\n", "payloads", est.Payloads.GB, describeBytesEstimate(&est.Payloads, "admission payloads"))
	fmt.Fprintf(w, "  %-22s %5d GB   %s\n", "needs", est.Needs.GB, describeBytesEstimate(&est.Needs, "declared needs"))
	fmt.Fprintf(w, "  %-22s %5d GB   %s\n", "overhead", est.Overhead.GB, describeOverheadEstimate(&est.Overhead))
	if len(est.HeavyCommandDeps) > 0 {
		deps := make([]string, 0, len(est.HeavyCommandDeps))
		for _, dep := range est.HeavyCommandDeps {
			deps = append(deps, fmt.Sprintf("%s %d", dep.Dep, dep.GB))
		}
		total := 0
		for _, dep := range est.HeavyCommandDeps {
			total += dep.GB
		}
		fmt.Fprintf(w, "  %-22s %5d GB   %s (per physical attempt, declared on the command)\n",
			"heavy cmd deps", total, strings.Join(deps, ", "))
	}
	if est.RuntimeDiskGB > 0 {
		fmt.Fprintf(w, "  %-22s %5d GB   %s\n", "runtime scratch", est.RuntimeDiskGB, "explicit user-declared runtime headroom")
	}
	fmt.Fprintf(w, "  %-22s %5d GB   %s\n", "input sum", est.InputTotalGB, "starting point — see precedence below")
	fmt.Fprintln(w)

	if est.History != nil {
		if est.History.Found {
			fmt.Fprintf(w, "History: usable — peak %s (%s shared image+cache) → %d GB after ×%.2f +%dGB safety stack; %s\n",
				humanBytesDecimal(est.History.PeakBytes), humanBytesDecimal(est.History.SharedBytes),
				est.History.GB, est.History.Multiplier, est.History.AdditiveGB,
				appliedPhrase(est.History.Applied, "it outbid the input sum", "it did not outbid the input sum"))
		} else {
			fmt.Fprintf(w, "History: not usable (%s) — the estimate stays on the input sum; missing history is not a small footprint\n",
				est.History.NotUsableReason)
		}
	}
	fmt.Fprintf(w, "Bounds: default minimum %d GB", est.MinGB)
	if est.FloorGB > 0 {
		fmt.Fprintf(w, ", explicit floor %d GB", est.FloorGB)
	} else {
		fmt.Fprint(w, ", no explicit floor")
	}
	if est.CapGB > 0 {
		fmt.Fprintf(w, ", explicit ceiling %d GB (applied last — the only input that can lower the request)", est.CapGB)
	} else {
		fmt.Fprint(w, ", no explicit ceiling")
	}
	fmt.Fprintln(w)
	fmt.Fprintf(w, "Required disk: %d GB (determined by: %s)\n", est.RequiredGB, describeBinding(est.Binding))
	fmt.Fprintln(w)

	if len(est.Anomalies) > 0 {
		fmt.Fprintf(w, "Telemetry anomalies (rejected, surfaced not clamped): %d sample(s) above the %s plausibility bound\n",
			len(est.Anomalies), humanBytesDecimal(est.Anomalies[0].BoundBytes))
	}
	if len(est.Notes) > 0 {
		fmt.Fprintln(w, "Notes:")
		for _, note := range est.Notes {
			fmt.Fprintf(w, "  - %s\n", note)
		}
	}
	if len(report.RecordedDiskQueries) > 0 {
		fmt.Fprintln(w)
		fmt.Fprintln(w, "Recorded placement reasons mentioning disk (from earlier grouped/provider queries; verbatim, not recomputed):")
		for _, query := range report.RecordedDiskQueries {
			fmt.Fprintf(w, "  - %s\n", query)
		}
		fmt.Fprintf(w, "  (%s)\n", report.RecordedQueriesNote)
	}
}

func describeHFEstimate(hf *campaign.DiskHFEstimate) string {
	var b strings.Builder
	fmt.Fprintf(&b, "raw %s", humanBytesDecimal(hf.RawBytes))
	if hf.UnresolvedFallbackBytes > 0 {
		fmt.Fprintf(&b, " (resolved %s + %d unresolved ref(s) × %dGB fallback)",
			humanBytesDecimal(hf.ResolvedBytes), len(hf.UnresolvedRefs), int(hf.UnresolvedFallbackBytes/int64(len(hf.UnresolvedRefs))/1_000_000_000))
	}
	fmt.Fprintf(&b, " × %.1f cache multiplier → ceil %d GB", hf.CacheMultiplier, hf.GB)
	switch hf.State {
	case campaign.DiskHFStateNone:
		b.WriteString(" [no asset inputs]")
	case campaign.DiskHFStateFallback:
		b.WriteString(" [fallback applied — unresolved is not zero]")
	case campaign.DiskHFStateIncomplete:
		b.WriteString(" [resolution incomplete; no fallback applies]")
	}
	return b.String()
}

func describeEnvironmentEstimate(env *campaign.DiskEnvironmentEstimate) string {
	if len(env.Dirs) == 0 {
		return fmt.Sprintf("%s [no local project environments]", bytesStateSuffix(env.Bytes, env.GB))
	}
	parts := make([]string, 0, len(env.Dirs))
	for _, dir := range env.Dirs {
		switch dir.Source {
		case campaign.DiskEnvSourceCachedManifest:
			parts = append(parts, fmt.Sprintf("%s: cached uv manifest known-size estimate %s × %d copies × %d attempt(s)", dir.Dir, humanBytesDecimal(dir.EnvBytes), env.CopiesPerAttempt, dir.Attempts))
		case campaign.DiskEnvSourceLockfileCount:
			parts = append(parts, fmt.Sprintf("%s: %s", dir.Dir, lockfileFallbackPhrase(dir)))
		case campaign.DiskEnvSourceFixedPerAttempt:
			if dir.ExtraAttempts > 0 {
				parts = append(parts, fmt.Sprintf("%s: %d extra attempt(s) × fixed %s env (no manifest evidence; first attempt inside the fixed overhead)", dir.Dir, dir.ExtraAttempts, humanBytesDecimal(dir.EnvBytes)))
			} else {
				parts = append(parts, fmt.Sprintf("%s: fixed installed-environment floor %s × %d copies × %d attempt(s)", dir.Dir, humanBytesDecimal(dir.EnvBytes), env.CopiesPerAttempt, dir.Attempts))
			}
		default:
			parts = append(parts, fmt.Sprintf("%s: first attempt's env+cache inside the fixed overhead (no sizing evidence)", dir.Dir))
		}
	}
	return fmt.Sprintf("%s; %s", bytesStateSuffix(env.Bytes, env.GB), strings.Join(parts, "; "))
}

func lockfileFallbackPhrase(dir campaign.DiskEnvironmentDirEstimate) string {
	return fmt.Sprintf("lockfile-count fallback: %d packages × per-package estimate (manifest unavailable — conservative fallback, not a measurement)", dir.Packages)
}

func describeSourceEstimate(src *campaign.DiskSourceEstimate) string {
	base := fmt.Sprintf("%s (one extracted tree per physical attempt plus one shared cache copy; uncompressed sizes", bytesStateSuffix(src.Bytes, src.GB))
	if len(src.Roots) > 0 {
		roots := make([]string, 0, len(src.Roots))
		for _, root := range src.Roots {
			label := root.Path
			if label == "" {
				label = root.R2Key
			}
			roots = append(roots, fmt.Sprintf("%s %s", label, humanBytesDecimal(root.Bytes)))
		}
		base += ": " + strings.Join(roots, ", ")
	}
	base += ")"
	if src.OmitReason != "" {
		base += " [omissions: " + src.OmitReason + " — omitted is not absent]"
	}
	return base
}

func describeBytesEstimate(component *campaign.DiskBytesEstimate, label string) string {
	base := bytesStateSuffix(component.Bytes, component.GB)
	if component.OmitReason != "" {
		base += " [" + component.OmitReason + "]"
	}
	return base + " (" + label + ")"
}

func describeOverheadEstimate(overhead *campaign.DiskOverheadEstimate) string {
	return fmt.Sprintf("base %d + image %d (%s) + cuda %d (%s%s)",
		overhead.BaseGB, overhead.ImageGB, overhead.ImageState,
		overhead.CUDAGB, overhead.CUDAState, detectedSuffix(overhead.CUDADetected))
}

func describeBinding(binding string) string {
	switch binding {
	case campaign.DiskBindingInput:
		return "input sum (no history outbid it and no bound raised it above the default minimum)"
	case campaign.DiskBindingHistory:
		return "historical peak outbid the input sum"
	case campaign.DiskBindingMinDefault:
		return "default minimum raised the input sum"
	case campaign.DiskBindingExplicitFloor:
		return "explicit floor raised the estimate"
	case campaign.DiskBindingExplicitCap:
		return "explicit ceiling lowered the estimate — applied last, overriding the minimum and the floor"
	default:
		return binding
	}
}

func bytesStateSuffix(bytes int64, gb int) string {
	return fmt.Sprintf("%s → %d GB", humanBytesDecimal(bytes), gb)
}

func appliedPhrase(applied bool, ifTrue, ifFalse string) string {
	if applied {
		return ifTrue
	}
	return ifFalse
}

func detectedSuffix(detected bool) string {
	if detected {
		return " — CUDA wheels/heavy deps detected"
	}
	return ""
}
