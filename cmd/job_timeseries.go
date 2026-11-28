package cmd

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/telemetryarchive"
	"github.com/spf13/cobra"
)

var (
	jobTimeseriesRaw     bool
	jobTimeseriesRunID   int64
	jobTimeseriesSummary bool
)

var jobTimeseriesCmd = &cobra.Command{
	Use:   "timeseries <job-id>",
	Short: "Print per-sample telemetry for a job",
	Long: `Streams the agent's per-sample timeseries (CPU, RSS, GPU, disk free/total,
GPU temp, etc.) for a job's most recent run.

Terminal raw telemetry is stored in R2 under the attempt's key; a verified,
size-bounded OS cache avoids refetching it. SQLite keeps compact summaries for
ordinary status and estimation queries. Use --raw for the JSONL file as the
agent wrote it. Use --summary for high-water marks only.`,
	Args: usageArgs(cobra.ExactArgs(1)),
	RunE: runJobTimeseries,
}

func runJobTimeseries(_ *cobra.Command, args []string) error {
	jobID, err := resolveJobID(args[0])
	if err != nil {
		return usageErrorf("invalid job ID %q", args[0])
	}

	database, err := db.OpenForReading()
	if err != nil {
		return err
	}
	defer database.Close()

	runID := jobTimeseriesRunID
	if runID == 0 {
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job == nil {
			return fmt.Errorf("look up job: %w", err)
		}
		if job.LatestRunID == nil || *job.LatestRunID == 0 {
			return fmt.Errorf("job %s has no recorded run id; pass --run", ids.FormatJobID(jobID))
		}
		runID = *job.LatestRunID
	}

	if jobTimeseriesRaw {
		raw, source, err := loadRawTimeseries(database, jobID, runID)
		if err != nil {
			return err
		}
		_, copyErr := io.Copy(os.Stdout, raw.File)
		closeErr := raw.Close()
		if copyErr != nil {
			return fmt.Errorf("stream raw timeseries for %s run=%d from %s: %w", ids.FormatJobID(jobID), runID, source, copyErr)
		}
		if closeErr != nil {
			return fmt.Errorf("close raw timeseries for %s run=%d: %w", ids.FormatJobID(jobID), runID, closeErr)
		}
		return nil
	}

	summary, err := loadTimeseriesSummary(database, jobID, runID)
	if err != nil {
		return err
	}
	if summary == nil || summary.SampleCount == 0 {
		fmt.Printf("No timeseries found for %s run=%d\n", ids.FormatJobID(jobID), runID)
		return nil
	}

	printTimeseriesSummary(summary)
	if !jobTimeseriesSummary {
		fmt.Println()
		fmt.Println("(use --raw to stream the full JSONL, --run <id> to pick a specific attempt)")
	}
	return nil
}

func loadTimeseriesSummary(database *sql.DB, jobID, runID int64) (*db.TimeseriesSummary, error) {
	summary, err := db.GetTimeseriesSummaryByRun(database, runID)
	if err != nil {
		return nil, err
	}
	if summary != nil {
		return summary, nil
	}
	if samples, err := db.GetTimeseriesByRun(database, runID); err != nil {
		return nil, err
	} else if len(samples) > 0 {
		return db.SummarizeTimeseries(jobID, runID, samples), nil
	}
	raw, _, err := loadRawTimeseries(database, jobID, runID)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, err
	}
	summary, err = summarizeTimeseriesJSONL(raw.File, jobID, runID)
	closeErr := raw.Close()
	if err != nil {
		return nil, err
	}
	if closeErr != nil {
		return nil, fmt.Errorf("close raw timeseries for %s run %d: %w", ids.FormatJobID(jobID), runID, closeErr)
	}
	return summary, nil
}

func printTimeseriesSummary(summary *db.TimeseriesSummary) {
	fmt.Printf("Timeseries for %s run=%d (%d samples)\n",
		ids.FormatJobID(summary.JobID), summary.AttemptID, summary.SampleCount)
	fmt.Printf("  span:        %s → %s (%s)\n",
		formatUnixTime(summary.TSMin),
		formatUnixTime(summary.TSMax),
		(time.Duration(summary.TSMax-summary.TSMin) * time.Second).String())
	if summary.LastDiskTotalBytes > 0 {
		fmt.Printf("  disk total:  %s (last sample)\n", formatBytes(summary.LastDiskTotalBytes))
	}
	if summary.PeakDiskUsedBytes > 0 {
		pct := 0.0
		if summary.LastDiskTotalBytes > 0 {
			pct = float64(summary.PeakDiskUsedBytes) / float64(summary.LastDiskTotalBytes) * 100
		}
		fmt.Printf("  disk peak:   %s (%.1f%%)\n", formatBytes(summary.PeakDiskUsedBytes), pct)
	}
	if summary.PeakRSSKB > 0 {
		fmt.Printf("  RSS peak:    %s\n", formatBytes(summary.PeakRSSKB*1024))
	}
	if summary.PeakGPUMemMiB > 0 {
		fmt.Printf("  GPU mem:     %d MiB peak\n", summary.PeakGPUMemMiB)
	}
	if summary.PeakGPUUtilPct > 0 {
		fmt.Printf("  GPU util:    %d%% peak", summary.PeakGPUUtilPct)
		if summary.MeanGPUUtilPct > 0 {
			fmt.Printf(", %.1f%% mean", summary.MeanGPUUtilPct)
		}
		fmt.Println()
	}
	if summary.PeakGPUTempC > 0 {
		fmt.Printf("  GPU temp:    %d°C peak", summary.PeakGPUTempC)
		if summary.MeanGPUTempC > 0 {
			fmt.Printf(", %.1f°C mean", summary.MeanGPUTempC)
		}
		fmt.Println()
	}
}

// loadRawTimeseries returns an attempt's known raw timeseries as an owned,
// seekable reader plus its provenance label; the caller must Close the object
// exactly once. A registered object is authoritative: it is served from the
// verified OS cache or fetched from R2 and verified, and a failure is returned
// rather than replaced by other data. When SQLite holds observations the
// registered object does not cover, the reader is the verified union of the
// recorded prefix and those observations, labeled r2+db — never the older
// snapshot alone. Attempts without a registered object fall back to the
// pre-retention rental results key and then to relational rows.
func loadRawTimeseries(database *sql.DB, jobID, runID int64) (*telemetryarchive.RawObject, string, error) {
	obj, err := db.GetRawTelemetryObject(database, runID, db.TimeseriesRawKind)
	if err != nil {
		return nil, "", err
	}
	if obj != nil {
		raw, _, err := readRegisteredRaw(database, jobID, runID, db.TimeseriesRawKind)
		if err != nil {
			return nil, "", err
		}
		return raw, raw.Source, nil
	}

	if raw, key, err := loadLegacyRawTimeseriesFromR2(jobID, runID); err == nil {
		return raw, key, nil
	}

	samples, err := db.GetTimeseriesByRun(database, runID)
	if err != nil {
		return nil, "", err
	}
	if len(samples) == 0 {
		return nil, "", os.ErrNotExist
	}
	raw, err := telemetryarchive.SpoolRawFallback("db", func(w io.Writer) error {
		enc := json.NewEncoder(w)
		for i := range samples {
			if err := enc.Encode(&samples[i]); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		return nil, "", err
	}
	return raw, "db", nil
}

func fetchR2TimeseriesObject(key string) (*telemetryarchive.RawObject, error) {
	r2Client, err := newR2ClientFromConfig()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	body, err := r2Client.GetObjectReader(ctx, key)
	if err != nil {
		return nil, fmt.Errorf("fetch %s: %w", key, err)
	}
	raw, err := telemetryarchive.SpoolRawFallback(key, func(w io.Writer) error {
		_, err := io.Copy(w, body)
		return err
	})
	if closeErr := body.Close(); err != nil || closeErr != nil {
		return nil, errors.Join(err, closeErr, raw.Close())
	}
	return raw, nil
}

var fetchR2TimeseriesObjectFunc = fetchR2TimeseriesObject

func loadLegacyRawTimeseriesFromR2(jobID, runID int64) (*telemetryarchive.RawObject, string, error) {
	keys := []string{
		r2keys.JobAttemptRawTimeseries(jobID, runID),
		r2keys.JobAttemptLegacyResultTimeseries(jobID, runID),
	}
	for _, key := range keys {
		raw, err := fetchR2TimeseriesObjectFunc(key)
		if err != nil {
			continue
		}
		info, statErr := raw.File.Stat()
		if statErr == nil && info.Size() > 0 {
			return raw, key, nil
		}
		if err := raw.Close(); err != nil {
			return nil, "", errors.Join(statErr, err)
		}
		if statErr != nil {
			return nil, "", statErr
		}
	}
	return nil, "", os.ErrNotExist
}

// summarizeTimeseriesJSONL summarizes a complete raw stream. A malformed
// stream is an error, not a summary of the records that happened to parse.
func summarizeTimeseriesJSONL(r io.Reader, jobID, runID int64) (*db.TimeseriesSummary, error) {
	samples, err := db.ParseTimeseriesJSONL(r, 0, "", db.JSONLComplete)
	if err != nil {
		return nil, fmt.Errorf("summarize raw timeseries for %s run %d: %w", ids.FormatJobID(jobID), runID, err)
	}
	return db.SummarizeTimeseries(jobID, runID, samples), nil
}
