package cmd

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/hosttelemetry"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/util"
	"github.com/spf13/cobra"
)

var (
	telemetryJSON           bool
	telemetryIncludeSamples bool
	telemetryRunID          int64
)

var jobTelemetryCmd = &cobra.Command{
	Use:   "telemetry <job-id> [job-id...]",
	Short: "Show GPU and host telemetry for a job",
	Long:  `Reads attempt-scoped GPU telemetry and independent host observations, including source coverage and diagnostics.`,
	Args:  cobra.MinimumNArgs(1),
	RunE:  runTelemetry,
}

var telemetryCmd = &cobra.Command{
	Use:   "telemetry <job-id> [job-id...]",
	Short: "Show GPU and host telemetry for a job",
	Long:  jobTelemetryCmd.Long,
	Args:  cobra.MinimumNArgs(1),
	RunE:  runTelemetry,
}

func init() {
	jobCmd.AddCommand(jobTelemetryCmd)
	rootCmd.AddCommand(telemetryCmd)
	for _, command := range []*cobra.Command{jobTelemetryCmd, telemetryCmd} {
		command.Flags().BoolVar(&telemetryJSON, "json", false, "Emit machine-readable JSON")
		command.Flags().BoolVar(&telemetryIncludeSamples, "samples", false, "Include raw samples in JSON output")
		command.Flags().Int64Var(&telemetryRunID, "run", 0, "Select a specific attempt ID (single job only)")
	}
}

const (
	telemetryJSONKind    = "job_telemetry"
	telemetryJSONVersion = 1
)

// telemetryEnvelope is the versioned envelope for `weft telemetry --json`.
// `results` is always a list and always emitted, including for a single job
// and for none. Emitting a bare object for one result and a bare array
// otherwise made the document's top-level type depend on the data, so a
// consumer had to branch on the JSON type and the common single-job case
// silently differed from the batch case. See TelemetryMachineSurface in
// specs/campaign-lifecycle.allium.
type telemetryEnvelope struct {
	Kind    string            `json:"kind"`
	Version int               `json:"version"`
	Results []telemetryOutput `json:"results"`
}

type telemetryOutput struct {
	JobID         int64                   `json:"job_id"`
	Job           string                  `json:"job"`
	AttemptID     int64                   `json:"attempt_id,omitempty"`
	TimeMin       int64                   `json:"time_min"`
	TimeMax       int64                   `json:"time_max"`
	DurationS     float64                 `json:"duration_s"`
	Samples       int                     `json:"samples"`
	GPU           *db.GPUTelemetryStats   `json:"gpu,omitempty"`
	Summary       *db.JobTelemetrySummary `json:"summary,omitempty"`
	RawSamples    *[]db.TelemetrySample   `json:"raw_samples,omitempty"`
	HostTelemetry *hostTelemetryOutput    `json:"host_telemetry"`
	// RawObjects names the verified objects raw samples were read from.
	RawObjects []rawObjectOutput `json:"raw_objects,omitempty"`
}

type hostTelemetryOutput struct {
	Version             int                         `json:"version"`
	Status              string                      `json:"status"`
	Observed            bool                        `json:"observed"`
	SampleCount         int                         `json:"sample_count"`
	TimeMin             *int64                      `json:"time_min,omitempty"`
	TimeMax             *int64                      `json:"time_max,omitempty"`
	CoverageS           *float64                    `json:"coverage_s,omitempty"`
	ObservationStatuses map[string]int              `json:"observation_statuses,omitempty"`
	ObservationErrors   []hosttelemetry.Observation `json:"observation_errors,omitempty"`
	RawSamples          *[]hosttelemetry.Sample     `json:"raw_samples,omitempty"`
}

func runTelemetry(cmd *cobra.Command, args []string) error {
	if telemetryIncludeSamples && !telemetryJSON {
		return usageErrorf("--samples requires --json")
	}
	jobIDs, err := ParseJobIDs(args)
	if err != nil {
		return err
	}
	if telemetryRunID != 0 && len(jobIDs) != 1 {
		return usageErrorf("--run requires exactly one job")
	}

	database, err := db.OpenForReading()
	if err != nil {
		return fmt.Errorf("open database: %w", err)
	}
	defer database.Close()

	var jobsToSync []*db.Job
	for _, jobID := range jobIDs {
		job, err := db.GetJobByID(database, jobID)
		if err != nil || job == nil {
			continue
		}
		jobsToSync = append(jobsToSync, job)
	}
	if len(jobsToSync) > 0 {
		quickSyncJobs(database, jobsToSync, FastSyncTimeout, FastCloudSyncTimeout)
	}

	var jsonResults []telemetryOutput

	for i, jobID := range jobIDs {
		if !telemetryJSON && len(jobIDs) > 1 && i > 0 {
			fmt.Println("---")
		}

		out, err := collectTelemetryOutputForRun(database, jobID, telemetryRunID, telemetryIncludeSamples)
		if err != nil {
			return fmt.Errorf("job %s: %w", ids.FormatJobID(jobID), err)
		}

		if telemetryJSON {
			jsonResults = append(jsonResults, out)
			continue
		}

		if out.Samples == 0 {
			fmt.Printf("Job %s: no telemetry data\n", ids.FormatJobID(jobID))
			continue
		}

		if out.GPU == nil && (out.Summary == nil || len(out.Summary.GPUs) == 0) {
			fmt.Printf("Job %s: no GPU telemetry data (%d samples)\n", ids.FormatJobID(jobID), out.Samples)
			continue
		}

		fmt.Printf("Job %s — GPU Telemetry (%d samples)\n", ids.FormatJobID(jobID), out.Samples)

		first := time.Unix(out.TimeMin, 0)
		last := time.Unix(out.TimeMax, 0)
		fmt.Printf("  Time range: %s — %s (%s)\n",
			util.FormatCLITime(first, "15:04:05"),
			util.FormatCLITime(last, "15:04:05"),
			last.Sub(first).Round(time.Second))
		if g := out.GPU; g != nil {
			// A range needs both ends; report whichever the source could
			// supply rather than printing a fabricated bound beside a real one.
			if g.TempMax != nil {
				fmt.Printf("  Temperature: %s (mean %s)\n", formatRangeInt(g.TempMin, g.TempMax, "°C"), formatMean(g.TempMean, "°C"))
			}
			if g.UtilMax != nil {
				fmt.Printf("  Utilisation: %s (mean %s)\n", formatRangeInt(g.UtilMin, g.UtilMax, "%"), formatMean(g.UtilMean, "%"))
			}
			if g.ClockMax != nil {
				fmt.Printf("  Clock:       %s (mean %s)\n", formatRangeInt(g.ClockMin, g.ClockMax, " MHz"), formatMean(g.ClockMean, " MHz"))
			}
			if g.MemPeakMiB != nil {
				if g.MemTotalMiB != nil {
					fmt.Printf("  GPU Memory:  %d / %d MiB (peak)\n", *g.MemPeakMiB, *g.MemTotalMiB)
				} else {
					fmt.Printf("  GPU Memory:  %d MiB (peak)\n", *g.MemPeakMiB)
				}
			}
			if g.Throttled != nil && *g.Throttled {
				fmt.Printf("  ⚠ Thermal throttling likely (temp > %d°C)\n", db.ThermalThrottleThresholdC)
			}
		}
		if out.Summary != nil {
			for _, gpu := range out.Summary.GPUs {
				label := gpu.GPUIndex
				if gpu.GPUName != "" {
					label = fmt.Sprintf("%s (%s)", gpu.GPUIndex, gpu.GPUName)
				}
				parts := formatDeviceTelemetryParts(gpu)
				if len(parts) > 0 {
					fmt.Printf("  GPU %s: %s\n", label, strings.Join(parts, ", "))
				}
			}
		}
	}

	if telemetryJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if jsonResults == nil {
			jsonResults = []telemetryOutput{}
		}
		return enc.Encode(telemetryEnvelope{
			Kind:    telemetryJSONKind,
			Version: telemetryJSONVersion,
			Results: jsonResults,
		})
	}
	return nil
}

// runTelemetrySources holds every telemetry source recorded for one attempt.
// No single one is complete, and `weft telemetry` and `weft job info` must
// summarise an attempt identically, so both read the set through here rather
// than each choosing its own subset.
type runTelemetrySources struct {
	Rollup        *db.TimeseriesSummary
	RichRollup    *db.RichTelemetryRollup
	LegacySamples []db.TimeseriesSample
	RichSamples   []db.TelemetrySample
}

func loadRunTelemetry(database *sql.DB, runID int64) (runTelemetrySources, error) {
	var sources runTelemetrySources
	var err error
	sources.Rollup, err = db.GetTimeseriesSummaryByRun(database, runID)
	if err != nil {
		return runTelemetrySources{}, fmt.Errorf("get latest-run timeseries summary: %w", err)
	}
	if sources.Rollup == nil {
		sources.LegacySamples, err = db.GetTimeseriesByRun(database, runID)
		if err != nil {
			return runTelemetrySources{}, fmt.Errorf("get latest-run timeseries: %w", err)
		}
	}
	sources.RichRollup, err = db.GetRichTelemetryRollup(database, runID)
	if err != nil {
		return runTelemetrySources{}, fmt.Errorf("get latest-run telemetry summary: %w", err)
	}
	if sources.RichRollup == nil {
		sources.RichSamples, err = db.GetTelemetryByRun(database, runID)
		if err != nil {
			return runTelemetrySources{}, fmt.Errorf("get latest-run telemetry: %w", err)
		}
	}
	return sources, nil
}

// gpuStats takes each field from the first source that reports it, so no
// single source's blind spot becomes the attempt's. Older rollups carry neither
// clocks nor minima, and the per-device rows carry no temperature.
//
// Order matters. The timeseries sources come first because their utilisation
// and memory are aggregated across the host's GPUs, which is what these fields
// mean to existing consumers; the per-device rows report one card at a time,
// so promoting them would silently redefine mem_peak_mib. The per-device
// source goes last and fills only what the others cannot report at all — in
// practice the GPU clocks.
func (s runTelemetrySources) gpuStats() *db.GPUTelemetryStats {
	return db.MergeGPUTelemetryStats(
		db.ComputeGPUTelemetryStats(s.LegacySamples),
		db.GPUTelemetryStatsFromTimeseriesSummary(s.Rollup),
		richRollupGPUStats(s.RichRollup),
		db.ComputeGPUTelemetryStatsFromGPUSamples(s.RichSamples),
	)
}

func richRollupGPUStats(rollup *db.RichTelemetryRollup) *db.GPUTelemetryStats {
	if rollup == nil {
		return nil
	}
	return rollup.GPUStats
}

// loadRawRichTelemetry returns an attempt's known raw rich samples. A
// registered object is authoritative and read through the verified cache/R2
// path; its failure is returned, never replaced by empty or partial rows.
// When SQLite holds observations the registered object does not cover, the
// read is the verified union of the recorded prefix and those observations,
// labeled r2+db — never the older snapshot alone. Relational rows serve
// attempts whose raw stream has not been published yet. A summary that
// reports samples with neither source is an error, not empty telemetry.
func loadRawRichTelemetry(database *sql.DB, jobID, runID int64, expected int) ([]db.TelemetrySample, *rawObjectOutput, error) {
	obj, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind)
	if err != nil {
		return nil, nil, err
	}
	if obj != nil {
		raw, provenance, err := readRegisteredRaw(database, jobID, runID, db.TelemetryRawKind)
		if err != nil {
			return nil, nil, err
		}
		samples, parseErr := db.ParseTelemetrySamplesJSONL(raw.File, 0, db.JSONLComplete)
		closeErr := raw.Close()
		if parseErr != nil {
			return nil, nil, fmt.Errorf("parse raw rich telemetry for attempt %d: %w", runID, parseErr)
		}
		if closeErr != nil {
			return nil, nil, fmt.Errorf("close raw rich telemetry for attempt %d: %w", runID, closeErr)
		}
		return samples, &provenance, nil
	}
	samples, err := db.GetTelemetryByRun(database, runID)
	if err != nil {
		return nil, nil, err
	}
	if len(samples) == 0 && expected > 0 {
		return nil, nil, fmt.Errorf("telemetry summary for attempt %d reports %d samples, but no raw object is registered and no relational samples remain", runID, expected)
	}
	return samples, nil, nil
}

// loadRawHostTelemetry is loadRawRichTelemetry for host observations. A
// registered snapshot is exposed as the verified union of its prefix and any
// tail-only observations still in SQLite, labeled r2+db.
func loadRawHostTelemetry(database *sql.DB, jobID, runID int64, sampleCount int) ([]hosttelemetry.Sample, *rawObjectOutput, error) {
	obj, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind)
	if err != nil {
		return nil, nil, err
	}
	if obj != nil {
		raw, provenance, err := readRegisteredRaw(database, jobID, runID, db.HostTelemetryRawKind)
		if err != nil {
			return nil, nil, err
		}
		samples, parseErr := hosttelemetry.ParseJSONL(raw.File)
		closeErr := raw.Close()
		if parseErr != nil {
			return nil, nil, fmt.Errorf("parse raw host telemetry for attempt %d: %w", runID, parseErr)
		}
		if closeErr != nil {
			return nil, nil, fmt.Errorf("close raw host telemetry for attempt %d: %w", runID, closeErr)
		}
		return samples, &provenance, nil
	}
	samples, err := db.GetHostTelemetryByRun(database, runID)
	if err != nil {
		return nil, nil, err
	}
	if len(samples) == 0 && sampleCount > 0 {
		return nil, nil, fmt.Errorf("host telemetry summary for attempt %d reports %d samples, but no raw object is registered and no relational observations remain", runID, sampleCount)
	}
	if samples == nil {
		samples = []hosttelemetry.Sample{}
	}
	return samples, nil, nil
}

func collectTelemetryOutput(database *sql.DB, jobID int64) (telemetryOutput, error) {
	return collectTelemetryOutputForRun(database, jobID, 0, false)
}

func collectTelemetryOutputForRun(database *sql.DB, jobID, requestedRunID int64, includeSamples bool) (telemetryOutput, error) {
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		return telemetryOutput{}, fmt.Errorf("get job: %w", err)
	}
	if job == nil {
		return telemetryOutput{}, fmt.Errorf("job not found")
	}

	out := telemetryOutput{
		JobID: jobID, Job: ids.FormatJobID(jobID),
		HostTelemetry: &hostTelemetryOutput{Version: hosttelemetry.Version, Status: "not_observed"},
	}
	if includeSamples {
		rawSamples := []db.TelemetrySample{}
		out.RawSamples = &rawSamples
		hostRaw := []hosttelemetry.Sample{}
		out.HostTelemetry.RawSamples = &hostRaw
	}

	runID := requestedRunID
	var selectedAttempt *db.JobAttempt
	if runID == 0 {
		if job.LatestRunID == nil {
			return out, nil
		}
		runID = *job.LatestRunID
	} else {
		attempts, err := db.ListAttempts(database, jobID)
		if err != nil {
			return telemetryOutput{}, fmt.Errorf("list attempts: %w", err)
		}
		for i := range attempts {
			if attempts[i].ID == runID {
				selectedAttempt = &attempts[i]
				break
			}
		}
		if selectedAttempt == nil {
			return telemetryOutput{}, fmt.Errorf("attempt %d does not belong to job %s", runID, ids.FormatJobID(jobID))
		}
	}
	if runID == 0 {
		return out, nil
	}
	out.AttemptID = runID
	hostRollup, err := db.GetHostTelemetryRollup(database, runID)
	if err != nil {
		return telemetryOutput{}, err
	}
	if hostRollup != nil {
		out.HostTelemetry.Observed = hostRollup.SampleCount > 0
		out.HostTelemetry.SampleCount = hostRollup.SampleCount
		if hostRollup.SampleCount > 0 {
			out.HostTelemetry.Status = "observed"
			tsMin, tsMax := hostRollup.TSMin, hostRollup.TSMax
			coverage := hostRollup.ElapsedMaxS - hostRollup.ElapsedMinS
			out.HostTelemetry.TimeMin = &tsMin
			out.HostTelemetry.TimeMax = &tsMax
			out.HostTelemetry.CoverageS = &coverage
		}
		out.HostTelemetry.ObservationStatuses = hostRollup.ObservationStatuses
		out.HostTelemetry.ObservationErrors = hostRollup.ObservationErrors
	}
	if includeSamples {
		hostSamples, provenance, err := loadRawHostTelemetry(database, jobID, runID, out.HostTelemetry.SampleCount)
		if err != nil {
			return telemetryOutput{}, fmt.Errorf("load raw host telemetry: %w", err)
		}
		out.HostTelemetry.RawSamples = &hostSamples
		if provenance != nil {
			out.RawObjects = append(out.RawObjects, *provenance)
		}
	}

	sources, err := loadRunTelemetry(database, runID)
	if err != nil {
		return telemetryOutput{}, err
	}
	legacySummary, legacySamples, richSamples := sources.Rollup, sources.LegacySamples, sources.RichSamples
	if includeSamples {
		if len(richSamples) == 0 && sources.RichRollup != nil {
			var provenance *rawObjectOutput
			richSamples, provenance, err = loadRawRichTelemetry(database, jobID, runID, sources.RichRollup.SampleCount)
			if err != nil {
				return telemetryOutput{}, fmt.Errorf("load raw telemetry: %w", err)
			}
			if provenance != nil {
				out.RawObjects = append(out.RawObjects, *provenance)
			}
		}
		out.RawSamples = &richSamples
	}

	if sources.RichRollup != nil {
		out.TimeMin = sources.RichRollup.TSMin
		out.TimeMax = sources.RichRollup.TSMax
		out.Samples = sources.RichRollup.SampleCount
	} else if len(richSamples) > 0 {
		out.TimeMin = richSamples[0].Ts
		out.TimeMax = richSamples[len(richSamples)-1].Ts
		out.Samples = len(richSamples)
	} else if legacySummary != nil && legacySummary.SampleCount > 0 {
		out.TimeMin = legacySummary.TSMin
		out.TimeMax = legacySummary.TSMax
		out.Samples = legacySummary.SampleCount
	} else if len(legacySamples) > 0 {
		out.TimeMin = legacySamples[0].Ts
		out.TimeMax = legacySamples[len(legacySamples)-1].Ts
		out.Samples = len(legacySamples)
	}
	if out.TimeMin > 0 && out.TimeMax >= out.TimeMin {
		out.DurationS = float64(out.TimeMax - out.TimeMin)
	}

	out.GPU = sources.gpuStats()
	if len(richSamples) > 0 {
		var wallDuration float64
		if selectedAttempt != nil && selectedAttempt.StartTime != nil && selectedAttempt.EndTime != nil && *selectedAttempt.EndTime > *selectedAttempt.StartTime {
			wallDuration = float64(*selectedAttempt.EndTime - *selectedAttempt.StartTime)
		} else if requestedRunID == 0 && job.StartTime > 0 && job.EndTime != nil && *job.EndTime > job.StartTime {
			wallDuration = float64(*job.EndTime - job.StartTime)
		}
		out.Summary = db.SummarizeTelemetry(richSamples, wallDuration, splitTelemetryGPUDevices(job))
	} else if sources.RichRollup != nil {
		out.Summary = sources.RichRollup.Summary
	}

	return out, nil
}

func splitTelemetryGPUDevices(job *db.Job) []string {
	if job == nil || job.Metadata == nil || job.Metadata.Resource == nil {
		return nil
	}
	devices := strings.TrimSpace(job.Metadata.Resource.GPUDevices)
	if devices == "" {
		return nil
	}
	parts := strings.Split(devices, ",")
	var result []string
	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part != "" {
			result = append(result, part)
		}
	}
	return result
}

// formatRangeInt renders a measured range, or just the upper bound when the
// source could not report a minimum. Printing a nil minimum as 0 would invent
// a reading.
func formatRangeInt(lo, hi *int, unit string) string {
	if hi == nil {
		return "n/a"
	}
	if lo == nil {
		return fmt.Sprintf("%d%s (peak)", *hi, unit)
	}
	return fmt.Sprintf("%d–%d%s", *lo, *hi, unit)
}

func formatMean(v *float64, unit string) string {
	if v == nil {
		return "n/a"
	}
	return fmt.Sprintf("%.0f%s", *v, unit)
}

func formatDeviceTelemetryParts(gpu db.JobTelemetryDeviceSummary) []string {
	var parts []string
	if gpu.GPUMeanUtilPct != nil {
		parts = append(parts, fmt.Sprintf("mean util %.0f%%", *gpu.GPUMeanUtilPct))
	}
	if gpu.GPUMeanMemUtilPct != nil {
		parts = append(parts, fmt.Sprintf("mean mem util %.0f%%", *gpu.GPUMeanMemUtilPct))
	}
	if gpu.GPUPeakMemMiB > 0 {
		parts = append(parts, fmt.Sprintf("peak mem %d MiB", gpu.GPUPeakMemMiB))
	}
	if gpu.GPUSMClockMaxMHz != nil {
		parts = append(parts, fmt.Sprintf("SM clock %s (mean %s)",
			formatRangeInt(gpu.GPUSMClockMinMHz, gpu.GPUSMClockMaxMHz, " MHz"),
			formatMean(gpu.GPUSMClockMeanMHz, " MHz")))
	}
	if gpu.GPUMemClockMaxMHz != nil {
		parts = append(parts, fmt.Sprintf("memory clock %s (mean %s)",
			formatRangeInt(gpu.GPUMemClockMinMHz, gpu.GPUMemClockMaxMHz, " MHz"),
			formatMean(gpu.GPUMemClockMeanMHz, " MHz")))
	}
	if gpu.GPUActiveSeconds > 0 {
		parts = append(parts, fmt.Sprintf("active %s", (time.Duration(gpu.GPUActiveSeconds*float64(time.Second))).Round(time.Second)))
	}
	return parts
}
