package campaign

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/estimate"
	"github.com/osteele/weft/internal/needsizing"
	"github.com/osteele/weft/internal/r2"
	weftsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/workdir"
	"log/slog"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// BaseOverheadGB covers the default Docker image (~4GB on disk) and working space (~2GB).
// Additional image overhead for non-default images is added by imageOverheadGB.
// Python/CUDA overhead is added separately via HasCUDAPackages.
const BaseOverheadGB = 6

// CUDAOverheadGB is the additional overhead when CUDA packages (torch, etc.)
// are detected in pyproject.toml. Covers venv (~8GB) + uv cache (~8GB) for
// Linux CUDA wheels, which are ~10x larger than macOS wheels.
const CUDAOverheadGB = 18

// CUDAOverheadWithPyTorchImageGB is the reduced overhead when using a
// pytorch/pytorch base image. Torch + CUDA runtime wheels are pre-installed
// in the image, so only non-torch wheels and uv cache are needed.
const CUDAOverheadWithPyTorchImageGB = 6

// NonCUDAOverheadGB is the Python overhead when no CUDA packages are detected.
const NonCUDAOverheadGB = 3

// HFCacheMultiplier accounts for HuggingFace cache structure overhead.
// The HF cache stores blobs + snapshots + refs, using ~1.5x the raw model size
// reported by the API's usedStorage field.
const HFCacheMultiplier = 1.5

// DefaultMinDiskGB is the minimum disk size for any cloud instance.
const DefaultMinDiskGB = 50

// UnresolvedHFFallbackGB is the conservative raw-size budget applied per HF
// input ref that could not be resolved (e.g. a gated model the HF token can't
// reach, or a dataset ref misrouted as a model). Sized to cover a mid-range
// LLM; over-provisioning disk is cheap compared to a disk_full failure.
const UnresolvedHFFallbackGB = 20

// EmpiricalDiskSafetyMultiplier inflates observed peak disk to leave room for
// run-to-run variation when we have historical measurements for similar jobs.
const EmpiricalDiskSafetyMultiplier = 1.15

// EmpiricalDiskSafetyGB is an additive headroom buffer (in GB) on top of the
// multiplicative empirical safety margin.
const EmpiricalDiskSafetyGB = 5

// DiskTelemetryPlausibilityBytes is the upper bound for a single historical
// disk reading we will trust as input to the empirical estimator. Any sample
// above this is treated as anomalous (almost certainly a unit-conversion or
// statfs Bsize-vs-Frsize bug in the source telemetry) and skipped. 2 TB sits
// well above the largest rental disk we'd ever provision and well below the
// hundreds-of-TB / PB scale that legitimate bugs have produced.
const DiskTelemetryPlausibilityBytes int64 = 2 * 1000 * 1000 * 1000 * 1000

// DiskTelemetryAnomaly records a single telemetry sample that exceeded
// DiskTelemetryPlausibilityBytes and was rejected by the estimator.
// These are emitted for surfacing in placement_reasons and `weft job anomalies`
// rather than silently clamped, so the underlying bug stays visible.
type DiskTelemetryAnomaly struct {
	JobID         int64
	Project       string
	Command       string
	Source        string // "phase_timings" (disk_used_bytes) or "timeseries" (peak_used_bytes)
	ObservedBytes int64
	BoundBytes    int64
}

// recordDiskTelemetryAnomalies surfaces estimator-rejected telemetry samples
// via three channels:
//   - Structured logs (`anomalous_disk_telemetry` event) — durable, scrapable.
//   - placement_reasons on each current job whose group triggered the
//     anomaly — appears in the TUI and `weft job diagnose` for the unplaced
//     job that suffered the inflated estimate.
//   - The raw anomaly records are detected on demand by `weft job anomalies`
//     (no separate anomalies table is materialized today; the underlying
//     telemetry rows are the source of truth). The signature already carries
//     enough fields (JobID, Project, Command, Source, ObservedBytes,
//     BoundBytes) that a future extraction to a telemetry_anomalies table
//     is a query swap, not a schema migration.
//
// We deliberately do NOT silently clamp the bad sample inside the estimator —
// that would mask future bugs of the same shape. Loud surfaces only.
func recordDiskTelemetryAnomalies(ctx context.Context, localDB *sql.DB, groups []InstanceGroup, anomalies []DiskTelemetryAnomaly) {
	if len(anomalies) == 0 {
		return
	}
	seen := make(map[string]bool, len(anomalies))
	for _, a := range anomalies {
		key := fmt.Sprintf("%d|%s", a.JobID, a.Source)
		if seen[key] {
			continue
		}
		seen[key] = true
		slog.Warn("anomalous_disk_telemetry",
			"component", "disk",
			"source_job_id", a.JobID,
			"source", a.Source,
			"project", a.Project,
			"observed_bytes", a.ObservedBytes,
			"bound_bytes", a.BoundBytes,
			"note", "telemetry sample exceeds plausibility bound; estimator rejected it. Likely cause: statfs Bsize-vs-Frsize on overlay/fuse filesystems (cmd/agent/heartbeat.go, internal/runner/probes.go)")
	}
	if localDB == nil {
		return
	}
	boundedDB := diskTelemetryDB{ctx: ctx, database: localDB}
	// Build a human-readable summary of the rejected samples and prepend it
	// to placement_reasons for every current job in the affected groups.
	// We prepend rather than overwrite so the autopilot's own placement
	// failure reasons remain visible underneath; we accept that a subsequent
	// placement pass may overwrite this entry — by then the anomaly has
	// already shown up in the TUI / diagnose output, and the structured log
	// + `weft job anomalies` scan provide the durable surface.
	summary := formatDiskAnomalySummary(anomalies)
	if summary == "" {
		return
	}
	for _, group := range groups {
		for _, job := range group.Jobs {
			if job == nil {
				continue
			}
			existing, err := db.GetJobPlacementReasons(ctx, localDB, job.ID)
			if err != nil {
				slog.Warn("read placement_reasons for anomaly surface failed", "component", "disk", "job_id", job.ID, "error", err)
				continue
			}
			// Avoid duplicating the entry if a previous estimation pass
			// already prepended the same summary and the autopilot has
			// not yet overwritten it.
			if len(existing) > 0 && existing[0] == summary {
				continue
			}
			merged := append([]string{summary}, existing...)
			if err := db.SetJobPlacementReasons(boundedDB, job.ID, merged); err != nil {
				slog.Warn("write placement_reasons for anomaly surface failed", "component", "disk", "job_id", job.ID, "error", err)
			}
		}
	}
}

// formatDiskAnomalySummary renders a single-line placement_reasons entry that
// names the suspect source jobs and their reported sizes. Kept short so it
// fits in the TUI without truncation.
func formatDiskAnomalySummary(anomalies []DiskTelemetryAnomaly) string {
	if len(anomalies) == 0 {
		return ""
	}
	// Dedupe by source job ID; report the larger observed sample if both
	// the phase_timings and timeseries readings were anomalous.
	type entry struct {
		observed int64
	}
	byJob := make(map[int64]entry)
	var order []int64
	for _, a := range anomalies {
		cur, seen := byJob[a.JobID]
		if !seen || a.ObservedBytes > cur.observed {
			byJob[a.JobID] = entry{observed: a.ObservedBytes}
		}
		if !seen {
			order = append(order, a.JobID)
		}
	}
	bound := DiskTelemetryPlausibilityBytes
	var b strings.Builder
	b.WriteString("skipped anomalous historical disk reading from ")
	for i, jobID := range order {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "wj%d (%s)", jobID, humanBytes(byJob[jobID].observed))
	}
	fmt.Fprintf(&b, " > %s plausibility bound; likely statfs Bsize-vs-Frsize bug — see `weft job anomalies`", humanBytes(bound))
	return b.String()
}

// humanBytes formats a byte count using decimal (1000-based) units, which
// matches how disk sizes are reported elsewhere in weft (GB, not GiB).
func humanBytes(n int64) string {
	if n < 1000 {
		return fmt.Sprintf("%dB", n)
	}
	units := []string{"KB", "MB", "GB", "TB", "PB"}
	v := float64(n) / 1000.0
	idx := 0
	for v >= 1000 && idx < len(units)-1 {
		v /= 1000.0
		idx++
	}
	return fmt.Sprintf("%.1f%s", v, units[idx])
}

// imageOverheadGB returns additional disk overhead in GB for non-default Docker images.
// The default nvidia/cuda runtime image is ~4 GB on disk (accounted for in BaseOverheadGB).
// Larger images like pytorch/pytorch add extra overhead.
func imageOverheadGB(image string) int {
	if image == "" {
		return 0 // default image, already in BaseOverheadGB
	}
	if isPyTorchImage(image) {
		return 6 // pytorch runtime ~10 GB on disk vs ~4 GB default
	}
	// Unknown image — add a moderate buffer
	return 3
}

// heavyDepAttemptGB approximates the footprint one physical attempt pays for
// a large ML framework declared on its command: the archives in the
// attempt's private uv cache plus the script environment uv materializes
// from them as an independent copy. Every attempt runs with its own uv cache
// (the agent's attempt environment guard), so neither a fresh rental nor a
// reused one offers an attempt a warm cache, and launch sizing and reuse
// admission charge the same per-attempt figure. Each value is the larger of
// the earlier fresh-rental (cold cache + environment) and running-rental
// (copied environment) observations.
var heavyDepAttemptGB = map[string]int{
	"torch":      8,
	"vllm":       16, // vllm wheel + flashinfer/xformers on top of torch
	"sglang":     16,
	"tensorflow": 6,
	"jax":        3,
	"jaxlib":     4,
	"lmcache":    4,
}

var heavyDepTransitiveDeps = map[string][]string{
	"vllm":    {"torch"},
	"sglang":  {"torch"},
	"lmcache": {"torch"},
}

// canonicalDepName extracts the lowercase package name from a dependency spec
// like "torch==2.4.0", "vllm>=0.5", or "nvidia-cudnn-cu12[extra]".
func canonicalDepName(spec string) string {
	s := strings.ToLower(strings.TrimSpace(spec))
	for i, r := range s {
		if !(r == '-' || r == '_' || r == '.' || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9')) {
			return s[:i]
		}
	}
	return s
}

func collectCommandHeavyDeps(job *db.Job) map[string]bool {
	seen := map[string]bool{}
	consider := func(raw string) {
		name := canonicalDepName(raw)
		if name == "" {
			return
		}
		var visit func(string)
		visit = func(dep string) {
			dep = canonicalDepName(dep)
			if dep == "" || seen[dep] {
				return
			}
			if _, ok := heavyDepAttemptGB[dep]; !ok {
				return
			}
			seen[dep] = true
			for _, child := range heavyDepTransitiveDeps[dep] {
				visit(child)
			}
		}
		visit(name)
	}
	if job == nil {
		return seen
	}
	localDir := workdir.ResolveLocal(job.EffectiveWorkingDir())
	for _, d := range dataloc.ScanScriptDependencies(localDir, job.Command) {
		consider(d)
	}
	for _, d := range dataloc.ScanUVRunWith(job.Command) {
		consider(d.Name)
	}
	return seen
}

// commandDepHeadroomGB returns extra disk headroom (GB) for heavy ML frameworks
// declared on a job command via PEP-723 inline `dependencies` or `uv run --with`.
// Such deps are not in uv.lock, so the manifest/lockfile env estimate misses
// them entirely — the gap that sized a vLLM-in-PEP-723 job for only its tiny
// model input and then ran out of disk installing the env. Charged once per
// job (commandDepAttemptGB): every physical attempt has its own uv cache and
// materializes its own script environment as independent copies, so neither
// the environment nor its downloads are shared between attempts. A dep also
// present in pyproject/uv.lock would be counted twice, but over-provisioning
// disk is cheap relative to a disk_full failure.
func commandDepHeadroomGB(group InstanceGroup) int {
	total := 0
	for _, job := range group.Jobs {
		total += commandDepAttemptGB(job)
	}
	return total
}

// commandDepAttemptGB is one attempt's private cache plus script environment
// for the heavy frameworks its command declares. Launch sizing sums it per
// job; reuse admission charges it to the attempt it would add.
func commandDepAttemptGB(job *db.Job) int {
	total := 0
	for dep := range collectCommandHeavyDeps(job) {
		if gb, ok := heavyDepAttemptGB[dep]; ok {
			total += gb
		}
	}
	return total
}

// EstimateGroupDisk computes the required disk space in GB for an instance group
// based on the deduplicated HF input footprint, admission payloads,
// deduplicated uv sync footprint, explicit runtime headroom, and fixed project
// overhead. Returns at least DefaultMinDiskGB.
//
// The returned anomalies slice carries any historical telemetry samples that
// exceeded DiskTelemetryPlausibilityBytes and were rejected. Callers should
// surface these (via placement_reasons / `weft job anomalies`) rather than
// silently swallow them — the underlying bug needs to stay visible.
func EstimateGroupDisk(ctx context.Context, group InstanceGroup, localDB *sql.DB, r2Client *r2.Client) (int, []DiskTelemetryAnomaly, error) {
	return estimateGroupDiskWith(ctx, group, localDB, r2Client, nil, nil)
}

// estimateGroupDiskWith is EstimateGroupDisk with an optional pass-scoped
// session. A nil pass reads the database exactly like the package-level
// EstimateGroupDisk; a non-nil pass reuses the session's per-signature
// history, per-project observed inputs and per-job payload totals (see
// DiskEstimationSession). Everything else — the group-specific input union,
// image overhead, runtime floor, explicit floor/ceiling, heavy-dependency
// dedup and telemetry anomalies — is computed fresh for every group.
// A nil detail keeps placement free of diagnostic-only allocations. The view
// collects the same computation; it does not run a second sizing formula.
func estimateGroupDiskWith(ctx context.Context, group InstanceGroup, localDB *sql.DB, r2Client *r2.Client, pass *DiskEstimationSession, detail *DiskEstimate) (int, []DiskTelemetryAnomaly, error) {
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if detail != nil {
		*detail = DiskEstimate{}
	}
	allInputs := group.AllInputs()
	if localDB != nil {
		observed, err := lookupObservedInputs(ctx, group, localDB, pass)
		if err != nil {
			return 0, nil, err
		}
		allInputs = mergeStringSlices(allInputs, observed)
	}
	hfBytes, unresolved, resolveErr := dataloc.ResolveInputSizes(ctx, allInputs, localDB)
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	if resolveErr != nil {
		slog.Warn("some input sizes could not be resolved; applying fallback for those refs",
			"component", "disk", "unresolved", unresolved, "error", resolveErr)
	}
	unresolvedFallbackBytes := int64(len(unresolved)) * UnresolvedHFFallbackGB * 1_000_000_000

	var heavyDeps []DiskHeavyDepEstimate
	var cmdHeavyGB int
	if detail == nil {
		cmdHeavyGB = commandDepHeadroomGB(group)
	} else {
		heavyDeps = commandDepHeadroomDetail(group)
		for _, dep := range heavyDeps {
			cmdHeavyGB += dep.GB
		}
	}
	imageGB := imageOverheadGB(group.Image)
	overhead := BaseOverheadGB + imageGB
	shortcutEligible := isPyTorchImage(group.Image) && len(group.Jobs) > 0
	if shortcutEligible {
		for _, job := range group.Jobs {
			if !torchShortcutEligibleForEstimate(job, dataloc.TorchShortcutEvidence{}) {
				shortcutEligible = false
				break
			}
		}
	}
	if hasCUDAPackages(group.SourceDirs()) || cmdHeavyGB > 0 {
		if shortcutEligible {
			overhead += CUDAOverheadWithPyTorchImageGB
		} else {
			overhead += CUDAOverheadGB
		}
	} else {
		overhead += NonCUDAOverheadGB
	}
	uvBytes, envDirs := estimateGroupEnvironmentBytes(ctx, group, r2Client, detail != nil)
	var sourceCollector *DiskSourceEstimate
	if detail != nil {
		sourceCollector = &detail.Source
	}
	sourceBytes := estimateGroupSourceRootBytes(ctx, localDB, group, sourceCollector)
	payloadBytes, payloadOmitReason := estimateGroupPayloadBytes(ctx, group, localDB, pass)
	needsBytes, needsOmitReason := estimateGroupNeedsBytes(ctx, group, localDB, r2Client, detail != nil)
	hfGB := int(math.Ceil(float64(hfBytes+unresolvedFallbackBytes) / 1e9 * HFCacheMultiplier))
	uvGB := int(math.Ceil(float64(uvBytes) / 1e9))
	sourceGB := int(math.Ceil(float64(sourceBytes) / 1e9))
	payloadGB := int(math.Ceil(float64(payloadBytes) / 1e9))
	needsGB := int(math.Ceil(float64(needsBytes) / 1e9))
	runtimeDiskGB := groupRuntimeDiskGB(group)
	inputDiskGB := hfGB + uvGB + sourceGB + payloadGB + needsGB + overhead + cmdHeavyGB + runtimeDiskGB

	// Historical whole-disk peaks include the image and shared HF cache once.
	sharedBytes := int64(math.Ceil(float64(hfBytes+unresolvedFallbackBytes)*HFCacheMultiplier)) +
		int64(BaseOverheadGB+imageGB)*1_000_000_000
	history := estimateGroupDiskFromHistory(ctx, group, localDB, pass, sharedBytes)
	if err := ctx.Err(); err != nil {
		return 0, nil, err
	}
	diskGB, binding := inputDiskGB, DiskBindingInput
	if history.found && history.gb > diskGB {
		diskGB, binding = history.gb, DiskBindingHistory
	}
	if diskGB < DefaultMinDiskGB {
		diskGB, binding = DefaultMinDiskGB, DiskBindingMinDefault
	}
	floorGB, capGB := groupDiskFloorGB(group), groupDiskCapGB(group)
	if floorGB > diskGB {
		diskGB, binding = floorGB, DiskBindingExplicitFloor
	}
	// The explicit ceiling is applied last, including below other floors.
	if capGB > 0 && capGB < diskGB {
		slog.Warn("disk estimate capped by user-declared ceiling",
			"component", "disk", "estimated_gb", diskGB, "cap_gb", capGB, "jobs", groupJobIDs(group))
		diskGB, binding = capGB, DiskBindingExplicitCap
	}
	if detail != nil {
		detail.Source.Bytes, detail.Source.GB = sourceBytes, sourceGB
		hfDetail, hfNote := diskHFBreakdown(allInputs, hfBytes, unresolved, unresolvedFallbackBytes, hfGB, resolveErr != nil)
		*detail = DiskEstimate{
			Schema:           DiskEstimateSchemaVersion,
			ComputedAt:       time.Now().UTC(),
			Units:            DiskEstimateUnits,
			Scope:            DiskEstimateScope{Kind: DiskScopeGroup, JobIDs: formatGroupJobIDs(group)},
			Image:            group.Image,
			HF:               hfDetail,
			Environment:      DiskEnvironmentEstimate{Dirs: envDirs, Bytes: uvBytes, GB: uvGB, CopiesPerAttempt: uvCopiesPerAttempt},
			Source:           detail.Source,
			Payloads:         DiskBytesEstimate{Bytes: payloadBytes, GB: payloadGB, Omitted: payloadOmitReason != "", OmitReason: payloadOmitReason},
			Needs:            DiskBytesEstimate{Bytes: needsBytes, GB: needsGB, Omitted: needsOmitReason != "", OmitReason: needsOmitReason},
			Overhead:         diskOverheadBreakdown(group.Image, overhead, shortcutEligible),
			HeavyCommandDeps: heavyDeps,
			RuntimeDiskGB:    runtimeDiskGB,
			InputTotalGB:     inputDiskGB,
			History:          diskHistoryBreakdown(history, sharedBytes, int64(inputDiskGB)),
			MinGB:            DefaultMinDiskGB,
			FloorGB:          floorGB,
			CapGB:            capGB,
			Binding:          binding,
			RequiredGB:       diskGB,
			Anomalies:        history.anomalies,
		}
		if hfNote != "" {
			detail.Notes = append(detail.Notes, hfNote)
		}
		if len(unresolved) > 0 {
			detail.Notes = append(detail.Notes, fmt.Sprintf("unresolved input refs (%s): conservative %dGB-per-ref fallback, not a measured size", strings.Join(unresolved, ", "), UnresolvedHFFallbackGB))
		} else if detail.HF.State == DiskHFStateIncomplete {
			detail.Notes = append(detail.Notes, "some input refs are invalid or unsupported by the estimator; their contribution is omitted, not a measured zero")
		}
	}
	return diskGB, history.anomalies, nil
}

func estimateGroupPayloadBytes(ctx context.Context, group InstanceGroup, localDB *sql.DB, pass *DiskEstimationSession) (int64, string) {
	if localDB == nil {
		return 0, "no local database: payload sizes unreadable, bytes omitted (not proven absent)"
	}
	var total int64
	readFailed := false
	for _, job := range group.Jobs {
		if job == nil || job.ID <= 0 {
			continue
		}
		jobBytes, _, err := passPayloadBytesForJob(ctx, localDB, job.ID, pass)
		if err != nil {
			if ctx.Err() != nil {
				return 0, "canceled while reading payload sizes"
			}
			slog.Warn("read job payload sizes failed; payload bytes omitted from disk estimate",
				"component", "disk", "job_id", job.ID, "error", err)
			readFailed = true
			continue
		}
		total += jobBytes
	}
	if readFailed {
		return total, "one or more payload size reads failed; those payloads are omitted from this component, not proven absent"
	}
	return total, ""
}

// estimateGroupSourceRootBytes sums the source roots the launch extracts. Every
// job's physical attempt extracts its own copy of each root into its
// exact-attempt tree (remoteDirForAttempt), so roots are charged once per job,
// not once per local directory. Sizes are the roots' full included
// (uncompressed) bytes — a tarball's compressed size understates the mutable
// tree. The agent's shared source cache keeps one immutable copy of each
// distinct root key besides the extractions; it is charged once per key at
// the same upper bound.
//
// Root discovery reads pyproject.toml, PEP 723 script bytes, and the project
// config, and the size walk reads source bytes, so every read runs under read
// publication-use holds bound to the group's job IDs: the base whole-root
// hold is acquired from metadata-only canonical identity before the first
// read, and each discovered root is adopted before its own bytes are
// measured. Without a local database there is no ownership ledger to read
// under, so the component's bytes are omitted from the estimate rather than
// read unfenced.
func estimateGroupSourceRootBytes(ctx context.Context, localDB *sql.DB, group InstanceGroup, detail *DiskSourceEstimate) int64 {
	var total int64
	var omitReasons []string
	commandsByDir := make(map[string][]string)
	jobsByDir := make(map[string]int64)
	jobIDsByDir := make(map[string][]int64)
	cachedKeys := make(map[string]bool)
	for _, job := range group.Jobs {
		manifest, pinned, err := pinnedSourceManifest(job)
		if err != nil {
			slog.Warn("read pinned source size failed; source bytes omitted from disk estimate",
				"component", "disk", "job_id", job.ID, "error", err)
			if detail != nil {
				omitReasons = append(omitReasons, fmt.Sprintf("wj%d: read pinned source size failed (%v)", job.ID, err))
			}
			continue
		}
		if pinned {
			for _, root := range manifest.Roots {
				total += root.SizeBytes
				if !cachedKeys[root.R2Key] {
					cachedKeys[root.R2Key] = true
					total += root.SizeBytes
				}
				if detail != nil {
					detail.Roots = append(detail.Roots, DiskSourceRootEstimate{
						Path: root.LocalPath, R2Key: root.R2Key, Bytes: root.SizeBytes,
					})
				}
			}
			continue
		}
		sourceDir := workdir.ResolveLocal(sourceWorkingDirForJob(job))
		if sourceDir == "" || workdir.IsContainerPath(sourceDir) {
			continue
		}
		commandsByDir[sourceDir] = mergeStringSlices(commandsByDir[sourceDir], []string{job.Command})
		jobsByDir[sourceDir]++
		jobIDsByDir[sourceDir] = appendUniqueJobID(jobIDsByDir[sourceDir], job.ID)
	}
	for sourceDir, commands := range commandsByDir {
		sizeByRoot, sizeOmitReasons := estimateSourceRootSizesUnderHold(ctx, localDB, sourceDir, commands, jobIDsByDir[sourceDir])
		if detail != nil {
			omitReasons = append(omitReasons, sizeOmitReasons...)
		}
		for root, size := range sizeByRoot {
			total += size * jobsByDir[sourceDir]
			if !cachedKeys["local:"+root] {
				cachedKeys["local:"+root] = true
				total += size
			}
			if detail != nil {
				detail.Roots = append(detail.Roots, DiskSourceRootEstimate{Path: root, Bytes: size})
			}
		}
	}
	if detail != nil {
		sort.Slice(detail.Roots, func(i, j int) bool {
			if detail.Roots[i].Path != detail.Roots[j].Path {
				return detail.Roots[i].Path < detail.Roots[j].Path
			}
			return detail.Roots[i].R2Key < detail.Roots[j].R2Key
		})
		detail.OmitReason = strings.Join(omitReasons, "; ")
	}
	return total
}

// estimateSourceRootSizesUnderHold resolves the roots for one source directory
// and measures each root's included bytes under read publication-use holds.
// Every failure is an omission recorded for the estimate detail, never an
// unowned read or a fabricated zero.
func estimateSourceRootSizesUnderHold(ctx context.Context, localDB *sql.DB, sourceDir string, commands []string, jobIDs []int64) (map[string]int64, []string) {
	omit := func(format string, args ...any) (map[string]int64, []string) {
		reason := fmt.Sprintf(format, args...)
		slog.Warn("source bytes omitted from disk estimate",
			"component", "disk", "source_dir", sourceDir, "reason", reason)
		return nil, []string{reason}
	}
	if localDB == nil {
		return omit("no local database: ownership ledger unreadable, source bytes omitted (%v)", sourceDir)
	}
	holds, err := weftsync.BeginPublicationUseHold(ctx, localDB, weftsync.PublicationUseKindRead, jobIDs, sourceDir)
	if err != nil {
		return omit("ownership refused for %s (%v)", sourceDir, err)
	}
	failed := func(err error) (map[string]int64, []string) {
		return omit("%v for %s", joinEstimateErrors(err, holds.Close()), sourceDir)
	}
	roots, warnings, err := weftsync.ResolveSourceRootsForCommands(sourceDir, commands)
	if err != nil {
		return failed(err)
	}
	var omitReasons []string
	for _, warning := range warnings {
		slog.Warn("derived source root omitted from disk estimate",
			"component", "disk", "source_dir", sourceDir, "warning", warning.Message)
		omitReasons = append(omitReasons, fmt.Sprintf("source root for %s omitted: %s", sourceDir, warning.Message))
	}
	// Each sibling or derived root found by the (owned) discovery is adopted
	// before its own bytes are measured; the base root is already held.
	origins := make([]weftsync.PublicationOrigin, 0, len(roots))
	for _, root := range roots[1:] {
		origin, originErr := weftsync.PublicationOriginForDir(root.LocalPath)
		if originErr != nil {
			return failed(originErr)
		}
		origins = append(origins, origin)
	}
	if err := holds.Adopt(ctx, localDB, origins); err != nil {
		return failed(err)
	}
	sizeByRoot := make(map[string]int64)
	for _, root := range roots {
		size, sizeErr := weftsync.IncludedSourceBytes(root.LocalPath)
		if sizeErr != nil {
			return failed(fmt.Errorf("size source root %s: %w", root.LocalPath, sizeErr))
		}
		if size > sizeByRoot[root.LocalPath] {
			sizeByRoot[root.LocalPath] = size
		}
	}
	if err := holds.Close(); err != nil {
		return omit("release ownership for %s failed (%v); sizes omitted", sourceDir, err)
	}
	return sizeByRoot, omitReasons
}

func appendUniqueJobID(jobIDs []int64, id int64) []int64 {
	for _, existing := range jobIDs {
		if existing == id {
			return jobIDs
		}
	}
	return append(jobIDs, id)
}

func joinEstimateErrors(body, release error) error {
	if release == nil {
		return body
	}
	return errors.Join(body, release)
}

// EstimateGroupDisks fills DiskGB for each group and JobDiskGB for jobs inside
// multi-job groups. Callers get the same anomaly surfacing as EstimateGroupDisk
// while SplitToParallel gets deterministic per-job disk floors.
func EstimateGroupDisks(ctx context.Context, groups []InstanceGroup, localDB *sql.DB, r2Client *r2.Client) ([]InstanceGroup, error) {
	return estimateGroupsDisksWith(ctx, groups, localDB, r2Client, nil)
}

// estimateGroupsDisksWith is EstimateGroupDisks with an optional pass-scoped
// session (see DiskEstimationSession). A nil pass behaves exactly like the
// package-level EstimateGroupDisks, re-reading the database for every group
// and singleton estimate.
func estimateGroupsDisksWith(ctx context.Context, groups []InstanceGroup, localDB *sql.DB, r2Client *r2.Client, pass *DiskEstimationSession) ([]InstanceGroup, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var diskAnomalies []DiskTelemetryAnomaly
	for i := range groups {
		var anomalies []DiskTelemetryAnomaly
		var err error
		groups[i].DiskGB, anomalies, err = estimateGroupDiskWith(ctx, groups[i], localDB, r2Client, pass, nil)
		if err != nil {
			return nil, err
		}
		diskAnomalies = append(diskAnomalies, anomalies...)

		if len(groups[i].Jobs) <= 1 {
			continue
		}
		jobDisk := make(map[int64]int, len(groups[i].Jobs))
		for _, job := range groups[i].Jobs {
			if job == nil {
				continue
			}
			single := cloneInstanceGroupWithJobs(groups[i], []*db.Job{job})
			disk, anomalies, err := estimateGroupDiskWith(ctx, single, localDB, r2Client, pass, nil)
			if err != nil {
				return nil, err
			}
			diskAnomalies = append(diskAnomalies, anomalies...)
			jobDisk[job.ID] = disk
		}
		groups[i].JobDiskGB = jobDisk
	}
	if len(diskAnomalies) > 0 {
		recordDiskTelemetryAnomalies(ctx, localDB, groups, diskAnomalies)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return groups, nil
}

// GroupDiskEstimatorFunc computes the disk a candidate instance group
// requires, in GB. It is the callback shape the planner's candidate-shaping
// helpers (MergeCompatibleGroupsWithDisk, PackSingleGPUJobs,
// CandidateGroupings) accept.
//
// The error return is part of the contract: a failed or unknown estimate is
// reported as an error, never as a confident 0. Consumers refuse the affected
// derived candidate instead of admitting a zero or under-floor disk
// requirement, so an implementation must surface cancellation and failed
// reads as errors rather than as absence of history.
type GroupDiskEstimatorFunc func(InstanceGroup) (int, error)

// GroupDiskEstimator returns the estimator used to re-size planner-derived
// candidate groupings (see MergeCompatibleGroupsWithDisk). It runs
// EstimateGroupDisk against the local DB without R2, keeping candidate
// shaping network-free, and propagates estimation failures (cancellation,
// interrupted reads, malformed matching history) to the caller as an error
// instead of letting them become a zero floor.
//
// Every callback invocation re-reads the database. A caller that estimates
// many groups and derived candidates within one preparation pass should
// prefer NewDiskEstimationSession and DiskEstimationSession.DiskEstimator,
// which share the expensive reads across the whole pass.
func GroupDiskEstimator(ctx context.Context, localDB *sql.DB) GroupDiskEstimatorFunc {
	return func(group InstanceGroup) (int, error) {
		diskGB, _, err := EstimateGroupDisk(ctx, group, localDB, nil)
		if err != nil {
			return 0, err
		}
		return diskGB, nil
	}
}

// diskHistoryResult is estimateGroupDiskFromHistory's outcome: the aggregated
// peak and its empirical requirement when usable, and a named reason when not.
type diskHistoryResult struct {
	peakBytes int64
	gb        int
	anomalies []DiskTelemetryAnomaly
	found     bool
	reason    string
}

// estimateGroupDiskFromHistory sizes the group from the historical
// whole-disk peaks of its commands. A peak covers the rental's shared bytes
// (sharedBytes: image and shared Hugging Face cache) plus one attempt's own
// tree — its source, outputs, private uv cache, and every environment it
// built, including script and ephemeral environments a wrapper created that
// no input estimate can see. Every physical attempt in the group builds that
// tree again, so the largest peak is charged once and each further attempt,
// including an equal-command one, adds its own peak beyond the shared bytes.
// Each signature's history is read once.
func estimateGroupDiskFromHistory(ctx context.Context, group InstanceGroup, localDB *sql.DB, pass *DiskEstimationSession, sharedBytes int64) diskHistoryResult {
	if localDB == nil || len(group.Jobs) == 0 {
		return diskHistoryResult{reason: "no local database or no jobs: history is unusable, not zero"}
	}

	type sigPeak struct {
		bytes int64
		found bool
	}
	peaks := make(map[string]sigPeak)
	var attemptPeaks []int64
	var allAnomalies []DiskTelemetryAnomaly
	allFound := true
	for _, job := range group.Jobs {
		if job == nil {
			return diskHistoryResult{anomalies: allAnomalies, reason: "nil job in group: history unusable"}
		}
		sig, ok := diskHistorySignature(job)
		if !ok {
			// Without a usable signature we can't usefully look up
			// history, but we still want any already-collected
			// anomalies surfaced to the caller.
			return diskHistoryResult{anomalies: allAnomalies, reason: "job command has no normalized history signature"}
		}
		peak, seen := peaks[sig]
		if !seen {
			peakBytes, anomalies, found, err := passHistoryPeak(ctx, localDB, job.Project, job.Command, sig, pass)
			// Always merge anomalies, even when the row is unusable for
			// estimation — bad telemetry is still a thing to surface.
			allAnomalies = append(allAnomalies, anomalies...)
			if err != nil {
				slog.Warn("estimating historical disk failed, falling back to input sizes", "component", "disk", "job_id", job.ID, "error", err)
				return diskHistoryResult{anomalies: allAnomalies, reason: fmt.Sprintf("history read failed (%v)", err)}
			}
			peak = sigPeak{bytes: peakBytes, found: found && peakBytes > 0}
			peaks[sig] = peak
		}
		if !peak.found {
			allFound = false
			continue
		}
		attemptPeaks = append(attemptPeaks, peak.bytes)
	}
	if !allFound || len(attemptPeaks) == 0 {
		return diskHistoryResult{anomalies: allAnomalies, reason: "no matching history for every command signature"}
	}

	peakBytes := historicalAttemptsPeakBytes(attemptPeaks, sharedBytes)
	return diskHistoryResult{
		peakBytes: peakBytes,
		gb:        empiricalRequiredDiskGB(peakBytes),
		anomalies: allAnomalies,
		found:     true,
	}
}

// historicalAttemptsPeakBytes combines per-attempt historical peaks: the
// largest is charged whole, and every other attempt adds the part of its
// peak beyond the bytes all attempts share.
func historicalAttemptsPeakBytes(attemptPeaks []int64, sharedBytes int64) int64 {
	largest := 0
	for i, peak := range attemptPeaks {
		if peak > attemptPeaks[largest] {
			largest = i
		}
	}
	total := attemptPeaks[largest]
	for i, peak := range attemptPeaks {
		if i != largest {
			total += max(0, peak-sharedBytes)
		}
	}
	return total
}

// estimateHistoricalPeakDiskBytes returns the largest disk use recorded by
// earlier runs of the same command. Timeseries samples from inventory-host
// attempts do not count: an inventory host's disk telemetry measures its whole
// shared volume (total − free), not the job's footprint, while a rental's
// filesystem belongs to the job. Raw samples stand in for an attempt that has
// no summary. Phase-timing disk use is written only from rental results.
func estimateHistoricalPeakDiskBytes(ctx context.Context, localDB *sql.DB, project, command, targetSig string) (int64, []DiskTelemetryAnomaly, bool, error) {
	rows, err := localDB.QueryContext(ctx,
		`SELECT j.id,
		        j.command,
		        COALESCE(jpt.disk_used_bytes, 0),
		        COALESCE(ts.peak_used_bytes, 0)
		   FROM jobs j
		   LEFT JOIN job_phase_timings jpt ON jpt.job_id = j.id
		   LEFT JOIN (
		     SELECT job_id,
		            MAX(peak_disk_used_bytes) AS peak_used_bytes
		       FROM job_timeseries_summaries
		      WHERE job_id IN (SELECT id FROM jobs WHERE project = ? AND command = ?)
		        AND COALESCE(attempt_id, 0) NOT IN (SELECT id FROM job_attempts WHERE launch_id IS NULL AND COALESCE(host, '') <> '')
		      GROUP BY job_id
		     UNION ALL
		     SELECT job_id,
		            MAX(
		              CASE
		                WHEN disk_total_bytes > 0 AND disk_free_bytes >= 0 AND disk_total_bytes >= disk_free_bytes
		                THEN disk_total_bytes - disk_free_bytes
		                ELSE 0
		              END
		            ) AS peak_used_bytes
		       FROM job_timeseries
		      WHERE job_id IN (SELECT id FROM jobs WHERE project = ? AND command = ?)
		        AND NOT EXISTS (
		              SELECT 1 FROM job_timeseries_summaries s
		               WHERE s.job_id = job_timeseries.job_id
		                 AND COALESCE(s.attempt_id, 0) = COALESCE(job_timeseries.attempt_id, 0))
		        AND COALESCE(attempt_id, 0) NOT IN (SELECT id FROM job_attempts WHERE launch_id IS NULL AND COALESCE(host, '') <> '')
		      GROUP BY job_id
		   ) ts ON ts.job_id = j.id
		  WHERE j.project = ?
		    AND j.command = ?`,
		project, command, project, command, project, command,
	)
	if err != nil {
		return 0, nil, false, err
	}
	defer rows.Close()

	var peakBytes int64
	var anomalies []DiskTelemetryAnomaly
	for rows.Next() {
		var jobID int64
		var command string
		var diskUsedBytes int64
		var peakUsedBytes int64
		if err := rows.Scan(&jobID, &command, &diskUsedBytes, &peakUsedBytes); err != nil {
			return 0, anomalies, false, err
		}
		sig, ok := commandHistorySignature(project, command)
		if !ok || sig != targetSig {
			continue
		}
		// Reject samples above the plausibility bound rather than feeding
		// them into the estimator. We deliberately do not silently clamp:
		// the source telemetry is almost certainly the product of a bug
		// (statfs Bsize-vs-Frsize on overlay filesystems is the known
		// case), and silent clamping would mask future occurrences. The
		// caller is expected to surface the returned anomalies.
		if diskUsedBytes > DiskTelemetryPlausibilityBytes {
			anomalies = append(anomalies, DiskTelemetryAnomaly{
				JobID:         jobID,
				Project:       project,
				Command:       command,
				Source:        "phase_timings",
				ObservedBytes: diskUsedBytes,
				BoundBytes:    DiskTelemetryPlausibilityBytes,
			})
			diskUsedBytes = 0
		}
		if peakUsedBytes > DiskTelemetryPlausibilityBytes {
			anomalies = append(anomalies, DiskTelemetryAnomaly{
				JobID:         jobID,
				Project:       project,
				Command:       command,
				Source:        "timeseries",
				ObservedBytes: peakUsedBytes,
				BoundBytes:    DiskTelemetryPlausibilityBytes,
			})
			peakUsedBytes = 0
		}
		peakBytes = max(peakBytes, max(diskUsedBytes, peakUsedBytes))
	}
	if err := rows.Err(); err != nil {
		return 0, anomalies, false, err
	}
	return peakBytes, anomalies, peakBytes > 0, nil
}

func diskHistorySignature(job *db.Job) (string, bool) {
	if job == nil {
		return "", false
	}
	return commandHistorySignature(job.Project, job.Command)
}

func commandHistorySignature(project, command string) (string, bool) {
	if strings.TrimSpace(project) == "" {
		return "", false
	}
	_, normalized, _ := db.NormalizeCommand(command)
	normalized = strings.Join(strings.Fields(normalized), " ")
	if normalized == "" {
		return "", false
	}
	return project + "\x00" + normalized, true
}

func empiricalRequiredDiskGB(peakUsedBytes int64) int {
	requiredBytes := int64(float64(peakUsedBytes) * EmpiricalDiskSafetyMultiplier)
	requiredBytes += EmpiricalDiskSafetyGB * 1_000_000_000
	diskGB := int(math.Ceil(float64(requiredBytes) / 1e9))
	if diskGB < DefaultMinDiskGB {
		return DefaultMinDiskGB
	}
	return diskGB
}

// Per-package installed-size estimates used when no uv manifest is available.
// CUDA projects pin significantly larger wheels (torch + nvidia-* runtime).
const (
	fallbackPerPackageCUDABytes    = 80_000_000
	fallbackPerPackageNonCUDABytes = 25_000_000
)

// Per-attempt environment sizes used when a project has no uv lockfile or
// manifest to size its environment from. The fixed CUDA/non-CUDA overhead
// already covers the first attempt's environment and its private uv cache;
// each further physical attempt of the project pays both again
// (attemptUVFootprintBytes).
const (
	attemptEnvCUDAGB                 = 8
	attemptEnvCUDAWithPyTorchImageGB = 3
	attemptEnvNonCUDAGB              = 1
)

// uvCopiesPerAttempt is how many times one attempt holds its environment's
// installed bytes: once as the unpacked archives in its private uv cache and
// once as the independent copy installed from them (UV_LINK_MODE=copy).
const uvCopiesPerAttempt = 2

// attemptUVFootprintBytes is the disk one physical attempt uses for an
// environment of envBytes installed bytes: its private uv cache plus its
// copied environment. No attempt shares either with another attempt.
func attemptUVFootprintBytes(envBytes int64) int64 {
	return envBytes * uvCopiesPerAttempt
}

// estimateGroupEnvironmentBytes sizes the group's Python environments the way
// the rental actually materializes them. Every physical attempt — two
// equal-pin jobs, or a retry beside its prior attempt — runs with its own
// private uv cache and builds its own project environment inside its
// exact-attempt tree as an independent copy (the agent's attempt environment
// guard), so each attempt is charged its own cache and environment
// (attemptUVFootprintBytes), never one shared cache for N attempts. The
// returned detail names, per project directory, which evidence produced the
// bytes (or why none were charged).
func estimateGroupEnvironmentBytes(ctx context.Context, group InstanceGroup, r2Client *r2.Client, collect bool) (int64, []DiskEnvironmentDirEstimate) {
	attemptsByDir := map[string]int64{}
	for _, job := range group.Jobs {
		if job == nil {
			continue
		}
		dir := workdir.ResolveLocal(sourceWorkingDirForJob(job))
		if dir == "" || workdir.IsContainerPath(dir) {
			continue
		}
		attemptsByDir[dir]++
	}
	shortcutEligibleByDir := map[string]bool{}
	for _, job := range group.Jobs {
		if job == nil {
			continue
		}
		dir := workdir.ResolveLocal(sourceWorkingDirForJob(job))
		if dir == "" || workdir.IsContainerPath(dir) {
			continue
		}
		if _, ok := shortcutEligibleByDir[dir]; !ok {
			shortcutEligibleByDir[dir] = true
		}
		if !torchShortcutEligibleForEstimate(job, dataloc.TorchShortcutEvidence{}) {
			shortcutEligibleByDir[dir] = false
		}
	}
	sourceDirs := group.SourceDirs()
	attempts := func(dir string) int64 {
		if n := attemptsByDir[dir]; n > 0 {
			return n
		}
		return 1
	}

	var total int64
	var detail []DiskEnvironmentDirEstimate
	lockfileHashes := estimate.LockfileHash(sourceDirs)
	manifests := map[string]*estimate.UVManifestRef{}
	if len(lockfileHashes) > 0 {
		manifests = estimate.FetchUVManifests(ctx, r2Client, lockfileHashes, "linux-amd64")
	}
	sized := map[string]bool{}
	for dir, manifest := range manifests {
		envBytes := estimate.EstimateUVSyncBytes(map[string]*estimate.UVManifestRef{dir: manifest})
		if envBytes <= 0 {
			// A manifest without a single known package size must not pass
			// as a zero-footprint environment; the lockfile-count fallback
			// below stays conservative instead.
			continue
		}
		source := DiskEnvSourceCachedManifest
		if dataloc.PyprojectHasCUDAPackages(filepath.Join(dir, "pyproject.toml")) && envBytes < attemptEnvCUDAGB*1_000_000_000 {
			// A small manifest can describe an image-reuse environment, not
			// the full locked CUDA install this attempt may require.
			envBytes = attemptEnvCUDAGB * 1_000_000_000
			source = DiskEnvSourceFixedPerAttempt
		}
		sized[dir] = true
		dirBytes := attemptUVFootprintBytes(envBytes) * attempts(dir)
		total += dirBytes
		if collect {
			detail = append(detail, DiskEnvironmentDirEstimate{
				Dir: dir, Attempts: attempts(dir), Source: source,
				EnvBytes: envBytes, Bytes: dirBytes,
			})
		}
	}
	for _, dir := range sourceDirs {
		if sized[dir] {
			continue
		}
		cuda := dataloc.PyprojectHasCUDAPackages(filepath.Join(dir, "pyproject.toml"))
		if _, locked := lockfileHashes[dir]; locked {
			// Without this fallback, a missing or empty manifest collapses
			// the estimate to overhead-only and undersizes the rental.
			if count := estimate.CountLockfilePackages(filepath.Join(dir, "uv.lock")); count > 0 {
				perPkg := int64(fallbackPerPackageNonCUDABytes)
				if cuda {
					perPkg = fallbackPerPackageCUDABytes
				}
				envBytes := int64(count) * perPkg
				source := DiskEnvSourceLockfileCount
				if cuda && envBytes < attemptEnvCUDAGB*1_000_000_000 {
					envBytes = attemptEnvCUDAGB * 1_000_000_000
					source = DiskEnvSourceFixedPerAttempt
				}
				dirBytes := attemptUVFootprintBytes(envBytes) * attempts(dir)
				total += dirBytes
				if collect {
					detail = append(detail, DiskEnvironmentDirEstimate{
						Dir: dir, Attempts: attempts(dir), Source: source,
						EnvBytes: envBytes, Packages: count, Bytes: dirBytes,
					})
				}
				continue
			}
		}
		// Unsized project: the fixed overhead covers the first attempt's
		// environment and cache.
		hasPyproject := fileExistsForDisk(filepath.Join(dir, "pyproject.toml"))
		if extra := attempts(dir) - 1; extra > 0 && hasPyproject {
			gb := int64(attemptEnvNonCUDAGB)
			if cuda {
				gb = attemptEnvCUDAGB
				if isPyTorchImage(group.Image) && shortcutEligibleByDir[dir] {
					gb = attemptEnvCUDAWithPyTorchImageGB
				}
			}
			dirBytes := extra * attemptUVFootprintBytes(gb*1_000_000_000)
			total += dirBytes
			if collect {
				detail = append(detail, DiskEnvironmentDirEstimate{
					Dir: dir, Attempts: attempts(dir), Source: DiskEnvSourceFixedPerAttempt,
					EnvBytes: gb * 1_000_000_000, ExtraAttempts: extra, Bytes: dirBytes,
				})
			}
			continue
		}
		if collect && hasPyproject {
			detail = append(detail, DiskEnvironmentDirEstimate{
				Dir:      dir,
				Attempts: attempts(dir),
				Source:   DiskEnvSourceCoveredByOverhead,
			})
		}
	}
	if collect {
		sort.Slice(detail, func(i, j int) bool { return detail[i].Dir < detail[j].Dir })
	}
	return total, detail
}

func fileExistsForDisk(path string) bool {
	info, err := os.Stat(path)
	return err == nil && !info.IsDir()
}

// estimateGroupNeedsBytes uses the shared publication-size estimator so
// placement and rental disk sizing agree about the bytes a need will stage.
func estimateGroupNeedsBytes(ctx context.Context, group InstanceGroup, localDB *sql.DB, r2Client *r2.Client, collect bool) (int64, string) {
	var needs []string
	for _, job := range group.Jobs {
		if job != nil {
			needs = append(needs, job.Needs...)
		}
	}
	total, reason := needsizing.Estimate(ctx, localDB, r2Client, needs)
	if !collect {
		return total, ""
	}
	return total, reason
}

// lookupObservedInputs queries the DB for observed_inputs from prior runs of
// jobs with matching command signatures. This creates a feedback loop: if a
// previous run failed with disk-full and undeclared HF models were detected,
// future runs of the same command automatically account for those models.
//
// Each project is read at most once per call (several signatures commonly
// share one project), and with a non-nil pass at most once per session. The
// signature filtering stays after the read on purpose: signatures normalize
// commands in Go (db.NormalizeCommand), so narrowing the SQL itself would
// change which rows count as a match. Invalid JSON is retained by signature
// and fails only an estimate that selects that history; a failed project read
// is not cached as a confirmed empty union.
func lookupObservedInputs(ctx context.Context, group InstanceGroup, localDB *sql.DB, pass *DiskEstimationSession) ([]string, error) {
	if localDB == nil {
		return nil, nil
	}
	seen := make(map[string]bool)
	var result []string
	// Collect unique command signatures to query
	sigProject := make(map[string]string) // sig -> project
	for _, job := range group.Jobs {
		sig, ok := diskHistorySignature(job)
		if !ok {
			continue
		}
		sigProject[sig] = job.Project
	}
	// Group signatures by project. Projects are visited in sorted order and
	// signatures within a project in sorted order so the merged input order
	// is deterministic; membership was already order-independent because
	// inputs are deduplicated by value below.
	sigsByProject := make(map[string][]string)
	for sig, project := range sigProject {
		sigsByProject[project] = append(sigsByProject[project], sig)
	}
	projects := make([]string, 0, len(sigsByProject))
	for project := range sigsByProject {
		projects = append(projects, project)
	}
	sort.Strings(projects)
	for _, project := range projects {
		if err := ctx.Err(); err != nil {
			// Checked before each project read; the caller's cancellation
			// checks around the estimate surface it instead of letting a
			// partial input union pass as a confident estimate.
			return result, nil
		}
		sigs := sigsByProject[project]
		sort.Strings(sigs)
		parsed, ok := passProjectObservedInputs(ctx, localDB, project, pass)
		if !ok {
			continue
		}
		for _, sig := range sigs {
			history := parsed[sig]
			if history.err != nil {
				return nil, history.err
			}
			for _, obs := range history.inputs {
				for _, input := range obs {
					if !seen[input] {
						seen[input] = true
						result = append(result, input)
					}
				}
			}
		}
	}
	return result, nil
}

// queryProjectObservedInputs reads every project row once. JSON data errors
// are retained under their command signature, while SQL read failures make
// the whole snapshot incomplete.
func queryProjectObservedInputs(ctx context.Context, localDB *sql.DB, project string) (map[string]observedInputHistory, error) {
	rows, err := localDB.QueryContext(ctx,
		`SELECT command, observed_inputs FROM job_status WHERE project = ? AND observed_inputs IS NOT NULL AND observed_inputs != ''`,
		project,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	parsed := make(map[string]observedInputHistory)
	for rows.Next() {
		var command, obsJSON string
		if err := rows.Scan(&command, &obsJSON); err != nil {
			return nil, fmt.Errorf("read observed inputs for project %q: %w", project, err)
		}
		rowSig, ok := commandHistorySignature(project, command)
		if !ok {
			continue
		}
		var obs []string
		if err := json.Unmarshal([]byte(obsJSON), &obs); err != nil {
			parsed[rowSig] = observedInputHistory{err: fmt.Errorf("parse observed inputs for project %q: %w", project, err)}
			continue
		}
		history := parsed[rowSig]
		history.inputs = append(history.inputs, obs)
		parsed[rowSig] = history
	}
	return parsed, rows.Err()
}

func mergeStringSlices(a, b []string) []string {
	if len(b) == 0 {
		return a
	}
	seen := make(map[string]bool, len(a))
	for _, s := range a {
		seen[s] = true
	}
	merged := append([]string(nil), a...)
	for _, s := range b {
		if !seen[s] {
			merged = append(merged, s)
		}
	}
	return merged
}

// hasCUDAPackages checks whether any pyproject.toml in the given directories
// references large CUDA packages (torch, nvidia-*, jax, tensorflow).
func hasCUDAPackages(dirs []string) bool {
	for _, dir := range dirs {
		if dataloc.PyprojectHasCUDAPackages(filepath.Join(dir, "pyproject.toml")) {
			return true
		}
	}
	return false
}
