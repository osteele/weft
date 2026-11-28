package campaign

import (
	"context"
	"database/sql"
	"fmt"
	"sort"
	"time"

	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/workdir"
)

// DiskEstimateSchemaVersion versions the DiskEstimate JSON shape consumed by
// `weft job disk-estimate --json`. Bump it whenever a field changes meaning.
const DiskEstimateSchemaVersion = "weft.disk-estimate/v1"

// DiskEstimateUnits names the sizing unit. Existing weft sizing uses decimal
// 1e9-byte GB; the breakdown reports the same unit the estimator computes in —
// nothing here relabels it GiB or changes the numeric filters.
const DiskEstimateUnits = "GB (decimal, 1e9 bytes)"

// Binding labels: which term of the precedence stack determined RequiredGB.
// Every input can only raise the estimate; the explicit ceiling is the one
// input that can lower it, applied last (campaign-lifecycle.allium
// FreshRentalDiskEstimate).
const (
	DiskBindingInput         = "input_estimate"
	DiskBindingHistory       = "history_peak"
	DiskBindingMinDefault    = "default_minimum"
	DiskBindingExplicitFloor = "explicit_floor"
	DiskBindingExplicitCap   = "explicit_ceiling"
)

// Scope kinds. "job" is a current single-job computation run at inspection
// time; a previously recorded grouped/provider query is a different artifact
// and is surfaced by the CLI as recorded evidence, never re-derived here.
const (
	DiskScopeJob   = "job"
	DiskScopeGroup = "group"
)

// HF input component states.
const (
	DiskHFStateNone       = "no_asset_inputs"
	DiskHFStateResolved   = "resolved"
	DiskHFStateFallback   = "resolved_with_fallback"
	DiskHFStateIncomplete = "incomplete_no_fallback"
)

// Environment sizing sources: which evidence produced one project directory's
// bytes (or why none did).
const (
	DiskEnvSourceCachedManifest    = "cached_uv_manifest"
	DiskEnvSourceLockfileCount     = "lockfile_package_count"
	DiskEnvSourceFixedPerAttempt   = "fixed_per_attempt"
	DiskEnvSourceCoveredByOverhead = "covered_by_fixed_overhead"
)

// Image / CUDA overhead selection states.
const (
	DiskImageStateDefault = "default_image_in_base"
	DiskImageStatePyTorch = "pytorch_image"
	DiskImageStateOther   = "non_default_image"

	DiskCUDAStateFull              = "full_setup"
	DiskCUDAStateReducedPyTorch    = "reduced_pytorch_image"
	DiskCUDAStateUnverifiedPyTorch = "unverified_pytorch_image"
	DiskCUDAStateNonCUDA           = "non_cuda"
)

// DiskEstimate records the components and binding requirement from the shared
// placement calculation. The diagnostic command requests this collector;
// ordinary placement uses the scalar result without allocating a report.
type DiskEstimate struct {
	Schema      string                  `json:"schema"`
	Scope       DiskEstimateScope       `json:"scope"`
	Image       string                  `json:"image,omitempty"`
	ComputedAt  time.Time               `json:"computed_at"`
	Units       string                  `json:"units"`
	HF          DiskHFEstimate          `json:"hf"`
	Environment DiskEnvironmentEstimate `json:"environment"`
	Source      DiskSourceEstimate      `json:"source"`
	Payloads    DiskBytesEstimate       `json:"payloads"`
	Needs       DiskBytesEstimate       `json:"needs"`
	Overhead    DiskOverheadEstimate    `json:"overhead"`
	// HeavyCommandDeps lists the heavy frameworks declared on the command
	// (PEP-723 / uv --with) with their per-attempt headroom, aggregated by
	// dependency across the group's jobs. Sum(GB) equals the term
	// commandDepHeadroomGB contributes to InputTotalGB.
	HeavyCommandDeps []DiskHeavyDepEstimate `json:"heavy_command_deps,omitempty"`
	RuntimeDiskGB    int                    `json:"runtime_disk_gb,omitempty"`
	// InputTotalGB is the flat sum of the components above. It is a starting
	// point, not the answer: history can raise it and the default minimum,
	// the explicit floor and the explicit ceiling then apply in that order —
	// see Binding.
	InputTotalGB int                    `json:"input_total_gb"`
	History      *DiskHistoryEstimate   `json:"history"`
	MinGB        int                    `json:"min_gb"`
	FloorGB      int                    `json:"floor_gb,omitempty"` // explicit floor; 0 = none declared
	CapGB        int                    `json:"cap_gb,omitempty"`   // explicit ceiling; 0 = none declared
	Binding      string                 `json:"binding"`
	RequiredGB   int                    `json:"required_gb"`
	Anomalies    []DiskTelemetryAnomaly `json:"anomalies,omitempty"`
	// Notes name fallback/unknown/error states in prose. Missing evidence is
	// never presented as a measured zero or as proof of no footprint.
	Notes []string `json:"notes,omitempty"`
}

// DiskEstimateScope says what the estimate was computed for. JobIDs are
// formatted (wj...) IDs; LaunchID is the job's recorded rental, when present.
type DiskEstimateScope struct {
	Kind     string   `json:"kind"` // DiskScopeJob or DiskScopeGroup
	JobIDs   []string `json:"job_ids,omitempty"`
	Project  string   `json:"project,omitempty"`
	Command  string   `json:"command,omitempty"`   // job kind: the job's raw command
	LaunchID string   `json:"launch_id,omitempty"` // recorded rental, when the job has one
}

// DiskBytesEstimate is one byte-sized component: the raw bytes, the whole-GB
// contribution the input sum uses (ceil over 1e9), and an explicit state when
// the component could not be measured. Omitted=true means the bytes shown are
// a lower bound, not a measurement.
type DiskBytesEstimate struct {
	Bytes      int64  `json:"bytes"`
	GB         int    `json:"gb"`
	Omitted    bool   `json:"omitted,omitempty"`
	OmitReason string `json:"omit_reason,omitempty"`
}

// DiskHFEstimate reports the input component: resolved raw bytes, the
// conservative per-ref fallback for refs that did not resolve, and the cache
// multiplier. The multiplier is applied once to the combined raw sum and the
// result ceiled, so GB is the exact term the input total uses.
type DiskHFEstimate struct {
	Refs                    []string `json:"refs,omitempty"`
	ResolvedBytes           int64    `json:"resolved_bytes,omitempty"`
	UnresolvedRefs          []string `json:"unresolved_refs,omitempty"`
	UnresolvedFallbackBytes int64    `json:"unresolved_fallback_bytes,omitempty"`
	CacheMultiplier         float64  `json:"cache_multiplier"`
	RawBytes                int64    `json:"raw_bytes"`
	GB                      int      `json:"gb"`
	State                   string   `json:"state"`
}

// DiskEnvironmentEstimate sizes every physical attempt's private uv cache plus
// its copied environment (UV_LINK_MODE=copy). Per-directory entries name the
// evidence used; fallbacks keep the estimate conservative when no cached
// manifest proves a smaller footprint.
type DiskEnvironmentEstimate struct {
	Dirs             []DiskEnvironmentDirEstimate `json:"dirs,omitempty"`
	Bytes            int64                        `json:"bytes"`
	GB               int                          `json:"gb"`
	CopiesPerAttempt int                          `json:"copies_per_attempt,omitempty"`
}

type DiskEnvironmentDirEstimate struct {
	Dir           string `json:"dir"`
	Attempts      int64  `json:"attempts"`
	Source        string `json:"source"`
	EnvBytes      int64  `json:"env_bytes,omitempty"` // one environment's installed bytes
	Packages      int    `json:"packages,omitempty"`  // lockfile [[package]] count (fallback)
	ExtraAttempts int64  `json:"extra_attempts,omitempty"`
	Bytes         int64  `json:"bytes"` // charged for this dir: footprint × attempts
}

// DiskSourceEstimate sizes the source roots the launch extracts: one tree per
// physical attempt plus one shared immutable cache copy per distinct key.
// Bytes are the roots' full included (uncompressed) size — a tarball's
// compressed size understates the mutable tree.
type DiskSourceEstimate struct {
	Bytes      int64                    `json:"bytes"`
	GB         int                      `json:"gb"`
	Roots      []DiskSourceRootEstimate `json:"roots,omitempty"`
	OmitReason string                   `json:"omit_reason,omitempty"`
}

type DiskSourceRootEstimate struct {
	Path  string `json:"path,omitempty"`
	R2Key string `json:"r2_key,omitempty"`
	Bytes int64  `json:"bytes"`
}

// DiskOverheadEstimate is the fixed floor: base image + workspace, extra image
// size when a non-default image is selected, and the Python/CUDA setup budget
// chosen from the project dependencies and image family. Back-derived from the
// single overhead term the input total uses, so the pieces cannot drift.
type DiskOverheadEstimate struct {
	BaseGB       int    `json:"base_gb"`
	ImageGB      int    `json:"image_gb,omitempty"`
	ImageState   string `json:"image_state"`
	CUDAState    string `json:"cuda_state"`
	CUDADetected bool   `json:"cuda_detected"`
	CUDAGB       int    `json:"cuda_gb"`
	GB           int    `json:"gb"`
}

// DiskHeavyDepEstimate is one heavy framework's aggregated per-attempt
// headroom across the group's jobs.
type DiskHeavyDepEstimate struct {
	Dep string `json:"dep"`
	GB  int    `json:"gb"`
}

// DiskHistoryEstimate is the empirical whole-disk peak term: the aggregated
// historical peaks of the group's command signatures, inflated by the
// empirical safety stack. Found=false names why there is no usable history;
// the estimate then stays on the input sum — missing history is named, not
// treated as zero and not treated as a small footprint.
type DiskHistoryEstimate struct {
	Found           bool    `json:"found"`
	PeakBytes       int64   `json:"peak_bytes,omitempty"`   // aggregated attempts peak
	SharedBytes     int64   `json:"shared_bytes,omitempty"` // image + shared HF cache
	Multiplier      float64 `json:"multiplier,omitempty"`
	AdditiveGB      int     `json:"additive_gb,omitempty"`
	GB              int     `json:"gb,omitempty"` // EmpiricalDiskSafetyMultiplier/GB result
	Applied         bool    `json:"applied,omitempty"`
	NotUsableReason string  `json:"not_usable_reason,omitempty"`
}

// EstimateJobDiskBreakdown computes the disk estimate placement would derive
// for a singleton group holding only this job, with the full component
// breakdown. It runs the shared estimator — the same code path as fresh-launch
// sizing — so the reported total is a real current computation, not a replay
// of recorded values. It may consult the local database, Hugging Face metadata
// for this job's own inputs, and R2 for needs/manifest sizing; ctx bounds all
// of it. A grouped placement can size the same job differently (merged input
// unions, an image auto-upgraded for the target GPU class); recorded grouped
// or provider queries are different artifacts and are surfaced by the CLI as
// recorded evidence, never re-derived here.
func EstimateJobDiskBreakdown(ctx context.Context, job *db.Job, localDB *sql.DB, r2Client *r2.Client) (*DiskEstimate, error) {
	if job == nil {
		return nil, fmt.Errorf("nil job")
	}
	localDir := workdir.ResolveLocal(job.EffectiveWorkingDir())
	group := InstanceGroup{
		Jobs:  []*db.Job{job},
		Image: ResolveJobImage(localDir, job.Command),
	}
	estimate := &DiskEstimate{}
	_, _, err := estimateGroupDiskWith(ctx, group, localDB, r2Client, nil, estimate)
	if err != nil {
		return nil, err
	}
	estimate.Scope.Kind = DiskScopeJob
	estimate.Scope.Project = job.Project
	estimate.Scope.Command = job.Command
	if job.LaunchID != nil && *job.LaunchID > 0 {
		estimate.Scope.LaunchID = ids.FormatInstanceID(*job.LaunchID)
	}
	estimate.Notes = append(estimate.Notes,
		"single-job computation: the image is the project/script-resolved image (campaign.ResolveJobImage, the resolver placement uses before GPU-constraint upgrades); a grouped candidate can merge inputs or upgrade the image variant, so its estimate may differ")
	return estimate, nil
}

// formatGroupJobIDs renders the group's job IDs for the breakdown scope.
func formatGroupJobIDs(group InstanceGroup) []string {
	ids64 := groupJobIDs(group)
	out := make([]string, 0, len(ids64))
	for _, id := range ids64 {
		out = append(out, ids.FormatJobID(id))
	}
	return out
}

// diskHFBreakdown classifies the input-resolution outcome and names it. The
// GB term is the exact ceil the input total uses, applied once to the
// combined raw sum.
func diskHFBreakdown(allInputs []string, resolvedBytes int64, unresolved []string, unresolvedFallbackBytes int64, gb int, resolveErr bool) (DiskHFEstimate, string) {
	hasSizedRefs := false
	var unsupported []string
	for _, input := range allInputs {
		asset, ok := dataloc.ParseAssetRef(input)
		if !ok {
			continue
		}
		switch asset.Kind {
		case dataloc.AssetHFFile, dataloc.AssetHFModel, dataloc.AssetNamed, dataloc.AssetCheckpoint, dataloc.AssetCorpus:
			hasSizedRefs = true
		default:
			unsupported = append(unsupported, input)
		}
	}
	state := DiskHFStateNone
	switch {
	case len(unresolved) > 0:
		state = DiskHFStateFallback
	case resolveErr || len(unsupported) > 0:
		// Failed or unsupported refs do not establish a measured size.
		state = DiskHFStateIncomplete
	case !hasSizedRefs:
		state = DiskHFStateNone
	default:
		state = DiskHFStateResolved
	}
	detail := DiskHFEstimate{
		Refs:                    allInputs,
		ResolvedBytes:           resolvedBytes,
		UnresolvedRefs:          unresolved,
		UnresolvedFallbackBytes: unresolvedFallbackBytes,
		CacheMultiplier:         HFCacheMultiplier,
		RawBytes:                resolvedBytes + unresolvedFallbackBytes,
		GB:                      gb,
		State:                   state,
	}
	note := ""
	if len(unsupported) > 0 {
		note = fmt.Sprintf("input refs %q are not sized by this estimator; their contribution is omitted", unsupported)
	}
	return detail, note
}

func diskOverheadBreakdown(image string, overheadGB int, shortcutEligible bool) DiskOverheadEstimate {
	imageGB := imageOverheadGB(image)
	detail := DiskOverheadEstimate{
		BaseGB:  BaseOverheadGB,
		ImageGB: imageGB,
		GB:      overheadGB,
	}
	switch {
	case image == "":
		detail.ImageState = DiskImageStateDefault
	case isPyTorchImage(image):
		detail.ImageState = DiskImageStatePyTorch
	default:
		detail.ImageState = DiskImageStateOther
	}
	cudaGB := overheadGB - BaseOverheadGB - imageGB
	detail.CUDAGB = cudaGB
	detail.CUDADetected = cudaGB == CUDAOverheadGB || (isPyTorchImage(image) && cudaGB == CUDAOverheadWithPyTorchImageGB)
	switch {
	case cudaGB == CUDAOverheadGB:
		detail.CUDAState = DiskCUDAStateFull
	case isPyTorchImage(image) && cudaGB == CUDAOverheadWithPyTorchImageGB:
		if shortcutEligible {
			detail.CUDAState = DiskCUDAStateReducedPyTorch
		} else {
			detail.CUDAState = DiskCUDAStateUnverifiedPyTorch
		}
	default:
		detail.CUDAState = DiskCUDAStateNonCUDA
	}
	return detail
}

// commandDepHeadroomDetail exposes the per-attempt heavy-dependency headroom
// that commandDepHeadroomGB sums, aggregated by dependency across the group's
// jobs. It reads the same per-job dependency sets and the same per-attempt
// table as the summed term.
func commandDepHeadroomDetail(group InstanceGroup) []DiskHeavyDepEstimate {
	var out []DiskHeavyDepEstimate
	index := make(map[string]int)
	for _, job := range group.Jobs {
		if job == nil {
			continue
		}
		for dep := range collectCommandHeavyDeps(job) {
			gb, ok := heavyDepAttemptGB[dep]
			if !ok {
				continue
			}
			if i, seen := index[dep]; seen {
				out[i].GB += gb
				continue
			}
			index[dep] = len(out)
			out = append(out, DiskHeavyDepEstimate{Dep: dep, GB: gb})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Dep < out[j].Dep })
	return out
}

func diskHistoryBreakdown(history diskHistoryResult, sharedBytes, inputDiskGB int64) *DiskHistoryEstimate {
	detail := &DiskHistoryEstimate{
		Found:       history.found,
		PeakBytes:   history.peakBytes,
		SharedBytes: sharedBytes,
		Multiplier:  EmpiricalDiskSafetyMultiplier,
		AdditiveGB:  EmpiricalDiskSafetyGB,
		GB:          history.gb,
		Applied:     history.found && int64(history.gb) > inputDiskGB,
	}
	if !history.found {
		detail.NotUsableReason = history.reason
	}
	return detail
}
