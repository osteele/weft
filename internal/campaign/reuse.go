package campaign

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/osteele/weft/internal/cloud"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/controlplane"
	"github.com/osteele/weft/internal/dataloc"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/estimate"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/ops"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/queueblock"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/runner"
	weftsync "github.com/osteele/weft/internal/sync"
	"github.com/osteele/weft/internal/vastai"
	"github.com/osteele/weft/internal/workdir"
)

var (
	sendGraceJobPayload              = controlplane.SendGraceJobPayload
	sendGraceJobPayloadNoAck         = controlplane.SendGraceJobPayloadNoAck
	sendGraceCancelAttempts          = controlplane.SendGraceCancelAttempts
	uploadSourceToR2                 = weftsync.UploadCloudSourceRootsToR2ForInputs
	uploadSourceRootsToR2            = uploadSourceRootsForReuse
	submitJobsToInstanceForReusePass = SubmitJobsToInstance
)

// uploadSourceRootsForReuse uploads the live source a reuse-pass job will run
// from. Root discovery reads pyproject.toml and PEP 723 script bytes, so the
// base whole-root read hold is acquired from metadata-only canonical identity
// before the first original read and released before the upload's own capture
// holds are taken for the same tree; the upload entrypoints then own every
// byte they hash, and a held matching fence refuses the upload (and with it
// the reuse).
func uploadSourceRootsForReuse(ctx context.Context, database *sql.DB, client *r2.Client, localDir string, inputs []string, commands []string, jobID int64) (weftsync.SourceUploadResult, error) {
	jobIDs := []int64{jobID}
	var derived []dataloc.UVPathSource
	var hasSiblings bool
	if err := weftsync.UnderSourceDiscoveryHold(ctx, database, jobIDs, localDir, func() error {
		var err error
		if derived, err = dataloc.ScanUVPathSources(localDir, commands); err != nil {
			return err
		}
		hasSiblings = len(config.ProjectSiblingRoots(localDir)) > 0
		return nil
	}); err != nil {
		return weftsync.SourceUploadResult{}, err
	}
	if hasSiblings || len(derived) > 0 {
		return weftsync.UploadSourceRootsToR2WithProgressForInputsAndCommands(ctx, database, jobIDs, client, localDir, inputs, commands, nil)
	}
	return uploadSourceToR2(ctx, database, jobIDs, client, localDir, inputs)
}

func sourceUploadForReuse(ctx context.Context, database *sql.DB, client *r2.Client, job *db.Job, localDir string) (weftsync.SourceUploadResult, bool, error) {
	manifest, pinned, err := pinnedSourceManifest(job)
	if err != nil {
		return weftsync.SourceUploadResult{}, pinned, err
	}
	if pinned {
		return weftsync.SourceUploadResult{Manifest: manifest}, true, nil
	}
	result, err := uploadSourceRootsToR2(ctx, database, client, localDir, job.Inputs, []string{job.Command}, job.ID)
	return result, false, err
}

// MinGraceRemaining is the minimum grace period remaining to consider an
// instance for reuse. Instances with less time are auto-extended.
const MinGraceRemaining = 5 * time.Minute

// InstanceCapacity describes a reusable cloud instance and its available resources.
type InstanceCapacity struct {
	Instance                *db.Launch
	DiskFreeGB              int
	ProvisionedInputs       []string
	RunningJobCount         int
	GraceRemaining          time.Duration  // 0 if status=running
	GPUAdmissionBlockedJobs map[int64]bool // job-scoped positive machine evidence
	// DistinctGroupHolders maps each distinct group holding this rental's
	// physical machine to its holder jobs (db.DistinctGroupHoldersOnMachine).
	// DistinctGroupHoldersKnown is false when the ledger was not read or the
	// rental reports no machine; grouped jobs then fail closed.
	DistinctGroupHolders      map[string][]int64
	DistinctGroupHoldersKnown bool
}

// ReuseAssignment pairs a job with the instance it should be submitted to.
type ReuseAssignment struct {
	Job      *db.Job
	Instance InstanceCapacity
}

func instanceAcceptsReuse(inst *db.Launch) (bool, string) {
	if inst == nil {
		return false, "instance not found"
	}
	if inst.Status != db.LaunchStatusGrace && inst.Status != db.LaunchStatusRunning {
		return false, fmt.Sprintf("instance %s is not reusable (status=%s)", ids.FormatInstanceID(inst.ID), inst.Status)
	}
	if inst.HasActiveTerminationIntent() {
		return false, fmt.Sprintf("instance %s is self-destructing", ids.FormatInstanceID(inst.ID))
	}
	if inst.Cordoned {
		msg := fmt.Sprintf("instance %s is cordoned", ids.FormatInstanceID(inst.ID))
		if inst.CordonReason != "" {
			msg += " (" + inst.CordonReason + ")"
		}
		return false, msg
	}
	if inst.MaxSpendCents > 0 {
		if inst.CostPerHourCents <= 0 || inst.LaunchedAt == nil || *inst.LaunchedAt <= 0 {
			return false, "instance spend meter unknown"
		}
		if _, spent := launchElapsedAndSpendCents(inst, time.Now()); spent >= inst.MaxSpendCents {
			return false, "independent instance spend ceiling exhausted"
		}
	}
	if inst.MaxTimeSeconds > 0 {
		anchor := int64(0)
		if inst.ProviderRunningAt != nil && *inst.ProviderRunningAt > 0 {
			anchor = *inst.ProviderRunningAt
		} else if inst.LaunchedAt != nil && *inst.LaunchedAt > 0 {
			anchor = *inst.LaunchedAt
		}
		if anchor <= 0 || time.Unix(anchor, 0).Add(time.Duration(inst.MaxTimeSeconds)*time.Second).Sub(time.Now()) <= 0 {
			return false, fmt.Sprintf("instance %s has no verifiable remaining time ceiling", ids.FormatInstanceID(inst.ID))
		}
	}
	return true, ""
}

func instanceAcceptsReuseWithLiveState(inst *db.Launch, live *db.LaunchLiveState, now time.Time) (bool, string) {
	if ok, reason := instanceAcceptsReuse(inst); !ok {
		return false, reason
	}
	if live == nil || live.HeartbeatTS <= 0 {
		return false, fmt.Sprintf("instance %s has no cached heartbeat confirming its agent protocol", ids.FormatInstanceID(inst.ID))
	}
	age := now.Sub(time.Unix(live.HeartbeatTS, 0))
	threshold := effectiveHeartbeatStaleThreshold(inst.AgentReadyAtUnix, now)
	if age > threshold {
		return false, fmt.Sprintf("instance %s heartbeat is stale (%s old)", ids.FormatInstanceID(inst.ID), age.Truncate(time.Second))
	}
	requiredProtocol := controlplane.AgentProtocolVersion
	if live.AgentProtocol <= 0 {
		return false, fmt.Sprintf("instance %s agent protocol version is unknown (required=%d)", ids.FormatInstanceID(inst.ID), requiredProtocol)
	}
	if live.AgentProtocol < requiredProtocol {
		return false, fmt.Sprintf("instance %s agent protocol version %d is older than required version %d", ids.FormatInstanceID(inst.ID), live.AgentProtocol, requiredProtocol)
	}
	return true, ""
}

// NewInstanceCapacity builds an InstanceCapacity for a single launch.
// Returns (cap, true) if the instance is reusable, or (zero, false) if it
// should be skipped (wrong status, self-destructing, expired grace).
func NewInstanceCapacity(inst *db.Launch, runningJobCount int) (InstanceCapacity, bool) {
	if ok, _ := instanceAcceptsReuse(inst); !ok {
		return InstanceCapacity{}, false
	}

	cap := InstanceCapacity{
		Instance:          inst,
		ProvisionedInputs: inst.ProvisionedInputs,
		RunningJobCount:   runningJobCount,
		DiskFreeGB:        estimateDiskFree(inst),
	}

	if inst.Status == db.LaunchStatusGrace && inst.GraceDeadline != nil {
		cap.GraceRemaining = time.Until(time.Unix(*inst.GraceDeadline, 0))
		if cap.GraceRemaining <= 0 {
			return InstanceCapacity{}, false
		}
	}

	return cap, true
}

func newInstanceCapacityFromDB(ctx context.Context, database *sql.DB, inst *db.Launch, runningJobCount int) (InstanceCapacity, bool, error) {
	cap, ok := NewInstanceCapacity(inst, runningJobCount)
	if !ok {
		return InstanceCapacity{}, false, nil
	}
	retiring, err := db.LaunchHasReuseBlockingFailure(database, inst.ID)
	if err != nil {
		return InstanceCapacity{}, false, err
	}
	if retiring {
		return InstanceCapacity{}, false, nil
	}
	cap.GPUAdmissionBlockedJobs, err = db.GPUAdmissionBlockedJobs(database, inst.Provider, inst.MachineID)
	if err != nil {
		return InstanceCapacity{}, false, err
	}
	cap.DistinctGroupHolders, cap.DistinctGroupHoldersKnown, err = distinctGroupReuseHolders(ctx, database, inst)
	if err != nil {
		return InstanceCapacity{}, false, err
	}
	free, err := estimateReusableDiskFree(database, inst)
	if err != nil {
		return InstanceCapacity{}, false, err
	}
	cap.DiskFreeGB = free
	return cap, true, nil
}

// FindReusableInstances returns non-terminal cloud instances that could accept new jobs.
// Returns instances with status "grace" or "running".
func FindReusableInstances(ctx context.Context, database *sql.DB) ([]InstanceCapacity, error) {
	instances, err := db.ListRunningLaunches(database)
	if err != nil {
		return nil, err
	}

	launchIDs := make([]int64, 0, len(instances))
	for _, inst := range instances {
		if inst != nil && inst.ID > 0 {
			launchIDs = append(launchIDs, inst.ID)
		}
	}
	if len(launchIDs) == 0 {
		return nil, nil
	}
	jobCounts, err := db.GetActiveLaunchJobCounts(ctx, database, launchIDs)
	if err != nil {
		return nil, err
	}
	liveStates, err := db.GetLaunchLiveStates(database, launchIDs)
	if err != nil {
		return nil, err
	}
	diskFailedLaunches, err := launchDiskFailureSet(database, launchIDs)
	if err != nil {
		return nil, err
	}
	now := time.Now()

	var result []InstanceCapacity
	for _, inst := range instances {
		if diskFailedLaunches[inst.ID] {
			continue
		}
		if ok, _ := instanceAcceptsReuseWithLiveState(inst, liveStates[inst.ID], now); !ok {
			continue
		}
		cap, ok, err := newInstanceCapacityFromDB(ctx, database, inst, jobCounts[inst.ID])
		if err != nil {
			return nil, err
		}
		if ok {
			result = append(result, cap)
		}
	}

	return result, nil
}

func launchDiskFailureSet(database *sql.DB, launchIDs []int64) (map[int64]bool, error) {
	result := make(map[int64]bool)
	for _, launchID := range launchIDs {
		var count int
		err := database.QueryRow(
			`SELECT COUNT(*)
			   FROM job_attempts
			  WHERE launch_id = ?
			    AND (
			      failure_reason = 'disk_full'
			      OR lower(COALESCE(failure_reason, '')) LIKE '%edquot%'
			      OR lower(COALESCE(error_message, '')) LIKE '%edquot%'
			      OR lower(COALESCE(error_message, '')) LIKE '%os error 122%'
			      OR lower(COALESCE(error_message, '')) LIKE '%filesystem quota%'
			      OR lower(COALESCE(error_message, '')) LIKE '%quota exceeded%'
			    )`,
			launchID,
		).Scan(&count)
		if err != nil {
			return nil, err
		}
		result[launchID] = count > 0
	}
	return result, nil
}

// estimateDiskFree estimates the free disk space on an instance.
func estimateDiskFree(inst *db.Launch) int {
	if inst.DiskGB == 0 {
		return 0 // unknown disk size, can't estimate
	}

	overhead := BaseOverheadGB + CUDAOverheadGB // conservative: assume CUDA
	usedByInputs := estimateInputsDisk(inst.ProvisionedInputs)

	free := inst.DiskGB - overhead - usedByInputs
	if free < 0 {
		return 0
	}
	return free
}

func estimateReusableDiskFree(database *sql.DB, inst *db.Launch) (int, error) {
	free := estimateDiskFree(inst)
	if database == nil || inst == nil || inst.ID == 0 || inst.DiskGB == 0 {
		return free, nil
	}
	jobs, err := db.GetLaunchJobsIncludingAttempts(database, inst.ID)
	if err != nil {
		return 0, fmt.Errorf("list jobs for %s disk accounting: %w", ids.FormatInstanceID(inst.ID), err)
	}
	if len(jobs) == 0 {
		return free, nil
	}

	provisionedInputs := append([]string(nil), inst.ProvisionedInputs...)
	cap := InstanceCapacity{
		Instance:          inst,
		DiskFreeGB:        free,
		ProvisionedInputs: provisionedInputs,
	}
	extraInputsGB := 0
	runtimeGB := 0
	attemptTreesGB := 0
	for _, job := range jobs {
		if !launchJobConsumesDisk(job) {
			continue
		}
		// Hugging Face inputs land in the rental's shared cache and stay.
		incremental := subtractInputs(job.Inputs, provisionedInputs)
		extraInputsGB += estimateInputsDisk(incremental)
		for _, input := range incremental {
			if !slices.Contains(provisionedInputs, input) {
				provisionedInputs = append(provisionedInputs, input)
			}
		}
		cap.ProvisionedInputs = provisionedInputs

		// Every live physical attempt holds its own exact-attempt tree: an
		// extracted source copy, its private uv cache, and its independently
		// copied environments, until its publication finishes and the tree
		// is released. Equal pins and retries of one project are charged
		// once each; a released tree leaves no uv cache behind, because no
		// attempt writes the rental's shared uv cache.
		if !db.IsTerminalStatus(job.EffectiveStatus()) {
			envGB, _ := estimateAttemptEnvironmentGB(job, cap, nil)
			attemptTreesGB += envGB + commandDepAttemptGB(job) + bytesToCeilGB(jobSourceTreeBytes(job))
		}
		runtimeGB += EstimateRuntimeDiskGB(job)
	}

	// estimateDiskFree already reserves one CUDA-sized setup budget for the
	// rental's own bootstrap and shared caches; it is not credited against
	// any attempt's private environment.
	free -= extraInputsGB + attemptTreesGB + runtimeGB
	if free < 0 {
		return 0, nil
	}
	return free, nil
}

func launchJobConsumesDisk(job *db.Job) bool {
	if job == nil {
		return false
	}
	switch job.Status {
	case db.StatusCanceled, db.StatusKilled, db.StatusDraft:
		return false
	default:
		return true
	}
}

// estimateInputsDisk estimates disk usage for a set of input refs in GB.
func estimateInputsDisk(inputs []string) int {
	if len(inputs) == 0 {
		return 0
	}
	totalBytes, _, _ := dataloc.ResolveInputSizes(context.Background(), inputs, nil)
	if totalBytes == 0 {
		return 0
	}
	return int(math.Ceil(float64(totalBytes) / 1e9 * HFCacheMultiplier))
}

// MismatchCode is a stable snake_case code for one reuse-compatibility axis.
// Codes are a cross-process contract — they surface in the activity
// snapshot's placement_diagnosis.rejected_instances[].reason — while the
// prose reason stays display-only. Codes name the axis, not the wording:
// prose may evolve, a code may not.
type MismatchCode string

// The reuse-mismatch vocabulary: one code per distinct mismatch return in the
// reuse matcher. Returns on the same axis share a code and are told apart by
// their prose detail.
const (
	MismatchGPUAdmission            MismatchCode = "gpu_admission_failed"
	MismatchMachineAffinityUnknown  MismatchCode = "machine_affinity_unknown"
	MismatchMachineAffinity         MismatchCode = "machine_affinity_mismatch"
	MismatchDistinctGroupUnknown    MismatchCode = "distinct_group_machine_unknown"
	MismatchDistinctGroup           MismatchCode = "distinct_group_machine_held"
	MismatchProvider                MismatchCode = "provider_mismatch"
	MismatchTimeCeilingMissing      MismatchCode = "time_ceiling_missing"
	MismatchTimeCeilingExceeded     MismatchCode = "time_ceiling_exceeded"
	MismatchTimeCeilingUnverifiable MismatchCode = "time_ceiling_unverifiable"
	MismatchInstanceType            MismatchCode = "instance_type_mismatch"
	MismatchCloudTypeRequiresRunpod MismatchCode = "cloud_type_requires_runpod"
	MismatchCloudTypeUnknown        MismatchCode = "cloud_type_unknown"
	MismatchCloudType               MismatchCode = "cloud_type_mismatch"
	MismatchImage                   MismatchCode = "image_incompatible"
	MismatchCPUCoresUnknown         MismatchCode = "cpu_cores_unknown"
	MismatchCPUCores                MismatchCode = "cpu_cores_insufficient"
	MismatchHostRAM                 MismatchCode = "host_ram_insufficient"
	MismatchInterconnect            MismatchCode = "interconnect_mismatch"
	MismatchGPUClass                MismatchCode = "gpu_class_mismatch"
	MismatchGPUCount                MismatchCode = "gpu_count_insufficient"
	MismatchGPUMemory               MismatchCode = "gpu_memory_insufficient"
	MismatchComputeCapUnknown       MismatchCode = "compute_cap_unknown"
	MismatchComputeCapTooNew        MismatchCode = "compute_cap_too_new"
	MismatchComputeCapTooOld        MismatchCode = "compute_cap_too_old"
	MismatchCUDAUnknown             MismatchCode = "cuda_compatibility_unknown"
	MismatchCUDA                    MismatchCode = "cuda_compatibility_insufficient"
	MismatchCompatibility           MismatchCode = "compatibility_mismatch"
	MismatchPremiumAccelerator      MismatchCode = "premium_accelerator_mismatch"
	MismatchDisk                    MismatchCode = "disk_insufficient"
	MismatchGrace                   MismatchCode = "grace_period_too_short"
	MismatchRentalBudgetScope       MismatchCode = "rental_budget_scope_mismatch"
)

// MatchJobToInstance checks whether a job is compatible with an instance.
// Returns (compatible, reason) where reason explains why it's not compatible.
func MatchJobToInstance(job *db.Job, cap InstanceCapacity) (bool, string) {
	ok, reason, _ := matchJobToInstance(job, cap, nil)
	return ok, reason
}

// MatchJobToInstanceDiagnosed is MatchJobToInstance with the mismatch code:
// (compatible, prose reason, code). The code is "" when the instance is
// compatible.
func MatchJobToInstanceDiagnosed(job *db.Job, cap InstanceCapacity) (bool, string, MismatchCode) {
	return matchJobToInstance(job, cap, nil)
}

// MatchJobToInstanceWithUV checks compatibility including UV sync disk needs.
// When r2Client is non-nil, estimates the incremental UV sync download size
// and includes it in the disk check.
func MatchJobToInstanceWithUV(job *db.Job, cap InstanceCapacity, r2Client *r2.Client) (bool, string) {
	ok, reason, _ := matchJobToInstance(job, cap, r2Client)
	return ok, reason
}

// MatchJobToInstanceWithUVDiagnosed is MatchJobToInstanceWithUV with the
// mismatch code.
func MatchJobToInstanceWithUVDiagnosed(job *db.Job, cap InstanceCapacity, r2Client *r2.Client) (bool, string, MismatchCode) {
	return matchJobToInstance(job, cap, r2Client)
}

// matchRentalPolicy keeps the established rental-wide time ceiling. Job spend
// has independent exact-attempt authorization (including on reuse).
// A job may share a rental with any independently enforced instance cap.
func matchRentalPolicy(job *db.Job, inst *db.Launch) (bool, string, MismatchCode) {
	if job == nil || inst == nil {
		return true, "", ""
	}
	if o := job.CLIResourceOverrides; o != nil {
		if o.MaxTimeSeconds != nil && *o.MaxTimeSeconds > 0 {
			if inst.MaxTimeSeconds <= 0 {
				return false, "job declares a time ceiling; instance has none", MismatchTimeCeilingMissing
			}
			if inst.MaxTimeSeconds > *o.MaxTimeSeconds {
				return false, fmt.Sprintf("instance time ceiling %s exceeds the job's %s",
					time.Duration(inst.MaxTimeSeconds)*time.Second, time.Duration(*o.MaxTimeSeconds)*time.Second), MismatchTimeCeilingExceeded
			}
		}
	}
	return matchRentalLifetime(job, inst, time.Now())
}

// matchRentalLifetime treats the launch's MaxTime as a hard limit, not as a
// forecast of how long this consumer needs. WallTime is the declared horizon
// when present. Without it no execution horizon can be established by this
// matcher, so bounded rentals are conservatively ineligible for reuse.
func matchRentalLifetime(job *db.Job, inst *db.Launch, now time.Time) (bool, string, MismatchCode) {
	if inst == nil || inst.MaxTimeSeconds <= 0 {
		return true, "", ""
	}
	anchor := int64(0)
	if inst.ProviderRunningAt != nil && *inst.ProviderRunningAt > 0 {
		anchor = *inst.ProviderRunningAt
	} else if inst.LaunchedAt != nil && *inst.LaunchedAt > 0 {
		anchor = *inst.LaunchedAt
	}
	if anchor <= 0 {
		return false, "bounded rental age unavailable", MismatchTimeCeilingUnverifiable
	}
	remaining := time.Unix(anchor, 0).Add(time.Duration(inst.MaxTimeSeconds) * time.Second).Sub(now)
	if remaining <= 0 {
		return false, "bounded rental lifetime exhausted", MismatchTimeCeilingExceeded
	}
	if job == nil || job.WallTime() <= 0 {
		return false, "consumer runtime horizon unavailable", MismatchTimeCeilingUnverifiable
	}
	if remaining < job.WallTime() {
		return false, "remaining rental lifetime is shorter than the declared wall-time horizon", MismatchTimeCeilingExceeded
	}
	return true, "", ""
}

func matchJobToInstance(job *db.Job, cap InstanceCapacity, r2Client *r2.Client) (bool, string, MismatchCode) {
	inst := cap.Instance
	if job.RentalBudgetID < 0 || job.RentalBudgetID != inst.RentalBudgetID {
		return false, "job and rental have different cumulative budget authorizations", MismatchRentalBudgetScope
	}
	if job != nil && cap.GPUAdmissionBlockedJobs[job.ID] {
		return false, "machine previously failed this job's GPU admission", MismatchGPUAdmission
	}

	// Ahead of ConstraintsFromJob: a pin rejects on a map lookup, while
	// resolving constraints scans uv.lock and pyproject.toml uncached, and this
	// runs per job×instance on every autopilot tick.
	if ok, reason, code := matchMachineAffinityIntent(job, inst); !ok {
		return false, reason, code
	}
	if ok, reason, code := matchDistinctGroupIntent(job, cap); !ok {
		return false, reason, code
	}
	if ok, reason, code := matchProviderIntent(job, inst); !ok {
		return false, reason, code
	}
	if ok, reason, code := matchRentalPolicy(job, inst); !ok {
		return false, reason, code
	}

	constraints := placement.ConstraintsFromJob(job)
	if ok, reason, code := matchInstanceTypeIntent(job, inst); !ok {
		return false, reason, code
	}
	if ok, reason, code := matchRunpodCloudTypeIntent(job, inst); !ok {
		return false, reason, code
	}
	if ok, reason, code := matchJobRequiredImage(job, inst); !ok {
		return false, reason, code
	}
	// Host-axis floors, sharing the launch path's helpers so reuse cannot
	// drift from a fresh launch on the same axis. Unknowns are asymmetric:
	// cores fail closed (an instance that cannot state its cores is not
	// confirmed to satisfy a floor the job asked for), RAM fails open via
	// hostRAMSatisfied (RunPod launches record none).
	coresFloor := effectiveCPUCoresFloor(constraints.CPUCores, job.HasTag(db.TagCPUIntensive))
	if !hostCPUCoresSatisfied(coresFloor, inst.CPUCores) {
		if inst.CPUCores <= 0 {
			return false, fmt.Sprintf("CPU cores unknown: need>=%d", coresFloor), MismatchCPUCoresUnknown
		}
		return false, fmt.Sprintf("CPU cores insufficient: need=%d instance=%d", coresFloor, inst.CPUCores), MismatchCPUCores
	}

	if !hostRAMSatisfied(constraints.CPUMemGB, inst.RAMGB) {
		return false, fmt.Sprintf("host RAM insufficient: need=%dGB instance=%dGB", constraints.CPUMemGB, inst.RAMGB), MismatchHostRAM
	}

	if !placement.InterconnectSatisfied(constraints.Interconnect, []string{instanceInterconnectSignals(inst)}, inst.NVLinkBandwidth, constraints.NumGPUs) {
		return false, fmt.Sprintf("interconnect mismatch: job requires %s, instance GPU is %q", constraints.Interconnect, inst.DisplayGPUBrief()), MismatchInterconnect
	}

	if ok, reason, code := matchInstanceTargetEligibility(placement.Constraints{GPUClass: constraints.GPUClass, Platform: constraints.Platform}, inst, 0); !ok {
		return false, reason, code
	}
	if broadNVIDIAConstraint(constraints.GPUClass) && premiumAcceleratorClass(inst.GPUClass, inst.ResolvedGPUName) {
		return false, fmt.Sprintf("broad NVIDIA job should not reuse premium accelerator: job=%s instance=%s", constraints.GPUClass, inst.DisplayGPUBrief()), MismatchPremiumAccelerator
	}

	// GPU memory check. StoredMemFloorGB resolves the persisted gpu_mem_gb
	// to the user's original intent — rolling back the +2GB submit-time
	// headroom only when the stored value is recognizably (ceiling +
	// defaultHeadroom) for a known model. A job stored as "82" for "A100
	// 80GB" therefore matches an instance reporting 80GB instead of
	// failing with "insufficient", but a stored value of "50" stays "50"
	// (no spurious +2GB cushion at the capacity comparison boundary).
	jobMemGB := 0
	if constraints.GPUMemGB > 0 {
		jobMemGB = vastai.StoredMemFloorGB(constraints.GPUClass, constraints.GPUMemGB)
	}
	reuseConstraints := constraints
	reuseConstraints.GPUCapacityGB = job.RequestedGPUCapacityGB()
	if jobMemGB > 0 {
		reuseConstraints.GPUMemGB = jobMemGB
	}
	if ok, reason, code := matchInstanceTargetEligibility(reuseConstraints, inst, placementIntentForJob(job).NumGPUs); !ok {
		return false, reason, code
	}

	// Disk check: compute incremental inputs (HF models) + setup scratch.
	if cap.DiskFreeGB > 0 || inst.DiskGB > 0 {
		need := estimateReuseJobDiskNeedGB(job, cap, r2Client)
		if need.diskFloorGB > 0 && inst.DiskGB > 0 && need.diskFloorGB > inst.DiskGB {
			return false, fmt.Sprintf("disk insufficient: disk floor=%dGB instance=%dGB", need.diskFloorGB, inst.DiskGB), MismatchDisk
		}
		if need.totalGB > 0 && need.totalGB > cap.DiskFreeGB {
			detail := ""
			if need.reason != "" {
				detail = " (" + need.reason + ")"
			}
			return false, fmt.Sprintf("disk insufficient: need=%dGB free=%dGB%s", need.totalGB, cap.DiskFreeGB, detail), MismatchDisk
		}
	}

	// Grace deadline check
	if cap.GraceRemaining > 0 && cap.GraceRemaining < MinGraceRemaining {
		return false, fmt.Sprintf("grace period too short: %s remaining", cap.GraceRemaining.Truncate(time.Second)), MismatchGrace
	}

	return true, "", ""
}

// matchMachineAffinityIntent rejects a reusable instance that is not on a
// machine the job is pinned to. A pin is a property of the job, so it is checked
// here with the job's other constraints rather than where instances happen to be
// enumerated — the launch-level pin is filtered separately, in
// filterReusableByMachineAffinity, and the two compose to an intersection.
//
// Unknown fails closed, as at the claim boundary; see
// db.assertMachineAffinitySatisfied for why.
func matchMachineAffinityIntent(job *db.Job, inst *db.Launch) (bool, string, MismatchCode) {
	if job == nil || inst == nil || job.CLIResourceOverrides == nil ||
		len(job.CLIResourceOverrides.MachineAffinity) == 0 {
		return true, "", ""
	}
	key := db.ProviderMachineKey(string(inst.Provider), inst.MachineID)
	if key == "" {
		return false, "job is pinned to a machine but the instance reports none", MismatchMachineAffinityUnknown
	}
	if !db.MachineRefsMatch(job.CLIResourceOverrides.MachineAffinity, key) {
		return false, fmt.Sprintf("job is pinned to another machine: instance=%s", key), MismatchMachineAffinity
	}
	return true, "", ""
}

// instanceInterconnectSignals returns the naming text
// placement.InterconnectSatisfied judges an instance on: the same
// GPU-name-plus-datacenter pair the offer
// filter reads, with the GPU class as fallback when no resolved name was
// recorded.
func instanceInterconnectSignals(inst *db.Launch) string {
	name := inst.ResolvedGPUName
	if name == "" {
		name = inst.GPUClass
	}
	return name + " " + inst.DataCenter
}

func matchProviderIntent(job *db.Job, inst *db.Launch) (bool, string, MismatchCode) {
	if job == nil || inst == nil {
		return true, "", ""
	}
	provider, ok := db.RequestedProvider(job.Tags)
	if !ok || provider == "" {
		return true, "", ""
	}
	if strings.EqualFold(strings.TrimSpace(inst.Provider), provider) {
		return true, "", ""
	}
	return false, fmt.Sprintf("provider mismatch: job=%s instance=%s", provider, strings.TrimSpace(inst.Provider)), MismatchProvider
}

func matchInstanceTypeIntent(job *db.Job, inst *db.Launch) (bool, string, MismatchCode) {
	if job == nil || inst == nil {
		return true, "", ""
	}
	if inst.InstanceType == cloud.InstanceTypeInterruptible && !job.UsesPreemptiblePlacement() {
		return false, "instance is interruptible but job is not tagged interruptible", MismatchInstanceType
	}
	return true, "", ""
}

func matchRunpodCloudTypeIntent(job *db.Job, inst *db.Launch) (bool, string, MismatchCode) {
	if job == nil || inst == nil {
		return true, "", ""
	}
	requested := strings.TrimSpace(job.RequestedRunpodCloudType())
	if requested == "" {
		return true, "", ""
	}
	if !strings.EqualFold(strings.TrimSpace(inst.Provider), string(cloud.ProviderRunpod)) {
		return false, fmt.Sprintf("RunPod cloud type %s requires a RunPod instance", requested), MismatchCloudTypeRequiresRunpod
	}
	actual := strings.TrimSpace(inst.RunpodCloudType)
	if actual == "" {
		return false, fmt.Sprintf("RunPod cloud type unknown: job=%s", requested), MismatchCloudTypeUnknown
	}
	if strings.EqualFold(actual, requested) {
		return true, "", ""
	}
	return false, fmt.Sprintf("RunPod cloud type mismatch: job=%s instance=%s", requested, actual), MismatchCloudType
}

func matchJobRequiredImage(job *db.Job, inst *db.Launch) (bool, string, MismatchCode) {
	if job == nil || inst == nil {
		return true, "", ""
	}
	required := jobRequiredReuseImage(job, inst.Provider)
	if strings.TrimSpace(required) == "" {
		return true, "", ""
	}
	actual := strings.TrimSpace(inst.DockerImage)
	if ImagesCompatible(required, actual) {
		return true, "", ""
	}
	return false, fmt.Sprintf("image incompatible: job requires %s instance has %s",
		formatResolvedImageForReuse(required, inst.Provider),
		formatResolvedImageForReuse(actual, inst.Provider)), MismatchImage
}

func jobRequiredReuseImage(job *db.Job, provider string) string {
	if job == nil {
		return ""
	}
	localDir := workdir.ResolveLocal(job.EffectiveWorkingDir())
	image, _, _ := ResolveJobImageSettings(localDir, job.Command, job.SetupPolicy, job.EnvVars)
	image = strings.TrimSpace(image)
	if image == "" {
		return ""
	}
	if strings.EqualFold(provider, string(cloud.ProviderRunpod)) {
		return normalizeRunpodGroupImage(image)
	}
	return image
}

func formatResolvedImageForReuse(image, provider string) string {
	image = strings.TrimSpace(image)
	if image != "" {
		return image
	}
	if strings.EqualFold(provider, string(cloud.ProviderRunpod)) {
		return cloud.DefaultRunpodImage
	}
	return cloud.DefaultImage
}

func matchPlacementCompatibility(constraints placement.Constraints, inst *db.Launch) (bool, string, MismatchCode) {
	if inst == nil {
		if constraints.GPUCapacityGB > 0 {
			return false, "GPU physical capacity unknown", MismatchGPUMemory
		}
		return true, "", ""
	}
	if !constraints.HasGPURuntimeBounds() {
		return true, "", ""
	}
	return matchInstanceTargetEligibility(constraints, inst, constraints.NumGPUs)
}

func matchInstanceTargetEligibility(constraints placement.Constraints, inst *db.Launch, requestedGPUs int) (bool, string, MismatchCode) {
	if inst == nil {
		if constraints.GPUCapacityGB > 0 {
			return false, "GPU physical capacity unknown", MismatchGPUMemory
		}
		return true, "", ""
	}
	evalConstraints := constraints
	target := TargetSpecFromCloudInstance(*inst)
	// Driver floors use the launch's recorded CUDA/driver facts; see
	// specs/campaign-lifecycle.allium rule InstanceReuseHostAxes.
	evalConstraints.VersionRequirements = nil
	if evalConstraints.NumGPUs > 1 && inst.NumGPUs <= 0 {
		evalConstraints.NumGPUs = 1
	}
	verdict := placement.EvaluateEligibility(evalConstraints, target)
	if verdict.Eligible {
		return true, "", ""
	}
	reason, code := instanceEligibilityReason(verdict, constraints, inst, requestedGPUs)
	return false, reason, code
}

// instanceEligibilityReason renders the first placement-verdict reason as
// reuse prose plus its mismatch code. Codes name the axis and are stable; the
// prose may evolve.
func instanceEligibilityReason(verdict placement.Verdict, constraints placement.Constraints, inst *db.Launch, requestedGPUs int) (string, MismatchCode) {
	if len(verdict.Reasons) == 0 {
		return "placement compatibility mismatch", MismatchCompatibility
	}
	reason := verdict.Reasons[0]
	switch reason.Kind {
	case placement.ReasonGPUClass:
		return fmt.Sprintf("GPU class mismatch: job=%s instance=%s", constraints.GPUClass, inst.GPUClass), MismatchGPUClass
	case placement.ReasonGPUCount:
		if requestedGPUs <= 0 {
			requestedGPUs = constraints.NumGPUs
		}
		return fmt.Sprintf("GPU count insufficient: job=%d instance=%d", requestedGPUs, inst.NumGPUs), MismatchGPUCount
	case placement.ReasonGPUMemory:
		return fmt.Sprintf("GPU memory insufficient: job=%dGB instance=%dGB", constraints.GPUMemGB, inst.GPUMemGB), MismatchGPUMemory
	case placement.ReasonComputeCapMax:
		gpuCap := instanceComputeCap(inst)
		if gpuCap == "" {
			return fmt.Sprintf("compute capability unknown; excluded under max cap %s", constraints.MaxComputeCap), MismatchComputeCapUnknown
		}
		return fmt.Sprintf("compute capability too new: job<=%s instance=%s", constraints.MaxComputeCap, gpuCap), MismatchComputeCapTooNew
	case placement.ReasonComputeCapMin:
		gpuCap := instanceComputeCap(inst)
		if gpuCap == "" {
			return fmt.Sprintf("compute capability unknown: need>=%s", constraints.MinComputeCap), MismatchComputeCapUnknown
		}
		return fmt.Sprintf("compute capability too old: job>=%s instance=%s", constraints.MinComputeCap, gpuCap), MismatchComputeCapTooOld
	case placement.ReasonCompatibility:
		if !strings.Contains(reason.Message, "CUDA floor:") {
			return reason.Message, MismatchCompatibility
		}
		if constraints.MinCUDAVersion != "" {
			if inst.CUDAVersion <= 0 {
				return fmt.Sprintf("CUDA compatibility unknown: need>=%s", constraints.MinCUDAVersion), MismatchCUDAUnknown
			}
			return fmt.Sprintf("CUDA compatibility insufficient: need>=%s instance=%.1f", constraints.MinCUDAVersion, inst.CUDAVersion), MismatchCUDA
		}
	case placement.ReasonCUDAChain:
		if constraints.MinCUDAVersion != "" {
			if inst.CUDAVersion <= 0 {
				return fmt.Sprintf("CUDA compatibility unknown: need>=%s", constraints.MinCUDAVersion), MismatchCUDAUnknown
			}
			return fmt.Sprintf("CUDA compatibility insufficient: need>=%s instance=%.1f", constraints.MinCUDAVersion, inst.CUDAVersion), MismatchCUDA
		}
	}
	return reason.Message, MismatchCompatibility
}

func instanceComputeCap(inst *db.Launch) string {
	if inst == nil {
		return ""
	}
	if cap := placement.ComputeCapForGPU(inst.ResolvedGPUName); cap != "" {
		return cap
	}
	return placement.ComputeCapForGPU(inst.GPUClass)
}

type reuseDiskNeed struct {
	totalGB     int
	diskFloorGB int
	reason      string
}

func estimateReuseJobDiskNeedGB(job *db.Job, cap InstanceCapacity, r2Client *r2.Client) reuseDiskNeed {
	if job == nil {
		return reuseDiskNeed{}
	}

	inputGB := estimateInputsDisk(subtractInputs(job.Inputs, cap.ProvisionedInputs))
	// The attempt this job adds starts with an empty private uv cache: it
	// pays its own cache and environment, never an earlier attempt's.
	setupGB, setupReason := estimateAttemptEnvironmentGB(job, cap, r2Client)
	runtimeGB := EstimateRuntimeDiskGB(job)
	scriptEnvGB := commandDepAttemptGB(job)
	// The attempt extracts its own source tree, and the shared source cache
	// may not hold this pin yet.
	sourceGB := bytesToCeilGB(2 * jobSourceTreeBytes(job))
	floorGB := jobDiskFloorGB(job)

	var reasons []string
	if setupReason != "" {
		reasons = append(reasons, setupReason)
	}
	if scriptEnvGB > 0 {
		reasons = append(reasons, fmt.Sprintf("isolated script env estimate=%dGB", scriptEnvGB))
	}
	if sourceGB > 0 {
		reasons = append(reasons, fmt.Sprintf("exact-attempt source tree estimate=%dGB", sourceGB))
	}

	return reuseDiskNeed{
		totalGB:     inputGB + setupGB + runtimeGB + scriptEnvGB + sourceGB,
		diskFloorGB: floorGB,
		reason:      strings.Join(reasons, "; "),
	}
}

// jobSourceTreeBytes is the full included size of every source root the
// job's pin materializes in its exact-attempt tree, or 0 when the job has no
// pin to size it from.
func jobSourceTreeBytes(job *db.Job) int64 {
	manifest, pinned, err := pinnedSourceManifest(job)
	if err != nil || !pinned {
		return 0
	}
	var total int64
	for _, root := range manifest.Roots {
		total += root.SizeBytes
	}
	return total
}

func bytesToCeilGB(bytes int64) int {
	if bytes <= 0 {
		return 0
	}
	return int(math.Ceil(float64(bytes) / 1e9))
}

// estimateAttemptEnvironmentGB is the disk one physical attempt of job uses
// for its project environment on a rental: its private uv cache plus the
// environment installed from it as an independent copy. A manifest-sized
// environment is charged both copies (attemptUVFootprintBytes); the
// dependency fallbacks are the same fixed budgets a fresh launch reserves for
// one attempt's environment and cache.
func estimateAttemptEnvironmentGB(job *db.Job, cap InstanceCapacity, r2Client *r2.Client) (int, string) {
	localDir := workdir.ResolveLocal(job.EffectiveWorkingDir())
	if localDir == "" {
		return 0, ""
	}
	sourceDirs := []string{localDir}
	cuda := hasCUDAPackages(sourceDirs)
	if bytes, ok := estimateGroupUVBytesFromManifest(sourceDirs, r2Client); ok {
		gb := bytesToCeilGB(attemptUVFootprintBytes(bytes))
		if cuda {
			// Cached image-reuse footprints cannot prove that the next
			// locked setup will omit the Torch/CUDA stack.
			gb = max(gb, CUDAOverheadGB)
		}
		return gb, ""
	}
	if !cuda {
		return NonCUDAOverheadGB, "setup estimate from non-CUDA dependency fallback"
	}

	image := ""
	if cap.Instance != nil {
		image = cap.Instance.DockerImage
	}
	if isPyTorchImage(image) {
		if torchShortcutEligibleForEstimate(job, dataloc.TorchShortcutEvidence{}) {
			return CUDAOverheadWithPyTorchImageGB, "setup estimate has positive runtime Torch conformance evidence"
		}
		return CUDAOverheadGB, fmt.Sprintf("image %s runtime Torch conformance cannot be established at estimate time; reserve full CUDA setup", image)
	}
	if image == "" {
		image = cloud.DefaultImage
	}
	return CUDAOverheadGB, fmt.Sprintf("CUDA packages not provided by image %s", image)
}

func estimateGroupUVBytesFromManifest(sourceDirs []string, r2Client *r2.Client) (int64, bool) {
	lockfileHashes := estimate.LockfileHash(sourceDirs)
	if len(lockfileHashes) == 0 {
		return 0, false
	}
	manifests := estimate.FetchUVManifests(context.Background(), r2Client, lockfileHashes, "linux-amd64")
	if len(manifests) == 0 {
		return 0, false
	}
	bytes := estimate.EstimateUVSyncBytes(manifests)
	// A manifest without a single known package size must not pass as a
	// zero-footprint environment; the caller's CUDA/non-CUDA fallbacks stay
	// conservative instead.
	if bytes <= 0 {
		return 0, false
	}
	return bytes, true
}

// torchShortcutEligibleForEstimate applies the runtime's final eligibility
// predicate with only estimate-time evidence. Offer metadata does not expose
// installed image distributions or the effective workload environment, so
// the zero-value evidence conservatively rejects the reduced reservation.
func torchShortcutEligibleForEstimate(job *db.Job, evidence dataloc.TorchShortcutEvidence) bool {
	return job != nil && dataloc.SystemTorchShortcutEligible(job.Command, evidence)
}

func jobDiskFloorGB(job *db.Job) int {
	if job == nil {
		return 0
	}
	switch {
	case job.CLIResourceOverrides != nil && job.CLIResourceOverrides.DiskGB != nil:
		return max(0, *job.CLIResourceOverrides.DiskGB)
	case job.Metadata != nil && job.Metadata.Disk != nil && job.Metadata.Disk.DiskGB > 0:
		return job.Metadata.Disk.DiskGB
	default:
		if meta := scanJobScriptMeta(job); meta != nil && meta.DiskGB > 0 {
			return meta.DiskGB
		}
	}
	return 0
}

// subtractInputs returns inputs in job that are not in provisioned (set difference).
func subtractInputs(jobInputs, provisioned []string) []string {
	if len(provisioned) == 0 {
		return jobInputs
	}
	have := make(map[string]struct{}, len(provisioned))
	for _, ref := range provisioned {
		have[ref] = struct{}{}
	}
	var result []string
	for _, ref := range jobInputs {
		if _, ok := have[ref]; !ok {
			result = append(result, ref)
		}
	}
	return result
}

// RankForJob sorts compatible instances: grace first (free), then by data locality
// (more provisioned inputs = better). Returns only compatible instances.
func RankForJob(job *db.Job, instances []InstanceCapacity) []InstanceCapacity {
	return RankForJobWithPreferredIDs(job, instances, nil)
}

// RankForJobWithPreferredIDs sorts compatible instances while allowing
// preferred instances to exceed the generic reuse queue cap. This is used for
// --needs producer co-location: the consumer must sit behind the producer on
// the same rental queue so it can start automatically when the artifact exists.
func RankForJobWithPreferredIDs(job *db.Job, instances []InstanceCapacity, preferredIDs map[int64]bool) []InstanceCapacity {
	var compatible []InstanceCapacity
	for _, cap := range instances {
		if ok, _ := MatchJobToInstance(job, cap); ok {
			compatible = append(compatible, cap)
		}
	}

	// Sort: grace before running, then by overlap count (descending)
	sort.Slice(compatible, func(i, j int) bool {
		return rankBetter(compatible[i], compatible[j], job)
	})

	return compatible
}

// rankBetter returns true if a is a better choice than b for the given job.
func rankBetter(a, b InstanceCapacity, job *db.Job) bool {
	aGrace := a.Instance.Status == db.LaunchStatusGrace
	bGrace := b.Instance.Status == db.LaunchStatusGrace

	// Grace instances first (free)
	if aGrace && !bGrace {
		return true
	}
	if !aGrace && bGrace {
		return false
	}

	// More overlapping inputs = better data locality
	aOverlap := countOverlap(job.Inputs, a.ProvisionedInputs)
	bOverlap := countOverlap(job.Inputs, b.ProvisionedInputs)
	if aOverlap != bOverlap {
		return aOverlap > bOverlap
	}

	// Fewer running jobs = less waiting
	return a.RunningJobCount < b.RunningJobCount
}

// countOverlap counts how many items in a are also in b.
func countOverlap(a, b []string) int {
	if len(b) == 0 {
		return 0
	}
	set := make(map[string]struct{}, len(b))
	for _, s := range b {
		set[s] = struct{}{}
	}
	count := 0
	for _, s := range a {
		if _, ok := set[s]; ok {
			count++
		}
	}
	return count
}

// PlanReuse assigns jobs to reusable instances, returning assignments and remaining jobs.
// Tries grace instances first (free), then running instances (shared cost).
// Mutates the instances slice to track queue depth, data locality, and disk
// budget after each planned assignment.
func PlanReuse(jobs []*db.Job, instances []InstanceCapacity) ([]ReuseAssignment, []*db.Job) {
	var assignments []ReuseAssignment
	var remaining []*db.Job

	for _, job := range jobs {
		ranked := RankForJob(job, instances)
		if len(ranked) == 0 {
			remaining = append(remaining, job)
			continue
		}

		best := ranked[0]
		assignments = append(assignments, ReuseAssignment{Job: job, Instance: best})

		for i := range instances {
			if instances[i].Instance.ID == best.Instance.ID {
				consumeReuseJob(&instances[i], job)
				break
			}
		}
	}

	return assignments, remaining
}

func consumeReuseJob(cap *InstanceCapacity, job *db.Job) {
	if cap == nil || job == nil {
		return
	}

	incremental := subtractInputs(job.Inputs, cap.ProvisionedInputs)
	for _, input := range incremental {
		if !slices.Contains(cap.ProvisionedInputs, input) {
			cap.ProvisionedInputs = append(cap.ProvisionedInputs, input)
		}
	}

	need := estimateReuseJobDiskNeedGB(job, *cap, nil)
	cap.DiskFreeGB -= need.totalGB
	if cap.DiskFreeGB < 0 {
		cap.DiskFreeGB = 0
	}
	cap.RunningJobCount++
}

// FormatReuseAssignments returns a human-readable summary of reuse assignments.
func FormatReuseAssignments(assignments []ReuseAssignment) string {
	if len(assignments) == 0 {
		return ""
	}

	var b strings.Builder
	b.WriteString("=== Reuse existing instances ===\n")
	for _, a := range assignments {
		inst := a.Instance.Instance
		detail := ""
		if inst.Status == db.LaunchStatusGrace {
			remaining := a.Instance.GraceRemaining.Truncate(time.Second)
			detail = fmt.Sprintf("grace — %s remaining", remaining)
		} else {
			jobsAhead := max(0, a.Instance.RunningJobCount-1)
			if jobsAhead > 0 {
				detail = fmt.Sprintf("running — %d job(s) ahead, ~%s wait", jobsAhead, formatReuseWaitEstimate(jobsAhead))
			} else {
				detail = "running — no queued jobs ahead"
			}
		}
		cost := "$0.00"
		if inst.Status == db.LaunchStatusRunning {
			cost = "$0.00 (shared)"
		}
		b.WriteString(fmt.Sprintf("  Job #%d  →  Instance %s (%s, %s)  %s\n",
			a.Job.ID, ids.FormatInstanceID(inst.ID), inst.DisplayGPUSpec(), detail, cost))
	}
	return b.String()
}

func formatReuseWaitEstimate(jobsAhead int) string {
	if jobsAhead <= 0 {
		return "0m"
	}
	d := time.Duration(jobsAhead) * 30 * time.Minute
	if d < time.Hour {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	h := int(d / time.Hour)
	m := int((d % time.Hour) / time.Minute)
	if m == 0 {
		return fmt.Sprintf("%dh", h)
	}
	return fmt.Sprintf("%dh%02dm", h, m)
}

// GracePayload is the JSON structure written to R2 for job submission.
type GracePayload struct {
	Jobs    []cloud.AgentJob            `json:"jobs"`
	Sources []controlplane.SourceUpdate `json:"sources,omitempty"`
}

// SubmitResult lists the jobs accepted for submission to an existing instance.
//
// Submission is asynchronous for ordinary reuse: SubmittedJobIDs are claimed
// on the instance and their jobs request (PendingRequestID) is durably bound
// to those attempts. ReceiptConfirmed reports whether the receiver had
// already acknowledged admission before the call returned; when false the
// receipt is unknown and is settled by ReconcilePendingReuseJobsRequests. A
// later rejection rolls back only never-started claims, and an unknown
// receipt never permits a second launch of the same attempt.
type SubmitResult struct {
	SubmittedJobIDs  []int64
	PendingRequestID string
	ReceiptConfirmed bool
}

// SubmitJobsToInstance submits jobs to an existing cloud instance via R2.
// Only returned IDs were claimed and included in the submitted payload. If
// every claim was skipped because its job was canceled or killed, it returns
// db.ErrJobCanceled and an empty result.
func SubmitJobsToInstance(ctx context.Context, database *sql.DB, r2Client *r2.Client, instanceID int64, jobs []*db.Job) (SubmitResult, error) {
	var result SubmitResult
	err := submitJobsToInstanceImpl(ctx, database, r2Client, instanceID, jobs, false, &result, nil)
	return result, err
}

// SubmitJobsToInstanceForMove is the move-path counterpart of
// SubmitJobsToInstance: it opens hidden target attempts under each job's
// MoveIntent, submits them to the destination, then confirms the handoff.
// The autopilot exclusion invariant relies on the intent being open before
// this is called.
func SubmitJobsToInstanceForMove(ctx context.Context, database *sql.DB, r2Client *r2.Client, instanceID int64, jobs []*db.Job) error {
	return submitJobsToInstanceImpl(ctx, database, r2Client, instanceID, jobs, true, nil, nil)
}

// SendCancelAttempts asks a source launch to drop superseded attempts after a
// move destination has accepted the job.
func SendCancelAttempts(ctx context.Context, r2Client *r2.Client, launchID int64, attemptIDs []int64) error {
	if r2Client == nil || launchID <= 0 || len(attemptIDs) == 0 {
		return nil
	}
	return sendGraceCancelAttempts(ctx, r2Client, launchID, attemptIDs)
}

// ErrMalformedNeedsSpec marks a --needs spec that cannot be parsed. Callers
// that skip jobs on validation failure (the rebalance candidate filter) use
// it to surface permanent user errors louder than routine waits.
var ErrMalformedNeedsSpec = errors.New("malformed --needs spec")

// ValidateJobNeedsReadyForCloud is the DB-only candidacy check for rental
// --needs: every producer must have completed, because rental delivery is
// always the producer's published R2 artifact. A producer on the same rental
// is not exempt; sharing an instance or launch is never readiness. Named
// assets carry no producer. The submit path additionally proves exact-attempt
// R2 publication readiness (campaign.preflightCloudNeeds). ctx is the owning
// pass's context and bounds only the producer lookups; an unready producer
// stays a readiness error, not a cancellation.
func ValidateJobNeedsReadyForCloud(ctx context.Context, database *sql.DB, job *db.Job) error {
	if database == nil || job == nil {
		return nil
	}
	if fresh, err := db.GetJobByID(database, job.ID); err == nil && fresh != nil {
		job.Needs = fresh.Needs
	}
	if len(job.Needs) == 0 {
		return nil
	}
	for _, raw := range job.Needs {
		need, err := runner.ParseNeedsSpec(raw)
		if err != nil {
			return fmt.Errorf("%w: %q for job %s: %v", ErrMalformedNeedsSpec, raw, ids.FormatJobID(job.ID), err)
		}
		if need.IsAsset() {
			continue
		}
		producer, err := db.ResolveArtifactProducer(ctx, database, need.Path, need.Version)
		if err != nil {
			return fmt.Errorf("check producer %s for job %s --needs %q: %w", ids.FormatJobID(need.Version), ids.FormatJobID(job.ID), raw, err)
		}
		if producer == nil {
			return fmt.Errorf("job %s requires %q that producer %s was not found", ids.FormatJobID(job.ID), raw, ids.FormatJobID(need.Version))
		}
		if producer.EffectiveStatus() != db.StatusCompleted {
			return fmt.Errorf("job %s requires %q that producer %s has not completed (status=%s)",
				ids.FormatJobID(job.ID), raw, ids.FormatJobID(producer.ID), producer.EffectiveStatus())
		}
	}
	return nil
}

// ValidateJobDependenciesReadyForCloud checks the --after / --after-any
// placement gate before a job is submitted to a rental agent.
func ValidateJobDependenciesReadyForCloud(database *sql.DB, job *db.Job) error {
	if database == nil || job == nil {
		return nil
	}
	if fresh, err := db.GetJobByID(database, job.ID); err == nil && fresh != nil {
		job.DepSpec = fresh.DepSpec
	}
	if reason, blocked := queueblock.WaitingOnJobDependencyReason(database, job); blocked {
		return fmt.Errorf("job %s dependency gate is not ready: %s", ids.FormatJobID(job.ID), reason)
	}
	return nil
}

func submitJobsToInstanceImpl(ctx context.Context, database *sql.DB, r2Client *r2.Client, instanceID int64, jobs []*db.Job, transfer bool, result *SubmitResult, checkpoint *controlplane.AllocationCheckpoint) error {
	inst, err := db.GetLaunch(database, instanceID)
	if err != nil {
		return fmt.Errorf("get instance %s: %w", ids.FormatInstanceID(instanceID), err)
	}
	if ok, reason := instanceAcceptsReuse(inst); !ok {
		return fmt.Errorf("instance %s cannot accept reused jobs: %s", ids.FormatInstanceID(instanceID), reason)
	}
	if ok, reason := instanceAcceptsReuseWithCachedLiveState(database, inst, time.Now()); !ok {
		return fmt.Errorf("instance %s cannot accept reused jobs: %s", ids.FormatInstanceID(instanceID), reason)
	}
	rateCents := inst.CostPerHourCents
	if inst.MaxBidPriceCents != nil {
		rateCents = max(rateCents, *inst.MaxBidPriceCents)
	}
	admittedSpendJobs, _, err := preflightJobRentalSpend(database, jobs, int64(rateCents)*10000, !transfer)
	if err != nil {
		return err
	}
	jobs = admittedSpendJobs

	// Validate sources BEFORE claiming anything: a deterministic rejection
	// (no local source, source over the size cap) discovered after the claim
	// costs an attempt row per retry — the wj2812 churn pattern.
	for _, job := range jobs {
		if err := validateJobSourceForCloudCheckpoint(ctx, database, job, checkpoint); err != nil {
			return err
		}

		// The dependency gate applies to transfer moves too: the destination
		// agent may start submitted work, and this check runs before any
		// target claim is opened so a rejected move leaves the source claim.
		if err := ValidateJobDependenciesReadyForCloud(database, job); err != nil {
			return err
		}
	}
	// --needs admission: every producer artifact must be published by its
	// authoritative attempt, even when the producer runs on this instance.
	// An ordinary submission leaves a consumer whose producer has not
	// published unclaimed (the producer and healthy siblings are still
	// submitted); a move keeps its batch intact and is rejected instead.
	admittedJobs, deferredJobs, err := preflightCloudNeeds(ctx, database, r2Client, jobs, !transfer)
	if err != nil {
		return err
	}
	if len(admittedJobs) != len(jobs) {
		if len(deferredJobs) > 0 {
			deferredIDs := make([]int64, 0, len(deferredJobs))
			for _, job := range deferredJobs {
				deferredIDs = append(deferredIDs, job.ID)
			}
			slog.Info("reuse submission leaves consumers of unpublished producer artifacts unplaced",
				"component", "reuse", "instance_id", instanceID, "deferred_job_ids", deferredIDs)
		}
		jobs = admittedJobs
	}
	if err := validateJobsFitReusableInstance(ctx, database, inst, jobs, r2Client); err != nil {
		return err
	}

	payload := GracePayload{
		Sources: []controlplane.SourceUpdate{},
	}

	// Sort jobs by scheduling intent so the agent executes priority jobs first.
	sort.SliceStable(jobs, func(i, j int) bool {
		return db.SchedulingLess(jobs[i], jobs[j])
	})

	claimedJobs := make([]*db.Job, 0, len(jobs))
	claimedJobIDs := make([]int64, 0, len(jobs))
	moveClaims := make([]reuseMoveClaim, 0, len(jobs))
	rollbackClaims := func() error {
		return rollbackReuseClaims(database, claimedJobs, claimedJobIDs, moveClaims, transfer)
	}
	// Per-source-launch attempt-ids that should be canceled on the source
	// agent once the transfer succeeds. Populated only when transfer=true.
	cancelByLaunch := map[int64][]int64{}
	for _, job := range jobs {
		var prior PriorAttempt
		var claimedJob *db.Job
		if transfer {
			intent, err := db.GetOpenMoveIntent(database, job.ID)
			if err != nil {
				return errors.Join(fmt.Errorf("get open move intent for job %s: %w", ids.FormatJobID(job.ID), err), rollbackClaims())
			}
			if intent == nil {
				return errors.Join(fmt.Errorf("job %s has no open move intent", ids.FormatJobID(job.ID)), rollbackClaims())
			}
			prior = priorAttemptFromMoveIntent(intent)
			attemptID, err := db.CreateMoveTargetAttempt(database, intent.ID, job.ID, "", &instanceID, db.StatusQueued)
			if err != nil {
				return errors.Join(fmt.Errorf("create move target attempt for job %s on instance %s: %w", ids.FormatJobID(job.ID), ids.FormatInstanceID(instanceID), err), rollbackClaims())
			}
			moveClaims = append(moveClaims, reuseMoveClaim{intentID: intent.ID, jobID: job.ID, attemptID: attemptID})
			copyJob := *job
			copyJob.Host = ""
			copyJob.LaunchID = &instanceID
			copyJob.LatestRunID = &attemptID
			copyJob.Status = db.StatusQueued
			claimedJob = &copyJob
		} else {
			var err error
			claimedJob, err = claimJobForLaunchWithOpts(database, job.ID, instanceID, false, 0)
			if err != nil {
				if errors.Is(err, db.ErrJobCanceled) {
					slog.Info("job canceled, skipping reuse claim",
						"component", "reuse", "job_id", job.ID, "instance_id", instanceID)
					continue
				}
				return errors.Join(fmt.Errorf("claim job %s for instance %s: %w", ids.FormatJobID(job.ID), ids.FormatInstanceID(instanceID), err), rollbackClaims())
			}
		}
		claimedJobs = append(claimedJobs, claimedJob)
		claimedJobIDs = append(claimedJobIDs, claimedJob.ID)
		if claimedJob.LatestRunID == nil || *claimedJob.LatestRunID <= 0 {
			return errors.Join(fmt.Errorf("job %s claim lacks a physical attempt", ids.FormatJobID(claimedJob.ID)), rollbackClaims())
		}
		if err := db.BeginJobRentalAdmission(database, claimedJob.ID, *claimedJob.LatestRunID); err != nil {
			return errors.Join(err, rollbackClaims())
		}
		if prior.LaunchID > 0 && prior.LaunchID != instanceID && prior.AttemptID > 0 {
			cancelByLaunch[prior.LaunchID] = append(cancelByLaunch[prior.LaunchID], prior.AttemptID)
		}
	}
	if len(claimedJobs) == 0 {
		if len(jobs) == 0 {
			return nil
		}
		return db.ErrJobCanceled
	}
	opCtx, opCancel := context.WithTimeout(ctx, 10*time.Minute)
	defer opCancel()
	agentVersion := ""
	if live, liveErr := db.GetLaunchLiveState(database, instanceID); liveErr == nil && live != nil {
		agentVersion = live.AgentVersion
	}

	// Upload sources and build payload
	for _, job := range claimedJobs {
		sourceDir := workdir.ResolveLocal(sourceWorkingDirForJob(job))
		if sourceDir == "" || workdir.IsContainerPath(sourceDir) {
			err := fmt.Errorf("job %s has no local source directory (working_dir=%q)", ids.FormatJobID(job.ID), sourceWorkingDirForJob(job))
			return errors.Join(err, rollbackClaims())
		}

		sourceUpload, pinned, err := sourceUploadForReuse(opCtx, database, r2Client, job, sourceDir)
		if err != nil {
			operation := "upload source"
			if pinned {
				operation = "load pinned source"
			}
			return errors.Join(fmt.Errorf("%s for job %s: %w", operation, ids.FormatJobID(job.ID), err), rollbackClaims())
		}
		if !pinned {
			// Older rows have no submit-time pin and retain dispatch-time derivation.
			slog.Debug("source upload: reuse fallback", "component", "reuse",
				"jobID", job.ID, "sourceDir", sourceDir, "inputCount", len(job.Inputs), "inputs", job.Inputs)
		}

		// The claimed physical attempt owns its exact-attempt tree: the
		// project directory, sibling roots, staging, setup, and outputs all
		// live there, and the source updates below extract into it.
		remoteDir, err := remoteDirForAttempt(job)
		if err != nil {
			return errors.Join(fmt.Errorf("resolve exact-attempt tree for job %s: %w", ids.FormatJobID(job.ID), err), rollbackClaims())
		}

		agentJob, err := newCloudAgentJob(job, remoteDir)
		if err != nil {
			return errors.Join(fmt.Errorf("build agent job payload for job %s: %w", ids.FormatJobID(job.ID), err), rollbackClaims())
		}
		agentJob.SpendGrant, err = db.AuthorizeJobRentalSpend(database, job.ID, agentJob.RunID, 0)
		if err != nil {
			if _, policy := db.JobRentalSpendRefusalReason(err); policy {
				return errors.Join(&jobRentalAdmissionHoldError{jobID: job.ID, cause: err}, rollbackClaims())
			}
			return errors.Join(fmt.Errorf("job spend admission: %w", err), rollbackClaims())
		}
		if err := attachAgentJobPayloads(database, job.ID, &agentJob); err != nil {
			return errors.Join(fmt.Errorf("resolve payloads for job %s: %w", ids.FormatJobID(job.ID), err), rollbackClaims())
		}
		// Every --needs input, including one produced on this instance, is an
		// exact R2-backed CloudNeed; no producer reference stands in for it.
		cloudNeeds, err := resolveCloudNeedsForJob(opCtx, database, r2Client, job)
		if err != nil {
			diagnosis := cloudDependencyDiagnosis(job, err)
			if transfer {
				return errors.Join(diagnosis, rollbackClaims())
			}
			var failedJob *db.Job
			if confirmedCloudDependencyFailure(err) {
				failedJob = job
			}
			return errors.Join(diagnosis, db.RejectReuseForCloudDependency(database, claimedJobs, failedJob, diagnosis.Error()))
		}
		checkpointNeeds, err := resolveTransportableCheckpointNeeds(opCtx, database, r2Client, job)
		if err != nil {
			return errors.Join(err, rollbackClaims())
		}
		cloudNeeds = append(cloudNeeds, checkpointNeeds...)
		var restagedOutputs bool
		cloudNeeds, restagedOutputs, err = appendResumeCloudNeeds(opCtx, database, r2Client, job, cloudNeeds)
		if err != nil {
			return errors.Join(err, rollbackClaims())
		}
		agentJob.CloudNeeds = cloudNeeds
		agentJob.RestagedOutputs = restagedOutputs
		agentJob.SourceMounts = sourceMountsFromManifest(sourceUpload.Manifest, remoteDir)
		if err := persistCloudSourceDispatch(database, job, agentVersion); err != nil {
			return errors.Join(fmt.Errorf("persist source provenance for job %s: %w", ids.FormatJobID(job.ID), err), rollbackClaims())
		}
		payload.Jobs = append(payload.Jobs, agentJob)
		for _, mount := range agentJob.SourceMounts {
			payload.Sources = append(payload.Sources, controlplane.SourceUpdate{
				RemoteDir: mount.RemoteDir,
				R2Key:     mount.R2Key,
				Blobs:     mount.Blobs,
			})
		}
	}

	inst, err = db.GetLaunch(database, instanceID)
	if err != nil {
		return errors.Join(fmt.Errorf("re-check instance %s: %w", ids.FormatInstanceID(instanceID), err), rollbackClaims())
	}
	if ok, reason := instanceAcceptsReuse(inst); !ok {
		return errors.Join(fmt.Errorf("instance %s cannot accept reused jobs: %s", ids.FormatInstanceID(instanceID), reason), rollbackClaims())
	}
	if ok, reason := instanceAcceptsReuseWithCachedLiveState(database, inst, time.Now()); !ok {
		return errors.Join(fmt.Errorf("instance %s cannot accept reused jobs: %s", ids.FormatInstanceID(instanceID), reason), rollbackClaims())
	}

	if !transfer {
		return submitOrdinaryReusePayload(opCtx, database, r2Client, inst, payload, claimedJobs, cancelByLaunch, rollbackClaims, result, checkpoint)
	}

	// Move path. Running instances drain jobs requests on a background
	// interval while a job executes, but the ack still arrives
	// asynchronously. Write the request to R2 without waiting for the ack;
	// sync's reconcilePendingMoveTargetRequestAcks consumes it. Grace
	// instances poll continuously, so we wait for the ack synchronously.
	targetRequestID := ""
	usedNoAckSubmission := false
	if err := transitionJobRentalAdmissions(database, claimedJobs, db.MarkJobRentalAdmissionOffered); err != nil {
		return errors.Join(err, rollbackClaims())
	}
	if inst.Status == db.LaunchStatusRunning {
		usedNoAckSubmission = true
		targetRequestID, err = sendGraceJobPayloadNoAck(opCtx, r2Client, instanceID, controlplane.GraceJobsRequest(payload))
		if err != nil {
			return errors.Join(fmt.Errorf("submit jobs to instance control plane: %w", err), rollbackClaims())
		}
		for _, claim := range moveClaims {
			if err := db.SetMoveIntentTargetRequest(database, claim.intentID, string(controlplane.GraceCommandJobs), targetRequestID); err != nil {
				return errors.Join(fmt.Errorf("record move target request for intent %d: %w", claim.intentID, err), rollbackClaims())
			}
		}
	} else {
		if _, err := sendGraceJobPayload(opCtx, r2Client, instanceID, controlplane.GraceJobsRequest(payload)); err != nil {
			return errors.Join(fmt.Errorf("submit jobs to instance control plane: %w", err), rollbackClaims())
		}
	}

	inst, err = db.GetLaunch(database, instanceID)
	if err != nil {
		return fmt.Errorf("final re-check instance %s: %w", ids.FormatInstanceID(instanceID), err)
	}
	if ok, reason := instanceAcceptsReuse(inst); !ok {
		return fmt.Errorf("instance %s cannot accept reused jobs: %s", ids.FormatInstanceID(instanceID), reason)
	}
	if ok, reason := instanceAcceptsReuseWithCachedLiveState(database, inst, time.Now()); !ok {
		return fmt.Errorf("instance %s cannot accept reused jobs: %s", ids.FormatInstanceID(instanceID), reason)
	}

	if usedNoAckSubmission {
		// reconcilePendingMoveTargetRequestAcks confirms or cancels the move
		// once the target's acknowledgment arrives.
		return nil
	}

	for _, claim := range moveClaims {
		if err := db.ConfirmMoveTargetAccepted(database, claim.intentID, fmt.Sprintf("submitted to instance %s", ids.FormatInstanceID(instanceID))); err != nil {
			slog.Warn("confirm move target accepted", "component", "reuse", "intent_id", claim.intentID, "instance", instanceID, "error", err)
			continue
		}
		ops.ReportMoveInventorySourceStopForIntent(database, claim.intentID)
	}
	sendReuseCancelAttempts(opCtx, database, r2Client, cancelByLaunch)
	if result != nil {
		result.SubmittedJobIDs = append(result.SubmittedJobIDs, claimedJobIDs...)
	}
	return nil
}

func sendReuseCancelAttempts(ctx context.Context, database *sql.DB, r2Client *r2.Client, cancelByLaunch map[int64][]int64) {
	if r2Client == nil || len(cancelByLaunch) == 0 {
		return
	}
	for launchID, attemptIDs := range cancelByLaunch {
		if err := sendGraceCancelAttempts(ctx, r2Client, launchID, attemptIDs); err != nil {
			if eventErr := RecordCancelAttemptsDeliveryFailure(database, launchID, attemptIDs, "reuse move source after target ready", err); eventErr != nil {
				slog.Warn("record cancel-attempts delivery failure",
					"component", "reuse", "source_launch_id", launchID, "attempt_ids", attemptIDs, "error", eventErr)
			}
			slog.Warn("send cancel-attempts marker",
				"component", "reuse", "source_launch_id", launchID, "attempt_ids", attemptIDs, "error", err)
		}
	}
}

// submitOrdinaryReusePayload publishes an ordinary (non-move) reuse request.
// The request id is bound to the exact launch and claimed attempts before the
// request is visible to the receiver, so every later receiver decision has a
// durable owner. The call never blocks on a running instance's
// acknowledgment; a grace instance gets one bounded wait because it polls
// continuously. Only an exact negative acknowledgment rolls back claims;
// an absent, unreadable or late acknowledgment leaves the claims and binding
// for ReconcilePendingReuseJobsRequests.
func submitOrdinaryReusePayload(
	opCtx context.Context,
	database *sql.DB,
	r2Client *r2.Client,
	inst *db.Launch,
	payload GracePayload,
	claimedJobs []*db.Job,
	cancelByLaunch map[int64][]int64,
	rollbackClaims func() error,
	result *SubmitResult,
	checkpoint *controlplane.AllocationCheckpoint,
) error {
	instanceID := inst.ID
	claims := make([]db.ReuseRequestClaim, 0, len(claimedJobs))
	claimedJobIDs := make([]int64, 0, len(claimedJobs))
	for _, job := range claimedJobs {
		if job.LatestRunID == nil || *job.LatestRunID <= 0 {
			err := fmt.Errorf("job %s has no claimed attempt to bind", ids.FormatJobID(job.ID))
			return errors.Join(err, rollbackClaims())
		}
		claims = append(claims, db.ReuseRequestClaim{JobID: job.ID, AttemptID: *job.LatestRunID})
		claimedJobIDs = append(claimedJobIDs, job.ID)
	}
	requestID := newGraceRequestID(instanceID)
	var checkpointDecision *controlplane.AllocationCheckpointDecision
	if checkpoint != nil {
		request := controlplane.GraceJobsRequest(payload)
		decision := controlplane.AllocationCheckpointDecision{
			Schema: controlplane.AllocationCheckpointDecisionSchema, RequestID: requestID,
			CheckpointID: checkpoint.ID, ArtifactSHA256: checkpoint.ArtifactSHA256,
			GPUUUIDs: slices.Clone(checkpoint.GPUUUIDs), Action: "continue", Jobs: &request,
		}
		data, encodeErr := json.Marshal(decision)
		if encodeErr != nil {
			return errors.Join(encodeErr, rollbackClaims())
		}
		if _, decodeErr := controlplane.DecodeAllocationCheckpointDecision(data); decodeErr != nil {
			return errors.Join(decodeErr, rollbackClaims())
		}
		checkpointDecision = &decision
	}
	if err := db.RecordPendingReuseJobsRequest(database, instanceID, requestID, claims); err != nil {
		return errors.Join(fmt.Errorf("bind jobs request to claimed attempts: %w", err), rollbackClaims())
	}
	if result != nil {
		result.PendingRequestID = requestID
	}
	publish := func() error {
		if err := transitionJobRentalAdmissions(database, claimedJobs, db.MarkJobRentalAdmissionOffered); err != nil {
			return fmt.Errorf("record funded reuse offer: %w", err)
		}
		if checkpointDecision != nil {
			return controlplane.PutAllocationCheckpointDecision(opCtx, r2Client, instanceID, checkpoint.ID, *checkpointDecision)
		}
		return putGraceJobPayload(opCtx, r2Client, instanceID, requestID, controlplane.GraceJobsRequest(payload))
	}
	if err := publish(); err != nil {
		// A failed response does not prove that R2 rejected the write: the
		// agent may already have read it. Preserve the request and its claims
		// until receiver evidence settles admission.
		return fmt.Errorf("instance %s jobs request %s publication outcome unknown; claims retained pending receiver decision: %w",
			ids.FormatInstanceID(instanceID), requestID, err)
	}
	pending := db.PendingReuseJobsRequest{LaunchID: instanceID, RequestID: requestID, Claims: claims}

	receipt := reuseReceiptUnknown
	if inst.Status == db.LaunchStatusGrace && r2Client != nil {
		receipt = awaitReuseReceipt(opCtx, database, r2Client, pending)
	}
	if receipt == reuseReceiptRejected {
		return fmt.Errorf("instance %s rejected jobs request %s; never-started claims were returned to the queue",
			ids.FormatInstanceID(instanceID), requestID)
	}
	if receipt == reuseReceiptUnknown {
		slog.Info("reuse jobs request awaiting receiver decision", "component", "reuse",
			"instance", instanceID, "request_id", requestID, "job_ids", claimedJobIDs)
	}
	if latest, err := db.GetLaunch(database, instanceID); err == nil && latest != nil {
		if ok, reason := instanceAcceptsReuse(latest); !ok {
			// The durable binding outlives a launch status transition.
			// Only receiver evidence can settle this admission; a terminal
			// launch status does not prove that its agent stopped.
			slog.Warn("instance stopped accepting reuse after jobs request was bound; receipt is reconciled asynchronously",
				"component", "reuse", "instance", instanceID, "request_id", requestID, "reason", reason)
		}
	}
	sendReuseCancelAttempts(opCtx, database, r2Client, cancelByLaunch)
	if result != nil {
		result.SubmittedJobIDs = append(result.SubmittedJobIDs, claimedJobIDs...)
		result.ReceiptConfirmed = receipt == reuseReceiptAccepted
	}
	return nil
}

func validateJobsFitReusableInstance(ctx context.Context, database *sql.DB, inst *db.Launch, jobs []*db.Job, r2Client *r2.Client) error {
	if len(jobs) == 0 {
		return nil
	}
	if err := checkJobsNotCoverage(database, jobs); err != nil {
		return err
	}
	cap, ok, err := newInstanceCapacityFromDB(ctx, database, inst, 0)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("instance %s cannot accept reused jobs", ids.FormatInstanceID(inst.ID))
	}
	for _, job := range jobs {
		if job == nil {
			continue
		}
		ok, reason := MatchJobToInstanceWithUV(job, cap, r2Client)
		if !ok {
			return fmt.Errorf("instance %s cannot accept job %s: %s", ids.FormatInstanceID(inst.ID), ids.FormatJobID(job.ID), reason)
		}
		consumeReuseJob(&cap, job)
	}
	return nil
}

func instanceAcceptsReuseWithCachedLiveState(database *sql.DB, inst *db.Launch, now time.Time) (bool, string) {
	retiring, err := db.LaunchHasReuseBlockingFailure(database, inst.ID)
	if err != nil {
		return false, fmt.Sprintf("read rental admission failure evidence: %v", err)
	}
	if retiring {
		return false, "instance is retiring after a pre-command infrastructure failure"
	}
	live, err := db.GetLaunchLiveState(database, inst.ID)
	if err != nil {
		return false, fmt.Sprintf("read cached live state: %v", err)
	}
	return instanceAcceptsReuseWithLiveState(inst, live, now)
}

// validateGPUAdmissionMachine is also used before creation and after provider
// readback (providers such as RunPod reveal physical identity only then).
func validateGPUAdmissionMachine(database *sql.DB, jobs []*db.Job, provider, machineID string) error {
	key := db.ProviderMachineKey(provider, machineID)
	if key == "" {
		return nil
	}
	for _, job := range jobs {
		if job == nil {
			continue
		}
		blocked, err := db.FailedGPUAdmissionMachineIDs(database, job.ID)
		if err != nil {
			return fmt.Errorf("read GPU admission history: %w", err)
		}
		if _, found := blocked[key]; found {
			return fmt.Errorf("machine %s previously failed job %s GPU admission: %w", key, ids.FormatJobID(job.ID), ErrGPUAdmissionMachinesExhausted)
		}
	}
	return nil
}

type reuseMoveClaim struct {
	intentID  int64
	jobID     int64
	attemptID int64
}

// rollbackReuseClaims does not treat a failed NeverOffered closure as proof
// that an offered reservation can be refunded. Logical rollback must still
// run for every exact claim; an offered reservation stays outstanding.
func rollbackReuseClaims(database *sql.DB, claimedJobs []*db.Job, claimedJobIDs []int64, moveClaims []reuseMoveClaim, transfer bool) error {
	var rollbackErr error
	for _, job := range claimedJobs {
		rollbackErr = errors.Join(rollbackErr, transitionJobRentalAdmissions(database, []*db.Job{job}, db.CloseJobRentalAdmissionNeverOffered))
	}
	if !transfer {
		return errors.Join(rollbackErr, resetClaimedJobsToUnplaced(database, claimedJobIDs))
	}
	for _, claim := range moveClaims {
		if err := db.AbandonMoveLoser(database, claim.intentID, claim.attemptID, db.AttemptAbandonedMoveDestinationRejected); err != nil {
			rollbackErr = errors.Join(rollbackErr, fmt.Errorf("abandon move intent %d loser attempt %d: %w", claim.intentID, claim.attemptID, err))
		}
		if err := db.ResolveMoveIntent(database, claim.intentID, db.MoveIntentStateCanceled, "destination did not accept"); err != nil {
			rollbackErr = errors.Join(rollbackErr, fmt.Errorf("resolve move intent %d: %w", claim.intentID, err))
		}
	}
	return rollbackErr
}

func resetClaimedJobsToUnplaced(database *sql.DB, jobIDs []int64) error {
	var rollbackErr error
	for _, jobID := range jobIDs {
		if err := db.ResetJobToUnplaced(database, jobID); err != nil {
			rollbackErr = errors.Join(rollbackErr, fmt.Errorf("reset job %s to unplaced: %w", ids.FormatJobID(jobID), err))
		}
	}
	return rollbackErr
}
