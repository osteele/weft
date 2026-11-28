package narrate

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/config"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/explain"
	"github.com/osteele/weft/internal/jobview"
	"github.com/osteele/weft/internal/projectname"
	"github.com/osteele/weft/internal/status"
)

// Snapshot is a point-in-time view of the bits of weft state we narrate.
type Snapshot struct {
	Time      time.Time              `json:"time"`
	Jobs      map[int64]JobView      `json:"jobs"`
	Instances map[int64]InstanceView `json:"instances"`
	Autopilot AutopilotView          `json:"autopilot"`
	// Hosts holds sync freshness for each inventory host that is the target
	// of an active job. Omitted when the sync record could not be read.
	Hosts map[string]HostView `json:"hosts,omitempty"`
}

// HostView is how current this daemon's view of one inventory host is.
type HostView struct {
	// LastSyncedAt is the Unix time of the host's last full job-status sync,
	// or 0 when no full sync is recorded. A queued job's status on this host
	// is no fresher than this.
	LastSyncedAt int64 `json:"last_synced_at"`
}

// JobView is the bounded job projection shared by activity subscriptions and
// the operations narrator. Large blob manifests and storage keys stay out of
// this view so subscription snapshots and prompts remain bounded.
type JobView struct {
	ID              int64  `json:"id"`
	Status          string `json:"status"` // stored database status
	EffectiveStatus string `json:"effective_status"`
	Host            string `json:"host,omitempty"`
	Project         string `json:"project,omitempty"`
	// ProjectDisplayName is the project's short display name from the user
	// config or the project's .weft.toml; omitted when it has none. Display
	// only: consumers fall back to Project and filter and act on Project.
	ProjectDisplayName string   `json:"project_display_name,omitempty"`
	SubmitterSession   string   `json:"submitter_session,omitempty"`
	Description        string   `json:"description,omitempty"`
	Command            string   `json:"command,omitempty"`      // compatibility summary, capped at 200 bytes
	CommandFull        string   `json:"command_full,omitempty"` // complete effective command
	ExitCode           *int     `json:"exit_code,omitempty"`
	StartTime          int64    `json:"start_time,omitempty"` // authoritative execution-start time
	EndTime            *int64   `json:"end_time,omitempty"`
	StateSince         int64    `json:"state_since,omitempty"`
	LaunchID           *int64   `json:"instance_id,omitempty"`
	Tags               []string `json:"tags,omitempty"`
	// Attributes is the job's opaque client key/value metadata (set at
	// submission via --attr). Display only: weft never attaches behaviour to
	// any attribute key.
	Attributes         map[string]string      `json:"attributes,omitempty"`
	GPU                string                 `json:"gpu,omitempty"`
	GPUClass           string                 `json:"gpu_class,omitempty"`
	GPUMemGB           *int                   `json:"gpu_mem_gb,omitempty"`
	Source             *JobSourceView         `json:"source,omitempty"`
	PlacementBucket    string                 `json:"placement_bucket,omitempty"`
	PlacementAt        int64                  `json:"placement_at,omitempty"`         // start of the current placement condition only
	PlacementReasons   []string               `json:"placement_reasons,omitempty"`    // why this job is currently unplaced (if any)
	PlacementDiagnosis *blockreason.Diagnosis `json:"placement_diagnosis,omitempty"`  // versioned structured blocker (schema 1); omitted when unknown, never guessed
	QueueBlockedReason string                 `json:"queue_blocked_reason,omitempty"` // transient queue-gate reason
	// QueueWait names what a job that has not started is waiting for:
	// "unplaced", "target_gated", "awaiting_dispatch", "awaiting_start" or
	// "external" (jobview.QueueWait). Omitted for jobs not waiting to start.
	QueueWait       string `json:"queue_wait,omitempty"`
	Explanation     string `json:"explanation,omitempty"`      // normalized current-state explanation
	SuggestedAction string `json:"suggested_action,omitempty"` // wait/replan/retry/etc. when known
	FailureReason   string `json:"failure_reason,omitempty"`   // normalized failure reason (e.g. "timeout", "oom")
	ErrorMessage    string `json:"error_message,omitempty"`
	ProgressPct     int    `json:"progress_pct,omitempty"`   // 0-100, -1 if unavailable
	ProgressPhase   int    `json:"progress_phase,omitempty"` // 1-based phase number, 0 if unknown/single-phase
}

// JobSourceView is the bounded source-provenance projection exposed by the
// activity API. It intentionally omits source blob manifests and storage keys.
type JobSourceView struct {
	WorkingDir         string              `json:"working_dir,omitempty"`
	IdentityHash       string              `json:"identity_hash,omitempty"`
	PinnedSnapshotHash string              `json:"pinned_snapshot_hash,omitempty"`
	Roots              []JobSourceRootView `json:"roots,omitempty"`
}

// JobSourceRootView records bounded identity and VCS provenance for one root.
type JobSourceRootView struct {
	LocalPath     string      `json:"local_path,omitempty"`
	MountBasename string      `json:"mount_basename,omitempty"`
	MountRel      string      `json:"mount_rel,omitempty"`
	Origins       []string    `json:"origins,omitempty"`
	Hash          string      `json:"hash,omitempty"`
	VCS           *JobVCSView `json:"vcs,omitempty"`
}

// JobVCSView records the source revision associated with one source root.
type JobVCSView struct {
	Type     string `json:"type,omitempty"`
	Revision string `json:"revision,omitempty"`
	ChangeID string `json:"change_id,omitempty"`
	Dirty    bool   `json:"dirty,omitempty"`
}

// InstanceView is the trimmed Launch.
type InstanceView struct {
	ID                int64  `json:"id"`
	CampaignID        *int64 `json:"campaign_id,omitempty"`
	Status            string `json:"status"`          // authoritative launch lifecycle status
	ActivityStatus    string `json:"activity_status"` // stable semantic refinement for live status surfaces
	Phase             string `json:"phase,omitempty"` // raw agent phase, for provenance and debugging
	Provider          string `json:"provider,omitempty"`
	GPUSpec           string `json:"gpu_spec,omitempty"`
	GPUDisplay        string `json:"gpu_display,omitempty"`
	NumGPUs           int    `json:"num_gpus,omitempty"`
	CostPerHourCents  int    `json:"cost_per_hour_cents,omitempty"`
	CreatedAt         int64  `json:"created_at,omitempty"`
	LaunchedAt        *int64 `json:"launched_at,omitempty"`
	EndedAt           *int64 `json:"ended_at,omitempty"`
	GraceDeadline     *int64 `json:"grace_deadline,omitempty"`
	TerminationReason string `json:"termination_reason,omitempty"`
	TerminationDetail string `json:"termination_detail,omitempty"`
	Cordoned          bool   `json:"cordoned,omitempty"`
}

type AutopilotView struct {
	State          string `json:"state"` // "never", "idle", "running", "stale", "paused"
	Paused         bool   `json:"paused,omitempty"`
	PausedReason   string `json:"paused_reason,omitempty"`
	PassAgeSeconds int64  `json:"pass_age_seconds,omitempty"`
	LastSummary    string `json:"last_summary,omitempty"`
	LastError      string `json:"last_error,omitempty"`
	// LastErrorKind classifies LastError: "provider_unavailable",
	// "canceled" or "error". A crashed runner records no error; its state
	// reads "stale".
	LastErrorKind string `json:"last_error_kind,omitempty"`
	// ConsecutiveFailedPasses counts passes in a row that returned an error,
	// including the latest; 0 after a pass that returned none.
	ConsecutiveFailedPasses int `json:"consecutive_failed_passes,omitempty"`
}

// SnapshotOptions narrows the snapshot to a project.
type SnapshotOptions struct {
	Project string
}

// activeJobStatuses enumerates statuses we always include in the snapshot.
// Terminal jobs are dropped from the live snapshot but are surfaced via the
// delta if they transitioned within this tick.
var activeJobStatuses = []string{
	status.Queued, status.PendingPlacement, status.Starting, status.Running, status.Paused,
}

// BuildSnapshot reads the DB and assembles a Snapshot. It includes:
//   - active jobs (queued / running / starting / paused / pending_placement)
//   - all non-completed instances
//   - all active campaigns
//   - autopilot state
func BuildSnapshot(ctx context.Context, database *sql.DB, opts SnapshotOptions) (*Snapshot, error) {
	now := time.Now()
	snap := &Snapshot{
		Time:      now,
		Jobs:      make(map[int64]JobView),
		Instances: make(map[int64]InstanceView),
	}

	jobs, err := db.ListJobsByStatuses(database, activeJobStatuses, "", opts.Project, 0, nil, "unprocessed")
	if err != nil {
		return nil, fmt.Errorf("list jobs: %w", err)
	}
	if err := db.PopulateSubmitterSessions(database, jobs); err != nil {
		return nil, fmt.Errorf("load submitter sessions: %w", err)
	}
	instances, err := db.ListNonTerminalLaunches(database)
	if err != nil {
		return nil, fmt.Errorf("list launches: %w", err)
	}
	launchIDSet := make(map[int64]struct{}, len(jobs)+len(instances))
	for _, j := range jobs {
		if j != nil && j.LaunchID != nil && *j.LaunchID > 0 {
			launchIDSet[*j.LaunchID] = struct{}{}
		}
	}
	for _, inst := range instances {
		if inst != nil && inst.ID > 0 {
			launchIDSet[inst.ID] = struct{}{}
		}
	}
	launchIDs := make([]int64, 0, len(launchIDSet))
	for launchID := range launchIDSet {
		launchIDs = append(launchIDs, launchID)
	}
	liveByLaunch, err := db.GetLaunchLiveStates(database, launchIDs)
	if err != nil {
		return nil, fmt.Errorf("load launch live states: %w", err)
	}
	placementStatusByJob, err := jobview.PlacementStatusForJobs(database, jobs, now)
	if err != nil {
		return nil, fmt.Errorf("load placement status: %w", err)
	}
	namer := newDisplayNamer(database, jobs)
	admissionsKnown, gateUnknown, held := applyRecordedQueueAdmissions(database, jobs)
	for _, j := range jobs {
		view := jobToView(ctx, database, j, liveByLaunch, placementStatusByJob[j.ID], namer)
		if (!admissionsKnown || gateUnknown[j.ID]) && (view.QueueWait == string(jobview.QueueWaitAwaitingDispatch) || view.QueueWait == string(jobview.QueueWaitAwaitingStart)) {
			// Without a known gate observation, "not gated" is unknown.
			view.QueueWait = ""
		}
		if view.QueueWait == string(jobview.QueueWaitAwaitingStart) && !held[j.ID] {
			// Assignment, or a queued status set when the request was
			// published, does not show the target holds the job; only an
			// observation of the current attempt on the target does.
			view.QueueWait = string(jobview.QueueWaitAwaitingDispatch)
		}
		snap.Jobs[j.ID] = view
	}

	for _, inst := range instances {
		snap.Instances[inst.ID] = instanceToView(inst, liveByLaunch[inst.ID])
	}

	snap.Hosts = activeInventoryHostViews(database, jobs)

	apState, err := db.LoadAutopilotState(database)
	if err != nil {
		return nil, fmt.Errorf("load autopilot state: %w", err)
	}
	snap.Autopilot = autopilotToView(apState, now)

	return snap, nil
}

// applyRecordedQueueAdmissions sets each queued job's gate reason from the
// latest queue observation of its current attempt, as recorded by host sync.
// It reports false when the records could not be read.
func applyRecordedQueueAdmissions(database *sql.DB, jobs []*db.Job) (known bool, gateUnknown, held map[int64]bool) {
	admissions, err := db.LoadQueueAdmissions(database)
	if err != nil {
		slog.Warn("load queue admissions for activity snapshot", "component", "narrate", "error", err)
		return false, nil, nil
	}
	gateUnknown = map[int64]bool{}
	held = map[int64]bool{}
	for _, j := range jobs {
		if j == nil || j.LatestRunID == nil || j.QueueBlockedReason != "" {
			continue
		}
		admission, ok := admissions[j.ID]
		if !ok || admission.RunID != *j.LatestRunID {
			continue
		}
		held[j.ID] = true
		if !admission.Known {
			gateUnknown[j.ID] = true
			continue
		}
		j.QueueBlockedReason = admission.Reason
	}
	return true, gateUnknown, held
}

// activeInventoryHostViews reports, for the inventory hosts targeted by the
// snapshot's jobs, when every active-job status on the host was last
// observed. A failed read returns nil, which consumers treat as unknown rather
// than as fresh.
func activeInventoryHostViews(database *sql.DB, jobs []*db.Job) map[string]HostView {
	hosts := map[string]HostView{}
	for _, j := range jobs {
		if j != nil && j.TargetKind() == db.JobTargetInventoryHost && j.Host != "" {
			hosts[j.Host] = HostView{}
		}
	}
	if len(hosts) == 0 {
		return nil
	}
	syncTimes, err := db.LoadHostStatusSyncTimes(database)
	if err != nil {
		slog.Warn("load host status sync times for activity snapshot", "component", "narrate", "error", err)
		return nil
	}
	for host := range hosts {
		if syncedAt, ok := syncTimes[host]; ok && !syncedAt.IsZero() {
			hosts[host] = HostView{LastSyncedAt: syncedAt.Unix()}
		}
	}
	return hosts
}

func jobToView(ctx context.Context, database *sql.DB, j *db.Job, liveByLaunch map[int64]*db.LaunchLiveState, placementStatus jobview.PlacementStatus, namer *projectname.Namer) JobView {
	bucket := placementStatus.Bucket
	if bucket == "" {
		bucket = jobview.ClassifyBucket(j, jobview.ClassifyInput{})
	}
	view := JobView{
		ID:                 j.ID,
		Status:             j.Status,
		EffectiveStatus:    j.EffectiveStatus(),
		Host:               j.Host,
		Project:            j.Project,
		SubmitterSession:   j.SubmitterSession,
		Description:        j.EffectiveDescription(),
		Command:            truncateCommand(j.Command),
		CommandFull:        j.EffectiveCommand(),
		ExitCode:           j.ExitCode,
		StartTime:          j.StartTime,
		EndTime:            j.EndTime,
		StateSince:         jobStateSince(j, bucket, placementStatus.DisplayAt),
		LaunchID:           j.LaunchID,
		Tags:               append([]string(nil), j.Tags...),
		Attributes:         db.CloneJobAttributes(jobAttributeMap(j)),
		GPU:                jobGPUDisplay(j),
		GPUClass:           j.GPUClass,
		GPUMemGB:           cloneIntPtr(j.GPUMemGB),
		Source:             jobSourceView(j),
		PlacementBucket:    string(bucket),
		PlacementAt:        placementStatus.DisplayAt,
		PlacementReasons:   append([]string(nil), j.PlacementReasons...),
		QueueBlockedReason: j.QueueBlockedReason,
		QueueWait:          string(jobview.QueueWaitFor(j)),
		FailureReason:      j.FailureReason,
		ErrorMessage:       j.ErrorMessage,
		ProgressPct:        -1,
	}
	if s := blockreason.ForJob(j); s != nil {
		view.PlacementDiagnosis = s.Diagnosis
	}
	x := explain.ForJob(ctx, database, j, time.Now())
	view.Explanation = explain.SummaryLine(x)
	view.SuggestedAction = x.SuggestedAction
	if j.LaunchID != nil && liveByLaunch != nil {
		if live := liveByLaunch[*j.LaunchID]; live != nil && live.JobProgressID == j.ID && live.JobProgressPct >= 0 {
			view.ProgressPct = live.JobProgressPct
			view.ProgressPhase = live.JobProgressPhase
		}
	}
	if namer != nil {
		if name := namer.Name(j); name != "" && name != projectname.RealLabel(j) {
			view.ProjectDisplayName = name
		}
	}
	return view
}

// newDisplayNamer resolves project display names for one snapshot or listing.
// The daemon is long-running and the user may edit the config while it runs,
// so the config is read here, per call, and each project root once per call.
// A failed read degrades to no display names; it never fails the snapshot.
func newDisplayNamer(database *sql.DB, jobs []*db.Job) *projectname.Namer {
	if err := db.PopulateProjectRoots(database, jobs); err != nil {
		slog.Warn("load project roots for display names", "component", "narrate", "error", err)
	}
	var userNames map[string]string
	cfg, err := config.Load()
	if err != nil {
		slog.Warn("load user config for project display names", "component", "narrate", "error", err)
	} else if cfg != nil {
		userNames = cfg.ProjectShortNames
	}
	return projectname.NewNamer(userNames, config.ProjectShortName)
}

// jobAttributeMap returns the job's stored opaque client attributes, or nil.
func jobAttributeMap(j *db.Job) map[string]string {
	if j == nil || j.Metadata == nil {
		return nil
	}
	return j.Metadata.Attributes
}

func jobGPUDisplay(j *db.Job) string {
	if j == nil {
		return ""
	}
	if devices := j.GPUDevice(); devices != "" {
		return devices
	}
	return j.GPUClass
}

func jobSourceView(j *db.Job) *JobSourceView {
	if j == nil {
		return nil
	}
	view := &JobSourceView{WorkingDir: j.EffectiveWorkingDir()}
	if j.Metadata == nil || j.Metadata.Source == nil {
		if view.WorkingDir == "" {
			return nil
		}
		return view
	}
	source := j.Metadata.Source
	view.IdentityHash = source.Hash
	if source.Pin != nil {
		view.PinnedSnapshotHash = source.Pin.Hash
	}
	view.Roots = make([]JobSourceRootView, 0, len(source.Roots))
	for _, root := range source.Roots {
		out := JobSourceRootView{
			LocalPath:     root.LocalPath,
			MountBasename: root.MountBasename,
			MountRel:      root.MountRel,
			Origins:       append([]string(nil), root.Origins...),
			Hash:          root.Hash,
		}
		if root.VCS != nil {
			out.VCS = &JobVCSView{
				Type:     root.VCS.Type,
				Revision: root.VCS.Revision,
				ChangeID: root.VCS.ChangeID,
				Dirty:    root.VCS.Dirty,
			}
		}
		view.Roots = append(view.Roots, out)
	}
	return view
}

// jobStateSince returns the best authoritative timestamp for the current
// placement bucket. Unknown transition times stay omitted instead of being
// inferred from a timestamp with different semantics.
func jobStateSince(j *db.Job, bucket jobview.Bucket, placementAt int64) int64 {
	if j == nil {
		return 0
	}
	switch bucket {
	case jobview.BucketRunning:
		return j.StartTime
	case jobview.BucketPlacing, jobview.BucketLaunching, jobview.BucketQueued, jobview.BucketUnplaced:
		if placementAt > 0 {
			return placementAt
		}
		return j.QueuedAt
	case jobview.BucketCompletions, jobview.BucketFailures, jobview.BucketKilledCanceled:
		if j.EndTime != nil {
			return *j.EndTime
		}
	}
	return 0
}

func cloneIntPtr(v *int) *int {
	if v == nil {
		return nil
	}
	out := *v
	return &out
}

func instanceToView(c *db.Launch, live *db.LaunchLiveState) InstanceView {
	phase := ""
	if live != nil {
		phase = live.InstancePhase
	}
	return InstanceView{
		ID:                c.ID,
		CampaignID:        c.CampaignID,
		Status:            c.Status,
		ActivityStatus:    campaign.InstanceActivityStatus(c.Status, phase),
		Phase:             phase,
		Provider:          c.Provider,
		GPUSpec:           c.GPUSpec,
		GPUDisplay:        c.DisplayGPUBrief(),
		NumGPUs:           c.NumGPUs,
		CostPerHourCents:  c.CostPerHourCents,
		CreatedAt:         c.CreatedAt,
		LaunchedAt:        c.LaunchedAt,
		EndedAt:           c.EndedAt,
		GraceDeadline:     c.GraceDeadline,
		TerminationReason: c.TerminationReason,
		TerminationDetail: c.TerminationDetail,
		Cordoned:          c.Cordoned,
	}
}

func autopilotToView(s *db.AutopilotState, now time.Time) AutopilotView {
	v := AutopilotView{State: "never"}
	if s == nil {
		return v
	}
	v.Paused = s.Paused
	v.PausedReason = s.PausedReason
	v.LastSummary = s.LastPassSummary
	v.LastError = s.LastPassError
	v.LastErrorKind = s.LastPassErrorKind
	v.ConsecutiveFailedPasses = s.ConsecutiveFailedPasses
	const staleAfter = 5 * time.Minute
	switch {
	case s.Paused:
		v.State = "paused"
	case s.IsActive(now, staleAfter):
		v.State = "running"
	case s.IsStale(now, staleAfter):
		v.State = "stale"
	case s.LastPassFinishedAt.IsZero() && s.PassStartedAt.IsZero():
		v.State = "never"
	default:
		v.State = "idle"
	}
	if !s.PassStartedAt.IsZero() {
		v.PassAgeSeconds = int64(now.Sub(s.PassStartedAt) / time.Second)
	}
	return v
}

func truncateCommand(cmd string) string {
	cmd = strings.TrimSpace(cmd)
	const max = 200
	if len(cmd) <= max {
		return cmd
	}
	return cmd[:max] + "…"
}

// Delta describes transitions between two snapshots.
type Delta struct {
	JobAdded       []JobView        `json:"job_added,omitempty"`
	JobChanged     []JobChange      `json:"job_changed,omitempty"`
	JobRemoved     []int64          `json:"job_removed,omitempty"`  // raw IDs of jobs no longer in the active set
	JobFinished    []JobView        `json:"job_finished,omitempty"` // resolved terminal jobs (status, project, exit code populated)
	InstAdded      []InstanceView   `json:"instance_added,omitempty"`
	InstChanged    []InstanceChange `json:"instance_changed,omitempty"`
	InstRemoved    []int64          `json:"instance_removed,omitempty"`    // raw IDs of instances no longer in the active set
	InstTerminated []InstanceView   `json:"instance_terminated,omitempty"` // resolved terminal instances (TerminationReason/Detail populated)
	AutopilotOld   AutopilotView    `json:"autopilot_old"`
	AutopilotNew   AutopilotView    `json:"autopilot_new"`
}

type JobChange struct {
	Before JobView `json:"before"`
	After  JobView `json:"after"`
}

type InstanceChange struct {
	Before InstanceView `json:"before"`
	After  InstanceView `json:"after"`
}

// Empty reports whether the delta has nothing worth narrating.
func (d Delta) Empty() bool {
	return len(d.JobAdded) == 0 && len(d.JobChanged) == 0 && len(d.JobRemoved) == 0 && len(d.JobFinished) == 0 &&
		len(d.InstAdded) == 0 && len(d.InstChanged) == 0 && len(d.InstRemoved) == 0 && len(d.InstTerminated) == 0 &&
		!autopilotChangeNeedsNarration(d.AutopilotOld, d.AutopilotNew)
}

func autopilotChangeNeedsNarration(old, next AutopilotView) bool {
	if old.State == next.State {
		return false
	}
	return old.State == "paused" || next.State == "paused"
}

// ResolveRemovedInstances replaces the raw InstRemoved id list with
// resolved InstanceView entries (InstTerminated) by querying the DB. This
// surfaces termination_reason and termination_detail to the model so the
// causal link between an instance failure and a job requeue is explicit
// rather than something the model has to guess from sibling jobs'
// placement_blocked_reasons.
func (d *Delta) ResolveRemovedInstances(database *sql.DB) error {
	if len(d.InstRemoved) == 0 {
		return nil
	}
	launches, err := db.GetLaunchesByIDs(database, d.InstRemoved)
	if err != nil {
		return err
	}
	for _, id := range d.InstRemoved {
		if l, ok := launches[id]; ok {
			d.InstTerminated = append(d.InstTerminated, instanceToView(l, nil))
		}
	}
	d.InstRemoved = nil
	return nil
}

// ResolveRemovedJobs replaces the raw JobRemoved id list with resolved
// JobView entries (JobFinished) by querying the DB for each removed job's
// current row. Use this so the model sees terminal status transitions
// (e.g. "completed" / "failed") rather than an opaque "removed from active".
// ctx is the owning subscription's build context: the resolved views re-run
// the per-job explanation, which reads producer declarations, so the
// resolution must stop when the build is canceled.
func (d *Delta) ResolveRemovedJobs(ctx context.Context, database *sql.DB) error {
	if len(d.JobRemoved) == 0 {
		return nil
	}
	jobs, err := db.GetJobsByIDs(database, d.JobRemoved)
	if err != nil {
		return err
	}
	jobRows := make([]*db.Job, 0, len(jobs))
	for _, job := range jobs {
		jobRows = append(jobRows, job)
	}
	if err := db.PopulateSubmitterSessions(database, jobRows); err != nil {
		return fmt.Errorf("load submitter sessions: %w", err)
	}
	namer := newDisplayNamer(database, jobRows)
	for _, id := range d.JobRemoved {
		if j, ok := jobs[id]; ok {
			d.JobFinished = append(d.JobFinished, jobToView(ctx, database, j, nil, jobview.PlacementStatus{}, namer))
		}
	}
	d.JobRemoved = nil
	return nil
}

// AddRecentTerminalJobs adds terminal jobs that appeared since prev.Time but
// were not present in either snapshot. This catches short-lived jobs that start
// and finish between activity ticks. ctx is the owning subscription's build
// context and is observed by the underlying reads.
func (d *Delta) AddRecentTerminalJobs(ctx context.Context, database *sql.DB, prev *Snapshot, project string) error {
	if d == nil || prev == nil || prev.Time.IsZero() {
		return nil
	}
	jobs, err := db.ListRecentTerminalJobs(database, prev.Time.Unix())
	if err != nil {
		return err
	}
	if project != "" {
		jobs = db.FilterJobsByProject(jobs, project)
	}
	jobs = db.FilterJobsByTags(jobs, nil, "unprocessed")
	if err := db.PopulateSubmitterSessions(database, jobs); err != nil {
		return fmt.Errorf("load submitter sessions: %w", err)
	}
	namer := newDisplayNamer(database, jobs)
	seen := make(map[int64]struct{}, len(d.JobFinished)+len(d.JobChanged))
	for _, job := range d.JobFinished {
		seen[job.ID] = struct{}{}
	}
	for _, change := range d.JobChanged {
		seen[change.After.ID] = struct{}{}
	}
	for _, job := range jobs {
		if job == nil {
			continue
		}
		if _, ok := prev.Jobs[job.ID]; ok {
			continue
		}
		if _, ok := seen[job.ID]; ok {
			continue
		}
		d.JobFinished = append(d.JobFinished, jobToView(ctx, database, job, nil, jobview.PlacementStatus{}, namer))
		seen[job.ID] = struct{}{}
	}
	sortDelta(d)
	return nil
}

// DiffSnapshots computes the transitions from prev to next. A nil prev is
// treated as an empty snapshot (so the first tick is a single bulk-add).
func DiffSnapshots(prev, next *Snapshot) Delta {
	var d Delta
	if prev == nil {
		prev = &Snapshot{
			Jobs:      map[int64]JobView{},
			Instances: map[int64]InstanceView{},
		}
	}
	d.AutopilotOld = prev.Autopilot
	d.AutopilotNew = next.Autopilot

	// Jobs
	for id, after := range next.Jobs {
		before, ok := prev.Jobs[id]
		if !ok {
			d.JobAdded = append(d.JobAdded, after)
			continue
		}
		if jobChanged(before, after) {
			d.JobChanged = append(d.JobChanged, JobChange{Before: before, After: after})
		}
	}
	for id := range prev.Jobs {
		if _, ok := next.Jobs[id]; !ok {
			d.JobRemoved = append(d.JobRemoved, id)
		}
	}

	// Instances
	for id, after := range next.Instances {
		before, ok := prev.Instances[id]
		if !ok {
			d.InstAdded = append(d.InstAdded, after)
			continue
		}
		if instChanged(before, after) {
			d.InstChanged = append(d.InstChanged, InstanceChange{Before: before, After: after})
		}
	}
	for id := range prev.Instances {
		if _, ok := next.Instances[id]; !ok {
			d.InstRemoved = append(d.InstRemoved, id)
		}
	}

	sortDelta(&d)
	return d
}

func jobChanged(a, b JobView) bool {
	if a.Status != b.Status {
		return true
	}
	if a.Host != b.Host {
		return true
	}
	if a.SubmitterSession != b.SubmitterSession {
		return true
	}
	if !equalIntPtr(a.ExitCode, b.ExitCode) {
		return true
	}
	if !equalInt64Ptr(a.LaunchID, b.LaunchID) {
		return true
	}
	if a.PlacementBucket != b.PlacementBucket {
		return true
	}
	if a.PlacementAt != b.PlacementAt {
		return true
	}
	return false
}

func instChanged(a, b InstanceView) bool {
	if a.Status != b.Status {
		return true
	}
	if a.ActivityStatus != b.ActivityStatus || a.Phase != b.Phase {
		return true
	}
	if a.TerminationReason != b.TerminationReason {
		return true
	}
	if a.Cordoned != b.Cordoned {
		return true
	}
	if !equalInt64Ptr(a.GraceDeadline, b.GraceDeadline) {
		return true
	}
	return false
}

func equalIntPtr(a, b *int) bool {
	switch {
	case a == nil && b == nil:
		return true
	case a == nil || b == nil:
		return false
	default:
		return *a == *b
	}
}

func equalInt64Ptr(a, b *int64) bool {
	switch {
	case a == nil && b == nil:
		return true
	case a == nil || b == nil:
		return false
	default:
		return *a == *b
	}
}

func sortDelta(d *Delta) {
	sort.Slice(d.JobAdded, func(i, j int) bool { return d.JobAdded[i].ID < d.JobAdded[j].ID })
	sort.Slice(d.JobChanged, func(i, j int) bool { return d.JobChanged[i].After.ID < d.JobChanged[j].After.ID })
	sort.Slice(d.JobRemoved, func(i, j int) bool { return d.JobRemoved[i] < d.JobRemoved[j] })
	sort.Slice(d.InstAdded, func(i, j int) bool { return d.InstAdded[i].ID < d.InstAdded[j].ID })
	sort.Slice(d.InstChanged, func(i, j int) bool { return d.InstChanged[i].After.ID < d.InstChanged[j].After.ID })
	sort.Slice(d.InstRemoved, func(i, j int) bool { return d.InstRemoved[i] < d.InstRemoved[j] })
	sort.Slice(d.JobFinished, func(i, j int) bool { return d.JobFinished[i].ID < d.JobFinished[j].ID })
}
