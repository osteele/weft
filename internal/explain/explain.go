package explain

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/osteele/weft/internal/blockkind"
	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/campaign"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/opsqueue"
	"github.com/osteele/weft/internal/placement"
	"github.com/osteele/weft/internal/queueblock"
)

const InventoryDispatchReplanThreshold = 10 * time.Minute

type Evidence struct {
	Label string
	Value string
}

type Option struct {
	Label  string
	Detail string
}

type Explanation struct {
	JobID             int64
	State             string
	PrimaryReason     string
	Evidence          []Evidence
	Options           []Option
	SuggestedAction   string
	Confidence        string
	AutoReplanAllowed bool
}

type DispatchBlock = db.DispatchRun

func ForJob(ctx context.Context, database *sql.DB, job *db.Job, now time.Time) Explanation {
	if now.IsZero() {
		now = time.Now()
	}
	if job == nil {
		return Explanation{}
	}
	queueblock.HydrateWaitingOnJobDependencyReasons(database, []*db.Job{job})
	display := queueblock.Display(job, nil)
	state := job.EffectiveStatus()
	reason := ""
	if display.Kind != "" {
		state = display.Status
		reason = display.Reason
	}
	x := Explanation{
		JobID:         job.ID,
		State:         state,
		PrimaryReason: reason,
		Confidence:    "medium",
	}
	if job.TargetDisplay() != "" {
		x.Evidence = append(x.Evidence, Evidence{Label: "target", Value: job.TargetDisplay()})
	}
	if job.QueuedAt > 0 && job.EffectiveStatus() == db.StatusQueued {
		x.Evidence = append(x.Evidence, Evidence{Label: "queued", Value: shortAge(now, time.Unix(job.QueuedAt, 0)) + " ago"})
	}
	if reason != "" {
		x.Evidence = append(x.Evidence, Evidence{Label: "blocker", Value: reason})
	}
	for i := len(job.PlacementReasons) - 1; i >= 0; i-- {
		recorded := strings.TrimSpace(job.PlacementReasons[i])
		if recorded == "" {
			continue
		}
		if blockkind.IsJobDependencyReason(recorded) && recorded != job.QueueBlockedReason {
			x.Evidence = append(x.Evidence, Evidence{Label: "recorded dependency wait", Value: recorded})
		}
		break
	}
	appendPlacementEvidence(database, job, &x)
	block, ok := LatestInventoryDispatchBlock(database, job, now)
	if block.LookupError != nil {
		x.Confidence = "low"
		x.PrimaryReason = "job is queued; dispatch history is unavailable"
		x.Evidence = append(x.Evidence, Evidence{Label: "dispatch", Value: "history unavailable: " + block.LookupError.Error()})
		x.SuggestedAction = "inspect daemon and queue runner state"
		// Unreadable dispatch history may hide a per-job blocker, which would
		// outrank the cordon, so a confirmed cordon is evidence here only.
		appendInventoryCordonEvidence(ctx, database, job, now, &x)
		return x
	}
	if ok {
		x.Confidence = "high"
		x.PrimaryReason = annotateDispatchBlock(block, now)
		kind := queueblock.ReasonKind(block.Detail)
		if display.Kind == "" {
			x.State = kind
		}
		x.Evidence = append(x.Evidence, Evidence{Label: "dispatch", Value: fmt.Sprintf("%s %s ago", block.Kind, shortAge(now, block.OccurredAt))})
		if observation := block.Backoff; observation != nil {
			x.Evidence = append(x.Evidence, Evidence{
				Label: "dispatch retry observation",
				Value: fmt.Sprintf("%s event #%d at %s: %q (recorded then; current countdown unknown)",
					observation.EventKind, observation.ID, time.Unix(observation.OccurredAt, 0).UTC().Format(time.RFC3339), observation.Detail),
			})
		}
		if block.RetryCount > 1 {
			x.Evidence = append(x.Evidence, Evidence{Label: "retries", Value: fmt.Sprintf("%d consecutive attempts", block.RetryCount)})
		}
		startedAt := block.FirstOccurredAt
		if startedAt.IsZero() {
			startedAt = block.OccurredAt
		}
		age := now.Sub(startedAt)
		if required := requiredCapabilities(job); len(required) > 0 && opsqueue.IsMissingRunnerCapabilityBlock(block.Detail) {
			alternatives, err := otherTargetsSatisfyingJob(ctx, database, job)
			x.Evidence = append(x.Evidence, Evidence{Label: "requires", Value: strings.Join(required, ", ")})
			switch {
			case err != nil:
				x.Options = append(x.Options,
					Option{Label: "wait", Detail: "keep retrying dispatch on " + job.TargetDisplay()},
				)
				x.Evidence = append(x.Evidence, Evidence{Label: "inventory", Value: "unavailable: " + err.Error()})
				x.SuggestedAction = "clear the dispatch block on " + job.TargetDisplay() +
					"; required capabilities follow the job to the unplaced pool, so replan can only reach hosts advertising them"
				return x
			case len(alternatives) == 0:
				x.Options = append(x.Options,
					Option{Label: "wait", Detail: "keep retrying dispatch on " + job.TargetDisplay()},
				)
				x.Evidence = append(x.Evidence, Evidence{Label: "capability alternatives", Value: "none in inventory"})
				x.SuggestedAction = "clear the dispatch block on " + job.TargetDisplay() +
					"; this job's required capabilities are not satisfied elsewhere"
				return x
			default:
				x.Evidence = append(x.Evidence, Evidence{
					Label: "capability alternatives",
					Value: strings.Join(alternatives, ", "),
				})
			}
		}
		x.Options = append(x.Options,
			Option{Label: "wait", Detail: "keep retrying dispatch on " + job.TargetDisplay()},
			Option{Label: "replan", Detail: "return the job to the unplaced pool for host or rental placement"},
		)
		if age >= InventoryDispatchReplanThreshold {
			x.SuggestedAction = fmt.Sprintf("replan: dispatch has been waiting for %s", shortDuration(age))
			x.AutoReplanAllowed = true
		} else {
			x.SuggestedAction = fmt.Sprintf("wait: auto-replan threshold is %s", InventoryDispatchReplanThreshold)
		}
		return x
	}
	if result := blockreason.Resolve(job, blockreason.Options{Compact: true}); result.Blocked {
		x.State = string(result.Kind)
		x.PrimaryReason = blockreason.DisplayReasonForKind(result.Kind, result.Reason)
		x.Confidence = "high"
		var producerWaitChain []queueblock.ProducerWait
		if chain := queueblock.TraceWaitingOnProducer(ctx, database, job); len(chain) > 0 {
			producerWaitChain = chain
			x.PrimaryReason = chain[0].Reason()
			appendProducerWaitEvidence(&x, chain)
		}
		if result.Source == blockreason.SourcePlacement {
			x.Evidence = append(x.Evidence, Evidence{Label: "placement", Value: result.Reason})
			if s := blockreason.ForJob(job); s.IsPlacementFailure() {
				for _, line := range s.DetailLines() {
					x.Evidence = append(x.Evidence, Evidence{Label: "avenue", Value: line})
				}
			}
		}
		x.Options = append(x.Options, Option{Label: "wait", Detail: "let the placement condition clear"})
		if job.TargetKind() != db.JobTargetUnplaced {
			x.Options = append(x.Options, Option{Label: "replan", Detail: "return the job to the unplaced pool"})
		}
		if len(producerWaitChain) > 1 {
			x.SuggestedAction = "inspect root producer"
		} else {
			x.SuggestedAction = "inspect blocker"
		}
		return x
	}
	if display.Kind != "" {
		x.Options = append(x.Options, Option{Label: "wait", Detail: "let the current queue or placement condition clear"})
		if job.TargetKind() != db.JobTargetUnplaced {
			x.Options = append(x.Options, Option{Label: "replan", Detail: "return the job to the unplaced pool"})
		}
		x.SuggestedAction = "inspect blocker"
		return x
	}
	switch job.EffectiveStatus() {
	case db.StatusQueued:
		x.PrimaryReason = queuedReason(job)
		x.SuggestedAction = queuedSuggestedAction(job)
		appendInventoryDispatchProgress(ctx, database, job, now, &x)
		// Reached only after this job's recorded blockers (dispatch block,
		// queue-block reason, placement blocker) were found absent, so a
		// confirmed host cordon never overwrites a more specific one.
		if hold, ok := appendInventoryCordonEvidence(ctx, database, job, now, &x); ok {
			x.State = queueblock.KindWaiting
			x.Confidence = "high"
			x.PrimaryReason = hold.Summary(now)
			x.Options = append(x.Options,
				Option{Label: "wait", Detail: "let the cordon on " + hold.Host + " lift"},
				Option{Label: "replan", Detail: "return the job to the unplaced pool to run elsewhere"},
			)
			x.SuggestedAction = "wait: policy hold until " + hold.Host + " is uncordoned; no manual retry or kill indicated"
		}
	case db.StatusPendingPlacement:
		x.PrimaryReason = "placement is in progress"
		x.SuggestedAction = "wait for placement to finish"
	case db.StatusStarting, db.StatusRunning:
		if job.EffectiveStatus() == db.StatusRunning {
			if event := latestUnattributableCompletion(ctx, database, job); event != nil {
				// Keep an unbound completion visible rather than implying
				// that either command execution or its gate is still live.
				x.State = "waiting"
				x.Confidence = "high"
				x.PrimaryReason = event.Detail
				x.Evidence = append(x.Evidence, Evidence{
					Label: "completion",
					Value: fmt.Sprintf("unattributable, first seen %s ago", shortAge(now, time.Unix(event.OccurredAt, 0))),
				})
				x.SuggestedAction = "inspect the job's attempts and the host's runner state; weft will not close an attempt it cannot identify"
				break
			}
		}
		if wait, ok := liveBenchmarkGateWait(database, job, now); ok {
			observed := wait.Observation
			if observed == "" {
				observed = "waiting for consecutive fresh idle samples (no blocker observed yet)"
			}
			remaining := time.Unix(wait.DeadlineUnix, 0).Sub(now).Round(time.Second)
			gate := "single-job benchmark idle admission"
			if target := strings.TrimSpace(job.TargetDisplay()); target != "" {
				gate += " on " + target
			}
			x.PrimaryReason = fmt.Sprintf("benchmark GPU idle admission (last reported): %s", observed)
			x.Evidence = append(x.Evidence,
				Evidence{Label: "gate", Value: gate},
				Evidence{Label: "source", Value: fmt.Sprintf("R2 phase for instance wi%d, physical run %d", *job.LaunchID, wait.RunID)},
				Evidence{Label: "observed", Value: observed},
				Evidence{Label: "admission budget", Value: fmt.Sprintf("expires in %s; the wait stays bounded", remaining)},
			)
			x.SuggestedAction = "wait: the command starts when idle samples confirm, otherwise the attempt fails with the gate's terminal reason when the budget expires"
		} else if job.EffectiveStatus() == db.StatusStarting {
			x.PrimaryReason = "job is starting"
			x.SuggestedAction = "monitor startup"
		} else {
			x.PrimaryReason = "job is running"
			x.SuggestedAction = "monitor progress"
		}
	case db.StatusPaused:
		x.PrimaryReason = "job is paused"
		x.SuggestedAction = "resume, retry, or inspect the job"
	case db.StatusCompleted:
		x.PrimaryReason = "job completed"
		x.SuggestedAction = "inspect outputs"
	case db.StatusFailed, db.StatusDead:
		x.PrimaryReason = firstNonEmpty(job.FailureReason, job.ErrorMessage, "job failed")
		if latestLaunchTerminatedWith(database, job, db.TerminationReasonDiskFull) {
			x.SuggestedAction = "inspect instance disk report; do not retry unchanged"
		} else if !db.IsInfraFailureReason(job.FailureReason) && mixedDeviceApplicationFailure(job.FailureReason, job.ErrorMessage) {
			x.Confidence = "high"
			x.PrimaryReason = firstNonEmpty(job.ErrorMessage, job.FailureReason)
			x.SuggestedAction = "application tensor/device placement failure; have the experiment owner correct placement before any qualified resubmission; do not retry unchanged"
		} else if failedLaunchDisposition(database, job) == db.FailureDispositionRetry {
			x.SuggestedAction = "inspect instance/environment evidence; any recovery must remain within existing retry, budget, and wall-time limits"
		} else {
			x.SuggestedAction = "inspect the recorded failure and logs; cause is unclassified, so do not retry or requeue unchanged work"
		}
	case db.StatusKilled:
		x.PrimaryReason = firstNonEmpty(job.FailureReason, job.ErrorMessage, "job was killed")
		x.SuggestedAction = "retry if the work is still needed"
	case db.StatusCanceled:
		x.PrimaryReason = firstNonEmpty(job.FailureReason, job.ErrorMessage, "job was canceled")
		x.SuggestedAction = "retry if the work is still needed"
	case db.StatusSkipped:
		x.PrimaryReason = firstNonEmpty(job.FailureReason, job.ErrorMessage, "job was skipped")
		x.SuggestedAction = "inspect dependencies or retry"
	case db.StatusDraft:
		x.PrimaryReason = "job is a draft and is not queued"
		x.SuggestedAction = "queue or edit the job"
	case "orphaned":
		x.PrimaryReason = firstNonEmpty(job.FailureReason, job.ErrorMessage, "latest attempt was orphaned from its execution target")
		x.SuggestedAction = "inspect instance history or retry"
	default:
		status := job.EffectiveStatus()
		if status == "" {
			status = "unknown"
		}
		x.PrimaryReason = fmt.Sprintf("job status is %s; no specific explanation is available", status)
		x.SuggestedAction = "inspect job and attempt history"
	}
	return x
}

// Missing dispatch history is not evidence of a busy or idle runner.
func appendInventoryDispatchProgress(ctx context.Context, database *sql.DB, job *db.Job, now time.Time, x *Explanation) {
	if database == nil || !job.HasInventoryHost() {
		return
	}
	floor := db.DispatchRunFloor(job)
	event, err := db.LatestLifecycleEvent(ctx, database, db.LifecycleEventFilter{
		JobID: job.ID, KindPrefix: "queue.dispatch.", Since: time.Unix(floor, 0),
	})
	if err != nil {
		x.Evidence = append(x.Evidence, Evidence{Label: "dispatch", Value: "history unavailable: " + err.Error()})
		x.Confidence = "low"
		x.PrimaryReason = "job is queued; dispatch history is unavailable"
		x.SuggestedAction = "inspect daemon and queue runner state"
		return
	}
	if event != nil {
		x.Evidence = append(x.Evidence, Evidence{
			Label: "dispatch",
			Value: fmt.Sprintf("%s at %s (%s ago)", event.EventKind, time.Unix(event.OccurredAt, 0).UTC().Format(time.RFC3339), now.Sub(time.Unix(event.OccurredAt, 0)).Round(time.Second)),
		})
		return
	}
	x.Evidence = append(x.Evidence, Evidence{Label: "dispatch", Value: "no dispatch activity recorded for this queue request; runner state is unknown"})
	if floor > 0 && now.Sub(time.Unix(floor, 0)) >= InventoryDispatchReplanThreshold {
		x.Confidence = "low"
		x.PrimaryReason = fmt.Sprintf("job is queued with no recorded dispatch activity for %s", now.Sub(time.Unix(floor, 0)).Round(time.Second))
		x.SuggestedAction = "inspect daemon and queue runner state"
	}
}

// InventoryCordonHold is a cordon persisted on the execution target of the
// inventory host a queued job is waiting to be dispatched to. It is a policy
// hold on the host, not dispatch progress and not daemon health.
type InventoryCordonHold struct {
	Host   string
	Reason string
	// Scheduled reports a live (not operator-tombstoned) cordon schedule
	// occurrence for the host.
	Scheduled bool
	// ScheduledEnd is when that occurrence releases this cordon; zero when
	// the schedule does not own it. It is the cordon's end only: not a
	// dispatch ETA, and it clears no other hold.
	ScheduledEnd time.Time
	// ScheduleErr is set when the schedule state could not be read: the
	// cordon is confirmed, whether it is scheduled is unknown.
	ScheduleErr error
}

// InventoryCordonHoldForJob reads persisted state only; it never contacts the
// host or the daemon. ok is true only when the host's execution-target row
// exists and is cordoned. ok false means no cordon is confirmed: the row is
// uncordoned, missing (unknown), or unreadable (err != nil). Callers must not
// render ok false as "not cordoned".
//
// Only jobs not yet on the host's runner queue are covered: the dispatch
// cordon gate leaves jobs already present in the runner untouched.
func InventoryCordonHoldForJob(ctx context.Context, database *sql.DB, job *db.Job, now time.Time) (InventoryCordonHold, bool, error) {
	if database == nil || job == nil || !job.HasInventoryHost() || job.EffectiveStatus() != db.StatusQueued {
		return InventoryCordonHold{}, false, nil
	}
	if job.LastSyncedStatus == db.StatusQueued {
		return InventoryCordonHold{}, false, nil
	}
	host := strings.TrimSpace(job.Host)
	if host == "" {
		return InventoryCordonHold{}, false, nil
	}
	// The cached read never writes, so it also works on read-only handles.
	targets, err := db.ListExecutionTargetsCached(database)
	if err != nil {
		return InventoryCordonHold{}, false, err
	}
	var target *db.ExecutionTarget
	for _, candidate := range targets {
		if candidate != nil && candidate.Kind == db.ExecutionTargetInventoryHost && candidate.Host == host {
			target = candidate
			break
		}
	}
	if target == nil || !target.Cordoned {
		return InventoryCordonHold{}, false, nil
	}
	hold := InventoryCordonHold{Host: host, Reason: strings.TrimSpace(target.CordonReason)}
	state, err := db.GetInventoryCordonScheduleState(ctx, database, host)
	switch {
	case err != nil:
		hold.ScheduleErr = err
	case state != nil && !state.Tombstone:
		hold.Scheduled = true
		// The schedule lifts only a cordon it applied and still owns; see
		// orchestration.restoreAndClearInventoryCordonSchedule.
		if state.Restore && state.Reason == target.CordonReason && state.End > now.Unix() {
			hold.ScheduledEnd = time.Unix(state.End, 0)
		}
	}
	return hold, true, nil
}

// Summary describes the hold for queue reasons and explanations.
func (h InventoryCordonHold) Summary(now time.Time) string {
	text := "host " + h.Host + " is cordoned"
	if h.Reason != "" {
		text += ": " + h.Reason
	} else {
		text += " (no reason recorded)"
	}
	if h.Scheduled {
		text += "; scheduled hold"
		if !h.ScheduledEnd.IsZero() {
			text += fmt.Sprintf(", cordon scheduled to end %s (in %s; cordon end only: not a dispatch ETA, and it clears no other hold)",
				h.ScheduledEnd.UTC().Format(time.RFC3339), shortDuration(h.ScheduledEnd.Sub(now)))
		}
	}
	return text + "; policy hold, not a dispatch delay or daemon problem"
}

// appendInventoryCordonEvidence records the host's persisted cordon state as
// evidence and reports whether the cordon is confirmed. An unreadable state
// is shown as unavailable, never as cordoned or uncordoned.
func appendInventoryCordonEvidence(ctx context.Context, database *sql.DB, job *db.Job, now time.Time, x *Explanation) (InventoryCordonHold, bool) {
	hold, ok, err := InventoryCordonHoldForJob(ctx, database, job, now)
	if err != nil {
		x.Evidence = append(x.Evidence, Evidence{Label: "cordon", Value: "state unavailable: " + err.Error()})
		return InventoryCordonHold{}, false
	}
	if !ok {
		return InventoryCordonHold{}, false
	}
	value := hold.Host + " cordoned"
	if hold.Reason != "" {
		value += ": " + hold.Reason
	}
	x.Evidence = append(x.Evidence, Evidence{Label: "cordon", Value: value})
	switch {
	case hold.ScheduleErr != nil:
		x.Evidence = append(x.Evidence, Evidence{Label: "cordon schedule", Value: "unavailable: " + hold.ScheduleErr.Error()})
	case !hold.ScheduledEnd.IsZero():
		x.Evidence = append(x.Evidence, Evidence{
			Label: "cordon schedule",
			Value: "cordon ends " + hold.ScheduledEnd.UTC().Format(time.RFC3339) + " (cordon end only; not a dispatch ETA)",
		})
	case hold.Scheduled:
		x.Evidence = append(x.Evidence, Evidence{Label: "cordon schedule", Value: "occurrence active; no scheduled release recorded for this cordon"})
	}
	return hold, true
}

func mixedDeviceApplicationFailure(values ...string) bool {
	for _, value := range values {
		text := strings.ToLower(value)
		if strings.Contains(text, "expected all tensors to be on the same device") &&
			strings.Contains(text, "cuda") && strings.Contains(text, "cpu") &&
			strings.Contains(text, "at least two devices") {
			return true
		}
	}
	return false
}

// failedLaunchDisposition trusts only a positively recorded retryable launch
// termination or a typed infrastructure failure reason. An exit code alone is
// not evidence of a rental fault.
func failedLaunchDisposition(database *sql.DB, job *db.Job) db.FailureDisposition {
	if job == nil {
		return db.FailureDispositionStop
	}
	if db.IsInfraFailureReason(job.FailureReason) {
		return db.FailureDispositionRetry
	}
	if database == nil || job.LaunchID == nil {
		return db.FailureDispositionStop
	}
	launch, err := db.GetLaunch(database, *job.LaunchID)
	if err != nil || launch == nil {
		return db.FailureDispositionStop
	}
	attribution, disposition := db.ClassifyTermination(launch.TerminationReason)
	if attribution == db.FailureAttributionRental && disposition == db.FailureDispositionRetry {
		return disposition
	}
	return db.FailureDispositionStop
}

func latestLaunchTerminatedWith(database *sql.DB, job *db.Job, reason string) bool {
	if database == nil || job == nil || job.LaunchID == nil {
		return false
	}
	launch, err := db.GetLaunch(database, *job.LaunchID)
	if err != nil || launch == nil {
		return false
	}
	return launch.TerminationReason == reason
}

// liveBenchmarkGateWait reads a reported setup gate only when its job and
// physical run match the current attempt on a non-terminal launch and its
// admission deadline has not expired.
func liveBenchmarkGateWait(database *sql.DB, job *db.Job, now time.Time) (campaign.PhaseGateWait, bool) {
	if database == nil || job == nil || job.LaunchID == nil || *job.LaunchID <= 0 || job.LatestRunID == nil || *job.LatestRunID <= 0 {
		return campaign.PhaseGateWait{}, false
	}
	launch, err := db.GetLaunch(database, *job.LaunchID)
	if err != nil || launch == nil || db.IsTerminalLaunchStatus(launch.Status) {
		return campaign.PhaseGateWait{}, false
	}
	live, err := db.GetLaunchLiveState(database, *job.LaunchID)
	if err != nil || live == nil {
		return campaign.PhaseGateWait{}, false
	}
	verb, phaseJobID, ok := campaign.ParsePhaseJobID(live.InstancePhase)
	if !ok || phaseJobID != job.ID || verb != campaign.PhaseSetup {
		return campaign.PhaseGateWait{}, false
	}
	wait, ok := campaign.ParsePhaseGateWait(live.InstancePhase)
	if !ok || wait.Gate != campaign.PhaseGateBenchmarkGPUIdle || wait.RunID != *job.LatestRunID {
		return campaign.PhaseGateWait{}, false
	}
	if !time.Unix(wait.DeadlineUnix, 0).After(now) {
		return campaign.PhaseGateWait{}, false
	}
	return wait, true
}

func appendProducerWaitEvidence(x *Explanation, chain []queueblock.ProducerWait) {
	if x == nil || len(chain) == 0 {
		return
	}
	if len(chain) == 1 {
		return
	}
	for i := 1; i < len(chain); i++ {
		label := producerWaitEvidenceLabel("producer", chain[i])
		if i == len(chain)-1 {
			label = producerWaitEvidenceLabel("root", chain[i])
		}
		x.Evidence = append(x.Evidence, Evidence{Label: label, Value: chain[i].Reason()})
	}
	root := chain[len(chain)-1]
	x.Options = append(x.Options, Option{
		Label:  "root",
		Detail: "inspect " + ids.FormatJobID(root.ProducerID),
	})
}

func producerWaitEvidenceLabel(prefix string, wait queueblock.ProducerWait) string {
	if queueblock.ReasonKind(wait.Reason()) == queueblock.KindWaiting {
		return prefix + " wait"
	}
	return prefix + " blocker"
}

// appendPlacementEvidence adds a "placed" line explaining why a rental-instance
// job is on its instance (reused vs launched, and whether it is queued behind
// other jobs on a single-GPU box). The database read is skipped when database
// is nil so TUI render paths that pass nil pay no cost.
func appendPlacementEvidence(database *sql.DB, job *db.Job, x *Explanation) {
	if database == nil || job == nil || job.TargetKind() != db.JobTargetRentalInstance {
		return
	}
	decision, err := db.LatestPlacementDecisionForJob(database, job.ID)
	if err != nil || decision == nil {
		return
	}
	if summary := placementSummary(decision); summary != "" {
		x.Evidence = append(x.Evidence, Evidence{Label: "placed", Value: summary})
	}
	if len(decision.Details.Rejected) > 0 {
		x.Evidence = append(x.Evidence, Evidence{Label: "rejected", Value: strings.Join(decision.Details.Rejected, "; ")})
	}
}

func placementSummary(decision *db.JobPlacementDecision) string {
	det := decision.Details
	head := det.Instance
	if head == "" {
		head = decision.SelectedTarget
	}
	switch {
	case det.GPU != "" && det.CostPerHour != "":
		head = fmt.Sprintf("%s (%s, %s)", head, det.GPU, det.CostPerHour)
	case det.GPU != "":
		head = fmt.Sprintf("%s (%s)", head, det.GPU)
	}
	verb := "placed on"
	switch decision.SelectedKind {
	case "reuse-instance":
		verb = "reused"
	case "launch-instance", "cloud-offer":
		verb = "launched"
	}
	summary := strings.TrimSpace(verb + " " + head)
	if det.Why != "" {
		summary += " — " + det.Why
	}
	return summary
}

func queuedReason(job *db.Job) string {
	if job == nil {
		return "job is queued"
	}
	switch job.TargetKind() {
	case db.JobTargetUnplaced:
		return "awaiting placement"
	case db.JobTargetRentalInstance:
		return "waiting for assigned instance to start the job"
	case db.JobTargetInventoryHost:
		if target := strings.TrimSpace(job.TargetDisplay()); target != "" {
			return "waiting in queue on " + target
		}
		return "waiting in host queue"
	case db.JobTargetExternal:
		return "waiting for external executor"
	default:
		return "job is queued"
	}
}

func queuedSuggestedAction(job *db.Job) string {
	if job == nil {
		return "wait"
	}
	switch job.TargetKind() {
	case db.JobTargetUnplaced:
		return "wait for placement"
	case db.JobTargetRentalInstance:
		return "wait for instance startup or inspect instance"
	case db.JobTargetInventoryHost:
		return "wait for queue slot"
	case db.JobTargetExternal:
		return "inspect external executor"
	default:
		return "wait"
	}
}

// LatestInventoryDispatchBlock scopes dispatch evidence to the current queued
// inventory attempt. Callers must check LookupError even when the bool is false;
// an unreadable history is not confirmation that there is no blocker.
func LatestInventoryDispatchBlock(database *sql.DB, job *db.Job, now time.Time) (DispatchBlock, bool) {
	if database == nil || job == nil || !job.HasInventoryHost() || job.EffectiveStatus() != db.StatusQueued {
		return DispatchBlock{}, false
	}
	floor := db.DispatchRunFloor(job)
	return db.LatestDispatchDisplayRun(database, job.ID, floor, now)
}

// latestUnattributableCompletion returns the most recent
// EventQueueCompletionUnattributable for this job's current attempt, or nil.
// The sync pass records that event when a host reports a job finished and
// weft cannot tell which attempt ended; the job row stays non-terminal, so
// without this the only reading available to a user is a `running` status
// that will never resolve. The attempt floor keeps an event from a superseded
// attempt out of the current explanation.
func latestUnattributableCompletion(ctx context.Context, database *sql.DB, job *db.Job) *db.LifecycleEvent {
	if database == nil || job == nil {
		return nil
	}
	filter := db.LifecycleEventFilter{
		Kind:  db.EventQueueCompletionUnattributable,
		JobID: job.ID,
		Limit: 1,
	}
	if floor := db.DispatchRunFloor(job); floor > 0 {
		filter.Since = time.Unix(floor, 0)
	}
	event, err := db.LatestLifecycleEvent(ctx, database, filter)
	if err != nil {
		return nil
	}
	return event
}

func SummaryLine(x Explanation) string {
	if strings.TrimSpace(x.PrimaryReason) == "" {
		return ""
	}
	if x.State != "" {
		return x.State + ": " + x.PrimaryReason
	}
	return x.PrimaryReason
}

func DetailLines(x Explanation) []string {
	var lines []string
	if x.PrimaryReason != "" {
		lines = append(lines, "Why: "+x.PrimaryReason)
	}
	for _, ev := range x.Evidence {
		if ev.Label == "" || ev.Value == "" {
			continue
		}
		lines = append(lines, fmt.Sprintf("%s: %s", ev.Label, ev.Value))
	}
	for _, opt := range x.Options {
		if opt.Label == "" || opt.Detail == "" {
			continue
		}
		lines = append(lines, fmt.Sprintf("option %s: %s", opt.Label, opt.Detail))
	}
	if x.SuggestedAction != "" {
		lines = append(lines, "suggested: "+x.SuggestedAction)
	}
	return lines
}

func DiagnoseText(x Explanation) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Diagnosis for %s\n", ids.FormatJobID(x.JobID))
	if x.State != "" {
		fmt.Fprintf(&b, "State:      %s\n", x.State)
	}
	if x.PrimaryReason != "" {
		fmt.Fprintf(&b, "Why:        %s\n", x.PrimaryReason)
	}
	for _, ev := range x.Evidence {
		fmt.Fprintf(&b, "Evidence:   %s: %s\n", ev.Label, ev.Value)
	}
	if len(x.Options) > 0 {
		fmt.Fprintln(&b, "Options:")
		for _, opt := range x.Options {
			fmt.Fprintf(&b, "  %-8s %s\n", opt.Label, opt.Detail)
		}
	}
	if x.SuggestedAction != "" {
		fmt.Fprintf(&b, "Suggested:  %s\n", x.SuggestedAction)
	}
	if x.Confidence != "" {
		fmt.Fprintf(&b, "Confidence: %s\n", x.Confidence)
	}
	return strings.TrimRight(b.String(), "\n")
}

func annotateDispatchBlock(block DispatchBlock, now time.Time) string {
	reason := block.Detail
	if !block.OccurredAt.IsZero() {
		reason = fmt.Sprintf("[%s ago] %s", shortAge(now, block.OccurredAt), reason)
	}
	if block.RetryCount > 1 {
		reason = fmt.Sprintf("%s (retry #%d)", reason, block.RetryCount)
	}
	return reason
}

func shortAge(now, then time.Time) string {
	if now.IsZero() {
		now = time.Now()
	}
	if then.IsZero() {
		return "unknown"
	}
	return shortDuration(now.Sub(then))
}

func shortDuration(d time.Duration) string {
	if d < 0 {
		d = 0
	}
	switch {
	case d < time.Minute:
		return fmt.Sprintf("%ds", int(d.Seconds()))
	case d < time.Hour:
		return fmt.Sprintf("%dm", int(d.Minutes()))
	case d < 24*time.Hour:
		return fmt.Sprintf("%dh", int(d.Hours()))
	default:
		days := int(d.Hours()) / 24
		hours := int(d.Hours()) % 24
		if hours > 0 && days < 10 {
			return fmt.Sprintf("%dd%dh", days, hours)
		}
		return fmt.Sprintf("%dd", days)
	}
}

func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if strings.TrimSpace(value) != "" {
			return strings.TrimSpace(value)
		}
	}
	return ""
}

// requiredCapabilities returns the host capabilities a job declared.
func requiredCapabilities(job *db.Job) []string {
	if job == nil || job.Metadata == nil || job.Metadata.Agent == nil {
		return nil
	}
	return job.Metadata.Agent.RequiredCapabilities
}

func otherTargetsSatisfyingJob(ctx context.Context, database *sql.DB, job *db.Job) ([]string, error) {
	hosts, err := inventory.LoadHosts()
	if err != nil {
		return nil, fmt.Errorf("load host inventory: %w", err)
	}
	constraints := placement.ResolveConstraintsFromJob(job).Constraints
	var alternatives []string
	for _, host := range hosts {
		if strings.EqualFold(strings.TrimSpace(host.Name), strings.TrimSpace(job.Host)) {
			continue
		}
		verdict, err := placement.CheckHostConstraintsWithActiveJobsChecked(ctx, database, host, constraints)
		if err != nil {
			return nil, fmt.Errorf("check host %s constraints: %w", host.Name, err)
		}
		if verdict.Eligible {
			alternatives = append(alternatives, host.Name)
		}
	}
	return alternatives, nil
}
