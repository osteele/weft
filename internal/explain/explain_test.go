package explain

import (
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/blockreason"
	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/inventory"
	"github.com/osteele/weft/internal/queueblock"
)

func TestForJobDispatchCauseAndBackoffProvenance(t *testing.T) {
	const cause = "resolve --needs output/result.json:123: producer123 publication pending"
	const hostDeferral = "source sync deferred (host unreachable): host-alpha ssh timeout"
	const timer = "dispatch backoff: retrying in 42s"
	failure := db.LifecycleEvent{OccurredAt: 19_700, EventKind: db.EventQueueDispatchFailed, Detail: cause}
	backoff := db.LifecycleEvent{OccurredAt: 19_800, EventKind: db.EventQueueDispatchBackoff, Detail: timer}
	deferred := db.LifecycleEvent{OccurredAt: 19_900, EventKind: db.EventQueueDispatchDeferred, Detail: hostDeferral}
	success := db.LifecycleEvent{OccurredAt: 19_900, EventKind: db.EventQueueDispatchOK}
	newFailure := db.LifecycleEvent{OccurredAt: 19_900, EventKind: db.EventQueueDispatchFailed, Detail: "queue append: permission denied on host-alpha"}
	freshTimer := db.LifecycleEvent{OccurredAt: 19_850, EventKind: db.EventQueueDispatchBackoff, Detail: "dispatch backoff: retrying in 17s"}
	tieTimer := db.LifecycleEvent{OccurredAt: 19_700, EventKind: db.EventQueueDispatchBackoff, Detail: timer}
	tieSuccess := db.LifecycleEvent{OccurredAt: 19_800, EventKind: db.EventQueueDispatchOK}
	runnerFailure := db.LifecycleEvent{OccurredAt: 19_700, EventKind: db.EventQueueDispatchFailed, Detail: db.FailureReasonR2IsolatedSourceFetchFailed}

	for _, tt := range []struct {
		name       string
		events     []db.LifecycleEvent // insertion order deliberately differs from event time
		floor      int64
		wantReason string
		wantKind   string
		wantTimer  *db.LifecycleEvent
	}{
		{"cause plus backoff after laptop sleep", []db.LifecycleEvent{failure, backoff}, 19_000, cause, db.EventQueueDispatchFailed, &backoff},
		{"genuine host deferral replaces cause and timer", []db.LifecycleEvent{failure, backoff, deferred}, 19_000, hostDeferral, db.EventQueueDispatchDeferred, nil},
		{"success clears cause and timer", []db.LifecycleEvent{failure, backoff, success}, 19_000, "", db.EventQueueDispatchOK, nil},
		{"successor floor excludes all history", []db.LifecycleEvent{failure, backoff}, 19_900, "", "", nil},
		{"successor cause at exact floor", []db.LifecycleEvent{failure, newFailure, backoff}, 19_900, newFailure.Detail, db.EventQueueDispatchFailed, nil},
		{"imported old timer after deferral", []db.LifecycleEvent{failure, deferred, backoff}, 19_000, hostDeferral, db.EventQueueDispatchDeferred, nil},
		{"imported old timer after failure", []db.LifecycleEvent{failure, newFailure, backoff}, 19_000, newFailure.Detail, db.EventQueueDispatchFailed, nil},
		{"imported old timer after success", []db.LifecycleEvent{failure, success, backoff}, 19_000, "", db.EventQueueDispatchOK, nil},
		{"latest timer uses time before ID", []db.LifecycleEvent{failure, freshTimer, backoff}, 19_000, cause, db.EventQueueDispatchFailed, &freshTimer},
		{"same second timer after cause", []db.LifecycleEvent{failure, tieTimer}, 19_000, cause, db.EventQueueDispatchFailed, &tieTimer},
		{"same second cause after timer", []db.LifecycleEvent{tieTimer, failure}, 19_000, cause, db.EventQueueDispatchFailed, nil},
		{"same second success clears timer", []db.LifecycleEvent{failure, backoff, tieSuccess}, 19_000, "", db.EventQueueDispatchOK, nil},
		{"runner failure exception does not revive imported timer", []db.LifecycleEvent{runnerFailure, success, backoff}, 19_000, runnerFailure.Detail, db.EventQueueDispatchFailed, nil},
	} {
		t.Run(tt.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "python train.py", "queued", "A100")
			if err != nil {
				t.Fatal(err)
			}
			if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, 19_000, jobID); err != nil {
				t.Fatal(err)
			}
			if tt.floor > 19_000 {
				attemptID, err := db.CreateAttempt(database, jobID, "host-alpha", nil, db.StatusQueued)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE id = ?`, tt.floor, attemptID); err != nil {
					t.Fatal(err)
				}
			}
			var timerID int64
			for _, event := range tt.events {
				event.JobID = jobID
				if err := db.InsertLifecycleEvent(database, &event); err != nil {
					t.Fatal(err)
				}
				if tt.wantTimer != nil && event.EventKind == tt.wantTimer.EventKind && event.Detail == tt.wantTimer.Detail && event.OccurredAt == tt.wantTimer.OccurredAt {
					if err := database.QueryRow(`SELECT MAX(id) FROM lifecycle_events WHERE job_id = ?`, jobID).Scan(&timerID); err != nil {
						t.Fatal(err)
					}
				}
			}
			job, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			// No new observation after a day asleep: never refresh the countdown.
			x := ForJob(t.Context(), database, job, time.Unix(20_000, 0).Add(24*time.Hour))
			text := DiagnoseText(x)
			if tt.wantReason != "" {
				if !strings.Contains(x.PrimaryReason, tt.wantReason) || !strings.Contains(text, tt.wantReason) {
					t.Fatalf("lost current causal reason %q: %+v\n%s", tt.wantReason, x, text)
				}
			} else if strings.Contains(text, cause) || strings.Contains(text, hostDeferral) || x.AutoReplanAllowed {
				t.Fatalf("historical cause leaked into current diagnosis: %s", text)
			}
			if tt.wantReason != cause && strings.Contains(text, cause) {
				t.Fatalf("old failure masked newer transition: %s", text)
			}
			var retryEvidence, dispatchEvidence string
			for _, evidence := range x.Evidence {
				switch evidence.Label {
				case "dispatch retry observation":
					retryEvidence = evidence.Value
				case "dispatch":
					dispatchEvidence = evidence.Value
				}
			}
			if tt.wantKind != "" && !strings.Contains(dispatchEvidence, tt.wantKind) {
				t.Fatalf("wrong causal provenance: %s", text)
			}
			if tt.wantKind == "" && !strings.Contains(dispatchEvidence, "runner state is unknown") {
				t.Fatalf("missing history was not unknown: %s", text)
			}
			if tt.wantTimer == nil {
				if retryEvidence != "" || strings.Contains(text, "retrying in") {
					t.Fatalf("stale timer leaked: %s", text)
				}
			} else {
				for _, want := range []string{
					tt.wantTimer.Detail, fmt.Sprintf("%s event #%d at", db.EventQueueDispatchBackoff, timerID),
					time.Unix(tt.wantTimer.OccurredAt, 0).UTC().Format(time.RFC3339),
					"recorded then; current countdown unknown",
				} {
					if !strings.Contains(retryEvidence, want) || !strings.Contains(text, want) {
						t.Fatalf("missing timer provenance %q: %s", want, text)
					}
				}
				if strings.Contains(x.PrimaryReason, "retrying in") {
					t.Fatalf("timer replaced primary cause: %s", text)
				}
			}
			stored, err := db.GetJobByID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if stored.EffectiveStatus() != db.StatusQueued || job.EffectiveStatus() != db.StatusQueued {
				t.Fatal("diagnosis changed authoritative queued status")
			}
		})
	}
}

func TestForJobExplainsInventoryDispatchBlock(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp/project", "python train.py", "queued", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	now := time.Unix(20_000, 0)
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, now.Add(-time.Hour).Unix(), jobID); err != nil {
		t.Fatalf("set queued_at: %v", err)
	}
	for _, at := range []time.Time{now.Add(-20 * time.Minute), now.Add(-12 * time.Minute)} {
		if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
			OccurredAt: at.Unix(),
			EventKind:  db.EventQueueDispatchDeferred,
			JobID:      jobID,
			Detail:     "source sync deferred (host unreachable): ssh timeout",
		}); err != nil {
			t.Fatalf("InsertLifecycleEvent: %v", err)
		}
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	x := ForJob(t.Context(), database, job, now)
	if x.State != "waiting" {
		t.Fatalf("State = %q, want waiting", x.State)
	}
	if !x.AutoReplanAllowed {
		t.Fatal("AutoReplanAllowed = false, want true")
	}
	if !strings.Contains(x.PrimaryReason, "retry #2") {
		t.Fatalf("PrimaryReason = %q, want retry count", x.PrimaryReason)
	}
	if !strings.Contains(x.SuggestedAction, "replan") {
		t.Fatalf("SuggestedAction = %q, want replan", x.SuggestedAction)
	}
	if !strings.Contains(x.SuggestedAction, "waiting") {
		t.Fatalf("SuggestedAction = %q, want waiting wording", x.SuggestedAction)
	}
}

func TestForJobSourceSyncBlockWithRequiredCapabilityAllowsReplan(t *testing.T) {
	inventory.UseTestHosts(t)
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp/project", "python train.py", "queued", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobMetadata(database, jobID, &db.JobMetadata{
		Agent: &db.JobAgentMetadata{RequiredCapabilities: []string{"tool:agent-review"}},
	}); err != nil {
		t.Fatalf("SetJobMetadata: %v", err)
	}
	now := time.Unix(20_000, 0)
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, now.Add(-time.Hour).Unix(), jobID); err != nil {
		t.Fatalf("set queued_at: %v", err)
	}
	for _, at := range []time.Time{now.Add(-20 * time.Minute), now.Add(-12 * time.Minute)} {
		if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
			OccurredAt: at.Unix(),
			EventKind:  db.EventQueueDispatchDeferred,
			JobID:      jobID,
			Detail:     "source sync deferred (host unreachable): ssh timeout",
		}); err != nil {
			t.Fatalf("InsertLifecycleEvent: %v", err)
		}
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	x := ForJob(t.Context(), database, job, now)
	if !x.AutoReplanAllowed {
		t.Fatal("AutoReplanAllowed = false, want true")
	}
	if !hasOption(x, "replan") {
		t.Fatalf("Options missing replan: %+v", x.Options)
	}
}

// TestForJobExplainsSourceProvenanceMismatchAsDispatchBlock validates that a
// queued job whose latest dispatch failed with a source_provenance_mismatch
// reason surfaces that reason through explain.ForJob (Layer A+B). Without
// this wiring the diagnose surface falls back to the generic "job is queued
// / wait" reply that triggered the original bug report.
func TestForJobExplainsSourceProvenanceMismatchAsDispatchBlock(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp/project", "python train.py", "queued", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	now := time.Unix(20_000, 0)
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, now.Add(-2*time.Hour).Unix(), jobID); err != nil {
		t.Fatalf("set queued_at: %v", err)
	}
	reason := "source_provenance_mismatch: expected=991f6ad9, marker=d7531f4c"
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		OccurredAt: now.Add(-30 * time.Minute).Unix(),
		EventKind:  db.EventQueueDispatchFailed,
		JobID:      jobID,
		Detail:     reason,
	}); err != nil {
		t.Fatalf("InsertLifecycleEvent: %v", err)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	x := ForJob(t.Context(), database, job, now)
	if x.State != "blocked" {
		t.Fatalf("State = %q, want blocked", x.State)
	}
	if !strings.Contains(x.PrimaryReason, "source_provenance_mismatch") {
		t.Fatalf("PrimaryReason = %q, want source_provenance_mismatch", x.PrimaryReason)
	}
	if !strings.Contains(x.PrimaryReason, "expected=991f6ad9") {
		t.Fatalf("PrimaryReason = %q, want expected=991f6ad9", x.PrimaryReason)
	}
	var hasReplan bool
	for _, opt := range x.Options {
		if opt.Label == "replan" {
			hasReplan = true
			break
		}
	}
	if !hasReplan {
		t.Fatalf("Options missing 'replan' choice: %+v", x.Options)
	}
}

func TestForJobExplainsUnplacedPlacementReason(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "", "/tmp/project", "python train.py", "queued", "nvidia")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	reason := "planner: provider command timed out: vastai search offers timed out after 30s"
	if err := db.SetJobPlacementReasons(database, jobID, []string{
		"cloud instance 4087 failed (provider_timeout)",
		reason,
	}); err != nil {
		t.Fatalf("SetJobPlacementReasons: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	x := ForJob(t.Context(), database, job, time.Unix(20_000, 0))
	if x.State != "blocked" {
		t.Fatalf("State = %q, want blocked", x.State)
	}
	if x.PrimaryReason != reason {
		t.Fatalf("PrimaryReason = %q, want %q", x.PrimaryReason, reason)
	}
	if x.SuggestedAction != "inspect blocker" {
		t.Fatalf("SuggestedAction = %q, want inspect blocker", x.SuggestedAction)
	}
	if x.Confidence != "high" {
		t.Fatalf("Confidence = %q, want high", x.Confidence)
	}
}

func TestForJobExplainsQueuedRentalTarget(t *testing.T) {
	launchID := int64(4092)
	job := &db.Job{
		ID:       3390,
		Status:   db.StatusQueued,
		LaunchID: &launchID,
	}

	x := ForJob(t.Context(), nil, job, time.Unix(20_000, 0))
	if x.PrimaryReason != "waiting for assigned instance to start the job" {
		t.Fatalf("PrimaryReason = %q", x.PrimaryReason)
	}
	if x.SuggestedAction != "wait for instance startup or inspect instance" {
		t.Fatalf("SuggestedAction = %q", x.SuggestedAction)
	}
}

func TestForJobExplainsEveryLifecycleStatusHonestly(t *testing.T) {
	tests := []struct {
		status string
		reason string
		action string
	}{
		{db.StatusPendingPlacement, "placement is in progress", "wait for placement to finish"},
		{db.StatusStarting, "job is starting", "monitor startup"},
		{db.StatusRunning, "job is running", "monitor progress"},
		{db.StatusPaused, "job is paused", "resume, retry, or inspect the job"},
		{db.StatusCompleted, "job completed", "inspect outputs"},
		{db.StatusFailed, "job failed", "inspect the recorded failure and logs; cause is unclassified, so do not retry or requeue unchanged work"},
		{db.StatusDead, "job failed", "inspect the recorded failure and logs; cause is unclassified, so do not retry or requeue unchanged work"},
		{db.StatusKilled, "job was killed", "retry if the work is still needed"},
		{db.StatusCanceled, "job was canceled", "retry if the work is still needed"},
		{db.StatusSkipped, "job was skipped", "inspect dependencies or retry"},
		{db.StatusDraft, "job is a draft and is not queued", "queue or edit the job"},
		{"orphaned", "latest attempt was orphaned from its execution target", "inspect instance history or retry"},
		{"future_status", "job status is future_status; no specific explanation is available", "inspect job and attempt history"},
	}

	for _, tt := range tests {
		t.Run(tt.status, func(t *testing.T) {
			job := &db.Job{ID: 42, Host: "host-alpha", Status: tt.status}
			x := ForJob(t.Context(), nil, job, time.Unix(20_000, 0))
			if x.PrimaryReason != tt.reason {
				t.Fatalf("PrimaryReason = %q, want %q", x.PrimaryReason, tt.reason)
			}
			if x.SuggestedAction != tt.action {
				t.Fatalf("SuggestedAction = %q, want %q", x.SuggestedAction, tt.action)
			}
			if strings.Contains(x.PrimaryReason, "no blocker detected") {
				t.Fatalf("PrimaryReason makes a false no-blocker claim: %q", x.PrimaryReason)
			}
		})
	}
}

func TestForJobUsesRecordedTerminalReason(t *testing.T) {
	job := &db.Job{
		ID:            42,
		Host:          "host-alpha",
		Status:        db.StatusCanceled,
		FailureReason: db.FailureReasonCUDADriverTooOld,
	}
	x := ForJob(t.Context(), nil, job, time.Unix(20_000, 0))
	if x.PrimaryReason != db.FailureReasonCUDADriverTooOld {
		t.Fatalf("PrimaryReason = %q, want recorded reason", x.PrimaryReason)
	}
}

func TestForJobSuggestsDiskReportForDiskFullRental(t *testing.T) {
	database := db.SetupTestDB(t)
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed, db.TerminationReasonDiskFull); err != nil {
		t.Fatalf("UpdateLaunchStatus: %v", err)
	}
	jobID, err := db.RecordQueuedWithGPU(database, db.LaunchHost(launchID), "/tmp/project", "python train.py", "disk full victim", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, start_time = ?, end_time = ?, exit_code = ?, failure_reason = ?
		 WHERE job_id = ?`,
		db.StatusFailed, int64(100), int64(101), 2, "exit_2", jobID,
	); err != nil {
		t.Fatalf("set failed attempt: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	x := ForJob(t.Context(), database, job, time.Unix(20_000, 0))
	if x.SuggestedAction != "inspect instance disk report; do not retry unchanged" {
		t.Fatalf("SuggestedAction = %q", x.SuggestedAction)
	}
}

func TestForJobFailureActionsRequireCauseEvidence(t *testing.T) {
	t.Run("recorded mixed-device application failure", func(t *testing.T) {
		message := "RuntimeError: Expected all tensors to be on the same device, but found at least two devices, cuda:0 and cpu!"
		job := &db.Job{ID: 706, Status: db.StatusFailed, FailureReason: "exit_2", ErrorMessage: message}
		x := ForJob(t.Context(), nil, job, time.Unix(20_000, 0))
		if x.Confidence != "high" || x.PrimaryReason != message {
			t.Fatalf("mixed-device application failure misclassified: %+v", x)
		}
		if job.EffectiveStatus() != db.StatusFailed || job.FailureReason != "exit_2" || job.ErrorMessage != message {
			t.Fatalf("diagnosis changed recorded status or failure evidence: %+v", job)
		}
	})

	t.Run("rental recovery requires positive termination evidence", func(t *testing.T) {
		database := db.SetupTestDB(t)
		launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
		if err != nil {
			t.Fatal(err)
		}
		job := &db.Job{ID: 707, Status: db.StatusFailed, Host: db.LaunchHost(launchID), LaunchID: &launchID}
		if got := failedLaunchDisposition(database, job); got != db.FailureDispositionStop {
			t.Fatalf("unclassified running launch licenses recovery: %v", got)
		}
		if err := db.UpdateLaunchStatus(database, launchID, db.LaunchStatusFailed, db.TerminationReasonInfraFailure); err != nil {
			t.Fatal(err)
		}
		if got := failedLaunchDisposition(database, job); got != db.FailureDispositionRetry {
			t.Fatalf("recorded infrastructure termination lost recovery eligibility: %v", got)
		}
		if got := failedLaunchDisposition(nil, job); got != db.FailureDispositionStop {
			t.Fatalf("unavailable termination evidence licenses recovery: %v", got)
		}
	})
}

func TestForJobMixedDeviceEvidenceMustBeCompleteAndCurrent(t *testing.T) {
	t.Run("independent fields do not synthesize CUDA evidence", func(t *testing.T) {
		job := &db.Job{
			ID: 708, Status: db.StatusFailed, FailureReason: "cuda",
			ErrorMessage: "Expected all tensors to be on the same device, but found at least two devices, mps:0 and cpu!",
		}
		if x := ForJob(t.Context(), nil, job, time.Unix(20_000, 0)); x.Confidence == "high" {
			t.Fatalf("combined unrelated fields into a CUDA application diagnosis: %+v", x)
		}
	})
	t.Run("typed failure evidence outranks residual error text", func(t *testing.T) {
		reason := "infra_prewarm_download_failed"
		if !db.IsInfraFailureReason(reason) {
			t.Fatal("fixture must carry a recognized infrastructure reason")
		}
		job := &db.Job{
			ID: 709, Status: db.StatusFailed, FailureReason: reason,
			ErrorMessage: "Expected all tensors to be on the same device, but found at least two devices, cuda:0 and cpu!",
		}
		if x := ForJob(t.Context(), nil, job, time.Unix(20_000, 0)); x.PrimaryReason != reason || x.Confidence == "high" {
			t.Fatalf("overrode typed failure evidence with residual text: %+v", x)
		}
	})
}

func TestForJobShowsTransitiveProducerRootBlocker(t *testing.T) {
	database := db.SetupTestDB(t)
	if err := db.RecordQueuedWithGPUAndID(database, 300, "", "/tmp/root", "python root.py", "root producer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 300: %v", err)
	}
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	if err := db.SetJobLaunchID(database, 300, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	nowUnix := time.Unix(20_000, 0).Unix()
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ?`,
		db.StatusRunning, nowUnix-120, 300); err != nil {
		t.Fatalf("set root running: %v", err)
	}
	if err := db.RecordQueuedWithGPUAndID(database, 301, "", "/tmp/mid", "python mid.py", "intermediate", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 301: %v", err)
	}
	if err := db.SetJobNeeds(database, 301, []string{"output/root.pt:300"}); err != nil {
		t.Fatalf("SetJobNeeds 301: %v", err)
	}
	if err := db.RecordQueuedWithGPUAndID(database, 302, "", "/tmp/consumer", "python consumer.py", "consumer", ""); err != nil {
		t.Fatalf("RecordQueuedWithGPUAndID 302: %v", err)
	}
	if err := db.SetJobNeeds(database, 302, []string{"output/mid.pt:301"}); err != nil {
		t.Fatalf("SetJobNeeds 302: %v", err)
	}
	job, err := db.GetJobByID(database, 302)
	if err != nil || job == nil {
		t.Fatalf("GetJobByID(302): %v %v", job, err)
	}
	job.QueueBlockedReason = `waiting for "output/mid.pt" from wj301 (queued)`

	x := ForJob(t.Context(), database, job, time.Unix(20_000, 0))
	if x.PrimaryReason != `waiting for "output/mid.pt" from wj301 (queued)` {
		t.Fatalf("PrimaryReason = %q", x.PrimaryReason)
	}
	root, ok := evidenceValue(x, "root wait")
	if !ok {
		t.Fatalf("missing root wait evidence: %+v", x.Evidence)
	}
	if !strings.Contains(root, `waiting for "output/root.pt" from wj300 (running)`) {
		t.Fatalf("root wait = %q", root)
	}
	if x.SuggestedAction != "inspect root producer" {
		t.Fatalf("SuggestedAction = %q", x.SuggestedAction)
	}
}

func evidenceValue(x Explanation, label string) (string, bool) {
	for _, ev := range x.Evidence {
		if ev.Label == label {
			return ev.Value, true
		}
	}
	return "", false
}

func TestForJobShowsReusePlacement(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp/project", "python train.py", "queued", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if _, err := db.RecordPlacementDecision(database, db.PlacementDecision{
		JobID:          &jobID,
		DecisionKind:   "acted",
		Operation:      "autopilot_reuse",
		SelectedKind:   "reuse-instance",
		SelectedTarget: "wi4424",
		Details: db.PlacementDecisionDetails{
			Instance:        "wi4424",
			GPU:             "NVIDIA 48GB",
			ColocatedBehind: 1,
			Why:             "reused running instance (queued behind 1 job(s) on its GPU)",
		},
	}, nil); err != nil {
		t.Fatalf("RecordPlacementDecision: %v", err)
	}

	launchID := int64(4424)
	job := &db.Job{ID: jobID, Status: db.StatusQueued, LaunchID: &launchID}
	x := ForJob(t.Context(), database, job, time.Unix(20_000, 0))

	placed, ok := evidenceValue(x, "placed")
	if !ok {
		t.Fatalf("expected a 'placed' evidence line, got %+v", x.Evidence)
	}
	if !strings.Contains(placed, "reused wi4424") || !strings.Contains(placed, "queued behind 1") {
		t.Fatalf("placed evidence = %q", placed)
	}
}

func TestForJobPlacementEvidenceSkippedWithoutDB(t *testing.T) {
	launchID := int64(4424)
	job := &db.Job{ID: 3390, Status: db.StatusQueued, LaunchID: &launchID}
	// Nil database is the TUI render path; it must not query and must not panic.
	x := ForJob(t.Context(), nil, job, time.Unix(20_000, 0))
	if _, ok := evidenceValue(x, "placed"); ok {
		t.Fatalf("placed evidence must not appear when database is nil: %+v", x.Evidence)
	}
}

func TestForJobAutoReplanUsesStartOfDispatchBlockStreak(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp/project", "python train.py", "queued", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	now := time.Unix(20_000, 0)
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, now.Add(-time.Hour).Unix(), jobID); err != nil {
		t.Fatalf("set queued_at: %v", err)
	}
	for _, at := range []time.Time{now.Add(-20 * time.Minute), now.Add(-12 * time.Minute), now.Add(-3 * time.Minute)} {
		if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
			OccurredAt: at.Unix(),
			EventKind:  db.EventQueueDispatchDeferred,
			JobID:      jobID,
			Detail:     "source sync deferred (host unreachable): ssh timeout",
		}); err != nil {
			t.Fatalf("InsertLifecycleEvent: %v", err)
		}
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	x := ForJob(t.Context(), database, job, now)
	if !x.AutoReplanAllowed {
		t.Fatalf("AutoReplanAllowed = false, want true; suggested=%q", x.SuggestedAction)
	}
	if !strings.Contains(x.SuggestedAction, "replan") {
		t.Fatalf("SuggestedAction = %q, want replan", x.SuggestedAction)
	}
}

func TestLatestInventoryDispatchBlockClearedByOK(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp/project", "python train.py", "queued", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	now := time.Unix(20_000, 0)
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		OccurredAt: now.Add(-10 * time.Minute).Unix(),
		EventKind:  db.EventQueueDispatchFailed,
		JobID:      jobID,
		Detail:     "source sync failed",
	}); err != nil {
		t.Fatalf("InsertLifecycleEvent failed: %v", err)
	}
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		OccurredAt: now.Add(-5 * time.Minute).Unix(),
		EventKind:  db.EventQueueDispatchOK,
		JobID:      jobID,
	}); err != nil {
		t.Fatalf("InsertLifecycleEvent ok: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if _, ok := LatestInventoryDispatchBlock(database, job, now); ok {
		t.Fatal("LatestInventoryDispatchBlock ok = true, want false after dispatch ok")
	}
}

func TestLatestInventoryDispatchBlockR2PreflightFailureSurvivesOK(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueuedWithGPU(database, "cool30", "/tmp/project", "python train.py", "queued", "A100")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	now := time.Unix(20_000, 0)
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, now.Add(-1*time.Hour).Unix(), jobID); err != nil {
		t.Fatalf("set queued_at: %v", err)
	}
	detail := db.FailureReasonR2IsolatedSourceFetchFailed
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		OccurredAt: now.Add(-10 * time.Minute).Unix(),
		EventKind:  db.EventQueueDispatchFailed,
		JobID:      jobID,
		Detail:     detail,
	}); err != nil {
		t.Fatalf("InsertLifecycleEvent failed: %v", err)
	}
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		OccurredAt: now.Add(-5 * time.Minute).Unix(),
		EventKind:  db.EventQueueDispatchOK,
		JobID:      jobID,
	}); err != nil {
		t.Fatalf("InsertLifecycleEvent ok: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	block, ok := LatestInventoryDispatchBlock(database, job, now)
	if !ok {
		t.Fatal("LatestInventoryDispatchBlock ok = false, want R2 preflight blocker despite dispatch ok")
	}
	if block.Detail != detail {
		t.Fatalf("block.Detail = %q, want %q", block.Detail, detail)
	}
}

func TestQueuedDispatchEvidenceIsScopedToCurrentJobRequest(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Unix(20_000, 0)
	jobID, err := db.RecordQueued(database, "host-alpha", "/tmp", "echo work", "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, now.Add(-time.Hour).Unix(), jobID); err != nil {
		t.Fatal(err)
	}
	for _, event := range []db.LifecycleEvent{
		{JobID: jobID, OccurredAt: now.Add(-2 * time.Hour).Unix(), EventKind: db.EventQueueDispatchOK},
		{JobID: jobID + 1, OccurredAt: now.Unix(), EventKind: db.EventQueueDispatchOK},
	} {
		if err := db.InsertLifecycleEvent(database, &event); err != nil {
			t.Fatal(err)
		}
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	x := ForJob(t.Context(), database, job, now)
	if x.Confidence != "low" || x.AutoReplanAllowed || x.SuggestedAction == queuedSuggestedAction(job) {
		t.Fatalf("absence of current dispatch history was presented as a known queue wait: %+v", x)
	}
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		JobID: jobID, OccurredAt: now.Add(-time.Minute).Unix(), EventKind: db.EventQueueDispatchOK,
	}); err != nil {
		t.Fatal(err)
	}
	x = ForJob(t.Context(), database, job, now)
	found := false
	for _, evidence := range x.Evidence {
		if evidence.Label == "dispatch" && strings.Contains(evidence.Value, db.EventQueueDispatchOK) &&
			strings.Contains(evidence.Value, now.Add(-time.Minute).UTC().Format(time.RFC3339)) {
			found = true
		}
	}
	if !found || x.SuggestedAction != queuedSuggestedAction(job) {
		t.Fatalf("current successful dispatch was not distinguished from missing evidence: %+v", x)
	}
	if err := database.Close(); err != nil {
		t.Fatal(err)
	}
	x = ForJob(t.Context(), database, job, now)
	if x.Confidence != "low" || x.PrimaryReason == queuedReason(job) {
		t.Fatalf("failed history lookup asserted a known queue condition: %+v", x)
	}
}

// A running row that the sync pass has already refused to settle must not be
// explained as "job is running": the host says it finished, and weft declined
// to attribute the completion. Without this the condition was invisible to
// `weft status` and `weft diagnose`.
func TestForJobExplainsUnattributableCompletionOnRunningJob(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "cool30", "/tmp/project", "python train.py", "running")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.MarkQueuedJobRunning(database, jobID); err != nil {
		t.Fatalf("MarkQueuedJobRunning: %v", err)
	}
	now := time.Unix(20_000, 0)
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ?`, now.Add(-time.Hour).Unix(), jobID); err != nil {
		t.Fatalf("set queued_at: %v", err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}

	if x := ForJob(t.Context(), database, job, now); x.PrimaryReason != "job is running" {
		t.Fatalf("PrimaryReason = %q, want the plain running explanation before any refusal", x.PrimaryReason)
	}

	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{
		OccurredAt: now.Add(-30 * time.Minute).Unix(),
		EventKind:  db.EventQueueCompletionUnattributable,
		JobID:      jobID,
		Detail:     "host reports this job finished; the completion cannot be attributed to an attempt (runner published no run id and the job has 2 attempts)",
	}); err != nil {
		t.Fatalf("InsertLifecycleEvent: %v", err)
	}

	x := ForJob(t.Context(), database, job, now)
	if !strings.Contains(x.PrimaryReason, "cannot be attributed to an attempt") {
		t.Fatalf("PrimaryReason = %q, want the unattributable completion", x.PrimaryReason)
	}
	if x.State != "waiting" || x.Confidence != "high" {
		t.Fatalf("State=%q Confidence=%q, want waiting/high so status and diagnose surface it", x.State, x.Confidence)
	}
	if x.SuggestedAction == "monitor progress" {
		t.Fatalf("SuggestedAction = %q, want something other than monitoring a job the host says has finished", x.SuggestedAction)
	}
}

func TestDependencyCompletionSupersedesRecordedPlacementWait(t *testing.T) {
	for _, tt := range []struct {
		name         string
		allowFailure bool
		exit         int
		wantReady    bool
	}{
		{name: "strict success", exit: 0, wantReady: true},
		{name: "any failure", allowFailure: true, exit: 1, wantReady: true},
		{name: "strict failure remains gated", exit: 1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			inventory.UseTestHosts(t)
			database := db.SetupTestDB(t)
			parentID, err := db.RecordJobStarting(database, "host-alpha", "/tmp/producer", "produce", "parent")
			if err != nil {
				t.Fatal(err)
			}
			childID, err := db.RecordQueued(database, "", "/tmp/consumer", "consume", "child")
			if err != nil {
				t.Fatal(err)
			}
			spec := strconv.FormatInt(parentID, 10)
			if tt.allowFailure {
				spec += ":any"
			}
			oldReason, ready := queueblock.JobDependenciesSatisfied(database, queueblock.ParseJobDependencies(spec))
			if ready {
				t.Fatal("running parent unexpectedly admitted its consumer")
			}
			history := []string{"planner: earlier market rejection", oldReason}
			encoded, err := json.Marshal(history)
			if err != nil {
				t.Fatal(err)
			}
			structured := (&blockreason.Structured{Summary: oldReason}).Marshal()
			if _, err := database.Exec(`UPDATE jobs SET dep_spec = ?, placement_reasons = ?, placement_blocked = ? WHERE id = ?`,
				spec, string(encoded), structured, childID); err != nil {
				t.Fatal(err)
			}
			child, err := db.GetJobByID(database, childID)
			if err != nil {
				t.Fatal(err)
			}
			child.QueueBlockedReason = oldReason
			before := ForJob(t.Context(), database, child, time.Now())
			if before.State != "blocked" || before.PrimaryReason != oldReason {
				t.Fatalf("current unresolved parent was hidden: %+v", before)
			}
			if err := db.RecordCompletionByID(database, parentID, tt.exit, time.Now().Unix()); err != nil {
				t.Fatal(err)
			}
			after := ForJob(t.Context(), database, child, time.Now())
			currentReason, currentReady := queueblock.JobDependenciesSatisfied(database, queueblock.ParseJobDependencies(spec))
			if currentReady != tt.wantReady {
				t.Fatalf("dependency readiness=%v, want %v", currentReady, tt.wantReady)
			}
			if tt.wantReady {
				if after.State != db.StatusQueued || after.PrimaryReason == oldReason || blockreason.Resolve(child, blockreason.Options{}).Blocked {
					t.Fatalf("obsolete dependency wait became current again: %+v", after)
				}
				if blockreason.ForJob(child) != nil {
					t.Fatal("structured projection retained a superseded dependency diagnosis")
				}
			} else if after.State != "blocked" || after.PrimaryReason != currentReason {
				t.Fatalf("strict failure lost its current gate: %+v", after)
			}
			var recorded bool
			for _, evidence := range after.Evidence {
				if evidence.Label == "recorded dependency wait" && evidence.Value == oldReason {
					recorded = true
				}
			}
			if !recorded {
				t.Fatal("historical dependency observation lost its provenance")
			}
			stored, err := db.GetJobByID(database, childID)
			if err != nil {
				t.Fatal(err)
			}
			if stored.EffectiveStatus() != db.StatusQueued || stored.DepSpec != spec ||
				stored.PlacementBlockedJSON != structured || len(stored.PlacementReasons) != len(history) ||
				stored.PlacementReasons[len(history)-1] != oldReason {
				t.Fatal("read-only diagnosis changed authoritative status, ordering, or recorded history")
			}
		})
	}
}

func TestReplanPlacementResetsDisplayedDispatchDeferral(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "old-host", "/tmp/project", "echo queued", "queued")
	if err != nil {
		t.Fatal(err)
	}
	oldAt := time.Now().Add(-9 * time.Hour).Unix()
	if _, err := database.Exec(`UPDATE jobs SET created_at = ? WHERE id = ?`, oldAt-3600, jobID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET queued_at = ? WHERE job_id = ? AND end_time IS NULL`, oldAt, jobID); err != nil {
		t.Fatal(err)
	}
	if err := db.InsertLifecycleEvent(database, &db.LifecycleEvent{JobID: jobID, OccurredAt: oldAt, EventKind: db.EventQueueDispatchDeferred, Detail: "old-host has not published readable runner state; capabilities are unknown"}); err != nil {
		t.Fatal(err)
	}
	if err := db.MoveQueuedJobToUnplacedWithReason(database, jobID, "manual replan"); err != nil {
		t.Fatal(err)
	}
	assigned, err := db.AssignJobHost(database, jobID, "studio")
	if err != nil || !assigned {
		t.Fatalf("assign replanned job: assigned=%v err=%v", assigned, err)
	}
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if db.DispatchRunFloor(job) <= oldAt {
		t.Fatalf("dispatch floor = %d, want newer than old placement %d", db.DispatchRunFloor(job), oldAt)
	}
	block, ok := LatestInventoryDispatchBlock(database, job, time.Now())
	if ok || block.LookupError != nil {
		t.Fatalf("stale dispatch deferral survived placement reset: %+v, ok=%v", block, ok)
	}
}
