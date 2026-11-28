package cmd

import (
	"database/sql"
	"strings"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/ids"
)

// createInventoryRunningAheadPair queues a job beside a running peer on one
// inventory host, without a recorded admission reason for the queued job.
func createInventoryRunningAheadPair(t *testing.T, database *sql.DB) (aheadID, queuedID int64) {
	t.Helper()

	host := "host-alpha"
	aheadID, err := db.RecordQueuedWithGPU(database, host, "/tmp", "echo ahead", "ahead job", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU(ahead): %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, start_time = ? WHERE job_id = ? AND end_time IS NULL`,
		db.StatusRunning, time.Now().Unix(), aheadID); err != nil {
		t.Fatalf("set running attempt: %v", err)
	}
	queuedID, err = db.RecordQueuedWithGPU(database, host, "/tmp", "echo queued", "queued job", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU(queued): %v", err)
	}
	return aheadID, queuedID
}

func TestQueueAdmissionWithoutPerJobReasonDoesNotInferPeerBlock(t *testing.T) {
	database := db.SetupTestDB(t)
	aheadID, queuedID := createInventoryRunningAheadPair(t, database)
	job, err := db.GetJobByID(database, queuedID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	job.LastSyncedStatus = db.StatusQueued

	peer := ids.FormatJobID(aheadID)
	reason := queueReasonSummary(t.Context(), database, job)
	action := queuedAction(t.Context(), database, job)
	for _, text := range []string{reason, action} {
		if strings.Contains(text, peer) || strings.Contains(text, "behind") {
			t.Fatalf("unknown admission was attributed to peer %s: %q", peer, text)
		}
	}
	if reason != "waiting for assigned target to start the job" {
		t.Fatalf("queue reason = %q, want neutral queued status", reason)
	}
	if !strings.HasPrefix(action, "wait; no manual retry or kill indicated") {
		t.Fatalf("action = %q, want neutral wait", action)
	}
}

func TestQueueAdmissionUsesPerJobBlockerWithoutPeerAttribution(t *testing.T) {
	database := db.SetupTestDB(t)
	aheadID, queuedID := createInventoryRunningAheadPair(t, database)
	job, err := db.GetJobByID(database, queuedID)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}
	job.LastSyncedStatus = db.StatusQueued
	job.QueueBlockedReason = "remote publication failed: ssh timeout"

	peer := ids.FormatJobID(aheadID)
	reason := queueReasonSummary(t.Context(), database, job)
	action := queuedAction(t.Context(), database, job)
	for _, text := range []string{reason, action} {
		if !strings.Contains(text, "remote publication failed") {
			t.Fatalf("per-job blocker missing: %q", text)
		}
		if strings.Contains(text, peer) || strings.Contains(text, "behind") {
			t.Fatalf("per-job blocker was supplemented with unsupported peer attribution: %q", text)
		}
	}
}

func TestQueuedActionPlainWaitWithoutPeer(t *testing.T) {
	database := db.SetupTestDB(t)
	id, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp", "echo hi", "queued job", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}

	want := "wait; no manual retry or kill indicated, monitor with weft status " +
		ids.FormatJobID(id) + " --wait"
	if got := queuedAction(t.Context(), database, job); got != want {
		t.Fatalf("action = %q, want %q", got, want)
	}
}

// Stale runner state preserves the age-qualified unknown diagnosis, but
// neither fresh nor stale peer rows establish this job's admission reason.
func TestQueueReasonSummaryDoesNotInferPeerFromPublication(t *testing.T) {
	now := time.Now()
	for _, tc := range []struct {
		name        string
		observedAgo time.Duration
		wantUnknown bool
	}{
		{name: "fresh publication is not per-job admission evidence", observedAgo: time.Minute},
		{name: "stale publication reports unknown", observedAgo: hostAgentRuntimeFreshness + time.Minute, wantUnknown: true},
		{name: "future-dated observation reports unknown", observedAgo: -time.Hour, wantUnknown: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			aheadID, queuedID := createInventoryRunningAheadPair(t, database)
			if err := db.RecordHostAgentRuntime(database, "host-alpha", "agent-v1", 1, now.Add(-tc.observedAgo)); err != nil {
				t.Fatalf("RecordHostAgentRuntime: %v", err)
			}
			job, err := db.GetJobByID(database, queuedID)
			if err != nil {
				t.Fatalf("GetJobByID: %v", err)
			}
			job.LastSyncedStatus = db.StatusQueued

			reason := queueReasonSummary(t.Context(), database, job)
			action := queuedAction(t.Context(), database, job)
			peer := ids.FormatJobID(aheadID)
			for _, text := range []string{reason, action} {
				if strings.Contains(text, peer) || strings.Contains(text, "behind") {
					t.Fatalf("peer row was treated as admission evidence: %q", text)
				}
			}
			if tc.wantUnknown {
				for _, text := range []string{reason, action} {
					if !strings.Contains(text, "host-alpha") || !strings.Contains(text, "unknown") {
						t.Fatalf("stale publication was not reported as unknown: %q", text)
					}
				}
			} else if strings.Contains(reason, "unknown") || reason != "waiting for assigned target to start the job" {
				t.Fatalf("fresh publication changed neutral queue reason: %q", reason)
			}
		})
	}
}

// A stopped daemon halts dispatch and ages the publication together, so for a
// job that has not reached the host's queue the unobserved-queue observation
// would displace the one cause an operator can act on.
func TestQueueReasonSummaryLeavesUndispatchedJobsToDispatchReasons(t *testing.T) {
	database := db.SetupTestDB(t)
	queuedID, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp", "echo queued", "queued job", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.RecordHostAgentRuntime(database, "host-alpha", "agent-v1", 1,
		time.Now().Add(-(hostAgentRuntimeFreshness + time.Hour))); err != nil {
		t.Fatalf("RecordHostAgentRuntime: %v", err)
	}
	job, err := db.GetJobByID(database, queuedID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	job.LastSyncedStatus = ""

	reason := queueReasonSummary(t.Context(), database, job)
	if strings.Contains(reason, "queue position") {
		t.Fatalf("undispatched job was told its queue position is unknown: %q", reason)
	}
	if !strings.Contains(reason, "daemon") {
		t.Fatalf("queue reason = %q, want the dispatch-side daemon reason", reason)
	}
}

// A per-job runner reason remains authoritative when the queue publication is
// stale; missing queue evidence does not erase it.
func TestQueueReasonSummaryKeepsRecordedBlockerWhilePublicationIsStale(t *testing.T) {
	database := db.SetupTestDB(t)
	aheadID, queuedID := createInventoryRunningAheadPair(t, database)
	if err := db.RecordHostAgentRuntime(database, "host-alpha", "agent-v1", 1,
		time.Now().Add(-(hostAgentRuntimeFreshness + time.Minute))); err != nil {
		t.Fatalf("RecordHostAgentRuntime: %v", err)
	}
	job, err := db.GetJobByID(database, queuedID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	job.LastSyncedStatus = db.StatusQueued
	job.QueueBlockedReason = "remote publication failed: ssh timeout"

	reason := queueReasonSummary(t.Context(), database, job)
	action := queuedAction(t.Context(), database, job)
	for _, text := range []string{reason, action} {
		if !strings.Contains(text, "remote publication failed") {
			t.Fatalf("stale publication suppressed the recorded blocker: %q", text)
		}
		if !strings.Contains(text, "unknown") {
			t.Fatalf("blocker dropped the unobserved-queue qualifier: %q", text)
		}
		if strings.Contains(text, ids.FormatJobID(aheadID)) {
			t.Fatalf("named a job ahead from an unobserved queue: %q", text)
		}
		if blockerAt, unknownAt := strings.Index(text, "remote publication failed"), strings.Index(text, "unknown"); unknownAt < blockerAt {
			t.Fatalf("unobserved-queue qualifier preceded the operative blocker: %q", text)
		}
	}
}

func TestQueueReasonSummaryUnplacedKeepsDiagnosePointer(t *testing.T) {
	// Guard: the blocker-first ordering is scoped to placed targets. An
	// unplaced job keeps the phrasing that points at weft diagnose.
	database := db.SetupTestDB(t)
	id, err := db.RecordQueuedWithGPU(database, "", "/tmp", "python train.py", "queued job", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	job.QueueBlockedReason = "no rental headroom; disk insufficient"

	want := "blocked: no rental headroom; disk insufficient - see weft diagnose job " + ids.FormatJobID(id)
	if got := queueReasonSummary(t.Context(), database, job); got != want {
		t.Fatalf("queue reason = %q, want %q", got, want)
	}
}

func TestRecordedBlockerEmptyForHealthyQueuedJob(t *testing.T) {
	// A job with nothing recorded must read as unblocked: a false
	// blocker here would hijack every healthy queue line.
	database := db.SetupTestDB(t)
	id, err := db.RecordQueuedWithGPU(database, "host-alpha", "/tmp", "echo hi", "queued job", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	job, err := db.GetJobByID(database, id)
	if err != nil {
		t.Fatalf("GetJob: %v", err)
	}

	if blocker := recordedBlocker(t.Context(), database, job); blocker != "" {
		t.Fatalf("recordedBlocker = %q for a healthy queued job, want empty", blocker)
	}
}
