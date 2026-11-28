package syncorch

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/osteele/weft/internal/db"
	"github.com/osteele/weft/internal/r2"
	"github.com/osteele/weft/internal/r2keys"
	"github.com/osteele/weft/internal/status"
	"github.com/osteele/weft/internal/telemetryarchive"
)

func TestRecordCloudDownloadObservationUsesAgentPrewarmMetrics(t *testing.T) {
	database := db.SetupTestDB(t)
	bytes := int64(600_000_000)
	durationMS := int64(3000)
	recordCloudDownloadObservation(database, "vastai", "Sichuan", &db.JobPhaseTimings{
		HFPrewarmDownloadedBytes: &bytes,
		HFPrewarmDurationMS:      &durationMS,
	})

	var gotBytes, gotDurationMS int64
	var gotSource, gotDest string
	if err := database.QueryRow(`SELECT source_key, dest_key, bytes_transferred, duration_ms FROM transfer_observations`).Scan(
		&gotSource, &gotDest, &gotBytes, &gotDurationMS,
	); err != nil {
		t.Fatal(err)
	}
	if gotSource != "hf" || gotDest != "cloud:vastai:Sichuan" || gotBytes != bytes || gotDurationMS != durationMS {
		t.Fatalf("observation = (%q, %q, %d, %d), want (hf, cloud:vastai:Sichuan, %d, %d)",
			gotSource, gotDest, gotBytes, gotDurationMS, bytes, durationMS)
	}
}

func TestRecordCloudDownloadObservationSkipsCachedPrewarm(t *testing.T) {
	database := db.SetupTestDB(t)
	bytes := int64(0)
	durationMS := int64(3000)
	recordCloudDownloadObservation(database, "vastai", "Sichuan", &db.JobPhaseTimings{
		HFPrewarmDownloadedBytes: &bytes,
		HFPrewarmDurationMS:      &durationMS,
	})

	var count int
	if err := database.QueryRow(`SELECT COUNT(*) FROM transfer_observations`).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatalf("observation count = %d, want 0 for a cache hit", count)
	}
}

func TestListCloudAttemptSyncCandidates_AttemptScopedAndTimeBounded(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Unix(time.Now().Unix(), 0)
	recent := now.Add(-routineCompletionBackfillLookback / 2).Unix()
	cutoff := now.Add(-routineCompletionBackfillLookback).Unix()
	historical := now.Add(-2 * routineCompletionBackfillLookback).Unix()

	liveQueuedJobID, liveQueuedRunID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	terminalQueuedJobID, _ := createPlacedCloudJob(t, database, db.LaunchStatusFailed)
	syncedCompletedJobID, syncedCompletedRunID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	recentIncompleteJobID, recentIncompleteRunID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	boundaryIncompleteJobID, boundaryIncompleteRunID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	historicalIncompleteJobID, historicalIncompleteRunID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	missingEndedAtJobID, missingEndedAtRunID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	recentUnknownEndJobID, recentUnknownEndRunID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	historicalUnknownEndJobID, historicalUnknownEndRunID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)

	setCloudLaunchTimestamps(t, database, liveQueuedJobID, historical, nil)
	setCloudLaunchTimestamps(t, database, terminalQueuedJobID, recent, &recent)
	setCloudLaunchTimestamps(t, database, syncedCompletedJobID, recent, &recent)
	setCloudLaunchTimestamps(t, database, recentIncompleteJobID, recent, &recent)
	setCloudLaunchTimestamps(t, database, boundaryIncompleteJobID, cutoff, &cutoff)
	setCloudLaunchTimestamps(t, database, historicalIncompleteJobID, historical, &historical)
	setCloudLaunchTimestamps(t, database, missingEndedAtJobID, historical, nil)
	setCloudLaunchTimestamps(t, database, recentUnknownEndJobID, recent, nil)
	setCloudLaunchTimestamps(t, database, historicalUnknownEndJobID, historical, nil)

	setCloudAttemptTerminal(t, database, syncedCompletedRunID, db.StatusCompleted, true)
	setCloudAttemptTerminal(t, database, recentIncompleteRunID, db.StatusCompleted, false)
	setCloudAttemptTerminal(t, database, boundaryIncompleteRunID, db.StatusCompleted, false)
	setCloudAttemptTerminal(t, database, historicalIncompleteRunID, db.StatusCompleted, false)
	setCloudAttemptTerminal(t, database, missingEndedAtRunID, db.StatusCompleted, false)
	setCloudAttemptTerminal(t, database, recentUnknownEndRunID, db.StatusCompleted, false)
	setCloudAttemptTerminal(t, database, historicalUnknownEndRunID, db.StatusCompleted, false)
	setCloudAttemptEndTime(t, database, recentUnknownEndRunID, 0)
	setCloudAttemptEndTime(t, database, historicalUnknownEndRunID, 0)

	candidates, err := listCloudAttemptSyncCandidates(database, now)
	if err != nil {
		t.Fatalf("listCloudAttemptSyncCandidates: %v", err)
	}
	got := make(map[int64]cloudAttemptSyncCandidate, len(candidates))
	for _, candidate := range candidates {
		got[candidate.JobID] = candidate
	}
	requireCandidate := func(jobID, runID int64) {
		t.Helper()
		candidate, ok := got[jobID]
		if !ok {
			t.Fatalf("job %d missing from candidates: %+v", jobID, candidates)
		}
		if candidate.RunID != runID {
			t.Fatalf("job %d run_id = %d, want %d", jobID, candidate.RunID, runID)
		}
	}
	requireExcluded := func(jobID int64) {
		t.Helper()
		if _, ok := got[jobID]; ok {
			t.Fatalf("job %d unexpectedly included in candidates: %+v", jobID, candidates)
		}
	}

	requireCandidate(liveQueuedJobID, liveQueuedRunID)
	requireCandidate(recentIncompleteJobID, recentIncompleteRunID)
	requireCandidate(boundaryIncompleteJobID, boundaryIncompleteRunID)
	requireCandidate(missingEndedAtJobID, missingEndedAtRunID)
	requireCandidate(recentUnknownEndJobID, recentUnknownEndRunID)
	requireExcluded(terminalQueuedJobID)
	requireCandidate(syncedCompletedJobID, syncedCompletedRunID)
	requireExcluded(historicalIncompleteJobID)
	requireExcluded(historicalUnknownEndJobID)
}

func TestLatePublicationRemainsInRoutineSyncUntilDrainIsObserved(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	setCloudAttemptTerminal(t, database, runID, db.StatusCompleted, true)
	assertIncluded := func(want bool) {
		t.Helper()
		candidates, err := listCloudAttemptSyncCandidates(database, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		included := false
		for _, candidate := range candidates {
			if candidate.JobID == jobID {
				included = true
				if candidate.RunID != runID {
					t.Fatalf("publication refresh targeted sibling %d instead of %d", candidate.RunID, runID)
				}
			}
		}
		if included != want {
			t.Fatalf("routine admission = %v, want %v; candidates=%+v", included, want, candidates)
		}
	}
	assertIncluded(true)
	state := &db.AttemptPublicationState{
		AttemptID: runID, JobID: jobID, Sequence: 1, ObservedAt: time.Now().Unix(),
		ExecutionState:         db.PublicationExecutionComplete,
		RequiredArtifactsState: db.PublicationStateReady,
		DrainState:             db.PublicationStatePending,
	}
	if _, err := db.UpsertAttemptPublicationState(database, state); err != nil {
		t.Fatal(err)
	}
	assertIncluded(true)
	state.Sequence++
	state.DrainState = db.PublicationStateReady
	if _, err := db.UpsertAttemptPublicationState(database, state); err != nil {
		t.Fatal(err)
	}
	assertIncluded(false)
}

func TestCompletionSettlementWaitsForObservedDrain(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	if job.LaunchID == nil || *job.LaunchID <= 0 {
		t.Fatalf("job launch ID = %v, want a positive ID", job.LaunchID)
	}
	launchID := sql.NullInt64{Int64: *job.LaunchID, Valid: true}

	deferSettlement, err := shouldDeferCompletionSettlement(database, runID, launchID)
	if err != nil || !deferSettlement {
		t.Fatalf("running legacy attempt defer = %v, err=%v; want true", deferSettlement, err)
	}

	if err := db.UpdateLaunchStatus(database, launchID.Int64, db.LaunchStatusCompleted); err != nil {
		t.Fatal(err)
	}
	deferSettlement, err = shouldDeferCompletionSettlement(database, runID, launchID)
	if err != nil || deferSettlement {
		t.Fatalf("terminal legacy attempt defer = %v, err=%v; want false", deferSettlement, err)
	}

	pending := &db.AttemptPublicationState{
		AttemptID: runID, JobID: jobID, Sequence: 1, ObservedAt: time.Now().Unix(),
		ExecutionState:         db.PublicationExecutionComplete,
		RequiredArtifactsState: db.PublicationStateReady,
		DrainState:             db.PublicationStatePending,
	}
	if _, err := db.UpsertAttemptPublicationState(database, pending); err != nil {
		t.Fatal(err)
	}
	deferSettlement, err = shouldDeferCompletionSettlement(database, runID, launchID)
	if err != nil || !deferSettlement {
		t.Fatalf("pending publication defer = %v, err=%v; want true", deferSettlement, err)
	}

	ready := *pending
	ready.Sequence = 2
	ready.ObservedAt++
	ready.DrainState = db.PublicationStateReady
	if _, err := db.UpsertAttemptPublicationState(database, &ready); err != nil {
		t.Fatal(err)
	}
	deferSettlement, err = shouldDeferCompletionSettlement(database, runID, launchID)
	if err != nil || deferSettlement {
		t.Fatalf("ready publication defer = %v, err=%v; want false", deferSettlement, err)
	}
}

func createPlacedCloudJob(t *testing.T, database *sql.DB, finalLaunchStatus string) (int64, int64) {
	t.Helper()
	launchID, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusRunning, Provider: "vastai"})
	if err != nil {
		t.Fatalf("CreateLaunch: %v", err)
	}
	jobID, err := db.RecordQueued(database, "", "/tmp/project", "python train.py", "test")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, launchID); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if finalLaunchStatus != db.LaunchStatusRunning {
		if err := db.UpdateLaunchStatus(database, launchID, finalLaunchStatus); err != nil {
			t.Fatalf("UpdateLaunchStatus(%s): %v", finalLaunchStatus, err)
		}
	}
	runID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID: %v", err)
	}
	return jobID, runID
}

func setCloudLaunchTimestamps(t *testing.T, database *sql.DB, jobID, createdAt int64, endedAt *int64) {
	t.Helper()
	var endedAtValue any
	if endedAt != nil {
		endedAtValue = *endedAt
	}
	if _, err := database.Exec(
		`UPDATE launches
		 SET created_at = ?, ended_at = ?
		 WHERE id = (SELECT launch_id FROM job_status WHERE id = ?)`,
		createdAt, endedAtValue, jobID,
	); err != nil {
		t.Fatalf("set launch timestamps for job %d: %v", jobID, err)
	}
}

func setCloudAttemptTerminal(t *testing.T, database *sql.DB, runID int64, jobStatus string, completeMetadata bool) {
	t.Helper()
	now := time.Now().Unix()
	var startTime any = int64(0)
	var endTime any = now
	var exitCode any = int64(0)
	var lastSyncedStatus any
	if completeMetadata {
		startTime = now - 60
		lastSyncedStatus = jobStatus
	}
	if _, err := database.Exec(
		`UPDATE job_attempts
		 SET status = ?, start_time = ?, end_time = ?, exit_code = ?, last_synced_status = ?
		 WHERE id = ?`,
		jobStatus, startTime, endTime, exitCode, lastSyncedStatus, runID,
	); err != nil {
		t.Fatalf("set terminal attempt: %v", err)
	}
}

func setCloudAttemptEndTime(t *testing.T, database *sql.DB, runID, endTime int64) {
	t.Helper()
	if _, err := database.Exec(
		`UPDATE job_attempts SET end_time = ? WHERE id = ?`,
		endTime, runID,
	); err != nil {
		t.Fatalf("set end time for attempt %d: %v", runID, err)
	}
}

// TestListCloudAttemptSyncCandidatesKeepsActiveAttemptsAtAnyAge pins the
// active-old eligibility boundary of the candidate-driven lookup: attempts
// still open on a live instance stay in the routine sync no matter how old
// the launch is, while a live attempt on a completed instance waits for the
// terminal-instance repair pass instead.
func TestListCloudAttemptSyncCandidatesKeepsActiveAttemptsAtAnyAge(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	ancient := now.Add(-45 * 24 * time.Hour).Unix()

	queuedID, queuedRun := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	setCloudLaunchTimestamps(t, database, queuedID, ancient, nil)
	runningID, runningRun := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	setCloudLaunchTimestamps(t, database, runningID, ancient, nil)
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, start_time = ? WHERE id = ?`,
		db.StatusRunning, ancient, runningRun,
	); err != nil {
		t.Fatal(err)
	}
	reconciledID, _ := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	setCloudLaunchTimestamps(t, database, reconciledID, ancient, &ancient)

	candidates, err := listCloudAttemptSyncCandidates(database, now)
	if err != nil {
		t.Fatalf("listCloudAttemptSyncCandidates: %v", err)
	}
	got := make(map[int64]cloudAttemptSyncCandidate, len(candidates))
	for _, candidate := range candidates {
		got[candidate.JobID] = candidate
	}
	for _, tc := range []struct {
		name   string
		jobID  int64
		runID  int64
		status string
	}{
		{"queued attempt on an ancient live launch", queuedID, queuedRun, db.StatusQueued},
		{"running attempt on an ancient live launch", runningID, runningRun, db.StatusRunning},
	} {
		candidate, ok := got[tc.jobID]
		if !ok {
			t.Fatalf("%s is missing from candidates: %+v", tc.name, candidates)
		}
		if candidate.RunID != tc.runID || candidate.Status != tc.status {
			t.Fatalf("%s: candidate = %+v, want run %d status %q", tc.name, candidate, tc.runID, tc.status)
		}
		if candidate.LaunchID <= 0 || candidate.LaunchStatus != db.LaunchStatusRunning {
			t.Fatalf("%s: launch binding = %+v, want a live running launch", tc.name, candidate)
		}
	}
	if _, ok := got[reconciledID]; ok {
		t.Fatalf("attempt on a completed ancient launch was selected: %+v", candidates)
	}
}

// TestListCloudAttemptSyncCandidatesJudgesEligibilityByTheAuthoritativeAttempt
// pins the authority boundary: a recently closed sibling attempt that was
// abandoned may add the job to the candidate superset, but eligibility and
// the reported run id follow only the authoritative attempt, so the
// abandoned-sibling job stays out while the identical job whose sibling is
// authoritative is checked with that sibling's run id.
func TestListCloudAttemptSyncCandidatesJudgesEligibilityByTheAuthoritativeAttempt(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	stale := now.Add(-routineCompletionBackfillLookback).Add(-time.Hour).Unix()
	recent := now.Add(-time.Hour).Unix()

	buildSibling := func(abandonSibling bool) (int64, int64, int64) {
		t.Helper()
		jobID, firstRun := createPlacedCloudJob(t, database, db.LaunchStatusFailed)
		// With no launch end recorded, the canonical COALESCE uses the
		// selected attempt's end time to decide this authority boundary.
		setCloudLaunchTimestamps(t, database, jobID, stale, nil)
		setCloudAttemptTerminal(t, database, firstRun, db.StatusCompleted, false)
		setCloudAttemptEndTime(t, database, firstRun, stale)
		var launchID int64
		if err := database.QueryRow(
			`SELECT launch_id FROM job_attempts WHERE id = ?`, firstRun,
		).Scan(&launchID); err != nil {
			t.Fatalf("lookup sibling launch: %v", err)
		}
		siblingRun, err := db.CreateAttempt(database, jobID, "", &launchID, db.StatusRunning)
		if err != nil {
			t.Fatalf("CreateAttempt: %v", err)
		}
		if _, err := database.Exec(
			`UPDATE job_attempts SET status = ?, end_time = ? WHERE id = ?`,
			db.StatusCompleted, recent, siblingRun,
		); err != nil {
			t.Fatal(err)
		}
		if abandonSibling {
			if err := db.AbandonAttempt(database, siblingRun, "test: superseded sibling", nil); err != nil {
				t.Fatalf("AbandonAttempt: %v", err)
			}
		}
		return jobID, firstRun, siblingRun
	}

	supersededID, _, supersededSibling := buildSibling(true)
	replacedID, _, replacedSibling := buildSibling(false)

	candidates, err := listCloudAttemptSyncCandidates(database, now)
	if err != nil {
		t.Fatalf("listCloudAttemptSyncCandidates: %v", err)
	}
	got := make(map[int64]cloudAttemptSyncCandidate, len(candidates))
	for _, candidate := range candidates {
		got[candidate.JobID] = candidate
	}
	if _, ok := got[supersededID]; ok {
		t.Fatalf("job with a stale authoritative attempt was selected via its abandoned sibling %d: %+v", supersededSibling, candidates)
	}
	candidate, ok := got[replacedID]
	if !ok {
		t.Fatalf("job whose authoritative attempt closed inside the lookback is missing: %+v", candidates)
	}
	if candidate.RunID != replacedSibling {
		t.Fatalf("candidate run id = %d, want the authoritative sibling %d", candidate.RunID, replacedSibling)
	}
	if candidate.Status != db.StatusCompleted || candidate.LaunchStatus != db.LaunchStatusFailed {
		t.Fatalf("candidate = %+v, want completed job on the failed launch", candidate)
	}
}

// TestListCloudAttemptSyncCandidatesDropsTombstonedRecentWork pins the
// tombstone boundary: a job whose launch and attempt are both recent enough
// to be candidates must still stay out once tombstoned.
func TestListCloudAttemptSyncCandidatesDropsTombstonedRecentWork(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	recent := now.Add(-time.Hour).Unix()

	liveID, liveRun := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	setCloudLaunchTimestamps(t, database, liveID, recent, &recent)
	setCloudAttemptTerminal(t, database, liveRun, db.StatusCompleted, false)

	tombstonedID, tombstonedRun := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	setCloudLaunchTimestamps(t, database, tombstonedID, recent, &recent)
	setCloudAttemptTerminal(t, database, tombstonedRun, db.StatusCompleted, false)
	if _, err := database.Exec(`UPDATE jobs SET tombstoned = 1 WHERE id = ?`, tombstonedID); err != nil {
		t.Fatal(err)
	}

	candidates, err := listCloudAttemptSyncCandidates(database, now)
	if err != nil {
		t.Fatalf("listCloudAttemptSyncCandidates: %v", err)
	}
	got := make(map[int64]cloudAttemptSyncCandidate, len(candidates))
	for _, candidate := range candidates {
		got[candidate.JobID] = candidate
	}
	if _, ok := got[liveID]; !ok {
		t.Fatalf("recent terminal job missing from candidates: %+v", candidates)
	}
	if _, ok := got[tombstonedID]; ok {
		t.Fatalf("tombstoned job was selected: %+v", candidates)
	}
}

// TestListCloudAttemptSyncCandidatesFollowsTargetBackedLaunchCustody pins the
// target-backed binding boundary: with the legacy attempt.launch_id cleared,
// candidacy and the reported launch must flow through the attempt's
// execution target, and a recent launch end keeps the terminal attempt in the
// routine lookback.
func TestListCloudAttemptSyncCandidatesFollowsTargetBackedLaunchCustody(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	recent := now.Add(-time.Hour).Unix()

	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	setCloudAttemptTerminal(t, database, runID, db.StatusCompleted, false)
	setCloudAttemptEndTime(t, database, runID, recent)
	setCloudLaunchTimestamps(t, database, jobID, recent, &recent)
	var launchID int64
	if err := database.QueryRow(
		`SELECT launch_id FROM job_attempts WHERE id = ?`, runID,
	).Scan(&launchID); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET launch_id = NULL WHERE id = ?`, runID); err != nil {
		t.Fatal(err)
	}

	candidates, err := listCloudAttemptSyncCandidates(database, now)
	if err != nil {
		t.Fatalf("listCloudAttemptSyncCandidates: %v", err)
	}
	for _, candidate := range candidates {
		if candidate.JobID != jobID {
			continue
		}
		if candidate.RunID != runID {
			t.Fatalf("candidate run id = %d, want %d", candidate.RunID, runID)
		}
		if candidate.LaunchID != launchID {
			t.Fatalf("candidate launch id = %d, want the target-backed launch %d", candidate.LaunchID, launchID)
		}
		return
	}
	t.Fatalf("target-backed job missing from candidates: %+v", candidates)
}

// TestListCloudAttemptSyncCandidatesKeepsUnknownPublicationEvidenceInRoutineSync
// pins the uncertain-publication boundary: a terminal attempt with complete
// execution metadata leaves the routine sync only when every publication
// facet carries positive evidence; an unknown facet (with its unknown
// reason) keeps the attempt checked until it settles.
func TestListCloudAttemptSyncCandidatesKeepsUnknownPublicationEvidenceInRoutineSync(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
	setCloudAttemptTerminal(t, database, runID, db.StatusCompleted, true)
	setCloudLaunchTimestamps(t, database, jobID, time.Now().Add(-time.Hour).Unix(), nil)

	included := func(want bool) {
		t.Helper()
		candidates, err := listCloudAttemptSyncCandidates(database, time.Now())
		if err != nil {
			t.Fatal(err)
		}
		found := false
		for _, candidate := range candidates {
			if candidate.JobID == jobID {
				found = true
				if candidate.RunID != runID {
					t.Fatalf("publication refresh targeted run %d instead of %d", candidate.RunID, runID)
				}
			}
		}
		if found != want {
			t.Fatalf("routine admission = %v, want %v; candidates = %+v", found, want, candidates)
		}
	}

	state := &db.AttemptPublicationState{
		AttemptID: runID, JobID: jobID, Sequence: 1, ObservedAt: time.Now().Unix(),
		ExecutionState:         db.PublicationExecutionComplete,
		RequiredArtifactsState: db.PublicationStateUnknown,
		DrainState:             db.PublicationStateReady,
		UnknownReason:          "sequence gap before artifact upload",
	}
	if _, err := db.UpsertAttemptPublicationState(database, state); err != nil {
		t.Fatal(err)
	}
	included(true)

	state.Sequence = 2
	state.RequiredArtifactsState = db.PublicationStateReady
	if _, err := db.UpsertAttemptPublicationState(database, state); err != nil {
		t.Fatal(err)
	}
	included(false)
}

func TestImportCloudTimeseriesFileUsesExplicitRunID(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "host1", "/tmp/project", "python train.py", "test")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning: %v", err)
	}
	firstRunID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID first: %v", err)
	}

	if err := db.RequeueByID(database, jobID); err != nil {
		t.Fatalf("RequeueByID: %v", err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatalf("UpdateQueuedToRunning second run: %v", err)
	}
	secondRunID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatalf("GetLatestAttemptID second: %v", err)
	}

	path := filepath.Join(t.TempDir(), "timeseries.jsonl")
	if err := os.WriteFile(path, []byte(`{"ts":5000,"cpu_pct":10}
`), 0o644); err != nil {
		t.Fatalf("write timeseries: %v", err)
	}

	if err := importCloudTimeseries(database, jobID, firstRunID, decodeCloudTimeseriesFile(t, path), "single", nil); err != nil {
		t.Fatalf("importCloudTimeseries: %v", err)
	}

	firstSamples, err := db.GetTimeseriesByRun(database, firstRunID)
	if err != nil {
		t.Fatalf("GetTimeseriesByRun first: %v", err)
	}
	if len(firstSamples) != 1 || firstSamples[0].Ts != 5000 {
		t.Fatalf("first run samples = %+v, want ts=5000", firstSamples)
	}
	secondSamples, err := db.GetTimeseriesByRun(database, secondRunID)
	if err != nil {
		t.Fatalf("GetTimeseriesByRun second: %v", err)
	}
	if len(secondSamples) != 0 {
		t.Fatalf("second run samples = %+v, want none", secondSamples)
	}
}

func TestImportCloudRichTelemetryKeepsHistoricalAttemptIsolated(t *testing.T) {
	for _, confirmed := range []bool{false, true} {
		t.Run(fmt.Sprintf("confirmed=%t", confirmed), func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, err := db.RecordQueued(database, "host-alpha", "/tmp/project", "python train.py", "test")
			if err != nil {
				t.Fatal(err)
			}
			if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
				t.Fatal(err)
			}
			firstRun, err := db.GetLatestAttemptID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			if err := db.RequeueByID(database, jobID); err != nil {
				t.Fatal(err)
			}
			if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
				t.Fatal(err)
			}
			currentRun, err := db.GetLatestAttemptID(database, jobID)
			if err != nil {
				t.Fatal(err)
			}
			currentTS := int64(10000)
			if confirmed {
				currentTS = 4000
			}
			if err := db.InsertTelemetrySamplesForRun(database, jobID, currentRun, []db.TelemetrySample{{
				Ts: currentTS, ElapsedS: 1, ProcRSSKB: 999,
			}}); err != nil {
				t.Fatal(err)
			}
			raw := []byte("{\"ts\":5000,\"elapsed_s\":1,\"proc_rss_kb\":42}\n{\"ts\":5001,\"elapsed_s\":2,\"proc_rss_kb\":43}\n")
			path := filepath.Join(t.TempDir(), "telemetry.jsonl")
			if err := os.WriteFile(path, raw, 0o600); err != nil {
				t.Fatal(err)
			}
			var receipt *telemetryarchive.Receipt
			if confirmed {
				published, err := telemetryarchive.Publish(context.Background(), telemetryarchive.NewMemoryStore(), jobID, firstRun, db.TelemetryRawKind, bytes.NewReader(raw), telemetryarchive.Expectation{})
				if err != nil {
					t.Fatal(err)
				}
				receipt = &published
			}
			if err := importCloudTelemetry(database, jobID, firstRun, decodeCloudTelemetryFile(t, path), receipt); err != nil {
				t.Fatal(err)
			}
			current, err := db.GetTelemetryByRun(database, currentRun)
			if err != nil || len(current) != 1 || current[0].Ts != currentTS || current[0].ProcRSSKB != 999 {
				t.Fatalf("delayed historical stream changed current attempt: %+v, %v", current, err)
			}
			rollup, err := db.GetRichTelemetryRollup(database, firstRun)
			if err != nil || rollup == nil || rollup.AttemptID != firstRun || rollup.SampleCount != 2 || rollup.TSMin != 5000 || rollup.TSMax != 5001 {
				t.Fatalf("historical rollup = %+v, %v", rollup, err)
			}
			historical, err := db.GetTelemetryByRun(database, firstRun)
			if err != nil {
				t.Fatal(err)
			}
			if confirmed {
				obj, err := db.GetRawTelemetryObject(database, firstRun, db.TelemetryRawKind)
				if err != nil || obj == nil || !obj.Durable() || len(historical) != 0 {
					t.Fatalf("confirmed historical custody: object=%+v rows=%+v err=%v", obj, historical, err)
				}
			} else if len(historical) != 2 || historical[0].ProcRSSKB != 42 || historical[1].ProcRSSKB != 43 {
				t.Fatalf("unconfirmed historical measurements = %+v", historical)
			}
		})
	}
}

// decodeCloudTimeseriesFile opens a downloaded bundle file and decodes it as
// the completion sweep does; the file stays open for the test.
func decodeCloudTimeseriesFile(t *testing.T, path string) *telemetryarchive.TimeseriesStream {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	stream, err := telemetryarchive.DecodeTimeseries(file)
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

func decodeCloudTelemetryFile(t *testing.T, path string) *telemetryarchive.RichStream {
	t.Helper()
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = file.Close() })
	stream, err := telemetryarchive.DecodeRich(file)
	if err != nil {
		t.Fatal(err)
	}
	return stream
}

// The completion sweep reads each bundle file once through an open reader:
// without R2 the decoded samples are still imported for exactly the named
// attempt and the relay is reported pending; a malformed file is neither
// imported nor relayed, so the bundle stays the retained source.
func TestRelayCloudBundleFilesImportDecodedSamplesAndRefuseMalformed(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, err := db.RecordQueued(database, "host1", "/tmp/project", "python train.py", "test")
	if err != nil {
		t.Fatal(err)
	}
	if err := db.UpdateQueuedToRunning(database, jobID); err != nil {
		t.Fatal(err)
	}
	runID, err := db.GetLatestAttemptID(database, jobID)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	richPath := filepath.Join(dir, "telemetry.jsonl")
	if err := os.WriteFile(richPath, []byte("{\"ts\":5000,\"elapsed_s\":1,\"proc_rss_kb\":42}\n{\"ts\":5001,\"elapsed_s\":2,\"proc_rss_kb\":43}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	preserveErr, importErr := relayCloudTelemetryFile(t.Context(), nil, database, jobID, runID, richPath)
	if !errors.Is(preserveErr, telemetryarchive.ErrPublicationUnverified) || importErr != nil {
		t.Fatalf("relay without R2 = preserve %v, import %v", preserveErr, importErr)
	}
	if rows, err := db.GetTelemetryByRun(database, runID); err != nil || len(rows) != 2 || rows[1].ProcRSSKB != 43 {
		t.Fatalf("decoded rich rows = %+v, %v", rows, err)
	}
	if obj, err := db.GetRawTelemetryObject(database, runID, db.TelemetryRawKind); err != nil || obj != nil {
		t.Fatalf("receipt without R2 = %+v, %v", obj, err)
	}

	seriesPath := filepath.Join(dir, "timeseries.jsonl")
	if err := os.WriteFile(seriesPath, []byte("{\"ts\":5000,\"cpu_pct\":10}\n{\"ts\":5001,\"cpu_pct\":\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	preserveErr, importErr = relayCloudTimeseriesFile(t.Context(), nil, database, jobID, runID, seriesPath, "single")
	if preserveErr != nil || !errors.Is(importErr, db.ErrMalformedTelemetryJSONL) {
		t.Fatalf("malformed bundle file = preserve %v, import %v", preserveErr, importErr)
	}
	if rows, err := db.GetTimeseriesByRun(database, runID); err != nil || len(rows) != 0 {
		t.Fatalf("rows imported from a malformed file = %+v, %v", rows, err)
	}
}

func TestMarkStartedJobFromMarkerClearsSatisfiedPendingStatus(t *testing.T) {
	database := db.SetupTestDB(t)

	jobID, err := db.RecordQueued(database, "studio", "/tmp/project", "python train.py", "test")
	if err != nil {
		t.Fatalf("RecordQueued: %v", err)
	}
	if err := db.SetPendingStatus(database, jobID, db.StatusQueued); err != nil {
		t.Fatalf("SetPendingStatus: %v", err)
	}

	const markerStartTime = int64(1760000000)
	if err := markStartedJobFromMarker(database, jobID, markerStartTime); err != nil {
		t.Fatalf("markStartedJobFromMarker: %v", err)
	}

	var (
		status           string
		pendingStatus    sql.NullString
		lastSyncedStatus sql.NullString
		startTime        sql.NullInt64
	)
	if err := database.QueryRow(
		`SELECT status, pending_status, last_synced_status, start_time
		 FROM job_attempts
		 WHERE job_id = ? ORDER BY attempt_number DESC LIMIT 1`,
		jobID,
	).Scan(&status, &pendingStatus, &lastSyncedStatus, &startTime); err != nil {
		t.Fatalf("query attempt: %v", err)
	}
	if status != db.StatusRunning {
		t.Fatalf("status = %q, want %q", status, db.StatusRunning)
	}
	if pendingStatus.Valid {
		t.Fatalf("pending_status = %q, want NULL", pendingStatus.String)
	}
	if !lastSyncedStatus.Valid || lastSyncedStatus.String != db.StatusRunning {
		t.Fatalf("last_synced_status = %v, want %q", lastSyncedStatus, db.StatusRunning)
	}
	if !startTime.Valid || startTime.Int64 != markerStartTime {
		t.Fatalf("start_time = %v, want %d", startTime, markerStartTime)
	}

	job, err := db.GetJobByID(database, jobID)
	if err != nil {
		t.Fatalf("GetJobByID: %v", err)
	}
	if job.EffectiveStatus() != db.StatusRunning {
		t.Fatalf("EffectiveStatus = %q, want %q", job.EffectiveStatus(), db.StatusRunning)
	}
}

type fakeMarkerWriter struct {
	keys []string
}

func (f *fakeMarkerWriter) PutMarker(_ context.Context, key string) error {
	f.keys = append(f.keys, key)
	return nil
}

// TestMarkRejectedCompletionProcessed_TransitionRejectionWritesMarker is a
// regression test for completions rejected by transition validation being
// re-read and re-rejected on every sync pass: the .processed marker must be
// written so the .complete marker is not reprocessed.
func TestMarkRejectedCompletionProcessed_TransitionRejectionWritesMarker(t *testing.T) {
	w := &fakeMarkerWriter{}
	rejection := fmt.Errorf("record completion: %w", &status.InvalidTransitionError{
		From:   status.Completed,
		To:     status.Failed,
		Reason: "no rule exists for this transition",
	})

	if !markRejectedCompletionProcessed(context.Background(), w, 42, 7, rejection) {
		t.Fatal("markRejectedCompletionProcessed = false, want true for transition-validation rejection")
	}
	want := r2keys.JobAttemptProcessed(42, 7)
	if len(w.keys) != 1 || w.keys[0] != want {
		t.Fatalf("PutMarker keys = %v, want [%s]", w.keys, want)
	}
}

func TestMarkRejectedCompletionProcessed_AbandonedAttemptWritesMarker(t *testing.T) {
	w := &fakeMarkerWriter{}
	rejection := fmt.Errorf("record completion: %w", db.ErrCloudCompletionAttemptAbandoned)

	if !markRejectedCompletionProcessed(context.Background(), w, 42, 7, rejection) {
		t.Fatal("markRejectedCompletionProcessed = false, want true for abandoned-attempt completion")
	}
	want := r2keys.JobAttemptProcessed(42, 7)
	if len(w.keys) != 1 || w.keys[0] != want {
		t.Fatalf("PutMarker keys = %v, want [%s]", w.keys, want)
	}
}

// TestMarkRejectedCompletionProcessed_TransientErrorLeavesMarkerUnprocessed
// verifies that transient errors (DB I/O, etc.) do NOT mark the completion
// processed, so a later sync pass can retry ingestion.
func TestMarkRejectedCompletionProcessed_TransientErrorLeavesMarkerUnprocessed(t *testing.T) {
	w := &fakeMarkerWriter{}
	if markRejectedCompletionProcessed(context.Background(), w, 42, 7, errors.New("database is locked")) {
		t.Fatal("markRejectedCompletionProcessed = true, want false for transient error")
	}
	if len(w.keys) != 0 {
		t.Fatalf("PutMarker keys = %v, want none", w.keys)
	}
}

// TestMarkRejectedCompletionProcessed_ChronologyConflictKeepsScopedCustody
// pins the disposition split: an attempt-scoped key whose payload provably
// contradicts the attempt keeps its custody — the attempt's own completion
// may still arrive at the same key, and consuming the marker would suppress
// exactly that completion.
func TestMarkRejectedCompletionProcessed_ChronologyConflictKeepsScopedCustody(t *testing.T) {
	w := &fakeMarkerWriter{}
	rejection := fmt.Errorf("record cloud job completion: %w", db.ErrCloudCompletionChronologyConflict)

	if markRejectedCompletionProcessed(context.Background(), w, 42, 7, rejection) {
		t.Fatal("markRejectedCompletionProcessed = true, want false for attempt-scoped chronology conflict")
	}
	if len(w.keys) != 0 {
		t.Fatalf("PutMarker keys = %v, want none (scoped custody must stay available)", w.keys)
	}
}

// TestMarkRejectedCompletionProcessed_ChronologyConflictSettlesIdentityLessKey
// pins the other half: an identity-less legacy key (runID<=0) carries no
// attempt identity the writer could ever attribute better, so the marker is
// settled instead of re-read and re-rejected forever.
func TestMarkRejectedCompletionProcessed_ChronologyConflictSettlesIdentityLessKey(t *testing.T) {
	w := &fakeMarkerWriter{}
	rejection := fmt.Errorf("record cloud job completion: %w", db.ErrCloudCompletionChronologyConflict)

	if !markRejectedCompletionProcessed(context.Background(), w, 42, 0, rejection) {
		t.Fatal("markRejectedCompletionProcessed = false, want true for identity-less chronology conflict")
	}
	want := r2keys.JobAttemptProcessed(42, 0)
	if len(w.keys) != 1 || w.keys[0] != want {
		t.Fatalf("PutMarker keys = %v, want [%s]", w.keys, want)
	}
}

// TestSyncCompletedJobAtRun_ChronologyConflictKeepsAttemptAndCustody is the
// consumer-level regression for the predecessor-completion misattribution
// incident: a completion marker without run identity (the compatibility path
// that hands the caller's selected runID to the DB writer) reports an end
// time that precedes the selected attempt's own positive start. The attempt
// row must keep its own facts, and the attempt-scoped .processed marker must
// not be written on the strength of foreign data. The identity-less key
// variant is settled, matching the unscoped compatibility contract.
func TestSyncCompletedJobAtRun_ChronologyConflictKeepsAttemptAndCustody(t *testing.T) {
	const markerBody = `{"schema_version":"weft.job-attempt-completion/v1","exit_code":0,"end_time":200,"worker_result":null}`

	for _, tc := range []struct {
		name          string
		keyRunID      int64
		wantProcessed bool
	}{
		{"attempt-scoped-key", 1, false},
		{"identity-less-key", 0, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
			// The selected attempt carries its own positive start and a
			// superseded outcome (the internal-sweep shape).
			if _, err := database.Exec(
				`UPDATE job_attempts SET status = ?, start_time = 300, cloud_outcome = ? WHERE id = ?`,
				db.StatusRunning, db.AttemptOutcomeSuperseded, runID,
			); err != nil {
				t.Fatalf("seed selected attempt: %v", err)
			}

			keyRunID := tc.keyRunID
			if keyRunID == 1 {
				keyRunID = runID
			}
			completePath := "/test-bucket/" + r2keys.JobAttemptComplete(jobID, keyRunID)
			processedPath := "/test-bucket/" + r2keys.JobAttemptProcessed(jobID, keyRunID)
			var putKeys []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == http.MethodGet && req.URL.Path == completePath:
					body := []byte(markerBody)
					w.Header().Set("Content-Length", strconv.Itoa(len(body)))
					_, _ = w.Write(body)
				case req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2":
					w.Header().Set("Content-Type", "application/xml")
					_, _ = io.WriteString(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>test-bucket</Name><Prefix></Prefix><KeyCount>0</KeyCount><IsTruncated>false</IsTruncated></ListBucketResult>`)
				case req.Method == http.MethodPut && req.URL.Path == processedPath:
					putKeys = append(putKeys, req.URL.Path)
					w.Header().Set("ETag", `"processed"`)
					w.WriteHeader(http.StatusOK)
				default:
					http.NotFound(w, req)
				}
			}))
			t.Cleanup(server.Close)
			client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "access", SecretAccessKey: "secret"})
			if err != nil {
				t.Fatal(err)
			}

			result := syncCompletedJobAtRun(t.Context(), database, client, jobID, strconv.FormatInt(jobID, 10), keyRunID, false,
				map[string]struct{}{r2keys.JobAttemptComplete(jobID, keyRunID): {}})
			if result.completed {
				t.Fatal("conflicting completion reported as completed")
			}
			if result.updatedInstanceID != 0 {
				t.Fatalf("updatedInstanceID = %d, want 0", result.updatedInstanceID)
			}

			var (
				status     string
				startTime  sql.NullInt64
				endTime    sql.NullInt64
				exitCode   sql.NullInt64
				outcome    sql.NullString
				lastSynced sql.NullString
			)
			if err := database.QueryRow(
				`SELECT status, start_time, end_time, exit_code, cloud_outcome, last_synced_status
				 FROM job_attempts WHERE id = ?`, runID,
			).Scan(&status, &startTime, &endTime, &exitCode, &outcome, &lastSynced); err != nil {
				t.Fatal(err)
			}
			if status != db.StatusRunning || !startTime.Valid || startTime.Int64 != 300 || endTime.Valid || exitCode.Valid ||
				!outcome.Valid || outcome.String != db.AttemptOutcomeSuperseded || lastSynced.Valid {
				t.Fatalf("selected attempt stamped by predecessor data: status=%s start=%v end=%v exit=%v outcome=%v synced=%v",
					status, startTime, endTime, exitCode, outcome, lastSynced)
			}
			if tc.wantProcessed {
				if len(putKeys) != 1 || putKeys[0] != processedPath {
					t.Fatalf("PutMarker keys = %v, want [%s] (identity-less key settles)", putKeys, processedPath)
				}
			} else if len(putKeys) != 0 {
				t.Fatalf("PutMarker keys = %v, want none (scoped custody must stay available)", putKeys)
			}
		})
	}
}

// A conflicting marker keeps its custody while the same targeted sweep
// completes unrelated work; a corrected payload can then use the retained key.
func TestSyncTargetedCloudJobResults_RefusedMarkerKeepsCustodyUntilOwnCompletion(t *testing.T) {
	const conflictingBody = `{"schema_version":"weft.job-attempt-completion/v1","exit_code":0,"end_time":200,"worker_result":null}`
	const ownBody = `{"schema_version":"weft.job-attempt-completion/v1","exit_code":0,"end_time":450,"worker_result":null}`
	const healthyBody = `{"schema_version":"weft.job-attempt-completion/v1","exit_code":0,"end_time":200,"worker_result":null}`

	database := db.SetupTestDB(t)
	conflictJobID, conflictRunID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	healthyJobID, healthyRunID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, start_time = 300, cloud_outcome = ? WHERE id = ?`,
		db.StatusRunning, db.AttemptOutcomeSuperseded, conflictRunID,
	); err != nil {
		t.Fatal(err)
	}
	if _, err := database.Exec(`UPDATE job_attempts SET status = ?, start_time = 100 WHERE id = ?`, db.StatusRunning, healthyRunID); err != nil {
		t.Fatal(err)
	}
	var launchBefore sql.NullInt64
	var hostBefore sql.NullString
	if err := database.QueryRow(`SELECT launch_id, host FROM job_attempts WHERE id = ?`, conflictRunID).Scan(&launchBefore, &hostBefore); err != nil {
		t.Fatal(err)
	}

	conflictCompletePath := "/test-bucket/" + r2keys.JobAttemptComplete(conflictJobID, conflictRunID)
	healthyCompletePath := "/test-bucket/" + r2keys.JobAttemptComplete(healthyJobID, healthyRunID)
	completeBodies := map[string][]byte{
		conflictCompletePath: []byte(conflictingBody),
		healthyCompletePath:  []byte(healthyBody),
	}
	var putKeys []string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch {
		case req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>`)
			for objectPath, body := range completeBodies {
				key := strings.TrimPrefix(objectPath, "/test-bucket/")
				if strings.HasPrefix(key, req.URL.Query().Get("prefix")) {
					fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>%d</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>", key, len(body))
				}
			}
			fmt.Fprint(w, "</ListBucketResult>")
		case req.Method == http.MethodGet && completeBodies[req.URL.Path] != nil:
			body := completeBodies[req.URL.Path]
			w.Header().Set("Content-Length", strconv.Itoa(len(body)))
			_, _ = w.Write(body)
		case req.Method == http.MethodPut:
			putKeys = append(putKeys, req.URL.Path)
			w.Header().Set("ETag", `"processed"`)
			w.WriteHeader(http.StatusOK)
		default:
			http.NotFound(w, req)
		}
	}))
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "access", SecretAccessKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}

	if updated := SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{conflictJobID, healthyJobID}, false); updated != 1 {
		t.Fatalf("first sweep completed %d jobs, want only the unrelated healthy job", updated)
	}
	var (
		status      string
		startTime   sql.NullInt64
		endTime     sql.NullInt64
		exitCode    sql.NullInt64
		outcome     sql.NullString
		lastSynced  sql.NullString
		launchAfter sql.NullInt64
		hostAfter   sql.NullString
	)
	if err := database.QueryRow(
		`SELECT status, start_time, end_time, exit_code, cloud_outcome, last_synced_status, launch_id, host
		 FROM job_attempts WHERE id = ?`, conflictRunID,
	).Scan(&status, &startTime, &endTime, &exitCode, &outcome, &lastSynced, &launchAfter, &hostAfter); err != nil {
		t.Fatal(err)
	}
	if status != db.StatusRunning || !startTime.Valid || startTime.Int64 != 300 || endTime.Valid || exitCode.Valid ||
		!outcome.Valid || outcome.String != db.AttemptOutcomeSuperseded || lastSynced.Valid {
		t.Fatalf("refused sweep changed attempt facts: status=%s start=%v end=%v exit=%v outcome=%v synced=%v",
			status, startTime, endTime, exitCode, outcome, lastSynced)
	}
	if launchAfter != launchBefore || hostAfter != hostBefore {
		t.Fatalf("refusal changed attribution: launch %v->%v host %v->%v", launchBefore, launchAfter, hostBefore, hostAfter)
	}
	var healthyEnd sql.NullInt64
	var healthyStatus string
	if err := database.QueryRow(`SELECT status, end_time FROM job_attempts WHERE id = ?`, healthyRunID).Scan(&healthyStatus, &healthyEnd); err != nil {
		t.Fatal(err)
	}
	if healthyStatus != db.StatusCompleted || !healthyEnd.Valid || healthyEnd.Int64 != 200 {
		t.Fatalf("healthy attempt = (%s, %v), want (completed, 200)", healthyStatus, healthyEnd)
	}
	for _, key := range putKeys {
		if key == "/test-bucket/"+r2keys.JobAttemptProcessed(conflictJobID, conflictRunID) {
			t.Fatal("refused scoped marker was consumed")
		}
	}

	completeBodies[conflictCompletePath] = []byte(ownBody)
	if updated := SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{conflictJobID}, false); updated != 1 {
		t.Fatalf("corrected sweep completed %d jobs, want the retained attempt", updated)
	}
	if err := database.QueryRow(
		`SELECT status, start_time, end_time, exit_code, cloud_outcome, last_synced_status
		 FROM job_attempts WHERE id = ?`, conflictRunID,
	).Scan(&status, &startTime, &endTime, &exitCode, &outcome, &lastSynced); err != nil {
		t.Fatal(err)
	}
	if status != db.StatusCompleted || !startTime.Valid || startTime.Int64 != 300 ||
		!endTime.Valid || endTime.Int64 != 450 || !exitCode.Valid || exitCode.Int64 != 0 ||
		!outcome.Valid || outcome.String != db.AttemptOutcomeCompleted ||
		!lastSynced.Valid || lastSynced.String != db.StatusCompleted {
		t.Fatalf("own completion did not land: status=%s start=%v end=%v exit=%v outcome=%v synced=%v",
			status, startTime, endTime, exitCode, outcome, lastSynced)
	}
}

func TestImportCloudHostTelemetryArchivesRawBeforePruningRows(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	raw := []byte("{\"version\":1,\"ts\":1700000000,\"ts_unix_nano\":1700000000000000000,\"elapsed_s\":1,\"elapsed_clock\":\"monotonic\",\"collection_duration_s\":0.01,\"host\":{},\"cgroup\":{},\"processes\":{},\"observations\":[{\"source\":\"test\",\"scope\":\"host\",\"status\":\"observed\"}]}\n")
	store := telemetryarchive.NewMemoryStore()

	stream, err := telemetryarchive.DecodeHost(bytes.NewReader(raw))
	if err != nil {
		t.Fatal(err)
	}
	// Without a verified receipt the complete stream stays relational.
	if err := importCloudHostTelemetry(database, jobID, runID, stream, nil); err != nil {
		t.Fatalf("importCloudHostTelemetry without receipt: %v", err)
	}
	if rows, err := db.GetHostTelemetryByRun(database, runID); err != nil || len(rows) != 1 {
		t.Fatalf("rows without receipt = %v, %v", rows, err)
	}
	receipt, err := telemetryarchive.PublishHost(t.Context(), store, jobID, runID, stream)
	if err != nil {
		t.Fatal(err)
	}
	if err := importCloudHostTelemetry(database, jobID, runID, stream, &receipt); err != nil {
		t.Fatalf("importCloudHostTelemetry: %v", err)
	}
	// A replay after relational pruning must not count archived records twice.
	if err := importCloudHostTelemetry(database, jobID, runID, stream, &receipt); err != nil {
		t.Fatalf("replay terminal host checkpoint: %v", err)
	}
	rows, err := db.GetHostTelemetryByRun(database, runID)
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 0 {
		t.Fatalf("host telemetry rows after finalization = %d, want pruned", len(rows))
	}
	archive, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind)
	if err != nil {
		t.Fatal(err)
	}
	if archive == nil || archive.SizeBytes != int64(len(raw)) || !archive.Durable() || archive.R2Key != receipt.Key {
		t.Fatalf("host raw archive = %+v, want %d bytes at %s", archive, len(raw), receipt.Key)
	}
}

func TestTerminalLiveHostCheckpointWaitsForCompleteBundle(t *testing.T) {
	database := db.SetupTestDB(t)
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusRunning)
	setCloudAttemptTerminal(t, database, runID, db.StatusCompleted, true)
	first := fmt.Appendf(nil, "{\"version\":1,\"attempt_id\":%d,\"ts\":1700000000,\"ts_unix_nano\":1700000000000000000,\"elapsed_s\":1,\"elapsed_clock\":\"monotonic\",\"collection_duration_s\":0.01,\"host\":{\"load1\":1},\"cgroup\":{},\"processes\":{},\"observations\":[{\"source\":\"test\",\"scope\":\"host\",\"status\":\"observed\"}]}\n", runID)
	full := append([]byte(nil), first...)
	full = fmt.Appendf(full, "{\"version\":1,\"attempt_id\":%d,\"ts\":1700000001,\"ts_unix_nano\":1700000001000000000,\"elapsed_s\":2,\"elapsed_clock\":\"monotonic\",\"collection_duration_s\":0.01,\"host\":{\"load1\":2},\"cgroup\":{},\"processes\":{},\"observations\":[{\"source\":\"test\",\"scope\":\"host\",\"status\":\"observed\"}]}\n", runID)
	livePath := "/test-bucket/" + r2keys.JobAttemptLiveHostTelemetry(jobID, runID)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.Method {
		case http.MethodGet:
			if req.URL.Path != livePath {
				http.NotFound(w, req)
				return
			}
			_, _ = w.Write(first)
		case http.MethodPut:
			_, _ = io.Copy(io.Discard, req.Body)
			w.Header().Set("ETag", `"checkpoint"`)
		case http.MethodHead:
			w.Header().Set("Content-Length", fmt.Sprint(len(first)))
			w.Header().Set("ETag", `"checkpoint"`)
		case http.MethodDelete:
			w.WriteHeader(http.StatusNoContent)
		default:
			http.Error(w, "unexpected method", http.StatusMethodNotAllowed)
		}
	}))
	t.Cleanup(server.Close)
	client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "access", SecretAccessKey: "secret"})
	if err != nil {
		t.Fatal(err)
	}
	if err := syncCloudLiveHostTelemetry(t.Context(), client, database, jobID); err != nil {
		t.Fatal(err)
	}
	rows, err := db.GetHostTelemetryByRun(database, runID)
	if err != nil || len(rows) != 1 || rows[0].Host.Load1 == nil || *rows[0].Host.Load1 != 1 {
		t.Fatalf("terminal checkpoint must remain relational until the complete bundle: %+v, %v", rows, err)
	}
	if archive, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind); err != nil || archive != nil {
		t.Fatalf("live checkpoint became an authoritative archive: %+v, %v", archive, err)
	}
	fullStream, err := telemetryarchive.DecodeHost(bytes.NewReader(full))
	if err != nil {
		t.Fatal(err)
	}
	receipt, err := telemetryarchive.PublishHost(t.Context(), telemetryarchive.NewMemoryStore(), jobID, runID, fullStream)
	if err != nil {
		t.Fatal(err)
	}
	if err := importCloudHostTelemetry(database, jobID, runID, fullStream, &receipt); err != nil {
		t.Fatalf("complete bundle after a partial live checkpoint: %v", err)
	}
	rollup, err := db.GetHostTelemetryRollup(database, runID)
	if err != nil || rollup == nil || rollup.SampleCount != 2 {
		t.Fatalf("complete stream summary: %+v, %v", rollup, err)
	}
	archive, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind)
	if err != nil || archive == nil || archive.SizeBytes != int64(len(full)) || !archive.Durable() || archive.StoredPath != "" {
		t.Fatalf("complete stream archive: %+v, %v", archive, err)
	}
	rows, err = db.GetHostTelemetryByRun(database, runID)
	if err != nil || len(rows) != 0 {
		t.Fatalf("finalized complete stream was not pruned: %+v, %v", rows, err)
	}
	if err := syncCloudLiveHostTelemetry(t.Context(), client, database, jobID); err != nil {
		t.Fatalf("stale checkpoint after complete archival: %v", err)
	}
}

func TestListCloudAttemptSyncCandidatesPreservesLaunchEndPrecedence(t *testing.T) {
	database := db.SetupTestDB(t)
	now := time.Now()
	stale := now.Add(-routineCompletionBackfillLookback - time.Hour).Unix()
	jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusFailed)
	setCloudAttemptTerminal(t, database, runID, db.StatusCompleted, false)
	setCloudLaunchTimestamps(t, database, jobID, stale, &stale)
	candidates, err := listCloudAttemptSyncCandidates(database, now)
	if err != nil {
		t.Fatal(err)
	}
	for _, candidate := range candidates {
		if candidate.JobID == jobID {
			t.Fatal("recent attempt end displaced the stale recorded launch end")
		}
	}
}

// launchlessAttemptFacts mirrors the db package's attemptFactExpectations for
// syncorch tests: consumer-visible completion state plus launch attribution.
type launchlessAttemptFacts struct {
	status     string
	startTime  sql.NullInt64
	endTime    sql.NullInt64
	exitCode   sql.NullInt64
	outcome    sql.NullString
	lastSynced sql.NullString
	launchID   sql.NullInt64
}

func readLaunchlessAttemptFacts(t *testing.T, database *sql.DB, runID int64) launchlessAttemptFacts {
	t.Helper()
	var got launchlessAttemptFacts
	if err := database.QueryRow(
		`SELECT status, start_time, end_time, exit_code, cloud_outcome, last_synced_status, launch_id
		 FROM job_attempts WHERE id = ?`, runID,
	).Scan(&got.status, &got.startTime, &got.endTime, &got.exitCode, &got.outcome, &got.lastSynced, &got.launchID); err != nil {
		t.Fatalf("query attempt %d: %v", runID, err)
	}
	return got
}

// seedLaunchlessAcceptedCompletionJob seeds the accepted launch-less shape: a
// job first placed on a completed prior launch, then a cleanupStaleAttempts-
// style blank replacement attempt became the physical latest without launch
// attribution and is currently running with a positive start.
func seedLaunchlessAcceptedCompletionJob(t *testing.T, database *sql.DB) (jobID, runID, priorLaunch int64) {
	t.Helper()
	priorLaunch, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai", GPUClass: "A100", GPUSpec: "A100"})
	if err != nil {
		t.Fatalf("CreateLaunch prior: %v", err)
	}
	jobID, err = db.RecordQueuedWithGPU(database, "", "/tmp", "echo hi", "launchless recovery", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU: %v", err)
	}
	if err := db.SetJobLaunchID(database, jobID, priorLaunch); err != nil {
		t.Fatalf("SetJobLaunchID: %v", err)
	}
	if _, err := database.Exec(
		`UPDATE job_attempts SET status = ?, end_time = 250 WHERE job_id = ? AND launch_id = ?`,
		db.StatusCanceled, jobID, priorLaunch,
	); err != nil {
		t.Fatalf("close prior attempt: %v", err)
	}
	runID, err = db.CreateAttempt(database, jobID, "", nil, db.StatusRunning)
	if err != nil {
		t.Fatalf("CreateAttempt launchless: %v", err)
	}
	startTime := time.Now().Unix() - 60
	if _, err := database.Exec(`UPDATE job_attempts SET start_time = ? WHERE id = ?`, startTime, runID); err != nil {
		t.Fatalf("seed launchless attempt start: %v", err)
	}
	return jobID, runID, priorLaunch
}

// seedCompletedPeerOnReplacementLaunch completes a peer job from the same
// original launch on a replacement launch of the given GPU class, producing
// (or deliberately withholding, via the class mismatch) sibling attribution
// evidence for the launch-less job.
func seedCompletedPeerOnReplacementLaunch(t *testing.T, database *sql.DB, priorLaunch int64, gpuClass string) int64 {
	t.Helper()
	peerJobID, err := db.RecordQueuedWithGPU(database, "", "/tmp", "echo peer", "launchless recovery peer", "")
	if err != nil {
		t.Fatalf("RecordQueuedWithGPU peer: %v", err)
	}
	if err := db.SetJobLaunchID(database, peerJobID, priorLaunch); err != nil {
		t.Fatalf("SetJobLaunchID peer: %v", err)
	}
	peerLaunch, err := db.CreateLaunch(database, &db.Launch{Status: db.LaunchStatusCompleted, Provider: "vastai", GPUClass: gpuClass, GPUSpec: gpuClass})
	if err != nil {
		t.Fatalf("CreateLaunch peer replacement: %v", err)
	}
	if _, err := db.CreateAttempt(database, peerJobID, "", &peerLaunch, db.StatusCompleted); err != nil {
		t.Fatalf("CreateAttempt peer: %v", err)
	}
	return peerLaunch
}

// TestSyncCloudJobResultsRoutine_RecoversLaunchlessAcceptedCompletion is the
// multi-sweep routine behavior regression for accepted launch-less completions: the
// completion write consumed its payload while the fenced attribution write
// raced away, leaving a terminal attempt with NULL launch and an unprocessed
// marker. Sweeps must make real progress — read the corrected payload,
// retry fenced sibling attribution from positive evidence — and settle the
// marker exactly once the payload is confirmed applied, without ever
// assigning an unrelated launch.
func TestSyncCloudJobResultsRoutine_RecoversLaunchlessAcceptedCompletion(t *testing.T) {
	const triggerMarkerBody = `{"schema_version":"weft.job-attempt-completion/v1","exit_code":0,"worker_result":null}`

	for _, tc := range []struct {
		name        string
		withSibling bool
	}{
		{"sibling-evidence-attributes-then-settles", true},
		{"no-evidence-settles-without-attribution", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			database := db.SetupTestDB(t)
			jobID, runID, priorLaunch := seedLaunchlessAcceptedCompletionJob(t, database)

			completePath := "/test-bucket/" + r2keys.JobAttemptComplete(jobID, runID)
			resultsPrefix := "/test-bucket/" + r2keys.JobAttemptResultsPrefix(jobID, runID)
			completionPath := resultsPrefix + fmt.Sprintf("%d.completion.json", jobID)
			processedPath := "/test-bucket/" + r2keys.JobAttemptProcessed(jobID, runID)
			objects := map[string][]byte{
				completePath: []byte(triggerMarkerBody),
			}
			var putKeys, deletedKeys []string
			completionGETs := 0
			completionTime := time.Now().Unix()
			attemptFacts := readLaunchlessAttemptFacts(t, database, runID)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				switch {
				case req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2":
					w.Header().Set("Content-Type", "application/xml")
					fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>`)
					prefix := "/test-bucket/" + req.URL.Query().Get("prefix")
					for key, body := range objects {
						if !strings.HasPrefix(key, prefix) {
							continue
						}
						fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>%d</Size><LastModified>%s</LastModified></Contents>",
							strings.TrimPrefix(key, "/test-bucket/"), len(body), time.Unix(completionTime, 0).UTC().Format(time.RFC3339))
					}
					fmt.Fprint(w, "</ListBucketResult>")
				case req.Method == http.MethodHead:
					if _, ok := objects[req.URL.Path]; ok {
						w.Header().Set("ETag", `"present"`)
						w.Header().Set("Content-Length", "0")
						w.WriteHeader(http.StatusOK)
						return
					}
					http.NotFound(w, req)
				case req.Method == http.MethodGet && objects[req.URL.Path] != nil:
					if req.URL.Path == completionPath {
						completionGETs++
					}
					body := objects[req.URL.Path]
					w.Header().Set("Content-Length", strconv.Itoa(len(body)))
					w.Header().Set("Last-Modified", time.Unix(completionTime-2, 0).UTC().Format(http.TimeFormat))
					_, _ = w.Write(body)
				case req.Method == http.MethodPut:
					objects[req.URL.Path] = []byte{}
					putKeys = append(putKeys, req.URL.Path)
					w.Header().Set("ETag", `"put"`)
					w.WriteHeader(http.StatusOK)
				case req.Method == http.MethodDelete:
					delete(objects, req.URL.Path)
					deletedKeys = append(deletedKeys, req.URL.Path)
					w.WriteHeader(http.StatusNoContent)
				default:
					http.NotFound(w, req)
				}
			}))
			t.Cleanup(server.Close)
			client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "access", SecretAccessKey: "secret"})
			if err != nil {
				t.Fatal(err)
			}

			// Sweep 1 replays the trigger race with the marker alone: the
			// completion write lands (end from the marker's LastModified) but
			// fenced attribution has no sibling evidence yet, so the accepted
			// completion succeeds with no launch and keeps marker custody.
			if updated := SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{jobID}, false); updated != 1 {
				t.Fatalf("trigger sweep updated %d jobs, want 1", updated)
			}
			want := launchlessAttemptFacts{
				status:    db.StatusCompleted,
				startTime: attemptFacts.startTime,
				endTime:   sql.NullInt64{Int64: completionTime - 2, Valid: true},
				exitCode:  sql.NullInt64{Int64: 0, Valid: true},
				outcome:   sql.NullString{String: db.AttemptOutcomeCompleted, Valid: true},
			}
			if got := readLaunchlessAttemptFacts(t, database, runID); got != want {
				t.Fatalf("trigger sweep attempt facts = %+v, want %+v", got, want)
			}
			if len(putKeys) != 0 {
				t.Fatalf("trigger sweep settled markers %v, want none (custody retained)", putKeys)
			}

			// The corrected completion payload arrives after the race, along
			// with (or without) positive sibling attribution evidence.
			objects[completionPath] = fmt.Appendf(nil, `{"run_id":%d,"exit_code":0,"start_time":%d,"end_time":%d}`, runID, attemptFacts.startTime.Int64, completionTime-1)
			wantLaunch := int64(0)
			if tc.withSibling {
				wantLaunch = seedCompletedPeerOnReplacementLaunch(t, database, priorLaunch, "A100")
			} else {
				seedCompletedPeerOnReplacementLaunch(t, database, priorLaunch, "H100")
			}

			candidates, err := listCloudAttemptSyncCandidates(database, time.Now())
			if err != nil {
				t.Fatalf("routine candidate discovery: %v", err)
			}
			foundCandidate := false
			for _, candidate := range candidates {
				if candidate.JobID == jobID && candidate.RunID == runID && candidate.LaunchID == 0 {
					foundCandidate = true
				}
			}
			if !foundCandidate {
				t.Fatalf("routine candidates omit exact launch-less attempt %d: %+v", runID, candidates)
			}
			if updated, _ := syncCurrentCloudJobResults(t.Context(), database, client, false); updated != 1 {
				t.Fatalf("routine recovery sweep updated %d jobs, want the launch-less attempt", updated)
			}
			want.endTime = sql.NullInt64{Int64: completionTime - 1, Valid: true}
			want.lastSynced = sql.NullString{String: db.StatusCompleted, Valid: true}
			want.launchID = sql.NullInt64{Int64: wantLaunch, Valid: wantLaunch > 0}
			if got := readLaunchlessAttemptFacts(t, database, runID); got != want {
				t.Fatalf("recovery sweep attempt facts = %+v, want %+v", got, want)
			}
			if completionGETs != 1 {
				t.Fatalf("corrected payload downloads = %d, want exactly 1", completionGETs)
			}
			if len(putKeys) != 1 || putKeys[0] != processedPath {
				t.Fatalf("recovery sweep markers = %v, want [%s]", putKeys, processedPath)
			}
			if len(deletedKeys) == 0 || deletedKeys[0] != completionPath {
				t.Fatalf("recovery sweep deletions = %v, want drained payload %s", deletedKeys, completionPath)
			}

			// A third sweep finds the settled marker and does no further work.
			if updated, _ := syncCurrentCloudJobResults(t.Context(), database, client, false); updated != 0 {
				t.Fatalf("settled routine sweep updated %d jobs, want 0", updated)
			}
			if got := readLaunchlessAttemptFacts(t, database, runID); got != want {
				t.Fatalf("settled sweep changed attempt facts: %+v, want %+v", got, want)
			}
			if completionGETs != 1 {
				t.Fatalf("corrected payload downloads after settle = %d, want still 1", completionGETs)
			}

			// The job-level launch pointer follows the attempt once attribution
			// landed, and stays absent when no positive evidence existed: a
			// missing launch is never evidence of another launch.
			var jobLaunch sql.NullInt64
			if err := database.QueryRow(`SELECT launch_id FROM job_status WHERE id = ?`, jobID).Scan(&jobLaunch); err != nil {
				t.Fatal(err)
			}
			if tc.withSibling {
				if !jobLaunch.Valid || jobLaunch.Int64 != wantLaunch {
					t.Fatalf("job launch = %v, want attributed sibling %d", jobLaunch, wantLaunch)
				}
			} else if jobLaunch.Valid {
				t.Fatalf("job launch = %v, want NULL without positive evidence (no unrelated launch)", jobLaunch)
			}
		})
	}
}

func TestCloudCompletionPreservesResultsUntilSnapshotsBecomeComplete(t *testing.T) {
	for _, kind := range []string{db.TimeseriesRawKind, db.TelemetryRawKind} {
		for _, targeted := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/targeted=%t", kind, targeted), func(t *testing.T) {
				t.Setenv("XDG_CACHE_HOME", t.TempDir())
				database := db.SetupTestDB(t)
				jobID, runID := createPlacedCloudJob(t, database, db.LaunchStatusCompleted)
				setCloudAttemptTerminal(t, database, runID, db.StatusCompleted, true)
				store := telemetryarchive.NewMemoryStore()
				var raw []byte
				switch kind {
				case db.TimeseriesRawKind:
					if err := db.InsertTimeseriesForRun(database, jobID, runID, []db.TimeseriesSample{{Ts: 10, CPUPct: 25, RSSKB: 100}}); err != nil {
						t.Fatal(err)
					}
					if err := telemetryarchive.ArchiveTimeseriesRows(t.Context(), database, store, jobID, runID); err != nil {
						t.Fatal(err)
					}
					raw = []byte("{\"ts\":10,\"cpu_pct\":25,\"rss_kb\":100}\n{\"ts\":11,\"cpu_pct\":30,\"rss_kb\":120}\n")
				case db.TelemetryRawKind:
					if err := db.InsertTelemetrySamplesForRun(database, jobID, runID, []db.TelemetrySample{{Ts: 10, ElapsedS: 1, ProcRSSKB: 42}}); err != nil {
						t.Fatal(err)
					}
					if err := telemetryarchive.ArchiveRichRows(t.Context(), database, store, jobID, runID); err != nil {
						t.Fatal(err)
					}
					raw = []byte("{\"ts\":10,\"elapsed_s\":1,\"proc_rss_kb\":42}\n{\"ts\":11,\"elapsed_s\":2,\"proc_rss_kb\":43}\n")
				}
				if pendingRows, err := db.AttemptHasRawTelemetryRows(database, runID); err != nil || pendingRows {
					t.Fatalf("snapshot fixture still has relational rows: %v, %v", pendingRows, err)
				}
				if obj, err := db.GetRawTelemetryObject(database, runID, kind); err != nil || obj == nil || !obj.Durable() || obj.Complete() {
					t.Fatalf("snapshot fixture receipt: %+v, %v", obj, err)
				}
				if obj, err := db.GetRawTelemetryObject(database, runID, db.HostTelemetryRawKind); err != nil || obj != nil {
					t.Fatalf("fixture unexpectedly has a host archive: %+v, %v", obj, err)
				}
				var startTime, endTime int64
				if err := database.QueryRow(`SELECT start_time, end_time FROM job_attempts WHERE id = ?`, runID).Scan(&startTime, &endTime); err != nil {
					t.Fatal(err)
				}
				completeKey := r2keys.JobAttemptComplete(jobID, runID)
				processedKey := r2keys.JobAttemptProcessed(jobID, runID)
				resultsKey := r2keys.JobAttemptResultsPrefix(jobID, runID) + fmt.Sprintf("%d.completion.json", jobID)
				completion := fmt.Appendf(nil, `{"run_id":%d,"exit_code":0,"start_time":%d,"end_time":%d}`, runID, startTime, endTime)
				objects := map[string][]byte{completeKey: completion, resultsKey: completion}
				var objectsMu sync.Mutex
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
					objectsMu.Lock()
					defer objectsMu.Unlock()
					key := strings.TrimPrefix(req.URL.Path, "/test-bucket/")
					switch {
					case req.Method == http.MethodGet && req.URL.Query().Get("list-type") == "2":
						w.Header().Set("Content-Type", "application/xml")
						fmt.Fprint(w, `<ListBucketResult><Name>test-bucket</Name><IsTruncated>false</IsTruncated>`)
						for objectKey, body := range objects {
							if strings.HasPrefix(objectKey, req.URL.Query().Get("prefix")) {
								fmt.Fprintf(w, "<Contents><Key>%s</Key><Size>%d</Size><LastModified>2026-01-01T00:00:00Z</LastModified></Contents>", objectKey, len(body))
							}
						}
						fmt.Fprint(w, "</ListBucketResult>")
					case req.Method == http.MethodPut:
						body, err := io.ReadAll(req.Body)
						if err != nil {
							t.Error(err)
							http.Error(w, "read body", http.StatusBadRequest)
							return
						}
						objects[key] = body
						w.Header().Set("ETag", `"stored"`)
					case req.Method == http.MethodDelete:
						delete(objects, key)
						w.WriteHeader(http.StatusNoContent)
					case req.Method == http.MethodGet && objects[key] != nil:
						w.Header().Set("Content-Length", strconv.Itoa(len(objects[key])))
						_, _ = w.Write(objects[key])
					default:
						http.NotFound(w, req)
					}
				}))
				t.Cleanup(server.Close)
				client, err := r2.New(r2.Config{Endpoint: server.URL, Bucket: "test-bucket", AccessKeyID: "access", SecretAccessKey: "secret"})
				if err != nil {
					t.Fatal(err)
				}
				syncPass := func() {
					t.Helper()
					if targeted {
						SyncTargetedCloudJobResultsWithClient(t.Context(), database, client, []int64{jobID}, false)
						return
					}
					markers, err := client.ListJobMarkers(t.Context(), "jobs/")
					if err != nil {
						t.Fatal(err)
					}
					syncOneCompletedJobMarker(t.Context(), database, client, markers, jobID, strconv.FormatInt(jobID, 10), false)
				}
				syncPass()
				objectsMu.Lock()
				_, processedEarly := objects[processedKey]
				_, resultsRetained := objects[resultsKey]
				objectsMu.Unlock()
				if processedEarly || !resultsRetained {
					t.Fatalf("partial snapshot settled producer custody: processed=%t results_retained=%t", processedEarly, resultsRetained)
				}

				switch kind {
				case db.TimeseriesRawKind:
					stream, err := telemetryarchive.DecodeTimeseries(bytes.NewReader(raw))
					if err != nil {
						t.Fatal(err)
					}
					if err := telemetryarchive.PublishTimeseries(t.Context(), database, store, jobID, runID, stream, ""); err != nil {
						t.Fatal(err)
					}
				case db.TelemetryRawKind:
					stream, err := telemetryarchive.DecodeRich(bytes.NewReader(raw))
					if err != nil {
						t.Fatal(err)
					}
					if err := telemetryarchive.PublishRich(t.Context(), database, store, jobID, runID, stream); err != nil {
						t.Fatal(err)
					}
				}
				syncPass()
				objectsMu.Lock()
				_, processed := objects[processedKey]
				_, resultsRemain := objects[resultsKey]
				objectsMu.Unlock()
				if !processed || resultsRemain {
					t.Fatalf("complete producer receipt did not release custody: processed=%t results_remain=%t", processed, resultsRemain)
				}
				if obj, err := db.GetRawTelemetryObject(database, runID, kind); err != nil || obj == nil || !obj.Complete() {
					t.Fatalf("settlement lost complete telemetry custody: %+v, %v", obj, err)
				}
			})
		}
	}
}
